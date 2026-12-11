# Proposal: Object Store (S3 / Parquet) Backed Downsample Store

- Status: Draft for review
- Date: 2026-12-03
- Scope: downsampled data only. Raw data in the object store, cross-DC repair and metadata queries are
  later iterations (§21).

## Table of Contents

1. [Summary](#1-summary)
2. [Motivation, Requirements, Non-Goals, Guardrails](#2-motivation-requirements-non-goals-guardrails)
3. [Decision Log](#3-decision-log)
4. [Background: Today's Downsample Path](#4-background-todays-downsample-path)
5. [Background: Cortex Parquet Design](#5-background-cortex-parquet-design)
6. [Deviations From Cortex](#6-deviations-from-cortex)
7. [Query Sharding: Hash Buckets, Decoupled From Ingestion Shards](#7-query-sharding-hash-buckets-decoupled-from-ingestion-shards)
8. [Storage Layout](#8-storage-layout)
9. [File Formats](#9-file-formats)
10. [Writer: Daily Spark Job](#10-writer-daily-spark-job)
11. [Reader: ObjectStorePartKeyIndex](#11-reader-objectstorepartkeyindex)
12. [Reader: ObjectStoreColumnStore](#12-reader-objectstorecolumnstore)
13. [ObjectStoreDownsampledTimeSeriesShard and Code Sharing](#13-objectstoredownsampledtimeseriesshard-and-code-sharing)
14. [Query Guardrails and Fail-Fast](#14-query-guardrails-and-fail-fast)
15. [Long-Range Queries](#15-long-range-queries)
16. [Rollout: Dual-Write Vetting, Then New Partitions](#16-rollout-dual-write-vetting-then-new-partitions)
17. [Caching](#17-caching)
18. [Capacity Model and Comparison With Cortex](#18-capacity-model-and-comparison-with-cortex)
19. [Configuration](#19-configuration)
20. [Implementation Plan and Testing](#20-implementation-plan-and-testing)
21. [Opens and Deferred Work](#21-opens-and-deferred-work)
22. [Appendix A: Cortex Reference Facts](#appendix-a-cortex-reference-facts)
23. [Appendix B: FiloDB Reference Facts](#appendix-b-filodb-reference-facts)

---

## 1. Summary

```mermaid
flowchart LR
  subgraph Ingest["Raw cluster (unchanged, 256 ingestion shards)"]
    GW[Gateway] --> K[Kafka] --> RAW[Raw FiloDB] --> RC[(Raw Cassandra<br/>chunks + ingestion_time_index)]
  end
  subgraph Job["Daily Spark job (new)"]
    J1[1 Scan ingestion index:<br/>part keys of day D] --> J2[2 Hashes + bucket,<br/>plan files, sort part keys<br/>ws, ns, metric, bucket, labels]
    J2 --> J3[3 Per file: read raw chunks,<br/>downsample all resolutions,<br/>write aligned Parquet]
    J3 --> J4[4 Upload, manifests,<br/>tail packs, commit]
  end
  RC --> J1
  RC --> J3
  J4 --> S3[(S3 bucket per region<br/>day / ws / ns / *.parquet)]
  subgraph DS["Downsample cluster: N = 32 query shards (new store factory)"]
    Q0[shard 0<br/>buckets 0-7] --- Q1[shard 1<br/>buckets 8-15] --- Q31[... shard 31<br/>buckets 248-255]
  end
  S3 --> DS
  P[Planner<br/>LongTimeRangePlanner + DS planner] -->|N leaves per query,<br/>each a bucket range| DS
```

- **Writer.** A daily Spark job reads one UTC day of raw data from Cassandra. It:
  1. scans the ingestion-time index for part keys;
  2. computes each series' **colocation hash** with the new DS-owned `SeriesHashing` v1 (§7.1), which is
     target-schema-aware and independent of the gateway's ingestion hashes, plus a **bucket** = its top 8
     bits;
  3. plans files per (ws, ns) and sorts by `(ws, ns, metric, bucket, labels)`;
  4. reads raw chunks in that order and downsamples all resolutions;
  5. writes one **labels** Parquet file and one **chunks** Parquet file per resolution, row-aligned.
- **Reader.** The downsample cluster has its own **N query shards** (default 32), independent of the
  256 raw ingestion shards.
  - Query shard *k* owns a contiguous **bucket range**, so inside each metric run of every file its rows
    are one contiguous range. Finding that range is a binary search over a tiny sorted column, with no
    per-row hashing.
  - Leaves fetch only their slice, in coalesced range GETs.
  - Changing N requires **no data rewrite**.
- **Query engine.** Unchanged below `scanPartitions`. Each leaf hands one `ReadablePartition` per series,
  spanning all days, to `RawDataRangeVector` and the range functions.

---

## 2. Motivation, Requirements, Non-Goals, Guardrails

**Motivation**
- **Index cost.** The downsample cluster's Lucene index is expensive to build and to store, and every DS
  pod rebuilds and holds it for the full retention.
- **No time bucketing of the index.** The Cassandra part-key tables aren't time-bucketed. Bootstrap,
  refresh and lookups scale with all series in retention, not with the query's time range.
- **Storage cost.** PVC-backed storage (Cassandra DS and the Lucene index volumes) costs more than object
  storage for cold, long-retained data.

**Requirements**

IDs use the `REQ-` prefix to avoid clashing with the risks R1–R3 (§20).

| # | Requirement | Acceptance criterion | Where addressed |
|---|---|---|---|
| REQ-1 | **Compatible with Apache DataFusion and Arrow Flight** in the future, through a **thin integration layer**. **Vector decoders are pluggable.** | A DataFusion `TableProvider` built on the shared reader library reads labels **and values** as Arrow arrays, with no FiloDB query engine involved. Leaf results can stream as Arrow record batches over Flight. A new vector encoding is supported by registering a decoder, not by changing the reader. | §9.8: cell-codec and vector-decoder SPI keyed by the `BinaryVector` wire-format header (D27); Java and Rust reference decoders; reader library produces Arrow. Labels files are plain Parquet (§9.1). |
| REQ-2 | **Efficient, durable, widely adopted file format**, with libraries for the important languages (at least Java, Rust, Python, C++). Candidates: **Parquet**, **Vortex**, **F3**. | Format choice recorded with a comparison of the candidates on performance, adoption, library support and stability | Parquet chosen (§9). The candidates aren't compared in this doc. |
| REQ-3 | **Evolvable columnar format**: adopt new encodings and layouts without major architectural changes | A new encoding, cell layout or container format can be introduced for new days only, and old and new days mix in one query | Self-describing files, `formatVersion`, `cellLayout`, per-file windows and bucket bits, N/N−1 readers (§8.3, §9.7); pluggable cell codecs and vector decoders (§9.8, D27) |
| REQ-4 | **Readable by Spark, Flink, Trino** and similar engines for XL analytics beyond PromQL, through **thin, pluggable integration layers** | Each engine reads a day range's labels and values through a connector that only adapts the shared reader library to the engine's source API (discovery, splits, pushdown); decoding lives in the pluggable decoders, not in the connector | §9.8: shared reader library (manifest discovery, row-aligned labels + chunks join, decode to Arrow) and per-engine connectors: DataFusion, Spark DataSource V2, Trino connector, Flink source |
| REQ-5 | **10 concurrent PromQL queries for a single workspace**, since several users load large dashboards at the same time | Ten concurrent large-dashboard queries on one workspace meet the latency SLO, cold and warm | Burst gate (cell-wide 10 QPS of 30-day dashboards, §16, §20 P6); per-pod limits (§12.2); segment cache (§17) |
| REQ-6 | **Fewer object-store GETs per cold query** | Cold GETs per query class tracked against a target (§18.4) | Combined cells (D20), per-row offsets (D25), coalescing (§12.2), 3 windows (D22); full fan-out (D23); range-aware fan-out open (O-16) |
| REQ-7 | **PUT throughput within limits**, for cost and performance | PUTs per day per cell modelled and within budget | Daily job, ~600 objects per day per cell (§10, §18.2) |
| REQ-8 | **Low-latency distributed PromQL execution**: (a) efficient but not excessive compaction; (b) highly cacheable manifests and footers that lead quickly to files and offsets; (c) smart storage and caching of indexes, to avoid unnecessary scans; (d) minimal IO of irrelevant data; (e) parallel fetch of relevant data | Query latency SLOs per class met in Phase 1 | (a) one write per day, no compaction; weekly compaction deferred. (b) D15, §8.3, §11.2. (c) blooms, page index, catalog, segment cache (§11.4, §17). (d) bucket slices, D25 (§7.3, §12.3). (e) fan-out, day parallelism, parallel GETs (§7.4, §12.4, §17.3). |
| REQ-9 | **Time-bucketed**, so the oldest data can be deleted cheaply; this also reduces compaction | Deleting expired data is a prefix delete, with no rewrite | Day prefixes (§8.1, §8.2) |
| REQ-10 | **No rigid schema**: series with different label sets coexist | Any label set is stored without loss, and no series is dropped for label shape alone | Hybrid labels: dedicated columns plus overflow map (D2, D19, §9.1) |
| REQ-11 | **Multiple value columns per series** | Every downsample schema (gauge min/max/sum/count/avg, counters, histograms) is stored and read | Combined cell holds every vector of the series' schema (D20, §9.2) |
| REQ-12 | **Staged adoption**: vet with dual-write in a few production partitions, then store downsampled data in S3 for **new Mosaic partitions (cells)**, which then need no Cassandra downsample keyspace or cluster | Phase 1 exit criteria met; new partitions run with the object store only | Rollout (D6, §16) |
| REQ-13 | **Dashboard latency** competitive with today, and better for long ranges | Object-store p50 and p99 per query class within the agreed SLO relative to Cassandra DS | Phase 1 exit criteria (§16); load tests (§20 P6) |
| REQ-14 | **Bounded memory and IO per query**, failing fast before the bulk of the IO | Every limit check rejects before the IO it claims to precede | Guardrails (below), G0–G7 (§14), per-query budgets (§12.4) |
| REQ-15 | **Repeated and overlapping queries served from local disk** | Repeat loads of a cached dashboard issue ≈ 0 S3 GETs | Read-through segment cache (D26, §17) |
| REQ-16 | **No changes to the query engine below `scanPartitions`** | Range functions and transformers run unchanged on `ReadablePartition`s | §1, §13 |
| REQ-17 | **Elastic query parallelism**: the query shard count is configuration, not data layout | Changing N needs no data rewrite and gives identical results | Bucket ranges (§7.2, D18); elasticity tests (§20) |
| REQ-18 | **A clean series hash**: the DS store defines its own versioned, language-independent hash instead of inheriting the gateway's ingestion hashes | Job and planner agree on checked-in test vectors | `SeriesHashing` v1 (D24, §7.1) |

**Non-goals (v1)**
- Cutting existing partitions over from Cassandra DS to the object store (routing between stores,
  backfill, decommission). That is a separate effort, scoped in a later iteration (§16).
- Store gateway.
- Raw data in S3.
- SIMD/native decode.
- Off-heap buffers.
- F3.
- Cross-DC repair.
- Metadata queries on the S3 shard.

**Guardrails**

| Guardrail | Enforcement point |
|---|---|
| Max series per query | After the label filter (lower bound) and during cross-day alignment (exact). Both happen before chunk IO. |
| Max samples per query | Before chunk IO, from the per-row sample-count columns |
| Max bytes scanned | Before chunk IO, from chunk-file offset indexes. Index-phase bytes are charged too. |
| Namespace with too many labels | Writer: top-X dedicated columns plus an overflow map; spill to a new file part only on size caps |
| Single series exceeding label limits | Writer: the series is not downsampled; it is counted and written to a rejects report |

---

## 3. Decision Log

| # | Decision | Status |
|---|---|---|
| D1 | Data cells hold FiloDB `BinaryVector` bytes | Decided |
| D2 | Hybrid labels: standard columns, top-X popular columns plus overrides, overflow map. The part key is rebuilt, not stored. `s_col_indexes` is kept. | Decided |
| D3 | Large namespaces get their own files; small namespaces are packed per ws | Decided |
| D4 | Shared labels file; one chunks file per resolution | Decided |
| D5 | One bucket per region | Decided |
| D6 | **Dual-write in a few production partitions** to vet architecture and performance; then object-store DS **for new Mosaic partitions only**. Cutover of existing partitions is a separate, later effort. | Decided |
| D7 | Job runs once a day | Decided |
| D8 | Time windows configurable per resolution; code not coupled to the count | Decided |
| D9 | **Query shards are decoupled from ingestion shards.** Work is divided by buckets of the DS colocation hash (D24); no ingestion hash is stored or reproduced. | Decided |
| D10 | `DownsamplePartKeyIndexReader` async read-only trait | Decided |
| D11 | Abstract base class for the downsample shard | Decided |
| D12 | Long-range: per-day IO parallelism in v1; planner time-slicing later | Decided |
| D13 | Metadata queries return empty on the S3 shard in v1 | Decided |
| D14 | Cross-DC repair is a separate iteration | Decided |
| D15 | All metadata tails cached on local disk | Decided |
| D16 | Sort key `(ws, ns, metric, bucket, canonicalLabels)`; `bucket = colocHash >>> (64−B)` | Decided |
| D17 | Leaf *i* covers query shard *i* and executes on that shard's owner | Decided |
| D18 | Query shard count **N = 32**; bucket bits **B = 8** (max 256 query shards without a rewrite) | Decided |
| D19 | Overflow column physical type: **Parquet `MAP<string,string>`** | Decided |
| D20 | **Combined cell**: all FiloDB chunk columns of a series (info + every vector) in **one Parquet column per window** | Decided |
| D21 | Chunk data **uncompressed by default**; `zstd` selectable per dataset | Decided |
| D22 | **3 windows per day (8h) by default**, configurable per resolution (any divisor of 24h) | Decided |
| D23 | **Full fan-out**: every query goes to all N query shards, as raw queries go to all ingestion shards today. Per-namespace fan-out isn't deployed today and isn't in v1. | Decided |
| D24 | **`SeriesHashing` v1**: a new DS-owned colocation hash, XXH64 over sorted, length-prefixed label key/value bytes, target-schema-aware, versioned per file. Shared only by the Spark job and the DS planner; no parity with the gateway. | Decided |
| D25 | **Per-row cell offsets**: the labels file stores, per resolution and window, each row's byte offset and length in the chunks file (`s_off_*`, `s_len_*`). Leaves fetch exactly the cells of their matched rows, independent of chunk page boundaries and of N. Chunk cells stay OPTIONAL; pages stay 1 MiB. | Decided |
| D26 | **Read-through segment cache on local disk** for labels and chunks files: fixed aligned segments of immutable files (1 MiB labels, 128 KiB chunks), parallel S3 fetch of misses, segmented-LRU eviction, write-behind admission. Replaces the label-block and chunk single-flight caches (§17). | Proposed |
| D27 | **Pluggable cell codecs and vector decoders.** Cells are parsed by a `CellCodec` chosen by the footer's cell layout; each vector is decoded by a `VectorDecoder` chosen by its `BinaryVector` wire-format header. Java and Rust reference decoders. A shared reader library produces Arrow, so engine integrations (DataFusion, Spark, Trino, Flink) are thin connectors (§9.8). | Proposed |
| D28 | **Retention is configuration.** TTLs per resolution are configurable (e.g. 5m extended to 2 years). Metadata, bootstrap and limits scale with the configured retention, and queries over the full retention are bounded by per-query limits, including a pre-IO GET budget (§8.2, §14, §15). | Proposed |

---

## 4. Background: Today's Downsample Path

```mermaid
flowchart LR
  RC[(Raw Cassandra)] -->|every 6h<br/>token-range splits| DJ[DownsamplerMain<br/>chunks]
  RC -->|every 6h<br/>per shard| IJ[DSIndexJobMain<br/>part keys]
  DJ --> DSC[(DS Cassandra keyspace)]
  IJ --> DSC
  DSC -->|bootstrap| SH[DownsampledTimeSeriesShard<br/>Lucene index]
  RC -->|refresh: pks_by_update_time| SH
  SH -->|per-series readRawPartitions<br/>parallelism 30| DSC
```

Facts that shape this design (citations in Appendix B):
- **Index and lookup.**
  - `DownsampledTimeSeriesShard` hard-codes `PartKeyLuceneIndex`.
  - `lookupPartitions` loads every matching `PartKeyLuceneIndexRecord` onto the heap.
  - Limits are size estimates: `timeSeriesScanned` = 1M, `timeSeriesSamplesScannedBytes` = 300 MB, and
    `rawScannedBytes` = 200 MB in `RawDataRangeVector`.
- **Chunk reads.** `scanPartitions` does one Cassandra read per series. Resolution choice: the finest
  resolution whose TTL covers the query start.
- **Shards and hashes (raw ingestion; the DS store does not reuse these, §7.1).**
  - Raw ingestion uses 256 shards, and every query fans out to all of them. Production runs with spread 8
    (the repo default is `spread-default = 1`): `ingestionShard = (shardKeyHash & shardMask) |
    (partitionKeyHash & partMask)`, so the shard comes entirely from `partitionKeyHash`
    (`ShardMapper.scala:93-131`). Per-namespace spread overrides exist but aren't deployed.
  - `shardKeyHash` = hash(`_ws_`, `_ns_`, metric). The metric is omitted when a target schema excludes
    it (`RecordBuilder.scala:308-327`).
  - `partitionKeyHash` has **several inconsistent implementations**:
    - Prometheus input records: `combineHashExcluding` over sorted key/value hashes, excluding `le`
      (`InputRecord.scala:668`);
    - another record type: Scala `tags.hashCode` (`InputRecord.scala:817`);
    - Influx: its own hash (`InfluxRecord.scala:74`);
    - the planner's target-schema path: `RecordBuilder.partitionKeyHash`, which hashes **values only**
      and, without a target schema, iterates an unsorted `Map` (`RecordBuilder.scala:338-357`).
  - With a target schema, the planner routes to a single shard (`SingleClusterPlanner.scala:416`).
  - A Spark job that sees only part keys can't faithfully reproduce these hashes, which is why the DS
    store defines its own (§7.1).
- **Serialization.** `PartLookupResult` is protobuf-serialized (`ProtoConverters.scala:744-768`).
- **Chunk job.** It splits by Cassandra token range (index scan, then `IN` batches of 250) and has no
  notion of shard.

---

## 5. Prior Work: Cortex Parquet Design

```
<tenant>/<blockULID>/  0.labels.parquet  0.chunks.parquet  parquet-converter-mark.json
labels:  l_<label> (one column per label name), s_col_indexes, s_series_hash; sorted by __name__; 1M-row row groups
chunks:  s_data_0..N (8h windows; each cell = re-encoded Prom chunks, all encodings in one blob)
footer:  minT, maxT, data_col_duration_ms
query:   per block → per row group (parallel) → prefilter on page index → dictionary-evaluate pages →
         materialize labels for matched rows → read only overlapping s_data_N pages (10 KiB coalescing)
```

**Cortex parallel query execution.** The query frontend parallelizes in two independent ways, and
`dynamic_query_splits` can combine them under a cap on total pieces (`max_shards_per_query`):

| Mechanism | Config (default) | How a piece selects data | Citation |
|---|---|---|---|
| Split by time | `split_queries_by_interval` (`0s`, off; docs recommend multiples of 24h) | Each piece covers one interval, typically one daily block | `pkg/querier/tripperware/queryrange/query_range_middlewares.go:41` |
| Split by hash ("vertical sharding") | `query_vertical_shard_size` (`0`, off; **experimental**). Only queries the analyzer marks shardable (aggregations with `by`/`without`). | A series belongs to shard *i* if `xxhash(grouping labels of the query) % N == i` | `pkg/util/validation/limits.go:201`, `pkg/querier/tripperware/shard_by.go:40-108`, Thanos `storepb/shard_info.go:39-56` |

- **The vertical-sharding hash depends on the query's grouping labels.** The frontend merges shard results
  by concatenating them, so every series of a `sum by (job)` group must land in the same shard. A
  per-query hash can't be built into the file layout.
- **In the Parquet path, the shard filter runs after label materialization.** The querier strips the
  shard matcher (`pkg/querier/parquet_queryable.go:495`) and applies it as a
  `MaterializedLabelsFilter` (`:670-688`).
- **So each of N vertical shards repeats the whole label phase** (filter plus label materialization of
  every matched series), then keeps 1/N of the series. Rows are sorted by labels rather than by hash, so
  a shard's series are scattered across the metric's chunk pages, and each shard fetches nearly all of
  them.

FiloDB merges partial aggregates from every leaf (its existing map-reduce aggregation), so any fixed
partitioning is correct. That lets it fix the hash at write time and sort on it, which keeps each
shard's slice contiguous (§7, X16).

---

## 6. Deviations From Cortex

| # | Cortex | FiloDB | Why |
|---|---|---|---|
| X1 | Files per tenant block | Files per (day, ws, ns); small namespaces packed per ws | ws/ns pruning by path and manifest; delete by prefix |
| X2 | One column per label name | Standard + **top X** (100) + `always-columnar` + **overflow map** | Bounded footers; no series dropped |
| X3 | `s_series_hash` | `s_coloc_hash` (64-bit `SeriesHashing` v1) + `s_bucket` + `s_schema`; part key rebuilt | Query sharding, target-schema routing, later re-sharding |
| X4 | One blob per window (all encodings) | **Same idea**: one combined cell per window holding FiloDB `BinaryVector`s for all of the series' columns (D20) | One GET per window per slice |
| X5 | 8h windows, 4 columns per 24h (the 4th is an inclusive-loop artifact covering only `maxT`) | **3 × 8h half-open windows** by default (same 8h duration, no near-empty 4th column), configurable per resolution, chunks cut at boundaries | Same window duration as Cortex; one fewer GET per full day |
| X6 | One chunks file | One per resolution | Per-resolution TTL and IO isolation |
| X7 | zstd + DELTA_LENGTH | PLAIN, uncompressed by default; zstd optional (D21) | Vectors are already compressed; zero-copy when uncompressed |
| X8 | Bloom filter written, not read | Written **and read** | Skip row groups and files |
| X9 | 3 footer keys | Rich FiloDB footer KV | Fail-fast, pruning, routing metadata |
| X10 | Bucket index; HEAD + tail GET per open | Per-day manifest + tail pack with exact offsets | Bootstrap in ~2 GETs per day |
| X11 | 10 KiB coalescing gap | 1 MiB gap, 16 MiB cap | S3 latency dominates |
| X12 | Filter IO not charged to limits | All bytes read charged (cache or S3) | Bounds runaway queries |
| X13 | Whole shard result in memory | Streaming per series, bounded budget | Memory |
| X14 | Stateless queriers | Shard ownership for cache affinity, but **any pod can serve any range** | Locality plus elasticity |
| X15 | Schema computed from the TSDB index | Computed from **part keys** (stats pass) before any chunk is read | Same principle |
| X16 | Vertical sharding (experimental, off by default): a per-query hash of grouping labels, applied after label materialization, so every shard repeats the label phase and reads scattered chunk pages | **Fixed write-time hash bucket in the sort key**: each shard reads only its contiguous slice of label *and* chunk pages. Partial aggregates merge across leaves, so no query-dependent hash is needed. | ~1/N label IO per shard, with no repeated label phase. Chunk bytes: exactly the matched rows' cells, via per-row offsets (D25). |
| X17 | Chunk reads at page granularity | **Per-row cell offsets** in the labels file (D25) | Exact byte ranges for any slice or filter, independent of page boundaries and N |
| X18 | Shared memcached caches of 16 KiB file subranges, one network hop per lookup | **Local-disk segment cache per pod** (D26), partitioned by shard affinity | Disk-priced capacity (hundreds of GiB per pod), no network hop on hits, no cache cluster to run |

---

## 7. Query Sharding: Hash Buckets, Decoupled From Ingestion Shards

### 7.1 Principle

- The **raw cluster** keeps 256 ingestion shards. The **downsample cluster** has its own **N query
  shards** (default 32) and its own pod count.
- No shard number is stored in the data. Every row carries a **colocation hash** and a **bucket**
  derived from it, which places the row in a fixed bucket space.
- **The DS store owns its hash.** The gateway's ingestion hashes are not reused, reproduced or checked
  (§4 lists their inconsistencies). The colocation hash is a new, forward-looking function, shared only
  by the two components whose agreement correctness depends on:
  - the Spark job, which stores it;
  - the DS planner, which recomputes it for target-schema routing.

  Both live in `filodb.core.sharding.SeriesHashing`. The data never depends on the raw topology or on
  the gateway's hash code.

**`SeriesHashing` v1 specification** (frozen per version; checked-in test vectors)

```
input:  the series' labels L, including _ws_, _ns_ and the metric under the dataset's metric column name
        the target schema T effective for (ws, ns) on the day (time-versioned config, as today)

colocLabels(L) =
  if T non-empty and L contains every label of K = {_ws_, _ns_} ∪ T :  K
  else                                                             :  keys(L) − excludedLabels   // default {le}

canonical(S) = concat over k in S, sorted by unsigned UTF-8 bytes of k:
                 uvarint(len(k)) ‖ k ‖ uvarint(len(v)) ‖ v          // v = L(k) as UTF-8

colocHash = XXH64(canonical(colocLabels(L)), seed = 0x46494C4F44535631)   // "FILODSV1"
bucket    = colocHash >>> (64 − B)                                         // B = 8 → 256 buckets
```

- **What it fixes, compared with the ingestion hashes:**
  - **Keys and values** are both hashed, so `{a="x"}` and `{b="x"}` differ.
  - **Canonical order**: sorted by key bytes, with no dependence on `Map` iteration order or the Scala
    version.
  - **Unambiguous encoding**: length-prefixed, so no two label sets serialize to the same bytes.
  - **One function for every input format** (Prometheus, Influx, histograms). It works from the part
    key, so the job can compute it from part keys alone.
  - **64 bits**, well mixed, so the top B bits are directly usable and no extra finalizer is needed.
  - **Language-independent**: XXH64 is already on the classpath (`BinaryRegion.hasher64`, lz4-java),
    and Rust and Python tools can reimplement it from this spec.
- **Colocation semantics** (the only behavior carried over from raw):
  - **Target schema**: series with equal values for `{_ws_, _ns_} ∪ T` share a bucket, so they land on
    the same query shard for every N. Joins and aggregations across those series then need no shuffle.
    The metric is part of the key only if T lists it, so a target schema without the metric colocates
    different metrics of the same resource.
  - **Histogram buckets**: without a target schema, `le` is excluded, so all buckets of a Prometheus
    histogram share a bucket and leaf-level `histogram_quantile` stays correct. `excludedLabels` is
    dataset config, recorded per file.
- **Versioning.** `filodb.hash.version` (footer) and `DayManifest.hashVersion` record the function
  version. A future v2 applies to new days only. The planner handles a version change inside a query
  range the same way as a target-schema change (§7.5): it splits in time and stitches.

### 7.2 Layout: bucket inside the metric run

```
sort key: (ws, ns, metric, bucket, canonicalLabels)

file:  … | metric = http_requests ──────────────────────────────────────────────────── | metric = latency … |
            bucket: 0 0 0 1 1 2 … 7 | 8 8 9 … 15 | … | 248 249 … 255                       0 0 1 … 255
                    └ q-shard 0 ──┘└ q-shard 1 ┘     └─ q-shard 31 ─┘                        (N = 32: 8 buckets/shard)
            within a bucket: rows sorted by canonical labels (keeps label compression and dictionary locality)
```

- Query shard *k* of N (N = 2^n ≤ 2^B) owns buckets `[k·2^(B−n), (k+1)·2^(B−n))`. That is **one
  contiguous row range per metric run**, in the labels file and in every chunks file, because the rows
  are aligned.
- **Changing N** is a planner and cluster configuration change. No data is rewritten.
- If N > 2^B for some file (old files with a smaller B), shards share buckets. The reader then adds a
  per-row check on the next bits of `s_coloc_hash` within the shared bucket. That is slower but correct.
  B is recorded per file.

### 7.3 Finding a shard's slice (no per-row hashing)

For each file and each metric run that survives pruning:
1. **Metric run rows.** Use the metric dictionary, the column index and binary search on `l__metric_`,
   which is sorted inside a ws/ns. This gives `[runFrom, runTo)`.
2. **Bucket range inside the run.**
   - Read `s_bucket` pages for `[runFrom, runTo)`. They are tiny: a sorted INT16 column RLE-encodes to
     at most 2^B runs per metric, usually already in the local label cache.
   - Binary search for `[bucketLo, bucketHi)`, giving `[rowFrom, rowTo)`.
   - The cost is O(log rows) per run.
3. **Evaluate the remaining label filters, and later fetch chunks, only within `[rowFrom, rowTo)`.**
   Label page pruning comes from the offset index. Chunk byte ranges come from the matched rows'
   `s_off_*`/`s_len_*` values (D25), so the chunk fetch doesn't depend on where chunk pages begin.

Without the bucket in the sort key, every shard would read all of a run's label pages and evaluate a hash
per row. Its rows would also be scattered across every chunk page, so every shard would fetch every page.
Sorting by bucket turns that into a 1/N slice.

### 7.4 Fan-out and leaf routing

```
leaf i (0 ≤ i < N) covers query shard i  →  buckets [i·2^(B−n), (i+1)·2^(B−n))  →  executes on shard i's owner
```

```mermaid
flowchart TB
  Q[query] --> L0[leaf 0: buckets 0-7 → shard 0]
  Q --> L1[leaf 1: buckets 8-15 → shard 1]
  Q --> L31[... leaf 31: buckets 248-255 → shard 31]
```

- **Full fan-out (D23).** Every query goes to all N query shards, as raw queries go to all 256
  ingestion shards today. Per-namespace spread overrides exist in FiloDB but aren't deployed, and the DS
  path doesn't add one in v1. The only narrowing is target-schema single-leaf routing (§7.5).
- **Any pod can read any file.** Shard ownership is only about cache affinity, and ownership and
  failover use `ShardMapper` as today (N shards).
- **Leaf plan.** `MultiSchemaPartitionsExec` gains `bucketRange: Option[(Int, Int)]`, serialized in
  `ProtoConverters`, with the executing shard as its `shard`. The Cassandra path ignores the field. A
  range wider than one shard is allowed, which leaves room for range-aware fan-out later (O-16).

### 7.5 Target schema

- **Single-leaf routing.** When a query pins every label of `{_ws_, _ns_} ∪ T` with Equals, the
  planner:
  1. builds those labels from the filters and computes `colocHash` and the bucket with `SeriesHashing`,
     using the hash version recorded for the days in range;
  2. dispatches **one leaf** covering that bucket's shard.

  This is the DS analogue of `SingleClusterPlanner.scala:416`.
- **Record the target schema per day.** Target schemas are time-versioned config. The Spark job loads the
  same target-schema provider as the planner, and records per (ws, ns) per day the target-schema labels
  and version it used (`NsEntry.targetSchema`, footer `filodb.target.schema`).
- **A target-schema change inside a query's range.** A series' `colocHash`, and so its bucket, can
  differ between days. That would split the series across leaves: two range vectors with the same key,
  and wrong window results at the boundary.
  - Fix: the planner **splits the query in time at each change point** that falls inside the range. The
    same applies to a hash-version change (§7.1). Within each segment all days share one bucketing, so
    each segment is planned normally, and the segments are **stitched** with `StitchRvsExec`, with
    lookback handled as `LongTimeRangePlanner` already does for the raw/DS boundary.
  - Changes are rare, so this costs little.
  - **To verify:** how the raw cluster handles the same case today (O-13). If it already has a
    mechanism, reuse it.
- **Known risk: bucket skew.** Colocation is the point of a target schema, so every series sharing
  `{_ws_, _ns_} ∪ T` values is in one bucket. A coarse target schema on a large metric puts all of it on
  one query shard, however large N is. The bucket-size histogram tracks this (O-15).

### 7.6 Choosing N (D18: N = 32, B = 8)

| N (with 32 pods) | GETs per query | Compute parallelism for one large query | Notes |
|---|---|---|---|
| 16 | lowest | 16 leaves | Slow for huge metrics |
| **32** (proposed) | low (≈ 8× fewer than 256) | 32 leaves (1 per pod) plus intra-leaf parallelism | Good default for < 1 QPS sustained, 5–10 QPS peaks |
| 64–128 | 2–4× N=32 | 64–128 leaves | Use if large-query latency is CPU-bound |

- **Intra-leaf CPU parallelism** (§12.4): a leaf with a large slice processes assembled series in
  parallel (`mapParallelUnordered` over `RawDataRangeVector`s before the per-RV transformers). This
  compensates for fewer leaves without adding GETs.
- **Decided:** start at N = 32 with B = 8. N can be raised to 256 later (or lowered) without rewriting
  data. Raising B for new days allows more.

---

## 8. Storage Layout

### 8.1 Bucket, prefixes, files

```
s3://filodb-ds-<cell>-<region>/<root>/<dataset>/            (one bucket per region, D5)
└── day=2026-11-27/                                          ← delete-by-time = delete this prefix
    ├── _manifest/
    │   ├── CURRENT                                          {"generation":"g-01JDX…", "previous":…}
    │   └── g-01JDX…/
    │       ├── manifest.pb.zst                              all (ws, ns, part) entries, sectioned by ws
    │       ├── tails.bin                                    every file's metadata tail, ws-ordered
    │       └── _SUCCESS
    ├── ws=acme/
    │   ├── ns=checkout/                                     LARGE namespace → own files
    │   │   ├── g-01JDX…-p000.labels.parquet
    │   │   ├── g-01JDX…-p000.chunks.1m.parquet
    │   │   ├── g-01JDX…-p000.chunks.5m.parquet
    │   │   └── g-01JDX…-p001.labels.parquet …               spill part (size caps), split at metric boundaries
    │   └── _packed/                                         SMALL namespaces of ws=acme → shared files
    │       ├── g-01JDX…-p000.labels.parquet                 sorted ns, metric, bucket, labels
    │       └── g-01JDX…-p000.chunks.{1m,5m}.parquet
    ├── ws=globex/ …
    └── _rejects/g-01JDX…/part-*.json.zst
```

- **No shard in paths or files.** Every file contains all 2^B buckets.
- **Packing is per workspace.** A single-ws leaf never reads another ws's bytes, and deleting a ws is a
  prefix delete.
- **Paths use URL-safe escaping of ws/ns values.** Paths are never parsed for data.
- **Generation in names**, so files are immutable. Readers only follow `CURRENT` → manifest.

### 8.2 Retention

- **TTLs are configuration (D28).** Each resolution's TTL comes from the dataset's downsample config
  (`ttls`, today 30 days for 1m and 183 days for 5m). Nothing in the format, layout or reader assumes a
  particular retention:
  - **Extending a TTL** (e.g. 5m to 2 years) is a config change. The retention job stops deleting those
    days, and the reader's resolution choice uses the new TTL.
  - **Shortening a TTL** makes the retention job delete the newly expired days or resolution files.
  - **Adding a resolution** (e.g. 1h for multi-year ranges) applies to new days. Older days can be
    backfilled by a rollup job that reads the existing 5m files from S3; raw data isn't needed. A
    resolution is only selected for ranges where it exists (its effective TTL starts at its first day).
  - What scales with retention, and how it is bounded, is in §11.2 (metadata), §14 (limits) and §15
    (long-range cost).
- **Day expiry.** Delete `day=D/` once D is older than the longest-retained resolution.
- **Shorter resolutions** (e.g. `chunks.1m` at 30d): an S3 lifecycle rule filtered by object tag
  `res=1m`, or the retention job where tag filters aren't available (O-2).
- **Old generations** are deleted after `generation-gc-grace` (24h).
- **Readers never select an expired resolution.** Resolution choice is TTL-based.

### 8.3 Manifest and tail pack (per day)

```mermaid
flowchart LR
  C[CURRENT<br/>day=D] --> M[manifest.pb.zst<br/>ws sections → ns entries]
  M -->|entry: paths, row ranges,<br/>stats, target schema,<br/>offsets into tail pack| T[tails.bin<br/>ws-ordered metadata tails]
  T -->|footer + column index +<br/>offset index + bloom| F1[labels tail]
  T --> F2[chunks.1m tail]
  T --> F3[chunks.5m tail]
```

```protobuf
message NsEntry {
  string ws = 1; string ns = 2; uint32 part = 3; bool packed = 4;
  string labelsPath = 5; map<string,string> chunksPaths = 6;                 // res -> path
  FileTail labelsTail = 7; map<string, FileTail> chunksTails = 8;           // {fileSize, tailOffset, tailLength, packOffset}
  uint64 rowStart = 9; uint64 rowCount = 10; uint32 rgStart = 11; uint32 rgCount = 12;   // within packed file
  bytes metricMin = 13; bytes metricMax = 14; uint64 minTs = 15; uint64 maxTs = 16;
  map<string, uint64> samplesPerRes = 17; map<string, uint64> chunkBytesPerRes = 18;
  TargetSchema targetSchema = 19;                                            // labels + version used this day (§7.5)
}
message WsSection { string ws = 1; uint32 firstEntry = 2; uint32 numEntries = 3;
                    uint64 tailPackOffset = 4; uint64 tailPackLength = 5; }
message DayManifest {
  string dataset = 1; string day = 2; string generation = 3; uint32 formatVersion = 4;
  uint32 bucketBits = 5; map<string, WindowConfig> windowsPerRes = 6; string cellLayout = 7;   // "combined" (v1); kept for format evolution
  uint32 hashVersion = 10; repeated string hashExcludedLabels = 11;                           // SeriesHashing (§7.1)
  repeated WsSection wsSections = 8; repeated NsEntry entries = 9;
}
```

- **One manifest and one tail pack per day per cell.** Every pod caches all of them, since every file
  holds every bucket.
- A single-ws query binary-searches the ws section. `WsSection` offsets allow ws-only range reads of the
  tail pack when refreshing lazily.

### 8.4 Commit protocol (atomic per day)

```mermaid
sequenceDiagram
  participant D as Spark driver
  participant T as Spark tasks
  participant S3
  participant R as DS shards (readers)
  D->>D: generation G = new ULID
  T->>S3: PUT parquet files under G (multipart, tagged)
  T-->>D: per-file metadata + tail bytes
  D->>S3: PUT G/manifest.pb.zst, G/tails.bin, G/_SUCCESS
  D->>S3: PUT day=D/_manifest/CURRENT {generation: G, previous: G_old}  ← commit point
  R->>S3: periodic GET CURRENT (last N days)
  R->>S3: on change: GET manifest + tail pack, swap day atomically
  Note over R: queries pin the generation they saw<br/>G_old deleted after the GC grace period
```

S3 has strong read-after-write consistency, so `CURRENT` flips atomically. Cache keys include the
generation.

---

## 9. File Formats

### 9.1 Labels file (`*.labels.parquet`)

| Column | Type | Rep | Encoding | Compr. | Stats | Bloom | Purpose |
|---|---|---|---|---|---|---|---|
| `l__ws_` | UTF8 | REQ | RLE_DICT | zstd | ✓ | | Constant within ws |
| `l__ns_` | UTF8 | REQ | RLE_DICT | zstd | ✓ | | Constant in own files |
| `l__metric_` | UTF8 | REQ | RLE_DICT | zstd | ✓ (64 B) | ✓ | Sort key |
| `s_bucket` | INT32 (logical INT16) | REQ | RLE_DICT | zstd | ✓ | | `s_coloc_hash >>> (64−B)`. Sorted within a metric run, so ≈ 0 bytes. Slice directory (§7.3). |
| `s_coloc_hash` | INT64 | REQ | PLAIN | zstd | ✗ | | `SeriesHashing` v1 colocation hash (§7.1). Used for the per-row fallback when N > 2^B and for future re-bucketing. |
| `l_<label>` × (top X ∪ always-columnar) | UTF8 | OPT | RLE_DICT | zstd | ✓ | if NDV ≥ `bloom-min-ndv` | Dedicated labels |
| `l__other` | **MAP\<UTF8,UTF8\>** (D19) | OPT | RLE_DICT on key and value | zstd | ✗ | ✓ value (and key) | Overflow labels |
| `s_col_indexes` | BYTE_ARRAY bitmap | REQ | RLE_DICT (falls back to PLAIN) | zstd | ✗ | | Bit *i* set means dedicated column *i* is present. Decides which columns to read and which fields go into the part key. |
| `s_schema` | INT32 | REQ | RLE_DICT | zstd | ✓ | | Downsample schema ID |
| `s_min_ts`, `s_max_ts` | INT64 | REQ | DELTA_BINARY_PACKED | zstd | ✓ | | First and last sample in the day |
| `s_n_<res>_<w>` | INT32 | REQ | DELTA_BINARY_PACKED | zstd | ✗ | | Sample count per resolution and window; columns generated from each resolution's window config |
| `s_off_<res>_<w>` | INT64 | REQ | DELTA_BINARY_PACKED | zstd | ✗ | | **Cell offset (D25):** absolute byte position, in `chunks.<res>`, of the row's `c_<w>` value (its 4-byte length prefix). For a null cell, the position of the next cell, which keeps the column monotonic within a page. |
| `s_len_<res>_<w>` | INT32 | REQ | DELTA_BINARY_PACKED | zstd | ✗ | | **Cell length (D25):** bytes of the cell excluding the prefix; 0 for a null cell. The fetch range is `[off, off + 4 + len)`. |

**Part key reconstruction** (not stored):
```
partKey = RecordBuilder.partKeyFromLabels(s_schema, l__metric_,
            { l__ws_, l__ns_ } ∪ { dedicated[i] : bit i in s_col_indexes } ∪ l__other)
```
- The writer verifies that the rebuilt key is byte-identical to the original for every row (§10.4).

**Overflow map (D19).** A standard Parquet `MAP` (`key_value` repeated group with `key` and `value` leaf
columns), dictionary-encoded on both leaves, with a bloom filter on `value` (and `key`). Tools such as
Spark, DuckDB and Trino read it natively. Filters on overflow labels are evaluated after the
ws/ns/metric/bucket narrowing (§11.4).

**Per-row cell offsets (D25).** Inside a Parquet page, a row's cell can only be found by reading the
page from its start: the definition levels say which rows are null, and the PLAIN length prefixes have
to be summed. Without help, a leaf whose slice starts mid-page downloads the page prefix, and with
small slices many leaves download the same pages. `s_off_*`/`s_len_*` record where every cell is, so:
- a leaf fetches **exactly** its matched rows' cells, coalesced by `RangePlanner` (§12.2), for any N
  and any metric size;
- a selective filter (e.g. 3 of a slice's 60 rows) fetches only those 3 cells;
- the pre-IO byte check G4 is exact (§14).

The leaf reads these columns only for its matched rows, in the same label-phase reads it already does.
Delta encoding keeps them to a few bytes per row. Labels files stay readable by any Parquet tool; the
offsets are plain integer columns.

**Applies to uncompressed cells only.** With `data-compression = zstd` (D21) the offset columns are
omitted (`filodb.cell.offsets = false`), and the reader falls back to reading whole pages through the
offset index.

### 9.2 Chunks file (`*.chunks.<res>.parquet`): combined cell (D20)

Row *i* is the same series as row *i* of the labels file. The row groups have identical row counts.

| Column | Type | Rep | Encoding | Compression | Stats | Content |
|---|---|---|---|---|---|---|
| `c_<w>` for `w` in `0 until windowCount` | BYTE_ARRAY | OPT | PLAIN | **none** (default), `zstd` (option) | off | **All FiloDB chunk columns of the series for window `w`**: k chunk records, each `[info 28 B][vector₀][vector₁]…[vector_{m−1}]`, with vectors in the row schema's column order (`s_schema`). Null if no data in the window. |

- **One GET per window per slice.** Parquet stores each column contiguously in a row group. Putting all
  of a series' FiloDB columns in one Parquet column means a leaf's slice of a window is one contiguous
  byte range, located exactly by the per-row offsets (D25). Per-column cells would need one range per
  FiloDB column.
- **Bytes.** A query reads every column of the series' schema for the windows it touches (e.g.
  `ds-gauge`: 6 vectors where 2–3 are needed). Within a coalesced range this costs far less than extra
  S3 requests. Unwanted vectors are skipped by their length word without copying or decoding.
- **Schema independence.** The cell is self-describing via `s_schema`, so files hold any mix of schemas
  with no value-column union and no type-collision handling.
- **Compression (D21).**
  - Default **uncompressed**: FiloDB vectors are already delta, delta-delta or NibblePack encoded.
    Uncompressed pages allow **zero-copy** `ByteBuffer.slice()`s straight into `RawChunkSet`.
  - `data-compression = zstd` is a per-dataset option, useful if a schema family (e.g. histograms)
    compresses well. It costs one page decompression into a pooled buffer before slicing, and the reader
    handles both.
  - The codec is recorded per column chunk by Parquet; `filodb.data.compression` is in the footer for
    observability.

```
              labels.parquet                         chunks.1m.parquet (windowCount = 3)              chunks.5m.parquet (windowCount = 3)
           ┌──────────────────────────────┐        ┌───────────────────────────────────────────┐    ┌──────────────────────────┐
 row group │ ws ns metric bucket hashes …  │  ⇔     │ c_0         c_1         c_2                 │ ⇔  │ c_0    c_1    c_2        │
    0      │ row 0 … row 99,999            │        │ each cell: [info|ts|min|max|sum|cnt|avg]×k  │    │                          │
 row group │ row 100,000 …                 │  ⇔     │ …                                          │ ⇔  │ …                        │
    1      └──────────────────────────────┘        └───────────────────────────────────────────┘    └──────────────────────────┘
           [col idx][off idx][bloom][footer]        [col idx][off idx][footer]                         [col idx][off idx][footer]
              00:00–08:00 → c_0   08:00–16:00 → c_1   16:00–24:00 → c_2   (UTC)
```

### 9.3 Configurable time windows (D8)

Windows are configured per resolution: `windowDuration = 24h / windowCount`, and the count must divide
24h.

```
window-count = 1   |←──────────────────────── 24h ────────────────────────→|          c_0
window-count = 3   |←──── 8h ────→|←──── 8h ────→|←──── 8h ────→|                     c_0..c_2   ← DEFAULT (D22)
window-count = 4   |←── 6h ──→|←── 6h ──→|←── 6h ──→|←── 6h ──→|                  c_0..c_3
window-count = 6   |← 4h →|← 4h →|← 4h →|← 4h →|← 4h →|← 4h →|                        c_0..c_5
                   00:00 UTC                                         24:00 UTC
```

**Rules that keep the code decoupled from the count:**
- `w = floor((ts − dayStart) / windowDuration)`, with every value read from the footer.
- Column names are generated, and readers never hard-code a range.
- A count change is config-only and applies to new days. Days with different counts mix transparently in
  one query.
- The chunk cutter splits at window boundaries and at `max-chunk-rows` (default
  `ceil(windowDuration/res)+1`, capped at 2,000), so a cell holds k ≥ 1 chunks.

**Default: 3 windows (8h), D22.** This uses the same 8h window duration as Cortex. Cortex ends up with 4
columns per 24h because its loop is inclusive and the 4th column covers only `maxT`; ours are half-open,
so a day has exactly 3. Windows are configurable per resolution (any divisor of 24h), and old and new
counts mix transparently.

| Window count | Pros | Cons |
|---|---|---|
| 1 | 1 GET per series-slice per day | Over-reads up to 24× for short ranges |
| **3 (default)** | Short-range queries read at most ⅓ of a day per edge; same 8h windows as Cortex | **A full-day read touches 3 column chunks, so 3 GETs per file per leaf per day** (§18.4) |
| 4–24 | Finer pruning | More GETs for long ranges, larger footers |

`max-chunk-rows` defaults to `ceil(8h / res) + 1`: 481 for 1m, 97 for 5m.

### 9.4 Sort order

`SeriesOrdering` is shared by the writer, the reader and future merge jobs:
```
(_ws_, _ns_, _metric_, bucket, canonicalLabelBytes)      // unsigned byte compare
```
- It is total and deterministic.
- There are **no secondary sort labels**. They would fragment each shard's slice into one range per
  label value.
- Within a bucket, rows stay in label order, which keeps compression and dictionary locality.
- The order is stable across days for a series as long as its `colocHash` is stable. A target-schema
  change is the only exception, and it is handled by the time split in §7.5.

### 9.5 Row groups, pages, footer metadata

| Parameter | Labels | Chunks |
|---|---|---|
| Rows per row group | Same as chunks (aligned) | Planned so the largest resolution's row group ≈ 128 MiB, at most 1M rows |
| Page target | 16 KiB; row limit 2k for filter columns (metric, `s_bucket`, hot dedicated labels), 20k for sparse columns, to bound the offset index size. `s_off_*`/`s_len_*` use the 16 KiB target with no row limit. | 1 MiB, ≤ 2k rows (page boundaries don't affect fetch precision, D25) |
| Dictionary page max | 1 MiB (4 MiB `l__other`) | n/a |
| Page checksums | on | on |

**Footer KV** (every file):

| Group | Keys |
|---|---|
| Format and identity | `filodb.format.version`, `filodb.dataset`, `filodb.generation`, `filodb.writer` |
| Time | `filodb.day.start.ms`, `filodb.day.end.ms`, `filodb.windows` (per resolution), `filodb.resolutions` |
| Layout | `filodb.bucket.bits`, `filodb.hash.version` (`1`), `filodb.hash.excluded.labels`, `filodb.cell.layout` (`combined`; reserved for evolution), `filodb.cell.offsets` (D25), `filodb.data.compression`, `filodb.sort.columns` |
| Rows | `filodb.labels.row.count` (labels and chunks asserted equal), `filodb.ns` (`[{ws, ns, rowStart, rowCount, rgStart, rgCount}]`) |
| Labels and schema | `filodb.target.schema` (per ns), `filodb.label.catalog` (dedicated in ordinal order, with counts and NDV; overflow names with counts), `filodb.schemas` |
| Stats and lineage | `filodb.samples.total`, `filodb.chunk.bytes.total`, `filodb.lineage` |

### 9.6 Metadata tail

parquet-java writes `[row groups][column indexes][offset indexes][bloom filters][footer][len][PAR1]`. The
writer records `tailOffset`, `tailLength` and `fileSize`, and copies the tail into the day's tail pack.

**Risk R1:** verify this ordering in parquet-java 1.15.x (Spark 4).

### 9.7 Evolution

Files are self-describing: dedicated labels, window config, bucket bits and cell layout are all per file.
Readers support format versions N and N−1. New cell layouts and vector encodings are added through the
pluggable codecs and decoders in §9.8, for new days only.

### 9.8 Interoperability: pluggable decoders and thin integration layers (D27)

The values in a cell are FiloDB `BinaryVector`s (D1, D20), which no engine reads natively. Instead of
changing the storage format, the design puts all format knowledge in one **shared reader library**
with **pluggable decoders**, and keeps each engine integration a thin adapter.

```
 engine connectors (thin)    DataFusion TableProvider │ Spark DataSource V2 │ Trino connector │ Flink source │ FiloDB leaf
                             ── discovery, splits, filter pushdown, Arrow hand-off; no format logic ──
 shared reader library       manifest → files → row ranges; label filters (§11.4); row-aligned labels ⇔ chunks join;
                             range fetch through the segment cache (§17) or direct
 cell codec (pluggable)      keyed by footer filodb.cell.layout + version; v1 "combined": [info][vector₀]…[vectorₘ₋₁] × k
 vector decoders (pluggable) keyed by the BinaryVector wire-format header (major type, subtype):
                             delta-delta longs, NibblePack doubles, ints, histograms (2D-delta, section-delta, exponential) …
                                                               ▼
                             Arrow arrays (external engines, Flight)   or   RawChunkSet zero-copy (FiloDB query path)
```

**Contracts**
- **`CellCodec`** splits a cell into chunk records and, per record, the byte slice of each vector, in
  the column order of the row's schema (`s_schema`). It is chosen by `filodb.cell.layout` and its
  version, so a new layout is a new codec registered for new days.
- **`VectorDecoder`** decodes one vector's bytes into an Arrow array (`Timestamp`/`Int64`/`Float64` for
  primitives; for histograms a struct of bucket scheme plus a list of counts, O-21). It is chosen by the
  2-byte wire-format header that every `BinaryVector` already carries
  (`core/src/main/scala/filodb.memory/format/WireFormat.scala`). An unknown header fails with an error
  naming the encoding; it never yields wrong data.
- **Self-describing schemas.** The footer's `filodb.schemas` holds, per schema ID, the column names and
  types, so an external reader needs no FiloDB config to know what a cell contains.
- **Registration.** Java uses `ServiceLoader`; Rust uses a static registry in the decoder crate. A new
  encoding ships as a new decoder in both, and old readers reject it clearly (REQ-3).
- **FiloDB's own query path** uses the same cell codec but keeps its native zero-copy readers
  (`RawChunkSet`, §12.3). Arrow decoding is only for external engines and Arrow Flight, so the PromQL
  path doesn't regress.

**Reference implementations**
- **Java:** wraps the existing `BinaryVector` readers. Used by Spark, Trino and Flink connectors, and by
  leaves that return Arrow batches over Flight.
- **Rust:** a new crate under `core/src/rust`, for DataFusion, with Python (pyarrow) bindings. Differential
  tests against the Java decoders on every encoding.

**What the reader library exposes**
- `listSplits(dataset, timeRange, ws/ns filters)` → splits of `(day, file set, row range)`, aligned to
  bucket ranges, so engines get parallelism without knowing the layout.
- `read(split, labelFilters, columns)` → Arrow batches in two shapes:
  - **series:** `ws`, `ns`, `metric`, `labels: map<string,string>` (dedicated and overflow merged), `schema`,
    `coloc_hash`, `min_ts`, `max_ts`;
  - **samples, one table per schema** (e.g. `ds-gauge`: `timestamp, min, max, sum, count, avg`), keyed by
    series. Different schemas have different value columns (REQ-11), so a table per schema avoids a sparse
    union; a new schema is a new table.
- Pushdown: ws, ns, metric and label Equals/In/regex, and the time range (windows and `s_min_ts`/`s_max_ts`).

**What a connector does** (and nothing more): map the engine's table and split API onto `listSplits`,
pass pushdown filters, and hand over Arrow batches — natively in DataFusion, through
`ArrowColumnVector` in Spark, and through Arrow-to-page and Arrow-to-`RowData` adapters in Trino and
Flink. It contains no file-format or decoding logic, so format changes never touch connectors.

**Trade-off.** External engines pay decode CPU on every read, which suits batch analytics. The PromQL
path keeps the combined cells and exact offsets (D20, D25). Table discovery goes through FiloDB
manifests; a catalog facade (e.g. Iceberg) is open (O-22), because Iceberg can't express two
row-aligned files as one table.

---

## 10. Writer: Daily Spark Job

### 10.1 Pipeline

```mermaid
flowchart TB
  subgraph S1["Stage 1 - index scan (map, per token split)"]
    A1[scan ingestion_time_index<br/>for day D] --> A2[distinct part keys]
    A2 --> A3[decode labels, schema, ws, ns, metric<br/>colocHash via SeriesHashing with target schema of D<br/>bucket = top B bits of colocHash<br/>allow/block + per-series guardrails]
  end
  subgraph S2["Stage 2 - plan (reduce on part keys only)"]
    B1[group by ws, ns:<br/>series count, label-name counts,<br/>schemas, metric distribution] --> B2[file plan: own vs packed per ws,<br/>spill parts at metric boundaries,<br/>top-X labels, bloom columns,<br/>rows per row group]
  end
  subgraph S3s["Stage 3 - shuffle + sort part keys (small)"]
    C1[repartitionAndSortWithinPartitions<br/>by fileKey, then ws, ns, metric, bucket, labels]
  end
  subgraph S4["Stage 4 - read, downsample, write (per task, sorted order)"]
    D1[next block of sorted part keys] --> D2[token-aware IN batches<br/>read raw chunks for day D]
    D2 --> D3[downsample all resolutions<br/>cut chunks at window boundaries]
    D3 --> D4[append in sorted order to aligned writers:<br/>labels + chunks per res]
    D4 --> D1
    D4 --> D5[close file set → local disk → multipart upload<br/>return tail bytes + stats]
  end
  subgraph S5["Stage 5 - commit (driver)"]
    E1[manifest + tail pack] --> E2[_SUCCESS] --> E3[CURRENT swap]
  end
  S1 --> S2 --> S3s --> S4 --> S5
```

Only part keys (~0.2–1 KB each) are shuffled. Raw chunks are read once, by the task that writes them.

### 10.2 Stage 1: index scan

- Uses the existing token-range splits.
- Runs `scanPartKeysByIngestionTimeNoAsync` over `[D − widen, D+1 + widen]`, then removes duplicates.
- For each part key, it decodes the metric, the tags, the schema ID (→ DS schema), ws and ns.
- `colocHash` comes from `SeriesHashing` (§7.1), computed from the part key's labels with the **target
  schema effective for (ws, ns) on day D**. The job loads the same time-versioned target-schema provider
  as the planner.
- `bucket` and `sortKey` are computed from it.
- Allow/block filters and the per-series label guardrails apply here, so rejected series never cost a
  chunk read.

### 10.3 Stage 2: plan (part keys only)

1. **Per (ws, ns):**
   - series count and schema mix;
   - label-name frequencies, capped at 20k names;
   - the metric distribution, for choosing split points.
2. **Size estimate per file and resolution:** the previous day's actual bytes per series from the
   manifest, falling back to config defaults per schema.
3. **File plan:**
   - **Own vs packed.** A namespace gets its own files if `series ≥ own-file-min-series` (default 20k
     per day) or the estimated bytes ≥ 64 MiB. Otherwise it goes to `ws=<ws>/_packed/`.
   - **Spill parts** at metric boundaries when `max-rows-per-file` (2M) or `max-chunk-bytes-per-file`
     (2 GiB) would be exceeded. Each part holds all buckets of its metrics, so query sharding is
     unaffected.
   - **Dedicated columns:** `always-columnar-labels` (plus a per-ws extension) ∪ the **top X = 100** by
     series frequency (ties broken by name). The rest go to `l__other`.
   - **Bloom columns:** the metric, dedicated columns with estimated NDV ≥ 1,000, and the overflow value
     column.
   - **Rows per row group:** `clamp(128 MiB / estBytesPerRow(largest res), 10k, 1M)`.
4. **Broadcast** `FileKey → FileSpec`.

### 10.4 Guardrails in the writer

| Condition | Action |
|---|---|
| More than X label names in a namespace | Normal: extras go to `l__other` |
| `l__other` dictionary over budget | Reduce rows per row group for that file |
| Row or byte caps exceeded | Spill to the next part at a metric boundary |
| Series has > 128 labels, a value > 4 KiB, or > 16 KiB of labels | **Not downsampled.** `ds_series_rejected{reason}` metric plus a `_rejects/` entry. |
| Rebuilt part key ≠ original | Count, sample and write anyway during dual-write vetting; can be made fatal later |
| Bucket skew: a bucket's share of a file's rows far above 1/2^B (typically a coarse target schema, §7.5) | `ds_bucket_skew` metric and a job-report entry; no change to the data |

### 10.5 Stage 4: read, downsample, write

- **Reads.**
  - Process sorted part keys in blocks of 2,000.
  - Group each block into token-aware `IN` batches of 250 and fetch them in parallel.
  - Prefetch the next block. Memory is about 2 blocks of raw series-days (~200 MB).
- **Downsampling.**
  - Reuse `BatchDownsampler` for all resolutions at once.
  - The chunk cutter closes chunks at window boundaries and at `max-chunk-rows`.
  - **Drop series with zero samples on day D.** The widened ingestion-time scan (§10.2) returns series
    whose samples all fall on D−1 or D+1. They get no row. Every written row has data in at least one
    window; empty windows are null cells.
  - Emit cells in the configured layout (§9.2).
- **Writing.**
  - `AlignedParquetFileSetWriter` is built on parquet-java's low-level API. It cuts row groups at the
    same row index in the labels writer and in every chunks writer, which `ParquetWriter` 1.15.2 can't
    do (R3).
  - **Cell offsets (D25).** For each row group, the writer serializes the chunks row groups first, so
    every cell's file position is known, then writes the labels row group with `s_off_*`/`s_len_*`. Both
    are already buffered one row group at a time, so this changes ordering, not memory.
  - Peak memory is about one row group per open writer.
- **Upload.** Write to local disk, then a multipart upload with checksums and tags. Speculative execution
  is off for this stage.

### 10.6 Schedule

- The job runs daily at `D+1 00:00 UTC + 3h`, gated on raw ingestion having caught up.
- The `_ingestion_time_index` TTL (3 days) leaves about 2 days of retry slack. Alert if a day isn't
  committed by `D+1 + 24h`.
- **Freshness.** Day D becomes queryable at about D+1 04:00–06:00 UTC. `latestDownsampleTimestampFn` must
  use the last committed day. Verify raw retention for pre-agg datasets (O-6).
- The daily job runs in object-store partitions and in the dual-write vetting partitions. In vetting
  partitions it runs alongside the unchanged 6-hourly Cassandra DS jobs, which roughly doubles raw
  Cassandra read load for downsampling; stagger the start times. Other existing partitions are untouched.

---

## 11. Reader: ObjectStorePartKeyIndex

### 11.1 Interface (D10)

```mermaid
classDiagram
  class DownsamplePartKeyIndexReader {
    <<trait>>
    +lookup(filters, start, end, bucketRange, limits, qs) Task~IndexLookupResult~
    +labelNames(...) Task~Seq~
    +labelValues(...) Task~Seq~
    +partKeys(...) Task~Seq~
    +readyState IndexReadyState
  }
  class LuceneDownsampleIndexAdapter
  class ObjectStorePartKeyIndex {
    -DayManifestCache manifests
    -TailCache tails
    -SegmentCache segments
    -ObjectStoreClient client
  }
  DownsamplePartKeyIndexReader <|.. LuceneDownsampleIndexAdapter
  DownsamplePartKeyIndexReader <|.. ObjectStorePartKeyIndex
```

`ChunkSource.lookupPartitionsAsync` is added with a default that wraps the sync method.
`MultiSchemaPartitionsExec` and the metadata plans switch to it.

### 11.2 Bootstrap and refresh (D15)

```mermaid
sequenceDiagram
  participant Pod as DS pod (any shards)
  participant Disk as Local disk cache (PVC)
  participant S3
  Pod->>Disk: load cached CURRENT / manifests / tail packs
  loop each day in retention, newest first
    Pod->>S3: GET day=D/_manifest/CURRENT (if missing/stale)
    Pod->>S3: GET G/manifest.pb.zst
    Pod->>S3: GET G/tails.bin
    Pod->>Disk: store
  end
  Note over Pod: ready once all days' manifests are present<br/>a query on a day whose tail pack is missing fetches it on demand
  loop every 10m
    Pod->>S3: GET CURRENT for the last 3 days
    Pod->>S3: on change: GET manifest + tail pack, swap day atomically
  end
```

- Every pod caches **all** days' manifests and tail packs, because every file holds every bucket. That's
  about 366 GETs per pod per bootstrap, and a few GB on disk (§18.3).
- **Metadata scales with configured retention (D28).** At 2 years it is about 1.5k bootstrap GETs and
  12–24 GB of disk per pod. `eager-metadata-days` (default: all) bounds what is loaded at bootstrap;
  older days' manifests and tail packs are fetched on the first query that touches them and kept in a
  disk LRU. The pod is ready once the eager window is present.
- **Heap:** compact manifests plus parsed footers in an LRU bounded by bytes (512 MiB).
- A PVC for the cache directory makes restarts warm.

### 11.3 Query flow (one leaf)

```mermaid
sequenceDiagram
  participant L as Leaf (bucketRange)
  participant Sh as ObjectStoreDS Shard
  participant Ix as ObjectStorePartKeyIndex
  participant C as Caches
  participant S3
  participant CS as ObjectStoreColumnStore
  participant QE as Query engine
  L->>Sh: lookupPartitionsAsync(filters, [start,end], bucketRange)
  Sh->>Ix: lookup
  Ix->>C: days → manifest ws section → ns entries (prune: ns, metric range, time, catalog)
  Ix->>C: tails (footer, page index, bloom)
  Ix->>Ix: G0–G1 checks
  Ix->>C: metric run rows, then s_bucket pages → slice [rowFrom,rowTo) per run
  C-->>S3: segment miss → coalesced parallel GETs (§17.3)
  Ix->>Ix: evaluate remaining filters within slices → RowRanges, check G2
  Ix->>Ix: s_n_* for matched rows → G3
  Ix->>Ix: materialize labels (s_col_indexes) → rebuild part keys → align across days, check G5
  Ix-->>Sh: IndexLookupResult
  Sh->>CS: exact chunk bytes from s_len of matched rows → G4
  Sh-->>L: PartLookupResult(storeHandle)
  L->>Sh: scanPartitions
  Sh->>CS: per-day iterators over slice rows
  CS->>C: cell ranges → segment cache (hits from local disk)
  C->>S3: misses: coalesced parallel GETs (bounded in-flight)
  CS-->>QE: PagedReadablePartition per series (all days)
```

### 11.4 Filter evaluation per (day, file)

1. **ws/ns.**
   - `_ws_` Equals: binary search the manifest ws section (the 99% case).
   - `_ns_` Equals/In: direct; `_ns_` regex: scan the section.
   - No ws/ns filter: all sections, bounded by `max-files-per-query`.
2. **File pruning:**
   - time overlap and the metric range;
   - the catalog: an Equals on a label absent from the file means no match;
   - bloom filters per row group;
   - row-group stats;
   - packed files restricted to the namespace's row and row-group range.
3. **Slice:** metric run, then the bucket range within it (§7.3).
4. **Page prefilter within the slice** (column and offset index): Equals/In by range, prefix regex by
   range, other regex with no pruning, Not as a pass-through.
5. **Page filter:**
   - Fetch label pages through the segment cache (§17), which falls back to S3.
   - Decode each dictionary once and evaluate constraints on its entries (regex memoized per entry),
     scanning the RLE index stream to get `RowRanges`, then intersect.
6. **Time filter:** `s_min_ts ≤ end && s_max_ts ≥ start`.
7. **Overflow constraints:**
   - Check the value bloom filter, and the key dictionary for the key.
   - Find candidate value-dictionary entries.
   - Walk the key and value streams in lockstep (by repetition level), keeping rows where some position
     has `key == k && value ∈ candidates`.
   - Absence (`k=""`) matches rows with no such key.
   - PLAIN fallback pages are scanned directly and charged to limits.

### 11.5 Label materialization and series alignment

1. Take the union of `s_col_indexes` over matched rows to get the dedicated columns to read. Then read
   those columns, plus `l__other`, `s_schema` and the touched windows' `s_off_*`/`s_len_*` (D25), for
   pages overlapping the matched ranges.
2. Rebuild part keys with a reusable `RecordBuilder` per query task.
3. **Align series across days with a hash join** on part-key bytes:
   `HashMap[partKey → seriesId]` plus a per-day array of `(rowIndex, seriesId)` in file order. The
   distinct count is checked against the limit as entries are added (G5).
4. Series are emitted in `sortKey` order. All days share one bucketing within a planned time segment
   (§7.5), so each day's rows are consumed in ascending order.

### 11.6 Metadata queries (D13)

- In v1, `labelNames`, `labelValues`, `labelValuesWithFilters`, `partKeysWithFilters` and
  `scanTsCardinalities` return **empty** on this store.
- `CardinalityManager` and metering are disabled.
- Opens: O-3 (set `resultCouldBePartial` with a reason), O-4 (routing of metadata queries for recent
  ranges), O-12 (design for the next iteration). The catalog and dictionary pages already contain the
  needed data.

---

## 12. Reader: ObjectStoreColumnStore

### 12.1 Shape

- **Write half:** `ObjectStoreDownsampleWriter` (Spark).
- **Read half:** `readChunks(handle, colIds, res): Observable[RawPartData]`.
- `ChunkSink.write` throws `UnsupportedOperationException`. `readRawPartitions(MultiPartitionScan)` is
  for tools and tests only.

### 12.2 Client and range planning

- **`ObjectStoreClient`:** S3 implementation (AWS SDK v2 async) plus a local-FS one for tests.
- **Burst protection** (5–10 QPS peaks):
  - retries with jittered backoff;
  - **adaptive (AIMD) concurrency per key prefix** on `503 SlowDown`;
  - a per-pod GET-rate token bucket;
  - in-flight limits (256 requests / 2 GiB);
  - optional hedged GETs.
- **`RangePlanner`:** merges sorted page ranges while `gap ≤ 1 MiB` and the merged range stays
  ≤ 16 MiB.
- **Segment cache (D26, §17).** Every label and chunk read goes through a read-through cache of aligned
  file segments on local disk. Misses are planned by `RangePlanner` and fetched in parallel. Concurrent
  requests for a segment already in flight wait on that fetch, so identical GETs from concurrent loads
  of the same dashboard collapse into one.

### 12.3 Chunk fetch and decode (per day file, per slice)

1. **Windows** overlapping `[chunkMethod.start, chunkMethod.end] ∩ day`, from the footer.
2. **Ranges (D25):** for each touched `c_<w>`, take `[s_off, s_off + 4 + s_len)` of every matched row
   with `s_len > 0`, and request them from the segment cache (§17.3). Cached segments are read from
   local disk; misses are coalesced with `RangePlanner` (≤ 1 MiB gap, ≤ 16 MiB range, expanded to
   segment boundaries) and fetched in parallel. No page headers or definition levels are read. Bytes
   were already checked (G4).
   - **zstd fallback:** files with `filodb.cell.offsets = false` use the offset index of each touched
     column instead. They fetch whole pages covering the matched rows, then parse the v2 page header and
     definition levels and decompress into a pooled buffer.
3. **Stream:**
   - Walk the fetched ranges row by row. Check that each cell's 4-byte length prefix equals `s_len`; a
     mismatch fails the query with a corruption error and increments `ds_cell_offset_mismatch`.
   - Slice cells zero-copy and parse chunk records (`info`, then each vector by length word).
   - Build `RawChunkSet(info, vectors)` for the requested `colIds`, with empty buffers for the other
     columns.
4. Range buffers are released, and their cache slots unpinned, once consumed.

Decoding uses `parquet-column`, `parquet-format-structures` and `parquet-encoding`, with **no Hadoop on
the server classpath** (R2).

### 12.4 Cross-day assembly and intra-leaf parallelism

```
series (sortKey order):  S1        S2        S3        S4
day 1 rows (file order): r3 ──┐    r7 ──┐              r12 ─┐
day 2 rows (file order): r1 ──┤    r5 ──┤    r6 ──┐    r9 ──┤
day 3 rows (file order): r2 ──┘              r4 ──┘    r8 ──┘
emit:  RawPartData(S1) = chunks(d1,r3) ++ chunks(d2,r1) ++ chunks(d3,r2)   ...
```

- **Identity** is resolved at lookup with the hash join from §11.5. The chunk iterators of a series are
  then **simply concatenated**, because days don't overlap in time. No heap merge is needed.
- **Why assembly is required.** One partition per (series, day) would produce duplicate range-vector
  keys, and wrong window results across midnight.
- **Memory.** The per-query budget (256 MiB) is split across the day iterators, with a pod-wide
  in-flight limit of 2 GiB.
- **Parallelism:**
  - IO: day iterators prefetch concurrently (16 per leaf).
  - CPU: assembled series flow through `mapParallelUnordered(leaf-cpu-parallelism)` into
    `RawDataRangeVector` and the per-RV transformers (`PeriodicSamplesMapper`). This compensates for N
    being smaller than 256 (§7.6). The implementation must confirm which transformers are per-RV and
    safe to parallelize; aggregations stay downstream.

---

## 13. ObjectStoreDownsampledTimeSeriesShard and Code Sharing

```mermaid
classDiagram
  class DownsampledShardBase {
    <<abstract>>
    #schemas, shardNum, downsampleConfig, stats
    #isReadyForQuery
    +chooseDownsampleResolution(chunkMethod)
    +enforceLimits(estimates, qContext)
    +makePagedPartition(raw, schemaId, res, colIds)
    +statsGroup(filters)
    +recoverIndex()* Future
    +lookupPartitionsAsync(...)* Task~PartLookupResult~
    +scanPartitions(lookup, colIds, qs)* Observable~ReadablePartition~
  }
  class CassandraDownsampledTimeSeriesShard {
    -PartKeyLuceneIndex
    -ColumnStore (Cassandra)
  }
  class ObjectStoreDownsampledTimeSeriesShard {
    -ObjectStorePartKeyIndex
    -ObjectStoreColumnStore
    +metadata APIs → empty (v1)
  }
  DownsampledShardBase <|-- CassandraDownsampledTimeSeriesShard
  DownsampledShardBase <|-- ObjectStoreDownsampledTimeSeriesShard
  class DownsampledTimeSeriesStore { +shardFactory }
  DownsampledTimeSeriesStore o-- DownsampledShardBase
```

| Responsibility | Base | Cassandra | Object store |
|---|---|---|---|
| Readiness, resolution choice, stats, limit policy, `makePagedPartition` | ✓ | | |
| Index bootstrap and refresh | | Lucene from Cassandra | day manifests and tail packs |
| `lookupPartitionsAsync` | | Lucene records | `storeHandle` + `bucketRange` |
| `scanPartitions` | | per-series reads | streamed slice assembly |
| Metadata | | ✓ | empty (v1) |

- **`PartLookupResult.storeHandle: Option[StoreLookupHandle]`.** It is node-local and excluded from the
  protobuf. If a plan is deserialized elsewhere, the shard redoes the lookup from the filters and the
  bucket range (O-5). `pkRecords` is left empty on this path.
- **Shard semantics.**
  - A DS "shard" is a unit of ownership (cache affinity) plus a default bucket range.
  - `ShardMapper` for the DS dataset uses `numShards = N` (e.g. 32), with assignment and failover as
    today.
  - A leaf may cover a bucket range wider than its executing shard (reserved for range-aware fan-out,
    O-16). The executing pod reads files directly, so no data movement is involved.
- **Wiring.**
  - `ObjectStoreDownsampledTSStoreFactory` is selected by `filodb.store-factory`, with no Cassandra
    dependency once data-shape stats move to the job (O-7).
  - The DS dataset config gets its own `num-shards`, independent of raw.

**Planner changes**

| Change | Where |
|---|---|
| DS cluster `numShards = N`; one bucket-range leaf per query shard (full fan-out) | DS `SingleClusterPlanner` instance (§7.4) |
| Target-schema single-leaf routing via `SeriesHashing` | same (§7.5) |
| Time split + stitch at target-schema and hash-version change points inside the range | same (§7.5) |
| `latestDownsampleTimestampFn` = last committed day | `LongTimeRangePlanner` |
| Audit for any assumption that DS `numShards` equals raw `numShards` | planners, `ShardMapper` users (O-14) |
| Per-partition DS store type: in an object-store partition, `LongTimeRangePlanner`'s downsample planner uses the settings above. No routing between Cassandra DS and object store inside a partition in v1. | per-partition config (§16) |
| Sampled shadow execution of the **whole downsample subtree** of a query against the object-store DS cluster in dual-write vetting partitions (results compared, never returned) | `LongTimeRangePlanner`, vetting partitions only (§16) |

---

## 14. Query Guardrails and Fail-Fast

```
                       IO performed so far                          check
  ┌──────────────────────────────────────────────────────────┐
  │ G0  plan: days × files ≤ max-files-per-query;            │  none (cached manifests)
  │     est. GETs (leaves × files × windows) ≤ max-gets      │
  │ G1  manifest rows × (bucket share of leaf) upper bound   │  none
  ├──────────────────────────────────────────────────────────┤
  │ G2  after label filter in slice: max_d(rows) > series    │  s_bucket + filter-column label pages
  │ G3  Σ s_n_<res>_<w> (prorated) × bytes/sample > limit    │  + tiny s_n pages
  │ G5  distinct series while aligning across days > limit   │  + label materialization pages
  │ G4  Σ (4 + s_len) of matched cells + label bytes (exact) │  + s_len pages of matched rows
  ╞══════════════════════════════════════════════════════════╡  ← no chunk bytes fetched above this line
  │ G6  streaming: fetched-bytes counter; rawScannedBytes     │  chunk pages
  │ G7  deadline / cancellation stops in-flight GETs         │
  └──────────────────────────────────────────────────────────┘
```

- **GET budget (G0, D28).** From the cached manifests the planner estimates the query's cold GETs
  (leaves × day files × windows touched, plus label slices) and rejects queries above
  `max-gets-per-query`. The estimate assumes a cold cache, so the outcome doesn't depend on cache state
  (§17.7). This is what keeps queries over a long configured retention within bounds (§15).
- **Limits are per leaf**, as today: `enforcedLimits` and `warnLimits` from `plannerParams`, raising
  `QueryLimitException(reason)`.
- **All bytes read count**, label pages included, whether they come from the segment cache or from S3.
  Limit outcomes therefore don't depend on cache state (§17.7).
- **Per-pod protection:** in-flight bytes and requests limits, the GET rate limiter, and the existing
  query concurrency limits.

---

## 15. Long-Range Queries

- **L1 (v1):** per-day IO parallelism inside each leaf, plus intra-leaf CPU parallelism (§12.4).
- **L2 (later):** general planner time slicing plus `StitchRvsExec`, evaluated if profiles show
  CPU-bound long ranges. The same split-and-stitch mechanism is already needed for target-schema change
  points (§7.5), so L2 reuses it.
- **Resolution** is chosen per leaf as today. Mixed resolution per day is future work.
- **Any range within the configured TTLs is planned (D28).** Whether it runs is decided by the
  per-query limits before chunk IO: series (G2, G5), samples (G3), bytes (G4) and GETs (G0).

**Worked examples** (cold cache, full fan-out N = 32, estimates from §18.1)

| Query | Resolution | Samples | Chunk bytes | Cold GETs | Outcome with today's limits |
|---|---|---|---|---|---|
| 30 days, 1M series | 5m | ~8.6B (~270M per leaf) | ~36–108 GB | ~3k | Rejected pre-IO by G3/G4 unless limits are raised; aggregate in pre-agg instead |
| 1 year, 500 series (pre-agg) | 5m, 3 windows | ~52M | ~0.2–0.7 GB | ~35k | Within sample and byte limits; GET budget decides |
| 2 years, 500 series (pre-agg) | 5m, 3 windows | ~105M | ~0.4–1.3 GB | ~70k | Likely over the GET budget |
| 2 years, 500 series (pre-agg) | 1h, 1 window | ~8.8M | small | ~23k | Near the budget |
| 2 years, 500 series, 4 leaves sized from manifest stats (O-16) | 1h, 1 window | ~8.8M | small | ~2.9k | Well within |

For long retention, GETs (leaves × days × windows), not bytes, are the binding cost of low-cardinality
queries. A coarse resolution with one window (O-20) and fan-out sized from manifest stats (O-16) bring
them into budget.

---

## 16. Rollout: Dual-Write Vetting, Then New Partitions

```mermaid
flowchart LR
  P0["Staging<br/>both stores, same raw data"] --> P1
  P1["Phase 1: dual-write vetting<br/>a few existing prod partitions<br/>Cassandra DS serves queries<br/>object store in shadow"] -->|exit criteria met| P2
  P2["Phase 2: new partitions<br/>object store only"] -.->|later iteration,<br/>separate effort| P3["Cutover of existing partitions<br/>(out of scope)"]
```

### Phase 0: staging

- Run the Cassandra DS jobs and the object-store job off the same raw data in a staging partition.
- Exercise `ParquetDsValidator` and the shadow-query harness before touching production.

### Phase 1: dual-write vetting in a few production partitions

Choose a few existing production partitions that represent real cardinality, label shapes and query mix,
including at least one large partition.

```mermaid
flowchart LR
  RAW[(Raw Cassandra)] --> CJ[6h Cassandra DS jobs<br/>unchanged] --> CDS[(Cassandra DS)] --> CDC[Cassandra DS cluster<br/>SERVES queries]
  RAW --> OJ[Daily object-store job] --> S3[(S3 bucket)] --> ODC[Object-store DS cluster<br/>N = 32, shadow only]
  PL[LongTimeRangePlanner<br/>DS portion of the query] -->|serves| CDC
  PL -.->|sampled: same DS subtree,<br/>results compared, not returned| ODC
```

- **Writes.**
  - The existing 6-hourly Cassandra DS jobs keep running unchanged.
  - The daily object-store job runs alongside them from the same raw data, staggered. Expect about 2× raw
    Cassandra read load for downsampling in these partitions.
- **Reads.**
  - **Cassandra DS keeps serving every query, so users see no change.**
  - An object-store DS cluster is deployed in the partition. For a configurable sample of queries,
    `LongTimeRangePlanner` also plans the **downsample portion of the query** against the object-store
    DS cluster and runs it as a shadow. It compares the two subtree outputs asynchronously: series count,
    sample count, value checksums, latency, S3 requests and bytes. Shadow results are never returned.
  - **Why the whole subtree, not individual leaves.** Cassandra DS leaves cover ingestion shards (the
    gateway hash). Object-store leaves cover bucket ranges of `SeriesHashing` (§7.1). A leaf on one side
    has no counterpart on the other, so only the subtree output is comparable.
  - **Compare committed days only.** Cassandra DS refreshes every 6h, the object store daily. The shadow
    plan clamps both sides to the object store's last committed day.
  - **Expected, explained mismatches:** series rejected by the writer's label guardrails (§10.4) exist
    only in Cassandra DS. They are reported by reason and excluded from the mismatch rate.
- **Offline validation.** `ParquetDsValidator` compares part keys, series sets and decoded samples against
  Cassandra DS for sampled days.
- **Load tests on real data.** The P6 burst gate (10 QPS of 30-day dashboards for 5 minutes on freshly
  written days) runs against the shadow cluster, isolated from user traffic.
- **Rollback.** None needed: turn off the shadow job and cluster. Cassandra DS is untouched.

**Exit criteria** (thresholds to agree before Phase 1 starts):

| Area | Criterion |
|---|---|
| Correctness | Shadow-query and validator mismatch rates are below threshold, and every mismatch is explained. Part-key rebuild mismatches are zero or explained. |
| Latency | Object-store p50 and p99 per query class (range length, series count) are within the agreed SLO relative to Cassandra DS |
| Burst | The P6 burst gate passes: p99 within SLO, `SlowDown` rate below threshold |
| Cost | Measured S3 request rate and cost per partition are within the model in §18, or the model is updated |
| Job | The daily job finishes within its window (`D+1 + 24h` alert never fires), and executor memory and disk stay within sizing |
| Operations | Bootstrap time, cache footprint and refresh behavior on pods match §11.2 and §18.3. Segment-cache hit rate per query class is measured and the pool sizes are confirmed (O-8). |

**After Phase 1.** The vetting partitions go back to Cassandra DS only: stop the object-store job and
cluster. Optionally keep dual-writing them to build S3 history for the later cutover effort (O-1).

### Phase 2: new partitions use the object store only

- Partition provisioning config selects `downsample-store = cassandra | objectstore`. New partitions get
  `objectstore`:
  - `ObjectStoreDownsamplerMain` and `ObjectStoreRetentionMain`;
  - a DS cluster with `ObjectStoreDownsampledTSStoreFactory`;
  - no Cassandra DS keyspace or cluster.
- **Query routing across partitions doesn't change.** `MultiPartitionPlanner` already sends each
  partition's work to that partition. Inside an object-store partition, `LongTimeRangePlanner` points its
  downsample planner at the object-store DS cluster, using its own `num-shards` and bucket-range leaves
  (§13).
- **No Cassandra DS to compare against.** Production correctness relies on the in-job self-check: for a
  sample of series, the job re-reads the written cells **through their stored offsets** (D25) and
  compares them with the values it downsampled from raw (`ds_selfcheck_mismatch`).
- **Rollback in a new partition.** Switch the store type to `cassandra` going forward and re-downsample
  what is still in raw retention. Older days exist only in S3. Phase 1 should make this unlikely.

### Out of scope: cutting existing partitions over

Moving existing partitions' long-term storage from Cassandra DS to the object store is a separate effort,
scoped in a later iteration. It covers:
- time-based routing between the two stores inside a partition;
- optional backfill of Cassandra DS history;
- turning dual-write into serving;
- decommissioning Cassandra DS.

Nothing in this design blocks it. The file format, the manifests and the daily job are the same for any
partition, per-day generations allow writing history after the fact, and the Phase 1 shadow and
validation tooling is reusable.

---

## 17. Caching

### 17.1 Cache tiers

| Cache | Content | Medium | Bound | Key |
|---|---|---|---|---|
| Manifests | `CURRENT` + day manifests (all days) | Disk + compact heap | small | `(dataset, day, generation)` |
| Tail packs | Metadata tails of every file (all days) | **Local disk** (PVC) | ≈ 3–6 GB per pod (§18.3) | `(day, generation)` |
| Parsed footers | Footer, page index and bloom objects | Heap LRU, bytes-bounded | 512 MiB | file path |
| **Segment cache, labels pool** | Labels file bytes in 1 MiB aligned segments | **Local disk** (NVMe preferred), SLRU | 50 GiB per pod | `(path, segment)` |
| **Segment cache, chunks pool** | Chunks file bytes in 128 KiB aligned segments | **Local disk** (NVMe preferred), SLRU | 200 GiB per pod | `(path, segment)` |
| In-flight table | Segments currently being fetched | Heap | in-flight limits (§12.2) | `(path, segment)` |

Manifests, tail packs and footers are cached **in full** on every pod, because every file holds every
bucket (§11.2). Label and chunk bytes go through one **read-through segment cache** (D26), described
below. It replaces the earlier draft's label-block cache and 60 s chunk single-flight cache, and makes repeated
and overlapping queries (the same dashboard reloaded, a 7-day dashboard reopened the next day) read
from local disk instead of S3.

### 17.2 Why segments of immutable files

- **Files are immutable** and their names include the generation (§8.1). A segment's bytes never
  change, so the cache needs **no invalidation, no TTL and no consistency protocol**. A new generation
  has new paths; old segments simply age out of the LRU.
- **Fixed, aligned segments** (`segment = offset / segmentSize`) make the key independent of the
  query. Two queries with different filters, time ranges or N hit the same segments when they touch
  the same bytes. Keying by the exact requested range, as the earlier single-flight cache did, only hits on
  an identical request.
- **One mechanism for both file kinds.** Labels and chunks files differ only in segment size and pool.

### 17.3 Read-through flow

```mermaid
flowchart LR
  R[Reader: byte ranges<br/>label pages or cells, D25] --> M[Map ranges to<br/>segment ids]
  M --> H{in cache?}
  H -->|hit| D[Pin + read from<br/>local disk / OS page cache]
  H -->|in flight| W[Wait on the<br/>in-flight future]
  H -->|miss| P[RangePlanner over<br/>missing segments]
  P --> G[Parallel S3 range GETs<br/>bounded per query and pod]
  G --> S[Serve query from<br/>fetched buffers]
  G -.->|async write-behind| A[Admit to probation<br/>segment of SLRU]
  D --> Q[Query]
  W --> Q
  S --> Q
```

1. **Map** each requested range (a label page range, or the coalesced cell ranges of §12.3) to the
   segments it overlaps.
2. **Hits** are pinned and read from disk. Hot segments are usually already in the OS page cache, so no
   separate memory tier is needed.
3. **In-flight segments** (another query, or another day iterator of the same query, is fetching them)
   are awaited, not re-fetched. This keeps the burst behavior of the old single-flight cache for
   concurrent loads of the same dashboard.
4. **Misses** are coalesced by `RangePlanner` (≤ 1 MiB gap, ≤ 16 MiB range, §12.2), with ranges
   expanded to segment boundaries. Two rules:
   - A cached segment lying inside a gap smaller than `coalesce-max-gap` is **re-fetched** rather than
     splitting the GET in two. One request costs more than the extra bytes.
   - Large miss ranges are split into parallel GETs of `parallel-get-part-size` (8 MiB) for
     throughput.
5. **Parallel fetch.** Misses for all days and windows of a leaf are issued concurrently, bounded by
   `day-parallelism`, `per-query-inflight-bytes` and the pod's in-flight, rate and AIMD limits
   (§12.2). A failed GET fails only the segments it covered; their waiters retry or fail with it.
6. **Serve first, write behind.** The query consumes the fetched buffers directly. Segments are written
   to disk asynchronously. If the disk is slow or full, admission is skipped (fail open): the query
   never waits on a cache write.

### 17.4 Segment size and over-read

Segment alignment trades bytes for hit rate. Requests are unchanged: alignment widens a range but never
adds a GET.

| Segment size (chunks pool) | Over-read per coalesced range | Index entries at 200 GiB | Notes |
|---|---|---|---|
| 64 KiB | ≤ 128 KiB | ~3.3M | Least over-read; largest index |
| **128 KiB** (default) | ≤ 256 KiB | ~1.6M | A leaf's slice of one window is ~125–375 KiB at 1m (§18.1), so about 1.5–2× over-read; up to ~3× for the smaller 5m slices |
| 1 MiB | ≤ 2 MiB | ~0.2M | Over-read dominated by neighbor leaves' slices |

- **Neighbor slices.** An edge segment of a leaf's slice also holds bytes of the adjacent leaf's
  slice, which another pod owns. Both pods fetch and cache it. With 128 KiB segments this duplication
  is small and bounded at 2 segments per range.
- **Labels pool keeps 1 MiB segments.** A leaf reads label pages for many columns of its slice in each
  label phase, and those pages are small (16 KiB target). Larger segments give better locality across
  columns and days.
- **Zero-copy.** A cell that lies inside one segment is a `ByteBuffer` slice of the mmapped slot. A cell
  that straddles a segment boundary is copied into a pooled buffer. With 128 KiB segments and cells of a
  few KB, this is a few percent of cells.
- **Tuned in P6**, per pool, from measured slice sizes and hit rates.

### 17.5 Storage on local disk

- **Slab files.** The cache directory holds preallocated slab files (1 GiB each), divided into
  fixed-size slots per pool (1 MiB for labels, 128 KiB for chunks). A heap index maps
  `(fileId, segment) → slot`, about 24 bytes per entry (~40 MB for a full chunks pool). Fixed slots
  avoid fragmentation and file-system metadata churn; there is no file per segment.
- **Integrity.** Each slot has a small header with its key, length and CRC32C, checked on read. On a
  mismatch the slot is dropped and the segment re-fetched (`ds_segment_cache_corrupt`). The existing
  cell length-prefix check (§12.3) still applies on top.
- **Pinning.** A query pins the slots it reads until its buffers are released (§12.3). Eviction skips
  pinned slots.
- **Eviction: segmented LRU.** New segments enter a probation segment and move to the protected segment
  on a second hit. A one-off 180-day scan then evicts only other probation segments, not the dashboard
  working set. Optionally, queries whose fetched bytes exceed `admit-max-query-bytes` bypass admission
  entirely.
- **Restart.** The index is checkpointed every few minutes. On restart it is reloaded, and slots written
  after the checkpoint are recovered from their headers. If the cache directory is on a PVC or on an
  instance-store disk that survives the restart, the pod comes back warm.
- **Retention and GC.** The index is grouped by `(day, generation)`. When a day expires (§8.2) or an old
  generation is garbage-collected, all its slots are freed in bulk instead of waiting for the LRU.
- **Medium.** Local NVMe (instance store) is preferred. The cache is disposable, and NVMe gives
  sub-millisecond reads at high IOPS. A network PVC (e.g. gp3 at its 3k IOPS / 125 MB/s baseline)
  works but caps warm-read throughput, so size its IOPS for the chunks pool. Manifests and tail packs
  stay on the PVC (§11.2) because they make bootstrap warm.

### 17.6 Affinity and partitioning

- **The cache is naturally partitioned.** Leaf *i* always executes on query shard *i*'s owner (D17),
  and shard *i* always reads the same bucket range. Each pod therefore caches mostly its own slices,
  plus the small `s_bucket` and metric pages it needs to locate them.
- **Capacity adds up across the cell.** Pods don't duplicate each other's slices (except edge segments),
  so 32 pods × 250 GiB give about 8 TiB of cell-wide cache.
- **Failover.** When a shard moves, its new owner starts cold for that shard. The old owner's segments
  age out of its LRU. The first loads after a failover cost cold-cache GETs (§18.4), which is within
  the burst budget.
- **Changing N** changes every slice boundary. Segments stay valid (they are keyed by file bytes, not by
  shard), but each pod now reads partly different bytes, so hit rates dip until the cache rewarms.

### 17.7 Limits and observability

- **Query limits count logical bytes**, whether they come from the cache or S3 (§14). A query's limit
  outcome therefore doesn't depend on cache state. S3 bytes and requests are tracked separately for
  cost and for the pod's in-flight limits.
- **Metrics:** hits, misses, in-flight waits and bytes per pool; hit ratio by query class (range length,
  days back); over-read bytes; evictions (probation vs protected); admission skips; disk read latency;
  corruptions.

---

## 18. Capacity Model and Comparison With Cortex

### 18.1 Assumptions (replace with real numbers, O-9)

| Parameter | Value |
|---|---|
| Raw ingestion shards | 256 (unchanged) |
| DS query shards / pods | **N = 32**, on 32 pods (1 shard per pod; 2–4 per pod is also possible) |
| Namespaces / workspaces per cell | 300 / 50 |
| Series per cell per day | ~30M (avg 100k per namespace) |
| Resolutions | 2 (1m, 5m), both with 3 windows (8h) |
| Retention | 183 days |
| Load | **< 1 QPS sustained, 5–10 QPS peaks** (dashboards on historical data) |
| Chunk bytes per series per day (combined cells, `ds-gauge`) | ~6–18 KB at 1m (3 cells of 2–6 KB); ~1.2–3.6 KB at 5m |
| Chunk bytes per cell per day | ~180–540 GB at 1m; ~36–110 GB at 5m |
| Leaf slice of one window (2k-series metric, N = 32, ~62 rows) | ~125–375 KiB at 1m; ~25–75 KiB at 5m |
| Segment cache per pod | 50 GiB labels + 200 GiB chunks (§17.1); ~8 TiB cell-wide |

### 18.2 Objects

| Layout | Labels files per day | Objects per day (cell) | Objects at 183 days |
|---|---|---|---|
| **Per (day, ws, ns), small namespaces packed per ws** | ~200 (≈ 150 own + 50 packed) | **~600** + 3 manifest objects | **~110k** |

### 18.3 Metadata on every pod

| Item | Per day (cell) | 183 days (per pod; every pod holds all) |
|---|---|---|
| Labels tails (30M rows; 2k-row pages on ~6 filter columns, 20k-row pages on ~110 sparse columns, plus 12 offset/length columns at 16 KiB pages) | ~10–25 MB | ~2–4.5 GB |
| Chunks tails (combined cells, 3 window columns, 1 MiB pages, 2 resolutions) | ~3–8 MB | ~0.5–1.5 GB |
| **Total local disk** | | **≈ 3–6 GB per pod** (unchanged in practice) |
| Bootstrap GETs per pod | 2 per day | **~366** (~1.5k and 12–24 GB of metadata at 2 years, §11.2) |
| Segment cache (separate, disposable; NVMe preferred) | — | 250 GiB per pod, filled on demand (§17) |

The segment cache is not part of bootstrap. A pod is ready once its metadata is present; the segment
cache fills from query traffic.

### 18.4 S3 GETs per query

**Cold baseline** (chunk segments not cached, label slices cached, combined cells, 3 windows). This is
the cost of a first load, of a load after a shard failover, and of the misses at any hit rate.

**Per leaf, per day file:** one GET per **window touched**, since each window is its own Parquet column
chunk and a leaf's slice of it is one contiguous byte range, located exactly by the per-row offsets (D25).
Fully covered days touch 3 windows; the edge days of a range touch 1–3. Cold label slices add about 1–3
GETs.

| Query (single ws/ns) | Full fan-out (32 leaves, D23), cold |
|---|---|
| 8 hours | ~32–64 |
| 1 day | ~100–130 |
| 7 days | **~670–750** |
| 30 days | **~2.9k–3k** |

**With the segment cache (§17).** Files are immutable and segments are keyed by file bytes, so any
query that touches bytes a previous query fetched on the same pod is served from local disk.

| Scenario | 7-day query | 30-day query |
|---|---|---|
| Cold (first load, or after failover) | ~670–750 | ~2.9k–3k |
| Repeat while still cached (reload, other users, refresh during the day) | **~0** | **~0** |
| Same dashboard the next day: one newly committed day, labels and chunks cold | ~130–230 | ~130–230 |
| Distinct dashboards with segment hit rate *h* | (1 − *h*) × cold | (1 − *h*) × cold |

- **Newly committed days are cold for everyone.** The day committed at about D+1 04:00–06:00 UTC
  (§10.6) causes a burst of ~130–230 GETs per distinct dashboard, then joins the cached working set.
- **Latency.** A warm leaf reads segments from local NVMe (≈ 0.1–1 ms, often from the OS page cache)
  instead of S3 (≈ 30–60 ms to first byte). Warm queries become CPU-bound; this also addresses tiny-query
  latency (O-11) for repeated queries.
- **Capacity.** About 8 TiB of cell-wide cache (§18.1) holds roughly 15–45 days of the whole cell's 1m
  data, or most of the 5m data at 183 days. Dashboards concentrate on far fewer namespaces than that, so
  a high hit rate on repeated dashboards is plausible. *h* is a hypothesis until measured in Phase 1
  (O-8).

**Load and cost.** S3 GETs cost about $0.40 per million; 1k GET/s sustained for a month is about $1k.

| Load | GET/s cold (cell-wide) | GET/s at *h* = 70% | Per pod at *h* = 70% (32 pods) | Cost per month per cell, cold → *h* = 70% |
|---|---|---|---|---|
| Sustained 1 QPS, 7-day | ~670–750 | ~200–225 | ~7 | ~$0.7k–$0.8k → **~$0.2k** |
| Sustained 1 QPS, 30-day | ~2.9k–3k | ~0.9k | ~28 | ~$3k → **~$0.9k** |
| Realistic sustained (< 1 QPS, mixed) | ~0.4k–1.5k | ~0.12k–0.45k | ≤ 15 | ~$0.4k–$1.5k → **~$0.1k–$0.5k** |
| Peak 10 QPS, 30-day (distinct dashboards) | ~29k–30k | ~9k | ~0.3k | (minutes) |
| Peak 10 QPS, 30-day (same dashboard, many users) | ~3k first load (in-flight dedup), then ≈ 0 | ≈ 0 | ≈ 0 | |

**Peak load stays within S3 per-prefix limits** (≥ 5.5k GET/s; ~1k used cold) **and pod capacity**
(~5k GET/s; ~0.9k used cold). The cold column is the sizing case: after a failover, or right after a
day is committed, the cache doesn't help.

**Effect of the 3-window default.**
- Long-range queries cost about 3× the GETs of one window per day. Cold, the extra request cost is about
  $2k/month per cell at a sustained 1 QPS of 30-day queries, and much less at today's under-1-QPS load.
  The segment cache scales this by (1 − *h*).
- Short-range queries read about 3× fewer bytes per day.
- If long-range GET cost dominates in production, set `windows."5m".count = 1` for the coarse resolution
  only. Long-range queries use it anyway, so this is a config change for new days.

### 18.5 Comparison with Cortex (same tenant)

**Model.**
- **Query:** one metric in one namespace, about 2k matching series, full-day coverage.
- **Cortex:** one 24h block per day with one Parquet shard, one column per label name, memcached subrange
  caches, shard-handle cache warm (Appendix A). FiloDB uses the layout in this doc, with full fan-out
  (D23).
- **Source:** the numbers are modelled from both code bases, not measured. They are hypotheses for P6,
  not conclusions.
- **Chunk reads are exact, up to segment alignment.** With per-row offsets (D25), a FiloDB leaf
  requests only its matched cells, so requested chunk bytes across all leaves equal the matched data,
  for any slice size. On a cache miss the fetch is widened to segment boundaries (≤ 2 segments per
  coalesced range, §17.4); this adds bytes, not requests.
- **Caches.** Both systems are modelled with label metadata warm. Repeated-load rows assume each
  system's cache still holds the data: memcached for Cortex, the local segment cache for FiloDB (§17).

**What drives request count: independent readers per day file.**

```
one day file, metric = http_requests (rows contiguous in both systems)

Cortex, time split only         1 reader  ─────────────────────────────── reads whole run, label phase once
Cortex, vertical × N            N readers, each: full label phase + nearly all chunk pages (series scattered)
FiloDB, N leaves                N readers, each: its 1/N slice of label and chunk rows
```

**Per-reader cost for one day file**

| Phase | Cortex reader | FiloDB leaf |
|---|---|---|
| Label filter | ~2–12 requests (typ. ~4); 1 per constraint per row group, ≤ 3 sub-requests each | 0 warm (local disk cache), 1–3 cold, on its slice only |
| Label materialization | ~16–90 (typ. ~30); one read per label column present in matched series | included above (`s_col_indexes` limits the columns read) |
| Chunks | ~3–36 (typ. ~8); 3–4 data columns × 1–3 coalesced ranges | 3: one per window column, exact byte range (D25); 0 if its segments are cached |
| **Total** | **~42 typical** (≈ 0 on memcached hits) | **3 warm labels / 4–6 cold; 0 with warm segments** |

**Whole-query totals (requests)**

| Query | Cortex, time split only (1 reader per day) | Cortex, vertical × 32 (cold / shared labels) | FiloDB, 32 leaves (warm / cold labels) |
|---|---|---|---|
| 7 days | ~300 | ~9.4k / ~2k | ~670 / ~1.3k |
| 30 days | ~1.3k | ~40k / ~8.7k | ~2.9k / ~5.8k |
| Peak 10 QPS × 30-day, distinct dashboards (GET/s) | ~13k | ~400k / ~87k | ~29k / ~58k |
| Peak, same dashboard, many users | ~1.3k first load, then ≈ 0 (memcached) | first load as above, then ≈ 0 | ~3k first load (in-flight dedup), then ≈ 0 (segment cache) |
| Same 30-day dashboard the next day (one new day) | ~45 | ~1.3k / ~290 | ~130–230 |

**Reading the comparison**
- **Long ranges.** Cortex's time split puts one reader on each day file and gets its parallelism across
  days. FiloDB's full fan-out puts 32 readers on every day file and gets its parallelism across buckets.
  For long ranges FiloDB issues about 2× Cortex's time-split requests.
- **Short ranges.** For a 1-day query, Cortex's time split gives one reader. FiloDB gives 32-way
  parallelism at about 100 requests.
- **Repeated loads.** Both systems serve repeated and sliding-window dashboard loads from cache, so
  only newly committed days cost requests. Cortex's time split pays ~42 requests for the new day; FiloDB
  pays ~130–230, because 32 leaves each fetch their slice of it. After that, both are ≈ 0.
- **Bytes.** FiloDB leaves read exactly the matched cells (D25). Cortex vertical shards each read nearly
  every chunk page of the run, so chunk bytes grow with the shard count; time-split-only Cortex reads
  each run once.
- **Long-range request count** can be reduced with range-aware fan-out (O-16), which isn't in v1. With
  a warm segment cache, the gap to Cortex's time split matters only for the cold fraction (1 − *h*).

**Cache comparison**

| Aspect | Cortex | FiloDB |
|---|---|---|
| Where | memcached cluster shared by all queriers | Local disk on each DS pod, in process |
| Unit | 16 KiB subranges of Parquet objects (~65k keys per GiB) | Aligned segments: 1 MiB labels, 128 KiB chunks (~8k keys per GiB of chunks) |
| Cost of a hit | Network round trip to memcached | Local read, ≈ 0.1–1 ms, often from the OS page cache |
| Capacity | RAM-priced | Disk-priced: 250 GiB per pod, ~8 TiB per cell (§18.1) |
| Sharing | Any querier hits any entry | Partitioned by shard affinity (D17). Capacity adds up across pods with little duplication. |
| Restart and failover | Survives querier restarts; lost when memcached nodes restart | Pod restart is warm if the disk survives (§17.5). A moved shard starts cold on its new owner. |
| Operations | A separate cache cluster to size and run | No extra service; one more local volume per pod |

---

## 19. Configuration

```hocon
filodb.objectstore-downsample {
  enabled = false
  client {
    type = "s3"                         # s3 | localfs
    bucket = "filodb-ds-<cell>-<region>"
    root-prefix = ""
    max-in-flight-requests = 256
    max-in-flight-bytes = 2 GiB
    request-timeout = 10s
    retries = 5
    adaptive-concurrency = true         # AIMD per key prefix on 503 SlowDown
    max-get-rate-per-pod = 4000
    hedge-after-percentile = 0          # 0 = off
  }
  format {
    bucket-bits = 8                     # D18: B, max query shards = 2^B
    hash-version = 1                    # D24: SeriesHashing version for new days
    hash-excluded-labels = ["le"]       # excluded from colocHash when no target schema applies
    windows {                           # per resolution; count must divide 24h (D22)
      default { count = 3 }             # 3 × 8h (Cortex's window duration)
      # "5m" { count = 1 }              # example override for a coarse resolution
    }
    data-compression = "uncompressed"   # D21: uncompressed (default) | zstd
    cell-layout = "combined"            # D27: selects the CellCodec; decoders keyed by BinaryVector header
    zstd-level = 1                      # used only when data-compression = zstd
  }
  writer {
    job-start-delay = 3h
    own-file-min-series = 20000         # per day
    own-file-min-bytes = 64 MiB
    max-rows-per-file = 2000000
    max-chunk-bytes-per-file = 2 GiB
    target-row-group-bytes = 128 MiB
    max-rows-per-row-group = 1000000
    packed-min-row-group-rows = 10000
    max-chunk-rows = auto               # ceil(windowDuration/res)+1, capped (8h windows: 481 @1m, 97 @5m)
    max-chunk-rows-cap = 2000
    always-columnar-labels = ["_ws_", "_ns_", "_metric_"]
    always-columnar-labels-by-ws { }
    max-dedicated-labels = 100          # top X
    bloom-min-ndv = 1000
    bloom-fpp = 0.01
    max-overflow-dictionary-bytes = 4 MiB
    max-labels-per-series = 128
    max-label-value-bytes = 4 KiB
    max-series-label-bytes = 16 KiB
    stats-max-label-names = 20000
    read-block-series = 2000
    partkey-rebuild-mismatch-fatal = false
  }
  reader {
    refresh-interval = 10m
    refresh-lookback-days = 3
    day-parallelism = 16
    leaf-cpu-parallelism = 8
    coalesce-max-gap = 1 MiB
    coalesce-max-range = 16 MiB
    per-query-inflight-bytes = 256 MiB
    max-files-per-query = 20000
    cache-dir = "/var/filodb/os-cache"  # manifests + tail packs; PVC recommended
    footer-heap-max-bytes = 512 MiB
    segment-cache {                     # D26, §17: read-through cache of labels/chunks file segments
      enabled = true
      dir = "/var/filodb/segment-cache" # local NVMe preferred; disposable
      slab-size = 1 GiB
      labels { max-bytes = 50 GiB,  segment-size = 1 MiB }
      chunks { max-bytes = 200 GiB, segment-size = 128 KiB }
      protected-fraction = 0.8          # SLRU: share of each pool for segments hit at least twice
      admit-max-query-bytes = 0         # 0 = admit all; else queries fetching more bypass admission
      parallel-get-part-size = 8 MiB    # large miss ranges split into parallel GETs
      write-behind-queue-bytes = 512 MiB  # admission skipped when full (fail open)
      index-checkpoint-interval = 5m
    }
    metadata-queries-enabled = false    # D13
    eager-metadata-days = 0             # 0 = all retained days; older days loaded on demand (D28)
    max-gets-per-query = 20000          # G0: estimated cold GETs (D28)
  }
  query-sharding {
    num-shards = 32                     # D18: N, power of two ≤ 2^bucket-bits; independent of raw num-shards
                                        # D23: every query fans out to all N shards
  }
  retention { generation-gc-grace = 24h }
}
```

---

## 20. Implementation Plan and Testing

```mermaid
flowchart LR
  P0[P0 Interfaces + hashing<br/>async lookup, index reader trait,<br/>storeHandle, DownsampledShardBase,<br/>SeriesHashing v1] --> P1[P1 Format lib 'objectstore':<br/>schema, aligned writer, tail parser,<br/>page/cell decoder, RangePlanner,<br/>S3 client]
  P1 --> P2[P2 Spark job:<br/>index scan, hashes, plan, sort,<br/>read+downsample+write, commit,<br/>retention, validator]
  P1 --> P3[P3 Reader:<br/>slice location, filters,<br/>materialization, alignment,<br/>streaming, caches, limits]
  P0 --> P3
  P3 --> P4[P4 Shard + store factory<br/>+ metrics]
  P0 --> P5[P5 Planner + rollout: DS num-shards,<br/>bucket-range leaves,<br/>target-schema routing + split/stitch,<br/>per-partition store type, shadow subtree]
  P4 --> P6[P6 Load tests + tuning:<br/>N, windows, fan-out, coalescing]
  P2 --> P6
  P5 --> P6
```

**P0 – Interfaces and hashing** (no behavior change)
- `DownsamplePartKeyIndexReader` plus the Lucene adapter.
- `lookupPartitionsAsync`.
- `PartLookupResult.storeHandle`.
- `DownsampledShardBase`.
- A shard factory in `DownsampledTimeSeriesStore`.
- `SeriesHashing` v1 (§7.1): a new implementation used only by the Spark job and the DS planner. It
  doesn't touch the gateway or `RecordBuilder`. Checked-in test vectors freeze v1, covering target
  schema, `le` exclusion, empty values and non-ASCII labels.

**P1 – Format library** (new sbt module `objectstore`)
- `SeriesOrdering`, the schema builders, footer, manifest and tail-pack codecs.
- `AlignedParquetFileSetWriter`, `ParquetTail`, `PageDecoder` (zero-copy; zstd path), the combined-cell codec,
  cell-offset tracking in the writer and offset-based range fetch in the reader (D25), `RangePlanner`,
  `ObjectStoreClient`.
- `CellCodec` and `VectorDecoder` SPIs with the Java reference decoders and the `combined` v1 codec
  (D27, §9.8). The FiloDB query path uses the codec; Arrow decoding is exercised by tests.
- `SegmentCache` (D26, §17): slab store, SLRU index with checkpoint and recovery, in-flight table,
  write-behind admission, pinning. It sits between the reader and `ObjectStoreClient`.
- JMH benchmarks:
  - uncompressed vs zstd for the combined cells, per schema family (to guide the zstd option);
  - label compression with bucket sorting vs label-only sorting (B = 8);
  - overflow `MAP` filter evaluation cost.
- **Risks:**
  - **R1:** tail ordering in parquet-java 1.15.x.
  - **R2:** no Hadoop on the server classpath; Parquet version aligned with Spark.
  - **R3:** lockstep row-group alignment.

**P2 – Spark job.** `ObjectStoreDownsamplerMain` (stages 1–5), the target-schema provider in the job,
`ObjectStoreRetentionMain`, `ParquetDsValidator`.

**P3 – Reader.** Slice location (§7.3), filters (dedicated and overflow), materialization and part-key
rebuild, alignment, offset-based chunk fetch (D25), streaming with intra-leaf parallelism, caches,
G0–G7.

**P4 – Shard and factory, with metrics:**
- GETs and bytes per phase;
- cache hit ratios;
- slice sizes per leaf, and the bucket-size histogram (skew);
- `SlowDown` count;
- segment cache hits, misses, in-flight waits, over-read bytes, evictions and admission skips per pool
  (§17.7).

**P5 – Planner and rollout:**
- DS `num-shards`, with full fan-out to all N shards;
- `bucketRange` on leaves (proto);
- target-schema single-leaf routing, and split + stitch at change points;
- `latestDownsampleTimestampFn`;
- audit of shard-count assumptions;
- per-partition `downsample-store` config and deployment wiring;
- shadow execution of the downsample subtree, and comparison, for dual-write vetting partitions, plus the staging harness (§16).

**P6 – Load tests** in staging and Phase 1 vetting partitions, including the burst gate: 10 QPS of 30-day dashboards for 5 minutes on freshly
written days, run with a **cold** segment cache (the sizing case). Tune N, the per-resolution window
counts, fan-out overrides, the coalescing parameters and the segment sizes and pool sizes.

**P7 – Interop (after the PromQL path; D27, §9.8):**
- shared reader library (`listSplits`, `read` → Arrow);
- Rust decoder crate with Python bindings, differential-tested against Java;
- connectors, in order: DataFusion `TableProvider`, Spark DataSource V2, then Trino and Flink;
- Arrow batches from leaves over Flight.

**Testing**

| Area | Tests |
|---|---|
| Hashing | `SeriesHashing` v1 test vectors. The planner's hash from Equals filters equals the job's hash from the part key (with and without target schema). Label order and key/value permutations don't collide. |
| Ordering and part keys | Property tests that `SeriesOrdering` is total. Part-key rebuild round trip per schema, including `s_col_indexes` and empty-vs-absent values. |
| Slicing | For random N ≤ 2^B and fan-out s, the union of leaf slices equals all rows exactly once, per file and per day. Old files with a smaller B take the per-row fallback. |
| Target schema | Single-leaf routing returns the same result as full fan-out. A change inside the range gives correct stitched results at the change boundary (`rate` across it). |
| Format | Decoder differential tests against parquet-java. Interop reads of the labels files with DuckDB/pyarrow. Lockstep alignment. Window counts 1, 3 and 6 mixed within a query. Uncompressed and zstd cells. |
| Cell offsets | For every row, `[s_off, s_off+4+s_len)` equals the cell parquet-java decodes for that row, including null cells, page and row-group boundaries. Fetches for random slices and filters return exactly the matched cells. A corrupted offset is detected by the length-prefix check. zstd files take the page fallback. |
| Equivalence | In tests, staging and Phase 1 vetting partitions, Cassandra DS and S3 paths return identical results across schemas and functions, including across midnight |
| Limits | Each G-check rejects before the IO it claims to precede (IO counters) |
| Elasticity | Changing N at runtime gives identical results |
| Segment cache | Results are identical with the cache cold, warm, partially warm and disabled. Concurrent misses on one segment issue one GET. A gap smaller than `coalesce-max-gap` over cached segments stays one GET. Cells straddling a segment boundary decode correctly. Pinned slots are never evicted. Index recovery after a crash loses no valid slot and never serves a partial one. Limit outcomes don't change with cache state. |
| Interop | Java and Rust decoders produce identical Arrow arrays for every wire-format type and schema, including histograms and empty vectors. An unknown header fails clearly. Each connector returns the same series and samples as the PromQL path for the same day range (DataFusion, Spark, pyarrow first). |
| Retention | Extending and shortening a TTL, and adding a resolution, change what is selected and deleted without touching other days. Days outside `eager-metadata-days` load on demand. G0 rejects over-budget queries before any IO. |
| Faults | Latency, 5xx/`SlowDown`, truncation, mid-query generation swap, expired-resolution 404, segment-cache disk full, slow disk and corrupted slots (re-fetched) |

---

## 21. Opens and Deferred Work

### Opens

| # | Open | Proposed handling |
|---|---|---|
| O-1 | After Phase 1, keep dual-writing the vetting partitions to build S3 history for the later cutover, or stop? | Decide at the Phase 1 exit review |
| O-18 | Which production partitions to use for Phase 1, the shadow sample rate, and the exit-criteria thresholds | Agree before Phase 1 |
| O-17 | Cutover of existing partitions from Cassandra DS to the object store (routing, backfill, decommission) | Separate effort, later iteration |
| O-2 | AWS S3 vs S3-compatible (tag lifecycle, limits, consistency) | Assume AWS; verify |
| O-3 | Empty metadata results: set `resultCouldBePartial` + reason? | Yes |
| O-4 | Metadata queries for recent ranges route to raw? | Verify |
| O-5 | When, if ever, is a finalized `SelectRawPartitionsExec` deserialized on another node? | Verify; re-lookup fallback |
| O-6 | Pre-agg datasets: same format; raw retention vs daily cadence | Same format; verify |
| O-7 | Move data-shape stats into the Spark job | Move |
| O-8 | Segment cache sizing and hit rate *h* on real traffic (§17, §18.4): pool sizes, segment sizes, NVMe vs PVC | Measure in Phase 1; tune in P6 |
| O-9 | Real numbers: namespaces/workspaces, series per namespace, label names, query range distribution (QPS known) | Validates N, the window counts and packing thresholds in P6 |
| O-10 | Production use of `target-schema` (which datasets, how often it changes) | Affects §7.5 |
| O-11 | Tiny-query latency (one S3 round trip ≈ 30–60 ms vs ~5 ms Cassandra) | Accept for cold reads; repeated queries hit the segment cache (§17) |
| O-12 | Metadata query support design for the next iteration | Next iteration |
| O-13 | How the raw cluster handles a target-schema change within a query range today; reuse it for §7.5 | Verify |
| O-14 | Audit the planner and coordinator for assumptions that DS `numShards` == raw `numShards` | P5 |
| O-15 | Is the `SeriesHashing` bucket distribution uniform on real data, and how much skew do coarse target schemas cause (§7.5)? Check with the bucket-size histogram. | P2 validation |
| O-16 | Range-aware fan-out: size the leaf count from manifest stats (`rowCount`, `samplesPerRes`) so long, low-cardinality ranges use few leaves (§15, §18.5) | Needed for long configured retention (D28); design in P5, tune in P6 |
| O-20 | Coarse resolution (e.g. 1h, 1 window per day) for retention beyond ~6 months, and its backfill by a rollup job over existing 5m files (§8.2) | Decide with the retention targets |
| O-21 | Arrow mapping for histograms (bucket scheme, exponential histograms) in the decoders | P7 |
| O-22 | Catalog facade (e.g. Iceberg) so engines can discover days without the FiloDB reader library | Later; Iceberg can't express row-aligned file pairs |
| O-19 | Chunk page granularity vs leaf slices | **Resolved: per-row cell offsets (D25).** Rejected alternatives: cutting pages at bucket-range boundaries (ties the layout to N; multiplies chunk pages and the offset index every pod caches) and REQUIRED cells (unnecessary once offsets are stored). |

### Deferred
1. **Cross-DC repair** (D14). Either dedupe both DCs' raw data then downsample once, or merge regions'
   files and rewrite. Generations, `CURRENT` and the deterministic `SeriesOrdering` support both.
2. Store gateway.
3. Raw data in S3.
4. SIMD/native decode (Rust `parquet` over JNI).
5. Off-heap buffers.
6. F3.
7. Mixed resolution per day.
8. Weekly compaction of coarse resolutions.
9. Row-range result cache.
10. Metadata queries (O-12).
11. Planner-level time slicing (L2).

---

## Appendix A: Cortex Reference Facts

Paths relative to `cortex/vendor/github.com/prometheus-community/parquet-common/`.

**Write path**
- Defaults (`convert/convert.go:45-59`): row group 1e6 rows; 8h columns; sort and bloom on `__name__`;
  256 KiB page buffer; max columns 65534.
- Schema (`schema/schema_builder.go:99-117`):
  - `l_*` OPTIONAL RLE_DICTIONARY;
  - `s_col_indexes` DELTA_BYTE_ARRAY;
  - `s_series_hash`;
  - `s_data_*` DELTA_LENGTH_BYTE_ARRAY, with an inclusive loop that gives 4 columns per 24h.
- zstd by default (`schema/schema.go:51-55`); `SkipPageBounds` on hash, col-index and data columns.
- Footer KV: `minT`, `maxT`, `data_col_duration_ms` only (`schema_builder.go:41-55`).
- Sorting happens in memory before the writer (`convert.go:547-554, 882-942`).
- Label columns are computed up front from the TSDB index; `shardSeries` cuts on row or column limits
  (`convert.go:477-528, 724-847`).
- Chunks are fully re-encoded per window (`schema/encoder.go:55-222`).

**Read path**
- Opening a file: HEAD, then a 100 KiB optimistic tail, then the page index; bloom filters skipped
  (`storage/parquet_shard.go:158`; `pkg/querier/parquet_queryable.go:269-271`).
- Two-pass constraint evaluation (`search/constraint.go`).
- Materialization: `s_col_indexes` decides the columns to read; 10 KiB coalescing; whole results held in
  memory (`search/materialize.go`; `queryable/parquet_queryable.go:448-473`).
- Limits are checked before IO, but filter IO is not charged; all default to 0 (`search/limits.go`).
- Caches: shard LRU 512 / 24h; 16 KB subrange caches; row-range cache off by default; bucket index 15m.
- Parallel execution: `split_queries_by_interval` (default off; `pkg/querier/tripperware/queryrange/query_range_middlewares.go:41`)
  and experimental `query_vertical_shard_size` (default 0; `pkg/util/validation/limits.go:201`,
  `pkg/querier/tripperware/shard_by.go:40-108`). The shard hash is `xxhash(grouping labels) % N`
  (Thanos `storepb/shard_info.go:39-56`).
- Query-shard (vertical sharding) matchers drop series *after* labels are materialized
  (`search/materialize.go:179-240`; `pkg/querier/parquet_queryable.go:678-688`).

## Appendix B: FiloDB Reference Facts

**Downsampled shard and store**
- `core/.../downsample/DownsampledTimeSeriesShard.scala`:
  - constructor :56-65; Lucene :96;
  - bootstrap/refresh :186-317; lookup :333-374; scan :391-441;
  - limits :460-510; resolution :512-524; `makePagedPartition` :526-536.
- `core/.../downsample/DownsampledTimeSeriesStore.scala:41-76`.
- `cassandra/.../CassandraTSStoreFactory.scala:29-36`.

**Index, lookup and chunk interfaces**
- `core/.../memstore/PartKeyIndex.scala:61-463`.
- `core/.../memstore/TimeSeriesShard.scala:228-236` (`PartLookupResult`).
- `coordinator/.../ProtoConverters.scala:744-768`.
- `core/.../store/ChunkSource.scala:60-65, 163-232`.
- `PagedReadablePartition.scala:30-87`.
- `ChunkSetInfo.scala:137-156`; `store/package.scala:112-116`.

**Sharding and hashing** (raw ingestion; background for §4 only, not used by the DS store)
- `coordinator/.../ShardMapper.scala:93-131`: `queryShards`, `ingestionShard`.
- `core/.../binaryrecord2/RecordBuilder.scala:259-296` (`sortAndComputeHashes`,
  `combineHashExcluding`), `:308-357` (`shardKeyHash`, `partitionKeyHash` with target schema).
- `gateway/.../conversion/InputRecord.scala:667-668, 817`; `gateway/.../conversion/InfluxRecord.scala:74`.
- `core/.../filodb.memory/BinaryRegion.scala:21` (`hasher64`, XXH64 used by `SeriesHashing`).
- `coordinator/.../queryplanner/SingleClusterPlanner.scala:416` (target-schema single shard).
- `core/.../SpreadProvider.scala:9`.

**Schemas:** `core/src/main/resources/filodb-defaults.conf:179-205` (partition), `:226-462` (data;
ds-gauge :450-454), `:881-905` (downsample store).

**Spark**
- `spark-jobs/.../chunk/DownsamplerMain.scala`: seams :42-89, :296-316; window :197-208.
- `BatchDownsampler.scala:204-355, 402-465`.
- `CassandraColumnStore.scala:262-293, 500-540`.
