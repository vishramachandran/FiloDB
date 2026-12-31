# Proposal: Rust + Vortex Object Store Downsample Store

- Status: Draft, iteration 1
- Date: 2026-12-26
- Scope: downsampled data only. Histogram encodings, capacity numbers and several layout details are
  left for later iterations (§21). Raw data in the object store, cross-DC repair and metadata queries
  are out of scope.
- **Rollout prerequisite: histograms.** Histogram schemas are not designed in iteration 1 (§11), but
  they must be designed, built and vetted before Phase 1 can exit and before any partition runs on this
  store alone (§19). Production partitions carry histogram data, and a store without it can't replace
  Cassandra DS.

## Table of Contents

1. [Summary](#1-summary)
2. [Motivation, Requirements, Non-Goals](#2-motivation-requirements-non-goals)
3. [Decision Log](#3-decision-log) (3.1 [Why Vortex, not Parquet](#31-why-vortex-not-parquet-v-d1))
4. [Background: Today's Downsample Path](#4-background-todays-downsample-path)
5. [Query Sharding: Virtual Shards (vShards)](#5-query-sharding-virtual-shards-vshards)
6. [Data Model: Series File and Data File](#6-data-model-series-file-and-data-file)
7. [Storage Layout, Manifests and Commit](#7-storage-layout-manifests-and-commit)
8. [Series File](#8-series-file)
9. [Data File and Encodings](#9-data-file-and-encodings)
10. [Row Blocks and Segment Order](#10-row-blocks-and-segment-order)
11. [Histograms (Iteration 2)](#11-histograms-iteration-2)
12. [Writer: Daily Spark Job](#12-writer-daily-spark-job)
13. [Rust Architecture and JNI Bridges](#13-rust-architecture-and-jni-bridges)
14. [Reader: Shard, Index and Query Flow](#14-reader-shard-index-and-query-flow)
15. [Query Guardrails](#15-query-guardrails)
16. [Caching](#16-caching)
17. [Interoperability](#17-interoperability)
18. [Forward Compatibility and Evolution](#18-forward-compatibility-and-evolution)
19. [Rollout](#19-rollout)
20. [Configuration](#20-configuration)
21. [Opens, Risks, Spikes and Trade-offs](#21-opens-risks-spikes-and-trade-offs)
22. [Implementation Plan and Testing](#22-implementation-plan-and-testing)
23. [Capacity per Partition: Storage and Peak Query Throughput](#23-capacity-per-partition-storage-and-peak-query-throughput)
24. [Appendix: Reference Facts](#appendix-reference-facts)

---

## 1. Summary

```mermaid
flowchart LR
  subgraph Ingest["Raw cluster (unchanged)"]
    GW[Gateway] --> K[Kafka] --> RAW[Raw FiloDB] --> RC[("Raw Cassandra<br/>chunks + ingestion_time_index")]
  end
  subgraph Job["Daily Spark job"]
    J1["Scala: index scan, hashes,<br/>plan, sort part keys"] --> J2["Scala: read raw chunks,<br/>BatchDownsampler"]
    J2 -->|"JNI: columnar sample batches"| J3["Rust: Vortex writer,<br/>upload, manifest, commit"]
  end
  RC --> J1
  RC --> J2
  J3 --> S3[("S3 bucket per region<br/>hashed prefix / day / *.vortex")]
  subgraph DS["Downsample cluster: N query shards"]
    SH["Scala shard + index bridge"] -->|"JNI: lookup, scan"| RR["Rust reader:<br/>caches, S3, filters, decode"]
  end
  S3 --> RR
  RR -->|"direct ByteBuffers in<br/>FiloDB vector formats"| QE["Query engine (unchanged)"]
  P["Planner"] -->|"N leaves, each a vShard range"| SH
```

- **Writer.** A daily Spark job reads one UTC day of raw data from Cassandra. It:
  1. scans the ingestion-time index for the day's part keys;
  2. computes each series' **colocation hash** (`SeriesHashing` v1, §5.2) and **vShard** (the top B bits);
  3. sorts all of the day's series by `(ws, metric, ns, vShard, labels)` and plans file boundaries on
     that sorted run by size only;
  4. downsamples with the existing `BatchDownsampler`;
  5. hands columnar samples to a **Rust writer** over JNI, which writes Vortex files, uploads them and
     commits the day.
- **Samples are stored as native typed columns.** Timestamps are `i64` and values are `f64`,
  compressed with Vortex's built-in encodings (ALP, RLE, run-end, FastLanes delta / FoR / bit-packing,
  Sequence, Pco). Histograms get a native logical type, and a custom Rust encoding where the built-in
  ones fall short (§11).
- **Each workspace's day is one sorted run of series, cut into files by size.** Every file belongs to
  exactly one workspace. Within a workspace, a new file starts only when the current one reaches the size
  target, so files span namespaces; there is no file per namespace. **Each tier writes two row-aligned
  files per key range:** a **series file** (labels, keys, hashes and per-series stats) and a **data
  file** (timestamps and values), one row per series in both, aligned by row number. Redacting labels or
  deleting series for compliance rewrites only the small series file (§12.8). A **file set** is the files of one key range written by one task; in iteration 1 that is
  one 1m pair (Option 2, §12.7). Within a file, **zones** (row blocks) carry min/max statistics and a
  sparse sort-key index, so a lookup jumps to the few zones that can match (§8.5). Each data row holds
  `List` columns (`ts: List<i64>`, values: `List<f64>`), and a leaf's slice is the same row range in
  both files, so no per-series offsets are stored.
- **Reader.** The downsample cluster has **N query shards** (default 32), independent of the raw
  cluster's ingestion shards. Query shard *k* owns a contiguous vShard range, which is one contiguous row
  range per (ws, metric, ns) run. Changing N requires no data rewrite. A Rust reader behind a thin Scala
  shard does the lookup, the fetch and the decode.
- **Query engine.** Unchanged below `scanPartitions`. The reader hands the JVM one `ReadablePartition`
  per series, spanning all days, in FiloDB's existing vector formats.

---

## 2. Motivation, Requirements, Non-Goals

**Motivation**
- **Index cost.** The downsample cluster's Lucene index is expensive to build and store, and every DS
  pod rebuilds and holds it for the full retention.
- **No time bucketing of the index.** The Cassandra part-key tables aren't time-bucketed, so bootstrap,
  refresh and lookups scale with all series in retention, not with the query's time range.
- **Storage cost.** PVC-backed storage (Cassandra DS and the Lucene index volumes) costs more than object
  storage for cold, long-retained data.
- **Forward compatibility.** Data in an engine-neutral typed form can be read by a future Rust query
  engine, DataFusion, DuckDB or Spark without FiloDB-specific decoders, which avoids future migrations.

**Requirements**

| # | Requirement | Acceptance criterion | Where addressed |
|---|---|---|---|
| REQ-1 | **Readable by DataFusion and Arrow Flight** through a thin layer | A DataFusion table reads labels and values as Arrow, with no FiloDB query engine | Native typed samples (§6, §9); reader library produces Arrow (§17) |
| REQ-2 | **Efficient, durable, widely adopted format** with Rust, Python, Java and C++ libraries | Format choice recorded with its trade-offs | Vortex (V-D1, §18) |
| REQ-3 | **Evolvable**: new encodings and layouts without architectural change | A new encoding or layout applies to new days, and old and new days mix in one query | Per-file version, encoding set and time span (§18) |
| REQ-4 | **Readable by Spark, Trino, Flink** and similar engines through thin connectors | Each connector adapts the shared reader library; no format logic in connectors | §17 |
| REQ-5 | **10 concurrent PromQL queries for one workspace** (large dashboards) | Ten concurrent large-dashboard queries meet the latency SLO, cold and warm | Burst gate (§19); per-pod limits (§14.5); segment cache (§16) |
| REQ-6 | **Few object-store GETs per cold query** | Cold GETs per query class tracked against a target | vShard slices (§5), row alignment, vShard-group-aligned row blocks and block-major segments (§10), coalescing (§14.5) |
| REQ-7 | **PUT volume within budget** | PUTs per day per cell modelled | Daily job, about 1,500 objects per day per cell (a series and a data file per key range, §7.1) |
| REQ-8 | **Low-latency distributed execution**: cacheable metadata, minimal irrelevant IO, parallel fetch | Latency SLOs per query class | Manifests and tail packs (§7.3), slices (§5.3), segment cache (§16) |
| REQ-9 | **Time-bucketed**, so expired data is a cheap delete | Expiry needs no rewrite and no full-bucket listing | Per-day manifests, per-resolution files, tag-based lifecycle rules (§7.2) |
| REQ-10 | **No rigid schema**: any label set is stored | No series is dropped for label shape alone | `labels` as a shredded Variant (§8.2) |
| REQ-11 | **Multiple value columns per series** | Every downsample schema is stored and read | One nullable struct of value lists per schema (§6); histogram schemas in §11, required before rollout (§19) |
| REQ-12 | **Staged adoption**: dual-write vetting, then new partitions only | Exit criteria met; new partitions run without a Cassandra DS keyspace | §19 |
| REQ-13 | **Dashboard latency** competitive with today | Object-store p50 and p99 within the agreed SLO relative to Cassandra DS | §19 exit criteria |
| REQ-14 | **Bounded memory and IO per query**, failing fast before bulk IO | Every limit check rejects before the IO it claims to precede | G0–G8 (§15) |
| REQ-15 | **Repeated queries served from local disk** | Repeat loads of a cached dashboard issue ≈ 0 S3 GETs | Segment cache (§16) |
| REQ-16 | **No query engine changes below `scanPartitions`** | Range functions and transformers run unchanged | Handoff in FiloDB vector formats (§13.4) |
| REQ-17 | **Elastic query parallelism** | Changing N needs no data rewrite and gives identical results | vShard ranges (§5) |
| REQ-18 | **A clean, versioned series hash** | Job, reader and planner agree on checked-in test vectors | `SeriesHashing` v1, one Rust implementation (§5.2) |
| REQ-19 | **One implementation of the format** | Writer, reader and external connectors share one Rust library | §13 |

**Non-goals (this iteration)**
- Cutting existing partitions over from Cassandra DS (routing, backfill, decommission).
- Porting `BatchDownsampler` or the FiloDB vector encoders to Rust (§13.2).
- Range functions or PromQL execution in Rust.
- Histogram encoding details (§11). These are deferred, not optional: histograms gate rollout past
  Phase 1 (§19).
- Store gateway, raw data in S3, cross-DC repair, metadata queries on this store.

---

## 3. Decision Log

| # | Decision | Status |
|---|---|---|
| V-D1 | Container: **Vortex** files, not Parquet (§3.1) | Proposed |
| V-D2 | **Native typed samples** as per-series lists (`ts: List<i64>`, values `List<f64>`, one list per series per file); no `BinaryVector` blobs | Proposed |
| V-D3 | **Iteration 1 uses only existing Vortex encodings.** Custom encodings (e.g. delta-delta, XOR, histogram-specific) can be added later for new days; files that use them need FiloDB's encoding plugin to be read (§17). | Proposed |
| V-D4 | **Two files per tier per file set** (a key range of the span): a **series file** (labels, keys, hashes, per-series stats) and a **data file** (timestamps and values). Compliance rewrites (redacting labels, deleting series) touch only the series file (§12.8). | Proposed |
| V-D5 | **Each tier's files expire on its own TTL**; the data file holds only the schemas present in it | Proposed |
| V-D6 | **Series and data files are row-aligned**: row *i* of the data file is row *i* of the series file, Both carry a `row` column and the manifest records a pair ID, so alignment is checked on write and on read. The data file holds nothing derived from labels. A series with no data in a tier is absent from that tier's pair. | Proposed |
| V-D7 | **Data-file row blocks cut at vShard-group boundaries**: 2^7 groups of 2^(B−7) vShards, so leaf slices are block-aligned for any N ≤ 128 (bounded by min/max samples per block), and **block-major segment order** in each file (§10). Cutting at every vShard would give 3.5–7M blocks per day and footers too large to cache (§10.1). | Proposed; feasibility is spike V-S2 |
| V-D8 | **Rust owns writer, reader, segment cache, S3 client and `SeriesHashing`.** Scala keeps Spark orchestration, `BatchDownsampler`, the shard, the planner and the query engine. | Proposed |
| V-D9 | The reader hands samples to the JVM as **direct ByteBuffers in existing uncompressed FiloDB vector formats**, with synthesized chunk infos (§13.4) | Proposed |
| V-D10 | An absent label is **missing** in the Variant; a present empty value is `""` | Proposed |
| V-D11 | Every file and manifest entry records the **format version, Vortex version and encoding set** | Proposed |
| V-D12 | **Query shards decoupled from ingestion shards.** Work is divided by vShards of the DS-owned colocation hash; no ingestion hash is stored or reproduced. | Proposed |
| V-D13 | Sort key `(ws, metric, ns, vShard, canonicalLabels)`; `vShard = colocHash >>> (64 − B)`. Metric precedes namespace because `_ns_` is optional in cross-namespace queries (§5.3). | Proposed |
| V-D14 | **N = 32** query shards, **B = 11** vShard bits (up to 2,048 query shards without a rewrite) | Proposed |
| V-D15 | **Full fan-out**: every query goes to all N query shards; target-schema queries go to one | Proposed |
| V-D16 | **One time span per file pair**, covering a day (a compacted period later, §12.7). No sub-day windows: each would cost a GET for little pruning benefit on the long ranges this store serves. | Proposed |
| V-D17 | Job runs **once a day**; atomic per-day commit through a `CURRENT` pointer | Proposed |
| V-D18 | **Files per workspace, cut by size within it.** Every file belongs to one workspace. Within a workspace, the sorted run is split into file sets of about `target-file-bytes`, preferring metric boundaries, then (metric, ns), then vShard boundaries. Files span namespaces; there are no per-namespace files. Zones with min/max statistics and a sparse sort-key index prune within a file (§8.5). One bucket per region. | Proposed |
| V-D19 | **Metadata queries return empty** on this store in v1 | Proposed |
| V-D20 | **Retention is configuration**: TTLs per resolution; queries bounded by per-query limits including a GET budget | Proposed |
| V-D21 | **Read-through segment cache on local disk**, partitioned by shard affinity | Proposed |
| V-D22 | Each series row carries its **sample count** (`dpCount: u32`) in the series file, so the sample-count limit G3 is checked exactly during lookup, before any sample bytes and with no extra GET | Proposed |
| V-D23 | Labels (other than `_ws_`, `_ns_`, metric) are one **`labels` column of type Variant**, shredded per file (§8.2). Gated by spike V-S5; fallback is a map plus promoted columns. | Proposed |
| V-D24 | The shredded keys come from a **pluggable `LabelPromotionProvider`** that returns a workspace's frequently filtered labels, merged with always-shredded labels and a presence-coverage baseline (§8.3) | Proposed |
| V-D25 | **Hashed object-store paths**: data file keys start with 20 bits of deterministic entropy in base2 directories, as in Iceberg's object-store layout. Manifests stay at readable per-day paths. (§7.1) | Proposed |
| V-D26 | **Queries are scoped to one workspace.** A query must pin `_ws_` with Equals; queries without it, or whose `_ws_` In/regex matches more than one workspace, are rejected before any IO (G0, §15). The planner enforces it first: for a query whose range reaches this store, `ShardKeyRegexPlanner` and the multi-partition planners reject a `_ws_` In or regex that resolves to more than one workspace instead of splitting it into per-workspace sub-plans. The leaf check is the backstop. A 90-day query across all ~10 workspaces would touch 75k–150k files. | Proposed |
| V-D27 | **`series_hash`**: a 64-bit hash of all of a series' labels in canonical order (XXH64, its own seed, versioned with `SeriesHashing`), stored in the series file only and recomputed by compliance rewrites. It identifies a series independently of vShards and colocation, and is a fast pre-key for cross-day alignment and an identity for external engines. | Proposed |
| V-D28 | **Compliance by series-file rewrite** (§12.8): any label except the sort-order columns can be redacted or nulled, and a series deleted by a `deleted` tombstone, through an append-only compliance ledger applied by every later write. Data files are not rewritten; deleted series' data rows disappear at the next data-file rewrite or expiry. | Proposed |
| V-D29 | **Data-file footers stay out of the tail pack.** The tail pack holds the series files' tails (footer, zone maps, sparse key index) and a small **block directory** per data file: first row, byte offset and length of each row block. Data-file footers are loaded on first use into a bounded disk cache, fetched in parallel with the slice's data range, and data-file columns carry no zone maps. This keeps per-pod metadata at about 4–13 GB on disk for 35 days instead of 74–294 GB (§10.1). | Proposed; sizes measured in V-S3 |

### 3.1 Why Vortex, not Parquet (V-D1)

![Why Vortex over Parquet: how a sample column is stored and read in each format, the case for Vortex, and the trade-offs with their mitigations](images/vortex-vs-parquet.svg)

*The same column in both formats. Parquet decompresses a whole page with a general-purpose codec
before decoding and filtering, and gets time-series compression only through opaque custom blobs.
Vortex keeps lightweight, self-describing encodings, works on the encoded data, and hands Arrow arrays
to DataFusion and Flight.*

**The case for Vortex**

1. **Standard encodings that outside readers already understand.** Vortex's built-in encodings (ALP
   for floats, FastLanes delta / FoR / bit-packing for integers and timestamps, FSST and dictionaries
   for strings, run-end, sparse, constant) give time-series compression close to FiloDB's own vectors
   without anything custom (V-D3, §9.3). Every stock Vortex reader decodes them, so DataFusion, DuckDB,
   Spark, Polars and Python read our files directly (§17). Parquet's built-in encodings (PLAIN,
   dictionary, DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT) plus zstd compress floats and timestamps less
   well; the superseded Parquet design matched FiloDB's compression only by storing FiloDB
   `BinaryVector` blobs in binary cells, which no engine can read without FiloDB's decoders.
2. **Custom encodings where they pay off.** Encodings are pluggable in Vortex: a new encoding
   registers with the reader and nests inside the built-in cascade, per column and per row block.
   Histograms (§11) and later delta-delta or XOR for samples can be added this way, for new days only,
   while the rest of the file stays standard (§18). Parquet's encodings are fixed by its specification,
   so the only way to add one is an opaque blob.
3. **Arrow, Flight and DataFusion are native.** Vortex arrays convert to Arrow zero-copy, and Vortex
   ships a DataFusion integration. That matches where FiloDB's query engine is heading: Arrow Flight
   dispatch (`FlightPlanDispatcher`, Arrow-serialized range vectors) and DataFusion-based execution.
   The reader library can hand Arrow batches to a leaf or a Flight stream without a format conversion
   (§17). Parquet also decodes to Arrow, but only after decompressing and decoding whole pages.
4. **Pushdown on compressed data, with SIMD.** Vortex evaluates filters and aggregates directly on
   encoded arrays instead of decompressing everything first. Its encodings are built for vectorized
   execution: FastLanes bit-packing, delta and FoR lay values out so SIMD kernels process 1,024 values
   at a time, ALP decodes floats with a few vector instructions, and dictionary and FSST arrays
   compare codes rather than strings. A filter runs over the compact codes, a run-end or constant
   array answers a comparison or a count, sum, min or max once per run, and only the rows that
   survive are ever decoded. Queries therefore never pay to decompress all the data they touch, which
   saves CPU, memory bandwidth and decode memory (the G8 budget, §15). This design already uses it
   for label filters on dictionary codes, for slice location from the run ends of `metric`, `ns` and
   `vShard`, and for sample-limit checks from `dpCount`, all before a sample byte is fetched (§14.4,
   §15); range functions and aggregations can follow once they move into Rust. Parquet decompresses
   each page with a general-purpose codec (zstd, snappy) and decodes it before any compute; it can
   skip pages and row groups by statistics, page indexes and bloom filters, but not compute on what
   it reads.
5. **Alignment with Prometheus.rs.** Prometheus.rs is building its storage on Vortex. Its schema crate
   (`prometheus-schema`, [prometheus.rs#32](https://github.com/prometheus-community/prometheus.rs/pull/32),
   merged 2026-12-20) defines a `chunk_hot_variant_v1` layout written to `.vortex` files, chosen from
   Vortex layout microbenchmarks in [prombenchy#28](https://github.com/bwplotka/prombenchy/pull/28)
   (Vortex 0.97.0, 13 label and sample layouts). Like this design, it keeps frequently used labels
   shredded out of a Parquet Variant and the rest in a residual (V-D23, §8.2); a reviewer reported about
   80% lower write time, bytes per sample and allocations on real cluster metrics, with slower scans on
   labels that aren't shredded. Using the same format and similar layouts lets FiloDB reuse its work,
   such as time-series encodings, readers and query operators, and share data with it, with less
   integration effort than a Parquet-based store.
6. **Faster.** Vortex's own benchmarks report about 100× faster random access than modern Parquet,
   10–20× faster scans and about 5× faster writes, at similar compression. A leaf reads small slices
   at random offsets in many files, which is exactly the random-access case. These are the project's
   numbers, without published methodology on the project page; spikes V-S2 and V-S4 measure them on
   our data.

**Trade-offs**

| Trade-off | Mitigation |
|---|---|
| **Java support is behind, so JNI serves downsampled data until the query path is in Rust.** The Rust library is the reference; the Java binding and the Spark 4 connector lag it. Scala shards call the Rust reader and Spark executors call the Rust writer: a bridge to build, test and operate, native memory outside JVM accounting, and crashes or leaks that cross languages | Writer and reader are in Rust (V-D8); the JVM sees only a narrow JNI API and FiloDB vector formats (§13). Bridge rules (§13.3), budgets enforced in Rust (`native-memory-max-bytes`, G8), fault-injection tests (§22, V-R5). FiloDB already ships Rust over JNI (Tantivy index, SIMD vectors). The bridge shrinks as execution moves to Rust and DataFusion |
| **Younger project, narrower ecosystem.** Parquet is read by every engine and warehouse; Vortex support is newer and Iceberg support is "coming soon". The file format is stable from 0.36.0, but library APIs change between versions (Vortex is an incubation-stage LF AI & Data project). Parquet has standard bloom filters and page indexes; Vortex has zone maps but no documented bloom-filter layout yet | Pin versions; keep Vortex behind `filodb_ds_writer` and `filodb_ds_reader`; record the format and Vortex version per file and day (V-D11, V-R2). Stock readers cover DataFusion, DuckDB, Spark, Polars and Python, and discovery goes through FiloDB manifests until a catalog supports Vortex (V-O15). Bloom filters are planned for Vortex and can be added for new days when ready; until then sorted keys, the sparse key index and dictionary checks cover the PromQL path (V-O5) |
| **Custom encodings cost interop.** A file that uses one (e.g. for histograms) needs FiloDB's encoding plugin in every outside reader | Custom encodings only where they pay off; an optional canonical layout with built-in encodings, or the plugin shipped for DataFusion, DuckDB and Python (V-O8) |
| **Less operational familiarity.** Fewer engineers and tools know Vortex than Parquet | The `vx` CLI for file inspection, the shared reader library, and the DuckDB/Python readers for ad-hoc checks (§17) |

---

## 4. Background: Today's Downsample Path

```mermaid
flowchart LR
  RC[(Raw Cassandra)] -->|"every 6h<br/>token-range splits"| DJ["DownsamplerMain<br/>chunks"]
  RC -->|"every 6h<br/>per shard"| IJ["DSIndexJobMain<br/>part keys"]
  DJ --> DSC[(DS Cassandra keyspace)]
  IJ --> DSC
  DSC -->|bootstrap| SH["DownsampledTimeSeriesShard<br/>Lucene index"]
  SH -->|"per-series reads"| DSC
```

Facts that shape this design (citations in the appendix):
- **Index and lookup.** `DownsampledTimeSeriesShard` uses a Lucene part-key index, and `lookupPartitions`
  loads every matching record onto the heap. Limits are size estimates (`timeSeriesScanned`,
  `timeSeriesSamplesScannedBytes`, `rawScannedBytes`).
- **Chunk reads.** `scanPartitions` does one Cassandra read per series. The resolution is the finest one
  whose TTL covers the query start.
- **Ingestion hashes aren't reusable.** Raw ingestion picks a shard from `shardKeyHash` and
  `partitionKeyHash`. `partitionKeyHash` has several inconsistent implementations: Prometheus input
  hashes sorted key/value pairs excluding `le`; another record type uses Scala `tags.hashCode`; Influx
  has its own; the planner's target-schema path hashes values only. A job that sees only part keys
  can't reproduce them, which is why this store defines its own hash (§5.2).
- **Chunk job.** It splits by Cassandra token range and has no notion of shard.
- **Downsample schemas** and their downsamplers are configured in `filodb-defaults.conf` (§6).

---

## 5. Query Sharding: Virtual Shards (vShards)

### 5.1 Principle

![vShards and query shards: 256 fixed hash slots, owned in contiguous ranges; changing N moves no data](images/vshards.svg)

*Every series hashes to one of 2,048 vShards. Query shards own contiguous ranges of them, so N can change
without rewriting data; target-schema queries go to one shard; a large run cut across files is cut on
vShard boundaries.*

- The **raw cluster** keeps its ingestion shards. The **downsample cluster** has its own **N query
  shards** (default 32) and its own pod count.
- No shard number is stored. Every series carries a **colocation hash** and a **virtual shard
  (vShard)** derived from it: one of a fixed space of 2^B vShards (2,048 at B = 11). vShards are fixed per
  day; each of the N query shards owns a contiguous range of them, so N can change without moving data.
- **The store owns its hash.** Ingestion hashes aren't reused. `SeriesHashing` is shared only by the
  writer (which stores it), the reader, and the planner (which recomputes it for target-schema routing).
  There is one implementation, in Rust; Scala calls it through JNI (§13.3).

### 5.2 `SeriesHashing` v1 (frozen per version; checked-in test vectors)

```
input:  the series' labels L, including _ws_, _ns_ and the metric under the dataset's metric column name
        the target schema T effective for (ws, ns) on the day (time-versioned config, as today)

colocLabels(L) =
  if T non-empty and L contains every label of K = {_ws_, _ns_} ∪ T :  K
  else                                                             :  keys(L) − excludedLabels   // default {le}

canonical(S) = concat over k in S, sorted by unsigned UTF-8 bytes of k:
                 uvarint(len(k)) ‖ k ‖ uvarint(len(v)) ‖ v          // v = L(k) as UTF-8

colocHash = XXH64(canonical(colocLabels(L)), seed = 0x46494C4F44535631)   // "FILODSV1"
vShard    = colocHash >>> (64 − B)                                         // B = 11 → 2,048 vShards
```

- **Keys and values** are both hashed, in **canonical order**, with an **unambiguous** length-prefixed
  encoding. One function covers every input format, computed from the part key alone. 64 well-mixed
  bits make the top B bits directly usable. It is language-independent and reimplementable from this
  spec.
- **Colocation semantics:**
  - **Target schema.** Series with equal values for `{_ws_, _ns_} ∪ T` share a vShard, so they land on
    the same query shard for every N, and joins and aggregations across them need no shuffle.
  - **Histogram buckets.** Without a target schema, `le` is excluded, so all buckets of a Prometheus
    histogram share a vShard and leaf-level `histogram_quantile` stays correct. `excludedLabels` is
    dataset config, recorded per day.
- **Versioning.** The hash version is recorded per day (§7.3). A future v2 applies to new days only.
  A version change inside a query range is handled like a target-schema change (§5.5).

### 5.3 Layout: one sorted run per day, vShard inside each (ws, metric, ns) run

```
sort key: (ws, metric, ns, vShard, canonicalLabels)

day D, all series in sort order; a new file at every ws boundary, and by size within a ws:
  │ ws=acme f0 ─────────────────────────────│ ws=acme f1 ────────────────────│ ws=beta f2 ──── …
  │ metric=cpu … metric=http_requests …………… │ … http_requests │ latency …     │ metric=cpu …
                                            ↑ size cut at a vShard boundary   ↑ ws boundary: always a cut

inside one metric run:
  metric = http_requests ─────────────────────────────────────────────────────────────────────────
    ns = billing: vShard 0 … 2047 │ ns = cart: vShard 0 … 63 │ 64 … 127 │ … │ 1984 … 2047 │ ns = search: …
                                                 └ q-shard 0 ┘ └ q-shard 1 ┘   └ q-shard 31 ┘    (N = 32: 64 vShards/shard)
    within a vShard: rows sorted by canonical labels
```

- **Why metric before namespace.** `_ns_` is optional in queries: cross-namespace queries such as
  `sum by (_ns_) (rate(http_requests_total{_ws_="acme"}[5m]))` pin the workspace and metric but not the
  namespace. With `ws, metric, ns`, all of a metric's rows across namespaces form one contiguous metric
  run, usually in one file, and its per-namespace sub-runs sit next to each other, so a cross-namespace
  slice coalesces into the same GETs. With `ws, ns, metric`, the same query would need a metric lookup
  inside every namespace's row range, with reads scattered across the file or across files.
- **Why per-workspace files, cut by size.** Within a workspace the day is one sorted run, so a file
  boundary is just a point in its key space; the manifest records each file's first and last key
  (§7.3). There is no need for a file per namespace: a query finds its files by binary search on key
  ranges, and its zones within a file by the sparse key index (§8.5). Small namespaces share files
  without a separate packing mechanism, and large metrics spread over several files. Workspace
  boundaries stay file boundaries, which keeps tenants' bytes apart, makes deleting a workspace a file
  delete, and keeps label promotion per workspace (§8.3).

- Query shard *k* of N (N = 2^n ≤ 2^B) owns vShards `[k·2^(B−n), (k+1)·2^(B−n))`. That is one
  contiguous row range per (ws, metric, ns) run, the same in the pair's series and data files.
- **A large run split across files** is cut at a vShard boundary, so each file holds a vShard sub-range
  of it. A leaf skips files whose key range lies outside its vShards, so it still reads about one file
  per run.
- **Changing N** is a planner and cluster configuration change; no data is rewritten.
- If N > 2^B for old days with a smaller B, shards share vShards and the reader adds a per-row check on
  the next bits of `coloc_hash`. That's slower but correct. B is recorded per day.

**Finding a shard's slice needs no per-row hashing:** the key index narrows a file to a few zones, and
the run ends of `metric`, `ns` and `vShard` give the slice's rows directly (§14.4 and its figure).
Without the vShard in the sort key, every shard would read all of a run's labels, evaluate a hash per
row, and fetch samples scattered across the whole run.

### 5.4 Fan-out and leaf routing

```
leaf i (0 ≤ i < N) covers query shard i  →  vShards [i·2^(B−n), (i+1)·2^(B−n))  →  executes on shard i's owner
```

- **Full fan-out (V-D15).** Every query goes to all N query shards, as raw queries go to all ingestion
  shards today. The only narrowing is target-schema single-leaf routing (§5.5).
- **Any pod can read any file.** Shard ownership only gives cache affinity. Ownership and failover use
  `ShardMapper` as today, with N shards.
- **Leaf plan.** `MultiSchemaPartitionsExec` gains `vShardRange: Option[(Int, Int)]`, serialized in
  `ProtoConverters`, with the executing shard as its `shard`. The Cassandra path ignores it. A range
  wider than one shard is allowed, which leaves room for range-aware fan-out (V-O7).

### 5.5 Target schema

- **Single-leaf routing.** When a query pins every label of `{_ws_, _ns_} ∪ T` with Equals, the planner
  computes `colocHash` and the vShard with `SeriesHashing`, using the hash version recorded for the days
  in range, and dispatches one leaf to that vShard's shard.
- **The job records the target schema used** per (ws, ns) per day in the manifest's `NsInfo` table
  (§7.3), loading the same time-versioned target-schema provider as the planner.
- **A target-schema or hash-version change inside a query's range** can move a series to another
  vShard between days, which would split it across leaves and give wrong window results at the
  boundary. The planner **splits the query in time at each change point** and stitches the segments
  with `StitchRvsExec`, handling lookback as `LongTimeRangePlanner` does at the raw/DS boundary. Changes
  are rare. To verify: how the raw cluster handles the same case today (V-O10).
- **Known risk: vShard skew.** A coarse target schema on a large metric puts all of it in one vShard
  and one query shard, however large N is. A vShard-size histogram tracks this (V-O11).

### 5.6 Choosing N (V-D14)

| N (with 32 pods) | GETs per query | Parallelism for one large query | Notes |
|---|---|---|---|
| 16 | lowest | 16 leaves | Slow for huge metrics |
| **32** (proposed) | low | 32 leaves plus intra-leaf parallelism | Good default for < 1 QPS sustained, 5–10 QPS peaks |
| 64–128 | 2–4× N = 32 | 64–128 leaves | If large-query latency is CPU-bound |

Start at N = 32, B = 11. N can grow to 2,048 without rewriting data, so resharding is not expected.
Up to N = 128, leaf slices stay aligned to data-file row blocks; above it, each run's slice reads at
most one partial block at each edge (§10, Rule 1).

---

## 6. Data Model: Series File and Data File

Each tier writes, per key range, a **series file** (labels, keys, hashes and per-series stats, §8) and
a **data file** with the span's timestamps and values (§9), one row per series that has data in that
tier; the figure in §10 shows them side by side.

- **Row-aligned pair (V-D6).** Row *i* of the data file is row *i* of the series file. Both carry a
  `row` column (Sequence encoding, about 0 bytes) and the pair ID in their metadata, so the writer, the
  reader and external engines can check the alignment. Pairs of different tiers are independent.

**Why two files (reasoning).** Everything that may have to change after a day is written, for compliance,
lives in the series file: the labels. Keeping it separate from the much larger data file means that
redacting labels or deleting series rewrites only the series file (about 2–5% of the bytes, §23.2), S3 to S3,
and publishes a new manifest generation pairing it with the unchanged data file (§12.8). The data file
holds only row numbers, timestamps and values, so compliance work never touches it.

**Resharding is not a reason to rewrite.** With B = 11 (2,048 vShards, V-D14), query parallelism can
grow to 2,048 shards by changing only the ownership map, so vShard and colocation values are written
once and treated as fixed, like the other sort-order columns.
- **Per-series lists (V-D2).** In the data file, a series' timestamps and values are each one list:
  `ts: List<i64>` and `List<f64>` per value column. Physically, a Vortex `List` is an offsets array plus
  one flat child array holding all series' values back to back. The child arrays get the same
  encodings a flat column would (§9.3), so bytes and decode cost are the same as a long-format table.
  The offsets replace any stored series ordinal.
- **Files per tier (V-D4, V-D5).** Each tier's TTL is a file delete of its pairs. Every tier's series
  files carry their own labels: with ~80M distinct series a day (churn on 40M active) at 150–500 B
  each, 12–40 GB per day against about 0.83 TB of 1m samples, 1.5–5% (§23.2).
- **Schemas as nullable struct fields.** In the data file, each downsample schema present in the file
  is a nullable struct of its value lists. A row has data only in its own schema's struct; the others are
  null, which costs about nothing with Sparse or Constant encoding and validity. `ts` is shared by all
  schemas. Only schemas that occur in the file become columns, which keeps footers small; a typical
  workspace uses a handful.
- **Sample counts with the series (V-D22).** The series file carries each series' sample count
  (`dpCount: u32`), so the sample-count limit (G3) is checked exactly from the series slice, before any
  data bytes are fetched (§15).
- **Joined on `row`.** External engines join the two files on `row` (§17).

Downsample schemas (from `filodb-defaults.conf`):

| Group | Schemas | Value columns after `ts` |
|---|---|---|
| Gauge | `ds-gauge` | min, max, sum, count, avg (`f64`) |
| Counters | `prom-counter`, `delta-counter` | last or sum (`f64`) |
| Pre-agg | `preagg-gauge`, `preagg-gauge-v2`, `preagg-delta-counter` | 4–8 `f64` columns |
| Histograms | `prom-histogram`, `delta-histogram`, `delta-histogram-v2`, `otel-cumulative-histogram`, `otel-delta-histogram`, `otel-exp-delta-histogram`, and the pre-agg variants | sum, count (`f64`), histogram, optionally min/max/last (`f64`) |

---

## 7. Storage Layout, Manifests and Commit

### 7.1 vShard, prefixes, files

S3 throttles requests per key prefix and splits prefixes into new partitions only as load grows, which
takes 30–60 minutes per split. A Hive-style layout (`day=D/ws=…/…`) puts every file a query reads under
one prefix. It also puts the **newly committed day**, which every dashboard reads at once right after
the commit (§12.5), under a prefix that S3 hasn't split yet, which is the worst case for
`503 SlowDown`. Data files therefore start with hash entropy (V-D25), following Iceberg's
`ObjectStoreLocationProvider` layout.

```
s3://filodb-ds-<cell>-<region>/<root>/<dataset>/            (one bucket per region)
├── _manifest/                                               small, readable, low request rate
│   └── day=2026-11-27/
│       ├── CURRENT                                          {"generation":"g-01JDX…", "previous":…}
│       └── g-01JDX…/
│           ├── manifest.pb.zst                              file entries in key order, with key ranges and full data paths
│           ├── tails.bin                                    series-file tails + data-file block directories, key order
│           ├── promotion.pb                                 label promotion snapshot (§8.3)
│           └── _SUCCESS
├── data/                                                    every data file, behind 20 bits of entropy
│   ├── 0101/0110/1001/10110010/day=2026-11-27/ws=acme/g-01JDX…-f00017.1m.series.vortex
│   ├── 1100/0011/0111/01001110/day=2026-11-27/ws=acme/g-01JDX…-f00017.1m.data.vortex
│   ├── 0010/1111/0000/11010001/day=2026-11-27/ws=beta/g-01JDX…-f00018.1m.series.vortex
│   └── …
└── _rejects/day=2026-11-27/g-01JDX…/part-*.json.zst
```

- **Entropy.** `entropy = top 20 bits of XXH64(logicalKey, seed = "FILODSP1")`, where
  `logicalKey = dataset/day/ws/fileIndex/part/res/kind/generation`. It is written in base2, split into three
  4-bit directories plus an 8-bit directory, as Iceberg does. Base2 suits S3's prefix splitting on
  general-purpose buckets, and the directory levels let orphan cleanup list the bucket in parallel.
- **Each file gets its own entropy**, so a file set's files, and neighbouring files, land
  under different prefixes and a query's reads spread across partitions.
- **Every day shares the same entropy space.** A new day's files land under prefixes S3 has already
  split for earlier days, so the burst after a commit doesn't hit a cold prefix.
- **Readable names after the entropy.** `day=` and `ws=` follow the entropy for operators and
  debugging. Files span namespaces, so paths carry no ns; the manifest maps key ranges to files. Names
  are never parsed: readers take full paths from the manifest. Setting `partitioned-paths = false` drops
  them and appends the last 8 entropy bits to the file name, as in Iceberg, for shorter keys.
- **Manifests stay unhashed** under `_manifest/day=D/`. Each pod reads them at about 2 GETs per day at
  bootstrap plus a refresh every 10 minutes, far below per-prefix limits, and readable paths keep
  bootstrap and debugging simple.
- **Paths are deterministic.** A retried task rewrites the same keys, and the manifest is the only
  index, so readers never derive or list paths.
- **No shard in paths or files.** A file holds a sort-key range: all 2^B vShards of the runs it holds
  whole, and a vShard sub-range of a run that was cut at a file boundary.
- **Files are per workspace**, so a single-ws query never reads another workspace's bytes. Deleting a
  workspace means deleting the files its manifest entries list, not a prefix delete.
- **Paths use URL-safe escaping** of ws values.
- **Generation in names**, so files are immutable. Readers only follow `CURRENT` → manifest.
- **A series file and a data file per tier (V-D4).** The writer emits each file's segments in
  block-major order (§10), so a leaf pays one GET for its series slice and one for its data slice.
- **Object count.** With `target-file-bytes = 1 GiB` and about 0.83 TB of 1m data per day (§23.2),
  size cuts give about 770 file pairs per day per cell (about 77 per workspace across ~10 workspaces),
  each holding about 104k series (≈ 80M distinct series a day): about 1,500 objects per day. Kept 35 days (Option 2), that is about
  54k objects; Option 3's monthly files bring it to about 0.13–0.14M (§23.2). PUT cost is negligible.
- **Object tags** on every file: `tier`, `kind` (`series` or `data`), `res`, `day`, `generation`. They
  drive lifecycle expiry (§7.2).

### 7.2 Retention (V-D20)

With hashed paths, a day is no longer one prefix, so expiry is driven by **object tags and manifests**,
not prefix deletes.

- **TTLs per tier are configuration** (§12.7, §20). Iteration 1 (Option 2) keeps 1m daily files for
  35 days; the target (Option 3) adds 15m monthly files kept 2 years. Nothing in the
  format, layout or reader assumes a particular retention.
- **Primary mechanism: S3 lifecycle rules on tags.** One rule per tier, expiring objects by age, e.g.
  `tier=1m-daily` after `ttl + slack`.

  Each file carries its own labels, so no file has to outlive its tier.

  Files are written about a day after their data day, so object age tracks data age, and the slack
  (default 2 days) covers late or re-run jobs. Lifecycle rules apply to existing objects when they
  change, so **extending or shortening a TTL** is a rule update.
- **Retention job.** It runs daily and is the source of truth for what queries see:
  - It deletes `_manifest/day=D/` once D is older than the longest TTL, and drops expired resolutions
    from the reader's view by TTL (readers never select an expired resolution anyway).
  - It deletes files listed in expired manifests that lifecycle hasn't removed yet, using the paths in
    the manifest. No bucket listing is needed.
  - It handles files whose object age doesn't match their data day, e.g. a resolution backfilled
    months later, by deleting them explicitly at the day's expiry.
- **Adding a tier** (e.g. Option 3's 15m monthly files) applies to new periods. Older ones can be
  backfilled by a rollup job over an existing tier's files, S3 to S3, writing new files and a new
  manifest generation; nothing else is rewritten (§12.7).
- **Old generations** are deleted after `generation-gc-grace` (24h). A new generation can reference
  files of an older one (e.g. after a tier backfill), so GC deletes only files
  that no live generation's manifest references.
- **Orphans** (files from failed or superseded job attempts that no manifest references) are removed
  by an orphan sweeper. It lists `data/` in parallel by entropy directory and deletes unreferenced files
  older than `orphan-grace` (default 3 days). Lifecycle rules bound their lifetime in any case.
- **S3-compatible stores** without tag-filtered lifecycle rules fall back to the retention job
  deleting manifest-listed files (V-O16).

### 7.3 Manifest and tail pack (per day)

```protobuf
message FileTail   { uint64 fileSize = 1; uint64 tailOffset = 2; uint32 tailLength = 3;
                     uint64 packOffset = 4; uint32 packLength = 5; }   // pack holds the series tail or the data block directory (V-D29)
message FilePair {                                                  // one per tier: a series file and a data file, row-aligned
  string res = 1;
  string seriesPath = 2; FileTail seriesTail = 3; string seriesGeneration = 4;   // may be newer than the data file's
  string dataPath = 5;   FileTail dataTail = 6;   string dataGeneration = 7;   // dataTail: footer location for lazy loads
  uint64 rowCount = 8;                                              // same in both files
  repeated string schemas = 9;                                      // schemas present in the data file
  uint64 samples = 10; uint64 sampleBytes = 11;                     // in the data file
  uint32 zoneCount = 12;                                            // zones in the series file's key index (§8.5)
  bytes pairId = 13;                                                // random ID in both files' metadata; alignment check (V-D6)
  bytes seriesDigest = 14; bytes dataDigest = 15;                   // logical digests (§12.6.3)
  int64 spanStartMs = 16; int64 spanEndMs = 17;                     // time span the pair covers, [start, end); one day today
}
message SortKey    { string ws = 1; string metric = 2; string ns = 3; uint32 vShard = 4; }   // prefix of the sort key
message FileEntry {                                                 // one per file set, sorted by firstKey
  uint32 index = 1; uint32 part = 2;                                // part > 0 only after a hard-cap spill (§12.4)
  repeated FilePair files = 3;                                      // one per tier, same key range
  SortKey firstKey = 4; SortKey lastKey = 5;                        // inclusive key range of the file set's rows
  uint64 minTs = 6; uint64 maxTs = 7;
  map<string, uint64> samplesPerRes = 8;
}
message WsSection { string ws = 1; uint32 firstFile = 2; uint32 numFiles = 3;   // files of one ws are contiguous
                    uint64 tailPackOffset = 4; uint64 tailPackLength = 5; }
message NsInfo {                                                    // one per (ws, ns) present this day, sorted
  string ws = 1; string ns = 2; uint64 seriesCount = 3;
  map<string, uint64> samplesPerRes = 4;
  TargetSchema targetSchema = 5;                                    // labels + version used this day (§5.5)
}
message DayManifest {
  string dataset = 1; string day = 2; string generation = 3;
  uint32 formatVersion = 4; string container = 5; string vortexVersion = 6;   // V-D11
  repeated string encodingSet = 7;                                             // allowed encodings used
  uint32 vShardBits = 8;
  uint32 hashVersion = 10; repeated string hashExcludedLabels = 11;            // §5.2
  repeated FileEntry files = 12; repeated NsInfo namespaces = 13;
  uint64 createdAtMs = 14; string previousGeneration = 15;                     // §12.6.2
  bytes settingsDigest = 16;      // digest of the settings this day was written with (§12.6.4)
  bytes contentDigest = 17;       // digest over all files' logical digests, excluding paths and generation
  bytes inputDigest = 18;         // digest of the inputs: part-key set and raw chunk metadata read
  RerunInfo rerun = 19;           // empty for a first run
  repeated WsSection wsSections = 20;                                          // sorted by ws
}
message RerunInfo { string reason = 1; bool forced = 2; string rewriteFormat = 3; DiffSummary diff = 4; }
```

- **One manifest and one tail pack per day per cell.** Every pod caches all of them, because any leaf
  can touch any file.
- **File lookup.** `files` is sorted by key range and the ranges don't overlap. A query binary-searches
  `wsSections` for its workspace, then that workspace's files with the bound it can derive from its
  filters: `(metric)` or `(metric, ns)`, plus the leaf's vShard range when a file's first and last keys
  share the same run. Typically one or two files match per (ws, metric). `WsSection` offsets allow
  ws-only range reads of the tail pack.
- **`NsInfo`** carries per-namespace statistics (for G1, range-aware fan-out V-O7 and operators) and
  the target schema; with ~10 workspaces of 10–20 namespaces each, it is 100–200 entries per day.
- **What the tail pack holds (V-D29).**
  - **Series files:** the whole tail (Vortex footer, zone maps and the sparse key index in `filodb.meta`).
    Series files have few row blocks (§8.1), so these tails are small, and locating a slice
    (§14.4 steps 1–4) needs no GET.
  - **Data files:** only a **block directory**: per row block, `(firstRow, byteOffset, byteLength)`,
    about 16 B per block. With block-major order (§10, Rule 2) it maps a slice's rows to the one byte
    range to fetch, and gives G4 its byte counts, without opening the data file's footer.
  - **Data-file footers** are not packed. `dataTail` records where each one is, and a pod loads it on
    first use into its footer disk cache (§16), in parallel with the slice's data GET, so a cold file
    costs one extra GET but no extra round trip. §10.1 has the sizes behind this choice.

### 7.4 Commit protocol (atomic per day)

```mermaid
sequenceDiagram
  participant D as Spark driver
  participant T as Spark tasks
  participant S3
  participant R as DS pods
  D->>S3: PUT _manifest/day=D/_LOCK If-None-Match (lease)
  D->>S3: GET CURRENT and live manifest (ETag E, generation L)
  D->>D: G = monotonic ULID greater than L (§12.6.2), pin the day's settings
  T->>S3: PUT Vortex files under hashed paths (multipart, tagged)
  T-->>D: per-file stats, footer bytes, logical digests
  D->>D: checks: row counts per file, shrink guard, digests vs live
  D->>S3: PUT _manifest/day=D/G/manifest.pb.zst, tails.bin, promotion.pb, _SUCCESS
  D->>S3: PUT CURRENT with generation G, If-Match E (commit point)
  D->>S3: DELETE _LOCK
  R->>S3: periodic GET CURRENT (last few days)
  R->>S3: on change: GET manifest + tail pack, swap day atomically
  Note over R: queries pin the generation they saw, G_old deleted after the GC grace period
```

- S3 has strong read-after-write consistency, so `CURRENT` flips atomically. Cache keys include the
  generation.
- The `If-Match` on `CURRENT` makes the swap a compare-and-swap. A run whose view of the live
  generation is stale fails instead of overwriting a newer commit.
- If the new data matches the live generation, there is **no swap** (§12.6.4). The stored result is
  then unchanged.
- Reruns follow the same protocol with the rules in §12.6.

---

## 8. Series File

![Series file layout: layout tree, where the pruning stats live, block-major byte order and the lookup steps that use each stat](images/vortex-series-file-layout.svg)

*The series file's Vortex layouts (zoned → chunked → struct), its columns and encodings, and where each pruning statistic lives: the manifest, `filodb.meta` and zone maps are cached metadata, and the per-row columns come with the slice's one GET.*

### 8.1 Columns

| Column | Logical type | Expected encodings (built-in) | Purpose |
|---|---|---|---|
| `ws` | Utf8 | Constant (files are per ws) | Part key |
| `metric` | Utf8 | Dict, run-end on codes (sorted) | Sort key; metric-run lookup |
| `ns` | Utf8 | Dict + run-end (sorted within each metric run) | Sort key; namespace sub-run lookup; part key |
| `vShard` | u16 | Run-end (≤ 2^B runs per (ws, metric, ns)) | Slice location (§5.3) |
| `coloc_hash` | u64 | Flat | Per-row split of a vShard if N ever exceeds 2^B |
| `row` | u32 | Sequence | Row number; alignment and join key with the data file |
| `series_hash` | u64 | Flat | Hash of all labels (V-D27); cross-day pre-key; identity for external engines; recomputed by compliance rewrites |
| `deleted` | bool | Constant / Sparse (almost always false) | Series deleted by a compliance rewrite (§12.8); labels nulled, data row skipped |
| `labels` | **Variant** (Vortex `ParquetVariant`), shredded (§8.2) | Per child, see §8.2 | All other labels |
| `schema` | u16 | Dict / run-end | Downsample schema ID |
| `min_ts`, `max_ts` | i64 | FastLanes delta / FoR + bit-packing | First and last sample in the span; time filter |
| `dpCount` | u32 | RLE / Constant / bit-packing (mostly equal per metric, e.g. 288 at 5m per day) | Sample count; exact G3 check during lookup (V-D22) |

- `_ws_`, `_ns_` and the metric stay top-level columns rather than Variant fields, because they drive
  routing, sorting and slicing.
- **Read first**, so a lookup reads only the series file and the reader can check limits before
  fetching any data bytes (§15). The segment cache keeps it in its own pool (§16).
- **No per-tier columns.** Each tier has its own series file, listing only the series with data in that
  tier.
- **Rewritable on its own** for compliance (§12.8): about 2–5% of a pair's bytes (§23.2).
- **Row blocks.** The series file is cut into row blocks of 4k–64k rows, at vShard boundaries where
  possible (§10). Each row block is a zone (§8.5).
- **Bloom filters.** Vortex has no documented bloom filter layout, though a `vortex-index` crate exists
  (V-O5). Until that's resolved, high-NDV Equals filters rely on dictionary checks within the slice.

### 8.2 Labels as a shredded Variant (V-D23)

Variant is the Parquet semi-structured type (`VARIANT(1)`; spec in `VariantEncoding.md` and
`VariantShredding.md`). Vortex implements it as the `ParquetVariant` encoding, with shredding and
import and export of Arrow's canonical Parquet Variant extension type.

```
labels: Variant
├── metadata      Binary  one shared, sorted key dictionary per file (sorted_strings = 1) → Constant, ≈ 0 bytes
├── typed_value   Struct                       shredded keys = the promotion set for the file (§8.3)
│   ├── job       { typed_value: Utf8  (Dict + FSST, Sparse when mostly missing),  value: Binary (all null) }
│   ├── instance  { typed_value: Utf8, value: all null }
│   └── …
└── value         Binary  residual object with the non-shredded keys; null for rows that have none
```

- **Shared metadata.** Every row uses the same metadata: a sorted dictionary of all label keys in the
  file. The spec doesn't require a row's metadata to list only keys that row uses. The column is
  constant, and field IDs are 1–2 bytes.
- **Missing vs empty (V-D10).** A key is missing when both its `value` and `typed_value` are null. A
  present empty value is `typed_value = ""`. Label values are always strings, so a shredded key's
  `value` column is always null.
- **Statistics are valid for skipping.** The spec allows skipping on a `typed_value` column's
  statistics when the matching `value` column is all null, which always holds here.
- **Residual.** Keys that aren't shredded go into the top-level `value` as a Variant object. Fields are
  sorted by key bytes, as the spec requires, and no shredded key may appear there. With good coverage
  (§8.3) the residual is null for most rows.
- **Shredding differs per file and per day**, as the spec allows. Readers take the shredded keys from
  `filodb.meta` (§8.4) and never assume a common shape across files.
- **Part key reconstruction** (not stored). Rust merges the shredded fields and the parsed residual,
  both sorted by key, into one sorted label list. Scala rebuilds the key with
  `RecordBuilder.partKeyFromLabels(schema, metric, {ws, ns} ∪ labels)`. The writer verifies, for every
  row, that the rebuilt key is byte-identical to the original (§12.4).
- **Fallback.** If spike V-S5 fails, the same promotion set drives a map plus promoted columns
  (`l_<label>` Utf8 columns plus `l__other: Map<Utf8, Utf8>`), and the reader library still exposes a
  single logical `labels` column. Either layout is chosen per day, so switching is a per-day change.

### 8.3 Promotion: which keys are shredded (V-D24)

The shredded set per file and day is:

```
shredded(file, D) = always-shredded(ws)
                  ∪ provider.frequentlyFilteredLabels(dataset, ws, D)  ∩ keys present in the file
                  ∪ coverage(file, D)            keys present in ≥ coverage-min-fraction of the file's rows
capped at max-shredded-labels, filled in that order of precedence (provider keys by descending weight)
```

**Provider interface** (Scala, loaded by class name in the Spark driver, stage 2):

```scala
trait LabelPromotionProvider {
  /** Labels frequently used in filters for this workspace, most valuable first. */
  def frequentlyFilteredLabels(dataset: String, ws: String, day: LocalDate): Seq[PromotedLabel]
}
final case class PromotedLabel(name: String,
                               weight: Double,                     // relative filter value
                               namespaces: Option[Set[String]],    // None = all namespaces of the ws
                               metrics: Option[Set[String]])       // hint for future intra-vShard sort labels
```

| Implementation | Source |
|---|---|
| `StaticLabelPromotionProvider` (default) | `always-shredded-labels-by-ws` config only |
| `QueryLogLabelPromotionProvider` | A daily label-usage table built from query logs of alerts and dashboards: PromQL parsed to `LogicalPlan`, `ColumnFilters` counted per (ws, ns, metric, label, matcher kind), weighted by frequency and estimated selectivity |
| `CompositeLabelPromotionProvider` | Union of providers, weights combined |

- **Stability.** Providers apply hysteresis: a label is promoted after its score stays above a threshold
  for *k* days, and demoted after *m* days below it. A change only affects new days.
- **Determinism.** The driver snapshots the provider's answer per workspace into the day's generation
  (`_manifest/day=D/g-…/promotion.pb`). Re-running a day reuses the snapshot, so the layout is reproducible.
- **Failure.** If the provider fails or times out, the job uses the previous day's snapshot, then
  always-shredded plus coverage. The job never fails because of the provider.
- **Files span namespaces** of one workspace, and the provider's namespace hints are merged into the
  workspace's set.
- **What promotion buys.** The reader rebuilds every matched series' full part key, so all labels of
  matched rows are read anyway. Promotion speeds up **filtering and pruning**: dictionary evaluation on
  a typed column instead of parsing residual objects, and later zone stats and sort labels (V-O19).

### 8.4 File metadata (`filodb.meta`)

Stored as a Vortex user metadata segment, so it lives in the cached tail. It holds the format version,
the shredded keys with per-key row counts and NDV, residual key names with row counts, the provider
snapshot ID, and the sparse sort-key index (§8.5). An Equals filter on a key that is in neither list
prunes the whole file.

### 8.5 Zones and the sort-key index

Files are cut by size only (V-D18), so one file may hold thousands of (ws, metric, ns) runs. Pruning
inside a file must therefore be cheap and must not read the key columns of the whole file.

- **Zones are row blocks.** The series file uses Vortex's chunked layout with one chunk per row block
  (§10), wrapped in a `zoned` layout that keeps per-zone statistics for every column: min, max, null
  count, and for dictionary columns the zone's distinct-count.
- **Sparse sort-key index.** The writer also records, per zone, the sort-key prefix `(metric, ns,
  vShard)` of its **first and last row**. Because the file is sorted, these entries are ordered, unlike
  per-column min/max of `ns` or `vShard` in a zone that spans a metric or ns boundary. A lookup
  binary-searches them to get the zones that can hold the metric, narrowed by `_ns_` and the leaf's
  vShard range. At 4k–64k rows per zone and about 104k series per file (§7.1), the index is only
  about 2–26 entries per file, so zones prune little inside a file (V-O33).
- **Column zone maps** prune the remaining zones for other predicates: `min_ts`/`max_ts` for the time
  range, and shredded `typed_value` min/max for Equals/In on promoted labels (valid for skipping, §8.2).
  Zone maps on `dpCount` give a per-zone G3 bound before the slice is read (§15).
- **Both live in the series file's tail.** The key index is in `filodb.meta`, and the writer places the
  zone-map segments next to the footer, so both are in the tail pack every pod caches (V-D29). Data
  files carry no zone maps: min/max of sample values never prunes a PromQL lookup, and the useful
  statistics (`min_ts`, `max_ts`, `dpCount`) are already per series in the series file.
  Finding a slice needs no GET until the slice's own key-column segments (§14.4 step 5), which are
  usually cache hits.
- **Interop.** Stock Vortex readers use the zone maps for pushdown; the key index is an optimization
  only FiloDB's reader library needs (§17). Exact layouts are open (V-O19).

---

## 9. Data File and Encodings

![Data file layout: layout tree, block directory and lazy footer, row blocks cut at vShard-group edges, block-major byte order](images/vortex-data-file-layout.svg)

*The data file has no zone maps. Its row blocks are cut only at vShard-group edges, so leaf slices stay block-aligned for N ≤ 128. The block directory in the tail pack maps a slice to one byte range, and the footer loads lazily.*

### 9.1 Shape

```
data file  <file>.<res>.data.vortex                row i = row i of the series file
  struct {
    row:  u32                                       Sequence; same as the series file's row i (V-D6)
    data: struct {                                  the pair's span (§9.2)
      ts: List<i64>,
      <schema>: struct { <value col>: List<f64> | List<histogram>, … },   nullable; only schemas in the file
      …
    }
  }
```

- **Lists are sorted by `ts`**, and all value lists of a series have the same length as its
  `ts` list. The writer asserts it.
- **Example**, a file with gauges and Prometheus counters at 5m:
  `data: { ts, ds-gauge: { min, max, sum, count, avg }, prom-counter: { last } }`.
  A gauge row has `prom-counter` null; a counter row has `ds-gauge` null.
- **New schemas** in a file simply add struct fields for that day. Readers take field names from the
  footer and never assume a fixed set.

### 9.2 Time span (V-D16)

- **One span per file pair**: one day today, a week or a month after compaction (§12.7). A leaf pays
  one data GET per pair it touches.
- **Explicit spans.** The manifest records each file's span (`FilePair.spanStartMs`, `spanEndMs`), and
  readers use only that, never the day start, so a longer span needs no format change.
- **Trade-off.** A query shorter than the span reads the span's samples for its series: up to 24× for a
  1h range over a day. This store mostly serves long ranges, so this is accepted; sub-day splits would
  cost a GET each.

### 9.3 Encodings

Iteration 1 uses only encodings that already exist in Vortex (`develop`, Dec 2026):

| Encoding | Where | Use here |
|---|---|---|
| **ALP** (and ALP-RD) | `encodings/alp` | All `f64` value columns |
| **RLE** | `encodings/fastlanes/src/rle` | Repeated values (counts, flat gauges) |
| **REE** (run-end) | `vortex-array/src/arrays/runend` | Slow-changing values; null runs of other schemas |
| Others | `fastlanes` delta / FoR / bit-packing, `sequence`, `pco`, `fsst`, `sparse`, `zigzag`, `zstd`, Dict, Constant | See below |

New encodings, for example delta-delta for timestamps or XOR (Gorilla) for floats, can be added later as
custom encodings for new days, like any other format evolution (§18).

Per-column policy, applied to each list's flattened child array (and to the list offsets). The
compressor picks per row block, restricted to the allowed set.

| Column | Data shape | Preferred | Alternatives |
|---|---|---|---|
| List offsets | Monotone; steps ≈ samples per series per day | FastLanes delta → FoR → bit-packing | — |
| Struct validity (other schemas) | Long runs of null | Run-end / Constant | — |
| `ts` children | Regular steps (60 000 or 300 000 ms) within each list, with occasional gaps or extra points from period markers; restarts at each list | Sequence or piecewise sequence (V-O6); FastLanes delta → FoR → bit-packing | Pco (delta order 2) |
| `min`, `max`, `sum`, `avg`, `last` (gauges) | Decimal-ish floats | ALP, cascading to FoR / bit-packing / RLE on the integer part | ALP-RD (non-decimal), Pco |
| `count` | Small integral floats, often constant | ALP with exponent 0 → RLE / Constant / bit-packing | — |
| Cumulative counters (`prom-counter` last) | Monotone with resets | ALP → delta → bit-packing | Pco (delta order 1) |
| Delta counters and sums | Small, often repeating | ALP → RLE / bit-packing | Pco |
| Histogram column | See §11 | — | Custom |

- **Compression is local to a row block.** Every block decodes on its own, which keeps row-range reads
  cheap (§10).
- **Allowed-encoding set.** The writer configures the Vortex compressor with an explicit list of
  encodings (V-D3). The set is recorded per day (V-D11); adding an encoding is a config change for new
  days.
- **zstd is not used for samples by default**, because it defeats block-local random access. It is
  allowed for the series file's Variant residual (`labels.value`).

---

## 10. Row Blocks and Segment Order

![File anatomy: a row-aligned series file and data file per tier, and their block-major byte order](images/file-anatomy.svg)

*A leaf's slice is the same rows in the series file and the data file, and block-major order makes each
one byte range: one GET for the series slice and one for the data per day.*

Terms: a **row block** is a contiguous range of rows that the writer compresses together (a Vortex
chunk). Each column of a block is stored as one or more **segments**, the unit Vortex reads. "Chunk"
in FiloDB's own sense (a `ChunkSet`) appears only in the JVM handoff (§13.4).

A Vortex file is a sequence of segments plus a footer with the schema, the layout tree and a segment
map (offset and length of each segment); the writer decides where segments go. Each tier writes two
such files per key range, row-aligned (V-D6).

**Columns of the two files** (one row per series in both; §8.1 and §9.1 have the details):

| File | Column | Type | Contents |
|---|---|---|---|
| Series | `ws` | Utf8 | Workspace; constant per file |
| Series | `metric` | Utf8 | Metric name; sort key |
| Series | `ns` | Utf8 | Namespace; sort key |
| Series | `vShard` | u16 | Top B bits of `coloc_hash`; sort key and slice location |
| Series | `coloc_hash` | u64 | Colocation hash (`SeriesHashing` v1) |
| Series | `row` | u32 | Row number; alignment and join key |
| Series | `series_hash` | u64 | Hash of all labels (V-D27) |
| Series | `labels` | Variant (shredded) | All other labels |
| Series | `schema` | u16 | Downsample schema ID |
| Series | `min_ts`, `max_ts` | i64 | First and last sample in the span |
| Series | `dpCount` | u32 | Number of data points in the span; exact G3 check |
| Series | `deleted` | bool | Series deleted by a compliance rewrite (§12.8) |
| Data | `row` | u32 | Same as the series file's row; alignment and join key |
| Data | `data.ts` | `List<i64>` | Timestamps of the series' data points |
| Data | `data.<schema>.<value>` | `List<f64>` | One list per value column of the series' schema, e.g. `ds-gauge`: `min`, `max`, `sum`, `count`, `avg`; `prom-counter`: `last`; null for other schemas |
| Data | `data.<schema>.<histogram>` | `List<filodb.histogram>` | Histogram schemas (§11) |

Every column of a file is cut into the same row blocks; the rules below decide where.

A leaf's slice is one contiguous row range per (ws, metric, ns) run: its vShards (§5.3). Row alignment
makes it the same row range in the series file and in the data file. Three writer rules keep a
slice at about one GET per file and few wasted bytes.

**Rule 1: data-file row blocks cut at vShard-group boundaries (V-D7).**
- The 2^B vShards are grouped into `2^block-align-bits` = 128 **alignment groups** of 2^(B−7) = 16
  vShards each. Within each (ws, metric, ns) run, the writer cuts data-file row blocks only at group
  boundaries. It merges small groups until a block holds `min-block-samples` and splits large groups
  at `max-block-samples`. The series file uses `min-block-rows` / `max-block-rows`.
- Every leaf slice is a union of whole groups for any N ≤ 128, so slice edges fall on block edges
  wherever groups are at least the minimum size, and edge over-read is zero. N = 32 leaves 4× headroom.
  Above N = 128, slice edges fall inside blocks and each run's slice reads at most one partial block
  at each edge; nothing is rewritten.
- **Why groups and not single vShards.** A typical run of a few thousand series has about one series
  per vShard, so cutting at every vShard leaves blocks of 6–10 series-days and footers far too large
  to cache (§10.1).
- Small runs are merged with their neighbours, across ns or metric boundaries, until a block reaches
  the minimum size. Such a block is read by every leaf that touches any of its runs. That is bounded by
  the minimum size and small by definition, and the zone's key-index entries (§8.5) still let leaves
  skip it when none of its runs match.
- File cuts (§12.2) always fall on block boundaries.
- This doesn't tie the layout to N: blocks follow vShard groups, which are fixed, not query-shard
  boundaries.
- Block boundaries are chosen per file. They don't need to match across the pair, because both are
  addressed by rows.

**Rule 2: block-major segment order.**
- **The layout is a row-group shape:** `zoned → chunked → struct`, one chunk per row block holding
  every column of that block, as a Parquet row group does. Vortex readers read any layout tree.
- **Vortex's default writer builds a different one.** Its default write strategy splits columns first,
  cuts each column into its own row blocks and ~1 MiB segments, and buffers each column's chunks so
  they sit together on disk (`vortex-file/src/strategy.rs`). Block boundaries then differ per column,
  and a slice across about 10–12 column streams becomes 10–12 separate byte ranges, each its own GET.
  For a 30-day query that is about 10.5k GETs instead of 1,920.
- The writer instead emits, in each file, all columns of block *k* before block *k*+1, then the footer
  (figure above). A slice's rows are **one contiguous byte range per file: one GET per file per
  leaf**.
  - Columns of schemas absent from the slice are null runs of near-zero size inside that range.
  - The coalescer skips a large unneeded column inside a block only if it is past `coalesce-max-gap`.
- **Writer mechanics.** The two files are produced in parallel as series are appended. The writer
  spools each file's segments to a local temp file and finishes it at close, recording final segment
  offsets in the footer.
- **Our own write strategy (spike V-S2).** FiloDB composes a rows-first strategy from Vortex's
  existing strategy components: repartition rows at Rule 1's cuts, then per chunk a struct of
  compressed columns (zoned stats, dictionary, compressing, flat), without the per-column buffering;
  the same strategy places the series file's zone-map segments next to the footer (§8.5, V-O34). It
  plugs in through `VortexWriteOptions::with_strategy`, and the writer streams segments in the order
  the strategy emits them, so no fork is needed. Dictionaries become per block, as in Parquet row groups, instead of per
  column. Without block-major order, GETs per slice multiply by the number of column streams.

**Rule 3: aligned rows.** Both files of a pair have the same row count and pair ID, enforced at close
(§12.4).

### 10.1 Footer size and what pods cache (V-D29)

Footer bytes grow with blocks × segments, so the block rule decides whether footers can be cached on
every pod. An earlier draft cut data-file blocks at every vShard with `min-block-samples = 8k`, packed
every file's footer into the tail pack, and had every pod load all of them. Projected from §23's inputs
(estimates for V-S3 to replace):

```
footer bytes per day ≈ Σ_files (blocks_f × segments_per_block_f × bytes_per_segment + fixed_f)
blocks_f            ≈ Σ_(ws,metric,ns)-runs min(2^B, samples_run / min-block-samples), small runs merged   (≥ samples / max-block-samples)

samples per day        = 40M series × 1,440                       = 57.6B
blocks per day         = 57.6B ÷ 8k–16k (≈ 1 series per vShard)   ≈ 3.5–7M
segments per block     = 20–40   (List offsets and elements, struct validity, per column)
footer bytes per day   ≈ 3.5–7M × 20–40 × ~30 B                   ≈ 2–8 GB
on every pod, 35 days  ≈ 74–294 GB;  phase 2 monthly 15m files add 0.2–0.4 TB
```

One day's footers alone were 4–16× the 512 MiB parsed-footer cache, and a 15m monthly series (2,880
samples) fills a third of an 8k block by itself. Size-only file cuts don't help: they regroup the same blocks
into files. Three changes fix this:

| Change | Effect (estimate) | Cost |
|---|---|---|
| Blocks cut at 128 vShard groups, `min-block-samples = 32k` (Rule 1) | ≈ 1.5–2M blocks per day instead of 3.5–7M | Zero edge over-read only up to N = 128 |
| No zone maps on data-file columns (§8.5) | Fewer segments and stats per block | None for PromQL; stock engines lose value-range pushdown, which they rarely need here |
| Tail pack keeps series tails plus a 16 B-per-block directory per data file; data footers load on first use (§7.3) | Block directories ≈ 30 MB per day (about 1 GB for 35 days) plus series tails of about 90–340 MB per day (zones scale with the ~80M distinct series a day), which grow with the number of shredded keys: about 4–13 GB per pod on disk for 35 days, above the proposed 8 GB budget at the high end (V-O31) | One extra GET per data file a pod touches for the first time, in parallel with its data GET; a footer disk cache (§16) |

- **Why lazy data footers are cheap.** Lookup and limits need only the series file and the block
  directory. A data footer is needed only to decode the bytes already being fetched, so its GET runs
  alongside the data GET rather than before it. Shard affinity means each pod mostly sees the footers
  of its own shard's queries, and its footer cache keeps them across restarts.
- **Dependency (V-S2).** The reader must be able to give Vortex a footer and segment bytes it fetched
  itself (a custom segment source, which the segment cache needs anyway), and the footer must be
  usable without parsing every block's layout up front. If not, the footer GET runs before the data
  GET on a cold file, adding one round trip, and data-footer parse time adds to cold latency.
- **Gate (V-S3).** Measure real bytes per segment and per block on a production day, and keep resident
  metadata within an agreed per-pod budget (proposed: 8 GB on disk for 35 days, at the chosen
  `max-shredded-labels`) before committing to V-D7.

Only schemas present in the file become columns (§6), which keeps columns to roughly 8–20 per file.

Starting values to tune: data files `min-block-samples = 32k`, `max-block-samples = 128k`, alignment
groups `block-align-bits = 7`; monthly period files (§12.7) `min-block-samples = 128k–256k`, because a
series has 2,880 samples a month at 15m and monthly slices are large enough that edge over-read matters less;
series files `min-block-rows = 4k`, `max-block-rows = 64k`.

---

## 11. Histograms (Iteration 2)

Placeholder. This section will be designed in the next iteration.

> **Required before rollout.** Histograms are deferred from iteration 1, not out of scope. Production
> partitions carry histogram schemas (`prom-histogram`, the delta and OTel variants, exponential
> histograms and their pre-agg forms), so Phase 1 can't exit, and Phase 2 can't start, until every
> histogram schema is written, read and shadow-compared (§19). Until then:
> - the iteration 1 writer skips histogram series and counts them as
>   `ds_series_rejected{reason="histogram-unsupported"}`, so the gap is visible per partition;
> - the Phase 1 shadow excludes histogram queries and reports them as a separate, expected gap;
> - if a custom encoding isn't ready in time, the canonical layout with built-in encodings only (V-O8)
>   is enough for rollout, and a custom encoding can follow for new days (§18).

- **Logical type.** A Vortex extension type, `filodb.histogram`, over something like
  `Struct{ scheme: u32, counts: FixedSizeList<f64> | List<f64> }`. Bucket schemes are deduplicated per
  file and referenced by ID. In data files the column is `List<filodb.histogram>` per series,
  like the other value lists. Exponential histograms (`otel-exp-delta-histogram`) get their own type
  (`scale`, `zero_count`, positive and negative offset plus counts).
- **Physical encoding.** Expected to be a **custom Rust encoding**, e.g. delta across time per vShard
  plus delta across vShards, then bit-packing. That is the native counterpart of FiloDB's 2D-delta and
  section-delta formats (`WireFormat.scala`: `SUBTYPE_H_2DDELTA`, `SUBTYPE_H_SECTDELTA`). First, measure
  built-in cascades on a transposed or flattened layout.
- **Interop trade-off (V-O8).** Files with a custom encoding need FiloDB's encoding plugin. Options: an
  optional canonical layout using only built-in encodings, or shipping the plugin for DuckDB, DataFusion
  and Python.
- **JVM handoff.** The reader emits `SUBTYPE_H_SIMPLE` or `SUBTYPE_H_EXP_SIMPLE` vectors (§13.4); verify
  that range functions accept them for every histogram schema.

---

## 12. Writer: Daily Spark Job

### 12.1 Pipeline

```mermaid
flowchart TB
  subgraph S1["Stage 1 - index scan, per token split"]
    A1["scan ingestion_time_index for day D"] --> A2["distinct part keys"]
    A2 --> A3["decode labels, schema, ws, ns, metric,<br/>colocHash + vShard via SeriesHashing,<br/>allow/block + per-series guardrails"]
  end
  subgraph S2["Stage 2 - plan, on part keys only"]
    B1["group by ws, metric, ns: series count,<br/>est. bytes; per ws, ns: label-name counts"] --> B2["file plan: size-only cuts<br/>on the sorted key range, shredded labels"]
  end
  subgraph S3s["Stage 3 - shuffle + sort part keys"]
    C1["repartitionAndSortWithinPartitions<br/>range-partitioned by planned cuts, then sort key"]
  end
  subgraph S4["Stage 4 - read, downsample, write"]
    D1["next block of sorted part keys"] --> D2["token-aware IN batches:<br/>read raw chunks for D"]
    D2 --> D3["BatchDownsampler: all resolutions"]
    D3 --> D4["JNI appendSeries to Rust writer"]
    D4 --> D1
    D4 --> D5["Rust: close, upload,<br/>return stats + footers"]
  end
  subgraph S5["Stage 5 - commit, driver"]
    E1["Rust: manifest + tail pack"] --> E2["_SUCCESS"] --> E3["CURRENT swap"]
  end
  S1 --> S2 --> S3s --> S4 --> S5
```

Only part keys (~0.2–1 KB each) are shuffled. Raw chunks are read once, by the task that writes them.

### 12.2 Stages 1–3

- **Stage 1.** Uses the existing token-range splits and runs `scanPartKeysByIngestionTimeNoAsync` over
  `[D − widen, D+1 + widen]`, then removes duplicates. For each part key it decodes the metric, tags,
  schema ID (→ DS schema), ws and ns, and computes `colocHash` with the target schema effective for
  (ws, ns) on day D. Allow/block filters and per-series label guardrails apply here, so rejected series
  never cost a chunk read.
- **Stage 2.** Per (ws, metric, ns): series count, schema mix and estimated bytes per resolution; per
  (ws, ns): label-name frequencies (capped at 20k names). Bytes per series per schema and resolution come
  from the previous day's manifest, falling back to config defaults per schema; the estimates used are
  recorded in the day's settings, so a rerun plans the same cuts. Then the file plan:
  - **Per-workspace files, size cuts within.** Every ws boundary starts a new file. Within a workspace,
    the driver walks its (metric, ns) groups in sort order, accumulating estimated file-set bytes
    (series plus every resolution). Once the total reaches `target-file-bytes` it cuts, preferring,
    within `cut-slack` (default ±20%) of the target: a metric boundary, then a (metric, ns) boundary.
    A run larger than what remains is cut at a vShard boundary, using per-vShard counts for that run.
    No rule starts a file per namespace. A small workspace gets one small file set.
  - **Group count.** One stats row per (ws, metric, ns), on the order of 10⁵–10⁶ per day, small enough
    to collect on the driver; per-vShard counts are collected only for runs larger than the target.
  - **Shredded labels** per file, from the promotion provider snapshot plus always-shredded and
    coverage keys (§8.3).
  - The plan is broadcast as an ordered list of cut keys plus `FileSpec` per file.
- **Stage 3.** Range-partitions part keys by the planned cuts (one Spark partition per file set) and
  sorts within each by `(ws, metric, ns, vShard, canonicalLabels)` (unsigned byte compare). The order is
  total and deterministic, has no secondary sort labels, and is stable across days as long as
  `colocHash` is.
- **Writer parallelism.** Each file set is written by one task, so the number of file sets per day is
  also stage 4's parallelism (about 770 tasks per day at the default target, §7.1). If stage 4 is too slow, lower `target-file-bytes`: more, smaller files, the same total blocks
  and footer bytes.

### 12.3 Stage 4: read, downsample, write

- **Reads.** Sorted part keys in blocks of 2,000, grouped into token-aware `IN` batches of 250 and
  fetched in parallel, with the next block prefetched (about 200 MB per task).
- **Downsampling.** The existing `BatchDownsampler` runs all resolutions at once. Series with zero
  samples on day D (returned by the widened scan) are dropped.
- **Handoff.** Scala iterates the downsampled vectors with the existing readers into direct buffers and
  calls `appendSeries` (§13.2). Rust cuts row blocks, compresses, and
  writes each tier's series file and data file to local disk.
- **Upload.** Rust uploads with multipart, checksums and tags. Speculative execution is off for this
  stage.
- **Self-check.** For a sample of series, the writer re-reads their rows from the written files
  and compares them with the values it was given (`ds_selfcheck_mismatch`).

### 12.4 Guardrails in the writer

| Condition | Action |
|---|---|
| More label names than `max-shredded-labels` | Normal: the rest go to the residual |
| Series has > 128 labels, a value > 4 KiB, or > 16 KiB of labels | **Not downsampled.** `ds_series_rejected{reason}` plus a `_rejects/` entry |
| Rebuilt part key ≠ original | Counted, sampled and written anyway during vetting; can be made fatal |
| Estimate wrong: file set exceeds `max-file-bytes` or `max-series-per-file` | Spill to the next part at a vShard boundary; all resolutions' files spill together; the manifest records both parts' key ranges |
| The pair's row counts or pair IDs differ, or a value list's length ≠ its `ts` list | **Fatal for the file set**; the task fails and retries |
| A vShard's share of a (ws, metric, ns) run's rows far above 1/2^B | `ds_vshard_skew` metric and a job-report entry |

### 12.5 Schedule

- Runs daily at `D+1 00:00 UTC + 2h` (the 26th hour), gated on raw ingestion having caught up.
- The `_ingestion_time_index` TTL (3 days) leaves about 2 days of retry slack. Alert if a day isn't
  committed by `D+1 + 24h`.
- **Freshness.** Day D is queryable at about D+1 04:00–06:00 UTC. `latestDownsampleTimestampFn` must use
  the last committed day. Verify raw retention for pre-agg datasets (V-O12).
- In dual-write vetting partitions the job runs alongside the existing 6-hourly Cassandra DS jobs, which
  roughly doubles raw Cassandra read load for downsampling. Stagger the start times.

---

### 12.6 Reruns and idempotence

**Goal.** Re-running a day whose inputs haven't changed **leaves the stored result unchanged**: same
`CURRENT`, same files. A rerun with changed inputs (late data) commits the new data atomically, with a
report of what changed. A rerun that would lose data is refused.

Task retries within one run are already idempotent: paths are deterministic within a run (§7.1) and
speculative execution is off. This section covers reruns of a whole day.

#### 12.6.1 What can differ between runs

| Source | Example | Handled by |
|---|---|---|
| Inputs expired | `_ingestion_time_index` (3-day TTL) or raw retention gone: a rerun finds no or partial part keys | Input check and shrink guard |
| Late data | Samples ingested after the first run | Committed, with a diff report |
| Config drift | New encoding set, vShard bits, hash version, Vortex version, shredding limits, guardrails, allow/block lists | Recorded settings reused |
| Concurrent runs | Two runs of the same day racing to swap `CURRENT` | Per-day lease, conditional swap |
| Backfilled resolutions | A 1h file rolled up from the old 5m file goes stale if the rerun changes the day's data | Rolled-up resolutions regenerated or dropped at commit |
| Byte-level nondeterminism | The Vortex compressor may pick encodings by sampling, so equal data can produce different bytes | Logical digests, not bytes (§12.6.3) |

#### 12.6.2 Generation IDs (ULID)

- **Format.** `g-` followed by a ULID: 26 Crockford base32 characters encoding 128 bits. The first 10
  characters are a 48-bit millisecond timestamp and the last 16 are 80 random bits. Lexicographic order
  equals time order.
- **One per run.** The driver creates the generation once at the start of a run and broadcasts it, so
  every task uses the same one. Task retries reuse it, which keeps their paths deterministic.
- **Monotonic per day.** The driver reads the live generation `L` first and creates `G` with timestamp
  `max(now, ts(L) + 1 ms)`. If the timestamps are equal it increments the random part, as a monotonic
  ULID generator does. So `G > L` lexicographically even if the driver's clock is behind. The commit
  refuses any `G ≤ L`, so a delayed run can never commit over a newer generation.
- **Recorded lineage.** The manifest stores `generation`, `createdAtMs` and `previousGeneration`. The
  chain of generations per day is auditable, and the newest is obvious from the IDs.
- **Not content-addressed.** A generation identifies a run, not the data. Idempotence comes from the
  digest check (§12.6.4), which avoids publishing a new generation when nothing changed. A
  deterministic ID derived from content would mean rewriting the live generation's paths in place.
  With nondeterministic bytes, that would break caches keyed by path.

#### 12.6.3 Digests

All digests are XXH3-128 over **logical** data, in the files' sort order, so they don't depend on Vortex's
byte-level choices:

| Digest | Over |
|---|---|
| Series file digest | Per row: `row`, `series_hash`, `coloc_hash`, canonical label bytes, schema, `min_ts`, `max_ts`, `deleted` |
| Data file digest | Per row: `row`, `ts` values, each value list's raw `i64` / `f64` bytes, histogram buckets |
| Day `contentDigest` | `(firstKey, lastKey, part, res, series digest, data digest)` in key order, without paths or generation |
| Day `settingsDigest` | The day's recorded settings |
| Day `inputDigest` | The day's part-key set and the raw chunk metadata read in stage 4: part key, chunk ID, row count |

#### 12.6.4 Safeguards (summary)

A rerun of a day:
- **uses the day's recorded settings**, not current config. Changing an old day's settings is an
  explicit format rewrite, not a rerun;
- **checks its inputs are still available** (part-key index TTL, raw retention) and **refuses to commit
  a day that shrinks** noticeably against the live generation, unless forced;
- **runs alone**: it takes a per-day lease, and swaps `CURRENT` only if it is unchanged since the run
  started;
- **keeps rolled-up resolutions consistent**: a backfilled resolution derived from the day's 5m files
  is regenerated or dropped;
- **compares data digests before committing**: identical data and settings mean no swap (a no-op);
  otherwise it commits with a diff report.

Thresholds, flags and failure handling are left to implementation.

#### 12.6.5 Outcomes

| Situation | Result |
|---|---|
| Rerun, inputs unchanged | **No-op.** `CURRENT` and files unchanged. |
| Rerun with late data | New generation committed atomically, with a diff report |
| Rerun outside input retention | Refused, or blocked by the shrink guard if forced |
| Two runs at once | The second can't take the lease. A stale run's `CURRENT` swap fails its `If-Match`. |
| Rerun of a day with a backfilled resolution | All resolutions regenerated, or the commit is refused |
| Driver dies mid-run | `CURRENT` unchanged; partial files removed by the orphan sweeper; the lease expires |
| `--rewrite-format` | New generation with new settings; data digest expected equal, settings digest different |

**Optional early skip.** If `inputDigest` and `settingsDigest` equal the live generation's, the
data would be the same, so the job could skip stage 4. `inputDigest` is only known after the raw chunk
metadata is read, which today happens during stage 4. A cheaper pre-check depends on reading chunk
metadata without the chunk bytes (V-O20).

### 12.7 Retention tiers and compaction (to be detailed later)

Placeholder. The design will be detailed in a later iteration (V-O24, V-O26).

**Tiers.** What the store keeps is a list of **tiers**, all configuration: each has a source, a
resolution, a file period (a day or a month) and a TTL. Daily tiers read raw data from Cassandra the
day after (raw retention is 7 days); period tiers roll up from a daily tier, S3 to S3. The planner
serves raw data for the last 7 days and these tiers beyond.

| | Option 1: raw archive | **Option 2: 1m daily (now)** | Option 3: 1m daily + monthly (target) |
|---|---|---|---|
| Raw in Cassandra | 7 days | 7 days | 7 days |
| Daily writer (D+1, about 02:00) | Raw resolution, no downsampling; TTL 2 years | 1m; TTL 35 days | 1m; TTL 35 days |
| Monthly writer (every 30 days, +2h) | none | none yet; added later | 15m rolled up from the 1m files; 30-day files; TTL 2 years |
| Who it's for | Customers who need full fidelity | Default | Default, once built |
| History served beyond raw | 2 years | 35 days | 2 years |
| Storage per cell (S3 Standard) | 1.3–1.5 PB, ~$31k–35k/month (raw ≈ 2.2–2.5× 1m, from the scrape-interval mix, §23.1) | ≈ 30 TB, ~$0.7k/month | ≈ 71–76 TB (~$1.7k/month) |
| 30-day query, 2,000 series | ~1,900 GETs, 1.2–1.8 GB; ≈ 320 MB decoded per leaf | ~1,900 GETs, ≈ 0.6–0.7 GB; ≈ 145 MB decoded per leaf (§23.3) | same as Option 2 |
| 90-day query, 2,000 series | ~5,300 GETs, 3.4–4.9 GB; ≈ 0.9 GB decoded per leaf: rejected by G8 at this cardinality, fits up to about 1,200 series | Beyond retention | ~2,000 GETs ending today (1m for 7–35 days, monthly beyond); ~260 fully monthly |
| 2-year query | ~46k GETs and ≈ 8 GB decoded per leaf: rejected by G0 and G8 at this cardinality; low-cardinality queries fit | Beyond retention | ~3,400 GETs ending today; ≈ 360 MB decoded per leaf for the query mix (within G8), ≈ 870 MB for histograms (fits up to about 1,200 series); long ranges use lower-cardinality pre-agg data |

**Option 1, raw archive.** Kept for customers who ask for full-fidelity history, with an explicit
trade-off: **they cannot always query the whole retained range at once.** There is no range cap;
queries are bounded only by the per-query limits (G0–G8, §15). A raw day is about 2.2–2.5× a 1m day, so
low-cardinality queries can span the full two years, while higher-cardinality or longer queries hit
the GET, byte or decode limits and are rejected before sample IO.
The file format, sort order, vShards and reader are unchanged; the data file simply holds the raw
schemas' columns. Files are per workspace (V-D18), so the tier can be enabled for chosen workspaces
only, and can run next to the 1m tier, in which case the planner can use 1m for queries that would
exceed the limits at raw resolution.

**Option 2 as a stepping stone to Option 3.** This design proceeds with Option 2: 1m daily files kept
**35 days**, exactly Option 3's daily tier. Iteration 1 therefore serves 35 days of history beyond raw
data; longer history arrives with Option 3's monthly tier. Option 2 stays a strict prefix of Option 3:
1. **The daily 1m tier is Option 3's first stage, unchanged,** TTL included. Moving to Option 3 only
   adds the monthly tier; nothing is rewritten or re-tuned.
2. **The monthly writer rolls up from the 1m files**, because raw data is gone after 7 days. The 35-day
   1m TTL covers a month plus job delay and rerun slack. The current downsamplers compose (min, max,
   sum, count, last; avg from sum and count), so a 1m → 15m rollup gives the same values as downsampling
   raw.
3. **The monthly tier can start from the 1m files still retained** (the last 35 days) when it is turned
   on; it has no older history to backfill.
4. **The planner picks a tier per time range** and stitches raw, 1m and, later, monthly segments,
   generalizing what `LongTimeRangePlanner` does today at the raw/downsample boundary. Built in
   iteration 1 for raw and 1m, so the monthly tier only adds a segment.
5. **Per-query limits bound queries as usual** (G0–G8); with 35 days retained, a 30-day 2,000-series
   query in the query mix is within them (§23.3).
6. **Tiers are a config list** (`tiers` in §20), so Options 1, 2 and 3 differ only in configuration:

```hocon
tiers = [
  { name = "raw-archive", source = "raw",      resolution = "raw", period = 1d,  ttl = 730d, enabled = false,
    workspaces = [] }                                                            # Option 1
  { name = "1m-daily",    source = "raw",      resolution = "1m",  period = 1d,  ttl = 35d }  # Options 2 and 3
  { name = "15m-monthly", source = "1m-daily", resolution = "15m", period = 30d, ttl = 730d, enabled = false }  # Option 3
]
```

**Monthly files are the compaction step.** A period tier rewrites a closed period's daily files into
one file pair per period, S3 to S3:
- **Each series appears once,** with its labels stored once instead of once per day (subsumes V-O21),
  and cross-day alignment (§14.5) is done at write time instead of per query.
- **One data file covering the whole period,** so a leaf's slice for the period is one byte range.
- **Same sort order, vShards and file layout,** so slicing, query sharding and the reader are
  unchanged.

GETs for a 90-day query over files of each period (2,000 series, 32 leaves):

| Files | GETs per leaf | GETs per query |
|---|---|---|
| Daily | 83 days × 2 = 166 | ≈ 5,300 |
| Weekly | ~13 weeks × 2 ≈ 26 | ≈ 830 |
| Monthly | ~4 months × 2 ≈ 8 | ≈ 260 |

**Already in place.** Same sort order and vShards in every file, so a period file is a streaming merge
of sorted daily files per workspace; row-aligned series and data files; manifests may reference files
from other generations (§7.2 GC); per-file shredding and schemas; explicit time spans per file (§9.2);
a reader that works in spans, not days (§14.5).

**To work out later**
- Period length per tier; over-read for short ranges inside a period file. Resolution is 15m for the
  monthly tier, and 1m is the minimum for days 7–35 (no coarser daily tier).
- Row-block sizes for period files: a series has 2,880 samples a month at 15m, so blocks are sized by
  samples (`min-block-samples` 128k–256k), not by vShard group, to keep footers bounded (§10.1).
- Manifests: a period manifest that supersedes its days, with an atomic switch, recording its source
  days' generations so that a later rerun of one day makes the reader fall back to daily files until
  the period is rewritten.
- Never building a period file across a change in hash version, vShard bits or target schema (§5.5).
- The data between 7 and 35 days old exists only at 1m in Option 3, so most long queries stitch three
  tiers.
- Retention: a period file expires with its last day, so expiry becomes coarser.
- Cheaper storage classes for old days (Intelligent-Tiering, Glacier Instant Retrieval), weighed
  against their higher GET and retrieval fees.
- Interaction with range-aware fan-out (V-O7) and the segment cache: period files have new paths, so
  cached daily blocks go cold.
- Job cost: about 0.83 TB per day of 1m data read once per month.

### 12.8 Compliance: redacting labels and deleting series

Requests to redact private data, or to delete series outright, are served by rewriting **series files
only** (V-D4, V-D28). Data files hold only row numbers, timestamps and values, so they are never
rewritten for compliance.

**What can change**

| Column | Compliance rewrite |
|---|---|
| `labels` (every label other than the metric) | Set to a new value or to null (missing) |
| `series_hash` | Recomputed from the redacted labels |
| `deleted` | Set to true to delete a series; its labels are nulled at the same time |
| Shredding, dictionaries, zone maps, sparse key index, footer | Rebuilt for the new file |
| `ws`, `metric`, `ns`, `vShard`, `coloc_hash`, `row` | **Never changed**: sort order, placement and alignment depend on them |
| `schema`, `min_ts`, `max_ts`, `dpCount` | Unchanged |

If private data sits in a workspace, metric or namespace name, the only option is deleting the series.

**How a request is applied**
1. **Record it in the compliance ledger** (`_compliance/`, append-only): the workspace, a label filter
   selecting the series, and the action (redact these labels, or delete). Every later write applies the
   ledger: the daily writer, reruns of a day (§12.6) and period rewrites (§12.7). Without this, a rerun
   from raw data, which Cassandra keeps for 7 days, would bring the data back.
2. **Rewrite the matching series files**, per workspace, for every day and period in retention, S3 to
   S3. Each new series file keeps the row count and pair ID of its data file (Rule 3, §10).
3. **Publish a new manifest generation** per affected day or period, pairing each new series file with
   its unchanged data file, under the same lease and `CURRENT` compare-and-swap as reruns (§7.4).
4. **Remove the old copies:**
   - superseded series files and generations are deleted as soon as in-flight queries pinned to them
     finish (bounded by the query deadline), not after the normal `generation-gc-grace`;
   - pods drop cached segments and footers of superseded series files when they swap the generation,
     rather than waiting for eviction;
   - matching `_rejects/` entries are deleted;
   - raw data in Cassandra is outside this store and follows the existing raw-cluster deletion process.

**Effect on queries**
- Filters on a redacted value no longer match; deleted series are skipped during lookup.
- A query that pins a redacted target-schema label can't use single-shard routing, because
  `coloc_hash` still reflects the original value; it goes to all shards instead. Results stay correct.
- Cross-day alignment uses the redacted labels, so a series redacted on some days only appears as two
  series across those days.

**Data rows of deleted series** stay in their data files, unreachable, until the data file is next
rewritten (a period rewrite, §12.7) or expires: at most 35 days for 1m files, longer for monthly files.
They hold no labels. Whether some requests need sample values physically removed sooner, which means
rewriting the data file too, is open (V-O27).

**Cost.** Series files are about 2–5% of a pair's bytes, so rewriting one workspace's series files across
35 days of 1m data is on the order of 50–150 GB (a tenth of the cell's 0.5–1.5 TB of series files); see §23.2.

---

## 13. Rust Architecture and JNI Bridges

### 13.1 Crates

All crates link into the existing `filodb_core` cdylib (`core/src/rust`). There is one native library,
loaded as today.

| Crate | Contents |
|---|---|
| `filodb_ds_format` | Schemas, `SeriesOrdering`, `SeriesHashing` v1 with test vectors, manifest (`prost`), allowed-encoding sets |
| `filodb_vortex_ext` | FiloDB extension types and custom encodings (histograms) |
| `filodb_ds_writer` | File writer (series and data files), row blocks and segment-order strategy (§10), section spooling, upload, commit |
| `filodb_ds_reader` | Manifest and footer caches, segment cache, S3 client, slice location, label filters, row-range scan, decode, the Arrow reader library |
| `filodb_core` (existing) | JNI entry points for all of the above, next to Tantivy and SIMD |

### 13.2 Writer bridge (Spark executors)

```mermaid
sequenceDiagram
  participant S as Scala task
  participant R as Rust writer
  participant S3
  S->>R: openFileSet(fileSpec)
  loop series in sort order
    S->>S: read raw chunks, BatchDownsampler
    S->>S: iterate DS vectors into direct buffers
    S->>R: appendSeries(labels, schema, per-res columnar buffers)
  end
  S->>R: close()
  R->>R: cut row blocks, compress, write local files
  R->>S3: multipart upload
  R-->>S: per-file stats + footer bytes
```

- **No codec port in phase 1.** Scala decodes its own downsampled vectors with the existing readers and
  passes plain `long`/`double` columns, so Rust needs no FiloDB decoders or encoders.
- **Batching.** `appendSeries` carries all resolutions of one series, or a block of series, so JNI
  crossings happen per series rather than per sample.
- **The driver** calls Rust to build the manifest and tail pack and to swap `CURRENT` (§7.4).
- **Memory.** Rust buffers count against Spark `memoryOverhead`. The writer buffers one row block per
  open file, and spools finished blocks to local disk.
- **Later.** A Rust downsampler (porting `ChunkDownsampler` semantics) replaces Scala when raw data moves
  to S3 or the job leaves Spark. It will be differential-tested against `BatchDownsampler` on the same
  raw days.

### 13.3 Reader bridge (DS pods)

| Call | Notes |
|---|---|
| `lookupAsync(filters, start, end, vShardRange, limits, callback)` → request id | Prunes days and files, locates slices, evaluates filters, aligns series across days, runs G0–G5 and G8. Completes with series labels (compact bytes), estimates and a scan handle. |
| `nextBatch(scan, maxSeries, callback)` | Fetches row ranges through the segment cache, decodes, and returns a batch: a metadata byte array plus direct buffers |
| `release(scan)`, `cancel(requestId)` | Unpins buffers; cancels in-flight GETs (G7) |
| `seriesHash(labels, targetSchema)` | Used by the planner for target-schema routing (one implementation) |
| `stats()` | Cache and S3 metrics, exported to Kamon |

Bridge rules:
- **Async.** Rust owns a tokio runtime with worker threads attached to the JVM as daemons. Completion is a
  callback into a Java object, wrapped in `Task.async`. No Monix thread blocks on IO.
- **Lifetime.** Buffers stay pinned until `release`, tied to query-session cleanup, with a `Cleaner` as
  the backstop.
- **Native memory budgets** are enforced in Rust, per query and per pod, and exported as metrics.
  Container memory limits must include them.
- **Panics.** Every entry point is wrapped in `catch_unwind`, so a panic fails the call, not the JVM.
  Today's `jni_exec` translates errors but not panics.
- **Part keys** are rebuilt in Scala (`RecordBuilder`) from the returned labels. Rust aligns days on
  canonical label bytes, so binaryrecord2 isn't ported.
- **JDK 21 + JNI.** The DS pods and Spark executors run on **JDK 21**; Spark 4.0 supports Java 17 and
  21. The new bridges use JNI, reusing the existing plumbing (the `jni` crate, `jni_exec`, native library
  loading), and need no change to the `--release` bytecode target. On JDK 21 the Foreign Function &
  Memory API (FFM) is still preview, so it isn't used.
- **FFM later (JDK 25+), a future option.** Moving to FFM would give `Arena`-scoped buffers that throw
  on use after close, and upcalls without attaching threads. Revisit once Spark supports JDK 25, so the
  writer and reader can share one mechanism. Only the bridge layer changes; the Rust core and the Scala
  shard and index don't. Moving past JDK 23 also brings `sun.misc.Unsafe` memory-access deprecation
  warnings for FiloDB's vector readers.

### 13.4 Handing samples to the query engine (V-D9)

`RawChunkSet` takes `Array[ByteBuffer]`, and `UnsafeUtils.BOLfromBuffer` reads direct buffers by
address. For each series and span, the reader emits one chunk set:
- **`info`**: 28 bytes, synthesized: chunk ID from start time, row count, start and end times.
- **`ts`**: a delta-delta const vector (`DeltaDeltaConstDataReader`) when the span's timestamps are exactly regular,
  otherwise an uncompressed `long` vector (`VECTORTYPE_BINSIMPLE` / `SUBTYPE_PRIMITIVE_NOMASK`,
  `LongVectorDataReader64`).
- **`f64` columns**: uncompressed `double` vectors (`DoubleVectorDataReader64`).
- **Histograms**: `SUBTYPE_H_SIMPLE` / `SUBTYPE_H_EXP_SIMPLE`.
- **Columns not requested**: empty buffers, as `PagedReadablePartition` does today.

Decoded vectors take 8 bytes per sample per column, versus about 1–3 bytes for compressed FiloDB
vectors. They need no JVM-side decode, but use more memory per query; G8 bounds it (§15). A later step
can add Scala readers over Arrow layouts, or move range functions to Rust, without a format change.

---

## 14. Reader: Shard, Index and Query Flow

### 14.1 Shard and interfaces

```mermaid
classDiagram
  class DownsampledShardBase {
    <<abstract>>
    +chooseDownsampleResolution(chunkMethod)
    +enforceLimits(estimates, qContext)
    +makePagedPartition(raw, schemaId, res, colIds)
    +recoverIndex() Future
    +lookupPartitionsAsync(...) Task
    +scanPartitions(lookup, colIds, qs) Observable
  }
  class CassandraDownsampledTimeSeriesShard
  class VortexDownsampledTimeSeriesShard {
    -VortexPartKeyIndex bridge
    -VortexColumnStore bridge
  }
  DownsampledShardBase <|-- CassandraDownsampledTimeSeriesShard
  DownsampledShardBase <|-- VortexDownsampledTimeSeriesShard
```

| Responsibility | Base (Scala) | Cassandra (Scala) | Vortex (Scala bridge → Rust) |
|---|---|---|---|
| Readiness, resolution choice, stats, limit policy, `makePagedPartition` | ✓ | | |
| Index bootstrap and refresh | | Lucene from Cassandra | Day manifests and tail packs |
| `lookupPartitionsAsync` | | Lucene records | `lookupAsync` → `storeHandle` + `vShardRange` |
| `scanPartitions` | | Per-series reads | `nextBatch` stream |
| Metadata queries | | ✓ | Empty in v1 (V-D19) |

- **New interfaces** (no behavior change for Cassandra DS): a `DownsamplePartKeyIndexReader` async
  read-only trait with a Lucene adapter; `ChunkSource.lookupPartitionsAsync` with a default that wraps
  the sync method; `PartLookupResult.storeHandle: Option[StoreLookupHandle]`, which is node-local and
  excluded from protobuf. If a plan is deserialized elsewhere, the shard redoes the lookup from the
  filters and the vShard range (V-O13).
- **Wiring.** `VortexDownsampledTSStoreFactory` is selected by `filodb.store-factory`. The DS dataset
  config gets its own `num-shards`, independent of raw.

### 14.2 Bootstrap and refresh

- Every pod caches **all** days' manifests and tail packs, because any leaf can touch any file. That
  is 2 GETs per day per pod (about 70 for 35 days in iteration 1). The tail pack holds series-file
  tails and data-file block directories only (V-D29), about 4–13 GB per pod for 35 days by the §10.1
  estimate, measured in V-S3; Option 3's monthly files add a few GETs per month.
- Data-file footers aren't loaded at bootstrap. A pod fetches each one the first time a query touches
  that file, in parallel with the data GET, and keeps it in its footer disk cache (§16).
- `eager-metadata-days` (default: all) bounds what loads at bootstrap. Older days load on the first query
  that touches them, into a disk LRU. The pod is ready once the eager window is present.
- Every 10 minutes the pod checks `CURRENT` for the last 3 days and swaps a day atomically on change.
- A PVC for the metadata directory makes restarts warm.

### 14.3 Query flow (one leaf)

```mermaid
sequenceDiagram
  participant L as Leaf (vShardRange)
  participant Sh as Scala shard
  participant R as Rust reader
  participant S3
  participant QE as Query engine
  L->>Sh: lookupPartitionsAsync(filters, start, end, vShardRange)
  Sh->>R: lookupAsync
  R->>R: days, file key ranges: prune by ws, metric, ns, vShard range, time, labels
  R->>R: G0-G1
  R->>R: series file: key index → zones, then metric, ns and vShard runs → slice
  R->>S3: segment misses (coalesced, parallel)
  R->>R: label filters in slice, G2, G3 from sample counts, align days, G5, G4, G8
  R-->>Sh: labels + estimates + scan handle
  Sh-->>L: PartLookupResult(storeHandle)
  L->>Sh: scanPartitions
  loop batches
    Sh->>R: nextBatch
    R->>S3: sample segment misses (coalesced, parallel)
    R-->>Sh: chunk sets in FiloDB vector formats
  end
  Sh-->>QE: PagedReadablePartition per series (all days)
```

### 14.4 Filter evaluation per (day, file)

![Read path from a PromQL query to the bytes it fetches](images/read-path.svg)

*Steps 1–4 use only cached metadata; a leaf typically pays 1 series GET and 1 sample GET per day. The numbered list below is the detailed version.*

1. **Workspace.** `_ws_` Equals: binary search on `wsSections`. An In or regex is resolved against the
   sections and allowed only if it matches one workspace. No `_ws_` filter, or more than one match: the
   query is rejected (V-D26).
2. **Files by key range** within each workspace, with the tightest bound the filters give: metric Equals
   → `(metric)`; plus `_ns_` Equals/In → `(metric, ns)`; metric regex → the ranges of the matching
   values, or all of the workspace's files. The leaf's vShard range skips files that hold only other
   vShards of a split run. `_ns_` is optional throughout: without it the whole metric run is selected,
   across namespaces.
3. **File pruning:** time overlap and the file's key catalog in `filodb.meta` (an Equals on a key absent
   from the file means no match).
4. **Zones:** the sparse sort-key index, then column zone maps (`min_ts`/`max_ts`, shredded
   `typed_value` min/max), keep only zones that can match (§8.5).
5. **Slice:** within those zones, the run ends of `metric` give the metric run; `ns` sub-runs are kept
   for `_ns_` Equals/In, a regex is evaluated once per distinct ns value, and no `_ns_` keeps them all;
   `vShard` (at most 2^B runs per (ws, metric, ns)) gives `[rowFrom, rowTo)` for the leaf's vShards.
6. **Filters on shredded keys** run on the key's `typed_value` dictionary within the slice:
   Equals/In by dictionary lookup; regex on dictionary entries, memoized, reusing the existing Rust
   regex handling in `filodb_core`; NotEquals/NotRegex as complements; `k=""` matches rows where the key
   is missing.
7. **Filters on residual keys** parse the residual object only for rows where `value` is non-null. The
   key is found by binary search on sorted field IDs, and the regex result is memoized per distinct
   value. Rows with a null residual simply don't have the key.
8. **Time filter:** `min_ts ≤ end && max_ts ≥ start`.

### 14.5 Cross-day assembly, fetch and parallelism

- **Spans, not days.** The reader's unit is a file's **span**, the time range it covers (§7.3,
  `FilePair.spanStartMs` / `spanEndMs`). Today every span is one day; a compacted file set (§12.7)
  would have a longer one. Nothing below assumes a span's length.
- **Alignment.** Rust hash-joins series across spans on canonical label bytes: a map from labels to
  series ID, plus a per-span array of `(seriesRow, seriesId)` in file order. The distinct count is
  checked as entries are added (G5). Series are emitted in sort-key order. All spans share one vShard
  assignment within a planned time segment (§5.5), so each span's rows are consumed in ascending order.
- **Concatenation.** Spans don't overlap in time, so a series' chunk sets are concatenated with no
  merge. One partition per (series, span) would produce duplicate range-vector keys and wrong window
  results at span boundaries such as midnight.
- **Fetch.** A slice's row range maps, in the data file, to row blocks and one byte range via the
  block directory in the tail pack (V-D29). The data file's footer comes from the footer cache, or on
  a miss is fetched in parallel with the data range. `RangePlanner` merges ranges while
  `gap ≤ 1 MiB` and the merged range is ≤ 16 MiB. Misses go through the segment cache (§16).
- **Burst protection:** retries with jittered backoff, adaptive (AIMD) concurrency per entropy prefix
  (the first 12 bits) on
  `503 SlowDown`, a per-pod GET rate limit, in-flight limits (256 requests / 2 GiB), optional hedged
  GETs.
- **Parallelism.** IO: day fetches run concurrently (16 per leaf). CPU: decode runs on tokio
  workers. Assembled series flow through `mapParallelUnordered(leaf-cpu-parallelism)` into
  `RawDataRangeVector` and the per-RV transformers. The implementation must confirm which transformers
  are per-RV and safe to parallelize.

### 14.6 Metadata queries (V-D19)

In v1, `labelNames`, `labelValues`, `labelValuesWithFilters`, `partKeysWithFilters` and
`scanTsCardinalities` return **empty** on this store, and `CardinalityManager` and metering are
disabled. The series files' dictionaries already contain what a later iteration needs (V-O14).

### 14.7 Scan walkthrough across the JNI bridge

**Example.** `sum(rate(http_requests_total{_ws_="acme",_ns_="checkout"}[5m]))` over 7 days, with
N = 32. The planner dispatches 32 leaves; this follows **leaf 5**, which owns vShards `[320, 384)` and runs
on shard 5's owner.

**Threads**

```
Monix threads (JVM)      query code; only make JNI calls that return within microseconds
tokio IO threads (Rust)  S3 GETs, segment cache, waiting on in-flight fetches
Rust decode pool         decoding (ALP → f64 etc.) and building batch buffers
```

No Monix thread waits on IO. tokio worker threads are attached to the JVM once, as daemons. When work
finishes, Rust completes a Java `CompletableFuture` with `CallVoidMethod`. The future is wrapped in
`Task.async`, so query code continues on Monix, never on a Rust thread.

**Flow**

```
Leaf (Scala)            Shard bridge (Scala)            Rust reader                          S3 / disk
─────────────           ────────────────────            ───────────                          ─────────
lookupPartitionsAsync ─► encode filters ─► lookupAsync ──► returns requestId at once
                                                       │ tokio: days, slices, filters ──────► series segments
                                                       │ (mostly cache hits)
                                                       │ G0–G5, G8
                        future.complete ◄── callback ──┘ labels + estimates + scan handle
build part keys,
PartLookupResult(storeHandle)
scanPartitions ───────► Observable, on demand:
                        nextBatch(handle, 256) ───────► returns at once; read-ahead running ───► sample segments
                                                       │ decode pool: requested columns → one batch buffer
                        future.complete ◄── callback ──┘ batch: direct ByteBuffer + batchId
slice → RawChunkSet → PagedReadablePartition → RawDataRangeVector → rate → partial sum
… until the scan is exhausted …
query session close ──► release(handle)                 frees batch memory, unpins cache slots
```

**1. Lookup request.**
- The Scala bridge encodes the column filters with the existing binary filter format. `TantivyQueryBuilder`
  (`PartKeyTantivyIndex.scala`) builds it, and the Rust query parser in `filodb_core` decodes it.
- Filters, time range, vShard range `[320, 384)`, resolution and limits go to `lookupAsync` in one request
  buffer. The call only queues the work on tokio and returns a request id.

**2. Lookup in Rust** (on tokio):
1. **Find days and files.** For each of the 7–8 days, Rust reads the manifest from memory and
   binary-searches the `acme` ws section, then its files for `(http_requests_total, checkout)`. That
   gives one file set (two if a cut falls inside that run and vShards 320–383 straddle it), and from it
   the 1m series and data files: the series file's footer, zone maps and key index, and the data
   file's block directory, are already in the tail cache.
2. **Find the slice.** In the series file, the sparse key index gives the few zones holding
   `(acme, http_requests_total, checkout)` around vShards 320–383. Within them, the run ends of `metric`,
   `ns` and `vShard` give `[rowFrom, rowTo)`. No hashing is needed.
3. **Fetch and filter.** It fetches only those rows' segments for the columns it needs: filter labels,
   returned labels. These are usually segment cache hits. It then evaluates any remaining label filters
   on dictionary values. The sample rows are the same `[rowFrom, rowTo)` in the data file
   (row alignment), so no position lookup is needed.
4. **Check limits and align days.**
   - G3: the exact sum of `dpCount` over the matched rows, already in the series slice. G4 comes from
     the block directory's byte lengths.
   - It aligns days by canonical label bytes, checking G5 as it goes, then checks G8.
   - On a failed limit it completes with a limit error, before any sample bytes are fetched.
5. **Complete.** Rust keeps a **scan plan** in native memory: for each series, in sort order, its
   `(span, row)` list. It returns compact label bytes and
   estimates.

**3. Back in Scala.** The shard rebuilds part keys with `RecordBuilder` from the returned labels,
builds `PartLookupResult` with `storeHandle` set to the native scan handle, and applies the
`enforceLimits` policy to the estimates.

**4. Read-ahead.** Once the scan plan exists, Rust starts fetching sample segments for the first series.
It maps the slice's rows, in the data file, to row blocks and byte ranges with the block
directory, fetches the data footer alongside if it isn't cached, coalesces the ranges, and routes them
through the segment cache. Read-ahead is bounded by `per-query-inflight-bytes`, so it stays a few
batches ahead of the consumer.

**5. Each batch.**
- **Request.** `scanPartitions` returns an `Observable[ReadablePartition]`. On demand, Scala calls
  `nextBatch(handle, maxSeries = 256)`. Only one batch is outstanding at a time, which gives
  backpressure.
- **Decode.** Rust decodes **only the requested columns** (here the `ts` lists and the `prom-counter`
  `last` lists) for those series' rows into **one native buffer per batch**. Each non-null list
  becomes one FiloDB chunk set:
  ```
  [batch header: nSeries]
  [per series: lookup index, nChunkSets]
  [per chunk set (one per span): 28-byte info, vector offsets]
  [vector bytes, each with a FiloDB wire header (§13.4)]
  ```
- **Hand to the JVM.** Rust wraps the buffer with `NewDirectByteBuffer`. Scala slices it per vector into
  `RawChunkSet`s, which `UnsafeUtils.BOLfromBuffer` reads by address, then into `RawPartData` and one
  `PagedReadablePartition` per series spanning all days.
- **Query engine.** Unchanged from here: `RawDataRangeVector` → `PeriodicSamplesMapper` (`rate`) → the
  leaf's partial `sum`, merged up the plan tree as today.

**6. Lifetime.**
- Range vectors can be read lazily after emission, so in v1 batch buffers live until the leaf's
  **query session closes**. Then Scala calls `release(handle)`.
- G8 bounds that memory per query, and `native-memory-max-bytes` bounds it per pod.
- A `Cleaner` on the scan handle is the backstop if `release` is missed.
- A use after release would read freed native memory, so release is tied only to session close, and
  bridge tests cover cancellation and failure paths.
- Freeing per batch, once its series are consumed, is a later optimization.

**7. Cancellation and errors.**
- **Cancel.** A Monix cancel or the query deadline calls `cancel(requestId)`. Rust drops that query's
  futures, which aborts its GETs. A segment fetch another query is also waiting on continues.
- **Errors.** Errors surface as Java exceptions through `jni_exec`, mapped to `QueryLimitException`, a
  corruption error or a store error.
- **Panics.** Every entry point is wrapped in `catch_unwind`, so a panic fails the call, not the JVM.

**Costs per leaf**

| Cost | Size |
|---|---|
| JNI calls | 1 lookup + 1 per 256 series + 1 release; overhead negligible |
| JVM-side work | Rebuilding part keys, slicing buffers, range functions; no decode |
| Native memory | Segment cache (mmap and page cache), in-flight fetches (`per-query-inflight-bytes`), decoded batches (G8) |
| Trade-off | About 8 bytes per sample per column decoded, vs about 1–3 for compressed FiloDB vectors; measured in V-S4 |

---

## 15. Query Guardrails

```
                       IO performed so far                          check
  ┌──────────────────────────────────────────────────────────┐
  │ G0  plan: one workspace (V-D26);                         │  none (cached manifests and tail packs)
  │     days × files ≤ max-files-per-query;                  │
  │     est. GETs (leaves × files × 2) ≤ max-gets        │
  │ G1  rows of matching zones × (vShard share) upper bound  │  none (key index in the tail)
  ├──────────────────────────────────────────────────────────┤
  │ G2  after label filter in slice: series > limit          │  series-file slice
  │ G3  Σ samples of matched rows (series file)           │  same slice
  │ G5  distinct series while aligning days > limit          │  same slice
  │ G4  Σ bytes of row blocks touched + series bytes         │  block directory only
  │ G8  samples × requested columns × 8 B > decode budget    │  none
  ╞══════════════════════════════════════════════════════════╡  ← no sample bytes fetched above this line
  │ G6  streaming: fetched-bytes counter; rawScannedBytes     │  sample segments
  │ G7  deadline / cancellation stops in-flight GETs         │
  └──────────────────────────────────────────────────────────┘
```

- **GET budget (G0).** Estimated from cached manifests and tail packs, assuming a cold cache, so the outcome
  doesn't depend on cache state. This is what bounds queries over a long configured retention.
- **Limits are per leaf**, as today: `enforcedLimits` and `warnLimits` from `plannerParams`, raising
  `QueryLimitException(reason)`.
- **All bytes read count**, series and sample, whether from the segment cache or S3.
- **Per-pod protection:** in-flight byte and request limits, the GET rate limiter, native memory
  budgets, and the existing query concurrency limits.

---

## 16. Caching

| Cache | Content | Medium | Bound | Key |
|---|---|---|---|---|
| Manifests | `CURRENT` + day manifests | Disk + compact native memory | Small | `(dataset, day, generation)` |
| Tail packs | Series-file tails (footer, zone maps, key index) and data-file block directories (V-D29) | Local disk (PVC) | ≈ 4–13 GB for 35 days (§10.1); measured in V-S3 | `(day, generation)` |
| Data-file footers | Footers loaded on first use, fetched in parallel with the data range | Local disk (PVC or NVMe), LRU | 32 GiB per pod | File path |
| Parsed footers | Layout trees, zone maps | Native LRU, bytes-bounded | 512 MiB | File path |
| Segment cache, series pool | Series-file bytes, 1 MiB aligned segments | Local disk (NVMe preferred), SLRU | 50 GiB per pod | `(path, segment)` |
| Segment cache, samples pool | Data-file row blocks (whole block ranges per data file; fixed 128 KiB segments for oversized blocks) | Local disk (NVMe preferred), SLRU | 200 GiB per pod | `(path, section, block)` or `(path, segment)` |
| In-flight table | Segments being fetched | Native memory | In-flight limits | `(path, segment)` |

- **Immutable files** need no invalidation, TTL or consistency protocol. A new generation has new
  paths, and old entries age out.
- **Block-keyed samples pool.** Sample row blocks are aligned to vShard-group boundaries (§10), so for
  N ≤ 128 a cached block is exactly what a later slice needs.
- **Read-through flow.** Requested ranges are mapped to cache keys. Hits are pinned and read from disk,
  usually from the OS page cache. In-flight entries are awaited, so concurrent loads of the same
  dashboard collapse into one GET. Misses are coalesced and fetched in parallel. A cached entry inside a
  gap smaller than `coalesce-max-gap` is re-fetched rather than splitting a GET.
- **Serve first, write behind.** The query consumes fetched buffers directly. Admission to the cache is
  asynchronous and fails open if the disk is slow or full.
- **Storage.** Preallocated 1 GiB slab files with fixed slots per pool, a native index (about 24 bytes per
  entry), and a CRC32C slot header checked on read. Corrupt slots are dropped and re-fetched. Pinned slots
  are never evicted.
- **Eviction: segmented LRU.** New entries go to probation and are promoted on a second hit, so a one-off
  long scan doesn't evict the dashboard working set. Queries that fetch more than `admit-max-query-bytes`
  can bypass admission.
- **Restart.** The index is checkpointed every few minutes and recovered from slot headers, so a pod
  whose disk survives comes back warm. Expired days and old generations are freed in bulk.
- **Affinity.** Leaf *i* always runs on shard *i*'s owner, so each pod caches mostly its own slices, and
  capacity adds up across the cell (32 pods × 250 GiB ≈ 8 TiB). After a failover, the new owner starts
  cold for that shard. Changing N shifts slice boundaries, and hit rates dip until the cache rewarms.
- **Limits count logical bytes** regardless of cache state. S3 bytes and requests are tracked separately.

---

## 17. Interoperability

- **Non-histogram schemas need no FiloDB code to read.** Files use only built-in Vortex encodings
  (V-D3), so stock Vortex readers query them directly, joining the pair on `row`. Vortex lists DataFusion, DuckDB, Spark, Polars and Python integrations. An illustrative
  DuckDB query (exact function names to confirm):
  ```sql
  SELECT variant_get(labels, '$.job', 'VARCHAR') AS job,
         unnest(data.ts)                AS ts,
         unnest(data."ds-gauge".avg)    AS avg      -- DuckDB zips parallel unnests
  FROM read_vortex('…/g-…-f00017.1m.data.vortex')
  JOIN read_vortex('…/g-…-f00017.1m.series.vortex') USING (row)
  WHERE metric = 'http_latency' AND NOT deleted AND data."ds-gauge" IS NOT NULL;
  ```
  The reader library (below) hides lists, and returns flat `(series, ts, values)` batches.
- **Histogram schemas** need `filodb_vortex_ext` loaded, or the canonical layout (V-O8).
- **Shared reader library** (in `filodb_ds_reader`):
  - `listSplits(dataset, timeRange, ws/metric/ns filters)` → `(day, file, series row range)` splits
    from the file key ranges and the sparse key index, aligned to vShard ranges, so engines get
    parallelism without knowing the layout.
  - `read(split, labelFilters, columns)` → Arrow batches: a series shape (ws, ns, metric, merged labels
    map, or Arrow's canonical Variant, schema, coloc_hash, min_ts, max_ts) and a samples shape per schema.
  - Pushdown: ws, ns, metric, label Equals/In/regex, time range.
- **Connectors** stay thin: DataFusion `TableProvider` first, then Spark DataSource V2, Trino and Flink.
  They map the engine's split API onto `listSplits` and hand over Arrow batches, with no format logic.
- **Discovery** goes through FiloDB manifests. A catalog facade is open (V-O15); Iceberg support for
  Vortex is listed as "coming soon".
- **Arrow Flight.** Leaves can later return Arrow batches directly from the reader library.

---

## 18. Forward Compatibility and Evolution

- **Why Vortex (V-D1).** See §3.1 for the case against Parquet and the trade-offs. V-S2 and V-S3
  test whether the bet holds.
- **Container stability.** Vortex promises that files written by 0.36.0 or later stay readable by later
  releases; library APIs may still change. The writer's Vortex version is pinned and recorded per day
  (V-D11). Upgrades roll out readers first, then writers.
- **Evolution applies to new days only.** Readers support format versions N and N−1. Row-block
  sizes, the allowed-encoding set, custom encoding versions, vShard bits, hash version and schemas
  are recorded per day and mix within one query.
- **Container neutrality.** The manifest, sort order, `SeriesHashing`, vShard semantics and row ranges
  don't depend on Vortex. `DayManifest.container` lets a future container coexist. Old days are read by
  their own reader until retention removes them, or are converted by an S3-to-S3 rewrite job; no raw
  data is needed.
- **Custom encodings** have stable IDs and versions. Readers reject unknown ones with an error naming the
  encoding, never with wrong data.

---

## 19. Rollout

```mermaid
flowchart LR
  P0["Staging<br/>both stores, same raw data"] --> P1
  P1["Phase 1: dual-write vetting<br/>a few prod partitions<br/>Cassandra DS serves<br/>Vortex store in shadow"] -->|"exit criteria met,<br/>histograms included"| P2
  P2["Phase 2: new partitions<br/>Vortex store only"] -.->|"later, separate effort"| P3["Cutover of existing partitions<br/>only once the required<br/>retention is built out"]
```

- **Phase 0, staging.** Run the Cassandra DS jobs and the Vortex job off the same raw data. Exercise the
  offline validator and the shadow harness.
- **Phase 1, dual-write vetting** in a few production partitions that represent real cardinality, label
  shapes and query mix, including at least one large partition.
  - **Writes.** The 6-hourly Cassandra DS jobs keep running. The daily Vortex job runs alongside,
    staggered.
  - **Reads.** Cassandra DS serves every query. For a configurable sample of queries,
    `LongTimeRangePlanner` also plans the **downsample subtree** against the Vortex DS cluster and runs
    it as a shadow. It compares series count, sample count, value checksums, latency, S3 requests and
    bytes. Shadow results are never returned.
  - **Why the whole subtree.** Cassandra DS leaves cover ingestion shards and Vortex leaves cover vShard
    ranges, so only subtree outputs are comparable.
  - **Committed days only.** The shadow plan clamps both sides to the last committed day.
  - **Expected mismatches:** series rejected by writer guardrails (§12.4), reported by reason; until
    histograms land (§11), histogram queries are excluded from the shadow and reported separately.
  - **Offline validation** compares part keys, series sets and decoded samples for sampled days.
  - **Load test.** Burst gate: 10 QPS of 30-day dashboards for 5 minutes on freshly written days, with a
    cold segment cache, against the shadow cluster.
  - **Rollback:** turn off the shadow job and cluster.
- **Exit criteria** (thresholds agreed before Phase 1):

| Area | Criterion |
|---|---|
| Correctness | Shadow and validator mismatch rates below threshold, every mismatch explained; part-key rebuild mismatches zero or explained |
| Histograms | Every histogram schema in the vetting partitions is written, read and shadow-compared, including `histogram_quantile` and rate over buckets, with mismatch rates below threshold (§11) |
| Latency | p50 and p99 per query class within the agreed SLO relative to Cassandra DS |
| Burst | Burst gate passes: p99 within SLO, `SlowDown` rate below threshold |
| Cost | S3 request rate and cost per partition within the capacity model |
| Job | Finishes within its window; executor memory (including native) and disk within sizing |
| Operations | Bootstrap time, metadata footprint and refresh behavior measured; cache hit rates per query class measured |

- **Phase 2, new partitions only.** Requires histogram support (§11): a new partition has no Cassandra
  DS keyspace to fall back on, so every downsample schema must be stored here. Provisioning selects `downsample-store = cassandra | vortex`. New
  partitions get the Vortex job, the retention job and a DS cluster with the Vortex store factory, and
  no Cassandra DS keyspace. Query routing across partitions is unchanged. Production correctness relies
  on the writer self-check (§12.3). Rollback switches to `cassandra` going forward and re-downsamples
  what is still in raw retention.
- **Cutover of existing partitions waits for retention.** An existing partition (cell) is not cut over
  to the object store until the store holds the **required retention** for that cell, built out by the
  daily and monthly tiers running alongside Cassandra DS. Until then Cassandra DS keeps serving every
  downsampled query there, so users never lose history in the switch. With iteration 1 (Option 2) the
  store holds only 35 days, so cutover of existing cells in practice follows Option 3's monthly tier
  (§12.7) and enough months of it to match the cell's current retention (183 days at 5m today). Beyond
  35 days the store serves 15m, not today's 5m, so cutover also needs agreement that 15m is acceptable
  for that range (V-O26).
- **Out of scope:** the cutover itself (routing between stores, decommission). Nothing here blocks it:
  the store builds history while dual-writing, per-day generations allow writing history after the
  fact, and the Phase 1 tooling is reusable.

---

## 20. Configuration

```hocon
filodb.vortex-downsample {
  enabled = false
  client {
    type = "s3"                         # s3 | localfs
    bucket = "filodb-ds-<cell>-<region>"
    root-prefix = ""
    layout {                            # V-D25, §7.1
      entropy-bits = 20                 # base2: 3 directories of 4 bits + 8 bits
      entropy-dir-bits = 4
      entropy-dir-depth = 3
      partitioned-paths = true          # false: drop day= from keys, entropy tail in the file name
    }
    max-in-flight-requests = 256
    max-in-flight-bytes = 2 GiB
    request-timeout = 10s
    retries = 5
    adaptive-concurrency = true         # AIMD per key prefix on 503 SlowDown
    max-get-rate-per-pod = 4000
    hedge-after-percentile = 0          # 0 = off
  }
  format {
    format-version = 1
    vshard-bits = 11                    # V-D14
    hash-version = 1                    # SeriesHashing version for new days
    hash-excluded-labels = ["le"]
    encodings {                         # V-D3: allowed set for the Vortex compressor
      samples = ["alp", "alp-rd", "fastlanes.bitpacked", "fastlanes.for", "fastlanes.delta",
                 "fastlanes.rle", "runend", "sequence", "pco", "constant", "dict"]
      series  = ["dict", "fsst", "runend", "sparse", "constant", "fastlanes.bitpacked",
                 "fastlanes.for", "fastlanes.delta"]
      custom  = []                      # e.g. ["filodb.hist.v1"] (§11)
    }
    sample-block-samples { min = 32768, max = 131072 }  # per data file (§10, §10.1)
    block-align-bits = 7                 # data blocks cut at 2^7 vShard groups; aligned slices for N ≤ 128
    data-zone-maps = false               # no zone maps on data-file columns (§8.5, V-D29)
    series-block-rows    { min = 4096, max = 65536 }
  }
  writer {
    job-start-delay = 2h
    target-file-bytes = 1 GiB           # per file set (V-D18, §12.2)
    cut-slack = 0.2                     # within a ws: look for a metric / ns boundary within ±20% of the target
    max-file-bytes = 2 GiB              # hard cap; spill to a new part at a vShard boundary (§12.4)
    max-series-per-file = 2000000
    labels {
      storage = "variant"               # variant (V-D23) | map (fallback, decided by V-S5)
      always-shredded-labels = []       # _ws_, _ns_ and the metric are top-level columns, not shredded
      always-shredded-labels-by-ws { }
      promotion-provider = "filodb.downsampler.vortex.StaticLabelPromotionProvider"
      promotion-provider-config { }
      promotion-provider-timeout = 2m
      coverage-min-fraction = 0.01      # keys present in ≥ 1% of a file's rows are shredded
      max-shredded-labels = 256         # tune after V-S3 and V-S5
    }
    max-labels-per-series = 128
    max-label-value-bytes = 4 KiB
    max-series-label-bytes = 16 KiB
    stats-max-label-names = 20000
    read-block-series = 2000
    partkey-rebuild-mismatch-fatal = false
    selfcheck-sample-rate = 0.001
  }
  reader {
    refresh-interval = 10m
    refresh-lookback-days = 3
    day-parallelism = 16
    leaf-cpu-parallelism = 8
    coalesce-max-gap = 1 MiB
    coalesce-max-range = 16 MiB
    per-query-inflight-bytes = 256 MiB
    per-query-decode-bytes = 512 MiB    # G8
    native-memory-max-bytes = 12 GiB    # per pod
    max-files-per-query = 20000         # per query, after the single-workspace check (V-D26)
    max-gets-per-query = 20000          # G0
    metadata-dir = "/var/filodb/vx-meta"   # manifests + tail packs; PVC recommended
    footer-cache-max-bytes = 512 MiB    # parsed footers in native memory
    data-footer-cache {                 # V-D29: data-file footers loaded on first use
      dir = "/var/filodb/vx-footers"
      max-bytes = 32 GiB
    }
    eager-metadata-days = 0             # 0 = all retained days
    metadata-queries-enabled = false    # V-D19
    segment-cache {
      enabled = true
      dir = "/var/filodb/vx-segments"   # local NVMe preferred; disposable
      slab-size = 1 GiB
      series  { max-bytes = 50 GiB,  segment-size = 1 MiB }
      samples { max-bytes = 200 GiB, oversized-block-segment-size = 128 KiB }
      protected-fraction = 0.8
      admit-max-query-bytes = 0         # 0 = admit all
      parallel-get-part-size = 8 MiB
      write-behind-queue-bytes = 512 MiB
      index-checkpoint-interval = 5m
    }
  }
  tiers = [                           # §12.7; iteration 1 is Option 2
    { name = "raw-archive", source = "raw",      resolution = "raw", period = 1d,  ttl = 730d,
      enabled = false, workspaces = [] }                                         # Option 1
    { name = "1m-daily",    source = "raw",      resolution = "1m",  period = 1d,  ttl = 35d }  # Options 2 and 3
    { name = "15m-monthly", source = "1m-daily", resolution = "15m", period = 30d, ttl = 730d,
      enabled = false }                                                          # Option 3
  ]
  query-sharding {
    num-shards = 32                     # power of two ≤ 2^vshard-bits; independent of raw num-shards
  }
  retention {
    generation-gc-grace = 24h
    orphan-grace = 3d
    lifecycle-slack = 2d              # added to each TTL in the tag-based lifecycle rules
  }
}
```

---

## 21. Opens, Risks, Spikes and Trade-offs

### Spikes (before iteration 2)

| # | Spike | Output |
|---|---|---|
| V-S2 | **Block-major segment order, vShard-group-aligned row blocks and block spooling** with a rows-first write strategy composed from Vortex's strategy components (`zoned → chunked → struct`, no per-column buffering), including zone-map placement in the tail; `List` columns read by row range without an extra round trip for offsets; decoding from a footer and segment bytes fetched by FiloDB's own segment source, without parsing every block's layout up front, so a lazily loaded footer's GET can run in parallel with the data GET (V-D29); stock readers still read the files | Go or no-go for V-D7 |
| V-S3 | **Footer size** per day vs row-block sizes and `block-align-bits`, shredded labels and schemas per file: bytes per segment and per block, series-tail and block-directory size, data-footer size and parse time; whether layout subtrees load lazily; `target-file-bytes` vs stage 4 runtime. Gate: resident metadata within the per-pod budget, proposed 8 GB on disk for 35 days (§10.1) | Row-block and file-size defaults; per-pod metadata footprint; go or no-go for V-D7 |
| V-S4 | **JNI handoff.** Lookup and scan through the bridge into `RawDataRangeVector`: CPU, GC and memory vs the Cassandra DS path | Confirms V-D9, or motivates Arrow readers in Scala |
| V-S5 | **Label storage: shredded Variant vs map + promoted columns**, same promotion set, on one real production day. Include a workspace with many label names and a high-cardinality one. See §21.1. | Go or no-go for V-D23 |

### 21.1 Spike V-S5: label storage write and scan performance

**Question.** Does a shredded Variant `labels` column (V-D23) write and scan as well as a map plus
promoted columns, given the same promotion set?

**Setup**
- One production day of part keys for 2–3 workspaces: one with many label names (thousands per
  namespace), one with a high-cardinality label (e.g. `instance` or `pod`), and one typical.
- Promotion set from a `QueryLogLabelPromotionProvider` prototype over the last 14 days of alert and
  dashboard queries, plus coverage keys.
- Two writers producing series files with identical row order and row blocks:
  **A** shredded Variant; **B** `l_<label>` columns plus `l__other: Map<Utf8, Utf8>`.
- **Coverage sweep:** shredded sets that cover 90%, 99% and 99.9% of label occurrences, to see how the
  residual's size and cost scale.
- Rust reader over local NVMe and over S3, cold and warm.

**Write measurements**

| Metric | Notes |
|---|---|
| Writer CPU per million series | Shredding, residual encoding, compression |
| Peak writer memory per open file | Includes residual buffers |
| Bytes per series | Total, and split by shredded columns, residual and metadata |
| Footer bytes per file | Grows with shredded keys × row blocks |
| Part-key rebuild check | Byte-identical for every row, in both layouts |

**Scan measurements** (per leaf slice, 32-way fan-out, one day and seven days)

| Query shape | Example |
|---|---|
| Equals on a shredded high-cardinality key | `instance="pod-123"` |
| Equals and In on a shredded low-cardinality key | `job="api"`, `env=~"prod|stage"` |
| Regex on a shredded key | `instance=~"pod-1.*"` |
| Equals and regex on a residual key | a long-tail label |
| NotEquals and absence | `team!="x"`, `owner=""` |
| No label filter (materialization only) | Part-key rebuild throughput, series per second per core |

For each: p50 and p99 latency, CPU, bytes read, GETs, and whether the Vortex scan pushes the predicate
into `typed_value` (statistics and dictionary) or decodes rows.

**Exit criteria** (thresholds to agree before the spike)

| Area | Criterion |
|---|---|
| Write | A's writer CPU within 1.2× of B's; memory within budget |
| Bytes | A's bytes per series within 1.1× of B's at 99% coverage |
| Shredded filters | A within 1.1× of B's dedicated columns |
| Residual filters | A's p99 within the agreed budget at 99% coverage; how much worse than B's map is reported |
| Part-key rebuild | A within 1.2× of B |
| Interop | Arrow export as the canonical Variant type, read by at least one engine (DataFusion via arrow-rs `variant_get`) |

**Outcome.** Pass: keep V-D23. Fail: switch `labels.storage` to `map`, keeping the provider and the
single logical `labels` view in the reader library.

### Opens

| # | Open | Notes |
|---|---|---|
| | **From the capacity and layout review (2026-12-30), highest priority first** | |
| V-O28 | **Decoded histogram size.** A decoded exponential histogram is about 260 B per point (180–340 B at 20–40 buckets), 16× a counter, so histograms decide which queries fit G8 (512 MiB per leaf) and how much native memory a cold peak needs: ≈ 3.6 GB per pod for 30-day histogram queries at 10 QPS, ≈ 0.6 GB per leaf for a 1-year 2,000-series histogram query even with 15m monthly files (§23.3, §23.4) | Highest. Options: a compact decoded form (keep FiloDB's bucket-delta formats across the handoff, V-D9), histogram range functions in Rust, or a G8 that counts histograms separately. Measure in V-S4 |
| V-O29 | **Histograms are 65–76% of the bytes**, but iteration 1 skips them (§11), so it stores and exercises only a quarter to a third of the eventual data. Bytes per point, storage, bandwidth and latency projections all hinge on the histogram encoding | High. Measure histogram bytes per point (built-in cascades vs a custom encoding) early, before sizing Phase 1; add histogram queries to the load test as soon as §11 lands |
| V-O30 | **Series churn:** ~80M distinct series a day and 400M+ a month against 40M active. Doubles rows, labels and series tails per day; in monthly files a query matching 2,000 series per day matches about 10k distinct series per file, so rows, part keys handed to the JVM, cross-day alignment work and series-count limits (G2, G5) scale with distinct series over the range | High. Size G2/G5 and JVM part-key memory for distinct series over a range, not per day; measure distinct series per month per metric; consider whether monthly files should merge short-lived series |
| V-O31 | **Per-pod metadata exceeds the budget at the high end:** with churn, series tails are ≈ 90–340 MB per day, ≈ 4–13 GB per pod for 35 days against the proposed 8 GB (V-S3); monthly files with 400M+ rows each add more in phase 2 | Medium. Larger series row blocks, fewer zone stats, or loading series tails lazily per workspace; gate in V-S3 |
| V-O32 | **Series-file slices over-read.** Series row blocks are 4k–64k rows and are not cut at vShard-group edges (§8.1), and a block's segments decode whole, so a leaf's series GET fetches whole blocks: up to about N× (32×) the labels it needs. Small in bytes, but on the latency path, since the series file is read first | Medium. Cut series blocks at vShard-group edges as the data file does (Rule 1), with a smaller row minimum; measure label bytes per leaf in V-S5 |
| V-O33 | **Few zones per series file:** about 104k series per file and 4k–64k rows per zone give only about 2–26 zones (§8.5), so zone maps and the sparse key index prune little; almost all narrowing comes from run ends inside the slice | Medium; tied to V-O32. Smaller series blocks raise zone count and footer size together (V-O31) |
| V-O34 | **Zone-map placement:** writing the series file's zone-map segments next to the footer, so they land in the tail pack (§8.5), is a custom layout choice like block-major order | Medium-low. Add to spike V-S2's scope; fallback: fetch zone maps on first use |
| V-O35 | **Long-range query policy.** High-cardinality raw-histogram queries over long ranges are expected to hit G8 (1-year histograms fit up to about 1,800 series, 2-year up to about 1,200, §23.4); users are expected to query lower-cardinality pre-agg data for long ranges | Low. Clear limit errors that point to pre-agg data; consider planner hints or routing to pre-agg or 15m tiers |
| | **Earlier opens** | |
| V-O1 | Real capacity numbers: bytes per sample with Vortex encodings, footers and tail-pack size at about 770 file pairs per day, GETs and bytes per query class, objects. §23 is a first projection from a 50 TiB baseline. | After V-S2, V-S3 and V-S5 |
| V-O2 | ~~Window sections in one file per resolution, or day-major order?~~ | **Resolved:** one span per file pair (V-D16); no sub-day windows |
| V-O3 | ~~Per-resolution columns in the series file~~ | **Resolved:** each tier has its own series file (V-D4) |
| V-O4 | Engine support for reading shredded Variant and pushing filters into shredded fields: Vortex scan, DataFusion, DuckDB, Spark, Trino | Docs to review; affects interop, not the PromQL path |
| V-O5 | Bloom-filter-like pruning for high-NDV labels | Bloom filters are planned for Vortex; adopt them for new days when ready. Meanwhile investigate `vortex-index` and the `indexed` layout |
| V-O6 | Is piecewise sequence a serialized encoding or compute-only? | Affects the `ts` encoding |
| V-O7 | Range-aware fan-out: size the leaf count from manifest stats so long, low-cardinality ranges use few leaves | Needed for long retention |
| V-O8 | Histogram interop: custom encoding plus a plugin, or a canonical built-in layout | §11 |
| V-O9 | ~~How sample files reference series rows for SQL joins~~ | **Resolved:** both files carry a Sequence-encoded `row` column (V-D6) |
| V-O10 | How the raw cluster handles a target-schema change inside a query range today | Reuse it for §5.5 |
| V-O11 | Is the vShard distribution uniform on real data, and how much skew do coarse target schemas cause? | vShard-size histogram in the job |
| V-O12 | Pre-agg datasets: raw retention vs the daily cadence | Verify |
| V-O13 | When, if ever, is a finalized leaf plan deserialized on another node? | Re-lookup fallback exists |
| V-O14 | Metadata query support | Next iteration |
| V-O15 | Catalog facade for engines (e.g. Iceberg once it supports Vortex) | Later |
| V-O16 | AWS S3 vs S3-compatible stores (tag-filtered lifecycle rules, per-prefix limits and splitting, consistency, conditional writes `If-None-Match` / `If-Match` for the rerun lease and swap) | Assume AWS; verify. Without tag lifecycle, the retention job deletes manifest-listed files. |
| V-O17 | Phase 1 partitions, shadow sample rate, exit-criteria thresholds | Agree before Phase 1 |
| V-O18 | `QueryLogLabelPromotionProvider` inputs: where alert and dashboard queries are logged, origin tagging, retention of the label-usage table | Before F2 |
| V-O19 | Series and data file layouts, zone-map contents and placement in the tail, sparse key-index encoding (§8.5), membership filters, intra-vShard sort labels | Being designed separately |
| V-O20 | Read raw chunk metadata (part key, chunk ID, row count) without chunk bytes, to compute `inputDigest` before stage 4 and skip unchanged reruns early | Optional optimization (§12.6.5) |
| V-O21 | Labels repeated in every day's files (§23.2): store them once across several days via a compaction job | Subsumed by weekly or monthly compaction (V-O24) |
| V-O22 | Sort order within a metric run: `(ns, vShard)` (current) or `(vShard, ns)` (§21.2, §21.3) | Decide from namespace sizes per metric and the query mix on a production day |
| V-O23 | ~~Floor for small workspaces~~ | **Resolved:** with ~10 workspaces per cell, the partly filled file set per workspace adds about 10 file sets per day, under 1.5% (§21.2) |
| V-O24 | Weekly or monthly compaction to cut GETs on long-range queries (§12.7): periods, manifests, reruns, retention, cache effects | To be detailed in a later iteration |
| V-O27 | Compliance (§12.8): whether some requests need sample values physically removed before the next data-file rewrite or expiry; ledger format and ownership; purging pods' caches on generation swap | Decide with the compliance owners |
| V-O26 | Retention tiers (§12.7): Option 1 raw archive for chosen workspaces, bounded by per-query limits; Option 2 (1m daily, 35 days) now; Option 3 (plus 15m monthly, 2 years; 1m is the minimum for days 7–35) as the target. Beyond 35 days users get 15m instead of today's 5m; three-tier stitching in the planner | Option 2 now; Option 3 to be detailed |
| V-O25 | ~~Fetch a slice's series and sample ranges in one GET~~ | **Not applicable:** series and data are separate files (V-D4), so a slice is 2 GETs per day |

### Risks

| # | Risk | Mitigation |
|---|---|---|
| V-R1 | ~~A rows-first write strategy (block-major order) not achievable without forking Vortex~~ | **Retired:** `VortexWriteOptions::with_strategy` takes a caller-supplied `LayoutStrategy`, and the writer streams segments to the file in the order the strategy emits them (`vortex-file/src/writer.rs`, checked 2026-12-31). Residual: strategy API churn (V-R2); V-S2 confirms `BufferedSegmentSink` keeps arrival order |
| V-R11 | Reader-side layout access: `List` columns not readable by row range without an extra round trip for offsets, or Vortex unable to decode from a footer and segments fetched by FiloDB's segment source without parsing every block's layout up front | V-S2. Fallback: footer GET before the data GET on a cold file (one more round trip) and parse time in cold latency (§10.1, V-D29) |
| V-R2 | Vortex API churn | Pin versions; keep Vortex behind `filodb_ds_writer` and `filodb_ds_reader` |
| V-R3 | Decoded handoff raises JVM-side memory and CPU | G8; V-S4; Arrow readers or Rust range functions later |
| V-R4 | Custom histogram encodings reduce interop | V-O8 |
| V-R5 | JNI bridge: leaks, panics, native memory outside JVM accounting | Bridge rules (§13.3); fault-injection tests |
| V-R6 | Footer footprint on every pod | Data footers out of the tail pack (V-D29); vShard-group blocks; no data-file zone maps; V-S3 gate; only present schemas as columns; `eager-metadata-days` |
| V-R7 | vShard skew from coarse target schemas | Skew metric; V-O11 |
| V-R8 | Build matrix: tokio, S3 SDK and TLS increase native binary size and build time; credentials and proxies must be configured in Rust | CI for linux x86_64/aarch64 and darwin; credential provider parity tests |
| V-R9 | Residual filters slow for ad-hoc queries on rare keys | Coverage baseline; residual memoization; membership filters (V-O19); fallback to map (V-S5) |
| V-R10 | Histograms not ready when the rest of iteration 1 is, which blocks Phase 1 exit and Phase 2 | Start F7 alongside F2–F6; ship the built-in canonical layout first (V-O8) and add a custom encoding for new days later; track skipped histogram series per partition |

### 21.2 Design trade-offs

What each major choice buys and what it costs. Items marked with an open are to be settled with data.

**Sort order `(ws, metric, ns, vShard, labels)` (V-D13)**

| Gains | Costs |
|---|---|
| A cross-namespace query (`_ns_` omitted) reads one contiguous metric run, usually in one file | A namespace's data is spread over every metric run of its workspace. Namespace-scoped work pays for it: selectors without a metric name, future namespace-scoped metadata queries (V-D19), and deleting a namespace or giving it its own retention, which now needs a rewrite instead of a file delete |
| A single-namespace query finds its rows cheaply: `ns` is run-end encoded inside each metric run | Cross-namespace reads can become one GET per namespace (below) |

- **Cross-namespace GETs.** vShard comes after namespace, so a leaf's rows are a separate piece inside each
  namespace's part of the run, separated by the other leaves' rows (about (N−1)/N of each piece). Reads
  within `coalesce-max-gap` (1 MiB) merge into one GET. At the §23.2 baseline of about 10 KB per
  series per day at 1m (2–25 KB by schema), the gap stays under 1 MiB only while a namespace has fewer
  than about 100 series in that metric (about 40 for histograms, 500 for counters). So a metric spread over many namespaces larger than that costs about
  one GET per namespace per day per leaf, which is common at this data size. With 10–20 namespaces
  per workspace, that is bounded at 10–20 sample GETs per leaf per day instead of 1.
- **The alternative,** `(ws, metric, vShard, ns, labels)`, gives cross-namespace leaves one contiguous
  range per metric, but makes single-namespace queries filter `ns` inside every vShard. The choice depends
  on namespace sizes per metric and the query mix (V-O22).

**Per-workspace files, cut by size within a workspace (V-D18)**

| Gains | Costs |
|---|---|
| Workspaces never share files: no cross-tenant bytes read, deleting a workspace is a file delete, label promotion is per workspace | Each workspace ends with a partly filled file set. With ~10 workspaces per cell that is about 10 extra file sets per day, about 1.3% of ~770 (V-O23) |
| No packing logic; evenly sized files; large metrics spread over several files | Cut points come from the previous day's estimates: a wrong estimate triggers a hard-cap spill, and boundaries move from day to day |
| Small namespaces share files without a separate mechanism | A run that straddles a cut costs about 2 more GETs per leaf per day (§23.3) |
| | File size also sets the job's parallelism: smaller files mean more tasks but more objects; larger files mean fewer, longer tasks |
| | Queries across workspaces aren't supported: a query must pin one `_ws_` (V-D26) |

**Zones and the sparse sort-key index (§8.5)**

| Gains | Costs |
|---|---|
| A lookup jumps to the right zones without reading the file's key columns, with no GET, because the index is in the cached tail | Row-block size is a direct trade: smaller blocks prune better but make footers larger. Every pod caches every series tail and block directory of every retained day, and data footers as touched (V-D29, V-S3, V-R6) |
| Column zone maps also prune by time and on shredded labels, and stock Vortex readers can use them | Stock readers can't use the key index, only the zone maps (§17) |
| | Needs our own rows-first write strategy, which also places zone maps in the tail (V-S2) |

**Daily file pairs per tier (V-D4, V-D5, V-D17)**

| Gains | Costs |
|---|---|
| No per-series offsets; each tier has its own TTL; compliance rewrites touch only the series file (§12.8) | Labels are rewritten every day and repeated per tier, about 2–5% of bytes at ~80M distinct series a day (§23.2, V-O21) |
| Simple atomic commit and expiry per day | A long query touches days × files: about 1.9k GETs for a 30-day dashboard on daily files; Option 3's monthly files keep a 1-year query near 2.6k (§23) |
| | A series slice and its data are in two files, so 2 GETs per leaf per day; two objects per key range |
| | Freshness is about D+1, 4–6h (§12.5) |

**Hash vShards with full fan-out (V-D12, V-D15)**

| Gains | Costs |
|---|---|
| N changes without rewriting data | Every query hits all N leaves, so small queries pay N times the GETs; range-aware fan-out (V-O7) is the main fix and probably belongs in v1 |
| Series sharing a target schema land together: joins and aggregations need no shuffle | A coarse target schema can put a whole metric in one vShard, and so on one shard (V-R7) |

**Other choices**

| Choice | Gains | Costs |
|---|---|---|
| Labels as a shredded Variant (V-D23) | Any label set is stored; promoted labels filter like columns | Filters on long-tail labels that aren't promoted are slower; other engines' support is immature (V-S5, V-O4) |
| Rust over JNI (V-D8) | One implementation shared by writer, reader and connectors | Native memory outside JVM accounting, panic and leak handling, a larger build matrix (V-R5, V-R8) |
| Decoded handoff in FiloDB vector formats (V-D9) | No query engine changes; no JVM-side decode | About 8 B per sample versus 1–3 B compressed, so large queries are memory-bound (G8, V-R3) |
| Metadata queries empty in v1 (V-D19) | Smaller v1 scope | No label-value queries yet; namespace-scoped ones will be costly later because of the sort order (above) |

### 21.3 Where to put `vShard` in the sort key (V-O22)

![Trade-offs of placing vShard first, before namespace, or after namespace](images/vshard-placement-tradeoffs.svg)

| | A: `(ws, vShard, metric, ns, labels)` | B: `(ws, metric, vShard, ns, labels)` | C: `(ws, metric, ns, vShard, labels)` (current) |
|---|---|---|---|
| Q1 one namespace (common) | ✕ up to 64 GETs per day | ~ 1 GET, reads every namespace's share | ✓ 1 GET, exact |
| Q2 all namespaces | ✕ up to 64 GETs per day | ✓ 1 GET, exact | ~ 1 GET per large namespace |
| Q3 several metrics, one namespace | ✓ metrics share GETs | ~ 1 slice per metric | ~ 1 slice per metric |
| Compression | ✕ metric split 2,048 ways | ~ metric kept together | ✓ metric and namespace kept together |
| Row blocks and footers | ✕ tiny blocks or whole-block over-read | ✓ full blocks, smallest footers | ~ tiny (ns, vShard) runs merged |
| Files per leaf | ✓ only its own files | ~ about 1 per metric | ~ about 1 per metric |

**Keep C.** Pick B only if cross-namespace queries dominate; A only pays off when each leaf owns about
one vShard (N ≈ 2^B). An interactive version is in `vshard-placement-tradeoffs.html`.

---

## 22. Implementation Plan and Testing

```mermaid
flowchart LR
  S["Spikes V-S2 to V-S5"] --> F["F1 Rust format crate:<br/>schemas, ordering,<br/>SeriesHashing, manifest"]
  I["F0 Scala interfaces:<br/>async lookup, index trait,<br/>storeHandle, shard base"] --> SH
  F --> W["F2 Writer + JNI bridge<br/>in the Spark job"]
  F --> R["F3 Reader + JNI bridge:<br/>lookup, scan, caches, limits"]
  R --> SH["F4 Scala shard,<br/>store factory, metrics"]
  I --> PL["F5 Planner: DS num-shards,<br/>vShard-range leaves,<br/>target-schema routing,<br/>shadow subtree"]
  W --> L["F6 Load tests,<br/>dual-write vetting"]
  SH --> L
  PL --> L
  F --> H["F7 Histograms (iteration 2):<br/>type, encoding, writer,<br/>reader, handoff"]
  H --> X["Phase 1 exit,<br/>Phase 2"]
  L --> X
  L --> C["F8 Interop connectors,<br/>Arrow Flight"]
```

- **F0 – Scala interfaces** (no behavior change): `DownsamplePartKeyIndexReader` with a Lucene adapter,
  `lookupPartitionsAsync`, `PartLookupResult.storeHandle`, `DownsampledShardBase`, a shard factory in
  `DownsampledTimeSeriesStore`.
- **F1 – Rust format crate**, with `SeriesHashing` test vectors covering target schema, `le` exclusion,
  empty values and non-ASCII labels.
- **F2 – Writer**: Spark stages 1–5, the JNI writer bridge, Variant shredding, the
  `LabelPromotionProvider` SPI with the static and query-log implementations and the per-day snapshot,
  the retention job, the offline validator.
- **F3 – Reader**: slice location, filters, alignment, row-range fetch, decode and handoff, segment
  cache, G0–G8, the JNI reader bridge.
- **F4 – Shard and factory**, with metrics: GETs and bytes per phase, cache hit ratios, slice sizes per
  leaf, the vShard-size histogram, `SlowDown` count, native memory.
- **F5 – Planner**: single-workspace enforcement before shard-key regex expansion (V-D26), DS `num-shards`, `vShardRange` on leaves (proto), target-schema routing with split
  and stitch at change points, `latestDownsampleTimestampFn`, an audit for assumptions that DS and raw
  shard counts are equal, per-partition `downsample-store`, shadow subtree execution.
- **F6 – Load tests and vetting**, including the burst gate with a cold cache. Tune N, row-block
  sizes, coalescing and cache pool sizes.
- **F7 – Histograms** (§11): logical types, encoding (built-in canonical layout first if needed),
  writer and reader support, JVM handoff for every histogram schema, and shadow coverage. Runs in
  parallel with F2–F6 and **gates Phase 1 exit and Phase 2** (§19).
- **F8 – Interop**: the DataFusion, Spark, Trino and Flink connectors and Arrow Flight.

**Testing**

| Area | Tests |
|---|---|
| Hashing | Test vectors; Rust and the Scala call path agree; planner hash from Equals filters equals the job's hash from part keys, with and without a target schema |
| Ordering and part keys | Sort order is total; part-key rebuild round trip per schema, including missing vs empty labels and keys in shredded fields vs the residual |
| Promotion | Query results are identical whatever keys are shredded, including when the shredded set changes between days inside a query range; provider failure falls back as specified; re-running a day reproduces the same files |
| Slicing | For random N ≤ 2^B, the union of leaf slices covers every series and every sample exactly once, per file and per day; the per-row fallback for old days with a smaller B |
| File cuts and zones | Files' key ranges are disjoint and cover the day; results are identical for any `target-file-bytes`, including runs split across files at vShard boundaries; key-index and zone-map pruning return the same rows as a full scan |
| Row alignment and blocks | Every section of a file has the same row count, and row *i* is the same series in every section; zero edge over-read for N ≤ 128 when vShard groups are ≥ the minimum block size, and at most one partial block per slice edge above it; correct reads for slices inside merged blocks; each value list has the same length as its `ts` list |
| Target schema | Single-leaf routing equals full fan-out; correct stitched results across a change (`rate` across it) |
| Encodings | Round trip per schema and allowed encoding; files written with each encoding set mix in one query; unknown custom encodings fail clearly |
| Handoff | Identical query results to the Cassandra DS path across schemas and functions, including across midnight |
| Limits | Each G-check rejects before the IO it claims to precede (IO counters); queries without exactly one `_ws_` are rejected with no IO (V-D26) |
| Elasticity | Changing N at runtime gives identical results |
| Segment cache | Results identical with the segment and data-footer caches cold, warm, partial or disabled; the block directory's byte ranges match the data footer's segment map; concurrent misses issue one GET; pinned slots never evicted; crash recovery never serves a partial slot |
| Bridge | Leaks under cancellation and failure; panics fail the call, not the JVM; native memory budgets enforced |
| Interop | Stock DuckDB and DataFusion read non-histogram files; reader-library Arrow output equals the PromQL path's values |
| Retention | TTL changes and added resolutions change what is selected and deleted without touching other days; lifecycle rules match the TTLs; the retention job deletes only manifest-listed files; the orphan sweeper never deletes a file a live manifest references |
| Reruns | Unchanged inputs give a no-op; late data commits with a diff; each safeguard in §12.6.4 holds; digests are equal across runs even when bytes differ |
| Paths | Entropy is deterministic (same logical key, same path); entropy is uniform across the 2^20 space for a real day's files; retries rewrite the same keys |
| Compliance | A redaction or deletion is visible to queries after the swap and survives reruns and period rewrites (ledger); data files are untouched; row alignment holds; superseded series files and cached segments are gone after the swap |
| Faults | Latency, 5xx/`SlowDown`, truncation, mid-query generation swap, expired-resolution 404, cache disk full, corrupted slots |

---

## 23. Capacity per Partition: Storage and Peak Query Throughput

A first projection in two **retention phases**:
- **Retention phase 1 (35 days):** what is built first, Option 2 in §12.7: 1m daily files kept 35 days,
  raw data in Cassandra for 7 days.
- **Retention phase 2 (2 years):** once the monthly tier has built two years of history, Option 3 in
  §12.7: phase 1 plus 15m monthly files kept 2 years. Rough.

All numbers are to be replaced by measurements (V-O1).

![Capacity projection for retention phases 1 and 2: storage, the three projected queries, and cold-peak bandwidth and decode memory](images/capacity-projection.svg)

*Summary of §23.2–23.4: storage per cell (§23.2), the three projected queries (§23.3, §23.4), and
per-pod reads and decoded bytes per leaf at a fully cold 10 QPS peak. Projections, not measurements (V-O1).*

### 23.1 Inputs

| Input | Value | Source |
|---|---|---|
| Downsampled data today | **50 TiB** (≈ 55 TB) per cell at 5m for 183 days + 1m for 30 days, logical bytes; used only to derive bytes per series-day | Current estimate |
| Time series per cell | **40M active** at any instant; with churn, **~80M distinct series per day** and **~400M+ per month** | Current deployments |
| Series mix | Gauges 30%, counters 25%, histograms 25% (mostly OTel exponential, 20–40 populated buckets), pre-agg 20%. Each raw schema has a pre-agg counterpart in the same proportions, so in effect: **gauge-like 37.5%, counter-like 31.25%, histogram-like 31.25%** | Current deployments |
| Query mix (long-range DS queries) | Pre-agg 40%, histograms 20%, counters 20%, gauges 20%; in effect **gauge-like 35%, counter-like 32.5%, histogram-like 32.5%** | Given |
| Raw scrape intervals | 50% at 60s, 25% at 30s, 25% at 10s: about 2.5× the points of 1m | Current deployments |
| Workspaces and namespaces | ~10 workspaces per cell, 10–20 namespaces each (100–200 per cell) | Current estimate |
| Raw retention | 7 days, in Cassandra | §12.7 |
| Tiers | Phase 1: 1m daily files, TTL 35 days. Phase 2: plus 15m monthly files (30-day spans), TTL 2 years. 1m is the minimum resolution for days 7–35 | §12.7 |
| Queries | 2,000 distinct series with data on each day (one metric in one namespace), in the query mix above. Phase 1: a 30-day query. Phase 2: a 90-day and a 1-year query ending now | Given |
| Long-range expectation | Per-query limits are acceptable for longer ranges: high-cardinality histogram queries are **expected** to hit them. Users query lower-cardinality pre-agg data for long ranges | Given |
| Peak query load | **10 QPS** of such queries, fully cold | Given |
| Pods and query shards | 32 pods, N = 32, so 32 leaves per query (full fan-out, V-D15) | V-D14 |
| Per-pod resources | 10 Gbit/s network, ~4,000 GET/s budget, 250 GiB segment cache, **12 GiB native memory** (§20); G8 = 512 MiB decoded per leaf | §16, §20 |
| Labels per series per day | **150–500 B** compressed (part keys 0.2–1 KB uncompressed) | Assumption; measured in V-S5 |
| S3 prices | GET $0.40 per million; storage $0.023 per GB-month (S3 Standard) | AWS list prices |

The 30-day query is taken over 30 daily 1m files, the upper bound: a range ending now reads raw data
for its last 7 days and 23 daily files. A phase 2 query ending now reads 1m files for days 7–35
(28 files) and whole monthly files beyond.

### 23.2 Storage per partition

**Bytes per series-day,** derived from today's layout: a 1m day holds 5× the samples of a 5m day.
Total bytes follow the 40M active series; per-series figures divide by the ~80M distinct series of a
day, so an average series-day holds about half a day (≈ 720 points at 1m).

```
weight units            = 183 days × 1 (5m) + 30 days × 5 (1m) = 333
1 unit                  = 55 TB / 333                           ≈ 165 GB   (one 5m day)
1m day                  ≈ 0.83 TB  =  40M × 1,440 = 57.6B points  →  ≈ 14.4 B per point
per series-day (1m)     = 0.83 TB / 80M                         ≈ 10.4 KB
per series-day (5m)     = 165 GB / 80M                          ≈ 2.1 KB
per series-day (15m)    = 2.1 KB / 3                            ≈ 0.7 KB   (query mix ≈ 0.63–0.77 KB)
```

**By schema,** in relative bytes per point (columns, ≈ 1–2 B per histogram bucket), solved against the
14.4 B average:

| Schema group (incl. pre-agg) | Series | Rel. size per point | Bytes per point | Per series-day, 1m / 5m | Share of bytes | Decoded per point |
|---|---|---|---|---|---|---|
| Gauge-like (ts + 5 values) | 37.5% | 6 | ≈ 7–11 B | ≈ 5–7.5 KB / 1–1.5 KB | ≈ 19–27% | 48 B |
| Counter-like (ts + 1 value) | 31.25% | 2 | ≈ 2.4–3.5 B | ≈ 1.7–2.5 KB / 0.35–0.5 KB | ≈ 5–8% | 16 B |
| Histogram-like (20–40 buckets, sum, count, ts) | 31.25% | 17–29 | ≈ 30–35 B | ≈ 21–25 KB / 4.2–5 KB | **≈ 65–76%** | ≈ 180–340 B (≈ 260 typical) |
| **Query mix** (35 / 32.5 / 32.5%) | | | | **≈ 9.4–11.7 KB / 1.9–2.3 KB** | | **≈ 108 B** |

> **Sanity check (V-O1).** 14.4 B per point is about 2.4 B per value for a gauge and about 1–1.5 B
> per bucket for a histogram, in line with compressed FiloDB vectors. Vortex encodings may do better;
> V-S2 and V-S5 measure it.

| | Retention phase 1 (35 days) | Retention phase 2 (2 years, rough) |
|---|---|---|
| 1m daily data files, 35 days | 35 × 0.83 TB ≈ 29 TB | 29 TB |
| 1m daily series files | 80M × (150–500 B labels + ~20 B other columns) ≈ 14–42 GB per day, 2–5%: ≈ 0.5–1.5 TB | 0.5–1.5 TB |
| 15m monthly data files, 2 years | — | 730 × 55 GB ≈ 40 TB |
| 15m monthly series files | — | 400M+ × 170–520 B ≈ 70–210 GB per month × 24 ≈ 1.7–5 TB |
| **Total** | **≈ 30 TB, ~$0.7k/month** | **≈ 71–76 TB, ~$1.7k/month** |
| Iteration 1 (no histograms, §11) | ≈ 7–10 TB: histograms are 65–76% of the bytes | — |
| Objects | ~770 file pairs/day × 35 days ≈ 54k objects | + ~1,600–1,750 monthly pairs × 24 months ≈ 0.13–0.14M objects |
| Per-pod share vs 250 GiB segment cache (§16) | ≈ 0.95 TB | ≈ 2.3 TB |

**Findings**
- **The segment cache holds a working set, not the partition,** in both phases, so hit rates
  depend on how much dashboards overlap and need measuring.
- **Histograms dominate storage.** Iteration 1, without histograms, stores only about a quarter to a
  third of the bytes the store will hold once histograms land (§11); sizing must use the full mix.
- **Churn makes labels visible.** At ~80M distinct series a day and 150–500 B each, series files are
  2–5% of a day, not under 1%; monthly files store each series' labels once, but 400M+ series a month
  keeps them at 4–11% of the 15m monthly tier.

### 23.3 Retention phase 1: 30-day query (2,000 series, 32 leaves)

```
GETs per leaf        = 30 days × 2 (series slice + data)          = 60    (+2 per day whose slice straddles a cut)
cold GETs per query  = 32 leaves × 60                             ≈ 1,920
bytes per query      = 2,000 × 30 × 9.4–11.7 KB                   ≈ 0.56–0.70 GB   (+ 9–30 MB of labels)
bytes per data GET   = 62.5 series × 9.4–11.7 KB                  ≈ 0.6–0.7 MB
points per leaf      = 62.5 × 30 × 720                            ≈ 1.35M
decoded per leaf     = 1.35M × 108 B                              ≈ 145 MB   (within G8)
  histograms only    = 1.35M × 260 B                              ≈ 355 MB   (within G8)
```

**At 10 QPS, cold**

```
cell-wide GET rate   = 10 × 1,920              ≈ 19,200 GET/s, 600 per pod (≈ 15% of the ~4,000 budget, §20)
S3 GET cost at peak  ≈ $28 per hour
bytes                = 10 × 0.56–0.70 GB       ≈ 5.6–7 GB/s cell-wide, ≈ 175–220 MB/s per pod (1.4–1.8 Gbit/s)
in-flight GETs/pod   = 10 × 60                 = 600 → capped at 256 (§14.5)
native decode memory = 10 × 145 MB             ≈ 1.5 GB per pod (≈ 3.6 GB if all histograms), within 12 GiB
```

**Latency.** Per leaf, 30 series-slice GETs (one round, 100–150 ms), then 30 data GETs of about 0.65 MB
(one round, 150–200 ms), plus tens of milliseconds of planning, CPU and merge: ≈ 0.3–0.45 s per leaf.
The query, as the slowest of 32 leaves: **≈ 0.35–0.55 s p50, 1–1.5 s p99** at low load; **≈ 0.6–1.2 s
p50** at a fully cold 10 QPS peak; **≈ 0.1–0.15 s** warm. Histogram decode adds CPU per leaf (V-S4).

**How many series fit G8 (512 MiB per leaf) over 30 days**

| Query | Decoded per series (whole query) | Max series per query |
|---|---|---|
| Counters | 30 × 720 × 16 B ≈ 0.35 MB | ≈ 50k |
| Gauges | × 48 B ≈ 1.0 MB | ≈ 16k |
| Query mix | × 108 B ≈ 2.3 MB | ≈ 7k |
| Histograms | × 260 B ≈ 5.6 MB | ≈ 3k |

**Sensitivity: 20,000 series.** GETs unchanged; about 5.6–7 GB per query. Counter queries fit;
gauge, mixed and histogram queries exceed G8 (≈ 1.5 GB decoded per leaf for the mix, ≈ 3.6 GB for
histograms) and are rejected before sample IO. That is the expected outcome for high-cardinality
raw histograms; such queries go to lower-cardinality pre-agg data.

**Finding: decode memory, not GETs or bandwidth, sets the limits.** GETs use about 15% of the pod
budget and reads about 15–20% of the pod network, while decoded histograms (about 260 B per point,
16× a counter) decide which queries fit G8. Range-aware fan-out (V-O7) with 4 leaves cuts GETs to about
240, not bytes or decoded memory; the segment cache cuts GETs and bytes.

### 23.4 Retention phase 2: 90-day and 1-year queries (2,000 series, 32 leaves, rough)

Monthly files are 15m; days 7–35 stay at 1m, the minimum resolution for that range.

| | 90 days ending now | 1 year ending now |
|---|---|---|
| Files read | 28 daily 1m + 2–3 monthly 15m | 28 daily 1m + 11–12 monthly 15m |
| GETs per leaf | 28 × 2 + ~3 × 2 ≈ 62 | 28 × 2 + ~12 × 2 ≈ 80 |
| Cold GETs per query | ≈ 2,000 | ≈ 2,560 |
| Bytes per query | 1m: 2,000 × 28 × 9.4–11.7 KB ≈ 0.53–0.66 GB; 15m (whole months): 2,000 × 60–90 × 0.63–0.77 KB ≈ 0.08–0.14 GB; **≈ 0.6–0.8 GB** | 1m ≈ 0.53–0.66 GB; 15m: 2,000 × 330–360 × 0.63–0.77 KB ≈ 0.42–0.55 GB; **≈ 0.95–1.2 GB** |
| Bytes per data GET | ≈ 0.65 MB (daily), ≈ 1.2–1.4 MB (monthly) | same |
| Points per leaf | 1.26M (1m) + 0.18–0.27M (15m) ≈ 1.45–1.55M | 1.26M + 0.99–1.08M ≈ 2.25–2.35M |
| Decoded per leaf, query mix (108 B) | ≈ 155–165 MB | ≈ 245–255 MB |
| Decoded per leaf, histograms (260 B) | ≈ 375–400 MB | ≈ 585–610 MB: **over G8** |
| Within G0 and G8 | Yes, histograms included | Mix yes; histograms fit up to ≈ 1,800 series |
| 10 QPS cold: GET rate | ≈ 20,000 GET/s, 625 per pod (~16%), ~$29/h | ≈ 25,600 GET/s, 800 per pod (~20%), ~$37/h |
| 10 QPS cold: bytes | ≈ 6–8 GB/s cell-wide, 190–250 MB/s per pod | ≈ 9.5–12 GB/s cell-wide, 300–375 MB/s per pod (2.4–3 Gbit/s) |
| 10 QPS cold: decode memory per pod | ≈ 1.6–1.7 GB | ≈ 2.5 GB, within 12 GiB |
| Cold latency, low load | ≈ 0.4–0.7 s p50 | ≈ 0.4–0.7 s p50 |

A **2-year** query ending now (Option 3, §12.7) reads about 3,400 GETs and decodes about 360 MB per
leaf for the query mix; histograms decode about 870 MB and fit up to about 1,200 series.

**Findings**
- **Monthly files keep GETs nearly flat with range:** a year costs about 30% more GETs than 90 days.
  Bytes and decoded memory, not GETs, grow with range.
- **The 1m files for days 7–35 set the floor.** They are about 85% of a 90-day query's bytes and more
  than half of a 1-year query's points. 1m is the minimum resolution for that range, so this floor
  stays; 15m monthly files already cut everything beyond it 3× against 5m.
- **Per-query limits bound long ranges, as intended.** At 2,000 series the query mix fits every range
  up to 2 years. High-cardinality histogram queries hit G8 beyond about 90 days (1 year: up to about
  1,800 series; 2 years: about 1,200), which is acceptable: long-range users query lower-cardinality
  pre-agg data.
- **Churn multiplies distinct series per monthly file.** With ~400M+ distinct series a month against
  ~80M a day, a query matching 2,000 series per day matches about 10k distinct series in each monthly
  file, each with a fifth of a month of data. Bytes and points are unchanged, but rows, part keys
  handed to the JVM and series-count limits (G2, G5) scale with distinct series over the range (V-O30).
- **Per-pod network is far from its limit:** under 0.4 GB/s at a cold 1-year peak, against 1.25 GB/s.

### 23.5 Takeaways

1. **Retention phase 1 is small:** about 30 TB and $0.7k per month per cell, with 35 days of history
   beyond raw data. Phase 2 adds two years of 15m history for about 71–76 TB in total (~$1.7k/month).
2. **Histograms are two-thirds to three-quarters of the bytes** and about 16× a counter's decoded
   memory per point. Iteration 1, which skips them, sizes only a quarter to a third of the store.
3. **GETs and bandwidth are not the bottleneck** in either phase (about 1,900 GETs and 0.6–0.7 GB for a
   30-day query; 2,000–2,600 GETs and 0.6–1.2 GB for 90 days to 1 year); **decode memory is**, through
   G8 per leaf and native memory per pod (12 GiB).
4. **The 2,000-series reference queries fit the per-query limits** in the query mix at every range.
   High-cardinality histogram queries over long ranges hit G8, as intended; long ranges are served
   from lower-cardinality pre-agg data.
5. **Cold latency is about 0.35–0.7 s p50 at low load** across these queries, and about 0.6–1.2 s at a
   fully cold 10 QPS peak.
6. **The segment cache holds a working set,** about 0.95 TB per pod in phase 1 and 2.3 TB in phase 2
   against 250 GiB; hit rates need measuring.
7. **Churn** (~80M distinct series a day, 400M+ a month) doubles rows, labels and series tails against
   the 40M active series, and multiplies distinct series per query over monthly files (V-O30). At 15m,
   monthly series files are 4–11% of the monthly tier.
8. **Beyond 35 days users get 15m, not today's 5m** (§19, V-O26).

---

## Appendix: Reference Facts

**Vortex** (`github.com/vortex-data/vortex`, `develop`, checked 2026-12-26)
- File format stable from 0.36.0; later versions read files from 0.36.0 onward. APIs may change.
- Encodings (`encodings/`): `alp`, `fastlanes` (`bitpacking`, `delta`, `for_`, `rle`), `fsst`, `pco`,
  `sequence`, `sparse`, `zigzag`, `zstd`, `datetime-parts`, `elias-fano` and others.
- Arrays (`vortex-array/src/arrays`): `runend`, `dict`, `constant`, `map`, `list`, `fixed_size_list`,
  `piecewise_sequence`, `struct_`, `varbinview`, `extension` and others.
- Layouts (`vortex-layout/src/layouts`): `chunked`, `columnar`, `dict`, `flat`, `zoned`, `indexed`,
  `row_idx`, `struct_` and others.
- Integrations listed: Arrow, DataFusion, DuckDB, Spark 4.0, Polars, Pandas, ClickHouse; Iceberg "coming
  soon". Bindings: Rust, Python, `lang/java`, `lang/cpp`, `vortex-ffi`.
- No delta-delta or XOR (Gorilla) encoding exists today.

**Prometheus.rs and Vortex** (checked 2026-12-31)
- [bwplotka/prombenchy#28](https://github.com/bwplotka/prombenchy/pull/28), merged 2026-12-17:
  `storage-microbench`, a Rust microbenchmark of 13 Vortex 0.97.0 schemas and layouts (wide, hybrid
  with a `Map`, two-table, chunked per series, normalized OTAP, shredded Variant) for prometheus.rs
  issue #18, with `default` (BtrBlocks) and `compact` (Pco + Zstd) presets; benchmarks Write,
  ScanToPromql and UnifyMergeL0. Compares Vortex layouts with each other, not with Parquet.
- [prometheus-community/prometheus.rs#32](https://github.com/prometheus-community/prometheus.rs/pull/32),
  merged 2026-12-20: the `prometheus-schema` crate, an Arrow data model defining the
  `chunk_hot_variant_v1` layout selected from prombenchy#28, with XXH3-64 series IDs, STALE_NAN helpers
  and `FileMeta` pruning descriptors (with `schema_version`). `.vortex` files are written by the
  follow-up prometheus.rs#33 (`prometheus-vortex`).

**Parquet Variant** (`apache/parquet-format`, `VariantEncoding.md`, `VariantShredding.md`, `LogicalTypes.md`)
- Logical type `VARIANT(1)` annotates a group of `metadata` (required binary) and `value` (binary,
  optional when shredded), plus optional `typed_value`.
- Metadata: header (version 1, `sorted_strings`, offset size), dictionary size, offsets, UTF-8 key bytes.
- Objects: field IDs sorted by key bytes; no duplicate keys; short strings up to 63 bytes.
- Shredding: `value` null and `typed_value` null means missing; a shredded key never appears in the
  residual `value`; skipping on `typed_value` statistics is valid when the matching `value` is all null;
  shredded schemas may differ per file.

**Variant implementations** (checked 2026-12-26)
- Vortex `encodings/parquet-variant`: `ParquetVariantArray` (slots `validity`, `metadata`, `value`,
  `typed_value`), a `shred` module (`InferredShredding`, `ShreddingSpec`), Arrow canonical extension
  import and export.
- arrow-rs crates `parquet-variant`, `parquet-variant-compute` (`shred_variant`, `unshred_variant`,
  `variant_get`, `cast_to_variant`), `parquet-variant-json`.
- Iceberg: Variant requires format v3.

**FiloDB: downsampled shard, store and interfaces**
- `core/.../downsample/DownsampledTimeSeriesShard.scala`: Lucene index, bootstrap and refresh,
  `lookupPartitions`, `scanPartitions`, limits, resolution choice, `makePagedPartition`.
- `core/.../downsample/DownsampledTimeSeriesStore.scala`; `core/.../downsample/ChunkDownsampler.scala`.
- `core/.../store/ChunkSource.scala:60` (`RawChunkSet(infoBytes, vectors: Array[ByteBuffer])`), `:65`
  (`RawPartData`); `PagedReadablePartition.scala`.
- `core/.../memstore/TimeSeriesShard.scala` (`PartLookupResult`); `coordinator/.../ProtoConverters.scala`.

**FiloDB: vectors**
- Direct buffer support: `core/.../filodb.memory/format/UnsafeUtils.scala:42-47` (`BOLfromBuffer`).
- Uncompressed vectors: `DoubleVectorDataReader64` (`vectors/DoubleVector.scala:258`),
  `LongVectorDataReader64` (`vectors/LongBinaryVector.scala:218`); const timestamps:
  `DeltaDeltaConstDataReader` (`vectors/DeltaDeltaVector.scala`).
- Wire format subtypes, including histograms: `format/WireFormat.scala:25-38`.

**FiloDB: hashing and sharding** (background for §4)
- `coordinator/.../ShardMapper.scala` (`queryShards`, `ingestionShard`).
- `core/.../binaryrecord2/RecordBuilder.scala` (`shardKeyHash`, `partitionKeyHash`, target schema).
- `gateway/.../conversion/InputRecord.scala`, `gateway/.../conversion/InfluxRecord.scala`.
- `core/.../filodb.memory/BinaryRegion.scala` (`hasher64`, XXH64).
- `coordinator/.../queryplanner/SingleClusterPlanner.scala` (target-schema single shard).

**FiloDB: schemas and Spark**
- `core/src/main/resources/filodb-defaults.conf:226-462`: data schemas, downsamplers, downsample schemas.
- `spark-jobs/.../downsampler/chunk/DownsamplerMain.scala`, `BatchDownsampler.scala`.
- `cassandra/.../CassandraColumnStore.scala` (`scanPartKeysByIngestionTimeNoAsync`, raw chunk reads).

**FiloDB: existing Rust/JNI**
- `TantivyNativeMethods` (`core/.../memstore/PartKeyTantivyIndex.scala:607`); `jni_exec`
  (`core/src/rust/filodb_core/src/exec.rs`); SIMD over off-heap pointers
  (`core/src/rust/filodb_core/src/simd_vectors.rs`); `RustPlugin` build.
