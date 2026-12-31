# PoC 1: Vortex File Pair and Slice Read, on Real Data

- Status: Draft
- Date: 2026-12-30
- Parent: [objectstore-downsample-vortex.md](objectstore-downsample-vortex.md) ("the proposal")
- Covers spikes: **V-S2** (fully), **V-S3** (fully), and measures **V-O1** (bytes per sample),
  **V-O6** (`ts` encoding), **V-O11** (vShard skew) and **V-O22** (sort order) along the way
- Effort: 1–2 engineers, about 7 weeks if production data arrives by week 3 (§8), with a go/no-go checkpoint at the end of week 2

---

## 1. Summary

Build the core of the proposal's storage format in Rust, as production crates rather than throwaway
code. Write one real production day (two or three workspaces) into row-aligned series and data file
pairs with **vShard-group row blocks** and **block-major segment order**. Then read leaf slices back
from S3 through FiloDB's own segment source, and measure what the whole design depends on:

1. **Can Vortex be made to write block-major files, and read a slice in one GET per file, without a
   fork?** (V-S2, risk V-R1)
2. **Do the footers, tail packs and block directories fit on every pod?** (V-S3, risk V-R6)
3. **How many bytes per sample do Vortex's built-in encodings give on real FiloDB data, compared with
   Cassandra DS today?** (V-O1; §23 assumes about 2.4 B per value)
4. **Is the cold latency of one leaf's slice close to the §23.3 projection?**

Everything the PoC builds below the JNI line is the production code path: `SeriesHashing` v1, sort
order, row-block planner, pair writer, block directory, slice locator, range coalescer and segment
source. What is left for later is wiring: the Spark stages, the JNI bridges, the Scala shard and the
planner.

---

## 2. Why this PoC first

### 2.1 Ranking the risks

| Risk / spike | What depends on it | Uncertainty | Fallback if it goes wrong | Rank |
|---|---|---|---|---|
| **V-S2 block-major order, vShard-group blocks, lazy footers** (V-R1) | V-D7, V-D29, REQ-6, every GET count in §23, the segment cache's block keys (§16) | **High**: depends on how far a third-party library can be extended | Accept *columns × GETs* per slice, or fork Vortex. Both change the capacity model. | **1** |
| **V-S3 footer and metadata size** (V-R6) | V-D7, V-D29, whether every pod can hold every tail; bootstrap time | **High**: §10.1's numbers are estimates that have already been revised once by 4–16× | Larger blocks (more over-read) or lazy series tails (more GETs) | **1** (same harness as V-S2) |
| **V-O1 bytes per sample** | Storage cost, and **bandwidth, which §23 finds is the cold-peak bottleneck** | Medium-high: never measured on FiloDB data | None needed, but sizing changes | **1** (falls out of the same writes) |
| V-S5 label storage (V-D23) | Series-file layout, residual-filter latency | Medium | Already designed: map plus promoted columns, chosen per day | 2: reuses this PoC's series writer |
| V-S4 JNI handoff (V-D9) | JVM-side CPU and memory | Low-medium: `RawChunkSet` over direct buffers and the Tantivy JNI plumbing already exist | Arrow readers in Scala, or Rust range functions | 3 |
| Histograms (V-R10) | Phase 1 exit | Medium, but it is design work on top of a working format | Built-in canonical layout (V-O8) | Parallel track once the format exists |
| Spark job, planner, shard, commit, retention | Functionality | Low: FiloDB-internal work with known patterns | — | Engineering, not a spike |

V-S2 and V-S3 are the only items where the design rests on facts that nobody has checked, and where a
bad answer changes the architecture rather than a tuning value. One harness answers both, and the same
writes also give real bytes per sample. Everything else either has a fallback already, uses mechanisms
FiloDB already has, or needs the format to exist first.

### 2.2 Why this is a stepping stone

- The crates built here are the ones the proposal lists in §13.1 (`filodb_ds_format`,
  `filodb_ds_writer`, `filodb_ds_reader`). The PoC keeps them behind a CLI instead of JNI.
- The measurements replace the estimates in §10.1 and §23 and set the defaults in §20
  (`sample-block-samples`, `block-align-bits`, `target-file-bytes`, cache sizes).
- The harness (extract → write → read → measure) is reused unchanged by V-S5, the histogram work
  (F7) and V-S4's Rust side.
- A clear negative result is valuable too: if block-major order needs a fork, the team learns it in
  week 2, before the writer, reader and shard are built on top of it.

---

## 3. Hypotheses and exit criteria

Thresholds marked *proposed* are agreed before week 3.

| # | Hypothesis | Measured as | Pass |
|---|---|---|---|
| **H1** | A custom `LayoutStrategy` and segment sink can write **block-major** series and data files with **vShard-group-aligned row blocks**, using Vortex's public extension points on a pinned release | Files written; segment map inspected; no Vortex fork | Yes. A small upstreamable patch is a **conditional pass** (§8). |
| **H2** | Stock Vortex readers still read the files | Two Rust readers with no FiloDB code: DataFusion (`vortex-datafusion`) joining both files on `row`, and a plain `vortex-file` scan exported to arrow-rs `RecordBatch`es; values equal the input | Bit-identical values |
| **H3** | Given a cached block directory, a block-aligned slice of the data file is **one byte range**, including `List` offsets and struct validity | Count of ranges issued by the reader per slice, for N ∈ {32, 64, 128, 256} | 1 range per file per (ws, metric, ns) run for N ≤ 128; ≤ 1 partial block per edge above it |
| **H4** | The reader can decode a slice from **footer bytes and segment bytes it fetched itself**, so a cold data footer's GET runs in parallel with the data GET, and without parsing the whole layout tree | Custom segment source; parse time of a data footer; trace of GET start times | Both GETs start together; *proposed*: footer parse p99 ≤ 5 ms for a 1 GiB file |
| **H5** | Resident metadata (series tails + block directories) fits the per-pod budget | Bytes per day for the extracted workspaces, extrapolated to the cell by samples | ≤ 8 GB on disk for 35 days, i.e. **≤ ~230 MB per day** (§10.1 gate) |
| **H6** | Built-in encodings match or beat today's compressed FiloDB vectors | Bytes per value, per schema and column, against the same series' bytes in Cassandra DS | *Proposed*: ≤ 1.0× Cassandra DS per value for gauges and counters; report per column |
| **H7** | Cold single-leaf read of a §23.3-shaped slice matches the projection | One leaf, ~62 series, 30 day-files, S3 Standard in-region, cold | *Proposed*: p50 ≤ 0.45 s, p99 ≤ 1.5 s |
| **H8** | Writer and decoder are fast enough not to dominate | Series/s and MB/s per core (write); values/s per core (decode of requested columns into flat `i64`/`f64`) | *Proposed*: the extrapolated day fits in 2 h on the planned Spark cluster; decode ≥ 200M values/s per core |

**Outcome.** H1, H3, H4 and H5 decide V-D7 and V-D29 (go, go with changes, or no-go). H6–H8 replace
§23's inputs. H2 confirms REQ-1 and §17.

---

## 4. Scope

### 4.1 In scope

| Area | What is built | Production code? |
|---|---|---|
| `filodb_ds_format` | `SeriesHashing` v1 with checked-in test vectors (target schema, `le` exclusion, empty values, non-ASCII); sort key and canonical label bytes; row-block planner (Rule 1, §10); file-cut planner (size cuts at metric → (metric, ns) → vShard boundaries, §12.2); `FilePair` / `FileTail` / block-directory protobufs (a subset of §7.3) | **Yes** |
| `filodb_ds_writer` | Pair writer: row-aligned series and data files, `row` columns and pair ID, block-major `LayoutStrategy`, local spooling, allowed-encoding set, alignment assertions (Rule 3, §12.4), logical digests (§12.6.3) | **Yes** |
| `filodb_ds_reader` (core) | Tail-pack loader; slice locator via the sparse sort-key index and run ends of `metric`, `ns`, `vShard` (§14.4 steps 1–5); `RangePlanner` coalescer (§14.5); a segment source over `object_store` (S3 and local FS); decode of requested columns to flat buffers | **Yes**, minus the cache and guardrails |
| Labels in the series file | One fixed layout (see §4.3), with the number of promoted keys as a parameter so footer size can be swept | Partly: V-S5 decides the final layout |
| Extractor | Spark job that dumps a day of 1m data from the Cassandra DS keyspace to Parquet (§5) | No: replaced by stages 1–4 of the real job |
| Synthetic generator | Rust; writes the extractor's Parquet schema with realistic structure (§5.3) | Harness; becomes the writer's and reader's test-data source |
| `ds_poc` CLI and bench | `write`, `inspect`, `read-slice`, `bench` subcommands; a measurement report generator | Harness, reused by later spikes |
| Interop check | DataFusion and a plain `vortex-file` scan (both Rust) read the files | Becomes a CI test |

### 4.2 Out of scope (and where each goes)

| Not built | Why not now | Where |
|---|---|---|
| JNI bridges, Scala shard, store factory | Known mechanisms, low uncertainty | PoC 2 / F3–F4 |
| Spark stages 1–5, `BatchDownsampler` integration, commit protocol, `CURRENT` swap | Engineering, not a risk | F2 |
| Planner: vShard leaves, target-schema routing, shadow | Independent of the format | F5 |
| Segment cache, footer disk cache, guardrails G0–G8 | Built on the reader core; can be measured later | F3 |
| Variant vs map decision | Has its own spike and a fallback | V-S5, reusing this harness |
| Histograms | Needs the format first | F7, optional stretch in §7.6 |
| Manifests beyond what the reader needs, retention, compliance, reruns | Not risky for the format | F2 |

### 4.3 Label layout for the PoC

V-S5 owns the label question, so this PoC picks whichever layout is quicker to stand up and keeps it
fixed across runs:

- **Default:** promoted `l_<label>` Utf8 columns plus `l__other: Map<Utf8, Utf8>` (the proposal's
  fallback layout). It is simple, and its footer cost per promoted key is close to a shredded
  Variant's (one column of segments per key per block).
- **If Vortex's `ParquetVariant` writer works out of the box** on the pinned release, use it instead,
  so V-S5 starts with both writers already in place.
- **Sweep** `max-promoted-labels ∈ {16, 64, 256}` to measure how series-tail bytes grow with promoted
  keys, the main unknown in H5's 2–7 GB range.

Part-key reconstruction is checked for every row: the rebuilt canonical label bytes must equal the
extractor's input.

---

## 5. Input data

### 5.1 What to extract

- **One UTC day** of **1m** data from the Cassandra DS keyspace of one production cell. It is already
  downsampled, so the PoC needs neither raw reads nor `BatchDownsampler`. The format question doesn't
  depend on where the samples came from.
- **Workspaces, chosen to cover the extremes:**
  1. the largest workspace by samples;
  2. a workspace with many label names (thousands per namespace);
  3. a typical workspace.
  Together these should be 15–30% of the cell's day. §6.4 explains the extrapolation to a full day.
- **Six more consecutive days** of workspace 3 only, for H7's multi-day read and for cross-day
  alignment checks. If extraction is cheap, extend to 30 days; otherwise H7 reads the same 7 days
  under distinct paths (GET cost and latency don't depend on content).
- **Histogram series** are skipped and counted per schema, as the iteration 1 writer would do (§11).

### 5.2 Extractor

A small Spark job in `spark-jobs`, built on the existing DS read path (the same `ReadablePartition`
iteration `BatchExporter` uses):

- Read the DS part keys and chunks for the selected workspaces and day. Keep only samples in
  `[D, D+1)`.
- Decode with the existing vector readers, and write **Parquet** with one row per series:
  `ws, ns, metric, labels: map<string,string>, schema: string, partKey: binary,
  ts: list<int64>, <value cols>: list<double>`, and the source chunk bytes per series (for H6's
  baseline).
- Partition the output by workspace and sort by `(ws, metric, ns)`. vShard and the rest of the sort
  key are computed by the Rust writer, so `SeriesHashing` has one implementation from the start.
- Record a manifest of what was read: series and sample counts per (ws, ns, schema), and Cassandra DS
  bytes per series. These are the correctness and size baselines.

**Data handling.** Production labels leave the cluster only into a staging bucket in the same region
with the same access controls as the DS keyspace, and are deleted at the end of the PoC. The approval
is requested on day 1 (§8.2); §8.3 has the access routes.

### 5.3 Synthetic data (before production data arrives)

A Rust generator in `ds_poc` writes **the extractor's Parquet schema** (§5.2), so the writer, the
sweep and the reader run unchanged on either input. It models what drives footer and tail sizes
(blocks, columns, labels per file) and what exercises the layout rules, not real values:

- **Run sizes:** a heavy-tailed number of series per (ws, metric, ns): many runs of a few series, a few
  metrics of 10⁵ series or more, so small-run merging, vShard-group blocks and file cuts are all hit.
- **Labels:** realistic label counts per series and value lengths; one workspace with thousands of
  label names per namespace; a high-cardinality label such as `instance`.
- **Values per schema:** regular 60 s timestamps with occasional gaps and extra points; monotone
  counters with resets; decimal gauges with two digits; small, mostly constant counts.
- **Calibration:** distribution parameters are config. Once spot checks (§8.3) give aggregate counts
  per (ws, metric, ns) and label-name counts, the generator is refitted and the synthetic H5 estimate
  rerun.

Synthetic values are not used for bytes-per-value results (H6); §8.1 lists what synthetic data can
and can't decide.

---

## 6. What gets built

### 6.1 Code layout

```
core/src/rust/
├── Cargo.toml                 workspace: add the four crates below
├── filodb_core/               unchanged; not linked to the new crates yet
├── filodb_ds_format/          production
├── filodb_ds_writer/          production
├── filodb_ds_reader/          production core
└── ds_poc/                    CLI + bench (binary crate)
```

The new crates stay out of the `filodb_core` cdylib until PoC 2, so `RustPlugin` builds and the
shipped native library don't change. Vortex is pinned to one release (≥ 0.36.0) and recorded in every
file's metadata (V-D11).

### 6.2 Writer

```
Parquet partition (one ws, sorted by ws, metric, ns)
  → compute coloc_hash, vShard, series_hash        (filodb_ds_format)
  → sort within each (ws, metric, ns) by (vShard, canonicalLabels)
  → file-cut planner (target-file-bytes)            (§12.2)
  → for each file set:
       row-block planner: series blocks by rows; data blocks at vShard-group boundaries (Rule 1)
       pair writer: append series → both files in parallel, block-major spooling (Rule 2)
       close: assert row counts and pair ID (Rule 3), footers, block directory, digests
  → per-file stats + tails → a PoC day manifest and tail pack
```

**Two layouts from the same writer**, so every comparison is measured rather than argued:
- **A, block-major** (the proposal): all columns of block *k*, then block *k*+1, then the footer.
- **B, stock column-major**: Vortex's default strategy with the same row blocks.

Layout B is also the fallback if H1 fails, so its GET counts are needed either way.

**Parameter sweep** (writer is deterministic, so each point is a rerun of the CLI):

| Parameter | Values |
|---|---|
| `block-align-bits` | 6, **7**, 8 |
| `sample-block-samples.min` | 16k, **32k**, 64k |
| `target-file-bytes` | 256 MiB, **1 GiB** |
| promoted labels | 16, 64, 256 |
| Sort order (V-O22) | **C** `(ws, metric, ns, vShard)`, B `(ws, metric, vShard, ns)` |
| Layout | **A**, B |

Not every combination is needed: run the defaults (bold) fully, then vary one parameter at a time.

### 6.3 Reader

```
read-slice --ws acme --metric http_requests_total [--ns checkout] [--label k=v]
           --days D..D+6 --n 32 --leaf 5 --columns ts,last [--cold]
  1. load PoC manifest + tail pack (local)                          no GET
  2. files by key range; zones by sparse key index; run ends → [rowFrom, rowTo)   no GET
  3. series slice: fetch label columns for the rows, filter Equals/In on promoted labels
  4. data slice: block directory → byte range(s); data footer from local cache, or fetched in parallel
  5. decode requested columns → flat i64 / f64 buffers per series; align days on canonical labels
  6. report: ranges, GETs, bytes, per-phase timings, decode rate
```

- **Segment source.** A custom implementation that serves Vortex segments from byte ranges the
  reader fetched itself through `object_store`. This is the interface the segment cache plugs into
  later (§16), so it is built as production code.
- **Request trace.** Every GET is logged with offset, length, start and end time, so H3 and H4 are
  checked from traces, not inferred.
- **Coverage check.** For random N ≤ 2^B, the union of all leaves' slices returns every series and
  every sample exactly once (the proposal's slicing test, §22).

### 6.4 Extrapolating to a full cell day

Footer and block-directory bytes grow with blocks, and blocks with samples (§10.1). For each extracted
workspace the report gives bytes per block and blocks per million samples. The full-day estimate is
those rates times the cell's samples per day from the Cassandra DS sizes, reported as a range across
the three workspaces. If the range straddles the H5 budget, write a full cell day before deciding (a
stretch run, about 0.83 TB in, on a few large pods; the writer parallelizes by file set).

---

## 7. Measurements

### 7.1 Format (H1, H2)

- Segment map dump per file: segment order, sizes, which block and column each belongs to.
- Stock-reader round trip: DataFusion `SELECT` over both files joined on `row`, and a plain `vortex-file` scan of each file into arrow-rs batches, both in Rust and using only stock Vortex code (no FiloDB layout strategy or segment source).
- Bit-identical values and canonical labels against the Parquet input, for every row.

### 7.2 Metadata (H4, H5)

| Measured | Per |
|---|---|
| Series-file tail bytes (footer, zone maps, sparse key index) | File, day; vs promoted-label count |
| Block-directory bytes | File, day |
| Data-file footer bytes and parse time | File; vs blocks and schemas in the file |
| Blocks per million samples; segments per block; bytes per segment | Layout, sweep point |
| Projected resident metadata for 35 days | Cell |

### 7.3 Storage (H6)

Bytes per value per schema and column, for Vortex (per sweep point) and for Cassandra DS on the same
series. Encodings the compressor chose per column (from the footer). For `ts`, whether
`sequence` / `piecewise_sequence` is chosen and serialized (V-O6).

### 7.4 Read path (H3, H7, H8)

Query shapes, taken from the extracted workspaces' most frequent dashboard queries where possible:

| Shape | Example |
|---|---|
| One metric, one namespace | `rate(http_requests_total{_ws_,_ns_="checkout"})` |
| One metric, all namespaces (V-O22) | `sum by (_ns_)(rate(http_requests_total{_ws_}))` |
| Promoted-label Equals | `…{job="api"}` |
| Large metric split across files | the workspace's largest metric |
| Small metric in a merged block | a metric with < 100 series |

For each, at N ∈ {32, 64, 128, 256}, 1 and 7 days (30 days for H7), cold and warm (local page cache):
GETs per file, bytes fetched vs bytes needed (over-read), per-phase latency (locate, series fetch,
data fetch, decode), decode values/s per core. Cold runs on S3 Standard from a pod in the same region,
repeated enough times for a p99.

### 7.5 Free by-products

- **vShard skew (V-O11):** a histogram of series per vShard per (ws, metric, ns) run on real data.
- **Sort order (V-O22):** GETs and over-read for the cross-namespace shape under sort orders B and C.
- **File cuts:** how many runs straddle a cut at each `target-file-bytes`, and what it costs per leaf.
- **Writer:** series/s and MB/s per core, peak memory per open file pair, local spool size (input to
  executor sizing, §13.2).

### 7.6 Stretch: histograms on built-in encodings

If time is left, add one `prom-histogram` workspace to the extract and write its bucket counts as a
flattened `List<FixedSizeList<f64>>` with built-in encodings only (the V-O8 canonical layout). Report
bytes per bucket value against FiloDB's 2D-delta vectors. That is a cheap first data point for F7.

---

## 8. Plan

Production data takes time to arrive: approvals, bastion access and Cassandra credentials, then the
extract itself. The plan therefore puts every piece of work that doesn't need production data first,
including the riskiest question (H1), and treats the arrival of real data as an event (**R**, the day
the extract lands in the staging bucket) rather than a fixed week. Nobody waits for R: until it
arrives, the team works on synthetic data in the same Parquet schema the extractor writes (§5.3),
so switching to real data changes only the input path.

### 8.1 What needs real data

| Hypothesis / question | On synthetic data (§5.3) | Needs real data for |
|---|---|---|
| H1 block-major writes, H2 stock readers | **Decided.** A property of the writer and of Vortex, not of the values | — |
| H3 one byte range per slice | **Decided.** A property of the layout | Confirmation on real run sizes |
| H4 lazy data footers | **Decided** for the mechanism; parse time measured | Parse time on real footers |
| H5 resident metadata | First estimate: footer and tail bytes depend on structure (blocks, columns, labels), which the generator models | **The gate decision** |
| H6 bytes per value | Not meaningful: synthetic values compress differently | **All of it** |
| H7 cold slice latency | Preliminary: files sized like real slices, S3 in a dev account | Final numbers from the production region |
| H8 writer and decode speed | Preliminary: decode speed varies with the encodings chosen | Final numbers |
| V-O11 vShard skew, V-O22 sort order, file-cut costs | — | **All of it** |

### 8.2 Phase 1: before production data (weeks 1–3)

**Day 1: start the requests** that gate R, so they run in parallel with the work:
data-handling approval for the extract and the staging bucket; bastion SSH access and Cassandra
credentials for the spot checks (§8.3); a staging bucket in the production region; an S3 bucket in a
dev account for preliminary latency runs.

| Week | Track A: format and writer | Track B: data path and reader |
|---|---|---|
| 1 | Read `vortex-layout` (strategies, segment writer and sink, `chunked`, `zoned`) and `vortex-file` (footer, segment source). Pin a release. Toy writer: 1M synthetic rows, `List` columns, custom row blocks, block-major order. | `filodb_ds_format`, part 1: `SeriesHashing` v1 with test vectors (target schema, `le` exclusion, empty values, non-ASCII), sort key and canonical label bytes. Synthetic generator skeleton writing the extractor's Parquet schema (§5.3). |
| 2 | **Checkpoint: H1 and H2** (§8.5). Custom segment source decodes a row range from footer and segment bytes supplied by the caller (H4, first look). | Generator realism: run-size distribution, label shapes, value shapes per schema. Extractor job built and tested end to end on the local dev stack (§8.3). |
| 3 | `filodb_ds_writer`: pair writer, layouts A and B, row-block and alignment rules, digests. First full synthetic day. `ds_poc inspect`: segment maps, footer, tail and block-directory sizes. | `filodb_ds_format`, part 2: row-block and file-cut planners, protobufs. Reader object-store path: `object_store` segment source, `RangePlanner` coalescer, GET tracing, on local FS or MinIO. |

**End of week 3, synthetic checkpoint.** H1–H4 decided; a first, structural H5 estimate; the sweep
harness and extractor ready to run. This is written up as an interim report (§9), so V-D7 and V-D29
can be discussed before real numbers arrive.

### 8.3 Getting production data

Two routes, for different purposes:

| Route | For | Volume | Notes |
|---|---|---|---|
| **cqlsh through the ISG bastion SSH tunnel** (platform-documented) | Spot checks: part keys, label shapes, chunk counts and sizes; aggregate counts per (ws, metric, ns) and label-name counts to **calibrate the generator** | Small: thousands of series at most | One node, one tunnel. A small Scala extractor run locally would need a tunnel session provider (`session-provider-fqcn`) with a `WhiteListPolicy` pinned to `127.0.0.1:<port>` and SSL, because driver 3.7.1 otherwise connects to peers' real addresses. Within the data-handling approval only. |
| **In-cluster Spark extractor** (§5.2) | The PoC's real day, 3 workspaces, plus 7 days of one workspace | 125–250 GB | Runs where Cassandra access is already allowed and writes to the staging bucket in the same region. Off-peak and rate-limited. About 2–3 days from approval to data in the bucket. |

**Extractor readiness before R.** The extractor is developed against the local dev stack (`CLAUDE.md`
setup): `dev-gateway.sh` with `--gen-gauge-data`, `--gen-counter-data` and `--gen-hist-data`, varied
with `--ws`, `--ns`, `-m` and `-p`, ingested by local nodes, then `DownsamplerMain` to fill a local DS
keyspace. That data is too uniform to measure the format with, but it tests the read path, the day
filter, Parquet output and the baseline manifest end to end, so the production run is a config change.

### 8.4 Phase 2: on real data (from R)

| From | Track A | Track B |
|---|---|---|
| Weeks 4–5, or until R | Parameter sweep on synthetic data (§6.2). Interop CI test (DataFusion and `vortex-file`, in Rust); slice-coverage test for random N. | Reader: tail loader, slice locator, decode. Preliminary H7 and H8 on the dev-account bucket, with files sized like real slices. |
| R + 1 week | Real day written at the defaults, then the sweep (§6.2): H5 and H6 | Real-data checks: part-key round trip, counts and samples against the extractor's baseline; V-O11 skew histogram |
| R + 2 weeks | Extrapolation to a full cell day (§6.4); full-day stretch run if H5 is borderline | Read-path measurements from a pod in the production region (§7.4): H3 confirmation, H7, H8; V-O22 |
| R + 2.5 weeks | Final report and proposal updates (§9) | Stretch: histograms (§7.6) |

**Timeline.** If R falls in weeks 1–3, the PoC ends at about week 7 as planned, since phase 2 work
before R fills weeks 4–5. Each week R slips past week 3 moves the end by about a week. The engineers
don't idle meanwhile; in order of value:
1. Calibrate the generator from the spot-check statistics (§8.3) and rerun the synthetic H5 estimate.
2. Add the shredded-Variant label writer (§4.3), so V-S5 can start the day after this PoC.
3. Write the histogram canonical layout on synthetic buckets (§7.6).
4. Start PoC 2's Rust side: emitting FiloDB vector formats (§13.4 of the proposal) from decoded slices.

### 8.5 Week 2 checkpoint (go / adjust / stop)

This runs on synthetic data and doesn't depend on R. If block-major order with a working read path
isn't possible through public extension points:
1. **Small patch.** If a contained change to Vortex (e.g. a hook in the segment writer) makes it
   work, carry the patch on the pinned version, offer it upstream, and continue. This is a
   conditional pass.
2. **No reasonable patch.** Continue with layout B only. The PoC then measures the real cost of
   column-major files: GETs per slice after coalescing, over-read, and what that does to §23's GET
   rate and latency. The proposal is revised from those numbers rather than from estimates.

Either way the rest of the PoC still produces the storage, footer and decode numbers.

---

## 9. Deliverables

1. **Interim report** at the end of week 3 (synthetic checkpoint, §8.2): H1–H4, a structural H5
   estimate, and an early read on V-D7 and V-D29. It becomes the first section of the results report.
2. **Results report**, `doc/proposals/objectstore-downsample-vortex-poc1-results.md`: every H with
   pass/fail and data; recommended defaults; a go / go-with-changes / no-go for V-D7 and V-D29.
3. **Proposal updates:** §10.1 and §23 recomputed with measured inputs; §20 defaults; V-S2 and V-S3
   closed; V-O1, V-O6, V-O11 and V-O22 answered or narrowed.
4. **Code, merged behind no flags** (nothing links it into the shipped library yet):
   `filodb_ds_format`, `filodb_ds_writer`, `filodb_ds_reader` core, `ds_poc`, with unit tests,
   `SeriesHashing` test vectors, round-trip, slice-coverage and stock-reader interop tests in CI.
5. **The extractor job and harness**, documented, so V-S5 and F7 can rerun on the same days.

---

## 10. What comes next

| Next | Builds on this PoC by |
|---|---|
| **V-S5** label storage | Adding the second label writer to `filodb_ds_writer`; same extract, same read harness |
| **PoC 2: JNI read path** (V-S4, F3 core) | Wrapping `filodb_ds_reader` in `lookupAsync` / `nextBatch`, emitting FiloDB vector formats (§13.4) into `RawDataRangeVector`, compared with Cassandra DS on the same queries |
| **F2 writer** | Calling `filodb_ds_writer` from Spark stage 4 instead of the CLI, fed by `BatchDownsampler` |
| **F7 histograms** | Starting from the §7.6 data point and the existing writer |
| **F3 segment cache** | Plugging into the segment source interface built here |

---

## 11. Risks to the PoC itself

| Risk | Mitigation |
|---|---|
| Vortex APIs differ from what the proposal assumes | Week 1 is reading the code; the week 2 checkpoint bounds the loss |
| Production data is late (approvals, access, extract) | Requests start on day 1; weeks 1–3 need no production data (§8.2); the extractor is tested on the local dev stack first (§8.3); while waiting, the backlog in §8.4 keeps both engineers busy. Each week past week 3 moves the end by about a week. |
| Synthetic data misleads the early H5 estimate | Treated as structural only; refitted from spot-check aggregates (§5.3); the gate decision uses real data (§8.1) |
| Extraction loads Cassandra DS | Off-peak, rate-limited, in-cluster |
| Three workspaces don't represent the cell | Choose by measured extremes; report ranges; full-day stretch run if H5 is borderline |
| S3 latency from a dev environment isn't representative | Run cold reads from a pod in the production region, against S3 Standard |
| Scope creep into the cache, JNI or Spark job | Out-of-scope list (§4.2) is part of the PoC's definition of done |
