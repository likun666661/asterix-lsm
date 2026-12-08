# SPEC — Stage 6.13: Multi-Corpus Full-Scale 7.46M-Document Multi-Core E2E Showdown (`http_logs 2.71M` + `BGL 4.75M`) — Final `ASTRSC05` vs. `DuckDB 2.0.1` vs. `Tantivy 0.27.0`

## 1. Motivation
Stage 6.12 evaluated `ASTRSC05` multi-core E2E against `DuckDB 2.0.1` and `Tantivy 0.27.0` on Bluesky 1M (`943,687` live docs — deeply nested, random PK order). To prove cross-domain generalization across **8.40 million real-world documents**, Stage 6.13 puts the exact same schemaless **`ASTRSC05-15K`** engine head-to-head against **`DuckDB 2.0.1` (`JSON` & `STRUCT`)** and **`Tantivy 0.27.0` (`JSON MultiSeg` & `1Seg`)** across the **two full-scale observability archives already cached in `bench-data/logbench/`** (`7,456,709` rows total, zero sampling):
1. **Elastic Rally `http_logs` (`2,708,746` real native NDJSON docs)** from `bench-data/logbench/documents-181998.json.bz2` (`@timestamp`, `clientip`, `request`, `status`, `size`; monotonic timestamp order `893964617..=894225595`).
2. **LogHub `BGL` (`4,747,963` real supercomputer events)** from `bench-data/logbench/BGL.zip` serialized as schemaless JSON objects (`{"timestamp": <i64>, "label": <str>, "node": <str>, "component": <str>, "level": <str>, "message": <str>}`; monotonic timestamp order `1117838570..=1136390405`, using the exact same parser rules as `crates/lsm-logbench` so row count `4,747,963` and timestamp bounds match Stage 5 byte-for-byte!).

Both corpora use monotonic zero-padded timestamp-ordered PKs (`format!("{ts:012}:{row_id:08}")`), exercising **PageZero Min/Max Zone Map pruning**, **zero-boxing numeric `SUM`/`GROUP BY`**, **4.75M-row dictionary-direct `GROUP BY`**, and **multi-core (`1 / 2 / 4 / 8` threads) scaling** at `7.9×` Bluesky scale!

## 2. Hard Invariants
- **Zero new external dependencies** in `crates/lsm-engine/Cargo.toml` and `crates/lsm-schemaless-bench/Cargo.toml` (stream `bzcat` and `unzip -p` directly like `crates/lsm-logbench`).
- **Zero wire format changes** (`ASTRSC05` remains default; `ASTRSC01–05` 5-generation compatibility intact).
- **100% Exact Parity**: Every single timed sample across all 5 engines, both corpora, and all thread counts MUST exact-match the independent full-corpus oracle!
- **Zero clippy warnings** under `cargo clippy --workspace --all-targets -- -D warnings`.
- **NEVER delete `bench-data/jsonbench-run/` or `bench-data/logbench/`** and keep all repo paths relative with no personal home directories or work identifiers.

## 3. Zero-Boxing Numeric & Dictionary-Filter Kernels (`crates/lsm-engine/src/schemaless/execute.rs`)
Add three general-purpose vectorized `Leaf` kernels (working across `ASTRSC01–05`, honoring `PageZero::is_live`, `MutableBitmap`, `SharedData`, and legacy `_overflow`):
1. **`Leaf::sum_int64_selected(&self, path: &[PathStep], selected: Option<&[u16]>) -> Result<(usize, i128)>`**:
   - Direct zero-boxing sum over `TypedValues::Int64(&[i64])`, returning `(non_null_row_count, sum_i128)`. Empty selection does `0` I/O.
2. **`Leaf::aggregate_int64_sum_by_int64(&self, group_path: &[PathStep], sum_path: &[PathStep], selected: Option<&[u16]>) -> Result<HashMap<i64, (usize, i128)>>`**:
   - Zero-boxing `GROUP BY group_path` computing `(count, sum(sum_path))` directly over contiguous `&[i64]` slices (fast-path when both columns are non-repeated dense `Int64`, with lossless fallback for sparse/repeated/spilled columns).
3. **`Leaf::filter_str_eq_selected(&self, path: &[PathStep], needle: &str, selected: Option<&[u16]>) -> Result<Vec<u16>>`**:
   - Dictionary-direct equality filter returning sorted live matching row ordinals (pruned via `PageZero::may_contain_str`, matching `dict_id` directly on `DictBytes` without decoding strings!).
- Add unit tests in `crates/lsm-engine/src/schemaless/tests.rs` verifying exact parity of all three kernels against `assemble_document` (including deletes, sparse rows, `SharedData`, and multi-threaded `par_for_each_leaf`).

## 4. Eight Cross-Corpus Analytical Queries (100% Exact Parity Across All 5 Engines)

### Corpus 1: Elastic Rally `http_logs` (`2,708,746` Native NDJSON Docs)
- **`HQ1`**: Full 2.71M `GROUP BY $.status` -> `(COUNT(*), SUM($.size))` (exact Stage 5 `HTTP6`!).
- **`HQ2`**: Full 2.71M `COUNT(DISTINCT $.clientip)`.
- **`HQ3`**: Last-1h time window `$.@timestamp >= 894221995` -> `(COUNT(*), SUM($.size))` (tests PageZero Zone Map leaf pruning on monotonic 2.71M NDJSON!).
- **`HQ4`**: Selective numeric filter `$.status = 404` -> `(COUNT(*), SUM($.size))` (`3,428` rows; tests selective Int64 filter + late-materialized `SUM(size)`!).

### Corpus 2: LogHub `BGL` (`4,747,963` Supercomputer JSON Docs)
- **`BQ1`**: Full 4.75M `GROUP BY $.level` -> `COUNT(*)` (dictionary-direct 4.75M group-by!).
- **`BQ2`**: Full 4.75M `COUNT(DISTINCT $.node)` (high-cardinality distinct across 4.75M docs!).
- **`BQ3`**: Last-7d time window `$.timestamp >= 1135785605` -> `GROUP BY $.level` (exact Stage 5 `BGL7`, `4,832` rows — tests PageZero Zone Map pruning across `317` leaves!).
- **`BQ4`**: Selective dictionary filter `$.level = 'FATAL'` -> `GROUP BY $.component` (tests dictionary-direct filter + late-materialized group-by on 4.75M rows!).

## 5. Three Multi-Core E2E Suites (5 Engines × 2 Corpora = `7,456,709` Docs)
Engines:
1. **`ASTRSC05-15K`** (`16 KiB` megapage, `tol=0.25`, `max_leaf_rows=15,000`, 100% schemaless!)
2. **`Tantivy-0.27.0-JSON-MultiSeg`** (`JsonObjectOptions` with `"raw"` indexing + `"raw"` fast fields + stored JSON + `pk` `STRING | STORED`)
3. **`Tantivy-0.27.0-JSON-1Seg`** (force-merged 1 segment)
4. **`DuckDB-2.0.1-JSON`** (native `JSON` column + unique ART index on `pk`)
5. **`DuckDB-2.0.1-Struct`** (`read_json_auto` structured columns + lossless original JSON column + unique ART index on `pk` for fair point lookup)

Suites:
- **Suite 0 — Settled Footprint, `8T` Ingest Throughput & Open Time** (`docs/stage6.13-multicorpus-footprint.csv`) on both `http_logs` (2.71M) and `BGL` (4.75M).
- **Suite A — Intra-Query Multi-Core Scaling (`1 / 2 / 4 / 8` Threads, Cold & Warm, 3 Pairs)** (`docs/stage6.13-multicorpus-intra.csv`) across `HQ1–HQ4` and `BQ1–BQ4` on all 5 engines (`5 engines × 8 queries × 4 threads × 2 temps × 3 pairs = 960` verified samples!).
- **Suite B — Concurrent Multi-Client Serving QPS (`1 / 4 / 8` Readers, 5.0 s Sustained, Warm)** (`docs/stage6.13-multicorpus-qps.csv`) on 8 workloads (`HQ1`, `HQ3`, `HQ4`, `HTTP-PointLookup`, `BQ1`, `BQ3`, `BQ4`, `BGL-PointLookup`) across all 5 engines (verifying semantic JSON equality on every `PointLookup`!).

## 6. Deliverables & Verification
1. New kernels + unit tests in `crates/lsm-engine/src/schemaless/` (0 new deps in `lsm-engine`).
2. Subcommand `stage613` in `crates/lsm-schemaless-bench` (running `ASTRSC05-15K`, `Tantivy-JSON-MultiSeg`, `Tantivy-JSON-1Seg` on both `http_logs 2.71M` and `BGL 4.75M`, writing materialized NDJSON/oracle files to `bench-data/stage6-work` so DuckDB uses the exact same verified documents!).
3. Python script `scripts/run_duckdb_stage6_13_e2e.py` (running `DuckDB-2.0.1-JSON` & `DuckDB-2.0.1-Struct` using cached `duckdb==2.0.1` interpreter, merging all 5 engines into the CSVs, verifying 100% parity on all 960 intra-query samples, and emitting `docs/stage6.13-multicorpus-raw-report.md`).
4. Clean CSVs + raw report:
   - `docs/stage6.13-multicorpus-footprint.csv`
   - `docs/stage6.13-multicorpus-intra.csv`
   - `docs/stage6.13-multicorpus-qps.csv`
   - `docs/stage6.13-multicorpus-raw-report.md`
5. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` pass cleanly.
