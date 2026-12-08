# SPEC — Stage 6.12: Full-Scale Multi-Core E2E Showdown (`1 / 2 / 4 / 8` Threads) — Final `ASTRSC05` Schemaless AMAX vs. `DuckDB 2.0.1` vs. `Tantivy 0.27.0`

## 1. Goal
Now that all six PVLDB 2022 storage & execution optimizations (Stages 6.6–6.11) + ClickHouse-style 64-bucket `SharedData` (Stage 6.5) have landed in **`asterix-lsm` Schemaless AMAX (`ASTRSC05`)**, run a **rigorous, full-scale, multi-core (`1 / 2 / 4 / 8` threads) end-to-end showdown** on **all 1,000,000 real Bluesky NDJSON events + 50,000 historical edits & deletes (`943,687` live documents, zero sampling)** pitting our finished engine head-to-head against:
1. **`asterix-lsm ASTRSC05` (`4K` leaves, `16 KiB` megapage, `tol=0.25`)** — 100% schemaless, lossless `semantic_eq`, zero pre-declared schema
2. **`asterix-lsm ASTRSC05` (`15K` leaves, `16 KiB` megapage, `tol=0.25`)** — paper-default leaf granularity
3. **`DuckDB 2.0.1 JSON`** — native schemaless `JSON` column (`SET threads = 1 / 2 / 4 / 8`)
4. **`DuckDB 2.0.1 STRUCT`** — static full-scan `read_json_auto` schema ceiling (`SET threads = 1 / 2 / 4 / 8`)
5. **`Tantivy 0.27.0 JSON` (`MultiSeg` & `1Seg`)** — native schemaless dynamic JSON field (`JsonObjectOptions` with `"raw"` indexing + `"raw"` fast fields + stored JSON, plus `pk` `STRING | STORED` for point lookups & live updates/deletes)

## 2. Hard Invariants
- **Zero new external dependencies in `crates/lsm-engine/Cargo.toml`** (use pure `std::thread::scope` + `AtomicUsize` dynamic leaf work-stealing for multi-core AMAX execution!).
- `crates/lsm-schemaless-bench/Cargo.toml` may depend on `tantivy = "0.27.0"` (already in workspace `Cargo.lock`).
- **Zero wire format changes** (`ASTRSC05` remains default; `ASTRSC01–05` 5-generation compatibility intact).
- **100% Exact Parity**: Every single timed sample across ALL engines, thread counts, and suites MUST exact-match the independent `943,687`-live-doc oracle for `SQ1–SQ7` (and `PointLookup` semantic JSON equality).
- **Zero clippy warnings** under `cargo clippy --workspace --all-targets -- -D warnings`.
- **NEVER delete `bench-data/jsonbench-run/` or `bench-data/logbench/`** and keep all repo paths relative with no personal home directories or work identifiers.

## 3. Engine Addition (`crates/lsm-engine/src/schemaless/`)
Add clean, general-purpose multi-core parallel execution support directly to `Table` (zero new deps, `std::thread::scope`):
- Ensure `Table`, `Leaf`, and `ComponentStack` have compile-time `Send + Sync` assertions (`fn assert_send_sync<T: Send + Sync>() {}`).
- Add `Table::par_for_each_leaf<T, F>(&self, threads: usize, map: F) -> Result<Vec<T>>` (or `par_map_reduce_leaves`) using an `AtomicUsize` work-stealing leaf index cursor so skewed leaves (e.g. optional `embed`, dense `did`) balance dynamically without stragglers. When `threads <= 1` or `leaves.len() <= 1`, execute directly on the calling thread with zero thread-spawn overhead.
- Add multi-threaded live HTAP wrapper (or verify `RwLock<ComponentStack>` / snapshot `Arc<ComponentStack>` pattern) so 4 concurrent readers execute `LazyBatched` queries over an immutable `Arc` snapshot of `(Arc<MemComponent>, Vec<Arc<Table>>)` without blocking the writer during flush/compaction, while the writer publishes new immutable snapshots atomically (mirroring Stage 5.6's lock-free snapshot architecture + Stage 6.10 shared `BlockCache` confiscation during flush!).
- Add unit/integration tests in `crates/lsm-engine/src/schemaless/tests.rs`:
  - `parallel_leaf_execution_matches_single_threaded_across_1_2_4_8_threads`
  - `concurrent_readers_and_live_writer_preserve_exact_semantics_with_zero_cache_leak`

## 4. Four Multi-Core E2E Benchmark Suites

### Suite 0 — Full-Lifecycle E2E Ingest, Disk Footprint & Open (`docs/stage6.12-footprint-ingest.csv`)
On the exact `943,687` live Bluesky dataset (replayed from `1,000,000` native + `50,000` churn):
- Measure for every engine (`ASTRSC05-4K`, `ASTRSC05-15K`, `Tantivy-JSON-MultiSeg`, `Tantivy-JSON-1Seg`, `DuckDB-JSON`, `DuckDB-STRUCT`):
  - **Settled Disk Footprint (bytes & MB)**
  - **1T & 8T Build / Ingest Wall Time (`ms` & `docs/s`)** (for AMAX: parallel leaf shredding/encoding across 8 threads + sequential write/publish; for Tantivy: `index_writer_with_num_threads(1)` vs `(8)`; for DuckDB: `SET threads = 1` vs `8`)
  - **Open Time (`ms`)**

### Suite A — Intra-Query Multi-Core Scaling (`1 / 2 / 4 / 8` Threads, Cold & Warm, `SQ1–SQ7`) (`docs/stage6.12-intra-query.csv`)
All 7 real Bluesky schemaless queries (identical semantics to Stage 6–6.8):
- **`SQ1`**: `GROUP BY $.commit.collection` (flat string dictionary-direct agg)
- **`SQ2`**: `COUNT(DISTINCT $.did)` (`177,106` unique high-cardinality strings)
- **`SQ3`**: `$.time_us >= 1732207132789926 AND $.commit.record.text <> ''` (range filter + late materialization)
- **`SQ4`**: `$.commit.record.langs[]` contains `'en'` (1D array)
- **`SQ5`**: `GROUP BY $.commit.record.embed.$type` (deep optional nested object)
- **`SQ6`**: `GROUP BY $.commit.record.facets[].features[].$type` (2D nested array)
- **`SQ7`**: `$.commit.record.subject` type breakdown (`Union(Object, Str)`)

For each engine (`ASTRSC05-4K`, `ASTRSC05-15K`, `Tantivy-JSON-MultiSeg`, `Tantivy-JSON-1Seg`, `DuckDB-JSON`, `DuckDB-STRUCT`) × threads `{1, 2, 4, 8}` × `{cold, warm}` × `3` paired samples:
- Cold rule: fresh cache / fresh connection (OS page cache available, matching Stages 5–6.11).
- Warm rule: immediate repeat on the warmed engine cache/connection.
- **Tantivy 0.27.0 Note**: Configure Tantivy's `Index::searcher()` with `Executor::multi_thread(threads)` for `threads > 1` (and `Executor::SingleThread` for `threads == 1`)! Use Tantivy's fast-field / inverted index APIs wherever exact parity holds, falling back to stored JSON only if required for exactness (e.g., `SQ7` Union type distinction or `SQ3` non-empty text if raw fast-field differs), and document honestly in the raw report which Tantivy path each query used!
- Assert **100% exact answer parity** on EVERY sample!

### Suite B — Concurrent Multi-Client Serving QPS (`1 / 2 / 4 / 8` Readers, 5.0 s Sustained, Warm) (`docs/stage6.12-concurrent-qps.csv`)
For threads `T in {1, 2, 4, 8}`, run `T` independent reader threads concurrently for `5.0 s` after warmup, measuring **Total QPS**, **Speedup vs 1T**, and **P50 / P95 / P99 latency (ms)** across 5 diverse serving workloads:
1. **`SQ1`** (`GROUP BY collection`)
2. **`SQ3`** (`time_us >= T AND text <> ''`)
3. **`SQ6`** (`2D nested array facets[][]`)
4. **`SQ7`** (`Union(Object, Str) subject`)
5. **`PointLookup`** (`get_document` of deterministic random live PKs — full schemaless JSON retrieval & verification!)

Engines:
- **`ASTRSC05-4K`** & **`ASTRSC05-15K`** (16-shard `BlockCache`, `256 MiB`)
- **`Tantivy-JSON-MultiSeg`** & **`Tantivy-JSON-1Seg`** (shared `IndexReader`, each client calls `reader.searcher()`)
- **`DuckDB-STRUCT`** & **`DuckDB-JSON`** (`T` concurrent read-only cursors via `conn.cursor()` with `SET threads = 1` per client cursor; for `PointLookup`, use DuckDB indexed PK or honest scan — note clearly if DuckDB `Struct` table has PK index added for fair point-lookup comparison!).

### Suite C — 10-Second Multi-Core Mixed Schemaless HTAP Stress (`4` Concurrent Readers + `1` Live Writer) (`docs/stage6.12-mixed-htap.csv`)
Starting from the settled `943,687`-doc Bluesky snapshot, run for **10.0 seconds**:
- **`4` concurrent reader threads** continuously executing a rotating mix of `SQ1`, `SQ3`, `SQ6`, `SQ7` against the live engine (verifying monotonic/valid counts and zero errors!).
- **`1` live writer thread** continuously streaming real Bluesky JSON mutations (updates + fresh inserts + deletes recycled from `churn.csv` / `native.csv` with unique batch keys) in durable **1,000-doc commits**:
  - **`asterix-lsm ASTRSC05` Live Stack**: Writer appends each 1,000-doc commit to an immutable `MemComponent` delta (durable JSONL WAL fsync or unbuffered write matching Tantivy commit durability — document exact durability parity!), publishes a new lock-free `Arc<ComponentStack>` snapshot for readers (`LazyBatched`), and flushes accumulated `MemComponent`s to `ASTRSC05` disk runs using **shared `BlockCache` Page Confiscation** (verifying `confiscated_after_bytes == 0`!) whenever buffered docs hit `8,000`!
  - **`Tantivy-JSON-MultiSeg`**: Writer deletes old PK terms + adds 1,000 JSON docs, calls `writer.commit()` + `reader.reload()` per 1,000-doc commit!
- Measure & compare:
  - **Sustained Write Throughput (`docs/s`) & Commit Count**
  - **Write Commit P50 / P95 / P99 (`ms`)**
  - **Concurrent Mixed Read QPS (total & per-query `SQ1/SQ3/SQ6/SQ7`)**
  - **Concurrent Read P50 / P95 / P99 (`ms`)**
  - **Post-Storm Correctness Check**: Assert final committed doc count matches the writer's exact ledger and spot-check updated/inserted/deleted PKs!

## 5. Deliverables
1. Rust engine parallel support + tests (`crates/lsm-engine/src/schemaless/`), 0 new deps in `lsm-engine`.
2. Rust benchmark subcommand `stage612` in `crates/lsm-schemaless-bench` (running AMAX `4K` & `15K` + Tantivy `MultiSeg` & `1Seg` across Suites 0, A, B, C).
3. Python DuckDB 2.0.1 multi-core benchmark script `scripts/run_duckdb_stage6_12_e2e.py` (running DuckDB `JSON` & `STRUCT` across Suites 0, A, B — merging all results and verifying 100% parity across all 6 engines!).
4. Verified CSVs & Raw Report:
   - `docs/stage6.12-footprint-ingest.csv`
   - `docs/stage6.12-intra-query.csv`
   - `docs/stage6.12-concurrent-qps.csv`
   - `docs/stage6.12-mixed-htap.csv`
   - `docs/stage6.12-multicore-e2e-raw-report.md`
5. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` pass cleanly.
