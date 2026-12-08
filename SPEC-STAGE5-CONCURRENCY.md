# SPEC: Stage 5.5 — Multi-Core Scalability & Concurrent Mixed Read/Write (HTAP Log Stress)

## 1. Objective
Extend our Stage 5 full-scale 7.46M real-log benchmark (`LogHub BGL` 4.75M + `Elastic Rally http_logs` 2.71M) beyond single-threaded algorithmic parity into **multi-core scalability and concurrent mixed HTAP stress** on Apple M5 (4 P-cores + 6 E-cores, 32 GiB RAM):

1. **Suite A — Concurrent Multi-Client Read QPS Scaling (`1 / 2 / 4 / 8` Reader Threads on Full BGL 4.75M)**:
   - Tests sharded `BlockCache` (default 16 shards) & lock-free `Arc<Table>` snapshot scalability in `asterix-lsm` (`DirectFst` & `BlockFst`) vs. lock-free multi-threaded `Tantivy-MultiSeg` (`IndexReader` + per-thread `Searcher`).
2. **Suite B — Intra-Query Multi-Core Parallelism (`1 / 2 / 4 / 8` Threads per Single Heavy Query)**:
   - Tests single-query latency speedup on heavy workloads (`BGL3`, `BGL4`, `HTTP6`) across `asterix-lsm` (partitioned Direct Rust & DataFusion `target_partitions = T`), `Tantivy-MultiSeg` (multi-threaded `Executor`), and `DuckDB 2.0.1` (`SET threads = T`).
3. **Suite C — Mixed Concurrent Read + Durable Streaming Write (10 s HTAP Log Torture Test on BGL 4.75M)**:
   - Runs **1 Durable Streaming Writer** (`1,000-row` durable commits, live visibility) simultaneously with **4 Concurrent SRE Readers** (`50% BGL6` + `50% BGL3`) for 10 seconds, directly comparing **durable write throughput & P50/P99**, **concurrent read QPS & P50/P95/P99**, **tail-latency inflation vs. 4-thread read-only baseline**, and **live visibility of newly committed logs** between `asterix-lsm` and `Tantivy-MultiSeg`!

## 2. Minimal Core Engine Addition (`crates/lsm-engine`)
Add snapshot-consistent multi-partition scan entrypoints in `crates/lsm-engine/src/db/columnar_scan.rs` (keeping `lsm-engine` 100% free of Arrow/DataFusion/Tantivy dependencies):
- `DB::scan_columnar_partitions(&self, options: ColumnarScanOptions<'_>, partitions: usize) -> Result<Vec<ColumnarScan>>`
- `DB::query_inverted_partitions(&self, query: &InvertedQuery, options: ColumnarScanOptions<'_>, partitions: usize) -> Result<Vec<ColumnarScan>>`
- Implementation requirements:
  - Acquire **ONE** consistent snapshot (`self.snapshot()`), so all returned partitions observe the exact same point-in-time state (even under concurrent writes/flushes/compactions!).
  - Partition `sstables` deterministically (e.g., round-robin across `0..partitions`, clamping `partitions = partitions.max(1)`) and attach active/immutable `memtables` to partition `0` only so zero rows are duplicated or missed.
  - Note: for append-only or single-key-per-row scans (and in general whenever keys across disjoint SSTables don't need cross-SST deduplication because `MutableBitmap` already marks superseded historical versions dead!), partition-parallel `ColumnarScan` is exact! Preserve the exact same `MutableBitmap` live-mask logic on every partition.
  - Add a unit test in `crates/lsm-engine` verifying that `1`, `2`, `4`, and `8` partitions return the exact same total row set and sums (including with active MemTable + multiple SSTables + deleted rows via `MutableBitmap`!).

## 3. Benchmark Harness Extension (`crates/lsm-logbench` + `scripts/run_duckdb_concurrency.py`)
Add a new subcommand **`concurrency`** to `crates/lsm-logbench` (keeping existing `prepare` and `run` commands intact!) and companion `scripts/run_duckdb_concurrency.py`:

### 3.1 Suite A — Concurrent Multi-Client Read QPS (`docs/stage5-concurrency-read-qps.csv`)
- Dataset: Full settled **BGL (4,747,963 rows)**.
- Engines: `asterix-lsm-DirectFst`, `asterix-lsm-BlockFst`, `Tantivy-MultiSeg` (12 segments).
- Queries (all `payload-agg` `SUM(LENGTH(message))`, verifying exact oracle row count & integer sum on EVERY query execution!):
  - `BGL3` (`errors`, 34,214 rows — heavy scan/decode bandwidth)
  - `BGL6` (`ts >= 1135785605 AND error`, 2,977 rows — time-window + `.inv` concurrency)
  - `BGL2` (`0x0b8580c0`, 220 rows — ultra-high-QPS `BlockCache` shard contention torture test)
- Thread counts: `T ∈ {1, 2, 4, 8}` OS threads.
- Protocol: Prime warm cache cleanly -> `1.0 s` warmup -> **`5.0 s` measured window** synchronized via `Barrier` + `AtomicBool` stop flag -> record per-query latency in microseconds for every completed query -> compute `qps`, `speedup_vs_1t`, `p50_ms`, `p95_ms`, `p99_ms`, `total_queries`.
- CSV columns: `dataset,engine,query,mode,threads,duration_s,total_queries,qps,speedup_vs_1t,p50_ms,p95_ms,p99_ms`.

### 3.2 Suite B — Intra-Query Parallelism (`docs/stage5-concurrency-intra-query.csv`)
- Datasets: Settled **BGL (4,747,963 rows)** & **`http_logs` (2,708,746 rows)**.
- Queries (exact parity verified):
  - `BGL3` (`errors`, 34,214 rows, `payload-agg`)
  - `BGL4` (`symbol AND bit`, 35,745 rows, `payload-agg`)
  - `HTTP6` (`SELECT status, COUNT(*), SUM(size) FROM http_logs GROUP BY status`, 2,708,746 rows, `group-by`)
- Thread counts: `T ∈ {1, 2, 4, 8}`.
- Engines:
  - `asterix-lsm-DirectFst` (`direct` scoped threads over `query_inverted_partitions` / `scan_columnar_partitions`)
  - `asterix-lsm-DirectFst` (`datafusion` with `SessionConfig::with_target_partitions(T)` + `T`-worker Tokio runtime, `LogTable` exposing `T` partitions!)
  - `Tantivy-MultiSeg` (`searcher` configured with `Index::set_multithread_executor(T)` / `Executor::fixed_size(T)` — note: for `T == 1`, use `Executor::single_thread()`)
  - `DuckDB-2.0.1` (`sql` with `SET threads = T`, run via `uv run --with 'duckdb==2.0.1' scripts/run_duckdb_concurrency.py`)
- Protocol: 3 serial `(cold, warm)` pairs per `(engine, api, query, T)` using the same cache-clearing rules as Stage 5.
- CSV columns: `dataset,engine,api,query,mode,threads,pair,temperature,elapsed_ms,rows,sum`.

### 3.3 Suite C — Mixed Concurrent Read + Durable Streaming Write (`docs/stage5-concurrency-mixed-htap.csv`)
- Starting snapshot: Settled **BGL bulk (4,697,963 rows)** (fresh copy per engine so both start identically!).
- Engines: `asterix-lsm-BlockFst` (WAL Group Commit + async Flush/Compaction + lock-free snapshots) and `Tantivy-MultiSeg` (durable `writer.commit()` + `reader.reload()` on each batch so newly committed logs are immediately visible to concurrent readers, plus background merges).
- Two phases per engine (each **`10.0 s` measured** after `1.0 s` warmup):
  1. **`read-only` baseline**: `4` concurrent reader threads, `0` writers, alternating `50% BGL6` (`ts >= 1135785605 AND error` payload) and `50% BGL3` (`errors` payload).
  2. **`mixed-htap`**: `4` concurrent reader threads (exact same 50/50 `BGL6` + `BGL3` workload) + **`1` foreground durable streaming writer thread** continuously appending `1,000-row` durable BGL batches (cycling the real 50,000 tail rows with strictly advancing `row_id` and `ts >= 1136390405`, so new matching `error` logs fall inside `BGL6`'s window and readers live-observe `bgl6_rows` growing monotonically!).
- Record:
  - `engine,phase,reader_threads,writer_threads,duration_s,write_commits,write_rows,write_rows_per_s,write_p50_ms,write_p95_ms,write_p99_ms,read_total_queries,read_qps,bgl3_p50_ms,bgl3_p95_ms,bgl3_p99_ms,bgl6_p50_ms,bgl6_p95_ms,bgl6_p99_ms,bgl6_min_rows,bgl6_max_rows`
- Verify: in `mixed-htap`, `bgl6_max_rows > bgl6_min_rows` (proving true live visibility of newly committed durable logs!) and `bgl3_rows` is monotonically non-decreasing across each reader's consecutive snapshots.

## 4. Verification & Deliverables
- Add unit tests for `scan_columnar_partitions` & `query_inverted_partitions` in `crates/lsm-engine` AND a concurrent mixed read/write parity test in `crates/lsm-logbench/tests/parity.rs`.
- Verify `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with 0 warnings.
- Run the full Stage 5.5 concurrency benchmark serially after release compilation and CPU settle, generating:
  - `docs/stage5-concurrency-read-qps.csv`
  - `docs/stage5-concurrency-intra-query.csv`
  - `docs/stage5-concurrency-mixed-htap.csv`
  - `docs/stage5-concurrency-raw-report.md`
- Clean up temporary benchmark work directories under `bench-data/` (KEEP `bench-data/logbench/` and `bench-data/jsonbench-run/`!).
- Verify git config is `kunli <90952590+likun666661@users.noreply.github.com>`, commit cleanly on `main` (do NOT push).
