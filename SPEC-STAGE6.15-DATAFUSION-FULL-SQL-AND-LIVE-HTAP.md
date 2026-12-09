# SPEC — Stage 6.15: DataFusion 56.0 Full Multi-Core SQL Serving, Complex Relational SQL (`JOIN`/`WINDOW`/`HAVING`), Dictionary `GROUP BY`, & Live HTAP SQL with Background L0→L1 Compaction

## 1. Goal
Complete the end-to-end production-grade SQL + HTAP story for **`asterix-lsm` (`ASTRSC05` + Apache DataFusion 56.0)** across all **3 real-world corpora (`8,400,396` live documents)** by delivering four concrete engineering upgrades and empirical benchmarks:
1. **Dictionary-Direct `GROUP BY` Pushdown (`Dictionary(UInt32, Utf8)`)**: Eliminate string expansion on low-cardinality dictionary-encoded columns (`SQ1`, `BQ1`, etc.) inside `JsonPathPushdownRule` + `SchemalessScanExec`, casting to `Utf8` only above `Aggregate` so output types stay 100% identical while `HashAggregate` runs directly on `DictionaryArray<UInt32Type>`!
2. **Suite 1 — Multi-Client Concurrent DataFusion SQL Serving QPS (`1 / 4 / 8` Clients, 5.0 s Sustained)** across all 3 corpora (`Bluesky 1M`, `http_logs 2.71M`, `BGL 4.75M`), measuring both **per-query SQL planning** and **reused `Arc<dyn ExecutionPlan>` (prepared plan)** vs `DuckDB 2.0.1` (`Struct` & `JSON`).
3. **Suite 2 — Complex Relational SQL 8-Thread Showdown vs `DuckDB 2.0.1` (`Struct` & `JSON`)**: Multi-table `HASH JOIN`, `ROW_NUMBER()` Window Functions, `HAVING`, and `Top-K` over `8.40M` schemaless documents (workloads Tantivy cannot execute), verifying 100% exact parity!
4. **Suite 3 — Live Schemaless HTAP SQL (`4` Concurrent Readers + `1` Durable 1k-Doc Writer + Background Async Zero-Reparse L0→L1 Compaction)**: Connect `SchemalessTableProvider` to live lock-free `Arc<ComponentStack>` snapshots (`MemComponent` + disk runs) AND add a real background zero-reparse L0→L1 compaction worker (using shared `BlockCache` Page Confiscation with `0 B` leak!) to conquer the 56-L0-run pileup exposed in Stage 6.12 Suite C!

## 2. Hard Invariants
- **Zero new external dependencies** in `crates/lsm-engine/Cargo.toml` (100% Arrow/DataFusion-free!), `crates/lsm-table/Cargo.toml`, and `crates/lsm-schemaless-bench/Cargo.toml`.
- **Zero wire format changes** (`ASTRSC05` remains default; `ASTRSC01–05` 5-generation compatibility intact).
- **100% Exact Parity**: Every single SQL query across all 3 suites MUST exact-match the independent oracles / DuckDB 2.0.1 / unpushed fallback!
- **Zero Memory/Cache Leak**: All background flushes and L0→L1 compactions MUST finish with `confiscated_after_bytes == 0`.
- **Zero clippy warnings** under `cargo clippy --workspace --all-targets -- -D warnings`.
- **NEVER delete `bench-data/jsonbench-run/` or `bench-data/logbench/`** and keep all repo paths relative with no personal home directories or work identifiers.

## 3. Engineering Deliverables

### 3.1 Dictionary-Direct `GROUP BY` Pushdown (`crates/lsm-table/src/schemaless_sql/`)
- In `JsonPathPushdownRule`: when a `json_get_str(_doc, path)` expression appears in an `Aggregate`'s `group_expr` (and all leaves in the `Table` encode `path`'s string variant with `Encoding::Dictionary`, checked cheaply via `PageZero` metadata at planning time — no leaf reads!), emit that virtual column as Arrow `Dictionary(UInt32, Utf8)` directly from `DictBytes` (zero string expansion per row!) and insert `CAST(... AS Utf8)` **above** the `Aggregate` (over the handful of output groups, NOT millions of input rows!) so external callers still observe identical `Utf8` types!
- Safely fall back to `Utf8` if any leaf uses non-dictionary encoding, legacy overflow, `SharedData`, or if the column is passed to an expression that requires `Utf8` before aggregation.
- Add integration test in `crates/lsm-table/tests/schemaless_sql.rs` asserting `Dictionary(UInt32, Utf8)` pushdown in `EXPLAIN` and 100% exact parity against fallback.

### 3.2 Background Async Zero-Reparse L0→L1 Compaction (`crates/lsm-engine/src/schemaless/snapshot.rs`)
- Extend `SnapshotStore` (or add `LiveSchemalessEngine` in `snapshot.rs`, zero external deps) so that:
  - Foreground durable writer appends 1,000-doc commits (`WAL fsync` -> immutable `MemComponent` -> atomic `Arc<ComponentStack>` swap -> periodic flush at `8,000` buffered ops using shared `BlockCache` confiscation).
  - A dedicated **background compaction thread** wakes whenever on-disk L0 runs reach `l0_compaction_trigger` (e.g. `4` runs) and merges the older L0 runs (or L0 runs into the settled base/L1 run using `compact_with_options` zero-reparse compaction + shared `BlockCache` confiscation!), atomically swapping the compacted run into the `Arc<ComponentStack>` snapshot (while preserving any newer L0 runs or `MemComponent` commits that arrived concurrently during compaction — zero lost writes, zero reader stalls!).
  - Track exact telemetry: `flushes`, `compactions`, `peak_disk_runs`, `final_disk_runs`, `peak_confiscated_bytes`, `confiscated_after_bytes == 0`.
- Add concurrency unit test in `crates/lsm-engine/src/schemaless/tests.rs` verifying concurrent readers + live writer + background L0→L1 compaction preserve 100% exact document state, monotonic visibility, and `0 B` confiscated cache leak!

### 3.3 Live `ComponentStack` DataFusion Provider (`crates/lsm-table/src/schemaless_sql/`)
- Add **`LiveSchemalessTableProvider`** (wrapping an `Arc` handle to the live `SnapshotStore` / `Arc<ComponentStack>` provider) so every DataFusion SQL query snapshots the current `Arc<ComponentStack>` lock-free at scan start, supports **`JsonPathPushdownRule`** (`materialize_doc = false` + pushed predicates!), and projects reconciled live rows (`LazyBatched` skipping shadowed base leaves + projecting live `MemComponent` docs) directly into Arrow `RecordBatch`es!
- Add integration test in `crates/lsm-table/tests/schemaless_sql.rs` verifying live SQL queries see committed inserts, updates (shadowing base rows), and deletes (removing base rows) across `MemComponent` + flushed L0 runs + compacted L1 runs with 100% exact parity!

## 4. Three Full-Scale Multi-Core Benchmark Suites (`stage615` + `scripts/run_duckdb_stage6_15_sql.py`)

### Suite 1 — Multi-Client Concurrent DataFusion SQL Serving QPS (`docs/stage6.15-sql-concurrent-qps.csv`)
Across **all 3 settled `ASTRSC05-15K` corpora (`8.40M` docs)** at **`1 / 4 / 8` concurrent clients (`5.0 s` sustained warm, `1` query thread per client)**:
- **Bluesky 1M**: `SQ1` (testing new `Dictionary` pushdown!), `SQ3`, `SQ6`, `SQ7`, `SQ8` (Top-10 active posters)
- **`http_logs` 2.71M**: `HQ1`, `HQ3`, `HQ4`
- **`BGL` 4.75M**: `BQ1` (testing new `Dictionary` pushdown!), `BQ3`, `BQ4`
- Measure BOTH:
  - **`DataFusion-56-SQL` (full `ctx.sql(...)` per request — includes SQL parsing + logical/physical planning)**
  - **`DataFusion-56-Prepared` (reusing the compiled `Arc<dyn ExecutionPlan>` per client — measures pure Arrow execution serving QPS)**
- Also measure `SQ1` & `BQ1` 8T intra-query latency with the new `Dictionary(UInt32, Utf8)` pushdown to verify speedup vs Stage 6.14!
- Also run `SQ8` concurrent QPS on `DuckDB 2.0.1` (`Struct` & `JSON`) in `scripts/run_duckdb_stage6_15_sql.py` (reusing Stages 6.12 & 6.13 DuckDB QPS for the other 10 queries!).

### Suite 2 — Complex Relational SQL 8T Showdown vs `DuckDB 2.0.1` (`docs/stage6.15-relational-sql.csv`)
Run **4 complex relational SQL queries** at `1 / 4 / 8` threads (cold & warm, 3 pairs) on **BOTH `ASTRSC05-15K + DataFusion 56.0`** AND **`DuckDB 2.0.1` (`Struct` & `JSON`)**, asserting **100% exact result parity** across all 3 engines:
- **`RQ1` (Bluesky 1M — `HASH JOIN` + Filter + Weighted `GROUP BY`)**: Join `events` (943.7k) with a 15-row `collections_dim(collection, category, weight)` table (`social / engagement / moderation / profile / other`), `WHERE time_us >= 1732207132789926 GROUP BY category ORDER BY total_weight DESC, category ASC`.
- **`RQ2` (Bluesky 1M — Partitioned `WINDOW` Function `ROW_NUMBER()`)**: Top-3 most recent posts/events per `collection` using `ROW_NUMBER() OVER (PARTITION BY collection ORDER BY time_us DESC, pk ASC) <= 3` (returning exact `(collection, rn, time_us, did)` rows!).
- **`RQ3` (`http_logs` 2.71M — High-Cardinality `GROUP BY` + `HAVING` + `ORDER BY LIMIT 20`)**: `SELECT clientip, COUNT(*) AS reqs, SUM(size) AS total_bytes FROM events GROUP BY 1 HAVING SUM(size) > 10000000 ORDER BY total_bytes DESC, clientip ASC LIMIT 20`.
- **`RQ4` (`BGL` 4.75M — 4.75M-Row `HASH JOIN` + `COUNT(DISTINCT node)` + `HAVING`)**: Join 4.75M `events` with `severity_dim(level, severity_rank, alert_tier)` where `severity_rank >= 3`, `GROUP BY alert_tier, component HAVING COUNT(*) >= 100 ORDER BY cnt DESC, component ASC`.

### Suite 3 — Live Multi-Core Mixed HTAP SQL Storm (`10.0 s`: `4` Concurrent Readers + `1` Durable `1k-doc` Writer) (`docs/stage6.15-live-htap-sql.csv`)
Starting from the settled `943,687`-doc Bluesky `ASTRSC05-15K` snapshot, run 3 configurations for `10.0 s` each (comparing against Stage 6.12's `No-Compaction` `36.1 QPS` & `Tantivy-MultiSeg` `2,700 docs/s / 703.4 QPS`):
1. **`ASTRSC05-15K-NoCompact` (Native `LazyBatched`)**: control baseline (matches Stage 6.12)
2. **`ASTRSC05-15K-BgCompact` (Native `LazyBatched` + Async L0→L1 Zero-Reparse Compaction)**
3. **`ASTRSC05-15K-BgCompact-DataFusionSQL` (`4` Concurrent Live DataFusion 56.0 SQL Readers running `SQ1/SQ3/SQ6/SQ7` + `1` Durable Writer + Async L0→L1 Compaction!)**
- Verify post-storm reopened live document count, latest SQL answers, sampled updated/inserted/deleted PKs, and `confiscated_after_bytes == 0`!

## 5. Verification & Deliverables
1. Run `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace`.
2. Build & run `target/release/lsm-schemaless-bench stage615 bench-data/jsonbench-run bench-data/stage6-work`.
3. Run `scripts/run_duckdb_stage6_15_sql.py` using the cached `duckdb==2.0.1` interpreter to execute DuckDB 2.0.1 (`Struct` & `JSON`) on Suite 2 (`RQ1–RQ4`) + `SQ8` concurrent QPS, verify 100% exact parity, merge CSVs, and write **`docs/stage6.15-full-sql-htap-raw-report.md`**.
4. Clean CSVs + raw report:
   - `docs/stage6.15-sql-concurrent-qps.csv`
   - `docs/stage6.15-relational-sql.csv`
   - `docs/stage6.15-live-htap-sql.csv`
   - `docs/stage6.15-full-sql-htap-raw-report.md`
