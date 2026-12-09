# SPEC-STAGE6.17: Grand Multi-Client Live HTAP & Full-SQL E2E Showdown (`ASTRSC05 MOW + DataFusion 56.0` vs. `Tantivy 0.27.0` vs. `DuckDB 2.0.1`)

## 1. Objective

With Stage 6.16's Merge-on-Write (`MutableBitmap`) live HTAP engine in place, **Stage 6.17** runs a comprehensive, apples-to-apples **Multi-Client End-to-End Showdown** across **all 3 real-world corpora (`8,400,396` live docs: Bluesky 1M + `http_logs` 2.71M + `BGL` 4.75M)** and **all 5 competing engines**:
1. **`ASTRSC05-15K-MOW`** (Native Rust schemaless MOW)
2. **`ASTRSC05-15K-MOW-DataFusionPrepared`** (Apache DataFusion 56.0 live SQL with `JsonPathPushdownRule`, MOW, live `Dictionary(UInt32, Utf8)` `GROUP BY`, and `reset_state()` plan reuse)
3. **`Tantivy-0.27.0-JSON-MultiSeg`** (live Lucene-style Rust search engine with `writer.commit()` + `reader.reload()`)
4. **`DuckDB-2.0.1-Struct`** (static pre-shredded columnar SQL engine with concurrent cursors & durable `COMMIT`)
5. **`DuckDB-2.0.1-JSON`** (schemaless JSON SQL engine with concurrent cursors & durable `COMMIT`)

---

## 2. Hard Constraints (Non-Negotiable)

1. **Zero new external dependencies** in `crates/lsm-engine/Cargo.toml`; zero wire-format changes to `ASTRSC01–05`.
2. **Never mutate settled databases or source datasets**:
   - NEVER modify `bench-data/jsonbench-run/`, `bench-data/logbench/`, or the settled DBs inside `stage612-latest` / `stage613-latest`.
   - For `ASTRSC05`, pass the settled `.amax` as read-only `base` into `SnapshotStore` with a fresh working directory under `bench-data/stage6-work/stage617-<ts>/`.
   - For `Tantivy` and `DuckDB`, copy the settled index / `.duckdb` file into a fresh subdirectory under `stage617-<ts>/` before running any live HTAP mutations.
3. **100% Exact Verification**:
   - Every `ASTRSC05` live HTAP read observation MUST be checked against the independent replay ledger at its pinned generation (`verified_reads`).
   - Every `Tantivy` and `DuckDB` live HTAP run MUST replay the **exact same deterministic mutation stream** exported by Rust and verify final live document count and final query answers after all commits finish.
   - Every Suite B relational SQL sample MUST verify 100% exact ordered result parity across DataFusion 56.0, DuckDB-Struct, and DuckDB-JSON.
4. **Strict Hygiene**:
   - `cargo clippy --workspace --all-targets -- -D warnings` = 0 warnings; `cargo test --workspace` = 100% pass.
   - Zero work identifiers or absolute user home paths in repo files.
   - Use `uv run --offline --with 'duckdb==2.0.1'` when running Python DuckDB benchmarks.

---

## 3. Benchmark Suites

### Suite A — Bluesky 1M Live Multi-Client HTAP Scaling (`4R + 1W` AND `8R + 1W`, `10.0 s` each)
- **Workload A1 (5-Engine Common Mix: `{SQ1, SQ3, SQ6, SQ7, SQ8}`)**:
  - `SQ1`: `GROUP BY collection`
  - `SQ3`: `time_us >= T_recent AND text <> ''`
  - `SQ6`: `UNNEST(facets[].features[].$type)` count
  - `SQ7`: `Union(Object, Str)` type count on `subject`
  - `SQ8`: `WHERE time_us >= T_recent AND collection = 'app.bsky.feed.post' GROUP BY did ORDER BY c DESC, did ASC LIMIT 10` (Top-10 active posters!)
  - Writer: `1,000` mutations per durable commit (`500` updates, `375` inserts, `125` deletes), `FLUSH_AT = 8,000`, `trigger = 4` (for `ASTRSC05`).
  - Run at **BOTH `4R + 1W` AND `8R + 1W`** (`10.0 s` each) on ALL 5 engines:
    1. `ASTRSC05-15K-MOW` (Native Rust — implement native `SQ8` helper on `ComponentStack` if not already present, exact-verified against SQL!)
    2. `ASTRSC05-15K-MOW-DataFusionPrepared` (DataFusion 56.0 SQL)
    3. `Tantivy-0.27.0-JSON-MultiSeg` (implement `SQ8` on Tantivy using `time_us` fast field + `collection` + `did` fast field / doc scan, exact-verified!)
    4. `DuckDB-2.0.1-Struct` (concurrent cursors on copied DB, durable transactional `COMMIT` per 1,000-op batch)
    5. `DuckDB-2.0.1-JSON` (concurrent cursors on copied DB, durable transactional `COMMIT` per 1,000-op batch)
- **Workload A2 (Live Relational SQL HTAP Mix: `{SQ1, SQ3, SQ6, SQ7, SQ8, RQ1}` including live `HASH JOIN`!)**:
  - `RQ1`: `HASH JOIN` live `events` with the 15-row `collections` dimension table + recent `time_us` filter + `SUM(weight)` by `category`!
  - Run at **`4R + 1W` (`10.0 s`)** on the 3 SQL engines:
    1. `ASTRSC05-15K-MOW-DataFusionPrepared`
    2. `DuckDB-2.0.1-Struct`
    3. `DuckDB-2.0.1-JSON`
    *(Tantivy honestly noted as `N/A — no SQL HASH JOIN`.)*
- **Output**: `docs/stage6.17-live-htap-scaling.csv`
  Columns: `workload,readers,engine,reader_mode,duration_s,read_requests,read_qps,read_p50_ms,read_p95_ms,read_p99_ms,commits,write_docs_per_s,commit_p50_ms,commit_p95_ms,commit_p99_ms,final_docs,verified_reads,confiscated_after_bytes`

### Suite B — Multi-Client Concurrent Complex Relational SQL Serving (`1 / 4 / 8` Clients, `5.0 s` Warm, 1 Thread/Client, All 3 Corpora `8.40M` Docs)
- Queries (identical to Stage 6.15, 100% exact ordered parity):
  - **`RQ1`** (Bluesky 1M): `HASH JOIN` 15-row dim + time filter + weighted agg
  - **`RQ2`** (Bluesky 1M): `ROW_NUMBER() OVER (PARTITION BY collection ORDER BY time_us DESC, pk ASC)` Top-3 per collection
  - **`RQ3`** (`http_logs` 2.71M): `GROUP BY clientip HAVING SUM(size) > 10MB ORDER BY total_bytes DESC, clientip ASC LIMIT 20`
  - **`RQ4`** (`BGL` 4.75M): `HASH JOIN` severity dim + `COUNT(DISTINCT node)` + `HAVING COUNT(*) >= 100`
- Engines:
  1. `DataFusion-56-Prepared` (over settled `ASTRSC05-15K`)
  2. `DuckDB-2.0.1-Struct` (concurrent read-only connections, `threads=1` per client)
  3. `DuckDB-2.0.1-JSON` (concurrent read-only connections, `threads=1` per client)
- **Output**: `docs/stage6.17-relational-concurrent-qps.csv`
  Columns: `corpus,query,engine,clients,duration_s,requests,qps,p50_ms,p95_ms,p99_ms,scaling_vs_1c`

### Suite C — Multi-Corpus Live HTAP (`http_logs` 2.71M & `BGL` 4.75M, `5.0 s`, `4R + 1W`)
- Realistic streaming observability workload (`1,000` mutations per durable commit: **`800` new streaming log appends + `150` enrichment updates + `50` redaction deletes**):
  - **`http_logs` (2,708,746 base docs)**: rotating `{HQ1, HQ3, HQ4}`
    - `HQ1`: `GROUP BY status` + `SUM(size)`
    - `HQ3`: recent 1-hour window `SUM(size)` (including newly appended logs whose timestamps continue chronologically!)
    - `HQ4`: `status = 404` `SUM(size)`
  - **`BGL` (4,747,963 base docs)**: rotating `{BQ1, BQ3, BQ4}`
    - `BQ1`: `GROUP BY level`
    - `BQ3`: recent 7-day window `GROUP BY level` (including newly appended logs!)
    - `BQ4`: `level = 'FATAL'` `GROUP BY component`
- All **5** engines:
  1. `ASTRSC05-15K-MOW` (Native Rust)
  2. `ASTRSC05-15K-MOW-DataFusionPrepared` (DataFusion 56.0 SQL)
  3. `Tantivy-0.27.0-JSON-MultiSeg`
  4. `DuckDB-2.0.1-Struct`
  5. `DuckDB-2.0.1-JSON`
- **Output**: `docs/stage6.17-multicorpus-live-htap.csv`
  Columns: `corpus,readers,engine,reader_mode,duration_s,read_requests,read_qps,read_p50_ms,read_p95_ms,read_p99_ms,commits,write_docs_per_s,commit_p50_ms,commit_p95_ms,commit_p99_ms,final_docs,verified_reads,confiscated_after_bytes`

---

## 4. Implementation & Execution Flow

1. **Rust Benchmark Subcommand (`stage617`)** in `crates/lsm-schemaless-bench/src/stage617/`:
   - Runs `ASTRSC05-15K-MOW` (Native), `ASTRSC05-15K-MOW-DataFusionPrepared`, and `Tantivy-0.27.0-JSON-MultiSeg` for Suite A (`4R+1W`, `8R+1W`, and `A2` live relational SQL), Suite B (`1/4/8` concurrent clients on `RQ1–RQ4`), and Suite C (`http_logs` 2.71M & `BGL` 4.75M `4R+1W`).
   - Exports deterministic mutation batch streams + oracle expectations into `bench-data/stage6-work/stage617-latest/` so the Python DuckDB runner replays the exact same commits and verifies exact answers.
   - Saves Rust CSV results into `stage617-latest/` and writes a `stage617-latest` pointer file.
2. **Python DuckDB 2.0.1 Driver & Aggregator** (`scripts/run_duckdb_stage6_17_e2e.py`):
   - Reads `stage617-latest`, runs `DuckDB-2.0.1-Struct` and `DuckDB-2.0.1-JSON` for Suite A (`4R+1W`, `8R+1W`, `A2` live relational SQL), Suite B (`1/4/8` clients on `RQ1–RQ4`), and Suite C (`http_logs` & `BGL` `4R+1W`) on temporary copies of the settled DBs (cleaning up temp DB copies after verification so disk space stays lean!).
   - Note on DuckDB concurrency fairness: use one `duckdb.connect(copy_path, config={"threads": 1})` (or default DB with `threads=1` per reader cursor — verify that reader cursors run concurrently without throwing serialization errors; if DuckDB raises a transient transaction conflict or locks a reader briefly, measure and report the real observed behavior honestly, and never use `:memory:` or disable durability!).
   - Merges Rust + DuckDB verified results and writes:
     - `docs/stage6.17-live-htap-scaling.csv`
     - `docs/stage6.17-relational-concurrent-qps.csv`
     - `docs/stage6.17-multicorpus-live-htap.csv`
     - `docs/stage6.17-grand-multiclient-e2e-raw-report.md`
3. **Tests**:
   - Add unit test in `lsm-table/tests/schemaless_sql.rs` verifying live MOW `HASH JOIN` (`RQ1`-style join between `LiveSchemalessTableProvider` and an in-memory dimension `MemTable`) + `SQ8` Top-K stay 100% exact across commits, flushes, and compaction!
