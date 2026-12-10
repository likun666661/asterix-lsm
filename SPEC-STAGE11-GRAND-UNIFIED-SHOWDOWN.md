# SPEC-STAGE11-GRAND-UNIFIED-SHOWDOWN — The Ultimate Multi-Core 6-Engine Unified Showdown (`8.40M` Real Docs: Fully Armed `ASTRSC05 + .inv + .flt + MOW + DataFusion 56.0` vs. `Tantivy 0.27.0` vs. `DuckDB 2.0.1`)

## 1. Goal & Motivation

With Stages 6–10 complete, `asterix-lsm` is now **fully armed as a single unified engine** (`ASTRSC05-15K` + 3-Tier `.inv` full-text index + persistent `.flt` `BlockedBloom` & `SNARF` leaf filters + MOW `MutableBitmap` + Apache DataFusion 56.0 SQL).

**Stage 11** runs the definitive, multi-core, apples-to-apples **6-Engine Grand Showdown** across **ALL THREE real corpora (`8.40M` documents: `Bluesky 1M`, `http_logs 2.71M`, `BGL 4.75M`)** where **every engine builds ONE single unified table/index per corpus** and serves the **complete mixed workload spectrum** — high-cardinality point lookups, orthogonal numeric micro-ranges, rare & medium full-text queries, hybrid full-text + structured/time-window `GROUP BY`, full-table analytical `GROUP BY`, **8-client concurrent serving**, and **live multi-core HTAP (`4R+1W` across all 3 corpora + `8R+1W` on Bluesky)**!

---

## 2. Engines & Strict Fairness Rules

1. **`ASTRSC05-Unified-SQL`**: Single `ASTRSC05-15K` table with `.inv` + `.flt` (`SNARF` 14 bpk on timestamp + `BlockedBloom` 12 bpk on high-card string ID), served via DataFusion 56.0 SQL (`JsonPathPushdownRule`, dictionary `GROUP BY`, `leaf_filters=true`, `inverted_index=true`, MOW live snapshots).
2. **`ASTRSC05-Unified-Native`**: Exact same unified `ASTRSC05-15K + .inv + .flt + MOW` table via native Rust API.
3. **`Tantivy-0.27.0-Tokenized-MultiSeg`**: Fair tokenized Tantivy JSON index using the **exact same custom ASCII-alphanumeric `2..=64` lowercase tokenizer** on the text field + fast/stored fields, `8` ingestion threads (`NoMergePolicy` on static build; standard log merge policy on live HTAP).
4. **`Tantivy-0.27.0-Tokenized-1Seg`**: Merged single-segment tokenized Tantivy (`8` threads).
5. **`DuckDB-2.0.1-Struct`**: Static typed DuckDB 2.0.1 (`STRUCT`/typed columns, `threads=8` for intra-query & build; `1`-thread read-only connections for 8-client serving; exact serialized commit stream for live HTAP).
6. **`DuckDB-2.0.1-JSON`**: Schemaless `JSON` column DuckDB 2.0.1 (`threads=8`).

### Strict Exact-Parity Contract
- All engines load the **exact same settled documents** (`Bluesky`: `943,687` live rows; `http_logs`: `2,708,746` rows; `BGL`: `4,747,963` rows) and **exact same deterministic live mutation streams** exported as shared manifests in the run directory (`stage11-<ts>/manifest.json` + `ops-*.ndjson` + `oracle.json`).
- **Full-Text Tokenizer Parity for DuckDB**: Every full-text predicate on DuckDB uses exact ASCII-alphanumeric word-boundary regex (`regexp_matches(lower(col), '(^|[^a-z0-9])term([^a-z0-9]|$)')`) so DuckDB returns **100.000% identical document counts, sums, and groups** to `ASTRSC05 + .inv` and `Tantivy 0.27.0`!
- Every single query result (static, 8-client concurrent, and live generation-pinned HTAP) MUST pass `exact_parity = true` against the shared oracle; fail immediately on any mismatch!
- **Zero changes to `crates/lsm-engine/Cargo.toml`** (0 new external deps) and **never delete `bench-data/jsonbench-run/` or `bench-data/logbench/`**.

---

## 3. Unified 15-Query Workload Matrix (5 Archetypes × 3 Corpora)

### Bluesky 1M (`943,687` live rows; `.flt`: `SNARF(14)` on `$.time_us` + `BlockedBloom(12)` on `$.did`; `.inv`: `$.commit.record.text`)
- **`B1` (Point Hit+Miss)**: `WHERE json_get_str(_doc, '$.did') = '...'` → `COUNT(*), SUM(LENGTH(text))` (1 deterministic real hit DID + 1 miss DID, averaged per query)
- **`B2` (Orthogonal Range `R=500 µs`)**: `WHERE json_get_i64(_doc, '$.time_us') BETWEEN a AND b` → `COUNT(*)` (deterministic orthogonal micro-window where `ZoneMap` prunes 0%!)
- **`B3` (Rare Full-Text `df=2`)**: `WHERE json_has_token(_doc, '$.commit.record.text', '<df2_term>')` → `COUNT(*)`
- **`B4` (Hybrid Full-Text `AND` + `GROUP BY`)**: `WHERE json_has_all_tokens(_doc, '$.commit.record.text', 'thank you')` → `GROUP BY collection`
- **`B5` (Analytical `GROUP BY` TOP-10)**: `SELECT collection, COUNT(*) GROUP BY 1 ORDER BY 2 DESC, 1 ASC LIMIT 10`

### `http_logs` 2.71M (`2,708,746` rows; `.flt`: `BlockedBloom(12)` on `$.clientip` + `SNARF(14)` on `$.timestamp`; `.inv`: `$.request`)
- **`H1` (Point Hit+Miss)**: `WHERE json_get_str(_doc, '$.clientip') = '...'` → `COUNT(*), SUM(size)` (1 hit IP + 1 miss IP)
- **`H2` (Rare Full-Text `df=2`)**: `WHERE json_has_token(_doc, '$.request', 'saphoto3')` → `COUNT(*)`
- **`H3` (Medium Full-Text `df=498` + Metric Agg)**: `WHERE json_has_token(_doc, '$.request', 'concacaf')` → `COUNT(*), SUM(size)`
- **`H4` (Hybrid Full-Text + Time Window + `GROUP BY status`)**: `WHERE json_has_token(_doc, '$.request', 'html') AND timestamp >= 894221995 GROUP BY status` (`COUNT(*), SUM(size)`)
- **`H5` (Analytical `GROUP BY status`)**: `SELECT status, COUNT(*), SUM(size) GROUP BY 1 ORDER BY 1`

### `BGL` 4.75M (`4,747,963` rows; `.flt`: `BlockedBloom(12)` on `$.node` + `SNARF(14)` on `$.timestamp`; `.inv`: `$.message`)
- **`L1` (Point Hit+Miss)**: `WHERE json_get_str(_doc, '$.node') = '...'` → `COUNT(*), SUM(LENGTH(message))` (1 hit node + 1 miss node)
- **`L2` (Rare Full-Text `df=2`)**: `WHERE json_has_token(_doc, '$.message', '0x0639e2e0')` → `COUNT(*)`
- **`L3` (Hybrid Full-Text + `level='FATAL'` + `GROUP BY component`)**: `WHERE json_has_token(_doc, '$.message', 'machine') AND level = 'FATAL' GROUP BY component`
- **`L4` (Hybrid Full-Text + Time Window)**: `WHERE json_has_token(_doc, '$.message', 'error') AND timestamp >= 1135785605` → `COUNT(*)` (exercising Stage 10 `<=2`-leaf `.inv` bypass!)
- **`L5` (Analytical `GROUP BY level`)**: `SELECT level, COUNT(*) GROUP BY 1 ORDER BY 1`

---

## 4. Four Benchmark Suites & Output Artifacts (`docs/`)

### Rust Binary (`target/release/lsm-schemaless-bench stage11 <jsonbench_dir> <work_dir>`)
Exports run snapshot (`stage11-<ts>/` + `stage11-latest` pointer containing NDJSON sources, query specs, exact oracles, and deterministic live mutation logs) AND runs the 4 Rust engines (`ASTRSC05-Unified-SQL`, `ASTRSC05-Unified-Native`, `Tantivy-0.27.0-Tokenized-MultiSeg`, `Tantivy-0.27.0-Tokenized-1Seg`), writing:
1. **`docs/stage11-grand-footprint.csv`**:
   `corpus,engine,amax_mb,inv_mb,flt_mb,total_mb,build_8t_secs,build_8t_docs_per_s`
2. **`docs/stage11-grand-8t-latency.csv`**:
   `corpus,query,archetype,threads,mode,engine,median_ms,exact_parity` (`threads=8`, `mode=cold|warm`, median of 5 samples; `B1/H1/L1` average per statement of hit+miss pair).
3. **`docs/stage11-grand-8c-qps.csv`**:
   `corpus,engine,clients,duration_s,requests,qps,p50_ms,p95_ms,exact_parity` (`clients=8`, `duration_s=5`, each client cycles through all 5 corpus queries `{1..5}` continuously in 1T prepared mode — measuring **true multi-core unified mixed serving QPS**!).
4. **`docs/stage11-grand-live-htap.csv`**:
   `corpus,case,readers,writers,offered_ops_per_s,duration_s,engine,read_qps,read_p50_ms,read_p95_ms,write_ops_per_s,commit_p50_ms,verified_reads,exact_parity`
   - Cases:
     - `Bluesky-4R1W` (`4R+1W`, `10 s`, offered `6,400 ops/s`, 1,000-doc batches: `500` upd / `375` ins / `125` del, readers cycle `{B1, B2, B3, B4, B5}`)
     - `Bluesky-8R1W` (`8R+1W`, `10 s`, offered `6,400 ops/s`, readers cycle `{B1, B2, B3, B4, B5}`)
     - `HttpLogs-4R1W` (`4R+1W`, `5 s`, offered `8,000 ops/s`, 1,000-doc batches: `800` ins / `150` upd / `50` del, readers cycle `{H1, H2, H3, H4, H5}`)
     - `BGL-4R1W` (`4R+1W`, `5 s`, offered `8,000 ops/s`, 1,000-doc batches: `800` ins / `150` upd / `50` del, readers cycle `{L1, L2, L3, L4, L5}`)
   - Run for `ASTRSC05-Unified-MOW-SQL`, `ASTRSC05-Unified-MOW-Native`, and `Tantivy-0.27.0-Tokenized-MultiSeg` (note: Tantivy runs its own durable commits on the exact same mutation batches and verifies every read against its pinned generation!).

### DuckDB 2.0.1 Companion Script (`scripts/run_duckdb_stage11_grand.py`)
Reads `stage11-latest` (exact same corpora, query specs, oracles, and live mutation batches!), runs **`DuckDB-2.0.1-Struct`** and **`DuckDB-2.0.1-JSON`** across ALL 4 suites (with exact parity checks against `oracle.json` and generation-pinned live verification, `threads=8` for build & 8T latency, 8 parallel 1T read-only connections for 8-client QPS, and exact live HTAP reader+writer concurrency!), merges cleanly into the 4 CSVs (replacing any prior DuckDB rows idempotently so reruns never duplicate!), and refreshes **`docs/stage11-grand-showdown-raw-report.md`**.

### Publication Plotting Script (`scripts/plot_stage11_grand_figures.py`)
Generates two 300 DPI figures once all 6 engines are present in the 4 CSVs:
- **`docs/figures/fig60_stage11_grand_6engine_8t_and_footprint.png`**: Unified footprint + 8T ingest throughput + 15-query 8T warm latency heatmap/grouped comparison across all 6 engines!
- **`docs/figures/fig61_stage11_grand_8c_qps_and_live_htap.png`**: 8-client unified mixed QPS across all 3 corpora + Live HTAP (`4R+1W` & `8R+1W`) Read QPS vs. Durable Write Throughput scatter/bars across all 5 live engines!

---

## 5. Verification & Delivery Plan

1. Implement `crates/lsm-schemaless-bench/src/stage11/` + `scripts/run_duckdb_stage11_grand.py` + `scripts/plot_stage11_grand_figures.py` + small-fixture unit test verifying all 15 queries & live parity.
2. Pass `cargo clippy --offline --locked --workspace --all-targets -- -D warnings`, `cargo test --offline --locked --workspace`, and `cargo build --offline --locked --release -p lsm-schemaless-bench`.
3. Run on host:
   - `target/release/lsm-schemaless-bench stage11 bench-data/jsonbench-run bench-data/stage6-work`
   - `uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage11_grand.py`
   - `uv run --offline --with matplotlib --with numpy scripts/plot_stage11_grand_figures.py`
4. Visually inspect `fig60` & `fig61`, write Chinese deep-dive report `docs/stage11-grand-unified-showdown-report.md`, update `README.md`, audit privacy, commit cleanly, and push to `origin main`.
