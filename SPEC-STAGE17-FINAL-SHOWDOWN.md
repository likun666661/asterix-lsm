# Stage 17 Specification: 8.40M-Doc Grand Final Showdown — `ASTRSC06 (FastLanes + DICT_FSST12) + TPDE-JIT` vs `ASTRSC05` vs `Tantivy 0.27.0` vs `DuckDB 2.0.1`

## 1. Objective

Put the **final full-stack `asterix-lsm` engine** (`ASTRSC06` FastLanes 1024-lane + FSST12 + `DICT_FSST12` + German 4B Prefix + `.inv` FST/Roaring + `.flt` SNARF/BlockedBloom + DataFusion 56.0 + `TPDE-JIT` ARM64 NEON `MAP_JIT`) into an **apples-to-apples 4-engine stress showdown** on all **3 full local corpora (`8,400,396` real JSON documents!)** against:

1. **`ASTRSC05-Legacy-SQL`** (`ValueEncoding::Legacy` + `.inv` + `.flt` + DataFusion 56.0 Native)
2. **`ASTRSC06-TPDE-JIT`** (`ValueEncoding::FastLanes` + `.inv` + `.flt` + DataFusion 56.0 + `TPDE-JIT` `NeonSimd`)
3. **`Tantivy 0.27.0`** (`Tokenized-MultiSeg` with `FAST` fields for numeric/dict aggregations + tokenized inverted index for full-text/point/prefix!)
4. **`DuckDB 2.0.1`** (`DuckDB-Struct` typed columnar AND `DuckDB-JSON` schemaless JSON, run via `scripts/run_duckdb_stage17.py` on the exact same prepared NDJSON corpora!)

---

## 2. Full 8.40M-Doc Corpora

Reuse the exact existing `stage11::workload::Corpus` loaders at **FULL scale** (`leaf_rows = 15_000` for host, tiny `--fixture` mode for fast CI/unit test):
1. **`Bluesky`**: `943,687` real Bluesky firehose JSON docs
2. **`HttpLogs`**: `2,708,746` real NASA/HTTP JSON logs (`Corpus::HttpLogs.count()`)
3. **`BGL`**: `4,747,963` real BlueGene/L supercomputer logs

Total: **`8,400,396` real JSON documents**!

---

## 3. 5-Archetype Full-Spectrum Query Matrix (15 Real Queries Total)

Every single query MUST verify **100% exact numerical / count / group parity** (`exact_parity = true`, rel_tol `1e-9` for `f64`, exact for `i64`/`str`) across all contenders that execute it!

For each corpus, run 5 real queries covering the FULL database + search spectrum:

### Corpus 1 · `Bluesky` (`943,687` docs)
1. **`Q1-PointEq`** (`point-eq`): `SELECT COUNT(*) FROM events WHERE json_get_str(_doc, '$.did') = '<hot_did>'` (high-selectivity point lookup on 177K-distinct string column — hits `.flt` BlockedBloom + `DICT_FSST12` vs Tantivy FST vs DuckDB!)
2. **`Q2-RareText`** (`rare-text`): `SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.commit.record.text', '<rare_token>')` (full-text keyword search — hits `.inv` FST/Roaring vs Tantivy inverted index vs DuckDB!)
3. **`Q3-PrefixScan`** (`prefix-scan`): `SELECT COUNT(*) FROM events WHERE json_get_str(_doc, '$.did') LIKE '<did_prefix>%'` (unindexed prefix filter — hits `DICT_FSST12` + 4B German Prefix vs `ASTRSC05` vs Tantivy prefix query vs DuckDB!)
4. **`Q4-AnalyticalRollup`** (`analytical-rollup`): `BS3-SecBucketAgg` (`GROUP BY (time_us / 1000000)` + `COUNT`, `MIN`, `MAX`, `SUM(CAST(time_us - 1732200000000000 AS DOUBLE) * 0.000001)` — hits `ASTRSC06 FastLanes + TPDE-JIT` vs `ASTRSC05` vs Tantivy FastField manual aggregation vs DuckDB!)
5. **`Q5-HeavyCompute`** (`heavy-compute`): `BS1-PolyScore` (10-op `f64` polynomial scoring expression + `SUM`/`COUNT` — hits `ASTRSC06 FastLanes + TPDE-JIT` vs `ASTRSC05` vs Tantivy FastField scalar compute vs DuckDB!)

### Corpus 2 · `HttpLogs` (`2,708,746` docs)
1. **`Q1-PointEq`**: `SELECT COUNT(*) FROM events WHERE json_get_str(_doc, '$.clientip') = '<target_ip>'`
2. **`Q2-RareText`**: `SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.request', '<rare_token>')`
3. **`Q3-PrefixScan`**: `SELECT COUNT(*) FROM events WHERE json_get_str(_doc, '$.clientip') LIKE '<ip_prefix>%'`
4. **`Q4-AnalyticalRollup`**: `HL2-StatusRollup` (compound OR filter `(size > 256 AND status <> 304) OR status >= 500` + `GROUP BY status` + 6 computed aggregates `SUM(size)`, `SUM(kib)`, `SUM(weighted)`, `MIN`, `MAX`, `COUNT`!)
5. **`Q5-HeavyCompute`**: `HL1-SlaBilling` (3-branch `CASE WHEN` SLA billing + `NULLIF` div-by-zero + `SUM`/`COUNT`!)

### Corpus 3 · `BGL` (`4,747,963` docs)
1. **`Q1-PointEq`**: `SELECT COUNT(*) FROM events WHERE json_get_str(_doc, '$.node') = '<target_node>'`
2. **`Q2-RareText`**: `SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.message', '<rare_token>')`
3. **`Q3-PrefixScan`**: `SELECT COUNT(*) FROM events WHERE json_get_str(_doc, '$.message') LIKE '<msg_prefix>%'` (4.75M real log lines!)
4. **`Q4-AnalyticalRollup`**: `BGL3-HourRollup` (`GROUP BY (timestamp / 3600)` + `COUNT`, `MIN`, `MAX`, `SUM(ksec)` across 4.75M rows!)
5. **`Q5-HeavyCompute`**: `BGL1-DecayScore` (10-op decay polynomial + `SUM`/`COUNT` across 4.75M rows!)

*(Choose deterministic real query targets from the actual prepared corpus—never hardcoded missing values—and write a `stage17-manifest.json` with exact target tokens/prefixes/values AND exact ground-truth answers so `scripts/run_duckdb_stage17.py` executes the EXACT same 15 queries and asserts 100% parity!)*

---

## 4. Three Stress Dimensions & Output Artifacts

### CLI Subcommand (`lsm-schemaless-bench stage17`)
`lsm-schemaless-bench stage17 --source bench-data --work /tmp/asterix-stage17-work --out docs/stage17 [--fixture]`

1. **`docs/stage17/stage17-footprint.csv`**:
   - Columns: `corpus,rows,engine,amax_mb,inv_mb,flt_mb,total_mb,build_8t_s,build_8t_docs_per_s`
   - Covers `ASTRSC05-Legacy`, `ASTRSC06-TPDE-JIT`, `Tantivy-0.27.0-MultiSeg` (DuckDB rows appended by `scripts/run_duckdb_stage17.py`!).
2. **`docs/stage17/stage17-8t-latency.csv`**:
   - Columns: `corpus,rows,query,archetype,threads,cache_mode,engine,median_ms,p95_ms,verified`
   - Runs **8T** median/p95 across all 15 queries for:
     - `ASTRSC05-Legacy-SQL` (`warm` with decoded cache AND `cold_decode` without decoded cache)
     - `ASTRSC06-TPDE-JIT-SQL` (`warm` AND `cold_decode`)
     - `Tantivy-0.27.0-MultiSeg` (`warm` — native Tantivy multi-segment search & FastField executor!)
     - `DuckDB-2.0.1-Struct` & `DuckDB-2.0.1-JSON` (appended by `scripts/run_duckdb_stage17.py` at `SET threads = 8`!)
   - Remember to call `reset_plan_states()` on every DataFusion execution!
3. **`docs/stage17/stage17-8c-qps.csv`**:
   - Columns: `corpus,rows,clients,duration_s,engine,total_queries,qps,p50_ms,p95_ms,p99_ms,verified`
   - **8 concurrent client threads** running a balanced mixed workload (rotating all 5 query archetypes per client!) for `5.0s` per corpus (`0.3s` in `--fixture` mode), measuring sustained multi-client **QPS + p50/p95/p99** for:
     - `ASTRSC05-Legacy-SQL`
     - `ASTRSC06-TPDE-JIT-SQL`
     - `Tantivy-0.27.0-MultiSeg`
     - `DuckDB-2.0.1-Struct` (appended by `scripts/run_duckdb_stage17.py` using 8 concurrent DuckDB cursor threads on shared read-only connection!)
4. **`scripts/run_duckdb_stage17.py`**:
   - Reads `stage17-manifest.json` + prepared NDJSON files in `--work`, builds both `DuckDB-2.0.1-Struct` and `DuckDB-2.0.1-JSON` persistent `.duckdb` files (measuring footprint & build time), runs all 15 queries at `8T` verifying exact parity against the Rust ground truth, runs the 8-client concurrent mixed QPS stress test (`DuckDB-2.0.1-Struct`), and appends verified rows to `stage17-footprint.csv`, `stage17-8t-latency.csv`, and `stage17-8c-qps.csv`!
5. **`scripts/plot_stage17_final_figures.py`**:
   - Generates publication-quality 300-DPI figure `docs/figures/fig68_stage17_final_showdown.png` (3 clean panels: 8T Latency across 5 archetypes on 4.75M BGL & 2.71M HttpLogs, 8-Client Concurrent Mixed QPS across 3 corpora, and Disk Footprint + Build Throughput across all 4 engines).

---

## 5. Verification Requirements

1. Add `--fixture` multi-sample unit test `stage17::tests::stage17_fixture_showdown` verifying all 15 queries × all 3 Rust engines (`ASTRSC05`, `ASTRSC06+TPDE-JIT`, `Tantivy 0.27.0`) match bit-for-bit (`verified = true`) AND pass 8-client concurrent QPS without panics or deadlocks!
2. Smoke-test `scripts/run_duckdb_stage17.py` and `scripts/plot_stage17_final_figures.py` on the `--fixture` output using `uv run --offline --with 'duckdb==2.0.1' --with matplotlib --with numpy`.
3. Verify:
   - `cargo test -p lsm-schemaless-bench stage17`
   - `cargo clippy --workspace --all-targets -- -D warnings`
   - `RUSTFLAGS="-C target-cpu=native" cargo build --release -p lsm-schemaless-bench`
4. Do NOT touch `SPEC-STAGE15-LSM-SURVEY-ARENA-PART2.md` and do NOT run the full 8.40M-doc host benchmark inside Codex; I will run the full 8.40M-doc benchmark + DuckDB + plotting myself!
