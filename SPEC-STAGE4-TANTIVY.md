# SPEC-STAGE4-TANTIVY — Head-to-Head Showdown: `asterix-lsm` (PAX + MutableBitmap + Hybrid `.inv`) vs. `Tantivy` on Bluesky 1M

## Goal

Conduct an unbiased, apples-to-apples empirical benchmark comparing **`asterix-lsm`** (AsterixDB-inspired PAX LSM + Mutable Delete-Bitmap + User's 3-tier FST/Inline/FOR-Delta/Roaring `.inv` sidecars) head-to-head against **`Tantivy`** (Rust's flagship Lucene-class search engine) on the **exact same cached Bluesky 1M real dataset** (`bench-data/jsonbench-run`: 1,000,000 native events + 50,000 historical updates & deletes -> **943,687 live rows**).

The goal is NOT to strawman Tantivy, nor to hide `asterix-lsm`'s weaknesses. Configure Tantivy idiomatically at full strength (both **natural multi-segment** after real churn and **force-merged single-segment** peak ceiling!), keep **single-threaded query execution parity** (`1 thread` vs `1 thread`), and isolate BOTH:
1. **Pure Rust Engine API latency** (Tantivy `Searcher` vs. `asterix-lsm` `DB::query_inverted` / `BlueskyDataset` direct API, without DataFusion SQL planning overhead), AND
2. **End-to-End SQL latency** (`asterix-lsm` + DataFusion SQL) for reference.

---

## Non-Negotiable Fairness & Engineering Constraints

1. **Dedicated Benchmark Crate (`crates/lsm-tantivy-bench`)**: Add `tantivy` (latest stable release on crates.io, e.g. `0.22` / `0.24` / `0.25`) ONLY to a new workspace member `crates/lsm-tantivy-bench`. Keep `crates/lsm-engine` 100% untouched in dependencies (zero Arrow/DataFusion/Tantivy).
2. **Exact Tokenizer & Schema Equivalence**:
   - Register a custom Tantivy `Tokenizer` implementing the **exact same ASCII-lowercase `[a-z0-9]{2,64}` rule** as `crates/lsm-jsonbench/src/text.rs` (extracted from `$.commit.record.text` via the exact same streaming JSON extractor).
   - Tantivy schema:
     - `pk`: `STRING | STORED` (for `delete_term` on updates/deletes and exact sorted-PK parity verification)
     - `time_us`: `i64` with `INDEXED | FAST` (Tantivy's native columnar Fast Field for `RangeQuery` in `FTQ5`)
     - `text`: `TEXT` with custom tokenizer and **`IndexRecordOption::Basic`** (doc IDs only, matching our `.inv` — no unused frequency/position bloat!)
     - `raw_json`: `STORED` (real full `raw_json` payload retrieval so `AVG(LENGTH(raw_json))` fetches real stored JSON bytes, apples-to-apples with `asterix-lsm` reading PAX `raw_json`!)
   - **Important**: Do NOT cheat by precomputing `raw_json_len` into a fast field on Tantivy unless measured as an explicitly labeled separate sensitivity metric — the primary apples-to-apples metric MUST fetch `raw_json` and compute its length just like `asterix-lsm` does!
3. **100% Data & Query Parity Verification**:
   - Verify Tantivy's final live document count is **exact `943,687`** (matching `live-model.csv` on `pk`, `time_us`, and `raw_json`!).
   - Verify **every single query (`FTQ0`–`FTQ5`, both `count-only` and `payload-agg`)** matches `asterix-lsm` on **exact row count, exact integer `LENGTH(raw_json)` sum, and exact sorted matching `pk` list**!
4. **Strict Single-Threaded Query Execution**:
   - Tantivy MUST execute queries single-threaded (`Index::set_default_multithread_executor` NOT used; use single-threaded `Executor::single_thread()`).
   - `asterix-lsm` direct API & DataFusion MUST execute single-threaded (`target_partitions = 1`, `worker_threads = 1`).
5. **Cold vs. Warm Honesty**:
   - Measure **3 cold/warm pairs** per query and engine (cold clears `asterix-lsm` decoded block/chunk caches and opens a fresh Tantivy `IndexReader` / `Searcher`; OS page cache is shared across all engines, documented transparently).
   - Measure **both** `Tantivy-MultiSeg` (natural state after 1M replay + 50k updates/deletes with Tantivy's delete bitsets) AND `Tantivy-1Seg` (after force-merging to 1 segment — Tantivy's absolute query ceiling!).
6. **Zero Regressions & Zero Warnings**:
   - Do NOT modify any existing baseline CSV/report files from Stages 1–4.
   - Pass `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` BEFORE timing any benchmark.
7. **Git Isolation**: Commit cleanly on `main` using local git config (`kunli`). Do NOT `git push`.

---

## Four Benchmark Dimensions (`crates/lsm-tantivy-bench`)

Reuse `bench-data/jsonbench-run/{native.csv, churn.csv, live-model.csv, manifest.json}` and the exact 5 deterministic Bluesky tokens already established in Stage 4 (`docs/stage4-inverted-raw-report.md`):
- `FTQ0` (Negative lookup — non-existent UUID-like token `"zznotfound99999"` -> `0` rows)
- `FTQ1` (Inline `df=2`: `"00056"` -> `2` rows, sum `1,949`)
- `FTQ2` (Medium FOR-Delta: `"000"` -> `164` rows, sum `146,593`)
- `FTQ3` (Dense Roaring: `"edit"` -> `35,195` rows, sum `28,508,143`)
- `FTQ4` (Hybrid `AND`: `"edit"` AND `"100"` -> `134` rows, sum `115,722`)
- `FTQ5` (`OR` + Recent 30s `time_us >= 1732207132789926`: `"000"` OR `"100"` -> `209` rows, sum `180,834`)

### Benchmark 1 — Ingestion & Real-Time Mutation Comparison (1M Native Replay + 50k Historical Churn)
Compare **write & mutation architecture** honestly:
1. **1M Native Replay** (with real `create`/`update`/`delete` handled accurately — for Tantivy, updates/deletes issue `delete_term(pk)` before `add_document` when key is known live or unconditionally `delete_term` on update/delete; commit in 50k batches or single final commit, matching single-threaded writer `writer_with_num_threads(1, 64 << 20)` so writer memory is fair!):
   - Measure `ingest_ms`, `commit_merge_ms`, `total_ms`, `events_per_sec`, `segment_count`, and disk bytes (`total_bytes` + `inverted_only_bytes` + `docstore_bytes`).
2. **50,000 Historical Online Updates & Deletes**:
   - **Microbatch (`1,000 ops/commit`, 50 commits)** for BOTH `asterix-lsm` (with `.inv` enabled, `BlockFst + Hybrid3Tier`, 1k WAL group commit) AND `Tantivy` (`delete_term + add_document` + `commit()` every 1,000 ops, measuring total time, `ops/s`, `p50_ms`, `p99_ms`, resulting segment count & delete bitset overhead!).
   - **Single-op durable commit (`1 op/commit`)**:
     - For `asterix-lsm` (`.inv` enabled): run full 50,000 or 1,000-op sample (if 50k takes ~200s as before, running a timed 250-op durable single-commit benchmark on a fresh snapshot copy for BOTH `asterix-lsm` and `Tantivy` measures true durable `1 op/commit` `ops/s`, `p50`, `p99` cleanly in seconds without creating 50,000 Tantivy segments!). Document the exact sample count (`N = 250` durable single-op commits on the settled 956k-row DB) transparently for BOTH engines!
3. Emit `docs/stage4-tantivy-ingest.csv`.

### Benchmark 2 — Disk Footprint & Pure Inverted-Index Breakdown
Measure exact logical bytes on disk after replay + 50k microbatch churn (and after Tantivy force-merge to 1 segment):
- `asterix-lsm (BlockFst + Hybrid3Tier)`: total DB bytes, PAX `.sst` bytes, `.bmap` bytes, `pki` + `secondary_did` bytes, **pure `.inv` bytes (`fst + dct + pst`)**
- `asterix-lsm (DirectFst + Hybrid3Tier)`: same breakdown
- `Tantivy (Multi-Segment, post-churn)`: total index bytes, **pure inverted bytes (`.term` + `.idx` + `.pos` if any)**, `.store` (DocStore) bytes, `.fast` (Fast Fields) bytes, `.del` (delete bitset) bytes, segment count
- `Tantivy (1-Segment, force-merged)`: same breakdown
- Emit `docs/stage4-tantivy-footprint.csv`.

### Benchmark 3 — Pure Engine API Showdown: Count-Only vs. Payload Retrieval (`FTQ0`–`FTQ5`)
To separate **pure inverted-index traversal/intersection** from **payload (`raw_json`) retrieval**, run EVERY query `FTQ0`–`FTQ5` in TWO modes (3 cold/warm pairs each, strictly single-threaded):
1. **`count-only`** (NO `raw_json` fetch! Pure index lookup + boolean intersection + live-delete filtering + `time_us` filter):
   - `asterix-lsm DirectFst` (Direct Rust API `query_inverted` with empty projection `[]`)
   - `asterix-lsm BlockFst` (Direct Rust API `query_inverted` with empty projection `[]`)
   - `Tantivy-MultiSeg` (`Searcher::search(&query, &Count)`)
   - `Tantivy-1Seg` (`Searcher::search(&query, &Count)`)
2. **`payload-agg`** (Full `COUNT(*)` + `AVG(LENGTH(raw_json))` fetching real stored `raw_json` bytes!):
   - `asterix-lsm DirectFst` (Direct Rust API AND DataFusion SQL)
   - `asterix-lsm BlockFst` (Direct Rust API AND DataFusion SQL)
   - `Tantivy-MultiSeg` (`Searcher` collecting all matching `DocAddress` + `searcher.doc(addr)` reading `raw_json` from DocStore!)
   - `Tantivy-1Seg` (same on 1-segment force-merged index!)
- Emit `docs/stage4-tantivy-queries.csv`.

---

## Mandatory Anti-Slop Tests

Add integration tests in `crates/lsm-tantivy-bench`:
1. `tantivy_tokenizer_matches_asterix_lsm_verbatim`: tests edge cases (punctuation, Unicode, mixed case, 1-char & 65-char length cutoffs, numbers, Bluesky real text) asserting 100% identical token lists.
2. `tantivy_and_asterix_lsm_match_exact_results_after_updates_and_deletes`: builds both engines on a fixture with creates, updates (changing text & `time_us`), and deletes, and asserts **100% identical row counts, exact integer `raw_json` length sums, and exact sorted `pk` sets** across `FTQ0`–`FTQ5` (both `count-only` and `payload-agg`, multi-seg and force-merged)!

---

## Deliverables

- New workspace crate: `crates/lsm-tantivy-bench`
- CSVs:
  - `docs/stage4-tantivy-ingest.csv`
  - `docs/stage4-tantivy-footprint.csv`
  - `docs/stage4-tantivy-queries.csv`
- Raw report: `docs/stage4-tantivy-raw-report.md` (with host baseline, exact segment counts, per-file byte breakdown, full tables, and reproduction commands)
- Clean local commit on `main` as `kunli` (do NOT `git push`).
