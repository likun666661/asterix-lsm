# SPEC: Stage 6.5 — ClickHouse-Style 64-Bucket Binary Shared Data & Frequency-Ranked Top-K Path Promotion (`ASTRSC02`)

## 1. Objective
Solve the exact **schema-explosion storage & query cliff** uncovered in Stage 6 (`50k docs x 2,000 UUID keys`, `max_dynamic_paths = 256`: `1,356.00 MB` file blowup and `5,261 / 5,178 ms` `last_key` scan caused by a single monolithic row-major JSON `_overflow` column and first-come-first-served path admission) by implementing the two core mechanisms behind **ClickHouse's modern JSON type (`Advanced Shared Data` + `Frequent-Path Promotion`)** inside `crates/lsm-engine/src/schemaless/` — with **zero new external dependencies** in `crates/lsm-engine/Cargo.toml`!

## 2. Architecture (`ASTRSC02`, Backward-Compatible with `ASTRSC01`)

### 2.1 Zero-Overhead Fast Path When Overflow Is Empty
- On clean semi-structured datasets like **Bluesky 1M (`943,687` live docs, `0` overflow rows)**, write **`shared_bucket_count = 0`** in `PageZero` and emit **zero** Shared Data bucket pages.
- Result: **zero footprint or latency regression** on Bluesky 1M (`~195.85 MB`, `SQ1`–`SQ7` unchanged).

### 2.2 ClickHouse-Style 64-Bucket Path-Grouped Binary `SharedData`
Replace the monolithic row-major JSON `_overflow` column in `ASTRSC02` with **`SHARED_BUCKETS = 64`** independent LZ4-compressed binary buckets whenever a leaf has spilled entries:
1. **Deterministic Path Hashing**: Every spilled path `path: &[PathStep]` maps to `bucket_id = (xxh3_64(canonical_path_bytes) as usize) % SHARED_BUCKETS`.
2. **Page Zero Bucket Directory**: Only written when `shared_bucket_count > 0`; stores compact `(offset: u64, wire_size: u32, raw_size: u32, distinct_paths: u32)` per bucket plus the existing `OverflowIndex` bloom filter.
3. **Bucket Internal Layout (Path-Grouped Typed Binary — NO per-row path repetition, NO JSON text for typed cells!)**:
   - **Leaf-Bucket Path Dictionary**: Each distinct spilled `PathStep[]` in the bucket is stored **once** per bucket (completely eliminating the 256×/50,000× UUID string repetition that broke LZ4's 64 KiB sliding window in Stage 6!).
   - **Path Stream Directory**: Sorted by `(path_hash, path_id, variant_tag)` storing `(path_id, variant_tag, present_rows, entry_count, stream_offset, stream_len)` for binary-search lookup inside the decoded bucket.
   - **Contiguous Typed Binary Sub-Streams**: For each `(path_id, variant_tag)`:
     - Row ordinals encoded compactly (delta-varint `u32` over sorted `(row_ord, coords)`),
     - Array coordinates `coords` (only when `path` has `PathStep::Each` steps),
     - Compact typed binary values using our existing codecs (Delta+varint or LE `Int64`, `Float64`, 1-bit `Bool`, Dict/raw `Str`, `Number`, `Null`, `Object`, `Array(len)` — plus a compact binary fallback for any deeply nested spilled subtrees if needed, or fully shredded path-grouped cells for all primitives/containers so **every scalar path inside a spilled subtree is still path-grouped & typed**!).
   - **BlockCache Integration**: Each non-empty Shared Data bucket page is cached individually in the existing 16-shard decoded `BlockCache` (using distinct cache keys per `(leaf, bucket_id)`).
4. **Surgical Point-Path Projection on Spilled Paths**:
   - When `Leaf::project_variant(path, kind)` sees that `path` is not fully covered by typed columns and `overflow_index.may_affect(path, false)` is true:
     - Compute `bucket_id = shared_bucket(path)`.
     - Fetch **ONLY that 1 single bucket** (out of 64!) through `BlockCache`.
     - Binary-search the bucket's internal Path Stream Directory for `(path, kind)` and decode **ONLY that single path's typed slice**!
     - Never read the other 63 buckets and never scan unrelated keys inside the bucket!
5. **100% Lossless Reconstruction (`assemble`)**:
   - Reading all non-empty buckets for requested rows reconstructs every spilled field, empty `{}`/`[]`, duplicate object member, non-f64 exact decimal `Number`, nested array element, and `Union` variant with **100% `JsonValue::semantic_eq` fidelity**!

### 2.3 Frequency-Ranked Top-$K$ Path Promotion (Flush AND Zero-Reparse Compaction)
1. **Flush-Time Frequency Ranking (`PathPolicy::FrequencyRanked`, new default; keep `PathPolicy::ArrivalOrder` selectable for direct A/B ablation!)**:
   - Before shredding a leaf batch (`<= MAX_LEAF_ROWS`), run a fast in-memory frequency pass counting per-`(path, variant_tag)` document presence across the leaf batch.
   - Rank candidate columns by **`(doc_freq DESC, path_depth ASC, path_lex ASC, variant_tag ASC)`** and admit the top `max_dynamic_paths` columns into first-class Dremel typed columns (ensuring parent container markers needed for lossless semantics are accounted for cleanly within budget).
   - All remaining long-tail / one-off poison keys spill directly into the 64-Bucket Binary `SharedData`.
2. **Compaction-Time Zero-Reparse Bidirectional Promotion & Demotion (`merge.rs`)**:
   - When merging multiple heterogeneous source leaves into an output leaf:
     - Sum surviving-row frequencies across BOTH typed columns (from `PageZero` / selected rows) AND spilled paths (from `SharedData` bucket path directories) — **ZERO JSON text parsing or serialization!**
     - Select the global top `max_dynamic_paths` paths for the output leaf.
     - **Promote** hot paths directly from source `SharedData` buckets into output Dremel typed columns (typed cells -> typed Dremel column, zero JSON parse!).
     - **Demote** cold paths directly from source typed columns into output `SharedData` buckets (typed cells -> path-grouped binary bucket, zero JSON serialize!).
     - Assert **0 JSON text parse/serialize operations** during compaction (including promotion + demotion)!

## 3. Anti-Slop Verification Gates
Add/extend tests in `crates/lsm-engine/src/schemaless/tests.rs`:
1. **500-case `proptest` round-trip** with tight `max_dynamic_paths` (e.g., `4`–`16`) forcing heavy multi-bucket `SharedData` spilling across nested arrays, empty `{}`/`[]`, `null` vs `missing`, `Union(Object, Str)`, duplicate keys, and exact decimals -> 100% `JsonValue::semantic_eq`.
2. **1-of-64 Bucket Isolation Assertion**: On a 2,000-key leaf with `cap = 256`, assert that `project_variant` on a spilled key reads **at most 1 Shared Data bucket** and `< 1/20` of total Shared Data bytes (and `0` bytes on warm cache hit).
3. **Poison-Doc Frequency Promotion Test**: Doc #0 injects 300 one-off UUID keys; Docs #1..#255 contain 20 hot business keys. Under `cap = 64`:
   - `ArrivalOrder` starves all 20 hot business keys into overflow;
   - `FrequencyRanked` promotes **all 20 / 20** hot business keys into typed columns and relegates all 300 poison keys to `SharedData`!
4. **Cross-Run Zero-Reparse Compaction Promotion & Demotion Test**: Run 1 spills a hot key due to local noise; Run 2 has it typed -> compact -> verify output promotes the hot key to a first-class typed column, demotes cold keys to `SharedData`, executes **0 JSON parses/serializes**, and matches `compact_reassemble` 100% across all surviving rows (including `MutableBitmap` deletes and tombstones).
5. **Format Backward Compatibility**: Verify `Table::open` reads both `ASTRSC01` and `ASTRSC02` cleanly (or cleanly tests version framing).

## 4. Empirical Benchmarks (`crates/lsm-schemaless-bench`)
1. **Exp A — Schema-Explosion Revenge (`50,000 docs x 2,000 UUID keys`, `cap = 256` vs `cap = 4,096`)**:
   - Exact same synthetic workload as Stage 6 (`stress.rs`), directly comparing:
     - Stage 6 Baseline (`ASTRSC01` monolithic JSON `_overflow`: recorded `1,356.00 MB`, `5,261 / 5,178 ms` on `last_key`, `5.38 MB` Page Zero),
     - Stage 6.5 (`ASTRSC02` 64-Bucket Path-Grouped Binary `SharedData`: measure Page Zero MB, Total File MB, Build ms, `first_key` cold/warm ms & bytes, `last_key` cold/warm ms & bytes, 100% sum & lossless doc verification).
2. **Exp B — Realistic Poison-Doc + Zipfian Skew Ablation (`50,000 docs`, `cap = 256`)**:
   - Doc #0 has **500 one-off poison UUID keys**; Docs #1..#49,999 each have **50 hot business keys** (100% present) + ~20 Zipfian long-tail dynamic keys drawn from a 2,000-key pool.
   - Compare **`ArrivalOrder` (Naive FIFO)** vs **`FrequencyRanked + 64-Bucket SharedData`**:
     - Hot keys admitted as typed columns (`0/50` vs `50/50`!),
     - Page Zero MB & Total File MB,
     - Cold/Warm latency & bytes read on: (i) `hot_key` (`50k` rows), (ii) `mid_tail_key` (in SharedData), (iii) `poison_key` (`1` row in SharedData).
   - Also run a **Cross-Run Compaction Promotion** sub-experiment: flush small poisoned Run 1 + clean Runs 2..N -> compact -> verify hot keys promoted with **0 JSON parses** and measure compaction wall ms!
3. **Exp C — Bluesky 1M Non-Regression Verification**:
   - Re-run Bluesky 1M (`943,687` live docs) flush + compact + full `943,687`-doc `semantic_eq` verification + `SQ1`–`SQ7` (3 cold/warm pairs) on `ASTRSC02` to confirm zero footprint or query latency regression!

## 5. Artifacts & Hygiene
Produce clean CSVs and raw report:
- `docs/stage6.5-shared-data-ablation.csv`
- `docs/stage6.5-poison-skew.csv`
- `docs/stage6.5-bluesky-nonregression.csv`
- `docs/stage6.5-shared-data-raw-report.md`

Ensure `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with zero warnings, clean up temporary work dirs under `bench-data/` (KEEP `bench-data/jsonbench-run/` and `bench-data/logbench/`!), verify `git config user.name` is `kunli`, and commit cleanly on `main` (do NOT `git push`).
