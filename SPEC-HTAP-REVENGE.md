# SPEC-HTAP-REVENGE — Columnar PAX LSM + Merge-Free Bitmap Scan + Shared WAL vs. DuckDB 2.0.1

## Goal

Upgrade `asterix-lsm` from a pure row-oriented LSM into a principled **HTAP Columnar PAX LSM** (inspired by Chen Luo's dissertation Sec. 3.2/3.5/3.7.3 & Apache AsterixDB Columnar LSM / Apache Doris Merge-on-Write Delete-Bitmap) and re-run the **exact same ClickHouse JSONBench Bluesky 1M + 50k historical mutations benchmark** head-to-head against both:
1. our existing `asterix-lsm v1` row-store baseline (`docs/jsonbench-lsm.csv`), and
2. `DuckDB v2.0.1` (`docs/jsonbench-duckdb.csv`, `duckdb-scan` & `duckdb-indexed`).

**Target outcome (strictly single-threaded `target_partitions = 1`, matching DuckDB `threads = 1`, zero query-specific cheating):**
- **Preserve `JQ3` & `JQ4` supremacy** over `duckdb-indexed` (`JQ3` ~1 ms cold / <1 ms warm; `JQ4` <0.4 ms cold / <0.25 ms warm, **0 primary block/stripe reads**).
- **Close the `JQ1` / `JQ2` full-scan gap by 20×–100×** (from `662 ms` / `617 ms` down into the low tens of milliseconds — targeting `< 15 ms` on `JQ1` and `< 80 ms` on `JQ2`).
- **Close the `JQ5` / `JQ6` / `JQ6-json` time-window gap by 10×–30×** (targeting `< 25 ms` on `JQ5`, `< 25 ms` on `JQ6`, `< 45 ms` on `JQ6-json` — beating `duckdb-scan` on `JQ6` & `JQ6-json`!).
- **Fix the 50k online mutation 3× `fsync` bottleneck**: cut single-op `fsync` count from 3 to 1 (authoritative primary WAL + crash-safe index reconciliation) AND add a `microbatch` (`1,000 ops/txn` group-commit WAL sync) mode matching DuckDB's exact evaluation matrix.

---

## Non-Negotiable Fairness & Engineering Constraints

1. **Zero Arrow/DataFusion dependency in `lsm-engine`**: `crates/lsm-engine` remains a clean, general-purpose Rust storage engine crate.
2. **Single-threaded SQL parity**: DataFusion MUST keep `target_partitions = 1` and `worker_threads = 1` (same as DuckDB `threads = 1`).
3. **General-purpose storage primitives only**: NO query-specific hardcoded caches, NO precomputed SQL answer tables, NO Bluesky-only shortcuts in `lsm-engine`. Every optimization must be a real, reusable database engine primitive.
4. **100% Data & SQL Equivalence**:
   - Reuse the exact deterministic dataset already generated in `bench-data/jsonbench-run/{native.csv, churn.csv, live-model.csv, manifest.json}` (do NOT alter or overwrite the DuckDB files or v1 `docs/jsonbench-*.csv` baseline files!).
   - Verify all **943,687 live rows** match `live-model.csv` field-for-field for BOTH `single` and `microbatch` LSM modes.
   - Verify all **7 SQL queries (`JQ1`–`JQ6` + `JQ6-json`)** match exact integer numerators/denominators on every cold and warm repetition.
5. **Cold-cache honesty**: Every cold run MUST clear all internal decoded caches (block caches, columnar stripe caches, dictionary caches) before timing. Warm runs immediately follow cold runs.
6. **Backward compatibility & zero regressions**:
   - All existing Stage 1 (`lsm-bench`), Stage 2 (`lsm-ch4-bench`, `lsm-table`), and `lsm-engine` tests MUST continue passing untouched.
   - Zero warnings under `cargo clippy --workspace --all-targets -- -D warnings`.
7. **Serial benchmark execution**: Run all tests, clippy, and release builds to completion BEFORE starting benchmark timing. Never run tests concurrently with benchmark timing.
8. **Git isolation**: Do NOT push to remote; commit cleanly on `main` using local git config (`kunli`). Do NOT commit `bench-data/` or large `.duckdb` files.

---

## Architecture — The 5 HTAP Pillars

### Pillar 1 — Columnar PAX SSTable Format + Merge-Free `MutableBitmap` Scan (`crates/lsm-engine`)

Design a clean, general-purpose **PAX Column-Group SSTable layout** (opt-in via `EngineConfig`, e.g., `columnar_schema: Option<ColumnarSchema>` or generic `ColumnSpec` describing fixed `i64`, low-cardinality dictionary bytes, and raw variable-length bytes, with a user-supplied encoder/splitter or fixed binary tuple format) while keeping the default row SSTable format 100% intact for Stage 1 & Stage 2:

1. **PAX Stripes inside each SSTable** (e.g., `4096` or `8192` entries per stripe, sorted by `pk`):
   - Each stripe stores separate contiguous column buffers:
     - `pk` column (for point lookups, range seeks, and compaction merge)
     - `seq_and_kind` metadata (64-bit sequence + tombstone flag; or live-mask bitset)
     - Each payload column in its own contiguous chunk:
       - `Int64` columns (e.g., `time_us`): contiguous little-endian `i64` array + **per-stripe `[min, max]` Zone Map**!
       - `DictBytes` columns (e.g., `collection`, `kind`, `operation`): per-stripe dictionary table + compact `u8`/`u16` code array (943k rows of `collection` = **< 1 MB total**!)
       - `Bytes` columns (e.g., `did`, `raw_json`): contiguous offsets (`u32`) + raw byte slab (so `raw_json` is completely isolated from hot metadata columns — **`JQ1`, `JQ2`, `JQ4` read ZERO bytes of `raw_json`!**)
   - Each stripe records exact `(file_offset, byte_len)` for every column in the SSTable footer/index, plus stripe-level `[min_pk, max_pk]` and `[min_filter, max_filter]`.
   - **Point lookups (`get` / `multi_get_batched` + `Stateful Cursor`)** still binary-search / exponential-search stripes by `pk`, read only the needed stripe(s) (with `did`-clustered Bluesky keys, all 150 rows of `JQ3` land in ~1–2 stripes!), and reconstruct only the requested columns or full row.
   - Keep **Blocked Bloom Filter** per SSTable so negative point lookups remain O(1).

2. **Merge-Free Columnar Scan via `MutableBitmap` Uniqueness Invariant (Merge-on-Write)**:
   - Because `MutableBitmap` marks every superseded disk entry `1` at write time (and Side-file transfers pending marks across concurrent compaction), **every non-tombstone disk SSTable entry with `bitmap[idx] == 0` is guaranteed to be unique and live** (modulo any in-flight MemTable/ImmMemTable entries, which also mark older disk entries `1` on write; if MemTable/ImmMemTable are non-empty, handle overlay cleanly without breaking uniqueness!).
   - Therefore, add a general-purpose **`DB::scan_columnar(...)`** API on `lsm-engine` that:
     - Takes a brief snapshot of `state` and immediately drops the lock (same lock-free discipline as `scan_filtered`).
     - Accepts:
       - `projected_columns: &[usize]` (e.g., only `[collection]` for `JQ1`!),
       - optional `filter_bounds: (Option<i64>, Option<i64>)` (for component-level + stripe-level Zone-Map pruning),
       - optional `eq_filters: &[(usize, &[u8])]` (for **dictionary-level stripe skipping & pre-materialization filtering**, e.g., `collection = 'app.bsky.feed.post'`, `kind = 'commit'`, `operation = 'create'`),
       - `fill_cache: bool` (**default `false` for analytical scans** to completely eliminate 256 MiB LRU cache thrashing!).
     - **Late Materialization inside each stripe**:
       1. Prune entire SSTables via component `RangeFilter` (`min/max(time_us)`).
       2. Prune individual PAX stripes via stripe `[min_time, max_time]` AND via `DictBytes` dictionary membership (if an equality filter value isn't in the stripe's dictionary, skip the entire stripe immediately with 0 column reads!).
       3. Load `MutableBitmap` slice for the stripe (`0` deleted entries in stripe -> fast path without bit checks!).
       4. Load ONLY the filter columns first (e.g., `time_us` contiguous `i64` + `collection` `u8` dict codes) to build a compact matching `selection: Vec<u32>` (row indices within the stripe).
       5. If `selection.is_empty()`, skip the stripe without touching any remaining columns (especially `raw_json`!).
       6. Load ONLY the requested projected payload columns for the surviving `selection` rows (and for `JQ1`, `collection` dict codes can be handed directly to the callback/Arrow builder with minimal copies — **ZERO `Vec<KeyValue>` allocation, ZERO `pk` reads, ZERO `raw_json` reads, ZERO k-way merge!**).
     - **Critical correctness check**: For any non-empty `MemTable` / `ImmMemTable`, merge/deduplicate the small in-memory layers against each other (latest seq wins, tombstones suppress older in-memory versions) while disk SSTables already had superseded entries marked `1` in `MutableBitmap`. Ensure `write_versioned` marks disk entries before inserting into MemTable (and handles ImmMemTable entries correctly if an ImmMemTable is still un-flushed when overwritten).

### Pillar 2 — Zero-Allocation Streaming JSON Path Extractor (`JQ6-json`)

In `crates/lsm-jsonbench/src/provider.rs`:
- Replace `serde_json::from_str::<serde_json::Value>()` in `json_get_str` with a **zero-allocation streaming JSON path extractor** (custom byte-level RFC 8259 JSON scanner that traverses `$.a.b.c` directly over `&[u8]`, skipping unmatched objects/arrays/strings/numbers without allocating any DOM tree, and only unescaping/returning the matched target string!).
- Add thorough unit tests verifying exact RFC 8259 equivalence against `serde_json` on escaped strings (`\"`, `\\`, `\uXXXX`, surrogate pairs), nested objects with duplicate-named keys at wrong depths, arrays, booleans, nulls, numbers, missing paths, and real Bluesky records.

### Pillar 3 — DataFusion Direct Columnar Bridge & Predicate Pushdown (`crates/lsm-jsonbench`)

Upgrade `BlueskyTableProvider` + `BlueskyScanExec`:
- Support pushing down equality predicates on `collection`, `kind`, and `operation` (in addition to `did` and `time_us`) as `TableProviderFilterPushDown::Exact` (or `Inexact` where appropriate) into `DB::scan_columnar`, enabling dictionary-level stripe skipping + late materialization!
- Build Arrow `RecordBatch`es **directly from columnar stripe chunks** (`StringArray` / `Int64Array` / `DictionaryArray` or zero-overhead `StringBuilder` pre-sized from stripe lengths) in streaming batches (e.g. 8192 rows) instead of materializing `Vec<KeyValue>`!
- Expose rich DataFusion physical metrics on the scan operator:
  - `primary_block_reads` / `column_bytes_read`
  - `components_pruned` / `components_total`
  - `stripes_pruned` / `stripes_total`
  - `bitmap_entries_skipped`
- Keep `BlueskySecondaryIndexExec` (`batched=true, stateful=true, index_only=true/false`) intact and verified on `JQ3` & `JQ4` (**0 primary stripe/block reads on `JQ4`**!).

### Pillar 4 — Authoritative Single-WAL Durability + `microbatch` Group Commit (`crates/lsm-jsonbench` & `crates/lsm-engine`)

Fix the 3× `fsync` bottleneck on 50k historical online mutations without weakening crash safety:
1. **`single` mode (`1 op/txn`)**:
   - `primary` runs with `sync_wal = true` (durable WAL barrier per commit).
   - `pki` and `secondary_did` run with `sync_wal = false` (buffered WAL), because `primary` is the single source of truth and `BlueskyDataset::open()` runs `reconcile_indexes()` on recovery!
   - Wait: make sure `reconcile_indexes()` on reopen is fast and 100% crash-safe even if `pki`/`secondary_did` lag behind `primary` (AND make sure `DATASET` marker or WAL dirty flag distinguishes clean shutdown vs crash, so clean reopen doesn't waste time reconciling when `close()` already flushed cleanly, while ANY unclean crash ALWAYS runs full `reconcile_indexes()`!).
2. **`microbatch` mode (`1,000 ops/txn` Group Commit)**:
   - Add a `DB::sync_wal()` method (or transactional batch apply with a single `sync_data()` at transaction commit) so `lsm-jsonbench` benchmarks BOTH:
     - `asterix-lsm-htap` (`single`, 1 op/txn, 1× WAL fsync)
     - `asterix-lsm-htap` (`microbatch`, 1,000 ops/txn, 1× WAL fsync per 1,000 ops)
   - Just like DuckDB, both modes start from independent copies of the same post-native-replay LSM database (`lsm-htap-native`)!
3. **Crash Safety Proof (Anti-Slop)**:
   - Add a **real child-process abrupt `exit()` crash test** (`htap_crash_recovery_reconciles_unflushed_indexes_and_columnar_bitmaps`) verifying that crashing after `primary` WAL sync (while `pki` and `secondary_did` have `sync_wal = false` and unflushed memtables) recovers **100% exact primary + PKI + secondary_did + MutableBitmap + columnar scan results** upon reopen!

### Pillar 5 — Comprehensive Anti-Slop Tests & Reproducible Benchmark Artifacts

#### Mandatory New Tests
1. `columnar_merge_free_scan_matches_reference_under_churn_and_compaction` (in `lsm-engine`): randomized state-machine test (creates, updates, deletes, mid-compaction Side-file marks, un-flushed MemTable + ImmMemTable overlays) asserting **100% row-for-row equivalence** between `scan_columnar` (with various projections, time bounds, equality filters, `fill_cache=false`) and ground-truth `BTreeMap`!
2. `streaming_json_extractor_matches_serde_json_edge_cases` (in `lsm-jsonbench`): verifies RFC 8259 correctness across escapes, unicode, nested shadow keys, arrays, numbers, nulls, and real Bluesky JSON.
3. `htap_crash_recovery_reconciles_unflushed_indexes_and_columnar_bitmaps` (in `lsm-jsonbench`): real child-process `std::process::exit` crash test verifying durable recovery of `primary` + `pki` + `secondary_did` + `.bmap` + SQL results.
4. `htap_sql_pushdowns_match_duckdb_and_skip_raw_json_on_narrow_queries` (in `lsm-jsonbench`): verifies `JQ1`–`JQ6` + `JQ6-json` exact results, `0` primary reads on `JQ4`, and `0` `raw_json` column bytes read on `JQ1`/`JQ2`!

#### Benchmark Execution & Output Artifacts
1. Run `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` FIRST and confirm 100% green.
2. Build release binary: `cargo build --release -p lsm-jsonbench`.
3. Run the HTAP benchmark serially on the existing `bench-data/jsonbench-run` directory (WITHOUT deleting or overwriting `lsm-results.json`, `duckdb-*.json`, or `docs/jsonbench-*.csv`!):
   - Native 1M replay -> `lsm-htap-native`
   - 50k historical mutations (`single`, 1 op/txn) + 3 cold/warm pairs of `JQ1`–`JQ6` + `JQ6-json` + `EXPLAIN ANALYZE` + **943,687-row exact match check against `live-model.csv`**
   - 50k historical mutations (`microbatch`, 1,000 ops/txn) + 3 cold/warm pairs of `JQ1`–`JQ6` + `JQ6-json` + `EXPLAIN ANALYZE` + **943,687-row exact match check against `live-model.csv`**
4. Write clean comparison artifacts (preserving v1 artifacts untouched!):
   - `docs/jsonbench-htap-lsm.csv`
   - `docs/jsonbench-htap-comparison.csv` (3-way comparison: `asterix-lsm v1` vs `asterix-lsm-htap v2` vs `duckdb-scan` & `duckdb-indexed`)
   - `docs/jsonbench-htap-raw-report.md` (with full tables, 3-way speedups, column bytes read, stripes/components pruned, and `EXPLAIN ANALYZE` plans)
5. Commit cleanly on `main` (do NOT push).
