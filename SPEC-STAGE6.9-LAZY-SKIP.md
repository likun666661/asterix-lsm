# SPEC: Stage 6.9 — Multi-Component LSM Reconciliation with Lazy Batched Column Skip (Alkowaileet & Carey PVLDB 2022, §4.4)

## 1. Objective
Implement Section 4.4 of Alkowaileet & Carey (PVLDB 2022) — **unified row-major in-memory (`MemComponent`) + column-major on-disk (`Table` runs) LSM reconciliation with Lazy Batched Column Skip** — inside `crates/lsm-engine/src/schemaless/`, with **zero new external dependencies** and **zero on-disk format changes** (`ASTRSC01`–`ASTRSC04` unchanged).

When querying an uncompacted LSM-Tree containing an active in-memory row-major component plus multiple immutable on-disk AMAX components, eagerly advancing column iterators during k-way merge causes wasted column I/O, unnecessary LZ4 decompression, and cache thrashing for overridden/deleted records. Following §4.4, **Lazy Batched Column Skip** decouples key-only reconciliation from column evaluation:
1. Reconcile primary keys, sequences, tombstones, and `MutableBitmap` invalidations **key-only** first (with a **disjoint-leaf `0`-KeySeqBlock fast path** when a leaf's `[min_key, max_key]` does not overlap any other component and has no bitmap deletes!).
2. Produce a compact per-leaf surviving `SelectionVector: Vec<u16>`.
3. **Completely skip any leaf whose surviving `SelectionVector` is empty (`0 B` column page reads, `0` LZ4 decompressions, `0` column decodes!)**.
4. Evaluate projected columns in a **single batched vectorized pass per surviving leaf** (composing cleanly with Stage 6.6 predicate pushdown & late materialization!), and merge results seamlessly with surviving rows from the row-major in-memory `MemComponent`.

## 2. Core Engine Design (`crates/lsm-engine/src/schemaless/reconcile.rs`)

### 2.1 Multi-Component Types
1. **`MemComponent`**:
   - Immutable, PK-sorted in-memory row-major component built from `Vec<Document>` / `&[Document]` (deduplicating identical keys to highest `seq`, tombstone wins ties — matching `merge.rs` exact semantics!).
   - Supports `min_key()`, `max_key()`, `len()`, `lookup_key(key) -> Option<LookupHit>`, and direct row-major `JsonValue` evaluation.
2. **`ReconcileMode`**:
   - `LazyBatched` (default — Alkowaileet §4.4): Key-only k-way merge -> per-leaf surviving `SelectionVector` -> zero-I/O skip of fully shadowed leaves -> batched vectorized per-leaf column evaluation + disjoint-leaf `0`-KeySeqBlock fast path.
   - `EagerCursor` (control baseline for A/B ablation): Eagerly opens/decodes projected column pages for every disk leaf entered during the k-way merge as keys are reconciled row-by-row (producing 100% identical query results!).
3. **`ReconcileStats`**:
   - `total_disk_leaves: usize`
   - `fully_shadowed_leaves: usize` (leaves skipped with `0` column page reads!)
   - `disjoint_fast_leaves: usize` (leaves reconciled without reading `KeySeqBlock`!)
   - `surviving_disk_rows: usize`
   - `skipped_disk_rows: usize` (overridden, tombstoned, or bitmap-deleted disk rows)
   - `surviving_mem_rows: usize`
4. **`ComponentStack<'a>`**:
   - Constructed from `ComponentStack::new(mem: Option<&'a MemComponent>, tables: &'a [&'a Table])` (reconciling highest `seq` across `mem` and all `tables`, respecting every table's `MutableBitmap` snapshot and tombstones, tombstone wins ties on equal `seq`).
   - General-purpose query operations returning `(ResultValue, ReconcileStats)` under either `ReconcileMode::LazyBatched` or `ReconcileMode::EagerCursor`:
     - `aggregate_str_counts(path, include_missing_as_null, mode)` (`SQ1`, `SQ5`, `SQ6`),
     - `count_distinct_str(path, mode)` (`SQ2`, exact byte-slice deduplication via `ExactStringSet`),
     - `filter_int64_and_count_nonempty_str(int_path, lo, hi, str_path, mode)` (`SQ3`, composing reconciliation `SelectionVector` -> `filter_int64_selected` -> `count_nonempty_str_selected`!),
     - `count_rows_containing_str(path, needle, mode)` (`SQ4`),
     - `count_union_variants(path, variants, mode)` (`SQ7` — uses Page Zero `present_count` fast-path on disjoint fully-live leaves and exact per-row variant checks on partially shadowed leaves + `MemComponent`!),
     - `get_document(key)` (checks `MemComponent` and candidate disk leaves by `[min_key, max_key]`, picks highest `seq`, returns `None` if tombstone/bitmap-deleted!),
     - `assemble_all()` (100% lossless full-stack document reconstruction oracle).

### 2.2 Necessary Selected-Row Extensions on `Leaf` (`execute.rs`)
- Add clean `selected: Option<&[u16]>` support to `Leaf::filter_int64_selected(path, lo, hi, selected: Option<&[u16]>)`, `Leaf::visit_distinct_str_selected(path, selected: Option<&[u16]>, sink)`, and `Leaf::count_variant_selected(path, kind, selected: Option<&[u16]>)` (and keep existing `Leaf::filter_int64`, `visit_distinct_str`, `count_variant` calling them with `None` for 100% API compatibility!).
- Ensure ALL selected-row variants handle:
  - Empty `selected` -> `0 B` read immediate return,
  - Dense / sparse / 1D / 2D arrays, `DictStrings` & `FlatStrings`, `SharedData` spills, legacy `ASTRSC01` overflow, and `live_bits`!

## 3. Anti-Slop Verification Gates
Add rigorous tests in `crates/lsm-engine/src/schemaless/tests.rs`:
1. **Fully-Shadowed Leaf 0-Byte Column Read Test (Alkowaileet §4.4 Exact Invariant)**:
   - Write 2 leaves to Disk Run 0; override ALL keys of Leaf 0 in `MemComponent` (mix of updates + tombstones) while leaving Leaf 1 untouched; corrupt Leaf 0's on-disk column page bytes (or assert `leaf0.column_bytes_read(col) == 0`)!
   - Run `LazyBatched` across `aggregate_str_counts`, `count_distinct_str`, `filter_int64_and_count_nonempty_str`, `count_rows_containing_str`, `count_union_variants`:
     - Assert **`stats.fully_shadowed_leaves == 1`** AND **`leaf0.column_bytes_read(col) == 0` for every data column** (succeeds even with corrupt column page on Leaf 0!).
     - Assert `EagerCursor` on an uncorrupted copy returns the exact same answer while reading Leaf 0's column pages (`> 0` bytes)!
2. **Disjoint-Leaf 0-KeyBlock-Read Assertion**:
   - Stack with Run 0 `[0..100)` and Run 1 `[200..300)` (disjoint key ranges, no bitmap deletes) -> assert **`stats.disjoint_fast_leaves == 2`** and **`0 KeySeqBlock bytes`** read across the stack!
3. **Multi-Component Equivalence Oracle Test**:
   - 4-component heterogeneous stack (`MemComponent` + 3 `Table` runs with overlapping updates, `MutableBitmap` deletes, versioned tombstones, `Union(Object, Str)`, 1D/2D arrays, and `SharedData` spills under tight `max_dynamic_paths`):
   - Assert **`LazyBatched == EagerCursor == CompactedSingleRun`** on ALL 6 query operations AND `assemble_all()` matches `compact()` 100% via `JsonValue::semantic_eq`!

## 4. Empirical Benchmarks (`crates/lsm-schemaless-bench`)
Run **two same-session empirical benchmarks** comparing **`EagerCursor`** vs **`LazyBatched`** (`ASTRSC04`, single-threaded, 3 cold/warm pairs, 100% exact parity):

1. **Exp A — Uncompacted Live Bluesky 1M Multi-Component Stack (`16` Native Flushed Runs + `50,000` Historical Churn in `MemComponent`, `943,687` Live Docs)**:
   - Query the live uncompacted stack across ALL 7 queries **`SQ1`–`SQ7`** under `EagerCursor` vs `LazyBatched` (plus compare against the compacted single-file `ASTRSC04` baseline!).
   - Verify all 7 answers match the exact compacted Bluesky 1M ground truth (`943,687` live docs)!
   - Record wall time (cold/warm), `engine_page_bytes_read`, `key_seq_bytes_read`, `fully_shadowed_leaves`, `disjoint_fast_leaves`, and `skipped_disk_rows`!
2. **Exp B — Shadowing Ratio Sweep (Alkowaileet §4.4 Exact Trade-Off!)**:
   - Base Disk Run 0 (`50,000` Bluesky documents across 13 leaves at `4,096` rows/leaf) + Upper `MemComponent` (and also Disk Run 1 case) overriding:
     - **Contiguous Range Shadowing**: **`0%`, `25%`, `50%`, `75%`, `100%`** of base leaves (mix of upserts + tombstones);
     - **Uniform Scattered 50% Updates** (honest contrast where 50% of rows in *every* leaf are overridden, so `0` leaves are fully shadowed — testing CPU decode & skip benefit even without whole-leaf I/O skips!).
   - Measure `EagerCursor` vs `LazyBatched` across `SQ1`, `SQ3`, and `SQ6` (cold & warm wall ms, column bytes read, `fully_shadowed_leaves`, exact result parity)!

## 5. Artifacts & Hygiene
Produce clean CSVs and raw report:
- `docs/stage6.9-reconcile-bluesky.csv`
- `docs/stage6.9-shadowing-sweep.csv`
- `docs/stage6.9-lazy-skip-raw-report.md`

Ensure `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with zero warnings, verify `crates/lsm-engine/Cargo.toml` and `Cargo.lock` have zero new dependencies, clean up temporary work dirs under `bench-data/` (KEEP `bench-data/jsonbench-run/` and `bench-data/logbench/`!), verify `git config user.name` is `kunli`, and commit cleanly on `main` (do NOT `git push`).
