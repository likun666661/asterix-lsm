# SPEC-STAGE6.16: Merge-on-Write (`MutableBitmap`) Schemaless Live HTAP (`ASTRSC05` + DataFusion 56.0)

## 1. Objective

Stage 6.15 proved that async zero-reparse L0→L1 compaction collapses uncompacted disk runs from `60 -> 3–4` while sustaining `46,200 mutations/s` durable writes (`17.1×` Tantivy) with `0 B` cache leak. However, live HTAP read throughput stayed at `~33–39 QPS` because `500` random updates per commit scatter across all `63` leaves of the `943.7k`-row `base` table, forcing Merge-on-Read (`LazyBatched`) to run a full ~1.05M-key `BinaryHeap` k-way merge on every query (`~100 ms/query`).

**Stage 6.16** upgrades live schemaless HTAP from **Merge-on-Read (MOR)** to **Merge-on-Write (MOW)** by fusing Chen Luo's Ch. 4 `MutableBitmap` + Algorithm 3 `SideFile` compaction concurrency (Stage 2 / Stage 2.6) directly into `ASTRSC05` `SnapshotStore`, `ComponentStack`, and `LiveSchemalessTableProvider`:
- **Zero k-way merge, zero `BinaryHeap`, zero `KeySeqBlock` reads on MOW queries.**
- **100% lock-free MVCC snapshot isolation**: readers pinned at generation `G` never see invalidations from commits `> G`, preserving strict generation-exactness across every concurrent read.
- **Full DataFusion 56.0 live SQL acceleration**: MOW direct leaf scanning + `PageZero - deleted_ordinals` summary for `SQ7` + live `Dictionary(UInt32, Utf8)` `GROUP BY` pushdown (`SQ1` / `SQ7`) + reused physical plan (`Prepared`) execution.

---

## 2. Hard Constraints (Non-Negotiable)

1. **Zero new external dependencies** in `crates/lsm-engine/Cargo.toml` (`lsm-engine` stays 100% Arrow/DataFusion-free).
2. **Zero wire-format changes** to `ASTRSC01–05` `.amax` files.
3. **Never mutate or write sidecars next to the shared external `base` `.amax` file**: all MOW checkpoints (`mow-*.bmap`) MUST live strictly inside `SnapshotStore`'s `root` directory.
4. **Keep MOR mode intact**: `SnapshotMode::Mor` preserves exact Stage 6.15 behavior so MOR vs MOW can be benchmarked apples-to-apples and existing tests remain green.
5. **Strict verification**:
   - `cargo clippy --workspace --all-targets -- -D warnings` = 0 warnings.
   - `cargo test --workspace` = 100% pass.
   - Zero work identifiers or absolute user home paths in repo files.

---

## 3. Architecture & Implementation Plan

### 3.1 Versioned Copy-on-Write MOW Bitmaps (`crates/lsm-engine/src/schemaless/`)

Create a clean, cohesive MOW bitmap abstraction (e.g., `crates/lsm-engine/src/schemaless/mow.rs` or inside `snapshot.rs`/`reconcile.rs`) with:

- **`LeafMask`** (immutable once published, copy-on-write on mutation):
  - `row_count: usize` (leaf's physical `row_count`)
  - `base_live_rows: usize` (leaf's `PageZero.live_rows`)
  - `words: Vec<u64>` (1 bit per physical ordinal in `0..row_count`; bit `1` means invalidated by a newer component; ONLY set on ordinals where `leaf.zero.is_live(ordinal)` is true so deleted counts are exact)
  - `deleted_live: usize` (exact count of set bits corresponding to physically live rows)
  - Lazy caches via `OnceLock`:
    - `live_ordinals: OnceLock<Vec<u16>>` (sorted surviving ordinals in `0..row_count`, computed on demand when a full-leaf scan needs `&[u16]`)
    - `deleted_ordinals: OnceLock<Vec<u16>>` (sorted invalidated live ordinals, computed on demand for `PageZero - deleted` fast paths such as `SQ7`)
  - Helper methods:
    - `live_rows(&self) -> usize` (`self.base_live_rows - self.deleted_live`)
    - `is_deleted(&self, ordinal: usize) -> bool`
    - `mark_deleted(&mut self, ordinal: usize) -> bool` (idempotent: only increments `deleted_live` and resets lazy caches when flipping `0 -> 1`)
    - `live_ordinals(&self, leaf: &Leaf) -> &[u16]` (populates `OnceLock` using `leaf.zero.is_live(ord) && !self.is_deleted(ord)`)
    - `deleted_ordinals(&self) -> &[u16]` (populates `OnceLock` via `trailing_zeros()` bit-word iteration)
  - Note: implementing `Clone` for `LeafMask` clones `row_count`, `base_live_rows`, `words`, `deleted_live`, and initializes fresh empty `OnceLock::new()` caches.

- **`TableBitmap`** (per-table CoW wrapper):
  - `leaves: Vec<Option<Arc<LeafMask>>>` (`None` means `0` MOW deletes on that leaf -> whole-leaf fast path when `leaf.zero.all_live()`!)
  - `new(table: &Table) -> Self` (all `None`)
  - `leaf(&self, index: usize) -> Option<&Arc<LeafMask>>`
  - `live_rows(&self, table: &Table) -> usize`
  - `mark_leaf_ordinals(&mut self, table: &Table, leaf_idx: usize, ordinals: &[usize])` (clones ONLY touched leaves via `Arc::make_mut` — `< 15 µs` across 63 leaves!)
  - `is_deleted(&self, leaf_idx: usize, ordinal: usize) -> bool`
  - Serialization/deserialization with CRC32 framing (`ASTRMW01` magic + checkpoint `generation` + per-table leaf row counts + compact leaf bitwords + CRC32) for durable `root/mow-{gen}.bmap` checkpoints.

### 3.2 `Table` & `Leaf` Physical Helpers (`crates/lsm-engine/src/schemaless/format.rs` & `projection.rs`)

1. **`Table::lookup_sorted_keys_physical(&self, sorted_keys: &[&[u8]]) -> Result<Vec<(usize, usize, LookupHit)>>`** (and `Leaf::lookup_sorted_keys_physical`):
   - Uses `KeySeqBlock::lookup_sorted_batch` (Stage 6.11 forward-only restart-point cursor).
   - Returns `(input_idx, leaf_idx, LookupHit { ordinal, seq, live: leaf.zero.is_live(ordinal) })` for physically live entries, ignoring transient `Table.bitmap` so MOW invalidation operates cleanly on physical runs.
   - Respects `min_key..=max_key` leaf pruning so keys outside a leaf's range (e.g., freshly inserted keys `> base.max_key()`) incur `0` `KeySeqBlock` work.
2. **`Leaf::page_zero_type_summary_with_deleted(&self, path: &[PathStep], deleted_ordinals: &[u16]) -> Option<PageZeroTypeSummary>`** (and `Leaf::count_union_variants_with_deleted(&self, path: &[PathStep], variants: &[VariantTag], deleted_ordinals: &[u16]) -> Result<Option<Vec<usize>>>`):
   - Returns `None` if `path.contains(&PathStep::Each)` or `self.zero.overflow_may_affect_value(path)` or `self.live_row_count() != self.zero.live_rows` (i.e. transient `Table.bitmap` has mutations).
   - If `deleted_ordinals.is_empty()`: returns `PageZero` counts directly in **O(1)** (`0 B` column reads!).
   - If `deleted_ordinals.len() <= self.zero.live_rows / 4` (sparse invalidation): starts from `PageZero.columns[id].present_count` for each variant and subtracts ONLY the variants present at `deleted_ordinals` (verifying `self.zero.is_live(ord)` and reading only the relevant cached typed variant columns)!
   - Otherwise returns `None` so caller falls back to normal surviving-row scan.

### 3.3 `SnapshotMode::{Mor, Mow}` in `SnapshotStore` & `ComponentSnapshot` (`snapshot.rs` & `reconcile.rs`)

1. **Snapshot Types**:
   - Add `#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)] pub enum SnapshotMode { #[default] Mor, Mow }`.
   - Extend `ComponentSnapshot`:
     - `pub generation: usize`
     - `pub mem: Option<Arc<MemComponent>>`
     - `pub tables: Vec<Arc<Table>>`
     - `pub mow_bitmaps: Option<Vec<Arc<TableBitmap>>>` (`Some` iff `SnapshotMode::Mow`, length == `tables.len()`)
   - Extend `ComponentStack<'a>`:
     - Carry `mow_bitmaps: Option<&'a [Arc<TableBitmap>]>` (with `ComponentStack::new` keeping `None` for backwards compatibility, and `ComponentStack::new_mow(mem, tables, bitmaps)` / `ComponentSnapshot::with_stack` wiring it automatically!).
     - Expose `pub fn is_mow(&self) -> bool`.
   - Add `SnapshotStore::open_with_mode(root, base, cache, options, flush_at, l0_compaction_trigger, mode)` (keep `SnapshotStore::open` delegating with `SnapshotMode::Mor` so existing callers need zero edits unless opting into MOW).

2. **MOW Invalidation Rule (Exact `seq` Semantics)**:
   - A newer component entry `(key, seq)` invalidates an older disk run's physically live entry `(leaf_idx, ordinal, entry_seq)` iff **`seq >= entry_seq`**.
   - Never invalidates if `seq < entry_seq` (protects against ABA / out-of-order replay).

3. **MOW `commit(&mut self, documents)` Path**:
   - Write WAL frame + `wal.sync_all()`.
   - Build deduped sorted key list `batch_keys: Vec<(&[u8], u64)>` (keeping highest `seq` per key in this commit).
   - **Off-lock probing**:
     - Lock `state` briefly: clone `(compaction_epoch, Arc::clone(&base), runs.iter().map(|r| (r.generation, Arc::clone(&r.table))).collect())`, release lock.
     - Run `lookup_sorted_keys_physical` against `base` and each run table OFF-LOCK, collecting `(target_gen_or_base, leaf_idx, ordinal)` where `mutation.seq >= hit.seq`.
   - Re-lock `state`:
     - If `state.compaction_epoch != probed_epoch` (rare: compaction swapped runs during the `< 1 ms` probe), re-probe any newly installed `L1` table not in the probed set.
     - Apply collected `(leaf_idx, ordinal)` invalidations to `state.base_bitmap` and each matching `run.bitmap` via CoW `Arc::make_mut` (`< 15 µs`).
     - If `state.compacting` is `Some(ref mut side_log)`, append `(key.to_vec(), seq)` for all keys in `batch_keys` to `side_log` (Chen Luo Alg. 3 `SideFile`!).
     - Update `self.pending` / `mem` and atomically `publish()` the new `ComponentSnapshot` (including `mow_bitmaps`).

4. **MOW `flush(&mut self, mem)` Path**:
   - Write `l0-{gen}.amax` off-lock (same as MOR, preserving versioned tombstones in `l0-{gen}.amax` for durable recovery).
   - Open `table`, create empty `Arc::new(TableBitmap::new(&table))`.
   - Lock `state`, append `Run { generation, level: 0, table, bitmap }`, snapshot `(base_bitmap + run bitmaps)` for checkpointing, `publish()` with `mem = None`, and release lock.
   - Persist CRC32-verified `root/mow-{gen}.bmap` atomically (`tmp` + `sync_all` + `rename`) and clean up older `mow-*.bmap` files; signal background compactor.

5. **MOW Background Compaction Path (`compact(&self, trigger)`)**:
   - Under `state.lock()`:
     - Count L0 runs (`runs.len() - l1`); if `< trigger`, return `Ok(false)`.
     - **Compact ALL current `state.runs`** (`inputs = state.runs[..]` — so ZERO newer disk runs exist at compaction start!).
     - Snapshot `initial_mem = self.live.snapshot().mem.clone()`.
     - Install `state.compacting = Some(Vec::new())` (`side_log`).
   - Off-lock:
     - Run zero-reparse `compact_with_options(&input_tables, &path, self.options.clone())?`.
     - Open `l1_new = Arc::new(Table::open(path, Some(Arc::clone(&self.cache)))?)`.
     - Create `mut l1_bitmap = TableBitmap::new(&l1_new)`.
     - Phase-1 side-log drain: lock `state` briefly to `std::mem::take` current `side_log` into `phase1_keys`, release lock.
     - Combine `initial_mem` keys + `phase1_keys`, sort/dedup (keeping max `seq` per key), probe `l1_new.lookup_sorted_keys_physical`, mark invalidated bits in `l1_bitmap` where `mutation.seq >= hit.seq`.
   - Final atomic install under `state.lock()`:
     - Drain any remaining keys appended to `state.compacting.take()` during Phase-1 probing; if non-empty, probe `l1_new.lookup_sorted_keys_physical` and mark in `l1_bitmap` (`mutation.seq >= hit.seq`).
     - Splice `state.runs[..inputs.len()]` with `Run { generation, level: 1, table: l1_new, bitmap: Arc::new(l1_bitmap) }`.
     - Increment `state.compaction_epoch += 1` and `state.stats.compactions += 1`.
     - Publish fresh `ComponentSnapshot` (`live.generation`, `live.mem`, updated `tables` & `mow_bitmaps`).
     - Snapshot checkpoint bitmaps for `flushed_gen`.
   - Off-lock:
     - Persist `root/mow-{flushed_gen}.bmap` atomically and unlink old compacted run files.

6. **MOW Crash Recovery & Reopen (`SnapshotStore::open_with_mode`)**:
   - Load `[base, runs...]` and replay `commits.wal` into `pending` (same as MOR).
   - Attempt to load CRC32-verified `root/mow-{flushed}.bmap` validating table count and per-leaf row counts:
     - If valid: restore `(base_bitmap, run bitmaps)` directly.
     - Otherwise (missing, corrupted, or stale after crash): deterministically rebuild `(base_bitmap, run bitmaps)` by iterating `i = 0..runs.len()` and invalidating `base` and `runs[0..i]` using `runs[i]`'s physical `(key, seq)` rows (sorted by PK).
   - Apply unflushed WAL `pending` (via `MemComponent`) against `[base, runs...]` using `seq >= hit.seq`.

7. **MOW Read Path in `ComponentStack` (`reconcile.rs`)**:
   - When `self.mow_bitmaps` is `Some(bitmaps)`:
     - **`live_row_count()`**: sum `bitmaps[r].live_rows(table)` across all disk runs + live count in `mem` (no `merge_keys()`!).
     - **`get_document(key)`**: check `mem` first (return `doc.value.clone()` immediately if key present — live or tombstone!); otherwise iterate `tables` from newest to oldest, checking `table.lookup_key(key)` -> if `hit.live && !bitmaps[r].is_deleted(leaf, hit.ordinal)` assemble and return `Some(doc)`; if tombstone (`!hit.live`), return `None` immediately (any older live version is already invalidated!).
     - **Analytical scans (`aggregate_str_counts`, `count_distinct_str`, `filter_int64_and_count_nonempty_str`, `count_rows_containing_str`, `count_union_variants`)**:
       - Visit live docs in `mem` (`doc.value.is_some()`).
       - For each `(table, bitmap)` and each `(leaf_idx, leaf)`:
         - If `bitmap.leaf(leaf_idx)` is `None`: whole leaf (`selected = None`, `disjoint_fast_leaves += 1`) — ZERO `KeySeqBlock` reads, ZERO `SelectionVector`!
         - If `mask.live_rows() == 0`: skip (`fully_shadowed_leaves += 1`, `0 B` column reads!).
         - For `Scan::Variants` (`SQ7`): try `leaf.count_union_variants_with_deleted(path, variants, mask.deleted_ordinals())?` first!
         - For `Scan::Filter` (`SQ3`): check `leaf.zero.may_contain_int(int_path, lo, hi)` FIRST before touching `mask.live_ordinals(leaf)`!
         - Otherwise call `scan.batch(leaf, Some(mask.live_ordinals(leaf)))`!
       - Populate `ReconcileStats` accurately (`total_disk_leaves`, `fully_shadowed_leaves`, `disjoint_fast_leaves`, `surviving_disk_rows`, `skipped_disk_rows`, `surviving_mem_rows`).

### 3.4 `LiveSchemalessTableProvider` MOW Fast Path & Live Dictionary Pushdown (`crates/lsm-table/src/schemaless_sql/`)

1. **`LiveWork::new` MOW Fast Path (`scan.rs`)**:
   - Branch on `snapshot.mow_bitmaps.as_ref()`:
     - **MOW**: do NOT call `lazy_selections()`! Build `leaves: Vec<(usize, usize)>` directly for every `(run, leaf)` with `live_rows > 0` in `< 1 µs`.
     - **MOR**: keep existing `lazy_selections()` path unchanged.
   - Update `DisplayAs` for `SchemalessScanExec`:
     - Show `leaves=live (MOW)` when the live store's current snapshot is MOW, and `leaves=live (LazyBatched)` when MOR.
2. **Zone-Map-First & `SQ7` Deleted-Subtraction in `ScanSource::read`**:
   - Pass `leaf_mask: Option<&Arc<LeafMask>>` (MOW) or `survivors: Option<&[u16]>` (MOR) into `read`.
   - `filter.may_match(leaf)` runs FIRST (before touching `leaf_mask.live_ordinals(leaf)`).
   - For `type_summary` (`SQ7`) with empty filters:
     - When MOW `leaf_mask` is `None`: call `leaf.page_zero_type_summary(&json.path)` (O(1), `0 B` reads!).
     - When MOW `leaf_mask` is `Some(mask)`: call `leaf.page_zero_type_summary_with_deleted(&json.path, mask.deleted_ordinals())` (inspects ONLY deleted ordinals!).
     - When MOR `survivors` is `None`: call `leaf.page_zero_type_summary(&json.path)` (never call `page_zero_type_summary` when MOR `survivors` is `Some(_)`!).
     - Emit `DictionaryArray<UInt32Type>` if `dictionary: true` on `JsonExtractKind::Type`, or `StringArray` otherwise.
3. **Enable `Dictionary(UInt32, Utf8)` Pushdown on `ScanInput::Live(_)` (`optimizer.rs` & `scan.rs`)**:
   - In `optimizer.rs`: allow dictionary `GROUP BY` projection for `ScanInput::Live(_)` on scalar `JsonExtractKind::Str` (e.g. `SQ1`) and `JsonExtractKind::Type` (e.g. `SQ7`) — inspecting `base` table's leaves (`snapshot.tables.first()`) for `has_string_dictionary` on `Str`, and always enabling for `Type` (at most 7 distinct JSON type strings!).
   - In `scan.rs`:
     - In `extract_dictionary`:
       - Fast zero-copy path when `column.values()` is `TypedValues::DictStrings(bytes)` (and when `column.row_offsets().is_empty()`, build non-null `UInt32Array::from_iter_values(rows.iter().map(|&row| bytes.codes()[usize::from(row)]))` without `column.range()` overhead!).
       - Graceful fallback via `StringDictionaryBuilder<UInt32Type>` when a delta leaf (e.g. small L0 run) used `FlatStrings` or `SharedData`, and in `read_mem` for `MemComponent` docs!
     - Keep `CAST(... AS Utf8)` hoisted above `Aggregate` so output schema is 100% identical to `Utf8`!

---

## 4. Verification & Test Suite

1. **`crates/lsm-engine/src/schemaless/tests.rs`**:
   - `mow_matches_mor_across_updates_deletes_aba_and_seq_order`: tests updates, inserts, deletes, delete→reinsert ABA, equal-`seq` precedence, and out-of-order `seq < entry_seq` guard; asserts 100% exact parity between `SnapshotMode::Mow` and `SnapshotMode::Mor` across `get_document`, `live_row_count`, `aggregate_str_counts`, `count_distinct_str`, `filter_int64_and_count_nonempty_str`, `count_rows_containing_str`, and `count_union_variants`, plus asserts `0` `KeySeqBlock` bytes read during MOW queries!
   - `mow_concurrent_readers_writer_and_bg_compaction_are_generation_exact`: 4 concurrent readers + 1 durable writer + async L0→L1 compaction (trigger = 2, flush_at = 20) over 200+ commits; asserts EVERY reader observation matches exact ledger at `snapshot.generation` (catching any snapshot isolation tear or compaction side-log race!), `compactions > 0`, `confiscated_after_bytes == 0`.
   - `mow_reopen_matches_with_and_without_bmap_checkpoint`: verifies both normal reopen (loads `mow-*.bmap`) and crash reopen after deleting `mow-*.bmap` (rebuilds bitmaps) produce identical `TableBitmap`s and exact live docs/aggregates, and verifies external `base` directory contains ZERO new sidecar files!
2. **`crates/lsm-table/tests/schemaless_sql.rs`**:
   - `live_sql_mow_uses_mow_and_dictionary_pushdown_across_compaction`: verifies `EXPLAIN` shows `live (MOW)`, `materialize_doc=false`, `Dictionary(UInt32, Utf8)` on `SQ1` & `SQ7` `GROUP BY`, `page_zero_type_summary=true` on `SQ7`, exact parity across commits, flushes, background compaction, prepared plan reuse (`reset_state`), and reopen!

---

## 5. Benchmark Suite (`stage616` in `crates/lsm-schemaless-bench`)

Add subcommand `target/release/lsm-schemaless-bench stage616 <source_data> <rust_work>` producing 3 artifacts:

### Suite 1 — 5-Way 10 s Live Mixed HTAP Showdown (`docs/stage6.16-mow-live-htap.csv`)
Identical Bluesky 1M settled base (`ASTRSC05-15K`), `10.0 s` window, `4` concurrent readers rotating `SQ1 / SQ3 / SQ6 / SQ7` + `1` durable 1k-doc WAL-`fsync` writer (`500` updates, `375` inserts, `125` deletes per commit, `FLUSH_AT = 8,000`, `trigger = 4`):
1. `ASTRSC05-15K-BgCompact-MOR` (Native `LazyBatched`)
2. `ASTRSC05-15K-BgCompact-MOR-DataFusionSQL` (DataFusion 56 SQL, per-query planning)
3. `ASTRSC05-15K-BgCompact-MOW` (Native MOW)
4. `ASTRSC05-15K-BgCompact-MOW-DataFusionSQL` (DataFusion 56 SQL MOW, per-query planning)
5. `ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared` (DataFusion 56 SQL MOW, reused `Arc<dyn ExecutionPlan>` per query via `reset_state()`!)

Metrics recorded per engine:
- `read_requests`, `read_qps`, `sq1_qps`, `sq3_qps`, `sq6_qps`, `sq7_qps`, `read_p50_ms`, `read_p95_ms`, `read_p99_ms`
- `commits`, `all_commits`, `write_docs_per_s`, `commit_p50_ms`, `commit_p95_ms`, `commit_p99_ms`
- `flushes`, `compactions`, `peak_disk_runs`, `final_disk_runs`, `peak_confiscated_bytes`, `confiscated_after_bytes` (`== 0`), `final_docs`, `checked_documents` (`192`), `verified_reads` (100% generation-exact!)
- Also verify in `MOW` runs that **reopen** (both with `.bmap` checkpoint and after removing `.bmap` checkpoint on a copy or final check) matches `final_docs` and all 4 SQL answers!

### Suite 2 — MOW Update-Ratio Sensitivity Sweep (`docs/stage6.16-mow-update-sweep.csv`)
Run `5.0 s` `4R + 1W` live HTAP storms on `ASTRSC05-15K-BgCompact-MOW` (Native) AND `ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared` across 4 update ratios (all `1,000` ops/commit WAL-fsync):
- `0%` updates (`1,000` inserts / `0` updates / `0` deletes — pure append)
- `20%` updates (`750` inserts / `200` updates / `50` deletes)
- `50%` updates (`375` inserts / `500` updates / `125` deletes — standard Bluesky churn)
- `100%` updates (`0` inserts / `800` updates / `200` deletes — pure in-place churn)

Every single read observation MUST be verified against the exact generation ledger!

### Raw Report (`docs/stage6.16-mow-htap-raw-report.md`)
Include:
- Hardware & engine metadata
- Suite 1 full 5-way comparison table (+ historical `Tantivy-0.27.0-JSON-MultiSeg` reference `703.4 QPS / 2,700 ops/s`)
- Per-query QPS breakdown (`SQ1 / SQ3 / SQ6 / SQ7`)
- Suite 2 update-ratio sweep table
- `EXPLAIN` plans for `LiveSchemalessTableProvider` MOW on `SQ1` and `SQ7` (showing `live (MOW)`, `Dictionary(UInt32, Utf8)`, `page_zero_type_summary=true`)
- Reproduction commands
