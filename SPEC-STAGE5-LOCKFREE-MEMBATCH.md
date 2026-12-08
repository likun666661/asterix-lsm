# SPEC: Stage 5.6 — Lock-Free Indexed `Arc<MemBatch>` MemTable for Zero-Contention Mixed HTAP

## 1. Objective
Eliminate the exact mixed-HTAP read/write bottleneck exposed by Stage 5.5 Suite C (`crates/lsm-engine/src/db/columnar_scan.rs:188-223`), where concurrent readers held `inner.state.lock()` while deep-cloning the entire 64 MiB active `MemTable` + 250k-entry `state.pending: BTreeSet<u64>` and linearly re-tokenizing every active row on every inverted query (dropping mixed read QPS from `3,481 -> 49.8 QPS` and inflating write commit P50 from `4.0 -> 42.9 ms`).

Replace the monolithic cloned active MemTable scan path with **Immutable Indexed Micro-Batches (`Arc<MemBatch>`)** carrying:
1. **Lock-free atomic superseded bitmap (`deleted: Box<[AtomicU64]>`)** per batch — eliminating `state.pending.clone()` and deep entry cloning under `inner.state.lock()`.
2. **Prebuilt in-memory inverted index (`MemInverted`)** per batch — eliminating linear O(N) re-tokenization of active MemTable rows on `query_inverted`.
3. **Pre-split `ColumnChunk` columns (`Option<MemColumns>`)** + **per-batch `Zone` (Zone Map)** — eliminating per-read `schema.split()` / `Entry::clone()` and enabling O(1) time-window pruning on in-memory batches.
4. **Off-lock batch construction in `DB::write_batch`** — building the immutable `Arc<MemBatch>` (tokenization + PAX column split + Zone) **OUTSIDE** `inner.state.lock()`, so publishing a 1,000-row durable batch inside `state.lock()` only updates metadata pointers and pushes one `Arc<MemBatch>` in microseconds!

## 2. Exact Architecture Inside `crates/lsm-engine` (Zero New Dependencies!)
Keep `crates/lsm-engine` 100% free of Arrow/DataFusion/Tantivy dependencies (use only existing std/parking_lot/roaring/etc.).

### 2.1 `MemBatch` Struct (`crates/lsm-engine/src/memtable.rs` or `memtable/batch.rs`)
An immutable, `Arc`-shared micro-batch of entries (`1..=N` rows, typically 1,000 rows from `write_batch` or `<= 1,024` rows sealed from single-row staging):
- `entries: Vec<Entry>` — preserves exact `key`, `seq`, `value`, `filter` for point `get()`, `range()`, `flush()`, and crash recovery.
- `zone: Zone` — exact `[min_filter, max_filter]` across live rows (and `old_filter` if bitmap updates apply) so out-of-window scans prune the whole batch in O(1).
- `deleted: Box<[AtomicU64]>` — monotonic `0 -> 1` bitset (`entries.len().div_ceil(64)` words). Bit `slot` is set atomically (`fetch_or(..., Release)`) whenever a newer `Entry` with the same user key supersedes `(batch, slot)` in memory (or when a tombstone supersedes it).
  - Note: for `entries[slot].value.is_none()` (tombstone), its bit is treated as non-live in columnar scans (same as before).
  - **Snapshot Consistency**: Because `MemBatch` entries are immutable and new batches are appended strictly after earlier batches (with higher `seq`), a reader holding `Arc<MemBatch>` + a snapshot of its tiny `deleted` words (`Vec<u64>`, e.g., 16 words = 128 bytes for a 1,000-row batch!) plus `snapshot_seq: u64` sees a 100% atomic, lock-free point-in-time view!
  - Wait — what about an OLTP update that arrives *after* the reader captured `snapshot_seq` and sets a bit in `batch.deleted`? **CRITICAL CORRECTNESS INVARIANT**:
    - Because we snapshot `deleted: Vec<u64>` **inside `inner.state.lock()`** (copying only 128 bytes per 1,000-row batch = ~1–2 µs for 250 batches!), any update arriving *after* `state.lock()` is released cannot mutate the reader's captured `deleted: Vec<u64>` snapshot!
    - Therefore, readers observe the **EXACT** atomic snapshot at the instant `state.lock()` was released — **zero torn batches, zero lost rows, zero phantom rows**, even under concurrent OLTP updates/deletes AND streaming appends!
- `inverted: Option<MemInverted>` — built when `config.inverted_index.is_some()`:
  - `postings: HashMap<Box<str>, Vec<u32>>` mapping each unique token to sorted, deduplicated `slot: u32` indices of live rows (`entry.value.is_some()`).
  - `eval(&self, query: &InvertedQuery) -> Vec<u32>` supporting `Term`, `And`, `Or` via sorted `u32` slice intersection/union (zero allocations on empty/miss, O(1) hash lookup per term).
- `columns: Option<MemColumns>` — built when `config.columnar_schema.is_some()`:
  - Pre-split `Arc`-backed `ColumnChunk`s matching `ColumnarSchema` (plus `PRIMARY_KEY_COLUMN` / `SEQUENCE_COLUMN` if needed, or lazy fallback for PK/Seq while pre-splitting all schema payload columns!).
  - When `ColumnarScan` evaluates a `MemBatch`:
    1. Check `batch.zone.overlaps(bounds.0, bounds.1)` -> if false, prune entire batch in O(1)!
    2. Compute `selection: Vec<u32>`:
       - If `inverted` query is present: evaluate `batch.inverted.eval(query)` -> retain only slots where `entry.value.is_some()` and `deleted` snapshot bit is `0`!
       - Else: enumerate live slots where `entry.value.is_some()` and `deleted` snapshot bit is `0`!
    3. Apply `filter_bounds` on the pre-split `filter_column` (`Int64`) and `eq_filters` on pre-split columns (`DictBytes` / `Bytes`) directly on `selection`!
    4. Return `ColumnarBatch { selection, columns: projected_chunks }` by cloning `Arc`-backed `ColumnChunk`s — **ZERO `Entry::clone()`, ZERO `schema.split()`, ZERO re-tokenization!**
- `memory_size: usize` — accurate memory charge covering `entries`, `deleted`, `inverted`, and `columns`.

### 2.2 `MemTable` Structure & Single-Row Staging
- `MemTable` holds:
  - `batches: Vec<Arc<MemBatch>>` — immutable indexed micro-batches.
  - `staging: Vec<Entry>` + `staging_deleted: Vec<bool>` — small mutable staging buffer ONLY for single-row `insert()` calls (capped at **`1,024` entries** or **`256 KiB`**; automatically sealed into an immutable indexed `Arc<MemBatch>` upon reaching the cap!).
  - `index: BTreeMap<Vec<u8>, Vec<MemLocation>>` (where `MemLocation` points to either `(Batch(batch_idx), slot)` or `Staging(slot)`) so `get(key)` and `range(start, end)` remain 100% exact and fast, AND superseding an old key in memory locates its previous `(batch_idx, slot)` in O(log N) and calls `batches[batch_idx].mark_deleted(slot)`!
  - `bytes`, `min_seq`, `max_seq`, `zone`, `len` preserved identically.
- **Cross-MemTable Superseding (Active superseding Immutable)**:
  - Note: in `State`, `locations` (when `bitmap_concurrency.is_some()`) already tracks where the live version of every key lives (`Location::Pending(seq)` vs `Location::Table(id, pos)`).
  - Extend `Location::Pending` (or keep a tiny `pending_slots: HashMap<u64 /* seq */, (Arc<MemBatch>, u32 /* slot */)>` — or store `Location::MemBatch(Arc<MemBatch>, u32)` / `Location::Pending(seq)`!) so when a new write in `active` supersedes an entry in an *older* `MemBatch` (whether in `active` OR in `immutable`!), it immediately calls `old_batch.mark_deleted(old_slot)` atomically!
  - Result: **`scan_snapshot` NEVER needs to clone `state.pending: BTreeSet<u64>` at all!** Every `MemBatch`'s `deleted` bitmap is 100% authoritative for in-memory liveness!
  - (For any residual rows still in `staging` `<= 1,024` rows, `staging_deleted` handles liveness identically — and copying `<= 1,024` rows takes microseconds and is 0 rows for `write_batch` workloads!)

### 2.3 Off-Lock `DB::write_batch` Build Path
In `DB::write_batch(&self, writes: &[BatchWrite<'_>])`:
1. **BEFORE acquiring `inner.state.lock()`** (or after releasing any pre-check lock):
   - Pre-build the immutable `MemInverted` (tokenize all `writes` once!) and pre-split `MemColumns` + `Zone` into a prepared `DraftBatch` **completely outside `inner.state.lock()`**!
2. Acquire WAL/state cleanly, assign `seq`s, sync WAL frame (as before — make sure WAL write & `sync_data()` do NOT hold `inner.state.lock()` if possible! **CRITICAL CHECK**: inspect `DB::write_batch` in `crates/lsm-engine/src/db.rs`! If `DB::write_batch` currently holds `inner.state.lock()` across `wal.append_batch` / `wal.sync_data()`, check whether `wal` has its own lock (`write_lock`) so `inner.state.lock()` is NOT held during disk `fsync`! Holding `inner.state.lock()` during `fsync` would stall readers for 4 ms on every commit!).
   - **Check `db.rs` carefully**: `DB` already has `write_lock: Mutex<()>` separate from `state: Mutex<State>`? Make sure `inner.state.lock()` is NEVER held across `wal.sync_data()` (or file I/O) — acquire `write_lock` to serialize writers + write/sync WAL + build `DraftBatch`, then take `inner.state.lock()` ONLY for the microsecond in-memory publish of `Arc<MemBatch>` + bitmap updates!
3. Push `Arc<MemBatch>` into `state.active.batches` and drop `inner.state.lock()` immediately!

### 2.4 Lock-Free Snapshot & Partitioned Scan (`columnar_scan.rs`)
In `DB::scan_snapshot` / `scan_columnar_partitions` / `query_inverted_partitions`:
- Inside `inner.state.lock()` (held for `< 10 µs`!):
  - Clone SSTable `Arc<Table>` + `deleted` bitmap snapshots (pruning via Zone Map).
  - For each `Arc<MemBatch>` in `state.active.batches` and `state.immutable`:
    - If `!empty && batch.zone.overlaps(bounds.0, bounds.1)`: push `(Arc::clone(batch), batch.deleted_snapshot())` (copying only a few `u64` words!).
  - If `!empty && !state.active.staging.is_empty()` and staging overlaps bounds: clone only the tiny `<= 1,024`-row live staging entries.
  - Drop `inner.state.lock()` immediately!
- Outside `inner.state.lock()`:
  - Distribute captured `MemBatch` snapshots across `scans[0..partitions]` (round-robin!) and evaluate `MemInverted` + `MemColumns` lazily/zero-copy inside `ColumnarScan::next()`!

## 3. Verification & New Tests
1. Add comprehensive unit tests in `crates/lsm-engine`:
   - **MemBatch Inverted + Zone Map + Pre-Split Column Parity**: Verify `Term`, `And`, `Or`, `filter_bounds`, and `eq_filters` over active & immutable `MemBatch`es match SSTable scans identically.
   - **OLTP Update & Delete Superseding Across `MemBatch`es**: Write batch 1, update/delete half of batch 1's keys in batch 2 (and across a freeze into `immutable`), verify atomic `deleted` bitmap marks old slots dead, zero duplicate/stale rows appear in `scan_columnar` / `query_inverted` / `get` / `range`, AND verify a snapshot captured *before* batch 2 still sees batch 1's pre-update rows!
   - **Concurrent 4-Reader + 1-Writer Lock-Free Stress Test**: Verify zero torn batches, monotonic row counts, and exact crash recovery via WAL replay.
2. Verify **ALL** existing workspace tests (`cargo test --workspace`, including 256-case crash `proptest`, Stage 2 `SideFile` ABA, Stage 3 Ch. 6 tuner, Stage 4 inverted, Stage 4.6 PAX LZ4, Stage 5 logbench, Stage 5.5 concurrency) and `cargo clippy --workspace --all-targets -- -D warnings` pass with **0 warnings**.

## 4. Re-Run Suite C (Mixed HTAP) & Verify Before/After/Tantivy Improvement
- Preserve the existing Stage 5.5 baseline CSVs (`docs/stage5-concurrency-*.csv`) untouched!
- Build release binary `cargo build --release -p lsm-logbench`, let host CPU settle, and run the **exact same Stage 5.5 Suite C (10 s mixed HTAP: 4 readers + 1 durable streaming writer on settled 4.70M BGL)** + **Suite A (8-thread sanity check)**, saving the new post-upgrade results cleanly to:
  - `docs/stage5-membatch-mixed-htap.csv`
  - `docs/stage5-membatch-read-qps.csv`
  - `docs/stage5-membatch-raw-report.md` (with an explicit Before vs. After vs. Tantivy table!)
- Clean up temporary benchmark work dirs under `bench-data/` (KEEP `bench-data/logbench/` and `bench-data/jsonbench-run/`!).
- Verify git config is `kunli <90952590+likun666661@users.noreply.github.com>` and commit cleanly on `main` (do NOT push).
