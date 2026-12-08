# SPEC: Stage 6.10 — Physical Megapage Packing (`empty-page-tolerance`) & Shared `BlockCache` Page Confiscation (`ASTRSC05`, Alkowaileet & Carey PVLDB 2022, §4.2–4.3)

## 1. Objective
Implement Section 4.2 & 4.3's physical page management techniques from Alkowaileet & Carey (PVLDB 2022) inside `crates/lsm-engine/` — with **zero new external dependencies** and **5-generation backward read compatibility (`ASTRSC01`–`ASTRSC05`)**:

1. **Physical Page-Aligned Megapage Packing + `empty-page-tolerance` (§4.2, Fig. 6)**:
   - Sort each leaf's non-empty encoded columns from **largest to smallest** (`wire_size DESC, col_id ASC`) before writing them onto logical physical pages of size `P` (configurable `physical_page_size`, e.g., `16 KiB` or `32 KiB`, or `0` = sequential unpacked baseline for exact A/B ablation!).
   - Place each column using Alkowaileet §4.2's **`empty_page_tolerance`** rule (`0.0 ..= 1.0`):
     - Let `rem = P - (cursor % P)` (with `rem = P` when aligned).
     - If `wire_size <= rem`: pack into the remaining space of the current physical page (**shared page** — clusters small sparse columns tightly together!).
     - Else if `rem < P` and `(rem as f64) <= empty_page_tolerance * (P as f64)`: zero-pad `rem` bytes to align the column cleanly to the next physical page boundary (eliminating an unnecessary extra physical page read!).
     - Else: share the trailing physical page (start the column at `cursor` and span contiguously into subsequent physical pages, matching Fig. 6's `Megapage 2` sharing `Page 3`!).
   - **Coalesced Physical-Page Multi-Column Reads & Exact `pread` Syscall Telemetry**:
     - Track exact OS `pread` syscall counts (`Table::pread_count()`) and physical page spans per column (`(offset / P) ..= ((offset + wire_size - 1) / P)`).
     - When `Leaf::assemble` or a new general-purpose `Leaf::prefetch_columns(&[ColumnId])` / multi-column projection reads multiple uncached columns from the same leaf, coalesce columns sharing a physical page (or adjacent within 1 physical page) into **one single `pread` syscall**, slicing each column out of the fetched buffer and inserting decoded `TypedColumn`s into `BlockCache`!
2. **Shared `BlockCache` Page Confiscation for Columnar Flush & Compaction (§4.3)**:
   - Add RAII page confiscation directly to our 16-shard `BlockCache` (`crates/lsm-engine/src/cache.rs`):
     - `BlockCache::confiscate(&self, bytes: usize) -> Result<ConfiscatedLease>`
     - Strictly enforces **`used_read_bytes + confiscated_bytes <= total_capacity`** by evicting cold LRU read entries across shards as needed (returning `Error::Exhausted` if `bytes > total_capacity`).
     - Automatic 100% capacity release when `ConfiscatedLease` drops (on flush completion, error, or panic!).
     - Exposes clean telemetry: `confiscated_bytes()`, `peak_confiscated_bytes()`, `confiscation_evictions()`, `confiscation_count()`, `used_bytes()`, `capacity_bytes()`.
   - Wire `TableOptions::write_cache: Option<Arc<BlockCache>>` (plus `scratch_threshold_bytes`, default `4 KiB` per column) into `TableWriter` & `compact_with_options`:
     - Small columns stay inside lightweight scratch buffers; once a leaf's encoded megapages exceed the scratch budget, `TableWriter` confiscates pages from the shared `BlockCache` while staging the leaf's megapages, writes them out, and immediately drops the lease so 100% of cache memory returns to hot queries at rest!

## 2. Format & API Design

### 2.1 `ASTRSC05` Format (5-Generation Backward Compatibility)
- Freeze a compact **`ASTRSC04`** fixture in `crates/lsm-engine/src/schemaless/fixtures/astrsc04.amax` (covering single-stream `AD` 1D/2D arrays, sparse holes, Unions, `KeySeqBlock`, and tombstones!) BEFORE introducing `ASTRSC05`.
- Keep `Table::open` seamlessly reading **`ASTRSC01`, `ASTRSC02`, `ASTRSC03`, `ASTRSC04`, and `ASTRSC05`**.
- Add `PackingOptions` on `TableOptions`:
  - `physical_page_size: usize` (`0` = unpacked sequential, or power-of-two/positive page size such as `16_384` [default for `ASTRSC05`!] or `32_768`, validated `0` or `4096..=1_048_576`),
  - `empty_page_tolerance: f64` (`0.0..=1.0`, default `0.25` — validated finite and within `[0.0, 1.0]`).
- In `ASTRSC05` Meta Header:
  - Record `physical_page_size: u32`, `payload_bytes: u64` (total byte span of leaf's column + shared + key_seq payload including any alignment padding), and `padding_bytes: u64` (or computable from `payload_bytes - sum(wire_sizes)`).
  - Validate on `decode_zero` that every non-empty column / shared bucket / `KeySeqBlock` slice `[offset, offset + wire_size)` lies strictly within `[data, data + payload_bytes)` and that no two non-empty slices overlap!
  - Expose clean layout introspection on `Leaf` / `Table`: `physical_page_size()`, `padding_bytes()`, `column_physical_pages(col_id) -> usize`, `total_column_physical_pages() -> usize`, `cross_page_split_columns() -> usize`, `pread_count() -> u64`, `reset_pread_count()`.

### 2.2 Coalesced Multi-Column Read Path (`format.rs`, `assemble.rs`)
- Add `Leaf::prefetch_columns(&self, cols: &[ColumnId], origin: ReadOrigin) -> Result<()>` (also automatically used by `Leaf::assemble` for all non-empty uncached columns needed by a row/leaf!):
  - Filter to non-empty, currently-uncached column IDs in this leaf.
  - Sort by file `offset`.
  - Merge ranges that fall on the **same physical page** (or contiguous/adjacent physical pages within a bounded coalesce window, e.g., `<= physical_page_size.max(16_384)` gap or exact shared physical page when `physical_page_size > 0`!).
  - Issue **ONE `pread`** per coalesced span (incrementing `pread_count` accurately!), decode each contained column into `TypedColumn`, and insert into `BlockCache`.
- Make sure single-column queries (`SQ1`–`SQ7`) remain zero-regression and still read ONLY the requested column!

### 2.3 Shared `BlockCache` Page Confiscation (`crates/lsm-engine/src/cache.rs`)
- Implement `BlockCache::confiscate(&self, bytes: usize) -> Result<ConfiscatedLease>` with fair cross-shard reservation (`bytes` distributed proportionally across the 16 shards, reducing each shard's effective read capacity and evicting cold LRU read blocks until `shard.used <= shard.effective_capacity`).
- Ensure `ConfiscatedLease` supports `grow(&mut self, additional_bytes: usize) -> Result<()>` (so `TableWriter` can confiscate incrementally as megapages grow, exactly as in Alkowaileet §4.3!) and restores exact shard capacities atomically on `Drop`.
- Never violate `BlockCache::used_bytes() + BlockCache::confiscated_bytes() <= BlockCache::capacity_bytes()` even under concurrent reader + writer threads!

## 3. Anti-Slop Verification Gates
Add rigorous tests in `crates/lsm-engine/src/schemaless/tests.rs` (and `crates/lsm-engine/src/cache.rs`):
1. **Megapage Packing & `empty_page_tolerance` Exact Math Test**:
   - Verify largest-to-smallest placement, exact `tolerance = 0.0` (`0` padding bytes, maximum sharing) vs `tolerance = 1.0` (every non-fitting column starts aligned on a new physical page, zero avoidable cross-page splits!), and non-overlapping offset validation rejecting overlapping corrupt headers.
2. **Coalesced Multi-Column `pread` Reduction Test**:
   - On a leaf with 50 small sparse columns packed into 16 KiB physical pages, call `prefetch_columns` / `assemble` on a cold cache and assert **`table.pread_count()` drops by `>= 5×`** compared to individual uncoalesced reads (and equals the number of touched physical page spans)!
3. **`BlockCache` Page Confiscation Strict Budget & Concurrency Test**:
   - Pre-fill a `1 MiB` `BlockCache` with hot read blocks; spawn a writer confiscating pages during `TableWriter` flush (and an error-aborting writer that fails mid-flush!) alongside concurrent readers:
     - Assert `cache.used_bytes() + cache.confiscated_bytes() <= cache.capacity_bytes()` at every observation;
     - Assert `cache.confiscation_evictions() > 0` when cache is full;
     - Assert **`cache.confiscated_bytes() == 0`** immediately after both normal completion AND aborted writer drop;
     - Assert confiscation exceeding total capacity returns `Err(Error::Exhausted)` cleanly without leaking capacity!
4. **5-Generation Backward Compatibility Test (`ASTRSC01`–`ASTRSC05`)**:
   - Verify frozen `astrsc01.amax`, `astrsc02.amax`, `astrsc03.amax`, AND `astrsc04.amax` fixtures all pass `Table::open`, `lookup_key`, `get_document`, vectorized queries, and compaction/migration to `ASTRSC05`!

## 4. Empirical Benchmarks (`crates/lsm-schemaless-bench`)
Run **three same-session empirical benchmarks** on **Bluesky 1M (`943,687` live docs, `15,000` & `4,096` rows/leaf)**:

1. **Exp A — `empty_page_tolerance` Pareto Sweep (`0.00`, `0.10`, `0.25`, `0.50`, `1.00` at `page_size = 16 KiB` & `32 KiB` vs `Unpacked col_id order` on Bluesky 1M 4K leaves)**:
   - Measure: total file MB, padding MB & %, total single-column physical page spans, **cross-page split columns**, `SQ1`–`SQ7` non-regression, and **1,000-doc cold `get_document` & 10-column cold projection `pread` syscall count + latency** (comparing Unpacked vs Packed + Coalesced!) — verifying all `943,687` docs `semantic_eq`!
2. **Exp B — Multi-Column Sparse Projection IOPS Showdown (`5-col`, `15-col`, `Full Doc Assembly` on Bluesky 1M)**:
   - Directly compare **Unpacked sequential (`col_id` order, individual reads)** vs **Megapage Packed (`16 KiB`, `tol = 0.25`, coalesced physical-page reads)**:
     - Cold `pread` syscalls, cold bytes read, and cold median latency!
3. **Exp C — Shared `BlockCache` Page Confiscation Under Tight Memory (`4 MiB` / `8 MiB` / `16 MiB` Budget)**:
   - Compare **Dedicated Static Write Budget (e.g., reserving 50% of RAM permanently for flush buffers -> read cache halved)** vs **Alkowaileet §4.3 Shared `BlockCache` Page Confiscation (100% of RAM serves queries at rest; flush/compaction temporarily confiscates only what it needs and returns 100% immediately!)**:
     - Measure peak confiscated bytes, read-cache hit ratio / cold misses at rest (`SQ1`–`SQ6` working set under tight `8 MiB` / `16 MiB` cache!), eviction count during flush, post-flush `confiscated_bytes == 0`, and flush wall time!

## 5. Artifacts & Hygiene
Produce clean CSVs and raw report:
- `docs/stage6.10-megapage-tolerance.csv`
- `docs/stage6.10-multicol-iops.csv`
- `docs/stage6.10-page-confiscation.csv`
- `docs/stage6.10-megapage-confiscation-raw-report.md`

Ensure `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with zero warnings, verify `crates/lsm-engine/Cargo.toml` and `Cargo.lock` have zero new dependencies, clean up temporary work dirs under `bench-data/` (KEEP `bench-data/jsonbench-run/` and `bench-data/logbench/`!), verify `git config user.name` is `kunli`, and commit cleanly on `main` (do NOT `git push`).
