# asterix-lsm — Stage 2 Engineering Specification

> Inspired by Chen Luo's PhD Dissertation, Chapter 4: *Efficient Maintenance and Exploitation of LSM-based Auxiliary Structures* (PVLDB 2019), integrated with **Apache DataFusion + Apache Arrow** in idiomatic Rust.

## 1. Stage 2 Goal

Extend `asterix-lsm` from a single-tree KV engine (Stage 1) into a **structured multi-index LSM dataset engine with SQL execution via Apache DataFusion**, rigorously implementing and benchmarking the core innovations of Chen Luo's Chapter 4:

1. **Efficient Index-to-Index Navigation (`Batched Point Lookup` + `Stateful Cursor` + `Blocked Bloom Filter`)** (Ch. 4.3.2, Fig. 4.9–4.11)
2. **Primary Key Index (PKI) + Three Auxiliary Structure Maintenance Strategies**:
   - `Eager` (baseline: primary lookup on upsert, eager secondary anti-matter, dual-value range filter maintenance)
   - `Validation` (lazy secondary index maintenance + Direct/Timestamp validation + Merge/Standalone repair via PKI, Ch. 4.4)
   - `MutableBitmap` (**star feature**, Ch. 4.5: 1-bit-per-entry monotonic `0 -> 1` delete bitmap per SSTable + PKI lookup + lock-free **Side-file** vs **Lock** compaction concurrency control, preserving full Range Filter / Zone Map pruning under heavy updates!)
3. **Apache DataFusion + Arrow Integration** (`TableProvider` + custom `ExecutionPlan`s):
   - **Range Filter (Zone Map) Predicate Pushdown**: prune LSM components on `created_ts` predicates and skip obsolete rows via `MutableBitmap` without full reconciliation of newer components.
   - **Secondary Index Predicate Pushdown**: plan `user_id` equality/range queries through secondary index scan → PK sort → **Batched Point Lookup** (and **Index-Only Scan** when projected columns are covered!).
4. **Reproducible Chapter 4 Benchmark Suite (`crates/lsm-ch4-bench`)**:
   - Head-to-head real release-mode experiments mirroring Paper Figs. 4.9, 4.13, 4.18, 4.22 plus end-to-end DataFusion SQL speedup benchmarks, outputting CSV datasets and `docs/stage2-benchmark-report.md`.

**Non-regression rule**: All existing Stage 1 `lsm-engine` and `lsm-bench` APIs, unit tests, 256-case crash/reopen proptest, and concurrency tests MUST remain 100% green without breaking existing behavior.

---

## 2. Workspace Layout

Keep `lsm-engine` dependency-light (no Arrow/DataFusion inside `lsm-engine`), and add `lsm-table` + `lsm-ch4-bench`:

```text
asterix-lsm/
├── Cargo.toml                  # Add crates/lsm-table, crates/lsm-ch4-bench
├── SPEC.md                     # Stage 1 spec (untouched)
├── SPEC-STAGE2.md              # This Stage 2 spec
├── crates/
│   ├── lsm-engine/             # Extended with Ch. 4 low-level primitives
│   │   └── src/
│   │       ├── ...             # Existing Stage 1 modules
│   │       ├── bitmap.rs       # Atomic monotonic DeleteBitmap + durable persistence + SideFile/Lock CC
│   │       └── lookup.rs       # Batched Point Lookup + Stateful SSTable Cursor (Exponential Search)
│   ├── lsm-table/              # Structured Dataset + Secondary Index + DataFusion TableProvider
│   │   ├── Cargo.toml          # depends on lsm-engine, datafusion (use datafusion::arrow!), tokio, etc.
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── record.rs       # Tweet-like wide record schema (id, user_id, created_ts, payload) + binary codec
│   │   │   ├── dataset.rs      # Multi-LSM Dataset (Primary + PKI + Secondary Index), Eager / Validation / MutableBitmap
│   │   │   ├── repair.rs       # Merge Repair & Standalone Repair (Algorithm 1 + immutable/delete bitmap)
│   │   │   ├── query.rs        # Index-to-index navigation (Naive vs Batched), Range Filter scan, query stats
│   │   │   └── datafusion_provider.rs # TableProvider + custom ExecutionPlans (RangeFilterScanExec, SecondaryIndexLookupExec)
│   │   └── tests/
│   │       ├── dataset_model.rs       # Randomized state-machine tests across Eager/Validation/MutableBitmap + reopen
│   │       ├── bitmap_concurrency.rs  # Concurrent upserts + compaction under SideFile & Lock + reopen consistency
│   │       └── datafusion_sql.rs      # End-to-end SQL correctness vs DataFusion MemTable + EXPLAIN plan assertions
│   ├── lsm-bench/              # Existing Stage 1 benchmark CLI (untouched / compatible)
│   └── lsm-ch4-bench/          # Stage 2 Chapter 4 & DataFusion benchmark CLI
│       ├── Cargo.toml
│       └── src/
│           ├── main.rs         # Exp 2.1 (Lookup), Exp 2.2 (Ingestion), Exp 2.3 (Range Filter), Exp 2.4 (CC + SQL)
│           ├── workload.rs     # Synthetic wide-record Tweet generator (500B–1KB), uniform/Zipf, controlled selectivities
│           └── report.rs       # CSV + docs/stage2-benchmark-report.md generation
└── docs/
    ├── stage2-benchmark-report.md
    └── stage2-ch4-*.csv
```

---

## 3. Detailed Technical Requirements

### 3.1 `lsm-engine` Low-Level Extensions

#### A. Component-Level Range Filter (Zone Map)
- Allow callers to attach an optional `filter_key: Option<i64>` (e.g., `created_ts`) on writes (`put_with_filter` / `delete_with_filter`, while keeping existing `put`/`delete` passing `None`).
- Track `filter_min: Option<i64>` and `filter_max: Option<i64>` per MemTable and persist them in `TableMeta` (SSTable Meta block + Manifest `VersionEdit`).
- For Eager maintenance where an old filter value must also widen the active MemTable's range filter, expose `expand_active_filter(min_or_val: i64)` (or accept `old_filter_key: Option<i64>` on `put_with_filter`).
- Expose a component-pruned scan API:
  - `scan_filtered(&self, filter_min: Option<i64>, filter_max: Option<i64>, mode: FilterScanMode) -> Result<(Vec<KeyValue>, ScanStats)>`
  - **`FilterScanMode::ReconcileNewer`** (for `Validation` strategy, Ch. 4.4.2): if any older component matches `[filter_min, filter_max]`, ALL newer components must also be scanned for correctness (losing pruning on historical queries!).
  - **`FilterScanMode::PruneOverlapOnly`** (for `Eager` with dual-value filters): prune any component whose `[min, max]` is disjoint from `[filter_min, filter_max]`, reconcile remaining overlapping components.
  - **`FilterScanMode::PruneWithBitmap`** (for `MutableBitmap`, Ch. 4.5): prune disjoint components AND read each surviving component independently, skipping entries whose DeleteBitmap bit is 1 — **zero cross-component reconciliation needed** (note: active/immutable MemTables are still checked if their range overlaps, applying latest key semantics within MemTables, while disk components have all overridden older entries already marked `1` in their DeleteBitmaps!).
  - Return accurate `ScanStats`: `components_total`, `components_pruned`, `components_scanned`, `entries_scanned`, `entries_bitmap_skipped`, `blocks_read`.

#### B. Mutable Delete-Bitmap & Compaction Concurrency Control (`bitmap.rs`, Ch. 4.5)
- Every SSTable has deterministic 0-based `entry_pos: u32` (ordinal position within the SSTable) for its entries.
- Each SSTable owns a thread-safe **Mutable Delete-Bitmap** (`1 bit per entry`, backed by `Vec<AtomicU64>`):
  - Setting a bit is monotonic (`0 -> 1` via `fetch_or(mask, Release)`), wait-free on the hot write path.
  - Durable sidecar file `<table_id:020>.bmap` (CRC32-framed, persisted via atomic temp-file + rename on flush/checkpoint/close, plus crash recovery rebuilding/validating consistency on reopen).
- Support marking an existing key deleted in its owning disk component:
  - Expose `mark_deleted_in_table(&self, table_id: u64, entry_pos: u32, key: &[u8], delete_seq: u64) -> Result<bool>` (or `locate_disk_entry(key)` / `mark_obsolete_by_key(key, delete_seq)` integrated cleanly with DB state).
  - **CRITICAL CONCURRENCY INVARIANT (Ch. 4.5.3, Algorithms 2 & 3)**:
    Implement BOTH concurrency control modes configurable via `BitmapConcurrencyMode`:
    1. **`Lock` (Algorithm 2)**: Record/key-level synchronization between writers mutating bitmaps and compaction iterating input tables, blocking conflicting mutations during active compaction of that table.
    2. **`SideFile` (Algorithm 3, default)**: Lock-free during compaction! While a compaction job is running on input table IDs `S`:
       - Concurrent writers continue setting bits in the old input tables' bitmaps (for concurrent readers) AND append `(key, delete_seq)` into an active compaction job's **Side-file / side buffer** (durable or synced before manifest commit) whenever a mutation targets a table in `S`.
       - During compaction merge, entries whose bit was already 1 (or superseded by newer entry in the merge) are dropped; surviving entries written to output SSTables record their `(key, entry_seq, output_table_id, output_pos)`.
       - Before atomically installing the new Version into the Manifest, compaction drains the Side-file and marks the corresponding `output_pos` bit to `1` in the new output SSTable **if and only if `delete_seq > entry_seq`** (never clobbering a newer entry written after the old delete!).
       - Verify this invariant mercilessly in `bitmap_concurrency.rs` with concurrent writers + readers + compaction + reopen!

#### C. Batched Point Lookup + Stateful SSTable Cursor (`lookup.rs`, Ch. 4.3.2)
- Implement **`multi_get_naive(&self, sorted_keys: &[&[u8]]) -> Result<(Vec<Option<Vec<u8>>>, LookupStats)>`**:
  - Standard baseline: iterates keys one-by-one calling `get(key)` across components.
- Implement **`multi_get_batched(&self, sorted_keys: &[&[u8]], batch_bytes: usize, use_stateful_cursor: bool) -> Result<(Vec<Option<Vec<u8>>>, LookupStats)>`**:
  - Splits sorted keys into batches bounded by `batch_bytes` (e.g., 128 KiB – 4 MiB).
  - For each batch, maintains a compact list of unresolved `(orig_idx, key)` indices.
  - Iterates components **from newest to oldest** (Active MemTable → Immutable MemTables → L0 newest-to-oldest → L1..Lk):
    - Early exits the batch as soon as all keys are resolved!
    - For L1..Lk (non-overlapping SSTables), advances a single monotone table cursor across SSTables in key order (skipping SSTables outside the key range in $O(1)$ amortized).
    - Inside each SSTable:
      1. Quick min/max key range check.
      2. **Blocked Bloom Filter** check (64-byte cache-line aligned).
      3. If `use_stateful_cursor == true`: uses a **Stateful SSTable Cursor** retaining the last visited index slot & cached decoded `DataBlock`, advancing via **Exponential Search** from the last offset instead of binary searching from index 0 and re-fetching the same block!
      4. If `use_stateful_cursor == false`: standard binary search per key within the SSTable (allows exact ablation of `Batched` vs `Batched + Stateful Cursor` like Paper Fig. 4.9!).
  - Track `LookupStats`: `keys_requested`, `keys_found`, `bloom_checks`, `bloom_positives`, `blocks_fetched`, `cache_hits`, `cache_misses`.

---

### 3.2 `lsm-table`: Structured Dataset, Auxiliary Maintenance & DataFusion

#### A. Schema & Multi-LSM Layout (`record.rs`, `dataset.rs`)
- Structured wide-record table `tweets` (matching Paper Section 4.6.1):
  - `id: i64` (Primary Key, big-endian 8-byte key for byte-order = numeric-order!)
  - `user_id: i64` (Secondary Index key)
  - `created_ts: i64` (Range Filter key, e.g. epoch seconds)
  - `payload: String` (~450–550 B or configurable up to 1 KB)
- Underlying LSM trees (all backed by `lsm-engine::DB` in subdirectories of the dataset root):
  1. `primary`: `id_be -> encoded(user_id, created_ts, payload)` with `filter_key = Some(created_ts)` and optional `MutableBitmap`.
  2. `pki` (Primary Key Index): `id_be -> encoded(ts: u64, disk_loc_hint)` — tiny key-only LSM (~1/20–1/30 the size of `primary`!).
  3. `secondary_user_id`: `composite(user_id_be || id_be) -> encoded(ts: u64)` (composite key supports duplicate `user_id`s cleanly).
- Support `MaintenanceStrategy`:
  - **`Eager`**:
    - `upsert(rec)`: point lookup on `primary` for old record; if found and `old.user_id != rec.user_id`, insert tombstone for `(old.user_id, id)` in `secondary_user_id`; insert new record in `primary` (maintaining range filter with BOTH `old.created_ts` and `rec.created_ts`), `pki`, and `secondary_user_id`.
    - `delete(id)`: point lookup on `primary`; if found, tombstone in `primary` (expanding active range filter with `old.created_ts`), `pki`, and `secondary_user_id`.
  - **`Validation`** (Ch. 4.4):
    - `upsert(rec)`: **zero disk point lookup!** Blindly write `rec` into `primary` (range filter uses only `rec.created_ts`), write `(id -> ts)` into `pki`, write `(user_id, id -> ts)` into `secondary_user_id`.
    - `delete(id)`: blindly write tombstones into `primary` and `pki`.
    - Secondary index queries support both:
      - `DirectValidation`: scan `secondary_user_id` → sort & deduplicate PKs → **Batched Point Lookup** on `primary` → re-check `rec.user_id` predicate!
      - `TimestampValidation` (for Index-Only queries or high-obsolete selective queries): scan `secondary_user_id` returning `(pk, ts)` → validate `(pk, ts)` via **Batched Point Lookup** on tiny `pki` (reject if missing or `pki_ts > entry_ts`) → only fetch valid PKs from `primary` if non-index-only!
    - **Index Repair (`repair.rs`, Algorithm 1)**: implement standalone/background secondary index repair that scans secondary index entries, sorts `(pk, ts, entry_ref)`, validates in batch against `pki` (skipping entries older than no newer PKI component), and removes obsolete entries.
  - **`MutableBitmap`** (Ch. 4.5):
    - `upsert(rec)`: look up `id` in **tiny `pki`** (NOT the giant `primary` table!) to check existence; if previously present on disk, mark the old entry's bit to `1` in `primary`'s Mutable Delete-Bitmap (using `SideFile` or `Lock` concurrency control during active compaction!). Write new record into `primary` with range filter updated **ONLY using `rec.created_ts`**, update `pki`, and maintain secondary index via `Validation` (zero primary full-record read!).
    - `delete(id)`: look up `id` in `pki`, mark old entry bit `1` in `primary`'s Delete-Bitmap, write tombstones to `primary` & `pki`.
    - Range Filter queries on `created_ts` use `FilterScanMode::PruneWithBitmap` — achieving **full historical AND recent component pruning** even under 50% updates!

#### B. Apache DataFusion Integration (`datafusion_provider.rs`)
- Use `datafusion` (latest stable crates.io release compatible with Rust edition 2024; re-use `datafusion::arrow` so Arrow versions match automatically).
- Implement `AsterixTableProvider` (`impl TableProvider`):
  - Exposes Arrow schema: `id: Int64`, `user_id: Int64`, `created_ts: Int64`, `payload: Utf8`.
  - `supports_filters_pushdown`:
    - Recognizes predicates on `user_id` (`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`) and marks them `Inexact` or `Exact` appropriately.
    - Recognizes predicates on `created_ts` (`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`) for component-level Range Filter pushdown.
  - `scan(...)` chooses an explicit custom physical `ExecutionPlan`:
    1. **`AsterixSecondaryIndexExec`**: triggered when a `user_id` predicate is pushed down (unless forced full scan for benchmark baseline). Scans `secondary_user_id`, sorts PKs, executes **Batched Point Lookup** (or **Index-Only Scan** with `TimestampValidation` / `Eager` when `projection` only needs `id`/`user_id`!), emits Arrow `RecordBatch`es.
    2. **`AsterixRangeFilterScanExec`**: triggered when a `created_ts` predicate is pushed down (and no more selective `user_id` index predicate is chosen). Uses `scan_filtered` with the dataset's appropriate `FilterScanMode` (`PruneWithBitmap` for `MutableBitmap`, `PruneOverlapOnly` for `Eager`, `ReconcileNewer` for `Validation`), emits Arrow `RecordBatch`es.
    3. **`AsterixFullScanExec`**: fallback full table scan over `primary`.
  - Implement clean `DisplayAs` on all custom `ExecutionPlan`s so `EXPLAIN SELECT ...` clearly shows the chosen operator, pushed-down range bounds, `batched=true`, and strategy!

---

## 4. Stage 2 Benchmark Suite (`crates/lsm-ch4-bench`)

Build a release-mode CLI binary `lsm-ch4-bench` that executes **4 focused, fast-enough-to-be-reproducible (total runtime ~2–4 minutes)** experiments with bounded cache (so disk/block-decode costs are genuinely felt, NOT hidden in an oversized cache!) and writes CSVs + `docs/stage2-benchmark-report.md`:

1. **Exp 2.1 — Index-to-Index Navigation & Selectivity Crossover (Paper Fig. 4.9)**:
   - Dataset: e.g., 100,000 wide records (~550 B each, ~55 MiB primary, ~4 MiB secondary), small Block Cache (e.g., 4 MiB) so misses are real, multiple SSTable components across L0/L1/L2.
   - Sweep `user_id` query selectivity across `0.01%, 0.1%, 1%, 5%, 10%, 20%, 50%`.
   - Compare 4 execution paths on identical dataset:
     - `naive-sorted` (sorted PKs, individual `get`)
     - `batched` (Batched Point Lookup, binary search)
     - `batched-stateful` (Batched Point Lookup + Stateful Exponential-Search Cursor + Blocked BF)
     - `full-scan` (Full table scan baseline)
   - Measure latency (ms), blocks fetched, bloom checks, and identify the exact selectivity crossover where secondary index beats full scan.

2. **Exp 2.2 — Upsert Ingestion Throughput (Paper Fig. 4.13)**:
   - Compare `Eager` vs `Validation` (with & without repair) vs `MutableBitmap` across:
     - `0% updates` (append-only)
     - `50% uniform updates`
     - `50% Zipf updates`
   - Use small Block Cache (e.g., 4 MiB, so `primary` (~50+ MiB) cannot fit in cache, while `pki` (~2–3 MiB) largely fits — directly testing Chen Luo's core PKI insight!).
   - Report sustained ingestion throughput (records/s), primary vs PKI block reads, and secondary repair time.

3. **Exp 2.3 — Range Filter Pruning Under 50% Updates (Paper Fig. 4.18)**:
   - Dataset with monotonically increasing `created_ts` spanning 365 days, loaded with 50% uniform updates (updating historical IDs to new `created_ts`).
   - Query **Recent** data (`created_ts > T_end - window`) AND **Old / Historical** data (`created_ts < T_start + window`) across windows `1, 7, 30, 90, 180` days.
   - Compare `Eager` vs `Validation` vs `MutableBitmap`: measure query time (ms), `components_pruned / components_total`, and `blocks_read`.
   - Confirm empirically that on **Old + 50% Updates**, `Validation` prunes **0** components (must read all newer components), `Eager` degrades because updates stretch newer components' filters back into old timestamps, while **`MutableBitmap` retains near-full pruning!**

4. **Exp 2.4 — Mutable-Bitmap Compaction Concurrency (`Lock` vs `SideFile`, Paper Fig. 4.22) + DataFusion SQL End-to-End**:
   - **4a**: Run active Compaction with concurrent heavy upsert writers (0%, 25%, 50% update ratios) comparing `Baseline (no bitmap CC)` vs `SideFile` vs `Lock`, measuring compaction time and writer throughput.
   - **4b**: Run real **Apache DataFusion SQL** queries (`SELECT COUNT(*), AVG(LENGTH(payload)) FROM tweets WHERE ...` and Index-Only `SELECT COUNT(id) FROM tweets WHERE user_id BETWEEN ...`) comparing:
     - Unoptimized `FullScan` baseline vs `AsterixSecondaryIndexExec (batched-stateful)` vs `AsterixRangeFilterScanExec (MutableBitmap)`
     - Include actual `EXPLAIN` snippets in the report verifying pushdown!

---

## 5. Strict Verification Gates (Anti-Slop)

Before committing Stage 2:
1. **`cargo test --workspace`** passes 100% (including all Stage 1 tests AND new Stage 2 unit, state-machine, concurrency, and DataFusion SQL tests).
2. **`cargo clippy --workspace --all-targets -- -D warnings`** passes with 0 warnings.
3. **Real release benchmark execution**: Run `cargo run --release -p lsm-ch4-bench -- ...` and verify every table/CSV is self-consistent with real observed numbers in `docs/stage2-benchmark-report.md` and `docs/stage2-*.csv`.
4. **Clean local Git commit** (do NOT push to remote; author must be `kunli <90952590+likun666661@users.noreply.github.com>`, working tree clean of temp benchmark DBs).
