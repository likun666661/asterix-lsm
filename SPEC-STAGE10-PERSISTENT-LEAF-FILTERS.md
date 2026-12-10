# SPEC-STAGE10-PERSISTENT-LEAF-FILTERS — Productionizing Persistent Per-Leaf Column Filters (`ASTRFL01` `.flt` Sidecar: `BlockedBloom` + `SNARF`) Across `ASTRSC05`, DataFusion 56.0 SQL, MOW Live HTAP & Cloud S3

## 1. Goal & Motivation

Stage 9's Experiment 4 proved that adding our optimal column-matched leaf filters (`BlockedBloom` for high-cardinality unordered strings, `SNARF` for orthogonal numeric ranges) to settled `ASTRSC05` tables destroys our Stage 2.5 **Key-Order Orthogonality Trap** (`98.2%–98.6%` leaf pruning / `44.4×` speedup on Bluesky `time_us`) and accelerates high-cardinality string point lookups by **`202×–5,748×`** (`BGL $.node` & `Bluesky $.did`) with only `0.27–3.06 MB` of filter memory.

**Stage 10** turns that prototype into a **first-class, crash-safe, persistent storage primitive** wired across the entire `asterix-lsm` stack:
1. Binary CRC32-checksummed sibling sidecar **`<table_path>.flt`** (`ASTRFL01`) supporting `BlockedBloom` (`Str` & `Int64`) and `SNARF` (`Int64`).
2. Automatic single-pass build in `TableWriter::append` / `append_parallel` / `finish()`, zero-reparse rebuild in `compact_with_options` / `compact_with_policy`, auto-attach in `Table::open` (+ `Table::open_without_filters` for ablation), and single-GET load in `Table::open_blob` (cached on `NvmeColumnCache` and published by `CloudSnapshotPublisher`).
3. Full **`SnapshotStore` MOW Live HTAP** integration (flush + background compaction + atomic `.flt` persistence + orphan `.flt` cleanup on run retirement).
4. First-class **DataFusion 56.0 `SchemalessScanExec`** integration (pruning leaves via `PageZero` + `.flt` BEFORE reading any `.amax` column page, with `EXPLAIN` showing `leaf_filters=true/false` and `leaves_pruned_by_filter` telemetry).
5. End-to-end **Stage 10 DataFusion 56.0 SQL + MOW Live HTAP + Cloud `BlobStore` Benchmark (`stage10`)** across **8.40M real documents** (`Bluesky 1M`, `http_logs 2.71M`, `BGL 4.75M`).

---

## 2. Hard Invariants & Constraints

1. **Zero new external dependencies in `crates/lsm-engine/Cargo.toml`**.
2. **Zero wire-format changes to `ASTRSC01–05` `.amax` or `ASTRSI01` `.inv`**: Existing tables without `.flt` open and query identically with zero overhead.
3. **Zero false negatives (100% exact parity)**: Every DataFusion SQL query (settled, MOW live, and cloud `BlobStore`) MUST return bit-exact identical results with `.flt` enabled vs. `.flt` disabled (`Table::open_without_filters`), verified across all corpora and live mutations.
4. **Zero `clippy` warnings**: `cargo clippy --offline --locked --workspace --all-targets -- -D warnings` must pass cleanly.
5. **Preserve cached corpora**: Never delete `bench-data/jsonbench-run/` or `bench-data/logbench/`.

---

## 3. Binary Format & Engine Integration (`crates/lsm-engine`)

### 3.1 Compact Serialization for `BlockedBloom` & `Snarf` (`crates/lsm-engine/src/filters/`)
Add exact, validated `encode(&self, out: &mut Vec<u8>)` and `decode(input: &mut Decoder<'_>) -> Result<Self>` methods:
- **`BlockedBloom`**:
  - `probes: u8`, `block_count: u32`, followed by `block_count * 64` little-endian bytes (`[u64; 8]` per cache line).
  - Validates bounds (`probes <= 64`, remaining length == `block_count * 64`).
- **`Snarf`**:
  - `has_bounds: u8`, optional `(min: u64, max: u64)`, `knot_count: u32`, knots `(key: u64, pos: u64)`, `block_count: u32`, per `GolombBlock`: `base: u64`, `last: u64`, `len: u16`, `rice_bits: u8`, `tag_bits: u8`, `payload_start: u32`, `bit_len: u32`, `word_count: u32`, `words: [u64]`.
  - Validates all lengths/bounds cleanly and returns `corrupt(...)` on truncated or malformed payloads.

### 3.2 Multi-Column Persistent Sidecar `ASTRFL01` (`crates/lsm-engine/src/schemaless/leaf_filters.rs`)
- **Sidecar path convention**: For local table path `<p>`, sibling file is `<p>.flt` (`filter_sidecar_path(path)`). For blob key `<k>`, sibling key is `<k>.flt`.
- **Configuration (`TableOptions`)**:
  ```rust
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  #[repr(u8)]
  pub enum PersistentFilterKind {
      BlockedBloom = 1,
      Snarf = 2,
  }

  #[derive(Clone, Debug, PartialEq)]
  pub struct LeafFilterSpec {
      pub path: Vec<PathStep>,
      pub value_type: VariantTag, // VariantTag::Int64 or VariantTag::Str
      pub kind: PersistentFilterKind,
      pub bits_per_key: f64,
  }
  ```
  - Validate in `TableWriter` / `LeafFilterSpec`: `Snarf` requires `VariantTag::Int64`; `BlockedBloom` supports `VariantTag::Str` and `VariantTag::Int64`; `bits_per_key` in `4.0..=32.0`.
  - Add `pub leaf_filters: Vec<LeafFilterSpec>` to `TableOptions` (default `Vec::new()`).
- **`ASTRFL01` Binary Layout**:
  - Header (24 bytes + CRC32): magic `b"ASTRFL01"`, `version: u8 = 1`, `flags: u8 = 0`, `column_count: u16`, `leaf_count: u32`, reserved `[u8; 8]`, `header_crc32: u32`.
  - Per column entry `0..column_count`:
    - Canonical path (`wire::put_path`), `value_type: u8`, `kind: u8`, `bits_per_key_x100: u16`, followed by `leaf_count` encoded per-leaf filter payloads (each length-prefixed `u32` so empty leaves serialize as `0` bytes cleanly!).
  - Trailing `payload_crc32: u32` covering the entire body after the header.
  - Atomic write (`temp` + `sync_all` + `rename`) matching `.inv` and `.bmap`.
- **In-Memory Representation (`TableFilterBundle`)**:
  - Loaded in 1 read (`fs::read` locally, 1 `BlobStore::get` on S3/cloud — typical total size `0.27–3.06 MB`!).
  - Fast lookup methods on `Table`:
    - `Table::leaf_filters(&self) -> Option<&TableFilterBundle>`
    - `Table::has_leaf_filters(&self) -> bool`
    - `Table::filter_bytes(&self) -> usize`
    - `Table::may_contain_int_leaf(&self, leaf_idx: usize, path: &[PathStep], low: Option<i64>, high: Option<i64>) -> bool`:
      - Checks `self.leaves()[leaf_idx].zero.may_contain_int(path, low, high)` FIRST.
      - If true AND `low, high` are both `Some(lo), Some(hi)` AND `TableFilterBundle` has a filter for `(path, Int64)`: checks `Snarf::may_contain_range_u64` (or `BlockedBloom::may_contain_u64` when `lo == hi`)!
      - Returns `false` if pruned!
    - `Table::may_contain_str_leaf(&self, leaf_idx: usize, path: &[PathStep], value: &str) -> bool`:
      - Checks `self.leaves()[leaf_idx].zero.may_contain_str(path, value)` FIRST.
      - If true AND `TableFilterBundle` has a `BlockedBloom` for `(path, Str)`: checks `may_contain_bytes(value.as_bytes())`!
      - Note: for `StrContains` on array-of-string paths (`PathStep::Each`), `BlockedBloom` also indexes every `JsonValue::Str` element visited along `path`, so `may_contain_str_leaf` works safely for both scalar strings AND string arrays!

### 3.3 Full Lifecycle Integration (`TableWriter`, `compact`, `Table::open`, `SnapshotStore`, `lsm-cloud`)
- **`TableWriter`**:
  - When `options.leaf_filters` is non-empty, build each leaf's filters as each leaf is flushed (in parallel inside `append_parallel`!).
  - On `TableWriter::finish()`, write `<table_path>.flt` atomically alongside `.amax` (and `.inv` if configured).
- **`compact_with_options` / `compact_with_policy`**:
  - Rebuild `<output_path>.flt` from the surviving live rows of each output leaf (zero JSON re-parse!).
- **`Table::open` & `Table::open_without_filters` & `Table::open_blob`**:
  - `Table::open(path, cache)`: automatically detects and loads `<path>.flt` if present!
  - `Table::open_without_filters(path, cache)`: opens the exact same `.amax` (and `.inv` if present) WITHOUT loading `.flt` for apples-to-apples ablation!
  - `Table::open_blob(store, key, options)`: if `options.load_leaf_filters` (default `true`) and `<key>.flt` exists in `store` (wrapping `NvmeColumnCache` when enabled!), loads `<key>.flt` in 1 single GET (cached on Tier-2 NVMe!).
- **`SnapshotStore` (`snapshot.rs`)**:
  - Flushed L0 runs and background-compacted L1 runs inherit `options.leaf_filters` and persist `<run>.flt` atomically before publication.
  - Orphan cleanup & retired run GC remove stale `.flt` files alongside retired `.amax` / `.inv` files.
- **`crates/lsm-cloud` (`disagg.rs`)**:
  - `CloudSnapshotPublisher` uploads `<run>.flt` alongside `<run>.amax` / `<run>.meta` / `<run>.inv` and records optional `filter_key` in `CloudManifest` so stateless cloud reader nodes automatically attach `.flt` on cold-open and live MOW refresh!

---

## 4. DataFusion 56.0 SQL Integration (`crates/lsm-table/src/schemaless_sql/scan.rs`)

- Update `SchemalessScanExec` leaf planning:
  - Replace bare `predicate.may_match(leaf)` with `predicate.may_match_in_table(table, leaf_idx)` which invokes `table.may_contain_int_leaf(...)` and `table.may_contain_str_leaf(...)`!
  - Track `filter_pruned_leaves: usize` inside `SchemalessScanStats` (leaves that PASSED `PageZero` ZoneMap `may_match` but were ELIMINATED by `.flt`!).
  - Update `SchemalessScanExec::fmt_as` (`EXPLAIN`) to display `leaf_filters=true/false` clearly!
- **Interaction with `.inv` (Stage 8)**:
  - When a query has BOTH a `TextMatch` predicate AND a structured `Int64Range` / `StrEq` predicate:
    - Run `PageZero` + `.flt` leaf pruning FIRST to get `surviving_leaves`.
    - If `surviving_leaves.is_empty()`, short-circuit immediately with **0 `.inv` reads and 0 `.amax` column reads**!
    - If `surviving_leaves.len() <= 2` (like `BGL-FT5` where ZoneMap leaves only 1 of 317 leaves!) and `table.leaves().len() >= 16`, skip global `.inv` posting decode and scan only those `<= 2` surviving leaves directly — fixing the `BGL-FT5` dense-term regression from Stage 8 automatically!

---

## 5. Verification & Test Suite

Add comprehensive tests in `crates/lsm-engine`, `crates/lsm-table`, and `crates/lsm-cloud`:
1. **`ASTRFL01` Roundtrip & Corruption Tests**: Encode/decode `BlockedBloom` and `Snarf` across multi-column, multi-leaf tables (including empty leaves); verify CRC32 rejection on header/body bit flips.
2. **Parallel Write & Zero-Reparse Compaction Tests**: Verify `append_parallel` and `compact_with_options` produce identical zero-FN `.flt` sidecars.
3. **MOW `SnapshotStore` Live HTAP + Compaction + GC Test**: Concurrent readers running DataFusion SQL with `Int64Range` and `StrEq` predicates while writer inserts/updates/deletes and background L0→L1 compaction runs; verify 100% generation-exact parity and orphan `.flt` cleanup.
4. **DataFusion 56.0 SQL Equivalence & `EXPLAIN` Test**: Verify `EXPLAIN` shows `leaf_filters=true`, `SchemalessScanStats::filter_pruned_leaves > 0`, and 100% exact parity against `Table::open_without_filters` on `Int64Range`, `StrEq`, `StrContains`, and hybrid `TextMatch + Int64Range`.
5. **Cloud `BlobStore` + `NvmeColumnCache` + `CloudSnapshotPublisher` Test**: Verify `.flt` is published to `LocalFsBlobStore`, loaded in 1 GET, cached on Tier-2 NVMe, and prunes remote `.amax` column Range-GETs to **0 data-column GETs** on empty queries!

---

## 6. Stage 10 End-to-End Benchmark Suite (`lsm-schemaless-bench stage10`)

Add subcommand `stage10 <jsonbench_dir> <work_dir>` in `crates/lsm-schemaless-bench` executing 3 production end-to-end experiments across **8.40M real documents** (`Bluesky 1M`, `http_logs 2.71M`, `BGL 4.75M`):

1. **`docs/stage10-leaf-filter-footprint.csv`** (**Exp 1 — Persistent `.flt` Sidecar Size, 8T Build Overhead & Open Latency**):
   - Build `ASTRSC05-15K` WITH vs WITHOUT persistent `.flt` (and WITH `.flt + .inv` unified!):
     - **Bluesky 1M**: `SNARF (14 bpk)` on `$.time_us` + `BlockedBloom (12 bpk)` on `$.did`
     - **`http_logs` 2.71M**: `BlockedBloom (12 bpk)` on `$.clientip` + `SNARF (14 bpk)` on `$.timestamp`
     - **`BGL` 4.75M**: `BlockedBloom (12 bpk)` on `$.node` + `SNARF (14 bpk)` on `$.timestamp`
   - Columns: `corpus,config,amax_mb,flt_mb,inv_mb,total_mb,build_8t_secs,open_ms`.

2. **`docs/stage10-leaf-filter-sql-e2e.csv`** (**Exp 2 — End-to-End DataFusion 56.0 SQL & Cloud-S3-Simulated Remote Read Speedup, `1T` & `8T`, Cold & Warm**):
   - Compare **`ZoneMap-Only (SQL)`** vs **`Persistent .flt (SQL)`** (exact same `.amax` file!) on **8 real DataFusion 56.0 SQL queries** (`100% exact_parity = true`):
     - `BSKY-LF1`: Bluesky `time_us` orthogonal `R=500 µs` micro-window (`SELECT COUNT(*) WHERE json_get_i64(_doc, '$.time_us') BETWEEN a AND b`)
     - `BSKY-LF2`: Bluesky `time_us` orthogonal `R=5000 µs` micro-window + payload agg (`COUNT(*), AVG(LENGTH(text))`)
     - `BSKY-LF3`: Bluesky `$.did` high-cardinality point lookup (`SELECT COUNT(*), AVG(LENGTH(text)) WHERE json_get_str(_doc, '$.did') = '...'` — mixed hit + miss batch)
     - `BSKY-LF4`: Bluesky `$.did` exact point miss (`WHERE json_get_str(_doc, '$.did') = 'did:plc:nonexistent...'`)
     - `HTTP-LF1`: `http_logs` 2.71M `$.clientip` high-cardinality point lookup (`SELECT COUNT(*), SUM(size) WHERE json_get_str(_doc, '$.clientip') = '...'` — mixed hit + miss)
     - `HTTP-LF2`: `http_logs` 2.71M `$.clientip` exact point miss
     - `BGL-LF1`: `BGL` 4.75M `$.node` high-cardinality point lookup (`SELECT COUNT(*), SUM(LENGTH(message)) WHERE json_get_str(_doc, '$.node') = '...'` — mixed hit + miss)
     - `BGL-LF2`: `BGL` 4.75M `BGL-FT5` hybrid `TextMatch('error') + timestamp >= 1135785605` (verifying the Stage 8 CBO leaf-count bypass speedup too!)
   - Also measure **Cloud Simulated `S3-Standard (20 ms)`** remote `.amax` Range-GETs saved on `BSKY-LF1`, `BSKY-LF4`, and `BGL-LF1` via `MeteredBlobStore` over `LocalFsBlobStore`!
   - Columns: `corpus,query,threads,mode,storage,config,median_ms,leaves_total,avg_leaves_scanned,filter_pruned_leaves,remote_gets,exact_parity`.

3. **`docs/stage10-leaf-filter-live-htap.csv`** (**Exp 3 — Live MOW Mixed HTAP With Persistent `.flt` + `.inv`, `4R + 1W`, `10 s`, Bluesky 1M & BGL 4.75M**):
   - Compare `ASTRSC05-MOW-ZoneMap-SQL` vs **`ASTRSC05-MOW-LeafFilter-SQL`** (persistent `.flt` rebuilt on every flush & background L0→L1 compaction!) under mixed high-cardinality point lookups (`$.did` / `$.node`) + orthogonal `time_us` windows + structured SQL while `1` writer commits durable 1k-doc batches!
   - Columns: `corpus,engine,readers,writers,seconds,read_qps,read_p50_ms,read_p95_ms,write_ops_per_s,commit_p50_ms,verified_reads,exact_parity`.

4. **`docs/stage10-leaf-filters-raw-report.md`**: Concise markdown summary + captured `EXPLAIN` plans showing `leaf_filters=true`.
5. **`scripts/plot_stage10_leaf_filter_figures.py`**: Generates `fig58_stage10_persistent_leaf_filters_sql.png` & `fig59_stage10_leaf_filters_cloud_and_htap.png` (300 DPI).

---

## 7. Execution & Delivery Plan

1. Implement Stage 10 across `crates/lsm-engine`, `crates/lsm-table`, `crates/lsm-cloud`, and `crates/lsm-schemaless-bench`.
2. Pass `cargo clippy --offline --locked --workspace --all-targets -- -D warnings`, `cargo test --offline --locked --workspace`, and `cargo build --offline --locked --release -p lsm-schemaless-bench` with **0 new deps in `lsm-engine`**.
3. Run `target/release/lsm-schemaless-bench stage10 bench-data/jsonbench-run bench-data/stage6-work` on host, generate & visually verify `fig58`–`fig59`, write Chinese deep-dive report `docs/stage10-leaf-filters-deep-dive-report.md`, update `README.md`, audit privacy, commit cleanly, and push to `origin main`.
