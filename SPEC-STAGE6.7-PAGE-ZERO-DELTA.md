# SPEC: Stage 6.7 — Page Zero Delta-Strings PK Compression, Restart-Point Lookup & Tunable Leaf Granularity (`ASTRSC03`, Alkowaileet & Carey PVLDB 2022, §4.2–4.3)

## 1. Objective
Implement Section 4.2 & 4.3's storage-density and leaf-granularity optimizations from Alkowaileet & Carey (PVLDB 2022) inside `crates/lsm-engine/src/schemaless/` — with **zero new external dependencies** and **full backward read compatibility for both `ASTRSC01` and `ASTRSC02`**:

1. **Slash Page Zero disk & memory overhead (`ASTRSC03`)**:
   - In `ASTRSC02`, `PageZero` on Bluesky 1M consumed **`29.81 MB`** (`15.4%` of the entire `193.89 MB` file!) because prefix-coded keys and raw 8-byte `u64` sequences were stored uncompressed on disk and eagerly inflated into **989,399 individual heap `Vec<u8>` `RowMeta` structs** on `Table::open()`.
   - Upgrade to **`ASTRSC03`**:
     - **Restart-Point Prefix-Compressed `KeyBlock` (`RESTART_INTERVAL = 16`)**: Prefix-delta-encode sorted primary keys with a full key every 16 rows + a compact `u32` restart-offset table for **$O(\log(N/16))$ point-lookup binary search without unpacking all keys**!
     - **ZigZag Delta-Varint `seq` Stream**: Compress per-row `u64` sequence numbers (instead of raw 8 bytes/row = `7.92 MB`).
     - **LZ4-Compressed Page Zero Framing**: Compress the `KeyBlock` + `SeqBlock` (and Page Zero body, with automatic uncompressed fallback when incompressible, CRC32 verified) on disk!
     - **Zero Per-Row Heap Allocations on `Table::open()`**: Store `live_bits: Vec<u64>` (bit-packed live mask with `all_live` fast path!) plus flat `KeyBlock` / lazy-decoded key+seq payload instead of `989,399` heap `Vec<u8>` allocations!
2. **Tunable Leaf Granularity (`max_leaf_rows`, Alkowaileet §4.3)**:
   - Replace the hardcoded `MAX_LEAF_ROWS = 4096` limit with a configurable **`max_leaf_rows: usize`** (valid range `1..=65_535`, matching `u16` `SelectionVector` ordinals; keep a clean `TableOptions { max_dynamic_paths, max_leaf_rows, path_policy }` or builder/constructor while keeping existing default entrypoints clean and ergonomic).
   - Enable empirical head-to-head evaluation across **`leaf_rows ∈ {4_096, 15_000, 32_768}`** (where `15,000` is Alkowaileet §4.3's exact paper default!) measuring **Footprint (Total MB + Page Zero MB)**, **`Table::open()` Latency & Resident Metadata Bytes**, **Analytical Queries (`SQ1`–`SQ7` cold & warm)**, and **Point Lookups (`1,000` random live AT-URIs + `1,000` missing keys, cold & warm)**!

## 2. Core Engine Design (`crates/lsm-engine/src/schemaless/`)

### 2.1 `ASTRSC03` On-Disk & In-Memory `PageZero` Layout
Keep `Table::open` seamlessly reading **`ASTRSC01`**, **`ASTRSC02`**, and **`ASTRSC03`** (verified by frozen fixtures for both `ASTRSC01` and `ASTRSC02`!).
For `ASTRSC03`:
1. **Page Zero Wire Layout**:
   - Split Page Zero cleanly into:
     - **Meta Header** (LZ4-framed with 1-byte codec flag + CRC32): `first_pos: u64`, `row_count: u32`, `live_rows: u32`, `min_key`, `max_key`, bit-packed `live_bits`, `SchemaTree`, `ColumnMeta[]` (offsets, wire/raw sizes, encoding, `max_def`/`max_rep`, `present_count`, 8B `min_prefix`/`max_prefix`), `shared_bucket_count`, `OverflowIndex` (when non-empty), `SharedBucketMeta[]`, and `(key_block_offset, key_block_wire_size, key_block_raw_size)`.
     - **Compressed `KeySeqBlock`** (stored right after the meta header inside the leaf's Page Zero region — OR as an on-demand cached block referenced by `PageZero` so **pure analytical scans (`SQ1`–`SQ7`) NEVER EVEN DECOMPRESS OR HOLD THE PK/SEQ BYTES IN RAM!!**):
       - **YES! Storing `KeySeqBlock` as a dedicated LZ4-compressed restart-point block (cached in `BlockCache` on demand when `lookup_key`, `rows()`, or `compact()` needs keys/seqs!)** gives BOTH:
         1. Huge on-disk compression (Delta-Strings + ZigZag Delta-Varint `seq` + LZ4), AND
         2. **Ultra-lean `Table::open()` & ultra-low resident RAM** (analytical scans only need `live_bits`, `row_count`, `min_key`/`max_key`, `SchemaTree`, and `ColumnMeta` — NOT 1M primary keys!!), AND
         3. Fast **$O(\log(N/16))$ point lookup** via the restart-point table inside the cached `KeySeqBlock`!
   - Wait — ensure **exact accounting** in all reports: report BOTH `meta_header_bytes` AND `key_seq_block_bytes` AND their sum (`total_page_zero_bytes = meta_header_bytes + key_seq_block_bytes`) so disk comparison against Stage 6 / 6.5's `29.81 MB` Page Zero is 100% transparent and apples-to-apples!

### 2.2 Restart-Point `KeySeqBlock` & Point Lookup API
Inside `KeySeqBlock` (`RESTART_INTERVAL = 16`):
- Encoded sequentially in blocks of 16 sorted keys:
  - At every `i % 16 == 0`: record `offset` in `restarts: Vec<u32>`, store `shared = 0` + full key bytes.
  - At `i % 16 != 0`: store `shared = common_prefix_len(prev, key)` varint + suffix length varint + suffix bytes.
- Store `seqs` separately inside `KeySeqBlock` as ZigZag Delta-Varint (`seq[0]`, then `zigzag(seq[i] - seq[i-1])` varints) so `KeySeqBlock` doesn't waste CPU decoding `seq` during key binary search!
- Expose clean public APIs:
  - `Leaf::lookup_key(&self, key: &[u8]) -> Result<Option<LookupHit>>` (`LookupHit { ordinal: usize, seq: u64, live: bool }`):
    - Fast-path range check: if `key < min_key || key > max_key`, return `Ok(None)` immediately (`0 B` read!).
    - Fetch/decode `KeySeqBlock` through `BlockCache`.
    - Binary-search `restarts` to find the single 16-key group, then linear-scan at most 16 prefix-coded entries to find exact match (or confirm miss!).
  - `Table::lookup_key(&self, key: &[u8]) -> Result<Option<(usize, LookupHit)>>`:
    - Binary-search `self.leaves` by `(min_key, max_key)` in $O(\log L)$ -> delegate to the single candidate leaf!
  - `Table::get_document(&self, key: &[u8]) -> Result<Option<JsonValue>>`:
    - `lookup_key` -> if `Some((leaf_idx, hit))` and `hit.live`, assemble that single row `leaves[leaf_idx].assemble(&[hit.ordinal])?` -> return `JsonValue`! (If tombstone or missing -> `Ok(None)`.)
  - Keep `Leaf::zero.is_live(ordinal)` / `live_bits` fast (`all_live()` shortcut when `live_rows == row_count`!) and ensure all existing vectorized `execute.rs`, `assemble.rs`, and `merge.rs` work cleanly with `KeySeqBlock` + `live_bits` and support up to `65_535` rows per leaf!

### 2.3 Tunable Leaf Granularity (`max_leaf_rows`)
- Add `TableOptions` (or `WriterOptions` / `CompactOptions`) supporting:
  - `max_dynamic_paths: usize` (default `512`),
  - `max_leaf_rows: usize` (default `4_096` or `15_000` — validate `1..=65_535`, reject `0` or `> 65_535` with `Error::InvalidConfig`),
  - `path_policy: PathPolicy` (default `FrequencyRanked`).
- Ensure `compact` / `compact_with_options` respects `max_leaf_rows` when emitting output leaves (including merging 4K-row flushed runs into 15K-row or 32K-row compacted leaves!).
- Keep `SelectionVector` (`Vec<u16>`) safe up to `65_535` rows (`0..=65_534`, so `MAX_LEAF_ROWS_LIMIT = 65_535` or `u16::MAX as usize`).

## 3. Anti-Slop Verification Gates
Add/extend tests in `crates/lsm-engine/src/schemaless/tests.rs`:
1. **Restart-Point `KeySeqBlock` Exhaustive Lookup Test**: Test every single row (boundary indices `0, 1, 15, 16, 17, N-1`, tombstones, and keys strictly between adjacent keys, below `min_key`, above `max_key`) across multiple leaves -> 100% exact match for `lookup_key` and `get_document`!
2. **Tunable Leaf Granularity Test (`leaf_rows = 17, 256, 4096, 15000, 32768`)**: Verify flush + compaction across mismatched input/output leaf sizes (e.g., 256-row inputs compacted into 15,000-row output leaves) produces 100% identical `JsonValue::semantic_eq` documents and exact vectorized query results!
3. **Backward Compatibility Fixtures**: Freeze a compact `ASTRSC02` fixture (in `fixtures/astrsc02.amax`) alongside the existing `ASTRSC01` fixtures, and verify `Table::open`, `lookup_key`, `get_document`, vectorized queries, and compaction/migration to `ASTRSC03` all pass!
4. **Analytical Scan Zero-KeyBlock-Read Assertion**: Assert that running `SQ1`-style `aggregate_str_counts` or `filter_int64` on a freshly opened `ASTRSC03` table reads **ZERO `KeySeqBlock` bytes** (only column pages)!

## 4. Empirical Benchmarks (`crates/lsm-schemaless-bench`)
Benchmark **all 1,000,000 real Bluesky events + 50,000 historical churn (`943,687` live docs)** across **`ASTRSC03`** at **`leaf_rows ∈ {4_096, 15_000, 32_768}`**, directly compared against recorded **`ASTRSC02` (`4_096`)** and **`DuckDB 2.0.1 STRUCT`**:
1. **Footprint & Open Time Sweep (`leaf_rows = 4_096, 15_000, 32_768`)**:
   - Measure: `leaf_count`, `meta_header_bytes`, `key_seq_block_bytes`, `total_page_zero_bytes`, `column_data_bytes`, `total_file_bytes`, `compact_ms`, `open_ms`, and `full_943687_verify_ms` (verify ALL `943,687` live docs `semantic_eq` for EVERY leaf size!).
2. **Analytical Query Sweep (`SQ1`–`SQ7`, 3 cold/warm pairs, single-threaded, 100% exact parity)** across `4_096`, `15_000`, and `32_768`!
3. **Point Lookup Sweep (Reproducing Alkowaileet §4.3 Trade-Off!)**:
   - Sample **1,000 deterministic live AT-URIs** (spread uniformly across all 943,687 live docs) + **1,000 missing AT-URIs** (interleaved inside key ranges so they hit real leaves, not just outside table min/max!):
   - Measure across `leaf_rows ∈ {4_096, 15_000, 32_768}` (cold & warm):
     - **`lookup_key` (PK + Seq + Live check)** median & P99 µs/op and bytes read;
     - **`get_document` (Full JSON document assembly by PK)** median & P99 µs/op (verify all 1,000 assembled docs match the replay oracle `semantic_eq`!).

## 5. Artifacts & Hygiene
Produce clean CSVs and raw report:
- `docs/stage6.7-leaf-granularity-footprint.csv`
- `docs/stage6.7-leaf-granularity-queries.csv`
- `docs/stage6.7-leaf-granularity-point-lookups.csv`
- `docs/stage6.7-page-zero-delta-raw-report.md`

Ensure `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with zero warnings, verify `crates/lsm-engine/Cargo.toml` and `Cargo.lock` have zero new dependencies, clean up temporary work dirs under `bench-data/` (KEEP `bench-data/jsonbench-run/` and `bench-data/logbench/`!), verify `git config user.name` is `kunli`, and commit cleanly on `main` (do NOT `git push`).
