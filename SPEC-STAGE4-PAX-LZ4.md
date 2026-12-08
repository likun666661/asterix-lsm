# SPEC: Stage 4.6 — PAX LZ4 Column Compression, 16 KiB Sub-Pages & Per-Page Decoded BlockCache

## 1. Objective
Upgrade `asterix-lsm`'s PAX columnar SSTable engine (`crates/lsm-engine/src/sstable/`) to close the disk-footprint and low-fanout payload-read gap against `Tantivy 0.27.0` **without sacrificing** our zero-decompression warm scan advantage (`FTQ3`) or online WAL mutation throughput:

1. **Pure-Rust LZ4 Compression for Wide `ColumnType::Bytes` Columns**:
   - Add only `lz4_flex = { version = "0.11", default-features = false }` (pure Rust, safe, zero C/FFI dependencies; keep `lsm-engine` 100% free of Arrow/DataFusion/Tantivy) to `crates/lsm-engine/Cargo.toml`.
   - Keep `PRIMARY_KEY_COLUMN`, `SEQUENCE_COLUMN`, `ColumnType::Int64`, and `ColumnType::DictBytes` **uncompressed** so Zone Map filtering, primary key binary search, and low-cardinality dictionary scans (`JQ1`/`JQ2`/`FTQ5`) incur zero decompression overhead.
   - Compress `ColumnType::Bytes` blocks and PAX sub-pages using LZ4 with a **1-byte codec prefix** inside the CRC32-protected payload:
     - `0x00`: Raw uncompressed payload (`[0x00][raw_bytes...][crc32]`).
     - `0x01`: LZ4 block compressed payload (`[0x01][raw_len: u32 LE][lz4_bytes...][crc32]`).
   - **Incompressible Fallback Guard**: Only emit `0x01` if `1 + 4 + lz4_bytes.len() <= raw_bytes.len() * 7 / 8` (at least 12.5% savings). Otherwise emit `0x00` raw so incompressible blobs never waste CPU.
   - **CRC32 on On-Disk Wire Bytes**: Compute CRC32 over the compressed wire payload (smaller & faster to verify) and verify it **once on disk read / cache miss**.
   - **Clean Format Versioning**: Introduce `PAX_MAGIC_V2 = b"ASTRPX02"` for newly written PAX SSTables while retaining full read compatibility with legacy `PAX_MAGIC_V1 = b"ASTRPX01"` (uncompressed blocks without codec prefix).

2. **16 KiB Sub-Pages + Per-Page Decoded `BlockCache` (Eliminating Stripe Read Amplification & Warm CRC32 Overhead)**:
   - Lower `PAGE_BYTES` in `crates/lsm-engine/src/sstable/pax_pages.rs` from `32 << 10` (32 KiB) to **`16 << 10` (16 KiB)** to match Tantivy's 16 KiB DocStore block granularity (~6 KiB compressed on disk for Bluesky JSON).
   - **Fix the Stripe-Level Cache & Warm CRC32 Bottleneck in `Pages::read`**:
     - Previously, `Pages::read` with `cache = Some(...)` fetched the entire 8 MB stripe into one `BlockKey` as raw wire bytes and re-ran `checked_payload` (CRC32) across all pages on every warm cache hit!
     - Replace this with **per-page caching** keyed by `(tree_id, table_id, page.handle.offset)`:
       1. Determine `needed` pages from `selection` (or all pages if `selection.is_none()`).
       2. Probe `BlockCache` for each needed page. On hit (`CachedBlock::Column(decoded_bytes)`), **zero disk I/O, zero CRC32, zero LZ4 decompression** — wrap directly into `ColumnChunk::decode_slice(..., 0..decoded_bytes.len(), None)`.
       3. For remaining cache-missed pages, coalesce contiguous runs of missing pages `[start..end]` into a single sequential `read_span(file, span)` I/O.
       4. For each missed page in the span: verify CRC32 once, LZ4-decompress once into `Arc<Vec<u8>>`, record true on-disk read bytes (`page.handle.size`) to `BlockCache` / `GhostCache` / `reads` stats, and insert `CachedBlock::Column(Arc::clone(&decoded))` into `BlockCache`!
       5. When `cache` is `None` (`fill_cache = false` streaming scans), coalesce contiguous `needed` runs with `read_span`, verify CRC32 + LZ4-decompress per page, and never pollute `BlockCache`.
   - **Fix `Table::pax_point` for Paged Columns**:
     - When `pax_point` reads a column backed by `Pages`, fetch only the needed single row (`selection = Some(&[row as u32])`) via `read_pax_column` instead of loading the entire 8 MB stripe into `PointStripe`, relying on the new per-page decoded `BlockCache` for reuse across repeated lookups.
   - **Update `Pages::decode` Validation for Compressed Pages**:
     - For `ASTRPX02`, a valid compressed sub-page can be much smaller than `(page_rows + 2) * 4` bytes; validate `handle.size >= 5` (1-byte codec + 4-byte CRC32) on `V2` while preserving the stricter bound on `V1`.
     - Guard against corrupt/malicious `raw_len` on decompression (e.g., cap `raw_len` to a sane upper bound such as `64 MiB` and verify `decompressed.len() == raw_len`).

3. **Keep `BlockCache` / Ch. 6 Memory Tuner Integrity 100% Intact**:
   - `BlockCache::insert(key, CachedBlock::Column(decoded), page.handle.size)` charges memory by `decoded.capacity()` (actual RAM used) while recording `disk_bytes = page.handle.size` (actual compressed disk bytes saved) for `GhostCache` / `MemoryTuner`.
   - Verify all existing Stage 1, Stage 2, Stage 3 (Ch. 6), Stage 4 (inverted), and Stage 4.5 (Tantivy) tests pass without regression.

## 2. Verification & New Tests (`crates/lsm-engine`)
Add targeted unit tests covering:
1. **LZ4 Round-Trip & Savings**: Build a PAX SSTable with compressible JSON-like `Bytes` (both paged `> 32 KiB` and non-paged), verify file size shrinks significantly (> 2× on repetitive JSON), verify `codec == 0x01` is exercised, and verify full scan, filtered scan, ordinal scan, and point lookup return byte-identical values.
2. **Incompressible Fallback**: Build a PAX SSTable with pseudo-random/high-entropy `Bytes` and verify it falls back cleanly to `codec == 0x00` with exact round-trip parity.
3. **Corruption Detection**: Flip a bit inside a compressed PAX sub-page payload and inside a compressed header/CRC and assert `Table` returns a corruption error (no panic, no silent bad data).
4. **Per-Page Cache Granularity & Zero-Reverify Warm Hit**: Query 1 row in a multi-page PAX stripe with `BlockCache` enabled; assert `column_bytes_read` is strictly smaller than the full stripe size (only the touched compressed page was read) and that a second warm query to the same row reports `0` bytes read and `0` primary block reads.
5. **Workspace Verification**: `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` must pass with 0 warnings.

## 3. Re-Benchmarking Against Tantivy 0.27.0 (Preserve v1 Baseline!)
- Do **NOT** overwrite the existing pre-LZ4 baseline CSVs (`docs/stage4-tantivy-ingest.csv`, `docs/stage4-tantivy-footprint.csv`, `docs/stage4-tantivy-queries.csv`, `docs/stage4-tantivy-raw-report.md`).
- Run `lsm-tantivy-bench` (`ingest`, `footprint`, `queries`) in a fresh temporary work directory under `bench-data/` using the cached `bench-data/jsonbench-run` input, writing output into a temporary output dir first, and then save the new artifacts as:
  - `docs/stage4-pax-lz4-ingest.csv`
  - `docs/stage4-pax-lz4-footprint.csv`
  - `docs/stage4-pax-lz4-queries.csv`
  - `docs/stage4-pax-lz4-raw-report.md`
- Ensure the host is idle (low load average, release build completed before timing) and run serially (`ingest` -> `footprint` -> `queries`).
- Verify 100% exact parity across all 943,687 live rows and all 6 queries (`FTQ0`–`FTQ5`, count-only & payload-agg, exact length sum and sorted PKs).

## 4. Constraints
- Do NOT touch `Tantivy` configuration or weaken Tantivy in any way.
- Keep `crates/lsm-engine` free of Arrow/DataFusion/Tantivy dependencies (only add `lz4_flex`).
- Author git commits using local repo config (`kunli <90952590+likun666661@users.noreply.github.com>`).
- Do NOT push to GitHub (the coordinator will review, plot before/after figures, update deep-dive report & README, audit, and push).
