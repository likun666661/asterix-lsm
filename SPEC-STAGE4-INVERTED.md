# SPEC-STAGE4-INVERTED — Hybrid FST + 2-Bit Inline / FOR-Delta / Roaring Inverted Index Integrated with LSM + MutableBitmap + DataFusion

## Goal

Implement a production-grade, general-purpose **3-tier hybrid inverted index** directly integrated into `asterix-lsm` (per-SSTable `.inv` sidecars synchronized with flush, compaction, crash recovery, and `MutableBitmap` live-row filtering) and Apache DataFusion SQL, then benchmark it on the **real 1,000,000-event ClickHouse JSONBench Bluesky dataset (+ 50,000 historical updates & deletes, 943,687 live rows)** against:
1. **`asterix-lsm-htap` without inverted index** (PAX columnar scan + streaming JSON), and
2. **`DuckDB v2.0.1`** (native JSON extraction + exact token matching, single-threaded `threads = 1`).

Plus run a rigorous **dictionary & posting-codec ablation** on the real Bluesky 1M token corpus quantifying every piece of the design:
- `DirectFst` (monolithic `fst::Map` storing `term -> tagged_u64`) vs. `BlockFst` (sparse `fst::Map` anchor index + prefix-compressed `.dct` blocks storing `tagged_u64`), and
- `PureRoaring` vs. `Inline+Roaring` vs. **Full 3-Tier Hybrid (`Inline <= 2` + `FOR-Delta` + `Roaring`)**.

---

## Non-Negotiable Engineering Constraints

1. **Zero Arrow/DataFusion dependency in `crates/lsm-engine`**: `lsm-engine` may add ONLY lean pure-Rust indexing crates (`fst = "0.4"` and `roaring = "0.10"` or `"0.11"`). Zero SQL/Arrow crates in `lsm-engine`.
2. **100% Backward Compatibility**: All existing Stage 1, Stage 2, Stage 2.5/2.6 (PAX HTAP), and Stage 3 (Ch. 6 Memory Pool + Tuner) tests and CSV/report baselines MUST remain untouched and 100% passing.
3. **Strict Single-Threaded SQL Parity**: DataFusion `target_partitions = 1`, `worker_threads = 1` vs. DuckDB `threads = 1`.
4. **100% Exact SQL & Mutation Semantics**:
   - Tokenization MUST be completely deterministic and shared verbatim between indexing, MemTable overlay scanning, `asterix-lsm` non-indexed baseline, and DuckDB verification queries (ASCII alphanumeric + Unicode letter/digit lowercased tokens, or exact documented ASCII-word tokenizer `[a-z0-9]+` lowercased so DuckDB's `regexp_extract_all` / `string_split_regex` or SQL predicate matches **100.00% row-for-row identically** on all 943,687 live rows!).
   - Recommendation: use a crisp, fast, unambiguous **ASCII-lowercase identifier/word tokenizer** (split on any non-ASCII-alphanumeric byte, lowercase ASCII `A-Z -> a-z`, drop tokens with `len < 2` or `len > 64`) so both Rust (`has_token` / `.inv` builder) and DuckDB (`regexp_matches(lower(json_extract_string(raw_json, '$.commit.record.text')), '(^|[^a-z0-9])<token>([^a-z0-9]|$)')`) define the **exact same mathematical predicate** with zero Unicode version drift!
   - Verify **every single query result matches 100% identically** across: (a) `asterix-lsm-htap` with `.inv` (`BlockFst` and `DirectFst`), (b) `asterix-lsm-htap` without `.inv` (PAX scan), and (c) `DuckDB v2.0.1`!
5. **Zero Warnings & Serial Execution**: Pass `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` BEFORE timing any benchmark. Run all benchmarks serially.
6. **Git Isolation**: Commit cleanly on `main` using local git config (`kunli`). Do NOT `git push`.

---

## Architecture — Hybrid Inverted Index (`crates/lsm-engine/src/inverted/`)

### 1. Exact 2-Bit Tagged `u64` Posting Descriptor

Every term in a segment's inverted index maps to a single tagged `u64` (`tag = val & 0b11`, `payload = val >> 2`, 62 payload bits):

| Tag (`val & 0b11`) | Tier | Cardinality (`df`) | 62-Bit Payload Encoding | `.pst` Disk I/O |
| :---: | :--- | :---: | :--- | :---: |
| **`0b00`** | **Inline Single** | `df == 1` | `doc_id` (`u32` / up to 62 bits) directly in payload | **0 bytes (ZERO `.pst` I/O!)** |
| **`0b01`** | **Inline Pair** | `df == 2` | `(doc1 as u64) \| ((doc2 as u64) << 31)` (sorted `doc1 < doc2`, supports up to $2^{31}-1$ docs/SSTable) | **0 bytes (ZERO `.pst` I/O!)** |
| **`0b10`** | **FOR-Delta Bitpacked** | `3 <= df <= roaring_threshold` (default `roaring_threshold = 2048` or `4096`) | Byte offset into `.pst` region (packed 62-bit offset; posting header at offset stores `df` + block metadata) | 1 sequential `.pst` read |
| **`0b11`** | **Roaring Bitmap** | `df > roaring_threshold` | Byte offset into `.pst` region (header stores `byte_len` + serialized `roaring::RoaringBitmap`) | 1 sequential `.pst` read |

*Note*: Ensure `doc_id` fits in 31 bits (`< 1 << 31`); for any SSTable with $\ge 2^{31}$ entries (impossible in practice, assert cleanly), fall back to `0b10`.

### 2. Custom SIMD-Friendly FOR-Delta + Bitpacking Codec (`inverted/for_delta.rs`)

Implement a clean, zero-unsafe (or minimal safe) **Frame-of-Reference + Delta + Bitpacking** codec for `0b10` medium posting lists:
- Partition sorted `doc_id: u32` list into blocks of `BLOCK_SIZE = 128` docs (with a compact tail block for the remainder `< 128`).
- Each block stores:
  - `first_doc: u32`, `last_doc: u32` (enabling O(1) block-level `skip_to(target)` during multi-term `AND` intersection without decompressing skipped blocks!),
  - `count: u8`, `bit_width: u8` (`0..=32`, max bit width of consecutive deltas `doc[i] - doc[i-1] - 1` within the block),
  - Packed bitstream of `(count - 1) * bit_width` bits (using `u64` word packing for fast decode).
- Support both:
  - Full decode into `Vec<u32>` / `RoaringBitmap`, AND
  - Fast sorted intersection (`intersect_for_delta`, `intersect_for_with_roaring`) with block-level skipping!

### 3. Dictionary Layouts (`DictLayout::{DirectFst, BlockFst}`) & `.inv` File Format (`inverted/format.rs`)

Support two cleanly switchable dictionary layouts via `InvertedIndexConfig`:
1. **`DirectFst`**:
   - Uses BurntSushi `fst::Map` directly mapping `term -> tagged_u64`!
   - Simple, faithful to the original 1-layer FST prototype; lets us measure exact FST suffix-minimization overhead from non-monotonic inline `doc_id` payloads.
2. **`BlockFst`** (default for production HTAP mode, inspired by ClickHouse `.idx/.dct` & Tantivy):
   - Groups sorted `(term, tagged_u64)` entries into prefix-compressed blocks (e.g. `128` terms/block).
   - Stores a tiny sparse **`fst::Map`** mapping each block's **first (anchor) term -> monotonically increasing block offset** (maximal FST prefix + suffix compression!).
   - Lookup runs FST predecessor/floor search to locate the single `.dct` block, reads/decodes that tiny block (cached or direct), and binary-searches/scans for `term -> tagged_u64`!

Both layouts write a single self-contained, CRC32-checksummed **`.inv` sidecar file** (`<table_id:06>.inv`) per SSTable containing:
- Magic + version + `DictLayout` + `PostingPolicy` (`Hybrid3Tier`, `InlineRoaring`, `PureRoaring`) + `roaring_threshold`
- `.pst` region (FOR-Delta blocks & serialized Roaring bitmaps, CRC32-verified per chunk or section)
- `.dct` region (for `BlockFst`)
- `.fst` region (BurntSushi `fst::Map` bytes)
- Fixed-size footer with section offsets, sizes, per-tier term/byte stats, and footer CRC32!

### 4. Full LSM Lifecycle Integration + `MutableBitmap` Live Filtering (`crates/lsm-engine`)

Wire `InvertedIndexConfig` cleanly into `EngineConfig`:
- User supplies an `Arc<dyn Fn(&[u8], &mut dyn FnMut(&str)) + Send + Sync>` tokenizer/extractor (so `lsm-engine` stays schema-agnostic — Bluesky extracts `$.commit.record.text` via our zero-allocation streaming JSON extractor and emits lowercase ASCII tokens!).
- **Flush & Compaction**: Whenever an SSTable is built (row or PAX) and `inverted_index` is enabled, collect `(term, entry_ordinal)` for all live non-tombstone entries, build `<id:06>.inv`, fsync cleanly BEFORE manifest publish!
- **Manifest & Orphan Cleanup**: Track `.inv` sidecars alongside `.sst` / `.bmap` so obsolete `.inv` files are deleted when superseded SSTables are dropped, and orphan `.inv` files are cleaned up on reopen.
- **`DB::query_inverted(...)` API**:
  - Supports `InvertedQuery::{Term(String), All(Vec<String>), Any(Vec<String>)}` + optional `filter_bounds: (Option<i64>, Option<i64>)` (combines SSTable component Zone-Map pruning with `.inv` lookup!) + `projected_columns: &[usize]` (for PAX SSTables, directly late-materializes ONLY the matched `doc_id` ordinals from PAX stripes/pages!!).
  - Takes a consistent lock-free snapshot (same `inner.state.lock()` discipline as `scan_columnar`: snapshots `table`, `bitmap` words, `active` memtable, `immutable` memtables, `pending` set, then immediately releases the lock!).
  - For each non-pruned SSTable:
    1. Evaluates the inverted query (`Term`, `All` sorted smallest-posting-first with inline/FOR-Delta/Roaring fast intersections, or `Any` union) using `.inv` — tracking exact metrics: `inline_hits`, `for_delta_hits`, `roaring_hits`, `pst_bytes_read`, `dict_bytes_read`, `bitmap_rows_filtered`.
    2. **Live Filtering via `MutableBitmap`**: Immediately filters matched ordinals against the snapshotted `MutableBitmap` (`!bitmap.is_deleted(ord)`), discarding all updated/deleted historical versions with zero primary-column I/O!
    3. If zero live ordinals survive, skip the SSTable completely! Otherwise fetch ONLY the surviving ordinals' projected columns from the PAX SSTable!
  - For any non-empty `active` / `immutable` MemTable entries, run the same tokenizer in-memory so **read-your-own-writes** is 100% consistent!

### 5. DataFusion SQL Integration (`crates/lsm-jsonbench`)

Register three scalar UDFs in DataFusion (`has_token`, `has_all_tokens`, `has_any_tokens`) and push them down into `BlueskyTableProvider` -> `BlueskyInvertedIndexExec`:
- `has_token(raw_json, 'term')`
- `has_all_tokens(raw_json, 't1', 't2')` (or space-separated / variadic args — pick clean SQL syntax, e.g., `has_token(raw_json, 'rust')`, `has_token(raw_json, 'a') AND has_token(raw_json, 'b')` pushed down as `InvertedQuery::All`, and `has_token(raw_json, 'a') OR has_token(raw_json, 'b')` pushed down as `InvertedQuery::Any`! **Using standard SQL `AND` / `OR` over `has_token(raw_json, '...')` is SO clean and idiomatic!**).
- When `BlueskyTableProvider::scan` sees `has_token(...)` filters (optionally combined with `time_us` bounds):
  - Plan `BlueskyInvertedIndexExec` exposing full physical metrics: `inline_hits`, `for_delta_hits`, `roaring_hits`, `dict_bytes_read`, `pst_bytes_read`, `bitmap_rows_filtered`, `primary_column_bytes_read`, `components_pruned/total`.
  - When `COUNT(*)` or `COUNT(pk)` needs zero payload columns, emit row counts / empty projection directly from `.inv` + `MutableBitmap` with **0 bytes of `raw_json` read**!

---

## Mandatory Anti-Slop Tests

1. `for_delta_codec_roundtrip_and_skip_intersection_proptest` (in `lsm-engine`): randomized + boundary tests (0, 1, 2, 3, 127, 128, 129, 4096, sparse gaps, dense runs) verifying exact encode/decode and `intersect` equivalence against `BTreeSet`!
2. `hybrid_inverted_index_all_three_tiers_and_both_fst_layouts` (in `lsm-engine`): verifies exact encoding into `0b00` (inline single, 0 `.pst` bytes read), `0b01` (inline pair, 0 `.pst` bytes read), `0b10` (FOR-Delta), `0b11` (Roaring) across both `DirectFst` and `BlockFst`, plus CRC32 corruption detection!
3. `inverted_index_live_matches_reference_under_updates_deletes_and_compaction` (in `lsm-engine`): randomized churn test with creates, updates (changing text so old tokens MUST disappear via `MutableBitmap` and new tokens MUST appear via MemTable/new SSTables!), deletes, mid-compaction Side-file marks, and reopen recovery — asserting **100% exact equivalence** against a naive full-table scan for `Term`, `All`, `Any`, and `Term + TimeBounds`!
4. `bluesky_inverted_sql_matches_pax_scan_and_duckdb_with_zero_pst_on_inline` (in `lsm-jsonbench`): verifies `has_token`, `AND`, `OR`, and `AND time_us >= ...` produce identical results across `.inv` pushdown, PAX non-indexed scan, and DuckDB, AND asserts `pst_bytes_read == 0` on `df <= 2` inline queries!

---

## Benchmarks & Deliverables (`lsm-jsonbench run-inverted`)

Reuse the exact cached **Bluesky 1M** dataset in `bench-data/jsonbench-run/{native.csv, churn.csv, live-model.csv, manifest.json}` (do NOT overwrite any v1, HTAP v2, or DuckDB baseline CSVs!):

### Benchmark 1 — Real Bluesky 1M Corpus Codec & FST Layout Ablation
On the real 943,687 live Bluesky posts (all tokens extracted from `$.commit.record.text` after 1M replay + 50k mutations):
- Measure exact vocabulary statistics: total unique terms, total postings, and **tier distribution** (`df == 1`, `df == 2`, `3 <= df <= 2048`, `df > 2048` — % of terms and % of postings!).
- Compare **6 index configurations** on the exact same settled SSTables:
  1. `DirectFst + PureRoaring`
  2. `DirectFst + Inline+Roaring`
  3. `DirectFst + Hybrid3Tier (Inline + FOR-Delta + Roaring)`
  4. `BlockFst + PureRoaring`
  5. `BlockFst + Inline+Roaring`
  6. `BlockFst + Hybrid3Tier (Inline + FOR-Delta + Roaring)`
- Record exact: `fst_bytes`, `dct_bytes`, `pst_bytes`, `total_inv_bytes`, `build_ms`, `bits_per_posting`, and average cold/warm lookup latency per tier!
- Emit `docs/stage4-inverted-ablation.csv`.

### Benchmark 2 — End-to-End Full-Text SQL Showdown: `asterix-lsm + Hybrid .inv` vs. `PAX Scan (No .inv)` vs. `DuckDB 2.0.1`
Deterministically select 5 real tokens/queries from the settled 943,687-row Bluesky corpus (logged in `manifest` / report so 100% reproducible, no cherry-picking):
- **FTQ1 (Inline `df = 1..2`, 0 `.pst` bytes read!)**: `SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE has_token(raw_json, '<rare_token>')`
- **FTQ2 (Medium FOR-Delta, `df ~ 100..500`)**: `SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE has_token(raw_json, '<med_token>')`
- **FTQ3 (Dense Roaring, `df > 5,000`, Count-Only -> 0 `raw_json` bytes read!)**: `SELECT COUNT(*) FROM bluesky WHERE has_token(raw_json, '<dense_token>')`
- **FTQ4 (Hybrid Multi-Term `AND`: Dense Roaring ∩ Medium FOR-Delta)**: `SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE has_token(raw_json, '<dense_token>') AND has_token(raw_json, '<med_token2>')`
- **FTQ5 (Multi-Term `OR` + Recent 30s Time Filter)**: `SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE (has_token(raw_json, '<med_token>') OR has_token(raw_json, '<med_token2>')) AND time_us >= <T1-30s>`

Run 3 cold/warm pairs serially for:
1. `asterix-lsm-inv (BlockFst + Hybrid3Tier)`
2. `asterix-lsm-inv (DirectFst + Hybrid3Tier)`
3. `asterix-lsm-pax (No .inv baseline)`
4. `DuckDB v2.0.1` (exact matching SQL on `duckdb-indexed-single.duckdb`, `threads = 1`, via `scripts/run_duckdb_inverted.py`)

Verify **100% exact row counts & exact integer length sums** across all 4 engines on every timed repetition!
Emit:
- `docs/stage4-inverted-sql.csv`
- `docs/stage4-inverted-raw-report.md` (with full corpus stats, ablation table, SQL showdown table, `EXPLAIN ANALYZE`, and reproduction commands).

Commit cleanly on `main` as `kunli` (do NOT `git push`).
