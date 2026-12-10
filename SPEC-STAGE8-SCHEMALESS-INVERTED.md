# SPEC-STAGE8-SCHEMALESS-INVERTED — Unified 3-Tier Inverted Index (`.inv`) Inside Schemaless `ASTRSC05` + DataFusion 56.0 SQL + MOW Live HTAP

## 1. Goal & Motivation

In Stages 4–5 we proved that a **3-Tier Hybrid Inverted Index** (`BlockFst` + 2-bit tagged 62-bit inline `df<=2` + 128-doc `FOR-Delta` + `RoaringBitmap` `.inv` sidecars) delivers sub-millisecond full-text log search (`BGL3` `0.675 ms` at `8T`, `10×–100×` faster than column scans, competitive with / faster than Tantivy 0.27.0). However, that `.inv` engine lived only on the legacy fixed-schema PAX SSTables (`crates/lsm-engine/src/inverted`), leaving our flagship **Schemaless Columnar `ASTRSC05` + DataFusion 56.0 SQL + MOW Live HTAP + Cloud S3** engine without inverted-index acceleration for unstructured log/document text queries (`WHERE json_has_token(_doc, '$.message', 'error')`).

**Stage 8** unifies the 3-Tier `.inv` inverted index directly into `ASTRSC05` schemaless tables, `SnapshotStore` (MOW + background compaction), `BlobStore` / S3 cloud reads, and DataFusion 56.0 `JsonPathPushdownRule` + `SchemalessScanExec`, then benchmarks the unified system head-to-head against **ASTRSC05 column-scan (no `.inv`)** and **Tantivy 0.27.0 (tokenized JSON, `MultiSeg` & `1Seg`)** across **8.40M real documents** (`BGL` 4.75M, `http_logs` 2.71M, `Bluesky` 1M).

---

## 2. Hard Invariants & Constraints

1. **Zero new external dependencies in `crates/lsm-engine/Cargo.toml`**: Reuse existing `fst`, `roaring`, `crc32fast`, `parking_lot` already in `lsm-engine`. Keep `lsm-engine` 100% free of Arrow, DataFusion, Tokio, and HTTP crates.
2. **Zero wire-format breakage to `ASTRSC01–05`**: Existing `.amax` files remain byte-for-byte compatible and readable without any `.inv` sidecar.
3. **100% exact parity**: Every full-text query (single term, `ALL`/AND, `ANY`/OR, hybrid text + structured filter, hybrid text + time window, live MOW mutations) must return bit-exact identical counts/sums/groups across `ASTRSC05 + .inv` (DataFusion SQL & Native), `ASTRSC05` (no `.inv` column-scan fallback), Tantivy 0.27.0 (with matching tokenizer), and an independent raw-document oracle.
4. **Zero `clippy` warnings**: `cargo clippy --workspace --all-targets -- -D warnings` must pass cleanly.
5. **Preserve existing cached benchmark corpora**: Never delete `bench-data/jsonbench-run/` or `bench-data/logbench/`.

---

## 3. Storage Architecture (`crates/lsm-engine`)

### 3.1 Reusable `ASTRINV1` Slice/Blob Reader & Writer (`crates/lsm-engine/src/inverted/format.rs`)
Extend the existing Stage 4 `inverted::IndexBuilder` and `inverted::IndexReader` with zero duplication of `FOR-Delta`, `Roaring`, `BlockFst`, or CRC32 framing:
- `IndexBuilder::write_to_vec(self, docs: u32, layout: DictLayout, policy: PostingPolicy, threshold: u32) -> Result<(Vec<u8>, IndexStats)>` (or write directly to a `Write` / sub-range of a file) producing the exact `ASTRINV1` format.
- `IndexReader::open_region(source: InvSource, base_offset: u64, byte_len: u64) -> Result<Self>` where `InvSource` supports:
  - `File(Arc<File>)` (`read_exact_at` on `base_offset + rel_offset`)
  - `Blob { store: Arc<dyn BlobStore>, key: String }` (`store.get_range(&key, base_offset + rel_offset, len)`)
  - Keep existing `IndexReader::open(path)` working identically as `InvSource::File` at `base_offset = 0`.
- Keep all existing `IndexReader::evaluate(&self, query: &InvertedQuery, stats: &mut InvertedIndexStats) -> Result<Vec<u32>>` (or `RoaringBitmap` / sorted `Vec<u32>`) behavior intact.

### 3.2 Multi-Path Schemaless Sidecar Container (`ASTRSI01`, `crates/lsm-engine/src/schemaless/inverted.rs`)
A schemaless `.amax` table may index zero, one, or multiple JSON text paths (e.g. `$.message`, `$.request`, `$.commit.record.text`, or `["$.message", "$.component"]`).
- **Sidecar path convention**: For local table path `<p>` (e.g., `l0-12.amax` or `ASTRSC05-15K`), the sibling sidecar is `<p>.inv` (append `.inv` to the filename string, e.g., `l0-12.amax.inv`). For blob key `<k>`, the sibling key is `<k>.inv`.
- **Global flat ordinal mapping**:
  - Every `Table` has `leaves: Vec<Leaf>` with known `leaf.zero.row_count`.
  - Define deterministic `leaf_starts: Vec<u32>` (`leaf_starts[0] = 0`, `leaf_starts[i+1] = leaf_starts[i] + leaf[i].zero.row_count as u32`), total `total_rows: u32`.
  - Global `doc_id: u32 = leaf_starts[leaf_idx] + row_in_leaf as u32`.
  - Provide O(log L) mapping `split_hits_by_leaf(leaf_starts: &[u32], hits: &[u32]) -> Vec<(usize, Vec<u16>)>` returning only leaves that have >= 1 hit, with sorted `u16` local ordinals!
- **Tokenizer (`tokenize_ascii_alnum`)**:
  - Public reusable function `pub fn tokenize_ascii_alnum(text: &str, emit: &mut dyn FnMut(&str))`: splits on non-ASCII-alphanumeric bytes, lowercases ASCII `A–Z`, emits runs of length `2..=64` (exact match with Stage 4.5 & Stage 5).
  - Helper `pub fn tokenize_json_path(doc: &JsonValue, path: &[PathStep], emit: &mut dyn FnMut(&str))` that traverses `doc` along `path` (handling nested objects and arrays / `PathStep::Each`) and tokenizes every `JsonValue::Str(s)` encountered.
- **`ASTRSI01` Binary Format**:
  - Header (24 bytes + CRC32): magic `b"ASTRSI01"`, `version: u8 = 1`, `flags: u8 = 0`, `path_count: u16`, `total_rows: u32`, `leaf_count: u32`, reserved `[u8; 4]`, `crc32: u32`.
  - Embedded `ASTRINV1` section bytes concatenated back-to-back for each indexed path `0..path_count`.
  - Directory block: for each path: canonical path steps (using existing `wire::put_path` / `read_path`), `section_offset: u64`, `section_len: u64`, `IndexStats` summary.
  - Footer: `directory_offset: u64`, `directory_len: u64`, `directory_crc32: u32`, `footer_crc32: u32` (24 bytes total).
  - Atomic write (`temp` + `sync_all` + `rename`) so crashes never leave a half-written `.inv` sidecar.
- **Configuration (`TableOptions`)**:
  - Add `pub inverted_paths: Vec<Vec<PathStep>>` (default `Vec::new()` — zero overhead when unused!) and `pub inverted_layout: DictLayout` (default `BlockFst`), `pub inverted_policy: PostingPolicy` (default `Hybrid3Tier`), `pub inverted_roaring_threshold: u32` (default `2048`).
- **Build Integration**:
  - **`TableWriter`**: When `options.inverted_paths` is non-empty, accumulate per-path `IndexBuilder` terms in ascending global ordinal order across `append()` / `append_parallel()` (for `append_parallel`, tokenize documents in parallel across worker threads into per-chunk term lists, then merge in exact global ordinal order into the path `IndexBuilder`s!). On `TableWriter::finish()`, write `<table_path>.inv` atomically right after finishing the `.amax` file.
  - **`compact_with_options` / `compact_with_policy`**: When `options.inverted_paths` is non-empty, build `<output_path>.inv` for the compacted table from the surviving live rows (by extracting the indexed string column values from surviving input leaves directly — no full JSON re-parse needed!).
  - **`Table::open` & `Table::open_blob`**:
    - `Table::open(path, cache)`: automatically detects and attaches `<path>.inv` if present on disk (`table.inverted() -> Option<&SchemalessInvertedIndex>`). Also provide `Table::open_without_inverted(path, cache)` so benchmarks can run strict column-scan ablation on the exact same `.amax` file!
    - `Table::open_blob(...)`: if `<key>.inv` exists in `BlobStore` (or opted in via `CloudReadOptions::load_inverted: bool`, default `true`), open `SchemalessInvertedIndex` over `InvSource::Blob` (respecting `NvmeColumnCache` when configured so `.inv` FST + hot posting frames are cached on Tier-2 NVMe!).
  - **`SnapshotStore` (Live MOW + Background Compaction)**:
    - Inherit `TableOptions::inverted_paths` for every flushed L0 run and every background-compacted L1 run (writing sibling `.inv` atomically before publishing the run!).
    - On clean orphan cleanup / run retirement, remove obsolete `.inv` sidecars alongside retired `.amax` files.
    - On `SnapshotStore::open` recovery, existing runs' `.inv` files are automatically re-attached via `Table::open`.

### 3.3 Query Execution Primitives on `Table` & `ComponentStack` (`crates/lsm-engine/src/schemaless/`)
- `Table::eval_inverted(&self, path: &[PathStep], query: &InvertedQuery, stats: &mut InvertedIndexStats) -> Result<Option<Vec<(usize, Vec<u16>)>>>`:
  - Returns `Ok(None)` if this table has no `.inv` index for `path` (caller falls back to typed column scan).
  - Returns `Ok(Some(leaf_hits))` with sorted `(leaf_idx, sorted_live_ordinals)` — already filtered against `leaf.zero.is_live(row)`!
- `Table::count_inverted(&self, path: &[PathStep], query: &InvertedQuery, mow_bitmap: Option<&TableBitmap>, stats: &mut InvertedIndexStats) -> Result<Option<usize>>`:
  - Fast zero-column-I/O count: evaluates `.inv`, skips dead `PageZero` tombstones AND MOW `TableBitmap` deleted ordinals in `O(hits)` without touching any `.amax` column page!
- `ComponentStack` MOW & MOR reconciliation:
  - For live MOW queries with a full-text predicate:
    - Disk tables (`base`, `L1`, `L0`) evaluate `.inv` (intersecting with MOW `TableBitmap` live mask), skipping all non-matching leaves with 0 column reads.
    - In-memory `MemComponent` evaluates `tokenize_json_path(doc, path)` + `InvertedQuery::matches` on live in-memory docs.
    - MOR mode continues to work identically by evaluating the predicate over live reconciled selections (with `.inv` accelerating candidate filtering on each component when safe).

---

## 4. DataFusion 56.0 SQL Integration (`crates/lsm-table/src/schemaless_sql`)

### 4.1 Three First-Class Schemaless Full-Text UDFs
Register in `create_schemaless_session` / `create_schemaless_session_with_dictionary`:
1. `json_has_token(_doc, '$.path', 'term') -> Boolean`
   - Case-insensitive single ASCII-alphanumeric token match (`tokenize_ascii_alnum`).
2. `json_has_all_tokens(_doc, '$.path', 'term1 term2 ...') -> Boolean`
   - True iff every whitespace-separated token appears in the tokenized string value(s) at `$.path`. Empty term list returns `false`.
3. `json_has_any_tokens(_doc, '$.path', 'term1 term2 ...') -> Boolean`
   - True iff at least one whitespace-separated token appears at `$.path`. Empty term list returns `false`.

All 3 UDFs must also have exact fallback row-wise execution on raw `_doc` JSON strings so queries work identically even when pushdown is disabled (`create_unoptimized_schemaless_session`)!

### 4.2 `JsonPathPushdownRule` & `SchemalessScanExec` Full-Text Pushdown
- Extend `JsonExtractKind` with `HasToken`, `HasAllTokens`, `HasAnyTokens` (storing the normalized `InvertedQuery` in `JsonPath` or `PushedPredicate::TextMatch { path: Vec<PathStep>, query: InvertedQuery }`).
- In `JsonPathPushdownRule`:
  - Rewrite `json_has_token(_doc, '$.path', 'term')`, `json_has_all_tokens(...)`, `json_has_any_tokens(...)` into virtual boolean columns, allowing DataFusion's standard `FilterPushDown` to hand them to `SchemalessTableProvider::supports_filters_pushdown` as `Exact`!
- In `SchemalessScanExec`:
  - **Index-Driven Leaf Pruning & SelectionVector Seeding**:
    - Before scanning leaves of a `Table`, evaluate all pushed `PushedPredicate::TextMatch` predicates that have an `.inv` index on that table.
    - Intersect posting hit sets across multiple `TextMatch` predicates (e.g. `json_has_token(..., 'a') AND json_has_token(..., 'b')`) **before** touching any `.amax` column!
    - Intersect matching `leaf_idx` set with `PageZero` Int64/Str ZoneMap pruning (`may_match`). Only surviving leaves are scheduled into the work-stealing `RecordBatchStream` partitions!
    - Inside each surviving leaf, seed the initial `selected: Vec<u16>` directly from the `.inv` hit ordinals (filtered by `PageZero::is_live` and MOW `LeafMask`), then run any remaining structured predicates (`Int64Range`, `StrEq`, etc.) ONLY on those selected ordinals, then late-materialize only projected columns!
  - **Zero-Column-I/O Count-Only Fast Path**:
    - When `projection` requires zero columns (e.g. `SELECT COUNT(*) FROM logs WHERE json_has_token(...)` where DataFusion passes empty `projection = Some(vec![])`) and ALL pushed predicates are `TextMatch` covered by `.inv` (with zero residual unindexed filters), compute exact live hit count per table from `.inv` + MOW `TableBitmap` (+ `MemComponent` if live) and emit empty-column `RecordBatch::new_empty_with_row_count` directly — **reading 0 bytes from `.amax` data columns!**
  - **Graceful Fallback Without `.inv`**:
    - If a `Table` does not have an `.inv` index for `path`, `PushedPredicate::TextMatch` falls back to scanning the typed string column (using `TypedColumn::Str` / `DictBytes` / `FlatBytes` + `tokenize_ascii_alnum` + `InvertedQuery::matches`) — zero crashes, 100% exact semantics, and enables direct with-`.inv` vs without-`.inv` SQL ablation!
  - **`EXPLAIN` Observability**:
    - Display `inverted_index=true/false` and `text_predicates=[...]` in `SchemalessScanExec::fmt_as`.

---

## 5. Verification & Test Suite

Add comprehensive tests in `crates/lsm-engine` and `crates/lsm-table`:
1. **3-Tier Roundtrip & Multi-Path `ASTRSI01` Tests**: Verify `Inline (df=1, df=2)`, `FOR-Delta (df=3..=2048)`, and `Roaring (df>2048)` across multiple leaves and multiple indexed JSON paths; verify CRC32 corruption detection on header, footer, directory, and posting frames.
2. **Parallel Write & Zero-Reparse Compaction Tests**: Verify `TableWriter::append_parallel` produces exact same `.inv` hits as serial `TableWriter::append`; verify `compact_with_options` rebuilds `.inv` excluding deleted/overwritten keys.
3. **MOW `SnapshotStore` Live Full-Text Concurrency Test**: Multi-threaded readers running full-text SQL + count-only + hybrid queries while writer performs inserts, updates (modifying text tokens!), and deletes + background L0→L1 compaction; verify 100% exact parity against ground-truth `BTreeMap` at every generation and verify retired `.inv` orphan cleanup.
4. **DataFusion SQL Equivalence & `EXPLAIN` Pushdown Tests**:
   - Verify `EXPLAIN` shows `SchemalessScanExec` with `inverted_index=true` and `text_predicates`.
   - Verify `json_has_token`, `json_has_all_tokens`, `json_has_any_tokens`, combined `AND`/`OR`, hybrid `TextMatch + Int64Range + StrEq + GROUP BY`, count-only fast path, and fallback without `.inv` all match unoptimized raw-JSON execution 100% identically.
5. **Cloud `BlobStore` `.inv` Test**: Verify `Table::open_blob` with sibling `<key>.inv` executes full-text queries over `LocalFsBlobStore` + `NvmeColumnCache` with `0` `.amax` data column reads on count-only queries and high NVMe cache hit rate on warm replay.

---

## 6. Stage 8 Benchmark Suite (`lsm-schemaless-bench stage8`)

Add subcommand `stage8 <jsonbench_dir> <work_dir>` in `crates/lsm-schemaless-bench`:
- Reuses existing `bench-data/jsonbench-run` (`Bluesky 1M`, 943,687 live rows) and `bench-data/logbench` (`http_logs` 2.71M, `BGL` 4.75M) without deleting them.
- Builds/reuses in a versioned work dir (`stage8-<ts>`):
  - `ASTRSC05-15K` with `.inv` on `$.commit.record.text` (Bluesky), `$.request` (`http_logs`), `$.message` (`BGL`)
  - Fair **tokenized Tantivy 0.27.0 JSON** indexes (`MultiSeg` & `1Seg`) using the **exact same ASCII-alphanumeric 2..=64 lowercase tokenizer** on the text field so every query returns 100% exact identical answers!
- **Outputs (written directly to `docs/`)**:
  1. **`docs/stage8-inverted-footprint.csv`**: Corpus, Engine (`ASTRSC05-15K`, `ASTRSC05-15K+Inv`, `Tantivy-0.27.0-Tokenized-MultiSeg`, `Tantivy-0.27.0-Tokenized-1Seg`), `amax_mb`, `inv_mb`, `total_mb`, `build_8t_secs`, `build_8t_docs_per_s`, `inline_terms`, `for_delta_terms`, `roaring_terms`.
  2. **`docs/stage8-inverted-sql-latency.csv`**: Corpus (`bluesky`, `http_logs`, `bgl`), Query (`BSKY-FT1..3`, `HTTP-FT1..4`, `BGL-FT1..5`), `threads` (`1`, `8`), `mode` (`cold`, `warm`), Engine (`ASTRSC05-ColScan-SQL`, `ASTRSC05-Inv-SQL`, `ASTRSC05-Inv-Native`, `Tantivy-MultiSeg`, `Tantivy-1Seg`), `median_ms`, `hits`, `leaves_scanned`, `leaves_total`, `inv_bytes_read`, `exact_parity`.
  3. **`docs/stage8-inverted-live-htap.csv`**: Corpus (`bluesky`, `bgl`), Engine (`ASTRSC05-MOW-ColScan-SQL`, `ASTRSC05-MOW-Inv-SQL`, `ASTRSC05-MOW-Inv-Native`, `Tantivy-Tokenized-MultiSeg`), `4R+1W` 10 s live mixed full-text + analytical HTAP: `read_qps`, `read_p50_ms`, `read_p95_ms`, `write_ops_per_s`, `commit_p50_ms`, `verified_reads`, `exact_parity`.
  4. **`docs/stage8-inverted-raw-report.md`**: Concise markdown summary + captured `EXPLAIN` plans proving `inverted_index=true` pushdown.

### Exact Query Matrix (12 Real Queries Across 8.40M Docs)
- **BGL 4.75M (`$.message`)**:
  - `BGL-FT1` (Tier-1 Inline, `df=2`): `SELECT COUNT(*) FROM logs WHERE json_has_token(_doc, '$.message', '0x0639e2e0')`
  - `BGL-FT2` (Tier-2 FOR-Delta, `df=220`): `SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.message'))) FROM logs WHERE json_has_token(_doc, '$.message', '0x0b8580c0')`
  - `BGL-FT3` (Tier-3 Roaring `AND`, `df=35,745`): `SELECT COUNT(*) FROM logs WHERE json_has_all_tokens(_doc, '$.message', 'symbol bit')`
  - `BGL-FT4` (Hybrid Text + Structured `level='FATAL'` + `GROUP BY component`): `SELECT json_get_str(_doc, '$.component'), COUNT(*) FROM logs WHERE json_has_token(_doc, '$.message', 'machine') AND json_get_str(_doc, '$.level') = 'FATAL' GROUP BY 1`
  - `BGL-FT5` (Hybrid Text + Time Window `timestamp >= 1135785605` + Payload): `SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.message'))) FROM logs WHERE json_has_token(_doc, '$.message', 'error') AND json_get_i64(_doc, '$.timestamp') >= 1135785605`
- **`http_logs` 2.71M (`$.request`)**:
  - `HTTP-FT1` (Tier-1 Inline, `df=2`): `SELECT COUNT(*) FROM logs WHERE json_has_token(_doc, '$.request', 'saphoto3')`
  - `HTTP-FT2` (Tier-2 FOR-Delta, `df=498`): `SELECT COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'concacaf')`
  - `HTTP-FT3` (Hybrid Text + `status = 404` + `SUM(size)`): `SELECT COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'images') AND json_get_i64(_doc, '$.status') = 404`
  - `HTTP-FT4` (Hybrid Text + Time Window `timestamp >= 894221995` + `GROUP BY status`): `SELECT json_get_i64(_doc, '$.status'), COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'html') AND json_get_i64(_doc, '$.timestamp') >= 894221995 GROUP BY 1`
- **Bluesky 1M (`$.commit.record.text`)**:
  - `BSKY-FT1` (Tier-1 Inline `df=2`, deterministically selected from corpus): `SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.commit.record.text', '<df2_term>')`
  - `BSKY-FT2` (Multi-term `AND` + `GROUP BY collection`, deterministically selected high-signal pair from corpus): `SELECT json_get_str(_doc, '$.commit.collection'), COUNT(*) FROM events WHERE json_has_all_tokens(_doc, '$.commit.record.text', '<term1> <term2>') GROUP BY 1`
  - `BSKY-FT3` (Hybrid Text + `time_us >= 1732207132789926` + Payload): `SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.commit.record.text'))) FROM events WHERE json_has_token(_doc, '$.commit.record.text', '<common_term>') AND json_get_i64(_doc, '$.time_us') >= 1732207132789926`

---

## 7. Execution & Delivery Plan

1. Implement Stage 8 in `crates/lsm-engine`, `crates/lsm-table`, and `crates/lsm-schemaless-bench`.
2. Pass `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` with 0 failures and 0 new deps in `lsm-engine`.
3. Run `target/release/lsm-schemaless-bench stage8 bench-data/jsonbench-run bench-data/stage6-work` and verify 100% `exact_parity = true` across all 3 CSVs.
4. Generate publication figures `fig54` & `fig55` (300 DPI), visually inspect for zero overlaps, write Chinese deep-dive report `docs/stage8-schemaless-inverted-deep-dive-report.md`, update `README.md`, audit privacy, commit cleanly, and push to `origin main`.
