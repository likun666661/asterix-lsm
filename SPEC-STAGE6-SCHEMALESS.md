# SPEC: Stage 6 — Schemaless Columnar Storage Format for LSM-Based Document Stores (Alkowaileet & Carey, PVLDB 2022)

## 1. Objective
Faithfully implement and empirically evaluate the core architecture of **Wail Y. Alkowaileet & Michael J. Carey, *"Columnar Formats for Schemaless LSM-based Document Stores"* (PVLDB Vol. 15, No. 10, 2022)** inside `asterix-lsm` — enabling **true zero-schema JSON ingestion, dynamic schema inference & `Union` type evolution at Flush, Extended Dremel nested object & 2-level nested array shredding, AMAX Mega Leaf Nodes with Page Zero per-column Min/Max Zone Maps, zero-reparse Columnar Compaction, `max_dynamic_paths` schema-explosion protection, and 100% lossless JSON reconstruction** — and benchmark it head-to-head on **all 1,000,000 real Bluesky NDJSON events + 50,000 historical updates & deletes (`943,687` live JSON docs)** against **Fixed-Schema PAX LZ4 (`ASTRPX02`)** and **DuckDB 2.0.1**!

## 2. Core Engine Design (`crates/lsm-engine/src/schemaless/`)
Keep `crates/lsm-engine` **100% free of Arrow/DataFusion/Tantivy/serde_json dependencies** (write a lean, fast, zero-dependency RFC 8259 JSON value parser/serializer right inside `schemaless/json.rs`, reusing `lz4_flex` & `crc32fast` already in `lsm-engine`).

### 2.1 Lossless JSON Model & RFC 8259 Parser (`schemaless/json.rs`)
- `pub enum JsonValue { Null, Bool(bool), Int64(i64), Float64(f64), Str(String), Array(Vec<JsonValue>), Object(Vec<(String, JsonValue)>) }`
- Fast, strict RFC 8259 parser supporting all standard escapes (`\uXXXX`, UTF-16 surrogate pairs, numbers distinguishing exact `i64` vs `f64`, nested arrays & objects) + compact serializer.
- Semantic equality helper `JsonValue::semantic_eq` (order-independent object key comparison, exact `i64`/`f64`/`bool`/`null`/array order equality) for lossless verification.

### 2.2 Dynamic Schema Tree & Union Promotion (`schemaless/schema.rs` — Paper Sec. 3.1)
Each columnar leaf/SSTable dynamically infers its own `SchemaTree`:
- `SchemaNode`:
  - `Object { fields: BTreeMap<Box<str>, NodeId> }`
  - `Array { item: NodeId }`
  - `Primitive { kind: PrimKind, col_id: u32 }` (`Null`, `Bool`, `Int64`, `Float64`, `Str`)
  - `Union { variants: BTreeMap<VariantTag, NodeId> }` — supports **Scalar-vs-Scalar** (`Int64` + `Str`), **Object-vs-Scalar** (real Bluesky `$.commit.record.subject`: `Union(Object { cid, uri }, Str)`!), **Array-vs-Scalar**, and **Object-vs-Array**!
- **Empty Containers Preservation**: Properly distinguish `Missing`, `Null`, empty `Object {}`, and empty `Array []` using Dremel Definition Levels (or explicit sentinel markers per Object/Array node) so `assemble(shred(docs))` is **100% semantically lossless** even for `{}` and `[]`!
- **Schema Explosion Guard (`max_dynamic_paths: usize`, default `512`)**:
  - Track the number of dynamic leaf columns created inside a component.
  - Once `leaf_count >= max_dynamic_paths`, any newly discovered field path does NOT create a new leaf column; instead, its `(path, value)` pair is encoded into a dedicated component-level `_overflow: Primitive(Str)` column (compact JSON object of overflow subtrees for that row) and seamlessly merged back into the reconstructed document during assembly!

### 2.3 Extended Dremel Shredder & Record Assembler (`schemaless/shred.rs` & `schemaless/assemble.rs` — Paper Sec. 3.2–3.4)
- **Shredding**:
  - Maintain per-leaf column buffers: `def_levels: Vec<u8>`, `rep_levels: Vec<u8>` (omitted when `max_rep == 0`), and typed `values`.
  - When a new column is created on row `r > 0`, lazily prepend `r` `MISSING` def-levels (compactly stored via RLE when flushed!).
  - Supports arbitrary nested objects (`$.commit.record.embed.$type`), 1-level arrays (`$.commit.record.langs[]`), and 2+ level nested arrays of objects (`$.commit.record.facets[].features[].$type`).
- **Type-Specific Column Compression**:
  - `def_levels` / `rep_levels`: RLE + LZ4 (compresses sparse `MISSING` runs to a few bytes!).
  - `Int64`: Delta + LZ4 (or LZ4 with 12.5% raw fallback).
  - `Str`: Low-cardinality Dictionary (`<= 256` unique values -> `u8` codes + dictionary, huge win for `$.kind`, `$.commit.collection`, `$.commit.record.embed.$type`, `$.commit.record.langs[]`, `$.commit.record.facets[].features[].$type`!) or LZ4 raw stream.
  - `Bool`: 1-bit packed; `Float64`: LZ4; `Null`: 0 value bytes (encoded purely by `def_levels`!).
- **Lossless Record Assembler**:
  - Reconstructs full `JsonValue` for any subset of row ordinals or a full Mega Leaf Node from the shredded columns + `_overflow`.
  - Also supports **Direct Path Projection** (reading ONLY the 1 or 2 columns for a JSON path like `$.commit.record.text`, `$.commit.record.langs[]`, `$.commit.record.facets[].features[].$type`, or `$.commit.record.subject` without assembling the rest of the document!).

### 2.4 AMAX Mega Leaf Nodes & Page Zero (`schemaless/format.rs` — Paper Sec. 4, Magic `b"ASTRSC01"`)
Store each Schemaless SSTable as a sequence of **AMAX Mega Leaf Nodes** (each up to `4,096` sorted PK rows):
- **Page Zero** (CRC32-protected metadata block at the head of each Mega Leaf Node):
  - `min_key`, `max_key`, `rows`, `first_pos`
  - Encoded `SchemaTree` (including `max_def` / `max_rep` per leaf)
  - Sorted primary keys & sequence numbers & live bitmask
  - **Column Directory**: for each `col_id`, `(offset, wire_size, raw_size, prim_kind, encoding_tag, max_def, max_rep, present_count, min_prefix: [u8; 8], max_prefix: [u8; 8])`:
    - `Int64`: exact `min` / `max` `i64` stored in `min_prefix`/`max_prefix`
    - `Float64`: order-preserving IEEE-754 `u64` bits
    - `Str`: big-endian 8-byte UTF-8 prefix min/max (enabling Page Zero range/equality pruning on ANY nested string path!)
    - `present_count == 0` allows instant skipping of empty/sparse columns!
- **Per-Column Compressed Pages**: Read on demand by `col_id` and cached individually in our existing **16-shard decoded `BlockCache`** (`(tree_id, table_id, col_offset)`), so warm queries pay **0 disk I/O, 0 CRC32, 0 LZ4 decompression**!

### 2.5 Zero-Reparse Columnar Compaction / Merge (`schemaless/merge.rs` — Paper Sec. 5)
- Implement `merge_schemas(inputs: &[&SchemaTree], max_dynamic_paths: usize) -> (SchemaTree, Vec<ColumnMapping>)`:
  - Computes the structural union of all input `SchemaTree`s, automatically promoting type conflicts (e.g., `Object` in SSTable A vs `Str` in SSTable B) into `Union` nodes!
- Implement **Columnar Merge**:
  - Merges input Mega Leaf Nodes in primary-key order (applying `MutableBitmap` live masks and keeping latest `seq` per key) by streaming `(def_level, rep_level, value)` tuples directly from each input's leaf columns into output Mega Leaf Nodes — **ZERO JSON text re-parsing or re-serialization during Compaction!**
  - For columns absent in a given input SSTable, emits virtual `MISSING` def-levels directly without reading any disk bytes!
- Expose a clean API (or `ColumnarStore` / `SchemalessStore` integrated with `lsm-engine`'s `DB` or `SchemalessDB` wrapper over `lsm-engine`'s WAL, MemTable, Manifest, `MutableBitmap`, `BlockCache`, and background Compaction) so `lsm-engine` stays modular, crash-safe, and passes all 62 existing tests without regression!

## 3. Verification & Anti-Slop Tests (`crates/lsm-engine`)
Add comprehensive tests:
1. **`proptest` 500-case Lossless Round-Trip**: Generate deeply nested random JSON (objects, 1- and 2-level nested arrays, empty `{}`/`[]`, `null` vs missing, `Int64`/`Float64`/`Bool`/`Str`, heterogeneous `Union(Object, Str)` & `Union(Int64, Str)`, and keys exceeding `max_dynamic_paths`) -> shred -> write AMAX Mega Leaf -> read back & assemble -> assert 100% `semantic_eq`!
2. **Heterogeneous Columnar Compaction Equivalence Test**: Build 3 SSTables with conflicting/evolving schemas (including `Object` vs `Str` on the same field, missing nested arrays, updates & deletes via `MutableBitmap`) -> run Zero-Reparse Columnar Merge -> verify merged output matches Reassemble-and-Reshred oracle 100% semantically!
3. **Page Zero Pruning & Direct Path Projection Test**: Verify `Int64` range pruning (`$.time_us >= ...`), `Str` equality pruning (`$.commit.collection = ...`), `present_count == 0` sparse skipping, and that projected queries read **0 bytes** of unprojected columns!
4. **Workspace Regression**: All existing 62 tests + new Stage 6 tests + `cargo clippy --workspace --all-targets -- -D warnings` pass with 0 warnings.

## 4. Empirical Evaluation on Real Bluesky 1M (`crates/lsm-schemaless-bench` + `scripts/run_duckdb_schemaless.py`)
Use the exact cached **Bluesky 1M** dataset (`bench-data/jsonbench-run/{native,churn,live-model}.csv`, **1,000,000 native JSON events + 50,000 historical updates & deletes -> 943,687 live JSON docs**):

### 4.1 Full Lossless Reconstruction & Schema Discovery Report (`docs/stage6-schemaless-schema.csv`)
- Ingest all 1,000,000 raw JSON documents + 50,000 updates/deletes with **ZERO predefined schema**.
- Verify **all 943,687 live rows** reconstruct to 100% semantically equal `JsonValue` against `live-model.csv`!
- Record discovered leaf column count, `Union` nodes (specifically verifying real Bluesky `$.commit.record.subject` -> `Union(Object, Str)`!), dictionary-encoded columns, overflow count, and full disk footprint vs **Raw NDJSON (`480.8 MB`)**, **Fixed-Schema PAX LZ4 (`ASTRPX02`)**, and **DuckDB 2.0.1 (`JSON` / `VARCHAR`)** (`docs/stage6-schemaless-footprint.csv`).

### 4.2 Seven Real-World Schemaless JSON Queries (`SQ1`–`SQ7`, `docs/stage6-schemaless-queries.csv`)
Run 3 serial `(cold, warm)` pairs, single-threaded, verifying 100% exact row counts & group totals across:
- `asterix-lsm-Schemaless` (AMAX + Page Zero, **0 pre-declared schema!**)
- `asterix-lsm-FixedPAX` (Stage 4.6 `ASTRPX02` LZ4 + `raw_json` streaming parser baseline)
- `DuckDB-2.0.1-JSON` (`scripts/run_duckdb_schemaless.py` via `uv run --with 'duckdb==2.0.1'`, `SET threads = 1`, storing raw JSON / `JSON` column in timestamp/event order — ALSO test DuckDB's `read_json_auto` shredded struct table as a second reference ceiling if clean!)

Exact Query Catalog (all verified on 943,687 live Bluesky docs):
- **`SQ1`** (Nested `GROUP BY`, `JQ1` equivalent): `SELECT $.commit.collection, COUNT(*) GROUP BY 1`
- **`SQ2`** (High-cardinality `COUNT(DISTINCT $.did)`, `JQ2` equivalent): `SELECT COUNT(DISTINCT $.did)`
- **`SQ3`** (**THE `JQ6-json` NEMESIS**): `SELECT COUNT(*) WHERE $.time_us >= 1732207132789926 AND $.commit.record.text <> ''` (`37,929` rows)
- **`SQ4`** (1-Level Nested Array Filter): `SELECT COUNT(*) WHERE 'en' IN $.commit.record.langs[*]` (`57,009` docs)
- **`SQ5`** (Sparse Deep Nested Object `GROUP BY`): `SELECT $.commit.record.embed.$type, COUNT(*) WHERE $.commit.record.embed.$type IS NOT NULL GROUP BY 1` (`26,898` docs, 6 embed types)
- **`SQ6`** (2-Level Nested Array of Objects `GROUP BY`): `SELECT feat.$type, COUNT(*) FROM UNNEST($.commit.record.facets[*].features[*]) AS feat GROUP BY 1` (`29,358` items across `#tag`, `#link`, `#mention`)
- **`SQ7`** (Heterogeneous `Union(Object, Str)` Inspection on `$.commit.record.subject`): Count rows where `$.commit.record.subject` is `Str` vs `Object` (direct Union variant column counts — 0 JSON parsing!)

### 4.3 Compaction Ablation & Schema-Explosion Guard (`docs/stage6-schemaless-ablation.csv`)
1. **Zero-Reparse Columnar Compaction vs. Reassemble-and-Reshred Compaction** on real Bluesky SSTables (wall time, speedup, exact output parity — reproducing Alkowaileet PVLDB 2022 Sec. 5!).
2. **Schema-Explosion Stress Test**: Synthetic 50k JSON docs with 2,000 dynamic UUID-like keys comparing `max_dynamic_paths = 256` (with `_overflow`) vs unbounded (`max_dynamic_paths = 4096`) on Page Zero size, total footprint, and scan latency!

## 5. Deliverables & Constraints
- Produce clean CSVs and raw report:
  - `docs/stage6-schemaless-footprint.csv`
  - `docs/stage6-schemaless-queries.csv`
  - `docs/stage6-schemaless-ablation.csv`
  - `docs/stage6-schemaless-raw-report.md`
- Clean up temporary benchmark work directories under `bench-data/` (KEEP `bench-data/jsonbench-run/` and `bench-data/logbench/`!).
- Verify `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with 0 warnings.
- Verify git config is `kunli <90952590+likun666661@users.noreply.github.com>` and commit cleanly on `main` (do NOT git push).
