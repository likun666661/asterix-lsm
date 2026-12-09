# SPEC — Stage 6.14: Schemaless `ASTRSC05` × Apache DataFusion 56.0 SQL Engine (JSONPath Optimizer Pushdown + Zero-Copy Arrow Bridge + Multi-Core `8.40M`-Doc SQL Showdown)

## 1. Goal
Integrate our schemaless columnar **`ASTRSC05`** engine (`crates/lsm-engine/src/schemaless/`) cleanly with **Apache DataFusion 56.0 + Apache Arrow** (`crates/lsm-table/`) so users can run **arbitrary, standard multi-core SQL** (`SELECT`, `WHERE`, `GROUP BY`, `COUNT(DISTINCT ...)`, `UNNEST`, `ORDER BY ... LIMIT`, `JOIN`) over schemaless JSON collections **without sacrificing AMAX's columnar storage, Page Zero Zone Maps, dictionary encoding, or late materialization**.

## 2. Hard Invariants
- **Zero new external dependencies** in `crates/lsm-engine/Cargo.toml` (keep `lsm-engine` 100% free of Arrow/DataFusion!).
- **Zero new external dependencies** in `crates/lsm-table/Cargo.toml` (reuse existing `datafusion 56.0.0`, `tokio`, `futures`, `async-trait`, `parking_lot`). `crates/lsm-schemaless-bench/Cargo.toml` may depend on `lsm-table`, `datafusion.workspace = true`, `tokio.workspace = true`.
- **Zero wire format changes** (`ASTRSC05` remains default; `ASTRSC01–05` 5-generation compatibility intact).
- **100% General SQL Engine**: NO hardcoded query IDs, NO dataset-specific shortcuts inside `lsm-table`! Every query executes as a real SQL string through `SessionContext::sql(...)` -> logical optimization -> physical execution.
- **100% Exact Parity**: Every SQL query across **all 3 real-world corpora (`8,400,396` documents: Bluesky 1M + `http_logs` 2.71M + `BGL` 4.75M)** MUST exact-match the independent full-corpus oracles (Stages 6.12 & 6.13) AND match the non-pushed-down UDF fallback!
- **Zero clippy warnings** under `cargo clippy --workspace --all-targets -- -D warnings`.
- **NEVER delete `bench-data/jsonbench-run/` or `bench-data/logbench/`** and keep all repo paths relative with no personal home directories or work identifiers.

## 3. Clean Engine Accessors (`crates/lsm-engine/src/schemaless/`)
Expose minimal, Arrow-free read-only accessors so `crates/lsm-table` can build Arrow arrays directly from decoded `BlockCache` pages without re-decoding or boxing `Cell`:
- Expose read-only views for cached typed column slices (`Int64`, `Float64`, `Bool`, `FlatBytes` data+offsets, `DictBytes` dict data+offsets + `codes: &[u32]`), row offsets, and live row masks (`PageZero::is_live` + `MutableBitmap`).
- Expose clean leaf helpers for:
  - `Leaf::column_ids_for_paths(&self, paths: &[&[PathStep]]) -> Vec<ColumnId>` (so `SchemalessScanExec` can issue ONE `leaf.prefetch_columns(...)` per leaf, preserving `ASTRSC05` megapage coalescing!).
  - Extracting typed scalar/list/type values for a leaf & optional `SelectionVector` (`&[u16]`), seamlessly handling single-variant typed pages, **cross-leaf heterogeneous `Union`s**, repeated 1D/2D `AD` arrays, `SharedData` buckets, and legacy `_overflow`.
  - Fast `PageZero` variant-presence summary (`Leaf::page_zero_type_counts(&self, path: &[PathStep]) -> Option<Vec<(&'static str, usize)>>`) when a leaf has zero deletes (or live-mask-adjusted when non-union) so pure `GROUP BY json_type(_doc, path)` with no filters can avoid scanning column payloads when exact!

## 4. DataFusion 56.0 Schemaless Integration (`crates/lsm-table/src/schemaless_sql.rs`)

### 4.1 Logical Contract & JSONPath Scalar UDFs
- **`SchemalessTableProvider`** implementing `TableProvider`:
  - Default logical schema: `(_pk: Binary, _doc: Utf8)` (or `Utf8` `_pk` if preferred — let's use `_pk: Utf8` when UTF-8 or `_pk: Binary` — actually `_pk: Binary, _doc: Utf8` handles arbitrary keys cleanly!).
  - Supports **dynamic virtual projection**: holds a `SchemalessProjection` describing which physical columns to emit (`RawPk`, `RawDoc`, or `VirtualJsonPath { col_name, path: Vec<PathStep>, kind: JsonExtractKind }`), plus pushed-down predicates (`PushedPredicate`).
- **Register 7 Standard JSONPath Scalar UDFs** (`register_schemaless_udfs(&SessionContext)`):
  1. `json_get_str(_doc, path) -> Utf8` (scalar string at path; `NULL` if missing or non-string; handles `Union` cleanly without error)
  2. `json_get_i64(_doc, path) -> Int64` (scalar int64 at path; `NULL` if missing or non-int64)
  3. `json_get_f64(_doc, path) -> Float64` (scalar float64/int64-as-f64 at path)
  4. `json_get_bool(_doc, path) -> Boolean` (scalar bool at path)
  5. `json_contains_str(_doc, path, needle) -> Boolean` (true iff any string element at repeated/scalar `path` equals `needle`)
  6. `json_get_str_list(_doc, path) -> List<Utf8>` (flattens all string leaves at 1D/2D/ND repeated `path` into an Arrow `ListArray` of `Utf8`, enabling standard SQL `UNNEST(json_get_str_list(_doc, '$.commit.record.facets[].features[].$type'))`!)
  7. `json_type(_doc, path) -> Utf8` (returns `"object"`, `"array"`, `"str"`, `"int64"`, `"float64"`, `"bool"`, `"null"` or `NULL` if path absent — handles real `Union(Object, Str)`!)
  - **100% Real Fallback Execution**: Every UDF implements full runtime evaluation over `_doc: Utf8` using `lsm_engine::schemaless::JsonValue::parse`, so disabling the optimizer rule still executes every SQL query with 100% identical results (used for our pushdown ablation test & benchmark!).

### 4.2 Custom DataFusion `OptimizerRule`: `JsonPathPushdownRule`
- Register via `SessionStateBuilder::new().with_default_features().with_optimizer_rule(Arc::new(JsonPathPushdownRule))` (expose a helper `create_schemaless_session(target_partitions: usize, enable_pushdown: bool) -> SessionContext`).
- **What `JsonPathPushdownRule` rewrites on any `LogicalPlan` containing a `TableScan` over `SchemalessTableProvider`**:
  1. Walks expressions in ancestor `Filter`, `Projection`, `Aggregate`, `Unnest`, `Sort` nodes above the `TableScan` (stopping cleanly if `_doc` itself is passed to an unrecognized expression — in which case `_doc` remains materialized!).
  2. Collects every distinct `json_get_str`, `json_get_i64`, `json_get_f64`, `json_get_bool`, `json_contains_str`, `json_get_str_list`, `json_type` call on `_doc` with a constant literal `path` (and constant `needle` for `json_contains_str`).
  3. Extracts pushable leaf-level predicates from `Filter` nodes:
     - `json_get_i64(_doc, p) {=, >=, <=, >, <, BETWEEN} <lit>` -> `PushedPredicate::Int64Range`
     - `json_get_str(_doc, p) = <lit>` -> `PushedPredicate::StrEq`
     - `json_get_str(_doc, p) <> ''` / `!= ''` -> `PushedPredicate::StrNonEmpty`
     - `json_contains_str(_doc, p, <needle>)` (or `= true`) -> `PushedPredicate::StrContains`
  4. Replaces the `TableScan`'s `TableSource` with a pruned `SchemalessTableProvider` outputting **ONLY the extracted virtual columns** (setting `materialize_doc = false` whenever `_doc` is not otherwise needed!), and rewrites every extracted UDF call into a plain `Expr::Column` referencing that virtual column!
  5. **Optional Sound `PageZero` Type-Count Fast-Path**: If an `Aggregate` directly above an unfiltered `TableScan` computes `GROUP BY json_type(_doc, path)` with `COUNT(*)` (and every leaf supports exact `PageZero` type counts with zero deletes/spills), allow emitting pre-counted exact type counts (or exact lightweight scan) — verify 100% parity against the unpushed fallback!

### 4.3 Multi-Core Work-Stealing `SchemalessScanExec` & Zero-Copy Arrow Bridge
- Implements `ExecutionPlan` with `Partitioning::UnknownPartitioning(partitions)` (`partitions = target_partitions.clamp(1, leaves.len().max(1))`) and a **shared `Arc<AtomicUsize>` work-stealing leaf cursor** across all partitions!
- Per leaf claimed by a worker partition:
  1. **Page Zero Pruning**: Check all pushed `Int64Range`, `StrEq`, `StrContains` predicates against `PageZero::may_contain_int` / `may_contain_str`. Skip non-matching leaves with **`0 B` column I/O**!
  2. **Late-Materialized Selection**: Evaluate pushed predicates in order (`filter_int64_selected`, `filter_str_eq_selected`, `count/filter` for `StrContains` & `StrNonEmpty`) to obtain a sorted `SelectionVector`. If empty -> skip remaining columns (**`0 B` I/O on non-filter columns!**).
  3. **Coalesced Megapage Prefetch**: Call `leaf.prefetch_columns(...)` once for all remaining projected paths.
  4. **Zero-Copy / Low-Copy Arrow Emission**:
     - `Int64`: direct `Int64Array` from `TypedValues::Int64` slice!
     - `Str`: **direct Arrow `DictionaryArray<UInt32Type>`** from `DictBytes` (or `StringArray` from `FlatBytes`) when schema uses `Dictionary(UInt32, Utf8)` (or check DataFusion 56.0 `Utf8` / `Dictionary(UInt32, Utf8)` type matching — ensure the rewritten column type matches the UDF's declared return type, e.g., `json_get_str` can either return `Utf8` with a fast `StringViewArray`/`StringArray` OR `Dictionary(UInt32, Utf8)` if DataFusion coerces seamlessly in `GROUP BY`, `COUNT(DISTINCT)`, `<> ''`, `= 'x'`! Test & verify the fastest type in DataFusion 56.0 — note `Dictionary(UInt32, Utf8)` is supported natively by DataFusion 56.0 `HashAggregate` & `GroupsAccumulator` and avoids expanding 15k repeated strings per leaf!).
     - `List<Utf8>`: direct `ListArray` from `AD` repeated column offsets + values!
     - `Union` / heterogeneous cross-leaf paths: safely emit `NULL` for mismatched variants on typed extractors (`json_get_str`, `json_get_i64`), and exact variant tag strings on `json_type`.
- `DisplayAs` (`EXPLAIN`) prints exact metadata: `SchemalessScanExec: leaves=..., partitions=..., projected_paths=[...], pushed_filters=[...], materialize_doc=false`.

## 5. Verification Tests (`crates/lsm-table/tests/schemaless_sql.rs`)
Write thorough integration tests verifying:
1. **`EXPLAIN` Pushdown Assertions**: Verify `JsonPathPushdownRule` rewrites `json_get_*` queries to `materialize_doc=false` with exact `projected_paths` and `pushed_filters`, and leaves raw `SELECT _doc` queries with `materialize_doc=true`.
2. **Pushdown vs Fallback Exact Parity**: Run ALL 7 UDF types (`json_get_str`, `json_get_i64`, `json_get_f64`, `json_get_bool`, `json_contains_str`, `json_get_str_list` + `UNNEST`, `json_type`) + multi-table `JOIN` + `ORDER BY ... LIMIT` + `COUNT(DISTINCT)` with `enable_pushdown = true` vs `enable_pushdown = false` across `1` and `8` partitions on heterogeneous JSON (containing `Union(Object, Str)`, `Union(Int64, Str)`, 1D/2D arrays, `SharedData` spilled paths, tombstones, and `MutableBitmap` deletes) and assert **100% identical SQL results**!
3. **Zero-I/O Zone Map & Late Materialization Assertion**: Confirm a time-range SQL query skips non-matching leaves with `0 B` column reads and `0 B` KeySeqBlock reads.

## 6. Full-Scale Multi-Core SQL Benchmark (`stage614`) Across All 3 Corpora (`8.40M` Docs!)
Add subcommand `stage614` to `crates/lsm-schemaless-bench` (reusing the settled `ASTRSC05-15K` tables from Stage 6.12 Bluesky & Stage 6.13 `http_logs`/`BGL` — or building cleanly if absent — and comparing directly against the already-recorded Stage 6.12 & 6.13 numbers for Native Rust `ASTRSC05-15K`, `DuckDB-2.0.1-JSON`, and `DuckDB-2.0.1-Struct`!):

1. **Exp A — Pushdown Ablation (`DataFusion WITHOUT Pushdown` vs `DataFusion WITH JsonPathPushdownRule`, 8T Warm on Bluesky `SQ1, SQ3, SQ6, SQ7`)**:
   - Proves the exact `50×–1000×` speedup of our `JsonPathPushdownRule` over naive `_doc` UDF evaluation, with 100% exact SQL parity!
2. **Exp B — Full 3-Corpus Multi-Core SQL Showdown (`1 / 2 / 4 / 8` Threads, Cold & Warm, 3 Pairs, 100% Exact Oracle Parity)**:
   - **Bluesky 1M (`943,687` live docs)**: `SQ1`–`SQ7` in pure SQL (plus **`SQ8`**: `SELECT json_get_str(_doc, '$.did') AS did, COUNT(*) AS cnt FROM events WHERE json_get_i64(_doc, '$.time_us') >= 1732207132789926 AND json_get_str(_doc, '$.commit.collection') = 'app.bsky.feed.post' GROUP BY 1 ORDER BY 2 DESC, 1 ASC LIMIT 10` — real SQL Top-K analytical query!).
   - **Elastic Rally `http_logs` (`2,708,746` docs)**: `HQ1`–`HQ4` in pure SQL.
   - **LogHub `BGL` (`4,747,963` docs)**: `BQ1`–`BQ4` in pure SQL.
   - Highlight the **`COUNT(DISTINCT)` multi-core redemption** (`SQ2`, `HQ2`, `BQ2`) via DataFusion 8T hash aggregation vs Native Rust Stage 6.12/6.13 and `DuckDB-2.0.1-Struct`!
3. **Deliverables**:
   - `docs/stage6.14-sql-pushdown-ablation.csv`
   - `docs/stage6.14-sql-multicore-showdown.csv`
   - `docs/stage6.14-datafusion-sql-raw-report.md` (including real `EXPLAIN` plans for `SQ1`, `SQ3`, `SQ6`, `SQ7`, `HQ3`, `BQ3`, and side-by-side comparison tables against Native `ASTRSC05-15K`, `DuckDB-Struct`, and `DuckDB-JSON`!)
4. Run `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `cargo build --release -p lsm-schemaless-bench`, and `target/release/lsm-schemaless-bench stage614 bench-data/jsonbench-run bench-data/stage6-work`.
