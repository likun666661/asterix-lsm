# SPEC: Stage 6.6 — Zero-Boxing Typed Column Vectors, Dictionary-Direct Execution & Late Materialization (Alkowaileet & Carey PVLDB 2022, §5)

## 1. Objective
Implement Section 5's core insight from Alkowaileet & Carey (PVLDB 2022) — **eliminating per-value boxing/reassembly CPU overhead on decoded AMAX columns** — inside `crates/lsm-engine/src/schemaless/` with **zero new external dependencies** and **zero on-disk format changes** (`ASTRSC02` and `ASTRSC01` wire formats remain 100% unchanged):

1. Replace the boxed `Vec<Cell>` (`Cell::Str(Arc<str>)` — 943,687 heap allocations on Bluesky 1M!) inside decoded `BlockCache` pages with **zero-boxing contiguous `TypedColumn` vectors** (`Vec<i64>`, `Vec<f64>`, bit-packed `Bool`, flat `FlatBytes { data: Vec<u8>, offsets: Vec<u32> }`, and **dictionary-preserving `DictBytes { dict_data: Vec<u8>, dict_offsets: Vec<u32>, codes: Vec<u32> }`**).
2. Add **general-purpose columnar execution primitives on `Leaf`** (zero Bluesky hardcoding, full `SharedData` & `ASTRSC01/02` correctness):
   - **Predicate Pushdown → `SelectionVector` (`Vec<u16>`)**: `Leaf::filter_int64(path, lo, hi)` scans dense/sparse `Int64` slices first and yields matching live row ordinals.
   - **Late Materialization**: When `SelectionVector` is empty for a leaf, downstream projected columns (e.g., `text` in `SQ3`) are **never fetched from disk or decoded (`0 B` I/O)**; when non-empty, only selected ordinals are probed without allocating strings!
   - **Dictionary-Direct Aggregation & Predicate Evaluation**: Operate directly on `DictBytes::codes` (`u32` array increments / `u32` equality after a single leaf-local dictionary lookup) for `GROUP BY`, `COUNT(DISTINCT)`, and array membership (`langs[] = 'en'`), transparently falling back to `FlatBytes` and merging `SharedData` whenever a leaf has non-dictionary pages or overflow.

## 2. Engine Architecture (`crates/lsm-engine/src/schemaless/`)

### 2.1 Zero-Boxing `DecodedColumn` (Cached Directly in `BlockCache`)
Replace `Column { offsets: Vec<usize>, coordinates: Vec<u32>, values: Vec<Cell>, depth: usize }` on the decoded read path with a lean, cache-friendly `TypedColumn`:
- **Row layout**:
  - Keep compact `offsets: Vec<u32>` (length `rows + 1` or empty when **1:1 dense**, i.e., `depth == 0` and every row `0..rows` has exactly 1 value, so `row i` indexes `values[i]` with zero indirection!).
  - Keep `coordinates: Vec<u32>` (empty when `depth == 0`).
- **Typed value storage (`TypedValues`)**:
  - `LevelsOnly` (for `Null` / `Object` markers — `0` payload bytes!),
  - `Bool(Vec<u8>)` (or packed bitset + `len: usize`),
  - `Int64(Vec<i64>)` (contiguous `i64` slice — direct SIMD-friendly scan!),
  - `Float64(Vec<f64>)`,
  - `FlatStrings(FlatBytes)` (`data: Vec<u8>`, `offsets: Vec<u32>` — **1 contiguous allocation per page instead of 4,096 `Arc<str>` allocations!**),
  - `DictStrings(DictBytes)` (`dict_data: Vec<u8>`, `dict_offsets: Vec<u32>`, `codes: Vec<u32>` — **preserves on-disk dictionary encoding straight into `BlockCache` without expanding 4,096 strings!**),
  - `FlatNumbers(FlatBytes)` / `DictNumbers(DictBytes)`,
  - `ArrayLengths(Vec<u32>)`,
  - `LegacyOverflow(FlatBytes)` (for `ASTRSC01` backward compatibility).
- **Accurate `memory_size()`** accounting for `BlockCache` eviction budgeting.
- Keep `Cell` / `assemble` / `compact` 100% lossless and backward-compatible (reading `Cell` or `&str` views directly from `TypedColumn` with zero behavior regressions!).

### 2.2 General-Purpose Vectorized & Late-Materialization APIs on `Leaf`
All methods must handle **both typed columns AND `SharedData` / legacy `ASTRSC01` overflow** cleanly and return 100% exact results:

1. **`Leaf::filter_int64(&self, path: &[PathStep], lo: Option<i64>, hi: Option<i64>) -> Result<Vec<u16>>`**:
   - Fast-path prune via `self.zero.may_contain_int(path, lo, hi)` -> return empty `Vec` immediately (`0 B` read).
   - Fetch typed `Int64` page (if present) and evaluate `lo <= v <= hi` directly on `&[i64]` for live rows (`meta.live`).
   - If `overflow_may_affect_value(path)` is true, union matching live ordinals from `SharedData` / legacy overflow (sorted, deduplicated `Vec<u16>`).
2. **`Leaf::count_nonempty_str_selected(&self, path: &[PathStep], selected: &[u16]) -> Result<usize>`**:
   - **Late Materialization Short-Circuit**: If `selected.is_empty()`, return `Ok(0)` immediately **without reading or decoding the string column page (`0 B` read)**!
   - Otherwise, fetch the string column (and `SharedData` bucket only if `overflow_may_affect_value(path)`), and count selected live rows that have at least one non-empty string value (`str_len > 0`) using zero-allocation byte-length checks (`DictBytes` precomputes `nonempty_code` or checks `dict_len(code) > 0`; `FlatBytes` checks `offsets[i+1] > offsets[i]`).
3. **`Leaf::count_rows_containing_str(&self, path: &[PathStep], needle: &str, selected: Option<&[u16]>) -> Result<usize>`**:
   - Fast-path prune via `self.zero.may_contain_str(path, needle)` -> return `0` immediately (`0 B` read).
   - For `DictStrings`: look up `needle` ONCE in the leaf's compact dictionary (`dict_find(needle) -> Option<u32>`). If absent (and no overflow), return `0` in `O(|dict|)` without touching `codes`! If present as `target_code`, scan `codes` comparing `code == target_code` (pure `u32` equality!) across live (and optionally selected) rows!
   - For `FlatStrings`: compare byte slices directly against `needle.as_bytes()` with zero heap allocations.
   - If `overflow_may_affect_value(path)` is true, merge matching row ordinals from `SharedData` / legacy overflow accurately (no double-counting a row if it matches in both).
4. **`Leaf::aggregate_str_counts(&self, path: &[PathStep], include_missing_as_null: bool, selected: Option<&[u16]>, sink: &mut impl FnMut(Option<&str>, u64)) -> Result<()>`** (or return a clean `LeafGroupCounts` struct / visitor callback):
   - **Dictionary-Direct `GROUP BY`**:
     - When backed by `DictStrings` (and no overflow affecting `path`): allocate a tiny `counts: Vec<u64>` of size `dict.len()`, loop over live (or selected) rows incrementing `counts[code as usize] += 1` (pure L1-cache array increments — zero string hashing, zero `BTreeMap` probes per row!), track `missing_rows` when `include_missing_as_null` is true, and emit ONLY the `dict.len()` non-zero `(Some(dict_str), count)` pairs ONCE per leaf!
     - Works uniformly for **flat columns (`SQ1`)**, **sparse optional columns (`SQ5`)**, AND **1D/2D nested array columns (`SQ6`)** (note: for `SQ1`, count 1 value per live row or `null_group` if missing; for `SQ5`/`SQ6`, count every defined element across live rows)!
   - When backed by `FlatStrings` (or when overflow is present): aggregate via leaf-local slice table or visit `&str` cleanly without `Arc<str>` boxing.
5. **`Leaf::visit_distinct_str(&self, path: &[PathStep], sink: &mut impl FnMut(&str)) -> Result<()>`** (or expose `Leaf::project_str_view` returning a zero-boxing borrowed view over `DictBytes` / `FlatBytes`):
   - **Leaf-Local Dictionary Deduplication for `COUNT(DISTINCT)` (`SQ2`)**:
     - When backed by `DictStrings` (and all dict entries belong to live rows, or marked via a tiny `seen: Vec<bool>` of size `dict.len()` over live rows): emit each distinct string in the leaf **AT MOST ONCE** (drastically slashing global hash-set probes when a DID repeats within the same PK-sorted leaf — and remember, Bluesky PKs are `did/collection/rkey`, so **all events from the same `did` are physically contiguous in the same leaf!!**)!
     - In `lsm-schemaless-bench`, pair this with a clean, **100% exact** byte-slice deduplicator (using `xxh3_64` hash + exact byte-slice equality verification in a contiguous arena — ZERO lossy HLL, ZERO collision risk, ZERO per-row `String` heap allocations!).

## 3. Anti-Slop Verification Gates
Add rigorous unit tests in `crates/lsm-engine/src/schemaless/tests.rs`:
1. **Zero-Boxing Equivalence Proptest / Unit Suite**: Assert that `filter_int64`, `count_nonempty_str_selected`, `count_rows_containing_str`, `aggregate_str_counts`, and `visit_distinct_str` produce **100% identical results** to the naive `project_variant` + `assemble` oracle across:
   - Dense flat columns, sparse optional columns, 1D/2D nested arrays,
   - `DictStrings` AND `FlatStrings` (high-cardinality non-dict pages),
   - Tombstoned rows (`live = false`) — verifying dead rows are NEVER counted even when present in `DictStrings` dictionary!
   - Spilled `SharedData` paths AND legacy `ASTRSC01` fixtures!
2. **Late Materialization 0-Byte Skip Test**: Create a multi-leaf table where Leaf 0 has `time_us < T` (fails predicate) and Leaf 1 has `time_us >= T` (passes predicate), both having `text` strings. Run `filter_int64` -> `count_nonempty_str_selected` and assert **`leaf0.column_bytes_read(text_col) == 0`** (literally ZERO bytes of `text` read from Leaf 0!).
3. **Dictionary-Direct Memory & Zero-Alloc Sanity**: Verify `DictStrings` pages remain dictionary-encoded in `BlockCache` (NOT expanded to `Vec<Arc<str>>`) and `memory_size()` reflects compact dictionary storage.

## 4. Empirical Benchmarks (`crates/lsm-schemaless-bench`)
Re-run the **exact same Bluesky 1M (`943,687` live docs)** benchmark (`SQ1`–`SQ7`, 3 cold/warm pairs, single-threaded, 100% exact parity against recorded `DuckDB 2.0.1` JSON/VARCHAR/STRUCT & `FixedPAX` result sets!):
1. **Direct Before vs After Ablation on the SAME machine/session**:
   - Measure **Stage 6.5 (`Vec<Cell>` boxed execution — keep a clean `amax_boxed` reference path or compare against same-session `project_variant` path)** vs **Stage 6.6 (Zero-Boxing Typed Vectors + Dict-Direct + Late Materialization)** across all 7 queries `SQ1`–`SQ7` (cold & warm medians, exact bytes read, exact leaves skipped on `SQ3`!).
   - Compare directly against our recorded **DuckDB 2.0.1 `STRUCT` ceiling**, **DuckDB 2.0.1 `JSON`**, and **FixedPAX (`ASTRPX02`)**!
2. **Verify Zero Regression on All Previous Gates**:
   - Full `943,687`-doc `semantic_eq` verification passes.
   - `stress` (`50k x 2,000 UUID`) and `poison` benchmarks still pass cleanly.
   - `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with zero warnings.
   - `crates/lsm-engine/Cargo.toml` and `Cargo.lock` have **zero new dependencies**.

## 5. Artifacts & Hygiene
Produce clean CSVs and raw report:
- `docs/stage6.6-typed-vectors-queries.csv` (all raw samples + medians for Boxed `ASTRSC02` vs Vectorized `ASTRSC02` alongside recorded DuckDB STRUCT / DuckDB JSON / FixedPAX for clean comparison)
- `docs/stage6.6-typed-vectors-raw-report.md`

Clean up temporary work directories under `bench-data/` (KEEP `bench-data/jsonbench-run/` and `bench-data/logbench/`!), verify `git config user.name` is `kunli`, and commit cleanly on `main` (do NOT `git push`).
