# SPEC — Stage 6.11: `PKI` & Secondary Index Sorted Batched Point Lookup -> AMAX Single-Pass Scan (PVLDB 2022, §4.6 & Table 3)

## 1. Motivation & Paper Grounding
In Wail Y. Alkowaileet & Michael J. Carey, *"Columnar Formats for Schemaless LSM-based Document Stores"* (PVLDB 2022, §4.6 pp. 2091–2092 & §6.4 Table 3 p. 2095), two complementary indexing techniques bridge the gap between wide columnar AMAX storage and selective point/range workloads:

1. **Primary Key Index (`PKI`) for Secondary-Index Maintenance During Ingestion (§4.6)**:
   - Maintaining a secondary index under upserts requires checking whether an incoming PK already exists so its old secondary value(s) can be deleted (anti-matter) before inserting the new value.
   - Probing AMAX primary leaves directly on every insert forces decoding `KeySeqBlock`s (4K–15K keys/leaf). A lightweight Blocked-Bloom-Filter `PKI` (`pk -> ()`) filters out fresh inserts in $O(1)$ without touching AMAX leaves, and on genuine updates fetches **only** the indexed scalar column from AMAX rather than reassembling the entire wide document.
2. **Secondary Index Sorted Batched Point Lookup -> Single-Pass Stateful AMAX Cursor (§4.6 & Table 3)**:
   - Secondary-index range queries return matching PKs in secondary-key order (random w.r.t. PK).
   - Sorting the matching PKs ascending and feeding them into a **stateful single-pass AMAX cursor** visits each touched leaf at most once, advances monotonically through `KeySeqBlock` restart groups without rewinding, coalesces multi-column `pread`s via `ASTRSC05` megapages, and evaluates projected columns in a single vectorized pass.
   - In Alkowaileet Table 3 (`tweet_2` timestamp secondary index, `1 / 5 / 10` columns × `0.001%–1.0%` selectivity), full columnar scan slows `~9.5×–12.4×` from 1 -> 10 columns, whereas sorted batched secondary-index lookup stays nearly insensitive to column width and wins decisively at low-to-moderate selectivities.

## 2. Hard Invariants
- **Zero new external dependencies** in `crates/lsm-engine/Cargo.toml` (reuse existing `crate::DB` Blocked-Bloom-Filter LSM for `PKI` and `Int64SecondaryIndex`).
- **Zero wire format changes** (`ASTRSC05` remains the default format; 5-generation read compatibility `ASTRSC01–05` intact).
- **100% Exact Parity**: `FullColumnarScan`, `NaiveUnsortedPointLookup`, and `SortedBatchedSinglePass` MUST return identical non-null counts (and identical document sets for full-document assembly) on every query and every selectivity. `With-PKI` and `No-PKI` upsert paths MUST emit identical anti-matter entries and leave identical secondary index contents.
- **Zero-Touch Guarantee**: Leaves with no matching sorted PKs MUST incur `0 B` `KeySeqBlock` reads and `0 B` column reads.
- **Zero clippy warnings** under `cargo clippy --workspace --all-targets -- -D warnings`.

## 3. Engine Design (`crates/lsm-engine/src/schemaless/`)

### 3.1 Stateful Sorted Batch Lookup (`key_seq.rs` & `format.rs`)
- Add `KeySeqBlock::lookup_sorted_batch(&self, keys: &[&[u8]], count: usize) -> Result<Vec<(usize, usize, u64)>>`:
  - Takes an ascending-sorted slice of keys (handles duplicates cleanly) and returns `(input_index, ordinal, seq)` for every match.
  - Maintains a forward-only cursor `(group, group_state)`: advances to the target restart group via forward galloping/binary search starting from the current group (NEVER rewinds to group 0), and decodes each touched 16-row restart group **at most once** even when multiple sorted keys land in the same group.
- Add `Leaf::lookup_sorted_keys(&self, sorted_keys: &[&[u8]]) -> Result<Vec<(usize, LookupHit)>>`:
  - Filters out keys outside `[min_key, max_key]` (zero `KeySeqBlock` decode if empty).
  - Uses `KeySeqBlock::lookup_sorted_batch` on `ASTRSC03–05` (and forward cursor on legacy `ASTRSC01–02`), filtering `live` rows via `PageZero::is_live` and `MutableBitmap`!
- Add `Table::lookup_sorted_keys(&self, sorted_keys: &[&[u8]]) -> Result<Vec<(usize, Vec<LookupHit>)>>`:
  - Walks leaves monotonically in $O(K + L)$ / galloping over `leaves[..].zero.min_key()/max_key()`.
  - Groups hits by `leaf_idx` in ascending leaf and row-ordinal order, touching **zero** `KeySeqBlock`s for skipped leaves.

### 3.2 Vectorized Multi-Column Non-Null & Projection Evaluation (`execute.rs`)
- Add `Leaf::count_non_null_selected(&self, paths: &[&[PathStep]], selected: Option<&[u16]>) -> Result<Vec<usize>>`:
  - Returns one non-null live-row count per path in `paths` (matching Alkowaileet Table 3's exact semantics: a row counts as non-null for `path` iff the assembled JSON document has a non-`null` value at `path`, across all primitive variants, `Union` variants, `Object`/`Array` structural presence, spilled `SharedData` buckets, and legacy `_overflow`).
  - When `selected` is `Some(&[])`, returns `vec![0; paths.len()]` with `0` I/O.
  - Otherwise collects all needed column IDs across `paths`, issues a **single** `self.prefetch_columns(&col_ids, ReadOrigin::Query)` call (coalescing spans inside `ASTRSC05` megapages!), and evaluates all `paths` in a single pass over the live/selected ordinals.
- Add `Leaf::read_int64_row(&self, path: &[PathStep], ordinal: usize) -> Result<Option<i64>>`:
  - Fast single-column scalar value extraction for a specific row ordinal (used by `PKI` update anti-matter lookup so updates read **1 column**, not the full document!).

### 3.3 `PrimaryKeyIndex` & `Int64SecondaryIndex` (`crates/lsm-engine/src/schemaless/index.rs`)
- **`PrimaryKeyIndex`**:
  - Backed by `crate::DB` (configured with 10-bit Blocked Bloom Filter and compact SSTables) storing `pk -> b""`.
  - Methods: `open(dir)`, `contains(pk) -> Result<bool>`, `put(pk)`, `delete(pk)`, `flush()`, `compact()`, `disk_bytes() -> u64`.
- **`Int64SecondaryIndex`**:
  - Backed by `crate::DB` storing order-preserving composite key `[encode_i64_be(val) || pk] -> b""` where `encode_i64_be(v) = (v as u64 ^ (1u64 << 63)).to_be_bytes()`.
  - Methods: `open(dir)`, `insert(val, pk)`, `delete(val, pk)`, `range_scan_pks(lo: i64, hi: i64) -> Result<Vec<Vec<u8>>>` (returns matching PKs in timestamp order), `flush()`, `compact()`, `disk_bytes() -> u64`.
- **Query Execution Helpers**:
  - `query_full_scan(table, index_path, lo, hi, proj_paths) -> Result<IndexQueryResult>`
  - `query_naive_unsorted(table, sec_idx, proj_paths, lo, hi) -> Result<IndexQueryResult>`
  - `query_sorted_batched(table, sec_idx, proj_paths, lo, hi) -> Result<IndexQueryResult>`
  - Also full-document variants (`full_doc: bool`) comparing `FullScan` vs `NaiveUnsorted` vs `SortedBatched` document assembly!
  - `IndexQueryResult` reports: `counts: Vec<usize>`, `matched_rows: usize`, `touched_leaves: usize`, `total_leaves: usize`, `index_scan_ms: f64`, `sort_ms: f64`, `primary_ms: f64`, `total_ms: f64`, `amax_preads: u64`, `amax_bytes_read: u64`, `amax_key_seq_bytes: u64`.
- **Upsert Maintenance Benchmark Helper**:
  - Given an existing compacted `Table` + `Int64SecondaryIndex` (+ optional `PrimaryKeyIndex`), process a batch of incoming `(pk, new_time_us)` upserts:
    - `With-PKI`: check `pki.contains(pk)` -> only on `true` probe `table.lookup_key(pk)` + `leaf.read_int64_row(time_us, hit.ordinal)` to find old `time_us` and record anti-matter `(old_time_us, pk)`.
    - `No-PKI`: probe `table.lookup_key(pk)` directly for every incoming key -> on hit read old `time_us` and record anti-matter.
    - Return exact `UpsertMaintenanceStats`: `ops`, `fresh_inserts`, `updates_found`, `anti_matter_emitted`, `pki_probes`, `pki_hits`, `amax_key_lookups`, `amax_preads`, `amax_bytes_read`, `amax_key_seq_bytes`, `wall_ms`.

## 4. Benchmarks (`crates/lsm-schemaless-bench`, subcommand `stage611`)
Run on real **Bluesky 1M (`943,687` live docs)** stored as `ASTRSC05` packed (`16 KiB, tol = 0.25`) at both **`4,096`** and **`15,000`** rows/leaf, using `$.time_us` as the secondary index:

### Exp A — Alkowaileet PVLDB 2022 Table 3 Matrix (`docs/stage6.11-table3-secondary-index.csv`)
- **10 diverse real Bluesky columns** (ordered so prefixes `1`, `5`, `10` span flat strings, int64, optional nested fields, 1D/2D arrays, and real Union):
  1. `$.commit.collection` (dense flat string)
  2. `$.did` (high-cardinality flat string)
  3. `$.commit.record.text` (optional large text)
  4. `$.commit.record.langs[]` (1D repeated array)
  5. `$.commit.record.embed.$type` (deep optional string)
  6. `$.commit.record.facets[].features[].$type` (2D nested array)
  7. `$.commit.record.subject` (real `Union(Object, Str)`)
  8. `$.commit.record.createdAt` (nested timestamp string)
  9. `$.commit.rkey` (high-cardinality flat string)
  10. `$.commit.record.reply.parent.uri` (deep optional nested string)
- **Column widths**: `1`, `5`, `10`, and `full_doc` (full document assembly of matching rows).
- **Exact selectivities** (computed from sorted live `time_us` quantiles of all 943,687 live docs):
  - `0.001%` (~9 rows), `0.01%` (~94 rows), `0.1%` (~944 rows), `1.0%` (~9,437 rows), plus `10.0%` (~94,369 rows) to expose the exact Scan-vs-Index crossover!
- **Strategies**:
  - `FullColumnarScan`, `NaiveUnsortedPointLookup`, `SortedBatchedSinglePass` on `0.001% / 0.01% / 0.1% / 1.0%` (cold & warm, 3 samples each).
  - `FullColumnarScan` vs `SortedBatchedSinglePass` on `10.0%` (cold & warm, 3 samples each; optionally also `NaiveUnsorted` on `10.0%` for `1/5/10` if fast, otherwise document honestly).
- **Exactness**: Assert 100% exact count/hash parity across all strategies on every sample.

### Exp B — `PKI` Ingestion & Upsert Maintenance Ablation (`docs/stage6.11-pki-upsert.csv`)
- On top of Bluesky 1M (`4,096` and `15,000` leaves, cold AMAX cache + fresh PKI/SecondaryIndex opened from disk):
  - `0% updates` (`50,000` fresh unique PKs)
  - `20% updates` (`40,000` fresh + `10,000` existing Bluesky PKs)
  - `100% updates` (`50,000` existing Bluesky PKs)
- Compare `No-PKI` vs `With-PKI`, verifying identical `anti_matter_emitted` sets, and reporting `PKI` & `SecondaryIndex` disk footprints, AMAX `KeySeqBlock` lookups/bytes, `pread`s, and throughput (`ops/s`).

## 5. Verification & Deliverables
1. Unit & integration tests in `crates/lsm-engine/src/schemaless/tests.rs` covering all new primitives + edge cases.
2. `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` pass cleanly.
3. Run `target/release/lsm-schemaless-bench stage611 bench-data/jsonbench-run bench-data/stage6-work` and produce:
   - `docs/stage6.11-table3-secondary-index.csv`
   - `docs/stage6.11-pki-upsert.csv`
   - `docs/stage6.11-pki-secondary-index-raw-report.md`
4. Keep `crates/lsm-engine/Cargo.toml` unchanged (0 new dependencies) and NEVER delete `bench-data/jsonbench-run/` or `bench-data/logbench/`.
