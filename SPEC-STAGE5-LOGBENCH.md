# SPEC: Stage 5 — Full-Scale Real-World Log & Observability Showdown (7.46M Real Logs)

## 1. Objective
Benchmark **`asterix-lsm` (Single-Tree Append-Only Time-Ordered PAX LZ4 `ASTRPX02` + 16 KiB Per-Page Decoded Cache + Zone Map + 3-Tier `.inv` Inverted Index)** head-to-head against **`Tantivy 0.27.0` (`MultiSeg` & `1Seg`)** and **`DuckDB 2.0.1`** on **two iconic, full-scale, zero-sampling real-world log corpora (7,456,709 total rows)** already cached in `bench-data/logbench/`:

1. **LogHub `BGL` (`bench-data/logbench/BGL.zip` -> `BGL.log`) — ALL 4,747,963 real Blue Gene/L supercomputer system logs (`743 MB` raw, 214.7 days, 100% monotonic timestamps, `427,568` unique terms, `29,414,997` postings, `77.1%` global `df<=2` rare hex addresses/registers)**:
   - Stress-tests high-cardinality SRE/system diagnostics, 25× larger inverted index scale (29.4M postings vs 1.19M on Bluesky), real string payload retrieval (`SUM(LENGTH(message))`), severity + text filters, time-window Zone-Map pruning, and streaming append durability.
2. **Elastic Rally `http_logs` (`bench-data/logbench/documents-181998.json.bz2`) — ALL 2,708,746 real 1998 FIFA World Cup HTTP web access logs (3.0 days, 100% monotonic timestamps, `2,929` unique terms, `17,939,951` postings)**:
   - The canonical log benchmark used by Elasticsearch, Quickwit/Tantivy, ClickHouse, and Apache Doris — stress-tests structured web-log analytics (`SUM(size)`, `GROUP BY status`), column/fast-field metric aggregation without full payload retrieval, and 1-hour spike window pruning.

## 2. Strict Fairness & Zero-Strawman Rules
- **Single-tree append-only log architecture for ALL engines**:
  - Unlike Bluesky 1M (which was an OLTP social table with random PKs and 3 LSM trees), real log stores are append-only and time-ordered.
  - `asterix-lsm` uses a **single PAX LZ4 LSM tree** (`DB`) with big-endian `row_id: u64` primary key (strictly monotonic -> zero-overlap Zone Maps on `ts`), **NO `pki` tree, NO `secondary_did` tree, and `MutableBitmap` disabled / zero deletes**.
  - `Tantivy 0.27.0` uses a lean **append-only log schema** with **NO `pk` term indexing** (no `delete_term` overhead!), `IndexRecordOption::Basic` with scoring norms disabled on text, `FAST` fields on `ts`, `level`/`component` (BGL) and `status`/`size` (`http_logs`), default 16 KiB LZ4 DocStore, and `Executor::single_thread()`. Measure BOTH **`Tantivy-MultiSeg`** (natural merge policy) and **`Tantivy-1Seg`** (force-merged peak).
  - `DuckDB 2.0.1` (`scripts/run_duckdb_logbench.py` via `uv run --with 'duckdb==2.0.1'`) loads the exact same parsed records in exact timestamp order (optimal 122,880-row Row Group Zone Maps), runs with `SET threads = 1`, and uses the exact same tokenization boundary semantics for full-text predicates (or exact equivalent regex/word-boundary/tokenized check matching 100% of row counts & sums!).
- **Exact Tokenizer Parity**:
  - Reuse the exact same ASCII lowercase `[a-z0-9]{2,64}` streaming tokenizer across `asterix-lsm`, `Tantivy`, and `DuckDB` verification.
  - Note for DuckDB full-text parity: to guarantee 100% exact token-boundary match (matching `[a-z0-9]{2,64}` lowercase, e.g., `'error'` must NOT match `'errors'`), DuckDB may use `regexp_matches(lower(message), '(^|[^a-z0-9])<tok>([^a-z0-9]|$)')` or `list_contains(regexp_extract_all(lower(message), '[a-z0-9]{2,64}'), '<tok>')` — test which is faster in DuckDB 2.0.1 (usually `regexp_matches` with `ILIKE`/`CONTAINS` prefilter is fastest in DuckDB!) while asserting **100% exact row count and integer sum equality** against the Rust ground truth on every single query!
- **Strict Single-Threaded Execution**:
  - `asterix-lsm` Direct Rust API (1 thread), `asterix-lsm` DataFusion SQL (`target_partitions = 1`, 1 Tokio worker), `Tantivy` (`Executor::single_thread()`), `DuckDB 2.0.1` (`SET threads = 1`).
- **Zero-Touch Core**:
  - Do NOT modify `crates/lsm-engine` (it already has PAX LZ4 `ASTRPX02`, 16 KiB sub-pages, per-page decoded `BlockCache`, and 3-tier `.inv`!). Put all new Rust benchmark code in a new workspace crate **`crates/lsm-logbench`** (added to root `Cargo.toml`).

## 3. Exact Schemas & Parsing

### 3.1 LogHub `BGL` (`bench-data/logbench/BGL.zip`, entry `BGL.log`, 4,747,963 lines)
Each line is decoded as ISO-8859-1 / Latin-1 (lossless byte-to-char mapping so every byte becomes valid UTF-8, matching Python `decode('latin-1')`) and split on ASCII whitespace into at most 10 tokens (`splitn` skipping empty runs, equivalent to Python `line.split(None, 9)`):
- `parts[1]` -> `ts: i64` (Unix epoch seconds, `[1117838570, 1136390405]`, strictly monotonic)
- `parts[7]` -> `component: DictBytes` (`KERNEL`, `APP`, `DISCOVERY`, `MMCS`, ...)
- `parts[8]` -> `level: DictBytes` (`INFO`, `FATAL`, `ERROR`, `WARNING`, `SEVERE`, `FAILURE`, ...)
- `parts[3]` -> `node: Bytes` (e.g. `R02-M1-N0-C:J12-U11`)
- `parts[9]` (or `""` if 9 tokens) -> `message: Bytes` (indexed with `.inv` / Tantivy `TEXT Basic`)
- `asterix-lsm` `ColumnarSchema`: `[Int64 (ts, filter_column=Some(0)), DictBytes (level), DictBytes (component), Bytes (node), Bytes (message)]`, inverted text column = `message` (column index 4).
- **Split for Streaming Append Benchmark**:
  - Bulk phase: first **`4,697,963`** rows (1 final commit/checkpoint).
  - Streaming durable append phase: remaining **`50,000`** rows committed in **`50` durable microbatches of `1,000` logs** (recording online ops/s, settled ops/s, P50/P99 commit latency).
  - Final settled BGL database has all **`4,747,963`** rows for footprint, 6-way inverted ablation, and query benchmarks!

### 3.2 Elastic Rally `http_logs` (`bench-data/logbench/documents-181998.json.bz2`, 2,708,746 lines)
Parse each JSON line (`@timestamp`, `clientip`, `request`, `status`, `size`):
- `ts: i64` (`@timestamp`, `[893964617, 894225595]`, strictly monotonic, `filter_column=Some(0)`)
- `status: i64` (`200`, `304`, `206`, `404`, `302`, `500`, `400`)
- `size: i64` (response bytes)
- `clientip: Bytes`
- `request: Bytes` (indexed with `.inv` / Tantivy `TEXT Basic`)
- `asterix-lsm` `ColumnarSchema`: `[Int64 (ts, filter_column=Some(0)), Int64 (status), Int64 (size), Bytes (clientip), Bytes (request)]`, inverted text column = `request` (column index 4).
- Single bulk ingestion of all **`2,708,746`** rows (1 final commit/checkpoint).

## 4. Benchmark Suites & Exact Query Catalog

### 4.1 Suite 1 — Ingestion & Streaming Durable Log Append (`docs/stage5-logbench-ingest.csv`)
Measure serially:
1. **BGL Bulk (4,697,963 rows, 1 commit)**: `asterix-lsm BlockFst`, `Tantivy-MultiSeg`, `DuckDB 2.0.1`
2. **BGL Streaming Append (50,000 rows, 50 durable commits of 1,000 rows)**: `asterix-lsm BlockFst` (WAL Group Commit), `Tantivy-MultiSeg` (segment commit), `DuckDB 2.0.1` (1k-row `COMMIT` per batch)
3. **`http_logs` Bulk (2,708,746 rows, 1 commit)**: `asterix-lsm BlockFst`, `Tantivy-MultiSeg`, `DuckDB 2.0.1`

### 4.2 Suite 2 — Settled Footprint & 6-Way Inverted Codec Ablation at 29.4M Postings
1. **`docs/stage5-logbench-footprint.csv`**: On-disk breakdown for BOTH settled **BGL (4.75M)** and **`http_logs` (2.71M)** across `asterix-lsm BlockFst`, `asterix-lsm DirectFst`, `Tantivy-MultiSeg`, `Tantivy-1Seg` (also record `force_merge_ms`), and `DuckDB 2.0.1`.
2. **`docs/stage5-logbench-ablation.csv`**: On the settled **BGL 4.75M** (`29,414,997` postings!), run the exact **6-way inverted codec ablation** (`{DirectFst, BlockFst} × {PureRoaring, InlineRoaring, Hybrid3Tier}`) measuring FST/DCT/PST/total `.inv` bytes, bits/posting, tier term/posting shares (`0b00`/`0b01`/`0b10`/`0b11`), and mean warm lookup latency per tier!

### 4.3 Suite 3 — Query Latency Showdown (`docs/stage5-logbench-queries.csv`)
Run 3 serial `(cold, warm)` pairs per query/engine/mode (same cache-clearing protocol as Stage 4.5/4.6: 256 MiB decoded `BlockCache` for `asterix-lsm`, default 100 decoded blocks/segment for Tantivy, fresh reader/connection for cold). Verify 100% exact row count and exact integer aggregate sum on every query!

#### BGL Queries (All 4,747,963 rows; measure both `count-only` and `payload-agg` (`SUM(LENGTH(message))` in Unicode chars) for `BGL1`–`BGL6`, plus `group-by` for `BGL7`):
- **`BGL1`** (Rare hex address, `df=2`, 0-byte `.pst` inline): `has_token(message, '0x0639e2e0')` (2 rows)
- **`BGL2`** (Medium hex address, `df=220`, FOR-Delta): `has_token(message, '0x0b8580c0')` (220 rows)
- **`BGL3`** (Dense error term, `df=34,214`, Roaring): `has_token(message, 'errors')` (34,214 rows)
- **`BGL4`** (Boolean `AND` root-cause): `has_token(message, 'symbol') AND has_token(message, 'bit')` (35,745 rows)
- **`BGL5`** (Severity + full-text): `level = 'FATAL' AND has_token(message, 'machine')` (28,522 rows)
- **`BGL6`** (Last-7-day incident window + full-text): `ts >= 1135785605 AND has_token(message, 'error')` (`1136390405 - 7*86400`, 2,977 rows)
- **`BGL7`** (Last-7-day severity dashboard `GROUP BY level`): `SELECT level, COUNT(*) FROM bgl WHERE ts >= 1135785605 GROUP BY level` (4,832 rows across 6 levels)

#### `http_logs` Queries (All 2,708,746 rows; measure both `count-only` and `metric-agg` (`SUM(size)`) for `HTTP1`–`HTTP5`, plus `group-by` for `HTTP6`):
- **`HTTP1`** (Rare URL asset, `df=2`, 0-byte `.pst` inline): `has_token(request, 'saphoto3')` (2 rows)
- **`HTTP2`** (Medium URL path, `df=498`, FOR-Delta): `has_token(request, 'concacaf')` (498 rows)
- **`HTTP3`** (Dense HTML asset + traffic sum, `df=149,354`, Roaring): `has_token(request, 'html')` (149,354 rows)
- **`HTTP4`** (404 broken image search): `status = 404 AND has_token(request, 'images')` (762 rows)
- **`HTTP5`** (Last-1-hour traffic spike + HTML): `ts >= 894221995 AND has_token(request, 'html')` (`894225595 - 3600`, 1,741 rows)
- **`HTTP6`** (Full-table 2.71M-row status dashboard): `SELECT status, COUNT(*), SUM(size) FROM http_logs GROUP BY status` (all 2,708,746 rows)

Execution paths for every query:
- `asterix-lsm-DirectFst` (`direct` Rust API & `datafusion` SQL)
- `asterix-lsm-BlockFst` (`direct` Rust API & `datafusion` SQL)
- `Tantivy-MultiSeg` (`searcher`)
- `Tantivy-1Seg` (`searcher`)
- `DuckDB-2.0.1` (`sql`, via `scripts/run_duckdb_logbench.py` writing/appending matching rows to the unified CSVs)

## 5. Verification, Cleanliness & Deliverables
- Add unit/integration parity tests in `crates/lsm-logbench/tests/parity.rs` verifying:
  1. BGL & `http_logs` parsing + tokenizer exact match between `asterix-lsm` and `Tantivy`.
  2. End-to-end exact query parity across `asterix-lsm` (`direct` & `datafusion`) and `Tantivy` (`MultiSeg` & `1Seg`) on a small deterministic fixture of both BGL and `http_logs` (including streaming append).
- Verify `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` pass with 0 warnings.
- Run the full-scale serial benchmark (after release build and host CPU settle) and verify 100% exact ground-truth parity across `asterix-lsm`, `Tantivy`, and `DuckDB 2.0.1` on all **7,456,709** real rows!
- Produce:
  - `docs/stage5-logbench-ingest.csv`
  - `docs/stage5-logbench-footprint.csv`
  - `docs/stage5-logbench-ablation.csv`
  - `docs/stage5-logbench-queries.csv`
  - `docs/stage5-logbench-raw-report.md`
- Remove temporary work directories under `bench-data/` (KEEP `bench-data/logbench/BGL.zip`, `bench-data/logbench/documents-181998.json.bz2`, and `bench-data/jsonbench-run/`!).
- Verify git config is `kunli <90952590+likun666661@users.noreply.github.com>`, commit cleanly on `main` (do NOT push).
