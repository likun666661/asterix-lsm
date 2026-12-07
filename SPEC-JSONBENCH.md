# asterix-lsm — Lock Fix & Real-World JSONBench (Bluesky 1M) vs DuckDB 2.0 Specification

> Objective:
> 1. Fix the two concurrency bottlenecks uncovered during our Stage 2 code review (`scan_filtered` holding the engine state mutex during disk I/O, and `Dataset::mutate` serializing writers behind a table-level `RwLock`), plus add 3 targeted devil-case tests.
> 2. Benchmark `asterix-lsm` (**Mutable Delete-Bitmap + Secondary Index Batched/Stateful Lookup + Range Filter + Apache DataFusion**) head-to-head against **DuckDB 2.0** on the **real-world ClickHouse JSONBench Bluesky 1M dataset** (`bench-data/bluesky_file_0001.json.gz`, 1,000,000 real NDJSON events, 480 MB raw) with native `create` / `update` / `delete` replay!

---

## Part A: Concurrency Lock Fixes & Devil-Case Tests

### A.1 Release `self.inner.state` Mutex in `DB::scan_filtered` (`crates/lsm-engine/src/db.rs`)
- **Problem**: `DB::scan_filtered` currently holds `let state = self.inner.state.lock();` for the entire duration of disk block reads, bitmap filtering, and merge scanning. Slow range scans block all concurrent writers.
- **Fix**:
  - Hold `self.inner.state.lock()` **only briefly** to capture an immutable snapshot:
    - `Arc<Version>` (all SSTables + their atomic `DeleteBitmap`s)
    - Snapshot of overlapping MemTables (or cloned entries from active + immutable MemTables that match the filter/threshold, plus `pending` seq set for `PruneWithBitmap`)
  - **Drop `state` immediately** before reading any disk blocks or merging entries!
  - Document clearly in `scan_filtered` doc comments that `PruneWithBitmap` reads atomic monotonic delete bitmaps concurrently without blocking writers (a concurrent write marking an older disk entry `1` may make that superseded entry invisible to an in-flight scan while concurrent writers proceed unblocked).
  - Ensure all existing Stage 1 & Stage 2 tests continue to pass 100%.

### A.2 Remove Table-Level Write Serialization in `Dataset` (`crates/lsm-table/src/dataset.rs`)
- **Problem**: `Dataset` currently uses `healthy: RwLock<bool>` and acquires `self.healthy.write()` in `mutate()`, serializing all concurrent `upsert`/`delete` calls across different primary keys.
- **Fix**:
  - Replace `healthy: RwLock<bool>` with `AtomicBool` (checked with `Acquire`, set to `false` on error with `Release`).
  - Use a striped per-key lock table (e.g., 256 `parking_lot::Mutex<()>` stripes hashed by primary key `id`) so:
    - Mutations to **different** primary keys run concurrently across `primary` / `pki` / `secondary`.
    - Mutations to the **same** primary key remain strictly serialized across the three trees (preventing out-of-order updates between `primary` and `secondary`).
  - Verify `lsm-table/tests/bitmap_concurrency.rs` still passes under true multi-threaded writes!

### A.3 Add 3 Devil-Case Correctness Tests
1. **`scan_filtered_does_not_block_concurrent_writers`** (`crates/lsm-engine/tests/stage2.rs`):
   - Spawn a slow/repeated `scan_filtered` reader (e.g., with empty block cache and multiple SSTables) alongside concurrent writer threads + active compaction; assert writers make continuous progress while scans run, no panics/deadlocks, and final post-drain `scan_filtered` matches the exact model.
2. **`side_file_aba_delete_then_reinsert_during_compaction`** (`crates/lsm-engine/tests/stage2.rs`):
   - Trigger compaction on an SSTable containing key `k` (with slow background I/O bandwidth so compaction stays active), perform `delete(k)` (producing Side-file mutation `seq=s1`) followed immediately by `put(k, new_val)` (`seq=s2 > s1`), wait for compaction to finish, and verify after `reopen` that `k` holds `new_val` (never clobbered by the older Side-file mutation) and the obsolete old version is never resurrected.
3. **`dataset_reconcile_recovers_partial_multi_tree_crash`** (`crates/lsm-table/tests/dataset_model.rs`):
   - Write records via `Dataset`, close cleanly, then directly mutate `primary` (via `lsm_engine::DB::open(dir.join("primary"), ...)`) to simulate a crash right after writing `primary` before `pki`/`secondary` received the update (both an upsert and a delete). Reopen `Dataset` and verify `reconcile_indexes()` restores 100% consistency across `get`, `query_users`, `query_users_index_only`, and `range_scan`.

---

## Part B: Real-World JSONBench (Bluesky 1M) vs DuckDB 2.0

### B.1 Real Dataset Already Staged Locally
- Path: `bench-data/bluesky_file_0001.json.gz` (already downloaded; **DO NOT commit** `bench-data/` to Git — it is gitignored).
- Official source: `https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz` (ClickHouse JSONBench).
- Observed dataset facts (verified on this file):
  - **1,000,000 real NDJSON lines** (~479.9 MB uncompressed, ~480 B/row avg).
  - `time_us`: `1732206349000167` to `1732207162789926` (~813.8 s span).
  - `kind`: `commit` (994,672) and `identity` (5,328 — heterogeneous JSON with no `commit` object!).
  - `commit.operation`: `create` (954,611), `delete` (33,212), `update` (6,849), including **9,027** real in-window `update`/`delete` events targeting URIs created earlier in the same 1M stream!
  - Top `commit.collection`s: `app.bsky.feed.like` (448,944), `app.bsky.graph.follow` (360,374), `app.bsky.feed.post` (90,816), `app.bsky.feed.repost` (58,540), `app.bsky.graph.block` (14,040), `app.bsky.actor.profile` (11,762).

### B.2 New Benchmark Crate: `crates/lsm-jsonbench`
Add `crates/lsm-jsonbench` to the Cargo workspace (keep `lsm-engine` free of Arrow/DataFusion/serde_json!).

#### Bluesky Semi-Structured Table Model
Build a clean Bluesky dataset over `lsm-engine` + **Apache DataFusion** (`BlueskyDataset` + `BlueskyTableProvider`):
- **Schema** (retains the full dirty original JSON alongside extracted indexed/filterable attributes — identical schema loaded into DuckDB for a strictly apples-to-apples comparison!):
  - `pk: Utf8` — Primary key:
    - For `kind == "commit"`: `"{did}/{collection}/{rkey}"`
    - For `kind == "identity"`: `"{did}/__identity__/{time_us}"`
    - (In the append-only Track 1 event log, use a unique event sequence key `"{seq:010}"` so all 1,000,000 raw events are preserved as an event log; in the stateful Track 2 replay table, use the AT-URI `pk` so `update` overwrites and `delete` removes the live entity!)
  - `did: Utf8` — User DID (**Secondary Index** on `(did, pk)`)
  - `collection: Utf8` — `commit.collection` (empty string `""` for `identity` events)
  - `kind: Utf8` — `"commit"` or `"identity"`
  - `operation: Utf8` — `"create"`, `"update"`, `"delete"`, or `""`
  - `time_us: Int64` — Microsecond timestamp (**Component-level Range Filter / Zone Map**)
  - `raw_json: Utf8` — Full original JSON string (preserves all nested/sparse fields: `record.text`, `record.langs`, `reply`, `subject`, etc.)
- **Storage layout** (using `lsm-engine::DB` with **`MutableBitmap` + `SideFile`**):
  - `primary`: `pk -> encoded(did, collection, kind, operation, time_us, raw_json)` with `filter_key = Some(time_us)` and `MutableBitmap` enabled!
  - `pki`: `pk -> seq (u64)` (tiny key-only index for fast `MutableBitmap` existence check and `Validation`).
  - `secondary_did`: `composite(did || 0x00 || pk) -> stamp` (supports fast `WHERE did = '...'` lookups via **Batched Point Lookup + Stateful Cursor** AND **Index-Only `COUNT(pk)`**!).
- **DataFusion `BlueskyTableProvider`**:
  - Pushes down `did = '...'` (and `did IN (...)` / range) to `BlueskySecondaryIndexExec` (`batched=true, stateful=true`, `index_only` when only `pk`/`did` are projected!).
  - Pushes down `time_us` range predicates (`<`, `<=`, `>`, `>=`, `BETWEEN`) to `BlueskyRangeFilterScanExec` (`zone_map=true, bitmap=true`!).
  - Falls back to `BlueskyFullScanExec` for full-table aggregations (JQ1, JQ2).
  - Supports **real nested JSON extraction in SQL** (either via a lightweight DataFusion scalar UDF `json_get_str(raw_json, path)` using `serde_json` or SQL string/JSON functions matching DuckDB's `json_extract_string` / `->>`!).

#### Two Benchmark Tracks (Run on the FULL 1,000,000 Real Bluesky Events!)

1. **Track 1 — Stateful Real-World Replay (`bluesky_state`: 1M Real Stream + Native `create`/`update`/`delete` + Historical Mutation Phase)**:
   - **Phase 1a (Native 1M Replay)**: Stream all 1,000,000 real Bluesky events in timestamp order:
     - `create` -> `upsert(pk, record)`
     - `update` -> `upsert(pk, record)` (overwrites existing `pk` if present, mutating DeleteBitmap!)
     - `delete` -> `delete(pk)` (marks existing `pk` deleted in DeleteBitmap + Tombstone!)
     - Measure total load time, sustained ingestion ops/s, and on-disk storage footprint (MB).
   - **Phase 1b (Realistic Historical Churn — Online Single/Micro-Batch Upserts & Deletes)**:
     - Replay an additional **50,000 realistic state mutations** (e.g., 75% profile/post status edits updating `time_us` to latest + 25% post/like deletes) drawn from existing live historical `pk`s created in the first half of the 1M stream.
     - Measure online mutation throughput (ops/s) and p50/p99 latency for **`asterix-lsm` (`MutableBitmap`)** vs **DuckDB 2.0** (executing equivalent `INSERT OR REPLACE` / `DELETE` transactions in realistic micro-batches AND single-row statements so both strengths/weaknesses are shown honestly!).
   - **Phase 1c (Head-to-Head SQL Query Suite — 100% Result-Verified Between `asterix-lsm` + DataFusion and DuckDB 2.0!)**:
     Run each query with **cold decoded cache** (3 repetitions, report median ms) AND verify that `asterix-lsm` + DataFusion and DuckDB 2.0 return **exact matching results**:
     - **JQ1 (Full-Table Group-By, JSONBench Q1 equivalent)**:
       `SELECT collection, COUNT(*) AS cnt FROM bluesky GROUP BY collection ORDER BY cnt DESC LIMIT 10`
       *(Tests columnar DuckDB vs row-oriented LSM full scan — report honestly!)*
     - **JQ2 (Filtered Distinct-User Agg, JSONBench Q2 equivalent)**:
       `SELECT collection, COUNT(*) AS cnt, COUNT(DISTINCT did) AS users FROM bluesky WHERE kind = 'commit' AND operation = 'create' GROUP BY collection ORDER BY cnt DESC LIMIT 10`
     - **JQ3 (Selective User Lookup + Nested JSON Payload, Secondary Index Batched+Stateful)**:
       Pick a deterministic real active `did` from the 1M dataset (e.g. a user with ~50–500 live records) and run:
       `SELECT COUNT(*), AVG(LENGTH(raw_json)), MIN(time_us), MAX(time_us) FROM bluesky WHERE did = '<target_did>'`
       *(Tests `BlueskySecondaryIndexExec` batched+stateful vs DuckDB ART index / scan!)*
     - **JQ4 (User Index-Only Count, 0 Primary Reads)**:
       `SELECT COUNT(pk) FROM bluesky WHERE did = '<target_did>'`
       *(Tests `index_only=true` with 0 primary block reads vs DuckDB!)*
     - **JQ5 (Historical 30-Second Window Zone Map + Mutable-Bitmap Pruning AFTER 50k Historical Updates!)**:
       `SELECT collection, COUNT(*) AS cnt, AVG(LENGTH(raw_json)) AS avg_len FROM bluesky WHERE time_us < <min_time_us + 30_000_000> GROUP BY collection ORDER BY cnt DESC`
       *(Tests `BlueskyRangeFilterScanExec` with `MutableBitmap` Zone Map pruning on historical data after heavy updates vs DuckDB Zone Map!)*
     - **JQ6 (Recent 30-Second Window + JSON Field Filter)**:
       `SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE time_us >= <max_time_us - 30_000_000> AND collection = 'app.bsky.feed.post'`
       *(Tests recent time-window Zone Map pruning + filter pushdown vs DuckDB!)*

2. **DuckDB 2.0 Apples-to-Apples Runner (`scripts/run_duckdb_jsonbench.py`)**:
   - Invoked via `uv run --with duckdb scripts/run_duckdb_jsonbench.py` (DuckDB 2.0.1 is already cached in `uv`).
   - Loads the EXACT same parsed 1M Bluesky replay + exact same 50k mutation stream (export a deterministic manifest/mutation list or shared NDJSON/TSV seed from `lsm-jsonbench` so both engines hold the **exact same live row set**!).
   - Benchmarks DuckDB 2.0 in TWO fair configurations:
     - `duckdb-scan`: standard persistent DuckDB 2.0 columnar table (with DuckDB's automatic min/max Zone Maps, no secondary index — how most users use DuckDB).
     - `duckdb-indexed`: persistent DuckDB 2.0 table with an explicit `CREATE INDEX idx_did ON bluesky(did)` (and `PRIMARY KEY(pk)`), so DuckDB gets its best possible shot at JQ3/JQ4 too!
   - Measures:
     - Bulk 1M replay ingestion time & disk size (MB)
     - Online 50k mutations throughput (single-row autocommit AND 1,000-row micro-batch)
     - JQ1–JQ6 cold/warm median latency (ms) and exact query results JSON for automated cross-engine result verification!

3. **Outputs**:
   - `docs/jsonbench-lsm.csv`, `docs/jsonbench-duckdb.csv`, `docs/jsonbench-comparison.csv`
   - `docs/jsonbench-raw-report.md` (auto-generated verified tables + `EXPLAIN` plans + result-equivalence confirmation!)

---

## Strict Verification Gates (Anti-Slop)

1. **`cargo test --workspace`** passes 100% (all Stage 1 tests, all Stage 2 tests, AND the 3 new devil-case concurrency/ABA/crash tests + `lsm-jsonbench` unit tests).
2. **`cargo clippy --workspace --all-targets -- -D warnings`** passes with 0 warnings.
3. **Real 1,000,000-row execution on idle host**:
   - Run `lsm-jsonbench` on the FULL 1,000,000 real Bluesky events (`bench-data/bluesky_file_0001.json.gz`), plus `scripts/run_duckdb_jsonbench.py` on the exact same dataset & mutations.
   - Programmatically assert **exact query result equivalence** across JQ1–JQ6 between `asterix-lsm + DataFusion` and `DuckDB 2.0`!
4. **Clean local Git commit**:
   - Verify `bench-data/` and any `.duckdb` / temp DB files are NOT tracked (`git status` clean).
   - Commit locally as `kunli <90952590+likun666661@users.noreply.github.com>` on `main` (do NOT push; I will independently review, plot publication figures, write the Chinese deep-dive report, and push).
