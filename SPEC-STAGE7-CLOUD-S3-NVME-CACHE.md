# SPEC-STAGE7: Cloud-Native S3 Disaggregated Storage & 4-Tier NVMe Selective Column Caching (Al Hubail et al., PVLDB 2025 & 2026)

## 1. Objective

Inspired directly by Apache AsterixDB's cloud-native storage architecture (*Cloudy With a Chance of JSON*, PVLDB 2025 & *The Evolution of Storage in Apache AsterixDB*, PVLDB 2026, archived in `docs/papers/`), **Stage 7** extends `asterix-lsm` (`ASTRSC05` + MOW + Apache DataFusion 56.0) onto **real S3-compatible object storage** (local Docker **RustFS** on `http://127.0.0.1:9000`, bucket `asterix-lsm`, real AWS SigV4 HTTP `PUT` & `Range: bytes=start-end` `206 Partial Content`) with:
1. **`BlobStore` Storage Abstraction** inside `crates/lsm-engine` (**zero new external dependencies** in `lsm-engine`!).
2. **Single-GET Cloud Metadata Bundle (`<key>.meta`)** for instant ephemeral cold starts (`1` S3 GET instead of `126` serial `PageZero` round-trips, with zero breaking changes to `ASTRSC01–05` `.amax`).
3. **Configurable S3 Span Coalescing** (`Disabled`, `Megapage (16 KiB)`, `CloudGap (64 KiB / 256 KiB)`) turning Stage 6.10 Megapage packing into massive S3 latency & USD cost reductions.
4. **Tier-2 Local NVMe Selective Column-Page Cache (`NvmeColumnCache`)**: bounded on-disk cache with real local file persistence, scan-resistant selective admission (`All` vs `Selective` protecting hot analytical columns from `SELECT *` / full-doc scans), and exact hit/miss/eviction/bypass telemetry.
5. **Real S3 Adapter + Cloud Physics Metering (`crates/lsm-cloud`)**: backed by `object_store 0.14.2` (`aws` feature) talking real S3 HTTP to RustFS (`127.0.0.1:9000`), wrapped with `MeteredBlobStore` injecting configurable cloud TTFB & bandwidth profiles (`LocalS3 0 ms`, `S3Express 2 ms`, `S3Standard 20 ms`) and computing exact AWS S3 USD request + transfer costs.
6. **True Compute-Storage Disaggregation**: 1 Writer node publishing MOW flushes, compactions, `.bmap` checkpoints, and atomic `manifest.json` to S3, while `1 / 2 / 4` independent stateless DataFusion 56.0 Reader nodes share the same S3 bucket with isolated RAM `BlockCache` + isolated Local NVMe column caches and 100% exact parity!

---

## 2. Hard Constraints (Non-Negotiable)

1. **Zero new external dependencies** in `crates/lsm-engine/Cargo.toml` (`lsm-engine` stays 100% Arrow/DataFusion/HTTP-free!).
2. **Zero wire-format changes** to `ASTRSC01–05` `.amax` files.
3. **Never mutate settled DBs or source datasets** (`bench-data/jsonbench-run`, `bench-data/logbench`, `stage612-latest`, `stage613-latest`).
4. **Real S3 protocol**: `crates/lsm-cloud` MUST use `object_store::aws::AmazonS3Builder` (path-style, `allow_http(true)`, real AWS SigV4 HTTP) — no fake in-memory S3 mock for the S3 adapter. Unit tests run offline against `LocalFsBlobStore` + `MeteredBlobStore`, while the live S3 integration test & `stage7` benchmark talk directly to real RustFS at `S3_ENDPOINT` (default `http://127.0.0.1:9000`, bucket `asterix-lsm`, access/secret `rustfsadmin`/`rustfsadmin`).
5. **Strict Hygiene**:
   - `cargo clippy --workspace --all-targets -- -D warnings` = 0 warnings.
   - `cargo test --workspace` = 100% pass (gate live RustFS integration tests with `#[ignore]` or env var `RUN_S3_TESTS=1` so offline `cargo test --workspace` always succeeds cleanly!).
   - Zero work identifiers or absolute user home paths in repo files.

---

## 3. Architecture & Implementation Plan

### 3.1 `BlobStore` & `NvmeColumnCache` (`crates/lsm-engine/src/schemaless/blob.rs`)

1. **`pub trait BlobStore: Send + Sync`**:
   - `fn put(&self, key: &str, data: &[u8]) -> Result<()>;`
   - `fn put_file(&self, key: &str, path: &Path) -> Result<()>` (default reads file -> `put`; overridden for multipart upload in `S3BlobStore`).
   - `fn get(&self, key: &str) -> Result<Vec<u8>>;`
   - `fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>>;`
   - `fn head_len(&self, key: &str) -> Result<u64>;`
   - `fn delete(&self, key: &str) -> Result<()>;`
   - `fn exists(&self, key: &str) -> Result<bool>;`
   - Note: `get_range` for concurrent threads MUST execute concurrently without a global serialization lock!
2. **`LocalFsBlobStore`**: maps object keys under a root directory (sanitizing/validating relative path segments, atomic `tmp` + `rename` on `put`, `FileExt::read_at` on `get_range`).
3. **`NvmeCachePolicy` & `NvmeColumnCache`** (implements `BlobStore` wrapping an inner `Arc<dyn BlobStore>`!):
   - `pub enum NvmeCachePolicy { All, Selective { max_admit_bytes: usize } }`
     - `All`: caches every `get_range` and `get` into local NVMe directory under strict `max_bytes` LRU eviction.
     - `Selective { max_admit_bytes }`:
       - Always pins small metadata objects (`key.ends_with(".meta") || key.ends_with(".bmap") || key.ends_with(".json")`) if they fit in budget;
       - **Scan-Resistant Admission**: rejects caching oversized bulk/assembly spans (`len > max_admit_bytes`, e.g., `256 KiB` or full-leaf assembly spans!) so an adversarial `SELECT *` / full-document dump bypasses NVMe instead of evicting hot analytical column pages (`collection`, `time_us`, `text`, `facets`, `level`)!
       - Also supports **2-hit / shadow-ghost admission** OR **pinned-column priority**? Even cleaner & more faithful to AsterixDB PVLDB 2025/2026: combine `max_admit_bytes` bypass WITH a lightweight **ghost-key frequency filter (2-hit selective admission for non-metadata ranges when cache is full, or explicit `ReadHint` / `bypass_nvme` for full-doc assembly)**:
         - Let's make it rock-solid:
           1. Metadata objects (`.meta`, `.bmap`, `.json`) are admitted immediately on 1st hit and pinned with high priority.
           2. For column ranges: in `Selective` mode, any span with `len > max_admit_bytes` bypasses NVMe (`nvme_bypassed_bytes += len`); AND once NVMe usage exceeds `80%` of `max_bytes`, newly seen cold ranges must appear in a bounded ghost set (2nd touch) before evicting warm hot-column ranges (Classic **2Q / TinyLFU-lite scan resistance** — zero extra dependencies, ~40 lines of pure Rust, completely immune to one-shot `SELECT *` / full-table scan thrashing!).
   - **Real Local Disk Persistence**: each cached range `(key, offset, len)` is stored as a real file inside `cache_dir` (hashed filename) and read back via `std::fs::read` on NVMe hit (measuring real APFS/NVMe read latency, NOT a fake RAM HashMap!).
   - **`NvmeCacheStats`** (lock-free atomics, resettable):
     - `nvme_hits`, `nvme_misses`, `nvme_hit_bytes`, `nvme_miss_bytes`, `nvme_evictions`, `nvme_used_bytes`, `nvme_bypassed_calls`, `nvme_bypassed_bytes`.

### 3.2 Cloud-Ready `Table::open_blob`, `.meta` Bundle & Span Coalescing (`crates/lsm-engine/src/schemaless/format.rs`)

1. **`TableSource`**:
   ```rust
   enum TableSource {
       Local(File),
       Blob { store: Arc<dyn BlobStore>, key: String },
   }
   ```
   - Local `Table::open` keeps exact zero-overhead `File::read_at` path unchanged!
2. **`CoalesceMode` & `CloudReadOptions`**:
   ```rust
   #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
   pub enum CoalesceMode {
       Disabled,
       #[default]
       Megapage,
       CloudGap { max_gap_bytes: usize, max_span_bytes: usize },
   }

   #[derive(Clone, Copy, Debug)]
   pub struct CloudReadOptions {
       pub use_meta_bundle: bool,
       pub coalesce: CoalesceMode,
   }
   ```
   - Wire `coalesce` directly into `Leaf::load_columns`:
     - `Disabled`: 1 `read_exact` per column (uncoalesced scatter).
     - `Megapage`: existing Stage 6.10 rule (`meta.offset / page <= (end - 1) / page + 1`, max `1 MiB`).
     - `CloudGap { max_gap_bytes, max_span_bytes }`: merges consecutive sorted columns whenever `meta.offset <= end + max_gap_bytes as u64` and `next_end - start <= max_span_bytes as u64`.
3. **Single-GET Metadata Bundle (`ASTRMT01`)**:
   - `pub fn extract_meta_bundle(path: impl AsRef<Path>) -> Result<Vec<u8>>`: scans a settled `.amax` file once and serializes `(magic "ASTRMT01", file_len: u64, version: u8, leaf_count: u32, [leaf_offset: u64, next_offset: u64, raw_page_zero_header_bytes], crc32: u32)`.
   - `Table::open_blob(store: Arc<dyn BlobStore>, key: impl Into<String>, cache: Option<Arc<BlockCache>>, options: CloudReadOptions) -> Result<Self>`:
     - If `options.use_meta_bundle` and `store.get(&format!("{key}.meta"))` succeeds: verifies magic, CRC32, and `file_len`, decodes all `PageZero`s in memory from that **1 single S3 GET**!
     - Otherwise: falls back to `head_len` + walking `PageZero` via `get_range` (exact same parser as `Table::open`!).
   - Also expose `Table::file_reads(&self) -> (u64, u64)` (already exists or verify!) and `Table::reset_file_reads(&self)`.

### 3.3 Real S3 Adapter, Cloud Physics Metering & Disaggregated Snapshot Sync (`crates/lsm-cloud/src/`)

1. **`s3.rs` — `S3Config` & `S3BlobStore`**:
   - Built on `object_store::aws::AmazonS3Builder` (`with_endpoint`, `with_bucket_name`, `with_access_key_id`, `with_secret_access_key`, `with_region`, `with_allow_http(true)`, `with_virtual_hosted_style_request(false)`).
   - Dedicated multi-threaded `tokio::runtime::Runtime` (e.g. `8` worker threads) so sync `BlobStore::get_range` calls from `std::thread::scope` / DataFusion execute concurrently in parallel over HTTP Keep-Alive connections!
   - `put_file` uses `store.put_multipart(&path)` streaming in `8 MiB` chunks for large `.amax` files.
   - `get_range` uses `store.get_range(&path, offset..(offset + len as u64))` -> real HTTP `GET` with `Range: bytes=start-end` (`206 Partial Content`)!
2. **`meter.rs` — `CloudProfile`, `S3CostRates`, `MeteredBlobStore`**:
   - `CloudProfile`:
     - `LocalS3` (`ttfb_ms = 0.0`, unlimited bandwidth, AWS S3 Standard pricing for cost accounting)
     - `S3ExpressOneZone` (`ttfb_ms = 2.0`, `bandwidth_mb_per_s = 2000.0`, `$0.00003 / 1k GET`, `$0.00113 / 1k PUT`)
     - `S3Standard` (`ttfb_ms = 20.0`, `bandwidth_mb_per_s = 1000.0`, `$0.0004 / 1k GET`, `$0.005 / 1k PUT`)
   - Concurrent-safe latency injection: each `get`/`get_range`/`put`/`head_len`/`delete` sleeps `ttfb` **outside any lock** (so 8 threads overlap their RTTs just like real S3!) plus a lightweight shared bandwidth token-bucket / pacing delay proportional to `bytes / bandwidth_bytes_per_s`.
   - Exact atomic `CloudStats`: `get_calls`, `get_bytes`, `put_calls`, `put_bytes`, `head_calls`, `delete_calls`, `estimated_usd(rates)`.
3. **`disagg.rs` — Disaggregated Cloud Manifest (`CloudManifest`, `CloudSnapshotPublisher`, `CloudSnapshotReader`)**:
   - `CloudManifest` (JSON stored at `<prefix>/manifest.json` in S3):
     - `generation: usize`
     - `base_key: String`
     - `run_keys: Vec<String>` (ordered oldest -> newest `L1` / `L0` keys in S3)
     - `mow_bmap_key: Option<String>` (CRC32 `mow-{gen}.bmap` key in S3)
     - `expected_live_docs: usize`
   - `CloudSnapshotPublisher`: takes a settled local `base` + `SnapshotStore` (MOW!) directory, uploads new run `.amax` + `.meta` + `mow-{gen}.bmap` to S3, and atomically overwrites `<prefix>/manifest.json`!
   - `CloudSnapshotReader`: stateless reader node holding its OWN `Arc<BlockCache>` (Tier-1 RAM) + its OWN `Arc<NvmeColumnCache>` (Tier-2 Local NVMe) over the shared S3 bucket; `refresh()` fetches `manifest.json`, opens any newly appeared `Table`s via `Table::open_blob` (1 GET `.meta` each!) + loads `mow-{gen}.bmap` from S3, constructs a fresh MOW `ComponentSnapshot`, and publishes it into its local `LiveComponentStack` for **DataFusion 56.0 `LiveSchemalessTableProvider`**!
   - Note: expose a tiny helper in `lsm-engine::schemaless` (e.g. `load_mow_bitmaps_from_bytes(bytes: &[u8], tables: &[Arc<Table>]) -> Result<Vec<Arc<TableBitmap>>>` and `TableBitmap` checkpoint serializer) so `CloudSnapshotReader` reconstructs the exact MOW `ComponentSnapshot` directly from S3 bytes with zero disk hackery!

---

## 4. Verification & Test Suite

1. **Offline Unit Tests (`cargo test --workspace` — must pass 100% without network!)**:
   - `lsm-engine`:
     - `blob_table_open_with_and_without_meta_bundle_matches_local_table`: verifies `Table::open_blob` (with `.meta` AND without `.meta`) matches local `Table::open` on all queries & full assembly, and asserts `use_meta_bundle = true` issues **1** `get` call (`0` `get_range` calls) during open!
     - `nvme_selective_cache_protects_hot_columns_from_full_scan_thrashing`: proves `NvmeCachePolicy::Selective` keeps hot columns resident on NVMe across a large adversarial full-scan burst while `All` evicts them!
     - `cloud_gap_coalescing_reduces_blob_get_range_calls`: verifies `Disabled > Megapage > CloudGap` strictly reduces `get_range` calls while returning byte-identical columns.
   - `lsm-cloud`:
     - `disaggregated_writer_and_stateless_reader_match_over_local_blob_store`: end-to-end publisher + stateless reader + MOW `.bmap` + DataFusion SQL (`SQ1 / SQ3 / SQ6 / SQ7`) parity over `LocalFsBlobStore` + `NvmeColumnCache`!
2. **Live RustFS S3 Integration Test (`#[ignore]` in `crates/lsm-cloud/tests/s3_live.rs`)**:
   - Runs against `http://127.0.0.1:9000` bucket `asterix-lsm`, testing real multipart `put_file`, `get_range`, `.meta` single-GET open, `NvmeColumnCache`, and disaggregated manifest refresh over real AWS SigV4 HTTP!

---

## 5. Stage 7 Benchmark Suite (`target/release/lsm-schemaless-bench stage7`)

Add subcommand `stage7 <source_data> <rust_work>` (configurable via `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, defaulting to local RustFS `http://127.0.0.1:9000` / `asterix-lsm` / `rustfsadmin` / `rustfsadmin`) running ALL 4 experiments against **real RustFS S3** and exporting 4 CSVs + 1 raw report:

1. **Exp 1 — Cloud Ephemeral Cold-Start (`docs/stage7-cloud-cold-start.csv`)**:
   - Corpora: `Bluesky 1M` (`177 MB`, `63` leaves) & `BGL 4.75M` (`50 MB`, `317` leaves)
   - Profiles: `LocalS3 (0 ms)`, `S3Express (2 ms)`, `S3Standard (20 ms)`
   - Modes: `FullDownload`, `SerialPageZeroWalk`, `LazyMetaSingleGet`
   - Columns: `corpus,profile,mode,open_ms,first_sq7_ms,total_ready_and_sq7_ms,s3_get_calls,s3_get_mb,s3_cost_per_1m_usd`
2. **Exp 2 — Megapage & CloudGap Range-GET Coalescing on Real S3 (`docs/stage7-s3-megapage-coalescing.csv`)**:
   - Corpus: `Bluesky 1M` (`63` leaves), `S3Standard (20 ms)`, cold RAM + cold NVMe, `1T` & `8T` parallel leaf scan
   - Workloads: `1-col`, `5-col`, `10-col`, `15-col`, `FullAssembly`
   - Modes: `Disabled`, `Megapage (16K)`, `CloudGap (64K)`, `CloudGap (256K)`
   - Columns: `threads,workload,mode,elapsed_ms,s3_get_calls,s3_get_mb,extra_bytes_pct,s3_cost_per_1m_usd`
3. **Exp 3 — 3-Tier / 4-Tier NVMe Selective Column-Page Cache (`docs/stage7-nvme-selective-cache.csv`)**:
   - Corpus: `Bluesky 1M` (`177 MB`), `S3Standard (20 ms)`, DataFusion 56.0 SQL (`8T`)
   - Phase 1: Warm hot analytical suite (`SQ1 + SQ3 + SQ6 + SQ8`)
   - Phase 2: Adversarial scan storm (full-document assembly / `SELECT _doc` scan of 16 leaves = `~45 MB` cold columns!)
   - Phase 3: Clear Tier-1 RAM `BlockCache` (testing Tier-2 NVMe directly!), re-run hot analytical suite (`SQ1 + SQ3 + SQ6 + SQ8`)
   - Budgets: `0 MB (S3-Direct)`, `16 MB (9%)`, `48 MB (27%)`, `96 MB (54%)`, `256 MB (Full)` × Policies: `All (Naive LRU)` vs `Selective (Scan-Resistant)`
   - Columns: `nvme_budget_mb,policy,post_storm_sql_ms,s3_get_calls,s3_get_mb,nvme_hits,nvme_misses,nvme_hit_rate_pct,nvme_evictions,nvme_bypassed_mb,s3_cost_per_1m_usd`
4. **Exp 4 — Disaggregated Multi-Node Compute Scaling Over Shared S3 Bucket (`docs/stage7-disaggregated-multinode.csv`)**:
   - Corpus: `Bluesky 1M` base + `16` live durable MOW commits (`16,000` mutations: `500` upd / `375` ins / `125` del per commit -> `2` flushes + MOW `.bmap` + `manifest.json` published to RustFS S3!)
   - Stateless DataFusion 56.0 Reader Nodes: `1`, `2`, `4` independent nodes (each with its own `64 MiB` RAM `BlockCache` + its own `48 MB` Local NVMe cache dir, reading the shared RustFS S3 bucket at `S3Standard (20 ms)`!), rotating `{SQ1, SQ3, SQ6, SQ7, SQ8, RQ1}` (`5.0 s` warm window after 1 cold-start warm-up pass!)
   - Verify 100% exact parity on EVERY reader node against the Writer's independent ledger!
   - Columns: `reader_nodes,phase,aggregate_qps,p50_ms,p95_ms,s3_get_calls,s3_get_mb,nvme_hit_rate_pct,verified_reads,exact_parity`
5. **Raw Report (`docs/stage7-cloud-s3-raw-report.md`)**: complete verified tables, RustFS S3 endpoint verification summary, and reproduction commands.
