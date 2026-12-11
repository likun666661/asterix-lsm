# SPEC-STAGE13-SCHEMALESS-COMPACTION-FILTER-LOOP: Closing the Loop — `Dostoevsky Lazy-Leveling`, `Binomial`, `Monkey .flt` & Cloud Multi-Tenant `ElasticBF .flt` Inside `ASTRSC05`

## 1. Objective

Close the loop between Stage 12's LSM-Tree Survey Arena and our flagship Schemaless Columnar HTAP engine (**`ASTRSC05` + `.inv` + `.flt` + MOW `MutableBitmap` + Cloud S3 `BlobStore` + Apache DataFusion 56.0 SQL**):

1. **Multi-Policy Background Compaction inside `schemaless::SnapshotStore`**:
   Upgrade `SnapshotStore` from its flat 2-tier L0→L1 leveling merge to support three first-class `SchemalessCompactionPolicy` strategies — all 100% compatible with lock-free MOW `MutableBitmap` + `SideLog` concurrency, zero-reparse `compact_with_options`, `.inv`/`.flt` sidecars, and crash/reopen recovery:
   - `Leveling { l0_trigger: usize }` (default — existing Stage 6.16/10 behavior, 100% backward compatible)
   - `LazyLeveling { runs_per_level: usize, max_levels: u8 }` (**Dostoevsky** for `ASTRSC05`: upper levels `L0..L_{max-1}` accumulate up to `runs_per_level` runs and tier-merge into `L+1` WITHOUT rewriting `L+1` or `base`; deepest mutable level `L_{max}` stays a single leveled run!)
   - `Binomial { max_components: usize }` (**Mathieu et al.** bounded-component merge policy for append-mostly logs / bounded read fan-out: strictly caps mutable disk runs `<= max_components` while minimizing compaction write amplification!)

2. **Multi-Component `Monkey` `.flt` Bit-Budgeting (`BlockedBloom` + `SNARF`)**:
   Apply Stage 12's exact `crate::monkey_bits_per_level()` Lagrange solver to multi-component `ASTRSC05` `.flt` sidecars (`base` + `L_k` .. `L0`), allocating exponentially more bits/key to small upper runs and fewer bits/key to the large `base` component at the **exact same global `.flt` memory byte budget** — slashing both local false-positive leaves and **Cloud `S3-Standard (20 ms)` Range-GETs**!

3. **Cloud Multi-Tenant / Multi-Partition `ElasticBF` `.flt` Controller**:
   Implement a heat-adaptive 8-slice **`ElasticLeafFilterController`** for `ASTRSC05` `.flt` point filters (`BlockedBloom` sliced into `S` independent cache-line slices per leaf, with atomic per-partition/per-leaf probe heat counters and strict global RAM byte capping). Under tight RAM (`2–6 bpk`) and Zipfian tenant/recency skew across 16 real log partitions (`http_logs 2.71M` & `BGL 4.75M`) on Cloud `S3-Standard (20 ms)`, hot partitions receive `8–14 bpk` while cold partitions drop to `0` slices (`0 B` RAM), slashing S3 Range-GETs and API costs by `3×–5×`!

---

## 2. Non-Negotiable Constraints

- **Zero new external dependencies**: Do NOT modify `crates/lsm-engine/Cargo.toml` dependencies or workspace `Cargo.lock`.
- **100% backward compatibility**:
  - `ASTRSC01–05` `.amax` and `ASTRSI01` `.inv` wire formats remain untouched.
  - `ASTRFL01` `.flt` remains 100% backward readable (`LeafFilterSpec::valid()` may allow `0.0..=32.0` bpk where `0.0` encodes empty `len == 0` / bypassed leaf filter cleanly without breaking existing `ASTRFL01` decoders).
  - Default `SnapshotStore` behavior remains `SchemalessCompactionPolicy::Leveling` and default `.flt` behavior remains `Uniform`, so all existing `151` workspace tests stay green with `0` failures and `0` Clippy warnings.
- **100% exact verification**: Every benchmark case MUST verify `exact_parity = true` (and `reopen_parity = true` for `SnapshotStore` compaction runs) against an independent ground-truth oracle, and `confiscated_after_bytes == 0`.
- **No private/work identifiers or absolute home paths** in code, scripts, CSVs, or docs.

---

## 3. Core Engine Changes (`crates/lsm-engine` & `crates/lsm-table`)

### 3.1 `SchemalessCompactionPolicy` in `crates/lsm-engine/src/schemaless/snapshot.rs` & `mod.rs`

1. Define and export:
   ```rust
   #[derive(Clone, Copy, Debug, PartialEq, Eq)]
   pub enum SchemalessCompactionPolicy {
       /// Existing Stage 6.16/10 behavior: merge L0 + L1 into 1 L1 run whenever L0 >= l0_trigger.
       Leveling { l0_trigger: usize },
       /// Dostoevsky Lazy-Leveling: upper levels 0..max_levels-1 accumulate up to
       /// `runs_per_level` runs and tier-merge into `level + 1` without rewriting `level + 1`;
       /// the deepest mutable level `max_levels` maintains a single leveled run (1 run).
       LazyLeveling { runs_per_level: usize, max_levels: u8 },
       /// Mathieu et al. Binomial merge stack: keeps mutable disk runs <= `max_components`
       /// using rank-ordered minimal-cost merges.
       Binomial { max_components: usize },
   }
   ```
2. Extend `SnapshotStoreStats` with exact compaction I/O telemetry:
   - `pub flushed_bytes: u64` (bytes written by `flush` across `.amax + .inv + .flt`)
   - `pub compacted_bytes: u64` (bytes written by background/foreground `compact` across `.amax + .inv + .flt`)
   - `pub logical_commit_bytes: u64` (logical key + JSON bytes committed)
   - `pub fn write_amplification(&self) -> f64` (`(flushed_bytes + compacted_bytes) / logical_commit_bytes`)
3. Extend `SnapshotStore`:
   - Add `open_with_policy(...)` (or builder/config setter keeping existing `open` / `open_mow` signatures 100% intact!).
   - Track per-`Run` `level: u8` and `rank: u32` (persisted cleanly in run filename or checkpoint/manifest metadata so `reopen` recovers the exact multi-level run order newest-to-oldest!).
   - **CRITICAL MOW INVARIANT across multi-level compaction**:
     - Remember `state.runs` is ordered oldest-to-newest (or grouped by level deepest-to-shallowest so `ComponentSnapshot.tables` ALWAYS lists `[newest .. oldest, base]`!).
     - When compacting a contiguous slice of `runs[start..end]` (e.g., all runs at level `L` for `LazyLeveling` tiering, or `L` + `L+1` for deepest leveling, or a binomial suffix of newest runs!):
       - Keep the exact MOW `SideLog` (`compacting`) invalidation protocol: any concurrent write arriving during compaction invalidates matching keys in the replacement table, AND `invalidate_replacement` also checks any runs *newer* than the compacted slice so older-level compaction outputs NEVER resurrect keys overwritten by newer L0/L1 runs!
       - Verify this invariant explicitly with a multi-threaded stress test (concurrent writers + multi-level `LazyLeveling` & `Binomial` background compaction + concurrent readers + close/reopen exact parity!).

### 3.2 `Monkey` & `ElasticBF` `.flt` Controllers in `crates/lsm-engine/src/schemaless/leaf_filters.rs` & `crates/lsm-table/src/schemaless_sql/scan.rs`

1. **Relax `LeafFilterSpec::valid()`** to permit `0.0..=32.0` bpk (`0.0` means intentionally omitted / `None` leaf filter — `0` bytes in `.flt` and RAM, always returns `true`!).
2. **Multi-Component `Monkey` `.flt` Allocator**:
   - Add `pub fn monkey_flt_bits_for_stack(avg_bpk: f64, table_entries: &[usize], table_levels: &[u8]) -> Vec<f64>` reusing `crate::monkey_bits_per_level()`!
   - Add `TableFilterBundle::rebalance_bits(&self, ...)` or a clean builder helper `build_filter_bundle_for_table(table: &Table, specs: &[LeafFilterSpec]) -> Result<TableFilterBundle>` + `Table::with_filter_bundle(bundle: Option<TableFilterBundle>) -> Arc<Table>` (or `Table::replace_filter_bundle` / `Table::open_with_filters`) so Exp 2 can evaluate `Uniform` vs `Monkey` on the **EXACT SAME immutable `ASTRSC05` `.amax` tables** (and exact same byte-matched `.flt` memory budget!) without even rewriting `.amax`!
   - Support **both** `BlockedBloom` AND `Snarf` in `Monkey` bit budgeting (noting `Snarf` minimum functional bits e.g. `>= 4.0` or `0.0` bypass when Monkey drops a level below threshold!).
3. **Heat-Adaptive 8-Slice `ElasticLeafFilterController` (`leaf_filters.rs`)**:
   - Implement `SlicedLeafBloom` (reusing the exact 8-slice cache-line BlockedBloom technique from Stage 12 `crates/lsm-engine/src/bloom.rs`, zero new deps!) stored per-leaf for `BlockedBloom` columns in an `ElasticFilterBundle`:
     - Each leaf builds `num_slices` (e.g., `8`) independent cache-line Bloom slices up to `max_bits_per_key` (e.g., `16.0 bpk`).
     - Each table/partition (or leaf) maintains an atomic `active_slices: AtomicU8` and `probe_count: AtomicU64` updated lock-free on every `may_contain_str` / `may_contain_int64` call!
     - `ElasticLeafFilterController::rebalance(tables: &[Arc<Table>], budget_bytes: usize)`: greedily allocates slices to the highest marginal I/O-saving `(heat * delta_fpr / slice_bytes)` leaves/partitions until `total_active_bytes <= budget_bytes` (strictly capped to the byte!).
     - Expose `active_filter_memory_bytes(&self) -> usize`, `slice_stats(&self)` (`(table_idx, active_slices, probe_count, active_bytes)`), and `filter_probe_stats(&self)` (`probes`, `pruned_leaves`, `passed_leaves`).
   - Wire `Table::may_contain_str_leaf` / `Table::may_contain_int64_range_leaf` transparently through `Table` so **DataFusion 56.0 `SchemalessScanExec`** (`crates/lsm-table/src/schemaless_sql/scan.rs`) AND `ComponentStack` native queries automatically use `Uniform`, `Monkey`, AND `ElasticBF` `.flt` filters with zero SQL syntax changes!

---

## 4. Stage 13 Benchmark Subcommand (`crates/lsm-schemaless-bench/src/stage13/`)

Add `stage13` subcommand to `crates/lsm-schemaless-bench` (reusing our existing real cached datasets in `bench-data/jsonbench-run` and `bench-data/logbench` — NEVER download or modify those datasets!):

```bash
target/release/lsm-schemaless-bench stage13 bench-data/jsonbench-run bench-data/stage6-work
```
(Also support `--quick` or unit tests for fast verification.)

### 4.1 Exp 1 — Live MOW Schemaless HTAP Compaction Showdown (`docs/stage13-schemaless-compaction.csv`)

- **Corpora & Commit Streams** (using real docs from `Bluesky 1M` & `http_logs 2.71M`):
  1. `bluesky_zipf_htap`: Base = `200,000` real Bluesky docs (`ASTRSC05-15K` + `.inv` + `.flt`), followed by **`48` durable 1,000-doc commits** (`60%` Zipfian hot updates on existing keys, `30%` new inserts, `10%` deletes) with **`4` concurrent DataFusion 56.0 SQL readers** running mixed `{SQ1, SQ3, FT, Point}` queries concurrently alongside background compaction!
  2. `bluesky_uniform_htap`: Same `200k` base + **`48` durable 1,000-doc commits** (`50%` uniform updates, `37.5%` inserts, `12.5%` deletes) + `4` concurrent DataFusion 56.0 SQL readers!
  3. `httplogs_append_htap`: Base = `400,000` real `http_logs` docs, followed by **`48` durable 2,000-doc append-mostly commits** (`90%` inserts, `8%` updates, `2%` deletes) + `4` concurrent DataFusion 56.0 SQL readers!
- **3 Compaction Policies**:
  1. `leveling` (`SchemalessCompactionPolicy::Leveling { l0_trigger: 4 }`)
  2. `dostoevsky_lazy` (`SchemalessCompactionPolicy::LazyLeveling { runs_per_level: 3, max_levels: 3 }`)
  3. `binomial_k6` (`SchemalessCompactionPolicy::Binomial { max_components: 6 }`)
- **Columns in `docs/stage13-schemaless-compaction.csv`**:
  `workload,policy,commits,mutations,logical_commit_bytes,flushed_bytes,compacted_bytes,write_amp,compactions,peak_disk_runs,final_disk_runs,write_ops_per_sec,commit_p50_ms,commit_p95_ms,sql_read_qps,sql_read_p50_ms,sql_read_p95_ms,confiscated_after_bytes,reopen_parity,exact_parity`

### 4.2 Exp 2 — Multi-Component `ASTRSC05` `Monkey .flt` on Local & Cloud `S3-Standard (20 ms)` (`docs/stage13-monkey-flt-cloud.csv`, `docs/stage13-monkey-flt-levels.csv`)

- Build a realistic 4-tier uncompacted HTAP stack per corpus (`base` ~70% rows + `L2` ~20% + `L1` ~7% + `L0` 3 runs ~3%):
  1. **Bluesky** (`400,000` real docs, `.flt` on `$.did` `BlockedBloom` + `$.commit.time_us` `SNARF`)
  2. **BGL** (`1,000,000` real docs, `.flt` on `$.node` `BlockedBloom`)
- Evaluate **DataFusion 56.0 SQL** point & orthogonal-range queries (`200` zero-result point lookups + `50` hit lookups on `$.did` / `$.node`; plus `100` narrow `500 µs` orthogonal range queries on Bluesky `$.time_us`) over **BOTH Local FS AND Simulated Cloud `S3-Standard (20 ms TTFB)` `MeteredBlobStore`** (cold cache before each pass!).
- Sweep global `.flt` budget: **`2, 4, 6, 8, 12` bpk** (exact matched bytes between `Uniform` and `Monkey`!).
- Record: `corpus,query_kind,backend,budget_bpk,policy,flt_memory_bytes,effective_bpk,queries,total_leaves,pruned_leaves,fp_leaves,s3_gets_per_query,s3_cost_per_1m_usd,p50_ms,p95_ms,exact_parity`.
- Also write `docs/stage13-monkey-flt-levels.csv`: per-tier `(corpus, budget_bpk, tier, runs, rows, uniform_bpk, monkey_bpk)`.

### 4.3 Exp 3 — Cloud Multi-Tenant / 16-Partition Historical Log `ElasticBF .flt` Showdown (`docs/stage13-cloud-elastic-multitenant.csv`, `docs/stage13-cloud-elastic-slices.csv`)

- Partition **`http_logs` (`1,600,000` real docs)** and **`BGL` (`1,600,000` real docs)** into **`16` independent `ASTRSC05-15K` partitions** (`100k` real docs/partition — representing 16 tenants or 16 historical days on Cloud `S3-Standard 20 ms`!).
- Query stream: **`400` Zipfian (`s = 1.25`) skewed point queries** (`$.clientip` on `http_logs`, `$.node` on `BGL` — `80%` missing / `20%` hit, concentrated on hot partitions/tenants!) via **DataFusion 56.0 SQL** over **`S3-Standard (20 ms)` `MeteredBlobStore`** (with warmup pass of `400` skewed queries before `rebalance()` for `ElasticBF`).
- Sweep strict global `.flt` RAM budget: **`2, 4, 6, 10` bpk** (exact byte-matched RAM across **`Uniform`**, **`Monkey`**, and **`ElasticBF`**!).
- Record in `docs/stage13-cloud-elastic-multitenant.csv`:
  `corpus,budget_bpk,policy,flt_memory_bytes,effective_bpk,queries,s3_gets_per_query,s3_bytes_per_query,s3_cost_per_1m_usd,fp_leaves_per_query,p50_ms,p95_ms,exact_parity`.
- Record in `docs/stage13-cloud-elastic-slices.csv`:
  `corpus,budget_bpk,heat_bucket,partitions,avg_probes,avg_active_slices,avg_effective_bpk`.

---

## 5. Plotting Script (`scripts/plot_stage13_closure_figures.py`)

Generate two crisp, overlap-free, publication-grade 300-DPI figures:
1. `docs/figures/fig64_stage13_schemaless_compaction_and_monkey_flt.png` (2×2):
   - A: Live MOW HTAP Compaction Write Amplification (`Leveling` vs `Dostoevsky Lazy-Leveling` vs `Binomial K=6`) across `Bluesky Zipf`, `Bluesky Uniform`, `http_logs Append`
   - B: Live MOW HTAP Write Throughput (`ops/s`) & DataFusion 56.0 SQL Read QPS
   - C: Multi-Component `ASTRSC05` Cloud `S3-Standard (20 ms)` GETs/query (`Uniform .flt` vs `Monkey .flt` across `2–12 bpk` on Bluesky & BGL)
   - D: `Monkey .flt` Per-Tier Optimal Bit Allocation (`L0 / L1 / L2 / Base`) at `2, 4, 6, 12 bpk`
2. `docs/figures/fig65_stage13_cloud_multitenant_elastic_flt.png` (2×2):
   - A: 16-Partition Cloud `S3-Standard` GETs/query (`Uniform` vs `Monkey` vs `ElasticBF` across `2–10 bpk` on `http_logs` & `BGL`)
   - B: Cloud `S3-Standard (20 ms)` P50 Latency & S3 GET API Cost (`$ / 1M`) at `2 bpk` & `4 bpk`
   - C: `ElasticBF` Partition Heat-Bucket Active Slices (`Hot` / `Warm` / `Cold` at `2, 4, 10 bpk`)
   - D: End-to-End Unified Stack Reduction Summary (`WA`, `Cloud S3 GETs`, `S3 Cost`, `Latency`)

---

## 6. Verification Checklist

1. `cargo test --offline --locked --workspace` — ALL existing tests + new Stage 13 unit & integration tests (multi-level MOW `LazyLeveling` & `Binomial` concurrency + reopen parity, `Monkey .flt` exact parity & budget equality, `ElasticBF .flt` strict RAM cap & DataFusion SQL pushdown parity) pass with `0` failures.
2. `cargo clippy --offline --locked --workspace --all-targets -- -D warnings` — `0` warnings.
3. `git diff --exit-code -- Cargo.lock crates/lsm-engine/Cargo.toml` — zero new deps.
4. Run full `stage13` benchmark on cached real corpora (`bench-data/jsonbench-run` & `bench-data/logbench`) and generate `fig64` & `fig65`.
