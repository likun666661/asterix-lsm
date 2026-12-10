# SPEC-STAGE12-LSM-ARENA: LSM-Tree Compaction RUM Pareto Arena & Bloom Memory Wars

## 1. Objective

Implement and benchmark two foundational axes from Chen Luo & Michael J. Carey's VLDBJ 2020 survey (*"LSM-based Storage Techniques: A Survey"*, `docs/papers/2020-luo-lsm-storage-techniques-survey.pdf`) **directly inside our real on-disk `crates/lsm-engine`** (real SSTables, real WAL/MANIFEST, real BlockCache, real disk block reads — zero mock simulators, zero new dependencies in `crates/lsm-engine/Cargo.toml` or `Cargo.lock`):

1. **Axis A — Compaction RUM Pareto Arena (§3.2.1, §3.5, §3.6.2)**:
   Directly address Chen Luo's §3.2.4 critique (*that papers compare against untuned Leveling `T=10` and neglect Space Amplification & Range Queries*) by implementing and benchmarking **6 real compaction policies** on the exact same `lsm-engine` storage kernel:
   - `Leveling` (Partitioned Leveling with `RoundRobin` and `MinOverlap` / `ChooseBest`)
   - `Tiering` (Run-based Tiering)
   - `LazyLeveling` (**Dostoevsky**, SIGMOD 2018: Tiering on upper levels, Leveling on the deepest populated level)
   - `FluidLsm(K, Z)` (**Dostoevsky** generalized `(K, Z)` continuum)
   - `PebblesGuards` (**PebblesDB**, SOSP 2017: Partitioned Tiering with probabilistic guards)
   - `Binomial` (**Mathieu et al.**: Bounded-component optimal merge policy for `<= K` runs)

2. **Axis B — Bloom Filter Memory Allocation Wars (§3.6.1, §3.6.3)**:
   Implement and benchmark **3 real Bloom filter allocation strategies** under identical strict global RAM budgets (`2, 4, 6, 8, 10` bits/key):
   - `Uniform` (traditional RocksDB/LevelDB equal bits/key across all levels)
   - `Monkey` (**Monkey**, SIGMOD 2017: exact Lagrange-multiplier optimal per-level exponential bit allocation, including `0 bpk` bottom-level bypass at tight budgets)
   - `ElasticBf` (**ElasticBF**, FAST 2019: multi-slice cache-line Bloom filters with live heat-adaptive slice activation/eviction under a strict global memory cap)

3. **Axis C — Combined Synergy**:
   Benchmark `Dostoevsky Lazy-Leveling + Monkey` against `RocksDB-style Leveling (T=10) + Uniform` on mixed HTAP/KV workloads.

---

## 2. Non-Negotiable Constraints

- **Zero new external dependencies**: Do NOT modify `crates/lsm-engine/Cargo.toml` dependencies or workspace `Cargo.lock`.
- **100% backward compatibility**: Default `EngineConfig` MUST keep `CompactionPolicy::Leveling` and `BloomPolicy::Uniform`. All existing workspace tests (currently `143 passed`) MUST continue to pass with `0` failures and `0` Clippy warnings (`cargo clippy --offline --locked --workspace --all-targets -- -D warnings`).
- **100% exact correctness**: Every compaction policy and every Bloom policy MUST be verified against an exact in-memory `BTreeMap<Vec<u8>, Vec<u8>>` oracle across point hits, point misses, short range scans, long range scans, and DB reopen (crash/restart recovery via MANIFEST).
- **No private/work identifiers or absolute home paths** anywhere in source, docs, CSVs, or scripts.

---

## 3. Core `crates/lsm-engine` Design

### 3.1 Configuration (`crates/lsm-engine/src/config.rs` & `lib.rs`)

Add and re-export from `crates/lsm-engine/src/lib.rs`:

```rust
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum CompactionPolicy {
    /// Existing partitioned leveling (uses `CompactionConfig::selection`).
    #[default]
    Leveling,
    /// Run-based tiering: each level >= 1 accumulates up to `runs_per_level` sorted runs
    /// before merging all runs in that level into 1 new run in `level + 1` without rewriting `level + 1`.
    /// When `runs_per_level == 0`, defaults to `level_size_multiplier as usize`.
    Tiering { runs_per_level: usize },
    /// Dostoevsky Lazy-Leveling (SIGMOD 2018): tiering (`runs_per_level`) on upper levels,
    /// leveling (`1` disjoint sorted run) on the deepest populated level.
    LazyLeveling { runs_per_level: usize },
    /// Dostoevsky FluidLSM (K, Z): at most `k_runs` on upper levels and `z_last_runs` on the deepest level.
    FluidLsm { k_runs: usize, z_last_runs: usize },
    /// PebblesDB (SOSP 2017): partitioned tiering with vertical guard groups.
    PebblesGuards {
        max_tables_per_guard: usize,
        guard_prob: f64,
    },
    /// Mathieu et al. Binomial merge policy keeping at most `max_components` total sorted disk runs.
    Binomial { max_components: usize },
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum BloomPolicy {
    /// Traditional uniform bits per key across all levels (uses `EngineConfig::bloom_bits_per_key`).
    #[default]
    Uniform,
    /// Monkey (SIGMOD 2017): optimal Lagrange per-level allocation for a global average `avg_bits_per_key`.
    Monkey { avg_bits_per_key: f64 },
    /// ElasticBF (FAST 2019): `num_slices` independent cache-line Bloom slices per SSTable
    /// (total built capacity `max_bits_per_key`), dynamically activating slices by SSTable heat
    /// within a strict global RAM budget of `avg_bits_per_key` across all live entries.
    ElasticBf {
        avg_bits_per_key: f64,
        num_slices: u8,
        max_bits_per_key: f64,
    },
}
```

Add `pub policy: CompactionPolicy` to `CompactionConfig` (default `CompactionPolicy::Leveling`) and `pub bloom_policy: BloomPolicy` to `EngineConfig` (default `BloomPolicy::Uniform`). Update `EngineConfig::validate()` cleanly (allow `bloom_bits_per_key == 0` when explicitly testing 0-bit / Monkey bottom-level bypass, or keep `0..=40`).

### 3.2 Run-Aware Multi-Policy Compaction (`crates/lsm-engine/src/compaction.rs`, `db.rs`, `sstable/mod.rs`, `manifest.rs`)

1. **Run Identity (`run_id: u64`)**:
   - Every flush or compaction produces one logical sorted run whose SSTables are mutually disjoint and sorted by `min_key`, sharing a monotonic `run_id: u64` (e.g., the smallest `table.meta.id` or an atomic counter persisted in `TableMeta` / SSTable meta block & MANIFEST).
   - Keep MANIFEST decoding backward-compatible with existing tests (or update `TableMeta` cleanly so all existing `manifest.rs` tests pass!).
   - **CRITICAL INVARIANT**: In Tiering / LazyLeveling / FluidLSM / Binomial, triggering counts **logical runs**, NOT individual SSTables! A single 8 MB run split into 16×512 KB SSTables is **1 run**, not 16 runs!

2. **Per-Level Read Routing (`Version::point_tables` & `Version::range_tables`)**:
   - **DisjointSorted (Leveling, or single-run bottom level of LazyLeveling)**: Existing `partition_point` binary search — zero overhead!
   - **OverlappingRuns (Tiering, LazyLeveling upper levels, FluidLSM, Binomial)**: Group tables in a level by `run_id` sorted **newest run first** (descending `run_id`). Within each run, tables are disjoint & sorted by `min_key`, so `point_tables(key)` does **one `partition_point` per run** (newest to oldest!), and `range_tables(start, end)` binary-searches each run!
   - **GuardedPartitions (PebblesGuards)**: Each level `>= 1` maintains deterministic sorted guard boundary keys (`guards: Vec<Vec<u8>>`, generated deterministically from inserted keys using `xxh3_64(key)` against level-scaled probability `p_level = (guard_prob * T^(level-1)).min(0.5)`, lazily installed when compacting into that level!). Within a level, SSTables are grouped by guard index (sorted newest-first by `meta.id`). `point_tables(key)` binary-searches the guard array to find the single guard covering `key`, then yields ONLY tables in that guard whose `[min_key, max_key]` covers `key` (newest first). `range_tables(start, end)` yields overlapping tables from overlapping guards.

3. **Exact Compaction Rules in `compaction::pick()` & `db::compact()`**:
   - **`Leveling`**: Existing behavior unchanged.
   - **`Tiering { runs_per_level }`**:
     - `T = if runs_per_level == 0 { level_size_multiplier as usize } else { runs_per_level }.max(2)`.
     - L0 merges into L1 when `l0.len() >= l0_compaction_trigger` (creating 1 new run in L1; `plan.target = vec![]`).
     - Any level `i` in `1..levels-1` triggers when `num_runs(i) >= T`: merges ALL runs at level `i` (`plan.source = all tables at level i`, `plan.target = vec![]`) into **1 new sorted run** appended to `level i + 1`.
     - Deepest level `levels - 1`: if `num_runs(levels - 1) > T`, optionally compacts in-place into 1 run so space stays bounded at `O(T)`.
   - **`LazyLeveling { runs_per_level }`** & **`FluidLsm { k_runs, z_last_runs }`**:
     - `LazyLeveling { runs_per_level }` is equivalent to `FluidLsm { k_runs: T - 1 (or runs_per_level), z_last_runs: 1 }` (specifically: let `k_runs = if runs_per_level == 0 { (T - 1).max(1) } else { runs_per_level }`, `z_last_runs = 1`).
     - Define `deepest = highest level >= 1 with bytes > 0` (or `1` if all `1..` are empty).
     - Upper levels `1..deepest`: hold up to `k_runs` runs. When `num_runs(i) > k_runs` (or `L0` triggers), compact ALL runs of level `i` into `dest = i + 1`:
       - If `dest < deepest`: **tiering** (`plan.target = vec![]`, append 1 new run to `dest`).
       - If `dest == deepest` and `z_last_runs == 1`: **leveling** into the deepest level! Merge `plan.source` with overlapping SSTables in `dest` (`plan.target = overlapping tables in dest`), keeping `dest` as **1 disjoint sorted run**!
       - If `dest == deepest` and `z_last_runs > 1`: append 1 new run to `dest`; when `num_runs(deepest) > z_last_runs`, merge all runs in `deepest` into 1 run at `deepest` (or if `bytes[deepest] > level_limit(deepest)` and `deepest + 1 < levels`, promote `deepest` down to `deepest + 1` as the new deepest level!).
       - When `z_last_runs == 1` and `bytes[deepest] > level_limit(deepest)` and `deepest + 1 < levels`: push overflowing SSTables (or full run) from `deepest` to `deepest + 1`, so `deepest + 1` becomes the new single-run leveled base and the old `deepest` becomes an upper tiering level!
   - **`PebblesGuards { max_tables_per_guard, guard_prob }`**:
     - L0 triggers when `l0.len() >= l0_compaction_trigger`: merges L0 tables (`plan.target = vec![]`) into L1, splitting output SSTables whenever a key crosses the next guard boundary in `guards[1]` (or `target_sstable_size`).
     - For level `i` in `1..levels-1`: pick the guard bucket with the highest table count `>= max_tables_per_guard` (and not conflicting with active plans). Merge ONLY the tables inside that guard (`plan.source = guard_tables`, `plan.target = vec![]`), splitting output SSTables at `guards[i + 1]` boundaries (and `target_sstable_size`), and append them into `level i + 1` without rewriting `level i + 1`!
     - Ensure guards are deterministic and monotonically refined across levels (`guards[i]` is a subset of `guards[i+1]`), and ensure `guards` are persisted or deterministically reconstructed on `DB::open()` from SSTable `min_key`s so recovery is 100% exact.
   - **`Binomial { max_components }`**:
     - Maintain disk runs across levels (using L1 as the run stack, each run carrying an integer `rank: u32`, starting at `rank = 0` on flush from L0).
     - Whenever `L0` triggers, flush/merge L0 into a `rank = 0` run in L1.
     - Whenever total runs in L1 `> max_components`: apply the Mathieu et al. **Binomial merge rule** (select the smallest-rank adjacent suffix of newest runs whose merge maintains the binomial rank invariant, or merge the two smallest/newest runs with matching/minimal rank so total runs drops `<= max_components`, incrementing the merged run's rank!). Every merge writes 1 new sorted run (`plan.target = vec![]`).

4. **Tombstone Safety**:
   - Never drop tombstones unless compacting into the deepest level with NO deeper populated levels AND no older overlapping runs below/alongside it (existing engine already retains tombstones safely; retain tombstones whenever any older run could still contain the key).

### 3.3 Bloom Filter Engine: `Uniform`, `Monkey`, `ElasticBF` (`crates/lsm-engine/src/bloom.rs`, `sstable/mod.rs`, `db.rs`)

1. **Zero-Bit & Fractional-Bit Blocked Bloom (`bloom.rs`)**:
   - Extend `SALTS` from 16 to 24 entries so `Bloom` cleanly supports fractional `bits_per_key: f64` from `0.0` up to `32.0`.
   - When `bits_per_key <= 0.0` (or `lines == 0`): `Bloom::empty()` allocates `0` bytes (`memory_bytes() == 0`) and `contains()` always returns `true`.
   - For `bits_per_key > 0.0`: `lines = ((entries as f64 * bits_per_key) / 512.0).ceil().max(1.0) as usize`, `probes = (bits_per_key * std::f64::consts::LN_2).round().clamp(1.0, 24.0) as u8`.
   - Keep `Bloom::encode` / `Bloom::decode` backward compatible (e.g., `probes == 0` encodes empty 0-byte bloom cleanly!).

2. **Exact Monkey Optimizer (`pub fn monkey_bits_per_level`)**:
   - Expose a clean, unit-tested solver in `bloom.rs` (re-exported from `lsm-engine`):
     ```rust
     /// Solves Monkey's (Dayan et al., SIGMOD 2017) convex optimization:
     /// minimize   sum_i  level_runs[i] * fpr(b_i)
     /// subject to sum_i  level_weights[i] * b_i <= avg_bpk,  0 <= b_i <= max_bpk
     /// where fpr(b) = exp(-b * (ln 2)^2) for b > 0, and fpr(0) = 1.0.
     pub fn monkey_bits_per_level(
         avg_bpk: f64,
         level_weights: &[f64],
         level_runs: &[f64],
         max_bpk: f64,
     ) -> Vec<f64>
     ```
   - Use exact Lagrange-multiplier bisection (with KKT boundary clamping at `0.0` and `max_bpk`, plus discrete boundary check for the `b_i = 0` jump if any level hits tiny `b_i` where `fpr(b_i) ≈ 1`!).
   - Verify analytically in unit tests:
     - For Leveling (`T=4`, 4 levels, `avg_bpk = 4.0`): `b_0 > b_1 > b_2 > b_3`, weighted average `<= avg_bpk + 1e-6`, and Monkey's total expected zero-result FPR is strictly lower than Uniform!
     - At tight budget (`avg_bpk = 2.0`, `T=10`, 4 levels): deepest level cleanly gets `0.0 bpk` while upper levels get `10–20 bpk`!
   - Wire into `db.rs`:
     - When `BloomPolicy::Monkey { avg_bits_per_key }` is active, compute per-level `bits_per_key` from the current level size distribution (or theoretical `T^i` geometric weights when building early levels) and pass it into `Builder::new_with_bloom_bits(...)`.
     - Add `pub fn rebalance_blooms(&self) -> Result<()>` on `DB`: rebuilds/resizes in-memory (and optionally on-disk) Bloom filters across all live SSTables using the **exact actual key counts per level** (`level_keys[i] / total_keys`) and actual `level_runs[i]`, so Exp 2 compares `Uniform`, `Monkey`, and `ElasticBF` under the **exact same total Bloom RAM byte budget**!

3. **`SlicedBloom` & `ElasticBF` Controller (`bloom.rs`, `sstable/mod.rs`, `db.rs`)**:
   - Implement `SlicedBloom` in `bloom.rs`:
     - Builds `S = num_slices` (e.g., `8`) independent cache-line Bloom slices, each with `slice_bpk = max_bits_per_key / S` and distinct hash mixing `(hash ^ SLICE_SALTS[s])`.
     - Stores `active_slices: AtomicU8` (initially set so total RAM matches `avg_bits_per_key`, e.g., `floor(avg_bpk / slice_bpk)`) and `access_count: AtomicU64` (incremented on every `contains()` call!).
     - `contains(&self, key: &[u8]) -> bool`: loads `active = self.active_slices.load(Relaxed)`, checks ONLY `slices[0..active]`. If `active == 0`, returns `true`.
     - `active_memory_bytes(&self) -> usize`: exact sum of `slices[0..active]` byte sizes!
   - Implement `pub fn rebalance_elastic_blooms(&self)` on `DB`:
     - Computes exact global Bloom byte budget `budget_bytes = (total_live_entries as f64 * avg_bits_per_key / 8.0).round() as usize`.
     - Reads each live SSTable's `(entries, access_count, slice_bytes, slice_bpk)` (applying exponential decay or resetting window heat cleanly).
     - Resets desired slices to `0` for all tables, then greedily adds 1 slice at a time to the SSTable maximizing marginal I/O reduction per byte:
       $$\text{gain}(t, s \to s+1) = \frac{\text{heat}_t \cdot \left(e^{-s \cdot b_s (\ln 2)^2} - e^{-(s+1) \cdot b_s (\ln 2)^2}\right)}{\text{slice\_bytes}_t}$$
       until no remaining SSTable slice fits inside `budget_bytes`!
     - Updates each table's `active_slices` atomically!
   - Also expose `pub fn bloom_stats_by_level(&self) -> Vec<LevelBloomStat>` and `pub fn elastic_slice_histogram(&self) -> Vec<(u64, u8, u64)>` (`(table_id, active_slices, access_count)`) so Exp 2 can export real Monkey per-level bit allocations and real ElasticBF hot/warm/cold slice distributions for `fig63`!

### 3.4 Exact Telemetry (`crates/lsm-engine/src/metrics.rs`, `sstable/mod.rs`, `db.rs`)

Add to `MetricsSnapshot` (all zero-overhead atomics / snapshot reads):
- `pub sstable_bytes: u64` (total live SSTable bytes across all levels)
- `pub live_entries_in_sstables: u64` (total SSTable entry count across live tables)
- `pub bloom_memory_bytes: u64` (exact active Bloom RAM bytes across all live SSTables)
- `pub bloom_probes: u64`
- `pub bloom_negatives: u64`
- `pub bloom_false_positives: u64`
- `pub fn bloom_fpr(&self) -> f64` (`bloom_false_positives / (bloom_negatives + bloom_false_positives)`)

Ensure `Table::get` increments `bloom_probes`, `bloom_negatives` (when Bloom rejects), and `bloom_false_positives` (when Bloom accepts AND the key is NOT found in the SSTable's data block!). Ensure `block_reads` in `MetricsSnapshot` accurately reflects real data block reads from disk (`cache.read_stats().misses` / direct uncached reads). Expose `pub fn reset_read_metrics(&self)` (or compute deltas between before/after `MetricsSnapshot`s) so each query phase measures exact per-query `block_reads` and `bloom_false_positives`!

---

## 4. Stage 12 Benchmark Binary (`crates/lsm-bench/src/bin/stage12_arena/`)

Create a dedicated binary target `stage12_arena` inside `crates/lsm-bench` (`crates/lsm-bench/src/bin/stage12_arena/main.rs` + clean submodules; zero new crate dependencies!).

CLI:
```bash
cargo run --release --offline --locked -p lsm-bench --bin stage12_arena -- --out-dir docs
```
(Also support `--quick` for fast CI/sanity testing, default = full benchmark!)

### 4.1 Exp 1 — Compaction RUM Pareto Arena (`docs/stage12-compaction-rum.csv`)

- **Engine geometry (identical across all policies)**:
  - `memtable_bytes = 512 KiB`, `max_imm_memtables = 2`, `l0_compaction_trigger = 4`, `l0_slowdown_trigger = 12`, `l0_stop_writes_trigger = 20`, `l1_base_size = 2 MiB`, `target_sstable_size = 512 KiB`, `data_block_bytes = 4 KiB`, `levels = 6`, `bloom_bits_per_key = 10`, `block_cache_bytes = 256 KiB` (intentionally small so real disk/file block reads are directly visible!), `sync_wal = false`, `max_compaction_threads = 1` (deterministic single-thread compaction accounting).
- **Scale**:
  - `100,000` writes with `16 B` keys + `256 B` values (~`27.2 MB` logical writes -> cleanly builds 3–4 real disk levels!).
- **3 Workloads**:
  1. `uniform_update`: 50,000 unique keys, 100,000 uniform random puts (~2× logical overwrites, ~`13.6 MB` live data)
  2. `zipf_skew`: 50,000 key space, 100,000 Zipfian (`s = 1.1`) puts (heavy hot-key overwrites!)
  3. `append_mostly`: 100,000 monotonically increasing keys (0 overwrites, ~`27.2 MB` live data)
- **11 Policy Configurations** (explicitly including tuned `T=4` vs untuned `T=10` Leveling per Chen Luo §3.2.4!):
  1. `leveling_rr_t10` (`Leveling`, `RoundRobin`, `T=10`)
  2. `leveling_minoverlap_t10` (`Leveling`, `MinOverlap`, `T=10`)
  3. `leveling_minoverlap_t4` (`Leveling`, `MinOverlap`, `T=4` — tuned leveling!)
  4. `tiering_t4` (`Tiering { runs_per_level: 4 }`, `T=4`)
  5. `tiering_t10` (`Tiering { runs_per_level: 10 }`, `T=10`)
  6. `dostoevsky_lazy_t4` (`LazyLeveling { runs_per_level: 3 }`, `T=4`)
  7. `dostoevsky_lazy_t10` (`LazyLeveling { runs_per_level: 9 }`, `T=10`)
  8. `dostoevsky_fluid_k2_z1_t4` (`FluidLsm { k_runs: 2, z_last_runs: 1 }`, `T=4`)
  9. `dostoevsky_fluid_k4_z2_t4` (`FluidLsm { k_runs: 4, z_last_runs: 2 }`, `T=4`)
  10. `pebbles_guards_t4` (`PebblesGuards { max_tables_per_guard: 4, guard_prob: 0.0005 }`, `T=4`)
  11. `binomial_k8` (`Binomial { max_components: 8 }`, `T=4`)
- **Measured columns in `docs/stage12-compaction-rum.csv`**:
  `workload,policy,size_ratio,writes,live_keys,logical_write_bytes,live_logical_bytes,sstable_bytes,write_amp,space_amp,write_ops_per_sec,compactions,sstables,active_levels,zero_point_reads_per_op,zero_point_us,hit_point_reads_per_op,hit_point_us,short_range_reads_per_op,short_range_us,long_range_reads_per_op,long_range_us,bloom_fpr,reopen_parity,exact_parity`
- **Read benchmark protocol** (after `flush()` + `wait_for_compaction()`, clearing block cache before each phase):
  - `5,000` guaranteed-missing zero-result point lookups (verified `None` against oracle)
  - `5,000` existing point lookups (verified exact bytes against oracle)
  - `500` short range scans (`~32` keys each, verified exact entries against oracle)
  - `40` long range scans (`~2,000` keys each, verified exact entries against oracle)
  - Close & reopen DB, spot-check `500` keys + `20` ranges for `reopen_parity = true`!

### 4.2 Exp 2 — Bloom Filter Memory Wars (`docs/stage12-bloom-wars.csv`, `docs/stage12-monkey-levels.csv`, `docs/stage12-elastic-slices.csv`)

- **Base LSM Trees** (built once per compaction policy, reopened/rebalanced per Bloom config for apples-to-apples identical SSTable layout!):
  - `120,000` unique keys (`16 B` key + `256 B` value = ~`32.6 MB`), `memtable = 256 KiB`, `l1_base_size = 1 MiB`, `target_sstable_size = 256 KiB`, `T = 4`, `levels = 6`, `block_cache_bytes = 64 KiB` (tiny cache so every Bloom false positive triggers a real data-block disk read!).
  - Test BOTH:
    1. `leveling_t4` (4 populated levels)
    2. `lazy_leveling_t4` (Dostoevsky Lazy-Leveling — multiple runs in upper levels, where Monkey shines even harder!)
- **Memory Budgets**: `avg_bpk` in `[2.0, 4.0, 6.0, 8.0, 10.0]`
- **3 Bloom Policies**:
  1. `uniform`
  2. `monkey` (via `rebalance_blooms()` at exact budget)
  3. `elastic_bf` (`num_slices = 8`, `max_bits_per_key = 16.0`; warmup 5,000 queries -> call `rebalance_elastic_blooms()` -> measure!)
- **2 Query Distributions** (`20,000` zero-result point lookups + `5,000` hit lookups):
  1. `uniform_query` (uniform across entire key space)
  2. `zipf_hot_query` (Zipfian `s = 1.25` skewed toward hot key ranges/SSTables!)
- **Extra diagnostic CSVs for `fig63`**:
  - `docs/stage12-monkey-levels.csv`: `compaction_policy,budget_bpk,level,runs,entries,uniform_bpk,monkey_bpk`
  - `docs/stage12-elastic-slices.csv`: `compaction_policy,budget_bpk,query_dist,table_rank_bucket,sstables,avg_accesses,avg_active_slices,avg_effective_bpk`

### 4.3 Exp 3 — Combo Synergy (`docs/stage12-combo-synergy.csv`)

- Compare 4 end-to-end configurations on `uniform_update` (`100,000` writes + `10,000` zero-result lookups + `5,000` hit lookups + `200` short range scans + `40` long range scans):
  1. `rocksdb_default` (`Leveling-MinOverlap T=10 + Uniform 10 bpk`)
  2. `rocksdb_tight` (`Leveling-MinOverlap T=10 + Uniform 4 bpk`)
  3. `dostoevsky_monkey_10bpk` (`LazyLeveling T=4 + Monkey 10 bpk`)
  4. `dostoevsky_monkey_4bpk` (`LazyLeveling T=4 + Monkey 4 bpk`)
  5. `dostoevsky_elastic_4bpk_skew` (`LazyLeveling T=4 + ElasticBF 4 bpk` on skewed reads)

---

## 5. Plotting Script (`scripts/plot_stage12_arena_figures.py`)

Generate two crisp, publication-grade, overlap-free figures:
1. `docs/figures/fig62_stage12_compaction_rum_pareto.png` (2×2 panels):
   - A: RUM Pareto Frontier (`Write Amplification` vs `Zero-Point Block Reads/op`, marker size proportional to `Space Amplification`, Pareto frontier highlighted)
   - B: Write & Space Amplification across `Uniform-Update`, `Zipf-Skew`, `Append-Mostly`
   - C: Read Cost Spectrum (`Zero-Point`, `Short-Range`, `Long-Range` real `block_reads/op`)
   - D: Combo Synergy (`Dostoevsky + Monkey` vs `RocksDB-Style Leveling + Uniform`)
2. `docs/figures/fig63_stage12_bloom_memory_wars.png` (2×2 panels):
   - A: Uniform Queries — Real Zero-Point `block_reads/op` vs Memory Budget (`2–10 bpk`, Leveling & Lazy-Leveling)
   - B: Zipf Skewed Queries — Real Zero-Point `block_reads/op` vs Memory Budget (`2–10 bpk`, exposing ElasticBF's `<=4 bpk` win & `10 bpk` convergence!)
   - C: Monkey Per-Level Optimal Bit Allocation (`L1..L4` at `2, 4, 6, 10 bpk`)
   - D: ElasticBF Heat-Adaptive Slice Allocation (Hot / Warm / Cold SSTable buckets at `4 bpk` vs `10 bpk`)

---

## 6. Verification Checklist

1. `cargo test --offline --locked --workspace` — ALL existing tests + new unit & integration tests (covering every compaction policy + reopen recovery + Monkey Lagrange solver + ElasticBF budget cap & heat adaptation) pass with `0` failures.
2. `cargo clippy --offline --locked --workspace --all-targets -- -D warnings` — `0` warnings.
3. `cargo tree --offline -p lsm-engine --depth 1` — unchanged (zero new deps).
4. Run full `stage12_arena` binary -> generate all CSVs + `docs/stage12-arena-raw-report.md` -> verify `100% exact_parity = true` and `reopen_parity = true`.
5. Run `uv run --offline --with matplotlib --with numpy scripts/plot_stage12_arena_figures.py` -> visually inspect `fig62` and `fig63`.
