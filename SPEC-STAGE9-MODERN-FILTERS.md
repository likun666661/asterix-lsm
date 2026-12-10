# SPEC-STAGE9-MODERN-FILTERS — Modern Database Filters Benchmark & Integration (`BlockedBloom`, `SuRF`, `Proteus`, `SNARF`, `GRF`, `Memento`, `Aeris`)

## 1. Goal & Motivation

In `docs/papers/` we archived Professor Huanchen Zhang's complete lineage of modern database filter papers:
- **SuRF** (SIGMOD 2018 Best Paper): Fast Succinct Trie range filter (`LOUDS-Dense` + `LOUDS-Sparse` + hash/real suffixes).
- **Proteus** (SIGMOD 2022): Self-designing hybrid Trie + Prefix Bloom filter guided by the sample-based CPFPR model.
- **REncoder** (ICDE 2023) & **Beyond Bloom Tutorial** (SIGMOD 2024): Modern feature-rich filter design space.
- **GRF** (SIGMOD 2024): Global Range Filter for LSM-Trees with **Shape Encoding** (1 global probe per query, MVCC-safe across flushes and compactions).
- **Aeris Filter** (SIGMOD 2026): Strongly & monotonically adaptive partition-memento range filter eliminating repeated false positives under Zipfian / adversarial temporal skew.

**Stage 9** implements all 6 modern filter families cleanly in pure Rust inside `crates/lsm-engine/src/filters/` (**zero new external dependencies**, **zero wire-format changes to `ASTRSC01–05`**), integrates them into real `ASTRSC05` leaf/table filtering (directly attacking our Stage 2.5 **Key-Order Orthogonality Trap** on Bluesky `time_us` and high-cardinality `did` / BGL `node` lookups!), and runs a comprehensive 4-experiment comparative benchmark (`stage9`) producing publication-grade CSVs, raw reports, and 300 DPI figures (`fig56`–`fig57`).

---

## 2. Hard Invariants & Constraints

1. **Zero new external dependencies in `crates/lsm-engine/Cargo.toml`**: Pure Rust using only existing crates (`xxhash-rust`, `crc32fast`, `parking_lot`, etc.).
2. **Zero false negatives (100% one-sided error guarantee)**: Every filter (`BlockedBloom`, `SuRF-Hash`, `SuRF-Real`, `Proteus`, `SNARF`, `Memento`, `Aeris`, and `GRF` across concurrent MVCC snapshots!) MUST have **0.000% false negatives** on all inserted keys and all non-empty ranges — verified by randomized property tests and exhaustive oracle checks.
3. **Zero wire-format breakage to `ASTRSC01–05`**: Existing `.amax` and `.inv` files remain untouched and 100% compatible.
4. **Zero `clippy` warnings**: `cargo clippy --offline --locked --workspace --all-targets -- -D warnings` must pass cleanly.
5. **Preserve existing cached corpora**: Never delete `bench-data/jsonbench-run/` or `bench-data/logbench/`.

---

## 3. Core Filter Implementations (`crates/lsm-engine/src/filters/`)

Create a clean, well-modularized `pub mod filters` inside `crates/lsm-engine/src/filters/`:

### 3.1 Unified Traits (`mod.rs`)
```rust
pub trait PointFilter: Send + Sync {
    fn may_contain_bytes(&self, key: &[u8]) -> bool;
    fn may_contain_u64(&self, key: u64) -> bool {
        self.may_contain_bytes(&key.to_be_bytes())
    }
    fn memory_bytes(&self) -> usize;
    fn bits_per_key(&self, num_keys: usize) -> f64 {
        if num_keys == 0 { 0.0 } else { (self.memory_bytes() * 8) as f64 / num_keys as f64 }
    }
}

pub trait RangeFilter: PointFilter {
    /// Inclusive closed range [low, high]. Must return true if any key in [low, high] exists.
    fn may_contain_range_bytes(&self, low: &[u8], high: &[u8]) -> bool;
    fn may_contain_range_u64(&self, low: u64, high: u64) -> bool {
        if low > high { return false; }
        self.may_contain_range_bytes(&low.to_be_bytes(), &high.to_be_bytes())
    }
}
```

### 3.2 Filter 1 — `BlockedBloomAdapter` (`bloom_adapter.rs`)
- Wraps our Stage 1 64-byte cache-line-aligned `BloomFilter` (or clean byte-key `BlockedBloom` supporting arbitrary bit budgets `4..=32 bits/key` via `xxh3_64` double-hashing inside a single 512-bit cache line).
- `may_contain_range_*` returns `true` (point-only baseline, except exact degenerate `low == high` which delegates to `may_contain_*`).

### 3.3 Filter 2 — `SuRF` (`surf.rs`, Zhang et al. SIGMOD 2018)
Implement authentic **Fast Succinct Trie (FST)** + truncated-trie **SuRF**:
- Build from sorted unique byte keys (`&[&[u8]]` or `&[Vec<u8>]`) in a single pass.
- Truncate each key at the minimal distinguishing prefix vs. its immediate predecessor and successor (exact SuRF truncation rule).
- Two-level succinct representation:
  - **LOUDS-Dense** for upper levels (up to configurable dense/sparse ratio `R = 64`): `D-Labels` (256-bit/node), `D-HasChild`, `D-IsPrefixKey` + 64-bit `rank1` LUT.
  - **LOUDS-Sparse** for lower levels: `S-Labels` (`Vec<u8>`), `S-HasChild` bitvec, `S-LOUDS` bitvec + `rank1` / `select1` LUTs (`~10 bits/node` + auxiliary rank/select).
- Support all 3 suffix modes (`SuffixMode::{None, Hash(u8), Real(u8)}`) packed tightly in a bit-array (`0..=16` suffix bits):
  - `SuRF-Base` (`None`)
  - `SuRF-Hash(s)`: `s`-bit hash suffix for point queries (and exact-point checks).
  - `SuRF-Real(s)`: `s`-bit next real key bits for both point and closed-range `[low, high]` queries (correctly checking boundary keys using conservative truncation bounds so false negatives are impossible!).
- Provide `SuRF::build_for_budget(sorted_keys, suffix_mode, target_bits_per_key)` that selects suffix length `s` to hit the target bit budget cleanly.

### 3.4 Filter 3 — `Proteus` (`proteus.rs`, Knorr, Zhang et al. SIGMOD 2022)
Implement authentic **Self-Designing Hybrid Trie + Prefix Bloom Range Filter**:
- Given sorted `u64` (or fixed-width) keys, target `bits_per_key`, and a sample of workload queries (or target max range length `R` + sample keys):
  - Evaluates the paper's **CPFPR (Contextual Prefix FPR)** model over candidate `(trie_depth, prefix_len)` configurations:
    - Trie covers prefixes `0..trie_depth` (compact truncated trie / LOUDS-Sparse or radix prefix table).
    - Prefix Blocked Bloom Filter stores all distinct key prefixes of length `prefix_len` bits (using remaining memory budget `B - trie_bits`).
  - For a range query `[low, high]`:
    - First checks the truncated trie (if `trie_depth > 0`) to prune ranges falling in empty trie subtrees.
    - Then checks the minimal dyadic/aligned prefixes at `prefix_len` covering `[low, high]` in the Prefix Bloom Filter (falling back cleanly to trie-only if the range spans too many prefix buckets!).
  - Guarantees **0% false negatives** for all point and range queries.

### 3.5 Filter 4 — `Snarf` (`snarf.rs`, Vaidya et al. VLDB 2022 / GRF SIGMOD 2024 baseline)
Implement authentic **Learned Piecewise-Linear CDF + Golomb-Coded Bit-Block Range Filter** on sorted `u64` keys:
- Partition the sorted key set into fixed-size model segments (e.g. `256` keys/segment) with monotonic piecewise-linear CDF mapping `f(k) -> [0, M)` where `M = n * K` (`K = 2^r` chosen from target `bits_per_key`, since Golomb coding uses `~r + 2` bits/key!).
- Store mapped positions in fixed-size compressed Golomb-coded blocks (`BLOCK_KEYS = 256`):
  - Per block: `base_pos`, unary-encoded quotient gaps (`pos / K`), and packed `r`-bit remainders (`pos % K`).
- Range query `[low, high]`:
  - Map `p_lo = f(low)` and `p_hi = f(high)` (monotonicity guarantees `p_lo <= p_hi` and every key `k in [low, high]` maps to `[p_lo, p_hi]`!).
  - Decode only the overlapping Golomb block(s) (usually 1 block!) and test whether any stored position falls in `[p_lo, p_hi]`.
- Exact zero false negatives guaranteed by strict monotonicity of the piecewise-linear CDF!

### 3.6 Filter 5 — `Grf` (`grf.rs`, Wang, Guo, Yang & Zhang, SIGMOD 2024)
Implement authentic **Global Range Filter for LSM-Trees with Shape Encoding**:
- **`LsmShape`**: Represents the LSM tree's per-level run counts `[c_0, c_1, ..., c_{L-1}]` (`Vec<u16>`).
  - Supports `on_flush()`, `on_compaction(from_level, to_level)`, and `on_last_level_compaction()`.
- **Shape Encoding (`KSE` vs `VSE`)**:
  - At flush time, each flushed key `k` receives its flush-time shape `KSE` (the LSM shape snapshot when `k` entered L0).
  - Given ANY active MVCC snapshot's shape `VSE` (past, present, or future before last-level compaction!), implement the exact **Common Suffix Length** decoding rule from GRF §4.2:
    - Compare `KSE` and `VSE` from the deepest level upward; locate the first differing level to determine the exact surviving `(level, run_idx)` where `k` resides in snapshot `VSE` (or `None` if `k` was flushed after snapshot `VSE`!).
  - Store `(learned_fp, compact_kse_id)` inside the global compressed Golomb bit-blocks (`GRF` builds on `SNARF` blocks + incremental block rebuild on flush, retraining the global CDF only on last-level compaction!).
- **Single-Probe Global API**:
  - `grf.probe_point(key: u64, vse: &LsmShape) -> SmallRunSet` (returns candidate `(level, run_idx)` pairs in snapshot `vse` in **1 single filter probe**!)
  - `grf.probe_range(low: u64, high: u64, vse: &LsmShape) -> SmallRunSet` (returns candidate runs overlapping `[low, high]` in snapshot `vse` in **1 single filter probe**!)
- **MVCC Invariant**: Prove via randomized multi-version flush/compaction tests that **every key visible in ANY pinned snapshot `VSE` is always returned by `probe_point` and `probe_range` (0 false negatives!)**, even after subsequent flushes and intermediate compactions!

### 3.7 Filter 6 — `MementoFilter` & `AerisFilter` (`aeris.rs`, Chesetti, Eslami, Zhang, Dayan & Pandey, SIGMOD 2026)
Implement authentic **Partition-Memento Keepsake-Box Range Filter** + **Aeris Monotonic Adaptivity**:
- **Partition + Memento Decomposition**:
  - Choose partition width `P = 2^m` (`m = ceil(log2(R_max))` for target max range length `R_max`, e.g. `m = 4` for `R=16` or `m = 8` for `R=256`).
  - Split each `u64` key into `partition = key >> m` and `memento = key & ((1 << m) - 1)`.
  - Hash `partition` with a 128-bit hash `h(partition)` (`xxh3_128`), splitting into `q` quotient bits (canonical slot), `r` initial remainder bits, and up to `64` **extension bits `e`** (exact prefix property: extending a fingerprint never changes its canonical slot or initial remainder!).
  - Store each partition's mementos sorted in its **Keepsake Box** indexed by `(slot, fingerprint_prefix, ext_len)`.
- **Range Query `[low, high]`**:
  - Splits into intersecting partitions (at most 2 partitions when `high - low < P`).
  - Checks whether any keepsake box matching `h(partition)` (at that box's current `ext_len`) contains a memento in `[m_lo, m_hi]`.
- **`MementoFilter` (Non-Adaptive baseline)**: `ext_len = 0` fixed (spatially robust, vulnerable to repeated temporal-skew FPs).
- **`AerisFilter` (Strongly & Monotonically Adaptive)**:
  - Maintains a reverse map (`slot/fp -> backing partition keys`, representing the paper's on-disk reverse map queried ONLY when a false positive actually occurs!).
  - `adapt_point(&mut self, fp_key: u64)` & `adapt_range(&mut self, fp_low: u64, fp_high: u64)`:
    - When the caller checks the backing store and discovers `[low, high]` was a **false positive**, invokes `adapt_*`.
    - Identifies the colliding stored partition(s) in that keepsake box via the reverse map and **extends `ext_len`** just enough so `h(colliding_partition)` diverges from `h(query_partition)`!
    - Splits the keepsake box cleanly and redistributes mementos -> **monotonic guarantee: `[low, high]` will NEVER false-positive again!**
  - Track adaptation stats: `adaptations`, `avg_ext_bits`, `memory_bytes` (including extension-bit overhead, reported honestly!).

### 3.8 Integration With `ASTRSC05` Tables (`crates/lsm-engine/src/schemaless/`)
Add an optional in-memory/companion `LeafColumnFilterIndex` helper (without modifying `.amax` wire format!) that builds per-leaf filters (`BlockedBloom`, `SuRF-Real`, `Proteus`, `Snarf`, `Memento`, `Aeris`) over any `ASTRSC05` numeric (`Int64`) or string (`Str`) column path and plugs cleanly into leaf pruning before decoding `.amax` column pages:
- `LeafFilterKind::{None, BlockedBloom, SurfHash, SurfReal, Proteus, Snarf, Memento, Aeris}`
- `TableLeafFilters::build_int64(table: &Table, path: &[PathStep], kind: LeafFilterKind, bits_per_key: f64, max_range: u64) -> Result<Self>`
- `TableLeafFilters::build_str(table: &Table, path: &[PathStep], kind: LeafFilterKind, bits_per_key: f64) -> Result<Self>`
- `TableLeafFilters::may_contain_int64_range(&self, leaf_idx: usize, low: i64, high: i64) -> bool`
- `TableLeafFilters::may_contain_str(&self, leaf_idx: usize, value: &str) -> bool`
- For `Aeris`, support `adapt_int64_range(&mut self, leaf_idx: usize, low: i64, high: i64)` when a leaf turns out empty on real column scan!

---

## 4. Verification & Test Suite (`crates/lsm-engine`)

Add thorough unit & property tests in `crates/lsm-engine/src/filters/tests.rs`:
1. **Zero-False-Negative Exhaustive Tests** for EVERY filter (`BlockedBloom`, `SuRF-Base`, `SuRF-Hash`, `SuRF-Real`, `Proteus`, `SNARF`, `Memento`, `Aeris`, `GRF`) across:
   - Random `u64` keys, clustered/correlated keys, boundary values (`0`, `u64::MAX`, adjacent keys `k, k+1`), and variable-length strings (including prefix-of-another-key cases like `"a"`, `"ab"`, `"abc"`!).
   - Both point queries AND range queries `[low, high]` of sizes `1, 16, 256, 4096`.
2. **Aeris Monotonic Adaptivity Invariant Test**:
   - After `adapt_point(x)` or `adapt_range(a, b)` on a true negative, assert `may_contain_u64(x) == false` / `may_contain_range_u64(a, b) == false` permanently, AND assert **0 false negatives** on all inserted keys after 1,000+ adaptations!
3. **GRF Shape-Encoding MVCC Correctness Test**:
   - Simulate a 4-level LSM with 30 flushes + 12 intermediate compactions + pinned snapshots at versions `V1, V5, V12, V20, V30`.
   - Assert **0 false negatives** for EVERY key in EVERY pinned snapshot `Vi` on both `probe_point` and `probe_range`, AND assert FPR stays strictly bounded!
4. **`TableLeafFilters` on Real `ASTRSC05` Table Test**:
   - Build a small `ASTRSC05` table with orthogonal PK vs `time_us` and verify `TableLeafFilters` prunes empty leaves while matching brute-force scan 100% identically.

---

## 5. Stage 9 Comparative Benchmark Suite (`lsm-schemaless-bench stage9`)

Add subcommand `stage9 <jsonbench_dir> <work_dir>` in `crates/lsm-schemaless-bench` executing all 4 experiments and writing CSVs + raw report directly to `docs/`:

1. **`docs/stage9-filter-pareto.csv`** (**Exp 1 — Bits/Key vs. FPR, Build Speed & Probe Latency**):
   - Datasets (`1,000,000` keys where synthetic; real settled keys for Bluesky):
     - `uniform_u64` (1M random 64-bit integers)
     - `correlated_u64` (1M clustered keys + correlated negative queries at distance `1..16` from real keys!)
     - `bluesky_time_us` (real `time_us` from Bluesky 1M)
     - `bluesky_did` (real string `did` keys from Bluesky 1M — string filters: `BlockedBloom`, `SuRF-Hash`, `SuRF-Real`)
   - Workloads: `Point (R=1)`, `ShortRange (R=16)`, `MedRange (R=256)`, `LongRange (R=4096)` (`100,000` true-negative queries each).
   - Bit budgets: `8, 12, 16, 20, 24` bits/key.
   - Filters: `BlockedBloom`, `SuRF-Hash`, `SuRF-Real`, `Proteus`, `SNARF`, `Memento`, `Aeris`.
   - Columns: `dataset,workload,target_bpk,filter,actual_bpk,fpr_pct,build_mkeys_per_s,probe_ns,false_negatives`.

2. **`docs/stage9-aeris-temporal-skew.csv`** (**Exp 2 — Temporal Skew / Adversarial Zipfian Showdown**):
   - Dataset: `1,000,000` `u64` keys (both `uniform_u64` and `bluesky_time_us`), `12` and `16 bits/key`, `ShortRange (R=16)` and `Point (R=1)`.
   - Query streams (`500,000` negative queries): `Uniform`, `Zipf(0.99)`, `Zipf(1.2)`, `Zipf(1.5)`.
   - Filters: `BlockedBloom` (Point only), `SuRF-Real`, `Proteus`, `SNARF`, `Memento`, `Aeris`.
   - Columns: `dataset,workload,target_bpk,skew,filter,actual_bpk,effective_fpr_pct,false_positives,adaptations,probe_ns,false_negatives`.

3. **`docs/stage9-grf-lsm-multirun.csv`** (**Exp 3 — Global `GRF` vs. Per-Run Filters on a 12-Run 4-Level LSM**):
   - Build a 4-level LSM (`L0`: 4 runs, `L1`: 4 runs, `L2`: 3 runs, `L3`: 1 large base run = `12` overlapping sorted runs totaling `1,000,000` keys, with realistic `10×` size growth across levels + pinned older MVCC snapshot verified!).
   - Workloads (`100,000` empty queries): `Point (R=1)`, `ShortRange (R=16)`, `MedRange (R=256)` at `12` and `16` total bits/key across the whole LSM.
   - Engines: `PerRun-BlockedBloom`, `PerRun-SuRF-Real`, `PerRun-SNARF`, `Monkey-BlockedBloom` (optimal per-level bit allocation!), and **`Global-GRF (Shape Encoding)`**.
   - Columns: `workload,target_bpk,engine,actual_bpk,filter_probes_per_query,fp_runs_per_query,probe_ns,mvcc_false_negatives`.

4. **`docs/stage9-astrsc05-leaf-pruning.csv`** (**Exp 4 — Real `ASTRSC05` End-to-End Leaf Pruning on Bluesky 1M & BGL 4.75M**):
   - Reuse existing settled `ASTRSC05-15K` tables for Bluesky 1M (`63` leaves) and BGL 4.75M (`317` leaves).
   - Two real workloads where `PageZero` min/max `ZoneMap` fails:
     - **Bluesky 1M `time_us` Orthogonal Range Queries (`R=500 µs` & `R=5,000 µs` empty/sparse micro-windows, Uniform & Zipf(1.2))**: Compare `ZoneMap-Only` vs `SuRF-Real` vs `Proteus` vs `SNARF` vs `Memento` vs `Aeris` (`14 bits/key`) — measuring **leaves pruned %**, **false-positive leaves read**, **end-to-end query latency (ms)**, **filter memory (MB)**, and **100% exact parity**!
     - **Bluesky 1M `$.did` & BGL 4.75M `$.node` High-Cardinality Point Lookups (negative & positive mixed)**: Compare `ZoneMap-Only` vs `BlockedBloom` vs `SuRF-Hash` vs `SuRF-Real` (`12 bits/key`) — measuring **leaves pruned %**, **end-to-end latency (ms)**, **filter memory (MB)**, and **100% exact parity**!
   - Columns: `corpus,workload,skew,filter,filter_mb,leaves_total,avg_leaves_scanned,leaves_pruned_pct,median_ms,exact_parity`.

5. **`docs/stage9-modern-filters-raw-report.md`**: Concise markdown summary of all 4 experiments.

---

## 6. Execution & Delivery Plan

1. Implement `crates/lsm-engine/src/filters/` + `TableLeafFilters` + `lsm-schemaless-bench stage9` + plotting script `scripts/plot_stage9_filter_figures.py` (`fig56` & `fig57`).
2. Pass `cargo clippy --offline --locked --workspace --all-targets -- -D warnings`, `cargo test --offline --locked --workspace`, and `cargo build --offline --locked --release -p lsm-schemaless-bench` with **0 new deps in `lsm-engine`**.
3. Run full `target/release/lsm-schemaless-bench stage9 bench-data/jsonbench-run bench-data/stage6-work` on host, generate & visually verify `fig56`–`fig57`, write Chinese deep-dive report `docs/stage9-modern-filters-deep-dive-report.md`, update `README.md`, audit privacy, commit cleanly, and push to `origin main`.
