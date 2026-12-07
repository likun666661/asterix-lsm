# asterix-lsm

A modern **Rust** LSM-Tree storage engine, SQL query integration (**Apache DataFusion + Apache Arrow**), and empirical benchmarking workbench inspired by Chen Luo's PhD dissertation (*On Optimizing LSM-based Storage for Big Data Management Systems*, UC Irvine / Apache AsterixDB, 2020).

Instead of treating academic LSM theorems or industrial heuristics on faith, `asterix-lsm` implements clean, crash-safe storage primitives from scratch and puts them under rigorous, reproducible benchmarks.

---

## Architecture & Highlights

### Stage 1 — Core LSM Engine & Write Stability (`crates/lsm-engine`, `crates/lsm-bench`)
- **Partitioned Leveling LSM Engine**: CRC32-framed WAL with byte-by-byte truncated-tail recovery, double-buffered MemTable, **64-byte cache-line aligned Blocked Bloom Filter**, durable Manifest + orphan cleanup, and Sharded LRU Block Cache (kept completely free of Arrow/DataFusion dependencies).
- **Chapter 5 Two-Phase Benchmark Harness**: Closed-System Testing (`Elastic` vs `Strict T0` calibration) + Coordinated-Omission-free Open-System Running comparing **`NoLimitHardStall` (Theorem 5.1)** vs **`RateLimiterPacing` (RocksDB/Pebble-style)**.

### Stage 2 — Auxiliary Structures, Mutable Delete-Bitmap & DataFusion SQL (`crates/lsm-table`, `crates/lsm-ch4-bench`)
- **Component-Level Range Filter (Zone Map) & Mutable Delete-Bitmap**: Monotonic `0 -> 1` atomic 1-bit-per-entry delete bitmaps persisted in CRC32 `.bmap` sidecars with crash recovery and both **`Lock` (Alg. 2)** and lock-free **`SideFile` (Alg. 3, `delete_seq > entry_seq` invariant)** compaction concurrency control.
- **Multi-LSM Structured Dataset**: Wide-record `tweets` table (`primary` + tiny `pki` + `secondary_user_id`) supporting all three Chapter 4 maintenance strategies: **`Eager`**, **`Validation`** (Direct/Timestamp validation + Merge/Standalone repair), and **`MutableBitmap`**.
- **Index-to-Index Navigation**: `Batched Point Lookup` + **Stateful SSTable Cursor (Exponential Search)** + Blocked Bloom Filter.
- **Apache DataFusion Integration**: Custom `TableProvider` and physical `ExecutionPlan`s (`AsterixSecondaryIndexExec`, `AsterixRangeFilterScanExec`, `AsterixFullScanExec`) with predicate pushdown, Zone Map + Delete-Bitmap pruning, and **Index-Only projection pushdown**.

### Anti-Slop Verification Suite
- 256-case `proptest` state-machine test against `BTreeMap` with **real child-process `exit()` crashes** and torn WAL tail injection.
- Real child-process crash/recovery tests for `.bmap` delete bitmaps, multi-threaded `SideFile`/`Lock` compaction stress tests, and DataFusion SQL equivalence tests against in-memory `MemTable` + `EXPLAIN` pushdown assertions.
- Zero warnings under `cargo clippy --workspace --all-targets -- -D warnings`.

---

## Key Empirical Findings

### Stage 1: Write Stability (Theorem 5.1 vs. RocksDB-Style Pacing)
👉 Full background, 4 publication figures, and analysis: **[docs/stage1-deep-dive-report.md](docs/stage1-deep-dive-report.md)**

- **Unsustainable Throughput Trap (Ch. 5.6.2)**: Default Elastic L0 batching inflates closed-system $W_{\max}$ by **+62.9% to +192.2%** over Strict $T_0$ batching (`1,287.8 vs 790.7 ops/s` at L0 `3/5/8`; `1,196.9 vs 409.6 ops/s` at L0 `3/5/16`).
- **32× Cache-Miss Mixed Burst (8 s × 12× burst, L0 `3/5/16`)**: `NoLimitHardStall` absorbs bursts with **`9.10 ms`** write P99 but drives L0 to `16` and drops concurrent scan throughput by **-35%** (`35.4k ops/s`); `RateLimiterPacing` caps L0 at `6–8` and keeps read trough **+34% higher** (`47.5k ops/s`), but over-throttling explodes end-to-end write P99 to **`3,818.9 ms`** (`-2.86 kops/s` read loss per L0 file, $R^2 = 0.48$).

![Stage 1: Synchronized Write, L0 Depth, and Read Telemetry](docs/figures/fig3_cache_miss_burst_timeseries.png)

---

### Stage 2: Auxiliary Structures, Mutable Delete-Bitmap & DataFusion SQL
👉 Full background, 4 publication figures, `EXPLAIN` plans, and analysis: **[docs/stage2-deep-dive-report.md](docs/stage2-deep-dive-report.md)**

- **Index-to-Index Navigation (Luo Fig. 4.9)**: `Batched + Stateful Cursor` eliminates nearly all Block Cache lock/hash probes (`92.3k -> 4` at 100% selectivity) and **still beats full table scan at 50% selectivity** (`33.4 ms vs 40.8 ms`, crossover in `50%–70%`).
- **Range Filter Pruning Under 50% Updates (Luo Fig. 4.18)**: On 1d/7d historical queries over 35 components, `Validation` prunes **0%** (`50–84 ms`), `Eager` prunes **5.7%** (`47–55 ms`), while **`MutableBitmap` prunes 97.1% (34/35) and finishes in `2.77–2.86 ms` (16×–30× faster)**.
- **Compaction Concurrency (Luo Fig. 4.22)**: Under 4 concurrent writers at 50% updates, lock-free **`SideFile`** outperforms blocking **`Lock`** by **+35.4%** (`9,975 vs 7,368 rec/s`, `0` vs `11` lock waits).
- **Apache DataFusion SQL End-to-End Speedup** (100k wide rows, 4 MiB cache):

| SQL Workload | Physical Operator | Full Scan | Optimized | Speedup | Primary Blocks |
| :--- | :--- | :---: | :---: | :---: | :---: |
| `WHERE user_id BETWEEN 0 AND 999` (Payload Agg) | `AsterixSecondaryIndexExec` (`batched`, `stateful`) | `72.60 ms` | **`9.99 ms`** | **7.3×** | `10,977 -> 1,245` |
| `SELECT COUNT(id) ... WHERE user_id BETWEEN 0 AND 999` | `AsterixSecondaryIndexExec` (`index_only=true`) | `64.03 ms` | **`6.41 ms`** | **10.0×** | `10,977 -> 0` |
| `WHERE created_ts < 604800` (Historical 7d Agg) | `AsterixRangeFilterScanExec` (`zone_map`, `bitmap`) | `73.32 ms` | **`2.02 ms`** | **36.3×** | `10,977 -> 399` |

**Counter-Intuitive Takeaways (detailed in the deep-dive report)**:
1. **Bypassing the Block Cache itself** is what pushes `batched-stateful` past 50% selectivity (`0` vs `42.3k` cache lock/hash lookups at 50%).
2. **Sorted batch repair beats inline compaction-filter repair by 257× in PKI I/O** (`488` vs `125,669` PKI blocks) because secondary-index keys are in random primary-key order.
3. **On modern fast NVMe**, the primary justification for `MutableBitmap` shifts from write-side speedup to preserving **97% historical Zone-Map pruning** (`2.77 ms` vs `55–84 ms`).
4. **Sequential wide-row scan with Zone-Map + Delete-Bitmap (`2.02 ms`) beats 0-primary-read Index-Only scan (`6.41 ms`)** when lazy secondary indexes must still validate scattered keys against PKI.

![Stage 2: Range Filter Pruning Under 50% Updates](docs/figures/fig7_ch4_range_pruning.png)

---

## Quick Start

```bash
# Run full workspace tests (unit, concurrency, 256-case crash/reopen proptest, DataFusion SQL)
cargo test --workspace

# Strict lint check
cargo clippy --workspace --all-targets -- -D warnings

# Run Stage 1 benchmark suite (Ch. 5 write stability)
cargo run --release -p lsm-bench -- \
  --profile quick --workload all \
  --warmup-secs 12 --closed-secs 32 --open-secs 36 --utilization 0.95 \
  --normal-secs 8 --burst-secs 4 --burst-ratio 8 --io-mb-per-sec 8

# Run Stage 2 benchmark suite (Ch. 4 auxiliary structures + DataFusion SQL)
cargo run --release -p lsm-ch4-bench -- \
  --records 100000 --payload-bytes 550 --seed 4622 --repetitions 3 --output docs

# Regenerate all 8 publication figures (300 DPI)
uv run --with matplotlib --with numpy scripts/plot_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage2_figures.py
```

---

## Documentation & Artifacts

- **Stage 1 (Ch. 5 Write Stability)**: [SPEC.md](SPEC.md) · [Deep-Dive Report (CN)](docs/stage1-deep-dive-report.md) · [Exp 1 Raw Report](docs/stage1-benchmark-report.md) · [Exp 2 Cache-Miss Report](docs/stage1-cache-miss-mixed-report.md)
- **Stage 2 (Ch. 4 Auxiliary Structures & DataFusion)**: [SPEC-STAGE2.md](SPEC-STAGE2.md) · [Deep-Dive Report (CN)](docs/stage2-deep-dive-report.md) · [Raw Report](docs/stage2-benchmark-report.md)

## Roadmap

- [x] **Stage 1**: Partitioned Leveling LSM core + Ch. 5 two-phase benchmark harness + Theorem 5.1 vs. Pacing empirical study
- [x] **Stage 2**: Ch. 4 auxiliary structures — Mutable Delete-Bitmap + Side-file lock-free compaction concurrency, Range Filter pruning, Secondary Index Batched Point Lookup + Stateful Cursor, and Apache DataFusion SQL integration
- [ ] **Stage 3**: Ch. 6 adaptive memory management — shared multi-LSM write memory pool, `Min-LSN` flush policy, and white-box online Memory Tuner (analytical derivative + simulated ghost cache)
- [ ] **Stage 4**: Cloud-native storage (`object_store` / S3 + local NVMe cache) & columnar SSTable experiments
