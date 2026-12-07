# asterix-lsm

A modern **Rust** LSM-Tree storage engine and empirical benchmarking workbench inspired by Chen Luo's PhD dissertation (*On Optimizing LSM-based Storage for Big Data Management Systems*, UC Irvine / Apache AsterixDB, 2020).

Instead of treating academic LSM theorems or industrial heuristics on faith, `asterix-lsm` implements clean, crash-safe storage primitives from scratch and puts them under rigorous, Coordinated-Omission-free benchmarks.

---

## Highlights (Stage 1)

- **Clean Partitioned Leveling LSM Engine (`crates/lsm-engine`)**
  - **Crash-Safe WAL**: CRC32-framed binary log with verified byte-by-byte truncated-tail recovery and strict interior-corruption detection.
  - **Double-Buffered MemTable**: Active + bounded immutable queue with asynchronous background flush.
  - **Partitioned Leveling SSTable**: Data blocks with restart points, Index block, **64-byte cache-line aligned Blocked Bloom Filter** (Ch. 4.3.2), extensible Min/Max Range Filter / Meta block, and Sharded LRU Block Cache.
  - **Durable Manifest & Recovery**: Atomic `VersionEdit` log replay, directory locking, and orphan SSTable/WAL cleanup.
  - **Compaction & Flow Control Knobs**:
    - Configurable background I/O bandwidth budget & periodic `sync_data` (Ch. 5.3.1).
    - `strict_l0_merge_count` toggle to reproduce and fix LevelDB/RocksDB's unsustainable throughput inflation (Ch. 5.6.2).
    - Pluggable write flow control: **`NoLimitHardStall`** (Paper Theorem 5.1) vs **`RateLimiterPacing`** (RocksDB/Pebble-style soft pacing).
- **Chapter 5 Two-Phase Benchmark Harness (`crates/lsm-bench`)**
  - **Phase 1 (Closed-System Testing)**: Measures $W_{\max}$ under both Elastic and Strict $T_0$ L0 batching.
  - **Phase 2 (Open-System Running)**: True scheduled arrival timestamps free of Coordinated Omission, separating `queue_latency`, `service_latency`, and `total_latency` across steady, bursty, and concurrent mixed read/write workloads, with per-second CSV telemetry.
- **Anti-Slop Verification Suite**
  - 256-case `proptest` state-machine test against `BTreeMap` with **real child-process `exit()` crashes** and torn WAL tail injection.
  - Multi-threaded concurrent read/write + background flush/parallel compaction stress test.
  - Zero warnings under `cargo clippy --workspace --all-targets -- -D warnings`.

---

## Key Empirical Findings

👉 Read the full background, methodology, per-second time-series breakdown, and architectural takeaways in **[docs/stage1-deep-dive-report.md](docs/stage1-deep-dive-report.md)**.

### 1. Reproducing the "Unsustainable Throughput Trap" (Ch. 5.6.2)
Under bounded background I/O, default Elastic L0 batching inflates closed-system $W_{\max}$ by **+62.9% to +192%** over Strict $T_0$ batching by temporarily letting L0 grow to the stop ceiling before rewriting L1:
- **8 MB/s budget (L0 `3/5/8`)**: Elastic `1,287.8 ops/s` vs Strict `790.7 ops/s` (**+62.9%**)
- **10 MB/s budget (L0 `3/5/16`)**: Elastic `1,196.9 ops/s` vs Strict `409.6 ops/s` (**+192.2%**)

Running steady open-system traffic at 95% of the Strict rate yields **0 hard stalls** and **8.5–9.7 ms** end-to-end write P99.

### 2. Theorem 5.1 (`NoLimitHardStall`) vs RocksDB-Style Pacing (`RateLimiterPacing`)
Under **32× cache-miss mixed-burst** traffic (64 MiB dataset vs 2 MiB Block Cache, 4 readers doing 50% 100-key range scans, 8s × 12× write bursts, L0 `3/5/16`):

| Metric | `NoLimitHardStall` (Theorem 5.1) | `RateLimiterPacing` (RocksDB-style) |
| :--- | :---: | :---: |
| Peak / Avg L0 files | `16` / `3.58` | **`8`** / `2.41` |
| L0 hard stalls / Longest stall | `1` / `331 ms` | **`0`** / `54 ms` |
| **Write Total P99 (incl. queueing)** | **`9.10 ms`** | `3,818.91 ms` (24.5% > 1s) |
| **Worst-second Read Throughput (during burst)** | `35,430 ops/s` (-35% drop) | **`47,540 ops/s`** (+34% higher floor) |

**Takeaway**: Neither policy gets a free lunch. `NoLimitHardStall` absorbs write bursts into L0 with tiny write P99 (`9.1 ms`) at the cost of L0 piling up to 16 and dragging down concurrent scan throughput by 35%; `RateLimiterPacing` protects L0 depth and read throughput floor, but aggressive early pacing pushes the burst backlog into the client queue and explodes end-to-end write P99 to `3.8 s`.

![Synchronized Write, L0 Depth, and Read Telemetry under 32x Cache-Miss Mixed Bursts](docs/figures/fig3_cache_miss_burst_timeseries.png)

> *Figure: Synchronized per-second telemetry from Experiment 2 (32× cache-miss, 4 concurrent readers with 50% 100-key scans, 8 s × 12× write bursts). See [docs/stage1-deep-dive-report.md](docs/stage1-deep-dive-report.md) for all four figures, statistical regression, and full analysis.*

---

## Quick Start

```bash
# Run unit tests, concurrency stress test, and 256-case crash/reopen proptest
cargo test --workspace

# Lint strictly
cargo clippy --workspace --all-targets -- -D warnings

# Run the full Stage 1 benchmark suite (quick profile)
cargo run --release -p lsm-bench -- \
  --profile quick --workload all \
  --warmup-secs 12 --closed-secs 32 --open-secs 36 --utilization 0.95 \
  --normal-secs 8 --burst-secs 4 --burst-ratio 8 --io-mb-per-sec 8
```

---

## Documentation & Artifacts

- [SPEC.md](SPEC.md) — Stage 1 engineering specification and verification gates
- [docs/stage1-deep-dive-report.md](docs/stage1-deep-dive-report.md) — Comprehensive Chinese deep-dive report (background, theory, experiments, selection guide)
- [docs/stage1-benchmark-report.md](docs/stage1-benchmark-report.md) & [CSV](docs/stage1-benchmark-timeseries.csv) — Experiment 1 raw benchmark data
- [docs/stage1-cache-miss-mixed-report.md](docs/stage1-cache-miss-mixed-report.md) & [CSV](docs/stage1-cache-miss-mixed-timeseries.csv) — Experiment 2 (32× cache-miss mixed burst) raw data
- [SPEC-STAGE2.md](SPEC-STAGE2.md) and [Stage 2 benchmark report](docs/stage2-benchmark-report.md) — query plans, measurements, and linked CSVs

## Stage 2: Indexed Tweets and SQL

`lsm-table::Dataset` exposes `upsert`, `delete`, primary-key lookup, user-index lookups, and timestamp scans. Register an `AsterixTableProvider` constructed from `Arc<Dataset>` with a DataFusion `SessionContext` to query the four-column `tweets` schema. The full workspace needs Rust 1.95 or newer for DataFusion; the Stage 1 engine remains dependency-light.

- **Eager** removes obsolete secondary keys on write and widens a timestamp zone with the old and new timestamps.
- **Validation** writes without storage lookups; reads validate against either the primary tree or the narrow PKI. Optional merge and standalone repair retire stale secondary keys.
- **MutableBitmap** uses the previous primary sequence from the PKI to locate and invalidate the disk entry without fetching its payload. Lock CC waits on compactions that own that entry; SideFile CC carries sequenced invalidations into the output before publishing the manifest edit.

The primary tree is authoritative on reopen. Auxiliary entries are reconciled with it, and bitmap checkpoints are verified against the surviving WAL and SSTable versions. Recovery performs a scan; checkpoint sidecars are not an independent source of deletion truth. The dataset serializes mutations across trees and supports a single process per dataset directory.

```sh
PATH="$HOME/.cargo/bin:$PATH" cargo run --release -p lsm-ch4-bench -- --output docs
```

## Roadmap

- [x] **Stage 1**: Partitioned Leveling LSM core + Ch. 5 two-phase benchmark harness + Theorem 5.1 vs Pacing empirical study
- [x] **Stage 2**: Ch. 4 auxiliary structures — Mutable Delete-Bitmap + Side-file compaction concurrency, Range Filter pruning, Secondary Index Batched Point Lookup, and Apache DataFusion integration
- [ ] **Stage 3**: Ch. 6 adaptive memory management — shared multi-LSM write memory pool, `Min-LSN` flush policy, and white-box online Memory Tuner (analytical derivative + simulated ghost cache)
- [ ] **Stage 4**: Cloud-native storage (`object_store` / S3 + local NVMe cache) & columnar SSTable experiments
