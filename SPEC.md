# asterix-lsm — Stage 1 Engineering Specification

> Inspired by Chen Luo's PhD Dissertation: *On Optimizing LSM-based Storage for Big Data Management Systems* (UC Irvine, 2020), specifically Chapter 5 (*Performance Stability of LSM-based Storage Systems*, PVLDB 2019), modernized in idiomatic Rust.

## 1. Stage 1 Goal

Build a clean, modular, rock-solid **Partitioned Leveling LSM-Tree storage engine** in Rust alongside a **Chapter 5 Two-Phase Benchmark Harness** (Closed-System Testing Phase + Open-System Running Phase), and run a reproducible head-to-head experiment comparing:

1. **Paper Theorem 5.1 Policy (`NoLimitHardStall`)**: Process writes as fast as possible with zero artificial pacing, hard-blocking writes only when the L0 component limit is reached.
2. **RocksDB/Pebble-Style Pacing Policy (`RateLimiterPacing`)**: Smoothly throttle incoming writes via a dynamic rate limiter once L0 / compaction debt enters the slowdown band, avoiding abrupt long hard stalls and protecting concurrent reads.

We specifically want to test both:
- **Write-only open-system workloads** (constant arrival rate & bursty arrival rate, reproducing Ch. 5 Fig. 5.10 & Fig. 5.16–5.18).
- **Mixed read/write workloads** (concurrent point lookups + short range scans alongside open-system writes), measuring both write AND read P50/P95/P99/P99.9 latencies, hard-stall durations, and SLA violation rates.

---

## 2. Workspace Layout

Use a Cargo workspace:

```text
asterix-lsm/
├── Cargo.toml
├── SPEC.md
├── crates/
│   ├── lsm-engine/          # Core storage engine library
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── config.rs    # EngineConfig, FlowControlPolicy, CompactionConfig
│   │   │   ├── error.rs     # Structured Error types (thiserror)
│   │   │   ├── io.rs        # I/O bandwidth rate limiter & periodic sync helpers
│   │   │   ├── wal.rs       # Framed WAL with CRC32C, crash-safe tail recovery
│   │   │   ├── memtable.rs  # Ordered MemTable (active + immutable queue)
│   │   │   ├── bloom.rs     # Cache-line aligned Blocked Bloom Filter (Ch. 4.3.2)
│   │   │   ├── sstable/     # SSTable builder, reader, block format, iterators
│   │   │   ├── cache.rs     # Thread-safe Block Cache (LRU / sharded)
│   │   │   ├── manifest.rs  # Durable VersionEdit / Manifest log + recovery
│   │   │   ├── compaction.rs# Score-based Partitioned Leveling + strict_t0_merge option
│   │   │   ├── flow_control.rs # NoLimitHardStall vs RateLimiterPacing
│   │   │   ├── metrics.rs   # Atomic counters, stall stats, L0 depth, WA tracking
│   │   │   └── db.rs        # Public DB API: open, put, delete, get, scan, flush, close
│   │   └── tests/
│   │       ├── model_proptest.rs # proptest state-machine vs BTreeMap + crash/reopen
│   │       └── concurrency.rs    # Concurrent R/W + background flush/compaction stress
│   └── lsm-bench/           # Ch. 5 Two-Phase Benchmark CLI binary
│       └── src/
│           ├── main.rs      # CLI args (clap), profiles, experiment runner
│           ├── workload.rs  # Uniform / Zipf / Burst generators, closed & open runners
│           ├── stats.rs     # HDR-style / exact percentile latency + time-series CSV
│           └── report.rs    # Markdown summary table & comparison output
└── docs/
    └── stage1-benchmark-report.md  # Real measured results from Stage 1 experiments
```

---

## 3. Detailed Core Engine Requirements (`lsm-engine`)

### 3.1 Storage Format & Durability
- **WAL (`wal.rs`)**:
  - Framed binary records with `crc32fast` (or CRC32C) checksums, length prefix, sequence number (`u64`), op kind (`Put` / `Delete`), key, and value.
  - Crash recovery must safely ignore truncated/corrupted trailing partial records without losing earlier committed records.
  - WAL rotation on MemTable freeze; obsolete WAL files deleted only after corresponding SSTable + Manifest edit are durably persisted.
- **MemTable (`memtable.rs`)**:
  - Clean concurrent or lock-protected ordered map storing `(user_key, seq) -> Value | Tombstone`.
  - Supports active MemTable + bounded immutable MemTable queue (double buffering, configurable max immutable count) so flushes run asynchronously in a background thread.
- **Partitioned Leveling SSTable (`sstable/`)**:
  - Immutable file format with:
    - **Data Blocks** (configurable size, default 4KB–16KB) with restart points for binary search + per-block CRC32 checksum.
    - **Index Block** mapping each data block's last key to `(offset, size)`.
    - **Blocked Bloom Filter** (`bloom.rs`): 64-byte (512-bit) cache-line aligned blocks, configurable bits-per-key (default 10–11 bits/key -> ~1% FPR, 0% false negatives).
    - **Meta / Range Filter Block**: stores `min_key`, `max_key`, `entry_count`, `min_seq`, `max_seq`, and an extensible metadata map (for Stage 2 range filters / delete bitmaps).
    - **Footer**: magic bytes, section handles, footer CRC.
  - **Block Cache (`cache.rs`)**: Thread-safe sharded LRU cache for decoded data blocks so read performance is realistic and sensitive to L0 accumulation and cache pressure.
- **Manifest (`manifest.rs`)**:
  - Durable append-only log of `VersionEdit` records (add/remove SSTables per level, next file ID, last flushed sequence / WAL ID).
  - Clean compaction/checkpointing or full replay on `DB::open`.
  - Orphan SSTable cleanup on recovery.

### 3.2 Background I/O Control (`io.rs`)
- **Configurable Background I/O Bandwidth Budget**:
  - Token-bucket rate limiter shared by Flush and Compaction writes (e.g., configurable `bg_io_bandwidth_mb_per_sec: Option<f64>`), directly mirroring Chen Luo Ch. 5.3.1 so experiments can reproducibly create realistic I/O-bound compaction pressure even on fast Apple Silicon NVMe SSDs.
- **Periodic `sync_data`**:
  - Flush/compaction writers optionally call `sync_data` every `periodic_sync_bytes` (default e.g. 16MB, configurable) to bound OS dirty page spikes.

### 3.3 Compaction Scheduler (`compaction.rs`)
- **Partitioned Leveling (LevelDB/RocksDB-style)**:
  - L0 holds flushed SSTables with potentially overlapping key ranges.
  - Levels L1..Lk hold range-partitioned, non-overlapping SSTables of target size `target_sstable_size`.
  - Score computation:
    - `score(L0) = l0_files / l0_compaction_trigger`
    - `score(Li) = level_bytes(Li) / max_bytes(Li)` where `max_bytes(Li) = l1_base_size * T^(i-1)`
  - **Crucial Ch. 5.6.2 knob (`strict_l0_merge_count: bool`)**:
    - When `false` (default LevelDB/RocksDB behavior): L0->L1 compaction merges *all* current L0 files (up to $T'_0$) into L1.
    - When `true` (Chen Luo's Ch. 5.6.2 fix for Testing Phase): L0->L1 compaction merges at most $T_0$ oldest L0 files (plus any overlapping newer L0 files only if required for key ordering correctness, OR oldest $T_0$ files cleanly preserving sequence order when non-overlapping / strictly oldest batch). Be careful about correctness: **never violate LSM recency invariants**! If an older L0 file overlaps a newer L0 file on key `k`, you must either ensure L0->L1 only drops keys below the newest unmerged L0 or merge overlapping L0 files together—document the exact invariant and verify with `proptest`!
  - Configurable compaction worker concurrency (`max_compaction_threads`, supporting both 1 for reproducing Ch. 5.6 and >1 for modern multi-core comparison).
  - Support both `RoundRobin` and `MinOverlap` (choose-best) SSTable selection for L1+ levels.

### 3.4 Write Flow Control Policies (`flow_control.rs`)
- **`NoLimitHardStall` (Theorem 5.1)**:
  - Never delays incoming writes as long as `l0_count < l0_stop_writes_trigger` and `imm_count < max_imm_memtables`.
  - When threshold is hit, blocks writers on a Condvar until background flush/compaction reduces count below threshold.
  - Records exact stall count, total stall time, and max single stall duration.
- **`RateLimiterPacing` (RocksDB/Pebble-style soft pacing)**:
  - Uses soft slowdown threshold `l0_slowdown_trigger` (e.g., 6 or 8) and hard stop threshold `l0_stop_writes_trigger` (e.g., 12), plus compaction debt estimate.
  - Smoothly paces incoming write bytes/sec proportional to remaining headroom toward the stop threshold (using a dynamic token bucket / pacing target based on recent flush/compaction throughput) so writes degrade gracefully instead of oscillating between full-speed bursts and multi-second freezes.
  - Still enforces hard stop at `l0_stop_writes_trigger` as a safety ceiling.

### 3.5 Public API (`db.rs`)
- `DB::open(path, config) -> Result<DB>`
- `put(&self, key: &[u8], value: &[u8]) -> Result<()>`
- `delete(&self, key: &[u8]) -> Result<()>`
- `get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>`
- `scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>>` (or iterator + convenience `scan_vec`)
- `flush(&self) -> Result<()>`
- `metrics(&self) -> MetricsSnapshot`
- Clean `Drop` / `close(self)` joining background threads cleanly without leaks or panics.

---

## 4. Chapter 5 Two-Phase Benchmark Harness (`lsm-bench`)

### 4.1 Closed-System Testing Phase
- Preload dataset (configurable record count & record size, e.g., fast profile for local verification + full profile for deeper runs).
- Drive writes as fast as possible with closed-loop workers, discard warmup period, measure sustainable write throughput $W_{\max}$ (ops/s and MB/s).
- Support comparing `strict_l0_merge_count = false` vs `true` to observe the Ch. 5.6.2 unsustainable throughput inflation phenomenon.

### 4.2 Open-System Running Phase (Zero Coordinated Omission)
- Schedule each write's intended arrival timestamp `t_arrive` on a wall-clock timeline (constant arrival rate $\mu = \rho \cdot W_{\max}$ for configurable utilization $\rho \in \{0.75, 0.85, 0.95\}$, OR bursty arrival alternating normal/burst intervals like Ch. 5 Fig. 5.10).
- Push scheduled requests into an explicit bounded/unbounded request queue consumed by writer threads.
- Measure for every write request:
  - `queue_latency = t_dequeue - t_arrive`
  - `service_latency = t_complete - t_dequeue`
  - `total_latency = t_complete - t_arrive`
- Track client SLA violation rates (e.g., `% writes > 50ms`, `% writes > 200ms`, `% writes > 1000ms`).
- **Mixed Read/Write Mode**:
  - Run concurrent reader threads performing point lookups and/or short range scans (e.g., 50-key range scans) while the open-system write workload runs.
  - Report read throughput and read P50 / P95 / P99 / P99.9 latencies alongside write metrics.
- Emit:
  - Time-series CSV (per-second instantaneous write throughput, read throughput, L0 file count, pending compaction bytes, stall ms).
  - Clean Markdown report written to `docs/stage1-benchmark-report.md` summarizing the actual measured head-to-head comparison between `NoLimitHardStall` and `RateLimiterPacing`.

---

## 5. Strict Quality & Verification Gates (Anti-Slop)

Before declaring Stage 1 complete, ALL of the following MUST pass:
1. **`cargo test --workspace`**:
   - Unit tests for WAL framing + truncated-tail crash recovery.
   - Unit tests for Blocked Bloom Filter (verify 0% false negatives, measured FPR within expected bounds at 10 bits/key).
   - Unit tests for SSTable build/get/scan, Manifest replay, and orphan cleanup.
   - **`proptest` state-machine test (`model_proptest.rs`)**: randomized sequences of `put`, `delete`, `get`, `scan`, `flush`, background compaction, and `reopen` verified against a reference `BTreeMap` across hundreds of cases.
   - **Concurrency stress test (`concurrency.rs`)**: multi-threaded writers + readers + concurrent flushes/compactions asserting no panics, no deadlocks, and full data integrity on reopen.
2. **`cargo clippy --workspace --all-targets -- -D warnings`** passes cleanly with zero warnings.
3. **Real benchmark execution**:
   - Actually run `lsm-bench` in release mode (`cargo run --release -p lsm-bench -- ...`) comparing `NoLimitHardStall` vs `RateLimiterPacing` under both write-only (steady + burst) and mixed read/write workloads (with a realistic bounded background I/O bandwidth budget so compaction pressure genuinely triggers!).
   - Write the real observed numbers and honest technical analysis into `docs/stage1-benchmark-report.md`.
4. **Clean Git commit on personal repo**:
   - Ensure `.gitignore` ignores `/target`, temporary benchmark data directories, etc., and verify `git status` is clean.
