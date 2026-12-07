# Stage 3 · Chapter 6 benchmark results

These experiments use the online controller, flush policies, and simulated cache described in [Chen Luo, Chapter 6](https://asterix.ics.uci.edu/thesis/chen_thesis.pdf#page=151).

## Reproduction and host baseline

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run --release -p lsm-ch6-bench
```

The measured suite started at **2026-12-07T15:53:01Z** and took **366.9 s**, including fixture creation, case setup, and training. Cases ran serially. Each DB used its normal background flush and compaction workers. The two host samples were taken one second apart before fixture creation. The second CPU sample is the immediate pre-run idle baseline.

```text
machdep.cpu.brand_string: Apple M5
hw.physicalcpu: 10
hw.logicalcpu: 10
hw.memsize: 34359738368
ProductName:		macOS
ProductVersion:		26.5.1
BuildVersion:		25F80
File System Personality:   APFS
Protocol:                  Apple Fabric
Disk Size:                 994.6 GB (994610155520 Bytes) (exactly 1942597960 512-Byte-Units)
Solid State:               Yes
Load Avg: 5.17, 5.88, 5.75
CPU usage: 30.28% user, 32.67% sys, 37.3% idle
PhysMem: 30G used (3935M wired, 10G compressor), 700M unused.
Disks: 1006286570/15T read, 383524273/14T written.
Load Avg: 5.17, 5.88, 5.75
CPU usage: 19.95% user, 18.8% sys, 61.96% idle
PhysMem: 30G used (3959M wired, 10G compressor), 655M unused.
Disks: 1006293141/15T read, 383524276/14T written.
rustc 1.100.1 (20ddd0171 2026-11-25)
```

Workloads use deterministic operation streams and 1,024-byte values with 8-byte keys, on fresh copies of settled SSTables. Row blocks target 4,096 bytes. Each tree has three physical levels including L0. SSTable traffic counts engine file bytes read or written for data blocks, flushes and merges. It excludes WAL and metadata reads, counts SSTable output metadata as part of each written file, and can be served by the operating system page cache. WAL appends use buffered writes with normal sync on rotation and close. The shared-log flush threshold for MinLsn and Optimal is 24 MiB. MiB and KiB are binary throughout. CSV column names retain the specification's `mb` and `kb` spelling.

## Experiment 1 · Multi-LSM flush policies

Eight trees started with **83.11 MiB** in live SSTables and ran 98304 point updates per case. The timed interval includes the final drain. Memory shares are pooled byte occupancy sampled every 211 operations, with active and immutable memtables included. The uniform 50–50 case uses two equal groups of four trees. The skewed cases use two hot and six cold trees. Write amplification divides SSTable bytes written by submitted key and value bytes. Memory and log flush counts exclude the explicit final drain.

### 8 MiB write memory, 80–20 skew

| Policy | Ops/s | Write amplification | Memory flushes | Log flushes | Hot memory share |
| --- | ---: | ---: | ---: | ---: | ---: |
| Static | 13494 | 4.648 | 100 | 0 | 26.4% |
| MaxMemory | 19899 | 3.639 | 48 | 0 | 33.7% |
| MinLsn | 19115 | 3.277 | 65 | 0 | 78.5% |
| Optimal | 21177 | 3.183 | 43 | 0 | 62.3% |

The [full flush-policy sweep](stage3-ch6-flush-policies.csv) includes all 32 cases, including independent runs of the shared 8 MiB, 80–20 setting.

## Experiment 2 · Measured cost curves and tuner accuracy

Four trees started with **66.49 MiB** in live SSTables. Each fixed split warmed on 16384 operations and was scored on another 65536 with 50% writes. Both intervals end with a drain. Writes apply 80% of updates to keys 0–1,023 and 20% to keys 1,024–2,047. Reads target keys 2,048–4,351 80% of the time and the full keyspace otherwise. The workloads in Experiments 3 and 4 use the same key distributions. Weighted cost is 2 × write KiB/op + merge read KiB/op + query read KiB/op.

The tuner trained for 12 live windows of 24576 operations from 1 MiB of write memory. Its final allocation was scored on the same fresh fixture, warmup and scoring trace as the grid. `opt` is the minimum over that budget's sampled grid. It is a discrete reference, so a tuned allocation between grid points can score lower.

### 16 MiB static grid

| Write MiB | Cache MiB | Write KiB/op | Merge read KiB/op | Query read KiB/op | Weighted KiB/op |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 15 | 1.783 | 1.737 | 0.966 | 6.270 |
| 2 | 14 | 1.079 | 1.008 | 0.805 | 3.972 |
| 4 | 12 | 0.745 | 0.683 | 0.739 | 2.912 |
| 6 | 10 | 0.546 | 0.479 | 0.790 | 2.362 |
| 8 | 8 | 0.453 | 0.375 | 0.865 | 2.146 |
| 10 | 6 | 0.427 | 0.353 | 0.979 | 2.186 |
| 12 | 4 | 0.379 | 0.286 | 1.146 | 2.191 |
| 14 | 2 | 0.336 | 0.226 | 1.324 | 2.221 |

### Tuned versus fixed splits

| Total MiB | Grid-optimal write MiB | Grid best KiB/op | Tuned write MiB | Tuned KiB/op | 1 MiB KiB/op | 50/50 KiB/op | Tuned vs grid |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 12 | 8.000 | 2.445 | 5.577 | 2.607 | 6.397 | 2.612 | +6.6% |
| 16 | 8.000 | 2.146 | 6.284 | 2.227 | 6.270 | 2.146 | +3.8% |
| 24 | 14.000 | 1.582 | 9.761 | 1.654 | 6.000 | 1.593 | +4.5% |

[All grid points and comparison rows](stage3-ch6-cost-curve.csv).

## Experiment 3 · Write ratio and tuner mechanics

Each case ran 14 windows of 24576 operations with equal read and write weights. The final allocation is the decision after window 14. The last-three cost averages use the allocations in force during windows 12–14.

| Total MiB | Writes | Final write MiB | First window KiB/op | Last three mean KiB/op |
| ---: | ---: | ---: | ---: | ---: |
| 12 | 10% | 2.200 | 1.618 | 1.518 |
| 12 | 25% | 2.581 | 2.336 | 2.191 |
| 12 | 50% | 4.948 | 4.060 | 2.401 |
| 24 | 10% | 3.431 | 1.285 | 0.570 |
| 24 | 25% | 6.281 | 1.945 | 1.084 |
| 24 | 50% | 9.664 | 3.740 | 1.321 |

[Per-window costs, allocations and derivatives](stage3-ch6-tuner-mechanics.csv).

## Experiment 4 · Phase shift and shrinking-region caps

The 16 MiB budget started with 1 MiB of write memory. The mix changes from 50% to 5% writes after window 10 and runs through window 22. The write, merge and query read counters use 4,096-byte page equivalents in the derivatives. The step cap applies to the memory region that shrinks. The CSV records the budgets used during each window, throughput includes eligible compaction catch-up, and the table records the decisions made after those windows. The halfway threshold gives back half of the allocation above the 1 MiB starting point. Reversals count changes in the direction of nonzero tuning steps after the shift.

| Cap | At shift write MiB | Lowest after shift MiB | Final write MiB | Windows to halfway | Reversals | Last three weighted KiB/op |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10% | 6.570 | 2.433 | 2.433 | 6 | 0 | 0.796 |
| 30% | 6.487 | 1.591 | 2.074 | 4 | 3 | 1.375 |
| 50% | 6.493 | 1.185 | 2.381 | 4 | 3 | 1.600 |
| 100% | 6.476 | 1.000 | 2.461 | 4 | 4 | 1.465 |

[Per-window response and throughput](stage3-ch6-tuner-responsiveness.csv).

## Observations from this run

At 8 MiB and 80–20 skew, Optimal cut SSTable write amplification by 31.5% relative to Static in the memory sweep. The policy with the lowest amplification changed with the budget. MaxMemory led at 2 MiB, Optimal at 4 and 8 MiB, and MinLsn at 16 MiB. The independent 8 MiB, 80–20 repeat also put MinLsn slightly ahead of Optimal. Background flush and compaction timing can change the grouping of writes even with the same request trace. All 32 cases stayed below the shared-log trigger. The cold-tree log-truncation regression covers that trigger separately.

The 16 MiB cost curve bottoms out at the 8 MiB split. Query read cost also fell between the 1 and 4 MiB write allocations, despite the smaller cache. Across all three budgets, the tuner cut weighted I/O by 59–72% from the 1 MiB split and ended within 3.8–6.6% of the grid minimum. The 50/50 split scored lower than the tuned allocation at 16 and 24 MiB.

The larger caps gave back write memory faster after the phase shift. The 100% cap reached the 1 MiB floor and then allocated more write memory again. The 10% cap made no reversals and had the lowest last-three-window weighted I/O. The throughput figures reflect the recorded host load, with 61.96% CPU idle immediately before the suite.
