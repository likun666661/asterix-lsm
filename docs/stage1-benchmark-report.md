# Stage 1 benchmark report

Recorded on December 7, 2026 on an Apple M5 Mac with 10 CPU cores, 32 GiB of RAM, macOS 26.5.1, and APFS. The release build used Rust 1.100.1. The recorded time series includes both calibration runs and all eight open runs. [Per-second CSV](stage1-benchmark-timeseries.csv).

## Findings

- **Calibration.** Elastic batching measured 1,287.78 writes/s, 62.9% above the strict result of 790.72 writes/s. It merged eight L0 files per job during the measured interval, compared with three under strict mode. The larger batch let more L0 files share a destination rewrite. This is the batching effect described in Luo's Chapter 5.6.2. Each open run used the strict result to set the same 751.18 writes/s mean and completed all 27,043 scheduled requests. [Luo dissertation, Chapter 5](https://asterix.ics.uci.edu/thesis/chen_thesis.pdf).
- **Steady traffic.** All four steady runs completed without hard stalls or pacing. End-to-end write P99 was 8.50–9.71 ms. The steady mixed runs exercised the same read workload with service-time P99 below 0.05 ms for both points and scans.
- **Write-only bursts.** Pacing cut time blocked at the L0 ceiling from 4.016 s to 0.210 s and reduced the longest hard stall from 681 ms to 143 ms. Write service P99.9 fell from 56.3 ms to 35.0 ms. The backlog moved into the request queue. Queue P99 rose from 591 ms to 1,674 ms, and the share of writes above 200 ms rose from 11.925% to 37.278%.
- **Mixed bursts.** Pacing cut L0 stall time from 3.225 s to 0.317 s. End-to-end write P99 rose from 506 ms to 1,378 ms and the share above one second rose from 0% to 12.621%. Point P99.9 was 0.017 ms under both policies. Scan P99.9 moved from 0.078 ms to 0.070 ms. In the steady mixed runs, scan P99.9 was 0.072 ms for hard stalls and 0.085 ms for pacing with no pacing activations, which gives context for the size of the measured read differences.

These measurements cover one repetition per condition on a cache-sized dataset. The 8 MB/s limit applies to SSTable output. The WAL was synced at rotation, and readers were closed-loop. The write latency results describe the scheduled client queue through completion. The read results describe the service times and achieved throughput of two concurrent readers.

## Configuration

- Preload 16,000 keys with 1,024-byte values and 8-byte keys. Seed 42. Uniform key selection. The same settled preload was copied to each run. Initial file counts by level were [1, 4, 18, 15, 0, 0].
- 2 writers and 2 closed-loop readers in mixed runs, with 10% of read requests using scans of 50 keys. Readers continued while queued writes drained.
- Flush and compaction shared an 8.000 MB/s SSTable output budget. Each run used one compaction worker, MinOverlap selection, 256 KiB memtables, up to 3 immutable memtables, 512 KiB output partitions, and 8 KiB data blocks.
- L0 compaction / slowdown / stop thresholds were 3 / 5 / 8. L1 budget was 2 MiB with a 4× multiplier and 6 levels including L0. Decoded block cache was 32 MiB. Periodic SSTable sync was 16 MiB and per-write WAL sync was false.
- Open arrivals ran for 36 s at 95% of the strict closed-system rate. Burst cycles used 8 s normal and 4 s high at an 8.00× rate ratio, normalized to the same scheduled mean. Strict L0 batching in the open phase was false. Policy IDs `hard-stall` and `pacing` denote `NoLimitHardStall` and `RateLimiterPacing`.

## Closed-system testing

Both runs used NoLimitHardStall with a 12 s warmup and 32 s measured window. Throughput counts writes that began and completed inside the measured window. MB/s includes the logical key and value bytes.

| L0 batching | Writes | Wmax ops/s | Wmax MB/s | Mean L0 inputs/job | Hard-stall s | L0 hard-stall s | Compaction debt at cutoff (bytes) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Elastic | 41209 | 1287.78 | 1.329 | 8.00 | 29.257 | 21.258 | 12907767 |
| Strict | 25303 | 790.72 | 0.816 | 3.00 | 30.322 | 25.697 | 12613681 |

## Open-system running

Each scheduled write retained its intended monotonic timestamp through dispatch, queueing, and completion. The elapsed time used for achieved throughput includes queue drain. Hard-stall durations are database-wide blocked intervals. L0 stall time is the portion at the L0 stop threshold. SSTable write amplification covers work completed during the run and excludes the WAL.

| Workload | Policy | Offered ops/s | Writes completed | Write ops/s | Point ops/s | Scan ops/s | Drain s | Hard stalls | Hard-stall s | Longest stall ms | L0 stalls | L0 stall s | Paced writes | SSTable WA | Debt at end (bytes) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| steady | hard-stall | 751.18 | 27043 | 751.13 | 0.00 | 0.00 | 0.003 | 0 | 0.000 | 0.000 | 0 | 0.000 | 0 | 7.667 | 44633 |
| steady | pacing | 751.18 | 27043 | 751.18 | 0.00 | 0.00 | 0.001 | 0 | 0.000 | 0.000 | 0 | 0.000 | 0 | 7.667 | 44633 |
| burst | pacing | 751.18 | 27043 | 720.76 | 0.00 | 0.00 | 1.520 | 17 | 0.765 | 143.047 | 3 | 0.210 | 7893 | 6.392 | 2822289 |
| burst | hard-stall | 751.18 | 27043 | 739.76 | 0.00 | 0.00 | 0.556 | 24 | 4.496 | 681.464 | 12 | 4.016 | 0 | 6.033 | 3789808 |
| mixed | hard-stall | 751.18 | 27043 | 751.19 | 639683.46 | 71027.47 | 0.000 | 0 | 0.000 | 0.000 | 0 | 0.000 | 0 | 7.667 | 44633 |
| mixed | pacing | 751.18 | 27043 | 751.06 | 591909.09 | 65717.83 | 0.002 | 0 | 0.000 | 0.000 | 0 | 0.000 | 0 | 7.676 | 44633 |
| mixed-burst | pacing | 751.18 | 27043 | 723.06 | 685337.41 | 76105.51 | 1.401 | 20 | 0.969 | 170.881 | 3 | 0.317 | 7576 | 6.365 | 2632764 |
| mixed-burst | hard-stall | 751.18 | 27043 | 750.65 | 676351.72 | 75120.08 | 0.026 | 26 | 3.828 | 597.649 | 12 | 3.225 | 0 | 6.037 | 4675034 |

### Latency and SLA

Latency is in milliseconds. SLA columns are percentages strictly greater than each threshold. Read times measure the point or scan call in closed-loop readers.

| Workload | Policy | Measurement | Samples | P50 | P90 | P95 | P99 | P99.9 | >50 ms % | >200 ms % | >1000 ms % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| steady | hard-stall | Write queue | 27043 | 0.284 | 0.345 | 1.042 | 6.730 | 13.173 | 0.000 | 0.000 | 0.000 |
| steady | hard-stall | Write service | 27043 | 0.050 | 0.203 | 2.308 | 5.050 | 13.345 | 0.000 | 0.000 | 0.000 |
| steady | hard-stall | Write total | 27043 | 0.340 | 1.939 | 3.500 | 9.273 | 16.097 | 0.000 | 0.000 | 0.000 |
| steady | pacing | Write queue | 27043 | 0.284 | 0.339 | 0.961 | 6.730 | 12.321 | 0.000 | 0.000 | 0.000 |
| steady | pacing | Write service | 27043 | 0.046 | 0.192 | 2.324 | 5.169 | 13.672 | 0.000 | 0.000 | 0.000 |
| steady | pacing | Write total | 27043 | 0.336 | 1.863 | 3.518 | 9.429 | 15.139 | 0.000 | 0.000 | 0.000 |
| burst | pacing | Write queue | 27043 | 58.950 | 1135.608 | 1311.769 | 1673.527 | 1753.219 | 51.167 | 37.159 | 13.645 |
| burst | pacing | Write service | 27043 | 0.058 | 3.400 | 4.993 | 10.707 | 34.996 | 0.055 | 0.000 | 0.000 |
| burst | pacing | Write total | 27043 | 60.326 | 1137.705 | 1312.817 | 1674.576 | 1754.268 | 51.366 | 37.278 | 13.700 |
| burst | hard-stall | Write queue | 27043 | 0.806 | 237.896 | 376.701 | 591.397 | 684.720 | 21.329 | 11.851 | 0.000 |
| burst | hard-stall | Write service | 27043 | 0.036 | 0.128 | 0.514 | 6.029 | 56.263 | 0.122 | 0.059 | 0.000 |
| burst | hard-stall | Write total | 27043 | 0.961 | 239.206 | 378.536 | 592.445 | 685.244 | 21.455 | 11.925 | 0.000 |
| mixed | hard-stall | Write queue | 27043 | 0.276 | 0.309 | 0.630 | 5.878 | 11.493 | 0.000 | 0.000 | 0.000 |
| mixed | hard-stall | Write service | 27043 | 0.017 | 0.082 | 2.134 | 5.022 | 12.108 | 0.000 | 0.000 | 0.000 |
| mixed | hard-stall | Write total | 27043 | 0.293 | 1.633 | 3.203 | 8.503 | 14.033 | 0.000 | 0.000 | 0.000 |
| mixed | hard-stall | Point lookup | 23028821 | 0.001 | 0.001 | 0.001 | 0.002 | 0.020 | 0.000 | 0.000 | 0.000 |
| mixed | hard-stall | Short scan | 2557013 | 0.017 | 0.025 | 0.027 | 0.038 | 0.072 | 0.000 | 0.000 | 0.000 |
| mixed | pacing | Write queue | 27043 | 0.276 | 0.324 | 0.830 | 7.119 | 30.392 | 0.007 | 0.000 | 0.000 |
| mixed | pacing | Write service | 27043 | 0.021 | 0.092 | 2.224 | 5.480 | 12.911 | 0.007 | 0.000 | 0.000 |
| mixed | pacing | Write total | 27043 | 0.299 | 1.807 | 3.398 | 9.708 | 33.047 | 0.015 | 0.000 | 0.000 |
| mixed | pacing | Point lookup | 21312503 | 0.001 | 0.001 | 0.001 | 0.002 | 0.027 | 0.000 | 0.000 | 0.000 |
| mixed | pacing | Short scan | 2366261 | 0.017 | 0.026 | 0.029 | 0.044 | 0.085 | 0.000 | 0.000 | 0.000 |
| mixed-burst | pacing | Write queue | 27043 | 60.097 | 1062.732 | 1189.085 | 1375.732 | 1456.472 | 51.355 | 38.228 | 12.539 |
| mixed-burst | pacing | Write service | 27043 | 0.020 | 3.191 | 4.923 | 10.756 | 38.863 | 0.078 | 0.000 | 0.000 |
| mixed-burst | pacing | Write total | 27043 | 61.374 | 1064.305 | 1190.134 | 1377.829 | 1457.521 | 51.536 | 38.335 | 12.621 |
| mixed-burst | pacing | Point lookup | 25632230 | 0.001 | 0.001 | 0.001 | 0.002 | 0.017 | 0.000 | 0.000 | 0.000 |
| mixed-burst | pacing | Short scan | 2846414 | 0.015 | 0.025 | 0.028 | 0.038 | 0.070 | 0.000 | 0.000 | 0.000 |
| mixed-burst | hard-stall | Write queue | 27043 | 0.868 | 237.502 | 335.020 | 505.151 | 586.678 | 22.283 | 12.347 | 0.000 |
| mixed-burst | hard-stall | Write service | 27043 | 0.014 | 0.064 | 0.240 | 4.755 | 55.345 | 0.122 | 0.052 | 0.000 |
| mixed-burst | hard-stall | Write total | 27043 | 0.920 | 238.551 | 336.069 | 506.200 | 588.251 | 22.379 | 12.414 | 0.000 |
| mixed-burst | hard-stall | Point lookup | 24366383 | 0.001 | 0.001 | 0.001 | 0.002 | 0.017 | 0.000 | 0.000 | 0.000 |
| mixed-burst | hard-stall | Short scan | 2706291 | 0.015 | 0.025 | 0.029 | 0.041 | 0.078 | 0.000 | 0.000 | 0.000 |

## Reproduce

```sh
export PATH="$HOME/.cargo/bin:$PATH"
cargo run --release -p lsm-bench -- \
  --profile quick --workload all \
  --warmup-secs 12 --closed-secs 32 --open-secs 36 --utilization 0.95 \
  --normal-secs 8 --burst-secs 4 --burst-ratio 8 --io-mb-per-sec 8 \
  --csv docs/stage1-benchmark-timeseries.csv \
  --report docs/stage1-benchmark-report.md
```

The CLI writes fresh tables to its output paths. Use alternate paths to preserve this recorded run and its analysis.
