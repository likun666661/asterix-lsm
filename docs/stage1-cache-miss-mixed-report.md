# Stage 1 benchmark report

## Configuration

- Preload 64000 keys with 1024-byte values and 8-byte keys. Seed 42. Key selection Uniform (Zipf exponent 1.15). The same settled preload was copied to each run. Initial file counts by level were [0, 9, 33, 99, 0, 0].
- 2 writers and 4 closed-loop readers in mixed runs, with 50% of read requests using scans of 100 keys. Readers continued while queued writes drained.
- Flush and compaction shared a 10.000 MB/s SSTable output budget. Each run used 1 compaction worker(s), MinOverlap selection, 256 KiB memtables, up to 3 immutable memtables, 512 KiB output partitions, and 8 KiB data blocks.
- L0 compaction / slowdown / stop thresholds were 3 / 5 / 16. L1 budget was 4 MiB with a 4× multiplier and 6 levels including L0. Decoded block cache was 2 MiB. Periodic SSTable sync was 16 MiB and per-write WAL sync was false.
- Open arrivals ran for 64 s at 95% of the strict closed-system rate. Burst cycles used 24 s normal and 8 s high at a 12.00× rate ratio, normalized to the same scheduled mean. Strict L0 batching in the open phase was true. Policy IDs `hard-stall` and `pacing` denote `NoLimitHardStall` and `RateLimiterPacing`.

## Closed-system testing

Both runs used NoLimitHardStall with a 12 s warmup and 30 s measured window. Throughput counts writes that began and completed inside the measured window. MB/s includes the logical key and value bytes.

| L0 batching | Writes | Wmax ops/s | Wmax MB/s | Mean L0 inputs/job | Hard-stall s | L0 hard-stall s | Compaction debt at cutoff (bytes) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Elastic | 35907 | 1196.90 | 1.235 | 13.55 | 27.612 | 22.087 | 43787613 |
| Strict | 12289 | 409.63 | 0.423 | 3.00 | 29.216 | 27.580 | 21536060 |

## Open-system running

Each scheduled write retained its intended monotonic timestamp through dispatch, queueing, and completion. The elapsed time used for achieved throughput includes queue drain. Hard-stall durations are database-wide blocked intervals. L0 stall time is the portion at the L0 stop threshold. SSTable write amplification covers work completed during the run and excludes the WAL.

| Workload | Policy | Offered ops/s | Writes completed | Write ops/s | Point ops/s | Scan ops/s | Drain s | Hard stalls | Hard-stall s | Longest stall ms | L0 stalls | L0 stall s | Paced writes | SSTable WA | Debt at end (bytes) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| mixed-burst | hard-stall | 389.15 | 24906 | 387.13 | 36385.45 | 36359.91 | 0.335 | 1 | 0.331 | 331.105 | 1 | 0.331 | 0 | 10.340 | 9133156 |
| mixed-burst | pacing | 389.15 | 24906 | 366.76 | 35078.07 | 35055.38 | 3.908 | 2 | 0.062 | 53.949 | 0 | 0.000 | 12285 | 10.936 | 4745714 |

### Latency and SLA

Latency is in milliseconds. SLA columns are percentages strictly greater than each threshold. Read times measure the point or scan call in closed-loop readers.

| Workload | Policy | Measurement | Samples | P50 | P90 | P95 | P99 | P99.9 | >50 ms % | >200 ms % | >1000 ms % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| mixed-burst | hard-stall | Write queue | 24906 | 0.176 | 1.970 | 2.333 | 6.992 | 12.820 | 0.000 | 0.000 | 0.000 |
| mixed-burst | hard-stall | Write service | 24906 | 0.041 | 0.099 | 1.887 | 4.452 | 12.255 | 0.004 | 0.004 | 0.000 |
| mixed-burst | hard-stall | Write total | 24906 | 0.223 | 2.386 | 3.635 | 9.101 | 15.163 | 0.004 | 0.004 | 0.000 |
| mixed-burst | hard-stall | Point lookup | 2340869 | 0.005 | 0.008 | 0.010 | 0.028 | 0.125 | 0.000 | 0.000 | 0.000 |
| mixed-burst | hard-stall | Short scan | 2339226 | 0.092 | 0.131 | 0.151 | 0.212 | 0.802 | 0.000 | 0.000 | 0.000 |
| mixed-burst | pacing | Write queue | 24906 | 97.845 | 2428.502 | 2929.721 | 3814.719 | 3961.520 | 56.123 | 41.131 | 24.428 |
| mixed-burst | pacing | Write service | 24906 | 0.945 | 4.633 | 6.955 | 12.526 | 20.185 | 0.008 | 0.000 | 0.000 |
| mixed-burst | pacing | Write total | 24906 | 99.615 | 2432.696 | 2933.916 | 3818.914 | 3963.617 | 56.360 | 41.239 | 24.460 |
| mixed-burst | pacing | Point lookup | 2382098 | 0.005 | 0.009 | 0.011 | 0.033 | 0.223 | 0.000 | 0.000 | 0.000 |
| mixed-burst | pacing | Short scan | 2380557 | 0.092 | 0.139 | 0.166 | 0.226 | 1.834 | 0.000 | 0.000 | 0.000 |
