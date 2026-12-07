# Stage 2 — Chapter 4 benchmark results

Observed release-mode run on `macos/aarch64` with 10 available CPUs. Suite elapsed 569.89 s (excludes compilation).

```sh
PATH="$HOME/.cargo/bin:$PATH" cargo run --release -p lsm-ch4-bench -- --records 100000 --payload-bytes 550 --seed 4622 --repetitions 3 --output docs
```

100000 initial rows × 550 payload bytes. Each tree has a 4 MiB decoded block cache; query trials start with empty decoded caches. The OS page cache is not cleared: block reads are file fetches/decodes, not necessarily physical device I/O. Query rows report the median-latency sample (upper median for even repetition counts). WAL sync is deferred to rotation/checkpoint. Ingestion includes flush and compaction drain; SQL timings include planning and collection.

## 2.1 Navigation and selectivity

Primary SSTables per level: `[1, 7, 13, 0, 0]`. Initial users are a seeded permutation of PKs, so user selectivity does not imply PK locality.

- `naive-sorted` beats full scan at 0.010000%, 0.100000%, 1.000000%, 5.000000%, 10.000000%, 20.000000%. Observed crossover bracket(s): 20.000000%–50.000000%.
- `batched` beats full scan at 0.010000%, 0.100000%, 1.000000%, 5.000000%, 10.000000%, 20.000000%. Observed crossover bracket(s): 20.000000%–50.000000%.
- `batched-stateful` beats full scan at 0.010000%, 0.100000%, 1.000000%, 5.000000%, 10.000000%, 20.000000%, 50.000000%. Observed crossover bracket(s): 50.000000%–70.000000%.

Crossover brackets describe the measured grid; they do not interpolate an unmeasured percentage.

CSV: [`stage2-ch4-navigation.csv`](stage2-ch4-navigation.csv).

| selectivity_pct | path | rows | ms | primary_blocks | secondary_blocks | bloom_checks | bloom_positives | cache_hits | cache_misses |
|---|---|---|---|---|---|---|---|---|---|
| 0.010000 | naive-sorted | 10 | 0.063083 | 10 | 2 | 10 | 10 | 0 | 10 |
| 0.010000 | batched | 10 | 0.033833 | 10 | 2 | 10 | 10 | 0 | 10 |
| 0.010000 | batched-stateful | 10 | 0.026959 | 10 | 2 | 10 | 10 | 0 | 10 |
| 0.010000 | full-scan | 10 | 67.089959 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 0.100000 | naive-sorted | 100 | 0.521208 | 100 | 2 | 100 | 100 | 0 | 100 |
| 0.100000 | batched | 100 | 0.537333 | 100 | 2 | 100 | 100 | 0 | 100 |
| 0.100000 | batched-stateful | 100 | 0.452667 | 100 | 2 | 100 | 100 | 0 | 100 |
| 0.100000 | full-scan | 100 | 58.756500 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 1.000000 | naive-sorted | 1000 | 5.543583 | 1000 | 7 | 1000 | 1000 | 0 | 1000 |
| 1.000000 | batched | 1000 | 4.681583 | 1000 | 7 | 1000 | 1000 | 0 | 1000 |
| 1.000000 | batched-stateful | 1000 | 4.850416 | 1000 | 7 | 1000 | 1000 | 0 | 1000 |
| 1.000000 | full-scan | 1000 | 57.893459 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 5.000000 | naive-sorted | 5000 | 20.967375 | 3703 | 29 | 5000 | 5000 | 1297 | 3703 |
| 5.000000 | batched | 5000 | 14.098667 | 3703 | 29 | 5000 | 5000 | 1297 | 3703 |
| 5.000000 | batched-stateful | 5000 | 12.547750 | 3703 | 29 | 5000 | 5000 | 0 | 3703 |
| 5.000000 | full-scan | 5000 | 46.825083 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 10.000000 | naive-sorted | 10000 | 20.576458 | 4853 | 57 | 10000 | 10000 | 5147 | 4853 |
| 10.000000 | batched | 10000 | 19.652375 | 4853 | 57 | 10000 | 10000 | 5147 | 4853 |
| 10.000000 | batched-stateful | 10000 | 15.238500 | 4853 | 57 | 10000 | 10000 | 0 | 4853 |
| 10.000000 | full-scan | 10000 | 36.398209 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 20.000000 | naive-sorted | 20000 | 26.004416 | 7167 | 113 | 20000 | 20000 | 12833 | 7167 |
| 20.000000 | batched | 20000 | 25.525916 | 7168 | 113 | 20000 | 20000 | 12832 | 7168 |
| 20.000000 | batched-stateful | 20000 | 23.150667 | 7168 | 113 | 20000 | 20000 | 0 | 7168 |
| 20.000000 | full-scan | 20000 | 39.824209 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 50.000000 | naive-sorted | 50000 | 51.960417 | 7700 | 283 | 50000 | 50000 | 42300 | 7700 |
| 50.000000 | batched | 50000 | 41.286834 | 7702 | 283 | 50000 | 50000 | 42298 | 7702 |
| 50.000000 | batched-stateful | 50000 | 35.520625 | 7702 | 283 | 50000 | 50000 | 0 | 7702 |
| 50.000000 | full-scan | 50000 | 37.612167 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 70.000000 | naive-sorted | 70000 | 53.204500 | 7700 | 396 | 70000 | 70000 | 62300 | 7700 |
| 70.000000 | batched | 70000 | 50.553750 | 7701 | 396 | 70000 | 70000 | 62299 | 7701 |
| 70.000000 | batched-stateful | 70000 | 43.530667 | 7701 | 396 | 70000 | 70000 | 3 | 7701 |
| 70.000000 | full-scan | 70000 | 38.819333 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 90.000000 | naive-sorted | 90000 | 59.445584 | 7700 | 509 | 90000 | 90000 | 82300 | 7700 |
| 90.000000 | batched | 90000 | 55.501625 | 7702 | 509 | 90000 | 90000 | 82298 | 7702 |
| 90.000000 | batched-stateful | 90000 | 46.089958 | 7702 | 509 | 90000 | 90000 | 3 | 7702 |
| 90.000000 | full-scan | 90000 | 37.333542 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 100.000000 | naive-sorted | 100000 | 63.245833 | 7700 | 566 | 100000 | 100000 | 92300 | 7700 |
| 100.000000 | batched | 100000 | 82.375333 | 7702 | 566 | 100000 | 100000 | 92298 | 7702 |
| 100.000000 | batched-stateful | 100000 | 60.431000 | 7702 | 566 | 100000 | 100000 | 4 | 7702 |
| 100.000000 | full-scan | 100000 | 39.166375 | 7700 | 0 | 0 | 0 | 0 | 0 |

## 2.2 Upsert ingestion

Historical updates draw from the initial ID population with replacement. Zipf has exponent 0.99; append IDs are new. Repair time is cumulative worker callback time for merge or explicit pass time for standalone (it can overlap ingestion). Block columns count foreground/cache-backed fetches, not streaming compaction reads.

CSV: [`stage2-ch4-ingestion.csv`](stage2-ch4-ingestion.csv).

| strategy | updates_pct | distribution | writes | ms | records_per_second | primary_blocks | pki_blocks | repair_ms | merge_rejected |
|---|---|---|---|---|---|---|---|---|---|
| eager | 0 | uniform | 50000 | 2382.878917 | 20983.021690 | 0 | 0 | 0.000000 | 0 |
| eager | 50 | uniform | 50000 | 3097.429166 | 16142.419187 | 23682 | 0 | 0.000000 | 0 |
| eager | 50 | zipf-0.99 | 50000 | 4006.357792 | 12480.163429 | 12115 | 0 | 0.000000 | 0 |
| validation | 0 | uniform | 50000 | 16852.426500 | 2966.931795 | 0 | 0 | 0.000000 | 0 |
| validation | 50 | uniform | 50000 | 21582.679250 | 2316.672523 | 0 | 0 | 0.000000 | 0 |
| validation | 50 | zipf-0.99 | 50000 | 16339.108291 | 3060.142519 | 0 | 0 | 0.000000 | 0 |
| validation-merge | 0 | uniform | 50000 | 42493.223333 | 1176.658208 | 0 | 119344 | 2627.177842 | 0 |
| validation-merge | 50 | uniform | 50000 | 17011.404917 | 2939.204624 | 0 | 121664 | 2085.932333 | 12599 |
| validation-merge | 50 | zipf-0.99 | 50000 | 18130.294083 | 2757.815167 | 0 | 111376 | 1906.916168 | 16957 |
| validation-standalone | 0 | uniform | 50000 | 2188.335125 | 22848.419983 | 0 | 556 | 49.477792 | 0 |
| validation-standalone | 50 | uniform | 50000 | 3207.728917 | 15587.352078 | 0 | 488 | 494.069917 | 0 |
| validation-standalone | 50 | zipf-0.99 | 50000 | 2719.928375 | 18382.837011 | 0 | 475 | 394.549333 | 0 |
| mutable-bitmap | 0 | uniform | 50000 | 2890.275875 | 17299.386689 | 0 | 0 | 0.000000 | 0 |
| mutable-bitmap | 50 | uniform | 50000 | 3361.085458 | 14876.146598 | 0 | 18462 | 0.000000 | 0 |
| mutable-bitmap | 50 | zipf-0.99 | 50000 | 2828.332750 | 17678.259392 | 0 | 8463 | 0.000000 | 0 |

## 2.3 Range pruning

Initial timestamps occupy days 0–182.5. An equally long stream follows in timestamp order, with 50% historical updates and 50% appends. Old windows start at day zero; recent windows end at day 365.

- `eager` pruned/total components for the five old windows: 2/35, 2/35, 2/35, 0/35, 0/35.
- `validation` pruned/total components for the five old windows: 0/35, 0/35, 0/35, 0/35, 0/35.
- `mutable-bitmap` pruned/total components for the five old windows: 34/35, 34/35, 31/35, 23/35, 13/35.

Partitions with both old and recent live rows remain candidates even with bitmaps; pruning is not a per-row index.

CSV: [`stage2-ch4-pruning.csv`](stage2-ch4-pruning.csv).

| strategy | window | days | rows | ms | components_total | components_pruned | components_scanned | entries_scanned | entries_bitmap_skipped | blocks_read |
|---|---|---|---|---|---|---|---|---|---|---|
| eager | old | 1 | 326 | 50.655084 | 35 | 2 | 33 | 166849 | 0 | 12847 |
| eager | recent | 1 | 548 | 23.758334 | 35 | 18 | 17 | 86121 | 0 | 6631 |
| eager | old | 7 | 2307 | 50.143875 | 35 | 2 | 33 | 166849 | 0 | 12847 |
| eager | recent | 7 | 3821 | 27.819958 | 35 | 18 | 17 | 86121 | 0 | 6631 |
| eager | old | 30 | 9950 | 63.905791 | 35 | 2 | 33 | 166849 | 0 | 12847 |
| eager | recent | 30 | 16094 | 38.782291 | 35 | 18 | 17 | 86121 | 0 | 6631 |
| eager | old | 90 | 29831 | 80.418875 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| eager | recent | 90 | 46531 | 48.232292 | 35 | 13 | 22 | 112031 | 0 | 8626 |
| eager | old | 180 | 59780 | 91.235959 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| eager | recent | 180 | 88291 | 48.000792 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 1 | 326 | 61.312042 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 1 | 548 | 42.703208 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 7 | 2307 | 58.187833 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 7 | 3821 | 42.515958 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 30 | 9950 | 59.938834 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 30 | 16094 | 38.388834 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 90 | 29831 | 51.257375 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 90 | 46531 | 40.214917 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 180 | 59780 | 55.234542 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 180 | 88291 | 47.504000 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| mutable-bitmap | old | 1 | 326 | 0.957834 | 35 | 34 | 1 | 5182 | 2049 | 399 |
| mutable-bitmap | recent | 1 | 548 | 8.887500 | 35 | 27 | 8 | 39350 | 0 | 3030 |
| mutable-bitmap | old | 7 | 2307 | 1.008208 | 35 | 34 | 1 | 5182 | 2049 | 399 |
| mutable-bitmap | recent | 7 | 3821 | 8.898959 | 35 | 27 | 8 | 39350 | 0 | 3030 |
| mutable-bitmap | old | 30 | 9950 | 5.150250 | 35 | 31 | 4 | 20728 | 8215 | 1596 |
| mutable-bitmap | recent | 30 | 16094 | 11.457125 | 35 | 26 | 9 | 44532 | 0 | 3429 |
| mutable-bitmap | old | 90 | 29831 | 17.116916 | 35 | 23 | 12 | 59964 | 18956 | 4617 |
| mutable-bitmap | recent | 90 | 46531 | 27.512542 | 35 | 17 | 18 | 90965 | 3532 | 7004 |
| mutable-bitmap | old | 180 | 59780 | 33.401041 | 35 | 13 | 22 | 111464 | 26724 | 8583 |
| mutable-bitmap | recent | 180 | 88291 | 45.225042 | 35 | 9 | 26 | 132270 | 9159 | 10185 |

## 2.4a Compaction concurrency

Four writer threads shard by primary key to preserve each key's update order. The validation baseline has no bitmap concurrency control. Primary background output is capped at 75 MB/s in all modes. Writer time excludes the final drain; compaction time includes the drain and sums per-job time.

CSV: [`stage2-ch4-concurrency.csv`](stage2-ch4-concurrency.csv).

| mode | updates_pct | writes | writer_ms | records_per_second | compactions | compaction_ms | bitmap_mutations | side_mutations | side_transfers | lock_waits |
|---|---|---|---|---|---|---|---|---|---|---|
| baseline | 0 | 50000 | 2845.559750 | 17571.235325 | 17 | 1167.262166 | 0 | 0 | 0 | 0 |
| baseline | 25 | 50000 | 2597.967792 | 19245.812113 | 16 | 2847.633915 | 0 | 0 | 0 | 0 |
| baseline | 50 | 50000 | 2484.522167 | 20124.594042 | 15 | 2902.256957 | 0 | 0 | 0 | 0 |
| side-file | 0 | 50000 | 3051.044958 | 16387.828003 | 17 | 1540.700293 | 0 | 0 | 0 | 0 |
| side-file | 25 | 50000 | 5657.987542 | 8837.064350 | 15 | 3473.876502 | 12414 | 1421 | 1008 | 0 |
| side-file | 50 | 50000 | 5043.840084 | 9913.081931 | 15 | 3482.717582 | 24550 | 4020 | 2556 | 0 |
| lock | 0 | 50000 | 3928.510875 | 12727.468904 | 17 | 1577.903708 | 0 | 0 | 0 | 0 |
| lock | 25 | 50000 | 5829.116375 | 8577.629401 | 16 | 3154.376831 | 12394 | 0 | 0 | 10 |
| lock | 50 | 50000 | 6388.297375 | 7826.811600 | 15 | 3062.727834 | 24556 | 0 | 0 | 11 |

## 2.4b DataFusion SQL

Full scan disables provider pushdown but keeps DataFusion's residual filters. The optimized runs use the same dataset and produce identical Arrow results.

CSV: [`stage2-ch4-sql.csv`](stage2-ch4-sql.csv).

| query | operator | ms | speedup | primary_blocks | pki_blocks | secondary_blocks |
|---|---|---|---|---|---|---|
| user-payload | AsterixFullScanExec | 65.111542 | 1.000000 | 10976 | 0 | 0 |
| user-payload | AsterixSecondaryIndexExec | 10.297917 | 6.322788 | 1248 | 474 | 11 |
| time-payload | AsterixFullScanExec | 87.676750 | 1.000000 | 10976 | 0 | 0 |
| time-payload | AsterixRangeFilterScanExec | 2.556542 | 34.295056 | 399 | 0 | 0 |
| index-only | AsterixFullScanExec | 107.687959 | 1.000000 | 10976 | 0 | 0 |
| index-only | AsterixSecondaryIndexExec | 7.447083 | 14.460421 | 0 | 474 | 11 |

### user-payload / full

```sql
SELECT COUNT(*), AVG(LENGTH(payload)) FROM tweets WHERE user_id BETWEEN 0 AND 999
```

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(tweets.payload))@1 as avg(length(tweets.payload))]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(tweets.payload))]
    FilterExec: user_id@0 >= 0 AND user_id@0 <= 999, projection=[payload@1]
      CooperativeExec
        AsterixFullScanExec: strategy=MutableBitmap
```

### user-payload / optimized

```sql
SELECT COUNT(*), AVG(LENGTH(payload)) FROM tweets WHERE user_id BETWEEN 0 AND 999
```

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(tweets.payload))@1 as avg(length(tweets.payload))]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(tweets.payload))]
    CooperativeExec
      AsterixSecondaryIndexExec: strategy=MutableBitmap, user_id=Bounds { min: Some(0), max: Some(999) }, created_ts=None, batched=true, stateful=true, index_only=false
```

### time-payload / full

```sql
SELECT COUNT(*), AVG(LENGTH(payload)) FROM tweets WHERE created_ts < 604800
```

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(tweets.payload))@1 as avg(length(tweets.payload))]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(tweets.payload))]
    FilterExec: created_ts@0 < 604800, projection=[payload@1]
      CooperativeExec
        AsterixFullScanExec: strategy=MutableBitmap
```

### time-payload / optimized

```sql
SELECT COUNT(*), AVG(LENGTH(payload)) FROM tweets WHERE created_ts < 604800
```

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(tweets.payload))@1 as avg(length(tweets.payload))]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(tweets.payload))]
    CooperativeExec
      AsterixRangeFilterScanExec: strategy=MutableBitmap, created_ts=Bounds { min: None, max: Some(604799) }, zone_map=true, bitmap=true
```

### index-only / full

```sql
SELECT COUNT(id) FROM tweets WHERE user_id BETWEEN 0 AND 999
```

```text
AggregateExec: mode=Single, gby=[], aggr=[count(tweets.id)]
  FilterExec: user_id@1 >= 0 AND user_id@1 <= 999, projection=[id@0]
    CooperativeExec
      AsterixFullScanExec: strategy=MutableBitmap
```

### index-only / optimized

```sql
SELECT COUNT(id) FROM tweets WHERE user_id BETWEEN 0 AND 999
```

```text
AggregateExec: mode=Single, gby=[], aggr=[count(tweets.id)]
  CooperativeExec
    AsterixSecondaryIndexExec: strategy=MutableBitmap, user_id=Bounds { min: Some(0), max: Some(999) }, created_ts=None, batched=true, stateful=true, index_only=true
```

## Verification

Each navigation path was checked against a full-scan result; ingestion, pruning, and concurrent final rows were checked against ordered in-memory models. SQL batches, selected physical operators, index-only primary reads, component accounting, throughput/speedup formulas, and CSV round-trips were checked during the run.
