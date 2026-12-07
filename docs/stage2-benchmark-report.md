# Stage 2 — Chapter 4 benchmark results

Observed release-mode run on `macos/aarch64` with 10 available CPUs. Suite elapsed 280.86 s (excludes compilation).

```sh
PATH="$HOME/.cargo/bin:$PATH" cargo run --release -p lsm-ch4-bench -- --records 100000 --payload-bytes 550 --seed 4622 --repetitions 3 --output docs
```

100000 initial rows × 550 payload bytes. Each tree has a 4 MiB decoded block cache; query trials start with empty decoded caches. The OS page cache is not cleared: block reads are file fetches/decodes, not necessarily physical device I/O. Query rows report the median-latency sample (upper median for even repetition counts). WAL sync is deferred to rotation/checkpoint. Ingestion includes flush and compaction drain; SQL timings include planning and collection.

## 2.1 Navigation and selectivity

Primary SSTables per level: `[1, 7, 13, 0, 0]`. Initial users are a seeded permutation of PKs, so user selectivity does not imply PK locality.

- `naive-sorted` beats full scan at 0.010000%, 0.100000%, 1.000000%, 5.000000%, 10.000000%, 20.000000%, 50.000000%. Observed crossover bracket(s): 50.000000%–70.000000%.
- `batched` beats full scan at 0.010000%, 0.100000%, 1.000000%, 5.000000%, 10.000000%, 20.000000%, 50.000000%. Observed crossover bracket(s): 50.000000%–70.000000%.
- `batched-stateful` beats full scan at 0.010000%, 0.100000%, 1.000000%, 5.000000%, 10.000000%, 20.000000%, 50.000000%. Observed crossover bracket(s): 50.000000%–70.000000%.

Crossover brackets describe the measured grid; they do not interpolate an unmeasured percentage.

CSV: [`stage2-ch4-navigation.csv`](stage2-ch4-navigation.csv).

| selectivity_pct | path | rows | ms | primary_blocks | secondary_blocks | bloom_checks | bloom_positives | cache_hits | cache_misses |
|---|---|---|---|---|---|---|---|---|---|
| 0.010000 | naive-sorted | 10 | 0.028125 | 10 | 2 | 10 | 10 | 0 | 10 |
| 0.010000 | batched | 10 | 0.026667 | 10 | 2 | 10 | 10 | 0 | 10 |
| 0.010000 | batched-stateful | 10 | 0.031292 | 10 | 2 | 10 | 10 | 0 | 10 |
| 0.010000 | full-scan | 10 | 44.054292 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 0.100000 | naive-sorted | 100 | 0.180709 | 100 | 2 | 100 | 100 | 0 | 100 |
| 0.100000 | batched | 100 | 0.166542 | 100 | 2 | 100 | 100 | 0 | 100 |
| 0.100000 | batched-stateful | 100 | 0.165084 | 100 | 2 | 100 | 100 | 0 | 100 |
| 0.100000 | full-scan | 100 | 40.686542 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 1.000000 | naive-sorted | 1000 | 3.807125 | 1000 | 7 | 1000 | 1000 | 0 | 1000 |
| 1.000000 | batched | 1000 | 3.025209 | 1000 | 7 | 1000 | 1000 | 0 | 1000 |
| 1.000000 | batched-stateful | 1000 | 2.829208 | 1000 | 7 | 1000 | 1000 | 0 | 1000 |
| 1.000000 | full-scan | 1000 | 37.864750 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 5.000000 | naive-sorted | 5000 | 13.840083 | 3703 | 29 | 5000 | 5000 | 1297 | 3703 |
| 5.000000 | batched | 5000 | 11.766916 | 3703 | 29 | 5000 | 5000 | 1297 | 3703 |
| 5.000000 | batched-stateful | 5000 | 12.385833 | 3703 | 29 | 5000 | 5000 | 0 | 3703 |
| 5.000000 | full-scan | 5000 | 38.600958 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 10.000000 | naive-sorted | 10000 | 17.247292 | 4853 | 57 | 10000 | 10000 | 5147 | 4853 |
| 10.000000 | batched | 10000 | 16.500125 | 4853 | 57 | 10000 | 10000 | 5147 | 4853 |
| 10.000000 | batched-stateful | 10000 | 15.880042 | 4853 | 57 | 10000 | 10000 | 0 | 4853 |
| 10.000000 | full-scan | 10000 | 44.543541 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 20.000000 | naive-sorted | 20000 | 25.666500 | 7167 | 113 | 20000 | 20000 | 12833 | 7167 |
| 20.000000 | batched | 20000 | 27.385375 | 7168 | 113 | 20000 | 20000 | 12832 | 7168 |
| 20.000000 | batched-stateful | 20000 | 23.236375 | 7168 | 113 | 20000 | 20000 | 0 | 7168 |
| 20.000000 | full-scan | 20000 | 37.864500 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 50.000000 | naive-sorted | 50000 | 37.584000 | 7700 | 283 | 50000 | 50000 | 42300 | 7700 |
| 50.000000 | batched | 50000 | 39.217417 | 7702 | 283 | 50000 | 50000 | 42298 | 7702 |
| 50.000000 | batched-stateful | 50000 | 33.366834 | 7702 | 283 | 50000 | 50000 | 0 | 7702 |
| 50.000000 | full-scan | 50000 | 40.750125 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 70.000000 | naive-sorted | 70000 | 56.483042 | 7700 | 396 | 70000 | 70000 | 62300 | 7700 |
| 70.000000 | batched | 70000 | 51.118041 | 7701 | 396 | 70000 | 70000 | 62299 | 7701 |
| 70.000000 | batched-stateful | 70000 | 54.559208 | 7701 | 396 | 70000 | 70000 | 3 | 7701 |
| 70.000000 | full-scan | 70000 | 40.629500 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 90.000000 | naive-sorted | 90000 | 58.377875 | 7700 | 509 | 90000 | 90000 | 82300 | 7700 |
| 90.000000 | batched | 90000 | 53.857750 | 7702 | 509 | 90000 | 90000 | 82298 | 7702 |
| 90.000000 | batched-stateful | 90000 | 44.962000 | 7702 | 509 | 90000 | 90000 | 3 | 7702 |
| 90.000000 | full-scan | 90000 | 36.292542 | 7700 | 0 | 0 | 0 | 0 | 0 |
| 100.000000 | naive-sorted | 100000 | 58.644041 | 7700 | 566 | 100000 | 100000 | 92300 | 7700 |
| 100.000000 | batched | 100000 | 57.439083 | 7702 | 566 | 100000 | 100000 | 92298 | 7702 |
| 100.000000 | batched-stateful | 100000 | 51.921584 | 7702 | 566 | 100000 | 100000 | 4 | 7702 |
| 100.000000 | full-scan | 100000 | 38.744542 | 7700 | 0 | 0 | 0 | 0 | 0 |

## 2.2 Upsert ingestion

Historical updates draw from the initial ID population with replacement. Zipf has exponent 0.99; append IDs are new. Repair time is cumulative worker callback time for merge or explicit pass time for standalone (it can overlap ingestion). Block columns count foreground/cache-backed fetches, not streaming compaction reads.

CSV: [`stage2-ch4-ingestion.csv`](stage2-ch4-ingestion.csv).

| strategy | updates_pct | distribution | writes | ms | records_per_second | primary_blocks | pki_blocks | repair_ms | merge_rejected |
|---|---|---|---|---|---|---|---|---|---|
| eager | 0 | uniform | 50000 | 2258.288541 | 22140.660545 | 0 | 0 | 0.000000 | 0 |
| eager | 50 | uniform | 50000 | 3098.281917 | 16137.976252 | 23675 | 0 | 0.000000 | 0 |
| eager | 50 | zipf-0.99 | 50000 | 3254.758500 | 15362.122873 | 12132 | 0 | 0.000000 | 0 |
| validation | 0 | uniform | 50000 | 2503.281417 | 19973.783075 | 0 | 0 | 0.000000 | 0 |
| validation | 50 | uniform | 50000 | 2441.131750 | 20482.302932 | 0 | 0 | 0.000000 | 0 |
| validation | 50 | zipf-0.99 | 50000 | 2643.481292 | 18914.451996 | 0 | 0 | 0.000000 | 0 |
| validation-merge | 0 | uniform | 50000 | 3524.145208 | 14187.837631 | 0 | 120660 | 2238.817841 | 0 |
| validation-merge | 50 | uniform | 50000 | 3712.158291 | 13469.253216 | 0 | 125669 | 2371.437212 | 16154 |
| validation-merge | 50 | zipf-0.99 | 50000 | 3474.983292 | 14388.558390 | 0 | 112808 | 2314.599186 | 18709 |
| validation-standalone | 0 | uniform | 50000 | 2374.592792 | 21056.241798 | 0 | 556 | 52.381417 | 0 |
| validation-standalone | 50 | uniform | 50000 | 3109.219000 | 16081.208818 | 0 | 488 | 414.823542 | 0 |
| validation-standalone | 50 | zipf-0.99 | 50000 | 2990.260291 | 16720.952404 | 0 | 475 | 418.051458 | 0 |
| mutable-bitmap | 0 | uniform | 50000 | 2799.312250 | 17861.530095 | 0 | 0 | 0.000000 | 0 |
| mutable-bitmap | 50 | uniform | 50000 | 3431.202208 | 14572.151966 | 0 | 18461 | 0.000000 | 0 |
| mutable-bitmap | 50 | zipf-0.99 | 50000 | 3167.730375 | 15784.171656 | 0 | 8465 | 0.000000 | 0 |

## 2.3 Range pruning

Initial timestamps occupy days 0–182.5. An equally long stream follows in timestamp order, with 50% historical updates and 50% appends. Old windows start at day zero; recent windows end at day 365.

- `eager` pruned/total components for the five old windows: 2/35, 2/35, 2/35, 0/35, 0/35.
- `validation` pruned/total components for the five old windows: 0/35, 0/35, 0/35, 0/35, 0/35.
- `mutable-bitmap` pruned/total components for the five old windows: 34/35, 34/35, 31/35, 23/35, 13/35.

Partitions with both old and recent live rows remain candidates even with bitmaps; pruning is not a per-row index.

CSV: [`stage2-ch4-pruning.csv`](stage2-ch4-pruning.csv).

| strategy | window | days | rows | ms | components_total | components_pruned | components_scanned | entries_scanned | entries_bitmap_skipped | blocks_read |
|---|---|---|---|---|---|---|---|---|---|---|
| eager | old | 1 | 326 | 54.669958 | 35 | 2 | 33 | 166849 | 0 | 12847 |
| eager | recent | 1 | 548 | 24.220375 | 35 | 18 | 17 | 86121 | 0 | 6631 |
| eager | old | 7 | 2307 | 46.641583 | 35 | 2 | 33 | 166849 | 0 | 12847 |
| eager | recent | 7 | 3821 | 21.474292 | 35 | 18 | 17 | 86121 | 0 | 6631 |
| eager | old | 30 | 9950 | 46.970584 | 35 | 2 | 33 | 166849 | 0 | 12847 |
| eager | recent | 30 | 16094 | 24.275666 | 35 | 18 | 17 | 86121 | 0 | 6631 |
| eager | old | 90 | 29831 | 52.792708 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| eager | recent | 90 | 46531 | 37.768833 | 35 | 13 | 22 | 112031 | 0 | 8626 |
| eager | old | 180 | 59780 | 57.643458 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| eager | recent | 180 | 88291 | 47.403708 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 1 | 326 | 83.663833 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 1 | 548 | 35.971625 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 7 | 2307 | 50.076917 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 7 | 3821 | 38.092541 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 30 | 9950 | 55.846042 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 30 | 16094 | 37.597500 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 90 | 29831 | 53.267916 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 90 | 46531 | 39.769250 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| validation | old | 180 | 59780 | 57.283792 | 35 | 0 | 35 | 177213 | 0 | 13645 |
| validation | recent | 180 | 88291 | 46.816708 | 35 | 9 | 26 | 132759 | 0 | 10222 |
| mutable-bitmap | old | 1 | 326 | 2.768250 | 35 | 34 | 1 | 5182 | 2049 | 399 |
| mutable-bitmap | recent | 1 | 548 | 13.552959 | 35 | 27 | 8 | 39356 | 0 | 3031 |
| mutable-bitmap | old | 7 | 2307 | 2.860708 | 35 | 34 | 1 | 5182 | 2049 | 399 |
| mutable-bitmap | recent | 7 | 3821 | 14.204375 | 35 | 27 | 8 | 39356 | 0 | 3031 |
| mutable-bitmap | old | 30 | 9950 | 14.775084 | 35 | 31 | 4 | 20728 | 8215 | 1596 |
| mutable-bitmap | recent | 30 | 16094 | 16.564500 | 35 | 26 | 9 | 44538 | 0 | 3430 |
| mutable-bitmap | old | 90 | 29831 | 25.685500 | 35 | 23 | 12 | 59962 | 18955 | 4617 |
| mutable-bitmap | recent | 90 | 46531 | 39.907625 | 35 | 17 | 18 | 90956 | 3522 | 7005 |
| mutable-bitmap | old | 180 | 59780 | 39.757125 | 35 | 13 | 22 | 111439 | 26705 | 8582 |
| mutable-bitmap | recent | 180 | 88291 | 48.146000 | 35 | 9 | 26 | 132251 | 9140 | 10185 |

## 2.4a Compaction concurrency

Four writer threads shard by primary key to preserve each key's update order. The validation baseline has no bitmap concurrency control. Primary background output is capped at 75 MB/s in all modes. Writer time excludes the final drain; compaction time includes the drain and sums per-job time.

CSV: [`stage2-ch4-concurrency.csv`](stage2-ch4-concurrency.csv).

| mode | updates_pct | writes | writer_ms | records_per_second | compactions | compaction_ms | bitmap_mutations | side_mutations | side_transfers | lock_waits |
|---|---|---|---|---|---|---|---|---|---|---|
| baseline | 0 | 50000 | 3210.128583 | 15575.700072 | 17 | 1040.900957 | 0 | 0 | 0 | 0 |
| baseline | 25 | 50000 | 2734.884125 | 18282.310224 | 16 | 2828.035000 | 0 | 0 | 0 | 0 |
| baseline | 50 | 50000 | 2674.443542 | 18695.477850 | 15 | 2791.466793 | 0 | 0 | 0 | 0 |
| side-file | 0 | 50000 | 2976.669792 | 16797.294794 | 17 | 1332.655416 | 0 | 0 | 0 | 0 |
| side-file | 25 | 50000 | 3767.242584 | 13272.306969 | 15 | 3198.623498 | 12406 | 2031 | 1315 | 0 |
| side-file | 50 | 50000 | 5012.414958 | 9975.231584 | 15 | 3157.306001 | 24624 | 3959 | 2469 | 0 |
| lock | 0 | 50000 | 2904.675708 | 17213.625556 | 17 | 1436.846294 | 0 | 0 | 0 | 0 |
| lock | 25 | 50000 | 5127.059500 | 9752.178612 | 16 | 2916.530127 | 12412 | 0 | 0 | 10 |
| lock | 50 | 50000 | 6786.510583 | 7367.556477 | 15 | 3346.185290 | 24633 | 0 | 0 | 11 |

## 2.4b DataFusion SQL

Full scan disables provider pushdown but keeps DataFusion's residual filters. The optimized runs use the same dataset and produce identical Arrow results.

CSV: [`stage2-ch4-sql.csv`](stage2-ch4-sql.csv).

| query | operator | ms | speedup | primary_blocks | pki_blocks | secondary_blocks |
|---|---|---|---|---|---|---|
| user-payload | AsterixFullScanExec | 72.596625 | 1.000000 | 10977 | 0 | 0 |
| user-payload | AsterixSecondaryIndexExec | 9.988583 | 7.267960 | 1245 | 474 | 11 |
| time-payload | AsterixFullScanExec | 73.323875 | 1.000000 | 10977 | 0 | 0 |
| time-payload | AsterixRangeFilterScanExec | 2.022250 | 36.258561 | 399 | 0 | 0 |
| index-only | AsterixFullScanExec | 64.028417 | 1.000000 | 10977 | 0 | 0 |
| index-only | AsterixSecondaryIndexExec | 6.410417 | 9.988183 | 0 | 474 | 11 |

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
