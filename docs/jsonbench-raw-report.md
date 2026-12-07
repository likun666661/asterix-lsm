# Bluesky 1M JSONBench raw report

All seven queries matched exactly across asterix-lsm + Apache DataFusion 56.0.0 and all four DuckDB v2.0.1 variants. The ordered live model matched every field of **943,687 rows** in every final database. Each timed cold and warm repetition also matched its engine’s reference result. For every average, the suite separately checked the exact integer length sum and denominator and required the reported float to equal their correctly rounded ratio.

## Workload and environment

- **Host** — Apple M5 (10 logical cores, 32 GiB), macOS 26.5.1 (25F80), Rust 1.100.1, uv 0.13.9, on battery with low-power mode disabled. Engines ran serially on 2026-12-07 after workspace tests, Clippy, and compilation completed. Pre-launch two-second samples showed 76.5–79.5% idle CPU for LSM, 47.6–55.4% for DuckDB scan, and 63.4–72.2% for DuckDB indexed. Background desktop and VM activity remained, so these measurements describe a shared host.
- **Input** — [ClickHouse JSONBench `bluesky/file_0001.json.gz`](https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz).
- **Compressed source SHA-256** — `2e781e750b8826041763e48e87dbf6497162ca51501e67a098f64e2e011f0aa2`.
- **Native CSV SHA-256** — `724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee`. **Churn CSV SHA-256** — `bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a`.
- **Native replay** — 1,000,000 events and 480,778,277 raw bytes. Events were stably ordered by microsecond timestamp with original file order breaking ties (0 adjacent timestamp inversions in the file). Timestamps spanned 1732206349000167–1732207162789926. Event counts were create 954,611, delete 33,212, identity 5,328, update 6,849. 9,027 native updates/deletes named a key created earlier in the stream, and 10,499 found a live key at replay time. Native replay left 956,187 live keys.
- **Historical churn** — 37,500 post/profile edits and 12,500 post/like deletes selected without replacement from live keys created in the first 500,000 timestamp-ordered events. Both edit payloads and timestamps were updated. JQ5 and JQ6 use 30-second windows anchored to the native source timestamps.
- **Selective DID** — `did:plc:3oejqpgv3ob7zpjnbheliprh` with 150 final rows. Selection minimized distance from 150 live rows and broke ties lexicographically.
- **Ingestion** — all variants load the same parsed CSV and retain original JSON for native rows. LSM applies each event with a buffered WAL and waits for flush and eligible compactions. DuckDB stages the CSV and applies 50,000 events per transaction. Each key’s events execute in order in separate MERGE waves, including deletes. DuckDB groups independent keys in each wave. The indexed variant maintains primary-key and DID ART indexes during replay. The DuckDB databases use the v2.0.0 storage format.
- **Online acknowledgements** — LSM syncs each per-tree WAL write and recovers the secondary trees from primary on reopen. DuckDB commits each row or each 1,000-row micro-batch. The scan variant uses UPDATE for edits of known existing keys. The indexed variant uses INSERT OR REPLACE. Both DuckDB modes start from independent copies of the same native database for their engine configuration. Checkpoint times are separate from acknowledgment throughput. Micro-batch percentiles are end-to-end transaction latencies for 1,000 operations.
- **SQL timing** — one query at a time, one DataFusion target partition and one DuckDB thread. Each query runs three cold/warm pairs. LSM clears its decoded block caches, and DuckDB reopens its database to reset internal buffers and ART cache. Each warm run immediately follows its cold run. Filesystem caches remain available in all runs. Times include SQL planning, execution, and consuming the result. EXPLAIN ANALYZE and full state comparison ran outside the timed query samples. Sizes are logical file bytes after flush/checkpoint, in decimal MB.
- **SQL variants** — `collection ASC` breaks aggregate count ties. JQ6 keeps the specified collection/time query. `JQ6-json` adds nested `commit.record.text` extraction and a nonempty filter, using the DataFusion UDF and DuckDB native JSON extraction respectively.

## Native 1M replay

| Engine | Ingest s | Drain s | Total s | Events/s including drain | Disk MB |
|---|---:|---:|---:|---:|---:|
| asterix-lsm | 32.992 | 0.447 | 33.439 | 29,905 | 719.01 |
| duckdb-scan | 24.403 | 0.002 | 24.405 | 40,975 | 531.12 |
| duckdb-indexed | 8.163 | 0.000 | 8.163 | 122,505 | 497.56 |

## Historical 50k mutations

| Engine | Ops/transaction | Total s | Ops/s | p50 ms | p99 ms | Checkpoint s | Disk MB |
|---|---:|---:|---:|---:|---:|---:|---:|
| asterix-lsm | 1 | 571.863 | 87 | 11.952 | 18.399 | 0.486 | 750.66 |
| duckdb-scan | 1 | 1245.062 | 40 | 23.535 | 43.981 | 1.062 | 531.12 |
| duckdb-scan | 1,000 | 58.953 | 848 | 1165.641 | 1317.112 | 0.000 | 531.12 |
| duckdb-indexed | 1 | 22.923 | 2,181 | 0.469 | 0.797 | 0.017 | 519.06 |
| duckdb-indexed | 1,000 | 7.180 | 6,964 | 100.131 | 1629.931 | 0.046 | 516.70 |

LSM marked 50,000 old disk entries in mutable bitmaps during churn. 29 marks were queued against active compactions and 15 were transferred to output bitmaps.

## Query medians

Each cell is cold / warm latency in milliseconds. The engine CSVs retain all six samples.

| Query | LSM single | DuckDB scan single | DuckDB scan 1k | DuckDB indexed single | DuckDB indexed 1k |
|---|---:|---:|---:|---:|---:|
| JQ1 | 661.859 / 694.484 | 4.291 / 3.795 | 4.761 / 3.725 | 4.418 / 3.589 | 4.240 / 3.688 |
| JQ2 | 616.558 / 677.149 | 48.312 / 44.663 | 43.502 / 40.746 | 47.004 / 43.327 | 43.561 / 40.328 |
| JQ3 | 1.171 / 0.712 | 21.959 / 13.112 | 21.026 / 12.503 | 6.632 / 1.527 | 5.962 / 1.439 |
| JQ4 | 0.314 / 0.201 | 13.424 / 11.913 | 13.074 / 11.700 | 2.279 / 1.009 | 2.446 / 1.062 |
| JQ5 | 293.735 / 355.127 | 6.712 / 5.503 | 6.472 / 5.486 | 7.039 / 5.737 | 6.716 / 5.783 |
| JQ6 | 147.857 / 197.689 | 31.948 / 20.289 | 31.240 / 20.260 | 14.973 / 12.243 | 16.099 / 12.836 |
| JQ6-json | 239.852 / 301.383 | 81.991 / 68.608 | 83.572 / 69.611 | 29.611 / 26.663 | 30.662 / 27.161 |

JQ4 read **zero LSM primary blocks** in all three cold samples. Median cold primary block reads were 12 for JQ3, 71,464 for JQ5 and 34,626 for JQ6. The full JQ1 scan read 80,453 blocks.
DuckDB used the DID ART index for JQ3 and JQ4 under both indexed mutation modes.

## SQL and exact result rows

### JQ1

```sql
SELECT collection, COUNT(*) AS cnt FROM bluesky GROUP BY collection ORDER BY cnt DESC, collection ASC LIMIT 10
```

```json
[["app.bsky.feed.like", 429207], ["app.bsky.graph.follow", 335267], ["app.bsky.feed.post", 85036], ["app.bsky.feed.repost", 56610], ["app.bsky.graph.block", 13707], ["app.bsky.actor.profile", 9273], ["app.bsky.graph.listitem", 7461], ["", 5328], ["app.bsky.graph.listblock", 847], ["app.bsky.graph.starterpack", 287]]
```

### JQ2

```sql
SELECT collection, COUNT(*) AS cnt, COUNT(DISTINCT did) AS users FROM bluesky WHERE kind = 'commit' AND operation = 'create' GROUP BY collection ORDER BY cnt DESC, collection ASC LIMIT 10
```

```json
[["app.bsky.feed.like", 429207, 115740], ["app.bsky.graph.follow", 335267, 63605], ["app.bsky.feed.repost", 56610, 26427], ["app.bsky.feed.post", 49875, 32776], ["app.bsky.graph.block", 13707, 5736], ["app.bsky.graph.listitem", 7461, 1077], ["app.bsky.actor.profile", 2594, 2594], ["app.bsky.graph.listblock", 847, 446], ["app.bsky.graph.list", 230, 191], ["app.bsky.feed.threadgate", 223, 191]]
```

### JQ3

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)), MIN(time_us), MAX(time_us) FROM bluesky WHERE did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'
```

```json
[[150, 396.16, 1732206706216284, 1732207161973510]]
```

The verification projection replaces the average with its integer sum.

```json
[[150, 59424, 1732206706216284, 1732207161973510]]
```

### JQ4

```sql
SELECT COUNT(pk) FROM bluesky WHERE did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'
```

```json
[[150]]
```

### JQ5

```sql
SELECT collection, COUNT(*) AS cnt, AVG(LENGTH(raw_json)) AS avg_len FROM bluesky WHERE time_us < 1732206379000167 GROUP BY collection ORDER BY cnt DESC, collection ASC
```

```json
[["app.bsky.feed.like", 16085, 502.0369288156668], ["app.bsky.graph.follow", 12957, 394.0255460368912], ["app.bsky.feed.repost", 2222, 506.0], ["app.bsky.feed.post", 537, 784.3016759776536], ["app.bsky.graph.block", 499, 392.0], ["", 238, 225.42857142857142], ["app.bsky.graph.listitem", 193, 479.0621761658031], ["app.bsky.actor.profile", 169, 663.2130177514792], ["app.bsky.graph.listblock", 30, 439.0], ["app.bsky.feed.threadgate", 9, 506.1111111111111], ["app.bsky.graph.list", 7, 448.2857142857143], ["app.bsky.graph.starterpack", 7, 2207.4285714285716], ["app.bsky.feed.postgate", 4, 524.0]]
```

The verification projection replaces the average with its integer sum.

```json
[["app.bsky.feed.like", 16085, 8075264], ["app.bsky.graph.follow", 12957, 5105389], ["app.bsky.feed.repost", 2222, 1124332], ["app.bsky.feed.post", 537, 421170], ["app.bsky.graph.block", 499, 195608], ["", 238, 53652], ["app.bsky.graph.listitem", 193, 92459], ["app.bsky.actor.profile", 169, 112083], ["app.bsky.graph.listblock", 30, 13170], ["app.bsky.feed.threadgate", 9, 4555], ["app.bsky.graph.list", 7, 3138], ["app.bsky.graph.starterpack", 7, 15452], ["app.bsky.feed.postgate", 4, 2096]]
```

### JQ6

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE time_us >= 1732207132789926 AND collection = 'app.bsky.feed.post'
```

```json
[[38039, 807.9085149451878]]
```

The verification projection replaces the average with its integer sum.

```json
[[38039, 30732032]]
```

### JQ6-json

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE time_us >= 1732207132789926 AND collection = 'app.bsky.feed.post' AND json_get_str(raw_json, '$.commit.record.text') <> ''
```

```json
[[37929, 807.5875451501489]]
```

The verification projection replaces the average with its integer sum.

```json
[[37929, 30630988]]
```

## EXPLAIN ANALYZE

### asterix-lsm · single

<details>
<summary>JQ1</summary>

```text
ProjectionExec: expr=[collection@0 as collection, count(Int64(1))@1 as cnt], metrics=[output_rows=10, elapsed_compute=1.38µs, output_bytes=316.0 B, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=42ns]
  SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], filter=[count(Int64(1))@1 IS NULL OR count(Int64(1))@1 > 287 OR count(Int64(1))@1 = 287 AND collection@0 < app.bsky.graph.starterpack], metrics=[output_rows=10, elapsed_compute=48.42µs, output_bytes=316.0 B, output_batches=1, row_replacements=11]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[count(Int64(1))], metrics=[output_rows=15, elapsed_compute=8.43ms, output_bytes=8.2 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=197.25µs, agg_expr_0_evaluate_time=5.54µs, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=1.65ms, aggregate_arguments_time=247.46µs, aggregation_time=1.66ms, emitting_time=8.62µs, time_calculating_group_ids=6.27ms, output_rows_skew=0%]
      CooperativeExec, metrics=[]
        BlueskyFullScanExec, metrics=[primary_block_reads=80.45 K]
```

</details>

<details>
<summary>JQ2</summary>

```text
SortExec: TopK(fetch=10), expr=[cnt@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], filter=[cnt@1 IS NULL OR cnt@1 > 223 OR cnt@1 = 223 AND collection@0 < app.bsky.feed.threadgate], metrics=[output_rows=10, elapsed_compute=47.92µs, output_bytes=413.0 B, output_batches=1, row_replacements=11]
  ProjectionExec: expr=[collection@0 as collection, CASE WHEN sum(alias2)@1 IS NOT NULL THEN sum(alias2)@1 ELSE 0 END as cnt, count(alias1)@2 as users], metrics=[output_rows=13, elapsed_compute=8.33µs, output_bytes=8.4 KB, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=4.67µs, expr_2_eval_time=1ns]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[sum(alias2), count(alias1)], metrics=[output_rows=13, elapsed_compute=1.79ms, output_bytes=8.4 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=3.71µs, agg_expr_0_evaluate_time=2.38µs, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=297.21µs, agg_expr_1_arguments_time=1.92µs, agg_expr_1_evaluate_time=167ns, agg_expr_1_merge_time=1ns, agg_expr_1_state_time=1ns, agg_expr_1_update_time=294.25µs, aggregate_arguments_time=8.63µs, aggregation_time=594.04µs, emitting_time=7.58µs, time_calculating_group_ids=1.14ms, output_rows_skew=0%]
      AggregateExec: mode=Single, gby=[collection@1 as collection, did@0 as alias1], aggr=[count(1) as alias2], metrics=[output_rows=248.9 K, elapsed_compute=57.90ms, output_bytes=627.3 MB, output_batches=31, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=303.00µs, agg_expr_0_evaluate_time=500ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=1.42ms, aggregate_arguments_time=371.76µs, aggregation_time=1.44ms, emitting_time=6.96µs, time_calculating_group_ids=55.72ms, output_rows_skew=0%]
        FilterExec: kind@2 = commit AND operation@3 = create, projection=[did@0, collection@1], metrics=[output_rows=896.2 K, elapsed_compute=19.19ms, output_bytes=50.7 MB, output_batches=116, selectivity=94.97% (896.2 K/943.7 K)]
          CooperativeExec, metrics=[]
            BlueskyFullScanExec, metrics=[primary_block_reads=80.45 K]
```

</details>

<details>
<summary>JQ3</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json)), min(bluesky.time_us)@2 as min(bluesky.time_us), max(bluesky.time_us)@3 as max(bluesky.time_us)], metrics=[output_rows=1, elapsed_compute=875ns, output_bytes=32.0 B, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=42ns, expr_2_eval_time=42ns, expr_3_eval_time=41ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json)), min(bluesky.time_us), max(bluesky.time_us)], metrics=[output_rows=1, elapsed_compute=21.04µs, output_bytes=32.0 B, output_batches=1, agg_expr_0_arguments_time=1.17µs, agg_expr_0_evaluate_time=41ns, agg_expr_0_update_time=458ns, agg_expr_1_arguments_time=12.54µs, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=292ns, agg_expr_2_arguments_time=292ns, agg_expr_2_evaluate_time=167ns, agg_expr_2_update_time=917ns, agg_expr_3_arguments_time=84ns, agg_expr_3_evaluate_time=42ns, agg_expr_3_update_time=417ns, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskySecondaryIndexExec: did_spans=1, time_us=None, batched=true, stateful=true, index_only=false, metrics=[primary_block_reads=12]
```

</details>

<details>
<summary>JQ4</summary>

```text
AggregateExec: mode=Single, gby=[], aggr=[count(bluesky.pk)], metrics=[output_rows=1, elapsed_compute=583ns, output_bytes=8.0 B, output_batches=1, agg_expr_0_arguments_time=125ns, agg_expr_0_evaluate_time=41ns, agg_expr_0_update_time=1ns, output_rows_skew=0%]
  CooperativeExec, metrics=[]
    BlueskySecondaryIndexExec: did_spans=1, time_us=None, batched=true, stateful=true, index_only=true, metrics=[primary_block_reads=0]
```

</details>

<details>
<summary>JQ5</summary>

```text
ProjectionExec: expr=[collection@0 as collection, count(Int64(1))@1 as cnt, avg(length(bluesky.raw_json))@2 as avg_len], metrics=[output_rows=13, elapsed_compute=1.04µs, output_bytes=521.0 B, output_batches=1, expr_0_eval_time=1ns, expr_1_eval_time=1ns, expr_2_eval_time=1ns]
  SortExec: expr=[count(Int64(1))@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], metrics=[output_rows=13, elapsed_compute=25.25µs, output_bytes=521.0 B, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=13, elapsed_compute=768.58µs, output_bytes=8.4 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=40.46µs, agg_expr_0_evaluate_time=459ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=53.58µs, agg_expr_1_arguments_time=357.38µs, agg_expr_1_evaluate_time=2.38µs, agg_expr_1_merge_time=1ns, agg_expr_1_state_time=1ns, agg_expr_1_update_time=94.29µs, aggregate_arguments_time=401.79µs, aggregation_time=148.46µs, emitting_time=4.62µs, time_calculating_group_ids=184.29µs, output_rows_skew=0%]
      CooperativeExec, metrics=[]
        BlueskyRangeFilterScanExec: time_us=TimeBounds { min: None, max: Some(1732206379000166) }, zone_map=true, bitmap=true, metrics=[bitmap_entries_skipped=36.03 K, components_pruned=9, components_total=83, primary_block_reads=71.46 K]
```

</details>

<details>
<summary>JQ6</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=1.25µs, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=167ns, expr_1_eval_time=84ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=1.59ms, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=16.09µs, agg_expr_0_evaluate_time=125ns, agg_expr_0_update_time=3.75µs, agg_expr_1_arguments_time=1.55ms, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=9.08µs, output_rows_skew=0%]
    FilterExec: collection@0 = app.bsky.feed.post, projection=[raw_json@1], metrics=[output_rows=38.04 K, elapsed_compute=1.95ms, output_bytes=30.0 MB, output_batches=9, selectivity=55.01% (38.04 K/69.15 K)]
      CooperativeExec, metrics=[]
        BlueskyRangeFilterScanExec: time_us=TimeBounds { min: Some(1732207132789926), max: None }, zone_map=true, bitmap=true, metrics=[bitmap_entries_skipped=2.65 K, components_pruned=46, components_total=83, primary_block_reads=34.63 K]
```

</details>

<details>
<summary>JQ6-json</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=958ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=1.69ms, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=22.38µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=8.00µs, agg_expr_1_arguments_time=1.63ms, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=10.62µs, output_rows_skew=0%]
    FilterExec: collection@0 = app.bsky.feed.post AND json_get_str(raw_json@1, $.commit.record.text) != , projection=[raw_json@1], metrics=[output_rows=37.93 K, elapsed_compute=109.15ms, output_bytes=29.9 MB, output_batches=9, selectivity=54.85% (37.93 K/69.15 K)]
      CooperativeExec, metrics=[]
        BlueskyRangeFilterScanExec: time_us=TimeBounds { min: Some(1732207132789926), max: None }, zone_map=true, bitmap=true, metrics=[bitmap_entries_skipped=2.65 K, components_pruned=46, components_total=83, primary_block_reads=34.63 K]
```

</details>

### duckdb-scan · single

<details>
<summary>JQ1</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0047s │
╰─────────────────────╯
╭─ Top N ──────────────────────────────────╮
│ Top: 10                                  │
│ Order By: cnt DESC, collection ASC       │
│ 10 rows                              0µs │
╰─────────────────────┬────────────────────╯
╭─ Hash Group By ─────┴────────────────────╮
│ Groups: #0                               │
│ Aggregates: count_star()                 │
│ 15 rows                              0µs │
╰─────────────────────┒┎───────────────────╯
╭─ Projection ────────┚┖───────────────────╮
│ Projections: collection                  │
│ 943,687 rows                         0µs │
╰─────────────────────┒┎───────────────────╯
╭─ Table Scan ────────┚┖───────────────────╮
│ Table: "duckdb-scan-single".main.bluesky │
│ Type: Sequential Scan                    │
│ Projections: collection                  │
│ Row Groups Scanned: 10 / 10              │
│ 943,687 rows                         0µs │
╰──────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ2</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0539s │
╰─────────────────────╯
╭─ Top N ──────────────────────────────────╮
│ Top: 10                                  │
│ Order By: cnt DESC, collection ASC       │
│ 10 rows                              0µs │
╰─────────────────────┬────────────────────╯
╭─ CTE ───────────────┴────────────────────╮
│ CTE Name: __aggregate_cte_7              │
│ Table Index: 7                           │
│ Execution Mode: STREAMING_FANOUT         │
│ Fanout Mode: DIRECT                      │
│ Consumers: 2                             │
│ Direct Consumers: 2                      │
│ Buffered Consumers: 0                    │
│ Chunk Storage: NONE                      │
│ Order Mode: SEQUENTIAL                   │
│ 0 rows                            30.0ms │
╰─────────────────────┰┰───────────────────╯
                      ┃┠───────────────────────────────────────────╮
╭─ Table Scan ────────┚┖───────────────────╮  ╭─ Projection ───────┴───────────────────╮
│ Table: "duckdb-scan-single".main.bluesky │  │ Projections: #1, #0, #2                │
│ Type: Sequential Scan                    │  │ 13 rows                            0µs │
│ Projections: collection, did             │  ╰────────────────────┬───────────────────╯
│ Filters: kind = 'commit',                │  ╭─ Hash Join ────────┴───────────────────╮
│          operation = 'create'            │  │ Join Type: INNER                       │
│ Row Groups Scanned: 10 / 10              │  │ Conditions: #0 IS NOT DISTINCT FROM #0 │
│ 896,208 rows                      20.0ms │  │ 13 rows                            0µs │
╰──────────────────────────────────────────╯  ╰────────────────────┬───────────────────╯
                                                                   ├────────────────────────────────────╮
                                              ╭─ Hash Group By ────┴───────────────────╮  ╭─ Hash Group By ──────────╮
                                              │ Groups: #0                             │  │ Groups: #0               │
                                              │ Aggregates: count_star()               │  │ Aggregates: count_star() │
                                              │ 13 rows                            0µs │  │ 13 rows              0µs │
                                              ╰────────────────────┒┎──────────────────╯  ╰─────────────┬────────────╯
                                              ╭─ Projection ───────┚┖──────────────────╮  ╭─ Projection ┴────────────╮
                                              │ Projections: collection                │  │ Projections: #0          │
                                              │ 896,208 rows                       0µs │  │ 248,949 rows         0µs │
                                              ╰────────────────────┒┎──────────────────╯  ╰─────────────┬────────────╯
                                              ╭─ CTE Scan ─────────┚┖──────────────────╮  ╭─ Hash Group By ──────────╮
                                              │ CTE Index: 7                           │  │ Groups: #0, #1           │
                                              │ CTE Mode: DIRECT                       │  │ 248,949 rows      30.0ms │
                                              │ Consumer: 0                            │  ╰─────────────┒┎───────────╯
                                              │ 896,208 rows                       0µs │  ╭─ Projection ┚┖───────────╮
                                              ╰────────────────────────────────────────╯  │ Projections: collection, │
                                                                                          │              did         │
                                                                                          │ 896,208 rows         0µs │
                                                                                          ╰─────────────┒┎───────────╯
                                                                                          ╭─ CTE Scan ──┚┖───────────╮
                                                                                          │ CTE Index: 7             │
                                                                                          │ CTE Mode: DIRECT         │
                                                                                          │ Consumer: 1              │
                                                                                          │ 896,208 rows         0µs │
                                                                                          ╰──────────────────────────╯
```

</details>

<details>
<summary>JQ3</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0216s │
│ Data Read:   2.8 MB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────╮
│ Projections:                                 │
│ #0,                                          │
│ "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE)), │
│ #2, #3                                       │
│ 1 row                                    0µs │
╰───────────────────────┬──────────────────────╯
╭─ Ungrouped Aggregate ─┴──────────────────────╮
│ Aggregates: count_star(),                    │
│             sum_no_overflow(#0), min(#1),    │
│             max(#2)                          │
│ 1 row                                    0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: #0, time_us, time_us            │
│ 150 rows                                 0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: length(raw_json), time_us       │
│ 150 rows                                 0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-scan-single".main.bluesky     │
│ Type: Sequential Scan                        │
│ Projections: raw_json, time_us               │
│ Filters:                                     │
│ did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'     │
│ Row Groups Scanned: 10 / 10                  │
│ 150 rows                              20.0ms │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ4</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0136s │
╰─────────────────────╯
╭─ Ungrouped Aggregate ────────────────────╮
│ Aggregates: count_star()                 │
│ 1 row                                0µs │
╰─────────────────────┒┎───────────────────╯
╭─ Table Scan ────────┚┖───────────────────╮
│ Table: "duckdb-scan-single".main.bluesky │
│ Type: Sequential Scan                    │
│ Filters:                                 │
│ did = 'did:plc:3oejqpgv3ob7zpjnbheliprh' │
│ Row Groups Scanned: 10 / 10              │
│ 150 rows                          10.0ms │
╰──────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ5</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0066s │
│ Data Read: 524.2 kB │
╰─────────────────────╯
╭─ Order By ───────────────────────────────╮
│ Order By: cnt DESC, collection ASC       │
│ 13 rows                              0µs │
╰─────────────────────┬────────────────────╯
╭─ Hash Group By ─────┴────────────────────╮
│ Groups: #0                               │
│ Aggregates: count_star(), avg(#1)        │
│ 13 rows                              0µs │
╰─────────────────────┒┎───────────────────╯
╭─ Projection ────────┚┖───────────────────╮
│ Projections: collection,                 │
│              length(raw_json)            │
│ 32,957 rows                          0µs │
╰─────────────────────┒┎───────────────────╯
╭─ Table Scan ────────┚┖───────────────────╮
│ Table: "duckdb-scan-single".main.bluesky │
│ Type: Sequential Scan                    │
│ Projections: collection, raw_json        │
│ Filters: time_us < 1732206379000167      │
│ Row Groups Scanned: 1 / 10               │
│ 32,957 rows                          0µs │
╰──────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ6</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0316s │
│ Data Read:   4.4 MB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────╮
│ Projections:                                 │
│ #0,                                          │
│ "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))  │
│ 1 row                                    0µs │
╰───────────────────────┬──────────────────────╯
╭─ Ungrouped Aggregate ─┴──────────────────────╮
│ Aggregates: count_star(),                    │
│             sum_no_overflow(#0)              │
│ 1 row                                    0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: #0                              │
│ 38,039 rows                              0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: length(raw_json)                │
│ 38,039 rows                              0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-scan-single".main.bluesky     │
│ Type: Sequential Scan                        │
│ Projections: raw_json                        │
│ Filters:                                     │
│ time_us >= 1732207132789926,                 │
│ collection = 'app.bsky.feed.post'            │
│ Row Groups Scanned: 10 / 10                  │
│ 38,039 rows                           30.0ms │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ6-json</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0816s │
│ Data Read:   4.4 MB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────────────────────╮
│ Projections:                                                 │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))              │
│ 1 row                                                    0µs │
╰───────────────────────────────┬──────────────────────────────╯
╭─ Ungrouped Aggregate ─────────┴──────────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)                │
│ 1 row                                                    0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Projection ──────────────────┚┖─────────────────────────────╮
│ Projections: #0                                              │
│ 37,929 rows                                              0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Projection ──────────────────┚┖─────────────────────────────╮
│ Projections: length(raw_json)                                │
│ 37,929 rows                                              0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Table Scan ──────────────────┚┖─────────────────────────────╮
│ Table: "duckdb-scan-single".main.bluesky                     │
│ Type: Sequential Scan                                        │
│ Projections: raw_json                                        │
│ Filters:                                                     │
│ time_us >= 1732207132789926,                                 │
│ collection = 'app.bsky.feed.post',                           │
│ json_extract_string(raw_json, '$.commit.record.text') != ''  │
│ Row Groups Scanned: 10 / 10                                  │
│ 37,929 rows                                           80.0ms │
╰──────────────────────────────────────────────────────────────╯
```

</details>

### duckdb-scan · microbatch

<details>
<summary>JQ1</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0043s │
╰─────────────────────╯
╭─ Top N ──────────────────────────────────────╮
│ Top: 10                                      │
│ Order By: cnt DESC, collection ASC           │
│ 10 rows                                  0µs │
╰───────────────────────┬──────────────────────╯
╭─ Hash Group By ───────┴──────────────────────╮
│ Groups: #0                                   │
│ Aggregates: count_star()                     │
│ 15 rows                                  0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: collection                      │
│ 943,687 rows                             0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-scan-microbatch".main.bluesky │
│ Type: Sequential Scan                        │
│ Projections: collection                      │
│ Row Groups Scanned: 10 / 10                  │
│ 943,687 rows                             0µs │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ2</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0426s │
╰─────────────────────╯
╭─ Top N ──────────────────────────────────────╮
│ Top: 10                                      │
│ Order By: cnt DESC, collection ASC           │
│ 10 rows                                  0µs │
╰───────────────────────┬──────────────────────╯
╭─ CTE ─────────────────┴──────────────────────╮
│ CTE Name: __aggregate_cte_7                  │
│ Table Index: 7                               │
│ Execution Mode: STREAMING_FANOUT             │
│ Fanout Mode: DIRECT                          │
│ Consumers: 2                                 │
│ Direct Consumers: 2                          │
│ Buffered Consumers: 0                        │
│ Chunk Storage: NONE                          │
│ Order Mode: SEQUENTIAL                       │
│ 0 rows                                20.0ms │
╰───────────────────────┰┰─────────────────────╯
                        ┃┠─────────────────────────────────────────────╮
╭─ Table Scan ──────────┚┖─────────────────────╮  ╭─ Projection ───────┴───────────────────╮
│ Table: "duckdb-scan-microbatch".main.bluesky │  │ Projections: #1, #0, #2                │
│ Type: Sequential Scan                        │  │ 13 rows                            0µs │
│ Projections: collection, did                 │  ╰────────────────────┬───────────────────╯
│ Filters: kind = 'commit',                    │  ╭─ Hash Join ────────┴───────────────────╮
│          operation = 'create'                │  │ Join Type: INNER                       │
│ Row Groups Scanned: 10 / 10                  │  │ Conditions: #0 IS NOT DISTINCT FROM #0 │
│ 896,208 rows                          20.0ms │  │ 13 rows                            0µs │
╰──────────────────────────────────────────────╯  ╰────────────────────┬───────────────────╯
                                                                       ├────────────────────────────────────╮
                                                  ╭─ Hash Group By ────┴───────────────────╮  ╭─ Hash Group By ──────────╮
                                                  │ Groups: #0                             │  │ Groups: #0               │
                                                  │ Aggregates: count_star()               │  │ Aggregates: count_star() │
                                                  │ 13 rows                            0µs │  │ 13 rows              0µs │
                                                  ╰────────────────────┒┎──────────────────╯  ╰─────────────┬────────────╯
                                                  ╭─ Projection ───────┚┖──────────────────╮  ╭─ Projection ┴────────────╮
                                                  │ Projections: collection                │  │ Projections: #0          │
                                                  │ 896,208 rows                       0µs │  │ 248,949 rows         0µs │
                                                  ╰────────────────────┒┎──────────────────╯  ╰─────────────┬────────────╯
                                                  ╭─ CTE Scan ─────────┚┖──────────────────╮  ╭─ Hash Group By ──────────╮
                                                  │ CTE Index: 7                           │  │ Groups: #0, #1           │
                                                  │ CTE Mode: DIRECT                       │  │ 248,949 rows      20.0ms │
                                                  │ Consumer: 0                            │  ╰─────────────┒┎───────────╯
                                                  │ 896,208 rows                       0µs │  ╭─ Projection ┚┖───────────╮
                                                  ╰────────────────────────────────────────╯  │ Projections: collection, │
                                                                                              │              did         │
                                                                                              │ 896,208 rows         0µs │
                                                                                              ╰─────────────┒┎───────────╯
                                                                                              ╭─ CTE Scan ──┚┖───────────╮
                                                                                              │ CTE Index: 7             │
                                                                                              │ CTE Mode: DIRECT         │
                                                                                              │ Consumer: 1              │
                                                                                              │ 896,208 rows         0µs │
                                                                                              ╰──────────────────────────╯
```

</details>

<details>
<summary>JQ3</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0209s │
│ Data Read:   2.8 MB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────╮
│ Projections:                                 │
│ #0,                                          │
│ "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE)), │
│ #2, #3                                       │
│ 1 row                                    0µs │
╰───────────────────────┬──────────────────────╯
╭─ Ungrouped Aggregate ─┴──────────────────────╮
│ Aggregates: count_star(),                    │
│             sum_no_overflow(#0), min(#1),    │
│             max(#2)                          │
│ 1 row                                    0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: #0, time_us, time_us            │
│ 150 rows                                 0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: length(raw_json), time_us       │
│ 150 rows                                 0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-scan-microbatch".main.bluesky │
│ Type: Sequential Scan                        │
│ Projections: raw_json, time_us               │
│ Filters:                                     │
│ did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'     │
│ Row Groups Scanned: 10 / 10                  │
│ 150 rows                              20.0ms │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ4</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0134s │
╰─────────────────────╯
╭─ Ungrouped Aggregate ────────────────────────╮
│ Aggregates: count_star()                     │
│ 1 row                                    0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-scan-microbatch".main.bluesky │
│ Type: Sequential Scan                        │
│ Filters:                                     │
│ did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'     │
│ Row Groups Scanned: 10 / 10                  │
│ 150 rows                              10.0ms │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ5</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0062s │
│ Data Read: 524.2 kB │
╰─────────────────────╯
╭─ Order By ───────────────────────────────────╮
│ Order By: cnt DESC, collection ASC           │
│ 13 rows                                  0µs │
╰───────────────────────┬──────────────────────╯
╭─ Hash Group By ───────┴──────────────────────╮
│ Groups: #0                                   │
│ Aggregates: count_star(), avg(#1)            │
│ 13 rows                                  0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: collection, length(raw_json)    │
│ 32,957 rows                              0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-scan-microbatch".main.bluesky │
│ Type: Sequential Scan                        │
│ Projections: collection, raw_json            │
│ Filters: time_us < 1732206379000167          │
│ Row Groups Scanned: 1 / 10                   │
│ 32,957 rows                              0µs │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ6</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0348s │
│ Data Read:   4.4 MB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────╮
│ Projections:                                 │
│ #0,                                          │
│ "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))  │
│ 1 row                                    0µs │
╰───────────────────────┬──────────────────────╯
╭─ Ungrouped Aggregate ─┴──────────────────────╮
│ Aggregates: count_star(),                    │
│             sum_no_overflow(#0)              │
│ 1 row                                    0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: #0                              │
│ 38,039 rows                              0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: length(raw_json)                │
│ 38,039 rows                              0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-scan-microbatch".main.bluesky │
│ Type: Sequential Scan                        │
│ Projections: raw_json                        │
│ Filters:                                     │
│ time_us >= 1732207132789926,                 │
│ collection = 'app.bsky.feed.post'            │
│ Row Groups Scanned: 10 / 10                  │
│ 38,039 rows                           30.0ms │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ6-json</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0809s │
│ Data Read:   4.4 MB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────────────────────╮
│ Projections:                                                 │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))              │
│ 1 row                                                    0µs │
╰───────────────────────────────┬──────────────────────────────╯
╭─ Ungrouped Aggregate ─────────┴──────────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)                │
│ 1 row                                                    0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Projection ──────────────────┚┖─────────────────────────────╮
│ Projections: #0                                              │
│ 37,929 rows                                              0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Projection ──────────────────┚┖─────────────────────────────╮
│ Projections: length(raw_json)                                │
│ 37,929 rows                                              0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Table Scan ──────────────────┚┖─────────────────────────────╮
│ Table: "duckdb-scan-microbatch".main.bluesky                 │
│ Type: Sequential Scan                                        │
│ Projections: raw_json                                        │
│ Filters:                                                     │
│ time_us >= 1732207132789926,                                 │
│ collection = 'app.bsky.feed.post',                           │
│ json_extract_string(raw_json, '$.commit.record.text') != ''  │
│ Row Groups Scanned: 10 / 10                                  │
│ 37,929 rows                                           80.0ms │
╰──────────────────────────────────────────────────────────────╯
```

</details>

### duckdb-indexed · single

<details>
<summary>JQ1</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0040s │
╰─────────────────────╯
╭─ Top N ─────────────────────────────────────╮
│ Top: 10                                     │
│ Order By: cnt DESC, collection ASC          │
│ 10 rows                                 0µs │
╰──────────────────────┬──────────────────────╯
╭─ Hash Group By ──────┴──────────────────────╮
│ Groups: #0                                  │
│ Aggregates: count_star()                    │
│ 15 rows                                 0µs │
╰──────────────────────┒┎─────────────────────╯
╭─ Projection ─────────┚┖─────────────────────╮
│ Projections: collection                     │
│ 943,687 rows                            0µs │
╰──────────────────────┒┎─────────────────────╯
╭─ Table Scan ─────────┚┖─────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky │
│ Type: Sequential Scan                       │
│ Projections: collection                     │
│ Row Groups Scanned: 11 / 11                 │
│ 943,687 rows                            0µs │
╰─────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ2</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0458s │
╰─────────────────────╯
╭─ Top N ─────────────────────────────────────╮
│ Top: 10                                     │
│ Order By: cnt DESC, collection ASC          │
│ 10 rows                                 0µs │
╰──────────────────────┬──────────────────────╯
╭─ CTE ────────────────┴──────────────────────╮
│ CTE Name: __aggregate_cte_7                 │
│ Table Index: 7                              │
│ Execution Mode: STREAMING_FANOUT            │
│ Fanout Mode: DIRECT                         │
│ Consumers: 2                                │
│ Direct Consumers: 2                         │
│ Buffered Consumers: 0                       │
│ Chunk Storage: NONE                         │
│ Order Mode: SEQUENTIAL                      │
│ 0 rows                               30.0ms │
╰──────────────────────┰┰─────────────────────╯
                       ┃┠─────────────────────────────────────────────╮
╭─ Table Scan ─────────┚┖─────────────────────╮  ╭─ Projection ───────┴───────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky │  │ Projections: #1, #0, #2                │
│ Type: Sequential Scan                       │  │ 13 rows                            0µs │
│ Projections: collection, did                │  ╰────────────────────┬───────────────────╯
│ Filters: kind = 'commit',                   │  ╭─ Hash Join ────────┴───────────────────╮
│          operation = 'create'               │  │ Join Type: INNER                       │
│ Row Groups Scanned: 9 / 11                  │  │ Conditions: #0 IS NOT DISTINCT FROM #0 │
│ 896,208 rows                         20.0ms │  │ 13 rows                            0µs │
╰─────────────────────────────────────────────╯  ╰────────────────────┬───────────────────╯
                                                                      ├────────────────────────────────────╮
                                                 ╭─ Hash Group By ────┴───────────────────╮  ╭─ Hash Group By ──────────╮
                                                 │ Groups: #0                             │  │ Groups: #0               │
                                                 │ Aggregates: count_star()               │  │ Aggregates: count_star() │
                                                 │ 13 rows                            0µs │  │ 13 rows              0µs │
                                                 ╰────────────────────┒┎──────────────────╯  ╰─────────────┬────────────╯
                                                 ╭─ Projection ───────┚┖──────────────────╮  ╭─ Projection ┴────────────╮
                                                 │ Projections: collection                │  │ Projections: #0          │
                                                 │ 896,208 rows                       0µs │  │ 248,949 rows         0µs │
                                                 ╰────────────────────┒┎──────────────────╯  ╰─────────────┬────────────╯
                                                 ╭─ CTE Scan ─────────┚┖──────────────────╮  ╭─ Hash Group By ──────────╮
                                                 │ CTE Index: 7                           │  │ Groups: #0, #1           │
                                                 │ CTE Mode: DIRECT                       │  │ 248,949 rows      20.0ms │
                                                 │ Consumer: 0                            │  ╰─────────────┒┎───────────╯
                                                 │ 896,208 rows                       0µs │  ╭─ Projection ┚┖───────────╮
                                                 ╰────────────────────────────────────────╯  │ Projections: collection, │
                                                                                             │              did         │
                                                                                             │ 896,208 rows         0µs │
                                                                                             ╰─────────────┒┎───────────╯
                                                                                             ╭─ CTE Scan ──┚┖───────────╮
                                                                                             │ CTE Index: 7             │
                                                                                             │ CTE Mode: DIRECT         │
                                                                                             │ Consumer: 1              │
                                                                                             │ 896,208 rows         0µs │
                                                                                             ╰──────────────────────────╯
```

</details>

<details>
<summary>JQ3</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0064s │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────╮
│ Projections:                                 │
│ #0,                                          │
│ "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE)), │
│ #2, #3                                       │
│ 1 row                                    0µs │
╰───────────────────────┬──────────────────────╯
╭─ Ungrouped Aggregate ─┴──────────────────────╮
│ Aggregates: count_star(),                    │
│             sum_no_overflow(#0), min(#1),    │
│             max(#2)                          │
│ 1 row                                    0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: #0, time_us, time_us            │
│ 150 rows                                 0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: length(raw_json), time_us       │
│ 150 rows                                 0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky  │
│ Type: Index Scan                             │
│ Projections: raw_json, time_us               │
│ Filters:                                     │
│ did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'     │
│ Row Groups Scanned: 0 / 11                   │
│ 150 rows                              10.0ms │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ4</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0022s │
╰─────────────────────╯
╭─ Ungrouped Aggregate ───────────────────────╮
│ Aggregates: count_star()                    │
│ 1 row                                   0µs │
╰──────────────────────┒┎─────────────────────╯
╭─ Table Scan ─────────┚┖─────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky │
│ Type: Index Scan                            │
│ Filters:                                    │
│ did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'    │
│ Row Groups Scanned: 0 / 11                  │
│ 150 rows                                0µs │
╰─────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ5</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0065s │
│ Data Read: 262.1 kB │
╰─────────────────────╯
╭─ Order By ──────────────────────────────────╮
│ Order By: cnt DESC, collection ASC          │
│ 13 rows                                 0µs │
╰──────────────────────┬──────────────────────╯
╭─ Hash Group By ──────┴──────────────────────╮
│ Groups: #0                                  │
│ Aggregates: count_star(), avg(#1)           │
│ 13 rows                                 0µs │
╰──────────────────────┒┎─────────────────────╯
╭─ Projection ─────────┚┖─────────────────────╮
│ Projections: collection, length(raw_json)   │
│ 32,957 rows                             0µs │
╰──────────────────────┒┎─────────────────────╯
╭─ Table Scan ─────────┚┖─────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky │
│ Type: Sequential Scan                       │
│ Projections: collection, raw_json           │
│ Filters: time_us < 1732206379000167         │
│ Row Groups Scanned: 1 / 11                  │
│ 32,957 rows                             0µs │
╰─────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ6</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0149s │
│ Data Read: 524.2 kB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────╮
│ Projections:                                 │
│ #0,                                          │
│ "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))  │
│ 1 row                                    0µs │
╰───────────────────────┬──────────────────────╯
╭─ Ungrouped Aggregate ─┴──────────────────────╮
│ Aggregates: count_star(),                    │
│             sum_no_overflow(#0)              │
│ 1 row                                    0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: #0                              │
│ 38,039 rows                              0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Projection ──────────┚┖─────────────────────╮
│ Projections: length(raw_json)                │
│ 38,039 rows                              0µs │
╰───────────────────────┒┎─────────────────────╯
╭─ Table Scan ──────────┚┖─────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky  │
│ Type: Sequential Scan                        │
│ Projections: raw_json                        │
│ Filters:                                     │
│ time_us >= 1732207132789926,                 │
│ collection = 'app.bsky.feed.post'            │
│ Row Groups Scanned: 3 / 11                   │
│ 38,039 rows                           10.0ms │
╰──────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ6-json</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0292s │
│ Data Read: 524.2 kB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────────────────────╮
│ Projections:                                                 │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))              │
│ 1 row                                                    0µs │
╰───────────────────────────────┬──────────────────────────────╯
╭─ Ungrouped Aggregate ─────────┴──────────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)                │
│ 1 row                                                    0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Projection ──────────────────┚┖─────────────────────────────╮
│ Projections: #0                                              │
│ 37,929 rows                                              0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Projection ──────────────────┚┖─────────────────────────────╮
│ Projections: length(raw_json)                                │
│ 37,929 rows                                              0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Table Scan ──────────────────┚┖─────────────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky                  │
│ Type: Sequential Scan                                        │
│ Projections: raw_json                                        │
│ Filters:                                                     │
│ time_us >= 1732207132789926,                                 │
│ collection = 'app.bsky.feed.post',                           │
│ json_extract_string(raw_json, '$.commit.record.text') != ''  │
│ Row Groups Scanned: 3 / 11                                   │
│ 37,929 rows                                           20.0ms │
╰──────────────────────────────────────────────────────────────╯
```

</details>

### duckdb-indexed · microbatch

<details>
<summary>JQ1</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0040s │
╰─────────────────────╯
╭─ Top N ─────────────────────────────────────────╮
│ Top: 10                                         │
│ Order By: cnt DESC, collection ASC              │
│ 10 rows                                     0µs │
╰────────────────────────┬────────────────────────╯
╭─ Hash Group By ────────┴────────────────────────╮
│ Groups: #0                                      │
│ Aggregates: count_star()                        │
│ 15 rows                                     0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Projection ───────────┚┖───────────────────────╮
│ Projections: collection                         │
│ 943,687 rows                                0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Table Scan ───────────┚┖───────────────────────╮
│ Table: "duckdb-indexed-microbatch".main.bluesky │
│ Type: Sequential Scan                           │
│ Projections: collection                         │
│ Row Groups Scanned: 11 / 11                     │
│ 943,687 rows                                0µs │
╰─────────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ2</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0424s │
╰─────────────────────╯
╭─ Top N ─────────────────────────────────────────╮
│ Top: 10                                         │
│ Order By: cnt DESC, collection ASC              │
│ 10 rows                                     0µs │
╰────────────────────────┬────────────────────────╯
╭─ CTE ──────────────────┴────────────────────────╮
│ CTE Name: __aggregate_cte_7                     │
│ Table Index: 7                                  │
│ Execution Mode: STREAMING_FANOUT                │
│ Fanout Mode: DIRECT                             │
│ Consumers: 2                                    │
│ Direct Consumers: 2                             │
│ Buffered Consumers: 0                           │
│ Chunk Storage: NONE                             │
│ Order Mode: SEQUENTIAL                          │
│ 0 rows                                   20.0ms │
╰────────────────────────┰┰───────────────────────╯
                         ┃┠───────────────────────────────────────────────╮
╭─ Table Scan ───────────┚┖───────────────────────╮  ╭─ Projection ───────┴───────────────────╮
│ Table: "duckdb-indexed-microbatch".main.bluesky │  │ Projections: #1, #0, #2                │
│ Type: Sequential Scan                           │  │ 13 rows                            0µs │
│ Projections: collection, did                    │  ╰────────────────────┬───────────────────╯
│ Filters: kind = 'commit', operation = 'create'  │  ╭─ Hash Join ────────┴───────────────────╮
│ Row Groups Scanned: 9 / 11                      │  │ Join Type: INNER                       │
│ 896,208 rows                             20.0ms │  │ Conditions: #0 IS NOT DISTINCT FROM #0 │
╰─────────────────────────────────────────────────╯  │ 13 rows                            0µs │
                                                     ╰────────────────────┬───────────────────╯
                                                                          ├────────────────────────────────────╮
                                                     ╭─ Hash Group By ────┴───────────────────╮  ╭─ Hash Group By ──────────╮
                                                     │ Groups: #0                             │  │ Groups: #0               │
                                                     │ Aggregates: count_star()               │  │ Aggregates: count_star() │
                                                     │ 13 rows                            0µs │  │ 13 rows              0µs │
                                                     ╰────────────────────┒┎──────────────────╯  ╰─────────────┬────────────╯
                                                     ╭─ Projection ───────┚┖──────────────────╮  ╭─ Projection ┴────────────╮
                                                     │ Projections: collection                │  │ Projections: #0          │
                                                     │ 896,208 rows                       0µs │  │ 248,949 rows         0µs │
                                                     ╰────────────────────┒┎──────────────────╯  ╰─────────────┬────────────╯
                                                     ╭─ CTE Scan ─────────┚┖──────────────────╮  ╭─ Hash Group By ──────────╮
                                                     │ CTE Index: 7                           │  │ Groups: #0, #1           │
                                                     │ CTE Mode: DIRECT                       │  │ 248,949 rows      20.0ms │
                                                     │ Consumer: 0                            │  ╰─────────────┒┎───────────╯
                                                     │ 896,208 rows                       0µs │  ╭─ Projection ┚┖───────────╮
                                                     ╰────────────────────────────────────────╯  │ Projections: collection, │
                                                                                                 │              did         │
                                                                                                 │ 896,208 rows         0µs │
                                                                                                 ╰─────────────┒┎───────────╯
                                                                                                 ╭─ CTE Scan ──┚┖───────────╮
                                                                                                 │ CTE Index: 7             │
                                                                                                 │ CTE Mode: DIRECT         │
                                                                                                 │ Consumer: 1              │
                                                                                                 │ 896,208 rows         0µs │
                                                                                                 ╰──────────────────────────╯
```

</details>

<details>
<summary>JQ3</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0064s │
╰─────────────────────╯
╭─ Projection ────────────────────────────────────╮
│ Projections:                                    │
│ #0,                                             │
│ "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE)),    │
│ #2, #3                                          │
│ 1 row                                       0µs │
╰────────────────────────┬────────────────────────╯
╭─ Ungrouped Aggregate ──┴────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0),  │
│             min(#1), max(#2)                    │
│ 1 row                                       0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Projection ───────────┚┖───────────────────────╮
│ Projections: #0, time_us, time_us               │
│ 150 rows                                    0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Projection ───────────┚┖───────────────────────╮
│ Projections: length(raw_json), time_us          │
│ 150 rows                                    0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Table Scan ───────────┚┖───────────────────────╮
│ Table: "duckdb-indexed-microbatch".main.bluesky │
│ Type: Index Scan                                │
│ Projections: raw_json, time_us                  │
│ Filters:                                        │
│ did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'        │
│ Row Groups Scanned: 0 / 11                      │
│ 150 rows                                 10.0ms │
╰─────────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ4</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0021s │
╰─────────────────────╯
╭─ Ungrouped Aggregate ───────────────────────────╮
│ Aggregates: count_star()                        │
│ 1 row                                       0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Table Scan ───────────┚┖───────────────────────╮
│ Table: "duckdb-indexed-microbatch".main.bluesky │
│ Type: Index Scan                                │
│ Filters:                                        │
│ did = 'did:plc:3oejqpgv3ob7zpjnbheliprh'        │
│ Row Groups Scanned: 0 / 11                      │
│ 150 rows                                    0µs │
╰─────────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ5</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0076s │
│ Data Read: 262.1 kB │
╰─────────────────────╯
╭─ Order By ──────────────────────────────────────╮
│ Order By: cnt DESC, collection ASC              │
│ 13 rows                                     0µs │
╰────────────────────────┬────────────────────────╯
╭─ Hash Group By ────────┴────────────────────────╮
│ Groups: #0                                      │
│ Aggregates: count_star(), avg(#1)               │
│ 13 rows                                     0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Projection ───────────┚┖───────────────────────╮
│ Projections: collection, length(raw_json)       │
│ 32,957 rows                                 0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Table Scan ───────────┚┖───────────────────────╮
│ Table: "duckdb-indexed-microbatch".main.bluesky │
│ Type: Sequential Scan                           │
│ Projections: collection, raw_json               │
│ Filters: time_us < 1732206379000167             │
│ Row Groups Scanned: 1 / 11                      │
│ 32,957 rows                                 0µs │
╰─────────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ6</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0157s │
│ Data Read: 262.1 kB │
╰─────────────────────╯
╭─ Projection ────────────────────────────────────╮
│ Projections:                                    │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE)) │
│ 1 row                                       0µs │
╰────────────────────────┬────────────────────────╯
╭─ Ungrouped Aggregate ──┴────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)   │
│ 1 row                                       0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Projection ───────────┚┖───────────────────────╮
│ Projections: #0                                 │
│ 38,039 rows                                 0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Projection ───────────┚┖───────────────────────╮
│ Projections: length(raw_json)                   │
│ 38,039 rows                                 0µs │
╰────────────────────────┒┎───────────────────────╯
╭─ Table Scan ───────────┚┖───────────────────────╮
│ Table: "duckdb-indexed-microbatch".main.bluesky │
│ Type: Sequential Scan                           │
│ Projections: raw_json                           │
│ Filters:                                        │
│ time_us >= 1732207132789926,                    │
│ collection = 'app.bsky.feed.post'               │
│ Row Groups Scanned: 3 / 11                      │
│ 38,039 rows                              10.0ms │
╰─────────────────────────────────────────────────╯
```

</details>

<details>
<summary>JQ6-json</summary>

```text
╭─ Summary ───────────╮
│ Total Time: 0.0293s │
│ Data Read: 262.1 kB │
╰─────────────────────╯
╭─ Projection ─────────────────────────────────────────────────╮
│ Projections:                                                 │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))              │
│ 1 row                                                    0µs │
╰───────────────────────────────┬──────────────────────────────╯
╭─ Ungrouped Aggregate ─────────┴──────────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)                │
│ 1 row                                                    0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Projection ──────────────────┚┖─────────────────────────────╮
│ Projections: #0                                              │
│ 37,929 rows                                              0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Projection ──────────────────┚┖─────────────────────────────╮
│ Projections: length(raw_json)                                │
│ 37,929 rows                                              0µs │
╰───────────────────────────────┒┎─────────────────────────────╯
╭─ Table Scan ──────────────────┚┖─────────────────────────────╮
│ Table: "duckdb-indexed-microbatch".main.bluesky              │
│ Type: Sequential Scan                                        │
│ Projections: raw_json                                        │
│ Filters:                                                     │
│ time_us >= 1732207132789926,                                 │
│ collection = 'app.bsky.feed.post',                           │
│ json_extract_string(raw_json, '$.commit.record.text') != ''  │
│ Row Groups Scanned: 3 / 11                                   │
│ 37,929 rows                                           20.0ms │
╰──────────────────────────────────────────────────────────────╯
```

</details>

## Reproduce

```sh
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH"
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-jsonbench
target/release/lsm-jsonbench prepare bench-data/bluesky_file_0001.json.gz bench-data/jsonbench-run
target/release/lsm-jsonbench run bench-data/jsonbench-run
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_jsonbench.py
uv run python3 scripts/report_jsonbench.py
```
