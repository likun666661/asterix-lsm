# Bluesky 1M JSONBench HTAP raw report

Both HTAP databases matched all seven fields of **943,687 ordered live rows** against `live-model.csv`. Each of 84 timed SQL samples matched the saved Row LSM and DuckDB 2.0.1 results. The same repetitions checked the exact integer length sum and row count for each average.

## Reproduction and timing

- The runs used the existing one-million-event native CSV and 50,000-event churn CSV. Each mode started from a separate copy of the same flushed native PAX database.
- Native replay used buffered WAL writes. Historical single mode synced the primary WAL per operation. Microbatch mode placed 1,000 writes in one checksummed WAL frame and synced once per frame. The PKI and DID index WALs stayed buffered during foreground commits. Checkpointing and background maintenance have their own storage barriers.
- Apache DataFusion 56.0.0 used one target partition and one Tokio worker. The existing DuckDB 2.0.1 baselines used one thread. The Rust scan produced batches on the SQL worker. Query times include planning, execution, and result consumption.
- Each cold query cleared the shared row and PAX chunk cache. Warm queries followed immediately. Columnar scans bypassed the decoded cache on both passes. The PAX footer indexes, including dictionary membership metadata, remained open with the tables. Filesystem caches were available throughout.
- Primary keys stay sorted inside each PAX stripe. Wide byte columns store filter-ordered pages inside their column chunk. The scan first selects row ordinals, then fetches only the runs of pages that contain selected rows.
- Three cold/warm pairs ran per query and mode. Integer-sum validation, EXPLAIN ANALYZE, and the ordered model comparison ran outside the timed samples. The v1 and DuckDB measurements are reused from their earlier serial runs.
- HTAP host — Apple M5 (10 logical cores, 32 GiB), macOS 26.5.1 (25F80), Rust 1.100.1. Serial run started at 2026-12-07T22:52:06+08:00 after tests, Clippy, and the release build completed. Now drawing from 'AC Power'. Low-power mode setting 0. Pre-launch one-second CPU samples were 78.29% and 82.28% idle. The benchmark ran on the shared local host.
- HTAP microbatch retry — The first microbatch attempt completed mutation replay and then hit a transient missing file during post-checkpoint size accounting. That attempt contributed no published measurements. The retry started at 2026-12-07T23:01:38+08:00 after the full test, lint, and release build gates passed again. It used a fresh copy of the original native snapshot. Pre-launch CPU samples were 82.52% and 76.33% idle.
- Baseline host — Apple M5 (10 logical cores, 32 GiB), macOS 26.5.1 (25F80), Rust 1.100.1, uv 0.13.9, on battery with low-power mode disabled. Engines ran serially on 2026-12-07 after workspace tests, Clippy, and compilation completed. Pre-launch two-second samples showed 76.5–79.5% idle CPU for LSM, 47.6–55.4% for DuckDB scan, and 63.4–72.2% for DuckDB indexed. Background desktop and VM activity remained, so these measurements describe a shared host.
- SHA-256 of `native.csv` — `724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee`.
- SHA-256 of `churn.csv` — `bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a`.
- SHA-256 of `live-model.csv` — `85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a`.

## Replay and commits

HTAP native replay took 27,410.017 ms plus 486.056 ms for drain and close, for 35,847.3 events/s including drain and 709,335,544 logical file bytes.

| Engine | Mode | Ops/txn | Commit ms | Ops/s | p50 txn ms | p99 txn ms | Checkpoint ms | Bytes |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| asterix-lsm | single | 1 | 571,862.559 | 87.4 | 11.952 | 18.399 | 485.545 | 750,660,173 |
| asterix-lsm-htap | single | 1 | 203,429.980 | 245.8 | 4.005 | 5.149 | 481.603 | 740,505,671 |
| asterix-lsm-htap | microbatch | 1,000 | 1,452.836 | 34,415.4 | 25.584 | 87.212 | 1346.024 | 737,901,785 |
| duckdb-scan | single | 1 | 1,245,061.619 | 40.2 | 23.535 | 43.981 | 1061.969 | 531,116,032 |
| duckdb-scan | microbatch | 1,000 | 58,952.747 | 848.1 | 1165.641 | 1317.112 | 0.180 | 531,116,032 |
| duckdb-indexed | single | 1 | 22,923.474 | 2,181.2 | 0.469 | 0.797 | 17.353 | 519,057,408 |
| duckdb-indexed | microbatch | 1,000 | 7,179.903 | 6,963.9 | 100.131 | 1629.931 | 46.266 | 516,698,112 |

HTAP file sizes count the closed database directories after obsolete files have been unlinked.
The initial microbatch directory sample included 34,768,077 bytes of files still awaiting unlink.

- single committed 50,000 authoritative WAL groups. Bitmap churn invalidated 50,000 disk entries, recorded 28 concurrent marks, and transferred 12 marks to compaction outputs.

- microbatch committed 50 authoritative WAL groups. Bitmap churn invalidated 50,000 disk entries, recorded 9 concurrent marks, and transferred 3 marks to compaction outputs.

## Three-way comparisons

Times are milliseconds. Speedup is baseline time divided by HTAP time. The Row LSM baseline used single-operation transactions.

| Metric | Mode | Cache | Row LSM | HTAP LSM | DuckDB scan | DuckDB indexed | Row/HTAP | Scan/HTAP | Indexed/HTAP |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| native_total | single |  | 33,439.420 | 27,896.073 | 24,405.051 | 8,162.919 | 1.20× | 0.87× | 0.29× |
| historical | single |  | 571,862.559 | 203,429.980 | 1,245,061.619 | 22,923.474 | 2.81× | 6.12× | 0.11× |
| historical_checkpoint | single |  | 485.545 | 481.603 | 1,061.969 | 17.353 | 1.01× | 2.21× | 0.04× |
| JQ1 | single | cold | 661.859 | 10.992 | 4.291 | 4.418 | 60.21× | 0.39× | 0.40× |
| JQ1 | single | warm | 694.484 | 10.977 | 3.795 | 3.589 | 63.27× | 0.35× | 0.33× |
| JQ2 | single | cold | 616.558 | 40.040 | 48.312 | 47.004 | 15.40× | 1.21× | 1.17× |
| JQ2 | single | warm | 677.149 | 40.072 | 44.663 | 43.327 | 16.90× | 1.11× | 1.08× |
| JQ3 | single | cold | 1.171 | 0.436 | 21.959 | 6.632 | 2.69× | 50.40× | 15.22× |
| JQ3 | single | warm | 0.712 | 0.301 | 13.112 | 1.527 | 2.36× | 43.57× | 5.07× |
| JQ4 | single | cold | 0.314 | 0.139 | 13.424 | 2.279 | 2.25× | 96.41× | 16.37× |
| JQ4 | single | warm | 0.201 | 0.108 | 11.913 | 1.009 | 1.86× | 110.39× | 9.35× |
| JQ5 | single | cold | 293.735 | 7.385 | 6.712 | 7.039 | 39.77× | 0.91× | 0.95× |
| JQ5 | single | warm | 355.127 | 7.106 | 5.503 | 5.737 | 49.98× | 0.77× | 0.81× |
| JQ6 | single | cold | 147.857 | 9.674 | 31.948 | 14.973 | 15.28× | 3.30× | 1.55× |
| JQ6 | single | warm | 197.689 | 9.657 | 20.289 | 12.243 | 20.47× | 2.10× | 1.27× |
| JQ6-json | single | cold | 239.852 | 35.665 | 81.991 | 29.611 | 6.73× | 2.30× | 0.83× |
| JQ6-json | single | warm | 301.383 | 35.576 | 68.608 | 26.663 | 8.47× | 1.93× | 0.75× |
| native_total | microbatch |  | 33,439.420 | 27,896.073 | 24,405.051 | 8,162.919 | 1.20× | 0.87× | 0.29× |
| historical | microbatch |  | 571,862.559 | 1,452.836 | 58,952.747 | 7,179.903 | 393.62× | 40.58× | 4.94× |
| historical_checkpoint | microbatch |  | 485.545 | 1,346.024 | 0.180 | 46.266 | 0.36× | 0.00× | 0.03× |
| JQ1 | microbatch | cold | 661.859 | 11.729 | 4.761 | 4.240 | 56.43× | 0.41× | 0.36× |
| JQ1 | microbatch | warm | 694.484 | 11.705 | 3.725 | 3.688 | 59.33× | 0.32× | 0.32× |
| JQ2 | microbatch | cold | 616.558 | 44.061 | 43.502 | 43.561 | 13.99× | 0.99× | 0.99× |
| JQ2 | microbatch | warm | 677.149 | 42.542 | 40.746 | 40.328 | 15.92× | 0.96× | 0.95× |
| JQ3 | microbatch | cold | 1.171 | 0.640 | 21.026 | 5.962 | 1.83× | 32.84× | 9.31× |
| JQ3 | microbatch | warm | 0.712 | 0.419 | 12.503 | 1.439 | 1.70× | 29.86× | 3.44× |
| JQ4 | microbatch | cold | 0.314 | 0.203 | 13.074 | 2.446 | 1.55× | 64.47× | 12.06× |
| JQ4 | microbatch | warm | 0.201 | 0.131 | 11.700 | 1.062 | 1.53× | 89.17× | 8.09× |
| JQ5 | microbatch | cold | 293.735 | 7.603 | 6.472 | 6.716 | 38.63× | 0.85× | 0.88× |
| JQ5 | microbatch | warm | 355.127 | 7.916 | 5.486 | 5.783 | 44.86× | 0.69× | 0.73× |
| JQ6 | microbatch | cold | 147.857 | 9.433 | 31.240 | 16.099 | 15.67× | 3.31× | 1.71× |
| JQ6 | microbatch | warm | 197.689 | 9.332 | 20.260 | 12.836 | 21.18× | 2.17× | 1.38× |
| JQ6-json | microbatch | cold | 239.852 | 36.083 | 83.572 | 30.662 | 6.65× | 2.32× | 0.85× |
| JQ6-json | microbatch | warm | 301.383 | 35.856 | 69.611 | 27.161 | 8.41× | 1.94× | 0.76× |

## Latency targets

Median cold and warm times are evaluated against the targets in [SPEC-HTAP-REVENGE.md](../SPEC-HTAP-REVENGE.md).

| Query | Cold target (ms) | Warm target (ms) | Single cold / warm (ms) | Microbatch cold / warm (ms) |
|---|---:|---:|---:|---:|
| JQ1 | 15 | 15 | 10.992 / 10.977 | 11.729 / 11.705 |
| JQ2 | 80 | 80 | 40.040 / 40.072 | 44.061 / 42.542 |
| JQ3 | 1 | 1 | 0.436 / 0.301 | 0.640 / 0.419 |
| JQ4 | 0.4 | 0.25 | 0.139 / 0.108 | 0.203 / 0.131 |
| JQ5 | 25 | 25 | 7.385 / 7.106 | 7.603 / 7.916 |
| JQ6 | 25 | 25 | 9.674 / 9.657 | 9.433 / 9.332 |
| JQ6-json | 45 | 45 | 35.665 / 35.576 | 36.083 / 35.856 |

An asterisk marks a median at or above its target. The raw samples below retain the outliers.

## HTAP samples and physical scan metrics

Read counts are file chunk fetches. Column byte totals cover payload chunks and checksums. PK and sequence are listed separately. Pruning includes rejected SSTables and their stripes. Index-only primary counters are zero.

| Mode | Query | Cache | Samples (ms) | Chunk reads | Stripes fetched | Payload bytes | Raw JSON bytes | Components pruned/total | Stripes pruned/total | Bitmap rows skipped |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| single | JQ1 | cold | 43.202, 10.992, 10.936 | 317 | 317 | 1,026,552 | 0 | 0/84 | 0/317 | 35,885 |
| single | JQ1 | warm | 11.430, 10.977, 10.653 | 317 | 317 | 1,026,552 | 0 | 0/84 | 0/317 | 35,885 |
| single | JQ2 | cold | 81.452, 40.040, 39.846 | 1,241 | 314 | 38,267,793 | 0 | 0/84 | 3/317 | 35,885 |
| single | JQ2 | warm | 40.989, 40.072, 39.965 | 1,241 | 314 | 38,267,793 | 0 | 0/84 | 3/317 | 35,885 |
| single | JQ3 | cold | 1.853, 0.436, 0.396 | 5 | 0 | 1,936,384 | 1,903,612 | 0/0 | 0/0 | 0 |
| single | JQ3 | warm | 0.434, 0.301, 0.294 | 0 | 0 | 0 | 0 | 0/0 | 0/0 | 0 |
| single | JQ4 | cold | 0.153, 0.139, 0.136 | 0 | 0 | 0 | 0 | 0/0 | 0/0 | 0 |
| single | JQ4 | warm | 0.108, 0.109, 0.102 | 0 | 0 | 0 | 0 | 0/0 | 0/0 | 0 |
| single | JQ5 | cold | 42.175, 7.214, 7.385 | 858 | 286 | 30,798,293 | 22,530,792 | 10/84 | 31/317 | 35,884 |
| single | JQ5 | warm | 7.159, 7.078, 7.106 | 858 | 286 | 30,798,293 | 22,530,792 | 10/84 | 31/317 | 35,884 |
| single | JQ6 | cold | 23.217, 9.571, 9.674 | 394 | 131 | 50,975,176 | 47,097,173 | 47/84 | 186/317 | 2,494 |
| single | JQ6 | warm | 9.835, 9.657, 9.452 | 394 | 131 | 50,975,176 | 47,097,173 | 47/84 | 186/317 | 2,494 |
| single | JQ6-json | cold | 35.569, 35.665, 35.982 | 394 | 131 | 50,975,176 | 47,097,173 | 47/84 | 186/317 | 2,494 |
| single | JQ6-json | warm | 35.523, 36.211, 35.576 | 394 | 131 | 50,975,176 | 47,097,173 | 47/84 | 186/317 | 2,494 |
| microbatch | JQ1 | cold | 30.091, 11.610, 11.729 | 315 | 315 | 1,023,387 | 0 | 0/84 | 0/315 | 32,728 |
| microbatch | JQ1 | warm | 11.822, 11.705, 11.550 | 315 | 315 | 1,023,387 | 0 | 0/84 | 0/315 | 32,728 |
| microbatch | JQ2 | cold | 68.916, 44.061, 43.281 | 1,239 | 313 | 38,154,985 | 0 | 0/84 | 2/315 | 32,728 |
| microbatch | JQ2 | warm | 43.986, 42.542, 42.308 | 1,239 | 313 | 38,154,985 | 0 | 0/84 | 2/315 | 32,728 |
| microbatch | JQ3 | cold | 4.691, 0.611, 0.640 | 9 | 0 | 3,932,718 | 3,867,174 | 0/0 | 0/0 | 0 |
| microbatch | JQ3 | warm | 0.637, 0.395, 0.419 | 0 | 0 | 0 | 0 | 0/0 | 0/0 | 0 |
| microbatch | JQ4 | cold | 0.267, 0.203, 0.163 | 0 | 0 | 0 | 0 | 0/0 | 0/0 | 0 |
| microbatch | JQ4 | warm | 0.155, 0.131, 0.128 | 0 | 0 | 0 | 0 | 0/0 | 0/0 | 0 |
| microbatch | JQ5 | cold | 19.985, 7.596, 7.603 | 858 | 286 | 30,616,281 | 22,365,880 | 10/84 | 29/315 | 32,728 |
| microbatch | JQ5 | warm | 7.952, 7.916, 7.544 | 858 | 286 | 30,616,281 | 22,365,880 | 10/84 | 29/315 | 32,728 |
| microbatch | JQ6 | cold | 9.974, 9.178, 9.433 | 384 | 128 | 51,118,729 | 47,311,452 | 47/84 | 187/315 | 0 |
| microbatch | JQ6 | warm | 9.891, 9.332, 9.217 | 384 | 128 | 51,118,729 | 47,311,452 | 47/84 | 187/315 | 0 |
| microbatch | JQ6-json | cold | 35.590, 36.083, 36.291 | 384 | 128 | 51,118,729 | 47,311,452 | 47/84 | 187/315 | 0 |
| microbatch | JQ6-json | warm | 37.385, 35.856, 35.641 | 384 | 128 | 51,118,729 | 47,311,452 | 47/84 | 187/315 | 0 |

Physical counts in the table are medians. The HTAP CSV has every repetition and per-column read counts.

## Query results

### JQ1

```json
{"rows": [["app.bsky.feed.like", 429207], ["app.bsky.graph.follow", 335267], ["app.bsky.feed.post", 85036], ["app.bsky.feed.repost", 56610], ["app.bsky.graph.block", 13707], ["app.bsky.actor.profile", 9273], ["app.bsky.graph.listitem", 7461], ["", 5328], ["app.bsky.graph.listblock", 847], ["app.bsky.graph.starterpack", 287]], "exact_rows": [["app.bsky.feed.like", 429207], ["app.bsky.graph.follow", 335267], ["app.bsky.feed.post", 85036], ["app.bsky.feed.repost", 56610], ["app.bsky.graph.block", 13707], ["app.bsky.actor.profile", 9273], ["app.bsky.graph.listitem", 7461], ["", 5328], ["app.bsky.graph.listblock", 847], ["app.bsky.graph.starterpack", 287]]}
```

### JQ2

```json
{"rows": [["app.bsky.feed.like", 429207, 115740], ["app.bsky.graph.follow", 335267, 63605], ["app.bsky.feed.repost", 56610, 26427], ["app.bsky.feed.post", 49875, 32776], ["app.bsky.graph.block", 13707, 5736], ["app.bsky.graph.listitem", 7461, 1077], ["app.bsky.actor.profile", 2594, 2594], ["app.bsky.graph.listblock", 847, 446], ["app.bsky.graph.list", 230, 191], ["app.bsky.feed.threadgate", 223, 191]], "exact_rows": [["app.bsky.feed.like", 429207, 115740], ["app.bsky.graph.follow", 335267, 63605], ["app.bsky.feed.repost", 56610, 26427], ["app.bsky.feed.post", 49875, 32776], ["app.bsky.graph.block", 13707, 5736], ["app.bsky.graph.listitem", 7461, 1077], ["app.bsky.actor.profile", 2594, 2594], ["app.bsky.graph.listblock", 847, 446], ["app.bsky.graph.list", 230, 191], ["app.bsky.feed.threadgate", 223, 191]]}
```

### JQ3

```json
{"rows": [[150, 396.16, 1732206706216284, 1732207161973510]], "exact_rows": [[150, 59424, 1732206706216284, 1732207161973510]]}
```

### JQ4

```json
{"rows": [[150]], "exact_rows": [[150]]}
```

### JQ5

```json
{"rows": [["app.bsky.feed.like", 16085, 502.0369288156668], ["app.bsky.graph.follow", 12957, 394.0255460368912], ["app.bsky.feed.repost", 2222, 506.0], ["app.bsky.feed.post", 537, 784.3016759776536], ["app.bsky.graph.block", 499, 392.0], ["", 238, 225.42857142857142], ["app.bsky.graph.listitem", 193, 479.0621761658031], ["app.bsky.actor.profile", 169, 663.2130177514792], ["app.bsky.graph.listblock", 30, 439.0], ["app.bsky.feed.threadgate", 9, 506.1111111111111], ["app.bsky.graph.list", 7, 448.2857142857143], ["app.bsky.graph.starterpack", 7, 2207.4285714285716], ["app.bsky.feed.postgate", 4, 524.0]], "exact_rows": [["app.bsky.feed.like", 16085, 8075264], ["app.bsky.graph.follow", 12957, 5105389], ["app.bsky.feed.repost", 2222, 1124332], ["app.bsky.feed.post", 537, 421170], ["app.bsky.graph.block", 499, 195608], ["", 238, 53652], ["app.bsky.graph.listitem", 193, 92459], ["app.bsky.actor.profile", 169, 112083], ["app.bsky.graph.listblock", 30, 13170], ["app.bsky.feed.threadgate", 9, 4555], ["app.bsky.graph.list", 7, 3138], ["app.bsky.graph.starterpack", 7, 15452], ["app.bsky.feed.postgate", 4, 2096]]}
```

### JQ6

```json
{"rows": [[38039, 807.9085149451878]], "exact_rows": [[38039, 30732032]]}
```

### JQ6-json

```json
{"rows": [[37929, 807.5875451501489]], "exact_rows": [[37929, 30630988]]}
```

## EXPLAIN ANALYZE

### single JQ1

```text
ProjectionExec: expr=[collection@0 as collection, count(Int64(1))@1 as cnt], metrics=[output_rows=10, elapsed_compute=459ns, output_bytes=316.0 B, output_batches=1, expr_0_eval_time=250ns, expr_1_eval_time=1ns]
  SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], filter=[count(Int64(1))@1 IS NULL OR count(Int64(1))@1 > 287 OR count(Int64(1))@1 = 287 AND collection@0 < app.bsky.graph.starterpack], metrics=[output_rows=10, elapsed_compute=11.96µs, output_bytes=316.0 B, output_batches=1, row_replacements=10]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[count(Int64(1))], metrics=[output_rows=15, elapsed_compute=5.25ms, output_bytes=8.2 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=22.74µs, agg_expr_0_evaluate_time=84ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=1.34ms, aggregate_arguments_time=39.17µs, aggregation_time=1.35ms, emitting_time=542ns, time_calculating_group_ids=3.81ms, output_rows_skew=0%]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=None, equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=35.88 K, collection_bytes_read=1.03 M, column_bytes_read=1.03 M, components_pruned=0, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=317, primary_key_bytes_read=0, raw_json_bytes_read=0, sequence_bytes_read=0, stripes_pruned=0, stripes_read=317, stripes_total=317, time_us_bytes_read=0]
```

### single JQ2

```text
SortExec: TopK(fetch=10), expr=[cnt@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], filter=[cnt@1 IS NULL OR cnt@1 > 223 OR cnt@1 = 223 AND collection@0 < app.bsky.feed.threadgate], metrics=[output_rows=10, elapsed_compute=19.79µs, output_bytes=413.0 B, output_batches=1, row_replacements=10]
  ProjectionExec: expr=[collection@0 as collection, CASE WHEN sum(alias2)@1 IS NOT NULL THEN sum(alias2)@1 ELSE 0 END as cnt, count(alias1)@2 as users], metrics=[output_rows=13, elapsed_compute=3.17µs, output_bytes=8.4 KB, output_batches=1, expr_0_eval_time=41ns, expr_1_eval_time=2.25µs, expr_2_eval_time=42ns]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[sum(alias2), count(alias1)], metrics=[output_rows=13, elapsed_compute=1.56ms, output_bytes=8.4 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=1.88µs, agg_expr_0_evaluate_time=875ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=265.42µs, agg_expr_1_arguments_time=1.46µs, agg_expr_1_evaluate_time=125ns, agg_expr_1_merge_time=1ns, agg_expr_1_state_time=1ns, agg_expr_1_update_time=259.29µs, aggregate_arguments_time=5.71µs, aggregation_time=526.92µs, emitting_time=1.88µs, time_calculating_group_ids=1.01ms, output_rows_skew=0%]
      AggregateExec: mode=Single, gby=[collection@1 as collection, did@0 as alias1], aggr=[count(1) as alias2], metrics=[output_rows=248.9 K, elapsed_compute=18.02ms, output_bytes=624.6 MB, output_batches=31, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=25.72µs, agg_expr_0_evaluate_time=709ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=913.16µs, aggregate_arguments_time=43.79µs, aggregation_time=924.28µs, emitting_time=2.67µs, time_calculating_group_ids=16.98ms, output_rows_skew=0%]
        CooperativeExec, metrics=[]
          BlueskyColumnarScanExec: time_us=None, equality=[(3, "commit"), (4, "create")], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=35.88 K, collection_bytes_read=1.02 M, column_bytes_read=38.27 M, components_pruned=0, components_total=84, did_bytes_read=35.22 M, kind_bytes_read=1.01 M, operation_bytes_read=1.02 M, primary_block_reads=1.24 K, primary_key_bytes_read=0, raw_json_bytes_read=0, sequence_bytes_read=0, stripes_pruned=3, stripes_read=314, stripes_total=317, time_us_bytes_read=0]
```

### single JQ3

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json)), min(bluesky.time_us)@2 as min(bluesky.time_us), max(bluesky.time_us)@3 as max(bluesky.time_us)], metrics=[output_rows=1, elapsed_compute=292ns, output_bytes=32.0 B, output_batches=1, expr_0_eval_time=1ns, expr_1_eval_time=1ns, expr_2_eval_time=1ns, expr_3_eval_time=41ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json)), min(bluesky.time_us), max(bluesky.time_us)], metrics=[output_rows=1, elapsed_compute=4.71µs, output_bytes=32.0 B, output_batches=1, agg_expr_0_arguments_time=333ns, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=125ns, agg_expr_1_arguments_time=2.33µs, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=125ns, agg_expr_2_arguments_time=83ns, agg_expr_2_evaluate_time=42ns, agg_expr_2_update_time=291ns, agg_expr_3_arguments_time=42ns, agg_expr_3_evaluate_time=1ns, agg_expr_3_update_time=125ns, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskySecondaryIndexExec: time_us=None, equality=[], did_spans=1, batched=true, stateful=true, index_only=false, metrics=[bitmap_entries_skipped=0, collection_bytes_read=0, column_bytes_read=1.94 M, components_pruned=0, components_total=0, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=5, primary_key_bytes_read=569.5 K, raw_json_bytes_read=1.90 M, sequence_bytes_read=32.77 K, stripes_pruned=0, stripes_read=0, stripes_total=0, time_us_bytes_read=32.77 K]
```

### single JQ4

```text
AggregateExec: mode=Single, gby=[], aggr=[count(bluesky.pk)], metrics=[output_rows=1, elapsed_compute=375ns, output_bytes=8.0 B, output_batches=1, agg_expr_0_arguments_time=83ns, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=42ns, output_rows_skew=0%]
  CooperativeExec, metrics=[]
    BlueskySecondaryIndexExec: time_us=None, equality=[], did_spans=1, batched=true, stateful=true, index_only=true, metrics=[bitmap_entries_skipped=0, collection_bytes_read=0, column_bytes_read=0, components_pruned=0, components_total=0, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=0, primary_key_bytes_read=0, raw_json_bytes_read=0, sequence_bytes_read=0, stripes_pruned=0, stripes_read=0, stripes_total=0, time_us_bytes_read=0]
```

### single JQ5

```text
ProjectionExec: expr=[collection@0 as collection, count(Int64(1))@1 as cnt, avg(length(bluesky.raw_json))@2 as avg_len], metrics=[output_rows=13, elapsed_compute=625ns, output_bytes=521.0 B, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=42ns, expr_2_eval_time=41ns]
  SortExec: expr=[count(Int64(1))@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], metrics=[output_rows=13, elapsed_compute=14.25µs, output_bytes=521.0 B, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=13, elapsed_compute=780.32µs, output_bytes=8.4 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=16.66µs, agg_expr_0_evaluate_time=250ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=42.95µs, agg_expr_1_arguments_time=345.59µs, agg_expr_1_evaluate_time=875ns, agg_expr_1_merge_time=1ns, agg_expr_1_state_time=1ns, agg_expr_1_update_time=73.60µs, aggregate_arguments_time=385.37µs, aggregation_time=133.84µs, emitting_time=2.00µs, time_calculating_group_ids=199.49µs, output_rows_skew=0%]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=Some(TimeBounds { min: None, max: Some(1732206379000166) }), equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=35.88 K, collection_bytes_read=919.5 K, column_bytes_read=30.80 M, components_pruned=10, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=858, primary_key_bytes_read=0, raw_json_bytes_read=22.53 M, sequence_bytes_read=0, stripes_pruned=31, stripes_read=286, stripes_total=317, time_us_bytes_read=7.35 M]
```

### single JQ6

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=750ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=42ns, expr_1_eval_time=167ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=1.21ms, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=9.67µs, agg_expr_0_evaluate_time=83ns, agg_expr_0_update_time=2.41µs, agg_expr_1_arguments_time=1.17ms, agg_expr_1_evaluate_time=83ns, agg_expr_1_update_time=5.35µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyColumnarScanExec: time_us=Some(TimeBounds { min: Some(1732207132789926), max: None }), equality=[(2, "app.bsky.feed.post")], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=2.49 K, collection_bytes_read=438.7 K, column_bytes_read=50.98 M, components_pruned=47, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=394, primary_key_bytes_read=0, raw_json_bytes_read=47.10 M, sequence_bytes_read=0, stripes_pruned=186, stripes_read=131, stripes_total=317, time_us_bytes_read=3.44 M]
```

### single JQ6-json

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=750ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=1ns, expr_1_eval_time=125ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=2.01ms, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=3.62µs, agg_expr_0_evaluate_time=83ns, agg_expr_0_update_time=252ns, agg_expr_1_arguments_time=1.99ms, agg_expr_1_evaluate_time=41ns, agg_expr_1_update_time=5.50µs, output_rows_skew=0%]
    FilterExec: json_get_str(raw_json@0, $.commit.record.text) != , metrics=[output_rows=37.93 K, elapsed_compute=23.57ms, output_bytes=46.2 MB, output_batches=5, selectivity=99.71% (37.93 K/38.04 K)]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=Some(TimeBounds { min: Some(1732207132789926), max: None }), equality=[(2, "app.bsky.feed.post")], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=2.49 K, collection_bytes_read=438.7 K, column_bytes_read=50.98 M, components_pruned=47, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=394, primary_key_bytes_read=0, raw_json_bytes_read=47.10 M, sequence_bytes_read=0, stripes_pruned=186, stripes_read=131, stripes_total=317, time_us_bytes_read=3.44 M]
```

### microbatch JQ1

```text
ProjectionExec: expr=[collection@0 as collection, count(Int64(1))@1 as cnt], metrics=[output_rows=10, elapsed_compute=667ns, output_bytes=316.0 B, output_batches=1, expr_0_eval_time=1ns, expr_1_eval_time=1ns]
  SortExec: TopK(fetch=10), expr=[count(Int64(1))@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], filter=[count(Int64(1))@1 IS NULL OR count(Int64(1))@1 > 287 OR count(Int64(1))@1 = 287 AND collection@0 < app.bsky.graph.starterpack], metrics=[output_rows=10, elapsed_compute=22.75µs, output_bytes=316.0 B, output_batches=1, row_replacements=11]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[count(Int64(1))], metrics=[output_rows=15, elapsed_compute=5.58ms, output_bytes=8.2 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=24.04µs, agg_expr_0_evaluate_time=292ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=1.44ms, aggregate_arguments_time=40.63µs, aggregation_time=1.45ms, emitting_time=1.38µs, time_calculating_group_ids=4.02ms, output_rows_skew=0%]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=None, equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=32.73 K, collection_bytes_read=1.02 M, column_bytes_read=1.02 M, components_pruned=0, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=315, primary_key_bytes_read=0, raw_json_bytes_read=0, sequence_bytes_read=0, stripes_pruned=0, stripes_read=315, stripes_total=315, time_us_bytes_read=0]
```

### microbatch JQ2

```text
SortExec: TopK(fetch=10), expr=[cnt@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], filter=[cnt@1 IS NULL OR cnt@1 > 223 OR cnt@1 = 223 AND collection@0 < app.bsky.feed.threadgate], metrics=[output_rows=10, elapsed_compute=23.04µs, output_bytes=413.0 B, output_batches=1, row_replacements=11]
  ProjectionExec: expr=[collection@0 as collection, CASE WHEN sum(alias2)@1 IS NOT NULL THEN sum(alias2)@1 ELSE 0 END as cnt, count(alias1)@2 as users], metrics=[output_rows=13, elapsed_compute=3.42µs, output_bytes=8.4 KB, output_batches=1, expr_0_eval_time=42ns, expr_1_eval_time=2.54µs, expr_2_eval_time=1ns]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[sum(alias2), count(alias1)], metrics=[output_rows=13, elapsed_compute=1.59ms, output_bytes=8.4 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=1.42µs, agg_expr_0_evaluate_time=625ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=262.79µs, agg_expr_1_arguments_time=1.29µs, agg_expr_1_evaluate_time=125ns, agg_expr_1_merge_time=1ns, agg_expr_1_state_time=1ns, agg_expr_1_update_time=261.00µs, aggregate_arguments_time=5.25µs, aggregation_time=525.54µs, emitting_time=1.88µs, time_calculating_group_ids=1.04ms, output_rows_skew=0%]
      AggregateExec: mode=Single, gby=[collection@1 as collection, did@0 as alias1], aggr=[count(1) as alias2], metrics=[output_rows=248.9 K, elapsed_compute=19.20ms, output_bytes=644.0 MB, output_batches=31, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=33.63µs, agg_expr_0_evaluate_time=917ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=983.45µs, aggregate_arguments_time=52.25µs, aggregation_time=994.25µs, emitting_time=2.96µs, time_calculating_group_ids=18.07ms, output_rows_skew=0%]
        CooperativeExec, metrics=[]
          BlueskyColumnarScanExec: time_us=None, equality=[(3, "commit"), (4, "create")], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=32.73 K, collection_bytes_read=1.02 M, column_bytes_read=38.15 M, components_pruned=0, components_total=84, did_bytes_read=35.11 M, kind_bytes_read=1.01 M, operation_bytes_read=1.01 M, primary_block_reads=1.24 K, primary_key_bytes_read=0, raw_json_bytes_read=0, sequence_bytes_read=0, stripes_pruned=2, stripes_read=313, stripes_total=315, time_us_bytes_read=0]
```

### microbatch JQ3

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json)), min(bluesky.time_us)@2 as min(bluesky.time_us), max(bluesky.time_us)@3 as max(bluesky.time_us)], metrics=[output_rows=1, elapsed_compute=334ns, output_bytes=32.0 B, output_batches=1, expr_0_eval_time=1ns, expr_1_eval_time=42ns, expr_2_eval_time=1ns, expr_3_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json)), min(bluesky.time_us), max(bluesky.time_us)], metrics=[output_rows=1, elapsed_compute=5.54µs, output_bytes=32.0 B, output_batches=1, agg_expr_0_arguments_time=375ns, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=125ns, agg_expr_1_arguments_time=2.83µs, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=83ns, agg_expr_2_arguments_time=42ns, agg_expr_2_evaluate_time=41ns, agg_expr_2_update_time=292ns, agg_expr_3_arguments_time=41ns, agg_expr_3_evaluate_time=1ns, agg_expr_3_update_time=167ns, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskySecondaryIndexExec: time_us=None, equality=[], did_spans=1, batched=true, stateful=true, index_only=false, metrics=[bitmap_entries_skipped=0, collection_bytes_read=0, column_bytes_read=3.93 M, components_pruned=0, components_total=0, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=9, primary_key_bytes_read=856.9 K, raw_json_bytes_read=3.87 M, sequence_bytes_read=65.54 K, stripes_pruned=0, stripes_read=0, stripes_total=0, time_us_bytes_read=65.54 K]
```

### microbatch JQ4

```text
AggregateExec: mode=Single, gby=[], aggr=[count(bluesky.pk)], metrics=[output_rows=1, elapsed_compute=375ns, output_bytes=8.0 B, output_batches=1, agg_expr_0_arguments_time=1ns, agg_expr_0_evaluate_time=41ns, agg_expr_0_update_time=1ns, output_rows_skew=0%]
  CooperativeExec, metrics=[]
    BlueskySecondaryIndexExec: time_us=None, equality=[], did_spans=1, batched=true, stateful=true, index_only=true, metrics=[bitmap_entries_skipped=0, collection_bytes_read=0, column_bytes_read=0, components_pruned=0, components_total=0, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=0, primary_key_bytes_read=0, raw_json_bytes_read=0, sequence_bytes_read=0, stripes_pruned=0, stripes_read=0, stripes_total=0, time_us_bytes_read=0]
```

### microbatch JQ5

```text
ProjectionExec: expr=[collection@0 as collection, count(Int64(1))@1 as cnt, avg(length(bluesky.raw_json))@2 as avg_len], metrics=[output_rows=13, elapsed_compute=708ns, output_bytes=521.0 B, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=1ns, expr_2_eval_time=42ns]
  SortExec: expr=[count(Int64(1))@1 DESC, collection@0 ASC NULLS LAST], preserve_partitioning=[false], metrics=[output_rows=13, elapsed_compute=10.58µs, output_bytes=521.0 B, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0]
    AggregateExec: mode=Single, gby=[collection@0 as collection], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=13, elapsed_compute=820.08µs, output_bytes=8.4 KB, output_batches=1, spill_count=0, spilled_bytes=0.0 B, spilled_rows=0, agg_expr_0_arguments_time=18.20µs, agg_expr_0_evaluate_time=250ns, agg_expr_0_merge_time=1ns, agg_expr_0_state_time=1ns, agg_expr_0_update_time=44.74µs, agg_expr_1_arguments_time=366.04µs, agg_expr_1_evaluate_time=958ns, agg_expr_1_merge_time=1ns, agg_expr_1_state_time=1ns, agg_expr_1_update_time=77.68µs, aggregate_arguments_time=409.38µs, aggregation_time=140.26µs, emitting_time=2.04µs, time_calculating_group_ids=207.17µs, output_rows_skew=0%]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=Some(TimeBounds { min: None, max: Some(1732206379000166) }), equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=32.73 K, collection_bytes_read=917.6 K, column_bytes_read=30.62 M, components_pruned=10, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=858, primary_key_bytes_read=0, raw_json_bytes_read=22.37 M, sequence_bytes_read=0, stripes_pruned=29, stripes_read=286, stripes_total=315, time_us_bytes_read=7.33 M]
```

### microbatch JQ6

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=792ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=250ns, expr_1_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=1.22ms, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=8.25µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=2.16µs, agg_expr_1_arguments_time=1.19ms, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=5.55µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyColumnarScanExec: time_us=Some(TimeBounds { min: Some(1732207132789926), max: None }), equality=[(2, "app.bsky.feed.post")], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=0, collection_bytes_read=430.5 K, column_bytes_read=51.12 M, components_pruned=47, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=384, primary_key_bytes_read=0, raw_json_bytes_read=47.31 M, sequence_bytes_read=0, stripes_pruned=187, stripes_read=128, stripes_total=315, time_us_bytes_read=3.38 M]
```

### microbatch JQ6-json

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=625ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=1ns, expr_1_eval_time=83ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=2.10ms, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=3.29µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=501ns, agg_expr_1_arguments_time=2.09ms, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=5.83µs, output_rows_skew=0%]
    FilterExec: json_get_str(raw_json@0, $.commit.record.text) != , metrics=[output_rows=37.93 K, elapsed_compute=24.20ms, output_bytes=46.8 MB, output_batches=5, selectivity=99.71% (37.93 K/38.04 K)]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=Some(TimeBounds { min: Some(1732207132789926), max: None }), equality=[(2, "app.bsky.feed.post")], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=0, collection_bytes_read=430.5 K, column_bytes_read=51.12 M, components_pruned=47, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=384, primary_key_bytes_read=0, raw_json_bytes_read=47.31 M, sequence_bytes_read=0, stripes_pruned=187, stripes_read=128, stripes_total=315, time_us_bytes_read=3.38 M]
```

## Commands

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-jsonbench
target/release/lsm-jsonbench run-htap bench-data/jsonbench-run
python3 -B scripts/report_jsonbench_htap.py bench-data/jsonbench-run
```
