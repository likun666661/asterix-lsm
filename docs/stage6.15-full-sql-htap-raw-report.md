# Stage 6.15 full SQL and live HTAP

Measured on Darwin 25.5.0 (arm64, 10 logical CPUs), with Apache DataFusion 56.0 and DuckDB 2.0.1. The settled corpus contains 8,400,396 live documents.

## Concurrent SQL serving

Each cell reports QPS over a five-second warm window with one query thread per client. DataFusion SQL plans every request. Each prepared client reuses one physical plan and resets execution state. DuckDB SQ8 was measured in this stage. The DuckDB rows for the other workloads come from the verified Stage 6.12 and 6.13 files. Warmups and responses that crossed the deadline also underwent parity checks. The QPS CSV records the measurement stage and nearest-rank latency percentiles.

| Corpus | Query | Engine | 1 client | 4 clients | 8 clients |
|---|---|---|---:|---:|---:|
| bluesky | SQ1 | DataFusion-56-SQL | 77.0 | 263.2 | 438.0 |
| bluesky | SQ1 | DataFusion-56-Prepared | 77.2 | 271.2 | 445.6 |
| bluesky | SQ1 | DuckDB-2.0.1-Struct | 415.4 | 1,620.8 | 2,432.8 |
| bluesky | SQ1 | DuckDB-2.0.1-JSON | 4.2 | 13.2 | 17.6 |
| bluesky | SQ3 | DataFusion-56-SQL | 298.0 | 1,043.2 | 1,553.2 |
| bluesky | SQ3 | DataFusion-56-Prepared | 311.2 | 1,130.4 | 1,647.6 |
| bluesky | SQ3 | DuckDB-2.0.1-Struct | 172.0 | 571.8 | 838.6 |
| bluesky | SQ3 | DuckDB-2.0.1-JSON | 3.8 | 11.2 | 14.4 |
| bluesky | SQ6 | DataFusion-56-SQL | 96.8 | 317.6 | 479.2 |
| bluesky | SQ6 | DataFusion-56-Prepared | 100.6 | 357.4 | 533.2 |
| bluesky | SQ6 | DuckDB-2.0.1-Struct | 77.4 | 245.6 | 360.2 |
| bluesky | SQ6 | DuckDB-2.0.1-JSON | 3.8 | 12.0 | 16.0 |
| bluesky | SQ7 | DataFusion-56-SQL | 94.4 | 345.6 | 494.6 |
| bluesky | SQ7 | DataFusion-56-Prepared | 96.2 | 356.0 | 502.2 |
| bluesky | SQ7 | DuckDB-2.0.1-Struct | 9.6 | 32.0 | 36.4 |
| bluesky | SQ7 | DuckDB-2.0.1-JSON | 2.2 | 6.4 | 9.6 |
| bluesky | SQ8 | DataFusion-56-SQL | 303.0 | 890.0 | 1,276.0 |
| bluesky | SQ8 | DataFusion-56-Prepared | 320.8 | 958.4 | 1,259.4 |
| bluesky | SQ8 | DuckDB-2.0.1-Struct | 178.0 | 582.2 | 813.4 |
| bluesky | SQ8 | DuckDB-2.0.1-JSON | 3.4 | 12.8 | 16.0 |
| http_logs | HQ1 | DataFusion-56-SQL | 41.6 | 162.4 | 250.2 |
| http_logs | HQ1 | DataFusion-56-Prepared | 44.6 | 164.0 | 262.4 |
| http_logs | HQ1 | DuckDB-2.0.1-Struct | 139.8 | 507.6 | 738.2 |
| http_logs | HQ1 | DuckDB-2.0.1-JSON | 2.0 | 7.2 | 10.4 |
| http_logs | HQ3 | DataFusion-56-SQL | 3,399.8 | 11,252.6 | 13,933.8 |
| http_logs | HQ3 | DataFusion-56-Prepared | 6,545.4 | 20,014.0 | 27,986.0 |
| http_logs | HQ3 | DuckDB-2.0.1-Struct | 6,969.0 | 19,844.2 | 17,036.6 |
| http_logs | HQ3 | DuckDB-2.0.1-JSON | 3.8 | 12.8 | 19.2 |
| http_logs | HQ4 | DataFusion-56-SQL | 580.4 | 857.6 | 1,078.4 |
| http_logs | HQ4 | DataFusion-56-Prepared | 520.6 | 309.0 | 585.6 |
| http_logs | HQ4 | DuckDB-2.0.1-Struct | 417.2 | 1,329.0 | 1,882.6 |
| http_logs | HQ4 | DuckDB-2.0.1-JSON | 3.8 | 12.8 | 17.6 |
| bgl | BQ1 | DataFusion-56-SQL | 13.8 | 33.4 | 74.2 |
| bgl | BQ1 | DataFusion-56-Prepared | 11.6 | 50.2 | 99.6 |
| bgl | BQ1 | DuckDB-2.0.1-Struct | 77.4 | 265.4 | 411.0 |
| bgl | BQ1 | DuckDB-2.0.1-JSON | 2.2 | 8.0 | 9.6 |
| bgl | BQ3 | DataFusion-56-SQL | 1,706.2 | 12,095.0 | 18,544.8 |
| bgl | BQ3 | DataFusion-56-Prepared | 11,357.6 | 38,389.8 | 46,831.2 |
| bgl | BQ3 | DuckDB-2.0.1-Struct | 6,137.0 | 17,637.6 | 10,867.2 |
| bgl | BQ3 | DuckDB-2.0.1-JSON | 2.2 | 7.2 | 8.2 |
| bgl | BQ4 | DataFusion-56-SQL | 60.4 | 219.4 | 311.8 |
| bgl | BQ4 | DataFusion-56-Prepared | 64.6 | 227.2 | 317.6 |
| bgl | BQ4 | DuckDB-2.0.1-Struct | 152.0 | 461.4 | 684.4 |
| bgl | BQ4 | DuckDB-2.0.1-JSON | 2.0 | 7.2 | 9.6 |

## Dictionary-direct GROUP BY

The before and after measurements use the same corpus, warmed decoded cache, eight execution threads, and 12 alternating pairs of prepared-plan executions. The Stage 6.14 column is historical context and includes SQL planning. Both Stage 6.15 modes exactly matched the independent corpus answers. EXPLAIN showed a dictionary scan feeding the aggregate and a cast to Utf8 in the output projection.

| Query | Stage 6.14 warm ms | Stage 6.15 Utf8 ms | Stage 6.15 dictionary ms | Same-run speedup |
|---|---:|---:|---:|---:|
| SQ1 | 4.946 | 4.391 | 2.313 | 1.90× |
| BQ1 | 15.544 | 14.458 | 6.675 | 2.17× |

| Query | Pair | Utf8 ms | Dictionary ms |
|---|---:|---:|---:|
| SQ1 | 1 | 4.413 | 2.519 |
| SQ1 | 2 | 4.333 | 2.383 |
| SQ1 | 3 | 4.369 | 2.302 |
| SQ1 | 4 | 4.418 | 2.302 |
| SQ1 | 5 | 4.345 | 2.325 |
| SQ1 | 6 | 4.380 | 2.304 |
| SQ1 | 7 | 4.383 | 2.304 |
| SQ1 | 8 | 4.295 | 2.312 |
| SQ1 | 9 | 4.399 | 2.289 |
| SQ1 | 10 | 4.408 | 2.318 |
| SQ1 | 11 | 4.411 | 2.314 |
| SQ1 | 12 | 4.412 | 2.392 |
| BQ1 | 1 | 14.069 | 6.521 |
| BQ1 | 2 | 15.447 | 6.731 |
| BQ1 | 3 | 14.472 | 6.680 |
| BQ1 | 4 | 14.510 | 6.541 |
| BQ1 | 5 | 14.562 | 6.582 |
| BQ1 | 6 | 14.389 | 6.551 |
| BQ1 | 7 | 14.521 | 6.757 |
| BQ1 | 8 | 14.385 | 6.651 |
| BQ1 | 9 | 14.444 | 6.721 |
| BQ1 | 10 | 14.419 | 6.740 |
| BQ1 | 11 | 14.412 | 6.670 |
| BQ1 | 12 | 14.558 | 6.798 |

<details><summary>SQ1 EXPLAIN</summary>

```text
logical_plan
Sort: json_get_str(events._doc,Utf8("$.commit.collection")) ASC NULLS FIRST
  Projection: CAST(events.__lsm_json_path_1 AS Utf8) AS json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[events.__lsm_json_path_1]], aggr=[[count(Int64(1))]]
      TableScan: events projection=[__lsm_json_path_1]

physical_plan
SortPreservingMergeExec: [json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC]
  SortExec: expr=[json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC], preserve_partitioning=[true]
    ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1))@1 as count(*)]
      AggregateExec: mode=FinalPartitioned, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([__lsm_json_path_1@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
            SchemalessScanExec: leaves=63, partitions=8, projected_paths=[("json_get_str", [Field("commit"), Field("collection")])], pushed_filters=[], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[([Field("commit"), Field("collection")], Dictionary(UInt32, Utf8))]
```

</details>

<details><summary>BQ1 EXPLAIN</summary>

```text
logical_plan
Sort: json_get_str(events._doc,Utf8("$.level")) ASC NULLS LAST
  Projection: CAST(events.__lsm_json_path_1 AS Utf8) AS json_get_str(events._doc,Utf8("$.level")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[events.__lsm_json_path_1]], aggr=[[count(Int64(1))]]
      TableScan: events projection=[__lsm_json_path_1]

physical_plan
SortPreservingMergeExec: [json_get_str(events._doc,Utf8("$.level"))@0 ASC NULLS LAST]
  SortExec: expr=[json_get_str(events._doc,Utf8("$.level"))@0 ASC NULLS LAST], preserve_partitioning=[true]
    ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as json_get_str(events._doc,Utf8("$.level")), count(Int64(1))@1 as count(*)]
      AggregateExec: mode=FinalPartitioned, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([__lsm_json_path_1@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
            SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("level")])], pushed_filters=[], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[([Field("level")], Dictionary(UInt32, Utf8))]
```

</details>

## Relational SQL

All 216 samples matched the exact ordered results across all three engines. Each cell gives median cold / warm milliseconds over three pairs. A cold sample starts with a cleared AMAX decoded cache or a fresh DuckDB connection. The OS page cache remains available.

- RQ1 joins Bluesky events to 15 collection rows, filters on recent time, and sums integer weights by category.
- RQ2 ranks Bluesky events by descending timestamp and ascending primary key and keeps three per collection.
- RQ3 aggregates HTTP response bytes by client IP, filters by the byte threshold, and returns the top 20.
- RQ4 joins BGL events to the severity dimension and counts distinct nodes by alert tier and component.

| Corpus | Query | Engine | 1 thread | 4 threads | 8 threads | Result rows |
|---|---|---|---:|---:|---:|---:|
| bluesky | RQ1 | ASTRSC05-15K + DataFusion 56.0 | 15.198 / 4.607 | 4.771 / 1.982 | 3.548 / 1.734 | 4 |
| bluesky | RQ1 | DuckDB-2.0.1-Struct | 5.874 / 2.712 | 3.045 / 1.500 | 3.251 / 1.533 | 4 |
| bluesky | RQ1 | DuckDB-2.0.1-JSON | 288.318 / 267.113 | 93.309 / 88.877 | 73.601 / 64.888 | 4 |
| bluesky | RQ2 | ASTRSC05-15K + DataFusion 56.0 | 255.133 / 226.118 | 97.582 / 87.936 | 83.094 / 77.492 | 43 |
| bluesky | RQ2 | DuckDB-2.0.1-Struct | 293.685 / 280.936 | 100.271 / 89.993 | 76.243 / 77.472 | 43 |
| bluesky | RQ2 | DuckDB-2.0.1-JSON | 806.838 / 852.909 | 349.081 / 380.530 | 332.948 / 248.720 | 43 |
| http_logs | RQ3 | ASTRSC05-15K + DataFusion 56.0 | 82.840 / 37.641 | 22.459 / 11.073 | 14.941 / 7.833 | 20 |
| http_logs | RQ3 | DuckDB-2.0.1-Struct | 11.022 / 9.556 | 3.925 / 3.722 | 3.483 / 3.086 | 20 |
| http_logs | RQ3 | DuckDB-2.0.1-JSON | 557.517 / 512.726 | 187.434 / 190.650 | 122.659 / 112.924 | 20 |
| bgl | RQ4 | ASTRSC05-15K + DataFusion 56.0 | 227.147 / 159.064 | 63.296 / 45.180 | 42.991 / 31.777 | 7 |
| bgl | RQ4 | DuckDB-2.0.1-Struct | 38.568 / 36.802 | 13.444 / 12.854 | 10.959 / 10.059 | 7 |
| bgl | RQ4 | DuckDB-2.0.1-JSON | 1,175.388 / 1,090.140 | 359.892 / 335.343 | 279.905 / 277.290 | 7 |

## Live HTAP

Four readers rotated SQ1, SQ3, SQ6, and SQ7 while one writer committed 1,000 operations per WAL fsync for ten seconds. Each commit contained 500 updates, 375 inserts, and 125 deletes. The flush threshold was 8,000 operations. The compactor merged four older L0 runs, plus the previous L1 when present, while the settled base remained pinned. Disk-run counts include the base.

| Engine | Read QPS | Write ops/s | Flushes | Compactions | Peak / final runs | Peak / remaining confiscated B | Reopened docs |
|---|---:|---:|---:|---:|---:|---:|---:|
| ASTRSC05-15K-NoCompact | 32.6 | 47,300 | 59 | 0 | 60 / 60 | 2,605,056 / 0 | 1,062,187 |
| ASTRSC05-15K-BgCompact | 38.6 | 43,100 | 54 | 13 | 9 / 4 | 6,471,680 / 0 | 1,051,687 |
| ASTRSC05-15K-BgCompact-DataFusionSQL | 33.2 | 46,200 | 57 | 14 | 9 / 3 | 6,537,216 / 0 | 1,059,437 |

Every live reader response matched the independent ledger at the pinned generation. Each reopened store matched the final document count and all four SQL answers. The benchmark checked 64 updated, 64 inserted, and 64 deleted keys per store.

| Historical Stage 6.12 engine | Read QPS | Write ops/s |
|---|---:|---:|
| ASTRSC05-15K | 36.1 | 44,900 |
| Tantivy-0.27.0-JSON-MultiSeg | 703.4 | 2,700 |

## Reproduction

Use the settled Stage 6.12 and 6.13 DuckDB databases under the benchmark work directory. The runner opens them read-only, verifies corpus sizes, and compares every new DuckDB result with the Rust answers before exporting.

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage615 bench-data/jsonbench-run bench-data/stage6-work
uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_15_sql.py
```

[Concurrent serving](stage6.15-sql-concurrent-qps.csv) · [Relational results](stage6.15-relational-sql.csv) · [Live HTAP](stage6.15-live-htap-sql.csv)
