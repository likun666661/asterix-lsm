# Stage 6.16 merge-on-write live HTAP

Apple M5 (Mac17,2), 4 performance cores, 6 efficiency cores, and 32 GB of memory. The host ran macOS 26.5.1 (Darwin 25.5.0, aarch64). Built in release mode with rustc 1.100.1 (20ddd0171 2026-11-25). Storage uses ASTRSC05 with up to 15,000 rows per leaf and a 256 MiB decoded cache. SQL uses Apache DataFusion 56.0 with one execution partition per query.

Each run starts with the same 943,687 live Bluesky documents. Four readers rotate SQ1, SQ3, SQ6, and SQ7 while one writer durably commits 1,000 mutations per batch. The flush threshold is 8,000 mutations and the background compaction trigger is four L0 runs. SQL readers plan every request or reuse a physical plan per query and reader with execution state reset. Throughput counts completions inside the window. Every completed response, including those that crossed the deadline, was checked against the independent replay ledger at its pinned generation.

## 10-second showdown

Each commit contains 500 updates, 375 inserts, and 125 deletes. Latency percentiles are in milliseconds. The Tantivy reference is historical.

| Engine | Reads | QPS | Read p50 / p95 / p99 | Commits in window / total | Mutations/s | Commit p50 / p95 / p99 |
|---|---:|---:|---:|---:|---:|---:|
| ASTRSC05-15K-BgCompact-MOR | 474 | 47.4 | 87.29 / 115.48 / 145.51 | 462 / 462 | 46200 | 11.04 / 57.89 / 67.25 |
| ASTRSC05-15K-BgCompact-MOR-DataFusionSQL | 356 | 35.6 | 110.05 / 156.97 / 173.98 | 463 / 464 | 46300 | 10.71 / 59.14 / 66.26 |
| ASTRSC05-15K-BgCompact-MOW | 19423 | 1942.3 | 2.15 / 3.90 / 5.28 | 447 / 448 | 44700 | 10.72 / 63.65 / 70.54 |
| ASTRSC05-15K-BgCompact-MOW-DataFusionSQL | 2445 | 244.5 | 15.95 / 27.72 / 40.47 | 432 / 433 | 43200 | 10.55 / 63.05 / 82.72 |
| ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared | 2672 | 267.2 | 15.09 / 23.09 / 33.98 | 463 / 464 | 46300 | 9.98 / 57.73 / 70.36 |
| Tantivy-0.27.0-JSON-MultiSeg (historical) | — | 703.4 | — | — | 2,700 | — |

| Engine | Flushes | Compactions | Disk runs peak / final | Confiscated bytes peak / final | Final documents | Checked documents | Verified reads |
|---|---:|---:|---:|---:|---:|---:|---:|
| ASTRSC05-15K-BgCompact-MOR | 57 | 14 | 10 / 3 | 6504448 / 0 | 1059187 | 192 | 478 |
| ASTRSC05-15K-BgCompact-MOR-DataFusionSQL | 58 | 14 | 10 / 4 | 6504448 / 0 | 1059687 | 192 | 360 |
| ASTRSC05-15K-BgCompact-MOW | 56 | 14 | 10 / 2 | 6619136 / 0 | 1055687 | 192 | 19427 |
| ASTRSC05-15K-BgCompact-MOW-DataFusionSQL | 54 | 13 | 10 / 4 | 6471680 / 0 | 1051937 | 192 | 2449 |
| ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared | 58 | 14 | 10 / 4 | 6111232 / 0 | 1059687 | 192 | 2676 |

All final document counts and four SQL answers matched after reopening. The MOW runs also passed the same checks after checkpoint removal and rebuild. The showdown sampled 192 changed primary keys per engine.

| Engine | SQ1 QPS | SQ3 QPS | SQ6 QPS | SQ7 QPS |
|---|---:|---:|---:|---:|
| ASTRSC05-15K-BgCompact-MOR | 11.9 | 12.0 | 11.7 | 11.8 |
| ASTRSC05-15K-BgCompact-MOR-DataFusionSQL | 8.8 | 8.9 | 9.0 | 8.9 |
| ASTRSC05-15K-BgCompact-MOW | 485.6 | 485.6 | 485.5 | 485.6 |
| ASTRSC05-15K-BgCompact-MOW-DataFusionSQL | 61.2 | 61.2 | 61.0 | 61.1 |
| ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared | 66.8 | 66.9 | 66.7 | 66.8 |

## Five-second update-ratio sweep

| Update ratio | Updates / inserts / deletes | Reader | QPS | SQ1 / SQ3 / SQ6 / SQ7 QPS | Mutations/s | Verified reads |
|---:|---:|---|---:|---:|---:|---:|
| 0% | 0 / 1000 / 0 | Native MOW | 2393.0 | 598.4 / 598.4 / 598.0 / 598.2 | 61400 | 11969 |
| 0% | 0 / 1000 / 0 | DataFusion Prepared | 259.4 | 64.8 / 64.8 / 65.0 / 64.8 | 64600 | 1301 |
| 20% | 200 / 750 / 50 | Native MOW | 1655.0 | 413.6 / 413.6 / 413.8 / 414.0 | 48000 | 8279 |
| 20% | 200 / 750 / 50 | DataFusion Prepared | 272.2 | 68.0 / 68.2 / 68.2 / 67.8 | 55800 | 1365 |
| 50% | 500 / 375 / 125 | Native MOW | 1937.2 | 484.4 / 484.6 / 484.0 / 484.2 | 44600 | 9690 |
| 50% | 500 / 375 / 125 | DataFusion Prepared | 296.2 | 74.0 / 74.0 / 74.2 / 74.0 | 48200 | 1485 |
| 100% | 800 / 0 / 200 | Native MOW | 2131.6 | 533.2 / 532.6 / 532.8 / 533.0 | 39800 | 10662 |
| 100% | 800 / 0 / 200 | DataFusion Prepared | 330.2 | 82.4 / 82.6 / 82.6 / 82.6 | 45400 | 1655 |

## Live MOW EXPLAIN

### SQ1

```text
logical_plan
Sort: json_get_str(events._doc,Utf8("$.commit.collection")) ASC NULLS FIRST
  Projection: CAST(events.__lsm_json_path_1 AS Utf8) AS json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[events.__lsm_json_path_1]], aggr=[[count(Int64(1))]]
      TableScan: events projection=[__lsm_json_path_1]

physical_plan
SortExec: expr=[json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC], preserve_partitioning=[false]
  ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1))@1 as count(*)]
    AggregateExec: mode=Single, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
      CooperativeExec
        SchemalessScanExec: leaves=live (MOW), partitions=1, projected_paths=[("json_get_str", [Field("commit"), Field("collection")])], pushed_filters=[], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[([Field("commit"), Field("collection")], Dictionary(UInt32, Utf8))]
```

### SQ7

```text
logical_plan
Sort: tag ASC NULLS LAST
  Projection: CAST(events.__lsm_json_path_1 AS Utf8) AS tag, count(Int64(1)) AS n
    Aggregate: groupBy=[[events.__lsm_json_path_1]], aggr=[[count(Int64(1))]]
      Projection: events.__lsm_json_path_1
        Filter: __common_expr_3 = Utf8("object") OR __common_expr_3 = Utf8("str")
          Projection: CAST(events.__lsm_json_path_1 AS Utf8) AS __common_expr_3, events.__lsm_json_path_1
            TableScan: events projection=[__lsm_json_path_1]

physical_plan
SortExec: expr=[tag@0 ASC NULLS LAST], preserve_partitioning=[false]
  ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as tag, count(Int64(1))@1 as n]
    AggregateExec: mode=Single, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
      FilterExec: __common_expr_3@0 = object OR __common_expr_3@0 = str, projection=[__lsm_json_path_1@1]
        ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as __common_expr_3, __lsm_json_path_1@0 as __lsm_json_path_1]
          CooperativeExec
            SchemalessScanExec: leaves=live (MOW), partitions=1, projected_paths=[("json_type", [Field("commit"), Field("record"), Field("subject")])], pushed_filters=[], materialize_doc=false, page_zero_type_summary=true, dictionary_paths=[([Field("commit"), Field("record"), Field("subject")], Dictionary(UInt32, Utf8))]
```

## Reproduction

```sh
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage616 bench-data/jsonbench-run bench-data/stage6-work
cp bench-data/stage6-work/stage6.16-mow-live-htap.csv docs/
cp bench-data/stage6-work/stage6.16-mow-update-sweep.csv docs/
cp bench-data/stage6-work/stage6.16-mow-htap-raw-report.md docs/
```
