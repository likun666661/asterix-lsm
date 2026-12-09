# Stage 6.14 DataFusion schemaless SQL

DataFusion 56.0.0 ran all 16 SQL queries over 8,400,396 live documents. Every measured result matched the independent corpus oracle exactly. The raw-document fallback also matched each oracle at 8 threads. SQ8 was checked against an independent tally of the settled Bluesky live model.

- **bluesky** · 943687 live documents · reused the settled ASTRSC05-15K table
- **http_logs** · 2708746 live documents · reused the settled ASTRSC05-15K table
- **bgl** · 4747963 live documents · reused the settled ASTRSC05-15K table

## Pushdown ablation

8 threads. Each value is the median of three warm executions. Timings cover SQL planning, collection, and conversion of the result for comparison.

| Query | Fallback ms | Pushdown ms | Speedup |
| --- | ---: | ---: | ---: |
| SQ1 | 698.175 | 6.587 | 106.0× |
| SQ3 | 686.186 | 1.731 | 396.4× |
| SQ6 | 626.968 | 3.075 | 203.9× |
| SQ7 | 807.077 | 3.587 | 225.0× |

## Multi-core SQL showdown

Each cell shows median cold / warm milliseconds from three pairs. DataFusion cold clears the decoded BlockCache before a pair. Warm repeats the query immediately. The operating-system file cache is shared across runs. Thread counts set DataFusion target partitions, Tokio workers, and the maximum concurrent blocking scan workers. Table opens and independent oracle verification are outside the timed region. The CSV includes exact results, positioned-read bytes, and key-block reads. Historical numbers use each stage's recorded cache protocol and query boundary. SQ8 has no historical baseline.

### bluesky

| Query | Threads | DataFusion 56 | Native ASTRSC05-15K | DuckDB Struct | DuckDB JSON |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQ1 | 1 | 32.898 / 24.903 | 8.059 / 1.523 | 5.636 / 2.703 | 250.091 / 229.672 |
| SQ1 | 2 | 16.675 / 12.849 | 4.558 / 0.820 | 3.346 / 1.521 | 133.620 / 123.119 |
| SQ1 | 4 | 10.104 / 7.930 | 2.220 / 0.459 | 2.539 / 1.001 | 75.823 / 67.801 |
| SQ1 | 8 | 6.366 / 4.946 | 1.664 / 0.372 | 3.270 / 1.101 | 68.741 / 55.403 |
| SQ2 | 1 | 28.551 / 14.592 | 32.383 / 17.928 | 8.767 / 8.064 | 254.028 / 227.176 |
| SQ2 | 2 | 18.043 / 10.828 | 23.841 / 16.473 | 5.747 / 5.489 | 134.706 / 119.691 |
| SQ2 | 4 | 12.370 / 8.642 | 16.233 / 12.462 | 3.223 / 2.958 | 78.518 / 68.665 |
| SQ2 | 8 | 9.537 / 7.212 | 13.941 / 11.335 | 3.093 / 2.567 | 70.369 / 60.924 |
| SQ3 | 1 | 19.130 / 3.877 | 15.840 / 0.927 | 9.706 / 6.119 | 275.943 / 251.871 |
| SQ3 | 2 | 9.753 / 2.296 | 8.193 / 0.526 | 6.208 / 3.635 | 144.717 / 132.066 |
| SQ3 | 4 | 5.721 / 1.604 | 4.093 / 0.302 | 4.820 / 2.428 | 87.512 / 76.144 |
| SQ3 | 8 | 3.556 / 1.053 | 2.806 / 0.262 | 4.473 / 1.953 | 75.728 / 68.384 |
| SQ4 | 1 | 5.143 / 3.645 | 3.467 / 1.843 | 7.182 / 4.661 | 273.826 / 251.834 |
| SQ4 | 2 | 2.923 / 2.091 | 1.756 / 0.962 | 5.097 / 2.787 | 145.267 / 132.106 |
| SQ4 | 4 | 1.773 / 1.261 | 0.956 / 0.510 | 4.645 / 2.122 | 80.818 / 73.596 |
| SQ4 | 8 | 1.269 / 0.956 | 0.735 / 0.415 | 4.077 / 1.816 | 67.624 / 55.527 |
| SQ5 | 1 | 10.957 / 7.805 | 4.167 / 1.097 | 3.711 / 1.185 | 260.479 / 240.494 |
| SQ5 | 2 | 5.934 / 4.288 | 2.184 / 0.590 | 2.978 / 0.982 | 138.139 / 124.399 |
| SQ5 | 4 | 3.445 / 2.619 | 1.133 / 0.366 | 2.511 / 1.149 | 92.574 / 89.322 |
| SQ5 | 8 | 2.517 / 1.934 | 0.868 / 0.286 | 2.728 / 1.106 | 62.834 / 56.796 |
| SQ6 | 1 | 11.046 / 10.398 | 1.854 / 1.077 | 16.147 / 12.997 | 275.013 / 252.658 |
| SQ6 | 2 | 6.453 / 5.903 | 0.970 / 0.580 | 9.330 / 7.713 | 143.096 / 131.332 |
| SQ6 | 4 | 3.579 / 3.303 | 0.564 / 0.324 | 7.328 / 5.967 | 87.732 / 77.831 |
| SQ6 | 8 | 2.524 / 2.397 | 0.425 / 0.265 | 7.489 / 5.203 | 66.352 / 58.310 |
| SQ7 | 1 | 11.807 / 11.831 | 0.012 / 0.007 | 111.375 / 100.575 | 456.215 / 430.233 |
| SQ7 | 2 | 6.837 / 6.704 | 0.047 / 0.039 | 58.630 / 54.691 | 239.251 / 222.983 |
| SQ7 | 4 | 3.675 / 3.771 | 0.051 / 0.048 | 35.549 / 32.719 | 143.222 / 130.197 |
| SQ7 | 8 | 2.819 / 2.706 | 0.100 / 0.097 | 28.847 / 27.114 | 110.060 / 101.945 |
| SQ8 | 1 | 29.169 / 4.613 | — | — | — |
| SQ8 | 2 | 16.001 / 3.291 | — | — | — |
| SQ8 | 4 | 9.044 / 2.167 | — | — | — |
| SQ8 | 8 | 6.026 / 1.740 | — | — | — |

### http_logs

| Query | Threads | DataFusion 56 | Native ASTRSC05-15K | DuckDB Struct | DuckDB JSON |
| --- | ---: | ---: | ---: | ---: | ---: |
| HQ1 | 1 | 40.319 / 22.041 | 59.526 / 41.782 | 8.268 / 7.492 | 466.839 / 458.102 |
| HQ1 | 2 | 21.080 / 11.563 | 30.499 / 21.552 | 5.068 / 4.224 | 233.786 / 228.663 |
| HQ1 | 4 | 11.690 / 6.356 | 15.884 / 11.413 | 3.243 / 2.393 | 133.943 / 132.743 |
| HQ1 | 8 | 7.370 / 4.368 | 10.619 / 7.450 | 2.221 / 1.884 | 95.200 / 96.026 |
| HQ2 | 1 | 67.958 / 32.060 | 86.545 / 51.483 | 5.009 / 4.455 | 248.535 / 240.048 |
| HQ2 | 2 | 36.836 / 18.708 | 46.074 / 28.408 | 3.523 / 3.244 | 126.184 / 121.793 |
| HQ2 | 4 | 20.873 / 11.633 | 26.111 / 16.840 | 2.715 / 2.077 | 74.475 / 72.309 |
| HQ2 | 8 | 13.569 / 7.587 | 20.033 / 12.503 | 1.841 / 1.817 | 52.003 / 49.504 |
| HQ3 | 1 | 0.579 / 0.385 | 0.308 / 0.076 | 0.442 / 0.195 | 264.225 / 256.333 |
| HQ3 | 2 | 0.459 / 0.284 | 0.204 / 0.058 | 0.514 / 0.279 | 135.375 / 130.676 |
| HQ3 | 4 | 0.434 / 0.324 | 0.177 / 0.070 | 0.456 / 0.219 | 80.042 / 77.597 |
| HQ3 | 8 | 0.433 / 0.330 | 0.192 / 0.124 | 0.446 / 0.311 | 57.902 / 53.904 |
| HQ4 | 1 | 21.079 / 2.205 | 18.933 / 0.907 | 4.143 / 2.895 | 256.040 / 247.440 |
| HQ4 | 2 | 11.100 / 1.723 | 9.824 / 0.549 | 2.501 / 1.569 | 132.460 / 126.406 |
| HQ4 | 4 | 6.352 / 1.366 | 5.164 / 0.365 | 1.821 / 1.453 | 77.644 / 76.338 |
| HQ4 | 8 | 4.005 / 1.246 | 3.288 / 0.338 | 1.379 / 0.997 | 51.383 / 50.593 |

### bgl

| Query | Threads | DataFusion 56 | Native ASTRSC05-15K | DuckDB Struct | DuckDB JSON |
| --- | ---: | ---: | ---: | ---: | ---: |
| BQ1 | 1 | 90.126 / 82.229 | 10.581 / 7.760 | 13.448 / 13.112 | 431.335 / 417.686 |
| BQ1 | 2 | 44.455 / 43.032 | 5.433 / 3.927 | 7.137 / 6.984 | 223.827 / 212.363 |
| BQ1 | 4 | 23.644 / 22.816 | 2.883 / 2.154 | 3.905 / 3.724 | 125.166 / 116.586 |
| BQ1 | 8 | 16.372 / 15.544 | 1.944 / 1.437 | 3.037 / 3.018 | 91.756 / 86.781 |
| BQ2 | 1 | 102.863 / 43.526 | 269.890 / 212.668 | 31.945 / 30.534 | 439.787 / 411.256 |
| BQ2 | 2 | 56.791 / 25.647 | 157.967 / 128.122 | 18.514 / 17.122 | 223.496 / 212.304 |
| BQ2 | 4 | 34.905 / 17.168 | 108.389 / 88.160 | 17.942 / 17.639 | 130.903 / 123.727 |
| BQ2 | 8 | 25.793 / 14.808 | 82.764 / 73.386 | 18.018 / 17.302 | 106.313 / 101.272 |
| BQ3 | 1 | 0.459 / 0.421 | 0.055 / 0.026 | 0.557 / 0.227 | 471.494 / 455.341 |
| BQ3 | 2 | 0.469 / 0.412 | 0.085 / 0.047 | 0.583 / 0.257 | 243.436 / 231.263 |
| BQ3 | 4 | 0.473 / 0.494 | 0.101 / 0.061 | 0.587 / 0.293 | 134.819 / 129.207 |
| BQ3 | 8 | 0.561 / 0.538 | 0.110 / 0.089 | 0.671 / 0.370 | 101.564 / 96.508 |
| BQ4 | 1 | 26.677 / 23.435 | 11.247 / 7.718 | 7.171 / 7.257 | 465.187 / 444.294 |
| BQ4 | 2 | 14.242 / 12.302 | 5.990 / 4.119 | 4.685 / 4.049 | 238.012 / 228.149 |
| BQ4 | 4 | 8.501 / 7.415 | 3.100 / 2.246 | 2.919 / 2.599 | 136.576 / 134.026 |
| BQ4 | 8 | 5.812 / 5.032 | 2.272 / 1.546 | 2.729 / 2.148 | 103.295 / 105.051 |

### COUNT(DISTINCT)

| Query | DataFusion 1T warm ms | DataFusion 8T warm ms | 1T / 8T | Native 8T warm ms | DuckDB Struct 8T warm ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQ2 | 14.592 | 7.212 | 2.02× | 11.335 | 2.567 |
| HQ2 | 32.060 | 7.587 | 4.23× | 12.503 | 1.817 |
| BQ2 | 43.526 | 14.808 | 2.94× | 73.386 | 17.302 |

## Arrow string representations

Each corpus supplied 240,000 projected rows to eight in-memory partitions. Each cell shows the median of three warm SQL executions in milliseconds. The first two timings operate on the native layout. The last two cast to Utf8 at the input to preserve the declared JSONPath UDF type. All layouts produced identical COUNT(DISTINCT), comparison, and GROUP BY results. Array construction is outside these timings. The scan uses Utf8 so callers see the same Arrow type in both modes. Dense flat pages share their buffers with Arrow. Dictionary-coded pages expand surviving values into Utf8.

| Corpus | Representation | Native DISTINCT | Native filter + GROUP BY | Utf8 DISTINCT | Utf8 filter + GROUP BY |
| --- | --- | ---: | ---: | ---: | ---: |
| bluesky | Utf8 | 1.089 | 6.196 | 1.114 | 6.115 |
| bluesky | Utf8View | 1.166 | 6.540 | 1.905 | 7.211 |
| bluesky | Dictionary(UInt32, Utf8) | 1.950 | 7.140 | 1.436 | 6.260 |
| http_logs | Utf8 | 1.159 | 1.562 | 0.921 | 1.516 |
| http_logs | Utf8View | 0.562 | 1.223 | 0.969 | 1.682 |
| http_logs | Dictionary(UInt32, Utf8) | 0.801 | 1.494 | 0.981 | 1.715 |
| bgl | Utf8 | 0.525 | 0.649 | 0.460 | 0.695 |
| bgl | Utf8View | 0.437 | 0.576 | 0.591 | 0.931 |
| bgl | Dictionary(UInt32, Utf8) | 0.504 | 0.742 | 0.577 | 0.839 |

## EXPLAIN plans (8 threads)

### SQ1

```sql
SELECT json_get_str(_doc,'$.commit.collection'), count(*) FROM events GROUP BY 1 ORDER BY 1 NULLS FIRST
```

```text
logical_plan
Sort: json_get_str(events._doc,Utf8("$.commit.collection")) ASC NULLS FIRST
  Projection: json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[events.__lsm_json_path_0 AS json_get_str(events._doc,Utf8("$.commit.collection"))]], aggr=[[count(Int64(1))]]
      TableScan: events projection=[__lsm_json_path_0]

physical_plan
SortPreservingMergeExec: [json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC]
  ProjectionExec: expr=[json_get_str(events._doc,Utf8("$.commit.collection"))@0 as json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1))@1 as count(*)]
    SortExec: expr=[json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[json_get_str(events._doc,Utf8("$.commit.collection"))@0 as json_get_str(events._doc,Utf8("$.commit.collection"))], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([json_get_str(events._doc,Utf8("$.commit.collection"))@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_0@0 as json_get_str(events._doc,Utf8("$.commit.collection"))], aggr=[count(Int64(1))]
            SchemalessScanExec: leaves=63, partitions=8, projected_paths=[("json_get_str", [Field("commit"), Field("collection")])], pushed_filters=[], materialize_doc=false, page_zero_type_summary=false
```

### SQ3

```sql
SELECT count(*) FROM events WHERE json_get_i64(_doc,'$.time_us') >= 1732207132789926 AND json_get_str(_doc,'$.commit.record.text') <> ''
```

```text
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: events projection=[], full_filters=[events.__lsm_json_path_0 >= Int64(1732207132789926), events.__lsm_json_path_1 != Utf8("")]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=63, partitions=8, projected_paths=[], pushed_filters=[Int64Range { path: [Field("time_us")], low: 1732207132789926, high: 9223372036854775807 }, StrNonEmpty { path: [Field("commit"), Field("record"), Field("text")] }], materialize_doc=false, page_zero_type_summary=false
```

### SQ6

```sql
SELECT tag, count(*) FROM (SELECT unnest(json_get_str_list(_doc,'$.commit.record.facets[].features[].$type')) AS tag FROM events) GROUP BY tag ORDER BY tag
```

```text
logical_plan
Sort: tag ASC NULLS LAST
  Projection: tag, count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[tag]], aggr=[[count(Int64(1))]]
      Projection: __unnest_placeholder(json_get_str_list(events._doc,Utf8("$.commit.record.facets[].features[].$type")),depth=1) AS UNNEST(json_get_str_list(events._doc,Utf8("$.commit.record.facets[].features[].$type"))) AS tag
        Unnest: lists[__unnest_placeholder(json_get_str_list(events._doc,Utf8("$.commit.record.facets[].features[].$type")))|depth=1] structs[]
          Projection: events.__lsm_json_path_0 AS __unnest_placeholder(json_get_str_list(events._doc,Utf8("$.commit.record.facets[].features[].$type")))
            TableScan: events projection=[__lsm_json_path_0]

physical_plan
SortPreservingMergeExec: [tag@0 ASC NULLS LAST]
  ProjectionExec: expr=[tag@0 as tag, count(Int64(1))@1 as count(*)]
    SortExec: expr=[tag@0 ASC NULLS LAST], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[tag@0 as tag], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([tag@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[tag@0 as tag], aggr=[count(Int64(1))]
            ProjectionExec: expr=[__unnest_placeholder(json_get_str_list(events._doc,Utf8("$.commit.record.facets[].features[].$type")),depth=1)@0 as tag]
              UnnestExec
                ProjectionExec: expr=[__lsm_json_path_0@0 as __unnest_placeholder(json_get_str_list(events._doc,Utf8("$.commit.record.facets[].features[].$type")))]
                  SchemalessScanExec: leaves=63, partitions=8, projected_paths=[("json_get_str_list", [Field("commit"), Field("record"), Field("facets"), Each, Field("features"), Each, Field("$type")])], pushed_filters=[], materialize_doc=false, page_zero_type_summary=false
```

### SQ7

```sql
SELECT tag, n FROM (SELECT json_type(_doc,'$.commit.record.subject') AS tag, count(*) AS n FROM events GROUP BY 1) WHERE tag IN ('object', 'str') ORDER BY tag
```

```text
logical_plan
Sort: tag ASC NULLS LAST
  Projection: json_type(events._doc,Utf8("$.commit.record.subject")) AS tag, count(Int64(1)) AS n
    Aggregate: groupBy=[[events.__lsm_json_path_0 AS json_type(events._doc,Utf8("$.commit.record.subject"))]], aggr=[[count(Int64(1))]]
      Filter: events.__lsm_json_path_0 = Utf8("object") OR events.__lsm_json_path_0 = Utf8("str")
        TableScan: events projection=[__lsm_json_path_0]

physical_plan
SortPreservingMergeExec: [tag@0 ASC NULLS LAST]
  ProjectionExec: expr=[json_type(events._doc,Utf8("$.commit.record.subject"))@0 as tag, count(Int64(1))@1 as n]
    SortExec: expr=[json_type(events._doc,Utf8("$.commit.record.subject"))@0 ASC NULLS LAST], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[json_type(events._doc,Utf8("$.commit.record.subject"))@0 as json_type(events._doc,Utf8("$.commit.record.subject"))], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([json_type(events._doc,Utf8("$.commit.record.subject"))@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_0@0 as json_type(events._doc,Utf8("$.commit.record.subject"))], aggr=[count(Int64(1))]
            FilterExec: __lsm_json_path_0@0 = object OR __lsm_json_path_0@0 = str
              SchemalessScanExec: leaves=63, partitions=8, projected_paths=[("json_type", [Field("commit"), Field("record"), Field("subject")])], pushed_filters=[], materialize_doc=false, page_zero_type_summary=true
```

### HQ3

```sql
SELECT count(*), sum(json_get_i64(_doc,'$.size')) FROM events WHERE json_get_i64(_doc,'$.@timestamp') >= 894221995
```

```text
logical_plan
Projection: count(Int64(1)) AS count(*), sum(json_get_i64(events._doc,Utf8("$.size")))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(events.__lsm_json_path_0) AS sum(json_get_i64(events._doc,Utf8("$.size")))]]
    TableScan: events projection=[__lsm_json_path_0], full_filters=[events.__lsm_json_path_1 >= Int64(894221995)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(json_get_i64(events._doc,Utf8("$.size")))@1 as sum(json_get_i64(events._doc,Utf8("$.size")))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(events.__lsm_json_path_0) as sum(json_get_i64(events._doc,Utf8("$.size")))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(events.__lsm_json_path_0) as sum(json_get_i64(events._doc,Utf8("$.size")))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[("json_get_i64", [Field("size")])], pushed_filters=[Int64Range { path: [Field("@timestamp")], low: 894221995, high: 9223372036854775807 }], materialize_doc=false, page_zero_type_summary=false
```

### BQ3

```sql
SELECT json_get_str(_doc,'$.level'), count(*) FROM events WHERE json_get_i64(_doc,'$.timestamp') >= 1135785605 GROUP BY 1 ORDER BY 1
```

```text
logical_plan
Sort: json_get_str(events._doc,Utf8("$.level")) ASC NULLS LAST
  Projection: json_get_str(events._doc,Utf8("$.level")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[events.__lsm_json_path_0 AS json_get_str(events._doc,Utf8("$.level"))]], aggr=[[count(Int64(1))]]
      TableScan: events projection=[__lsm_json_path_0], full_filters=[events.__lsm_json_path_1 >= Int64(1135785605)]

physical_plan
SortPreservingMergeExec: [json_get_str(events._doc,Utf8("$.level"))@0 ASC NULLS LAST]
  ProjectionExec: expr=[json_get_str(events._doc,Utf8("$.level"))@0 as json_get_str(events._doc,Utf8("$.level")), count(Int64(1))@1 as count(*)]
    SortExec: expr=[json_get_str(events._doc,Utf8("$.level"))@0 ASC NULLS LAST], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[json_get_str(events._doc,Utf8("$.level"))@0 as json_get_str(events._doc,Utf8("$.level"))], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([json_get_str(events._doc,Utf8("$.level"))@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_0@0 as json_get_str(events._doc,Utf8("$.level"))], aggr=[count(Int64(1))]
            SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("level")])], pushed_filters=[Int64Range { path: [Field("timestamp")], low: 1135785605, high: 9223372036854775807 }], materialize_doc=false, page_zero_type_summary=false
```

## Reproduce

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage614 bench-data/jsonbench-run bench-data/stage6-work
```
