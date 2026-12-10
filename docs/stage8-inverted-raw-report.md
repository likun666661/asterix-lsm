# Stage 8 inverted index raw report

        The footprint experiment builds with eight ingestion workers. SQL column-scan and indexed SQL open the same AMAX file.         Cold query samples use fresh readers and application caches with the OS page cache left in place. Reader open and SQL planning are outside the timer.         Warm samples use a prepared plan and a warmed reader. Each latency cell reports the median of five samples.         For Tantivy, the leaf columns report segment counts and posting-byte telemetry is unavailable (reported as 0).         Native and SQL index-only counts record zero scanned data leaves.

        The live Tantivy reader starts from MultiSeg and uses its log merge policy during updates.         An independent raw JSON oracle checked every aggregate and group. The live experiment checks each read against its pinned generation.         Bluesky uses the settled 943,687 live rows from the 1M-document source. HTTP retains the source @timestamp and adds the timestamp alias used in the query matrix.

## bluesky (943687 rows)

- BSKY-FT1 matched 2 rows.
- BSKY-FT2 matched 975 rows.
- BSKY-FT3 matched 35160 rows.
- ASTRSC05-MOW-ColScan-SQL live 4R+1W checked 951 reads and completed 1369 commits.
- ASTRSC05-MOW-Inv-SQL live 4R+1W checked 16776 reads and completed 1207 commits.
- ASTRSC05-MOW-Inv-Native live 4R+1W checked 33982 reads and completed 1209 commits.
- Tantivy-Tokenized-MultiSeg live 4R+1W checked 113634 reads and completed 111 commits.

## http_logs (2708746 rows)

- HTTP-FT1 matched 2 rows.
- HTTP-FT2 matched 498 rows.
- HTTP-FT3 matched 762 rows.
- HTTP-FT4 matched 1741 rows.

## bgl (4747963 rows)

- BGL-FT1 matched 2 rows.
- BGL-FT2 matched 220 rows.
- BGL-FT3 matched 35745 rows.
- BGL-FT4 matched 28522 rows.
- BGL-FT5 matched 2977 rows.
- ASTRSC05-MOW-ColScan-SQL live 4R+1W checked 103 reads and completed 1369 commits.
- ASTRSC05-MOW-Inv-SQL live 4R+1W checked 26589 reads and completed 1217 commits.
- ASTRSC05-MOW-Inv-Native live 4R+1W checked 33804 reads and completed 1211 commits.
- Tantivy-Tokenized-MultiSeg live 4R+1W checked 44040 reads and completed 115 commits.

## Captured EXPLAIN plans

### BSKY-FT1 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.commit.record.text', '00056')
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: events projection=[], full_filters=[events.__lsm_json_path_0]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=63, partitions=8, projected_paths=[], pushed_filters=[TextMatch { path: [Field("commit"), Field("record"), Field("text")], query: Term("00056") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("commit"), Field("record"), Field("text")], Term("00056"))]
```

### BSKY-FT1 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.commit.record.text', '00056')
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: events projection=[], full_filters=[events.__lsm_json_path_0]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=63, partitions=8, projected_paths=[], pushed_filters=[TextMatch { path: [Field("commit"), Field("record"), Field("text")], query: Term("00056") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("commit"), Field("record"), Field("text")], Term("00056"))]
```

### BSKY-FT2 ASTRSC05-ColScan-SQL

```text
SELECT json_get_str(_doc, '$.commit.collection'), COUNT(*) FROM events WHERE json_has_all_tokens(_doc, '$.commit.record.text', 'thank you') GROUP BY 1 ORDER BY 1 NULLS FIRST
logical_plan
Sort: json_get_str(events._doc,Utf8("$.commit.collection")) ASC NULLS FIRST
  Projection: CAST(events.__lsm_json_path_1 AS Utf8) AS json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[events.__lsm_json_path_1]], aggr=[[count(Int64(1))]]
      TableScan: events projection=[__lsm_json_path_1], full_filters=[events.__lsm_json_path_2]

physical_plan
SortPreservingMergeExec: [json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC]
  SortExec: expr=[json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC], preserve_partitioning=[true]
    ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1))@1 as count(*)]
      AggregateExec: mode=FinalPartitioned, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([__lsm_json_path_1@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
            SchemalessScanExec: leaves=63, partitions=8, projected_paths=[("json_get_str", [Field("commit"), Field("collection")])], pushed_filters=[TextMatch { path: [Field("commit"), Field("record"), Field("text")], query: All(["thank", "you"]) }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[([Field("commit"), Field("collection")], Dictionary(UInt32, Utf8))], inverted_index=false, text_predicates=[([Field("commit"), Field("record"), Field("text")], All(["thank", "you"]))]
```

### BSKY-FT2 ASTRSC05-Inv-SQL

```text
SELECT json_get_str(_doc, '$.commit.collection'), COUNT(*) FROM events WHERE json_has_all_tokens(_doc, '$.commit.record.text', 'thank you') GROUP BY 1 ORDER BY 1 NULLS FIRST
logical_plan
Sort: json_get_str(events._doc,Utf8("$.commit.collection")) ASC NULLS FIRST
  Projection: CAST(events.__lsm_json_path_1 AS Utf8) AS json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[events.__lsm_json_path_1]], aggr=[[count(Int64(1))]]
      TableScan: events projection=[__lsm_json_path_1], full_filters=[events.__lsm_json_path_2]

physical_plan
SortPreservingMergeExec: [json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC]
  SortExec: expr=[json_get_str(events._doc,Utf8("$.commit.collection"))@0 ASC], preserve_partitioning=[true]
    ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as json_get_str(events._doc,Utf8("$.commit.collection")), count(Int64(1))@1 as count(*)]
      AggregateExec: mode=FinalPartitioned, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([__lsm_json_path_1@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
            SchemalessScanExec: leaves=63, partitions=8, projected_paths=[("json_get_str", [Field("commit"), Field("collection")])], pushed_filters=[TextMatch { path: [Field("commit"), Field("record"), Field("text")], query: All(["thank", "you"]) }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[([Field("commit"), Field("collection")], Dictionary(UInt32, Utf8))], inverted_index=true, text_predicates=[([Field("commit"), Field("record"), Field("text")], All(["thank", "you"]))]
```

### BSKY-FT3 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.commit.record.text'))) FROM events WHERE json_has_token(_doc, '$.commit.record.text', 'edit') AND json_get_i64(_doc, '$.time_us') >= 1732207132789926
logical_plan
Projection: count(Int64(1)) AS count(*), sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(CAST(character_length(events.__lsm_json_path_0) AS length(json_get_str(events._doc, Utf8("$.commit.record.text"))) AS Int64))]]
    TableScan: events projection=[__lsm_json_path_0], full_filters=[events.__lsm_json_path_1, events.__lsm_json_path_2 >= Int64(1732207132789926)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))@1 as sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
        SchemalessScanExec: leaves=63, partitions=8, projected_paths=[("json_get_str", [Field("commit"), Field("record"), Field("text")])], pushed_filters=[Int64Range { path: [Field("time_us")], low: 1732207132789926, high: 9223372036854775807 }, TextMatch { path: [Field("commit"), Field("record"), Field("text")], query: Term("edit") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("commit"), Field("record"), Field("text")], Term("edit"))]
```

### BSKY-FT3 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.commit.record.text'))) FROM events WHERE json_has_token(_doc, '$.commit.record.text', 'edit') AND json_get_i64(_doc, '$.time_us') >= 1732207132789926
logical_plan
Projection: count(Int64(1)) AS count(*), sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(CAST(character_length(events.__lsm_json_path_0) AS length(json_get_str(events._doc, Utf8("$.commit.record.text"))) AS Int64))]]
    TableScan: events projection=[__lsm_json_path_0], full_filters=[events.__lsm_json_path_1, events.__lsm_json_path_2 >= Int64(1732207132789926)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))@1 as sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
        SchemalessScanExec: leaves=63, partitions=8, projected_paths=[("json_get_str", [Field("commit"), Field("record"), Field("text")])], pushed_filters=[Int64Range { path: [Field("time_us")], low: 1732207132789926, high: 9223372036854775807 }, TextMatch { path: [Field("commit"), Field("record"), Field("text")], query: Term("edit") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("commit"), Field("record"), Field("text")], Term("edit"))]
```

### HTTP-FT1 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*) FROM logs WHERE json_has_token(_doc, '$.request', 'saphoto3')
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: logs projection=[], full_filters=[logs.__lsm_json_path_0]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[], pushed_filters=[TextMatch { path: [Field("request")], query: Term("saphoto3") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("request")], Term("saphoto3"))]
```

### HTTP-FT1 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*) FROM logs WHERE json_has_token(_doc, '$.request', 'saphoto3')
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: logs projection=[], full_filters=[logs.__lsm_json_path_0]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[], pushed_filters=[TextMatch { path: [Field("request")], query: Term("saphoto3") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("request")], Term("saphoto3"))]
```

### HTTP-FT2 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'concacaf')
logical_plan
Projection: count(Int64(1)) AS count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(logs.__lsm_json_path_0) AS sum(json_get_i64(logs._doc,Utf8("$.size")))]]
    TableScan: logs projection=[__lsm_json_path_0], full_filters=[logs.__lsm_json_path_1]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))@1 as sum(json_get_i64(logs._doc,Utf8("$.size")))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_0) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_0) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[("json_get_i64", [Field("size")])], pushed_filters=[TextMatch { path: [Field("request")], query: Term("concacaf") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("request")], Term("concacaf"))]
```

### HTTP-FT2 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'concacaf')
logical_plan
Projection: count(Int64(1)) AS count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(logs.__lsm_json_path_0) AS sum(json_get_i64(logs._doc,Utf8("$.size")))]]
    TableScan: logs projection=[__lsm_json_path_0], full_filters=[logs.__lsm_json_path_1]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))@1 as sum(json_get_i64(logs._doc,Utf8("$.size")))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_0) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_0) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[("json_get_i64", [Field("size")])], pushed_filters=[TextMatch { path: [Field("request")], query: Term("concacaf") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("request")], Term("concacaf"))]
```

### HTTP-FT3 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'images') AND json_get_i64(_doc, '$.status') = 404
logical_plan
Projection: count(Int64(1)) AS count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(logs.__lsm_json_path_0) AS sum(json_get_i64(logs._doc,Utf8("$.size")))]]
    TableScan: logs projection=[__lsm_json_path_0], full_filters=[logs.__lsm_json_path_1, logs.__lsm_json_path_2 = Int64(404)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))@1 as sum(json_get_i64(logs._doc,Utf8("$.size")))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_0) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_0) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[("json_get_i64", [Field("size")])], pushed_filters=[Int64Range { path: [Field("status")], low: 404, high: 404 }, TextMatch { path: [Field("request")], query: Term("images") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("request")], Term("images"))]
```

### HTTP-FT3 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'images') AND json_get_i64(_doc, '$.status') = 404
logical_plan
Projection: count(Int64(1)) AS count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(logs.__lsm_json_path_0) AS sum(json_get_i64(logs._doc,Utf8("$.size")))]]
    TableScan: logs projection=[__lsm_json_path_0], full_filters=[logs.__lsm_json_path_1, logs.__lsm_json_path_2 = Int64(404)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))@1 as sum(json_get_i64(logs._doc,Utf8("$.size")))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_0) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_0) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[("json_get_i64", [Field("size")])], pushed_filters=[Int64Range { path: [Field("status")], low: 404, high: 404 }, TextMatch { path: [Field("request")], query: Term("images") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("request")], Term("images"))]
```

### HTTP-FT4 ASTRSC05-ColScan-SQL

```text
SELECT json_get_i64(_doc, '$.status'), COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'html') AND json_get_i64(_doc, '$.timestamp') >= 894221995 GROUP BY 1 ORDER BY 1 NULLS FIRST
logical_plan
Sort: json_get_i64(logs._doc,Utf8("$.status")) ASC NULLS FIRST
  Projection: json_get_i64(logs._doc,Utf8("$.status")), count(Int64(1)) AS count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))
    Aggregate: groupBy=[[logs.__lsm_json_path_0 AS json_get_i64(logs._doc,Utf8("$.status"))]], aggr=[[count(Int64(1)), sum(logs.__lsm_json_path_1) AS sum(json_get_i64(logs._doc,Utf8("$.size")))]]
      TableScan: logs projection=[__lsm_json_path_0, __lsm_json_path_1], full_filters=[logs.__lsm_json_path_2, logs.__lsm_json_path_3 >= Int64(894221995)]

physical_plan
SortPreservingMergeExec: [json_get_i64(logs._doc,Utf8("$.status"))@0 ASC]
  ProjectionExec: expr=[json_get_i64(logs._doc,Utf8("$.status"))@0 as json_get_i64(logs._doc,Utf8("$.status")), count(Int64(1))@1 as count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))@2 as sum(json_get_i64(logs._doc,Utf8("$.size")))]
    SortExec: expr=[json_get_i64(logs._doc,Utf8("$.status"))@0 ASC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[json_get_i64(logs._doc,Utf8("$.status"))@0 as json_get_i64(logs._doc,Utf8("$.status"))], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_1) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
        RepartitionExec: partitioning=Hash([json_get_i64(logs._doc,Utf8("$.status"))@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_0@0 as json_get_i64(logs._doc,Utf8("$.status"))], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_1) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
            SchemalessScanExec: leaves=181, partitions=8, projected_paths=[("json_get_i64", [Field("status")]), ("json_get_i64", [Field("size")])], pushed_filters=[Int64Range { path: [Field("timestamp")], low: 894221995, high: 9223372036854775807 }, TextMatch { path: [Field("request")], query: Term("html") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("request")], Term("html"))]
```

### HTTP-FT4 ASTRSC05-Inv-SQL

```text
SELECT json_get_i64(_doc, '$.status'), COUNT(*), SUM(json_get_i64(_doc, '$.size')) FROM logs WHERE json_has_token(_doc, '$.request', 'html') AND json_get_i64(_doc, '$.timestamp') >= 894221995 GROUP BY 1 ORDER BY 1 NULLS FIRST
logical_plan
Sort: json_get_i64(logs._doc,Utf8("$.status")) ASC NULLS FIRST
  Projection: json_get_i64(logs._doc,Utf8("$.status")), count(Int64(1)) AS count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))
    Aggregate: groupBy=[[logs.__lsm_json_path_0 AS json_get_i64(logs._doc,Utf8("$.status"))]], aggr=[[count(Int64(1)), sum(logs.__lsm_json_path_1) AS sum(json_get_i64(logs._doc,Utf8("$.size")))]]
      TableScan: logs projection=[__lsm_json_path_0, __lsm_json_path_1], full_filters=[logs.__lsm_json_path_2, logs.__lsm_json_path_3 >= Int64(894221995)]

physical_plan
SortPreservingMergeExec: [json_get_i64(logs._doc,Utf8("$.status"))@0 ASC]
  ProjectionExec: expr=[json_get_i64(logs._doc,Utf8("$.status"))@0 as json_get_i64(logs._doc,Utf8("$.status")), count(Int64(1))@1 as count(*), sum(json_get_i64(logs._doc,Utf8("$.size")))@2 as sum(json_get_i64(logs._doc,Utf8("$.size")))]
    SortExec: expr=[json_get_i64(logs._doc,Utf8("$.status"))@0 ASC], preserve_partitioning=[true]
      AggregateExec: mode=FinalPartitioned, gby=[json_get_i64(logs._doc,Utf8("$.status"))@0 as json_get_i64(logs._doc,Utf8("$.status"))], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_1) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
        RepartitionExec: partitioning=Hash([json_get_i64(logs._doc,Utf8("$.status"))@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_0@0 as json_get_i64(logs._doc,Utf8("$.status"))], aggr=[count(Int64(1)), sum(logs.__lsm_json_path_1) as sum(json_get_i64(logs._doc,Utf8("$.size")))]
            SchemalessScanExec: leaves=181, partitions=8, projected_paths=[("json_get_i64", [Field("status")]), ("json_get_i64", [Field("size")])], pushed_filters=[Int64Range { path: [Field("timestamp")], low: 894221995, high: 9223372036854775807 }, TextMatch { path: [Field("request")], query: Term("html") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("request")], Term("html"))]
```

### BGL-FT1 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*) FROM logs WHERE json_has_token(_doc, '$.message', '0x0639e2e0')
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: logs projection=[], full_filters=[logs.__lsm_json_path_0]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[], pushed_filters=[TextMatch { path: [Field("message")], query: Term("0x0639e2e0") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("message")], Term("0x0639e2e0"))]
```

### BGL-FT1 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*) FROM logs WHERE json_has_token(_doc, '$.message', '0x0639e2e0')
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: logs projection=[], full_filters=[logs.__lsm_json_path_0]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[], pushed_filters=[TextMatch { path: [Field("message")], query: Term("0x0639e2e0") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("message")], Term("0x0639e2e0"))]
```

### BGL-FT2 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.message'))) FROM logs WHERE json_has_token(_doc, '$.message', '0x0b8580c0')
logical_plan
Projection: count(Int64(1)) AS count(*), sum(length(json_get_str(logs._doc, Utf8("$.message"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(CAST(character_length(logs.__lsm_json_path_0) AS length(json_get_str(logs._doc, Utf8("$.message"))) AS Int64))]]
    TableScan: logs projection=[__lsm_json_path_0], full_filters=[logs.__lsm_json_path_1]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(length(json_get_str(logs._doc, Utf8("$.message"))))@1 as sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("message")])], pushed_filters=[TextMatch { path: [Field("message")], query: Term("0x0b8580c0") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("message")], Term("0x0b8580c0"))]
```

### BGL-FT2 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.message'))) FROM logs WHERE json_has_token(_doc, '$.message', '0x0b8580c0')
logical_plan
Projection: count(Int64(1)) AS count(*), sum(length(json_get_str(logs._doc, Utf8("$.message"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(CAST(character_length(logs.__lsm_json_path_0) AS length(json_get_str(logs._doc, Utf8("$.message"))) AS Int64))]]
    TableScan: logs projection=[__lsm_json_path_0], full_filters=[logs.__lsm_json_path_1]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(length(json_get_str(logs._doc, Utf8("$.message"))))@1 as sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("message")])], pushed_filters=[TextMatch { path: [Field("message")], query: Term("0x0b8580c0") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("message")], Term("0x0b8580c0"))]
```

### BGL-FT3 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*) FROM logs WHERE json_has_all_tokens(_doc, '$.message', 'symbol bit')
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: logs projection=[], full_filters=[logs.__lsm_json_path_0]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[], pushed_filters=[TextMatch { path: [Field("message")], query: All(["symbol", "bit"]) }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("message")], All(["symbol", "bit"]))]
```

### BGL-FT3 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*) FROM logs WHERE json_has_all_tokens(_doc, '$.message', 'symbol bit')
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: logs projection=[], full_filters=[logs.__lsm_json_path_0]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[], pushed_filters=[TextMatch { path: [Field("message")], query: All(["symbol", "bit"]) }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("message")], All(["symbol", "bit"]))]
```

### BGL-FT4 ASTRSC05-ColScan-SQL

```text
SELECT json_get_str(_doc, '$.component'), COUNT(*) FROM logs WHERE json_has_token(_doc, '$.message', 'machine') AND json_get_str(_doc, '$.level') = 'FATAL' GROUP BY 1 ORDER BY 1 NULLS FIRST
logical_plan
Sort: json_get_str(logs._doc,Utf8("$.component")) ASC NULLS FIRST
  Projection: CAST(logs.__lsm_json_path_1 AS Utf8) AS json_get_str(logs._doc,Utf8("$.component")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[logs.__lsm_json_path_1]], aggr=[[count(Int64(1))]]
      TableScan: logs projection=[__lsm_json_path_1], full_filters=[logs.__lsm_json_path_2, logs.__lsm_json_path_3 = Utf8("FATAL")]

physical_plan
SortPreservingMergeExec: [json_get_str(logs._doc,Utf8("$.component"))@0 ASC]
  SortExec: expr=[json_get_str(logs._doc,Utf8("$.component"))@0 ASC], preserve_partitioning=[true]
    ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as json_get_str(logs._doc,Utf8("$.component")), count(Int64(1))@1 as count(*)]
      AggregateExec: mode=FinalPartitioned, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([__lsm_json_path_1@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
            SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("component")])], pushed_filters=[TextMatch { path: [Field("message")], query: Term("machine") }, StrEq { path: [Field("level")], value: "FATAL" }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[([Field("component")], Dictionary(UInt32, Utf8))], inverted_index=false, text_predicates=[([Field("message")], Term("machine"))]
```

### BGL-FT4 ASTRSC05-Inv-SQL

```text
SELECT json_get_str(_doc, '$.component'), COUNT(*) FROM logs WHERE json_has_token(_doc, '$.message', 'machine') AND json_get_str(_doc, '$.level') = 'FATAL' GROUP BY 1 ORDER BY 1 NULLS FIRST
logical_plan
Sort: json_get_str(logs._doc,Utf8("$.component")) ASC NULLS FIRST
  Projection: CAST(logs.__lsm_json_path_1 AS Utf8) AS json_get_str(logs._doc,Utf8("$.component")), count(Int64(1)) AS count(*)
    Aggregate: groupBy=[[logs.__lsm_json_path_1]], aggr=[[count(Int64(1))]]
      TableScan: logs projection=[__lsm_json_path_1], full_filters=[logs.__lsm_json_path_2, logs.__lsm_json_path_3 = Utf8("FATAL")]

physical_plan
SortPreservingMergeExec: [json_get_str(logs._doc,Utf8("$.component"))@0 ASC]
  SortExec: expr=[json_get_str(logs._doc,Utf8("$.component"))@0 ASC], preserve_partitioning=[true]
    ProjectionExec: expr=[CAST(__lsm_json_path_1@0 AS Utf8) as json_get_str(logs._doc,Utf8("$.component")), count(Int64(1))@1 as count(*)]
      AggregateExec: mode=FinalPartitioned, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
        RepartitionExec: partitioning=Hash([__lsm_json_path_1@0], 8), input_partitions=8
          AggregateExec: mode=Partial, gby=[__lsm_json_path_1@0 as __lsm_json_path_1], aggr=[count(Int64(1))]
            SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("component")])], pushed_filters=[TextMatch { path: [Field("message")], query: Term("machine") }, StrEq { path: [Field("level")], value: "FATAL" }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[([Field("component")], Dictionary(UInt32, Utf8))], inverted_index=true, text_predicates=[([Field("message")], Term("machine"))]
```

### BGL-FT5 ASTRSC05-ColScan-SQL

```text
SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.message'))) FROM logs WHERE json_has_token(_doc, '$.message', 'error') AND json_get_i64(_doc, '$.timestamp') >= 1135785605
logical_plan
Projection: count(Int64(1)) AS count(*), sum(length(json_get_str(logs._doc, Utf8("$.message"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(CAST(character_length(logs.__lsm_json_path_0) AS length(json_get_str(logs._doc, Utf8("$.message"))) AS Int64))]]
    TableScan: logs projection=[__lsm_json_path_0], full_filters=[logs.__lsm_json_path_1, logs.__lsm_json_path_2 >= Int64(1135785605)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(length(json_get_str(logs._doc, Utf8("$.message"))))@1 as sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("message")])], pushed_filters=[Int64Range { path: [Field("timestamp")], low: 1135785605, high: 9223372036854775807 }, TextMatch { path: [Field("message")], query: Term("error") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, text_predicates=[([Field("message")], Term("error"))]
```

### BGL-FT5 ASTRSC05-Inv-SQL

```text
SELECT COUNT(*), SUM(LENGTH(json_get_str(_doc, '$.message'))) FROM logs WHERE json_has_token(_doc, '$.message', 'error') AND json_get_i64(_doc, '$.timestamp') >= 1135785605
logical_plan
Projection: count(Int64(1)) AS count(*), sum(length(json_get_str(logs._doc, Utf8("$.message"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(CAST(character_length(logs.__lsm_json_path_0) AS length(json_get_str(logs._doc, Utf8("$.message"))) AS Int64))]]
    TableScan: logs projection=[__lsm_json_path_0], full_filters=[logs.__lsm_json_path_1, logs.__lsm_json_path_2 >= Int64(1135785605)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(length(json_get_str(logs._doc, Utf8("$.message"))))@1 as sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(logs._doc, Utf8("$.message"))))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("message")])], pushed_filters=[Int64Range { path: [Field("timestamp")], low: 1135785605, high: 9223372036854775807 }, TextMatch { path: [Field("message")], query: Term("error") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, text_predicates=[([Field("message")], Term("error"))]
```

