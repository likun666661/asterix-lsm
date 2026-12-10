# Stage 10 persistent leaf filters raw report

Footprint builds include NDJSON parsing and eight leaf-encoding workers. Sizes are decimal MB. Bluesky uses all native feed events with unique physical keys, striped across the chronological source to make its time windows orthogonal to leaf order. Log inputs retain archive order and use the Stage 8 JSON projection.

SQL ablations open the same AMAX and inverted sidecar. Cold samples use fresh tables and decoded-page caches with the OS page cache left in place. Warm samples reuse prepared plans and primed caches. Timers exclude table open and SQL planning. Point hit/miss cells time a pair of statements and average leaf counts per statement. Remote GETs are medians per timed sample after table open. Remote S3 Standard models 20 ms per request over local objects. Every aggregate is compared using DataFusion's typed results, including the floating-point bit patterns.

Live readers use prepared 1T SQL plans. Each result is verified against the generation pinned by its scan, using baseline counts and independently applied mutation deltas. The writer flushes every two commits and compacts at two L0 runs.

- bluesky (1000000 documents) passed all settled SQL parity checks.
- bluesky ASTRSC05-MOW-ZoneMap-SQL verified 13444 reads across 438 committed generations, with 219 flushes and 107 background compactions.
- bluesky ASTRSC05-MOW-LeafFilter-SQL verified 30038 reads across 386 committed generations, with 193 flushes and 95 background compactions.

- http_logs (2708746 documents) passed all settled SQL parity checks.

- bgl (4747963 documents) passed all settled SQL parity checks.
- bgl ASTRSC05-MOW-ZoneMap-SQL verified 4902 reads across 432 committed generations, with 216 flushes and 105 background compactions.
- bgl ASTRSC05-MOW-LeafFilter-SQL verified 23506 reads across 382 committed generations, with 191 flushes and 95 background compactions.

## Captured EXPLAIN plans

### BSKY-LF1

```text
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: events projection=[], full_filters=[events.__lsm_json_path_0 >= Int64(1732206744992401), events.__lsm_json_path_0 <= Int64(1732206744992900)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=67, partitions=8, projected_paths=[], pushed_filters=[Int64Range { path: [Field("time_us")], low: 1732206744992401, high: 1732206744992900 }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, leaf_filters=true, text_predicates=[]
```

### BSKY-LF2

```text
logical_plan
Projection: count(Int64(1)) AS count(*), avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), avg(CAST(character_length(events.__lsm_json_path_0) AS length(json_get_str(events._doc, Utf8("$.commit.record.text"))) AS Float64))]]
    TableScan: events projection=[__lsm_json_path_0], full_filters=[events.__lsm_json_path_1 >= Int64(1732206744990151), events.__lsm_json_path_1 <= Int64(1732206744995150)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))@1 as avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
        SchemalessScanExec: leaves=67, partitions=8, projected_paths=[("json_get_str", [Field("commit"), Field("record"), Field("text")])], pushed_filters=[Int64Range { path: [Field("time_us")], low: 1732206744990151, high: 1732206744995150 }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, leaf_filters=true, text_predicates=[]
```

### BSKY-LF3

```text
logical_plan
Projection: count(Int64(1)) AS count(*), avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), avg(CAST(character_length(events.__lsm_json_path_0) AS length(json_get_str(events._doc, Utf8("$.commit.record.text"))) AS Float64))]]
    TableScan: events projection=[__lsm_json_path_0], full_filters=[events.__lsm_json_path_1 = Utf8("did:plc:nonexistentstage10")]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))@1 as avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), avg(length(json_get_str(events._doc, Utf8("$.commit.record.text"))))]
        SchemalessScanExec: leaves=67, partitions=8, projected_paths=[("json_get_str", [Field("commit"), Field("record"), Field("text")])], pushed_filters=[StrEq { path: [Field("did")], value: "did:plc:nonexistentstage10" }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, leaf_filters=true, text_predicates=[]
```

### BSKY-LF4

```text
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: events projection=[], full_filters=[events.__lsm_json_path_0 = Utf8("did:plc:nonexistentstage10")]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=67, partitions=8, projected_paths=[], pushed_filters=[StrEq { path: [Field("did")], value: "did:plc:nonexistentstage10" }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, leaf_filters=true, text_predicates=[]
```

### HTTP-LF1

```text
logical_plan
Projection: count(Int64(1)) AS count(*), sum(json_get_i64(events._doc,Utf8("$.size")))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(events.__lsm_json_path_0) AS sum(json_get_i64(events._doc,Utf8("$.size")))]]
    TableScan: events projection=[__lsm_json_path_0], full_filters=[events.__lsm_json_path_1 = Utf8("203.0.113.255")]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(json_get_i64(events._doc,Utf8("$.size")))@1 as sum(json_get_i64(events._doc,Utf8("$.size")))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(events.__lsm_json_path_0) as sum(json_get_i64(events._doc,Utf8("$.size")))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(events.__lsm_json_path_0) as sum(json_get_i64(events._doc,Utf8("$.size")))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[("json_get_i64", [Field("size")])], pushed_filters=[StrEq { path: [Field("clientip")], value: "203.0.113.255" }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, leaf_filters=true, text_predicates=[]
```

### HTTP-LF2

```text
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: events projection=[], full_filters=[events.__lsm_json_path_0 = Utf8("203.0.113.255")]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=181, partitions=8, projected_paths=[], pushed_filters=[StrEq { path: [Field("clientip")], value: "203.0.113.255" }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, leaf_filters=true, text_predicates=[]
```

### BGL-LF1

```text
logical_plan
Projection: count(Int64(1)) AS count(*), sum(length(json_get_str(events._doc, Utf8("$.message"))))
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1)), sum(CAST(character_length(events.__lsm_json_path_0) AS length(json_get_str(events._doc, Utf8("$.message"))) AS Int64))]]
    TableScan: events projection=[__lsm_json_path_0], full_filters=[events.__lsm_json_path_1 = Utf8("R15-M1-N15-J99-stage10")]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*), sum(length(json_get_str(events._doc, Utf8("$.message"))))@1 as sum(length(json_get_str(events._doc, Utf8("$.message"))))]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(events._doc, Utf8("$.message"))))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1)), sum(length(json_get_str(events._doc, Utf8("$.message"))))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[("json_get_str", [Field("message")])], pushed_filters=[StrEq { path: [Field("node")], value: "R15-M1-N15-J99-stage10" }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=false, leaf_filters=true, text_predicates=[]
```

### BGL-LF2

```text
logical_plan
Projection: count(Int64(1)) AS count(*)
  Aggregate: groupBy=[[]], aggr=[[count(Int64(1))]]
    TableScan: events projection=[], full_filters=[events.__lsm_json_path_0, events.__lsm_json_path_1 >= Int64(1135785605)]

physical_plan
ProjectionExec: expr=[count(Int64(1))@0 as count(*)]
  AggregateExec: mode=Final, gby=[], aggr=[count(Int64(1))]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[count(Int64(1))]
        SchemalessScanExec: leaves=317, partitions=8, projected_paths=[], pushed_filters=[Int64Range { path: [Field("timestamp")], low: 1135785605, high: 9223372036854775807 }, TextMatch { path: [Field("message")], query: Term("error") }], materialize_doc=false, page_zero_type_summary=false, dictionary_paths=[], inverted_index=true, leaf_filters=true, text_predicates=[([Field("message")], Term("error"))]
```
