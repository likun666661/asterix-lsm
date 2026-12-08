# Stage 4 Bluesky inverted index

Measured on macOS-26.5.1-arm64-arm-64bit-Mach-O with DataFusion target partitions and Tokio worker threads both set to 1, and DuckDB 2.0.1 with threads set to 1.
The cached snapshot contains 943,687 live rows after 1,000,000 events, 37,500 historical updates and 12,500 historical deletes. The Rust snapshot matched every input row in `live-model.csv`.

## Corpus

79,187 live rows contained at least one token. There are 141,099 unique terms and 1,190,782 distinct term–document pairs. Tokenization splits decoded JSON text at non-ASCII-alphanumeric bytes, lowercases only ASCII A–Z, and keeps whole runs of length 2–64.

| Global document frequency | Terms | % of terms | Postings | % of postings |
| --- | ---: | ---: | ---: | ---: |
| 1 | 100,514 | 71.237% | 100,514 | 8.441% |
| 2 | 13,402 | 9.498% | 26,804 | 2.251% |
| 3–2,048 | 27,119 | 19.220% | 680,621 | 57.157% |
| >2,048 | 64 | 0.045% | 382,843 | 32.151% |

## Codec and dictionary ablation

All codecs index the same live physical ordinals in copies of the settled PAX SSTables. Byte totals include section metadata, checksums and frame directories. Build time includes live-row extraction, tokenization, durable sidecar writes and manifest publication.
The lookup workload takes up to eight deterministic FNV-1a-ranked terms per local document frequency class per SSTable, selected from the hybrid index. All six configurations measure the same term/ordinal cases. First and immediately repeated lookups use an open reader with its FST resident. The OS page cache is shared across runs.

| Layout | Policy | SSTables | FST B | DCT B | PST B | Total B | Build ms | Bits/posting |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BlockFst | Hybrid3Tier | 84 | 42,267 | 3,574,564 | 2,069,333 | 5,771,912 | 1334.33 | 38.78 |
| DirectFst | Hybrid3Tier | 84 | 4,406,733 | 0 | 2,069,333 | 6,554,928 | 1398.16 | 44.04 |
| DirectFst | PureRoaring | 84 | 3,256,697 | 0 | 12,816,429 | 16,528,662 | 1357.88 | 111.04 |
| DirectFst | InlineRoaring | 84 | 4,426,419 | 0 | 2,952,009 | 7,458,293 | 1341.19 | 50.11 |
| BlockFst | PureRoaring | 84 | 42,267 | 3,505,330 | 12,816,429 | 16,826,448 | 1308.63 | 113.04 |
| BlockFst | InlineRoaring | 84 | 42,267 | 3,577,952 | 2,952,009 | 6,658,979 | 1285.48 | 44.74 |

| Layout | Policy | df=1 ns | df=2 ns | df=3–2,048 ns | df>2,048 ns |
| --- | --- | ---: | ---: | ---: | ---: |
| BlockFst | Hybrid3Tier | 1663 / 1323 | 1740 / 1342 | 1992 / 1725 | 4021 / 3018 |
| DirectFst | Hybrid3Tier | 128 / 90 | 130 / 96 | 656 / 562 | 2729 / 1946 |
| DirectFst | PureRoaring | 579 / 414 | 539 / 408 | 515 / 425 | 2560 / 1756 |
| DirectFst | InlineRoaring | 126 / 87 | 129 / 91 | 578 / 472 | 2720 / 1893 |
| BlockFst | PureRoaring | 2051 / 1642 | 1971 / 1621 | 1840 / 1607 | 4241 / 3036 |
| BlockFst | InlineRoaring | 1698 / 1347 | 1641 / 1318 | 1940 / 1661 | 4521 / 3104 |

Lookup cells are mean first / repeat times. The ablation CSV includes sample counts and terms, postings and bytes per physical tag.

## Full-text SQL

FTQ1 uses the bytewise-first token with global df=2. FTQ2 uses the bytewise-first token with df=100–500, a FOR-Delta component and a recent match. FTQ3 uses the highest-frequency term with global df>5,000 and a Roaring component (bytewise tie-break). FTQ4 uses the first distinct medium token with a recent match that intersects FTQ3 inside a component where the two postings use FOR-Delta and Roaring. FTQ5 uses the two medium terms and the last 30 seconds relative to the native stream end.

| Query | Tokens (global df) | Minimum time_us | Count | Exact length sum |
| --- | --- | ---: | ---: | ---: |
| FTQ1 | `00056` (2) | – | 2 | 1,949 |
| FTQ2 | `000` (164) | – | 164 | 146,593 |
| FTQ3 | `edit` (35,195) | – | 35,195 | 28,508,143 |
| FTQ4 | `edit` (35,195), `100` (313) | – | 134 | 115,722 |
| FTQ5 | `000` (164), `100` (313) | 1732207132789926 | 209 | 180,834 |

The dense term `edit` is present in the cached historical mutation marker `[jsonbench edit NNNNN]`. Its measured density reflects the replayed workload.

Each engine ran three cold/warm pairs per query, serially. Cold Rust samples start after clearing the engine block cache, with resident FST metadata and scan cache fill disabled. Cold DuckDB samples use a new read-only connection. Warm samples follow immediately. The OS page cache is shared. Timings include planning and result collection. Separate count-and-integer-sum queries validate every timed sample, including the count-only FTQ3. The sorted matching primary keys also agree with the live model for every engine and query.

| Engine | Query | Median cold ms | Median warm ms | .pst B | Raw JSON B |
| --- | --- | ---: | ---: | ---: | ---: |
| BlockFst-Hybrid3Tier | FTQ1 | 0.182 | 0.187 | 0 | 61069 |
| BlockFst-Hybrid3Tier | FTQ2 | 0.579 | 0.599 | 421 | 5033098 |
| BlockFst-Hybrid3Tier | FTQ3 | 0.767 | 0.599 | 53149 | 0 |
| BlockFst-Hybrid3Tier | FTQ4 | 0.769 | 0.763 | 54044 | 3961135 |
| BlockFst-Hybrid3Tier | FTQ5 | 1.006 | 0.978 | 1136 | 6072953 |
| DirectFst-Hybrid3Tier | FTQ1 | 0.148 | 0.145 | 0 | 61069 |
| DirectFst-Hybrid3Tier | FTQ2 | 0.553 | 0.545 | 421 | 5033098 |
| DirectFst-Hybrid3Tier | FTQ3 | 0.560 | 0.437 | 53149 | 0 |
| DirectFst-Hybrid3Tier | FTQ4 | 0.623 | 0.598 | 54044 | 3961135 |
| DirectFst-Hybrid3Tier | FTQ5 | 0.894 | 0.885 | 1136 | 6072953 |
| PAX-no-inv | FTQ1 | 387.385 | 393.213 | – | 491581040 |
| PAX-no-inv | FTQ2 | 382.724 | 387.328 | – | 491581040 |
| PAX-no-inv | FTQ3 | 382.443 | 380.588 | – | 491581040 |
| PAX-no-inv | FTQ4 | 423.374 | 422.852 | – | 491581040 |
| PAX-no-inv | FTQ5 | 91.213 | 91.048 | – | 47910581 |
| DuckDB-2.0.1 | FTQ1 | 560.072 | 525.201 | – | – |
| DuckDB-2.0.1 | FTQ2 | 543.785 | 522.873 | – | – |
| DuckDB-2.0.1 | FTQ3 | 544.616 | 520.722 | – | – |
| DuckDB-2.0.1 | FTQ4 | 630.166 | 605.386 | – | – |
| DuckDB-2.0.1 | FTQ5 | 224.258 | 220.502 | – | – |

## SQL and execution plans

### FTQ1

DataFusion

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE has_token(raw_json, '00056')
```

DuckDB

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE COALESCE(regexp_matches(translate(CASE WHEN json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR' THEN json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text') END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])00056([^a-z0-9]|$)'), FALSE)
```

<details><summary>BlockFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=250ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=41ns, expr_1_eval_time=42ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=4.79µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=667ns, agg_expr_0_evaluate_time=42ns, agg_expr_0_update_time=124ns, agg_expr_1_arguments_time=2.58µs, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=125ns, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=None, equality=[], query=Term("00056"), projection=[5], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=61.07 K, components_pruned=0, components_total=84, dict_bytes_read=66.63 K, did_bytes_read=0, for_delta_hits=0, inline_hits=2, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=2, primary_column_bytes_read=61.07 K, primary_key_bytes_read=0, pst_bytes_read=0, raw_json_bytes_read=61.07 K, roaring_hits=0, sequence_bytes_read=0, stripes_pruned=315, stripes_read=2, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>DirectFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=167ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=42ns, expr_1_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=3.42µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=416ns, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=2ns, agg_expr_1_arguments_time=1.83µs, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=126ns, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=None, equality=[], query=Term("00056"), projection=[5], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=61.07 K, components_pruned=0, components_total=84, dict_bytes_read=0, did_bytes_read=0, for_delta_hits=0, inline_hits=2, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=2, primary_column_bytes_read=61.07 K, primary_key_bytes_read=0, pst_bytes_read=0, raw_json_bytes_read=61.07 K, roaring_hits=0, sequence_bytes_read=0, stripes_pruned=315, stripes_read=2, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>PAX-no-inv EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=709ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=42ns, expr_1_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=11.62µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=1.25µs, agg_expr_0_evaluate_time=42ns, agg_expr_0_update_time=417ns, agg_expr_1_arguments_time=6.29µs, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=541ns, output_rows_skew=0%]
    FilterExec: has_token(raw_json@0, 00056), metrics=[output_rows=2, elapsed_compute=309.57ms, output_bytes=3.5 KB, output_batches=1, selectivity=0% (2/943.7 K)]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=None, equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=35.88 K, collection_bytes_read=0, column_bytes_read=491.6 M, components_pruned=0, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=317, primary_key_bytes_read=0, raw_json_bytes_read=491.6 M, sequence_bytes_read=0, stripes_pruned=0, stripes_read=317, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>DuckDB-2.0.1 EXPLAIN ANALYZE</summary>

```text
╭─ Summary ──────────╮
│ Total Time: 0.521s │
╰────────────────────╯
╭─ Projection ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections:                                                                                                                                                                                                                                                                                                                              │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))                                                                                                                                                                                                                                                                                           │
│ 1 row                                                                                                                                                                                                                                                                                                                                 0µs │
╰─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┰─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Ungrouped Aggregate ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┸─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)                                                                                                                                                                                                                                                                                             │
│ 1 row                                                                                                                                                                                                                                                                                                                                 0µs │
╰─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Projection ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections: #0                                                                                                                                                                                                                                                                                                                           │
│ 2 rows                                                                                                                                                                                                                                                                                                                                0µs │
╰─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Projection ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections: length(raw_json)                                                                                                                                                                                                                                                                                                             │
│ 2 rows                                                                                                                                                                                                                                                                                                                                0µs │
╰─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Table Scan ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky                                                                                                                                                                                                                                                                                               │
│ Type: Sequential Scan                                                                                                                                                                                                                                                                                                                     │
│ Projections: raw_json                                                                                                                                                                                                                                                                                                                     │
│ Filters:                                                                                                                                                                                                                                                                                                                                  │
│ COALESCE(regexp_matches(translate(CASE  WHEN ((json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR')) THEN (json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text')) ELSE NULL::VARCHAR END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])00056([^a-z0-9]|$)'), false) │
│ Row Groups Scanned: 11 / 11                                                                                                                                                                                                                                                                                                               │
│ 2 rows                                                                                                                                                                                                                                                                                                                            520.0ms │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
```

</details>

### FTQ2

DataFusion

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE has_token(raw_json, '000')
```

DuckDB

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE COALESCE(regexp_matches(translate(CASE WHEN json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR' THEN json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text') END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])000([^a-z0-9]|$)'), FALSE)
```

<details><summary>BlockFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=458ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=209ns, expr_1_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=55.08µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=4.83µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=1.68µs, agg_expr_1_arguments_time=33.79µs, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=1.27µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=None, equality=[], query=Term("000"), projection=[5], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=5.03 M, components_pruned=0, components_total=84, dict_bytes_read=64.67 K, did_bytes_read=0, for_delta_hits=16, inline_hits=39, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=151, primary_column_bytes_read=5.03 M, primary_key_bytes_read=0, pst_bytes_read=421, raw_json_bytes_read=5.03 M, roaring_hits=0, sequence_bytes_read=0, stripes_pruned=227, stripes_read=90, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>DirectFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=208ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=42ns, expr_1_eval_time=41ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=55.21µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=4.60µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=1.76µs, agg_expr_1_arguments_time=33.51µs, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=2.00µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=None, equality=[], query=Term("000"), projection=[5], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=5.03 M, components_pruned=0, components_total=84, dict_bytes_read=0, did_bytes_read=0, for_delta_hits=16, inline_hits=39, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=151, primary_column_bytes_read=5.03 M, primary_key_bytes_read=0, pst_bytes_read=421, raw_json_bytes_read=5.03 M, roaring_hits=0, sequence_bytes_read=0, stripes_pruned=227, stripes_read=90, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>PAX-no-inv EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=1.00µs, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=21.21µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=4.12µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=333ns, agg_expr_1_arguments_time=12.79µs, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=417ns, output_rows_skew=0%]
    FilterExec: has_token(raw_json@0, 000), metrics=[output_rows=164, elapsed_compute=309.04ms, output_bytes=150.9 KB, output_batches=1, selectivity=0.02% (164/943.7 K)]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=None, equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=35.88 K, collection_bytes_read=0, column_bytes_read=491.6 M, components_pruned=0, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=317, primary_key_bytes_read=0, raw_json_bytes_read=491.6 M, sequence_bytes_read=0, stripes_pruned=0, stripes_read=317, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>DuckDB-2.0.1 EXPLAIN ANALYZE</summary>

```text
╭─ Summary ──────────╮
│ Total Time: 0.523s │
╰────────────────────╯
╭─ Projection ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections:                                                                                                                                                                                                                                                                                                                            │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))                                                                                                                                                                                                                                                                                         │
│ 1 row                                                                                                                                                                                                                                                                                                                               0µs │
╰────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Ungrouped Aggregate ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)                                                                                                                                                                                                                                                                                           │
│ 1 row                                                                                                                                                                                                                                                                                                                               0µs │
╰────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Projection ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections: #0                                                                                                                                                                                                                                                                                                                         │
│ 164 rows                                                                                                                                                                                                                                                                                                                            0µs │
╰────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Projection ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections: length(raw_json)                                                                                                                                                                                                                                                                                                           │
│ 164 rows                                                                                                                                                                                                                                                                                                                            0µs │
╰────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Table Scan ───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky                                                                                                                                                                                                                                                                                             │
│ Type: Sequential Scan                                                                                                                                                                                                                                                                                                                   │
│ Projections: raw_json                                                                                                                                                                                                                                                                                                                   │
│ Filters:                                                                                                                                                                                                                                                                                                                                │
│ COALESCE(regexp_matches(translate(CASE  WHEN ((json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR')) THEN (json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text')) ELSE NULL::VARCHAR END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])000([^a-z0-9]|$)'), false) │
│ Row Groups Scanned: 11 / 11                                                                                                                                                                                                                                                                                                             │
│ 164 rows                                                                                                                                                                                                                                                                                                                        520.0ms │
╰─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
```

</details>

### FTQ3

DataFusion

```sql
SELECT COUNT(*) FROM bluesky WHERE has_token(raw_json, 'edit')
```

DuckDB

```sql
SELECT COUNT(*) FROM bluesky WHERE COALESCE(regexp_matches(translate(CASE WHEN json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR' THEN json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text') END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])edit([^a-z0-9]|$)'), FALSE)
```

<details><summary>BlockFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*)], metrics=[output_rows=1, elapsed_compute=291ns, output_bytes=8.0 B, output_batches=1, expr_0_eval_time=208ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1))], metrics=[output_rows=1, elapsed_compute=21.54µs, output_bytes=8.0 B, output_batches=1, agg_expr_0_arguments_time=7.72µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=2.87µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=None, equality=[], query=Term("edit"), projection=[], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=0, components_pruned=0, components_total=84, dict_bytes_read=91.30 K, did_bytes_read=0, for_delta_hits=31, inline_hits=16, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=0, primary_column_bytes_read=0, primary_key_bytes_read=0, pst_bytes_read=53.15 K, raw_json_bytes_read=0, roaring_hits=7, sequence_bytes_read=0, stripes_pruned=166, stripes_read=0, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>DirectFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*)], metrics=[output_rows=1, elapsed_compute=84ns, output_bytes=8.0 B, output_batches=1, expr_0_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1))], metrics=[output_rows=1, elapsed_compute=20.79µs, output_bytes=8.0 B, output_batches=1, agg_expr_0_arguments_time=6.81µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=2.67µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=None, equality=[], query=Term("edit"), projection=[], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=0, components_pruned=0, components_total=84, dict_bytes_read=0, did_bytes_read=0, for_delta_hits=31, inline_hits=16, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=0, primary_column_bytes_read=0, primary_key_bytes_read=0, pst_bytes_read=53.15 K, raw_json_bytes_read=0, roaring_hits=7, sequence_bytes_read=0, stripes_pruned=166, stripes_read=0, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>PAX-no-inv EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*)], metrics=[output_rows=1, elapsed_compute=791ns, output_bytes=8.0 B, output_batches=1, expr_0_eval_time=125ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1))], metrics=[output_rows=1, elapsed_compute=14.71µs, output_bytes=8.0 B, output_batches=1, agg_expr_0_arguments_time=7.29µs, agg_expr_0_evaluate_time=42ns, agg_expr_0_update_time=1.92µs, output_rows_skew=0%]
    FilterExec: has_token(raw_json@0, edit), projection=[], metrics=[output_rows=35.20 K, elapsed_compute=309.98ms, output_bytes=0.0 B, output_batches=5, selectivity=3.73% (35.20 K/943.7 K)]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=None, equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=35.88 K, collection_bytes_read=0, column_bytes_read=491.6 M, components_pruned=0, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=317, primary_key_bytes_read=0, raw_json_bytes_read=491.6 M, sequence_bytes_read=0, stripes_pruned=0, stripes_read=317, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>DuckDB-2.0.1 EXPLAIN ANALYZE</summary>

```text
╭─ Summary ──────────╮
│ Total Time: 0.527s │
╰────────────────────╯
╭─ Ungrouped Aggregate ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Aggregates: count_star()                                                                                                                                                                                                                                                                                                                 │
│ 1 row                                                                                                                                                                                                                                                                                                                                0µs │
╰─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Table Scan ────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky                                                                                                                                                                                                                                                                                              │
│ Type: Sequential Scan                                                                                                                                                                                                                                                                                                                    │
│ Filters:                                                                                                                                                                                                                                                                                                                                 │
│ COALESCE(regexp_matches(translate(CASE  WHEN ((json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR')) THEN (json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text')) ELSE NULL::VARCHAR END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])edit([^a-z0-9]|$)'), false) │
│ Row Groups Scanned: 11 / 11                                                                                                                                                                                                                                                                                                              │
│ 35,195 rows                                                                                                                                                                                                                                                                                                                      530.0ms │
╰──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
```

</details>

### FTQ4

DataFusion

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE has_token(raw_json, 'edit') AND has_token(raw_json, '100')
```

DuckDB

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE COALESCE(regexp_matches(translate(CASE WHEN json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR' THEN json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text') END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])edit([^a-z0-9]|$)'), FALSE) AND COALESCE(regexp_matches(translate(CASE WHEN json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR' THEN json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text') END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])100([^a-z0-9]|$)'), FALSE)
```

<details><summary>BlockFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=250ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=42ns, expr_1_eval_time=42ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=36.08µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=3.25µs, agg_expr_0_evaluate_time=42ns, agg_expr_0_update_time=787ns, agg_expr_1_arguments_time=22.25µs, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=1.07µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=None, equality=[], query=All(["edit", "100"]), projection=[5], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=3.96 M, components_pruned=0, components_total=84, dict_bytes_read=142.4 K, did_bytes_read=0, for_delta_hits=65, inline_hits=28, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=108, primary_column_bytes_read=3.96 M, primary_key_bytes_read=0, pst_bytes_read=54.04 K, raw_json_bytes_read=3.96 M, roaring_hits=7, sequence_bytes_read=0, stripes_pruned=262, stripes_read=55, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>DirectFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=166ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=42ns, expr_1_eval_time=1ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=36.67µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=3.21µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=1.32µs, agg_expr_1_arguments_time=22.41µs, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=1.24µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=None, equality=[], query=All(["edit", "100"]), projection=[5], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=3.96 M, components_pruned=0, components_total=84, dict_bytes_read=0, did_bytes_read=0, for_delta_hits=65, inline_hits=28, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=108, primary_column_bytes_read=3.96 M, primary_key_bytes_read=0, pst_bytes_read=54.04 K, raw_json_bytes_read=3.96 M, roaring_hits=7, sequence_bytes_read=0, stripes_pruned=262, stripes_read=55, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>PAX-no-inv EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=1.12µs, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=41ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=19.33µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=2.17µs, agg_expr_0_evaluate_time=42ns, agg_expr_0_update_time=417ns, agg_expr_1_arguments_time=12.58µs, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=417ns, output_rows_skew=0%]
    FilterExec: has_token(raw_json@0, edit) AND has_token(raw_json@0, 100), metrics=[output_rows=134, elapsed_compute=348.23ms, output_bytes=149.1 KB, output_batches=1, selectivity=0.01% (134/943.7 K)]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=None, equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=35.88 K, collection_bytes_read=0, column_bytes_read=491.6 M, components_pruned=0, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=317, primary_key_bytes_read=0, raw_json_bytes_read=491.6 M, sequence_bytes_read=0, stripes_pruned=0, stripes_read=317, stripes_total=317, time_us_bytes_read=0]
```

</details>

<details><summary>DuckDB-2.0.1 EXPLAIN ANALYZE</summary>

```text
╭─ Summary ──────────╮
│ Total Time: 0.604s │
╰────────────────────╯
╭─ Projection ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections:                                                                                                                                                                                                                                                                                                                                                                                                 │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))                                                                                                                                                                                                                                                                                                                                                              │
│ 1 row                                                                                                                                                                                                                                                                                                                                                                                                    0µs │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Ungrouped Aggregate ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)                                                                                                                                                                                                                                                                                                                                                                │
│ 1 row                                                                                                                                                                                                                                                                                                                                                                                                    0µs │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Projection ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections: #0                                                                                                                                                                                                                                                                                                                                                                                              │
│ 134 rows                                                                                                                                                                                                                                                                                                                                                                                                 0µs │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Projection ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections: length(raw_json)                                                                                                                                                                                                                                                                                                                                                                                │
│ 134 rows                                                                                                                                                                                                                                                                                                                                                                                                 0µs │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Filter ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Expression:                                                                                                                                                                                                                                                                                                                                                                                                  │
│ COALESCE(regexp_matches(translate(CASE WHEN ((json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR')) THEN (json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text')) ELSE NULL::VARCHAR END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])edit([^a-z0-9]|$)'), false) AND COALESCE(regexp_matches(translate(CASE WHEN                      │
│ ((json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR')) THEN (json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text')) ELSE NULL::VARCHAR END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])100([^a-z0-9]|$)'), false)                                                                                                                   │
│ 134 rows                                                                                                                                                                                                                                                                                                                                                                                             510.0ms │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Table Scan ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky                                                                                                                                                                                                                                                                                                                                                                  │
│ Type: Sequential Scan                                                                                                                                                                                                                                                                                                                                                                                        │
│ Projections: raw_json                                                                                                                                                                                                                                                                                                                                                                                        │
│ Row Groups Scanned: 11 / 11                                                                                                                                                                                                                                                                                                                                                                                  │
│ 943,687 rows                                                                                                                                                                                                                                                                                                                                                                                          90.0ms │
╰──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
```

</details>

### FTQ5

DataFusion

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE (has_token(raw_json, '000') OR has_token(raw_json, '100')) AND time_us >= 1732207132789926
```

DuckDB

```sql
SELECT COUNT(*), AVG(LENGTH(raw_json)) FROM bluesky WHERE (COALESCE(regexp_matches(translate(CASE WHEN json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR' THEN json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text') END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])000([^a-z0-9]|$)'), FALSE) OR COALESCE(regexp_matches(translate(CASE WHEN json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR' THEN json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text') END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])100([^a-z0-9]|$)'), FALSE)) AND time_us >= 1732207132789926
```

<details><summary>BlockFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=208ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=1ns, expr_1_eval_time=42ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=41.08µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=3.50µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=963ns, agg_expr_1_arguments_time=25.42µs, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=1.21µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=Some(TimeBounds { min: Some(1732207132789926), max: None }), equality=[], query=Any(["000", "100"]), projection=[5], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=8.90 M, components_pruned=47, components_total=84, dict_bytes_read=64.96 K, did_bytes_read=0, for_delta_hits=42, inline_hits=23, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=249, primary_column_bytes_read=8.90 M, primary_key_bytes_read=0, pst_bytes_read=1.14 K, raw_json_bytes_read=6.07 M, roaring_hits=0, sequence_bytes_read=0, stripes_pruned=252, stripes_read=96, stripes_total=317, time_us_bytes_read=2.83 M]
```

</details>

<details><summary>DirectFst-Hybrid3Tier EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=125ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=1ns, expr_1_eval_time=42ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=40.05µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=3.71µs, agg_expr_0_evaluate_time=1ns, agg_expr_0_update_time=1.08µs, agg_expr_1_arguments_time=25.04µs, agg_expr_1_evaluate_time=42ns, agg_expr_1_update_time=1.24µs, output_rows_skew=0%]
    CooperativeExec, metrics=[]
      BlueskyInvertedIndexExec: time_us=Some(TimeBounds { min: Some(1732207132789926), max: None }), equality=[], query=Any(["000", "100"]), projection=[5], metrics=[bitmap_entries_skipped=0, bitmap_rows_filtered=0, collection_bytes_read=0, column_bytes_read=8.90 M, components_pruned=47, components_total=84, dict_bytes_read=0, did_bytes_read=0, for_delta_hits=42, inline_hits=23, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=249, primary_column_bytes_read=8.90 M, primary_key_bytes_read=0, pst_bytes_read=1.14 K, raw_json_bytes_read=6.07 M, roaring_hits=0, sequence_bytes_read=0, stripes_pruned=252, stripes_read=96, stripes_total=317, time_us_bytes_read=2.83 M]
```

</details>

<details><summary>PAX-no-inv EXPLAIN ANALYZE</summary>

```text
ProjectionExec: expr=[count(Int64(1))@0 as count(*), avg(length(bluesky.raw_json))@1 as avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=958ns, output_bytes=16.0 B, output_batches=1, expr_0_eval_time=125ns, expr_1_eval_time=42ns]
  AggregateExec: mode=Single, gby=[], aggr=[count(Int64(1)), avg(length(bluesky.raw_json))], metrics=[output_rows=1, elapsed_compute=19.58µs, output_bytes=16.0 B, output_batches=1, agg_expr_0_arguments_time=1.83µs, agg_expr_0_evaluate_time=42ns, agg_expr_0_update_time=333ns, agg_expr_1_arguments_time=13.88µs, agg_expr_1_evaluate_time=1ns, agg_expr_1_update_time=750ns, output_rows_skew=0%]
    FilterExec: has_token(raw_json@0, 000) OR has_token(raw_json@0, 100), metrics=[output_rows=209, elapsed_compute=81.02ms, output_bytes=224.5 KB, output_batches=1, selectivity=0.3% (209/69.15 K)]
      CooperativeExec, metrics=[]
        BlueskyColumnarScanExec: time_us=Some(TimeBounds { min: Some(1732207132789926), max: None }), equality=[], zone_map=true, bitmap=true, fill_cache=false, metrics=[bitmap_entries_skipped=2.49 K, collection_bytes_read=0, column_bytes_read=51.35 M, components_pruned=47, components_total=84, did_bytes_read=0, kind_bytes_read=0, operation_bytes_read=0, primary_block_reads=259, primary_key_bytes_read=0, raw_json_bytes_read=47.91 M, sequence_bytes_read=0, stripes_pruned=186, stripes_read=131, stripes_total=317, time_us_bytes_read=3.44 M]
```

</details>

<details><summary>DuckDB-2.0.1 EXPLAIN ANALYZE</summary>

```text
╭─ Summary ──────────╮
│ Total Time: 0.221s │
╰────────────────────╯
╭─ Projection ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections:                                                                                                                                                                                                                                                                                                                                                                                                 │
│ #0, "/"(CAST(#1 AS DOUBLE), CAST(#0 AS DOUBLE))                                                                                                                                                                                                                                                                                                                                                              │
│ 1 row                                                                                                                                                                                                                                                                                                                                                                                                    0µs │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Ungrouped Aggregate ─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Aggregates: count_star(), sum_no_overflow(#0)                                                                                                                                                                                                                                                                                                                                                                │
│ 1 row                                                                                                                                                                                                                                                                                                                                                                                                    0µs │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Projection ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections: #0                                                                                                                                                                                                                                                                                                                                                                                              │
│ 209 rows                                                                                                                                                                                                                                                                                                                                                                                                 0µs │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Projection ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Projections: length(raw_json)                                                                                                                                                                                                                                                                                                                                                                                │
│ 209 rows                                                                                                                                                                                                                                                                                                                                                                                                 0µs │
╰───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┒┎─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
╭─ Table Scan ──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┚┖─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╮
│ Table: "duckdb-indexed-single".main.bluesky                                                                                                                                                                                                                                                                                                                                                                  │
│ Type: Sequential Scan                                                                                                                                                                                                                                                                                                                                                                                        │
│ Projections: raw_json                                                                                                                                                                                                                                                                                                                                                                                        │
│ Filters:                                                                                                                                                                                                                                                                                                                                                                                                     │
│ COALESCE(regexp_matches(translate(CASE WHEN ((json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR')) THEN (json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text')) ELSE NULL::VARCHAR END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])000([^a-z0-9]|$)'), false) OR COALESCE(regexp_matches(translate(CASE WHEN                        │
│ ((json_type(TRY_CAST(raw_json AS JSON), '$.commit.record.text') = 'VARCHAR')) THEN (json_extract_string(TRY_CAST(raw_json AS JSON), '$.commit.record.text')) ELSE NULL::VARCHAR END, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '(^|[^a-z0-9])100([^a-z0-9]|$)'), false), time_us >= 1732207132789926                                                                                      │
│ Row Groups Scanned: 3 / 11                                                                                                                                                                                                                                                                                                                                                                                   │
│ 209 rows                                                                                                                                                                                                                                                                                                                                                                                             220.0ms │
╰──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────╯
```

</details>

## Reproduction

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-jsonbench
target/release/lsm-jsonbench run-inverted bench-data/jsonbench-run
uv run --no-project --with duckdb==2.0.1 python scripts/run_duckdb_inverted.py bench-data/jsonbench-run
```

The cached run must contain the settled `lsm-htap-single` and `duckdb-indexed-single.duckdb` from the original native and churn CSV replay. Stage 4 copies the Rust snapshot and opens the DuckDB snapshot read-only. Use a fresh output directory for a rerun and pass the same path as `--work-dir` to the DuckDB script.
