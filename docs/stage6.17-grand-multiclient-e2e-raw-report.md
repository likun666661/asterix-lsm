# Stage 6.17 grand multi-client E2E raw report

Measured on Darwin 25.5.0 (arm64, 10 logical CPUs) across 8,400,396 settled live documents. The Bluesky source has one million input events and 943,687 live documents after replay.

## Measurement and parity

Workspace tests ran concurrently with some Rust live measurements in this run.

- Suites A and C use one durable writer and rotating readers. A releases 64 ordered 1,000-operation batches across ten seconds (500 updates, 375 inserts, 125 deletes per batch). C releases 40 across five seconds (150 updates, 800 chronological appends, 50 deletes). Each writer starts a due batch as soon as its previous commit completes. Writers drain the same full stream before verification. Throughput and percentiles count completions inside the window. The offered load caps the timed write rate at 6,400 and 8,000 ops/s respectively.
- ASTRSC05 reads pin one MOW generation. Tantivy pins a searcher after writer commit and reader reload, and derives the generation from the live count. DuckDB pins the generation and completes the query in a reader transaction on its own one-thread cursor. Its reported latency includes transaction and generation lookup overhead. Every observed live answer matches the independent replay ledger, including reads that finish past the deadline. Every reopened store matches the final live count and ordered query answers.
- ASTRSC05 flushes at 8,000 operations with a compaction trigger of four L0 runs. The DataFusion plans reuse physical plans with execution state reset per request and use JSONPath pushdown. SQ1 and BQ1 use dictionary columns. The live RQ1 plan uses HashJoinExec in DataFusion and Hash Join in both DuckDB layouts. Tantivy A2 is N/A (no SQL HASH JOIN).
- DuckDB uses a 256 MiB automatic checkpoint threshold and an explicit checkpoint at the end of each replay. Each batch retains its own durable transactional commit.
- Suite B uses warm five-second windows with one execution thread per client. All DataFusion and DuckDB samples return the same ordered rows. RQ1 and RQ4 are hash joins, RQ2 ranks the three most recent events per collection, and RQ3 ranks high-volume client IPs. The CSV gives scaling relative to the same engine's one-client QPS.
- The log queries use the settled one-hour HTTP and seven-day BGL lower bounds so chronologically appended records enter the recent aggregates. Each live writer uses fresh storage in its Stage 6.17 results directory. The runner removes its disposable database copies after verification. Latencies are nearest-rank percentiles in milliseconds.

## Suite A · Bluesky live HTAP

| Mix | Readers | Engine | Read QPS | Read p95 ms | Write ops/s | Timed commits | Verified reads | Final docs |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| A1 | 4 | ASTRSC05-15K-MOW | 538.0 | 24.91 | 6,400 | 64 | 5,384 | 959,687 |
| A1 | 4 | ASTRSC05-15K-MOW-DataFusionPrepared | 256.1 | 25.28 | 6,400 | 64 | 2,565 | 959,687 |
| A1 | 4 | DuckDB-2.0.1-JSON | 9.6 | 616.85 | 6,300 | 63 | 100 | 959,687 |
| A1 | 4 | DuckDB-2.0.1-Struct | 44.5 | 416.70 | 2,300 | 23 | 449 | 959,687 |
| A1 | 4 | Tantivy-0.27.0-JSON-MultiSeg | 57.3 | 336.21 | 900 | 9 | 577 | 959,687 |
| A1 | 8 | ASTRSC05-15K-MOW | 971.1 | 30.55 | 6,400 | 64 | 9,719 | 959,687 |
| A1 | 8 | ASTRSC05-15K-MOW-DataFusionPrepared | 353.2 | 41.24 | 6,300 | 63 | 3,540 | 959,687 |
| A1 | 8 | DuckDB-2.0.1-JSON | 12.7 | 906.51 | 4,200 | 42 | 135 | 959,687 |
| A1 | 8 | DuckDB-2.0.1-Struct | 70.0 | 481.12 | 1,900 | 19 | 708 | 959,687 |
| A1 | 8 | Tantivy-0.27.0-JSON-MultiSeg | 61.9 | 638.59 | 1,300 | 13 | 627 | 959,687 |
| A2 | 4 | ASTRSC05-15K-MOW-DataFusionPrepared | 266.9 | 25.60 | 6,400 | 64 | 2,673 | 959,687 |
| A2 | 4 | DuckDB-2.0.1-JSON | 9.9 | 604.24 | 6,300 | 63 | 103 | 959,687 |
| A2 | 4 | DuckDB-2.0.1-Struct | 49.3 | 414.85 | 2,200 | 22 | 497 | 959,687 |

## Suite C · Observability live HTAP

| Mix | Readers | Engine | Read QPS | Read p95 ms | Write ops/s | Timed commits | Verified reads | Final docs |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| bgl | 4 | ASTRSC05-15K-MOW | 374.6 | 19.48 | 8,000 | 40 | 1,877 | 4,777,963 |
| bgl | 4 | ASTRSC05-15K-MOW-DataFusionPrepared | 151.6 | 58.86 | 8,000 | 40 | 762 | 4,777,963 |
| bgl | 4 | DuckDB-2.0.1-JSON | 6.4 | 664.59 | 8,000 | 40 | 36 | 4,777,963 |
| bgl | 4 | DuckDB-2.0.1-Struct | 77.8 | 180.63 | 3,000 | 15 | 393 | 4,777,963 |
| bgl | 4 | Tantivy-0.27.0-JSON-MultiSeg | 627.6 | 27.32 | 1,200 | 6 | 3,142 | 4,777,963 |
| http_logs | 4 | ASTRSC05-15K-MOW | 170.4 | 70.30 | 8,000 | 40 | 856 | 2,738,746 |
| http_logs | 4 | ASTRSC05-15K-MOW-DataFusionPrepared | 126.0 | 93.49 | 8,000 | 40 | 634 | 2,738,746 |
| http_logs | 4 | DuckDB-2.0.1-JSON | 9.2 | 599.47 | 8,000 | 40 | 50 | 2,738,746 |
| http_logs | 4 | DuckDB-2.0.1-Struct | 254.2 | 47.63 | 3,400 | 17 | 1,275 | 2,738,746 |
| http_logs | 4 | Tantivy-0.27.0-JSON-MultiSeg | 173.2 | 70.42 | 1,800 | 9 | 870 | 2,738,746 |

## Suite B · Concurrent relational serving

| Corpus | Query | Engine | 1-client QPS | 4-client QPS | 8-client QPS |
|---|---|---|---:|---:|---:|
| bluesky | RQ1 | DataFusion-56-Prepared | 190.6 | 520.4 | 677.8 |
| bluesky | RQ1 | DuckDB-2.0.1-Struct | 152.8 | 351.6 | 804.4 |
| bluesky | RQ1 | DuckDB-2.0.1-JSON | 3.4 | 10.4 | 11.0 |
| bluesky | RQ2 | DataFusion-56-Prepared | 2.6 | 5.4 | 8.0 |
| bluesky | RQ2 | DuckDB-2.0.1-Struct | 2.6 | 8.8 | 11.2 |
| bluesky | RQ2 | DuckDB-2.0.1-JSON | 1.0 | 2.4 | 3.2 |
| http_logs | RQ3 | DataFusion-56-Prepared | 8.6 | 29.8 | 52.2 |
| http_logs | RQ3 | DuckDB-2.0.1-Struct | 95.0 | 334.8 | 480.4 |
| http_logs | RQ3 | DuckDB-2.0.1-JSON | 2.0 | 7.2 | 8.0 |
| bgl | RQ4 | DataFusion-56-Prepared | 1.6 | 5.0 | 7.8 |
| bgl | RQ4 | DuckDB-2.0.1-Struct | 26.6 | 92.8 | 128.8 |
| bgl | RQ4 | DuckDB-2.0.1-JSON | 1.0 | 2.4 | 3.2 |

## Live execution details

Writer finish is measured from the common start through the final commit. Peak DuckDB overlap counts simultaneous in-flight reader transactions. Client-visible conflicts are excluded from completed reads and counted here.

| Mix | Readers | Engine | Total commits | Writer finish s | Flushes / compactions | Peak DuckDB reader overlap | Reader conflicts | Timed reads by query |
|---|---:|---|---:|---:|---|---:|---:|---|
| A1 | 4 | ASTRSC05-15K-MOW | 64 | 9.95 | 8 / 2 | — | — | SQ1 1075, SQ3 1076, SQ6 1077, SQ7 1078, SQ8 1074 |
| A1 | 4 | ASTRSC05-15K-MOW-DataFusionPrepared | 64 | 9.93 | 8 / 2 | — | — | SQ1 513, SQ3 512, SQ6 512, SQ7 512, SQ8 512 |
| A1 | 4 | Tantivy-0.27.0-JSON-MultiSeg | 64 | 61.58 | — | — | — | SQ1 114, SQ3 115, SQ6 115, SQ7 116, SQ8 113 |
| A1 | 8 | ASTRSC05-15K-MOW | 64 | 9.97 | 8 / 2 | — | — | SQ1 1941, SQ3 1943, SQ6 1943, SQ7 1944, SQ8 1940 |
| A1 | 8 | ASTRSC05-15K-MOW-DataFusionPrepared | 64 | 10.01 | 8 / 2 | — | — | SQ1 706, SQ3 706, SQ6 708, SQ7 708, SQ8 704 |
| A1 | 8 | Tantivy-0.27.0-JSON-MultiSeg | 64 | 40.17 | — | — | — | SQ1 122, SQ3 124, SQ6 126, SQ7 127, SQ8 120 |
| A2 | 4 | ASTRSC05-15K-MOW-DataFusionPrepared | 64 | 9.93 | 8 / 2 | — | — | SQ1 444, SQ3 445, SQ6 445, SQ7 445, SQ8 445, RQ1 445 |
| http_logs | 4 | ASTRSC05-15K-MOW | 40 | 4.95 | 5 / 1 | — | — | HQ1 283, HQ3 284, HQ4 285 |
| http_logs | 4 | ASTRSC05-15K-MOW-DataFusionPrepared | 40 | 4.93 | 5 / 1 | — | — | HQ1 209, HQ3 210, HQ4 211 |
| http_logs | 4 | Tantivy-0.27.0-JSON-MultiSeg | 40 | 14.40 | — | — | — | HQ1 288, HQ3 289, HQ4 289 |
| bgl | 4 | ASTRSC05-15K-MOW | 40 | 4.93 | 5 / 1 | — | — | BQ1 624, BQ3 625, BQ4 624 |
| bgl | 4 | ASTRSC05-15K-MOW-DataFusionPrepared | 40 | 4.93 | 5 / 1 | — | — | BQ1 253, BQ3 254, BQ4 251 |
| bgl | 4 | Tantivy-0.27.0-JSON-MultiSeg | 40 | 28.08 | — | — | — | BQ1 1045, BQ3 1046, BQ4 1047 |
| A1 | 4 | DuckDB-2.0.1-Struct | 64 | 19.58 | — | 4 | 0 | SQ1 89, SQ3 90, SQ6 90, SQ7 88, SQ8 88 |
| A1 | 8 | DuckDB-2.0.1-Struct | 64 | 22.31 | — | 8 | 0 | SQ1 140, SQ3 142, SQ6 143, SQ7 137, SQ8 138 |
| A2 | 4 | DuckDB-2.0.1-Struct | 64 | 22.48 | — | 4 | 0 | SQ1 82, SQ3 83, SQ6 83, SQ7 82, SQ8 82, RQ1 81 |
| http_logs | 4 | DuckDB-2.0.1-Struct | 40 | 8.64 | — | 4 | 0 | HQ1 423, HQ3 424, HQ4 424 |
| bgl | 4 | DuckDB-2.0.1-Struct | 40 | 10.72 | — | 4 | 0 | BQ1 129, BQ3 130, BQ4 130 |
| A1 | 4 | DuckDB-2.0.1-JSON | 64 | 10.10 | — | 4 | 0 | SQ1 19, SQ3 19, SQ6 19, SQ7 20, SQ8 19 |
| A1 | 8 | DuckDB-2.0.1-JSON | 64 | 12.81 | — | 8 | 0 | SQ1 26, SQ3 26, SQ6 26, SQ7 24, SQ8 25 |
| A2 | 4 | DuckDB-2.0.1-JSON | 64 | 10.01 | — | 4 | 0 | SQ1 17, SQ3 17, SQ6 17, SQ7 16, SQ8 16, RQ1 16 |
| http_logs | 4 | DuckDB-2.0.1-JSON | 40 | 4.97 | — | 4 | 0 | HQ1 16, HQ3 15, HQ4 15 |
| bgl | 4 | DuckDB-2.0.1-JSON | 40 | 4.99 | — | 4 | 0 | BQ1 11, BQ3 11, BQ4 10 |

## Reproduction

```sh
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage617 bench-data/jsonbench-run bench-data/stage6-work
uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_17_e2e.py
```

[Suite A CSV](stage6.17-live-htap-scaling.csv) · [Suite B CSV](stage6.17-relational-concurrent-qps.csv) · [Suite C CSV](stage6.17-multicorpus-live-htap.csv)
