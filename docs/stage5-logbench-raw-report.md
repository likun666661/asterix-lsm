# Stage 5 full-scale log benchmark

All **7,456,709** archive rows were used. All **1,008** timed query results matched the Rust source-scan oracle. Verification covered every count, every requested integer sum and every group bucket.

## Corpus and host

| Corpus | Rows | Timestamp bounds (Unix seconds) | Unique terms | Postings | Terms with global df ≤ 2 |
|---|---:|---:|---:|---:|---:|
| bgl | 4,747,963 | 1117838570–1136390405 | 427,568 | 29,414,997 | 77.13% |
| http_logs | 2,708,746 | 893964617–894225595 | 2,929 | 17,939,951 | 26.94% |

Host OS and architecture were macOS-26.5.1-arm64-arm-64bit-Mach-O.

The host has an Apple M5 CPU and 32 GiB RAM.

The pre-run host snapshot was recorded at 2026-12-08T13:43:42+08:00. The last CPU sample was 13.72% user, 7.59% sys, 78.67% idle.

- BGL.zip SHA-256 d67fd82a711aea0157a9b83175892c6ee60e384a2ddf5bc51f39118453816da8.
- documents-181998.json.bz2 SHA-256 c791a8b86b4017fc3ca59ca0f4a858459e955795eb3973cb93725601a903535d.

## Ingestion

| Corpus | Engine | Phase | Rows | Commits | Online rows/s | Settled rows/s | Commit p50 / p99 (ms) |
|---|---|---|---:|---:|---:|---:|---:|
| bgl | asterix-lsm-BlockFst | bulk | 4,697,963 | 1 | 117,652 | 108,266 | — |
| bgl | Tantivy-MultiSeg | bulk | 4,697,963 | 1 | 1,049,097 | 1,048,963 | — |
| bgl | DuckDB-2.0.1 | bulk | 4,697,963 | 1 | 6,175,878 | 6,168,420 | — |
| bgl | asterix-lsm-BlockFst | streaming | 50,000 | 50 | 235,819 | 172,424 | 4.014 / 10.982 |
| bgl | Tantivy-MultiSeg | streaming | 50,000 | 50 | 14,071 | 14,070 | 61.982 / 126.308 |
| bgl | DuckDB-2.0.1 | streaming | 50,000 | 50 | 2,153,919 | 1,347,213 | 0.440 / 1.270 |
| http_logs | asterix-lsm-BlockFst | bulk | 2,708,746 | 1 | 152,656 | 152,642 | — |
| http_logs | Tantivy-MultiSeg | bulk | 2,708,746 | 1 | 1,252,881 | 1,252,856 | — |
| http_logs | DuckDB-2.0.1 | bulk | 2,708,746 | 1 | 7,235,606 | 7,217,180 | — |

## Settled footprint

| Corpus | Engine | Components | Total MiB | Index MiB | Bytes/row | Force merge (ms) |
|---|---|---:|---:|---:|---:|---:|
| bgl | asterix-lsm-BlockFst | 78 | 250.07 | 25.42 | 55.23 | — |
| bgl | asterix-lsm-DirectFst | 78 | 249.95 | 25.30 | 55.20 | — |
| bgl | Tantivy-MultiSeg | 12 | 90.18 | 19.02 | 19.92 | — |
| bgl | Tantivy-1Seg | 1 | 90.35 | 19.19 | 19.95 | 813.9 |
| bgl | DuckDB-2.0.1 | 39 | 51.01 | 0.00 | 11.27 | — |
| http_logs | asterix-lsm-BlockFst | 28 | 183.15 | 11.88 | 70.90 | — |
| http_logs | asterix-lsm-DirectFst | 28 | 183.22 | 11.95 | 70.93 | — |
| http_logs | Tantivy-MultiSeg | 2 | 73.09 | 9.88 | 28.30 | — |
| http_logs | Tantivy-1Seg | 1 | 73.07 | 9.86 | 28.29 | 522.0 |
| http_logs | DuckDB-2.0.1 | 23 | 21.76 | 0.00 | 8.42 | — |

## BGL inverted codec ablation

| Dictionary | Posting policy | FST bytes | Dictionary block bytes | Posting bytes | Total .inv bytes | Bits/posting |
|---|---|---:|---:|---:|---:|---:|
| DirectFst | PureRoaring | 4,036,030 | 0 | 50,227,203 | 55,662,576 | 15.139 |
| DirectFst | InlineRoaring | 10,448,487 | 0 | 19,392,439 | 30,093,192 | 8.184 |
| DirectFst | Hybrid3Tier | 10,429,565 | 0 | 15,844,302 | 26,525,750 | 7.214 |
| BlockFst | PureRoaring | 97,338 | 9,970,794 | 50,227,203 | 61,716,211 | 16.785 |
| BlockFst | InlineRoaring | 97,450 | 10,439,903 | 19,392,439 | 30,203,592 | 8.214 |
| BlockFst | Hybrid3Tier | 97,450 | 10,436,300 | 15,844,302 | 26,651,469 | 7.248 |

## Query oracle

| Query | Exact rows | Exact integer sum | Groups |
|---|---:|---:|---|
| BGL1 | 2 | 70 | — |
| BGL2 | 220 | 7,480 | — |
| BGL3 | 34,214 | 2,259,896 | — |
| BGL4 | 35,745 | 2,346,202 | — |
| BGL5 | 28,522 | 1,141,854 | — |
| BGL6 | 2,977 | 246,028 | — |
| BGL7 | 4,832 | — | ERROR 23, FATAL 1,173, INFO 3,535, Kill 3, SEVERE 23, WARNING 75 |
| HTTP1 | 2 | 13,548 | — |
| HTTP2 | 498 | 413,934 | — |
| HTTP3 | 149,354 | 521,407,501 | — |
| HTTP4 | 762 | 214,320 | — |
| HTTP5 | 1,741 | 5,254,367 | — |
| HTTP6 | 2,708,746 | 21,844,813,733 | 200 2,372,504 / 21,135,853,991, 206 4,778 / 704,111,293, 302 103 / 23,078, 304 327,865 / 3,755,730, 400 28 / 129,010, 404 3,428 / 928,431, 500 40 / 12,200 |

## Query latency medians

Each cell shows cold / warm median milliseconds over three serial pairs. The query CSV contains the individual samples and group results.

| Query | Mode | BlockFst Rust | BlockFst SQL | DirectFst Rust | DirectFst SQL | Tantivy MultiSeg | Tantivy 1Seg | DuckDB SQL |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| BGL1 | count-only | 0.124 / 0.121 | 0.393 / 0.261 | 0.057 / 0.037 | 0.214 / 0.232 | 0.013 / 0.0013 | 0.0032 / 0.0003 | 135.246 / 111.165 |
| BGL1 | payload-agg | 0.186 / 0.147 | 0.348 / 0.286 | 0.072 / 0.041 | 0.208 / 0.176 | 0.022 / 0.0025 | 0.016 / 0.0018 | 87.896 / 80.922 |
| BGL2 | count-only | 0.135 / 0.133 | 0.239 / 0.234 | 0.046 / 0.045 | 0.139 / 0.140 | 0.010 / 0.0010 | 0.0055 / 0.0005 | 85.359 / 85.763 |
| BGL2 | payload-agg | 0.735 / 0.179 | 0.931 / 0.424 | 0.785 / 0.122 | 0.868 / 0.296 | 0.293 / 0.080 | 0.317 / 0.089 | 83.295 / 80.970 |
| BGL3 | count-only | 0.496 / 0.492 | 0.779 / 0.691 | 0.392 / 0.389 | 0.569 / 0.561 | 0.010 / 0.0011 | 0.0030 / 0.0003 | 93.809 / 91.833 |
| BGL3 | payload-agg | 10.275 / 2.050 | 10.943 / 2.699 | 10.457 / 1.988 | 10.646 / 2.663 | 17.083 / 16.549 | 19.694 / 17.983 | 100.850 / 103.420 |
| BGL4 | count-only | 0.821 / 0.788 | 1.004 / 1.010 | 0.591 / 0.566 | 0.749 / 0.747 | 0.142 / 0.108 | 0.122 / 0.103 | 82.441 / 72.733 |
| BGL4 | payload-agg | 11.432 / 2.548 | 11.750 / 3.150 | 13.400 / 2.781 | 11.796 / 2.926 | 19.418 / 17.932 | 19.323 / 18.600 | 80.673 / 73.347 |
| BGL5 | count-only | 0.716 / 0.579 | 0.881 / 0.735 | 0.680 / 0.500 | 0.773 / 0.665 | 0.354 / 0.306 | 0.315 / 0.261 | 28.838 / 26.988 |
| BGL5 | payload-agg | 5.100 / 1.394 | 5.487 / 1.853 | 4.645 / 1.204 | 4.831 / 1.616 | 12.118 / 11.575 | 12.312 / 12.023 | 28.776 / 28.053 |
| BGL6 | count-only | 0.113 / 0.103 | 0.230 / 0.219 | 0.108 / 0.106 | 0.209 / 0.198 | 0.098 / 0.074 | 5.419 / 5.068 | 1.130 / 0.818 |
| BGL6 | payload-agg | 0.215 / 0.159 | 0.395 / 0.314 | 0.255 / 0.169 | 0.356 / 0.298 | 0.832 / 0.646 | 6.390 / 6.139 | 1.177 / 0.901 |
| BGL7 | group-by | 0.113 / 0.112 | 0.193 / 0.205 | 0.118 / 0.112 | 0.169 / 0.159 | 0.200 / 0.184 | 5.332 / 5.185 | 0.458 / 0.234 |
| HTTP1 | count-only | 0.056 / 0.053 | 0.207 / 0.161 | 0.019 / 0.016 | 0.122 / 0.118 | 0.0027 / 0.0003 | 0.0017 / 0.0003 | 10.120 / 9.417 |
| HTTP1 | metric-agg | 0.066 / 0.058 | 0.221 / 0.229 | 0.021 / 0.016 | 0.138 / 0.129 | 0.070 / 0.056 | 0.062 / 0.057 | 10.000 / 9.333 |
| HTTP2 | count-only | 0.144 / 0.137 | 0.325 / 0.296 | 0.084 / 0.083 | 0.229 / 0.226 | 0.0023 / 0.0003 | 0.0017 / 0.0003 | 8.516 / 8.061 |
| HTTP2 | metric-agg | 1.359 / 0.180 | 1.316 / 0.476 | 1.195 / 0.129 | 1.207 / 0.385 | 0.158 / 0.057 | 0.162 / 0.056 | 9.723 / 8.417 |
| HTTP3 | count-only | 0.748 / 0.759 | 0.986 / 0.981 | 0.716 / 0.706 | 0.936 / 0.948 | 0.0024 / 0.0003 | 0.0013 / 0.0003 | 23.737 / 23.014 |
| HTTP3 | metric-agg | 3.619 / 1.490 | 3.556 / 1.769 | 3.161 / 1.378 | 3.105 / 1.665 | 0.955 / 0.722 | 1.024 / 0.766 | 24.958 / 24.347 |
| HTTP4 | count-only | 14.165 / 12.646 | 14.215 / 11.825 | 20.588 / 13.219 | 13.498 / 11.815 | 4.723 / 4.737 | 4.831 / 4.737 | 5.663 / 4.729 |
| HTTP4 | metric-agg | 19.454 / 12.365 | 18.843 / 14.573 | 15.588 / 12.249 | 17.588 / 13.853 | 3.356 / 3.255 | 3.419 / 3.177 | 6.531 / 5.135 |
| HTTP5 | count-only | 0.030 / 0.027 | 0.180 / 0.140 | 0.029 / 0.030 | 0.134 / 0.125 | 1.364 / 1.293 | 3.028 / 2.995 | 1.138 / 0.892 |
| HTTP5 | metric-agg | 0.050 / 0.033 | 0.186 / 0.158 | 0.048 / 0.032 | 0.181 / 0.152 | 1.306 / 1.264 | 2.960 / 2.994 | 1.138 / 0.901 |
| HTTP6 | group-by | 64.901 / 56.581 | 24.584 / 19.909 | 62.653 / 58.867 | 24.336 / 20.378 | 42.995 / 43.290 | 43.132 / 42.951 | 7.742 / 6.865 |

## Measurement notes

- The canonical CSVs came from one pass over both archives. BGL headers used ASCII whitespace, and fields were decoded as Latin-1. BGL message lengths counted Unicode scalar values. Both sources were nondecreasing in timestamp and kept their original order, including ties.
- The asterix-lsm tree used monotonic big-endian row IDs and ASTRPX02 SSTables. The unchanged core requires the bitmap structure for PAX and .inv. The run verified zero bitmap mutations. The footprint includes bitmap files if present. BlockFst and DirectFst were independently ingested with the same settings.
- Bulk asterix-lsm submitted writes with per-record WAL sync disabled and performed a final flush and close. Streaming reopened with synced WAL writes and submitted 50 groups. Commit latency covers each 1,000-row batch through durable acknowledgement. Online time ends at final acknowledgement and settled time includes checkpoint or background maintenance. Canonical input preparation and DuckDB staging are outside timing.
- Tantivy used one indexing thread, the natural merge policy, one search executor thread and the 16 KiB LZ4 DocStore. It kept metadata in fast fields and used Basic text indexing with norms disabled. The force merge ran on a copy of the settled MultiSeg index.
- Cold measurements cleared the 256 MiB asterix-lsm decoded cache, opened a fresh Tantivy reader with 100 DocStore blocks per segment, or opened a fresh DuckDB connection. Warm measurements reused that state. OS file cache stayed in place. DataFusion used one partition and one Tokio worker with SQL planning included. Time, BGL severity and text were pushed down. DataFusion evaluated HTTP status equality on the projected numeric column.
- The ablation used the same term-to-ordinal postings from each settled BlockFst SSTable for all layouts. Encode time includes constructing the builder and writing the sidecar. Tier shares use SSTable-local terms and postings. Warm lookup samples span up to 16 fixed-hash terms per populated tier per SSTable and five repeated reads immediately after the initial read. Empty tiers have blank lookup latency.
- Footprint is file length. DuckDB data bytes include internal metadata in its checkpointed database. Asterix-lsm index bytes include the full .inv sidecar with framing. Dictionary and postings columns are subsets of index bytes.
- All suites ran serially. DuckDB used one thread and loaded the original timestamp order. DuckDB selected the predicate with the lowest sum of per-query median count latency. Each candidate had to match the Rust oracle.

- bgl selected prefilter-boundary using boundary 1890.56 ms, prefilter-boundary 347.96 ms, token-list 23773.94 ms.
- http_logs selected prefilter-boundary using boundary 616.84 ms, prefilter-boundary 49.79 ms, token-list 10225.61 ms.

## Reproduction

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-logbench
target/release/lsm-logbench prepare bench-data/logbench bench-data/stage5-logbench-run
# Wait briefly for host CPU activity to settle.
target/release/lsm-logbench run bench-data/stage5-logbench-run
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_logbench.py
```

[Ingestion](stage5-logbench-ingest.csv) · [Footprint](stage5-logbench-footprint.csv) · [Ablation](stage5-logbench-ablation.csv) · [Query samples](stage5-logbench-queries.csv)
