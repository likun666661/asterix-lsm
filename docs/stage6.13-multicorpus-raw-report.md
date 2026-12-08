# Stage 6.13 multi-corpus schemaless E2E benchmark

Host ran Darwin 25.5.0 on arm64 with 10 logical CPUs. Both Rust and Python computed the same eight query answers independently over all 7,456,709 documents.

| Corpus | Documents | Timestamp range (inclusive) | Materialized NDJSON SHA-256 |
|---|---:|---|---|
| http_logs | 2,708,746 | 893964617–894225595 | `db4d459caa62abe92e6a33f1f3e31daf8ba3d2ead4b8cb1ad69ea219a3948b17` |
| bgl | 4,747,963 | 1117838570–1136390405 | `855adafd879a0bcff656daf7ef0decb6c10d55e4f689da1adb57fce1a6cf59f9` |

## Suite 0 · 8-thread ingest and settled footprint

| Corpus | Engine | Live docs | Bytes | Ingest ms | Docs/s | Open ms | Leaves or segments |
|---|---|---:|---:|---:|---:|---:|---:|
| http_logs | ASTRSC05-15K | 2,708,746 | 46,691,392 | 1,135.7 | 2,384,989 | 0.464 | 181 |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | 2,708,746 | 203,123,463 | 3,709.9 | 730,137 | 12.642 | 16 |
| http_logs | Tantivy-0.27.0-JSON-1Seg | 2,708,746 | 182,071,863 | 5,920.8 | 457,497 | 0.300 | 1 |
| http_logs | DuckDB-2.0.1-JSON | 2,708,746 | 258,224,128 | 1,048.1 | 2,584,507 | 10.074 | — |
| http_logs | DuckDB-2.0.1-Struct | 2,708,746 | 297,545,728 | 3,871.2 | 699,716 | 6.869 | — |
| bgl | ASTRSC05-15K | 4,747,963 | 49,622,462 | 2,379.9 | 1,995,054 | 0.771 | 317 |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | 4,747,963 | 269,878,053 | 6,550.7 | 724,802 | 3.402 | 26 |
| bgl | Tantivy-0.27.0-JSON-1Seg | 4,747,963 | 237,636,065 | 11,409.6 | 416,139 | 0.262 | 1 |
| bgl | DuckDB-2.0.1-JSON | 4,747,963 | 492,056,576 | 2,280.3 | 2,082,176 | 6.460 | — |
| bgl | DuckDB-2.0.1-Struct | 4,747,963 | 545,271,808 | 7,181.3 | 661,160 | 6.090 | — |

## Suite A · Intra-query scaling

All 960 timed samples exactly matched the full-corpus oracle. Each cell shows median cold / warm latency in milliseconds across three pairs.

| Corpus | Engine | Query | 1T | 2T | 4T | 8T | Warm 8T speedup |
|---|---|---|---:|---:|---:|---:|---:|
| http_logs | ASTRSC05-15K | HQ1 | 59.526 / 41.782 | 30.499 / 21.552 | 15.884 / 11.413 | 10.619 / 7.450 | 5.61× |
| http_logs | ASTRSC05-15K | HQ2 | 86.545 / 51.483 | 46.074 / 28.408 | 26.111 / 16.840 | 20.033 / 12.503 | 4.12× |
| http_logs | ASTRSC05-15K | HQ3 | 0.308 / 0.076 | 0.204 / 0.058 | 0.177 / 0.070 | 0.192 / 0.124 | 0.62× |
| http_logs | ASTRSC05-15K | HQ4 | 18.933 / 0.907 | 9.824 / 0.549 | 5.164 / 0.365 | 3.288 / 0.338 | 2.68× |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | HQ1 | 42.154 / 41.795 | 26.501 / 26.059 | 14.353 / 14.675 | 11.048 / 12.252 | 3.41× |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | HQ2 | 24.118 / 23.982 | 15.732 / 15.585 | 12.576 / 12.349 | 10.276 / 10.027 | 2.39× |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | HQ3 | 1.029 / 0.968 | 0.570 / 0.555 | 0.312 / 0.304 | 0.317 / 0.282 | 3.43× |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | HQ4 | 3.268 / 3.052 | 1.767 / 1.670 | 0.945 / 0.866 | 0.758 / 0.662 | 4.61× |
| http_logs | Tantivy-0.27.0-JSON-1Seg | HQ1 | 39.401 / 38.944 | 38.761 / 38.325 | 38.927 / 38.374 | 38.864 / 38.366 | 1.02× |
| http_logs | Tantivy-0.27.0-JSON-1Seg | HQ2 | 0.002 / 0.001 | 0.004 / 0.001 | 0.002 / 0.001 | 0.003 / 0.001 | 0.79× |
| http_logs | Tantivy-0.27.0-JSON-1Seg | HQ3 | 3.045 / 2.986 | 3.039 / 2.949 | 3.001 / 2.919 | 2.995 / 2.940 | 1.02× |
| http_logs | Tantivy-0.27.0-JSON-1Seg | HQ4 | 3.231 / 3.032 | 3.152 / 2.983 | 3.170 / 2.956 | 3.162 / 2.979 | 1.02× |
| http_logs | DuckDB-2.0.1-JSON | HQ1 | 466.839 / 458.102 | 233.786 / 228.663 | 133.943 / 132.743 | 95.200 / 96.026 | 4.77× |
| http_logs | DuckDB-2.0.1-JSON | HQ2 | 248.535 / 240.048 | 126.184 / 121.793 | 74.475 / 72.309 | 52.003 / 49.504 | 4.85× |
| http_logs | DuckDB-2.0.1-JSON | HQ3 | 264.225 / 256.333 | 135.375 / 130.676 | 80.042 / 77.597 | 57.902 / 53.904 | 4.76× |
| http_logs | DuckDB-2.0.1-JSON | HQ4 | 256.040 / 247.440 | 132.460 / 126.406 | 77.644 / 76.338 | 51.383 / 50.593 | 4.89× |
| http_logs | DuckDB-2.0.1-Struct | HQ1 | 8.268 / 7.492 | 5.068 / 4.224 | 3.243 / 2.393 | 2.221 / 1.884 | 3.98× |
| http_logs | DuckDB-2.0.1-Struct | HQ2 | 5.009 / 4.455 | 3.523 / 3.244 | 2.715 / 2.077 | 1.841 / 1.817 | 2.45× |
| http_logs | DuckDB-2.0.1-Struct | HQ3 | 0.442 / 0.195 | 0.514 / 0.279 | 0.456 / 0.219 | 0.446 / 0.311 | 0.63× |
| http_logs | DuckDB-2.0.1-Struct | HQ4 | 4.143 / 2.895 | 2.501 / 1.569 | 1.821 / 1.453 | 1.379 / 0.997 | 2.90× |
| bgl | ASTRSC05-15K | BQ1 | 10.581 / 7.760 | 5.433 / 3.927 | 2.883 / 2.154 | 1.944 / 1.437 | 5.40× |
| bgl | ASTRSC05-15K | BQ2 | 269.890 / 212.668 | 157.967 / 128.122 | 108.389 / 88.160 | 82.764 / 73.386 | 2.90× |
| bgl | ASTRSC05-15K | BQ3 | 0.055 / 0.026 | 0.085 / 0.047 | 0.101 / 0.061 | 0.110 / 0.089 | 0.29× |
| bgl | ASTRSC05-15K | BQ4 | 11.247 / 7.718 | 5.990 / 4.119 | 3.100 / 2.246 | 2.272 / 1.546 | 4.99× |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | BQ1 | 0.206 / 0.120 | 0.179 / 0.139 | 0.140 / 0.144 | 0.137 / 0.089 | 1.35× |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | BQ2 | 74.862 / 74.945 | 50.180 / 50.744 | 36.741 / 36.077 | 31.512 / 32.014 | 2.34× |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | BQ3 | 0.353 / 0.323 | 0.283 / 0.252 | 0.240 / 0.214 | 0.225 / 0.238 | 1.36× |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | BQ4 | 2.743 / 2.773 | 1.481 / 1.451 | 0.752 / 0.735 | 0.621 / 0.579 | 4.79× |
| bgl | Tantivy-0.27.0-JSON-1Seg | BQ1 | 0.064 / 0.059 | 0.082 / 0.075 | 0.084 / 0.072 | 0.084 / 0.073 | 0.81× |
| bgl | Tantivy-0.27.0-JSON-1Seg | BQ2 | 0.095 / 0.088 | 0.093 / 0.086 | 0.091 / 0.082 | 0.100 / 0.092 | 0.95× |
| bgl | Tantivy-0.27.0-JSON-1Seg | BQ3 | 5.172 / 5.053 | 5.191 / 5.075 | 5.331 / 5.052 | 5.168 / 5.043 | 1.00× |
| bgl | Tantivy-0.27.0-JSON-1Seg | BQ4 | 2.580 / 2.547 | 2.574 / 2.669 | 2.590 / 2.560 | 2.592 / 2.557 | 1.00× |
| bgl | DuckDB-2.0.1-JSON | BQ1 | 431.335 / 417.686 | 223.827 / 212.363 | 125.166 / 116.586 | 91.756 / 86.781 | 4.81× |
| bgl | DuckDB-2.0.1-JSON | BQ2 | 439.787 / 411.256 | 223.496 / 212.304 | 130.903 / 123.727 | 106.313 / 101.272 | 4.06× |
| bgl | DuckDB-2.0.1-JSON | BQ3 | 471.494 / 455.341 | 243.436 / 231.263 | 134.819 / 129.207 | 101.564 / 96.508 | 4.72× |
| bgl | DuckDB-2.0.1-JSON | BQ4 | 465.187 / 444.294 | 238.012 / 228.149 | 136.576 / 134.026 | 103.295 / 105.051 | 4.23× |
| bgl | DuckDB-2.0.1-Struct | BQ1 | 13.448 / 13.112 | 7.137 / 6.984 | 3.905 / 3.724 | 3.037 / 3.018 | 4.34× |
| bgl | DuckDB-2.0.1-Struct | BQ2 | 31.945 / 30.534 | 18.514 / 17.122 | 17.942 / 17.639 | 18.018 / 17.302 | 1.76× |
| bgl | DuckDB-2.0.1-Struct | BQ3 | 0.557 / 0.227 | 0.583 / 0.257 | 0.587 / 0.293 | 0.671 / 0.370 | 0.61× |
| bgl | DuckDB-2.0.1-Struct | BQ4 | 7.171 / 7.257 | 4.685 / 4.049 | 2.919 / 2.599 | 2.729 / 2.148 | 3.38× |

| Query | Exact result |
|---|---|
| HQ1 | `[[200,2372504,21135853991],[206,4778,704111293],[302,103,23078],[304,327865,3755730],[400,28,129010],[404,3428,928431],[500,40,12200]]` |
| HQ2 | `[[47636]]` |
| HQ3 | `[[32354,273221378]]` |
| HQ4 | `[[3428,928431]]` |
| BQ1 | `[["0x00544eb8,",2],["ERROR",112355],["FAILURE",1714],["FATAL",855195],["INFO",3735813],["Kill",306],["SEVERE",19213],["WARNING",23357],["microseconds",4],["single",4]]` |
| BQ2 | `[[69252]]` |
| BQ3 | `[["ERROR",23],["FATAL",1173],["INFO",3535],["Kill",3],["SEVERE",23],["WARNING",75]]` |
| BQ4 | `[["APP",228536],["KERNEL",626450],["LINKCARD",206],["MMCS",3]]` |

## Suite B · Concurrent warm serving

All 120 five-second series verified every response. The measured windows counted 26,899,762 completed requests. Point lookup verified full semantic JSON equality. Cells show requests per second and speedup versus one client. The QPS CSV includes counts and nearest-rank p50, p95, and p99 latency.

| Corpus | Engine | Workload | 1 client | 4 clients | 8 clients |
|---|---|---|---:|---:|---:|
| http_logs | ASTRSC05-15K | HQ1 | 23.6 (1.00×) | 91.2 (3.86×) | 150.6 (6.38×) |
| http_logs | ASTRSC05-15K | HQ3 | 13,717.0 (1.00×) | 46,166.4 (3.37×) | 65,609.6 (4.78×) |
| http_logs | ASTRSC05-15K | HQ4 | 1,261.8 (1.00×) | 4,327.8 (3.43×) | 5,951.8 (4.72×) |
| http_logs | ASTRSC05-15K | HTTP-PointLookup | 32,311.4 (1.00×) | 114,526.6 (3.54×) | 183,387.0 (5.68×) |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | HQ1 | 25.6 (1.00×) | 59.8 (2.34×) | 92.6 (3.62×) |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | HQ3 | 1,026.0 (1.00×) | 3,439.2 (3.35×) | 4,928.0 (4.80×) |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | HQ4 | 320.6 (1.00×) | 1,049.4 (3.27×) | 1,525.4 (4.76×) |
| http_logs | Tantivy-0.27.0-JSON-MultiSeg | HTTP-PointLookup | 96,595.8 (1.00×) | 325,231.6 (3.37×) | 470,492.4 (4.87×) |
| http_logs | Tantivy-0.27.0-JSON-1Seg | HQ1 | 25.8 (1.00×) | 69.8 (2.71×) | 83.6 (3.24×) |
| http_logs | Tantivy-0.27.0-JSON-1Seg | HQ3 | 333.6 (1.00×) | 1,141.8 (3.42×) | 1,629.8 (4.89×) |
| http_logs | Tantivy-0.27.0-JSON-1Seg | HQ4 | 333.4 (1.00×) | 1,159.2 (3.48×) | 1,608.2 (4.82×) |
| http_logs | Tantivy-0.27.0-JSON-1Seg | HTTP-PointLookup | 127,875.6 (1.00×) | 413,606.8 (3.23×) | 468,842.2 (3.67×) |
| http_logs | DuckDB-2.0.1-JSON | HQ1 | 2.0 (1.00×) | 7.2 (3.60×) | 10.4 (5.20×) |
| http_logs | DuckDB-2.0.1-JSON | HQ3 | 3.8 (1.00×) | 12.8 (3.37×) | 19.2 (5.05×) |
| http_logs | DuckDB-2.0.1-JSON | HQ4 | 3.8 (1.00×) | 12.8 (3.37×) | 17.6 (4.63×) |
| http_logs | DuckDB-2.0.1-JSON | HTTP-PointLookup | 9,437.8 (1.00×) | 23,875.8 (2.53×) | 14,430.6 (1.53×) |
| http_logs | DuckDB-2.0.1-Struct | HQ1 | 139.8 (1.00×) | 507.6 (3.63×) | 738.2 (5.28×) |
| http_logs | DuckDB-2.0.1-Struct | HQ3 | 6,969.0 (1.00×) | 19,844.2 (2.85×) | 17,036.6 (2.44×) |
| http_logs | DuckDB-2.0.1-Struct | HQ4 | 417.2 (1.00×) | 1,329.0 (3.19×) | 1,882.6 (4.51×) |
| http_logs | DuckDB-2.0.1-Struct | HTTP-PointLookup | 10,981.2 (1.00×) | 32,666.0 (2.97×) | 18,944.6 (1.73×) |
| bgl | ASTRSC05-15K | BQ1 | 128.6 (1.00×) | 457.8 (3.56×) | 745.6 (5.80×) |
| bgl | ASTRSC05-15K | BQ3 | 38,355.4 (1.00×) | 122,933.8 (3.21×) | 179,643.6 (4.68×) |
| bgl | ASTRSC05-15K | BQ4 | 119.0 (1.00×) | 395.4 (3.32×) | 569.6 (4.79×) |
| bgl | ASTRSC05-15K | BGL-PointLookup | 5,663.8 (1.00×) | 20,846.0 (3.68×) | 31,153.4 (5.50×) |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | BQ1 | 8,445.6 (1.00×) | 22,325.2 (2.64×) | 34,371.6 (4.07×) |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | BQ3 | 3,060.6 (1.00×) | 9,937.8 (3.25×) | 14,251.2 (4.66×) |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | BQ4 | 365.0 (1.00×) | 1,234.0 (3.38×) | 1,736.4 (4.76×) |
| bgl | Tantivy-0.27.0-JSON-MultiSeg | BGL-PointLookup | 99,233.0 (1.00×) | 335,426.2 (3.38×) | 469,983.2 (4.74×) |
| bgl | Tantivy-0.27.0-JSON-1Seg | BQ1 | 17,241.8 (1.00×) | 52,362.0 (3.04×) | 75,403.0 (4.37×) |
| bgl | Tantivy-0.27.0-JSON-1Seg | BQ3 | 197.4 (1.00×) | 680.8 (3.45×) | 964.4 (4.89×) |
| bgl | Tantivy-0.27.0-JSON-1Seg | BQ4 | 377.8 (1.00×) | 1,318.0 (3.49×) | 1,791.8 (4.74×) |
| bgl | Tantivy-0.27.0-JSON-1Seg | BGL-PointLookup | 166,556.6 (1.00×) | 464,527.0 (2.79×) | 503,315.8 (3.02×) |
| bgl | DuckDB-2.0.1-JSON | BQ1 | 2.2 (1.00×) | 8.0 (3.64×) | 9.6 (4.36×) |
| bgl | DuckDB-2.0.1-JSON | BQ3 | 2.2 (1.00×) | 7.2 (3.27×) | 8.2 (3.73×) |
| bgl | DuckDB-2.0.1-JSON | BQ4 | 2.0 (1.00×) | 7.2 (3.60×) | 9.6 (4.80×) |
| bgl | DuckDB-2.0.1-JSON | BGL-PointLookup | 11,186.2 (1.00×) | 28,286.8 (2.53×) | 14,707.0 (1.31×) |
| bgl | DuckDB-2.0.1-Struct | BQ1 | 77.4 (1.00×) | 265.4 (3.43×) | 411.0 (5.31×) |
| bgl | DuckDB-2.0.1-Struct | BQ3 | 6,137.0 (1.00×) | 17,637.6 (2.87×) | 10,867.2 (1.77×) |
| bgl | DuckDB-2.0.1-Struct | BQ4 | 152.0 (1.00×) | 461.4 (3.04×) | 684.4 (4.50×) |
| bgl | DuckDB-2.0.1-Struct | BGL-PointLookup | 10,618.2 (1.00×) | 29,045.2 (2.74×) | 14,930.4 (1.41×) |

## Measurement protocol

- Materialization used Stage 5's parsers and validated every timestamp in archive order. The original HTTP JSON records and Latin-1-decoded BGL documents used timestamp-plus-ordinal keys.
- Ingest started from the materialized documents. Rust parsed held-in-memory NDJSON, and DuckDB used its file readers. Timings include settlement, the Tantivy single-segment force merge, and DuckDB ART index creation and checkpoint. Footprint measures settled file bytes.
- ASTRSC05 used 16 KiB pages, packing tolerance 0.25, and up to 15,000 rows per leaf. Leaf shredding and encoding ran in parallel during ingest, followed by ordered writes.
- Tantivy used raw JSON indexing, raw fast fields, stored JSON, and indexed and stored PKs. Automatic merges were disabled during ingest. Its query executor schedules one task per segment, so the force-merged index used one segment task at every thread setting.
- Both DuckDB layouts had a unique ART index on PK, and an analyzed point query verified an index scan. The Struct layout includes a copy of the original JSON payload for point lookup. Its import file was prepared from the same verified NDJSON before ingest timing.
- Cold samples started with a fresh AMAX decoded cache, Tantivy IndexReader, or DuckDB connection. Warm samples immediately repeated the query. The OS page cache stayed available.
- Serving used one query thread per client. ASTRSC05 shared its 256 MiB decoded cache, Tantivy clients shared an IndexReader, and DuckDB clients used separate read-only cursors. QPS includes verification overhead. Per-request latency measures execution and result retrieval. All responses, including warmups and requests crossing the deadline, underwent parity checks.

## Reproduction

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage613 bench-data/logbench bench-data/stage6-work
uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_13_e2e.py
```

[Footprint](stage6.13-multicorpus-footprint.csv) · [Intra-query](stage6.13-multicorpus-intra.csv) · [Concurrent QPS](stage6.13-multicorpus-qps.csv)
