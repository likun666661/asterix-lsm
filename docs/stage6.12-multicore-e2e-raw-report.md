# Stage 6.12 multi-core schemaless E2E benchmark

Host was Darwin 25.5.0 on arm64 with 10 logical CPUs. The corpus contained 943,687 live documents after replaying 1,000,000 native events and 50,000 historical mutations. Rust verified the replay by primary key against the full live model. Rust and Python independently computed the same seven answers from those documents.

Live-model CSV SHA-256 `85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a`.

## Suite 0 · Settled lifecycle

| Engine | Ingest threads | Live docs | Bytes | MB | Ingest ms | Docs/s | Open ms | Leaves or segments |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| ASTRSC05-4K | 1 | 943,687 | 181,497,323 | 181.50 | 2,636.8 | 357,891 | 13.305 | 231 |
| ASTRSC05-4K | 8 | 943,687 | 181,497,323 | 181.50 | 1,427.3 | 661,158 | 14.135 | 231 |
| ASTRSC05-15K | 1 | 943,687 | 176,952,718 | 176.95 | 2,626.5 | 359,294 | 4.589 | 63 |
| ASTRSC05-15K | 8 | 943,687 | 176,952,718 | 176.95 | 1,383.1 | 682,300 | 4.432 | 63 |
| Tantivy-0.27.0-JSON-MultiSeg | 1 | 943,687 | 511,191,594 | 511.19 | 13,757.8 | 68,593 | 11.110 | 27 |
| Tantivy-0.27.0-JSON-MultiSeg | 8 | 943,687 | 559,679,776 | 559.68 | 5,598.2 | 168,571 | 41.901 | 32 |
| Tantivy-0.27.0-JSON-1Seg | 1 | 943,687 | 470,943,014 | 470.94 | 26,505.6 | 35,603 | 0.283 | 1 |
| Tantivy-0.27.0-JSON-1Seg | 8 | 943,687 | 489,253,868 | 489.25 | 18,562.4 | 50,839 | 0.247 | 1 |
| DuckDB-2.0.1-JSON | 1 | 943,687 | 344,993,792 | 344.99 | 3,575.2 | 263,955 | 12.055 | — |
| DuckDB-2.0.1-JSON | 8 | 943,687 | 345,780,224 | 345.78 | 2,333.9 | 404,339 | 6.238 | — |
| DuckDB-2.0.1-Struct | 1 | 943,687 | 537,145,344 | 537.15 | 8,675.6 | 108,775 | 6.092 | — |
| DuckDB-2.0.1-Struct | 8 | 943,687 | 538,456,064 | 538.46 | 7,254.7 | 130,079 | 6.746 | — |

## Suite A · Intra-query scaling

All 1,008 timed samples exactly matched the oracle. Each cell shows median cold and warm latency in milliseconds across three pairs. Every query used the 8T settled build of its engine.

| Engine | Query | 1T | 2T | 4T | 8T | Warm 8T speedup |
|---|---|---:|---:|---:|---:|---:|
| ASTRSC05-4K | SQ1 | 9.037 / 1.670 | 4.702 / 0.940 | 2.572 / 0.543 | 2.239 / 0.454 | 3.68× |
| ASTRSC05-4K | SQ2 | 31.853 / 17.670 | 23.634 / 16.203 | 16.513 / 12.815 | 13.616 / 10.965 | 1.61× |
| ASTRSC05-4K | SQ3 | 16.195 / 1.168 | 9.096 / 0.711 | 4.573 / 0.458 | 2.907 / 0.348 | 3.36× |
| ASTRSC05-4K | SQ4 | 3.888 / 2.094 | 2.131 / 1.081 | 1.155 / 0.543 | 0.869 / 0.440 | 4.76× |
| ASTRSC05-4K | SQ5 | 4.568 / 1.168 | 2.524 / 0.718 | 1.353 / 0.424 | 1.008 / 0.341 | 3.42× |
| ASTRSC05-4K | SQ6 | 2.198 / 1.130 | 1.414 / 0.684 | 0.842 / 0.404 | 0.631 / 0.330 | 3.43× |
| ASTRSC05-4K | SQ7 | 0.117 / 0.029 | 0.158 / 0.078 | 0.169 / 0.090 | 0.162 / 0.119 | 0.24× |
| ASTRSC05-15K | SQ1 | 8.059 / 1.523 | 4.558 / 0.820 | 2.220 / 0.459 | 1.664 / 0.372 | 4.09× |
| ASTRSC05-15K | SQ2 | 32.383 / 17.928 | 23.841 / 16.473 | 16.233 / 12.462 | 13.941 / 11.335 | 1.58× |
| ASTRSC05-15K | SQ3 | 15.840 / 0.927 | 8.193 / 0.526 | 4.093 / 0.302 | 2.806 / 0.262 | 3.54× |
| ASTRSC05-15K | SQ4 | 3.467 / 1.843 | 1.756 / 0.962 | 0.956 / 0.510 | 0.735 / 0.415 | 4.45× |
| ASTRSC05-15K | SQ5 | 4.167 / 1.097 | 2.184 / 0.590 | 1.133 / 0.366 | 0.868 / 0.286 | 3.83× |
| ASTRSC05-15K | SQ6 | 1.854 / 1.077 | 0.970 / 0.580 | 0.564 / 0.324 | 0.425 / 0.265 | 4.06× |
| ASTRSC05-15K | SQ7 | 0.012 / 0.007 | 0.047 / 0.039 | 0.051 / 0.048 | 0.100 / 0.097 | 0.07× |
| Tantivy-0.27.0-JSON-MultiSeg | SQ1 | 0.547 / 0.309 | 0.420 / 0.346 | 0.391 / 0.282 | 0.293 / 0.228 | 1.36× |
| Tantivy-0.27.0-JSON-MultiSeg | SQ2 | 37.890 / 35.397 | 28.084 / 27.574 | 28.705 / 23.779 | 22.310 / 22.168 | 1.60× |
| Tantivy-0.27.0-JSON-MultiSeg | SQ3 | 2.134 / 1.849 | 1.147 / 1.009 | 0.612 / 0.535 | 0.496 / 0.467 | 3.96× |
| Tantivy-0.27.0-JSON-MultiSeg | SQ4 | 0.141 / 0.007 | 0.121 / 0.017 | 0.083 / 0.018 | 0.099 / 0.027 | 0.25× |
| Tantivy-0.27.0-JSON-MultiSeg | SQ5 | 0.418 / 0.192 | 0.311 / 0.207 | 0.256 / 0.213 | 0.232 / 0.151 | 1.27× |
| Tantivy-0.27.0-JSON-MultiSeg | SQ6 | 0.231 / 0.188 | 0.178 / 0.163 | 0.140 / 0.142 | 0.148 / 0.106 | 1.77× |
| Tantivy-0.27.0-JSON-MultiSeg | SQ7 | 0.320 / 0.235 | 0.267 / 0.208 | 0.182 / 0.164 | 0.190 / 0.147 | 1.60× |
| Tantivy-0.27.0-JSON-1Seg | SQ1 | 0.026 / 0.013 | 0.038 / 0.029 | 0.041 / 0.033 | 0.040 / 0.026 | 0.49× |
| Tantivy-0.27.0-JSON-1Seg | SQ2 | 0.019 / 0.017 | 0.020 / 0.017 | 0.020 / 0.017 | 0.020 / 0.017 | 0.99× |
| Tantivy-0.27.0-JSON-1Seg | SQ3 | 0.844 / 0.728 | 0.926 / 0.760 | 0.868 / 0.746 | 0.933 / 0.742 | 0.98× |
| Tantivy-0.27.0-JSON-1Seg | SQ4 | 0.008 / 0.001 | 0.017 / 0.008 | 0.019 / 0.009 | 0.021 / 0.009 | 0.07× |
| Tantivy-0.27.0-JSON-1Seg | SQ5 | 0.023 / 0.011 | 0.030 / 0.025 | 0.034 / 0.023 | 0.039 / 0.023 | 0.48× |
| Tantivy-0.27.0-JSON-1Seg | SQ6 | 0.063 / 0.057 | 0.076 / 0.070 | 0.080 / 0.073 | 0.080 / 0.073 | 0.78× |
| Tantivy-0.27.0-JSON-1Seg | SQ7 | 0.018 / 0.013 | 0.028 / 0.021 | 0.033 / 0.022 | 0.033 / 0.022 | 0.58× |
| DuckDB-2.0.1-JSON | SQ1 | 250.091 / 229.672 | 133.620 / 123.119 | 75.823 / 67.801 | 68.741 / 55.403 | 4.15× |
| DuckDB-2.0.1-JSON | SQ2 | 254.028 / 227.176 | 134.706 / 119.691 | 78.518 / 68.665 | 70.369 / 60.924 | 3.73× |
| DuckDB-2.0.1-JSON | SQ3 | 275.943 / 251.871 | 144.717 / 132.066 | 87.512 / 76.144 | 75.728 / 68.384 | 3.68× |
| DuckDB-2.0.1-JSON | SQ4 | 273.826 / 251.834 | 145.267 / 132.106 | 80.818 / 73.596 | 67.624 / 55.527 | 4.54× |
| DuckDB-2.0.1-JSON | SQ5 | 260.479 / 240.494 | 138.139 / 124.399 | 92.574 / 89.322 | 62.834 / 56.796 | 4.23× |
| DuckDB-2.0.1-JSON | SQ6 | 275.013 / 252.658 | 143.096 / 131.332 | 87.732 / 77.831 | 66.352 / 58.310 | 4.33× |
| DuckDB-2.0.1-JSON | SQ7 | 456.215 / 430.233 | 239.251 / 222.983 | 143.222 / 130.197 | 110.060 / 101.945 | 4.22× |
| DuckDB-2.0.1-Struct | SQ1 | 5.636 / 2.703 | 3.346 / 1.521 | 2.539 / 1.001 | 3.270 / 1.101 | 2.45× |
| DuckDB-2.0.1-Struct | SQ2 | 8.767 / 8.064 | 5.747 / 5.489 | 3.223 / 2.958 | 3.093 / 2.567 | 3.14× |
| DuckDB-2.0.1-Struct | SQ3 | 9.706 / 6.119 | 6.208 / 3.635 | 4.820 / 2.428 | 4.473 / 1.953 | 3.13× |
| DuckDB-2.0.1-Struct | SQ4 | 7.182 / 4.661 | 5.097 / 2.787 | 4.645 / 2.122 | 4.077 / 1.816 | 2.57× |
| DuckDB-2.0.1-Struct | SQ5 | 3.711 / 1.185 | 2.978 / 0.982 | 2.511 / 1.149 | 2.728 / 1.106 | 1.07× |
| DuckDB-2.0.1-Struct | SQ6 | 16.147 / 12.997 | 9.330 / 7.713 | 7.328 / 5.967 | 7.489 / 5.203 | 2.50× |
| DuckDB-2.0.1-Struct | SQ7 | 111.375 / 100.575 | 58.630 / 54.691 | 35.549 / 32.719 | 28.847 / 27.114 | 3.71× |

| Query | Exact result | Tantivy execution path |
|---|---|---|
| SQ1 | `[[null,5328],["app.bsky.actor.profile",9273],["app.bsky.feed.generator",45],["app.bsky.feed.like",429207],["app.bsky.feed.post",85036],["app.bsky.feed.postgate",104],["app.bsky.feed.repost",56610],["app.bsky.feed.threadgate",245],["app.bsky.graph.block",13707],["app.bsky.graph.follow",335267],["app.bsky.graph.list",269],["app.bsky.graph.listblock",847],["app.bsky.graph.listitem",7461],["app.bsky.graph.starterpack",287],["app.bsky.labeler.service",1]]` | `fast-field-dictionary-and-postings-frequencies` |
| SQ2 | `[[177106]]` | `fast-field-dictionary-union` |
| SQ3 | `[[37929]]` | `fast-field-range-and-nonempty-ordinal` |
| SQ4 | `[[57009]]` | `raw-json-postings-count` |
| SQ5 | `[["app.bsky.embed.external",7260],["app.bsky.embed.external#main",2],["app.bsky.embed.images",13242],["app.bsky.embed.record",5267],["app.bsky.embed.recordWithMedia",1135],["app.bsky.embed.video",1052]]` | `fast-field-dictionary-and-postings-frequencies` |
| SQ6 | `[["app.bsky.richtext.facet#link",7598],["app.bsky.richtext.facet#mention",2220],["app.bsky.richtext.facet#tag",19540]]` | `fast-field-ordinal-counts` |
| SQ7 | `[["object",485817],["str",357282]]` | `fast-field-string-and-object-uri` |

The oracle verified that every subject object in this corpus has a string `uri` child. SQ7 counts the string path and the object URI path with fast fields.

## Suite B · Concurrent serving

Cells show QPS and speedup versus one client. All responses were checked, including semantic equality of full JSON returned by deterministic live PK probes. The concurrent QPS CSV includes p50, p95 and p99 latency for each series.

| Engine | Query | 1 client | 2 clients | 4 clients | 8 clients |
|---|---|---:|---:|---:|---:|
| ASTRSC05-4K | SQ1 | 633.2 (1.00×) | 1,202.6 (1.90×) | 2,212.2 (3.49×) | 3,337.0 (5.27×) |
| ASTRSC05-4K | SQ3 | 1,205.4 (1.00×) | 2,222.0 (1.84×) | 3,975.6 (3.30×) | 5,502.6 (4.56×) |
| ASTRSC05-4K | SQ6 | 889.6 (1.00×) | 1,715.4 (1.93×) | 2,947.0 (3.31×) | 4,442.8 (4.99×) |
| ASTRSC05-4K | SQ7 | 38,843.8 (1.00×) | 74,944.0 (1.93×) | 137,264.2 (3.53×) | 205,387.8 (5.29×) |
| ASTRSC05-4K | PointLookup | 661.6 (1.00×) | 1,314.0 (1.99×) | 2,294.0 (3.47×) | 3,382.8 (5.11×) |
| ASTRSC05-15K | SQ1 | 656.6 (1.00×) | 1,265.0 (1.93×) | 2,234.0 (3.40×) | 3,544.0 (5.40×) |
| ASTRSC05-15K | SQ3 | 1,347.6 (1.00×) | 2,632.0 (1.95×) | 4,756.2 (3.53×) | 7,303.6 (5.42×) |
| ASTRSC05-15K | SQ6 | 931.2 (1.00×) | 1,813.4 (1.95×) | 3,160.2 (3.39×) | 4,438.6 (4.77×) |
| ASTRSC05-15K | SQ7 | 155,711.6 (1.00×) | 307,693.0 (1.98×) | 561,870.8 (3.61×) | 810,176.8 (5.20×) |
| ASTRSC05-15K | PointLookup | 169.8 (1.00×) | 322.8 (1.90×) | 569.8 (3.36×) | 868.6 (5.12×) |
| Tantivy-0.27.0-JSON-MultiSeg | SQ1 | 3,452.6 (1.00×) | 6,004.4 (1.74×) | 10,344.4 (3.00×) | 14,319.0 (4.15×) |
| Tantivy-0.27.0-JSON-MultiSeg | SQ3 | 531.0 (1.00×) | 1,036.8 (1.95×) | 1,796.8 (3.38×) | 2,722.6 (5.13×) |
| Tantivy-0.27.0-JSON-MultiSeg | SQ6 | 5,338.4 (1.00×) | 8,705.6 (1.63×) | 15,539.2 (2.91×) | 22,300.8 (4.18×) |
| Tantivy-0.27.0-JSON-MultiSeg | SQ7 | 4,215.4 (1.00×) | 6,599.0 (1.57×) | 11,761.6 (2.79×) | 15,703.8 (3.73×) |
| Tantivy-0.27.0-JSON-MultiSeg | PointLookup | 62,884.8 (1.00×) | 128,320.6 (2.04×) | 229,255.8 (3.65×) | 330,390.8 (5.25×) |
| Tantivy-0.27.0-JSON-1Seg | SQ1 | 79,989.4 (1.00×) | 133,199.8 (1.67×) | 226,379.0 (2.83×) | 291,136.6 (3.64×) |
| Tantivy-0.27.0-JSON-1Seg | SQ3 | 1,353.4 (1.00×) | 2,599.2 (1.92×) | 4,521.2 (3.34×) | 6,405.0 (4.73×) |
| Tantivy-0.27.0-JSON-1Seg | SQ6 | 17,233.0 (1.00×) | 17,851.0 (1.04×) | 19,867.2 (1.15×) | 50,894.2 (2.95×) |
| Tantivy-0.27.0-JSON-1Seg | SQ7 | 80,444.0 (1.00×) | 130,954.6 (1.63×) | 229,110.8 (2.85×) | 284,715.6 (3.54×) |
| Tantivy-0.27.0-JSON-1Seg | PointLookup | 83,016.0 (1.00×) | 172,977.8 (2.08×) | 291,226.8 (3.51×) | 377,310.6 (4.55×) |
| DuckDB-2.0.1-JSON | SQ1 | 4.2 (1.00×) | 8.0 (1.90×) | 13.2 (3.14×) | 17.6 (4.19×) |
| DuckDB-2.0.1-JSON | SQ3 | 3.8 (1.00×) | 7.2 (1.89×) | 11.2 (2.95×) | 14.4 (3.79×) |
| DuckDB-2.0.1-JSON | SQ6 | 3.8 (1.00×) | 7.2 (1.89×) | 12.0 (3.16×) | 16.0 (4.21×) |
| DuckDB-2.0.1-JSON | SQ7 | 2.2 (1.00×) | 4.0 (1.82×) | 6.4 (2.91×) | 9.6 (4.36×) |
| DuckDB-2.0.1-JSON | PointLookup | 12,346.2 (1.00×) | 22,663.2 (1.84×) | 32,760.6 (2.65×) | 18,354.8 (1.49×) |
| DuckDB-2.0.1-Struct | SQ1 | 415.4 (1.00×) | 836.6 (2.01×) | 1,620.8 (3.90×) | 2,432.8 (5.86×) |
| DuckDB-2.0.1-Struct | SQ3 | 172.0 (1.00×) | 330.4 (1.92×) | 571.8 (3.32×) | 838.6 (4.88×) |
| DuckDB-2.0.1-Struct | SQ6 | 77.4 (1.00×) | 143.2 (1.85×) | 245.6 (3.17×) | 360.2 (4.65×) |
| DuckDB-2.0.1-Struct | SQ7 | 9.6 (1.00×) | 18.0 (1.88×) | 32.0 (3.33×) | 36.4 (3.79×) |
| DuckDB-2.0.1-Struct | PointLookup | 11,498.0 (1.00×) | 21,994.8 (1.91×) | 36,618.8 (3.18×) | 17,970.2 (1.56×) |

## Suite C · Four readers and one durable writer

| Engine | Read QPS | SQ1 / SQ3 / SQ6 / SQ7 QPS | Read p50 / p95 / p99 ms | Timed commits | Mutation docs/s | Commit p50 / p95 / p99 ms | Final docs | Verified reads | PK checks | Flushes | Cache bytes held after flush |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ASTRSC05-4K | 33.6 | 8.4 / 8.3 / 8.4 / 8.5 | 116.136 / 178.697 / 208.666 | 447 | 44,700 | 10.628 / 64.889 / 71.109 | 1,055,687 | 340 | 192 | 56 | 0 |
| ASTRSC05-15K | 36.1 | 9.0 / 9.1 / 9.1 / 8.9 | 112.199 / 172.043 / 302.112 | 449 | 44,900 | 10.333 / 64.192 / 69.642 | 1,056,187 | 365 | 192 | 56 | 0 |
| Tantivy-0.27.0-JSON-MultiSeg | 703.4 | 175.8 / 175.9 / 175.9 / 175.8 | 5.698 / 13.616 / 15.725 | 27 | 2,700 | 361.312 / 394.007 / 426.018 | 950,687 | 7038 | 192 | 0 | 0 |

## Measurement protocol

- Suite 0 began with the materialized live input. Rust parsed documents from memory. DuckDB read the live CSV or prepared NDJSON through its file readers. Timings include checkpointing, Tantivy's single-segment force merge where applicable, and DuckDB ART index creation. Corpus replay and input preparation were outside ingest timings.
- Both AMAX layouts used ASTRSC05, 16 KiB pages, tolerance 0.25, and 4,096 or 15,000 rows per leaf. Multi-threaded AMAX ingest shredded and encoded leaves concurrently and wrote them in key order. Tantivy used 48 MiB of writer memory per indexing thread and disabled automatic merging during Suite 0 to retain the multi-segment baseline.
- Cold runs used a new decoded AMAX cache, Tantivy IndexReader or DuckDB connection. Warm runs immediately repeated the query. The OS page cache stayed available. Tantivy's executor schedules work at segment granularity, so the 1Seg build offers one query task even with a larger executor.
- Suite B used one query thread per client for five seconds after warmup. AMAX shared a 16-shard, 256 MiB BlockCache. Tantivy clients shared an IndexReader and took their own Searcher. DuckDB clients used read-only cursors with `threads = 1`.
- Both DuckDB tables had a unique ART index on PK, and an analyzed point query used it in both layouts. The Struct build also stored original JSON alongside inferred columns so point lookup preserves missing fields, explicit nulls and original scalar representations. The Struct footprint includes the payload and index.
- Suite C ran on both AMAX layouts and Tantivy MultiSeg. Each 1,000-operation batch contained 500 updates, 375 fresh keys and 125 deletes. Readers used immutable snapshots and their results were checked against the exact answer for each observed commit generation. The final check reopened each engine and verified the latest four answers, live row count and sampled updated, inserted and deleted PKs.
- AMAX fsynced a framed JSONL WAL record before publishing each snapshot and flushed every 8,000 buffered operations with the readers' shared BlockCache. The WAL remained available for checking and replaying the unflushed tail. Tantivy used its native durable `commit()` followed by `reader.reload()` with automatic background merges enabled. AMAX commit timings include synchronous flushes when triggered.
- QPS and latency include operations that finished inside each fixed window. Boundary operations still underwent parity checks and durable writes still contributed to the final document count. Latencies use nearest-rank percentiles.

## Reproduction

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage612 bench-data/jsonbench-run bench-data/stage6-work
uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_12_e2e.py --source bench-data/jsonbench-run --work bench-data/stage6-work
```

## Raw CSVs

[Footprint and ingest](stage6.12-footprint-ingest.csv) · [Intra-query](stage6.12-intra-query.csv) · [Concurrent QPS](stage6.12-concurrent-qps.csv) · [Mixed HTAP](stage6.12-mixed-htap.csv)
