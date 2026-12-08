# Stage 5.5 multi-core scalability and mixed HTAP

Host was Apple M5, 4 performance cores, 6 efficiency cores, 32 GiB RAM, macOS-26.5.1-arm64-arm-64bit-Mach-O. Rust ran Suites A, B and C serially, followed by DuckDB Suite B.

The host sample before Suite A was taken at 2026-12-08T15:27:11+0800. CPU usage was 15.48% user, 15.73% sys, 68.78% idle.

## Datasets and query parity

- bgl used 4,747,963 rows in the full snapshot.
- http_logs used 2,708,746 rows in the full snapshot.
- bgl asterix-lsm-DirectFst had 78 settled SSTables.
- bgl asterix-lsm-BlockFst had 78 settled SSTables.
- http_logs asterix-lsm-DirectFst had 28 settled SSTables.
- bgl Tantivy-MultiSeg had 12 settled segments.
- http_logs Tantivy-MultiSeg had 2 settled segments.
- BGL.zip SHA-256 `d67fd82a711aea0157a9b83175892c6ee60e384a2ddf5bc51f39118453816da8`.
- documents-181998.json.bz2 SHA-256 `c791a8b86b4017fc3ca59ca0f4a858459e955795eb3973cb93725601a903535d`.

| Query | Oracle rows | Oracle integer sum |
|---|---:|---:|
| BGL2 | 220 | 7,480 |
| BGL3 | 34,214 | 2,259,896 |
| BGL4 | 35,745 | 2,346,202 |
| BGL6 | 2,977 | 246,028 |
| HTTP6 | 2,708,746 | 21,844,813,733 |

Suite A verified every execution against the archive oracle, including 1,695,176 timed queries. Suite B verified all 288 timed answers, including each HTTP6 status bucket.

## Suite A concurrent read QPS

Cells show QPS (speedup over one reader). Every query used the BGL message-length aggregate.

| Engine | Query | 1 reader | 2 readers | 4 readers | 8 readers |
|---|---|---:|---:|---:|---:|
| asterix-lsm-DirectFst | BGL3 | 614.8 (1.00×) | 1,201.8 (1.95×) | 2,240.6 (3.64×) | 3,077.6 (5.01×) |
| asterix-lsm-DirectFst | BGL6 | 6,239.2 (1.00×) | 12,269.2 (1.97×) | 21,422.6 (3.43×) | 34,072.8 (5.46×) |
| asterix-lsm-DirectFst | BGL2 | 11,886.0 (1.00×) | 20,427.2 (1.72×) | 25,114.4 (2.11×) | 24,992.8 (2.10×) |
| asterix-lsm-BlockFst | BGL3 | 549.6 (1.00×) | 1,063.0 (1.93×) | 1,858.6 (3.38×) | 2,695.8 (4.91×) |
| asterix-lsm-BlockFst | BGL6 | 6,021.2 (1.00×) | 10,416.4 (1.73×) | 19,523.8 (3.24×) | 29,813.8 (4.95×) |
| asterix-lsm-BlockFst | BGL2 | 5,465.6 (1.00×) | 8,701.6 (1.59×) | 12,519.0 (2.29×) | 14,867.2 (2.72×) |
| Tantivy-MultiSeg | BGL3 | 57.8 (1.00×) | 64.8 (1.12×) | 87.2 (1.51×) | 50.0 (0.87×) |
| Tantivy-MultiSeg | BGL6 | 1,465.8 (1.00×) | 2,527.6 (1.72×) | 3,166.4 (2.16×) | 2,009.8 (1.37×) |
| Tantivy-MultiSeg | BGL2 | 12,379.4 (1.00×) | 15,897.2 (1.28×) | 16,148.4 (1.30×) | 8,126.2 (0.66×) |

## Suite B intra-query latency

Cells show cold / warm median milliseconds across three serial pairs. The final column divides the one-thread warm median by the eight-thread warm median.

| Query | Engine | API | 1 thread | 2 threads | 4 threads | 8 threads | Warm 8T speedup |
|---|---|---|---:|---:|---:|---:|---:|
| BGL3 | asterix-lsm-DirectFst | direct | 10.820 / 2.120 | 5.673 / 1.189 | 3.491 / 0.820 | 2.756 / 0.675 | 3.14× |
| BGL3 | asterix-lsm-DirectFst | datafusion | 18.758 / 3.600 | 6.384 / 2.040 | 3.865 / 1.540 | 3.345 / 1.347 | 2.67× |
| BGL3 | Tantivy-MultiSeg | searcher | 17.823 / 17.258 | 11.088 / 10.132 | 8.271 / 8.012 | 8.478 / 8.283 | 2.08× |
| BGL3 | DuckDB-2.0.1 | sql | 92.382 / 88.114 | 49.350 / 47.039 | 30.245 / 29.097 | 24.090 / 23.202 | 3.80× |
| BGL4 | asterix-lsm-DirectFst | direct | 14.707 / 2.414 | 6.183 / 1.261 | 3.776 / 0.878 | 3.389 / 0.923 | 2.62× |
| BGL4 | asterix-lsm-DirectFst | datafusion | 13.152 / 3.788 | 6.865 / 2.167 | 4.394 / 1.759 | 4.027 / 1.638 | 2.31× |
| BGL4 | Tantivy-MultiSeg | searcher | 21.529 / 18.434 | 10.421 / 9.993 | 8.916 / 8.608 | 8.853 / 8.500 | 2.17× |
| BGL4 | DuckDB-2.0.1 | sql | 69.019 / 67.841 | 38.014 / 36.401 | 23.625 / 23.228 | 18.013 / 17.264 | 3.93× |
| HTTP6 | asterix-lsm-DirectFst | direct | 61.528 / 56.352 | 33.796 / 31.264 | 21.969 / 20.770 | 18.625 / 16.675 | 3.38× |
| HTTP6 | asterix-lsm-DirectFst | datafusion | 25.281 / 20.059 | 13.840 / 11.441 | 9.021 / 7.478 | 7.888 / 6.125 | 3.28× |
| HTTP6 | Tantivy-MultiSeg | searcher | 41.090 / 41.145 | 25.156 / 23.970 | 23.776 / 26.453 | 24.882 / 24.378 | 1.69× |
| HTTP6 | DuckDB-2.0.1 | sql | 10.107 / 7.524 | 4.894 / 4.178 | 3.204 / 2.407 | 1.999 / 1.645 | 4.57× |

## Suite C mixed reads and durable writes

| Engine | Phase | Read QPS | Measured commits | Durable rows/s | Commit p50 / p95 / p99 (ms) | BGL3 read p50 / p95 / p99 (ms) | BGL6 read p50 / p95 / p99 (ms) | BGL6 observed rows |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| asterix-lsm-BlockFst | read-only | 3,481.4 | 0 | 0 | — | 2.158 / 3.079 / 3.865 | 0.002 / 0.072 / 0.122 | 0–0 |
| asterix-lsm-BlockFst | mixed-htap | 49.8 | 250 | 25,000 | 42.904 / 58.874 / 67.579 | 83.982 / 111.995 / 124.906 | 88.299 / 118.561 / 128.941 | 62,075–264,865 |
| Tantivy-MultiSeg | read-only | 174.4 | 0 | 0 | — | 45.671 / 49.527 / 65.064 | 0.121 / 0.184 / 0.324 | 0–0 |
| Tantivy-MultiSeg | mixed-htap | 95.8 | 155 | 15,500 | 54.780 / 115.058 / 120.859 | 38.719 / 47.751 / 52.914 | 36.689 / 126.204 / 157.117 | 9,229–134,991 |

| Engine | Mixed / baseline read QPS | BGL3 p99 ratio | BGL6 p99 ratio |
|---|---:|---:|---:|
| asterix-lsm-BlockFst | 1.4% | 32.32× | 1055.81× |
| Tantivy-MultiSeg | 54.9% | 0.81× | 484.62× |

Each phase started from a fresh copy of the settled 4,697,963-row BGL bulk snapshot. All four readers alternated BGL6 and BGL3. Each reader's counts for both queries stayed monotonic, and its row counts and sums matched the set of complete durable batch prefixes. Both engines reopened with the expected final corpus count and exact answers.

BGL6 matched zero rows in the bulk snapshot. Its mixed-phase latency includes materializing the growing result set as well as concurrent read and write work.

| Engine | Phase | Measured BGL6 / BGL3 queries | Readers with BGL6 growth | All acknowledged commits | Reopened rows |
|---|---|---:|---:|---:|---:|
| asterix-lsm-BlockFst | read-only | 17,409 / 17,405 | 0/4 | 0 | 4,697,963 |
| asterix-lsm-BlockFst | mixed-htap | 249 / 249 | 4/4 | 328 | 5,025,963 |
| Tantivy-MultiSeg | read-only | 874 / 870 | 0/4 | 0 | 4,697,963 |
| Tantivy-MultiSeg | mixed-htap | 479 / 479 | 4/4 | 173 | 4,870,963 |

## Measurement protocol

- Suite A primed the query cache and used 1 second of warmup before each 5-second window. Each reader used a single query thread. Tantivy readers took a Searcher from the shared IndexReader.
- Suite B cleared the 256 MiB asterix-lsm decoded cache, built a fresh Tantivy IndexReader with 100 DocStore blocks per segment, or opened a fresh DuckDB connection before each cold sample. The warm sample reused that state. The OS file cache stayed in place.
- Direct queries fan out over SSTables with scoped threads. DataFusion exposes the same partition count to its SQL optimizer and runs on a matching Tokio pool. Timings include SQL planning. Tantivy schedules segment aggregation on its fixed-size search pool and runs inline at one thread. DuckDB explicitly sets and verifies its thread count and uses the Stage 5 prefilter-boundary predicate.
- Suite C warmed all active workers for 1 second before each 10-second window. Each write included batch assembly and durable WAL sync on asterix-lsm or Tantivy commit followed by reader reload. The writer cycled the 50,000 real tail records with increasing row IDs and timestamps starting at 1136390405. Asterix-lsm could publish via the active MemTable before SSTable flush. Tantivy retained background merges and stored the benchmark row IDs as a fast field in the mixed snapshots.
- These are serial measurements on one host. Suite A and C each use one measured window per configuration. Suite B exposes the individual cold and warm timings for all three pairs.
- Throughputs include operations that started and finished within the measured window. A query or commit spanning a boundary was still checked as applicable and could affect state. Latencies use nearest-rank percentiles of all included operations. Reported BGL6 extrema use the measured completions. Reopened counts include warmup and boundary commits.

## Reproduction

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-logbench
target/release/lsm-logbench prepare bench-data/logbench bench-data/stage5-concurrency-run
# Wait briefly for host CPU activity to settle.
target/release/lsm-logbench concurrency bench-data/stage5-concurrency-run
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_concurrency.py
```

[Read QPS](stage5-concurrency-read-qps.csv) · [Intra-query samples](stage5-concurrency-intra-query.csv) · [Mixed HTAP](stage5-concurrency-mixed-htap.csv)
