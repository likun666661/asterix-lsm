# Stage 7 S3 and NVMe raw results

        RustFS S3 endpoint `http://127.0.0.1:9000`, bucket `asterix-lsm`. The adapter uploaded each corpus with path-style SigV4 multipart and verified HEAD lengths and prefix/suffix Range GETs against the settled local files. Every timed bundle open used one GET and zero HEADs. The ignored integration test separately exercises multipart boundary reads and live manifest refresh.

- Bluesky 1M: 943687 live rows, 63 leaves, 176.95 MB of AMAX
- BGL 4.75M: 4747963 live rows, 317 leaves, 49.62 MB of AMAX

The first-query column uses SQ7 for Bluesky and BQ1 (severity counts) for BGL. Bytes and bandwidth use decimal MB. Costs are modeled per million repetitions, using the specified pricing for same-region access (zero transfer USD). The NVMe SQL cost is per million queries, averaged across the four-query suite. Exp 2 measures cold column data reads after the metadata open, with a fresh 48 MB All-policy NVMe cache for each case. Exp 3 reports post-storm SQL and origin traffic, with evictions and bypass bytes over the storm and replay combined. Exp 4 includes manifest reads during live refresh and verifies every response against its writer generation.

## Cold start

[stage7-cloud-cold-start.csv](stage7-cloud-cold-start.csv)

| corpus | profile | mode | open_ms | first_sq7_ms | total_ready_and_sq7_ms | s3_get_calls | s3_get_mb | s3_cost_per_1m_usd |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Bluesky 1M | LocalS3 | FullDownload | 379.15841700000004 | 47.4665 | 426.624917 | 1 | 176.952718 | 0.4 |
| Bluesky 1M | LocalS3 | SerialPageZeroWalk | 121.7765 | 3.68775 | 125.46433400000001 | 127 | 0.940165 | 51.2 |
| Bluesky 1M | LocalS3 | LazyMetaSingleGet | 8.204417000000001 | 3.4852920000000003 | 11.68975 | 1 | 0.941182 | 0.4 |
| Bluesky 1M | S3Express | FullDownload | 442.955584 | 3.595 | 446.55062499999997 | 1 | 176.952718 | 0.030000000000000002 |
| Bluesky 1M | S3Express | SerialPageZeroWalk | 703.346459 | 5.160375 | 708.506917 | 127 | 0.940165 | 3.8400000000000003 |
| Bluesky 1M | S3Express | LazyMetaSingleGet | 12.576 | 4.047667 | 16.623709 | 1 | 0.941182 | 0.030000000000000002 |
| Bluesky 1M | S3Standard | FullDownload | 580.197542 | 3.673917 | 583.871542 | 1 | 176.952718 | 0.4 |
| Bluesky 1M | S3Standard | SerialPageZeroWalk | 3746.6569999999997 | 5.23675 | 3751.893834 | 127 | 0.940165 | 51.2 |
| Bluesky 1M | S3Standard | LazyMetaSingleGet | 43.914709 | 4.603459 | 48.51825 | 1 | 0.941182 | 0.4 |
| BGL 4.75M | LocalS3 | FullDownload | 167.811167 | 9.893542 | 177.70475 | 1 | 49.622462 | 0.4 |
| BGL 4.75M | LocalS3 | SerialPageZeroWalk | 522.440541 | 111.671333 | 634.111958 | 952 | 0.235785 | 381.20000000000005 |
| BGL 4.75M | LocalS3 | LazyMetaSingleGet | 1.5540829999999999 | 109.73625 | 111.290417 | 318 | 0.240866 | 127.2 |
| BGL 4.75M | S3Express | FullDownload | 130.61766699999998 | 10.550917 | 141.168708 | 1 | 49.622462 | 0.030000000000000002 |
| BGL 4.75M | S3Express | SerialPageZeroWalk | 3873.6767090000003 | 214.94050000000001 | 4088.6172500000002 | 952 | 0.235785 | 28.590000000000003 |
| BGL 4.75M | S3Express | LazyMetaSingleGet | 4.857708 | 169.8535 | 174.71125 | 318 | 0.240866 | 9.540000000000001 |
| BGL 4.75M | S3Standard | FullDownload | 186.182875 | 10.095 | 196.277958 | 1 | 49.622462 | 0.4 |
| BGL 4.75M | S3Standard | SerialPageZeroWalk | 18656.197333 | 1134.8220840000001 | 19791.019541 | 952 | 0.235785 | 381.20000000000005 |
| BGL 4.75M | S3Standard | LazyMetaSingleGet | 36.607167000000004 | 1112.5912090000002 | 1149.198417 | 318 | 0.240866 | 127.2 |

## Coalescing

[stage7-s3-megapage-coalescing.csv](stage7-s3-megapage-coalescing.csv)

| threads | workload | mode | elapsed_ms | s3_get_calls | s3_get_mb | extra_bytes_pct | s3_cost_per_1m_usd |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 1-col | Disabled | 2075.278792 | 63 | 7.100723 | 0.0 | 25.2 |
| 1 | 1-col | Megapage (16K) | 2076.598708 | 63 | 7.100723 | 0.0 | 25.2 |
| 1 | 1-col | CloudGap (64K) | 2040.409708 | 63 | 7.100723 | 0.0 | 25.2 |
| 1 | 1-col | CloudGap (256K) | 2007.6685840000002 | 63 | 7.100723 | 0.0 | 25.2 |
| 1 | 5-col | Disabled | 10027.870625 | 315 | 13.844923 | 0.0 | 126.0 |
| 1 | 5-col | Megapage (16K) | 6062.8095 | 189 | 13.904336 | 0.4291320363428497 | 75.6 |
| 1 | 5-col | CloudGap (64K) | 6047.21975 | 189 | 13.904336 | 0.4291320363428497 | 75.6 |
| 1 | 5-col | CloudGap (256K) | 2939.9808749999997 | 84 | 29.550064 | 113.43610217261593 | 33.6 |
| 1 | 10-col | Disabled | 19161.995667 | 630 | 15.93148 | 0.0 | 252.0 |
| 1 | 10-col | Megapage (16K) | 6529.237249999999 | 211 | 17.883295 | 12.251309985010806 | 84.4 |
| 1 | 10-col | CloudGap (64K) | 6052.981958 | 184 | 18.696892 | 17.358161325878065 | 73.6 |
| 1 | 10-col | CloudGap (256K) | 3120.2814160000003 | 84 | 31.919526 | 100.35505803603932 | 33.6 |
| 1 | 15-col | Disabled | 28861.901457999997 | 945 | 17.213563 | 0.0 | 378.0 |
| 1 | 15-col | Megapage (16K) | 6604.458834 | 208 | 20.476567 | 18.95600579612715 | 83.20000000000002 |
| 1 | 15-col | CloudGap (64K) | 5648.113249999999 | 175 | 21.678079 | 25.936036600905933 | 70.00000000000001 |
| 1 | 15-col | CloudGap (256K) | 2934.130667 | 84 | 33.288073 | 93.38281679394325 | 33.6 |
| 1 | FullAssembly | Disabled | 358583.616917 | 11884 | 160.642163 | 0.0 | 4753.6 |
| 1 | FullAssembly | Megapage (16K) | 9146.910833 | 189 | 161.715528 | 0.6681714065316813 | 75.6 |
| 1 | FullAssembly | CloudGap (64K) | 9397.548332999999 | 189 | 161.715528 | 0.6681714065316813 | 75.6 |
| 1 | FullAssembly | CloudGap (256K) | 9062.5695 | 189 | 161.715528 | 0.6681714065316813 | 75.6 |
| 8 | 1-col | Disabled | 247.4455 | 63 | 7.100723 | 0.0 | 25.2 |
| 8 | 1-col | Megapage (16K) | 230.86391700000001 | 63 | 7.100723 | 0.0 | 25.2 |
| 8 | 1-col | CloudGap (64K) | 233.6455 | 63 | 7.100723 | 0.0 | 25.2 |
| 8 | 1-col | CloudGap (256K) | 246.986333 | 63 | 7.100723 | 0.0 | 25.2 |
| 8 | 5-col | Disabled | 1170.175333 | 315 | 13.844923 | 0.0 | 126.0 |
| 8 | 5-col | Megapage (16K) | 673.2451659999999 | 189 | 13.904336 | 0.4291320363428497 | 75.6 |
| 8 | 5-col | CloudGap (64K) | 686.977791 | 189 | 13.904336 | 0.4291320363428497 | 75.6 |
| 8 | 5-col | CloudGap (256K) | 347.92487500000004 | 84 | 29.550064 | 113.43610217261593 | 33.6 |
| 8 | 10-col | Disabled | 2274.077042 | 630 | 15.93148 | 0.0 | 252.0 |
| 8 | 10-col | Megapage (16K) | 798.087041 | 211 | 17.883295 | 12.251309985010806 | 84.4 |
| 8 | 10-col | CloudGap (64K) | 735.5667500000001 | 184 | 18.696892 | 17.358161325878065 | 73.6 |
| 8 | 10-col | CloudGap (256K) | 419.79516700000005 | 84 | 31.919526 | 100.35505803603932 | 33.6 |
| 8 | 15-col | Disabled | 3404.44175 | 945 | 17.213563 | 0.0 | 378.0 |
| 8 | 15-col | Megapage (16K) | 760.734417 | 208 | 20.476567 | 18.95600579612715 | 83.20000000000002 |
| 8 | 15-col | CloudGap (64K) | 700.0515419999999 | 175 | 21.678079 | 25.936036600905933 | 70.00000000000001 |
| 8 | 15-col | CloudGap (256K) | 374.9035 | 84 | 33.288073 | 93.38281679394325 | 33.6 |
| 8 | FullAssembly | Disabled | 44423.038208 | 11884 | 160.642163 | 0.0 | 4753.6 |
| 8 | FullAssembly | Megapage (16K) | 1087.449541 | 189 | 161.715528 | 0.6681714065316813 | 75.6 |
| 8 | FullAssembly | CloudGap (64K) | 1012.095834 | 189 | 161.715528 | 0.6681714065316813 | 75.6 |
| 8 | FullAssembly | CloudGap (256K) | 978.5947080000001 | 189 | 161.715528 | 0.6681714065316813 | 75.6 |

## Selective NVMe

[stage7-nvme-selective-cache.csv](stage7-nvme-selective-cache.csv)

| nvme_budget_mb | policy | post_storm_sql_ms | s3_get_calls | s3_get_mb | nvme_hits | nvme_misses | nvme_hit_rate_pct | nvme_evictions | nvme_bypassed_mb | s3_cost_per_1m_usd |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 | All | 1105.243584 | 315 | 16.176212 | 0 | 315 | 0.0 | 0 | 52.937343 | 31.5 |
| 0 | Selective | 1106.7323330000002 | 315 | 16.176212 | 0 | 315 | 0.0 | 0 | 52.937343 | 31.5 |
| 16 | All | 1178.4003329999998 | 315 | 16.176212 | 0 | 315 | 0.0 | 379 | 0.0 | 31.5 |
| 16 | Selective | 203.80812500000002 | 56 | 4.290877 | 259 | 56 | 82.22222222222223 | 74 | 36.761131 | 5.6 |
| 48 | All | 1194.612542 | 315 | 16.176212 | 0 | 315 | 0.0 | 322 | 0.0 | 31.5 |
| 48 | Selective | 18.53525 | 0 | 0.0 | 315 | 0 | 100.0 | 0 | 34.724998 | 0.0 |
| 96 | All | 20.464375 | 0 | 0.0 | 315 | 0 | 100.0 | 0 | 0.0 | 0.0 |
| 96 | Selective | 20.234416000000003 | 0 | 0.0 | 315 | 0 | 100.0 | 0 | 34.724998 | 0.0 |
| 256 | All | 19.588334 | 0 | 0.0 | 315 | 0 | 100.0 | 0 | 0.0 | 0.0 |
| 256 | Selective | 18.058958 | 0 | 0.0 | 315 | 0 | 100.0 | 0 | 34.724998 | 0.0 |

## Disaggregated DataFusion readers

[stage7-disaggregated-multinode.csv](stage7-disaggregated-multinode.csv)

| reader_nodes | phase | aggregate_qps | p50_ms | p95_ms | s3_get_calls | s3_get_mb | nvme_hit_rate_pct | verified_reads | exact_parity |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | ColdStart | 4.848865246371486 | 217.550042 | 454.345958 | 318 | 17.11797 | 2.4615384615384617 | 6 | true |
| 1 | Warm | 395.2 | 2.424333 | 3.272208 | 0 | 0.0 | 100.0 | 1977 | true |
| 1 | LiveCommits | 19.12498754883623 | 7.4403749999999995 | 61.823208 | 162 | 12.419526 | 85.72815533980582 | 27 | true |
| 2 | ColdStart | 10.29097774741661 | 211.40520800000002 | 411.71541699999995 | 636 | 34.23594 | 0.7824726134585289 | 12 | true |
| 2 | Warm | 533.6 | 3.689208 | 5.218541999999999 | 0 | 0.0 | 100.0 | 2670 | true |
| 2 | LiveCommits | 36.798798478403846 | 7.762834 | 67.724542 | 323 | 24.838788 | 87.21739130434783 | 53 | true |
| 4 | ColdStart | 20.520631945686162 | 208.854708 | 434.52833400000003 | 1272 | 68.47188 | 1.0920436817472698 | 24 | true |
| 4 | Warm | 599.0 | 6.08 | 11.611958 | 0 | 0.0 | 100.0 | 2999 | true |
| 4 | LiveCommits | 75.88306256378446 | 10.165375000000001 | 75.186875 | 645 | 48.951284 | 86.06089438629877 | 107 | true |

## Reproduce

```sh
cargo build --offline --locked --release -p lsm-schemaless-bench
cargo test --offline --locked -p lsm-cloud --test s3_live -- --ignored
target/release/lsm-schemaless-bench stage7 bench-data/jsonbench-run bench-data/stage6-work
```
