# Stage 5.6 indexed MemBatch benchmark

Suites A and C ran serially on an Apple M5 with four performance cores, six efficiency cores, 32 GiB RAM, and macOS 26.5.1 (25F80), using Rust 1.100.1. The host sample just before Suite A was 2026-12-08T16:06:12+0800. The second CPU sample reported 14.1% user, 7.74% sys, 78.23% idle.

BGL.zip SHA-256 `d67fd82a711aea0157a9b83175892c6ee60e384a2ddf5bc51f39118453816da8`.

## Suite C mixed HTAP

Each phase started from a fresh settled copy of the 4,697,963-row BGL snapshot. Four readers alternated BGL3 and BGL6. In the mixed phase one writer appended 1,000 rows per durable commit. Each configuration used a one-second warmup and a ten-second measured window.

| Engine | Read-only QPS | Mixed read QPS | Mixed commits | Durable rows/s | Commit p50 / p95 / p99 (ms) | BGL3 mixed p50 / p95 / p99 (ms) | BGL6 mixed p50 / p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Before · Stage 5.5 BlockFst | 3,481.4 | 49.8 | 250 | 25,000 | 42.904 / 58.874 / 67.579 | 83.982 / 111.995 / 124.906 | 88.299 / 118.561 / 128.941 |
| After · Stage 5.6 BlockFst | 3,223.2 | 512.6 | 1,481 | 148,100 | 4.910 / 7.970 / 24.657 | 2.768 / 4.572 / 15.056 | 10.347 / 26.820 / 32.494 |
| Tantivy-MultiSeg · rerun | 166.4 | 92.0 | 157 | 15,700 | 54.163 / 115.982 / 122.026 | 40.852 / 46.326 / 47.513 | 37.187 / 139.757 / 143.309 |

Stage 5.6 delivered 10.29× the prior mixed read QPS and 5.92× the prior durable write rate. BlockFst read-only QPS was 7.4% lower. Against the Tantivy rerun, BlockFst delivered 5.57× the mixed read QPS and 9.43× the durable write rate. The Stage 5.5 Tantivy run recorded 95.8 mixed QPS and 15,500 durable rows/s.

The writer cycled the 50,000 real BGL tail records with increasing row IDs and timestamps starting at 1136390405. Commit timing included batch assembly and WAL sync, or Tantivy commit and reader reload. BGL6 began with zero matches and accumulated matches as the writer progressed. Its latency includes materializing a growing result set. Asterix-lsm's 64 MiB memtable budget now includes the postings, columns, bitmaps, and key-location index, so flush cadence can differ from Stage 5.5.

The bulk snapshots started with 82 SSTables for BlockFst and four segments for Tantivy. Every query matched a complete batch prefix for both row count and integer sum. Each reader's counts were monotonic, and both engines reopened with the expected final counts and answers.

| Stage 5.6 phase | Measured BGL6 / BGL3 queries | Measured BGL6 rows | Readers with BGL6 growth | Acknowledged commits | Reopened rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| asterix-lsm-BlockFst · read-only | 16,118 / 16,114 | 0–0 | 0/4 | 0 | 4,697,963 |
| asterix-lsm-BlockFst · mixed-htap | 2,562 / 2,564 | 124,023–1,333,773 | 4/4 | 1,638 | 6,335,963 |
| Tantivy-MultiSeg · read-only | 834 / 830 | 0–0 | 0/4 | 0 | 4,697,963 |
| Tantivy-MultiSeg · mixed-htap | 462 / 458 | 9,229–136,991 | 4/4 | 174 | 4,871,963 |

## Suite A read sanity check

All runs used the 4,747,963-row settled BGL snapshot. After cache priming, each configuration used a one-second warmup and a five-second measured window. Readers ran one query thread each. The run timed 1,729,774 queries across 1, 2, 4, and 8 readers, checking every answer against the corpus oracle. The table shows the eight-reader results.

| Engine | Query | Stage 5.5 QPS | Stage 5.6 QPS | Change |
| --- | --- | ---: | ---: | ---: |
| asterix-lsm-DirectFst | BGL3 | 3,077.6 | 2,742.8 | -10.9% |
| asterix-lsm-DirectFst | BGL6 | 34,072.8 | 33,032.0 | -3.1% |
| asterix-lsm-DirectFst | BGL2 | 24,992.8 | 24,265.4 | -2.9% |
| asterix-lsm-BlockFst | BGL3 | 2,695.8 | 2,693.0 | -0.1% |
| asterix-lsm-BlockFst | BGL6 | 29,813.8 | 33,013.6 | +10.7% |
| asterix-lsm-BlockFst | BGL2 | 14,867.2 | 15,379.8 | +3.4% |
| Tantivy-MultiSeg | BGL3 | 50.0 | 53.2 | +6.4% |
| Tantivy-MultiSeg | BGL6 | 2,009.8 | 2,040.6 | +1.5% |
| Tantivy-MultiSeg | BGL2 | 8,126.2 | 8,011.0 | -1.4% |

The settled Suite A snapshots had 83 SSTables each for DirectFst and BlockFst, and 12 segments for Tantivy-MultiSeg. Stage 5.5 had 78 SSTables for each asterix-lsm layout and 12 Tantivy segments.

Throughput and percentiles include operations that started and finished inside the measured window. Reopened counts include acknowledged warmup and boundary commits. Percentiles use nearest rank. There was one measured window per configuration.

## Reproduction

Workspace verification passed with 62 tests and three crash helper tests left to their parent tests. Strict Clippy and the release build completed without warnings.

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-logbench
target/release/lsm-logbench prepare bench-data/logbench bench-data/stage5-membatch-run
target/release/lsm-logbench concurrency bench-data/stage5-membatch-run bench-data/stage5-membatch-output --suites a,c
```

[Stage 5.6 mixed HTAP CSV](stage5-membatch-mixed-htap.csv) · [Stage 5.6 read QPS CSV](stage5-membatch-read-qps.csv) · [Stage 5.5 protocol and baseline](stage5-concurrency-raw-report.md)
