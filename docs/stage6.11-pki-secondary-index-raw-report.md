# Stage 6.11 PKI and secondary indexing raw report

## Reproduction

The release benchmark ran on December 8, 2026, on an Apple M5 with 10 cores, 32 GB of memory, macOS 26.5.1 (25F80), and rustc 1.100.1. The driver completed both experiments in 72.94 s.

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage611 bench-data/jsonbench-run bench-data/stage6-work
```

Both ASTRSC05 tables were built from the same PK-ordered, reconciled Bluesky snapshot with 943,687 live documents. The input was `bench-data/jsonbench-run/live-model.csv` (SHA-256 `85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a`). The tables use 16 KiB megapages and 0.25 packing tolerance at 4,096 rows/leaf (231 leaves, 181,727,111 bytes) and 15,000 rows/leaf (63 leaves, 177,172,686 bytes). Unit and integration tests exercise the live masks, transient bitmap deletes, Shared Data and legacy overflow, and read compatibility with ASTRSC01–05. The development specification defines the projection order and experimental matrix. [Stage 6.11 spec](../SPEC-STAGE6.11-PKI-SECONDARY-INDEX.md)

## Experiment A — Secondary-index range queries

The inclusive timestamp bounds come from windows centered on the median of all live `$.time_us` values, with any tied endpoints included in full. Each width uses the first 1, 5, or 10 projection paths from the spec. A row counts once per path if it has any non-null value there. Full-document samples assemble the matching rows. The 10% tier uses the full scan and sorted batch, as allowed by the spec.

Each strategy has three paired cold and warm samples. Cold starts with Page Zero and SSTable metadata resident and the decoded AMAX and secondary caches cleared. Warm repeats that query immediately. The AMAX cache budget was 2 GiB for both layouts, and the OS file cache was available. The naive strategy processes secondary postings in timestamp order and projects each PK immediately, using the same cache throughout the query. AMAX byte and pread counters include actual positioned reads, including gaps crossed by coalescing. Secondary index lookup, PK sorting, and primary evaluation timings are recorded separately.

All 672 query samples matched the full-scan answer. Full-document samples compare row identities and semantic JSON values exactly and verify a per-layout document hash. Checksums, comparisons, and per-leaf I/O assertions run outside the timed query. All 240 sorted samples verified zero key, typed-column, and Shared Data reads on untouched leaves. Each cold sorted query read exactly one key block per touched leaf. [Experiment A samples](stage6.11-table3-secondary-index.csv)

### Observed crossover

The sorted batch beat the full scan in 16 of 16 layout, projection, and temperature combinations at 0.001%. On cold one-column queries, the sorted batch and scan took 0.232 and 5.357 ms at 4,096 rows/leaf, and 0.765 and 5.046 ms at 15,000 rows/leaf. The full scan won 16 of 16 combinations at 10%. The intermediate tiers depend on projection width, leaf size, and cache temperature. The scan prunes timestamp ranges from Page Zero, filters the timestamp column, and fetches projection columns only in leaves with selected rows.

At 1% selectivity, sorted batching reduced warm full-document latency from 97.85 to 26.70 ms at 4,096 rows/leaf and 101.88 to 24.91 ms at 15,000 rows/leaf compared with timestamp-order point probes. Reusing decoded blocks within the naive query lets repeated leaf visits hit cache, so its cold key-block bytes can equal those of the sorted cursor even when primary evaluation is slower.

### Timestamp windows

| Target | Matched live rows | Lower time (µs) | Upper time (µs) |
| --- | --- | --- | --- |
| 0.001% | 9 | 1732206784406207 | 1732206784409586 |
| 0.01% | 94 | 1732206784388238 | 1732206784426564 |
| 0.1% | 944 | 1732206783980026 | 1732206784784446 |
| 1.0% | 9,437 | 1732206779942827 | 1732206787995242 |
| 10.0% | 94,369 | 1732206741987943 | 1732206824164272 |

### Median wall time (ms)

| Rows/leaf | Target | Projection | Cold scan | Cold naive | Cold sorted | Warm scan | Warm naive | Warm sorted |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4096 | 0.001% | 1 | 5.36 | 0.26 | 0.23 | 0.36 | 0.01 | 0.01 |
| 4096 | 0.001% | 5 | 5.11 | 0.70 | 0.67 | 0.31 | 0.01 | 0.01 |
| 4096 | 0.001% | 10 | 5.71 | 1.68 | 1.65 | 0.30 | 0.01 | 0.01 |
| 4096 | 0.001% | full_doc | 11.70 | 7.69 | 7.56 | 0.34 | 0.06 | 0.05 |
| 4096 | 0.01% | 1 | 6.47 | 3.88 | 3.70 | 0.37 | 0.12 | 0.10 |
| 4096 | 0.01% | 5 | 14.28 | 11.95 | 11.84 | 0.41 | 0.20 | 0.19 |
| 4096 | 0.01% | 10 | 30.41 | 28.57 | 28.38 | 0.50 | 0.34 | 0.29 |
| 4096 | 0.01% | full_doc | 121.42 | 119.69 | 117.66 | 1.19 | 1.02 | 0.89 |
| 4096 | 0.1% | 1 | 11.59 | 15.31 | 14.30 | 0.46 | 1.05 | 1.03 |
| 4096 | 0.1% | 5 | 41.27 | 45.15 | 43.61 | 0.71 | 1.47 | 1.22 |
| 4096 | 0.1% | 10 | 101.56 | 107.35 | 103.54 | 1.06 | 2.51 | 1.50 |
| 4096 | 0.1% | full_doc | 430.03 | 444.16 | 436.08 | 5.51 | 11.36 | 6.03 |
| 4096 | 1.0% | 1 | 11.85 | 23.87 | 17.08 | 0.63 | 7.58 | 3.06 |
| 4096 | 1.0% | 5 | 41.54 | 57.21 | 46.54 | 0.98 | 10.69 | 3.35 |
| 4096 | 1.0% | 10 | 101.87 | 123.46 | 108.67 | 1.53 | 16.31 | 4.00 |
| 4096 | 1.0% | full_doc | 459.41 | 547.44 | 460.27 | 24.05 | 97.85 | 26.70 |
| 4096 | 10.0% | 1 | 12.63 | — | 32.92 | 1.29 | — | 16.14 |
| 4096 | 10.0% | 5 | 43.81 | — | 65.42 | 2.07 | — | 16.88 |
| 4096 | 10.0% | 10 | 106.53 | — | 130.64 | 3.14 | — | 19.19 |
| 4096 | 10.0% | full_doc | 522.58 | — | 557.59 | 83.37 | — | 108.82 |
| 15000 | 0.001% | 1 | 5.05 | 0.98 | 0.77 | 0.41 | 0.01 | 0.01 |
| 15000 | 0.001% | 5 | 6.77 | 2.81 | 2.79 | 0.39 | 0.02 | 0.02 |
| 15000 | 0.001% | 10 | 10.83 | 6.70 | 6.68 | 0.31 | 0.04 | 0.03 |
| 15000 | 0.001% | full_doc | 36.71 | 33.29 | 32.85 | 0.34 | 0.09 | 0.08 |
| 15000 | 0.01% | 1 | 8.82 | 8.98 | 8.72 | 0.28 | 0.12 | 0.15 |
| 15000 | 0.01% | 5 | 27.70 | 28.04 | 27.90 | 0.35 | 0.20 | 0.20 |
| 15000 | 0.01% | 10 | 66.85 | 66.97 | 66.69 | 0.39 | 0.28 | 0.27 |
| 15000 | 0.01% | full_doc | 318.16 | 321.29 | 313.59 | 1.18 | 1.32 | 1.00 |
| 15000 | 0.1% | 1 | 11.10 | 14.26 | 13.52 | 0.32 | 0.67 | 0.69 |
| 15000 | 0.1% | 5 | 40.41 | 44.01 | 42.24 | 0.43 | 1.06 | 0.87 |
| 15000 | 0.1% | 10 | 105.51 | 105.83 | 103.03 | 0.55 | 1.64 | 1.03 |
| 15000 | 0.1% | full_doc | 488.57 | 496.50 | 489.55 | 4.52 | 9.99 | 4.98 |
| 15000 | 1.0% | 1 | 11.01 | 21.99 | 15.70 | 0.48 | 6.70 | 2.51 |
| 15000 | 1.0% | 5 | 40.21 | 55.78 | 45.58 | 0.76 | 11.99 | 2.90 |
| 15000 | 1.0% | 10 | 103.82 | 126.16 | 106.92 | 1.22 | 19.24 | 3.58 |
| 15000 | 1.0% | full_doc | 508.04 | 590.88 | 507.49 | 24.70 | 101.88 | 24.91 |
| 15000 | 10.0% | 1 | 12.08 | — | 33.16 | 1.12 | — | 15.94 |
| 15000 | 10.0% | 5 | 41.95 | — | 65.18 | 1.64 | — | 16.64 |
| 15000 | 10.0% | 10 | 102.23 | — | 123.71 | 2.46 | — | 17.69 |
| 15000 | 10.0% | full_doc | 555.89 | — | 580.15 | 79.19 | — | 92.59 |

## Experiment B — PKI maintenance

Each trial applies 50,000 upserts to a fresh on-disk copy of the same compacted secondary index, with a separate PKI copy in With-PKI. AMAX starts with a cold decoded cache, which stays active across the batch. Existing keys are spread across the snapshot. Fresh keys use distinct suffixes on spread-out source keys so the primary search normally reaches a candidate leaf. The timed portion includes membership probes, AMAX point lookups, scalar reads on updates, and durable grouped index writes. Compaction and verification follow the timed portion.

Both modes emitted the exact same anti-matter entries and produced the same complete secondary contents for every layout and ratio. The verifier compared every posting with an independent expected key-to-timestamp map and checked final cardinalities of 993,687, 983,687, and 943,687. [Experiment B samples](stage6.11-pki-upsert.csv)

Every paired cell below is No-PKI / With-PKI. MB is decimal.

| Rows/leaf | Updates | Anti-matter | AMAX key probes | AMAX preads | AMAX key-block MB | Ops/s |
| --- | --- | --- | --- | --- | --- | --- |
| 4096 | 0% | 0 | 50,000 / 0 | 231 / 0 | 14.48 / 0.00 | 733,301 / 441,832 |
| 4096 | 20% | 10,000 | 50,000 / 10,000 | 462 / 462 | 14.48 / 14.48 | 606,920 / 122,901 |
| 4096 | 100% | 50,000 | 50,000 / 50,000 | 462 / 462 | 14.48 / 14.48 | 567,347 / 67,638 |
| 15000 | 0% | 0 | 50,000 / 0 | 63 / 0 | 14.45 / 0.00 | 770,973 / 398,638 |
| 15000 | 20% | 10,000 | 50,000 / 10,000 | 126 / 126 | 14.45 / 14.45 | 670,511 / 134,341 |
| 15000 | 100% | 50,000 | 50,000 / 50,000 | 126 / 126 | 14.45 / 14.45 | 483,204 / 62,698 |

With-PKI eliminated all AMAX I/O at 0% updates and reduced AMAX probes by 80% at 20%. At 20%, the existing keys still reached every leaf, so both modes read the same AMAX bytes. With-PKI had lower end-to-end throughput at all three update ratios. The cold-start No-PKI case cached the primary blocks on first access and reused them across the 50,000 operations, while With-PKI also paid for LSM membership and writes.

The compacted baseline used 40,243,759 PKI SSTable bytes and 86,108,997 secondary SSTable bytes. Across the 0%, 20%, and 100% ratios, With-PKI finished at 42,307,389, 41,889,276, 40,247,698 PKI bytes and 91,393,075, 91,463,173, 91,726,298 secondary bytes. Footprints sum current SSTables and exclude WAL and manifest files.
