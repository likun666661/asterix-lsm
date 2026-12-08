# Stage 6.10 megapage packing and page confiscation raw report

The 16 KiB default with 0.25 tolerance added 1.12% to the 4,096-row file and reduced extra-page splits by 56.1%. Full document assembly on that table went from 35,793 to 242 positioned reads. All 13 layouts reproduced all 943,687 live documents and all SQ1–SQ7 answers. Shared cache reservations returned to zero after every measured flush and compaction.

## Reproduction

The release benchmark ran all three experiments in one process on December 8, 2026, with rustc 1.100.1 on an Apple M5 with 10 cores, 32 GiB RAM, and macOS 26.5.1 (25F80). The workload ran serially after the workspace test suite exited. The pre-run host snapshot reported 44.8% CPU idle. The run took 258.16 s with a peak resident set of 1,074,741,248 bytes.

```sh
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage610 bench-data/jsonbench-run bench-data/stage610-final-work
```

The driver flushed 1,000,000 native and 50,000 churn events into ASTRSC03 runs, applied 12,503 source bitmap invalidations for 12,500 delete events, and compacted them into a canonical unpacked ASTRSC05 input with 989,399 physical rows. The layouts in Experiments A and B were all built by compacting that same input. Each table was compared in key order with the independent live CSV using `JsonValue::semantic_eq`, including checking the live/dead mask and physical row count.

| Input | SHA-256 |
| --- | --- |
| `native.csv` | `724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee` |
| `churn.csv` | `bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a` |
| `live-model.csv` | `85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a` |

Cold measurements start with Page Zero already open. SQ queries clear the decoded block cache before each cold sample and immediately repeat for a warm sample. Point reads and projection/assembly sweeps bypass the decoded cache for every sample. The operating-system file cache was available throughout, and full semantic verification touched each file before its timings. `preads` counts actual positioned-read calls, and `bytes_read` counts bytes returned to userspace, including gaps crossed by coalescing. The raw CSVs hold the three samples per timed read workload. Tables here use their medians. File MB is decimal and cache MiB is binary.

## Implementation

ASTRSC05 keeps ASTRSC04 array delimiters. It stores the physical page size and the total payload and padding lengths in a fixed-length CRC-framed Page Zero. Using an uncompressed metadata frame lets the writer compute absolute file offsets before serializing the directory. The payload contains typed columns, Shared Data buckets, and a separate KeySeqBlock. The decoder checks each range against the leaf payload bounds and rejects overlaps and inconsistent padding totals at open. ASTRSC01 through ASTRSC04 retain their original decoders. The frozen 550-byte ASTRSC04 fixture was written before the format change in commit `7c3615a`. Its SHA-256 is `67d37628d360c519a93c010e6746015ac3b29c4666a2f5313132c882ccf8b3ac`.

Packed columns are ordered by descending wire size with column ID breaking ties. A column that fits in the current page uses the remaining space. If it cannot fit, the writer pads to the next boundary when the remainder is within the tolerance. Batch readers merge requested column ranges on the same or adjacent physical pages, up to a 1 MiB combined span. Individual column reads continue to fetch their exact wire ranges. [Alkowaileet and Carey, PVLDB 2022, §4.2–4.3 and Figure 6](https://www.vldb.org/pvldb/vol15/p2085-alkowaileet.pdf)

A write lease temporarily reduces the distributed shard capacity. Each shard evicts from its LRU tail to fit. The writer reserves encoded staging bytes in page-size increments for blocks larger than the 4 KiB scratch threshold. Reservations cover staged wire buffers. Source documents, decoded read handles retained by callers, encoder temporaries, and filesystem caching sit outside this budget. The writer drops its lease after emitting and flushing each leaf, including on error or panic.

## Experiment A — Empty-page tolerance

The 4,096-row sweep covers five tolerances at each of 16 and 32 KiB. The unpacked control writes schema-order columns and disables coalescing. Its offsets are scored against both page grids for layout comparison. The 15,000-row runs repeat the unpacked and default layouts. Each physical page total sums the pages touched by reading each column individually, so a shared page can count several times. A cross-page split means a column spans one more page than it would from an aligned start.

| Rows/leaf | Grid (KiB) | Layout | Tolerance | File MB | Padding MB | Padding % | Column pages | Extra-page splits |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4,096 | 16 | unpacked | — | 183.971 | 0.000 | 0.00 | 45,776 | 2,493 |
| 4,096 | 32 | unpacked | — | 183.971 | 0.000 | 0.00 | 40,780 | 1,916 |
| 4,096 | 16 | packed | 0.00 | 183.971 | 0.000 | 0.00 | 45,776 | 2,493 |
| 4,096 | 16 | packed | 0.10 | 184.548 | 0.578 | 0.31 | 44,820 | 1,537 |
| 4,096 | 16 | packed | 0.25 | 186.028 | 2.057 | 1.11 | 44,378 | 1,095 |
| 4,096 | 16 | packed | 0.50 | 190.697 | 6.726 | 3.53 | 43,838 | 555 |
| 4,096 | 16 | packed | 1.00 | 206.639 | 22.668 | 10.97 | 43,283 | 0 |
| 4,096 | 32 | packed | 0.00 | 183.971 | 0.000 | 0.00 | 40,780 | 1,916 |
| 4,096 | 32 | packed | 0.10 | 184.699 | 0.728 | 0.39 | 40,142 | 1,278 |
| 4,096 | 32 | packed | 0.25 | 187.393 | 3.423 | 1.83 | 39,717 | 853 |
| 4,096 | 32 | packed | 0.50 | 193.050 | 9.080 | 4.70 | 39,422 | 558 |
| 4,096 | 32 | packed | 1.00 | 217.757 | 33.787 | 15.52 | 38,864 | 0 |
| 15,000 | 16 | unpacked | — | 180.232 | 0.000 | 0.00 | 22,186 | 1,089 |
| 15,000 | 32 | unpacked | — | 180.232 | 0.000 | 0.00 | 17,250 | 811 |
| 15,000 | 16 | packed | 0.25 | 181.382 | 1.150 | 0.63 | 21,490 | 393 |

At 4,096 rows, 16 KiB and 0.25 tolerance reduced extra-page splits from 2,493 to 1,095 for 2.057 MB of padding. Tolerance 0 added zero padding at either page size. Tolerance 1 eliminated extra-page splits at both page sizes, with the file growth shown above.

The SQ1–SQ7 answers matched the recorded DuckDB Struct oracle in all 546 timed samples. For each leaf limit and query, all layouts issued the same number of positioned reads and read the same number of bytes. All warm samples issued zero reads. The default packed layout’s cold SQ2 median rose by 13.0% at 4,096 rows and fell by 0.2% at 15,000 rows. [Stage 6.6 query oracle](stage6.6-typed-vectors-queries.csv)

| Rows/leaf | Query | Cold preads | Cold bytes | Unpacked cold ms | Packed cold ms | Unpacked warm ms | Packed warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 4,096 | SQ1 | 242 | 514,243 | 9.354 | 10.136 | 1.971 | 2.067 |
| 4,096 | SQ2 | 242 | 4,926,221 | 39.692 | 44.841 | 18.677 | 20.135 |
| 4,096 | SQ3 | 484 | 10,773,992 | 24.379 | 25.327 | 2.507 | 2.549 |
| 4,096 | SQ4 | 242 | 234,164 | 3.882 | 3.945 | 2.178 | 2.025 |
| 4,096 | SQ5 | 242 | 115,577 | 4.853 | 4.956 | 1.500 | 1.574 |
| 4,096 | SQ6 | 242 | 92,164 | 2.356 | 2.474 | 1.429 | 1.516 |
| 4,096 | SQ7 | 0 | 0 | 0.026 | 0.028 | 0.026 | 0.029 |
| 15,000 | SQ1 | 66 | 475,674 | 8.785 | 8.722 | 1.757 | 1.725 |
| 15,000 | SQ2 | 66 | 4,907,335 | 40.502 | 40.432 | 18.888 | 19.429 |
| 15,000 | SQ3 | 132 | 10,923,097 | 23.402 | 23.463 | 2.236 | 2.264 |
| 15,000 | SQ4 | 66 | 223,493 | 3.493 | 3.475 | 1.906 | 1.806 |
| 15,000 | SQ5 | 66 | 90,617 | 4.991 | 4.871 | 1.439 | 1.434 |
| 15,000 | SQ6 | 66 | 75,202 | 2.118 | 2.057 | 1.357 | 1.361 |
| 15,000 | SQ7 | 0 | 0 | 0.007 | 0.007 | 0.007 | 0.007 |

The 1,000 point keys are evenly spaced through the sorted live model. The 10-column projection reads the first ten paths from the ranked selection described below across every leaf. Arrows in the I/O tables go from unpacked to packed.

| Rows/leaf | Workload | Preads | Bytes read | Median ms |
| --- | --- | --- | --- | --- |
| 4,096 | 1,000 point reads | 148,969 → 2,000 | 749,114,191 → 757,166,139 | 2,038.224 → 2,074.013 |
| 4,096 | 10 columns | 2,420 → 614 | 16,292,493 → 21,749,914 | 78.146 → 79.975 |
| 15,000 | 1,000 point reads | 187,576 → 4,000 | 2,714,657,012 → 2,730,757,770 | 8,134.762 → 8,308.306 |
| 15,000 | 10 columns | 660 → 221 | 15,944,051 → 18,154,342 | 73.654 → 75.087 |

[Experiment A CSV](stage6.10-megapage-tolerance.csv)

## Experiment B — Cold sparse projections and full documents

The projection uses the most frequent string variants whose physical value counts are between 0.1% and 10% of the live document count. The selection is fixed across layouts and includes text, languages, reply CIDs and URIs, facet features, embed images, display names, and avatar references. The five-column workload takes the first five ranked paths. Both variants materialize the same requested column cells and count the values. Full assembly reconstructs every live document. Each sample checked the output count.

| Rows/leaf | Workload | Preads | Bytes read | Median ms | Pread reduction |
| --- | --- | --- | --- | --- | --- |
| 4,096 | 5 columns | 1,210 → 705 | 14,029,580 → 14,947,596 | 53.264 → 54.826 | 1.72× |
| 4,096 | 15 columns | 3,630 → 554 | 17,629,186 → 25,381,113 | 103.893 → 103.978 | 6.55× |
| 4,096 | Full assembly | 35,793 → 242 | 163,503,458 → 165,452,609 | 1,533.623 → 1,593.865 | 147.90× |
| 15,000 | 5 columns | 330 → 198 | 13,853,078 → 13,920,634 | 48.890 → 49.041 | 1.67× |
| 15,000 | 15 columns | 990 → 220 | 17,229,364 → 20,751,872 | 94.832 → 94.909 | 4.50× |
| 15,000 | Full assembly | 12,318 → 198 | 161,635,642 → 162,699,502 | 1,633.142 → 1,685.745 | 62.21× |

At 4,096 rows, the 15-column projection issued 84.7% fewer reads and returned 44.0% more bytes because spans crossed gaps between requested columns. Full assembly’s 147.9× read reduction came with a median latency of 1,593.9 ms versus 1,533.6 ms unpacked. The timings describe cached-file reads and decoding on this machine.

[Experiment B CSV](stage6.10-multicol-iops.csv)

## Experiment C — Shared and dedicated write budgets

Each test used the same 16 evenly spaced leaves of the 4,096-row packed table for SQ1–SQ6. For each write operation, all trials reused the same table instance and shard mapping, clearing the read entries between trials. One cycle primed the read cache, then three cycles supplied the steady hit/miss measurements. A fourth measured cycle ran immediately after the write. The dedicated mode split the configured budget evenly between the read cache and a separately metered staging budget. Shared mode used the full configured cache for reads between leaves and charged the same staging allocations to it during writes. The flush wrote all 943,687 sorted live documents. Compaction read the 989,399-row canonical table with its decoded cache bypassed, isolating the effect of confiscation on the resident query working set. Both modes used identical output options. The timings are single observations, and flush timings sum writer creation, leaf appends, and publication. The CSV also records end-to-end time including the source CSV reads and JSON parsing for flush.

| Total MiB | Write | Steady hit rate | Steady misses | Post-write misses | Peak shared bytes | Shared evictions | Write ms | Bytes reserved after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 4 | flush | 17.9% → 20.5% | 276 → 267 | 92 → 91 | 933,888 | 8 | 1,521.6 → 1,583.3 | 0 |
| 4 | compact | 12.5% → 26.8% | 294 → 246 | 98 → 84 | 901,120 | 10 | 1,764.1 → 1,799.2 | 0 |
| 8 | flush | 20.5% → 85.7% | 267 → 48 | 89 → 17 | 933,888 | 1 | 1,557.4 → 1,617.0 | 0 |
| 8 | compact | 26.8% → 69.6% | 246 → 102 | 82 → 34 | 901,120 | 1 | 2,079.2 → 1,819.8 | 0 |
| 16 | flush | 85.7% → 100.0% | 48 → 0 | 16 → 0 | 933,888 | 0 | 1,561.1 → 1,504.2 | 0 |
| 16 | compact | 69.6% → 100.0% | 102 → 0 | 34 → 0 | 901,120 | 0 | 2,098.6 → 1,792.4 | 0 |

The arrows compare dedicated with shared mode. Shared mode restored the full configured capacity immediately in all six runs. The largest reservation was 933,888 bytes. The first query cycle after writing measures how many cached entries survived the temporary capacity reductions.

[Experiment C CSV](stage6.10-page-confiscation.csv)

## Verification

- The layout test verifies exact offsets and zero-filled padding at tolerances 0, 0.25, and 1. It rewrites CRC-correct directories to check column–column, column–Shared Data, and column–key collisions and a slice outside the payload.
- The leaf with 50 sparse columns has 51 typed frames including its root. Prefetch and cold assembly use one read on the packed layout versus 51 on the unpacked control. A second prefetch against the decoded cache adds zero reads.
- Two concurrent readers sampled the budget while a 1 MiB cache serviced explicit reservations and leaf writes. Tests also cover rollback after a partially reserved leaf exhausts the cache, an OS write error, unwind, overlapping leases, and a resize with active leases.
- Four frozen fixtures exercise point lookups, document assembly, vectorized queries, and migration from ASTRSC01–04 to ASTRSC05. The migrated tables are checked against the originals. Historical ASTRSC03 and ASTRSC04 writers still reproduce the frozen bytes.
- `cargo test --workspace` passed with 89 tests, zero failures, and 3 existing ignored tests. `cargo clippy --workspace --all-targets -- -D warnings` passed. Both completed with zero warnings.
- `crates/lsm-engine/Cargo.toml` and `Cargo.lock` are byte-identical to the pre-stage baseline.
