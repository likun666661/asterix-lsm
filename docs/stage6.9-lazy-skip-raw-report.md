# Stage 6.9 lazy batched reconciliation raw report

Stage 6.9 applies the AMAX read strategy in §4.4 to a sorted row-major memory snapshot and immutable AMAX runs. LazyBatched selects versions by primary key, sequence number, and liveness before scanning projected columns in leaf batches. A bitmap invalidation acts as a tombstone at the affected version's sequence. A leaf can bypass key-block reads when its inclusive key range contains no competing memory or disk keys according to the available range metadata and its bitmap slice has no deletes. A leaf with zero surviving rows requests zero column pages. [Alkowaileet and Carey, PVLDB 2022, §4.4](https://www.vldb.org/pvldb/vol15/p2085-alkowaileet.pdf)

EagerCursor enters every leaf, decodes the projected pages before selecting winners, and evaluates the winners row by row using the pinned projections. It opens both SQ3 projections on entry. LazyBatched can use the integer zone map and defer reading the text projection until selected rows satisfy the predicate. The compacted baseline uses the existing single-run leaf operators without key reconciliation.

## Reproduction

```sh
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage69 bench-data/jsonbench-run bench-data/stage69-work
```

Each query ran on one thread with ASTRSC04 and a 4,096-row leaf limit. Both experiments ran in one release-binary invocation on December 8, 2026, with rustc 1.100.1 on an Apple M5 with 10 cores, 32 GiB RAM, and macOS 26.5.1 (25F80).

Each trial ran three cold/warm pairs. Experiment A rotated EagerCursor, LazyBatched, and CompactedSingleRun through first position. Experiment B alternated which mode ran first. Cold clears the relevant tables from the shared 256 MiB engine cache after opening Page Zero. Warm immediately repeats the query. The operating system's file cache was available throughout. Timings exclude input preparation, table opening, cache clearing, counter collection, and answer verification. The byte counts measure engine cache misses, including typed pages and SharedData buckets under column bytes. The driver checked that total engine read bytes equaled column bytes plus KeySeqBlock bytes for every sample. CSV query numbers correspond to SQ1–SQ7.

| Input | SHA-256 |
| --- | --- |
| `native.csv` | `724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee` |
| `churn.csv` | `bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a` |
| `live-model.csv` | `85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a` |

The invocation took 26.34 s with a peak resident set of 755,777,536 bytes according to macOS `time`. The host CPU sample just before the run reported 20.40% user, 12.48% sys, 67.10% idle.

All 558 timed samples matched their complete expected answers. Every warm sample reported zero engine read bytes.

## Experiment A — Uncompacted Bluesky 1M

The 1,000,000 chronological native events produced 16 ASTRSC04 runs in chunks of 65,536 events, retaining native tombstones and keeping the latest version of each key within its chunk. The upper MemComponent held all 50,000 distinct churn keys, including 37,500 edits and 12,500 tombstones. The independent compacted baseline included those same churn records via a separately flushed run. All 943,687 compacted live documents matched the sorted replay model by key and `JsonValue::semantic_eq`, and the compacted file contained 989,399 physical rows. All SQ1–SQ7 samples matched the previous DuckDB Struct answers exactly, including all aggregate groups. [Stage 6.6 exact answers](stage6.6-typed-vectors-queries.csv)

The native runs held 994,035 physical rows across 245 leaves. The compacted file contained 242 leaves. Preparation and compaction took 7,223.990 ms and replay validation took 3,334.337 ms. Across SQ1–SQ7 LazyBatched reconciled 906,187 disk winners and 37,500 memory winners, eliminating 87,848 disk rows. Every leaf overlapped a competing component and contributed surviving rows. Both modes read 24,272,306 cold KeySeqBlock bytes per query.

| Query | Eager cold ms | Lazy cold ms | Compacted cold ms | Eager warm ms | Lazy warm ms | Compacted warm ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| SQ1 | 159.468 | 130.458 | 9.399 | 136.693 | 110.684 | 1.797 |
| SQ2 | 200.904 | 191.295 | 44.474 | 151.208 | 151.079 | 18.456 |
| SQ3 | 167.913 | 142.371 | 26.412 | 129.383 | 125.477 | 2.643 |
| SQ4 | 151.369 | 167.967 | 4.705 | 156.553 | 126.899 | 2.541 |
| SQ5 | 146.624 | 139.649 | 5.119 | 132.355 | 123.986 | 1.679 |
| SQ6 | 134.837 | 127.791 | 2.831 | 123.614 | 115.333 | 1.505 |
| SQ7 | 159.948 | 142.255 | 0.153 | 127.227 | 112.641 | 0.035 |

| Query | Eager cold column bytes | Lazy cold column bytes | Compacted cold column bytes | Eager cold total bytes | Lazy cold total bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQ1 | 625,281 | 625,281 | 514,243 | 24,897,587 | 24,897,587 |
| SQ2 | 11,365,989 | 11,365,989 | 4,926,221 | 35,638,295 | 35,638,295 |
| SQ3 | 10,572,166 | 868,608 | 10,773,992 | 34,844,472 | 25,140,914 |
| SQ4 | 271,586 | 271,586 | 234,164 | 24,543,892 | 24,543,892 |
| SQ5 | 124,266 | 124,266 | 115,577 | 24,396,572 | 24,396,572 |
| SQ6 | 99,142 | 99,142 | 92,164 | 24,371,448 | 24,371,448 |
| SQ7 | 10,025,230 | 10,019,689 | 0 | 34,297,536 | 34,291,995 |

LazyBatched reduced median cold latency on six of seven queries. SQ1 fell from 159.468 ms to 130.458 ms. Cold SQ4 rose from 151.369 ms to 167.967 ms, with identical column read bytes. SQ3 read 91.8% fewer column bytes and 27.8% fewer engine page bytes after predicate pushdown and late materialization. For SQ7, the uncompacted stack still needed variant pages to count partially selected leaves. The compacted run answered SQ7 from Page Zero and had lower median latency on every query.

[Experiment A raw samples](stage6.9-reconcile-bluesky.csv)

## Experiment B — Shadowing sweep

The base held the first 50,000 PK-sorted live Bluesky documents across twelve full leaves and one 848-row leaf. Contiguous targets use the nearest whole leaf count, with half rounded up. Every fourth overridden row is a tombstone. Upserts retain the original Bluesky document with `time_us` set to the SQ3 lower bound plus the base ordinal. The scattered control upserts every other row within each base leaf, exactly 25,000 rows and zero whole leaves, with the same time update and zero tombstones. It tests selected-row evaluation when each base leaf still contributes survivors.

Each scenario used the same overrides in memory and in a second immutable run. The driver checked each answer against a compacted file built from the base and the disk copy of the overrides. For each LazyBatched sample, it checked the expected number of fully shadowed leaves and asserted zero bytes for every typed column and SharedData bucket on those base leaves.

| Shadow placement | Target | Base leaves fully shadowed | Rows overridden | Tombstones | Live docs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Contiguous | 0% | 0 | 0 | 0 | 50,000 |
| Contiguous | 25% | 3 | 12,288 | 3,072 | 46,928 |
| Contiguous | 50% | 7 | 28,672 | 7,168 | 42,832 |
| Contiguous | 75% | 10 | 40,960 | 10,240 | 39,760 |
| Contiguous | 100% | 13 | 50,000 | 12,500 | 37,500 |
| Scattered | 50% | 0 | 25,000 | 0 | 50,000 |

The timing columns are sums of the three per-query medians for SQ1, SQ3, and SQ6. The column-byte columns sum the corresponding cold medians. The CSV records the individual query samples.

| Upper | Shadow placement | Target | Eager cold ms | Lazy cold ms | Eager warm ms | Lazy warm ms | Eager cold column bytes | Lazy cold column bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Memory | Contiguous | 0% | 9.761 | 1.314 | 7.396 | 0.190 | 550,218 | 550,218 |
| Memory | Contiguous | 25% | 11.042 | 4.410 | 8.378 | 3.077 | 550,218 | 408,247 |
| Memory | Contiguous | 50% | 12.272 | 8.761 | 9.508 | 7.270 | 550,218 | 237,210 |
| Memory | Contiguous | 75% | 12.937 | 11.374 | 10.430 | 10.066 | 550,218 | 100,985 |
| Memory | Contiguous | 100% | 14.389 | 14.097 | 11.511 | 12.834 | 550,218 | 0 |
| Memory | Scattered | 50% | 13.639 | 14.142 | 10.744 | 11.614 | 550,218 | 550,218 |
| Disk | Contiguous | 0% | 9.699 | 1.341 | 7.293 | 0.194 | 550,218 | 550,218 |
| Disk | Contiguous | 25% | 12.126 | 5.341 | 9.147 | 3.507 | 620,835 | 478,864 |
| Disk | Contiguous | 50% | 15.302 | 10.535 | 11.496 | 8.225 | 703,550 | 390,542 |
| Disk | Contiguous | 75% | 17.754 | 14.573 | 13.196 | 11.155 | 770,857 | 321,624 |
| Disk | Contiguous | 100% | 19.468 | 17.468 | 14.648 | 13.710 | 819,396 | 269,178 |
| Disk | Scattered | 50% | 16.206 | 15.287 | 12.229 | 11.207 | 734,274 | 734,274 |

At 0% shadowing, LazyBatched bypassed KeySeqBlock reads on all 13 base leaves. At 100% contiguous shadowing, all 13 base leaves incurred zero column reads across both upper placements. For the memory placement, the three cold queries together fell from 550,218 column bytes to zero, and the median cold times summed to 14.389 ms for EagerCursor and 14.097 ms for LazyBatched. Warm times summed to 11.511 ms and 12.834 ms, respectively. The disk placement still read 269,178 bytes from the surviving upper run.

Scattered updates left all 13 base leaves contributing rows, and LazyBatched and EagerCursor read the same column bytes within each upper placement. In this case the sum of the LazyBatched cold medians was 3.7% higher with the memory placement and 5.7% lower with the disk placement. A surviving projection loads its page as a unit, while the selection limits which decoded values the batch operators evaluate.

[Experiment B raw samples](stage6.9-shadowing-sweep.csv)

## Verification

- The two-leaf corruption test checks all five analytical operations. LazyBatched reports one fully shadowed leaf and reads zero column bytes there, while EagerCursor reads the projected page on the clean copy and detects the damaged page on the corrupt copy.
- The disjoint test observes two bypassed leaves, zero KeySeqBlock bytes, and zero variant-page bytes. A bitmap update after stack construction disables the bypass on only the affected leaf.
- The four-component oracle checks overlapping versions, both types of tombstones, an Object/String union, nested arrays, SharedData, point lookups, and the full key/sequence/document stream against compaction. Selected leaf execution is also checked against assembled values on dictionary, flat, SharedData, and legacy overflow pages.
- `cargo test --workspace` passed with 84 tests and 3 existing ignored tests. `cargo clippy --workspace --all-targets -- -D warnings` passed. Both completed with zero warnings.
- The engine manifest, workspace lockfile, and ASTRSC01–03 wire fixtures match the baseline byte for byte. The reconciliation changes use the existing ASTRSC01–04 readers and writer.
