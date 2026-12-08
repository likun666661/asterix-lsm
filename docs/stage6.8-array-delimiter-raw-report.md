# Stage 6.8 array delimiter encoding raw report

ASTRSC04 uses one RLE stream with the existing LZ4 framing for each nonempty repeated page. On Bluesky, repeated-column wire bytes dropped by 12.06–13.39% and total file bytes dropped by 0.26–0.32%. On the nested workload, repeated structural wire bytes dropped by 57.50% and total file bytes dropped by 4.80%. All document comparisons and timed query answers matched exactly.

## Implementation and reproduction

Stage 6.8 adapts the array delimiters in §3.1 and Figure 3 of Alkowaileet and Carey to this engine’s separate Union variants and container columns. At depth `d`, symbol 0 terminates a row, symbols 1 through `d-1` advance an outer axis and reset its suffix, symbol `d` skips innermost positions, and symbol `d+1` emits a run of present values. An AD page contains the structural frame, the existing values frame, and the page CRC. Each count is encoded as a varint. LZ4 framing can store the raw payload when compression offers little benefit. Container lengths and presence cells retain empty arrays and objects. [PVLDB paper](https://www.vldb.org/pvldb/vol15/p2085-alkowaileet.pdf)

The frozen 608-byte ASTRSC03 fixture was built by the Stage 6.7 writer at `464e2cf` before the default switched to ASTRSC04. It covers sparse 1D and 2D arrays, an object/string Union, key sequencing, and a tombstone. The compatibility test checks that the `RepCoords` writer still produces byte-for-byte identical output for those rows.

SHA-256 (`astrsc03.amax`) `f523c825ec6334d2e2fb5ab92a366a347ac4d2c07e531c61f8e760ad2b3bf6a7`.

The benchmarks ran back to back on December 8, 2026, using the release binary with rustc 1.100.1 on an Apple M5 with 10 cores, 32 GiB RAM, and macOS 26.5.1 (25F80). The benchmark driver executed each build and query synchronously on one thread. The full run took 32.89 s with a peak resident set of 1,795,538,944 bytes.

```sh
cargo build --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage68 bench-data/jsonbench-run bench-data/stage68-work
```

Each query ran three cold/warm pairs per format and leaf size. The format order was 03→04, 04→03, 03→04. Cold means an evicted 256 MiB engine block cache with Page Zero already open. The operating-system file cache was available throughout. Warm repeats the same query immediately after its cold execution. Reported read bytes come from the engine cache’s query counters, and every warm sample read zero bytes through that path. Build and verification times are single observations.

The CSVs include the individual observations and medians. Repeated totals include all typed pages with `max_rep >= 1`, including containers. Whole-page wire counts include levels, values, framing, and CRC. Whole-page raw counts sum the unpacked structural and value streams. Structural wire counts include the stream frames. Structural raw counts include the RLE bytes and, for ASTRSC03, the coordinate varints. These structural counts exclude whole-page CRC and ASTRSC03’s separate entry-count prefix. File bytes include headers and key blocks.

## Experiment A — Bluesky 1M

Both formats compacted the same set of ASTRSC03 history runs from 1,000,000 native events and 50,000 churn events. Compaction applied the same delete masks and wrote 989,399 physical rows, of which 943,687 were live. Each of the four tables was checked in key order against the replay model using `JsonValue::semantic_eq`. All 168 timed query answers agreed with the recorded DuckDB Struct answers from Stage 6.6, including aggregate keys and counts. [Stage 6.6 query results](stage6.6-typed-vectors-queries.csv)

| Input | SHA-256 |
| --- | --- |
| `native.csv` | `724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee` |
| `churn.csv` | `bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a` |
| `live-model.csv` | `85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a` |

| Leaf limit | Metric | ASTRSC03 | ASTRSC04 | Change |
| ---: | --- | ---: | ---: | ---: |
| 4,096 | File bytes | 182,863,426 | 182,283,454 | -0.32% |
| 4,096 | Repeated pages on disk | 4,312,397 | 3,735,062 | -13.39% |
| 4,096 | Repeated pages before LZ4 | 4,733,363 | 4,325,528 | -8.62% |
| 4,096 | Repeated structural frames on disk | 1,828,439 | 1,273,032 | -30.38% |
| 4,096 | Repeated structural streams before LZ4 | 2,076,128 | 1,668,293 | -19.64% |
| 4,096 | Compaction build (ms) | 2,792.964 | 2,703.291 | -3.21% |
| 4,096 | Full verification (ms) | 3,286.473 | 3,102.641 | -5.59% |
| 15,000 | File bytes | 180,072,244 | 179,598,723 | -0.26% |
| 15,000 | Repeated pages on disk | 3,917,047 | 3,444,832 | -12.06% |
| 15,000 | Repeated pages before LZ4 | 4,672,693 | 4,282,964 | -8.34% |
| 15,000 | Repeated structural frames on disk | 1,592,874 | 1,129,349 | -29.10% |
| 15,000 | Repeated structural streams before LZ4 | 2,042,698 | 1,652,969 | -19.08% |
| 15,000 | Compaction build (ms) | 2,502.785 | 2,992.197 | +19.55% |
| 15,000 | Full verification (ms) | 3,763.476 | 4,231.652 | +12.44% |

| Leaf limit | Path | Structural wire bytes 03 → 04 | Whole-page wire bytes 03 → 04 |
| ---: | --- | ---: | ---: |
| 4,096 | `langs[]` | 145,379 → 177,147 | 202,880 → 234,164 |
| 4,096 | `facets[].features[].$type` | 97,799 → 61,484 | 128,963 → 92,164 |
| 15,000 | `langs[]` | 134,424 → 178,136 | 179,913 → 223,493 |
| 15,000 | `facets[].features[].$type` | 89,739 → 56,625 | 108,448 → 75,202 |

The `langs[]` pages grew 15.42% at 4,096 rows and 24.22% at 15,000. Cold SQ4 still fell 41.62% and 34.46%, respectively. The deeper `facets[].features[].$type` pages shrank 28.53–30.66%, and cold SQ6 fell 45.11–49.23%. Other query medians varied in both directions. The 15,000-row AD build and full verification took longer in their single observations.

Median elapsed time below is in milliseconds.

| Query | Leaf limit | ASTRSC03 cold | ASTRSC04 cold | ASTRSC03 warm | ASTRSC04 warm |
| --- | ---: | ---: | ---: | ---: | ---: |
| SQ1 | 4,096 | 8.924 | 9.187 | 1.898 | 1.774 |
| SQ2 | 4,096 | 39.427 | 39.049 | 18.874 | 18.422 |
| SQ3 | 4,096 | 27.660 | 25.297 | 2.725 | 2.730 |
| SQ4 | 4,096 | 8.713 | 5.087 | 2.674 | 2.864 |
| SQ5 | 4,096 | 5.403 | 5.172 | 1.557 | 1.602 |
| SQ6 | 4,096 | 4.996 | 2.742 | 1.817 | 1.583 |
| SQ7 | 4,096 | 0.104 | 0.081 | 0.032 | 0.040 |
| SQ1 | 15,000 | 8.796 | 8.714 | 1.756 | 1.749 |
| SQ2 | 15,000 | 39.449 | 39.725 | 18.876 | 18.457 |
| SQ3 | 15,000 | 26.008 | 26.291 | 2.445 | 2.457 |
| SQ4 | 15,000 | 7.588 | 4.973 | 3.053 | 2.596 |
| SQ5 | 15,000 | 4.771 | 4.558 | 1.480 | 1.430 |
| SQ6 | 15,000 | 4.369 | 2.218 | 1.382 | 1.395 |
| SQ7 | 15,000 | 0.007 | 0.007 | 0.006 | 0.006 |

[Bluesky raw measurements](stage6.8-ad-bluesky.csv)

## Experiment B — 50,000 nested-array documents

Both formats flushed the same in-memory documents into 13 leaves at a limit of 4,096 rows. Each document had 32 `readings[]` integers, four `games[]` objects with three consoles apiece and one omitted title, and a 2×2×4 integer matrix. The omitted title rotates among game positions, giving 50,000 holes among 200,000 positions.

| Metric | ASTRSC03 | ASTRSC04 | Change |
| --- | ---: | ---: | ---: |
| File bytes | 422,679 | 402,388 | -4.80% |
| Repeated pages on disk | 352,091 | 331,670 | -5.80% |
| Repeated pages before LZ4 | 11,151,696 | 6,826,311 | -38.79% |
| Repeated structural frames on disk | 35,026 | 14,886 | -57.50% |
| Repeated structural streams before LZ4 | 7,450,385 | 3,125,000 | -58.06% |
| File MB (decimal) | 0.422679 | 0.402388 | -4.80% |
| Flush build (ms) | 208.334 | 194.242 | -6.76% |
| Full verification (ms) | 153.867 | 124.462 | -19.11% |

All 50,000 documents passed semantic comparison per format. All 48 timed vectorized queries matched the generated oracle. Integer projections counted rows with a value ≥600, returning 25,157 readings matches and 21,922 matrix matches. String projections grouped every matching element, for 600,000 consoles and 150,000 titles. Console and title scans used the engine’s typed string aggregation.

| Projection | ASTRSC03 cold (ms) | ASTRSC04 cold (ms) | ASTRSC03 warm (ms) | ASTRSC04 warm (ms) | Cold change |
| --- | ---: | ---: | ---: | ---: | ---: |
| `readings[]` | 17.562 | 4.729 | 0.357 | 0.346 | -73.07% |
| `games[].consoles[]` | 7.402 | 4.232 | 0.363 | 0.354 | -42.82% |
| `games[].title` | 1.851 | 1.042 | 0.101 | 0.099 | -43.74% |
| `matrix[][][]` | 11.160 | 5.091 | 0.208 | 0.283 | -54.38% |

Cold scans improved 42.82–73.07%. Warm readings, consoles, and titles stayed within 0.011 ms between formats, while warm matrix rose by 0.075 ms. The generated inputs gave LZ4 highly repetitive streams in both formats, so the aggregate reduction in file size was smaller than the reduction in raw structural bytes.

[Nested-array raw measurements](stage6.8-ad-nested-arrays.csv)

## Verification

- The AD edge-case tests cover depths 1–128, nested empty arrays, mixed Union elements, a 100,000-index sparse gap under 64 structural bytes in both raw and wire form, and a coordinate at `u32::MAX - 1`.
- The 500-case heterogeneous JSON property test checks every generated document with `JsonValue::semantic_eq`.
- Malformed streams with bad row or value counts, trailing runs, invalid symbols, zero-length runs, or overflowing coordinates return the engine’s `Error::Corruption`. Oversized counts are rejected before emitting coordinates.
- ASTRSC01, ASTRSC02, and ASTRSC03 fixtures passed point reads, vectorized queries, and compaction to ASTRSC04. The migrated ASTRSC04 files passed the same checks.
- `cargo test --workspace` passed with 81 tests, zero failures, and three existing ignored tests. `cargo clippy --workspace --all-targets -- -D warnings` passed. Both commands completed without warnings.
- The engine manifest and workspace lockfile matched the baseline byte for byte.
