# Stage 6.7 Page Zero delta strings and leaf granularity

ASTRSC03 frames each Page Zero meta header and KeySeqBlock independently with CRC32 and LZ4, with a raw codec for incompressible payloads. The meta header retains the key range, row counts, liveness, schema, column directory, and Shared Data index. An all-live leaf omits its liveness bitmap. Opening an ASTRSC03 run reads only the meta headers and allocates no per-row keys.

A lookup binary-searches the leaf ranges and then the full keys at 16-row restart points. It reconstructs up to 16 keys from the candidate group. After a match it uses the sequence checkpoint and at most 15 ZigZag deltas to recover the sequence, including across the full `u64` range. The first key access to a leaf loads its whole KeySeqBlock, decompressing it when needed, and caches the decoded block. This applies the Page Zero layout and leaf-size trade-off in Alkowaileet and Carey’s §4.2–4.3. [Columnar Formats for Schemaless LSM-based Document Stores](https://www.vldb.org/pvldb/vol15/p2085-alkowaileet.pdf#page=6)

`TableWriter::create_with_options` and `compact_with_options` accept `TableOptions::max_leaf_rows` from 1 to 65,535. The default is 4,096, and compaction can pack a different number of rows per leaf from its inputs.

## Footprint and open

Each compacted AMAX table contains 989,399 physical rows and 943,687 live documents. Each ASTRSC03 size compacted the same 17 runs flushed at 4,096 rows per leaf from 1,000,000 native events and 50,000 historical operations. Each result was reopened, assembled in key order, and checked with `JsonValue::semantic_eq` against all 943,687 live entries in the replay model. Compaction times include publishing the output file. Open times are single measurements of a fresh `Table::open` on each file, including metadata decoding and bitmap initialization.

| Format | Leaf row limit | Leaves | Meta header MB | KeySeqBlock MB | Page Zero MB | Column data MB | File MB | Resident metadata estimate MB | Compact ms | Open ms | Full verification ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ASTRSC02 | 4,096 | 242 | — | — | 29.813 | 164.081 | 193.894 | 163.614 | 3,098.312 | 87.096 | 3,178.783 |
| ASTRSC03 | 4,096 | 242 | 1.238 | 17.545 | 18.783 | 164.081 | 182.863 | 19.173 | 2,777.846 | 13.007 | 3,449.968 |
| ASTRSC03 | 15,000 | 66 | 0.466 | 17.499 | 17.964 | 162.108 | 180.072 | 6.096 | 2,489.294 | 4.832 | 3,422.480 |
| ASTRSC03 | 32,768 | 31 | 0.277 | 17.484 | 17.761 | 161.450 | 179.211 | 3.148 | 2,651.260 | 3.141 | 3,947.986 |
| DuckDB 2.0.1 STRUCT | — | — | — | — | — | — | 197.407 | — | — | — | — |

MB uses decimal units. Every AMAX file balances exactly in bytes as its 16-byte file header plus Page Zero and column data, including any Shared Data. ASTRSC02 stores Page Zero as a single region. Its pre-change writer reproduced the recorded Stage 6.6 file byte for byte. The legacy open and full verification timings use the Stage 6.7 reader. The resident metadata estimate accounts for table and leaf storage, key bounds, liveness and delete masks, schema and directory payloads, read counters, and ASTRSC02’s inline key allocations. Allocator overhead, spare B-tree node storage, decoded block caches, and the OS file cache are outside the estimate. [Footprint CSV](stage6.7-leaf-granularity-footprint.csv) · [Stage 6.6 ASTRSC02 control](stage6.6-typed-vectors-raw-report.md) · [Recorded DuckDB footprint](stage6-schemaless-footprint.csv)

At 4,096 rows the column bytes were identical, Page Zero shrank by 37.0%, and the metadata estimate fell by 88.3%. Changing from 4,096 to 32,768 cut the ASTRSC03 file by another 3.65 MB and reduced open time from 13.01 ms to 3.14 ms.

## Single-threaded analytical queries

The ASTRSC03 sweep ran from 2026-12-08T11:45:23Z to 11:46:34Z on an Apple M5 with 10 cores and 32 GiB RAM, macOS 26.5.1 (25F80), and Rust 1.100.1. Each size ran three cold/warm pairs per query on one caller thread. Cold clears the 256 MiB decoded BlockCache and warm immediately repeats the query. The OS file cache and background activity were uncontrolled. Query timings include result construction. Recorded controls use Stage 6.6’s ASTRSC02 vectorized runs and Stage 6’s DuckDB STRUCT runs with one thread, full schema sampling, and map inference disabled.

Cold / warm median wall time in milliseconds

| Query | Result total | ASTRSC02 4,096 | ASTRSC03 4,096 | ASTRSC03 15,000 | ASTRSC03 32,768 | DuckDB STRUCT |
|---|---:|---:|---:|---:|---:|---:|
| SQ1 Collection counts including missing | 943,687 | 8.790 / 1.914 | 8.550 / 1.794 | 9.079 / 1.786 | 10.526 / 2.018 | 4.956 / 2.379 |
| SQ2 Exact distinct DIDs | 177,106 | 39.033 / 19.139 | 37.997 / 18.288 | 39.789 / 18.959 | 40.969 / 19.121 | 24.976 / 21.231 |
| SQ3 Timestamp and nonempty text | 37,929 | 23.468 / 2.494 | 24.034 / 2.657 | 23.507 / 2.326 | 22.911 / 2.330 | 3.076 / 2.334 |
| SQ4 Rows containing `en` | 57,009 | 7.119 / 2.498 | 7.152 / 2.789 | 6.540 / 2.550 | 6.816 / 2.486 | 6.810 / 4.254 |
| SQ5 Embed type counts | 27,958 | 4.749 / 1.438 | 4.624 / 1.464 | 4.495 / 1.566 | 4.397 / 1.443 | 3.751 / 1.246 |
| SQ6 Facet feature type counts | 29,358 | 5.085 / 1.361 | 5.118 / 1.422 | 5.132 / 1.454 | 5.025 / 1.445 | 15.143 / 12.516 |
| SQ7 Subject variant counts | 843,099 | 0.026 / 0.025 | 0.026 / 0.024 | 0.007 / 0.007 | 0.003 / 0.003 | 117.570 / 110.395 |

All 126 fresh samples matched the full result arrays of both recorded controls and read **0 KeySeqBlock bytes**. All warm samples read 0 engine page bytes. SQ7 read 0 engine page bytes in both states. Cold SQ1 read 514,243 / 475,674 / 466,970 bytes at the three sizes. Cold SQ3 read 10,773,992 / 10,923,097 / 10,898,872 bytes and scanned every leaf at the chosen timestamp. The query CSV includes every sample, full result arrays, and page-read counters. [Query CSV](stage6.7-leaf-granularity-queries.csv)

## Point lookups

The workload picks 1,000 AT-URIs across evenly spaced live replay ranks. It advances to the next eligible record when a rank lands on an identity event, leaf boundary, or a key without space for its paired miss. It uses the dataset’s stored `DID/collection/rkey` representation of each URI. Appending a valid record-key suffix places each miss strictly between two physical keys in the same leaf for all three sizes. Replay of the 1,050,000 input records verified the sequence for every hit and the absence of every miss.

For each API, the samples interleave a hit with its paired miss. Each cold operation starts with an empty decoded BlockCache, then the same key and API are timed warm. Cache clearing, byte-counter collection, and equality checks are outside the latency timer. Hit and miss populations each have 1,000 samples per size, API, and cache state. The P99 uses the nearest rank. A cold document hit reads key and column data, while a cold miss reads only the key block.

Mixed-hit/miss `lookup_key` median / P99 in µs/op

| Leaf row limit | Cold median / P99 | Warm median / P99 | Cold key bytes/op | Warm key bytes/op |
|---|---:|---:|---:|---:|
| 4,096 | 18.917 / 94.167 | 0.417 / 1.208 | 72,572.428 | 0 |
| 15,000 | 88.166 / 201.000 | 0.458 / 1.167 | 265,137.609 | 0 |
| 32,768 | 222.562 / 373.167 | 0.459 / 1.000 | 575,823.277 | 0 |

`get_document` median / P99 in µs/op

| Leaf row limit | Cold hit | Warm hit | Cold miss | Warm miss |
|---|---:|---:|---:|---:|
| 4,096 | 2,559.646 / 7,422.084 | 8.459 / 67.542 | 17.542 / 88.166 | 0.375 / 1.292 |
| 15,000 | 10,839.084 / 17,767.708 | 19.854 / 69.625 | 75.146 / 197.500 | 0.417 / 1.541 |
| 32,768 | 25,479.709 / 33,927.083 | 26.917 / 67.875 | 189.500 / 332.042 | 0.417 / 0.958 |

Every hit for both cache states returned the expected ordinal, sequence and liveness. All 1,000 documents per size and cache state passed `semantic_eq`, and every miss returned empty from both APIs. A cold document hit read an average of 0.752 MB, 2.722 MB, and 5.893 MB at the three sizes. The larger leaves bought smaller metadata and faster open times at the cost of larger cold key and column reads, while warm key lookups stayed below 0.46 µs median in this run. [Point-lookup CSV](stage6.7-leaf-granularity-point-lookups.csv)

## Verification and reproduction

The four verification gates exercise every row and interleaved gap across multiple restart-point leaves, mismatched input/output leaf sizes through the 65,535-row limit, historical ASTRSC01 and ASTRSC02 fixture reads and migration, and a scan that succeeds with a corrupt key block that lookup correctly rejects. The ASTRSC02 fixture was generated with the pre-change writer from the ASTRSC01 fixture and has SHA-256 `4a3609f686736344cfb794a66dfc29d449700969ba5bde5c3669072da09886c3`. The engine manifest and workspace lockfile are byte-identical to the base.

The full workspace test suite and Clippy with warnings denied both passed with zero warnings.

The control below uses the Stage 6.6 checkout at `bb2c009`. The sweep reads the existing Bluesky replay CSVs while generating fresh input runs and three compacted ASTRSC03 outputs.

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

stage_work="$PWD/bench-data/stage6.7-work"
source_data="$PWD/bench-data/jsonbench-run"
target_dir="$PWD/target"
mkdir -p "$stage_work/control-src" "$stage_work/legacy"
git archive bb2c009 | tar -x -C "$stage_work/control-src"
(
    cd "$stage_work/control-src"
    CARGO_TARGET_DIR="$target_dir" cargo build --locked --release -p lsm-schemaless-bench
    cp "$target_dir/release/lsm-schemaless-bench" "$stage_work/legacy-bench"
)
"$stage_work/legacy-bench" flush "$source_data" "$stage_work/legacy"
"$stage_work/legacy-bench" compact "$source_data" "$stage_work/legacy"
cargo build --locked --release -p lsm-schemaless-bench
"$target_dir/release/lsm-schemaless-bench" stage67 "$source_data" "$stage_work"
```

Replay input SHA-256

```text
724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee  native.csv
bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a  churn.csv
85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a  live-model.csv
```

Compacted file SHA-256

```text
a6024bc3dc43783fedbb10d15644850ea9dd8cab6f7d468f6e4e65bbc7f2a8b6  legacy/live.amax
8d53c0ef2ff270e4ed149931078eb4021b60b7393b7b39e5c29e4629eefb2dcf  live-4096.amax
9a4ebbf1c6a03876b3f5b06aded0f51a7174440cd0742667899c7a2247aba0fb  live-15000.amax
e2cd39378a280fb8f5be7a8e4c1af8b2776cd5aff447b783cdd29ac423da85ac  live-32768.amax
```
