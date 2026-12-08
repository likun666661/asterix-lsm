# Stage 6.6 typed AMAX vectors

AMAX now caches typed vectors. Dense scalar pages use the row ordinal directly as the value index. Sparse and repeated pages use 32-bit offsets and preserve array coordinates. Strings retain their on-disk dictionary codes or decode into contiguous UTF-8 bytes and offsets. Queries compare dictionary codes and aggregate into per-code counters. Distinct counts use leaf-local deduplication and an xxh3 hash table with exact byte comparison in a shared arena.

This implementation applies the observation in Alkowaileet and Carey’s §5 that eagerly reassembling AMAX values can dominate query CPU time. The Rust operators consume typed pages directly. [Columnar Formats for Schemaless LSM-based Document Stores](https://www.vldb.org/pvldb/vol15/p2085-alkowaileet.pdf#page=7)

`project_variant` and `read_column` still provide boxed cells for existing callers. Reassembly uses borrowed typed values, and compaction materializes cells as it builds the writer’s output columns. ASTRSC02 spill projections read just the relevant Shared Data bucket. ASTRSC01 supports both typed patches and opaque JSON patches, which are parsed for the live rows visited by an operator.

## Measurement protocol

Both release binaries scanned the same compacted ASTRSC02 file. Boxed is the original Stage 6.5 executable from `b0f8059`, including its boxed BlockCache and `project_variant` query loop. Vectorized uses the five Leaf operators for SQ1–SQ6. SQ7 uses Page Zero counts in both. Each query ran three cold/warm pairs on one caller thread. Cold clears the 256 MiB BlockCache and warm repeats immediately. The OS file cache and background load were uncontrolled. Table open and Page Zero reads are outside the query timer. Read bytes measure engine page-cache misses.

The DuckDB 2.0.1 STRUCT, JSON, and VARCHAR numbers and FixedPAX numbers are the recorded Stage 6 samples. The STRUCT configuration used full schema sampling with map inference disabled. Full answer arrays, including group keys and counts, matched across the two fresh runs and all recorded samples. The CSV contains 252 raw samples and 84 medians. [Stage 6 measurement protocol](stage6-schemaless-raw-report.md) · [Stage 6.6 query CSV](stage6.6-typed-vectors-queries.csv)

## Bluesky 1M results

The fresh query runs took place from 2026-12-08T11:22:30Z to 2026-12-08T11:22:32Z on an Apple M5 with 10 cores and 32 GiB RAM, macOS 26.5.1 (25F80), and Rust 1.100.1.

Cold / warm median wall time in milliseconds

| Query | Result total | Boxed | Vectorized | DuckDB STRUCT | DuckDB JSON | DuckDB VARCHAR | FixedPAX |
|---|---:|---:|---:|---:|---:|---:|---:|
| SQ1 Collection counts including missing | 943,687 | 23.145 / 10.332 | 8.790 / 1.914 | 4.956 / 2.379 | 249.516 / 227.418 | 246.339 / 226.147 | 13.520 / 12.390 |
| SQ2 Exact distinct DIDs | 177,106 | 58.037 / 26.794 | 39.033 / 19.139 | 24.976 / 21.231 | 260.217 / 236.558 | 259.288 / 243.149 | 41.509 / 32.400 |
| SQ3 Timestamp and nonempty text | 37,929 | 30.217 / 5.236 | 23.468 / 2.494 | 3.076 / 2.334 | 272.438 / 248.842 | 271.252 / 251.034 | 47.854 / 36.982 |
| SQ4 Rows containing `en` | 57,009 | 7.537 / 2.505 | 7.119 / 2.498 | 6.810 / 4.254 | 268.292 / 246.674 | 267.463 / 247.301 | 416.298 / 427.099 |
| SQ5 Embed type counts | 27,958 | 5.661 / 2.296 | 4.749 / 1.438 | 3.751 / 1.246 | 261.051 / 236.348 | 259.654 / 237.620 | 423.221 / 429.776 |
| SQ6 Facet feature type counts | 29,358 | 6.215 / 2.375 | 5.085 / 1.361 | 15.143 / 12.516 | 269.054 / 246.793 | 268.154 / 246.674 | 437.915 / 452.590 |
| SQ7 Subject variant counts | 843,099 | 0.027 / 0.026 | 0.026 / 0.025 | 117.570 / 110.395 | 449.512 / 427.776 | 450.997 / 433.993 | 492.751 / 460.644 |

Cold / warm engine page bytes by query

| Query | Boxed | Vectorized | FixedPAX |
|---|---:|---:|---:|
| SQ1 | 514,243 / 0 | 514,243 / 0 | 1,031,796 / 0 |
| SQ2 | 4,926,221 / 0 | 4,926,221 / 0 | 10,055,974 / 0 |
| SQ3 | 10,773,992 / 0 | 10,773,992 / 0 | 26,561,117 / 0 |
| SQ4 | 202,880 / 0 | 202,880 / 0 | 227,868,151 / 227,868,151 |
| SQ5 | 115,577 / 0 | 115,577 / 0 | 227,868,151 / 227,868,151 |
| SQ6 | 128,963 / 0 | 128,963 / 0 | 227,868,151 / 227,868,151 |
| SQ7 | 0 / 0 | 0 / 0 | 227,868,151 / 227,868,151 |

SQ1 ran 2.63× faster cold and 5.40× faster warm than Boxed. SQ2 ran 1.49× faster cold and 1.40× faster warm. SQ3 ran 2.10× faster warm with identical page reads. SQ4 and the metadata-only SQ7 had nearly identical warm medians.

All measured AMAX warm samples read zero engine page bytes. SQ7 used only Page Zero in both AMAX runs.

Every leaf had at least one live row that passed SQ3’s timestamp predicate. Both engines skipped **0 of 242 leaves** and read 10,773,992 page bytes cold. Vectorized read 6,945,040 of those bytes from text pages and probed only the selected ordinals. The late-materialization test confirmed **0 text bytes** for both a zone-map rejection and a timestamp scan that yielded an empty selection.

## Verification and regression workloads

- Full `semantic_eq` matched **943,687 live documents** from both compaction methods against the replay model in 5.001 s. The compacted file had 989,399 physical rows in 242 leaves.
- Both binaries produced byte-identical ASTRSC02 files across all 17 flush runs and both compaction methods. Each compacted file was 193,893,801 bytes with SHA-256 `a6024bc3dc43783fedbb10d15644850ea9dd8cab6f7d468f6e4e65bbc7f2a8b6`. Both fixtures from the historical ASTRSC01 writer passed the projection and assembly tests. `crates/lsm-engine/Cargo.toml` and `Cargo.lock` are byte-identical to the base revision.
- The oracle test exercises all five operators against materialized projections and assembled documents. It covers dense and sparse pages, one- and two-dimensional arrays, flat and dictionary strings, dead rows with retained values, Shared Data, and legacy overflow. A 4,096-row dictionary page stayed resident in a 20 KiB cache and charged less than 17 KiB. A forced hash collision verified exact byte equality in the distinct set.
- `cargo test --workspace` and `cargo clippy --workspace --all-targets -- -D warnings` passed with zero warnings.

The schema-explosion workload verified 50,000 documents with 2,000 UUID-like keys each at both caps. Both projections returned the expected counts and sums.

| Cap | Projection | Cold page bytes | Result sum |
|---:|---|---:|---:|
| 256 | first_key | 8,816 | 6,374,952 |
| 256 | last_key | 335,182 | 6,375,448 |
| 4096 | first_key | 8,816 | 6,374,952 |
| 4096 | last_key | 8,229 | 6,375,448 |

The poison/Zipf workload verified all 50,000 documents under each admission policy and after cross-run compaction. The compacted first leaf promoted 50 business keys and demoted 255 poison keys. The merge performed zero JSON text parses or serializations.

## Reproduction

The commands assume the Stage 6.6 checkout and the existing Bluesky replay CSVs. The Boxed control uses the Stage 6.5 source and scans a hard link to the Vectorized input.

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

stage_work="$PWD/bench-data/stage6.6-work"
source_data="$PWD/bench-data/jsonbench-run"
target_dir="$PWD/target"
mkdir -p "$stage_work/boxed" "$stage_work/boxed-query"
git archive b0f8059 | tar -x -C "$stage_work/boxed"
(
    cd "$stage_work/boxed"
    CARGO_TARGET_DIR="$target_dir" cargo build --locked --release -p lsm-schemaless-bench
    cp "$target_dir/release/lsm-schemaless-bench" ./boxed-bench
)
cargo build --locked --release -p lsm-schemaless-bench
bench="$target_dir/release/lsm-schemaless-bench"
for phase in flush compact verify; do
    "$bench" "$phase" "$source_data" "$stage_work/vector"
done
ln "$stage_work/vector/live.amax" "$stage_work/boxed-query/live.amax"
"$stage_work/boxed/boxed-bench" query-amax "$source_data" "$stage_work/boxed-query"
"$bench" query-amax "$source_data" "$stage_work/vector"
cmp "$stage_work/boxed-query/rust-results.json" "$stage_work/vector/rust-results.json"
for phase in flush compact; do
    "$stage_work/boxed/boxed-bench" "$phase" "$source_data" "$stage_work/old-wire"
done
for name in live.amax oracle.amax; do
    cmp "$stage_work/old-wire/$name" "$stage_work/vector/$name"
done
for page in "$stage_work/old-wire/runs/"*.amax; do
    cmp "$page" "$stage_work/vector/runs/${page##*/}"
done
"$bench" stress "$source_data" "$stage_work/stress"
"$bench" poison "$source_data" "$stage_work/poison"
```

Each query run writes `rust-queries.csv` and `rust-results.json`. The Vectorized binary also writes `rust-sq3-late-materialization.csv`. The recorded comparisons and result sets come from the Stage 6 query CSV. [Recorded query CSV](stage6-schemaless-queries.csv)

Input SHA-256 hashes

```text
724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee  native.csv
bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a  churn.csv
85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a  live-model.csv
```
