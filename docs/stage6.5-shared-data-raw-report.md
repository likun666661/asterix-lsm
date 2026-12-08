# Stage 6.5 Shared Data measurements

Stage 6.5 writes ASTRSC02 and reads both ASTRSC01 and ASTRSC02. The engine manifest and lockfile are unchanged.

## Storage and verification

A leaf with spilled values has 64 Shared Data directory slots in Page Zero. Each nonempty bucket is a separately cached LZ4 page keyed by its file offset. The leaf hashes the canonical path encoding with xxh3. Inside the bucket, a dictionary stores the path once and a fixed-width directory sorts streams by hash, path ID, and variant. A point projection binary-searches that directory and decodes the selected stream's row deltas, array coordinates, and typed values. Buckets with multiple variants share the same dictionary entry. An overflow-free leaf writes a zero bucket count and omits the Shared Data directory, Bloom filter, and pages.

Both flush and compaction rank path variants by live document presence, then by depth, lexical path, and variant tag. The cap includes structural markers. Flush collects the counts while grouping the input cells. Compaction counts only winning rows after versions, bitmap invalidations, and tombstones have been resolved. It copies typed cells between the column and bucket representations. Later occurrences of duplicate object members use a typed binary side stream. First occurrences and their descendants remain available to point projection. Legacy ASTRSC01 files with opaque JSON patches parse those patches during migration. Compaction over ASTRSC02 used zero JSON text parses and serializations.

The five verification gates cover 500 nested round-trip cases, a single-bucket read with an unrelated damaged bucket, adversarial admission, promotion and demotion with bitmap deletes and tombstones, and a frozen ASTRSC01 fixture made by the Stage 6 writer. The unit poison fixture uses 43 ancillary keys with two occurrences each to fill the remaining slots after the 20 hot columns and root marker.

## Measurement protocol

Benchmarks use the release binary and one caller thread. Cold clears the 256 MiB decoded BlockCache, then warm repeats immediately. The OS file cache and background activity were uncontrolled. Page Zero is loaded at open, outside the query timer. Timed scans consume all projected results. Engine byte counts include cache-miss page reads and use decimal MB for footprint summaries. Experiments A and B use one cold/warm pair per projection. Experiment C uses three pairs and reports medians. The CSVs retain exact byte counts, raw query samples, and result checks.

Final measurements ran from 2026-12-08T10:42:13Z through 2026-12-08T10:43:28Z on an Apple M5 with 10 cores and 32 GiB RAM, macOS 26.5.1 (25F80), and Rust 1.100.1.

## A. Schema explosion

The Stage 6 generator emits 50,000 documents with the same 2,000 UUID-like fields in each document and 256 rows per leaf. ASTRSC02 reconstructed all 50,000 documents under each cap and verified the projection counts and sums. ASTRSC01 values are the recorded Stage 6 results. The Stage 6 run compared two reconstructed documents per cap.

| Format | Cap | Page Zero MB | Total MB | Build ms | Key | Cold / warm ms | Cold / warm bytes |
|---|---:|---:|---:|---:|---|---:|---:|
| ASTRSC01 | 256 | 5.38 | 1,356.00 | 14,535.787 | `first_key` | 1.272 / 0.092 | 8,816 / 0 |
| ASTRSC01 | 256 | 5.38 | 1,356.00 | 14,535.787 | `last_key` | 5,261.583 / 5,177.862 | 1,347,994,740 / 1,345,837,545 |
| ASTRSC01 | 4096 | 31.94 | 52.51 | 8,830.804 | `first_key` | 0.972 / 0.080 | 8,816 / 0 |
| ASTRSC01 | 4096 | 31.94 | 52.51 | 8,830.804 | `last_key` | 0.937 / 0.086 | 8,229 / 0 |
| ASTRSC02 | 256 | 5.62 | 30.93 | 9,976.863 | `first_key` | 4.596 / 0.122 | 8,816 / 0 |
| ASTRSC02 | 256 | 5.62 | 30.93 | 9,976.863 | `last_key` | 3.013 / 0.873 | 335,182 / 0 |
| ASTRSC02 | 4096 | 31.93 | 52.50 | 10,207.036 | `first_key` | 1.138 / 0.114 | 8,816 / 0 |
| ASTRSC02 | 4096 | 31.93 | 52.50 | 10,207.036 | `last_key` | 0.968 / 0.135 | 8,229 / 0 |

At cap 256, ASTRSC02 used 1/43.8 of the previous file size. The final key read 196 pages cold, one bucket per leaf, and 1.48% of all Shared Data bytes. Its cold scan was 1,747× faster than the recorded baseline. Every ASTRSC02 warm scan read zero page bytes. The `first_key` and `last_key` sums were 6,374,952 and 6,375,448.

The typed `first_key` at cap 256 recorded 4.596 ms cold versus 1.272 ms in Stage 6 with the same 8,816 bytes read. The single cold/warm pair leaves run-to-run timing variation unmeasured. At cap 4,096, ASTRSC02 wrote no Shared Data pages.

## B. Poison document and Zipfian skew

The first document contains 500 one-off UUIDs. Each of the following 49,999 documents contains 50 business fields and 20 distinct draws from a 2,000-key Zipf distribution with exponent 1.1. The generator uses SplitMix64 seeded by row ID and repeats draws when a rank has already been picked for the row. Cap 256 includes the root marker. Admission is per leaf. ArrivalOrder eventually admitted all 50 business fields in later leaves, so the 0/50 and 50/50 comparison refers to the poisoned first leaf. The mid-tail probe is the first key at or beyond one-based rank 1,001 that stayed shared in both runs. All 50,000 reconstructed documents matched the generator under each policy.

| Policy | Typed hot keys in first leaf | Page Zero MB | Total MB | Build ms | Key | Cold / warm ms | Cold / warm bytes | Typed matches / total |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| ArrivalOrder | 0/50 | 0.88 | 5.08 | 373.387 | `hot_key` | 0.666 / 0.132 | 6,348 / 0 | 45,904 / 49,999 |
| ArrivalOrder | 0/50 | 0.88 | 5.08 | 373.387 | `mid_tail_key` | 0.109 / 0.062 | 44,235 / 0 | 0 / 127 |
| ArrivalOrder | 0/50 | 0.88 | 5.08 | 373.387 | `poison_key` | 0.029 / 0.026 | 4,807 / 0 | 0 / 1 |
| FrequencyRanked | 50/50 | 0.88 | 5.31 | 365.990 | `hot_key` | 0.643 / 0.095 | 923 / 0 | 49,999 / 49,999 |
| FrequencyRanked | 50/50 | 0.88 | 5.31 | 365.990 | `mid_tail_key` | 0.098 / 0.061 | 40,861 / 0 | 0 / 127 |
| FrequencyRanked | 50/50 | 0.88 | 5.31 | 365.990 | `poison_key` | 0.029 / 0.026 | 3,415 / 0 | 0 / 1 |

FrequencyRanked reduced cold `hot_key` reads by 85.5%. Its file was 4.7% larger, while its Shared Data payload was 15.9% smaller.

The cross-run experiment flushed a 256-row ArrivalOrder run containing the poison document and four clean FrequencyRanked runs. Frequency-ranked compaction promoted all 50 shared business keys to typed columns in the first output leaf and demoted all 255 typed poison keys. It took 423.552 ms, read 4,471,621 input page bytes, and recorded **0 JSON parses and 0 serializations**. All 50,000 output documents matched the generator.

## C. Bluesky 1M

The native and historical churn CSVs produced 1,050,000 input events. Both writers produced 17 input runs. The 242 compacted leaves had 989,399 physical rows, including retained tombstones. The columnar and reassembly outputs agreed with the replay model on all 943,687 live documents. All 242 leaves retained both populated subject variants. The ASTRSC02 inputs and output had `shared_bucket_count = 0` in every leaf.

| Format | Flush ms | Columnar compact ms | Reassemble compact ms | Full verify ms | Page Zero MB | Total MB |
|---|---:|---:|---:|---:|---:|---:|
| ASTRSC01 | 3,726.665 | 2,245.644 | 3,262.140 | 4,709.755 | 31.77 | 195.85 |
| ASTRSC02 | 4,038.148 | 2,509.070 | 3,615.130 | 5,161.895 | 29.81 | 193.89 |

SQ1–SQ7 used the same query runner for both freshly built formats. The historical Stage 6 samples are listed separately. All 84 freshly timed samples matched the exact historical result sets and read the same number of engine page bytes for each query and cache state.

| Query | Result total | Recorded ASTRSC01 ms | Same-session ASTRSC01 ms | ASTRSC02 ms | ASTRSC02 bytes |
|---|---:|---:|---:|---:|---:|
| SQ1 | 943,687 | 26.155 / 12.827 | 21.487 / 9.898 | 21.517 / 10.191 | 514,243 / 0 |
| SQ2 | 177,106 | 65.611 / 31.061 | 53.230 / 24.130 | 56.227 / 24.963 | 4,926,221 / 0 |
| SQ3 | 37,929 | 32.120 / 5.239 | 29.027 / 4.882 | 29.079 / 4.898 | 10,773,992 / 0 |
| SQ4 | 57,009 | 7.999 / 2.942 | 7.105 / 2.371 | 7.179 / 2.347 | 202,880 / 0 |
| SQ5 | 27,958 | 6.065 / 2.571 | 5.455 / 2.193 | 5.442 / 2.214 | 115,577 / 0 |
| SQ6 | 29,358 | 6.450 / 2.526 | 5.893 / 2.134 | 5.952 / 2.222 | 128,963 / 0 |
| SQ7 | 843,099 | 0.043 / 0.029 | 0.025 / 0.024 | 0.026 / 0.026 | 0 / 0 |

All 14 ASTRSC02 medians were below the recorded Stage 6 medians. Against the same-session control, the largest absolute increase was 3.00 ms for cold SQ2. SQ7 stayed below 0.03 ms in both formats. The ASTRSC02 file was 1.00% smaller. Flush and columnar compaction took 8.4% and 11.7% longer in the same-session build comparison. Compaction applied 12,503 bitmap invalidations in each format.

## Reproduction

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-schemaless-bench
source_data=bench-data/jsonbench-run
work_dir=bench-data/stage6.5-work
bench=target/release/lsm-schemaless-bench
for phase in flush compact verify query-amax; do
    "$bench" "$phase" "$source_data" "$work_dir/bluesky"
done
"$bench" stress "$source_data" "$work_dir/stress"
"$bench" poison "$source_data" "$work_dir/poison"
```

The stress and poison phases produce `stage65-stress.csv` and `poison.csv`. The Bluesky phases produce `rust-footprint.csv`, `compaction.csv`, `schema-summary.json`, `rust-queries.csv`, and exact answers in `rust-results.json`. For the same-session ASTRSC01 control, run `flush compact verify` with the Stage 6 binary from `ead6f31` in a separate work directory, then point the Stage 6.5 `query-amax` phase at that directory. The recorded samples come from the Stage 6 footprint, ablation and query artifacts. [Stage 6 raw report](stage6-schemaless-raw-report.md)

Input SHA-256 hashes

```text
724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee  bench-data/jsonbench-run/native.csv
bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a  bench-data/jsonbench-run/churn.csv
85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a  bench-data/jsonbench-run/live-model.csv
```

[Schema explosion CSV](stage6.5-shared-data-ablation.csv) · [Poison and skew CSV](stage6.5-poison-skew.csv) · [Bluesky non-regression CSV](stage6.5-bluesky-nonregression.csv)
