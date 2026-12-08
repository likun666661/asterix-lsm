# Stage 6 schemaless columnar storage

AMAX reconstructed all **943,687 live Bluesky documents** with `JsonValue::semantic_eq` against the independent replay model. Both compaction methods produced the same keys, sequences, tombstones, and live documents. The real `$.commit.record.subject` had populated object and string variants in **242 of 242** output leaves. All **210** timed query results matched exactly across the five engines.

The design follows Alkowaileet and Carey’s Extended Dremel representation, AMAX Page Zero, and columnar compaction. [PVLDB 2022, Sections 3–5](https://www.vldb.org/pvldb/vol15/p2085-alkowaileet.pdf)

## Workload

The input contained 1,000,000 native events followed by 37,500 historical edits and 12,500 historical deletes. AMAX parsed every event, including delete envelopes. Native events and churn were flushed as separate primary-key-sorted runs in batches of up to 65,536 events. The winning sequence for each AT-URI determines the live set. AMAX retains tombstones in Page Zero to prevent resurrection when a compacted run is merged with an older run.

Query and ablation measurements ran from 2026-12-08T09:57:10Z through 2026-12-08T09:58:38Z on an Apple M5 with 10 cores and 32 GiB RAM, macOS 26.5.1 (25F80), Rust 1.100.1, and DuckDB 2.0.1. Rust query execution used one caller thread. DuckDB used `threads=1`. The query stage ran serially, with three cold/warm pairs per engine and query. Background OS activity and the filesystem cache were uncontrolled.

For Rust, cold clears the decoded page cache and warm immediately repeats the same query. Both Rust engines use a 256 MiB decoded cache. AMAX preloads Page Zero during open. For DuckDB, cold uses a new read-only connection and warm reuses that connection. Opening a run or connection is outside the query timer. Timings include result consumption.

## Footprint

| Layout | Rows | Bytes | MB | Page Zero MB |
|---|---:|---:|---:|---:|
| Raw-NDJSON | 1,000,000 | 480,778,277 | 480.78 | — |
| Raw-NDJSON-Live | 943,687 | 462,769,759 | 462.77 | — |
| Schemaless AMAX | 943,687 | 195,850,843 | 195.85 | 31.77 |
| FixedPAX | 943,687 | 336,218,866 | 336.22 | — |
| DuckDB JSON | 943,687 | 273,690,624 | 273.69 | — |
| DuckDB VARCHAR | 943,687 | 273,690,624 | 273.69 | — |
| DuckDB STRUCT | 943,687 | 197,406,720 | 197.41 | — |

The AMAX run used 40.7% of the source NDJSON bytes and 58.3% of the FixedPAX primary-tree bytes. It contained 989,399 physical key/sequence entries and 31,770,034 bytes of Page Zero. The FixedPAX measurement includes the primary SSTables, manifests, WAL, and bitmaps from the Stage 4.6 Bluesky implementation. Including its PK and DID secondary trees, FixedPAX occupied 449,092,215 bytes. DuckDB JSON and VARCHAR each store the primary key and raw document in event/timestamp order. The read_json_auto ceiling stores inferred JSON fields in a STRUCT-backed table without the external replay key.

AMAX discovered 232 distinct scalar path/variant columns and 102 distinct structural markers across the run. In addition to subject, the tree inferred an Int64/Str union for `$.commit.record.skyfeedBuilder.blocks[].value` in 15 leaves. The per-leaf directories contained 8,034 dictionary-encoded pages and 23,181 metadata entries for empty pages. The compacted workload had 0 overflow rows. The full reconstruction check against both outputs took 4,913.819 ms.

Build times in the footprint CSV reflect different operations. AMAX measures CSV replay and flush before compaction. FixedPAX includes mutation, checkpointing, and clean close of all three trees. DuckDB JSON and VARCHAR measure materializing the already replayed relation, and STRUCT measures reading and checkpointing the live NDJSON. These times should be interpreted in those scopes.

## SQ1–SQ7

Each cell shows median cold / warm wall time in milliseconds.

| Query | Result total | Schemaless AMAX | FixedPAX | DuckDB JSON | DuckDB VARCHAR | DuckDB STRUCT |
|---|---:|---:|---:|---:|---:|---:|
| SQ1 Group by collection | 943,687 | 26.155 / 12.827 | 13.520 / 12.390 | 249.516 / 227.418 | 246.339 / 226.147 | 4.956 / 2.379 |
| SQ2 Distinct DID | 177,106 | 65.611 / 31.061 | 41.509 / 32.400 | 260.217 / 236.558 | 259.288 / 243.149 | 24.976 / 21.231 |
| SQ3 Timestamp and nonempty text | 37,929 | 32.120 / 5.239 | 47.854 / 36.982 | 272.438 / 248.842 | 271.252 / 251.034 | 3.076 / 2.334 |
| SQ4 Contains English language tag | 57,009 | 7.999 / 2.942 | 416.298 / 427.099 | 268.292 / 246.674 | 267.463 / 247.301 | 6.810 / 4.254 |
| SQ5 Group by embed type | 27,958 | 6.065 / 2.571 | 423.221 / 429.776 | 261.051 / 236.348 | 259.654 / 237.620 | 3.751 / 1.246 |
| SQ6 Group by facet feature type | 29,358 | 6.450 / 2.526 | 437.915 / 452.590 | 269.054 / 246.793 | 268.154 / 246.674 | 15.143 / 12.516 |
| SQ7 Count subject object and string variants | 843,099 | 0.043 / 0.029 | 492.751 / 460.644 | 449.512 / 427.776 | 450.997 / 433.993 | 117.570 / 110.395 |

The cached data yields 27,958 rows with a non-null embed type for SQ5, across six groups. The Stage 6 spec lists 26,898. All five engines returned the same exact groups below. SQ3 uses the specified time bound and returned 37,929 rows. SQ6 counts 29,358 features. SQ7 maps DuckDB VARCHAR and the engine’s Str variant to `str`.

AMAX projects nested values directly from decoded typed pages. SQ3 checks Page Zero time ranges, then reads the timestamp and text columns where required. SQ4 checks the string-prefix zone map. SQ7 uses the two variant counts in Page Zero when overflow cannot affect the path. FixedPAX uses the typed collection and DID columns for SQ1/SQ2, the time filter for SQ3, and a streaming `raw_json` UDF for dynamic paths. DuckDB’s STRUCT run used full sampling with map inference disabled. DuckDB inferred `subject` as JSON inside the nested struct and inferred facets as lists of structs.

On this compacted primary-key order, no AMAX leaves were excluded by the SQ3 or SQ4 zone maps. The FixedPAX scan pruned 165 stripes on SQ3. The anti-slop test verifies AMAX range, prefix, and sparse-column pruning independently. The SQ7 timings use only preloaded metadata.

Median storage-engine page bytes read on Rust scans, cold / warm. DuckDB page bytes were not instrumented.

| Query | AMAX bytes | FixedPAX bytes |
|---|---:|---:|
| SQ1 | 514,243 / 0 | 1,031,796 / 0 |
| SQ2 | 4,926,221 / 0 | 10,055,974 / 0 |
| SQ3 | 10,773,992 / 0 | 26,561,117 / 0 |
| SQ4 | 202,880 / 0 | 227,868,151 / 227,868,151 |
| SQ5 | 115,577 / 0 | 227,868,151 / 227,868,151 |
| SQ6 | 128,963 / 0 | 227,868,151 / 227,868,151 |
| SQ7 | 0 / 0 | 227,868,151 / 227,868,151 |

Exact result sets for all samples

```json
{
  "SQ1": [[null, 5328], ["app.bsky.actor.profile", 9273], ["app.bsky.feed.generator", 45], ["app.bsky.feed.like", 429207], ["app.bsky.feed.post", 85036], ["app.bsky.feed.postgate", 104], ["app.bsky.feed.repost", 56610], ["app.bsky.feed.threadgate", 245], ["app.bsky.graph.block", 13707], ["app.bsky.graph.follow", 335267], ["app.bsky.graph.list", 269], ["app.bsky.graph.listblock", 847], ["app.bsky.graph.listitem", 7461], ["app.bsky.graph.starterpack", 287], ["app.bsky.labeler.service", 1]],
  "SQ2": [[177106]],
  "SQ3": [[37929]],
  "SQ4": [[57009]],
  "SQ5": [["app.bsky.embed.external", 7260], ["app.bsky.embed.external#main", 2], ["app.bsky.embed.images", 13242], ["app.bsky.embed.record", 5267], ["app.bsky.embed.recordWithMedia", 1135], ["app.bsky.embed.video", 1052]],
  "SQ6": [["app.bsky.richtext.facet#link", 7598], ["app.bsky.richtext.facet#mention", 2220], ["app.bsky.richtext.facet#tag", 19540]],
  "SQ7": [["object", 485817], ["str", 357282]]
}
```

## Compaction ablation

Both methods used 17 persisted input runs, the same winner selection and leaf size, and 12,503 transient invalidations of rows targeted by historical deletes. Versioned tombstones were also present. Both started with an empty decoded cache. The timer included reading column pages, writing and syncing the output, and publishing the immutable run. The oracle assembled typed JSON values and inferred the output schema again.

| Method | Wall ms | Column bytes read | Output bytes |
|---|---:|---:|---:|
| columnar | 2,236.414 | 189,581,227 | 195,850,843 |
| reassemble_reshred | 3,311.219 | 188,752,600 | 193,903,481 |

The zero-reparse implementation had a 1.48× speedup in this cold comparison. Both outputs were independently verified against all 943,687 live rows. The columnar output retained the structural union of input schemas, while the oracle inferred each output leaf from its surviving rows. The compaction test instruments JSON text parsing and serialization and asserts zero operations, including when the output schema budget forces existing columns into overflow.

## Schema explosion

Each synthetic document had all 2,000 UUID-like fields, for 100 million populated fields across 50,000 documents. Each leaf held up to 256 rows to limit ingestion memory. The schema cap counts typed columns and structural markers, including the root marker. The first projected key fit both caps. Full typed coverage in Page Zero kept the first key's projection out of overflow, even when the overflow filter indicated a possible match. The final key was in overflow at 256 and typed at 4,096. Every scan verified all 50,000 values by count and sum. The first and last documents were reconstructed in full for both caps.

| Cap | Page Zero MB | File MB | Overflow rows | Projected key | Cold ms | Warm ms | Cold bytes | Warm bytes |
|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 256 | 5.38 | 1,356.00 | 50,000 | first_key | 1.272 | 0.092 | 8,816 | 0 |
| 256 | 5.38 | 1,356.00 | 50,000 | last_key | 5,261.583 | 5,177.862 | 1,347,994,740 | 1,345,837,545 |
| 4,096 | 31.94 | 52.51 | 0 | first_key | 0.972 | 0.080 | 8,816 | 0 |
| 4,096 | 31.94 | 52.51 | 0 | last_key | 0.937 | 0.086 | 8,229 | 0 |

The 256-path cap reduced Page Zero by 83.2%. The stress workload intentionally repeats all spill paths in every row, so the capped run trades Page Zero size for larger overflow payloads and slower overflow-only scans.

## Storage boundaries

Object markers and array lengths preserve empty containers. Coordinate suffixes retain original array indices across sparse, repeated union variants. The reserved overflow column frames each spilled subtree with its path and array positions. Ingress spills carry compact JSON, and compaction demotions carry typed cells. The latter keeps compaction free of JSON text work when the union exceeds its budget. The JSON parser preserves decimals that cannot round-trip through f64, preserves duplicate object members, and accepts Unicode scalar strings and UTF-16 surrogate pairs. It rejects unpaired surrogate escapes and limits nesting to 128. [RFC 8259, Sections 8–9](https://www.rfc-editor.org/rfc/rfc8259#section-8.2)

The AMAX API exposes durable, immutable run files and compaction. File publication syncs the file and its directory. Integration with a database manifest and WAL belongs to the caller. Bitmap marks are transient invalidations. A durable delete requires a versioned tombstone in a published run.

## Reproduction

`cargo test --workspace` passed 68 tests. `cargo clippy --workspace --all-targets -- -D warnings` passed. The engine manifest adds zero dependencies.

```sh
cargo build --release -p lsm-schemaless-bench
source_data=bench-data/jsonbench-run
rust_work=bench-data/stage6-work
duck_work=bench-data/stage6-duck
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --source "$source_data" --work "$duck_work" --phase build
for phase in flush compact verify pax query; do
  target/release/lsm-schemaless-bench "$phase" "$source_data" "$rust_work"
done
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --work "$duck_work" --phase measure
target/release/lsm-schemaless-bench stress "$source_data" "$rust_work"
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --work "$duck_work" --rust-work "$rust_work" --phase export
```

Input SHA-256 hashes

```text
724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee  bench-data/jsonbench-run/native.csv
bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a  bench-data/jsonbench-run/churn.csv
85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a  bench-data/jsonbench-run/live-model.csv
```

Per-leaf schema, footprint bytes, all query samples and the ablation measurements are available as CSVs. [Schema](stage6-schemaless-schema.csv) · [Footprint](stage6-schemaless-footprint.csv) · [Queries](stage6-schemaless-queries.csv) · [Ablation](stage6-schemaless-ablation.csv)
