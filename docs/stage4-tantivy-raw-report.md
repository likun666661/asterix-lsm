# Stage 4 Bluesky head-to-head with Tantivy

## Host and workload

The measured pass ran from 11:34:41 to 11:36:34 CST (UTC+08:00) on 2026-12-08 on a Mac17,2 with an Apple M5, 4 performance cores, 6 efficiency cores, 32 GiB RAM and an internal APFS SSD. The host ran macOS 26.5.1 (25F80) on AC power with Low Power Mode off. Pre-run load averages were 16.25, 31.52, and 20.63. CPU idle was 73%, 73%, and 80% in the three one-second samples immediately before ingestion. The workstation ran its normal background processes. An initial pass started immediately after compilation at a one-minute load average of 89.79. The tables use the fresh-directory pass at the lower load.

The default release profile used rustc 1.100.1 on `aarch64-apple-darwin`, DataFusion 56.0.0 and Tantivy 0.27.0. All 46 enabled workspace tests and Clippy with warnings denied passed before timing. The three pre-existing test entry points for subprocess crash fixtures were marked ignored for direct execution. Benchmarks ran serially in ingestion, footprint and query order.

The cached input comprises 1,000,000 native events (954,611 creates, 6,849 updates, 33,212 deletes and 5,328 identity events), followed by 37,500 historical updates and 12,500 historical deletes. Both engines had 956,187 live rows at the end of native replay. Both asterix-lsm layouts and both Tantivy segment layouts matched all 943,687 settled rows from `live-model.csv` on exact primary key, `time_us` and full `raw_json`. The LSM checks also compared the other CSV fields. Tantivy verification read every live stored document and its timestamp fast field, checking for duplicate and missing keys.

Both engines call the streaming tokenizer from `lsm-jsonbench` on `$.commit.record.text`. The Tantivy text field stores Basic postings with scoring norms disabled, `pk` is indexed and stored, `time_us` is indexed and fast, and `raw_json` is stored in the default LZ4-compressed DocStore with 16 KiB blocks. The range query uses Tantivy's fast field. Asterix-lsm uses PAX, MutableBitmap and Hybrid3Tier with a Roaring threshold of 2,048. Both systems store the original JSON. [Tantivy 0.27.0 API](https://docs.rs/tantivy/0.27.0/tantivy/)

## Exact query parity

Each query matched the live model and all six execution paths on sorted primary keys, row count and integer length sum. The parity passes used separate queries for keys and exact sums, so the timed count-only path could avoid materializing keys or payload. Rust used Unicode scalar counts from the retrieved UTF-8 JSON, matching DataFusion's `LENGTH`. Every timed count and average was checked. An empty payload aggregate returns a SQL NULL average.

| Query | Predicate | Rows | Exact length sum |
| --- | ---: | ---: | ---: |
| FTQ0 | `zznotfound99999` | 0 | 0 |
| FTQ1 | `00056` | 2 | 1,949 |
| FTQ2 | `000` | 164 | 146,593 |
| FTQ3 | `edit` | 35,195 | 28,508,143 |
| FTQ4 | `edit` AND `100` | 134 | 115,722 |
| FTQ5 | (`000` OR `100`) AND `time_us >= 1732207132789926` | 209 | 180,834 |

## 1. Ingestion and durable mutation

Both engines stream and decode the native CSV inside the replay timer. Native replay uses one final durability boundary. Asterix-lsm submits events with per-event WAL sync disabled and then checkpoints and closes. Tantivy uses one 64 MiB indexing worker and the default merge policy, applies PK deletes before replacements, and commits once before waiting for merges. Each engine's background flush or merge work may overlap foreground submission.

Microbatch churn commits the 50,000 historical operations in 50 groups of 1,000. Asterix-lsm uses one durable primary WAL frame per group, with its recoverable PK and DID indexes updated after the frame. Tantivy publishes a durable index commit per group. The separate single-op run applies the first 250 historical events in source order, with one durable commit per event, to fresh copies of the settled 956,187-row native snapshots. Both churn modes use predecoded rows. Snapshot copying and opening are outside the timed operations.

Replay/online time includes foreground submission and all per-group commit acknowledgements for churn. Final drain includes the native final commit, where applicable, and completion of pending flush/compaction or merges. Settled throughput includes the drain. P50 and P99 are nearest-rank percentiles of per-commit wall time and exclude the final drain.

Tantivy's settled native replay throughput was 10.69× the BlockFst rate. BlockFst's settled throughput was 2.09× the Tantivy rate for microbatch churn and 13.10× for the 250 single-op commits.

| Engine | Phase | Ops | Ops/commit | Commits | Replay/online ms | Final drain ms | Total ms | Settled ops/s | Online ops/s | P50 ms | P99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BlockFst | native | 1,000,000 | 1,000,000 | 1 | 29,773.36 | 724.98 | 30,498.34 | 32,788.67 | — | — | — |
| BlockFst | microbatch | 50,000 | 1,000 | 50 | 1,406.35 | 1,915.68 | 3,322.02 | 15,051.06 | 35,553.05 | 24.12 | 81.79 |
| BlockFst | single-op | 250 | 1 | 250 | 1,050.60 | 450.61 | 1,501.21 | 166.53 | 237.96 | 4.03 | 7.19 |
| Tantivy-MultiSeg | native | 1,000,000 | 1,000,000 | 1 | 2,327.33 | 524.49 | 2,851.82 | 350,653.22 | — | — | — |
| Tantivy-MultiSeg | microbatch | 50,000 | 1,000 | 50 | 6,958.37 | 0.54 | 6,958.91 | 7,185.04 | 7,185.59 | 136.01 | 182.90 |
| Tantivy-MultiSeg | single-op | 250 | 1 | 250 | 19,617.56 | 45.59 | 19,663.15 | 12.71 | 12.74 | 84.11 | 135.49 |

| Engine | Phase | Historical deletes | Components | Total B | Inverted B | PAX/DocStore B | LSM bitmap B | Tantivy delete B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BlockFst | native | — | 78 | 714,910,656 | 5,545,856 | 600,347,506 | 125,600 | 0 |
| BlockFst | microbatch | 12,500 | 84 | 745,015,503 | 7,038,707 | 621,737,513 | 129,760 | 0 |
| BlockFst | single-op | 59 | 79 | 715,158,375 | 5,561,019 | 600,533,976 | 125,652 | 0 |
| Tantivy-MultiSeg | native | — | 5 | 294,976,864 | 45,623,444 | 245,218,790 | 0 | 121,362 |
| Tantivy-MultiSeg | microbatch | 12,500 | 13 | 314,498,116 | 49,703,933 | 260,537,506 | 0 | 123,322 |
| Tantivy-MultiSeg | single-op | 59 | 7 | 295,089,422 | 45,650,245 | 245,303,363 | 0 | 120,576 |

[All ingestion measurements](stage4-tantivy-ingest.csv)

## 2. Settled footprint

Sizes are logical file lengths in bytes, after all 50,000 microbatch mutations. Asterix-lsm's component count is the number of primary PAX SSTables. BlockFst is the measured ingestion snapshot. DirectFst replays the same events separately with the other dictionary layout, so background compaction can produce different SSTable boundaries. Tantivy-MultiSeg uses the segments from the default merge policy. Tantivy-1Seg force-merges a copy of that index in 2,975.23 ms, with the copy outside the timer.

The LSM inverted subtotal is FST, DCT and PST bytes. Framing is the remainder of the full `.inv` files. Tantivy's inverted subtotal is the entire `.term`, `.idx` and `.pos` files, including the indexed PK and timestamp fields. The `.pos` bytes are component framing for Basic postings. Tantivy retains the default field norms for the indexed PK and timestamp fields. The total LSM database includes the auxiliary PK and DID trees, whose file bytes appear under those trees. Other bytes include manifests, WAL and lock or dataset metadata as applicable.

| Component | BlockFst | DirectFst | Tantivy-MultiSeg | Tantivy-1Seg |
| --- | ---: | ---: | ---: | ---: |
| Primary SSTables / segments | 84 | 84 | 13 | 1 |
| **Total DB bytes** | 745,015,503 | 745,971,815 | 314,498,116 | 280,384,247 |
| **Inverted subtotal** | 7,038,707 | 8,002,785 | 49,703,933 | 39,816,956 |
| Full `.inv` files | 7,143,036 | 8,098,782 | 0 | 0 |
| FST | 51,887 | 5,358,795 | 0 | 0 |
| DCT | 4,342,763 | 0 | 0 | 0 |
| PST | 2,644,057 | 2,643,990 | 0 | 0 |
| `.inv` framing | 104,329 | 95,997 | 0 | 0 |
| `.term` | 0 | 0 | 40,906,710 | 31,999,280 |
| `.idx` | 0 | 0 | 8,795,702 | 7,817,559 |
| `.pos` | 0 | 0 | 1,521 | 117 |
| Primary PAX `.sst` | 621,737,513 | 621,738,031 | 0 | 0 |
| Primary `.bmap` | 129,760 | 129,760 | 0 | 0 |
| `pki` tree | 54,506,655 | 54,506,655 | 0 | 0 |
| `secondary_did` tree | 61,402,741 | 61,402,741 | 0 | 0 |
| `.store` | 0 | 0 | 260,537,506 | 236,676,805 |
| `.fast` | 0 | 0 | 2,117,078 | 2,001,633 |
| `.fieldnorm` | 0 | 0 | 2,010,002 | 1,887,487 |
| `.del` | 0 | 0 | 123,322 | 0 |
| Other file bytes | 95,798 | 95,846 | 6,275 | 1,366 |
| Deleted docs retained in segments | — | — | 60,587 | 0 |

[Full footprint CSV](stage4-tantivy-footprint.csv)

## 3. Query latency

Each cell is the median cold / warm latency in milliseconds from three serial pairs. Cold starts after clearing asterix-lsm's decoded block/chunk caches or opening a fresh Tantivy reader and searcher. Warm reruns immediately with the same handles and caches. Reader setup and LSM cache clearing are outside the timers. The LSM dictionaries remain open. The primary LSM read cache is configured for 256 MiB, and Tantivy uses the default 100 decoded DocStore blocks per segment reader. The OS page cache is shared and unflushed. Full snapshot verification also reads each engine's data before the measured queries.

The direct API and Tantivy Searcher timings include query construction and execution. The SQL timings include planning and collection with one Tokio worker and `target_partitions = 1`. Both LSM paths allow decoded cache fills. The SQL plans were checked for inverted-index pushdown and empty or raw-JSON-only projection. Tantivy uses `Executor::single_thread()`, `Count` for count-only and an unscored document-address collector for payload aggregation. Stored fields are retrieved in physical document order within each segment. For a single term in a segment without a delete bitset, Tantivy's native count can return the dictionary document frequency. [Tantivy term count implementation](https://docs.rs/crate/tantivy/0.27.0/source/src/query/term_query/term_weight.rs)

### Count-only

| Query | DirectFst Rust | BlockFst Rust | DirectFst SQL | BlockFst SQL | Tantivy-MultiSeg | Tantivy-1Seg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| FTQ0 | 0.0568 / 0.0125 | 0.1342 / 0.1526 | 0.1332 / 0.1140 | 0.2553 / 0.2382 | 0.0217 / 0.0011 | 0.0026 / 0.0003 |
| FTQ1 | 0.0133 / 0.0131 | 0.0450 / 0.0497 | 0.1178 / 0.1116 | 0.1547 / 0.1459 | 0.0214 / 0.0016 | 0.0026 / 0.0003 |
| FTQ2 | 0.0668 / 0.0474 | 0.0707 / 0.0712 | 0.1821 / 0.1791 | 0.2367 / 0.2406 | 0.0219 / 0.0023 | 0.0020 / 0.0003 |
| FTQ3 | 0.3791 / 0.3320 | 0.4567 / 0.4748 | 0.5713 / 0.5215 | 0.7618 / 0.8029 | 0.0440 / 0.0127 | 0.0032 / 0.0003 |
| FTQ4 | 0.1653 / 0.1655 | 0.4124 / 0.4682 | 0.3638 / 0.2988 | 1.1087 / 0.8166 | 0.0939 / 0.0186 | 0.0145 / 0.0058 |
| FTQ5 | 0.3624 / 0.0644 | 0.3050 / 0.1157 | 0.4196 / 0.2040 | 0.5861 / 0.3397 | 0.3678 / 0.2893 | 0.9375 / 0.8383 |

### Payload aggregation

| Query | DirectFst Rust | BlockFst Rust | DirectFst SQL | BlockFst SQL | Tantivy-MultiSeg | Tantivy-1Seg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| FTQ0 | 0.0103 / 0.0101 | 0.1130 / 0.1135 | 0.1709 / 0.1614 | 0.2653 / 0.2619 | 0.0186 / 0.0010 | 0.0028 / 0.0003 |
| FTQ1 | 0.3100 / 0.0773 | 0.2680 / 0.1028 | 0.7555 / 0.4812 | 0.4158 / 0.2563 | 0.0307 / 0.0032 | 0.0119 / 0.0020 |
| FTQ2 | 19.1453 / 5.2747 | 14.6498 / 3.8507 | 17.3384 / 4.4946 | 15.9471 / 4.6779 | 0.7297 / 0.1295 | 0.7873 / 0.5513 |
| FTQ3 | 30.0055 / 18.6914 | 27.4543 / 17.4093 | 32.0965 / 20.6182 | 30.3713 / 20.4882 | 22.3668 / 20.1097 | 25.6173 / 24.2583 |
| FTQ4 | 10.4325 / 2.8794 | 11.0817 / 3.5275 | 11.4872 / 3.5117 | 11.5032 / 3.5643 | 0.5520 / 0.0948 | 0.4779 / 0.3720 |
| FTQ5 | 12.0122 / 2.9026 | 12.2914 / 2.9973 | 12.7239 / 3.5460 | 12.7889 / 3.9673 | 1.3079 / 0.5580 | 1.6805 / 1.5252 |

Tantivy-1Seg had the lowest median warm count latency for FTQ0–FTQ4. DirectFst Rust had the lowest for FTQ5, which combines a timestamp range with the OR expression. Tantivy-MultiSeg had the lowest median warm payload latency for FTQ2, FTQ4 and FTQ5. For the 35,195-hit FTQ3 payload query, Tantivy-MultiSeg had the lowest median cold latency at 22.3668 ms, and BlockFst Rust had the lowest median warm latency at 17.4093 ms.

[All 432 timed samples](stage4-tantivy-queries.csv)

## Reproduction

Run from the repository root with `native.csv`, `churn.csv`, `live-model.csv`, and `manifest.json` in the cached input directory. Use a fresh work directory and run the benchmarks serially after both workspace checks.

```sh
set -e
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-tantivy-bench

input=bench-data/jsonbench-run
work=$(mktemp -d bench-data/stage4-tantivy.XXXXXX)/work
target/release/lsm-tantivy-bench ingest "$input" "$work" docs
target/release/lsm-tantivy-bench footprint "$input" "$work" docs
target/release/lsm-tantivy-bench queries "$input" "$work" docs

shasum -a 256 "$input/native.csv" "$input/churn.csv" "$input/live-model.csv" "$input/manifest.json"
```

| Input | SHA-256 |
| --- | --- |
| `native.csv` | `724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee` |
| `churn.csv` | `bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a` |
| `live-model.csv` | `85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a` |
| `manifest.json` | `34022da6b6ad3394491e3346aeaaad9f8c978354a0bd6ff1258f5dc3f552d242` |
