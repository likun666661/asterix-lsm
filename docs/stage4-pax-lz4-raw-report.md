# Stage 4.6 PAX LZ4 benchmark against Tantivy 0.27.0

## Host and workload

The measured pass ran from 2026-12-08 13:05:58 CST through 2026-12-08 13:07:53 CST (UTC+08:00) on a Mac17,2 with an Apple M5, 4 performance cores, 6 efficiency cores, 32 GiB RAM and an internal APFS SSD. The host ran macOS 26.5.1 (25F80) on AC power with Low Power Mode off. Pre-run load averages were 6.25, 5.28, 4.12. CPU idle was 84%, 85%, and 86% in the three one-second samples immediately before ingestion. The workstation ran its normal background processes. The release build completed before the host samples and before timing. The three stages shared one fresh work directory and reused the verified cached inputs.

The default release profile used rustc 1.100.1 on `aarch64-apple-darwin`, DataFusion 56.0.0 and Tantivy 0.27.0. All 53 enabled workspace tests and Clippy with warnings denied passed before timing. The three pre-existing test entry points for subprocess crash fixtures were marked ignored for direct execution. Benchmarks ran serially in ingestion, footprint and query order.

The cached input comprises 1,000,000 native events (954,611 creates, 6,849 updates, 33,212 deletes and 5,328 identity events), followed by 37,500 historical updates and 12,500 historical deletes. Both engines had 956,187 live rows at the end of native replay. Both asterix-lsm layouts and both Tantivy segment layouts matched all 943,687 settled rows from `live-model.csv` on exact primary key, `time_us` and full `raw_json`. The LSM checks also compared the other CSV fields. Tantivy verification read every live stored document and its timestamp fast field, checking for duplicate and missing keys.

Both engines call the streaming tokenizer from `lsm-jsonbench` on `$.commit.record.text`. The Tantivy text field stores Basic postings with scoring norms disabled, `pk` is indexed and stored, `time_us` is indexed and fast, and `raw_json` is stored in the default LZ4-compressed DocStore with 16 KiB blocks. The range query uses Tantivy's fast field. Asterix-lsm writes ASTRPX02 PAX files. Its Bytes columns use LZ4 when the framed payload saves at least 12.5% over the unframed bytes. Wide Bytes columns use 16 KiB pages. MutableBitmap and Hybrid3Tier with a Roaring threshold of 2,048 are enabled. Both systems store the original JSON. [Tantivy 0.27.0 API](https://docs.rs/tantivy/0.27.0/tantivy/)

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

| Engine | Phase | Ops | Ops/commit | Commits | Replay/online ms | Final drain ms | Total ms | Settled ops/s | Online ops/s | P50 ms | P99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BlockFst | native | 1,000,000 | 1,000,000 | 1 | 30,007.31 | 865.69 | 30,873.00 | 32,390.76 | — | — | — |
| BlockFst | microbatch | 50,000 | 1,000 | 50 | 1,432.38 | 1,915.82 | 3,348.20 | 14,933.38 | 34,906.88 | 26.23 | 53.41 |
| BlockFst | single-op | 250 | 1 | 250 | 1,081.98 | 399.95 | 1,481.94 | 168.70 | 231.06 | 4.09 | 7.76 |
| Tantivy-MultiSeg | native | 1,000,000 | 1,000,000 | 1 | 2,391.35 | 564.74 | 2,956.09 | 338,284.27 | — | — | — |
| Tantivy-MultiSeg | microbatch | 50,000 | 1,000 | 50 | 7,117.50 | 0.25 | 7,117.75 | 7,024.69 | 7,024.94 | 138.34 | 195.95 |
| Tantivy-MultiSeg | single-op | 250 | 1 | 250 | 21,081.76 | 36.34 | 21,118.09 | 11.84 | 11.86 | 91.27 | 145.65 |

| Engine | Phase | Historical deletes | Components | Total B | Inverted B | PAX/DocStore B | LSM bitmap B | Tantivy delete B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| BlockFst | native | — | 77 | 436,147,394 | 5,550,823 | 321,582,562 | 125,548 | 0 |
| BlockFst | microbatch | 12,500 | 83 | 456,719,909 | 7,140,613 | 333,342,127 | 130,140 | 0 |
| BlockFst | single-op | 59 | 78 | 436,313,560 | 5,565,986 | 321,687,479 | 125,600 | 0 |
| Tantivy-MultiSeg | native | — | 5 | 294,976,864 | 45,623,444 | 245,218,790 | 0 | 121,362 |
| Tantivy-MultiSeg | microbatch | 12,500 | 13 | 314,498,971 | 49,704,077 | 260,537,506 | 0 | 123,322 |
| Tantivy-MultiSeg | single-op | 59 | 7 | 295,089,575 | 45,650,245 | 245,303,516 | 0 | 120,576 |

[All ingestion measurements](stage4-pax-lz4-ingest.csv)

## 2. Settled footprint

Sizes are logical file lengths in bytes, after all 50,000 microbatch mutations. Asterix-lsm's component count is the number of primary PAX SSTables. BlockFst is the measured ingestion snapshot. DirectFst replays the same events separately with the other dictionary layout, so background compaction can produce different SSTable boundaries. Tantivy-MultiSeg uses the segments from the default merge policy. Tantivy-1Seg force-merges a copy of that index in 2,600.65 ms, with the copy outside the timer.

The LSM inverted subtotal is FST, DCT and PST bytes. Framing is the remainder of the full `.inv` files. Tantivy's inverted subtotal is the entire `.term`, `.idx` and `.pos` files, including the indexed PK and timestamp fields. Any `.pos` bytes are component framing because the schema requests Basic postings. The total LSM database includes the auxiliary PK and DID trees, whose file bytes appear under those trees. Other bytes include manifests, WAL and lock or dataset metadata as applicable.

| Component | BlockFst | DirectFst | Tantivy-MultiSeg | Tantivy-1Seg |
| --- | ---: | ---: | ---: | ---: |
| Primary SSTables / segments | 83 | 83 | 13 | 1 |
| **Total DB bytes** | 456,719,909 | 457,571,330 | 314,498,971 | 280,384,563 |
| **Inverted subtotal** | 7,140,613 | 8,101,678 | 49,704,077 | 39,817,021 |
| Full `.inv` files | 7,246,450 | 8,198,967 | 0 | 0 |
| FST | 53,189 | 5,442,169 | 0 | 0 |
| DCT | 4,425,822 | 0 | 0 | 0 |
| PST | 2,661,602 | 2,659,509 | 0 | 0 |
| `.inv` framing | 105,837 | 97,289 | 0 | 0 |
| `.term` | 0 | 0 | 40,906,710 | 31,999,248 |
| `.idx` | 0 | 0 | 8,795,846 | 7,817,656 |
| `.pos` | 0 | 0 | 1,521 | 117 |
| Primary PAX `.sst` | 333,342,127 | 333,240,743 | 0 | 0 |
| Primary `.bmap` | 130,140 | 130,124 | 0 | 0 |
| `pki` tree | 54,506,655 | 54,506,655 | 0 | 0 |
| `secondary_did` tree | 61,402,741 | 61,402,741 | 0 | 0 |
| `.store` | 0 | 0 | 260,537,506 | 236,676,282 |
| `.fast` | 0 | 0 | 2,117,789 | 2,002,407 |
| `.fieldnorm` | 0 | 0 | 2,010,002 | 1,887,487 |
| `.del` | 0 | 0 | 123,322 | 0 |
| Other file bytes | 91,796 | 92,100 | 6,275 | 1,366 |
| Deleted docs retained in segments | — | — | 60,587 | 0 |

[Full footprint CSV](stage4-pax-lz4-footprint.csv)

## 3. Query latency

Each cell is the median cold / warm latency in milliseconds from three serial pairs. Cold starts after clearing asterix-lsm's decoded block/chunk caches or opening a fresh Tantivy reader and searcher. Warm reruns immediately with the same handles and caches. Reader setup and LSM cache clearing are outside the timers. The LSM dictionaries remain open. The primary LSM read cache is configured for 256 MiB, and Tantivy uses the default 100 decoded DocStore blocks per segment reader. The OS page cache is shared and unflushed. Full snapshot verification also reads each engine's data before the measured queries. Asterix-lsm probes the decoded cache only for selected PAX pages, coalesces adjacent page misses and checks CRC32 before decoding each missed page.

The direct API and Tantivy Searcher timings include query construction and execution. The SQL timings include planning and collection with one Tokio worker and `target_partitions = 1`. Both LSM paths allow decoded cache fills. The SQL plans were checked for inverted-index pushdown and empty or raw-JSON-only projection. Tantivy uses `Executor::single_thread()`, `Count` for count-only and an unscored document-address collector for payload aggregation. Stored fields are retrieved in physical document order within each segment. For a single term in a segment without a delete bitset, Tantivy's native count can return the dictionary document frequency. [Tantivy term count implementation](https://docs.rs/crate/tantivy/0.27.0/source/src/query/term_query/term_weight.rs)

### Count-only

| Query | DirectFst Rust | BlockFst Rust | DirectFst SQL | BlockFst SQL | Tantivy-MultiSeg | Tantivy-1Seg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| FTQ0 | 0.0110 / 0.0106 | 0.1370 / 0.1283 | 0.1427 / 0.1156 | 0.2222 / 0.2189 | 0.0179 / 0.0009 | 0.0019 / 0.0002 |
| FTQ1 | 0.0133 / 0.0128 | 0.0447 / 0.0432 | 0.1075 / 0.1060 | 0.1446 / 0.1377 | 0.0200 / 0.0016 | 0.0022 / 0.0003 |
| FTQ2 | 0.0437 / 0.0433 | 0.0736 / 0.0752 | 0.1521 / 0.1543 | 0.1851 / 0.1826 | 0.0210 / 0.0024 | 0.0025 / 0.0003 |
| FTQ3 | 0.2939 / 0.3002 | 0.4165 / 0.4074 | 0.4330 / 0.4332 | 0.5333 / 0.5362 | 0.0401 / 0.0128 | 0.0033 / 0.0003 |
| FTQ4 | 0.1455 / 0.1368 | 0.3191 / 0.3148 | 0.2570 / 0.2649 | 0.4366 / 0.4313 | 0.0480 / 0.0159 | 0.0116 / 0.0054 |
| FTQ5 | 0.2305 / 0.0519 | 0.3154 / 0.1221 | 0.3725 / 0.1995 | 0.4265 / 0.2550 | 0.3729 / 0.2804 | 0.8458 / 0.7893 |

### Payload aggregation

| Query | DirectFst Rust | BlockFst Rust | DirectFst SQL | BlockFst SQL | Tantivy-MultiSeg | Tantivy-1Seg |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| FTQ0 | 0.0103 / 0.0101 | 0.1140 / 0.1146 | 0.1454 / 0.1516 | 0.2510 / 0.2465 | 0.0179 / 0.0009 | 0.0016 / 0.0002 |
| FTQ1 | 0.0213 / 0.0139 | 0.0516 / 0.0443 | 0.1630 / 0.1497 | 0.1843 / 0.1775 | 0.0290 / 0.0031 | 0.0089 / 0.0019 |
| FTQ2 | 0.8195 / 0.1076 | 0.7778 / 0.1410 | 0.9583 / 0.3542 | 0.9630 / 0.3578 | 0.6773 / 0.0958 | 0.5795 / 0.4467 |
| FTQ3 | 11.9027 / 4.7561 | 11.5603 / 4.5728 | 13.1581 / 5.8841 | 12.6168 / 5.6639 | 21.1011 / 19.4006 | 23.8055 / 22.9380 |
| FTQ4 | 0.6728 / 0.1696 | 0.8753 / 0.3653 | 0.8645 / 0.3934 | 1.0947 / 0.5924 | 0.5839 / 0.0919 | 0.4460 / 0.3734 |
| FTQ5 | 1.0330 / 0.1078 | 1.1300 / 0.1862 | 1.3491 / 0.3737 | 1.3612 / 0.4198 | 1.0482 / 0.3971 | 1.6156 / 1.3912 |

[All 432 timed samples](stage4-pax-lz4-queries.csv)

## Before and after

The before column uses the recorded Stage 4.5 BlockFst result. The after and Tantivy columns use this run. Both passes used the same cached inputs and benchmark harness. Host load and background merge or compaction timing can vary between passes.

| Metric | BlockFst before | BlockFst after | Tantivy-MultiSeg | Tantivy-1Seg |
| --- | ---: | ---: | ---: | ---: |
| Settled total DB bytes | 745,015,503 | 456,719,909 | 314,498,971 | 280,384,563 |
| Primary PAX SSTables or Tantivy DocStore bytes | 621,737,513 | 333,342,127 | 260,537,506 | 236,676,282 |
| Native replay, settled ops/s | 32,788.67 | 32,390.76 | 338,284.27 | — |
| Microbatch churn, online ops/s | 35,553.05 | 34,906.88 | 7,024.94 | — |
| Microbatch churn, settled ops/s | 15,051.06 | 14,933.38 | 7,024.69 | — |
| Single-op churn, online ops/s | 237.96 | 231.06 | 11.86 | — |
| Single-op churn, settled ops/s | 166.53 | 168.70 | 11.84 | — |
| FTQ0 payload, cold / warm ms | 0.112959 / 0.113459 | 0.113958 / 0.114583 | 0.017875 / 0.000875 | 0.001625 / 0.000166 |
| FTQ1 payload, cold / warm ms | 0.268000 / 0.102750 | 0.051583 / 0.044333 | 0.029042 / 0.003083 | 0.008875 / 0.001916 |
| FTQ2 payload, cold / warm ms | 14.649833 / 3.850666 | 0.777750 / 0.141000 | 0.677333 / 0.095750 | 0.579542 / 0.446709 |
| FTQ3 payload, cold / warm ms | 27.454334 / 17.409250 | 11.560292 / 4.572833 | 21.101083 / 19.400583 | 23.805500 / 22.938042 |
| FTQ4 payload, cold / warm ms | 11.081666 / 3.527500 | 0.875250 / 0.365333 | 0.583917 / 0.091916 | 0.445958 / 0.373375 |
| FTQ5 payload, cold / warm ms | 12.291375 / 2.997334 | 1.129959 / 0.186250 | 1.048250 / 0.397083 | 1.615583 / 1.391209 |

[Stage 4.5 baseline report](stage4-tantivy-raw-report.md)

## Reproduction

Run from the repository root with `native.csv`, `churn.csv`, `live-model.csv`, and `manifest.json` in the cached input directory. Use a fresh work directory and run the benchmarks serially after both workspace checks.

```sh
set -e
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p lsm-tantivy-bench

# Wait for compile load to settle before timing.
input=bench-data/jsonbench-run
run=$(mktemp -d bench-data/stage4-pax-lz4.XXXXXX)
out=$(mktemp -d)
trap 'rm -rf -- "$run" "$out"' EXIT
for stage in ingest footprint queries; do
    target/release/lsm-tantivy-bench "$stage" "$input" "$run/work" "$out"
done
for stage in ingest footprint queries; do
    cp "$out/stage4-tantivy-$stage.csv" "docs/stage4-pax-lz4-$stage.csv"
done

shasum -a 256 "$input/native.csv" "$input/churn.csv" "$input/live-model.csv" "$input/manifest.json"
```

| Input | SHA-256 |
| --- | --- |
| `native.csv` | `724f52808e46d4178a87c8ecfa4d954303dfa44476dfe525ae4495ebde4103ee` |
| `churn.csv` | `bc8b71d219fdb5e465fb939b966d7e3e05c6a30e283b04fa9b59d05c0275620a` |
| `live-model.csv` | `85039e0808aac2be7c40a6d3ed3a1ff84db962a338d2d43b11d1a0dceac8654a` |
| `manifest.json` | `34022da6b6ad3394491e3346aeaaad9f8c978354a0bd6ff1258f5dc3f552d242` |
