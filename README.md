# asterix-lsm

A modern **Rust** LSM-Tree storage engine, SQL query integration (**Apache DataFusion + Apache Arrow**), and empirical benchmarking workbench inspired by Chen Luo's (2020) and Wail Alkowaileet's (2022) UC Irvine / Apache AsterixDB PhD dissertations (*On Optimizing LSM-based Storage for Big Data Management Systems* & *Columnar Formats for Schemaless LSM-based Document Stores*).

Instead of treating academic LSM theorems or industrial heuristics on faith, `asterix-lsm` implements clean, crash-safe storage primitives from scratch and puts them under rigorous, reproducible benchmarks.

> 📄 **Complete VLDB-Format Paper (Synthesizing ALL 14 Stages, 8.40M Real Docs, 67 Figures, 164 Tests)**: **[Chinese Full Academic Edition (Markdown)](docs/paper/asterix-lsm-vldb-paper.md)** · **[English PVLDB Two-Column LaTeX](docs/paper/asterix-lsm-vldb-en.tex)** · **[BibTeX](docs/paper/references.bib)**

---

## Architecture & Highlights

### Stage 1 — Core LSM Engine & Write Stability (`crates/lsm-engine`, `crates/lsm-bench`)
- **Partitioned Leveling LSM Engine**: CRC32-framed WAL with byte-by-byte truncated-tail recovery, double-buffered MemTable, **64-byte cache-line aligned Blocked Bloom Filter**, durable Manifest + orphan cleanup, and Sharded LRU Block Cache (kept completely free of Arrow/DataFusion dependencies).
- **Chapter 5 Two-Phase Benchmark Harness**: Closed-System Testing (`Elastic` vs `Strict T0` calibration) + Coordinated-Omission-free Open-System Running comparing **`NoLimitHardStall` (Theorem 5.1)** vs **`RateLimiterPacing` (RocksDB/Pebble-style)**.

### Stage 2 — Auxiliary Structures, Mutable Delete-Bitmap & DataFusion SQL (`crates/lsm-table`, `crates/lsm-ch4-bench`)
- **Component-Level Range Filter (Zone Map) & Mutable Delete-Bitmap**: Monotonic `0 -> 1` atomic 1-bit-per-entry delete bitmaps persisted in CRC32 `.bmap` sidecars with crash recovery and both **`Lock` (Alg. 2)** and lock-free **`SideFile` (Alg. 3, `delete_seq > entry_seq` invariant)** compaction concurrency control.
- **Multi-LSM Structured Dataset**: Wide-record `tweets` table (`primary` + tiny `pki` + `secondary_user_id`) supporting all three Chapter 4 maintenance strategies: **`Eager`**, **`Validation`** (Direct/Timestamp validation + Merge/Standalone repair), and **`MutableBitmap`**.
- **Index-to-Index Navigation**: `Batched Point Lookup` + **Stateful SSTable Cursor (Exponential Search)** + Blocked Bloom Filter.
- **Apache DataFusion Integration**: Custom `TableProvider` and physical `ExecutionPlan`s (`AsterixSecondaryIndexExec`, `AsterixRangeFilterScanExec`, `AsterixFullScanExec`) with predicate pushdown, Zone Map + Delete-Bitmap pruning, and **Index-Only projection pushdown**.

### Anti-Slop Verification Suite
- 256-case `proptest` state-machine test against `BTreeMap` with **real child-process `exit()` crashes** and torn WAL tail injection.
- Real child-process crash/recovery tests for `.bmap` delete bitmaps, multi-threaded `SideFile`/`Lock` compaction stress tests, lock-free `scan_filtered` concurrency test, Side-file ABA (`delete` -> `reinsert` during compaction) test, multi-tree partial-crash reconciliation test, and DataFusion SQL equivalence tests against in-memory `MemTable` + `EXPLAIN` pushdown assertions.
- Full **943,687-row field-for-field equivalence verification** between `asterix-lsm + DataFusion 56.0`, all four `DuckDB v2.0.1` variants, and both `Tantivy 0.27.0` segment layouts (`MultiSeg` & `1Seg`) on ClickHouse JSONBench Bluesky 1M.
- Zero warnings under `cargo clippy --workspace --all-targets -- -D warnings`.

---

## Key Empirical Findings

### Stage 1: Write Stability (Theorem 5.1 vs. RocksDB-Style Pacing)
👉 Full background, 4 publication figures, and analysis: **[docs/stage1-deep-dive-report.md](docs/stage1-deep-dive-report.md)**

- **Unsustainable Throughput Trap (Ch. 5.6.2)**: Default Elastic L0 batching inflates closed-system $W_{\max}$ by **+62.9% to +192.2%** over Strict $T_0$ batching (`1,287.8 vs 790.7 ops/s` at L0 `3/5/8`; `1,196.9 vs 409.6 ops/s` at L0 `3/5/16`).
- **32× Cache-Miss Mixed Burst (8 s × 12× burst, L0 `3/5/16`)**: `NoLimitHardStall` absorbs bursts with **`9.10 ms`** write P99 but drives L0 to `16` and drops concurrent scan throughput by **-35%** (`35.4k ops/s`); `RateLimiterPacing` caps L0 at `6–8` and keeps read trough **+34% higher** (`47.5k ops/s`), but over-throttling explodes end-to-end write P99 to **`3,818.9 ms`** (`-2.86 kops/s` read loss per L0 file, $R^2 = 0.48$).

![Stage 1: Synchronized Write, L0 Depth, and Read Telemetry](docs/figures/fig3_cache_miss_burst_timeseries.png)

---

### Stage 2: Auxiliary Structures, Mutable Delete-Bitmap & DataFusion SQL
👉 Full background, 4 publication figures, `EXPLAIN` plans, and analysis: **[docs/stage2-deep-dive-report.md](docs/stage2-deep-dive-report.md)**

- **Index-to-Index Navigation (Luo Fig. 4.9)**: `Batched + Stateful Cursor` eliminates nearly all Block Cache lock/hash probes (`92.3k -> 4` at 100% selectivity) and **still beats full table scan at 50% selectivity** (`33.4 ms vs 40.8 ms`, crossover in `50%–70%`).
- **Range Filter Pruning Under 50% Updates (Luo Fig. 4.18)**: On 1d/7d historical queries over 35 components, `Validation` prunes **0%** (`50–84 ms`), `Eager` prunes **5.7%** (`47–55 ms`), while **`MutableBitmap` prunes 97.1% (34/35) and finishes in `2.77–2.86 ms` (16×–30× faster)**.
- **Compaction Concurrency (Luo Fig. 4.22)**: Under 4 concurrent writers at 50% updates, lock-free **`SideFile`** outperforms blocking **`Lock`** by **+35.4%** (`9,975 vs 7,368 rec/s`, `0` vs `11` lock waits).
- **Apache DataFusion SQL End-to-End Speedup** (100k wide rows, 4 MiB cache):

| SQL Workload | Physical Operator | Full Scan | Optimized | Speedup | Primary Blocks |
| :--- | :--- | :---: | :---: | :---: | :---: |
| `WHERE user_id BETWEEN 0 AND 999` (Payload Agg) | `AsterixSecondaryIndexExec` (`batched`, `stateful`) | `72.60 ms` | **`9.99 ms`** | **7.3×** | `10,977 -> 1,245` |
| `SELECT COUNT(id) ... WHERE user_id BETWEEN 0 AND 999` | `AsterixSecondaryIndexExec` (`index_only=true`) | `64.03 ms` | **`6.41 ms`** | **10.0×** | `10,977 -> 0` |
| `WHERE created_ts < 604800` (Historical 7d Agg) | `AsterixRangeFilterScanExec` (`zone_map`, `bitmap`) | `73.32 ms` | **`2.02 ms`** | **36.3×** | `10,977 -> 399` |

**Counter-Intuitive Takeaways (detailed in the deep-dive report)**:
1. **Bypassing the Block Cache itself** is what pushes `batched-stateful` past 50% selectivity (`0` vs `42.3k` cache lock/hash lookups at 50%).
2. **Sorted batch repair beats inline compaction-filter repair by 257× in PKI I/O** (`488` vs `125,669` PKI blocks) because secondary-index keys are in random primary-key order.
3. **On modern fast NVMe**, the primary justification for `MutableBitmap` shifts from write-side speedup to preserving **97% historical Zone-Map pruning** (`2.77 ms` vs `55–84 ms`).
4. **Sequential wide-row scan with Zone-Map + Delete-Bitmap (`2.02 ms`) beats 0-primary-read Index-Only scan (`6.41 ms`)** when lazy secondary indexes must still validate scattered keys against PKI.

![Stage 2: Range Filter Pruning Under 50% Updates](docs/figures/fig7_ch4_range_pruning.png)

---

### Real-World Benchmark: Bluesky 1M JSONBench vs. DuckDB 2.0.1 (`crates/lsm-jsonbench`)
👉 Full analysis, 3 publication figures (`fig9`–`fig11`), and `EXPLAIN ANALYZE` breakdowns: **[docs/jsonbench-deep-dive-report.md](docs/jsonbench-deep-dive-report.md)**

We replayed **1,000,000 real ClickHouse JSONBench Bluesky events** (`480.8 MB` raw NDJSON: `954,611 create`, `33,212 delete`, `6,849 update`, `5,328 identity`) followed by **50,000 online historical edits & deletes** (resulting in **943,687 live rows** verified field-for-field across all engines) on `asterix-lsm + Apache DataFusion 56.0.0` vs. `DuckDB v2.0.1` (`duckdb-scan` and ART-indexed `duckdb-indexed`):

| Workload | `asterix-lsm + DataFusion` (Cold / Warm) | `DuckDB 2.0` Scan (Cold / Warm) | `DuckDB 2.0` ART Indexed (Cold / Warm) | Winner & Warm Speedup |
| :--- | :---: | :---: | :---: | :--- |
| **`JQ3`** (`WHERE did = ...`, 150 rows + `raw_json` avg) | **`1.17 / 0.71 ms`** (`12` blocks) | `21.96 / 13.11 ms` | `6.63 / 1.53 ms` | **LSM `2.1×` vs ART / `18.4×` vs Scan** |
| **`JQ4`** (`SELECT COUNT(pk) WHERE did = ...`, Index-Only) | **`0.31 / 0.20 ms`** (`0` blocks) | `13.42 / 11.91 ms` | `2.28 / 1.01 ms` | **LSM `5.0×` vs ART / `59.3×` vs Scan** |
| **`JQ1`** (`GROUP BY collection TOP 10`, full table) | `661.86 / 694.48 ms` | `4.29 / 3.80 ms` | **`4.42 / 3.59 ms`** | **DuckDB `183×–194×` (columnar)** |
| **`JQ5`** (Historical 30s `time_us < T0+30s`) | `293.73 / 355.13 ms` (`9/83` pruned) | **`6.71 / 5.50 ms`** (`1/10` RG) | `7.04 / 5.74 ms` (`1/11` RG) | **DuckDB `61.9×–64.5×`** |
| **`JQ6-json`** (Recent 30s + `$.commit.record.text <> ''`) | `239.85 / 301.38 ms` (`46/83` pruned) | `81.99 / 68.61 ms` (`10/10` RG) | **`29.61 / 26.66 ms`** (`3/11` RG) | **DuckDB `4.4×` (Scan) / `11.3×` (ART)** |
| **50k Online Mutations** (1 op/txn durable ack) | **`87 ops/s`** (`p99 18.4 ms`) | `40 ops/s` (`p99 44.0 ms`) | **`2,181 ops/s`** (`p99 0.80 ms`) | **DuckDB ART `25×` / LSM `2.2×` vs Scan** |

**Four Real-World Architectural Discoveries (detailed in the report)**:
1. **Secondary-Index Point & Index-Only Supremacy**: `asterix-lsm` beats even **ART-indexed DuckDB 2.0** by **`5.1×–7.8×` cold / `2.0×–5.3×` warm** on `JQ3`/`JQ4` (`12` and `0` primary blocks read).
2. **Key-Order Orthogonality Trap (`JQ5`)**: Unlike Stage 2's time-correlated `tweets` (`97.1%` pruned), Bluesky's AT-URI primary key (`did/collection/rkey`) is orthogonal to `time_us`. Partitioned Leveling shreds deep-level temporal locality (`9/83 = 10.8%` pruned), showing why real-world time-window LSMs require time-prefixed keys or Full-Component Tiering.
3. **DuckDB 2.0 In-Place `UPDATE` Zone-Map Pollution (`JQ6`)**: `duckdb-scan`'s in-place `UPDATE` pollutes `max(time_us)` of old Row Groups (`10/10` scanned, `82.0 ms` on `JQ6-json`), whereas `duckdb-indexed`'s delete-and-append `INSERT OR REPLACE` preserves old Row Group Zone Maps (`3/11` scanned, `29.6 ms`, **2.8× faster**) — reproducing Chen Luo's Ch. 4 Zone-Map theorem on a modern columnar engine!
4. **3-Tree Independent WAL `fsync` Ceiling & Scan Cache Thrashing**: `asterix-lsm`'s 50k single-op mutations are capped at `87 ops/s` (`p50 11.95 ms`) by 3 serial APFS `sync_data()` calls per write (motivating a shared Dataset WAL + Group Commit), and full-table warm scans reveal classic 256 MiB LRU thrashing over a 480+ MB working set.

![Bluesky 1M JSONBench SQL Latency vs DuckDB 2.0](docs/figures/fig9_jsonbench_query_latency.png)

---

### Stage 2.6 — HTAP PAX Columnar LSM Revenge vs. DuckDB 2.0.1 (`crates/lsm-engine`, `crates/lsm-jsonbench`)
👉 Full 3-way analysis, 3 publication figures (`fig12`–`fig14`), and column-level I/O breakdowns: **[docs/jsonbench-htap-deep-dive-report.md](docs/jsonbench-htap-deep-dive-report.md)**

Keeping **`lsm-engine` 100% free of Arrow/DataFusion dependencies** and keeping **strict single-threaded SQL parity** (`target_partitions=1` vs. DuckDB `threads=1`), we added five general-purpose HTAP storage primitives — **PAX columnar SSTable stripes**, **filter-ordered 32 KiB sub-pages inside wide `Bytes` chunks (Lethe key-weaving)**, **merge-free `MutableBitmap` columnar scan (Apache Doris MoW) with `fill_cache=false` bypass**, **zero-allocation RFC 8259 streaming JSON path extraction**, and **authoritative single-WAL + 1k Group Commit** — and re-ran the exact same **943,687-live-row** Bluesky 1M workload (all 84 timed SQL samples exact-matched):

| Workload | `Row LSM v1` (Cold / Warm) | **`HTAP PAX v2` (Cold / Warm)** | `DuckDB 2.0` Scan | `DuckDB 2.0` ART | `v2` vs `v1` | `v2` vs `DuckDB ART` (Cold / Warm) |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **`JQ1`** (`GROUP BY collection`) | `661.9 / 694.5 ms` | **`10.99 / 10.98 ms`** (`1.03 MB`, `0 B json`) | `4.29 / 3.80 ms` | `4.42 / 3.59 ms` | **60× / 63×** | DuckDB `2.5× / 3.1×` (down from `194×`!) |
| **`JQ2`** (`COUNT(DISTINCT did)`) | `616.6 / 677.1 ms` | **`40.04 / 40.07 ms`** (`0 B json`) | `48.31 / 44.66 ms` | `47.00 / 43.33 ms` | **15× / 17×** | **HTAP wins `1.17× / 1.08×`** |
| **`JQ3`** (`WHERE did = ...`, 150 rows) | `1.17 / 0.71 ms` | **`0.436 / 0.301 ms`** (`5` chunks) | `21.96 / 13.11 ms` | `6.63 / 1.53 ms` | **2.7× / 2.4×** | **HTAP wins `15.2× / 5.07×`** (`50×` vs Scan) |
| **`JQ4`** (`COUNT(pk) WHERE did = ...`) | `0.314 / 0.201 ms` | **`0.139 / 0.108 ms`** (`0` reads) | `13.42 / 11.91 ms` | `2.28 / 1.01 ms` | **2.3× / 1.9×** | **HTAP wins `16.4× / 9.35×`** (`110×` vs Scan) |
| **`JQ5`** (Historical 30s window) | `293.7 / 355.1 ms` | **`7.39 / 7.11 ms`** (`95.3%` json skipped) | `6.71 / 5.50 ms` | `7.04 / 5.74 ms` | **40× / 50×** | Near parity (`1.05× / 1.24×`, down from `65×`!) |
| **`JQ6`** (Recent 30s posts) | `147.9 / 197.7 ms` | **`9.67 / 9.66 ms`** (`186/317` pruned) | `31.95 / 20.29 ms` | `14.97 / 12.24 ms` | **15× / 20×** | **HTAP wins `1.55× / 1.27×`** (`3.3×` vs Scan) |
| **`JQ6-json`** (Recent 30s + JSON UDF) | `239.9 / 301.4 ms` | **`35.67 / 35.58 ms`** (`23.6 ms` UDF) | `81.99 / 68.61 ms` | `29.61 / 26.66 ms` | **6.7× / 8.5×** | **HTAP beats Scan `2.3× / 1.9×`** |
| **50k Mutations (1 op/txn)** | `87 ops/s` (`p99 18.4 ms`) | **`246 ops/s`** (`p99 5.15 ms`) | `40 ops/s` | `2,181 ops/s` | **2.8×** (`3->1` fsync) | **HTAP beats Scan `6.1×`** |
| **50k Mutations (1k batch)** | — | **`34,415 ops/s`** (`p99 87.2 ms`) | `848 ops/s` (`p99 1,317 ms`) | `6,964 ops/s` (`p99 1,630 ms`) | **394× vs v1** | **HTAP beats ART `4.94×` tput & `18.7×` p99!** |

![HTAP PAX Columnar LSM Revenge vs DuckDB 2.0](docs/figures/fig12_htap_three_way_latency.png)

---

### Stage 3 — Adaptive Multi-LSM Memory Management & White-Box Online Memory Tuner (Ch. 6, `crates/lsm-ch6-bench`)
👉 Full analysis, 4 publication figures (`fig15`–`fig18`), and exact equations: **[docs/stage3-deep-dive-report.md](docs/stage3-deep-dive-report.md)**

We implemented Chen Luo's complete Chapter 6 memory management architecture directly inside `lsm-engine` (still zero Arrow/DataFusion dependencies): a **shared runtime-resizable `BlockCache` + zero-payload Simulated `GhostCache`** (attributing query vs. merge saved reads separately), a **shared multi-LSM `WriteMemoryPool`** with global LSN tracking, dynamic disk level sizing ($f = 1.5$ hysteresis), and all four flush policies (**`Static`**, **`MaxMemory`**, **`MinLsn`**, **`Optimal`**), plus the **white-box online `MemoryTuner`** (Eq. 6.5 & 6.6 verified to `< 0.5%` against Luo's Example 5.1 & 5.2, 3-point Newton-Raphson fit, and asymmetric shrinking-region cap):

- **Multi-LSM Flush Policies Under Skew (Luo Fig. 6.11, 8 trees, 83 MiB base)**: At `8 MiB` and `80–20` skew, **`Optimal`** cuts SSTable write amplification by **-31.5%** vs. `Static` (`3.18×` vs. `4.65×`) and boosts throughput by **+56.9%** (`21.2k` vs. `13.5k ops/s`; **+62.4%** at `90–10` skew). **`MinLsn`** tracks real hot-tree write skew nearly 1:1 (`68.5% / 78.5% / 89.2%` at `70/80/90%` skew) with zero rate-window tuning and even edges out `Optimal` at `16 MiB` (`2.11×` vs. `2.12×` WA).
- **Zero-Training U-Curve Convergence & Coupled-Cache Surprise (Luo Fig. 6.5 & 6.15)**: Across `12 / 16 / 24 MiB` total budgets, `MemoryTuner` starting cold at `1 MiB` write memory cuts weighted I/O by **-59% to -72%** and converges within **3.8%–6.6%** of the exhaustive ground-truth grid minimum (`2.61 / 2.23 / 1.65 KiB/op`). On the real engine, growing write memory from `1 -> 4 MiB` cuts **query read I/O by -23.5%** (`0.966 -> 0.739 KiB/op`) even while shrinking the read cache (`15 -> 12 MiB`) because compaction cache pollution subsides!
- **Phase-Shift Responsiveness vs. Oscillation (Luo Fig. 6.16 & 6.17)**: After an abrupt `50% -> 5%` write shift, Luo's default **`10%` shrinking cap** glides smoothly with **0 reversals** to the lowest steady-state I/O (**`0.796 KiB/op`**), whereas `30% / 50% / 100%` caps trigger **3–4 oscillations** (`100%` slams the `1 MiB` floor twice, spiking I/O **4.8×** to `3.84 KiB/op`).

![Stage 3: White-Box Memory Tuner I/O U-Curve and Accuracy](docs/figures/fig16_ch6_cost_curve_and_accuracy.png)

---

### Stage 4 — Hybrid FST + 2-Bit Inline / FOR-Delta / Roaring Inverted Index (`crates/lsm-engine/src/inverted`, `crates/lsm-jsonbench`)
👉 Full 6-way ablation, 3 publication figures (`fig19`–`fig21`), and `EXPLAIN ANALYZE` plans: **[docs/stage4-inverted-deep-dive-report.md](docs/stage4-inverted-deep-dive-report.md)**

Adding only lean pure-Rust `fst` and `roaring` to `lsm-engine` (still zero Arrow/DataFusion dependencies), we integrated a **3-tier hybrid inverted index** as CRC32-verified `.inv` sidecars built during LSM flush & compaction, filtered live via **`AND NOT MutableBitmap`** (zero stale results across 50k updates/deletes), and pushed down into DataFusion SQL (`has_token`, `AND`, `OR`, `time_us`):

- **2-Bit Tagged `u64` 3-Tier Posting Encoding**: `0b00` (inline single `doc_id` in 62 bits, **0 B `.pst` I/O**), `0b01` (inline pair `31+31` bits, **0 B `.pst` I/O**), `0b10` (custom 128-doc block-seekable **FOR-Delta + Bitpacking** for `3 <= df <= 2048`), `0b11` (**Roaring Bitmap** for `df > 2048`).
- **6-Way Codec & FST Layout Ablation on Real Bluesky 1M (`141,099` unique terms, `1,190,782` postings across 84 SSTables)**:
  - **`86.2%`** of all local SSTable terms (`375,671 / 435,956`) fit in the 62-bit inline tiers (**0 `.pst` disk reads**), cutting `.pst` size by **-77%** (`12.82 -> 2.95 MB`). Adding FOR-Delta on the medium tier (`60.6%` of postings) saves another **-30.7%** (`2.88 -> 1.99 MB`).
  - **FST Suffix-Minimization Trade-Off Proven**: Non-monotonic inline `doc_id`s inflate `DirectFst` by **+35.9%** (`3.26 -> 4.43 MB`), whereas **`BlockFst + Hybrid3Tier`** shrinks total `.inv` size to **`5.77 MB` (`2.91×` smaller than Pure Roaring's `16.83 MB`)** with only **`42.3 KB` resident FST RAM (`104×` less RAM than `DirectFst`)**! Meanwhile `DirectFst + Hybrid3Tier` delivers **`90 ns`** warm inline lookups (**`4.6×` faster than Pure Roaring**).
- **End-to-End Full-Text SQL Showdown vs. DuckDB 2.0.1 (Single-Threaded, 943,687 Live Rows, 100% Exact Match)**:

| Query | Description | `DirectFst` Hybrid | `BlockFst` Hybrid | `PAX` (No `.inv`) | `DuckDB 2.0.1` | Speedup vs. DuckDB |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **`FTQ1`** | Rare token `00056` (`df=2`, **`0 B` `.pst`**) | **`0.145 ms`** | `0.187 ms` | `393.2 ms` | `525.2 ms` | **`2,807× – 3,624×`** |
| **`FTQ2`** | Medium token `000` (FOR-Delta, 164 rows) | **`0.545 ms`** | `0.599 ms` | `387.3 ms` | `522.9 ms` | **`873× – 959×`** |
| **`FTQ3`** | Dense token `edit` (Roaring count, **`0 B` json**) | **`0.437 ms`** | `0.599 ms` | `380.6 ms` | `520.7 ms` | **`869× – 1,192×`** |
| **`FTQ4`** | Hybrid `AND` (Roaring & FOR-Delta, 134 rows) | **`0.598 ms`** | `0.763 ms` | `422.9 ms` | `605.4 ms` | **`793× – 1,012×`** |
| **`FTQ5`** | `OR` + Recent 30s (`47/84` SSTs pruned, 209 rows) | **`0.885 ms`** | `0.978 ms` | `91.0 ms` | `220.5 ms` | **`226× – 249×`** |

![Stage 4: Hybrid 3-Tier Inverted Index Codec Ablation](docs/figures/fig19_inverted_codec_ablation.png)

---

### Stage 4.5 — Head-to-Head vs. Tantivy 0.27.0 (`crates/lsm-tantivy-bench`)
👉 Full architectural showdown, 3 publication figures (`fig22`–`fig24`), and exact parity tables: **[docs/stage4-tantivy-deep-dive-report.md](docs/stage4-tantivy-deep-dive-report.md)**

To test the true boundary between an **AsterixDB-style HTAP LSM** (`asterix-lsm`: WAL + `MutableBitmap` + PAX + Zone Map + 3-Tier `.inv`) and a **Lucene-style native Rust search engine** (`Tantivy 0.27.0` configured at full strength: identical custom ASCII tokenizer, `Basic` postings with scoring norms disabled, `time_us` Fast Field, 16 KiB LZ4 DocStore, tested in both natural 13-segment `Tantivy-MultiSeg` and force-merged `Tantivy-1Seg` modes), we ran a strict single-threaded head-to-head on all **943,687 live Bluesky 1M rows** (100% exact row, length-sum, and sorted-PK parity across all 6 execution paths):

| Dimension / Workload | `asterix-lsm` (Direct Rust) | `Tantivy-MultiSeg` (13 seg) | `Tantivy-1Seg` (Force-Merged) | Winner & Architectural Driver |
| :--- | :---: | :---: | :---: | :--- |
| **1M Native Bulk Replay** (1 commit) | `32,789 events/s` (`30.5 s`) | **`350,653 events/s`** (`2.85 s`) | — | **Tantivy `10.69×`** (no WAL, 64 MiB RAM batch, no aux OLTP trees) |
| **50k Churn (`1k ops/commit`)** | **`35,553 ops/s`** online (`P50 24.1 ms`) | `7,186 ops/s` (`P50 136.0 ms`) | — | **`asterix-lsm` `4.95×` online (`5.6×` lower P50)** |
| **250 Single-Op Commits (`1 op/commit`)** | **`238.0 ops/s`** online (`P50 4.03 ms`) | `12.7 ops/s` (`P50 84.11 ms`) | — | **`asterix-lsm` `18.7×` online (`20.9×` lower P50; Tantivy has no WAL)** |
| **Settled Total Disk Footprint** | `745.0 MB` (`7.0 MB` text `.inv`) | `314.5 MB` (`49.7 MB` `.term+.idx`) | **`280.4 MB`** (`39.8 MB` `.term+.idx`) | **Tantivy `2.66×`** (LZ4 DocStore; `.term` also indexes 943k PKs) |
| **Count `FTQ0`–`FTQ4`** (Warm median) | `0.013 – 0.332 ms` (84 SSTs) | `0.0011 – 0.0186 ms` | **`0.0003 – 0.0058 ms`** | **Tantivy-1Seg** (`0.3 µs` $O(1)$ FST `doc_freq` shortcut on 0 deletes) |
| **Count `FTQ5`** (`OR` + `time_us>=T1-30s`) | **`0.0644 ms`** (`DirectFst`) | `0.2893 ms` | `0.8383 ms` | **`asterix-lsm` `4.49×` vs MultiSeg / `13.02×` vs 1Seg** (Zone-Map pruning!) |
| **Payload `FTQ1/2/4/5`** (2–209 rows, Warm) | `0.077 – 3.85 ms` | **`0.0032 – 0.558 ms`** | `0.0020 – 1.525 ms` | **Tantivy `10×–38×`** (16 KiB LZ4 blocks; MultiSeg `13×100` cache > 1Seg `1×100`) |
| **Payload `FTQ3`** (35,195 rows / 28.5 MB, Warm) | **`17.41 ms`** (`BlockFst`) | `20.11 ms` | `24.26 ms` | **`asterix-lsm` `1.39×` vs 1Seg** (zero-decompression PAX beats LZ4 decode!) |

![Stage 4.5: Query Latency Showdown vs Tantivy 0.27.0](docs/figures/fig23_tantivy_count_and_payload_queries.png)

#### Stage 4.6 — PAX LZ4 (`ASTRPX02`) + 16 KiB Sub-Pages + Per-Page Decoded `BlockCache` Revenge
Adding pure-Rust `lz4_flex` (`default-features = false`, 1-byte codec framing with 12.5% incompressible fallback, `ASTRPX01` read compatibility), cutting PAX sub-pages to **16 KiB**, and replacing whole-stripe wire caching with a **per-page decoded `BlockCache` (zero I/O, zero CRC32, zero LZ4 decompression on warm hits)** transformed the payload showdown at virtually zero write cost (**`-1.2%`** native replay, microbatch P99 *improved* `81.8 -> 53.4 ms`):

| Metric / Payload Query (`DirectFst` Cold / Warm) | PAX v1 Before | **PAX v2 After (LZ4 16K)** | `Tantivy-MultiSeg` | `Tantivy-1Seg` | Stage 4.6 Gain & Verdict |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PAX `.sst` / Total DB Footprint** | `621.7 / 746.0 MB` | **`333.2 / 457.6 MB`** | `260.5 / 314.5 MB` | `236.7 / 280.4 MB` | **`-46.4%` PAX `.sst` (`-288.4 MB` saved)** |
| **`FTQ2`** (164 rows, 147 KB JSON) | `19.15 / 5.275 ms` | **`0.820 / 0.108 ms`** | `0.677 / 0.096 ms` | `0.580 / 0.447 ms` | **`23.4×` cold / `49.0×` warm; beats `1Seg` `4.15×`!** |
| **`FTQ3`** (35,195 rows, 28.5 MB JSON) | `30.01 / 18.69 ms` | **`11.90 / 4.76 ms`** (`BlockFst` **`4.57 ms`**) | `21.10 / 19.40 ms` | `23.81 / 22.94 ms` | **Beats BOTH Tantivy modes `1.8×–2.1×` COLD & `4.2×–5.0×` WARM!** |
| **`FTQ4`** (`edit AND 100`, 134 rows) | `10.43 / 2.879 ms` | **`0.673 / 0.170 ms`** | `0.584 / 0.092 ms` | `0.446 / 0.373 ms` | **`15.5×` cold / `17.0×` warm; beats `1Seg` `2.20×`!** |
| **`FTQ5`** (`OR` + 30s, 209 rows) | `12.01 / 2.903 ms` | **`1.033 / 0.108 ms`** | `1.048 / 0.397 ms` | `1.616 / 1.391 ms` | **Beats BOTH Tantivy modes COLD & `3.7× / 12.9×` WARM!** |

![Stage 4.6: PAX LZ4 + 16 KiB Per-Page Decoded Cache Before vs After vs Tantivy](docs/figures/fig25_pax_lz4_before_after_tantivy.png)

---

### Stage 5 — Full-Scale Real-World Log & Observability Showdown: 7.46M Real Logs (`crates/lsm-logbench`)
👉 Full 3-way analysis (`asterix-lsm` vs. `Tantivy 0.27.0` vs. `DuckDB 2.0.1`), 3 publication figures (`fig26`–`fig28`), and 1,008 verified samples: **[docs/stage5-logbench-deep-dive-report.md](docs/stage5-logbench-deep-dive-report.md)**

To evaluate our **single-tree append-only time-ordered PAX LZ4 + 3-Tier `.inv`** architecture on its native log-analytics turf with **zero sampling**, we benchmarked **all `4,747,963` LogHub BGL supercomputer system logs** (`427,568` unique terms, `29,414,997` postings — `25×` Bluesky scale) and **all `2,708,746` Elastic Rally `http_logs` web access logs** (`7,456,709` rows total, 100% monotonic timestamps) against **append-only lean `Tantivy 0.27.0` (`MultiSeg` & `1Seg`, NO PK term overhead)** and **timestamp-ordered `DuckDB 2.0.1`** (strictly single-threaded; all 1,008 timed samples exact-matched the source oracle):

- **29.4M-Posting Inverted Codec Scaling (BGL 4.75M)**: **`83.50%`** of all 1.37M local SSTable terms inline in 62 bits (`0 B` `.pst`, **`91–93 ns`** warm lookup on `DirectFst`). `BlockFst + Hybrid3Tier` shrinks `.inv` by **`-56.8%`** vs Pure Roaring (`61.72 -> 26.65 MB`, **`97.5 KB` resident FST RAM — `107×` less than `DirectFst`**, which blows up `+158.9%` from inline IDs!), and its **`.pst` postings (`15.84 MB`, `4.31 b/p`) actually beat Tantivy's own `.idx` (`16.85–17.38 MB`) by `-6.0% to -8.9%`!**
- **Single-Tree Bulk & Streaming Append**: Removing OLTP auxiliary trees lifts bulk ingest `3.3×–4.7×` to **`108k–153k rows/s`** (Tantivy `1.05M–1.25M/s`, DuckDB `6.17M–7.22M/s`), while **50k durable streaming log appends (`1k rows/commit`)** flip dramatically: **`asterix-lsm` (`235,819 rows/s`, `P50 4.01 ms`) crushes Tantivy (`14,071 rows/s`, `P50 61.98 ms`) by `16.8×` throughput & `15.4×` lower P50!**

| Log Workload (Warm Median, Single-Threaded) | `asterix-lsm` (Rust / SQL) | `Tantivy-MultiSeg` | `Tantivy-1Seg` | `DuckDB 2.0.1` | Verdict & Speedup |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`BGL1`** (Rare hex `0x0639e2e0`, 2 rows / 4.75M) | `0.037 / 0.041 ms` | `0.0013 / 0.0025 ms` | **`0.0003 / 0.0018 ms`** | `111.2 / 80.9 ms` | Tantivy wins; **LSM beats DuckDB `1,974×–3,004×`** |
| **`BGL3`–`BGL5`** (28.5k–35.7k rows, payload agg) | **`1.20 – 2.55 ms`** | `11.58 – 17.93 ms` | `12.02 – 18.60 ms` | `28.1 – 103.4 ms` | **`asterix-lsm` crushes Tantivy `7.0×–10.0×` & DuckDB `23×–52×`!** |
| **`BGL6`** (Last-7d window + `error`, 2,977 rows payload) | **`0.159 ms`** (`BlockFst`) | `0.646 ms` | `6.139 ms` | `0.901 ms` | **`asterix-lsm` sweeps: `4.1×` MultiSeg, `38.6×` 1Seg, `5.7×` DuckDB!** |
| **`BGL7`** (Last-7d `GROUP BY level`, 4,832 rows) | **`0.112 ms`** (`0.159 ms` SQL) | `0.184 ms` | `5.185 ms` | `0.234 ms` (`0.458` cold) | **`asterix-lsm` sweeps ALL THREE (`2.1×` warm / `4.1×` cold vs DuckDB)!** |
| **`HTTP1`** (Rare URL `saphoto3`, `SUM(size)`, 2 rows) | **`0.016 ms`** | `0.056 ms` | `0.057 ms` | `9.33 ms` | **`asterix-lsm` beats Tantivy `3.5×` & DuckDB `583×`!** |
| **`HTTP4`** (`status=404 AND images`, 762 rows) | `12.25 ms` | `3.255 ms` | **`3.177 ms`** | `5.135 ms` | **Tantivy wins `3.8×`** (indexes numeric `status`; `images` is dense) |
| **`HTTP5`** (Last-1h spike + `html`, `SUM(size)`, 1,741 rows) | **`0.032 ms`** (`0.027` cnt) | `1.264 ms` | `2.994 ms` | `0.901 ms` | **`asterix-lsm` crushes MultiSeg `39.5×`, 1Seg `93.6×`, DuckDB `28.2×`!** |
| **`HTTP6`** (Full 2.71M-row `GROUP BY status`) | `19.91 ms` (SQL) | `43.29 ms` | `42.95 ms` | **`6.865 ms`** | **DuckDB wins `2.9×`**; **DataFusion SQL beats Tantivy `2.16×`!** |

![Stage 5: Full-Scale LogHub BGL 4.75M Query Showdown](docs/figures/fig27_logbench_bgl_queries.png)

#### Stage 5.5 — Multi-Core Scalability & Mixed Concurrent Read/Write HTAP Stress (`1 / 2 / 4 / 8` Threads)
Adding snapshot-consistent `DB::scan_columnar_partitions` / `DB::query_inverted_partitions` (still zero external deps in `lsm-engine`) and DataFusion multi-partition pushdown, we ran **1,695,176 verified multi-client read queries (Suite A)**, **288 intra-query multi-core samples (Suite B)**, and a **10 s mixed 4-reader + 1-durable-writer HTAP stress test (Suite C)** on Apple M5 (4P + 6E cores) ([Section 6 of Stage 5 Report](docs/stage5-logbench-deep-dive-report.md#6-stage-55-实证加测多核扩展性与混合读写-htap-拷打1--2--4--8-线程) · [Raw Report](docs/stage5-concurrency-raw-report.md)):

- **Suite A (Concurrent Multi-Client Read QPS, 1 -> 8 Readers on BGL 4.75M)**: `asterix-lsm`'s 16-shard decoded `BlockCache` scales **`5.01×`** on `BGL3` (`615 -> 3,078 QPS`), **`5.46×`** on `BGL6` (`6,239 -> 34,073 QPS`, `P99 0.37 ms`), and **`2.10×`** on `BGL2` (`11,886 -> 24,993 QPS`). Meanwhile **`Tantivy-MultiSeg` collapses to NEGATIVE scaling at 8 threads** (`BGL3`: `57.8 -> 50.0 QPS` / **`0.87×`**, `BGL2`: `12,379 -> 8,126 QPS` / **`0.66×`**) due to its unsharded per-segment `StoreReader` `Mutex<LruCache>` — leaving **`asterix-lsm` `61.6×` faster on `BGL3`, `17.0×` faster on `BGL6`, and `3.08×` faster on `BGL2` at 8 concurrent readers!**
- **Suite B (Intra-Query Parallelism, 1 -> 8 Threads)**: `BGL3` (34.2k rows) drops to **`0.675 ms` (`3.14×`)** Direct / **`1.347 ms` (`2.67×`)** DataFusion SQL (crushing 8T Tantivy `8.28 ms` by **`12.3×`** and 8T DuckDB `23.2 ms` by **`34.4×`**). On 2.71M-row `HTTP6` `GROUP BY`, `DuckDB` reaches **`1.645 ms` (`4.57×`)**, `DataFusion SQL` reaches **`6.125 ms` (`3.28×`)**, while `Tantivy` stalls at **`24.38 ms` (`1.69×`)** due to its 2-segment ceiling.
- **Suite C (10 s Mixed HTAP: 4 Readers + 1 Durable Streaming Writer)**: `asterix-lsm` wins durable write throughput (`25,000` vs `15,500 rows/s`, **`1.61×`**) and write P99 (`67.6` vs `120.9 ms`, **`1.79×`**), while transparently exposing a real engine bottleneck: cloning & linearly scanning an unindexed `64 MiB` active `MemTable` under `inner.state.lock()` drops `asterix-lsm` read QPS (`3,481 -> 49.8 QPS`, `BGL3 P99 124.9 ms`), whereas Tantivy's immutable-segment `reader.reload()` keeps `BGL3 P99` flat (`65.1 -> 52.9 ms`, `95.8 QPS`) — pinpointing lock-free `Arc` MemTable snapshots + in-memory MemTable inverted indexing as the exact next HTAP upgrade.

![Stage 5.5: Multi-Core Read Scalability and Intra-Query Parallelism](docs/figures/fig29_concurrency_read_scaling_and_intra_query.png)

#### Stage 5.6 — Lock-Free Indexed `Arc<MemBatch>` Revenge: Total Sweep in Mixed HTAP!
Replacing the monolithic active MemTable clone with **off-lock immutable indexed `Arc<MemBatch>` micro-batches** (carrying atomic superseded bitmaps, Zone Maps, prebuilt `MemInverted`, and pre-split `Arc`-backed PAX `MemColumns`, plus decoupled WAL `write_lock` — zero new dependencies!) turned Stage 5.5 Suite C into a **total, every-metric sweep over `Tantivy-MultiSeg`** ([Section 6.4 of Stage 5 Report](docs/stage5-logbench-deep-dive-report.md#64-stage-56-复仇实证无锁索引化-arcmembatch-彻底打穿混合-htapfig-31) · [Raw Report](docs/stage5-membatch-raw-report.md)):

| Suite C Metric (10 s Mixed HTAP: 4 Readers + 1 Durable Writer) | Stage 5.5 Before | **Stage 5.6 After (`Arc<MemBatch>`)** | `Tantivy-MultiSeg` | After vs. Before | **After vs. Tantivy** |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Durable Streaming Write Rate** (`1k/commit`) | `25,000 rows/s` | **`148,100 rows/s`** (`1,481` commits) | `15,700 rows/s` | **`5.92×`** | **`9.43×` faster!** |
| **Write Commit P50 / P99** | `42.9 / 67.6 ms` | **`4.91 / 24.66 ms`** | `54.2 / 122.0 ms` | **`8.74×` lower P50** | **`11.0×` P50 / `4.95×` P99!** |
| **Concurrent Mixed Read QPS** (`4R + 1W`) | `49.8 QPS` | **`512.6 QPS`** | `92.0 QPS` | **`10.29×`** | **`5.57×` faster!** |
| **`BGL3` Mixed Read P50 / P99** | `84.0 / 124.9 ms` | **`2.77 / 15.06 ms`** | `40.9 / 47.5 ms` | **`30.3×` lower P50!** | **`14.8×` P50 / `3.16×` P99!** |
| **`BGL6` Mixed Read P50 / P99** (Live Growth) | `88.3 / 128.9 ms` | **`10.35 / 32.49 ms`** (`1.33M` live rows!) | `37.2 / 143.3 ms` (`137k` rows) | **`8.53×` lower P50** | **`4.41×` lower P99 (at `9.7×` more live rows)!** |

![Stage 5.6: Lock-Free Indexed MemBatch Revenge in Mixed HTAP](docs/figures/fig31_membatch_htap_revenge.png)

---

### Stage 6 — Schemaless Columnar Storage Format (`ASTRSC01`, Alkowaileet & Carey, PVLDB 2022) (`crates/lsm-engine/src/schemaless`, `crates/lsm-schemaless-bench`)
👉 Full deep-dive report (CN), 3 publication figures (`fig32`–`fig34`), and 210 verified samples: **[docs/stage6-schemaless-deep-dive-report.md](docs/stage6-schemaless-deep-dive-report.md)** · [Raw Report](docs/stage6-schemaless-raw-report.md)

Adding **zero new external dependencies** to `crates/lsm-engine` (pure-Rust RFC 8259 parser, dynamic `SchemaTree` with `Object`/`Array`/`Primitive`/`Union` evolution, Extended Dremel `DefLevel`+`RepLevel` shredder & lossless assembler, **AMAX Mega Leaf Nodes** with **Page Zero** per-column 8B Min/Max Zone Maps & `present_count`, **Zero-Reparse Columnar Compaction**, and `max_dynamic_paths` `_overflow` guard), we benchmarked **all 1,000,000 real Bluesky NDJSON events + 50,000 historical edits & deletes (`943,687` live docs)** with **zero pre-declared schema** against `FixedPAX (ASTRPX02)` and `DuckDB 2.0.1` (`JSON`, `VARCHAR`, and static `read_json_auto` `STRUCT` ceiling):

- **100% Lossless Fidelity & Real-World Union Discovery**: Reconstructed all **`943,687` live Bluesky documents** with `JsonValue::semantic_eq` against the independent replay oracle (plus 500-case random heterogeneous `proptest`). Automatically discovered **232 scalar path/variant columns** and **102 structural markers**, evolving real Bluesky `$.commit.record.subject` into **`Union(Object, Str)` in 242/242 leaves** (and discovering a second real `Union(Int64, Str)` on `$.commit.record.skyfeedBuilder.blocks[].value` in 15 leaves) with `0` overflow rows!
- **Smaller Than Even DuckDB `STRUCT`**: Settled AMAX footprint is **`195.85 MB`** (`40.7%` of source NDJSON, including `31.77 MB` Page Zero + 989,399 PK/Seq/Tombstone entries) — **`-41.7%` smaller than FixedPAX (`336.22 MB`)**, **`-28.4%` smaller than DuckDB JSON/VARCHAR (`273.69 MB`)**, and even **`-0.8%` smaller than static DuckDB STRUCT (`197.41 MB`)**!
- **End-to-End Query Showdown (`SQ1`–`SQ7`, Single-Threaded Cold / Warm Median, 100% Exact Parity across All 210 Samples)**:

| Query | Workload & Structure | **Schemaless AMAX** (Cold / Warm) | `FixedPAX` (Cold / Warm) | `DuckDB 2.0` JSON | `DuckDB 2.0` STRUCT Ceiling | AMAX Cold I/O & Verdict |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **`SQ1`** | `GROUP BY collection` (flat, 943.7k) | `26.16 / 12.83 ms` | `13.52 / 12.39 ms` | `249.5 / 227.4 ms` | **`4.96 / 2.38 ms`** | `514 KB` (vs `1.03 MB` PAX); `17.7×` vs Duck JSON |
| **`SQ2`** | `COUNT(DISTINCT did)` (177,106) | `65.61 / 31.06 ms` | `41.51 / 32.40 ms` | `260.2 / 236.6 ms` | **`24.98 / 21.23 ms`** | `4.93 MB` (vs `10.1 MB` PAX); `7.6×` vs Duck JSON |
| **`SQ3`** | **`JQ6-json` Revenge**: `time_us + text <> ''` | **`32.12 / 5.24 ms`** | `47.85 / 36.98 ms` | `272.4 / 248.8 ms` | **`3.08 / 2.33 ms`** | **`7.06×` vs PAX / `47.5×` vs Duck JSON!** |
| **`SQ4`** | **1D Array**: `langs[]` has `'en'` (57k) | **`8.00 / 2.94 ms`** | `416.3 / 427.1 ms` | `268.3 / 246.7 ms` | `6.81 / 4.25 ms` | **`203 KB` (`1,123×` less I/O); beats STRUCT `1.45×` warm!** |
| **`SQ5`** | **Deep Optional**: `embed.$type` (28k) | **`6.07 / 2.57 ms`** | `423.2 / 429.8 ms` | `261.1 / 236.3 ms` | **`3.75 / 1.25 ms`** | **`116 KB` (`1,972×` less I/O); `167×` vs PAX!** |
| **`SQ6`** | **2D Nested Array**: `facets[].features[].$type` | **`6.45 / 2.53 ms`** | `437.9 / 452.6 ms` | `269.1 / 246.8 ms` | `15.14 / 12.52 ms` | **`129 KB` (`1,767×` less I/O); crushes STRUCT `2.35×` cold / `4.95×` warm!** |
| **`SQ7`** | **Real `Union(Obj,Str)`**: `subject` (843k) | **`0.043 / 0.029 ms`** | `492.8 / 460.6 ms` | `449.5 / 427.8 ms` | `117.6 / 110.4 ms` | **`0 B` Page Zero; `3,807×` vs STRUCT / `15,884×` vs PAX!** |

- **Architectural Ablations**:
  - **Zero-Reparse Columnar Compaction**: Merging 17 persisted Bluesky runs (`233.1 MB` input + `12,503` bitmap invalidations) takes **`2.24 s`** vs `3.31 s` for Reassemble+Reshred (**`1.48×` faster**, **`0` JSON parses/serializes**, 100% identical 943,687 docs).
  - **Schema-Explosion Stress (`50k docs × 2,000 UUID keys`)**: `max_dynamic_paths = 256` slashes Page Zero metadata by **`-83.2%`** (`31.94 -> 5.38 MB`) and keeps typed `first_key` warm reads completely isolated (`0.092 ms`), while honestly quantifying the storage/scan trade-off (`52.5 MB -> 1.36 GB`, `5.18 s` on spilled `last_key`) when all 1,744 overflow keys repeat in *every* row.

![Stage 6: Schemaless Columnar AMAX vs FixedPAX & DuckDB 2.0.1 on Bluesky 1M](docs/figures/fig32_stage6_schemaless_queries.png)

#### Stage 6.5 — ClickHouse-Style 64-Bucket Binary `SharedData` & Top-K Frequency Promotion (`ASTRSC02`)
Solving the exact schema-explosion cliff exposed in Stage 6 without adding any external dependencies to `lsm-engine` (while retaining backward read compatibility with `ASTRSC01` and **zero overhead** when overflow is empty — `shared_bucket_count = 0` on Bluesky 1M, whose footprint even shrank further from `195.85 -> 193.89 MB`!):
- **Schema-Explosion Revenge (`50k docs × 2,000 UUID keys`, `cap = 256`, 100% 50k-doc `semantic_eq`)**: Replacing the monolithic row-major JSON `_overflow` column with **64 independently cached path-grouped binary buckets** (`xxh3_64(path) % 64`, per-bucket Path Dictionary + binary-searchable Path Directory + compact Delta/typed binary sub-streams) slashes total file size **`43.8×`** (**`1,356.00 MB -> 30.93 MB`**, `-97.7%` — even **`-41.1%` smaller than `cap = 4,096`'s `52.50 MB`** while keeping Page Zero **`-82.4%` smaller** at `5.62 MB`!), cuts cold `last_key` I/O **`4,022×`** (`1,348 MB -> 335.2 KB`, reading 1 of 64 buckets per leaf = `1.48%` of SharedData), and accelerates spilled `last_key` queries **`1,747×` cold (`5,261.6 -> 3.013 ms`) & `5,933×` warm (`5,177.9 -> 0.873 ms`, `0 B` I/O)**!
- **Poison-Doc + Zipfian Skew & Zero-Reparse Cross-Run Promotion (`50k docs`, Doc #0 has 500 one-off UUIDs + 50 hot business keys + 2,000 Zipf keys)**: `PathPolicy::FrequencyRanked` rescues hot-key admission in the poisoned leaf from **`0/50 -> 50/50`** (cutting cold `hot_key` I/O **`-85.5%`**, `6,348 -> 923 B`), and cross-run compaction merges 5 heterogeneous runs in **`423.55 ms`**, **promoting all 50 hot keys** straight from binary `SharedData` to typed columns and **demoting 255 poison keys** with **`0` JSON parses and `0` JSON serializations**!

![Stage 6.5 Revenge: 64-Bucket Binary Shared Data & Top-K Frequency Promotion](docs/figures/fig35_stage6_5_shared_data_revenge.png)

#### Stage 6.6 — Zero-Boxing Typed Column Vectors, Dictionary-Direct Execution & Late Materialization (PVLDB 2022, §5)
With **zero wire-format changes** (byte-identical `193.89 MB` `ASTRSC02` files, SHA-256 verified) and **zero new external dependencies**, replacing boxed `Vec<Cell>` (`Cell::Str(Arc<str>)`) in `BlockCache` with contiguous typed vectors (`Vec<i64>`, `FlatBytes`, dictionary-preserving `DictBytes`) plus five general-purpose vectorized `Leaf` operators (`filter_int64`, late-materialized `count_nonempty_str_selected`, dictionary-direct `aggregate_str_counts` & `count_rows_containing_str`, and exact byte-arena `visit_distinct_str`) enables **zero-schema `asterix-lsm` to beat static pre-shredded `DuckDB 2.0.1 STRUCT` on 5 of 7 warm Bluesky 1M queries and virtually tie the other 2 (within `0.16–0.19 ms`)**:

| Query (`943,687` Live Docs, 1 Thread) | Stage 6.5 Boxed (Cold / Warm) | **Stage 6.6 Vectorized (Cold / Warm)** | `DuckDB 2.0.1 STRUCT` (Cold / Warm) | Vectorized vs Boxed | **Vectorized vs `DuckDB STRUCT` (Warm)** |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`SQ1`** `GROUP BY collection` | `23.15 / 10.33 ms` | **`8.79 / 1.914 ms`** | `4.96 / 2.379 ms` | **`2.63× / 5.40×`** | **AMAX wins `1.24×`!** |
| **`SQ2`** `COUNT(DISTINCT did)` | `58.04 / 26.79 ms` | **`39.03 / 19.139 ms`** | `24.98 / 21.231 ms` | **`1.49× / 1.40×`** | **AMAX wins `1.11×`!** |
| **`SQ3`** `time_us + text<>''` | `30.22 / 5.236 ms` | **`23.47 / 2.494 ms`** | `3.08 / 2.334 ms` | **`1.29× / 2.10×`** | Virtual tie (`+0.16 ms`)! |
| **`SQ4`** 1D array `langs[]='en'` | `7.54 / 2.505 ms` | **`7.12 / 2.498 ms`** | `6.81 / 4.254 ms` | `1.06× / 1.00×` | **AMAX wins `1.70×`!** |
| **`SQ5`** Deep opt. `embed.$type` | `5.66 / 2.296 ms` | **`4.75 / 1.438 ms`** | `3.75 / 1.246 ms` | **`1.19× / 1.60×`** | Near tie (`+0.19 ms`)! |
| **`SQ6`** 2D array `facets[][].$type` | `6.22 / 2.375 ms` | **`5.09 / 1.361 ms`** | `15.14 / 12.516 ms` | **`1.22× / 1.75×`** | **AMAX crushes `9.20×` (`2.98×` cold)!** |
| **`SQ7`** Union `subject` | `0.027 / 0.026 ms` | **`0.026 / 0.025 ms`** | `117.6 / 110.4 ms` | `1.04× / 1.04×` | **AMAX crushes `4,416×`!** |

![Stage 6.6: Zero-Boxing Typed Column Vectors & Dictionary-Direct Execution](docs/figures/fig36_stage6_6_typed_vectors_revenge.png)

#### Stage 6.7 — `ASTRSC03` Lazy Restart-Point `KeySeqBlock` & Tunable Leaf Granularity (PVLDB 2022, §4.2–4.3)
Splitting `PageZero` into a tiny LZ4-compressed Meta Header plus an on-demand cached **16-row restart-point `KeySeqBlock`** (prefix-compressed PKs + ZigZag Delta-Varint `seq`, backward-compatible with frozen `ASTRSC01` & `ASTRSC02` fixtures, zero new dependencies) and exposing configurable **`max_leaf_rows` (`1..=65,535`)** reproduces Alkowaileet §4.3's exact footprint / open / scan / point-lookup trade-off across `4,096`, `15,000` (paper default), and `32,768` rows/leaf on Bluesky 1M (all `943,687` live docs `semantic_eq` verified at every size; all 126 `SQ1`–`SQ7` runs read **`0` KeySeqBlock bytes**):

| Config (Bluesky 1M, `943.7k` Live) | Page Zero | Total File | Resident Meta RAM | `Table::open()` | Cold `lookup_key` / `get_document` | Warm `lookup_key` | Warm `SQ1` / `SQ3` / `SQ7` |
| :--- | ---: | ---: | ---: | ---: | :---: | :---: | :---: |
| `ASTRSC02` (`4,096`, eager PKs) | `29.81 MB` | `193.89 MB` | `163.61 MB` | `87.10 ms` | — | — | `1.91 / 2.49 / 0.025 ms` |
| **`ASTRSC03` (`4,096`, HTAP sweet spot)** | **`18.78 MB`** (`-37.0%`) | **`182.86 MB`** | **`19.17 MB`** (`-88.3%`) | **`13.01 ms`** (`6.7×`) | **`18.9 µs` / `2.56 ms`** | **`0.42 µs`** | `1.79 / 2.66 / 0.024 ms` |
| **`ASTRSC03` (`15,000`, paper default)** | **`17.96 MB`** (`-39.7%`) | **`180.07 MB`** | **`6.10 MB`** (`-96.3%`) | **`4.83 ms`** (`18.0×`) | `88.2 µs` / `10.84 ms` | **`0.46 µs`** | **`1.79 / 2.33 / 0.007 ms`** |
| **`ASTRSC03` (`32,768`, scan-heavy)** | **`17.76 MB`** (`-40.4%`) | **`179.21 MB`** (`-9.2%` vs Duck) | **`3.15 MB`** (`-98.1%`) | **`3.14 ms`** (`27.7×`) | `222.6 µs` / `25.48 ms` | **`0.46 µs`** | **`2.02 / 2.33 / 0.003 ms`** |

![Stage 6.7: ASTRSC03 Lazy Restart-Point KeySeqBlock & Tunable Leaf Granularity](docs/figures/fig37_stage6_7_page_zero_and_leaf_tradeoff.png)

#### Stage 6.8 — `ASTRSC04` Single-Stream Array-Delimiter-Level (`AD`) Encoding (PVLDB 2022, §3.1)
Collapsing the three repeated-column structural streams (`definition` + `repetition` + `coordinates`) into a **single lossless RLE+LZ4 `Array-Delimiter-Level (AD)` stream** across arbitrary depths $d \in [1, 128]$ (with $O(1)$ RLE gap skipping for empty rows, inner delimiters, and sparse/Union holes, 4-generation backward read compatibility `ASTRSC01/02/03/04`, and zero new dependencies):
- **Bluesky 1M (`943,687` live docs, 100% `semantic_eq`)**: Slashes repeated-column structural wire bytes by **`-29.1% to -30.4%`** (total repeated pages `-12.1% to -13.4%`), cuts **cold `SQ4` (`langs[]`) by `-34.5% to -41.6%` (`8.71 -> 5.09 ms`, beating DuckDB STRUCT cold `6.81 ms`!)**, and cuts **cold `SQ6` (`facets[].features[].$type` 2D array) by `-45.1% to -49.2%` (`4.37 -> 2.22 ms` at 15K — `6.83×` faster cold than DuckDB STRUCT `15.14 ms`!)**.
- **50k Nested-Array Benchmark (1D `readings[32]`, 2D `games[4].consoles[3]` + 25%-hole `title`, 3D `matrix[2][2][4]`)**: Cuts structural bytes by **`-58.1%` raw (`7.45 -> 3.13 MB`) / `-57.5%` wire** (up to **`-88.9%` raw / `-87.1%` wire** on `readings[32]`), and speeds up cold 1D/2D/3D scans by **`-42.8% to -73.1%` (`1.75×–3.71×` faster)**!

![Stage 6.8: ASTRSC04 Single-Stream Array-Delimiter-Level Encoding](docs/figures/fig38_stage6_8_array_delimiter.png)

#### Stage 6.9 — Multi-Component LSM Reconciliation with Lazy Batched Column Skip (PVLDB 2022, §4.4)
Adding unified row-major in-memory (`MemComponent`) + multi-run on-disk (`Table`) LSM reconciliation (`reconcile.rs`, zero new dependencies, zero wire changes) comparing **`ReconcileMode::LazyBatched`** (key-only k-way merge -> per-leaf surviving `SelectionVector` -> disjoint-leaf `0`-KeySeqBlock fast path -> `0 B` skip of fully-shadowed leaves -> batched vectorized evaluation) against **`ReconcileMode::EagerCursor`** across 558 verified samples:
- **Shadowing Sweep (`50k` Bluesky docs across 13 base leaves, `SQ1+SQ3+SQ6`)**: At `0%` overlap, disjoint-leaf `KeySeqBlock` bypass accelerates `LazyBatched` **`7.43×` cold / `38.9×` warm (`7.40 -> 0.19 ms`)**. From `0% -> 100%` contiguous shadowing, `LazyBatched` skips all 13 shadowed base leaves linearly (**`550.2 KB -> 0 B`**, `-100%` column I/O with memory overrides; `-67.1%` with disk overrides), while an honest `50%` scattered-update control confirms `0/13` whole-leaf skips when every leaf retains survivors.
- **Live Uncompacted Bluesky 1M Stack (`16` flushed runs + `50k` churn in `MemComponent`, `943,687` live docs)**: `LazyBatched` beats `EagerCursor` on 6/7 cold and 7/7 warm queries and slashes **`SQ3` cold column I/O by `-91.8%` (`10.57 MB -> 868.6 KB` — `12.4×` less column I/O than even the compacted PK-sorted file because chronological L0 runs preserve time locality!)**, while cleanly quantifying the `~110–140 ms` 1.04M-key merge overhead of 16 overlapping L0 runs.

![Stage 6.9: Multi-Component LSM Reconciliation with Lazy Batched Column Skip](docs/figures/fig39_stage6_9_lazy_batched_reconcile.png)

#### Stage 6.10 — `ASTRSC05` Physical Megapage Packing (`empty_page_tolerance`) & Shared `BlockCache` Page Confiscation (PVLDB 2022, §4.2–4.3)
Adding physical page-aligned descending-size megapage packing (`ASTRSC05`, 5-generation read compatibility `ASTRSC01–05`, zero new external dependencies), coalesced multi-column span `pread`s, and RAII `ConfiscationLease` write-page borrowing from the shared read `BlockCache`:
- **`empty_page_tolerance` Pareto Frontier (`Bluesky 1M`, `943,687` live docs `semantic_eq` across all 13 layouts)**: Default `16 KiB, tol=0.25` trades just **`+1.11%` padding (`+2.06 MB`, `183.97 -> 186.03 MB`)** to cut extra cross-page splits by **`-56.1%` (`2,493 -> 1,095`)** at `4K` leaves — and **`+0.63%` (`+1.15 MB`) for `-63.9%` splits (`1,089 -> 393`)** at `15K` leaves (reaching `0` splits at `tol=1.00`, `+10.97%` pad).
- **Coalesced Multi-Column `pread` Collapse (`4K` leaves, `16 KiB, tol=0.25`)**: Slashes cold `pread()` syscalls by **`1.72×`** (`5-col`: `1,210 -> 705`), **`3.94×`** (`10-col`: `2,420 -> 614`), **`6.55×`** (`15-col`: `3,630 -> 554`, `-84.7%`), **`74.5×`** (`1,000` full point reads: `148,969 -> 2,000`), and **`147.9×`** (`Full Assembly` of all `943,687` docs: **`35,793 -> 242` — 1 `pread`/leaf!**), while honestly noting that warm local OS-cache latency stays neutral (`+0–4%`) due to gap-crossing bytes (`+44%` on `15-col`) whereas direct-I/O NVMe & S3/GCS Range-GET workloads reap the full syscall reduction.
- **Shared `BlockCache` Page Confiscation vs. Dedicated 50/50 Reserve (`4 / 8 / 16 MiB` Total Budget)**: Borrowing `< 0.9 MiB` of staging pages on demand from the read cache instead of statically locking half the pool lifts steady-state read hit rate at **`8 MiB`** from **`20.5% -> 85.7%` (`4.18×`, only `1` eviction!)** during flush and **`26.8% -> 69.6%` (`2.60×`, compaction `-12.5%` faster!)**, hits **`100.0%` (`0` misses, `0` evictions)** at **`16 MiB`**, and leaks **`0 B`** after every run (`confiscated_after_bytes == 0`).

![Stage 6.10: ASTRSC05 Physical Megapage Packing & Shared BlockCache Page Confiscation](docs/figures/fig40_stage6_10_megapage_confiscation.png)

#### Stage 6.11 — `PKI` & Secondary Index Sorted Batched Point Lookup -> AMAX Single-Pass Scan (PVLDB 2022, §4.6 & Table 3)
Completing all six Alkowaileet & Carey (PVLDB 2022) optimizations with **zero new external dependencies** and **zero wire-format changes** (reusing our Blocked-Bloom-Filter `DB` for `PrimaryKeyIndex` and `Int64SecondaryIndex`, plus stateful forward restart-group `KeySeqBlock::lookup_sorted_batch`, monotonic `Table::lookup_sorted_keys`, and single-prefetch `Leaf::count_non_null_selected`):
- **Exp A — Table 3 Reproduction on Bluesky 1M (`$.time_us` Secondary Index, `1 / 5 / 10` cols + `full_doc`, `0.001%–10.0%` selectivity, `4K` & `15K` leaves, all `672/672` samples exact parity, all `240/240` sorted samples verified `0 B` on untouched leaves)**:
  - At **`0.001%`** (`9` rows, `4/231` leaves), `SortedBatchedSinglePass` sweeps `FullColumnarScan` **16/16**: **`23.1×` faster cold `1-col` (`5.36 -> 0.23 ms`)**, **`~36×` warm (`0.36 -> 0.01 ms`)**, `7.6×` cold `5-col`, `3.46×` cold `10-col` (`4K` also beats `15K` by `3.3×–4.3×` at `0.001%`).
  - At **`1.0%`** (`9,437` rows), sorting PKs & reusing the stateful cursor beats `NaiveUnsortedPointLookup` by **`3.66×–4.08×` warm at `4K`** and **`4.09×–5.37×` warm at `15K`** (`10-col`: `19.24 -> 3.58 ms`; `full_doc`: `101.88 -> 24.91 ms`).
  - **Honest Yao Leaf Fan-out Crossover**: Because Bluesky PKs (`did/collection/rkey`) are uncorrelated with `$.time_us`, by `0.1%` selectivity (`944` rows) hits already fan out to **`223/231` (`96.5%`) `4K` leaves** and **`63/63` (`100%`) `15K` leaves**, letting our `0 B`-KeySeqBlock Stage 6.6 `FullColumnarScan` overtake at `>= 0.1%` and sweep **16/16 at `10.0%`**.
- **Exp B — `PKI` Upsert Maintenance Ablation (`50k` Ops at `0% / 20% / 100%` Updates, `12/12` Identical Anti-Matter & Final Postings)**:
  - On fresh inserts (`0%` updates), `With-PKI` eliminates **100% of AMAX I/O** (`50,000 -> 0` probes, `231 -> 0` preads, `14.48 MB -> 0.00 B`), and cuts AMAX probes **`-80%`** at `20%` updates.
  - **Honest Break-Even Finding**: End-to-end throughput favored `No-PKI` at all three ratios (`733k vs 442k ops/s` at `0%`, `607k vs 123k` at `20%`, `567k vs 68k` at `100%`) because `ASTRSC03–05` compresses all `943,687` PKs into just **`14.48 MB`** of cache-resident `KeySeqBlock`s (`< 0.5 µs` direct probe), whereas a separate `PKI` LSM-Tree adds **`40.24 MB`** of SSTables (`2.78×` larger!) plus per-op LSM lookup/write overhead — proving a standalone `PKI` only wins when primary `KeySeqBlock`s vastly exceed cache RAM (while per-leaf Bloom filters in `PageZero` avoid the separate tree altogether).

![Stage 6.11: PKI & Secondary Index Sorted Batched AMAX Scan](docs/figures/fig41_stage6_11_pki_secondary_index.png)

#### Stage 6.12 — Full-Scale Multi-Core E2E Showdown (`1 / 2 / 4 / 8` Threads): Final `ASTRSC05` vs. `DuckDB 2.0.1` vs. `Tantivy 0.27.0`
Putting the completed `ASTRSC05` schemaless columnar engine (now with zero-dep `std::thread::scope` + `AtomicUsize` work-stealing leaf parallelism and lock-free `Arc<ComponentStack>` HTAP snapshots) into a full-scale, 6-engine multi-core showdown on **all `943,687` live Bluesky docs** (`1,008/1,008` intra-query exact parity samples, **`29.65M` verified concurrent serving requests** including **`9.30M` full-JSON point lookups**, and a 10 s `4R+1W` durable HTAP storm):
- **Suite 0 — Pareto Winner in Footprint & 8T Ingest**: **`ASTRSC05-15K`** is **both the smallest (`176.95 MB`) AND the fastest 8T ingest (`682,300 docs/s`, `1.38 s`)** across all 6 engines — **`1.95×` smaller & `1.69×` faster** than `DuckDB-JSON` (`345.78 MB`, `404k/s`), **`3.04×` smaller & `5.25×` faster** than lossless indexed `DuckDB-Struct` (`538.46 MB`, `130k/s`), and **`2.76×–3.16×` smaller & `4.05×–13.4×` faster** than `Tantivy-JSON` (`489–560 MB`, `51k–169k/s`)!
- **Suite A — 8T Warm Intra-Query Scaling**: `ASTRSC05-15K` scales **`3.54×–4.76×` on 8T** (Apple M5 4P+6E) to reach **sub-ms on 6/7 queries**: **beats `DuckDB-Struct` on 6/7 warm 8T queries (`2.96×–280×`; `SQ7` 1T `0.007 ms` = `3,873×`!)**, crushes `DuckDB-JSON` on 7/7 (`5.4×–14,564×`), and **sweeps ALL 6 engines on `SQ3` (`0.262 ms` — `1.78×` Tantivy-MultiSeg, `2.83×` Tantivy-1Seg, `7.45×` DuckDB-Struct)**, while Tantivy's `2.8×–3.2×` larger inverted/fast-field index leads pure dictionary-count queries (`SQ1`, `SQ4`, `SQ5`, `SQ6`) and DuckDB-Struct leads parallel distinct `SQ2` (`2.57` vs `11.3 ms`, where `ASTRSC05` still beats Tantivy-MultiSeg `1.96×`).
- **Suite B — 8-Client Concurrent Serving (`29.65M` Requests)**: `ASTRSC05` scales linearly **`4.56×–5.42×`** with zero lock collapse, taking **#1 overall on `SQ3` (`7,304 QPS`) and `SQ7` (`810,177 QPS`)**, while honestly showing row-oriented `Tantivy-JSON` dominating full-doc `PointLookup` (`330k–377k QPS` vs `ASTRSC05-4K`'s `3,383 QPS`) and `DuckDB` collapsing `-50%` at 8C `PointLookup` (`36.6k -> 18.0k QPS`).
- **Suite C — 10 s Mixed HTAP (`4R + 1W` Durable 1k-Doc Commits)**: `ASTRSC05-15K` sustains **`44,900 mutations/s`** (`P50 10.3 ms`, `56` confiscated-cache flushes, **`0 B` cache leaked**) — **`16.6×` higher write throughput & `35×` lower commit P50** than `Tantivy-JSON-MultiSeg` (`2,700 mutations/s`, `P50 361.3 ms`), while cleanly exposing that 56 uncompacted L0 runs pull mixed read QPS to `36.1 QPS` vs Tantivy's auto-merged `703.4 QPS` (pinpointing background L0->L1 compaction as the exact next upgrade!).

![Stage 6.12 (Part 1): Footprint, 8T Ingest & 8T Intra-Query Showdown](docs/figures/fig42_stage6_12_multicore_e2e_ingest_and_intra.png)
![Stage 6.12 (Part 2): 8-Client Concurrent Serving QPS & 10 s Mixed HTAP Stress](docs/figures/fig43_stage6_12_concurrent_serving_and_htap.png)

#### Stage 6.13 — Cross-Corpus 7.46M-Document Multi-Core E2E Showdown (`http_logs 2.71M` + `BGL 4.75M`)
Extending the multi-core schemaless showdown to **8.40 million real-world documents across 3 domains** by adding zero-boxing numeric/dictionary kernels (`sum_int64_selected`, `aggregate_int64_sum_by_int64`, `filter_str_eq_selected`, still zero external deps in `lsm-engine`) and running **Elastic Rally `http_logs` (`2,708,746` native NDJSON)** + **LogHub `BGL` (`4,747,963` supercomputer JSON events)** across all 5 engines (`960/960` analytical exact parity samples + **`26.90M` verified serving requests**):
- **Suite 0 — `3.9×–11.0×` Smaller Footprint & `2.00M–2.38M docs/s` 8T Ingest**: `ASTRSC05-15K` stores **`2.71M` `http_logs` in `46.69 MB`** (`2.38M docs/s`, `0.46 ms` open — **`3.90×–6.37×` smaller**) and **`4.75M` `BGL` in `49.62 MB` (`10.5 B/doc`!)** (`2.00M docs/s`, `0.77 ms` open — **`4.79×–10.99×` smaller** than Tantivy `238–270 MB`, DuckDB-JSON `492 MB`, and DuckDB-Struct `545 MB`!).
- **Suite A — 8T Warm Intra-Query Showdown**: `ASTRSC05-15K` takes **#1 of all 5 engines** on **`HQ3` (`0.058 ms` 2T / `0.124 ms` 8T)**, **`HQ4` (`0.338 ms` 8T)**, and **`BQ3` (`0.026 ms` 1T / `0.089 ms` 8T — `8.7×` DuckDB-Struct, `9.2×` Tantivy-MS, `3,712×` DuckDB-JSON!)**, beats `DuckDB-Struct` on `5/8` warm 8T queries (`BQ1` `1.44 vs 3.02 ms`, `BQ4` `1.55 vs 2.15 ms`), and crushes `DuckDB-JSON` on all `8/8`.
- **Suite B — 8-Client Concurrent Serving (`26.90M` Requests, `4.68×–6.38×` Scaling)**: Takes **#1 overall** on **`HQ3` (`65,610 QPS`)**, **`HQ4` (`5,952 QPS`)**, and **`BQ3` (`179,644 QPS` = `12.6×` Tantivy-MS / `16.5×` DuckDB-Struct!)**, AND on narrow/medium JSON schemas (`5–6` fields) **`ASTRSC05` crushes 8C-collapsed `DuckDB-Struct` on `PointLookup` by `9.68×` on `http_logs` (`183,387 vs 18,945 QPS`) and `2.09×` on `BGL` (`31,153 vs 14,930 QPS`)**!

![Stage 6.13 (Part 1): 7.46M Multi-Corpus Footprint, 8T Ingest & 8T Intra-Query Showdown](docs/figures/fig44_stage6_13_multicorpus_footprint_and_intra.png)
![Stage 6.13 (Part 2): 8-Client Concurrent Serving QPS Across 7.46M Docs](docs/figures/fig45_stage6_13_multicorpus_concurrent_qps.png)

#### Stage 6.14 — Schemaless `ASTRSC05` × Apache DataFusion 56.0 SQL Engine (`JsonPathPushdownRule` + Zero-Copy Arrow Bridge)
Wiring `ASTRSC05` into **Apache DataFusion 56.0** inside `crates/lsm-table/src/schemaless_sql.rs` (keeping **`crates/lsm-engine` 100% Arrow/DataFusion-free** with zero new dependencies!) via a logical `(_pk, _doc)` `SchemalessTableProvider`, 7 full-fallback JSONPath UDFs (`json_get_str/i64/f64/bool`, `json_contains_str`, `json_get_str_list` + `UNNEST`, `json_type`), a custom DataFusion `OptimizerRule` (**`JsonPathPushdownRule`** setting `materialize_doc = false` + pushing PageZero Zone Maps, `SelectionVector` filters, and `page_zero_type_summary`), and multi-core work-stealing `SchemalessScanExec` across all **8,400,396 live docs** (`16/16` SQL queries exact-matched both independent oracles and raw-doc fallback!):
- **Pushdown Ablation (`8T` Warm Bluesky 1M)**: `JsonPathPushdownRule` accelerates pure SQL **`106× to 396×`** over naive `_doc` JSON parsing (`SQ1`: `698.2 -> 6.59 ms`, `SQ3`: `686.2 -> 1.73 ms` = **`396.4×`**, `SQ6`: `627.0 -> 3.08 ms`, `SQ7`: `807.1 -> 3.59 ms` with **`0` preads & `0 B` even cold!**).
- **`COUNT(DISTINCT)` 8-Core Redemption**: Feeding our zero-copy Arrow buffers into DataFusion's 8-partition hash aggregator speeds up **`BQ2` (4.75M `DISTINCT node`) `4.96×` over our native Rust (`73.39 -> 14.81 ms`), BEATING static `DuckDB 2.0.1 Struct` (`17.30 ms`) by `1.17×` in pure schemaless SQL!** Also speeds up `SQ2` (`11.34 -> 7.21 ms`), `HQ2` (`12.50 -> 7.59 ms`), and `HQ1` (`7.45 -> 4.37 ms`) over native Rust.
- **Pure Schemaless SQL vs. DuckDB 2.0.1 (`8T` Warm)**: Beats **`DuckDB-JSON` on all `15/15` baseline queries by `6.5×–266×`** and beats **static pre-shredded `DuckDB-Struct` on `SQ3` (`1.85×`), `SQ4` (`1.90×`), `SQ6` (`2.17×`), `SQ7` (`10.0×`), and `BQ2` (`1.17×`)**, plus executes full relational `SQ8` (`WHERE + GROUP BY + ORDER BY LIMIT 10`) in **`1.74 ms` warm**!

![Stage 6.14: Schemaless ASTRSC05 x Apache DataFusion 56.0 SQL Engine](docs/figures/fig46_stage6_14_datafusion_schemaless_sql.png)

#### Stage 6.15 — Full DataFusion 56.0 SQL Serving, Complex Relational SQL (`JOIN`/`WINDOW`/`HAVING`), Dictionary-Direct `GROUP BY` & Live HTAP with Async L0->L1 Compaction
Pushing `ASTRSC05` × Apache DataFusion 56.0 into full production-grade multi-client SQL serving, complex relational SQL, and live mixed HTAP while keeping **`crates/lsm-engine` 100% Arrow/DataFusion-free** and **`ASTRSC01–05` wire-unchanged**:
- **Dictionary-Direct `GROUP BY` Pushdown (`EXPLAIN` verified `Dictionary(UInt32, Utf8)` + `CAST` hoisted above `Aggregate`, 12 alternating warm `8T` pairs)**: Cuts **`SQ1`** (Bluesky 944k) **`1.90×` (`4.391 -> 2.313 ms`)** and **`BQ1`** (BGL 4.75M) **`2.17×` (`14.458 -> 6.675 ms`)** with zero disk-format changes!
- **Suite 1 — 8-Client Concurrent SQL Serving QPS (`5.0 s` Warm, All 3 Corpora, `8.40M` Docs)**: Pure schemaless `DataFusion 56.0` **beats `DuckDB-JSON` on all `11/11` workloads (`10.4×–5,711×`)** and **beats static `DuckDB-Struct` on `6/11` workloads**: **`SQ3` (`1,648` vs `839 QPS`, `1.96×`)**, **`SQ6` (`533` vs `360`, `1.48×`)**, **`SQ7` (`502` vs `36.4`, `13.8×`)**, **`SQ8` (`1,276` vs `813`, `1.57×`)**, **`HQ3` (`27,986` vs `17,037`, `1.64×` Prepared)**, and **`BQ3` (`46,831` Prepared / `18,545` SQL vs `10,867`, `4.31× / 1.71×`!)** — while cleanly quantifying planning overhead on sub-ms `HQ3`/`BQ3` (`2.0×–2.5×` gain for Prepared plans).
- **Suite 2 — Complex Relational SQL (`1/4/8T`, Cold/Warm, `216/216` Exact Parity, Tantivy-Impossible SQL)**: **`RQ1`** (Bluesky `HASH JOIN` + weighted agg) reaches **`1.734 ms` `8T` warm** (virtual tie `+0.20 ms` vs static `DuckDB-Struct` `1.533 ms`; **`37.4×`** faster than `DuckDB-JSON`); **`RQ2`** (Bluesky `ROW_NUMBER()` Top-3/collection) **beats static `DuckDB-Struct` at `1T` (`226 vs 281 ms`) and `4T` (`87.9 vs 90.0 ms`) and hits a `0.02 ms` dead heat at `8T` (`77.492 vs 77.472 ms`)!**; **`RQ3`** (`http_logs` 2.71M `HAVING + Top-20`) runs in `7.83 ms` (**`14.4×`** vs JSON) and **`RQ4`** (`BGL` 4.75M `HASH JOIN + COUNT(DISTINCT) + HAVING`) runs in `31.78 ms` (**`8.73×`** vs JSON).
- **Suite 3 — Live Mixed HTAP (`10.0 s`, `4` Readers + `1` Durable 1k-Doc WAL-Fsync Writer + Async Zero-Reparse L0->L1 Compaction)**: `LiveSchemalessTableProvider` serves 4 concurrent DataFusion 56.0 SQL readers directly over lock-free `Arc<ComponentStack>` snapshots at **`33.2 QPS`** alongside **`46,200 mutations/s` durable writes (`17.1×` Tantivy's `2,700 ops/s`!)**, collapsing disk runs from **`60 -> 3` (`9` peak)** with **`0 B` cache leaked** and 100% reopen verification (`ASTRSC05-15K-BgCompact` native reads `+18.4%` to `38.6 QPS`). Honestly pinpoints why MOR (`LazyBatched`) stays ~`33–39 QPS` under 500 scattered `base` updates/commit (k-way merge across `~1.05M` `base`+`L1` keys) — identifying MOW `MutableBitmap` invalidation on `base` as the next unlock to push live HTAP SQL past `3,000+ QPS`!

![Stage 6.15 (Part 1): 8-Client Concurrent SQL Serving QPS & Dictionary-Direct GROUP BY](docs/figures/fig47_stage6_15_sql_concurrent_qps_and_dict.png)
![Stage 6.15 (Part 2): Complex Relational SQL (8T) & 10 s Live Mixed HTAP with BgCompaction + DataFusion SQL](docs/figures/fig48_stage6_15_relational_sql_and_live_htap.png)

#### Stage 6.16 — Merge-on-Write (`MutableBitmap`) Schemaless Live HTAP Revenge: **`41.0×` Read Leap & Total Sweep Over Tantivy!**
Fusing Chen Luo's Ch. 4 **`MutableBitmap` + Algorithm 3 `SideFile` compaction concurrency** directly into `ASTRSC05` via versioned Copy-on-Write per-leaf masks (`LeafMask` / `TableBitmap` — 100% lock-free MVCC snapshot isolation, **zero new external deps** in `crates/lsm-engine`, **zero wire-format changes**, CRC32 `mow-*.bmap` checkpoints with automatic crash-rebuild fallback strictly inside `SnapshotStore` root), `PageZero - deleted_ordinals` sparse `SQ7` subtraction, and live `Dictionary(UInt32, Utf8)` `GROUP BY` pushdown completely eliminates the `~100 ms` MOR k-way merge wall (**`71,796 / 71,796` generation-exact verified concurrent reads**, `0 B` cache leaked):
- **10 s Live Mixed HTAP Showdown (Bluesky 1M, `4R + 1W`, 500 upd / 375 ins / 125 del per durable WAL-`fsync` commit)**:
  - **`ASTRSC05-15K-BgCompact-MOW` (Native)**: Rockets **`41.0×`** from `47.4` → **`1,942.3 QPS`** (`Read P50 87.29 -> 2.15 ms` = **`40.6×` lower!**, `P99 145.5 -> 5.28 ms` = **`27.6×` lower!**) at **`44,700 durable mutations/s`** (`-3.2%` write overhead, `2` final disk runs, `0 B` cache leaked) — **BEATING `Tantivy-0.27.0-JSON-MultiSeg` (`703.4 QPS` / `2,700 ops/s`) on BOTH Live Reads (`2.76×`) AND Durable Writes (`16.6×`) simultaneously!**
  - **`ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared` (4 Live DataFusion 56.0 SQL Readers)**: Jumps **`7.51×`** from `35.6` → **`267.2 QPS`** (`Read P50 110.1 -> 15.09 ms`, `244.5 QPS` with per-query SQL planning) at **`46,300 durable mutations/s` (`0.0%` write penalty vs MOR `46,300`; `17.1×` Tantivy!)** — reaching near-static 1T DataFusion SQL speed over a live mutating schemaless table!
- **Update-Ratio Sensitivity Sweep (`0% / 20% / 50% / 100%` Updates, `5.0 s`, `4R + 1W`)**: Smoothly glides from `61.4k–64.6k ops/s` (`0%` pure append) to **`39.8k–45.4k ops/s`** even at **`100%` pure in-place churn (`800` upd / `200` del)** while sustaining **`1,655–2,393 QPS`** (Native MOW) and **`259–330 QPS`** (DataFusion Prepared) with zero read cliff!

![Stage 6.16: Merge-on-Write (MutableBitmap) Live Schemaless HTAP Revenge](docs/figures/fig49_stage6_16_mow_live_htap_revenge.png)

#### Stage 6.17 — Grand 5-Engine Multi-Client Live HTAP & Full-SQL E2E Showdown (`8.40M` Real Docs: `ASTRSC05 MOW + DataFusion 56.0` vs. `DuckDB 2.0.1` vs. `Tantivy 0.27.0`)
Putting all **5 engines** head-to-head on identical deterministic live commit streams (`36,972` generation-exact live HTAP observations, **`0` DuckDB reader conflicts**, `20,274` exact timed complex relational SQL completions across all 3 corpora — zero new deps, zero wire changes):
- **Suite A — Bluesky 1M Multi-Client Live HTAP (`4R+1W` & `8R+1W`, Offered `6,400 ops/s`, `{SQ1, SQ3, SQ6, SQ7, SQ8}` + Live `HASH JOIN RQ1`)**:
  - **`8R + 1W` (`A1`)**: **`ASTRSC05-15K-MOW` (Native)** hits **`971.1 QPS` (`P95 30.6 ms`)** at **100% `6,400 ops/s` SLA (`9.97 s`)** — **`13.9×` higher Read QPS & `3.37×` higher Writes than `DuckDB-Struct`** (`70.0 QPS / 1,900 ops/s`), **`15.7×` higher Reads & `4.92×` higher Writes than `Tantivy-MultiSeg`** (`61.9 QPS / 1,300 ops/s`, `40.2 s` finish!), and **`76.5×` higher Reads than `DuckDB-JSON`** (`12.7 QPS`)! **`ASTRSC05-15K-MOW-DataFusionPrepared`** reaches **`353.2 QPS`** (`5.05×` DuckDB-Struct / `5.71×` Tantivy / `27.8×` DuckDB-JSON)!
  - **`4R + 1W` Live Relational SQL w/ `HASH JOIN (RQ1)` (`A2`)**: **`ASTRSC05-15K-MOW-DataFusionPrepared`** delivers **`266.9 QPS` (`P50 13.8 ms`, `P95 25.6 ms`, `6,400 ops/s`, `commit P50 15.0 ms`)** — **`5.41×` higher QPS, `16.2×` lower Read P95, `2.91×` higher Writes, and `28.3×` lower Commit P50** than static `DuckDB-2.0.1-Struct` (`49.3 QPS`, `P95 414.8 ms`, `2,200 ops/s`, `commit P50 425.7 ms`), and **`27.0×` higher QPS** than `DuckDB-JSON` (`9.9 QPS`; Tantivy: `N/A — no JOIN`)!
- **Suite C — 7.46M Log Live HTAP (`http_logs` 2.71M & `BGL` 4.75M, `4R+1W`, Offered `8,000 ops/s` = `800` ins / `150` upd / `50` del)**:
  - **`ASTRSC05-15K-MOW` (Native & DataFusion SQL)** are the **ONLY high-QPS engines meeting 100% of the `8,000 ops/s` write SLA (`4.93–4.95 s`)** across BOTH corpora: on `BGL` 4.75M (`374.6` Native / `151.6` DataFusion SQL vs `DuckDB-Struct` `77.8 QPS / 3,000 ops/s`, `DuckDB-JSON` `6.4 QPS`, `Tantivy` `627.6 QPS` but `1,200 ops/s` / `28.1 s` write stall!), and on `http_logs` 2.71M (`170.4` Native / `126.0` SQL vs `DuckDB-Struct` `254.2 QPS` but `3,400 ops/s`, `Tantivy` `173.2 QPS` but `1,800 ops/s`, `DuckDB-JSON` `9.2 QPS`)!
- **Suite B — Multi-Client Concurrent Complex Relational SQL Serving (`1 / 4 / 8` Clients, `5 s` Warm, Tantivy `N/A`)**:
  - `DataFusion-56-Prepared` sweeps `DuckDB-2.0.1-JSON` on **all `12/12` cells (`2.44×–61.6×`)**, **beats static `DuckDB-Struct` on `RQ1` (`HASH JOIN`) at `1C` (`190.6 vs 152.8 QPS`, `1.25×`) and `4C` (`520.4 vs 351.6 QPS`, `1.48×`, `2.2×` lower P95!)**, ties `RQ2` (`ROW_NUMBER()`) at `1C` (`2.6 QPS`), and scales `6.07×` on `RQ3` (`52.2 QPS`) & `4.88×` on `RQ4` (`7.8 QPS`) while static `DuckDB-Struct` leads dense `RQ3`/`RQ4`.

![Stage 6.17 (Part 1): Grand 5-Engine Multi-Client Live HTAP Showdown](docs/figures/fig50_stage6_17_grand_live_htap_showdown.png)
![Stage 6.17 (Part 2): Multi-Client Concurrent Complex Relational SQL Serving](docs/figures/fig51_stage6_17_relational_concurrent_sql.png)

---

### Stage 7 — Cloud-Native S3 Disaggregated Storage & 4-Tier NVMe Selective Column Caching (`crates/lsm-cloud`, `crates/lsm-engine`)
👉 Full architecture, real RustFS S3 SigV4 HTTP protocol validation, 2 publication figures (`fig52`–`fig53`), and honest boundary analysis: **[docs/stage7-cloud-s3-deep-dive-report.md](docs/stage7-cloud-s3-deep-dive-report.md)**

Keeping **`crates/lsm-engine` 100% free of new external dependencies** (zero HTTP/Tokio/Arrow/DataFusion deps) and **zero wire-format changes to `ASTRSC01–05`**, we added `BlobStore`, single-GET `ASTRMT01` `.meta` bundles, `CoalesceMode::{Disabled, Megapage, CloudGap}`, Tier-2 persistent `NvmeColumnCache` (`All` vs scan-resistant `Selective`), and a new `crates/lsm-cloud` adapter (`object_store 0.14.2` `aws` feature + `MeteredBlobStore` + `CloudManifest`) tested live over **real AWS SigV4 HTTP (`PUT` multipart & `Range: bytes=start-end` `206 Partial Content`) against RustFS `v1.0.7` (`127.0.0.1:9000`)**:

- **Exp 1 — Ephemeral Compute Cold-Start Recovery (`ASTRMT01` Single-GET)**: On simulated `S3-Standard (20 ms TTFB)`, opening Bluesky 1M (`176.95 MB`, `63` leaves) takes **`43.91 ms` (`1` GET, `0.94 MB`, `$0.40 / 1M`)** — **`85.3×` faster than `SerialPageZeroWalk`** (`3,746.7 ms`, `127` GETs, `$51.20 / 1M`) and **`13.2×` faster than `FullDownload`** (`580.2 ms`, `176.95 MB` = `188×` more transfer); opening BGL 4.75M (`317` leaves) takes **`36.61 ms` (`510×` faster than Serial `18.66 s` / `952` GETs!)**. *(Honest boundary: for compact `< 50 MB` BGL when immediately running a full-column `BQ1` across all 317 leaves, `FullDownload` single-GET prefetch `196.3 ms` beats 317 lazy column GETs `1,149.2 ms`, guiding size-aware prefetch thresholds.)*
- **Exp 2 — Stage 6.10 Megapage & CloudGap Range-GET Coalescing Revenge on Real S3 (`S3-Standard 20 ms`, `8T`)**:
  - **`15-col`**: Cuts latency **`9.08×`** (`3,404.4 -> 374.9 ms`; `1T`: `28.9 s -> 2.93 s` = `9.84×`), slashes S3 GETs **`-91.1%`** (`945 -> 84`), and drops GET API cost **`11.25×`** (`$378.0 -> $33.6 / 1M`) via `CloudGap (256 KiB)` (trading `+93.4%` free same-region gap bytes; `Megapage (16 KiB)` delivers `4.48×` speedup at only `+19.0%` extra bytes).
  - **`FullAssembly` (`943,687` docs)**: Slashes latency **`45.4×`** (`44.4 s -> 0.98 s`; `1T`: `358.6 s -> 9.06 s` = `39.6×`), S3 GETs **`62.9×`** (`11,884 -> 189`), and GET API cost **`62.9×`** (`$4,753.6 -> $75.6 / 1M`) with only **`+0.67%`** extra bytes!
- **Exp 3 — Tier-2 Local NVMe Selective Column Cache Under Adversarial `SELECT *` Scan Storm (`Bluesky 1M 177 MB`, `S3-Standard 20 ms`, RAM Cleared)**: At **`48 MB` (`27%` table budget)**, naive LRU (`All`) suffers `322` evictions and collapses to **`0.0%` hit (`1,194.6 ms`, `315` GETs, `$31.50 / 1M`)**, whereas **`Selective`** (second-chance admission + storm bypass of `34.7 MB`) achieves **`100.0%` NVMe hit, `0` evictions, `0` S3 GETs (`$0.00 / 1M`), and `18.54 ms` (`64.5×` faster!)** (at `16 MB` = `9%` budget: **`5.78×` faster**, `82.2%` hit, `-82.2%` GET cost).
- **Exp 4 — Disaggregated Multi-Node Compute Scaling (`1 Writer + 1 / 2 / 4 Stateless DataFusion 56.0 Reader Nodes` Sharing 1 Live RustFS S3 Bucket)**: Scales **`4.23×`** in `ColdStart` (`4.85 -> 20.52 QPS`, flat `P50 ~209–218 ms`), **`3.97×`** under continuous `16`-batch MOW `LiveCommits` (`19.12 -> 75.88 QPS`, preserving **`85.7%–87.2%`** NVMe hit on hot base columns), and hits **`599.0 QPS`** (`0` S3 GETs, `100.0%` NVMe hit) in `Warm` with **`100% exact_parity = true`** across every verified read!

![Stage 7 (Part 1): Real RustFS S3 Cold-Start Recovery & Megapage/CloudGap Coalescing](docs/figures/fig52_stage7_cloud_cold_start_and_coalescing.png)
![Stage 7 (Part 2): Tier-2 NVMe Selective Column Caching & Disaggregated Stateless Compute Scaling](docs/figures/fig53_stage7_nvme_selective_and_disaggregated_nodes.png)

---

### Stage 8 — Unified 3-Tier `.inv` Full-Text Inverted Index Inside Schemaless `ASTRSC05` + DataFusion 56.0 SQL + MOW Live HTAP (`8.40M` Real Docs)
👉 Full architecture, 12-query `EXPLAIN` pushdown proofs, 2 publication figures (`fig54`–`fig55`), and honest CBO boundary analysis: **[docs/stage8-schemaless-inverted-deep-dive-report.md](docs/stage8-schemaless-inverted-deep-dive-report.md)**

Keeping **`crates/lsm-engine` 100% free of new external dependencies** and **zero wire-format changes to `ASTRSC01–05`**, we unified our Stage 4 3-Tier Hybrid Inverted Index (`BlockFst` + 2-bit tagged 62-bit inline `df<=2` + 128-doc `FOR-Delta` + `RoaringBitmap`) directly into Schemaless AMAX via multi-path `ASTRSI01` sibling sidecars (`<table_path>.inv`), global flat ordinal mapping (`doc_id -> (leaf_idx, row_in_leaf)`), zero-reparse compaction, MOW `TableBitmap` live filtering, `BlobStore` / Tier-2 `NvmeColumnCache` reads, and DataFusion 56.0 SQL pushdown (`json_has_token`, `json_has_all_tokens`, `json_has_any_tokens` + zero-column-I/O count-only fast path):

- **Pareto #1 Storage Footprint & 8-Thread Build (`8.40M` Real Docs vs. Fair Tokenized `Tantivy 0.27.0`)**:
  - **Bluesky 1M (`$.commit.record.text`)**: **`167.41 MB`** (`163.61 MB` `.amax` + **`3.80 MB` `.inv` = `+2.3%`** overhead; `80.7%` of `141,099` terms are `df<=2` inline!) built in **`1.41 s` (`671.2k docs/s`)** — **`2.58×–3.22×` faster build & `1.39×–1.42×` smaller** than Tantivy (`233.2–238.3 MB`, `3.62–4.53 s`).
  - **`http_logs` 2.71M (`$.request`)**: **`57.62 MB`** (`1.58 s` = **`1.71M docs/s`**) — **`3.42×–4.57×` faster build & `3.23×–3.65×` smaller** than Tantivy (`185.9–210.4 MB`).
  - **`BGL` 4.75M (`$.message`)**: **`66.52 MB`** (`3.12 s` = **`1.52M docs/s`**; `77.1%` of `427,568` terms inline!) — **`3.07×–4.07×` faster build & `3.39×–3.95×` smaller** than Tantivy (`225.3–263.0 MB`).
- **12-Query Full-Text & Hybrid SQL Showdown (`100% exact_parity = true` Across All 5 Engines)**:
  - **Tier-1 Inline (`df=2`) Zero-Column-I/O Count (`0` `.amax` leaves touched)**: `BGL-FT1` rockets **`16,863×`** in DataFusion SQL (`448.3 -> 0.0266 ms`, `1T` warm; Native **`0.71 µs`** = `3.64×` faster than `Tantivy-MultiSeg` `2.58 µs`), `HTTP-FT1` **`9,119×`** (`266.0 -> 0.0292 ms`), `BSKY-FT1` **`1,294×`** (`34.35 -> 0.0265 ms`).
  - **Tier-2 `FOR-Delta` + Payload/Agg & Hybrid SQL**: `BGL-FT2` rockets **`2,636×`** (`449.1 -> 0.170 ms` SQL / **`0.0138 ms` Native = `7.57× / 4.82×` faster than Tantivy `MultiSeg / 1Seg`!**); `BGL-FT4` (hybrid text + `FATAL` + `GROUP BY component`) rockets **`226×`** (`276.8 -> 1.225 ms` `1T` SQL — **`1.84×` faster than BOTH `Tantivy-MultiSeg` `2.255 ms` & `Tantivy-1Seg` `2.261 ms`**; `0.959 ms` `8T`!); `HTTP-FT4` beats `Tantivy-MultiSeg` `1.30×` & `Tantivy-1Seg` `4.34×` (`1T` warm). *(Honest CBO finding: on ultra-dense `HTTP-FT3` `images + status=404` and 1-leaf `BGL-FT5` `error + time window`, unconditional inverted-first loses to selective structured/ZoneMap-first scans, pinpointing Cost-Based Predicate Ordering as the next surgical unlock.)*
- **Live MOW Mixed Full-Text + Analytical HTAP (`4R + 1W`, `10 s`, `269,800+` Generation-Exact Reads)**:
  - **BGL 4.75M**: DataFusion SQL jumps **`268.5×`** (`9.9 -> 2,658.5 QPS`, **`P50 0.685 ms`**, **`P95 3.42 ms` — beating `Tantivy-MultiSeg` `P95 4.10 ms`!**; Native **`3,380.0 QPS` = `341.4×`, `P95 3.31 ms`**) while sustaining **`11,683 durable mutations/s` (`Commit P50 3.94 ms`)** — **`10.6×` higher write throughput & `19.8×` lower commit P50** than `Tantivy-Tokenized-MultiSeg` (`1,104 ops/s`, `78.1 ms`)!
  - **Bluesky 1M**: Jumps **`17.7×` SQL / `35.9×` Native** (`94.7 -> 1,677.2 / 3,397.8 QPS`) at **`11,587–11,606 durable ops/s` (`10.9×` Tantivy's `1,066 ops/s`, `20.3×` lower commit P50!)**.

![Stage 8 (Part 1): Full-Text Footprint, 8T Build & Warm 8T Query Latency](docs/figures/fig54_stage8_inverted_footprint_and_latency.png)
![Stage 8 (Part 2): Live MOW Full-Text & Analytical HTAP (4R + 1W, 10 s)](docs/figures/fig55_stage8_inverted_live_htap.png)

---

### Stage 9 — Modern Database Filters Benchmark & `ASTRSC05` Leaf-Pruning Integration (`BlockedBloom`, `SuRF`, `Proteus`, `SNARF`, `GRF`, `Memento`, `Aeris`)
👉 Full empirical analysis of all 6 filter families (SIGMOD 2018–2026), 2 publication figures (`fig56`–`fig57`), and production selection matrix: **[docs/stage9-modern-filters-deep-dive-report.md](docs/stage9-modern-filters-deep-dive-report.md)**

Keeping **`crates/lsm-engine` 100% free of new external dependencies** and **zero wire-format changes to `ASTRSC01–05`**, we implemented Professor Huanchen Zhang's complete lineage of modern filters in pure Rust ([crates/lsm-engine/src/filters/](crates/lsm-engine/src/filters/mod.rs)) — `BlockedBloom`, `SuRF` (`LOUDS-Dense`/`LOUDS-Sparse` + `Hash`/`Real` suffixes, SIGMOD '18), `Proteus` (CPFPR self-designing Trie + Prefix Bloom, SIGMOD '22), `SNARF` (Learned CDF + Golomb blocks, VLDB '22), `GRF` (Global LSM Range Filter with MVCC Shape Encoding, SIGMOD '24), and `Memento` / `Aeris` (Monotonically Adaptive Keepsake-Box Range Filter, SIGMOD '26) — verified **`0` false negatives across all `718` benchmark runs & `100% exact_parity`** on real `ASTRSC05` tables:

- **Exp 1 — No-Silver-Bullet Pareto Frontier (`480` runs, `8–24 bpk`)**:
  - **Smooth / Real Timestamps (`bluesky_time_us`, `16 target bpk`)**: **`SNARF`** (`14.50 actual bpk`) achieves **`0.008%` / `0.010%` / `0.001%` FPR** across `Short / Med / LongRange` (`160×–216×` lower FPR than `SuRF-Real`).
  - **Adversarial Clustered Keys (`correlated_u64`)**: `SuRF-Real` (`96.65%`) & `SNARF` (`99.999%`) collapse, while spatially robust **`Memento`** holds **`0.388%` FPR (`42–104 ns`)** and self-designing **`Proteus`** recovers to **`3.64%`**.
  - **Long Shared-Prefix Strings (`bluesky_did` = `did:plc:...`)**: Trie skeleton consumes `SuRF`'s budget (`50%–100%` FPR), while **`BlockedBloom`** achieves **`0.216%` FPR, `15.4 ns` probe (`22×` faster), and `171.7M keys/s` build (`6.2×` faster)**!
- **Exp 2 — `Aeris` Monotonic Adaptivity Under Zipf Temporal Skew (`500k` queries)**: On `bluesky_time_us` `ShortRange (12 bpk)` under **`Zipf(1.5)`**, **`Aeris`** permanently repairs just **`389`** colliding partitions to slash effective FPR **`49.4×` below `Memento`** (`3.84% -> 0.0778%`) and **`302×` below `SuRF-Real`** (`23.51%`) with zero probe slowdown (`41.5 ns` vs `42.0 ns`) *(honestly noting that our prototype's in-memory reverse map adds 64 bpk vs. the paper's on-disk $B^\epsilon$-tree reverse map)*.
- **Exp 3 — `GRF` (Shape Encoding) on 12-Run 4-Level LSM (`16 bpk`, MVCC Verified)**: Collapses filter probes from `11.99` to **`1.00` probe/query (`12×` fewer)**, cuts false-positive runs **`2.29×` vs `PerRun-SNARF` & `255×` vs `PerRun-SuRF-Real`** (`0.00499` vs `0.0114` / `1.27` runs/query), runs **`12.2×–12.7×` faster CPU probing (`424–435 ns` vs `5,190–5,509 ns`)**, with **`0` MVCC false negatives** across concurrent flushes and L0→L1 compaction!
- **Exp 4 — Real `ASTRSC05` Leaf Pruning (Solving Stage 2.5's Key-Order Orthogonality Trap!)**:
  - **Bluesky 1M `time_us` Orthogonal Windows (`R=500 µs`, `63` leaves)**: `ZoneMap-Only` prunes **`0.0%`** (`4.09 ms`); **`1.48 MB` `SNARF`** prunes **`98.2%–98.6%`** (`4.09 -> 0.092 ms` = **`44.4×` faster!**); under **`Zipf(1.2)`**, **`Aeris`** hits **`0.0718 ms` (`57.0×` faster — fastest overall!)**.
  - **High-Cardinality String Point Lookups**: **`0.27 MB` `BlockedBloom`** on Bluesky `$.did` prunes **`99.06%`** leaves (`17.24 ms -> 3.0 µs` = **`5,748×` faster!**); **`3.06 MB` `BlockedBloom`** on BGL 4.75M `$.node` prunes **`97.38%`** leaves (`49.50 -> 0.245 ms` = **`202×` faster**, **`51.5×` faster & `2.8×` smaller than `SuRF`**)!

![Stage 9 (Part 1): Filter Pareto Trade-Offs & Temporal Skew Adaptation](docs/figures/fig56_stage9_filter_pareto.png)
![Stage 9 (Part 2): Global GRF vs Per-Run LSM Probes & ASTRSC05 Leaf Pruning](docs/figures/fig57_stage9_grf_leaf_pruning.png)

---

### Stage 10 — Persistent Per-Leaf Column Filters (`ASTRFL01` `.flt`: `BlockedBloom` + `SNARF`) Across `ASTRSC05`, DataFusion 56.0 SQL, Cloud S3 & MOW Live HTAP
👉 Full architecture, `EXPLAIN` `leaf_filters=true` pushdown proofs, 2 publication figures (`fig58`–`fig59`), and end-to-end analysis: **[docs/stage10-leaf-filters-deep-dive-report.md](docs/stage10-leaf-filters-deep-dive-report.md)**

Productionizing Stage 9's winning column-filter pairing directly into the engine (**zero new external deps in `lsm-engine`**, **zero wire changes to `ASTRSC01–05` `.amax` or `ASTRSI01` `.inv`**), multi-column CRC32-checksummed `<table_path>.flt` sidecars (`ASTRFL01`) now build in parallel inside `TableWriter`, rebuild without JSON re-parsing during `compact_with_options` and `SnapshotStore` background compaction (with orphan `.flt` GC), publish via `CloudSnapshotPublisher` for single-GET cloud open + Tier-2 `NvmeColumnCache` caching, and prune leaves inside DataFusion 56.0 `SchemalessScanExec` BEFORE reading any `.amax` column page (plus hybrid `<= 2`-leaf `.inv` bypass fixing Stage 8's `BGL-FT5` regression):

- **Near-Zero Footprint & Build Overhead (`8.40M` Real Docs)**: `.flt` adds just **`2.67 MB` (`+1.3%`)** on Bluesky 1M (`SNARF time_us` + `BlockedBloom did`), **`0.54 MB` (`+1.2%`)** on `http_logs` 2.71M (`BlockedBloom clientip` + `SNARF timestamp`, `1.20 s` build = `+0.3%`), and **`3.49 MB`** on `BGL` 4.75M (`2.29 s` build = `0.0%` overhead!), with **`1.71–9.50 ms`** cold open.
- **End-to-End DataFusion 56.0 SQL Speedup (`88/88` `100% exact_parity`)**:
  - **Local SQL**: `HTTP-LF2` (`$.clientip` miss) prunes **`180/181` leaves (`99.45%`)** for **`158.7×` cold / `129.5×` warm** (`45.1 -> 0.28 ms` / `8.28 -> 0.064 ms`); `HTTP-LF1` hits **`102.6×` cold / `119.5×` warm**; `BSKY-LF4` (`$.did` miss) prunes **`66/67` leaves** for **`54.5×` cold / `47.5×` warm**; `BSKY-LF1` (`time_us` orthogonal `R=500 µs`) prunes **`65/67` leaves** for **`14.6×` cold**; and `BGL-LF2` (`BGL-FT5` hybrid `'error' + time window`) runs in **`0.853 ms` (`2.65×` faster than Stage 8 — 0% regression!)**.
  - **Cloud `S3-Standard (20 ms)` Remote Range-GETs**: `BSKY-LF4` slashes S3 GETs **`67 -> 1` (`-98.5%`)** and cold latency **`65.5×`** (`1,704.8 -> 26.0 ms` `1T`; `221.4 -> 26.7 ms` `8T`); `BSKY-LF1` slashes GETs **`67 -> 2` (`-97.0%`)** and latency **`35.3×`** (`1,613.4 -> 45.6 ms` `1T`; `8.10×` `8T`); `BGL-LF1` slashes GETs **`336 -> 110` (`-67.3%`)** and latency **`3.08×`**.
- **Live MOW Mixed HTAP (`4R + 1W`, `10 s`, `71,890` Generation-Exact Verified Reads Across `~95` Background Compactions)**:
  - **BGL 4.75M**: DataFusion SQL jumps **`4.80×`** (`489.8 -> 2,350.2 QPS`, `P50 3.38 -> 0.954 ms`, **`P95 20.27 -> 5.07 ms` = `4.00×` lower!**) while sustaining **`38,100 durable ops/s`** (`Commit P50 10.56 ms`).
  - **Bluesky 1M**: DataFusion SQL jumps **`2.23×`** (`1,344.0 -> 3,003.4 QPS`, **`P50 2.68 -> 0.461 ms` = `5.81×` lower!**) at **`38,500 durable ops/s`**.

![Stage 10 (Part 1): Persistent Leaf Filters in DataFusion 56.0 SQL](docs/figures/fig58_stage10_persistent_leaf_filters_sql.png)
![Stage 10 (Part 2): Cloud S3 Remote Reads & Live MOW HTAP Throughput](docs/figures/fig59_stage10_leaf_filters_cloud_and_htap.png)

---

### Stage 11 — Ultimate Grand 6-Engine Multi-Core Unified Showdown (`8.40M` Real Docs: Fully Armed `ASTRSC05 + .inv + .flt + MOW + DataFusion 56.0` vs. `Tantivy 0.27.0` vs. `DuckDB 2.0.1`)
👉 Full 6-engine scoreboard, 15-query multi-core analysis, 2 publication figures (`fig60`–`fig61`), and live HTAP breakdown: **[docs/stage11-grand-unified-showdown-report.md](docs/stage11-grand-unified-showdown-report.md)**

Building **ONE single unified table/index per corpus** across all 3 corpora (`Bluesky 1M`, `http_logs 2.71M`, `BGL 4.75M`) and serving **all 5 workload archetypes** (`Point`, `Orthogonal 500 µs Range`, `Full-Text`, `Hybrid Text + GROUP BY`, and `Full-Table Analytical GROUP BY`) at **`100% exact_parity = true`** across all 6 engines (`0` DuckDB conflicts):

- **#1 Smallest Unified Disk Footprint Across ALL 3 Corpora (Even With BOTH `.inv` + `.flt` Included!)**:
  - **Bluesky 1M**: **`182.4 MB`** vs `Tantivy 271–291 MB` (**`1.5×–1.6×` smaller**) vs `DuckDB 347–366 MB` (**`1.9×–2.0×` smaller**).
  - **`http_logs` 2.71M**: **`58.1 MB`** vs `Tantivy 190–203 MB` (**`3.3×–3.5×` smaller**) vs `DuckDB 237–260 MB` (**`4.1×–4.5×` smaller**).
  - **`BGL` 4.75M**: **`69.8 MB`** vs `Tantivy 233–257 MB` (**`3.3×–3.7×` smaller**) vs `DuckDB 424–477 MB` (**`6.1×–6.8×` smaller**!).
- **15-Query 8-Thread Warm Latency Matrix (`180/180` Exact Parity) — The ONLY Zero-Weakness All-Rounder**:
  - `ASTRSC05-Unified-SQL` sweeps `DuckDB-2.0.1-JSON` on **ALL `15/15` queries (`17×–7,219×`)** and beats static `DuckDB-2.0.1-Struct` on **`12/15` queries** (all Point lookups `3.1×–5.5×`, Orthogonal Range `B2` `3.43×` via `SNARF` pruning `61/63` leaves vs `0/63` ZoneMap, and all 8 Full-Text/Hybrid queries `5.3×–5,869×`!). `ASTRSC05-Unified-Native` even beats `DuckDB-Struct` on pure analytical `B5` (`2.26×`) & `L5` (`1.80×`), and beats `Tantivy-MultiSeg` on `B2`, `B3` (`18.6×`), `B4` (`2.03×`), `B5` (`52.8×`), `H2` (`11.1×`), `L2` (`26.6×`), `L3` (`1.48×`), & `L5` (`38.5×`)!
- **8-Client Multi-Core Unified Mixed Serving QPS — Total Sweep Over BOTH Tantivy & DuckDB**:
  - **Bluesky 1M**: **`1,954.4 QPS` SQL / `15,622.6 QPS` Native** — SQL beats `Tantivy-MultiSeg` (`155.8`) by **`12.5×`**, `DuckDB-Struct` (`99.8`) by **`19.6×`**, and `DuckDB-JSON` (`8.0`) by **`244×`** (Native: **`100×–1,953×`**)!
  - **`http_logs` 2.71M**: **`1,134.2 QPS` SQL** — beats `Tantivy` (`549–560`) by **`2.07×`**, `DuckDB-Struct` (`1.4`) by **`810×`**, and `DuckDB-JSON` (`0.8`) by **`1,418×`**!
  - **`BGL` 4.75M**: **`659.6 QPS` SQL / `2,392.8 QPS` Native** — SQL beats `Tantivy-MultiSeg` (`43.8`) by **`15.1×`**, `DuckDB-Struct` (`3.0`) by **`220×`**, and `DuckDB-JSON` (`0.8`) by **`825×`** (Native: **`54.6×–2,991×`**)!
- **Live Multi-Core Mixed HTAP Across ALL 3 Corpora (`4R+1W` & `8R+1W`) — ONLY Engine at Top-Right Pareto Frontier**:
  - `ASTRSC05-Unified-MOW` hits **100% of the durable write SLA across all 4 cases (`6,400–8,000 ops/s`, commit P50 `5.9–12.7 ms`)** while crushing every rival on Read QPS: **Bluesky `8R+1W`** (`1,765.9` SQL / `5,922.4` Native vs `Tantivy 177.9` [`5,300/s` SLA miss, `174 ms` commit] / `DuckDB-Struct 71.3` / `DuckDB-JSON 7.4`), **BGL `4R+1W`** (`530.8` SQL / `1,219.8` Native vs `Tantivy 46.6` [`6,600/s` miss] / `DuckDB-Struct 1.6` / `DuckDB-JSON 0.2`), and **`http_logs` `4R+1W`** (`455.0` SQL @ `8,000/s` / `6.35 ms` commit vs `Tantivy 465.0` @ `6,600/s` miss / `142.8 ms` commit vs `DuckDB-Struct 2.2`)!

![Stage 11 (Part 1): 6-Engine Unified Footprint, 8T Build & 15-Query 8T Warm Latency](docs/figures/fig60_stage11_grand_6engine_8t_and_footprint.png)
![Stage 11 (Part 2): 8-Client Mixed Serving QPS & Live Multi-Core HTAP Pareto](docs/figures/fig61_stage11_grand_8c_qps_and_live_htap.png)

---

### Stage 12 — LSM-Tree Survey Arena: Compaction RUM Pareto Frontier & Bloom Memory Wars (`crates/lsm-engine`, `crates/lsm-bench`)
👉 Full empirical analysis of Chen Luo & Michael J. Carey's VLDBJ 2020 LSM Survey (§3.2, §3.5, §3.6), 2 publication figures (`fig62`–`fig63`), and production selection guide: **[docs/stage12-lsm-arena-report.md](docs/stage12-lsm-arena-report.md)**

Implementing **6 real on-disk compaction policies** (`Leveling` [`RoundRobin`/`MinOverlap-ChooseBest`], `Tiering`, **Dostoevsky** `LazyLeveling` & `FluidLsm(K,Z)`, **PebblesDB** `PebblesGuards`, and **Mathieu et al.** `Binomial`) and **3 Bloom memory allocation strategies** (`Uniform`, **Monkey** exact Lagrange optimizer, and **ElasticBF** 8-slice live heat-adaptive controller) **directly inside `crates/lsm-engine`** (zero new dependencies, durable `run_id`/guard MANIFEST recovery, **`98/98` exact-oracle & reopen parity**):

- **Exp 1 — Compaction RUM Pareto Arena (`Uniform-Update`, `Zipf-Skew`, `Append-Mostly`, `11` Policy Configs)**:
  - **`Uniform-Update`**: `Tiering (T=10)` cuts WA **`2.32×`** (`5.53× -> 2.38×`, `+41%` write throughput) at the exact RUM cost (`SA 1.95×`, zero-point I/O `3.5×` worse, short-range `2.4×` worse), while **`Binomial (K=8)`** (`WA 2.66×`, zero-point `0.058`) and **`Dostoevsky Lazy-Leveling (T=4)`** (`WA 3.47×`, `-37%`, zero-point `0.054`) anchor the Pareto frontier.
  - **`Zipf-Skew`**: **`Dostoevsky Lazy-Leveling (T=4)` sweeps EVERY metric simultaneously** — `-20.3%` lower WA (`1.54×` vs Leveling `1.93×`), #1 lowest Space Amp (`1.07×`), #1 lowest zero-point I/O (`0.0106`), #1 short-range (`3.17`), and #1 long-range (`144.1`)!
  - **`PebblesDB Guards` Real-Disk Catch**: Wins #1 lowest WA on `Append-Mostly` (`2.40×`), but guard-boundary splitting creates **`457` tiny SSTables** on `Uniform-Update` (vs `32–49` for rivals), dragging real write throughput to the bottom (`17.6k ops/s`)!
- **Exp 2 — Bloom Filter Memory Wars (Byte-Identical RAM Budget `2–10 bpk`, `Leveling` & `Lazy-Leveling`)**:
  - **`Monkey` (SIGMOD '17)** slashes real zero-result disk `block_reads/op` by **`2.0×–2.32×`** across ALL budgets `2–10 bpk` on uniform queries (`2 bpk` Lazy-Leveling: `2.833 -> 1.333`, `-52.9%`; `4 bpk`: `1.168 -> 0.503`, `-56.9%`) AND cuts hit-lookup I/O (`3.12 -> 1.44`) at **zero extra RAM**.
  - **`ElasticBF` (ATC '19)** crushes skewed Zipf tight-memory (`2–4 bpk`) lookups by **`3.90×–4.64×` vs `Uniform` & `1.75×–2.56×` vs `Monkey`** (`Leveling 2 bpk`: `2.025 -> 1.117 -> 0.437 reads/op`, shutting off all `69` cold SSTables to `0.00` slices!), converges in latency at `10 bpk` (confirming Chen Luo §3.6.3!), and **spontaneously rediscovers Monkey's level-skewed allocation even under uniform queries** (`0.937` vs `0.927` at `2 bpk`)!
- **Exp 3 — Combo Synergy**: **`Dostoevsky Lazy-Leveling (T=4) + Monkey (10 bpk)`** vs `RocksDB-Style Leveling (T=10) + Uniform (10 bpk)` slashes WA **`-34.3%`** (`5.28× -> 3.47×`), cuts compactions **`-60.9%`** (`64 -> 25`), boosts writes **`+26.7%`**, and even beats hit-lookup I/O (`1.000 vs 1.022`); at tight `4 bpk` skewed reads, **`Dostoevsky + ElasticBF`** cuts WA **`-34.5%`** AND zero-point I/O **`-47.0%`** (`0.589 -> 0.312`)!

![Stage 12 (Part 1): Compaction RUM Pareto Arena](docs/figures/fig62_stage12_compaction_rum_pareto.png)
![Stage 12 (Part 2): Bloom Filter Memory Wars](docs/figures/fig63_stage12_bloom_memory_wars.png)

---

### Stage 13 — Closing the Loop: `Dostoevsky Lazy-Leveling`, `Binomial`, `Leaf-Probe Monkey` & Cloud Multi-Tenant `ElasticBF` Inside `ASTRSC05` + DataFusion 56.0 SQL + Cloud S3
👉 Full architecture, theoretical discovery (`Leaf-Probe Monkey` vs `Naive PK-Monkey`), 2 publication figures (`fig64`–`fig65`), and end-to-end cloud benchmarks: **[docs/stage13-closure-deep-dive-report.md](docs/stage13-closure-deep-dive-report.md)**

Closing the loop from Stage 12 directly into our flagship schemaless HTAP engine (**zero new deps in `lsm-engine`**, zero `ASTRSC01–05` `.amax` / `.inv` wire changes, **`159 passed, 0 failed`**, `100% exact_parity` & `reopen_parity`, `0 B` confiscated cache leaked):

- **Exp 1 — Live MOW `ASTRSC05` Compaction (`4` Concurrent DataFusion 56.0 SQL Readers + `.inv` + `.flt`)**:
  - **`Bluesky Zipf HTAP` (`60%` hot updates)**: **`Dostoevsky Lazy-Leveling`** achieves a **triple win** — slashes WA **`-43.3%`** (`2.47× -> 1.40×`, compacted bytes **`2.14×`** lower `42.1 -> 19.7 MB`), boosts durable writes **`+13.8%`** (`5,776 -> 6,571 ops/s`), AND lifts live DataFusion 56.0 SQL read QPS **`+10.6%`** (`2,035 -> 2,252 QPS`, `P50 1.53 -> 1.30 ms`)!
  - **`Bluesky Uniform` & `http_logs Append`**: **`Dostoevsky Lazy-Leveling`** & **`Binomial (K=6)`** cut WA **`-51.1% to -56.5%`** (compacted bytes **`2.5×–2.9×` lower**), while MOW `MutableBitmap` keeps live SQL QPS flat or faster (`Binomial` **`+16.9%`** to `3,224 QPS` on Bluesky Uniform!).
- **Exp 2 — Secondary-Column `Leaf-Probe Monkey` Discovery (`2–12` bits/distinct-key, Exact Byte-Matched `.flt` RAM)**:
  - Proves empirically why blindly copying **`Naive PK-Monkey`** (`probes = runs`) to secondary-column `.flt` filters **backfires** (`+6.7%` to `+21.0%` WORSE S3 GETs on Bluesky & BGL at `2–6 bpk` by starving the 22–56 leaf `Base` tier!).
  - Fixing the Lagrange objective to true leaf probes (**`Leaf-Probe Monkey`**: `probes = leaves`, `weights = distinct_keys`) **strictly beats BOTH `Uniform` AND `Naive PK-Monkey` across all 5 budgets on both corpora** — slashing Bluesky Cloud S3 point-miss GETs by **`-15.8% to -29.4%`** (`2 bpk`: `14.60 -> 12.06`, `P50 286.7 -> 228.2 ms`; `6 bpk`: `P50 40.4 -> 20.8 ms`; `8 bpk`: `P50 20.09 -> 0.022 ms`!).
- **Exp 3 — Cloud Multi-Tenant 16-Partition `ElasticBF .flt` over DataFusion 56.0 SQL (`S3-Standard 20 ms`, `http_logs` & `BGL` `1.60M` Docs Each)**:
  - Under Zipf tenant skew and byte-identical tight RAM (`2–4` bits/distinct-key), **`ElasticBF`** shuts cold tenants down to **`0.00` slices (`0 B` RAM)** and boosts hot tenants to `5.9–8.9 bpk` — slashing **point-miss S3 GETs by `-76.0% to -86.6%` (`4.16×–7.48×` fewer!!)** and cutting **end-to-end Total S3 GETs, API Cost (`$/1M`), and Mean Cloud Latency in HALF**: **`http_logs` `2 bpk`** `69.16 -> 26.15 ms` (`-62.2%`, `$1.363 -> $0.515 / 1M`), **`BGL` `2 bpk`** `47.41 -> 23.38 ms` (`-50.7%`, `$0.931 -> $0.459 / 1M`), while converging cleanly at `10 bpk`!

![Stage 13 (Part 1): Schemaless MOW Compaction & Multi-Component Leaf-Probe Monkey](docs/figures/fig64_stage13_schemaless_compaction_and_monkey_flt.png)
![Stage 13 (Part 2): Cloud Multi-Tenant ElasticBF Leaf Filters Under Shared RAM](docs/figures/fig65_stage13_cloud_multitenant_elastic_flt.png)

---

### Stage 14 — Revenge Rematch: Stage 13 Fully-Armed `ASTRSC05-v13` vs. `Tantivy 0.27.0` Across All `8.40M` Real Docs on 3 New Production Battlefields
👉 Full endurance WA accounting, post-churn 8C serving matrix, 16-tenant tight-RAM showdown, and 2 publication figures (`fig66`–`fig67`): **[docs/stage14-v13-vs-tantivy-report.md](docs/stage14-v13-vs-tantivy-report.md)**

Pitting our Stage 13 fully-armed **`ASTRSC05-v13`** (`Dostoevsky Lazy-Leveling` / `Binomial K=6` + `Leaf-Probe Monkey` + `ElasticBF` + `.inv` + `.flt` + MOW + DataFusion 56.0 SQL) against fair-tokenized **`Tantivy 0.27.0`** across all `8,400,396` real documents (`Bluesky 1M`, `http_logs 2.71M`, `BGL 4.75M`) on **three production dimensions Stage 11 never tested** (`123/123` exact parity, `12/12` reopen parity, `960` durable commits, `0 B` cache leaked, `164 passed, 0 failed`):

- **Arena 1 — Sustained 80-Commit Live HTAP Endurance & Real Physical Write Amplification (`8` Concurrent Mixed Readers)**:
  - **`Bluesky 1M` (`80k` Zipf mutations)**: `Tantivy` writes **`395.4 MB` (`WA = 9.58×`)** at `1,485 ops/s` (`commit P50 631 ms`, `P99 1,634 ms`) and `83.2 QPS`; **`ASTRSC05-v13` (`Lazy-Leveling` / `Binomial`)** writes only **`40.6–43.0 MB` (`WA = 0.98×–1.04×` — `9.2×–9.7×` LESS SSD wear!)** at **`17.7k–19.1k ops/s` (`12.5×–12.9×` faster, `commit P50 40–50 ms`)** and **`1,846–1,951 QPS` SQL / `9,385 QPS` Native (`22×–113×` Tantivy!)**.
  - **`http_logs` 2.71M & `BGL` 4.75M (`160k` mutations each)**: `Tantivy` writes **`234.5–315.5 MB` (`WA = 9.46×–12.90×`)** at `3.4k ops/s`; **`ASTRSC05-v13`** writes only **`4.86–6.30 MB` (`WA = 0.20×–0.26×` — `46×–53×` LESS disk writes!!)** at **`41.2k–43.5k ops/s` (`12.2×–12.6×` faster)**, crushing Tantivy on `BGL` live reads **`23.8×–67.8×`** (`738` SQL / `2,104` Native vs `31.0 QPS`, `P95 13.6 vs 1,859 ms`!) while Tantivy edges live reads on `http_logs` (`756` vs `502–604 QPS`).
- **Arena 2 — Post-Churn Multi-Component 8-Client Unified Mixed Serving (`Leaf-Probe Monkey .flt` vs Post-Churn `MultiSeg` & Force-Merged `1Seg`)**:
  - **`Bluesky`**: **`2,007–2,057 QPS` SQL / `8,754 QPS` Native** vs `Tantivy 53.4` (`MultiSeg`) / `47.2` (`1Seg`) = **`38×–164×` faster**!
  - **`BGL`**: **`700–726 QPS` SQL / `1,932 QPS` Native** vs `Tantivy 13.4` (`MultiSeg` & `1Seg`, `L5 3,309–3,911 ms`!) = **`54×–144×` faster**!
  - **`http_logs`**: `Tantivy` edges `776` vs `509–576 QPS` on `H5` while `ASTRSC05-v13` still wins `H2` time range **`68×`** at **`2.31×` smaller disk**.
- **Arena 3 — 16-Tenant Tight-Memory Showdown Across ALL `8.40M` Real Docs (`48` `ASTRSC05` vs `48` `Tantivy` Tenant Indexes)**:
  - **Footprint & Metadata**: `ASTRSC05-v13` is **`1.52×–3.32×` smaller on disk** (`225 / 66 / 96 MB` vs `342 / 218 / 302 MB`) with **`0.28–0.42 MB` active `ElasticBF` `.flt` RAM** vs `72.6–132.2 MB` Tantivy index metadata (**`264×–313×` smaller**)!
  - **8C Skewed Multi-Tenant Mixed QPS**: `ASTRSC05-v13` sweeps **all 3 corpora in DataFusion SQL** — **Bluesky `20,452` SQL / `120,915` Native (`20.3× / 120×` Tantivy `1,008`)**, **`http_logs` `13,174` SQL (`1.11×` Tantivy `11,828`, `1.84×` lower P95!)**, and **BGL `6,999` SQL / `25,435` Native (`32.1× / 116.5×` Tantivy `218`)** *(while Tantivy leads lazy 16-dir cold open `3.8–4.3 ms` vs `9.2–11.1 ms` and local mmap FST pure point misses `6.0M QPS`)*.
  - **16-Tenant Cloud `S3-Standard (20 ms)` (`ElasticBF` vs `Uniform`, `2 & 4 bpk`)**: Cuts point-miss S3 GETs **`-64.9% to -82.5%` (`2.85×–5.72×`)** and mean cloud latency **`1.82×–3.14×`** across ALL 3 corpora!

![Stage 14 (Part 1): Sustained 80-Commit Live HTAP Endurance & Post-Churn 8C Serving](docs/figures/fig66_stage14_htap_endurance_and_8c_qps.png)
![Stage 14 (Part 2): 16-Tenant Tight-Memory Local & Cloud S3 Showdown](docs/figures/fig67_stage14_16tenant_tight_ram_showdown.png)

---

## Quick Start

See the [Stage 16 codec and benchmark guide](crates/lsm-fastlanes/README.md) for opt-in ASTRSC06 tables, wire layouts and fixture commands.

```bash
# Run full workspace tests (164 offline tests + 1 live RustFS S3 SigV4 integration test)
cargo test --workspace

# Strict lint check
cargo clippy --workspace --all-targets -- -D warnings

# Run Stage 1 benchmark suite (Ch. 5 write stability)
cargo run --release -p lsm-bench -- \
  --profile quick --workload all \
  --warmup-secs 12 --closed-secs 32 --open-secs 36 --utilization 0.95 \
  --normal-secs 8 --burst-secs 4 --burst-ratio 8 --io-mb-per-sec 8

# Run Stage 2 benchmark suite (Ch. 4 auxiliary structures + DataFusion SQL)
cargo run --release -p lsm-ch4-bench -- \
  --records 100000 --payload-bytes 550 --seed 4622 --repetitions 3 --output docs

# Run HTAP JSONBench with an existing v1 and DuckDB measurement directory
cargo build --release -p lsm-jsonbench
target/release/lsm-jsonbench run-htap bench-data/jsonbench-run
python3 -B scripts/report_jsonbench_htap.py bench-data/jsonbench-run

# Run Stage 3 benchmark suite (Ch. 6 multi-LSM memory pool + white-box Memory Tuner)
cargo run --release -p lsm-ch6-bench

# Run Stage 4 hybrid inverted index ablation & full-text SQL showdown
target/release/lsm-jsonbench run-inverted bench-data/jsonbench-run
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_inverted.py bench-data/jsonbench-run

# Run Stage 4.5 head-to-head showdown vs. Tantivy 0.27.0
cargo build --release -p lsm-tantivy-bench
work=$(mktemp -d bench-data/stage4-tantivy.XXXXXX)/work
target/release/lsm-tantivy-bench ingest bench-data/jsonbench-run "$work" docs
target/release/lsm-tantivy-bench footprint bench-data/jsonbench-run "$work" docs
target/release/lsm-tantivy-bench queries bench-data/jsonbench-run "$work" docs

# Run Stage 5 & 5.5 full-scale 7.46M-log & multi-core concurrency showdown
cargo build --release -p lsm-logbench
target/release/lsm-logbench prepare bench-data/logbench bench-data/stage5-logbench-run
target/release/lsm-logbench run bench-data/stage5-logbench-run
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_logbench.py
target/release/lsm-logbench concurrency bench-data/stage5-logbench-run
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_concurrency.py

# Run Stage 6 Schemaless Columnar AMAX (Bluesky 1M + 50k churn + Compaction & Schema-Explosion ablations)
cargo build --release -p lsm-schemaless-bench
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --source bench-data/jsonbench-run --work bench-data/stage6-duck --phase build
for phase in flush compact verify pax query; do
  target/release/lsm-schemaless-bench "$phase" bench-data/jsonbench-run bench-data/stage6-work
done
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --work bench-data/stage6-duck --phase measure
target/release/lsm-schemaless-bench stress bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench poison bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench stage67 bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench stage68 bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench stage69 bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench stage610 bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench stage611 bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench stage612 bench-data/jsonbench-run bench-data/stage6-work
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_12_e2e.py --source bench-data/jsonbench-run --work bench-data/stage6-work
target/release/lsm-schemaless-bench stage613 bench-data/logbench bench-data/stage6-work
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_13_e2e.py
target/release/lsm-schemaless-bench stage614 bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench stage615 bench-data/jsonbench-run bench-data/stage6-work
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_15_sql.py
target/release/lsm-schemaless-bench stage616 bench-data/jsonbench-run bench-data/stage6-work
target/release/lsm-schemaless-bench stage617 bench-data/jsonbench-run bench-data/stage6-work
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_17_e2e.py
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --work bench-data/stage6-duck --rust-work bench-data/stage6-work --phase export

# Run Stage 7 Cloud-Native S3 Disaggregated Storage & 4-Tier NVMe Selective Cache (real RustFS S3)
docker run -d --name asterix-lsm-rustfs -p 9000:9000 -p 9001:9001 \
  -e RUSTFS_ACCESS_KEY=rustfsadmin -e RUSTFS_SECRET_KEY=rustfsadmin rustfs/rustfs:latest
cargo test -p lsm-cloud --test s3_live -- --ignored --nocapture
target/release/lsm-schemaless-bench stage7 bench-data/jsonbench-run bench-data/stage6-work

# Run Stage 8 Unified 3-Tier .inv Full-Text Inverted Index Inside Schemaless ASTRSC05 (8.40M docs)
target/release/lsm-schemaless-bench stage8 bench-data/jsonbench-run bench-data/stage6-work

# Run Stage 9 Modern Database Filters Benchmark & ASTRSC05 Leaf-Pruning Integration (6 Filter Families)
target/release/lsm-schemaless-bench stage9 bench-data/jsonbench-run bench-data/stage6-work

# Run Stage 10 Persistent Leaf Filters, DataFusion SQL, simulated S3 and live MOW
target/release/lsm-schemaless-bench stage10 bench-data/jsonbench-run bench-data/stage6-work

# Run Stage 11: six engines, identical settled data and live replay
cargo build --offline --locked --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage11 bench-data/jsonbench-run bench-data/stage6-work
uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage11_grand.py
uv run --offline --with matplotlib --with numpy scripts/plot_stage11_grand_figures.py

# Run Stage 12: LSM Compaction RUM Pareto Arena & Bloom Memory Wars
cargo run --release --offline --locked -p lsm-bench --bin stage12_arena -- --out-dir docs
uv run --offline --with matplotlib --with numpy scripts/plot_stage12_arena_figures.py --in-dir docs --out-dir docs/figures

# Run Stage 13: Schemaless ASTRSC05 Compaction + Leaf-Probe Monkey & Cloud Multi-Tenant ElasticBF
cargo build --offline --locked --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage13 bench-data/jsonbench-run bench-data/stage6-work
uv run --offline --with matplotlib --with numpy scripts/plot_stage13_closure_figures.py --in-dir docs --out-dir docs/figures

# Run Stage 14: Stage 13 Fully-Armed ASTRSC05-v13 vs. Tantivy 0.27.0 Across 8.40M Docs (67 figures total)
cargo build --offline --locked --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage14 bench-data/jsonbench-run bench-data/stage6-work
uv run --offline --with matplotlib --with numpy scripts/plot_stage14_v13_vs_tantivy_figures.py --in-dir docs --out-dir docs/figures

# Regenerate all 67 publication figures (300 DPI)
uv run --with matplotlib --with numpy scripts/plot_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage2_figures.py
uv run --with matplotlib --with numpy scripts/plot_jsonbench_figures.py
uv run --with matplotlib --with numpy scripts/plot_htap_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage3_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage4_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage4_tantivy_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage5_logbench_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage5_concurrency_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_schemaless_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_5_shared_data_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_6_typed_vectors_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_7_page_zero_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_8_array_delimiter_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_9_lazy_skip_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_10_megapage_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_11_pki_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_12_e2e_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_13_multicorpus_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_14_datafusion_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_15_sql_htap_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_16_mow_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_17_grand_e2e_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage7_cloud_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage8_inverted_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage9_filter_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage10_leaf_filter_figures.py
```

Stage 10 writes the footprint, SQL, and live HTAP CSVs and the raw report with captured `EXPLAIN` plans to `docs/`. See the [Stage 10 spec](SPEC-STAGE10-PERSISTENT-LEAF-FILTERS.md) for the workload matrix and sidecar format.

Stage 11 writes four `stage11-grand-*.csv` files and a raw report to `docs/`. Its private `stage11-<ts>/` snapshot contains the exact inputs and per-generation oracle for DuckDB replay. See the [Stage 11 spec](SPEC-STAGE11-GRAND-UNIFIED-SHOWDOWN.md) and [methodology and host checklist (CN)](docs/stage11-grand-unified-showdown-report.md).

Reproduce the v1 Row LSM and DuckDB baselines with the benchmark binary from commit `8047662` and the commands in the [original raw report](docs/jsonbench-raw-report.md). The HTAP runner uses fresh `lsm-htap-*` paths inside the benchmark directory.

---

## Documentation & Artifacts

- **Reference Paper Archive (AsterixDB 2014–2026 + Umbra JSON Tiles + Huanchen Zhang Filter Lineage 2018–2026, 18 Open-Access PDFs)**: **[docs/papers/README.md](docs/papers/README.md)**
- **Complete VLDB-Format Paper (Stages 1–14 Full Synthesis, 8.40M Real Docs, 67 Figures)**: **[Chinese Academic Edition (Markdown)](docs/paper/asterix-lsm-vldb-paper.md)** · **[English PVLDB Two-Column LaTeX](docs/paper/asterix-lsm-vldb-en.tex)** · **[BibTeX](docs/paper/references.bib)**
- **Stage 1 (Ch. 5 Write Stability)**: [SPEC.md](SPEC.md) · [Deep-Dive Report (CN)](docs/stage1-deep-dive-report.md) · [Exp 1 Raw Report](docs/stage1-benchmark-report.md) · [Exp 2 Cache-Miss Report](docs/stage1-cache-miss-mixed-report.md)
- **Stage 2 (Ch. 4 Auxiliary Structures & DataFusion)**: [SPEC-STAGE2.md](SPEC-STAGE2.md) · [Deep-Dive Report (CN)](docs/stage2-deep-dive-report.md) · [Raw Report](docs/stage2-benchmark-report.md)
- **Stage 2.5 (Bluesky 1M Row LSM vs. DuckDB 2.0)**: [SPEC-JSONBENCH.md](SPEC-JSONBENCH.md) · [Deep-Dive Report (CN)](docs/jsonbench-deep-dive-report.md) · [Raw Report & EXPLAIN ANALYZE](docs/jsonbench-raw-report.md)
- **Stage 2.6 (Bluesky 1M HTAP PAX Columnar Revenge)**: [SPEC-HTAP-REVENGE.md](SPEC-HTAP-REVENGE.md) · [Deep-Dive Report (CN)](docs/jsonbench-htap-deep-dive-report.md) · [Raw Report & EXPLAIN ANALYZE](docs/jsonbench-htap-raw-report.md) · [Three-Way Comparison CSV](docs/jsonbench-htap-comparison.csv)
- **Stage 3 (Ch. 6 Adaptive Multi-LSM Memory Management)**: [SPEC-STAGE3.md](SPEC-STAGE3.md) · [Deep-Dive Report (CN)](docs/stage3-deep-dive-report.md) · [Raw Report](docs/stage3-ch6-raw-report.md)
- **Stage 4 (Hybrid FST + Inline/FOR-Delta/Roaring Inverted Index)**: [SPEC-STAGE4-INVERTED.md](SPEC-STAGE4-INVERTED.md) · [Deep-Dive Report (CN)](docs/stage4-inverted-deep-dive-report.md) · [Raw Report & EXPLAIN ANALYZE](docs/stage4-inverted-raw-report.md)
- **Stage 4.5 & 4.6 (Head-to-Head vs. Tantivy 0.27.0 & PAX LZ4 Revenge)**: [SPEC-STAGE4-TANTIVY.md](SPEC-STAGE4-TANTIVY.md) · [SPEC-STAGE4-PAX-LZ4.md](SPEC-STAGE4-PAX-LZ4.md) · [Deep-Dive Report (CN)](docs/stage4-tantivy-deep-dive-report.md) · [v1 Raw Report](docs/stage4-tantivy-raw-report.md) · [v2 PAX LZ4 Raw Report](docs/stage4-pax-lz4-raw-report.md)
- **Stage 5, 5.5 & 5.6 (Full-Scale 7.46M Logs, Multi-Core & Lock-Free `MemBatch` HTAP Revenge)**: [SPEC-STAGE5-LOGBENCH.md](SPEC-STAGE5-LOGBENCH.md) · [SPEC-STAGE5-CONCURRENCY.md](SPEC-STAGE5-CONCURRENCY.md) · [SPEC-STAGE5-LOCKFREE-MEMBATCH.md](SPEC-STAGE5-LOCKFREE-MEMBATCH.md) · [Deep-Dive Report (CN)](docs/stage5-logbench-deep-dive-report.md) · [LogBench Raw](docs/stage5-logbench-raw-report.md) · [Concurrency Raw](docs/stage5-concurrency-raw-report.md) · [MemBatch Revenge Raw](docs/stage5-membatch-raw-report.md)
- **Stage 6–6.17 (Complete Schemaless AMAX `ASTRSC01–05`, All 6 PVLDB 2022 Optimizations, Apache DataFusion 56.0 SQL Engine, MOW Live HTAP & Grand 5-Engine 8.40M-Doc Multi-Client E2E Showdown)**: [SPEC-STAGE6-SCHEMALESS.md](SPEC-STAGE6-SCHEMALESS.md) · [SPEC-STAGE6.5-SHARED-DATA.md](SPEC-STAGE6.5-SHARED-DATA.md) · [SPEC-STAGE6.6-TYPED-VECTORS.md](SPEC-STAGE6.6-TYPED-VECTORS.md) · [SPEC-STAGE6.7-PAGE-ZERO-DELTA.md](SPEC-STAGE6.7-PAGE-ZERO-DELTA.md) · [SPEC-STAGE6.8-ARRAY-DELIMITER.md](SPEC-STAGE6.8-ARRAY-DELIMITER.md) · [SPEC-STAGE6.9-LAZY-SKIP.md](SPEC-STAGE6.9-LAZY-SKIP.md) · [SPEC-STAGE6.10-MEGAPAGE-CONFISCATION.md](SPEC-STAGE6.10-MEGAPAGE-CONFISCATION.md) · [SPEC-STAGE6.11-PKI-SECONDARY-INDEX.md](SPEC-STAGE6.11-PKI-SECONDARY-INDEX.md) · [SPEC-STAGE6.12-MULTICORE-E2E-SHOWDOWN.md](SPEC-STAGE6.12-MULTICORE-E2E-SHOWDOWN.md) · [SPEC-STAGE6.13-MULTICORPUS-7M-E2E.md](SPEC-STAGE6.13-MULTICORPUS-7M-E2E.md) · [SPEC-STAGE6.14-DATAFUSION-SCHEMALESS-SQL.md](SPEC-STAGE6.14-DATAFUSION-SCHEMALESS-SQL.md) · [SPEC-STAGE6.15-DATAFUSION-FULL-SQL-AND-LIVE-HTAP.md](SPEC-STAGE6.15-DATAFUSION-FULL-SQL-AND-LIVE-HTAP.md) · [SPEC-STAGE6.16-MOW-LIVE-HTAP.md](SPEC-STAGE6.16-MOW-LIVE-HTAP.md) · [SPEC-STAGE6.17-GRAND-MULTICLIENT-E2E.md](SPEC-STAGE6.17-GRAND-MULTICLIENT-E2E.md) · [Deep-Dive Report (CN)](docs/stage6-schemaless-deep-dive-report.md) · [Stage 6.16 MOW Raw](docs/stage6.16-mow-htap-raw-report.md) · [Stage 6.17 Grand E2E Raw](docs/stage6.17-grand-multiclient-e2e-raw-report.md)
- **Stage 7 (Cloud-Native S3 Disaggregated Storage & 4-Tier NVMe Selective Column Caching)**: [SPEC-STAGE7-CLOUD-S3-NVME-CACHE.md](SPEC-STAGE7-CLOUD-S3-NVME-CACHE.md) · [Deep-Dive Report (CN)](docs/stage7-cloud-s3-deep-dive-report.md) · [Raw Report](docs/stage7-cloud-s3-raw-report.md) · [Cold-Start CSV](docs/stage7-cloud-cold-start.csv) · [Coalescing CSV](docs/stage7-s3-megapage-coalescing.csv) · [NVMe Cache CSV](docs/stage7-nvme-selective-cache.csv) · [Multi-Node CSV](docs/stage7-disaggregated-multinode.csv)
- **Stage 8 (Unified 3-Tier `.inv` Full-Text Inverted Index Inside Schemaless `ASTRSC05` + DataFusion 56.0 SQL + MOW Live HTAP)**: [SPEC-STAGE8-SCHEMALESS-INVERTED.md](SPEC-STAGE8-SCHEMALESS-INVERTED.md) · [Deep-Dive Report (CN)](docs/stage8-schemaless-inverted-deep-dive-report.md) · [Raw Report & EXPLAIN](docs/stage8-inverted-raw-report.md) · [Footprint CSV](docs/stage8-inverted-footprint.csv) · [Latency CSV](docs/stage8-inverted-sql-latency.csv) · [Live HTAP CSV](docs/stage8-inverted-live-htap.csv)
- **Stage 9 (Modern Database Filters Benchmark & `ASTRSC05` Leaf Pruning — `BlockedBloom`, `SuRF`, `Proteus`, `SNARF`, `GRF`, `Memento`, `Aeris`)**: [SPEC-STAGE9-MODERN-FILTERS.md](SPEC-STAGE9-MODERN-FILTERS.md) · [Deep-Dive Report (CN)](docs/stage9-modern-filters-deep-dive-report.md) · [Raw Report](docs/stage9-modern-filters-raw-report.md) · [Pareto CSV](docs/stage9-filter-pareto.csv) · [Temporal Skew CSV](docs/stage9-aeris-temporal-skew.csv) · [GRF LSM CSV](docs/stage9-grf-lsm-multirun.csv) · [ASTRSC05 Leaf Pruning CSV](docs/stage9-astrsc05-leaf-pruning.csv)
- **Stage 10 (Persistent Per-Leaf Column Filters `ASTRFL01` `.flt`: `BlockedBloom` + `SNARF` Across `ASTRSC05`, DataFusion 56.0 SQL, Cloud S3 & MOW Live HTAP)**: [SPEC-STAGE10-PERSISTENT-LEAF-FILTERS.md](SPEC-STAGE10-PERSISTENT-LEAF-FILTERS.md) · [Deep-Dive Report (CN)](docs/stage10-leaf-filters-deep-dive-report.md) · [Raw Report & EXPLAIN](docs/stage10-leaf-filters-raw-report.md) · [Footprint CSV](docs/stage10-leaf-filter-footprint.csv) · [SQL E2E CSV](docs/stage10-leaf-filter-sql-e2e.csv) · [Live HTAP CSV](docs/stage10-leaf-filter-live-htap.csv)
- **Stage 11 (Ultimate Grand 6-Engine Multi-Core Unified Showdown — `8.40M` Real Docs: `ASTRSC05-Unified` vs. `Tantivy 0.27.0` vs. `DuckDB 2.0.1`)**: [SPEC-STAGE11-GRAND-UNIFIED-SHOWDOWN.md](SPEC-STAGE11-GRAND-UNIFIED-SHOWDOWN.md) · [Deep-Dive Report (CN)](docs/stage11-grand-unified-showdown-report.md) · [Raw Report](docs/stage11-grand-showdown-raw-report.md) · [Footprint CSV](docs/stage11-grand-footprint.csv) · [8T Latency CSV](docs/stage11-grand-8t-latency.csv) · [8C QPS CSV](docs/stage11-grand-8c-qps.csv) · [Live HTAP CSV](docs/stage11-grand-live-htap.csv)
- **Stage 12 (LSM-Tree Survey Arena — Compaction RUM Pareto Frontier & Bloom Memory Wars)**: [SPEC-STAGE12-LSM-ARENA.md](SPEC-STAGE12-LSM-ARENA.md) · [Deep-Dive Report (CN)](docs/stage12-lsm-arena-report.md) · [Raw Report](docs/stage12-arena-raw-report.md) · [Compaction RUM CSV](docs/stage12-compaction-rum.csv) · [Bloom Wars CSV](docs/stage12-bloom-wars.csv) · [Monkey Levels CSV](docs/stage12-monkey-levels.csv) · [ElasticBF Slices CSV](docs/stage12-elastic-slices.csv) · [Combo Synergy CSV](docs/stage12-combo-synergy.csv)
- **Stage 13 (Closing the Loop — `Dostoevsky Lazy-Leveling`, `Binomial`, `Leaf-Probe Monkey` & Cloud Multi-Tenant `ElasticBF` Inside `ASTRSC05` + DataFusion 56.0 SQL + Cloud S3)**: [SPEC-STAGE13-SCHEMALESS-COMPACTION-FILTER-LOOP.md](SPEC-STAGE13-SCHEMALESS-COMPACTION-FILTER-LOOP.md) · [Deep-Dive Report (CN)](docs/stage13-closure-deep-dive-report.md) · [Raw Report](docs/stage13-closure-raw-report.md) · [Compaction CSV](docs/stage13-schemaless-compaction.csv) · [Monkey Cloud CSV](docs/stage13-monkey-flt-cloud.csv) · [Monkey Levels CSV](docs/stage13-monkey-flt-levels.csv) · [Cloud ElasticBF CSV](docs/stage13-cloud-elastic-multitenant.csv) · [ElasticBF Slices CSV](docs/stage13-cloud-elastic-slices.csv)
- **Stage 14 (Revenge Rematch — Stage 13 Fully-Armed `ASTRSC05-v13` vs. `Tantivy 0.27.0` Across `8.40M` Real Docs on Endurance WA, Post-Churn 8C Serving & 16-Tenant Tight RAM)**: [SPEC-STAGE14-V13-VS-TANTIVY-REVENGE.md](SPEC-STAGE14-V13-VS-TANTIVY-REVENGE.md) · [Deep-Dive Report (CN)](docs/stage14-v13-vs-tantivy-report.md) · [Raw Report](docs/stage14-v13-vs-tantivy-raw-report.md) · [HTAP Endurance CSV](docs/stage14-htap-endurance.csv) · [Post-Churn 8C CSV](docs/stage14-8c-mixed-qps.csv) · [16-Tenant Local CSV](docs/stage14-multitenant-tight-ram.csv) · [16-Tenant Cloud S3 CSV](docs/stage14-multitenant-cloud-s3.csv)

## Roadmap

- [x] **Stage 1**: Partitioned Leveling LSM core + Ch. 5 two-phase benchmark harness + Theorem 5.1 vs. Pacing empirical study
- [x] **Stage 2**: Ch. 4 auxiliary structures — Mutable Delete-Bitmap + Side-file lock-free compaction concurrency, Range Filter pruning, Secondary Index Batched Point Lookup + Stateful Cursor, and Apache DataFusion SQL integration
- [x] **Stage 2.5**: Concurrency lock fixes (`scan_filtered` snapshot release + 256-way striped `Dataset` locks) & real-world **ClickHouse JSONBench (Bluesky 1M)** head-to-head vs. **DuckDB 2.0.1**
- [x] **Stage 2.6**: **HTAP Columnar PAX LSM** — PAX stripes, filter-ordered sub-pages (Lethe key-weaving), merge-free `MutableBitmap` columnar scan (Doris MoW), streaming RFC 8259 JSON path extractor, authoritative single-WAL + 1k Group Commit
- [x] **Stage 3**: Ch. 6 adaptive memory management — shared multi-LSM write memory pool (`Static`/`MaxMemory`/`MinLsn`/`Optimal`), shared resizable `BlockCache` + Simulated `GhostCache`, and white-box online `MemoryTuner`
- [x] **Stage 4**: **Hybrid 3-Tier Inverted Index** — `DirectFst`/`BlockFst` + 2-bit tagged 62-bit inline (`df<=2`) + 128-doc FOR-Delta bitpacking + Roaring Bitmap `.inv` sidecars with live `MutableBitmap` filtering and DataFusion SQL pushdown
- [x] **Stage 4.5 & 4.6**: **Head-to-Head vs. Tantivy 0.27.0 + PAX LZ4 (`ASTRPX02`) Revenge** — 16 KiB LZ4 `Bytes` sub-pages + per-page decoded `BlockCache` (`-46.4%` PAX `.sst`, `11.6×–49.0×` faster payload reads, beating both Tantivy modes on `FTQ3` & `FTQ5` cold and warm!)
- [x] **Stage 5, 5.5 & 5.6**: **Full-Scale 7.46M Logs + Multi-Core + Lock-Free Indexed `Arc<MemBatch>` HTAP Revenge** — `5.46×` 8T read scaling (`61.6×` over Tantivy), sub-ms 8T `BGL3` (`0.675 ms`), and mixed HTAP sweep (`148.1k rows/s` durable writes = `9.43×` Tantivy, `512.6 QPS` mixed reads = `5.57×` Tantivy, `BGL3` P50 `2.77 ms` = `14.8×` lower!)
- [x] **Stage 6–6.17**: **Full Schemaless Columnar AMAX (`ASTRSC01–05`) + Apache DataFusion 56.0 SQL Engine + MOW Live HTAP + Grand 5-Engine 8.40M-Doc E2E Showdown** — Pareto #1 footprints (`176.95 MB` Bluesky, `46.69 MB` `http_logs` 2.71M, **`49.62 MB` `BGL` 4.75M = `10.5 B/doc`**) & 8T ingest (`682k` / `2.38M` / `2.00M docs/s`), **MOW Live HTAP (`1,942.3 QPS` Native = `41.0×` over MOR; `971.1 QPS` at `8R+1W` = `13.9×` DuckDB-Struct / `15.7×` Tantivy; `266.9 QPS` live `HASH JOIN` SQL = `5.41×` QPS & `16.2×` lower P95 vs DuckDB-Struct; ONLY high-QPS engine meeting 100% `8k/s` write SLA across both `http_logs` 2.71M & `BGL` 4.75M!)**, and multi-client relational SQL (`RQ1` `HASH JOIN` beating static `DuckDB-Struct` at `1C` `1.25×` & `4C` `1.48×`, sweeping `DuckDB-JSON` `12/12`!)
- [x] **Stage 7**: **Cloud-Native S3 Disaggregated Storage & 4-Tier NVMe Selective Column Caching** — real RustFS S3 SigV4 HTTP (`object_store 0.14.2`, zero new deps in `lsm-engine`), single-GET `ASTRMT01` cold-open (`43.9 ms` = `85.3×` vs Serial on Bluesky; `36.6 ms` = `510×` on BGL), Megapage/CloudGap S3 coalescing (`9.08×` on `15-col`, `45.4×` & `62.9×` GET cost cut on `FullAssembly`), scan-resistant `Selective` Tier-2 NVMe cache (`64.5×` faster & `$0.00` S3 GETs at `27%` NVMe budget after `SELECT *` storm), and `1 / 2 / 4` stateless DataFusion 56.0 reader scaling (`4.23×` ColdStart, `3.97×` Live MOW Commits, `100% exact_parity`)
- [x] **Stage 8**: **Unified 3-Tier `.inv` Full-Text Inverted Index Inside Schemaless `ASTRSC05` + DataFusion 56.0 SQL + MOW Live HTAP (`8.40M` Real Docs)** — multi-path `ASTRSI01` sidecars (`+2.3%` overhead on Bluesky; `3.23×–3.95×` smaller & `3.07×–4.57×` faster 8T build than tokenized Tantivy 0.27.0), zero-column-I/O count-only SQL (`16,863×` speedup on `BGL-FT1`, `9,119×` on `HTTP-FT1`), `BGL-FT4` hybrid SQL beating Tantivy `1.84×`, and `4R+1W` MOW live HTAP (`2,658.5 QPS` SQL = `268.5×` / `3,380.0 QPS` Native = `341.4×`, `P95 3.31–3.42 ms` beating Tantivy `4.10 ms`, at `10.6×` Tantivy's durable write throughput!)
- [x] **Stage 9**: **Modern Database Filters Benchmark & `ASTRSC05` Leaf-Pruning Integration (`BlockedBloom`, `SuRF`, `Proteus`, `SNARF`, `GRF`, `Memento`, `Aeris`)** — 0 false negatives across 718 measurements (`SNARF` `0.008%` FPR on Bluesky `time_us`; `Memento` `249×` lower FPR than `SuRF` on clustered keys; `Aeris` `49.4×` FPR reduction under `Zipf(1.5)` temporal skew; `GRF` `1.00` global probe = `12.7×` faster CPU probing & `2.29×` fewer FP runs than per-run `SNARF` with 0 MVCC false negatives; real `ASTRSC05` Bluesky `time_us` `98.6%` leaf pruning & `44.4×–57.0×` speedup; `BlockedBloom` `202×–5,748×` speedup on BGL `node` & Bluesky `did`!)
- [x] **Stage 10**: **Persistent Per-Leaf Column Filters (`ASTRFL01` `.flt`: `BlockedBloom` + `SNARF`) Across `ASTRSC05`, DataFusion 56.0 SQL, Cloud S3 & MOW Live HTAP** — `+1.2%–7.6%` footprint (`0.54–3.49 MB`), `0%` 8T build overhead, up to **`158.7×`** local DataFusion SQL speedup (`99.45%` leaves pruned), **`65.5×`** Cloud `S3-Standard` speedup (`67 -> 1` S3 GETs!), Stage 8 `BGL-FT5` hybrid bypass (`2.65×` faster, 0% regression), and **`4.80×` BGL / `2.23×` Bluesky** MOW live HTAP QPS leap (`2,350 / 3,003 QPS` at `38.1k–38.5k` durable ops/s!)
- [x] **Stage 11**: **Ultimate Grand 6-Engine Multi-Core Unified Showdown (`8.40M` Real Docs: `ASTRSC05-Unified` vs. `Tantivy 0.27.0` vs. `DuckDB 2.0.1`)** — #1 smallest footprint across all 3 corpora (`182.4` / `58.1` / `69.8 MB`, up to `6.83×` smaller than DuckDB & `3.68×` smaller than Tantivy), 15/15 zero-weakness 8T latency (sweeping `DuckDB-JSON` `15/15` & beating `DuckDB-Struct` `12/15` in SQL / `14/15` in Native!), **8-client unified mixed QPS sweep** (`1,954` SQL / `15,623` Native Bluesky = `12.5×–100×` Tantivy; `1,134` SQL `http_logs` = `2.07×` Tantivy / `810×` DuckDB; `660` SQL / `2,393` Native BGL = `15.1×–54.6×` Tantivy / `220×–798×` DuckDB!), and **ONLY engine meeting 100% durable write SLA across all 4 live HTAP cases while delivering `10×–33×` Tantivy & `25×–762×` DuckDB read QPS!**
- [x] **Stage 12**: **LSM-Tree Survey Arena — Compaction RUM Pareto Frontier & Bloom Memory Wars (`crates/lsm-engine`, `crates/lsm-bench`)** — 6 real on-disk compaction policies (`Leveling`, `Tiering`, **Dostoevsky** `LazyLeveling` & `FluidLsm(K,Z)`, **PebblesDB** `PebblesGuards`, **Mathieu** `Binomial`) + 3 Bloom allocators (`Uniform`, **Monkey** exact Lagrange optimizer, **ElasticBF** 8-slice heat-adaptive controller) inside `lsm-engine` (`0` new deps, `98/98` exact-oracle & reopen parity): **`Dostoevsky Lazy-Leveling`** sweeps every metric on Zipf skew (`WA -20.3%`, `SA 1.07×`), **`Monkey`** slashes zero-result disk reads **`2.0×–2.32×`** at byte-identical RAM (`2–10 bpk`), **`ElasticBF`** slashes tight-memory skewed reads **`3.90×–4.64×`** (spontaneously rediscovering Monkey under uniform queries!), and **`Dostoevsky + Monkey`** cuts WA **`-34.3%`** & compactions **`-60.9%`** vs RocksDB defaults!
- [x] **Stage 13**: **Closing the Loop — `Dostoevsky Lazy-Leveling`, `Binomial`, `Leaf-Probe Monkey` & Cloud Multi-Tenant `ElasticBF` Inside `ASTRSC05` + DataFusion 56.0 SQL + Cloud S3** — live MOW HTAP WA cut **`-43.3% to -56.5%`** (compacted bytes `2.1×–2.9×` lower; Bluesky Zipf triple win: `-43.3%` WA, `+13.8%` writes, `+10.6%` live DataFusion SQL QPS!), exact **`Leaf-Probe Monkey`** fixing naive PK-Monkey's secondary-column backfire (`-15.8% to -29.4%` Bluesky S3 miss GETs across all 5 budgets!), and **`ElasticBF`** slashing 16-tenant Cloud S3 point-miss GETs **`-76.0% to -86.6%` (`4.2×–7.5×`)** and cutting total S3 GETs, API costs & mean cloud latency **`-48% to -62%`** at identical tight RAM!
- [x] **Stage 14**: **Revenge Rematch — Stage 13 Fully-Armed `ASTRSC05-v13` vs. `Tantivy 0.27.0` Across All `8.40M` Real Docs (`960` Durable Commits, `48` Tenant Tables vs. `48` Tantivy Indexes)** — **`9.2×–52.9×` lower real physical Write Amplification** (`0.20×–1.04×` vs Tantivy `9.46×–12.90×`!), **`12.0×–12.9×` faster durable writes** (`18.5k–43.5k` vs `1.5k–3.4k ops/s`), **`22×–164×` higher Bluesky & BGL live/post-churn 8C QPS**, **16-tenant `1.52×–3.32×` smaller disk & `264×–313×` smaller filter metadata** sweeping all 3 corpora in 8C DataFusion SQL (`20.3×` Bluesky, `1.11×` `http_logs`, `32.1×` BGL; `116×–120×` Native!), and **`-64.9% to -82.5%` Cloud S3 miss GET cuts** across all 3 corpora!
- [ ] **Stage 15**: Cross-Domain Long-Text & Polymorphic Invasion (`GHArchive` + `Wikipedia/HN` long-text vs Tantivy's home turf) & LSM Survey Arena Part 2 (`TRIAD` + `Accordion` + `WiscKey` vs `HashKV` vLog GC cliff)
