# Bluesky 1M HTAP 复仇战深度报告：PAX 列式 LSM + 无归并位图扫描 vs. DuckDB 2.0.1

> **实验主题**：在上一轮实测揭示行存 `asterix-lsm v1` 在全表聚合（`JQ1` 慢 194×）、时间窗正交（`JQ5` 慢 65×）、JSON 解析（`JQ6-json` UDF 耗时 `109 ms`）与 3 树独立 `fsync`（`87 ops/s`）四大短板后，本阶段在不引入任何查询级作弊、严格保持**单线程公平（DataFusion `target_partitions=1` 对齐 DuckDB `threads=1`）**与 **`lsm-engine` 零 Arrow/DataFusion 依赖**的前提下，将引擎升级为 **HTAP PAX 列式 LSM（`asterix-lsm-htap v2`）**，并在完全相同的 ClickHouse JSONBench **Bluesky 100 万真实事件 + 5 万次历史随机更新/删除（943,687 条存活行）** 上完成 **三方同台对决（`Row LSM v1` vs. `HTAP PAX LSM v2` vs. `DuckDB 2.0.1`）**。
>
> **可复现产物**：
> - 架构规约：[SPEC-HTAP-REVENGE.md](../SPEC-HTAP-REVENGE.md)
> - 原始数据、逐列字节统计与 `EXPLAIN ANALYZE`：[docs/jsonbench-htap-raw-report.md](jsonbench-htap-raw-report.md)
> - 结构化 CSV：[jsonbench-htap-lsm.csv](jsonbench-htap-lsm.csv) · [jsonbench-htap-comparison.csv](jsonbench-htap-comparison.csv)
> - 图表复现脚本：[scripts/plot_htap_figures.py](../scripts/plot_htap_figures.py)

---

## 0. 执行摘要：从“偏科行存”到“全面反攻 DuckDB 2.0”

所有 **943,687 条最终存活行** 在 `single` 与 `microbatch` 两种模式下均与 `live-model.csv` **逐字段 100% 匹配**；全部 **84 次冷/热 SQL 采样** 与 Row LSM v1 及 DuckDB 2.0.1 的精确整数和/计数参考值 **100% 一致**。

在完全相同的 7 条 Bluesky SQL 与 50,000 次历史在线突变基准上，`asterix-lsm-htap v2` 交出了跨数量级的答卷：

1. **SQL 全面翻盘：7 条查询中 4 条正面击败 ART 索引版 DuckDB 2.0，5 条击败无索引 DuckDB 2.0！**
   - **`JQ4`（Index-Only 计数，0 次主表读取）**：`0.314 / 0.201 ms` → **`0.139 / 0.108 ms`**，领先无索引 DuckDB **`96.4× / 110.4×`**，领先 ART 索引版 DuckDB **`16.4× / 9.35×`**。
   - **`JQ3`（按 `did` 查 150 行 + `raw_json` 均值）**：`1.171 / 0.712 ms` → **`0.436 / 0.301 ms`**（仅读 5 个主表 chunk），领先无索引 DuckDB **`50.4× / 43.6×`**，领先 ART 索引版 DuckDB **`15.2× / 5.07×`**。
   - **`JQ6`（最近 30s 帖子聚合）**：`147.86 / 197.69 ms` → **`9.67 / 9.66 ms`**（**快 v1 15.3×–20.5×**），**反超无索引 DuckDB（`31.95 / 20.29 ms`，快 3.3× / 2.1×）与 ART 索引版 DuckDB（`14.97 / 12.24 ms`，快 1.55× / 1.27×）**！
   - **`JQ2`（过滤 `COUNT(DISTINCT did)`）**：`616.56 / 677.15 ms` → **`40.04 / 40.07 ms`**（**0 字节读取 `raw_json` 与 `pk`，快 v1 15.4×–16.9×**），**在单条模式下正面反超 DuckDB Scan（`48.31 / 44.66 ms`）与 DuckDB ART（`47.00 / 43.33 ms`）**！
   - **`JQ5`（曾落后 65× 的历史 30s 窗口）**：`293.74 / 355.13 ms` → **`7.39 / 7.11 ms`**（**暴提 39.8×–50.0×**），依靠 PAX 块内的 **时间序微页聚簇（Lethe 思想）** 跳过 **95.3%** 的 `raw_json` 字节，直接追平 DuckDB（`6.71 / 5.50 ms`）！
   - **`JQ1`（曾落后 194× 的全表 `GROUP BY collection`）**：`661.86 / 694.48 ms` → **`10.99 / 10.98 ms`**（**暴提 60.2×–63.3×**），总读取量仅 **`1.03 MB`**（`0 B raw_json`，`0 B pk`），与 DuckDB（`4.29 / 3.59 ms`）的差距从 194× 收窄至 ~3×。
   - **`JQ6-json`（最近 30s + 嵌套 JSON 文本提取）**：`239.85 / 301.38 ms` → **`35.67 / 35.58 ms`**（**快 v1 6.7×–8.5×**），零分配流式 JSON 提取器将 `FilterExec` 从 `109.15 ms` 压至 **`23.57 ms`**，**领先无索引 DuckDB（`81.99 / 68.61 ms`）2.3× / 1.9×**。
2. **50,000 次历史在线突变复仇：1k Group Commit 吞吐反超 DuckDB ART 4.94×，P99 尾延迟低 18.7×！**
   - **`single`（1 op/txn）**：权威单 WAL 将每笔写入的 APFS `fsync` 从 3 次降至 1 次，吞吐从 `87.4 ops/s` 跃升至 **`245.8 ops/s`**（P50 `11.95 ms -> 4.01 ms`，精准 3× 加速，领先无索引 DuckDB **6.1×**）。
   - **`microbatch`（1,000 ops/txn Group Commit）**：整批 50,000 次历史更新/删除仅用 **50 次共享 WAL 刷盘、总耗时 `1.45 s`**，吞吐飙至 **`34,415 ops/s`**（P50 **`25.6 ms`**，P99 **`87.2 ms`**）——比 `duckdb-indexed (1k)`（`6,964 ops/s`，P99 `1,630 ms`）**吞吐快 4.94×、P99 尾延迟低 18.7×**，比 `duckdb-scan (1k)`（`848 ops/s`）**快 40.6×**！

---

## 1. 核心架构升级：五大 HTAP 支柱拆解

本阶段在完全保持 `crates/lsm-engine` 零 Arrow/DataFusion 依赖、所有 Stage 1 & Stage 2 测试原样通过的前提下，落地了 5 项通用存储引擎原语：

1. **PAX 列式条带 SSTable（[sstable/pax.rs](../crates/lsm-engine/src/sstable/pax.rs)）**：
   - 每个 SSTable 按固定行数切成 PAX 条带（Stripe），条带内依然保持 **`pk` 有序**（确保点查二分与 `Stateful Cursor` 零退化，同时保留 Blocked Bloom Filter）。
   - 负载按列拆为独立连续块：`Int64` 列（`time_us`）连续存放并附条带级 `[min, max]` Zone Map；低基数字典列（`collection`、`kind`、`operation`）按条带字典编码 + 紧凑编码数组，且将字典成员元数据写入 Footer；宽变长列（`did`、`raw_json`）各自隔离。
2. **宽列内的时间序微页聚簇（[sstable/pax_pages.rs](../crates/lsm-engine/src/sstable/pax_pages.rs) — Lethe Key-Weaving 思想）**：
   - 这是解开上轮 `JQ5`（主键-时间正交陷阱）的神来之笔：条带逻辑行序仍按 `pk`（`did/...`）排列，但宽列 `raw_json` 在物理块内部把所有值按 **`time_us` 排序后切成 32 KiB 微页**，通过紧凑 `u32` 序数映射定位！
   - 执行 `JQ5` 时，扫描器先在紧凑的 `i64` `time_us` 向量上筛出满足条件的 3.5% 行号，再只读取包含这些行号的连续 32 KiB `raw_json` 微页片段——即使这 32,957 行分散在 286 个按 `did` 排序的条带里，每个条带也只需碰最前面 1–2 个时间微页，**直接跳过了 95.3% 的 `raw_json` 磁盘读取（仅读 `22.53 MB`）**！
3. **`MutableBitmap` 无归并列扫（[db/columnar_scan.rs](../crates/lsm-engine/src/db/columnar_scan.rs) — Apache Doris MoW 原理）**：
   - 由于 `MutableBitmap` 在每次更新/删除时同步将磁盘旧版本标 `1`（且 Side-file 在并发 Compaction 期间无损传递删除位），**磁盘上所有 `bitmap[idx] == 0` 的非墓碑行全局唯一、不存在跨层重复键**。
   - `DB::scan_columnar` 在极短锁内拍下版本、位图字数组与活跃/冻结 MemTable 的一致快照，立即释放锁后**直接逐条带无归并列扫**（彻底免除 84 路 K-way `pk` 堆归并，窄列查询 **0 字节读 `pk`、0 字节读 `raw_json`**），并启用 **`fill_cache = false` 扫描旁路**彻底消除 v1 的 256 MiB LRU 缓存颠簸。
4. **零分配 RFC 8259 流式 JSON 路径提取（[json_path.rs](../crates/lsm-jsonbench/src/json_path.rs)）**：
   - 彻底移除 `serde_json::from_str::<serde_json::Value>()` 的整树堆分配，直接以状态机遍历 `&[u8]`，跳过非目标键值、完整校验尾部语法并精确遵守重复键“后者覆盖”与深度限制（`< 127`），仅对命中的目标字符串切片做流式反转义输出。
5. **权威单 WAL 同步 + `microbatch` 组提交（[dataset.rs](../crates/lsm-jsonbench/src/dataset.rs)）**：
   - `primary` 作为唯一持久化真源（`single` 每笔 1 次 `sync_data()`，`microbatch` 将 1,000 笔打入单个带 CRC32 的 WAL 帧仅 1 次 `sync_data()`）；`pki` 与 `secondary_did` 保持缓冲 WAL，干净关闭跳过重建，异常崩溃重启后自动执行 `reconcile_indexes()` 对齐全量索引与位图（已由真实子进程 `std::process::exit` 崩溃恢复测试验证）。

---

## 2. 三方查询性能全景对比（Fig 12）

![Figure 12: Bluesky 1M HTAP Revenge — 3-Way Query Latency](figures/fig12_htap_three_way_latency.png)

*图 12：(a) 7 条 Bluesky SQL 查询的冷态中位延迟四方对比（`Row LSM v1`、`HTAP PAX LSM v2`、`DuckDB 2.0 ART`、`DuckDB 2.0 Scan`，单条突变后数据库，对数坐标）；(b) `HTAP PAX LSM v2` 相对 `DuckDB 2.0.1` 的热态加速比边界——向右为 HTAP 胜出（4/7 战胜 ART，5/7 战胜 Scan），向左为 DuckDB 胜出。*

### 2.1 三方冷 / 热中位延迟总表（单位：ms，单条突变后数据库）

| 查询 | `Row LSM v1` (冷 / 热) | `HTAP PAX v2` (冷 / 热) | `DuckDB Scan` (冷 / 热) | `DuckDB ART` (冷 / 热) | v2 相对 v1 加速 | v2 相对 DuckDB ART (冷 / 热) |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **`JQ1`** (全表 `GROUP BY`) | `661.86 / 694.48` | **`10.99 / 10.98`** | `4.29 / 3.80` | `4.42 / 3.59` | **60.2× / 63.3×** | DuckDB 快 `2.49× / 3.06×` |
| **`JQ2`** (`COUNT DISTINCT`) | `616.56 / 677.15` | **`40.04 / 40.07`** | `48.31 / 44.66` | `47.00 / 43.33` | **15.4× / 16.9×** | **HTAP 快 `1.17× / 1.08×`** |
| **`JQ3`** (`did` 查 150 行+JSON) | `1.17 / 0.71` | **`0.436 / 0.301`** | `21.96 / 13.11` | `6.63 / 1.53` | **2.69× / 2.36×** | **HTAP 快 `15.2× / 5.07×`** |
| **`JQ4`** (`did` Index-Only) | `0.314 / 0.201` | **`0.139 / 0.108`** | `13.42 / 11.91` | `2.28 / 1.01` | **2.25× / 1.86×** | **HTAP 快 `16.4× / 9.35×`** |
| **`JQ5`** (历史 30s 窗口) | `293.74 / 355.13` | **`7.39 / 7.11`** | `6.71 / 5.50` | `7.04 / 5.74` | **39.8× / 50.0×** | DuckDB 快 `1.05× / 1.24×`（几乎持平） |
| **`JQ6`** (最近 30s 帖子) | `147.86 / 197.69` | **`9.67 / 9.66`** | `31.95 / 20.29` | `14.97 / 12.24` | **15.3× / 20.5×** | **HTAP 快 `1.55× / 1.27×`** |
| **`JQ6-json`** (最近 30s+UDF) | `239.85 / 301.38` | **`35.67 / 35.58`** | `81.99 / 68.61` | `29.61 / 26.66` | **6.73× / 8.47×** | DuckDB ART 快 `1.20× / 1.33×`；**HTAP 快 Scan `2.30× / 1.93×`** |

> **说明**：`microbatch` 突变后数据库的 SQL 延迟曲线高度一致（例如 `JQ6` **`9.43 / 9.33 ms`** 领先 DuckDB ART `1.71× / 1.38×`，`JQ4` **`0.203 / 0.131 ms`** 领先 ART `12.1× / 8.09×`；详见 [jsonbench-htap-raw-report.md](jsonbench-htap-raw-report.md)）。

---

## 3. 物理 I/O 拆解与“为什么 `JQ3/JQ4` 反而比 v1 还快 2×？”（Fig 13）

![Figure 13: PAX Column Projection, Filter-Clustered Pages & v1-to-v2 Speedup](figures/fig13_htap_io_and_pruning_breakdown.png)

*图 13：(a) `HTAP PAX v2` 在各查询中实际读取的精确主表列字节分布（对比 v1 全扫 ~585 MB）；(b) `HTAP PAX v2` 相对 `Row LSM v1` 的冷/热端到端加速比，以及 `fill_cache=false` 彻底消除热态 LRU 缓存颠簸的效果。*

从 `EXPLAIN ANALYZE` 暴露的逐列精确字节指标中，可以读出 4 个教科书级的物理机制：

1. **`JQ1`（`661.9 ms -> 10.99 ms`，60×）**：
   - `raw_json_bytes_read = 0`、`primary_key_bytes_read = 0`、`time_us_bytes_read = 0`，全表 943,687 行仅读取 **`1.03 MB`** 字典编码的 `collection` 列（317 个条带 chunk），直接跳过 `35,885` 条位图过期行；其中 DataFusion `AggregateExec` 占 `5.25 ms`，存储扫描 + Arrow 构建仅占 `~5.7 ms`。
2. **`JQ2`（`616.6 ms -> 40.04 ms`，15.4×，反超 DuckDB 2.0）**：
   - 下推等值过滤 `(kind = 'commit', operation = 'create')` 后仅读 `collection` (`1.02 MB`) + `kind` (`1.01 MB`) + `operation` (`1.02 MB`) + `did` (`35.22 MB`)，合计 **`38.27 MB`**（`0 B raw_json`，`0 B pk`），并通过字典跳过 3 个无匹配条带。
   - **为什么 `JQ2` 居然反超了 DuckDB 2.0（`40.04 ms` vs `47.00 ms`）？** 看 `EXPLAIN ANALYZE`：`BlueskyColumnarScanExec` 直接输出按 `did` 局部聚集的 Arrow 批次，使 DataFusion 的 `AggregateExec(gby=[collection, did])` 哈希表局部性极高（仅 `18.02 ms`），总耗时比 DuckDB 的流式 CTE + 双分支 Hash Join（`43–48 ms`）更快！
3. **`JQ5`（`293.7 ms -> 7.39 ms`，40×–50×）**：
   - 虽然按 `did` 排序仍导致组件级只剪掉 `10/84`（条带级剪掉 `31/317`），但 PAX 先扫连续 `i64` `time_us`（`7.35 MB`）定位 32,957 行，再借助 **`pax_pages.rs` 时间序 32 KiB 微页**仅拉取 **`22.53 MB` `raw_json`**（跳过全表 480 MB 中 **95.3%** 的 JSON 字节！），直接把曾是死穴的历史时间窗打进了 **`7.11 ms`**！
4. **为什么 `JQ3`（`1.17 -> 0.436 ms`）和 `JQ4`（`0.314 -> 0.139 ms`）也顺带快了 2×？**
   - `JQ3` 只需读取 `time_us`（`32.8 KB`）与 `raw_json`（`1.90 MB`）两个列块（5 次 chunk 读取，**跳过 `collection`/`kind`/`operation`/`did`**），且去掉了 `Vec<KeyValue>` 中间堆拷贝直接组装 Arrow Batch；热态命中块缓存后 **0 次文件读取、`0.301 ms`**（比 DuckDB ART 热态快 **5.07×**）。
   - `JQ4`（`index_only=true`）更是直接从 `secondary_did` + `pki` 零分配计数，冷态 **`0.139 ms`**、热态 **`0.108 ms`**（108 微秒，比 DuckDB ART 快 **9.35×**，比无索引 DuckDB 快 **110.4×**）！
5. **LRU 缓存颠簸彻底归零**：
   - 在 v1 中，所有大扫描查询的热态都比冷态慢 5%–33%；在 v2 中，`BlueskyColumnarScanExec` 开启 `fill_cache=false`，冷热延迟差收窄至 **< 3%**（`JQ1 10.99 / 10.98 ms`，`JQ2 40.04 / 40.07 ms`，`JQ6 9.67 / 9.66 ms`）。

---

## 4. 权威单 WAL 与 1,000-op Group Commit（Fig 14）

![Figure 14: Authoritative Single-WAL & 1,000-Op Group Commit](figures/fig14_htap_wal_group_commit.png)

*图 14：(a) 50,000 次历史在线随机编辑/删除的吞吐对比（单条提交 vs. 1,000 条微批提交，对数坐标）；(b) 对应事务 P50 与 P99 尾延迟对比（毫秒，对数坐标）。*

| 引擎与模式 | 每事务操作数 | WAL 刷盘次数 | 总耗时 (s) | 吞吐 (ops/s) | P50 (ms) | P99 (ms) | 收尾 Checkpoint (s) | 最终磁盘 (MB) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`duckdb-scan` (single)** | `1` | — | `1,245.06` | `40.2` | `23.54` | `43.98` | `1.062` | `531.1` |
| **`Row LSM v1` (single, 3× fsync)** | `1` | `150,000` | `571.86` | `87.4` | `11.95` | `18.40` | `0.486` | `750.7` |
| **`HTAP LSM v2` (single, 1× fsync)** | `1` | `50,000` | `203.43` | **`245.8`** | **`4.01`** | **`5.15`** | `0.482` | `740.5` |
| **`duckdb-indexed` (single)** | `1` | — | `22.92` | **`2,181.2`** | **`0.47`** | **`0.80`** | `0.017` | `519.1` |
| **`duckdb-scan` (1k batch)** | `1,000` | — | `58.95` | `848.1` | `1,165.6` | `1,317.1` | `0.000` | `531.1` |
| **`duckdb-indexed` (1k batch)** | `1,000` | — | `7.18` | `6,963.9` | `100.1` | `1,629.9` | `0.046` | `516.7` |
| **`HTAP LSM v2` (1k Group Commit)** | `1,000` | **`50`** | **`1.45`** | **`34,415.4`** | **`25.6`** | **`87.2`** | `1.346` | `737.9` |

**诚实剖析两个有趣的对比**：
1. **为什么 1k Group Commit 下 `HTAP LSM v2` 暴打 `duckdb-indexed` 4.94×，P99 还低 18.7×？**
   - 在 1,000 条随机历史更新/删除组成的微批中，DuckDB 必须执行 SQL 规划 + 逐行定位 ART 索引 + 维护列存行组删除向量与尾部行组追加（在触发内部行组重组/Checkpoint 尖峰时 P99 飙升至 **`1,630 ms`**）。
   - 而 LSM-Tree 天生为高吞吐追加写入而生：1,000 条突变写进单个 CRC32 WAL 帧仅触发 **1 次 APFS `sync_data()`（~4 ms）**，其余时间全是在内存 `MemTable` 写入 + 原子 `MutableBitmap` 置位（仅 9 次碰撞后台 Compaction 并通过 Side-file 无锁转移 3 个位图标记），端到端 P99 稳如磐石（**`87.2 ms`**）！
2. **为什么 1 op/txn 下 `HTAP LSM v2`（`4.01 ms`）仍慢于 `duckdb-indexed`（`0.47 ms`）？**
   - `asterix-lsm` 在 macOS 上对每一条单操作事务都显式调用 `File::sync_data()`（对应 macOS 严格落盘屏障 ~4.0 ms，因此 `50,000 × 4.0 ms = 200 s` 几乎完全由物理磁盘屏障主导）；而 DuckDB 在 macOS 默认配置下使用较轻量的 WAL 提交路径（`checkpoint_threshold` 内非全量 `F_FULLFSYNC` 屏障），因此单条提交耗时仅 `0.47 ms`。在启用多线程并发 Group Commit 或 1k 微批摊平 `fsync` 后，LSM 的真实写性能优势便瞬间释放。

---

## 5. 坦诚的局限与下一步演进

保持科研报告的客观底色，以下几个差距依然清晰可见：
1. **`JQ1`（`10.99 ms` vs DuckDB `3.59 ms`）**：DuckDB 在原生 `Dictionary` 向量上可直接按字典 ID 做紧凑数组累加，而目前 `BlueskyColumnarScanExec` 仍将 943k 条带字典展开为标准 Arrow `StringArray` 喂给 DataFusion（光 DataFusion `AggregateExec` 算字符串哈希就花去 `5.25 ms`）。若直接输出 Arrow `DictionaryArray<Int32Type, Utf8>`，预计 `JQ1` 可进一步逼近 `~5 ms`。
2. **`JQ6-json`（`35.6 ms` vs DuckDB ART `26.7 ms`）**：虽然流式解析器把 UDF 从 `109 ms` 砍到了 `23.6 ms`，但仍比 DuckDB 向量化 JSON 提取慢 ~9 ms；引入 SIMD 字节扫描（如 `memchr` / NEON 快速跳过非引号字符）或 Compaction 期热门 JSON 路径自动列化（Shredding）可反超。
3. **测试环境透明度**：本次 HTAP 串行运行于 Apple M5（AC 供电，启动前空闲 CPU 76.3%–82.5%），对比的 v1 与 DuckDB 2.0.1 基线复用自同机同日早前的串行运行记录（详见 [jsonbench-htap-raw-report.md](jsonbench-htap-raw-report.md)）。所有核心数量级改进（15×–63×）与跨引擎 I/O 字节差异均具有完全确定性。

---

## 6. 一键复现命令

```bash
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH"

# 1. 运行全工作区测试（含 4 项新增 HTAP 反水测试与真实子进程崩溃恢复测试）及严格 Clippy 检查
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 2. 编译 release 并运行 Bluesky 1M HTAP 基准（single + 1k microbatch，复用 bench-data/jsonbench-run）
cargo build --release -p lsm-jsonbench
target/release/lsm-jsonbench run-htap bench-data/jsonbench-run

# 3. 执行 943,687 行逐字段等价校验、生成三方对比 CSV 与原始报告，并重绘 Fig 12–14（300 DPI）
python3 -B scripts/report_jsonbench_htap.py bench-data/jsonbench-run
uv run --with matplotlib --with numpy scripts/plot_htap_figures.py
```
