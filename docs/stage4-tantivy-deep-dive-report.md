# Stage 4.5 深度实证报告：AsterixDB 风格 HTAP LSM（`asterix-lsm`）vs. `Tantivy 0.27.0` 全链路真实对决

> **实验主题**：正面回答一个数据库与搜索引擎架构领域最本质的问题——**把倒排索引原生做到 AsterixDB 风格多树 HTAP LSM（WAL + `MutableBitmap` + PAX 列式条带 + Zone Map + 3-Tier `.inv` Sidecar）里，对比 Rust 生态最顶尖的 Lucene 派原生搜索引擎 `Tantivy 0.27.0`（不可变多段 + 无 WAL + SIMD Bitpacking + 16 KiB LZ4 DocStore + Fast Fields），在真实 100 万 Bluesky 流式写入、5 万次历史改删、单笔持久化事务、全量落盘体积与 6 组冷/热全文查询上，真实效率边界究竟在哪里？**
>
> **严苛公平性原则**：`Tantivy 0.27.0` **全力出战、绝不削弱**——逐字节对齐 ASCII 小写 `[a-z0-9]{2,64}` 分词器、关闭无关的词频位置与打分 Norm（`IndexRecordOption::Basic`）、启用 `time_us` Fast Field 加速范围过滤、使用原生 `Count` Collector 与按物理 `doc_id` 顺序读取 DocStore，同时评测**自然多段状态（`Tantivy-MultiSeg`，13 段）**与**全量 Force-Merge 峰值上限（`Tantivy-1Seg`，1 段）**。同时 `asterix-lsm` 既跑 **Direct Rust API**（剥离 DataFusion SQL 解析层，与 Tantivy `Searcher` 引擎对引擎裸跑），也跑 **DataFusion SQL**（端到端 SQL 成本透明化）。所有 4 套落盘快照逐行核对 **943,687 条存活记录**（主键、时间戳、完整 `raw_json` 100% 字节一致），全部 6 条执行路径在 `FTQ0`–`FTQ5` 上实现**精确行数、精确 Unicode 字符总长和与排序主键列表 100% 零误差一致**。
>
> **可复现产物**：
> - 实验规约：[SPEC-STAGE4-TANTIVY.md](../SPEC-STAGE4-TANTIVY.md)
> - 独立压测 Crate：[crates/lsm-tantivy-bench](../crates/lsm-tantivy-bench)（`tantivy 0.27.0` 仅引入此 Crate，`lsm-engine` 保持零搜索框架与零 Arrow/DataFusion 依赖）
> - 原始环境记录、全表与复现脚本：[docs/stage4-tantivy-raw-report.md](stage4-tantivy-raw-report.md)
> - 结构化 CSV：[stage4-tantivy-ingest.csv](stage4-tantivy-ingest.csv) · [stage4-tantivy-footprint.csv](stage4-tantivy-footprint.csv) · [stage4-tantivy-queries.csv](stage4-tantivy-queries.csv)（432 组计时采样）
> - 图表复现脚本：[scripts/plot_stage4_tantivy_figures.py](../scripts/plot_stage4_tantivy_figures.py)

---

## 0. 执行摘要（Executive Summary）

本次对决在 Apple M5（macOS 26.5.1，APFS NVMe SSD，`rustc 1.100.1`，`DataFusion 56.0.0`，`Tantivy 0.27.0`）上严格单线程（`Executor::single_thread()` vs `target_partitions = 1`）完成，48 项工作区测试（含 2 项新增跨引擎分词器与改删一致性验证）与 Clippy `-D warnings` 全部通过。实证揭示了**五条深刻且极具反直觉价值的架构边界**：

1. **写入与持久化改删呈现完美“剪刀差反转”：批量回放 Tantivy 快 `10.7×`，在线持久化改删 `asterix-lsm` 反杀 `4.95×–18.7×`！（Fig 22）**
   - **100 万原生事件批量回放（1 次最终提交）**：`Tantivy` 仅需 **`2.852 s`（`350,653 events/s`）**，比 `asterix-lsm BlockFst`（`30.498 s` / `32,789 events/s`）快 **`10.69×`**——Tantivy 无需 WAL、无需维护 `pki` / `secondary_did` 三棵 OLTP 树，直接在 64 MiB 内存缓冲内完成批量构段与 LZ4 压缩落盘。
   - **5 万次历史改删微批（`1,000 ops/commit`，50 次持久化提交）**：**`asterix-lsm` 立刻反杀 `4.95×` 在线吞吐（`2.09×` 稳态吞吐）**——`asterix-lsm` 在线 WAL 确认吞吐 **`35,553 ops/s`（`P50 24.1 ms / P99 81.8 ms`**，含后台 drain 稳态 `15,051 ops/s`），而 `Tantivy` 跌至 **`7,186 ops/s`（`P50 136.0 ms / P99 182.9 ms`）**，`asterix-lsm` 的 P50 延迟低 **`5.6×`**。
   - **250 次单笔持久化提交（`1 op/commit`，在 95.6 万行稳态库上逐笔改删）**：**`asterix-lsm` 碾压 Tantivy `18.7×` 在线吞吐（`13.10×` 稳态吞吐）**——`asterix-lsm` 仅需 1 次 APFS WAL `sync_data()` + 原子 `MutableBitmap` 置位，达到 **`238.0 ops/s` 在线（`P50 4.03 ms / P99 7.19 ms`）**；而 Tantivy **没有 WAL**，每次持久化提交必须刷出新段、更新删除位图并原子替换 `meta.json`，暴跌至 **`12.7 ops/s`（`P50 84.11 ms / P99 135.49 ms`）**，单笔 P50 延迟高出 **`20.9×`**！

2. **纯词项计数查询（Count-Only）：Tantivy 靠极少段数 + `doc_freq` 捷径做到 `0.3 µs`，但 `FTQ5` 时间窗过滤被 `asterix-lsm` 暴打 `13.0×`！（Fig 23a）**
   - **`FTQ0`–`FTQ4`（纯词项/布尔计数）**：`Tantivy-1Seg` 凭借 1 个零删除段 + FST 词典直接读取 `doc_freq` 的 $O(1)$ 捷径，把 `FTQ0`–`FTQ3` 压进 **`0.25–0.29 µs`（`0.0003 ms`）**，`FTQ4`（`edit AND 100`）仅 **`5.8 µs`**；`Tantivy-MultiSeg`（13 段）亦仅 `1.1–18.6 µs`。而 `asterix-lsm DirectFst Rust` 需跨 84 个 SSTable 查词并做 `MutableBitmap` 过滤，耗时 `12.5–332 µs`（仍有极高绝对速度，但段数风扇 84 vs 1/13 决定了量级差异）。
   - **`FTQ5`（`(000 OR 100) AND time_us >= T1-30s`，209 行）出现惊人逆转**：**`asterix-lsm DirectFst Rust` 仅 `0.0644 ms`（`64.4 µs`）**、`BlockFst Rust` 仅 **`0.1157 ms`**，分别反超 `Tantivy-MultiSeg`（`0.2893 ms`）**`4.49×`**，更暴打 `Tantivy-1Seg`（`0.8383 ms`）高达 **`13.02×`**！**Force-Merge 成单段反而让 Tantivy 在时间范围联合查询上变慢 `2.9×`**——因为单段丢失了段级时间裁剪能力，不得不在 94.3 万文档的 Fast Field 上跑 `RangeQuery`，而 `asterix-lsm` 用 SSTable Zone Map 一刀剪掉 **47/84 个组件**，只对剩余组件里命中的约 209 条倒排记录验证 `time_us`！

3. **载荷回表聚合（`AVG(LENGTH(raw_json))`）：低扇出 Tantivy 赢 `10×–38×`，但 35,195 行高扇出 `FTQ3` 被 `asterix-lsm` 暖缓存翻盘！（Fig 23b）**
   - **低扇出回表（`FTQ1`/`FTQ2`/`FTQ4`/`FTQ5`，2–209 行）**：`Tantivy-MultiSeg`（`0.0032 / 0.130 / 0.095 / 0.558 ms`）大幅领先 `asterix-lsm`（`0.077 / 3.85 / 2.88 / 2.90 ms`，**快 `10×–38×`**）。根因有二：一是 Tantivy 的 16 KiB LZ4 DocStore 块读放大远小于 `asterix-lsm` 跨 84 个 SSTable 离散拉取 32 KiB 未压缩 PAX 子页（`FTQ2` 读 151 个 32 KiB 页共 `5.03 MB`）；二是发现一个极有趣的引擎细节——**`Tantivy-MultiSeg` 暖查询竟然比 `Tantivy-1Seg` 快 `2.7×–4.3×`**，因为 Tantivy 默认缓存是“**每段 100 个解码块**”，13 个段天然拥有 `1,300` 块解码缓存，而 `1Seg` 只有 `100` 块！
   - **高扇出回表（`FTQ3`，35,195 行 = `28.5 MB` 原始 JSON）出现第二次反转**：暖缓存下 **`asterix-lsm BlockFst Rust` 以 `17.41 ms` 夺冠**（`DirectFst Rust` `18.69 ms`），击败 `Tantivy-MultiSeg`（`20.11 ms`）与 `Tantivy-1Seg`（`24.26 ms`，**反超 `1.39×`**）！当命中行数撑爆 Tantivy 每段 100 块的 DocStore 缓存后，Tantivy 必须承受 **LZ4 解压 + 二进制 `Document` 逐字段反序列化** 的 CPU 税，而 `asterix-lsm` 256 MiB 块缓存直接零解压流式扫描 PAX `raw_json` UTF-8 字节切片！

4. **落盘体积对比：LZ4 DocStore 让 Tantivy 总盘小 `2.66×`，但透明拆解揭示 Tantivy 为 `delete_term(pk)` 付出 `32–41 MB` 词典代价（Fig 24a）**
   - **整库体积**：`Tantivy-1Seg` **`280.4 MB`**（`236.7 MB` LZ4 `.store`）/ `Tantivy-MultiSeg` `314.5 MB`（保留 60,587 条待回收死文档）vs `asterix-lsm BlockFst` `745.0 MB`（`621.7 MB` 未压缩 PAX `.sst` + `54.5 MB` `pki` + `61.4 MB` `secondary_did`）。Tantivy 整库小 **`2.66×`**，主要归功于 LZ4 压缩和无 OLTP 辅助索引树。
   - **倒排子系统诚实拆解**：`asterix-lsm BlockFst` 纯正文 `.inv` 仅 **`7.04 MB`**（`51.9 KB` FST + `4.34 MB` DCT + `2.64 MB` PST）；`Tantivy-MultiSeg` 的 `.term + .idx` 共 **`49.70 MB`**（`1Seg` `39.82 MB`）。必须客观指出：Tantivy 的 `.term`（`32.0–40.9 MB`）之所以大，是因为它同时索引了全部 **943,687 个高基数唯一主键 `pk` 字符串**（Tantivy 没有独立主键索引树，必须把 `pk` 建进倒排词典才能支持 `delete_term(pk)` 更新/删除！）以及 `time_us`，而 `asterix-lsm` 把 `pk` 存在 LSM 主键与 `54.5 MB` `pki` 树中——这是两种架构在“主键定位成本放在哪里”上的根本权衡。

5. **剥离 DataFusion SQL 解析底噪（`~0.10–0.15 ms`）的必要性（Fig 24b）**
   - 对比 `DirectFst Rust` 与 `DirectFst SQL` 可见：在 `12.5–13.1 µs` 的微秒级查询（`FTQ0`/`FTQ1`）上，DataFusion 单次 SQL 解析/逻辑优化/物理计划构建引入了 **`~0.10–0.15 ms` 的固定底噪（`8.5×–9.1×` 放大）**。因此在引擎级对标中同时提供 Direct Rust API 与 DataFusion SQL 两条曲线，才能把“存储检索内核效率”与“SQL 优化器开销” cleanly 拆解开。

---

## 1. 实验公平性设计：为什么这是一次真正 Apples-to-Apples 的对决

过去大量“数据库 vs 搜索引擎”评测存在三大失真：用不同分词器、把 SQL 优化器开销错算到存储引擎头上、或只测单次批量灌数/只测冷静态查询。我们在 [SPEC-STAGE4-TANTIVY.md](../SPEC-STAGE4-TANTIVY.md) 中把所有偏差源逐一封死：

| 维度 | `asterix-lsm`（PAX + `MutableBitmap` + 3-Tier `.inv`） | `Tantivy 0.27.0`（`MultiSeg` & `1Seg`） | 公平性保证 |
| :--- | :--- | :--- | :--- |
| **数据集与存活集** | Bluesky 1M 原生事件 + 5 万次历史改删 -> **943,687 存活行** | 完全同一份缓存 CSV 输入 -> **943,687 存活行** | 落盘后全量扫描核对 `pk` / `time_us` / `raw_json` 字节一致 |
| **分词器** | `lsm-jsonbench` 流式 ASCII `[a-z0-9]{2,64}` 小写分词 | 注册自定义 `Tokenizer` 直接调用同一分词函数 | 独立单元测试 `tantivy_tokenizer_matches_asterix_lsm_verbatim` 验证 |
| **索引字段配置** | `primary` PAX + `pki` + `secondary_did` + `.inv`（`Hybrid3Tier`） | `text`（`Basic`，无位置/无打分 Norm）、`pk`（`STRING\|STORED`）、`time_us`（`INDEXED\|FAST`）、`raw_json`（`STORED` 16 KiB LZ4） | Tantivy 不背负任何多余 TF-IDF/位置开销 |
| **并发模型** | Direct Rust API 单线程 / DataFusion `target_partitions=1` | `Executor::single_thread()` | 严格 `1 vs 1` 单核对比 |
| **段形态覆盖** | 84 个 PAX SSTable（含 5 万次改删后自然 Compaction 形态） | 同时测 **`MultiSeg`（13 段，自然态）**与 **`1Seg`（强制合并峰值态）** | 既测真实在线形态，也测 Tantivy 理论极限 |
| **一致性校验** | 全部 6 查询比对行数、精确 `LENGTH(raw_json)` 整数和、排序 `pk` 列表 | 同上（独立于计时循环之外执行，确保计时不额外物化主键） | 432 组计时采样 100% 精确一致 |

---

## 2. 写入与持久化改删：WAL + `MutableBitmap` vs. 无 WAL 段提交的完美反转

![Figure 22: Bluesky 1M Ingestion and Durable Online Mutation Showdown](figures/fig22_tantivy_ingest_and_mutations.png)

完整测量数据来自 [stage4-tantivy-ingest.csv](stage4-tantivy-ingest.csv)：

| 引擎 | 阶段 | 操作量 | 每次提交批大小 | 提交次数 | 在线/回放耗时 (ms) | 尾部 Drain (ms) | 总稳态耗时 (ms) | 稳态吞吐 (ops/s) | 在线吞吐 (ops/s) | 提交 P50 (ms) | 提交 P99 (ms) | 最终组件/段数 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `asterix-lsm BlockFst` | `native` | 1,000,000 | 1,000,000 | 1 | 29,773.4 | 725.0 | 30,498.3 | 32,789 | — | — | — | 78 SST |
| **`Tantivy-MultiSeg`** | `native` | 1,000,000 | 1,000,000 | 1 | **2,327.3** | **524.5** | **2,851.8** | **350,653** | — | — | — | 5 Seg |
| **`asterix-lsm BlockFst`** | `microbatch` | 50,000 | 1,000 | 50 | **1,406.3** | 1,915.7 | **3,322.0** | **15,051** | **35,553** | **24.12** | **81.79** | 84 SST |
| `Tantivy-MultiSeg` | `microbatch` | 50,000 | 1,000 | 50 | 6,958.4 | 0.5 | 6,958.9 | 7,185 | 7,186 | 136.01 | 182.90 | 13 Seg |
| **`asterix-lsm BlockFst`** | `single-op` | 250 | 1 | 250 | **1,050.6** | 450.6 | **1,501.2** | **166.5** | **238.0** | **4.03** | **7.19** | 79 SST |
| `Tantivy-MultiSeg` | `single-op` | 250 | 1 | 250 | 19,617.6 | 45.6 | 19,663.2 | 12.7 | 12.7 | 84.11 | 135.49 | 7 Seg |

### 架构机制深度剖析

为什么同样都是基于“内存缓冲 -> 不可变有序段 -> 后台合并”的 LSM 家族思想，两套系统会在批量灌数和在线改删上出现 **超过两个数量级（`10.7×` 反向翻转为 `18.7×`）的剧烈反转**？

1. **批量灌数（`Tantivy` 赢 `10.69×`）：无 WAL、无主键排序三树维护、单轮内存批构段**
   - Tantivy 的 `IndexWriter` 面向的是“离线/准实时批建索引”：给它 64 MiB 内存缓冲，它不写 WAL、不对主键全局排序建 B-tree/LSM 点查结构，也不维护 `pki` 与 `secondary_did` 辅助索引树；文档直接流式追加进 LZ4 压缩缓冲，词项进局部哈希 Arena，攒满或 `commit()` 时一次性排序写出仅 **5 个大段**，总计 `2.85 s`。
   - `asterix-lsm` 是一个通用事务型 HTAP 数据库：即便关闭每行 `fsync`，它仍要对每条记录写入权威 WAL、把按键排序写入 3 棵 LSM 树（`primary` PAX + `pki` + `secondary_did`）、触发 78 个 SSTable 的多次 Flush/Compaction（且每次 Flush/Compaction 都要重组 PAX 列式子页并构建 `.inv`），因此耗时 `30.50 s`。

2. **在线持久化改删（`asterix-lsm` 反杀 `4.95×` 微批 / `18.7×` 单笔，P50 延迟低 `20.9×`）：WAL + `MutableBitmap` 的 OLTP 护城河**
   - **Tantivy 架构的阿喀琉斯之踵是“没有 WAL”**：在 Lucene/Tantivy 范式中，**“持久化（Durability）”与“刷盘建段（Segment Flush + `meta.json` 原子提交）”是强绑定的**。即便你只修改 1 条文档，调用 `writer.commit()` 也必须关闭当前内存索引、序列化写出新段的全套文件（`.term`/`.idx`/`.store`/`.fast`/`.fieldnorm`）、遍历已有段解析 `delete_term(pk)` 并写出新 `.del` 位图、最后 `fsync` 多个文件与 `meta.json`——在 APFS SSD 上每次提交平均耗掉 **`84.1 ms`（P99 `135.5 ms`）**，吞吐被锁死在 **`12.7 ops/s`**！
   - **`asterix-lsm` 将“持久化”与“刷盘构段”彻底解耦**：1 笔单条改删只需向权威 WAL 追加 1 帧并执行 **1 次 `sync_data()`（APFS 硬件底噪 `~3–4 ms`）**，在内存中写入 MemTable 并通过 `pki` 定位旧记录后对目标 SSTable 的 **`MutableBitmap` 做一次无锁原子 `0 -> 1` 置位**即可立刻返回成功（`P50 4.03 ms / P99 7.19 ms`）。在 1,000 条微批 Group Commit 下，WAL 均摊到每条仅几十微秒，在线吞吐直冲 **`35,553 ops/s`（比 Tantivy 快 `4.95×`）**！

> **工程启示**：这也是为什么工业界几乎从不把裸 Tantivy/Lucene 当作 **System-of-Record 主库**（Elasticsearch/Quickwit 必须在前面再套一层 Translog/Kafka 或对象存储 WAL 才能提供单条写持久化），而 AsterixDB/LSM-HTAP 架构天然原生具备单条低延迟 ACID 持久化能力。

---

## 3. 全文查询延迟对决：纯计数 vs. 混合时间窗 vs. 载荷回表

![Figure 23: Bluesky 1M Query Latency Showdown — Count-Only vs Payload Aggregation](figures/fig23_tantivy_count_and_payload_queries.png)

下表列出全部 6 条执行路径在 `FTQ0`–`FTQ5` 上的**冷 / 热中位延迟（ms）**（原始 432 组采样见 [stage4-tantivy-queries.csv](stage4-tantivy-queries.csv)）：

### 3.1 纯计数查询（Count-Only，零 `raw_json` 载荷读取）

| 查询 | 谓词与精确命中行数 | `DirectFst Rust` | `BlockFst Rust` | `DirectFst SQL` | `BlockFst SQL` | `Tantivy-MultiSeg` (13 seg) | `Tantivy-1Seg` (1 seg) | 暖查询胜者与关键倍差 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **FTQ0** | `zznotfound99999` (`0` 行) | `0.0568 / 0.0125` | `0.1342 / 0.1526` | `0.1332 / 0.1140` | `0.2553 / 0.2382` | `0.0217 / 0.0011` | **`0.0026 / 0.0003`** | **Tantivy-1Seg**（`0.25 µs`） |
| **FTQ1** | `00056` (`2` 行，内联) | `0.0133 / 0.0131` | `0.0450 / 0.0497` | `0.1178 / 0.1116` | `0.1547 / 0.1459` | `0.0214 / 0.0016` | **`0.0026 / 0.0003`** | **Tantivy-1Seg**（`0.29 µs`） |
| **FTQ2** | `000` (`164` 行，FOR-Delta) | `0.0668 / 0.0474` | `0.0707 / 0.0712` | `0.1821 / 0.1791` | `0.2367 / 0.2406` | `0.0219 / 0.0023` | **`0.0020 / 0.0003`** | **Tantivy-1Seg**（`0.25 µs`） |
| **FTQ3** | `edit` (`35,195` 行，Roaring) | `0.3791 / 0.3320` | `0.4567 / 0.4748` | `0.5713 / 0.5215` | `0.7618 / 0.8029` | `0.0440 / 0.0127` | **`0.0032 / 0.0003`** | **Tantivy-1Seg**（`0.29 µs`） |
| **FTQ4** | `edit AND 100` (`134` 行) | `0.1653 / 0.1655` | `0.4124 / 0.4682` | `0.3638 / 0.2988` | `1.1087 / 0.8166` | `0.0939 / 0.0186` | **`0.0145 / 0.0058`** | **Tantivy-1Seg**（`5.8 µs`） |
| **FTQ5** | `(000 OR 100) AND time_us>=T1-30s` (`209` 行) | **`0.3624 / 0.0644`** | **`0.3050 / 0.1157`** | `0.4196 / 0.2040` | `0.5861 / 0.3397` | `0.3678 / 0.2893` | `0.9375 / 0.8383` | **`asterix-lsm DirectFst` 反杀 `4.49×`（vs MultiSeg）/ `13.02×`（vs 1Seg）！** |

### 3.2 载荷回表聚合查询（`AVG(LENGTH(raw_json))`）

| 查询 | 命中行数与 JSON 总量 | `DirectFst Rust` | `BlockFst Rust` | `DirectFst SQL` | `BlockFst SQL` | `Tantivy-MultiSeg` (13 seg) | `Tantivy-1Seg` (1 seg) | 暖查询胜者与关键倍差 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **FTQ0** | `0` 行 (`0 B`) | `0.0103 / 0.0101` | `0.1130 / 0.1135` | `0.1709 / 0.1614` | `0.2653 / 0.2619` | `0.0186 / 0.0010` | **`0.0028 / 0.0003`** | **Tantivy-1Seg** |
| **FTQ1** | `2` 行 (`1.9 KB`) | `0.3100 / 0.0773` | `0.2680 / 0.1028` | `0.7555 / 0.4812` | `0.4158 / 0.2563` | `0.0307 / 0.0032` | **`0.0119 / 0.0020`** | **Tantivy-1Seg**（快 `38.7×`） |
| **FTQ2** | `164` 行 (`147 KB`) | `19.1453 / 5.2747` | `14.6498 / 3.8507` | `17.3384 / 4.4946` | `15.9471 / 4.6779` | **`0.7297 / 0.1295`** | `0.7873 / 0.5513` | **Tantivy-MultiSeg**（快 `29.7×`） |
| **FTQ3** | **`35,195` 行 (`28.5 MB`)** | **`30.0055 / 18.6914`** | **`27.4543 / 17.4093`** | `32.0965 / 20.6182` | `30.3713 / 20.4882` | `22.3668 / 20.1097` | `25.6173 / 24.2583` | **`asterix-lsm BlockFst` 暖翻盘 `1.16×`（vs MultiSeg）/ `1.39×`（vs 1Seg）！** |
| **FTQ4** | `134` 行 (`116 KB`) | `10.4325 / 2.8794` | `11.0817 / 3.5275` | `11.4872 / 3.5117` | `11.5032 / 3.5643` | **`0.5520 / 0.0948`** | `0.4779 / 0.3720` | **Tantivy-MultiSeg**（快 `30.4×`） |
| **FTQ5** | `209` 行 (`181 KB`) | `12.0122 / 2.9026` | `12.2914 / 2.9973` | `12.7239 / 3.5460` | `12.7889 / 3.9673` | **`1.3079 / 0.5580`** | `1.6805 / 1.5252` | **Tantivy-MultiSeg**（快 `5.2×`） |

### 三大核心查询发现拆解

1. **为什么 `Tantivy-1Seg` 在 `FTQ0`–`FTQ4` 纯计数上快到 `0.3–5.8 µs`？**
   - **段数扇出（Segment Fanout）的物理定律**：Partitioned Leveling LSM 为控制 Compaction 写放大，将 620 MB 数据切成了 **84 个 SSTable**；而 Tantivy 的 LogMergePolicy 倾向大段合并（`MultiSeg` 仅 13 段，`1Seg` 仅 1 段）。即便 `DirectFst` 单次 FST 查词仅 `90 ns`，查 84 个 SSTable 加上每个 SSTable 的 `MutableBitmap` 存活位图校验至少也要 `12–13 µs`；而 `Tantivy-1Seg` 只查 **1 个零删除段**，且 `TermWeight::count()` 在该段无 `.del` 位图时**压根不解码倒排表，直接返回 FST 词典头里存的 `doc_freq`**，所以哪怕 `FTQ3` 有 35,195 条命中也只花 **`0.29 µs`（290 纳秒）**！
   - `FTQ4`（`edit AND 100`）不能走 `doc_freq` 捷径，但 `Tantivy-1Seg` 只需对 1 个段做一次 SIMD bitpacking 交集（`5.8 µs`），而 `asterix-lsm` 要在 84 个 SSTable 上分别做交集（`165.5 µs`）。

2. **为什么 `FTQ5`（全文 `OR` + 时间范围 `time_us >= T1-30s`）竟然让 `asterix-lsm` 暴打 `Tantivy-1Seg` `13.02×`？**
   - 这是整场实验**最具洞察力的反转**：在 `FTQ5` 中，查询要求 `(has_token('000') OR has_token('100')) AND time_us >= T1-30s`。
   - **`asterix-lsm` 的双层剪枝完美协同**：第一步，LSM 组件级 **Zone Map（`[min_time_us, max_time_us]`）** 直接一刀剪掉 **47/84 个完全早于时间窗口的 SSTable**；第二步，对剩余组件，先查 `.inv` 得到极小候选集（总共仅几百个 `doc_id`），再对这些精确 `doc_id` 按需验证 PAX 的 `time_us` 列——总计仅 **`64.4 µs`**（甚至连 `BlockFst` 也仅 **`115.7 µs`**）！
   - **Tantivy 的 `RangeQuery` 陷阱与“Force-Merge 反而变慢 2.9×”的真相**：Tantivy 的 `BooleanQuery(Must(OR), Must(RangeQuery(time_us)))` 需要为 `RangeQuery` 构建基于列式 Fast Field 的 `RangeDocSet` 迭代器，并通过 `seek()` 推进对齐。在 `Tantivy-MultiSeg`（13 段）下，较老段还能靠段级 Fast Field min/max 跳过部分段（`289.3 µs`）；一旦你执行 **Force-Merge 合并成 `Tantivy-1Seg`**，所有 94.3 万条记录的时间戳混进同一个巨型段里，**段级时间边界彻底丧失**，Fast Field 范围迭代器被迫在整个 94.3 万文档空间内执行全段 `RangeQuery` 推进，延迟暴涨 **`2.90×`** 到 **`838.3 µs`**——反而被 `asterix-lsm DirectFst` 反杀 **`13.02×`**！

3. **为什么载荷回表在低扇出（`FTQ1/2/4/5`）和大扇出（`FTQ3`）上出现“二次翻盘”，而且 `Tantivy-MultiSeg` 暖查询竟然比 `Tantivy-1Seg` 更快？**
   - **低扇出回表（Tantivy 赢 `10×–38×`）**：当命中文档稀疏分布在 84 个 SSTable 上时（如 `FTQ2` 164 行分散在几十个 SSTable 里），`asterix-lsm` 必须按 32 KiB PAX 子页粒度加载未压缩的 `raw_json`（约 `5.03 MB`），冷读成本 `14.6–19.1 ms`，暖缓存仍有较大拷贝/索引开销（`3.85–5.27 ms`）。相比之下，Tantivy 的 DocStore 使用 **16 KiB LZ4 压缩块**（磁盘上仅 ~4 KB/块），冷读 I/O 显著更小（`0.73 ms`），且命中行天然集中在少数块内。
   - **揭秘反直觉现象：`Tantivy-MultiSeg` 暖回表比 `Tantivy-1Seg` 快 `2.7×–4.3×`（如 `FTQ2`: `0.130 ms` vs `0.551 ms`，`FTQ4`: `0.095 ms` vs `0.372 ms`）**！原因藏在 Tantivy 的 DocStore LRU 缓存设计里：Tantivy 默认配置是 **`100` 个解码块 / 每个 Segment Reader**。`Tantivy-MultiSeg` 有 13 个段，因此总计坐拥 **`1,300` 块（~20 MB）** 解码缓存，可以把 `FTQ2`/`FTQ4`/`FTQ5` 涉及的全部块全部锁在缓存里；而 `Tantivy-1Seg` 只有一个段，只有 **`100` 块（~1.6 MB）** 缓存，134–209 条随机分散的文档立刻打穿 100 块缓存上限，被迫每次暖查询重复执行 LZ4 解压！
   - **35,195 行高扇出 `FTQ3` 暖翻盘（`asterix-lsm` `17.41 ms` vs `Tantivy-MultiSeg` `20.11 ms` / `Tantivy-1Seg` `24.26 ms`）**：一旦结果集膨胀到 35,195 行（`28.5 MB` JSON），**哪怕 13 段的 `1,300` 块 DocStore 缓存也被彻底打穿**！Tantivy 此时不得不对近乎全库覆盖的 LZ4 块执行 **实时 LZ4 解压 + 二进制 `Document` 多字段反序列化**；而 `asterix-lsm` 的 256 MiB 块缓存完整兜住了热 PAX 子页，**零解压、零反序列化、直接零拷贝遍历连续 UTF-8 `raw_json` 字节切片**，在纯扫描吞吐战中以 **`1.39×`** 的优势漂亮翻盘 `Tantivy-1Seg`！

---

## 4. 落盘体积解剖与 DataFusion SQL 底噪剥离

![Figure 24: Settled Disk Footprint Anatomy and SQL Execution Layer Overhead Isolation](figures/fig24_tantivy_footprint_and_architecture.png)

### 4.1 落盘体积透明对比（5 万次历史改删后，943,687 存活行）

完整数据见 [stage4-tantivy-footprint.csv](stage4-tantivy-footprint.csv)：

| 组成模块 | `asterix-lsm BlockFst` | `asterix-lsm DirectFst` | `Tantivy-MultiSeg` (13 seg) | `Tantivy-1Seg` (1 seg) |
| :--- | ---: | ---: | ---: | ---: |
| **整库总字节数** | `745.02 MB` | `745.97 MB` | `314.50 MB` | **`280.38 MB`** (`2.66×` 更小) |
| 主数据存储（PAX `.sst` vs LZ4 `.store`） | `621.74 MB`（未压缩） | `621.74 MB`（未压缩） | `260.54 MB`（LZ4） | **`236.68 MB`**（LZ4） |
| **倒排索引子系统** | **`7.04 MB`**（纯正文） | **`8.00 MB`**（纯正文） | `49.70 MB`（含 PK + `time_us`） | `39.82 MB`（含 PK + `time_us`） |
| └ 词典部分（FST+DCT vs `.term`） | `51.9 KB` + `4.34 MB` | `5.36 MB` + `0` | `40.91 MB` | `32.00 MB` |
| └ 倒排表部分（PST vs `.idx+.pos`） | **`2.64 MB`** | **`2.64 MB`** | `8.80 MB` | `7.82 MB` |
| OLTP 辅助树（`pki` + `secondary_did`） | `54.51 + 61.40 MB` | `54.51 + 61.40 MB` | `0` | `0` |
| 元数据/位图/Fast/FieldNorm | `0.23 MB`（`.bmap` `130 KB`） | `0.23 MB` | `4.26 MB`（`.fast` `2.1M`, `.fieldnorm` `2.0M`, `.del` `123 KB`） | `3.89 MB`（`.del` `0 B`） |
| 段内残留已删死文档数 | —（`.bmap` 位图标记） | — | `60,587` 条 | `0` 条（Force-Merge 耗时 **`2,975 ms`**） |

这里有两条非常重要的客观洞察：
1. **`asterix-lsm` 整库更大的两大明确原因**：（a）我们的 PAX `.sst` 尚未开启块级 LZ4/Zstd 压缩（这是 `621.7 MB` vs `236.7 MB` 的主因，未来给 PAX `raw_json` 列加上轻量 LZ4 即可立刻省下 `~380 MB`）；（b）`asterix-lsm` 额外维护了 `54.5 MB` 的 `pki` 主键索引树与 `61.4 MB` 的 `secondary_did` 二级索引树（用于支持 `JQ3`/`JQ4` 亚毫秒点查与 `O(1)` 主键更新定位）。
2. **Tantivy 倒排体积看似大（`39.8–49.7 MB` vs `7.0–8.0 MB`），但必须算清“主键账”**：Tantivy 没有独立主键 LSM 树，为了让 `delete_term(pk)` 能工作，它必须把 **943,687 个全局唯一的 AT-URI 主键字符串全部塞进 `.term` FST 词典**（外加 `time_us` 的索引项）。换句话说，Tantivy 是用 `~32–40 MB` 的 `.term` 词典替代了 `asterix-lsm` 的 `54.5 MB` `pki` 树！而仅看正文倒排压缩本身，`asterix-lsm` 的 3-Tier 混合编码把全库 84 个 SSTable 的正文 `.inv` 压缩到了 **`7.04 MB`**（且常驻 FST 仅 **`51.9 KB`**），表现极其扎实。

### 4.2 剥离 DataFusion SQL 的固定规划底噪（Fig 24b）

对照 `DirectFst Rust` 与 `DirectFst SQL` 的纯计数暖延迟：
- `FTQ0`：`0.0125 ms -> 0.1140 ms`（`+0.102 ms`）
- `FTQ1`：`0.0131 ms -> 0.1116 ms`（`+0.099 ms`）
- `FTQ2`：`0.0474 ms -> 0.1791 ms`（`+0.132 ms`）
- `FTQ5`：`0.0644 ms -> 0.2040 ms`（`+0.140 ms`）

可以清晰看到：**DataFusion SQL 在微秒级点查上存在约 `0.10–0.15 ms` 的固定 SQL 解析 + 逻辑优化 + 物理计划构建底噪**。对于 `> 10 ms` 的分析查询（如 `FTQ3` 载荷聚合 `17.4 ms -> 20.5 ms`），这 0.1–3 ms 的执行框架开销可以忽略不计；但对于微秒级全文计数或高频 OLTP 点查，如果直接拿 SQL 接口去对打 Tantivy 原生 `Searcher`，就会产生高达 `8.5×–9.1×` 的虚假差距。这再次印证了同时保留 **Direct Rust API** 与 **DataFusion SQL** 两条通路的架构价值（在生产 SQL 数据库中，这类开销通常通过 Prepared Statement 计划缓存来消除）。

---

## 5. 架构选型矩阵：什么时候用 AsterixDB/HTAP LSM，什么时候用 Tantivy/Lucene？

通过这次真实 100 万数据、零水分的正面交锋，两套架构的**真实工程边界**已经再清晰不过：

| 业务场景与核心诉求 | 推荐架构 | 实证依据（本次 Bluesky 1M 数据） |
| :--- | :--- | :--- |
| **实时交易/高并发高频改删 + 强持久化主库**（System-of-Record + 顺带全文检索） | **AsterixDB / HTAP LSM（`asterix-lsm`）** | 单笔持久化快 **`18.7×`**（`4.0 ms` vs `84.1 ms` P50），1k 微批快 **`4.95×`**（`35.6k` vs `7.2k ops/s`），支持 `pki` / 二级索引 / SQL 事务一致性 |
| **时间窗 + 全文混合过滤**（日志/可观测性/社交媒体最近 $N$ 分钟检索） | **AsterixDB / HTAP LSM（`asterix-lsm`）** | `FTQ5` 计数反杀 Tantivy **`4.5×–13.0×`**（Zone Map 剪枝 + 精准 `.inv` 查词，无单段 Fast Field 全扫退化） |
| **高扇出大结果集热分析聚合**（数万行级文本统计/OLAP 扫描） | **AsterixDB / HTAP LSM（PAX 列式）** | 35k 行 `FTQ3` 暖聚合 **`17.4 ms` 击败 Tantivy `20.1–24.3 ms`**，零解压连续列扫描 |
| **高吞吐批量离线/准实时建索引**（日志/搜索集群大批量追数） | **Tantivy / Lucene 派** | 1M 批量回放快 **`10.69×`**（`350.7k` vs `32.8k events/s`），无 WAL 与多树排序负担 |
| **极致磁盘存储成本**（冷热文档压缩归档） | **Tantivy / Lucene 派**（或给 PAX 加 LZ4） | LZ4 DocStore 整库小 **`2.66×`**（`280 MB` vs `745 MB`） |
| **超高 QPS 极低延迟纯搜索 / 低扇出 Top-K 召回**（经典搜索引擎、打分排序） | **Tantivy / Lucene 派** | 纯词计数 **`0.3–18.6 µs`**，低扇出回表快 **`10×–38×`**（16 KiB 压缩块 + 极少大段） |

### 给 `asterix-lsm` 下一步演进的三条精准优化线索

本次与世界级原生搜索引擎 `Tantivy 0.27.0` 过招，直接帮我们暴露出了 `asterix-lsm` 下一步最值得落地的三个高 ROI 优化方向：
1. **PAX `raw_json` 列级 LZ4 压缩 + 16 KiB 子页 + 子页级解压态缓存**：立刻把整库体积与冷/热回表延迟同时打下来（**已在下方第 6 节 Stage 4.6 完整落地并实证翻盘！**）。
2. **SSTable 级词项 `doc_freq` 零位图快路径 + 更高组件合并阈值**：对无删除（`MutableBitmap.cardinality() == 0`）的 SSTable 直接从词典返回 `df` 跳过倒排解码，并探索在冷层合并为更大组件，把 83–84 段扇出压低至 10–15 段。
3. **Prepared Statement / 轻量物理计划缓存**：消除 DataFusion SQL 在微秒级查询上的 `~0.10–0.15 ms` 解析底噪，让 SQL 延迟无限逼近 Direct Rust API。

---

## 6. Stage 4.6 实证复仇：PAX LZ4 + `16 KiB` 子页 + 子页级解压态 `BlockCache`

针对上文第 3–4 节暴露出的磁盘体积（`745 MB`）与低扇出回表短板（`FTQ2` 冷 `14.6–19.1 ms` / 热 `3.85–5.27 ms`），我们进一步源码定位出 `pax_pages.rs` 里的隐藏瓶颈——**原先缓存粒度是整条 8 MB Stripe 的原始磁盘字节，导致低扇出冷读放大严重、且热缓存命中每次仍对全条 Stripe 重算 CRC32！**

我们在 [SPEC-STAGE4-PAX-LZ4.md](../SPEC-STAGE4-PAX-LZ4.md) 中实施了五步外科手术式升级（仅给 `lsm-engine` 引入纯 Rust 无 C 依赖的 `lz4_flex`，新增 8 项单元与损坏测试，全工作区 53 项测试 + Clippy `-D warnings` 全部通过）：
1. **`ASTRPX02` 1-Byte Codec 帧格式**（保持向后兼容读取 `ASTRPX01`）：仅压缩 `ColumnType::Bytes`（`Int64`/`DictBytes`/`PK`/`Seq` 零解压），省不到 `12.5%` 自动回退原始存储，CRC32 校验前置在压缩态（校验 CPU 省 `2.6×`）。
2. **`PAGE_BYTES` 从 `32 KiB` 降至 `16 KiB`**（与 Tantivy DocStore 对齐，Bluesky JSON 压缩后约 `~6 KiB/页`）。
3. **子页级解压态 `BlockCache`**：按 `(tree_id, table_id, page.handle.offset)` 缓存**已校验 CRC32 且已解压的 16 KiB 页**——冷读未命中时仍把相邻缺失子页合并为一次 `read_span` 顺序读盘，而**热缓存命中做到 0 I/O、0 CRC32、0 LZ4 解压**！
4. **`pax_point` 单页按需加载**：点查宽列不再加载整条 8 MB Stripe，只读命中的单个 16 KiB 压缩子页。

![Figure 25: Stage 4.6 PAX LZ4 and 16 KiB Per-Page Decoded Cache Before vs After vs Tantivy](figures/fig25_pax_lz4_before_after_tantivy.png)

### Before（PAX v1 未压缩 32 KiB）vs. After（PAX v2 LZ4 16 KiB + 子页解压缓存）vs. Tantivy 0.27.0

完整新跑数据见 [stage4-pax-lz4-raw-report.md](stage4-pax-lz4-raw-report.md)、[stage4-pax-lz4-ingest.csv](stage4-pax-lz4-ingest.csv)、[stage4-pax-lz4-footprint.csv](stage4-pax-lz4-footprint.csv) 与 [stage4-pax-lz4-queries.csv](stage4-pax-lz4-queries.csv)（943,687 存活行与 `FTQ0`–`FTQ5` 100% 精确一致）：

| 维度 / 查询 | `DirectFst` Before (v1) | **`DirectFst` After (v2 LZ4)** | `BlockFst` Before -> **After** | `Tantivy-MultiSeg` (13 seg) | `Tantivy-1Seg` (1 seg) | Stage 4.6 核心飞跃 |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **PAX `.sst` / `.store` 体积** | `621.74 MB` | **`333.24 MB`** (`-46.4%`) | `621.7 -> 333.3 MB` | `260.54 MB` | `236.68 MB` | **直省 `288.4 MB`（`-46.4%`）** |
| **整库落盘总体积** | `745.97 MB` | **`457.57 MB`** (`-38.7%`) | `745.0 -> 456.7 MB` | `314.50 MB` | `280.38 MB` | 差额基本仅剩 `115.9 MB` `pki+did` OLTP 树 |
| **1M 批量回放吞吐** | — | — | `32,789 -> 32,391 /s` (`-1.2%`) | `338,284 /s` | — | **LZ4 写入 CPU 税仅 `-1.2%`！** |
| **50k 微批在线吞吐 / P99** | — | — | `35,553 -> 34,907 /s` (`P99 81.8 -> 53.4 ms`) | `7,025 /s` (`P99 196.0 ms`) | — | 吞吐几乎无损，**写盘变少反而让 P99 降了 `-34.7%`！** |
| **250 单笔在线吞吐 / P50** | — | — | `238.0 -> 231.1 /s` (`P50 4.09 ms`) | `11.86 /s` (`P50 91.27 ms`) | — | 依然碾压 Tantivy **`19.5×` 吞吐 / `22.3×` P50** |
| **`FTQ1` 回表（冷 / 热 ms）** | `0.310 / 0.077` | **`0.0213 / 0.0139`** | `0.268/0.103 -> 0.052/0.044` | `0.0290 / 0.0031` | `0.0089 / 0.0019` | **冷快 `14.6×`（冷查反超 MultiSeg！），热快 `5.6×`** |
| **`FTQ2` 回表（冷 / 热 ms）** | `19.15 / 5.275` | **`0.820 / 0.1076`** | `14.65/3.85 -> 0.778/0.141` | `0.677 / 0.0958` | `0.580 / 0.4467` | **冷快 `23.4×`、热快 `49.0×`！热查反杀 `Tantivy-1Seg` `4.15×`，逼平 `MultiSeg`（108 vs 96 µs）！** |
| **`FTQ3` 35k 行回表（冷 / 热 ms）** | `30.01 / 18.69` | **`11.90 / 4.756`** | `27.45/17.41 -> 11.56/4.573` | `21.10 / 19.40` | `23.81 / 22.94` | **冷快 `2.5×`（冷查反杀 Tantivy `1.83×–2.06×`！），热快 `3.8×–3.9×`（热查暴打 MultiSeg `4.24×`、1Seg `5.02×`！）** |
| **`FTQ4` 回表（冷 / 热 ms）** | `10.43 / 2.879` | **`0.673 / 0.1696`** | `11.08/3.53 -> 0.875/0.365` | `0.584 / 0.0919` | `0.446 / 0.3734` | **冷快 `15.5×`、热快 `17.0×`！热查反杀 `Tantivy-1Seg` `2.20×`！** |
| **`FTQ5` 回表（冷 / 热 ms）** | `12.01 / 2.903` | **`1.033 / 0.1078`** | `12.29/3.00 -> 1.130/0.186` | `1.048 / 0.3971` | `1.616 / 1.3912` | **冷快 `11.6×`、热快 `26.9×`！冷热全线击败 `MultiSeg`（热快 `3.68×`）与 `1Seg`（热快 `12.91×`）！** |

### 为什么这套“LZ4 磁盘 + 解压态子页缓存”实现了真正的“既要又要”？

1. **冷读为什么不降反升（甚至 `FTQ3` 冷查都能从 `27.5 ms` 暴跌到 `11.56 ms`，连冷态都反杀 Tantivy `2.06×`）？**
   - 压缩后磁盘读量骤降 `-46.4%`、CRC32 校验数据量减半，且 Apple M5 单核 `lz4_flex` 解压吞吐远超磁盘/OS 页拷贝成本；加上 `FTQ3` 中 `asterix-lsm` 直接对连续 PAX `raw_json` 字节流做切片扫描，省掉了 Tantivy `Document` 逐字段二进制反序列化的 CPU 开销。
2. **热读为什么出现 `17×–49×` 的断崖提速（`FTQ3` 直接压进 `4.57 ms`，单核扫描 `28.5 MB` JSON 达 `6.2 GB/s`）？**
   - 因为我们彻底解决了 **CPU vs I/O 的经典二律背反**：磁盘和 OS Page Cache 享受 LZ4 的 `2.6×` 空间红利，而用户态 `256 MiB` `BlockCache` 按 16 KiB 粒度只存**已过 CRC32 且已解压好的 PAX 页**——于是热查询直接进入 **0 磁盘 I/O、0 CRC32 重算、0 LZ4 解压** 的纯内存零拷贝快车道，最终在 `FTQ2`/`FTQ4` 上反杀 `Tantivy-1Seg`，在 `FTQ3` 和 `FTQ5` 上更是**全面碾压 `Tantivy-MultiSeg` 与 `Tantivy-1Seg`**！

