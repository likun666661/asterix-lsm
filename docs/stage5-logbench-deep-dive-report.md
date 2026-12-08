# Stage 5 深度实证报告：746 万行真实日志全量对决（LogHub BGL 4.75M + Elastic Rally `http_logs` 2.71M）— `asterix-lsm` vs. `Tantivy 0.27.0` vs. `DuckDB 2.0.1`

> **实验主题**：把 **PAX LZ4（`ASTRPX02`）+ 16 KiB 子页级解压态 `BlockCache` + Zone Map + 三层混合倒排索引（FST + 2-bit 62-bit 内联 + FOR-Delta + Roaring）** 放进它最原生的主场——**纯追加、时间严格单调的海量系统日志与 Web 访问日志场景**，在不抽样、全量 **7,456,709 条真实日志** 上，与 **Rust 原生搜索引擎 `Tantivy 0.27.0`（纯追加精简 Schema，不含 `pk` 词典税，`MultiSeg` 与 `1Seg` 双形态）** 以及 **OLAP 列存之王 `DuckDB 2.0.1`（按时间戳顺序灌入，最优 Row Group Zone Map）** 进行严格单线程三方全链路对决！
>
> **零水分一致性验证**：全部 **7,456,709** 条归档日志（4,747,963 行 BGL + 2,708,746 行 `http_logs`）逐行校验；全部 **1,008 组计时采样**跨 **7 条执行路径**（`asterix-lsm DirectFst/BlockFst` Rust & DataFusion SQL、`Tantivy MultiSeg/1Seg`、`DuckDB 2.0.1`）与 Rust 源扫描 Oracle 在每一条查询的行数、精确整数和及分组桶上实现 **100% 零误差一致**（例如 `HTTP6` 全表汇总 `21,844,813,733` 字节逐位一致）。
>
> **可复现产物**：
> - 实验规约：[SPEC-STAGE5-LOGBENCH.md](../SPEC-STAGE5-LOGBENCH.md)
> - Rust 压测 Crate：[crates/lsm-logbench](../crates/lsm-logbench) · DuckDB 伴随脚本：[scripts/run_duckdb_logbench.py](../scripts/run_duckdb_logbench.py)
> - 原始全表与复现命令：[docs/stage5-logbench-raw-report.md](stage5-logbench-raw-report.md)
> - 结构化 CSV：[ingest](stage5-logbench-ingest.csv) · [footprint](stage5-logbench-footprint.csv) · [ablation](stage5-logbench-ablation.csv) · [queries (1,008 samples)](stage5-logbench-queries.csv)
> - 图表复现脚本：[scripts/plot_stage5_logbench_figures.py](../scripts/plot_stage5_logbench_figures.py)

---

## 0. 执行摘要（Executive Summary）

本次对决在 Apple M5（macOS 26.5.1，32 GiB RAM，APFS SSD，预热前 CPU 空闲 78.67%）上严格单线程串行完成，55 项工作区测试（含 2 项新增跨引擎日志解析/流式追加/查询一致性测试）与 Clippy `-D warnings` 全部通过。在 **745.7 万行真实日志、2,941 万条 BGL 倒排项（Bluesky 1M 的 `25×` 规模）** 上，我们得到了六条极其硬核的工业级结论：

1. **三层混合倒排在 2,941 万条真实系统日志倒排项上，`.pst` 体积直接击败 `Tantivy 0.27` 原生 `.idx`！（Fig 26a）**
   - 在 BGL 475 万行日志（`427,568` 唯一词、`29,414,997` 倒排项、跨 78 个 SSTable 共 `1,373,750` 条局部词项）上，**`83.50%`** 的局部词项（`1,147,077 / 1,373,750`）落入 62-bit 内联层（0 字节 `.pst` 读取，`DirectFst` 暖查仅 **`91–93 ns`**，比 Pure Roaring 快 **`5.4×`**）。
   - `BlockFst + Hybrid3Tier` 将整套 `.inv` 倒排从 `PureRoaring` 的 **`61.72 MB`（`16.78 b/p`）** 压至 **`26.65 MB`（`7.25 b/p`，缩水 `-56.8%` / `2.32×`）**，常驻 FST 仅 **`97.45 KB`**——与此同时，非单调内联 `doc_id` 在 2,941 万规模下把 `DirectFst` 反噬膨胀了 **`+158.9%`（`4.04 -> 10.43 MB`）**，`BlockFst` 省下 **`107×`** 常驻内存！
   - **最惊艳的对比**：`Hybrid3Tier` 的纯倒排表 `.pst` 仅 **`15.84 MB`（`4.31 bits/posting`）**，比 `Tantivy-MultiSeg` 的 `.idx`（**`16.85 MB`**）还小 **`-6.0%`**，比 `Tantivy-1Seg`（**`17.38 MB`**）小 **`-8.9%`**！

2. **单树时序追加提速 `3.3×–4.7×`，且流式持久化微批追加反杀 Tantivy `16.8×`！（Fig 26b）**
   - 卸掉 Bluesky 的 `pki` + `secondary_did` 三树包袱后，单树追加版 `asterix-lsm` 批量吞吐跃升至 **`108,266 rows/s`（BGL）** 与 **`152,642 rows/s`（`http_logs`）**（虽仍慢于无 WAL 批量构段的 Tantivy `1.05M–1.25M/s` 和无倒排的 DuckDB `6.17M–7.22M/s`）。
   - 但在 **5 万条流式日志持久化追加（`1,000 条/commit`，50 次持久化提交）** 上，**`asterix-lsm`（`235,819 rows/s` 在线，`P50 4.01 ms / P99 10.98 ms`）碾压 `Tantivy`（`14,071 rows/s`，`P50 61.98 ms / P99 126.31 ms`）高达 `16.8×` 吞吐与 `15.4×` 更低 P50 延迟！**

3. **BGL 475 万行真实 SRE 排障查询：`asterix-lsm` 在大扇出载荷回表与 7 天时间窗上全面横扫 Tantivy 与 DuckDB！（Fig 27）**
   - **`BGL3`（`errors`，34,214 行）、`BGL4`（`symbol AND bit`，35,745 行）、`BGL5`（`level='FATAL' AND machine`，28,522 行）载荷回表**：`asterix-lsm` 仅 **`1.20–2.55 ms`**（冷态 `4.65–11.43 ms`），**热查狂虐 Tantivy（`11.58–18.60 ms`）`7.0×–10.0×`（连冷态也快 `1.7×–2.6×`！）**，狂虐 DuckDB（`28.1–103.4 ms`）**`23×–52×`**！
   - **`BGL6`（近 7 天故障窗 + `error`，2,977 行）**：`asterix-lsm` 载荷回表 **`0.159 ms`**，碾压 `Tantivy-MultiSeg`（`0.646 ms`）**`4.06×`**、暴打 `Tantivy-1Seg`（`6.139 ms`）**`38.6×`**、打败 `DuckDB`（`0.901 ms`）**`5.67×`**！
   - **`BGL7`（近 7 天 `GROUP BY level` 日志监控大盘，4,832 行）**：**`asterix-lsm`（`0.112 ms` Rust / `0.159 ms` SQL）竟然三杀全场**——快过 `Tantivy-MultiSeg`（`0.184 ms`，`1.64×`）、快过 `DuckDB 2.0.1`（`0.234 ms`，`2.09×`；冷态 `0.113` vs `0.458 ms` 快 **`4.05×`**）、更暴打 `Tantivy-1Seg`（`5.185 ms`）**`46.3×`**！

4. **Elastic Rally `http_logs` 271 万行 Web 日志：1 小时突发窗暴打 Tantivy `39.5×–110.9×`，同时也诚实暴露两大结构边界！（Fig 28a）**
   - **`HTTP1`（稀有 URL `saphoto3`，`SUM(size)`）**：`asterix-lsm DirectFst` **`0.016 ms`**，击败 `Tantivy`（`0.056 ms`）**`3.5×`**，击败 `DuckDB`（`9.33 ms`）**`583×`**！
   - **`HTTP5`（近 1 小时突发窗 + `html`，1,741 行）**：**`asterix-lsm` 计数 `0.027 ms` / 聚合 `0.032 ms`**，狂虐 `Tantivy-MultiSeg`（`1.26–1.29 ms`）**`39.5×–47.9×`**、狂虐 `Tantivy-1Seg`（`2.99 ms`）**`93.6×–110.9×`**、狂虐 `DuckDB`（`0.89–0.90 ms`）**`28.2×–33.0×`**！
   - **诚实暴露的短板 #1（`HTTP4`: `status=404 AND images`）**：`Tantivy`（`3.18–3.26 ms`）与 `DuckDB`（`4.73–5.14 ms`）反超 `asterix-lsm`（`11.8–12.4 ms`）——因为 `images` 高频词命中全库大半行，而 `status=404` 仅占 `0.13%`（3,428 行）；Tantivy 给数值列 `status` 也建了倒排项，直接拿 3,428 行做交集，而 `asterix-lsm` 仅给文本列建了 `.inv`，不得不先拉出百万级 `images` Roaring 位图再回扫 `status` 列！
   - **诚实暴露的短板 #2（`HTTP6`: 271 万行全表 `GROUP BY status`）**：纯列存无索引的 **`DuckDB 2.0.1` 以 `6.87 ms` 夺冠**；而 **`asterix-lsm DataFusion SQL`（`19.91 ms`）反超 `Tantivy`（`42.95 ms`）`2.16×`**（也暴露出 Arrow 向量化聚合比手写逐行 Rust 循环 `56.6 ms` 快 `2.84×`）。

5. **746 万行存储体积解剖：精准定位每行多出的 `24 B/row` 固定元数据（Fig 28b）**
   - BGL 475 万行：`DuckDB 51.0 MiB`（`11.3 B/row`，无倒排 + FSST/ALP）< `Tantivy 90.2 MiB`（`19.9 B/row`）< `asterix-lsm 250.1 MiB`（`55.2 B/row`）；`http_logs` 271 万行：`21.8 MiB` < `73.1 MiB` < `183.2 MiB`。
   - 原因一清二楚：`asterix-lsm` 底层是通用 LSM-KV 引擎，每条日志依然未压缩地存了 **8 B `PK` + 8 B `seq` + 8 B `ts` = `24 B/row`**（BGL 上光这三列就占了 `114 MB`！），外加 LZ4 `node` 与 `message`；如果后续对单调递增的 `(PK, seq, ts)` 启用 Delta+FOR 压缩，日志落盘体积可直接再砍一半以上。

---

## 1. 两大真实日志语料与三方架构配置

| 语料 | 总行数（零抽样） | 时间跨度与单调性 | 唯一词数 | 总倒排项数 | 全局 `df <= 2` 词占比 | 典型日志特征 |
| :--- | ---: | :--- | ---: | ---: | ---: | :--- |
| **LogHub `BGL`** | **`4,747,963`** | 214.7 天（`non_mono=0`） | **`427,568`** | **`29,414,997`** | **`77.13%`** | 超算系统日志：大量唯一 16 进制地址/寄存器、严重级别 `INFO/FATAL/ERROR`、异常诊断文本 |
| **Elastic Rally `http_logs`** | **`2,708,746`** | 3.0 天（`non_mono=0`） | `2,929` | `17,939,951` | `26.94%` | FIFA 98 Web 访问日志：低基数 URL 路径词表、高频结构化 `status` / `size` 流量统计 |

三套引擎全部采用**纯追加日志最优配置**（严格单线程 `1 vs 1 vs 1`）：
- **`asterix-lsm`**：单棵 PAX LZ4（`ASTRPX02`，16 KiB 子页 + 256 MiB 解压态子页 `BlockCache`）LSM 树，单调大端 `u64` 行号作主键（无 `pki`、无 `secondary_did`、0 次位图写），`ts` 作 Zone Map 过滤列，低基数 `level`/`component` 用 `DictBytes`，正文建 3-Tier `.inv`；同时测 **Direct Rust API** 与 **DataFusion SQL（`target_partitions=1`）**。
- **`Tantivy 0.27.0`**：精简纯追加 Schema（**不给主键建词典**，完全卸掉 Stage 4.5 的 `.term` 主键税！），`Basic` 无位置无 Norm 倒排，16 KiB LZ4 DocStore，结构化列全开 `FAST` 字段，`Executor::single_thread()`，双测 `MultiSeg` 与 `1Seg`。
- **`DuckDB 2.0.1`**：按原始时间戳顺序写入（122,880 行 Row Group Zone Map 达到理论最优），`SET threads = 1`，自动筛选三种精确词边界等价写法中最快的 `prefilter-boundary` 执行（在 BGL 上比纯正则快 `5.4×`，比切词列表快 `68×`！）。

---

## 2. 2,941 万倒排项消融与流式日志追加对决

![Figure 26: Stage 5 Full-Scale BGL Inverted Ablation and Streaming Append](figures/fig26_logbench_bgl_ablation_and_ingest.png)

### 2.1 BGL 475 万行（2,941 万倒排项）6 路倒排消融全表

完整数据见 [stage5-logbench-ablation.csv](stage5-logbench-ablation.csv)：

| 词典布局 | 编码策略 | 常驻 FST | `.dct` 块 | `.pst` 倒排表 | 总 `.inv` 大小 | Bits / Posting | 局部内联词占比 | 内联 `df=1/2` 暖查 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `BlockFst` | `PureRoaring` | `97.3 KB` | `9.97 MB` | `50.23 MB` | `61.72 MB` | `16.78` | `0%` | `1,524 ns` |
| `DirectFst` | `PureRoaring` | `4.04 MB` | `0` | `50.23 MB` | `55.66 MB` | `15.14` | `0%` | `495 ns` |
| `BlockFst` | `InlineRoaring` | `97.5 KB` | `10.44 MB` | `19.39 MB` | `30.20 MB` | `8.21` | `83.50%` | `1,193 ns` |
| `DirectFst` | `InlineRoaring` | `10.45 MB` | `0` | `19.39 MB` | `30.09 MB` | `8.18` | `83.50%` | `93.5 ns` |
| **`BlockFst`** | **`Hybrid3Tier`** | **`97.5 KB`** | `10.44 MB` | **`15.84 MB`** | **`26.65 MB`** | **`7.25`** | **`83.50%`** | `1,221 ns` |
| **`DirectFst`** | **`Hybrid3Tier`** | `10.43 MB` | `0` | **`15.84 MB`** | **`26.53 MB`** | **`7.21`** | **`83.50%`** | **`91.4 / 93.0 ns`** |
| *参考：`Tantivy-MultiSeg`* | *SIMD Bitpack* | *`3.09 MB` (`.term`)* | *`0`* | *`16.85 MB` (`.idx`)* | *`19.94 MB`* | *`5.42`* | *—* | *—* |

两条极其震撼的缩放规律：
1. **三层混合倒排在 25× 规模下威力不减反增**：纯倒排表 `.pst` 从 `50.23 MB -> 19.39 MB`（62-bit 内联砍 `-61.4%`）再压到 **`15.84 MB`**（FOR-Delta 再砍 `-18.3%`），**仅 `4.31 bits/posting`，直接击败了 `Tantivy-MultiSeg`（`16.85 MB`）与 `Tantivy-1Seg`（`17.38 MB`）**！至于总索引 `26.65 MB` 略高于 Tantivy `19.94 MB`，完全是因为 78 个 SSTable 局部词典重复存储高频词（12 段 vs 78 段导致词典 `10.5 MB` vs `3.1 MB`）。
2. **`DirectFst` 后缀反噬在真实日志上放大到 `+158.9%`**：当 114.7 万个局部内联词条把非单调 `doc_id` 直接塞进 `DirectFst` 时，FST 体积从 `4.04 MB` 飙升至 **`10.43 MB`（`+158.9%`）**；而 `BlockFst` 稳如磐石，仅占用 **`97.45 KB`** 常驻 FST（省 **`107×`** 内存）！

### 2.2 746 万行批量灌数 vs. 流式持久化追加

完整数据见 [stage5-logbench-ingest.csv](stage5-logbench-ingest.csv)：

| 语料与阶段 | 行数 / 提交次数 | `asterix-lsm BlockFst` | `Tantivy-MultiSeg` | `DuckDB 2.0.1` | 架构规律 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **BGL Bulk** | `4,697,963` / `1` | `108,266 rows/s` (`43.4 s`) | `1,048,963 rows/s` (`4.48 s`) | **`6,168,420 rows/s`** (`0.76 s`) | 单树追加比 Bluesky 快 `3.3×`；无索引 DuckDB 最快 |
| **`http_logs` Bulk** | `2,708,746` / `1` | `152,642 rows/s` (`17.7 s`) | `1,252,856 rows/s` (`2.16 s`) | **`7,217,180 rows/s`** (`0.38 s`) | 单树追加比 Bluesky 快 `4.7×` |
| **BGL Streaming（1k/commit）** | `50,000` / `50` | **`235,819 /s` 在线（`P50 4.01 / P99 10.98 ms`）** | `14,071 /s`（`P50 61.98 / P99 126.31 ms`） | `2,153,919 /s`（`P50 0.44 ms`，无倒排） | **`asterix-lsm` 碾压 Tantivy `16.8×` 吞吐 & `15.4×` 更低 P50！** |

---

## 3. LogHub BGL 475 万行真实 SRE 排障查询对决

![Figure 27: Full-Scale LogHub BGL 4.75M Query Showdown](figures/fig27_logbench_bgl_queries.png)

下表摘录 `BGL1`–`BGL7` 的**冷 / 热中位延迟（ms）**（全量 1,008 采样见 [stage5-logbench-queries.csv](stage5-logbench-queries.csv)）：

| 查询 | 模式与命中行数 | `DirectFst Rust` | `BlockFst Rust` | `DirectFst SQL` | `Tantivy-MultiSeg` (12 seg) | `Tantivy-1Seg` (1 seg) | `DuckDB 2.0.1` | 暖查询冠军与关键倍差 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **BGL1** | `0x0639e2e0` count (`2`) | `0.057 / 0.037` | `0.124 / 0.121` | `0.214 / 0.232` | `0.013 / 0.0013` | **`0.0032 / 0.0003`** | `135.2 / 111.2` | **Tantivy-1Seg**（LSM 快 DuckDB **`3,004×`**） |
| **BGL1** | `0x0639e2e0` payload (`2`) | `0.072 / 0.041` | `0.186 / 0.147` | `0.208 / 0.176` | `0.022 / 0.0025` | **`0.016 / 0.0018`** | `87.9 / 80.9` | **Tantivy-1Seg**（LSM 快 DuckDB **`1,974×`**） |
| **BGL2** | `0x0b8580c0` payload (`220`) | `0.785 / 0.122` | `0.735 / 0.179` | `0.868 / 0.296` | **`0.293 / 0.080`** | `0.317 / 0.089` | `83.3 / 81.0` | **Tantivy-MultiSeg**（仅领先 LSM `1.5×`） |
| **BGL3** | `errors` payload (`34,214`) | **`10.46 / 1.988`** | `10.28 / 2.050` | `10.65 / 2.663` | `17.08 / 16.55` | `19.69 / 17.98` | `100.9 / 103.4` | **`asterix-lsm` 碾压 MultiSeg `8.32×`、1Seg `9.05×`、DuckDB `52.0×`！** |
| **BGL4** | `symbol & bit` payload (`35,745`) | `13.40 / 2.781` | **`11.43 / 2.548`** | `11.80 / 2.926` | `19.42 / 17.93` | `19.32 / 18.60` | `80.7 / 73.3` | **`asterix-lsm` 碾压 MultiSeg `7.04×`、1Seg `7.30×`、DuckDB `28.8×`！** |
| **BGL5** | `FATAL & machine` payload (`28,522`) | **`4.645 / 1.204`** | `5.100 / 1.394` | `4.831 / 1.616` | `12.12 / 11.58` | `12.31 / 12.02` | `28.8 / 28.1` | **`asterix-lsm` 碾压 MultiSeg `9.61×`、1Seg `9.99×`、DuckDB `23.3×`！** |
| **BGL6** | `7d & error` count (`2,977`) | `0.108 / 0.106` | `0.113 / 0.103` | `0.209 / 0.198` | **`0.098 / 0.074`** | `5.419 / 5.068` | `1.130 / 0.818` | MultiSeg 略胜（LSM 暴打 1Seg **`49.2×`**、DuckDB **`7.9×`**） |
| **BGL6** | `7d & error` payload (`2,977`) | `0.255 / 0.169` | **`0.215 / 0.159`** | `0.356 / 0.298` | `0.832 / 0.646` | `6.390 / 6.139` | `1.177 / 0.901` | **`asterix-lsm` 三杀：快 MultiSeg `4.06×`、1Seg `38.6×`、DuckDB `5.67×`！** |
| **BGL7** | `7d GROUP BY level` (`4,832`) | **`0.118 / 0.112`** | **`0.113 / 0.112`** | `0.169 / 0.159` | `0.200 / 0.184` | `5.332 / 5.185` | `0.458 / 0.234` | **`asterix-lsm` 三杀：快 MultiSeg `1.64×`、DuckDB `2.09×`（冷 `4.05×`）、1Seg `46.3×`！** |

**深度机制解读**：
- 在真实 SRE 日志排查里，当你搜 `errors`（`BGL3`）、`symbol AND bit`（`BGL4`）或 `FATAL AND machine`（`BGL5`）并需要拉取/聚合匹配日志正文时，结果往往在 **2.8 万–3.6 万行**——这个量级刚好彻底击穿 Tantivy 每段 100 块的 DocStore 缓存，迫使 Tantivy 陷入 **LZ4 解压 + 二进制 `Document` 反序列化（`11.6–18.6 ms`）**；而 `asterix-lsm` 借助 **PAX 列式只读 `message` 一列 + 16 KiB LZ4 冷读减半 + 256 MiB 解压态子页缓存零解压扫内存**，冷态快 `1.7×–2.6×`，热态直接跑出 **`1.20–2.55 ms`（反杀 Tantivy `7.0×–10.0×`！）**。
- 在 **7 天窗口查询（`BGL6` / `BGL7`）** 上，单调时间戳让 `asterix-lsm` 78 个 SSTable 的 Zone Map 几乎无重叠，直接剪掉 **~99% 历史组件**；不仅在 `BGL6` 载荷聚合上三杀所有对手，甚至在纯结构化聚合 `BGL7`（`GROUP BY level`）上以 **`0.112 ms`** 反超了 `DuckDB 2.0.1`（`0.234 ms` 热 / `0.458 ms` 冷），而 `Tantivy-1Seg` 因丧失段级时间边界暴跌到 **`5.19–6.14 ms`**（被反杀 **`39×–46×`**）！

---

## 4. Elastic Rally `http_logs` 271 万行 Web 日志对决与存储解剖

![Figure 28: Elastic Rally http_logs Query Showdown and Storage Anatomy](figures/fig28_logbench_http_and_footprint.png)

| 查询 | 模式与命中行数 | `DirectFst Rust` | `DirectFst SQL` | `Tantivy-MultiSeg` (2 seg) | `Tantivy-1Seg` (1 seg) | `DuckDB 2.0.1` | 暖查询胜者与关键洞察 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **HTTP1** | `saphoto3` `SUM(size)` (`2`) | **`0.021 / 0.016`** | `0.138 / 0.129` | `0.070 / 0.056` | `0.062 / 0.057` | `10.00 / 9.33` | **`asterix-lsm` 反杀 Tantivy `3.5×` & DuckDB `583×`！** |
| **HTTP2** | `concacaf` `SUM(size)` (`498`) | `1.195 / 0.129` | `1.207 / 0.385` | `0.158 / 0.057` | **`0.162 / 0.056`** | `9.72 / 8.42` | **Tantivy**（Fast Field 2 段极低扇出，领先 `2.3×`） |
| **HTTP3** | `html` `SUM(size)` (`149,354`) | `3.161 / 1.378` | `3.105 / 1.665` | **`0.955 / 0.722`** | `1.024 / 0.766` | `24.96 / 24.35` | **Tantivy**（`size` Fast Field 紧凑列，快 `1.9×`；LSM 快 DuckDB **`17.7×`**） |
| **HTTP4** | `status=404 & images` `SUM(size)` (`762`) | `15.59 / 12.25` | `17.59 / 13.85` | `3.356 / 3.255` | **`3.419 / 3.177`** | `6.53 / 5.14` | **Tantivy**（诚实暴露：`status` 建倒排 vs 只给 `request` 建 `.inv`！） |
| **HTTP5** | `1h & html` count (`1,741`) | **`0.029 / 0.030`**（`BlockFst 0.027`） | `0.134 / 0.125` | `1.364 / 1.293` | `3.028 / 2.995` | `1.138 / 0.892` | **`asterix-lsm` 狂虐 MultiSeg `47.9×`、1Seg `110.9×`、DuckDB `33.0×`！** |
| **HTTP5** | `1h & html` `SUM(size)` (`1,741`) | **`0.048 / 0.032`** | `0.181 / 0.152` | `1.306 / 1.264` | `2.960 / 2.994` | `1.138 / 0.901` | **`asterix-lsm` 狂虐 MultiSeg `39.5×`、1Seg `93.6×`、DuckDB `28.2×`！** |
| **HTTP6** | 全表 2.71M `GROUP BY status` | `62.65 / 58.87` | `24.34 / 20.38`（`BlockFst 19.91`） | `43.00 / 43.29` | `43.13 / 42.95` | **`7.74 / 6.87`** | **DuckDB 夺冠**；**`DataFusion SQL` 击败 `Tantivy` `2.16×`！** |

### 两大诚实瓶颈与精准工程启示

1. **为什么 `HTTP4`（`status=404 AND has_token(request, 'images')`）上 Tantivy（`3.18 ms`）赢了 `asterix-lsm`（`12.25 ms`）？**
   - `images` 是 `http_logs` 里最高频的词之一（命中过百万行！），而 `status = 404` 仅命中 `3,428` 行（`0.13%`）。Tantivy 把 `status` 也作为词项编入倒排索引，因此直接用极小的 `status=404` 倒排去驱动交集；而 `asterix-lsm` 仅对 `request` 文本列建了 `.inv`，不得不把 28 个 SSTable 里百万级的 `images` Roaring Bitmap 全解出来再逐行过滤 `status` 列！
   - **启示**：ClickHouse/Apache Doris 生产日志表正是因此**同时对低/中基数结构化过滤列（`status` / `level` / `service`）也建倒排或位图索引**（或把 `status` 定义为 `DictBytes` 利用 stripe 字典剪枝）。
2. **为什么全表 271 万行 `HTTP6` 上 `DataFusion SQL`（`19.91 ms`）竟然比我们的 Direct Rust 循环（`56.6 ms`）快 `2.84×`，且快过 `Tantivy`（`43.0 ms`）`2.16×`？**
   - 因为 DataFusion 将 PAX 列式批次转为 Apache Arrow 数组后走的是 **SIMD 向量化分组聚合**，直接压过 Tantivy 逐文档读 Fast Field 的聚合路径；而 DuckDB 凭借极致紧凑的列存编码（`21.8 MiB` 整库，L3 缓存友好）与原生向量化执行引擎跑出 **`6.87 ms`**。

---

## 5. 总结：日志与可观测性架构的三国演义

在 **7,456,709 条真实日志** 的全量试炼之后，三大引擎的真实画像清晰如镜：

| 引擎范式 | 绝对主场 | 真实短板 |
| :--- | :--- | :--- |
| **`asterix-lsm`（PAX LZ4 + 16K 解压缓存 + Zone Map + 3-Tier `.inv`）** | **时间窗 + 全文混合排查**（`HTTP5` 快 `40×–111×`、`BGL6` 快 `4×–39×`）、**万行级正文回表聚合**（`BGL3`–`BGL5` 快 Tantivy `7×–10×`）、**流式持久化微批追加**（快 Tantivy `16.8×`）、**一体化事务+SQL+检索** | 纯批量离线灌数慢于无 WAL 引擎；未压缩的 `24 B/row`（`PK+seq+ts`）抬高了整库体积；数值列（`status`）未建倒排时遇高频词组合会吃亏 |
| **`Tantivy 0.27.0`（Lucene 派不可变多段引擎）** | **百万级/秒批量建索引**（`1.05M–1.25M/s`）、**微秒级纯词项计数与极低扇出 Top-K**（`0.3–80 µs`）、**BM25/短语/复杂检索算法** | **无 WAL 导致高频持久化提交暴跌至 `14k/s`（P50 `62 ms`）**；大扇出正文回表受 100 块缓存上限 + LZ4/Document 反序列化拖累；**Force-Merge 成单段会严重破坏时间窗范围查询（慢 `40×–111×`！）** |
| **`DuckDB 2.0.1`（纯列存 OLAP）** | **极限批量导入**（`6.2M–7.2M/s`）、**极限列存压缩率**（`8.4–11.3 B/row`）、**全表百万行结构化 `GROUP BY` 聚合**（`HTTP6` `6.87 ms`） | **无倒排索引**，任何全量日志全文排查（`BGL1`–`BGL5`）都退化为全列扫描（`27–111 ms`，慢 `asterix-lsm` **`23×–3,004×`**！） |

---

## 6. Stage 5.5 实证加测：多核扩展性与混合读写 HTAP 拷打（1 / 2 / 4 / 8 线程）

为彻底打破“只测单核算法效率”的局限，我们在 [SPEC-STAGE5-CONCURRENCY.md](../SPEC-STAGE5-CONCURRENCY.md) 中给 `lsm-engine` 补上了单快照多分区 `DB::scan_columnar_partitions` / `DB::query_inverted_partitions`（仍保持零 Arrow/DataFusion/Tantivy 依赖），接通 DataFusion `target_partitions = T` 多分区并行，并在 Apple M5（4P + 6E 核，32 GiB RAM）上完成了 **Suite A（1,695,176 次并发校验查询）**、**Suite B（288 组单查询多核采样）** 与 **Suite C（10 秒 4 读 + 1 持久化写混合 HTAP 拷打）**（原始全表见 [stage5-concurrency-raw-report.md](stage5-concurrency-raw-report.md) 及三份 CSV：[read-qps](stage5-concurrency-read-qps.csv) · [intra-query](stage5-concurrency-intra-query.csv) · [mixed-htap](stage5-concurrency-mixed-htap.csv)）。

![Figure 29: Stage 5.5 Multi-Core Read Scalability and Intra-Query Parallelism](figures/fig29_concurrency_read_scaling_and_intra_query.png)

### 6.1 Suite A（多客户端并发读 QPS 扩展，1 -> 8 线程）：Tantivy 缓存锁崩盘负扩展，`asterix-lsm` 暴打 `61.6×`！

| 引擎 | 查询（BGL 475 万行正文回表） | 1 线程 QPS | 2 线程 QPS | 4 线程 QPS | 8 线程 QPS（扩展倍速） | 8 线程 P99 (ms) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **`asterix-lsm DirectFst`** | **`BGL3`** (`34,214` 行) | `614.8` | `1,201.8` (`1.95×`) | `2,240.6` (`3.64×`) | **`3,077.6`（`5.01×`）** | **`5.01`** |
| `asterix-lsm BlockFst` | `BGL3` (`34,214` 行) | `549.6` | `1,063.0` (`1.93×`) | `1,858.6` (`3.38×`) | `2,695.8`（`4.91×`） | `4.90` |
| `Tantivy-MultiSeg` | `BGL3` (`34,214` 行) | `57.8` | `64.8` (`1.12×`) | `87.2` (`1.51×`) | **`50.0`（`0.87×` 负扩展！）** | `160.27` |
| **`asterix-lsm DirectFst`** | **`BGL6`** (`7d+error`, `2,977` 行) | `6,239.2` | `12,269.2` (`1.97×`) | `21,422.6` (`3.43×`) | **`34,072.8`（`5.46×`）** | **`0.37`** |
| `asterix-lsm BlockFst` | `BGL6` (`7d+error`, `2,977` 行) | `6,021.2` | `10,416.4` (`1.73×`) | `19,523.8` (`3.24×`) | `29,813.8`（`4.95×`） | `0.66` |
| `Tantivy-MultiSeg` | `BGL6` (`7d+error`, `2,977` 行) | `1,465.8` | `2,527.6` (`1.72×`) | `3,166.4` (`2.16×`) | **`2,009.8`（`1.37×` 掉头下跌！）** | `7.94` |
| **`asterix-lsm DirectFst`** | **`BGL2`** (`220` 行高 QPS 拷打) | `11,886.0` | `20,427.2` (`1.72×`) | `25,114.4` (`2.11×`) | **`24,992.8`（`2.10×`）** | **`0.79`** |
| `Tantivy-MultiSeg` | `BGL2` (`220` 行) | **`12,379.4`** | `15,897.2` (`1.28×`) | `16,148.4` (`1.30×`) | **`8,126.2`（`0.66×` 崩盘反超！）** | `1.36` |

- **揪出 Tantivy 多核并发读的真实暗礁**：Tantivy 的 `StoreReader` 在每个 Segment 内只用了一把**未分片的全局 `Mutex<LruCache>`** 保护仅 100 块的 LZ4 DocStore 缓存。当 8 个客户端并发查同一批热段时，所有线程在段级缓存锁和 LZ4 解压上剧烈排队，**导致 `BGL3`（`0.87×`）和 `BGL2`（`0.66×`）出现严重负扩展**——连 1 线程原本略领先的 `BGL2` 到 8 线程都被 `asterix-lsm` 反杀 **`3.08×`**，`BGL3` 更是被甩开 **`61.6×`（`3,078` vs `50 QPS`）**，`BGL6` 被甩开 **`17.0×`（`34,073` vs `2,010 QPS`）**！
- 而 `asterix-lsm` 的 **16 分片解压态 `BlockCache`** 在 Apple M5（4P + 6E 核）上轻松跑出 **`5.01×–5.46×`** 吞吐扩展，且 `BGL6` 8 线程 P99 仍死死压在 **`0.37 ms`**！

### 6.2 Suite B（单查询内部多核并行，1 -> 8 线程）：3.4 万行 `BGL3` 压进亚毫秒（`0.675 ms`）！

| 查询（暖中位 ms） | 引擎 / API | 1 线程 | 2 线程 | 4 线程 | 8 线程（8T 加速比） | 8 线程对比结论 |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| **`BGL3`** (`34.2k` 行回表) | **`asterix-lsm Direct`** | `2.120` | `1.189` | `0.820` | **`0.675`（`3.14×`；冷 `3.93×`）** | **快 8T Tantivy `12.3×`、快 8T DuckDB `34.4×`！** |
| **`BGL3`** (`34.2k` 行回表) | `asterix-lsm DataFusion SQL` | `3.600` | `2.040` | `1.540` | **`1.347`（`2.67×`；冷 `5.61×`）** | SQL 也快 8T Tantivy `6.15×`！ |
| **`BGL3`** (`34.2k` 行回表) | `Tantivy-MultiSeg` (12 seg) | `17.258` | `10.132` | `8.012` | `8.283`（`2.08×`） | 4T 后即被 DocStore 锁打平 |
| **`BGL3`** (`34.2k` 行回表) | `DuckDB 2.0.1` | `88.114` | `47.039` | `29.097` | `23.202`（`3.80×`） | 扩展线性，但无倒排底噪太高 |
| **`BGL4`** (`35.7k` 行 `AND`) | **`asterix-lsm Direct`** | `2.414` | `1.261` | **`0.878`** | `0.923`（`2.62×`） | **快 8T Tantivy `9.2×`、快 8T DuckDB `18.7×`！** |
| **`HTTP6`** (2.71M `GROUP BY`) | **`DuckDB 2.0.1`** | `7.524` | `4.178` | `2.407` | **`1.645`（`4.57×`）** | 271 万行全表分组仅 **`1.65 ms`**！ |
| **`HTTP6`** (2.71M `GROUP BY`) | **`asterix-lsm DataFusion SQL`** | `20.059` | `11.441` | `7.478` | **`6.125`（`3.28×`）** | **快 8T Tantivy（`24.38 ms`）`3.98×`！** |
| **`HTTP6`** (2.71M `GROUP BY`) | `Tantivy-MultiSeg` (2 seg) | `41.145` | `23.970` | `26.453` | `24.378`（`1.69×`） | **受限于仅 2 个段，4T/8T 完全无法再加速！** |

### 6.3 Suite C（10 秒 4 读 + 1 持久化写混合 HTAP 拷打）：诚实揪出 `asterix-lsm` 自身的一处真实并发瓶颈！

![Figure 30: Stage 5.5 Mixed Concurrent Read and Durable Streaming Write HTAP Trade-Off](figures/fig30_concurrency_mixed_htap_tradeoff.png)

| 引擎 | 阶段 | 持久化写吞吐 | 写提交 P50 / P99 (ms) | 4 线程读 QPS | `BGL3` 读 P50 / P99 (ms) | `BGL6` 读 P50 / P99 (ms) | `BGL6` 实时观测行数增长 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| `asterix-lsm BlockFst` | `read-only` (4R, 0W) | `0` | — | **`3,481.4`** | **`2.16 / 3.86`** | **`0.002 / 0.122`** | `0 -> 0` |
| `asterix-lsm BlockFst` | `mixed-htap` (4R, 1W) | **`25,000 rows/s`** (`250` 批) | **`42.9 / 67.6`** | `49.8` (`1.4%`) | `84.0 / 124.9` | `88.3 / 128.9` | **`62,075 -> 264,865`（4/4 单调可见）** |
| `Tantivy-MultiSeg` | `read-only` (4R, 0W) | `0` | — | `174.4` | `45.7 / 65.1` | `0.121 / 0.324` | `0 -> 0` |
| `Tantivy-MultiSeg` | `mixed-htap` (4R, 1W) | `15,500 rows/s` (`155` 批) | `54.8 / 120.9` | **`95.8` (`54.9%`)** | **`38.7 / 52.9`** | `36.7 / 157.1` | **`9,229 -> 134,991`（4/4 单调可见）** |

**这场混合 HTAP 压测的价值千金——它双向照出了两套架构最本质的并发权衡**：
1. **写侧胜负**：哪怕在 4 并发读高压下，`asterix-lsm` 依然交付了 **`25,000 rows/s` 持久化写吞吐与 `67.6 ms` 写 P99**，比 Tantivy（`15,500 rows/s`、`P99 120.9 ms`）快 **`1.61×` 吞吐且 P99 低 `1.79×`**。
2. **为什么 `asterix-lsm` 读 QPS 从 `3,481` 暴跌至 `49.8`（`BGL3` P99 飙到 `124.9 ms`），而 Tantivy 的 `BGL3` P99 却稳如磐石（`65.1 -> 52.9 ms`）？**
   - 直接定位到源码 [columnar_scan.rs:188](../crates/lsm-engine/src/db/columnar_scan.rs#L188)：`let state = inner.state.lock();`！
   - 当写入线程不断往 **`64 MiB` 活跃 `MemTable`** 灌入 25 万行新日志时，（a）活跃 `MemTable` **尚未建内存倒排索引**，导致 4 个读线程每次查 `BGL3` / `BGL6` 都必须**全表线性扫并重新分词 20–30 万行活跃 MemTable**（同时 `BGL6` 自身命中行数也从 0 涨到 `264,865` 行）；（b）更致命的是，读线程在 `inner.state.lock()` 互斥锁内拷贝待扫描的 MemTable 条目，导致 **4 个读线程和 1 个写线程全部串行挤在同一把 `state` `Mutex` 上**（顺带把写 P50 也从无读时的 `4.0 ms` 拖到 `42.9 ms`）！
   - 反观 Tantivy：读线程**永远只读不可变已刷盘段（`reader.reload()` 原子切指针）**，绝不碰 `IndexWriter` 写缓冲，因此虽然写吞吐更低，但实现了极佳的 **读写隔离（`BGL3` P99 零膨胀）**。
3. **精准工业级修复路线（直指生产 HTAP 引擎核心）**：
   - 把 `MemTable` 换成**无锁不可变索引化微批次队列（`Arc<MemBatch>`）**，在锁外预建内存倒排与 PAX 列切片，同时用独立 `write_lock` 剥离 WAL `sync_data()`，让 `state.lock()` 退化为微秒级 `Arc::clone` + 原子位图快照——**已在下方第 6.4 节 Stage 5.6 完整落地并实证全线横扫！**

### 6.4 Stage 5.6 复仇实证：无锁索引化 `Arc<MemBatch>` 彻底打穿混合 HTAP！（Fig 31）

遵循 [SPEC-STAGE5-LOCKFREE-MEMBATCH.md](../SPEC-STAGE5-LOCKFREE-MEMBATCH.md)，我们在 `crates/lsm-engine` 内**零新增外部依赖**地落地了无锁索引化 `Arc<MemBatch>`（[memtable/batch.rs](../crates/lsm-engine/src/memtable/batch.rs) + [membatch_tests.rs](../crates/lsm-engine/src/db/columnar_scan/membatch_tests.rs)）：
1. **锁外预建不可变微段**：`DB::write_batch` 在独立 `write_lock` 下完成分词建 `MemInverted`、预切分 `Arc`-backed `MemColumns`、计算 `Zone` 并执行 WAL `sync_data()`；进 `inner.state.lock()` 仅做微秒级 `Arc<MemBatch>` 发布与旧槽位原子覆盖位图（`deleted: Box<[AtomicU64]>`）置位；
2. **读路径 0 深拷贝、0 重分词、0 阻塞**：`columnar_scan.rs` 彻底删掉 `active.cloned()` 与 `state.pending.clone()`，锁内仅克隆 `Arc<MemBatch>` 指针和几十字节的位图快照，锁外 4 读线程完全并行查内存倒排并零拷贝返回 `ColumnarBatch`；
3. **全工作区 62 项测试**（含 256 轮崩溃恢复 `proptest`、跨活跃/不可变批次 OLTP 覆盖与快照隔离、4 读 + 1 写并发压力测试）与 Clippy `-D warnings` 全部零警告通过。

![Figure 31: Stage 5.6 Lock-Free Indexed MemBatch Revenge in Mixed HTAP](figures/fig31_membatch_htap_revenge.png)

重跑同一组 **10 秒 4 读 + 1 持久化写混合 HTAP（4.70M BGL）**（完整数据见 [stage5-membatch-raw-report.md](stage5-membatch-raw-report.md) · [mixed-htap CSV](stage5-membatch-mixed-htap.csv) · [Suite A CSV](stage5-membatch-read-qps.csv)）：

| 关键指标（10 s 混合 HTAP：4 读 + 1 持久化写） | Stage 5.5 改前 (`BlockFst`) | **Stage 5.6 改后 (`Arc<MemBatch>`)** | `Tantivy-MultiSeg` (同轮重测) | 改后 vs 改前 | **改后 vs Tantivy** |
| :--- | ---: | ---: | ---: | :---: | :---: |
| **持久化流式写吞吐（1k/批）** | `25,000 rows/s` (`250` 批) | **`148,100 rows/s`** (`1,481` 批) | `15,700 rows/s` (`157` 批) | **`5.92×`** | **暴打 Tantivy `9.43×`！** |
| **写提交 P50 / P95 / P99 (ms)** | `42.9 / 58.9 / 67.6` | **`4.91 / 7.97 / 24.66`** | `54.2 / 116.0 / 122.0` | **P50 降 `8.74×`** | **P50 低 `11.0×` / P99 低 `4.95×`！** |
| **混合并发读 QPS（4R + 1W）** | `49.8 QPS` | **`512.6 QPS`** | `92.0 QPS` | **`10.29×`** | **暴打 Tantivy `5.57×`！** |
| **`BGL3` 混合读 P50 / P99 (ms)** | `83.98 / 124.91` | **`2.77 / 15.06`** | `40.85 / 47.51` | **P50 降 `30.3×`！** | **P50 低 `14.8×` / P99 低 `3.16×`！** |
| **`BGL6` 混合读 P50 / P99 (ms)** | `88.30 / 128.94` | **`10.35 / 32.49`** | `37.19 / 143.31` | **P50 降 `8.53×`** | **P99 低 `4.41×`（且实时汇总 `133.4 万` 命中行，是 Tantivy `13.7 万` 行的 `9.7×`！）** |

**一战封神**：在 **148,100 rows/s** 的狂暴持久化流式写入风暴下（10 秒+预热共实时灌入 **`163.8 万` 条新日志**，总库从 `470 万` 暴涨到 **`633.6 万` 行**），`asterix-lsm` 的 4 个并发读线程依然把 `BGL3` P50 稳在 **`2.77 ms`**（几乎贴近纯读基线的 `2.20 ms`！），实现了**写吞吐 `9.43×`、写 P50 `11.0×`、混合读 QPS `5.57×`、`BGL3` P50 `14.8×`、`BGL6` P99 `4.41×`** 对 `Tantivy-MultiSeg` 的**全维度零死角横扫**（且 Suite A 8 线程纯读基线同样稳居 `33,014 QPS` `BGL6` / `2,693 QPS` `BGL3` 无回归）！


