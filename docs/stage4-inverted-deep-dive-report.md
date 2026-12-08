# Stage 4 深度实证报告：FST + 2-bit 内联 / FOR-Delta / Roaring 混合倒排索引与 Bluesky 1M 全文检索对决

> **实验主题**：将工程实战中提炼的**三层混合倒排索引（FST 词典 + 2-bit Tag 62-bit 内联 `df<=2` + 128-doc 块级 FOR-Delta 位打包 + Roaring Bitmap）**原生地作为每个 SSTable 的 CRC32 `.inv` Sidecar 集成进 `asterix-lsm`（保持 `lsm-engine` 零 Arrow/DataFusion 依赖，仅引入纯 Rust `fst` 与 `roaring`），与 **Flush / Compaction / Manifest 孤儿回收 / `MutableBitmap` 实时删除过滤 / PAX 延迟物化 / DataFusion SQL 谓词下推**全面贯通；随后在真实 **Bluesky 1M（100 万事件 + 5 万次历史改删，943,687 存活行）** 上完成 **6 路编码与词典布局消融**及 **5 条全文 SQL 同台对打 DuckDB 2.0.1（严格单线程 `1 vs 1`）**。
>
> **可复现产物**：
> - 架构规约：[SPEC-STAGE4-INVERTED.md](../SPEC-STAGE4-INVERTED.md)
> - 原始数据、词表分布与 `EXPLAIN ANALYZE`：[docs/stage4-inverted-raw-report.md](stage4-inverted-raw-report.md)
> - 结构化 CSV：[stage4-inverted-ablation.csv](stage4-inverted-ablation.csv) · [stage4-inverted-sql.csv](stage4-inverted-sql.csv)
> - 图表复现脚本：[scripts/plot_stage4_figures.py](../scripts/plot_stage4_figures.py)

---

## 0. 执行摘要（Executive Summary）

全部 44 项工作区测试（含 4 项新增倒排索引反水测试：FOR-Delta 边界与跳块交集 `proptest`、三层编码+双 FST 布局+CRC32 损坏校验、随机改删/Compaction+`MutableBitmap` 等价性验证、SQL 下推与内联 0 字节 `.pst` 断言）与严格 Clippy 检查均 100% 通过。真实 Bluesky 1M 语料（`141,099` 唯一词、`1,190,782` 倒排项、跨 84 个 SSTable 共 `435,956` 条局部词项）上的核心实证结论如下：

1. **三层混合编码 + `BlockFst` 将倒排索引压缩至纯 Roaring 的 `1/2.91`（`-65.7%`！）**
   - 真实社交媒体/日志语料呈现极端齐夫分布（Zipf's Law）：全局 **`80.74%`** 的唯一词（`113,916 / 141,099`）仅出现 1–2 次；落到 84 个 SSTable 局部视角，高达 **`86.17%`（`375,671 / 435,956`）的词条通过 2-bit Tag 直接内联在 62 bit 载荷中，查询时产生 0 字节 `.pst` 磁盘读取**！
   - 中等词层（`3 <= df <= 2048`，占全部倒排项的 **`60.64%`**）采用 128-doc 块级 **FOR-Delta + Bitpacking**，将这部分倒排压缩至 **`1.99 MB`**，比 `InlineRoaring`（`2.88 MB`）再省 **`-30.7%`**，彻底消除了纯 Roaring 在稀疏跨桶场景下的 Container 碎片膨胀。
   - 最终 **`BlockFst + Hybrid3Tier`** 全库总索引仅 **`5.77 MB`**（含全部字符串、校验和与目录仅 **`38.8 bits/posting`**），相比 `BlockFst + PureRoaring`（`16.83 MB` / `113.0 bits/posting`）缩水 **`2.91×`（-65.7%）**！
2. **精准量化“FST 后缀最小化反噬”与 `DirectFst` vs `BlockFst` 帕累托前沿（Fig 19 & Fig 20）**
   - 在 `PureRoaring` 下（所有值都是单调递增的 `.pst` 偏移），`DirectFst`（`3.26 MB`）反而略小于 `BlockFst`（`3.55 MB`）。
   - 但一旦把非单调的 62-bit 内联 `doc_id` 直接塞进 `DirectFst`，其 FST 体积立刻膨胀 **`+35.9%`（`3.26 -> 4.43 MB`）**——实证验证了非单调值破坏 FST 后缀状态复用的经典现象！
   - **`BlockFst`** 仅用 **`42.3 KB`** 常驻稀疏 FST（比 `DirectFst` 的 `4.41 MB` 省 **`104×` 常驻内存**！）+ 前缀压缩 `.dct` 块，实现最小磁盘占用（`5.77 MB`）；而 **`DirectFst + Hybrid3Tier`** 在词典常驻内存充裕时提供 **`90 ns`** 单次内联查词极限速度（比 `DirectFst + PureRoaring` 的 `414 ns` 快 **`4.6×`**）！
3. **端到端全文 SQL 全部压进亚毫秒（`< 1 ms`），反超 DuckDB 2.0.1 高达 `225×–3,624×`！（Fig 21）**
   - 所有 120 组冷/热采样结果行数、精确整数长度和及排序主键均与 PAX 无索引全扫及 DuckDB 2.0.1 **100% 逐行一致**：
     - **`FTQ1`（稀有词 `df=2`，0 字节 `.pst` I/O）**：**`0.145 ms`**（`DirectFst`）/ **`0.187 ms`**（`BlockFst`）vs PAX `393.2 ms` vs DuckDB `525.2 ms`（**快 DuckDB `2,807×–3,624×`！**）
     - **`FTQ2`（中等词 FOR-Delta，164 行）**：**`0.545 / 0.599 ms`** vs DuckDB `522.9 ms`（**快 `873×–959×`**）
     - **`FTQ3`（高频词 Roaring 仅计数，35,195 行，0 字节 `raw_json` I/O）**：**`0.437 / 0.599 ms`** vs DuckDB `520.7 ms`（**快 `869×–1,192×`**）
     - **`FTQ4`（混合 `AND`：Roaring ∩ FOR-Delta，134 行）**：**`0.598 / 0.763 ms`** vs DuckDB `605.4 ms`（**快 `793×–1,012×`**）
     - **`FTQ5`（`OR` + 最近 30s Zone Map 剪掉 47/84 组件，209 行）**：**`0.885 / 0.978 ms`** vs PAX `91.0 ms` vs DuckDB `220.5 ms`（**快 `226×–249×`**）

---

## 1. 架构设计：2-bit Tag 三级编码与 LSM 生命周期深度融合

### 1.1 精确 2-bit Tag + 62-bit 载荷布局（[inverted/format.rs](../crates/lsm-engine/src/inverted/format.rs)）

每个词项最终映射到一个 64 位描述符（低 2 位为 Tag，高 62 位为载荷）：
- **`0b00`（Inline Single，`df == 1`）**：高 62 位直接存唯一 `doc_id`（0 字节 `.pst` 读）。
- **`0b01`（Inline Pair，`df == 2`）**：高 62 位拆为 `31 bit doc1 | 31 bit doc2`（单段支持 21.4 亿行，0 字节 `.pst` 读）。
- **`0b10`（FOR-Delta，`3 <= df <= 2048`）**：高 62 位指向 `.pst` 中的 128-doc 块级 **Gap-Minus-One 位打包流**（[for_delta.rs](../crates/lsm-engine/src/inverted/for_delta.rs)），每块自带 `[first_doc, last_doc]` 实现 `AND` 交集块级跳过、零 `unsafe` 解码。
- **`0b11`（Roaring Bitmap，`df > 2048`）**：高 62 位指向 `.pst` 中序列化的 `roaring::RoaringBitmap`，支持 SIMD 位运算交并。

### 1.2 与 `MutableBitmap` + PAX 延迟物化的协同（[inverted/mod.rs](../crates/lsm-engine/src/inverted/mod.rs)）
- **实时改删零重建**：5 万次历史改删通过 `MutableBitmap` 实时标记磁盘旧版本；倒排查询在极短锁内拍下版本与位图快照后，直接执行 **`matched_ordinals AND NOT deleted_bitmap`**，彻底隔离已删/已改旧版本（无需等待 Compaction 重建 `.inv`），同时扫描未落盘的 MemTable / ImmMemTable 保证写后立即可读。
- **与 PAX 延迟物化无缝拼接**：倒排索引只返回命中的物理行号列表，若查询仅需 `COUNT(*)`（如 `FTQ3`）则 **0 字节读取主表列**；若需聚合 `raw_json`（如 `FTQ1/FTQ2/FTQ4/FTQ5`），则仅对存活命中的几行精准拉取 PAX `raw_json` 微页。

---

## 2. 六路编码与词典布局消融实验（Fig 19 & Fig 20）

![Figure 19: Hybrid 3-Tier Inverted Index Ablation on Real Bluesky 1M](figures/fig19_inverted_codec_ablation.png)

*图 19：(a) 6 种词典与倒排编码组合在真实 Bluesky 1M（84 个 SSTable）上的分层体积对比（FST + DCT + PST + 校验头）；(b) 局部 SSTable 词项与倒排项在 4 个 2-bit Tag 上的真实齐夫分布。*

### 2.1 六路配置空间、构建与查词延迟总表

| 词典布局 | 编码策略 | FST 体积 | DCT 体积 | PST 体积 | 总体积 (MB) | Bits/posting | 构建耗时 (ms) | `df=1` 热查 (ns) | `df=3..2048` 热查 (ns) | `df>2048` 热查 (ns) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`BlockFst`** | **`Hybrid3Tier`** | **`42.3 KB`** | `3.57 MB` | **`2.07 MB`** | **`5.77 MB`** | **`38.78`** | `1,334` | `1,323` | `1,725` | `3,018` |
| **`DirectFst`** | **`Hybrid3Tier`** | `4.41 MB` | `0` | **`2.07 MB`** | `6.55 MB` | `44.04` | `1,398` | **`90`** | `562` | `1,946` |
| **`BlockFst`** | `InlineRoaring` | `42.3 KB` | `3.58 MB` | `2.95 MB` | `6.66 MB` | `44.74` | `1,285` | `1,347` | `1,661` | `3,104` |
| **`DirectFst`** | `InlineRoaring` | `4.43 MB` | `0` | `2.95 MB` | `7.46 MB` | `50.11` | `1,341` | `87` | `472` | `1,893` |
| **`DirectFst`** | `PureRoaring` | `3.26 MB` | `0` | `12.82 MB` | `16.53 MB` | `111.04` | `1,358` | `414` | `425` | `1,756` |
| **`BlockFst`** | `PureRoaring` | `42.3 KB` | `3.51 MB` | `12.82 MB` | `16.83 MB` | `113.04` | `1,309` | `1,642` | `1,607` | `3,036` |

![Figure 20: Lookup Latency and FST Architecture Pareto Frontier](figures/fig20_inverted_lookup_pareto.png)

*图 20：(a) 按局部词频分层的微基准重复查词延迟（纳秒，对数坐标）；(b) 6 种配置在总磁盘占用、常驻 FST 内存与单次查词延迟上的帕累托前沿。*

**两个极其珍贵的工程选型结论**：
1. **每一层编码都不是摆设**：
   - **第一步（62-bit 内联 `df <= 2`）** 贡献最大头：砍掉 `86.2%` 局部词条的 `.pst` 块，`.pst` 体积从 `12.82 MB` 断崖跌至 `2.95 MB`（**-77.0%**），且 `DirectFst` 的单文档查询延迟从 `414 ns` 骤降至 **`90 ns`（4.6×）**！
   - **第二步（FOR-Delta 中间层）** 精准消灭稀疏 Roaring 碎片：把 `3..2048` 层的 `722,079` 条倒排从 `2.88 MB` 压到 **`1.99 MB`（再省 -30.7%）**！
2. **`BlockFst` vs `DirectFst` 怎么选？**
   - 二者构成清晰的帕累托前沿（图 20b）：**`BlockFst + Hybrid3Tier`** 磁盘最小（`5.77 MB`）且常驻 FST 仅 **`42 KB`（104× 更省内存）**，是千万/亿级高基数日志词表（UUID/TraceID/IP）在生产内存受限时的标准答案；**`DirectFst + Hybrid3Tier`** 在词表可控、追求纳秒级极致点查延迟（`90 ns`）时独占鳌头。

---

## 3. Bluesky 1M 全文 SQL 端到端对决（Fig 21）

![Figure 21: Bluesky 1M Full-Text SQL Showdown vs DuckDB 2.0.1](figures/fig21_inverted_sql_showdown.png)

*图 21：(a) 5 条真实 Bluesky 1M 全文 SQL 在 4 种引擎配置下的热态中位延迟（毫秒，对数坐标）；(b) `DirectFst` 与 `BlockFst` 混合倒排相对 `DuckDB 2.0.1` 的端到端加速比。*

| 查询 | 语义与命中行数 | `DirectFst` (冷 / 热) | `BlockFst` (冷 / 热) | `PAX` 无索引 (冷 / 热) | `DuckDB 2.0.1` (冷 / 热) | `.pst` 读取 | `raw_json` 读取 | 相对 DuckDB 热态加速 |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`FTQ1`** | 稀有词 `00056` (`df=2`) + 均值 | **`0.148 / 0.145 ms`** | `0.182 / 0.187 ms` | `387.4 / 393.2 ms` | `560.1 / 525.2 ms` | **`0 B`** | `61.1 KB` | **`2,807× – 3,624×`** |
| **`FTQ2`** | 中等词 `000` (FOR-Delta, 164 行) | **`0.553 / 0.545 ms`** | `0.579 / 0.599 ms` | `382.7 / 387.3 ms` | `543.8 / 522.9 ms` | `421 B` | `5.03 MB` | **`873× – 959×`** |
| **`FTQ3`** | 高频词 `edit` (Roaring, 35,195 行 仅计数) | **`0.560 / 0.437 ms`** | `0.767 / 0.599 ms` | `382.4 / 380.6 ms` | `544.6 / 520.7 ms` | `53.1 KB` | **`0 B`** | **`869× – 1,192×`** |
| **`FTQ4`** | 混合 `AND` (`edit` ∩ `100`, 134 行) | **`0.623 / 0.598 ms`** | `0.769 / 0.763 ms` | `423.4 / 422.9 ms` | `630.2 / 605.4 ms` | `54.0 KB` | `3.96 MB` | **`793× – 1,012×`** |
| **`FTQ5`** | `OR` (`000` ∪ `100`) + 最近 30s (209 行) | **`0.894 / 0.885 ms`** | `1.006 / 0.978 ms` | `91.2 / 91.0 ms` | `224.3 / 220.5 ms` | `1.14 KB` | `6.07 MB` | **`226× – 249×`** |

> **公平性透明说明**：
> - `FTQ3` 的高频词 `edit` 来自历史突变负载的标记文本 `[jsonbench edit NNNNN]`（回放 37,500 次编辑后净存活 35,195 行），真实反映了回放后的词频密度；
> - DuckDB 2.0.1 本身不内置 ClickHouse 风格的原生倒排索引，因此对比的是“列存全文正则扫描 vs. 倒排索引下推”；同时对照 **`PAX-no-inv`（`380–423 ms`）** 清晰剥离出了索引本身的 **`103×–2,713×`** 净增益（有趣的是，即使在无倒排的纯扫描下，我们的零分配流式 JSON + PAX 扫描也比 DuckDB 的 `json_extract_string + regexp_matches` 快 **1.3×–2.4×**！）。

---

## 4. 一键复现指南

```bash
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH"

# 1. 全工作区测试（44 项全绿）与严格 Clippy
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 2. 编译 release 并运行 Stage 4 消融 + 全文 SQL 基准（复用 bench-data/jsonbench-run）
cargo build --release -p lsm-jsonbench
target/release/lsm-jsonbench run-inverted bench-data/jsonbench-run
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_inverted.py bench-data/jsonbench-run

# 3. 重绘全部 3 张 Stage 4 出版级图表（Fig 19–21，300 DPI）
uv run --with matplotlib --with numpy scripts/plot_stage4_figures.py
```
