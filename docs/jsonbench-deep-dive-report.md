# Bluesky 1M JSONBench 深度实证报告：`asterix-lsm + Apache DataFusion` vs. `DuckDB 2.0.1`

> **实验主题**：将 Stage 2 实现的 **Mutable Delete-Bitmap + 二级索引批查回表 + Range Filter + Apache DataFusion** 置于真实半结构化事件流（ClickHouse JSONBench Bluesky 100 万条真实 `create/update/delete` JSON 事件 + 5 万次历史随机修改/删除）下，与 **DuckDB v2.0.1**（无索引列存扫描版 `duckdb-scan` 与主/二级 ART 索引版 `duckdb-indexed`）进行同台客观对决，并同步修复 Stage 2 代码审查中发现的两处并发锁瓶颈。
>
> **原始数据与可复现产物**：
> - 实验规约：[SPEC-JSONBENCH.md](../SPEC-JSONBENCH.md)
> - 完整原始数据与 `EXPLAIN ANALYZE` 计划：[docs/jsonbench-raw-report.md](jsonbench-raw-report.md)
> - 结构化 CSV 指标：[jsonbench-comparison.csv](jsonbench-comparison.csv) · [jsonbench-lsm.csv](jsonbench-lsm.csv) · [jsonbench-duckdb.csv](jsonbench-duckdb.csv)
> - 图表复现脚本：[scripts/plot_jsonbench_figures.py](../scripts/plot_jsonbench_figures.py)

---

## 0. 执行摘要（Executive Summary）

Stage 2 的合成 `tweets` 基准验证了 Chen Luo 博士论文第 4 章在理想条件下的理论收益。但合成数据集往往隐藏真实生产系统的尖锐边角：不规则嵌套 JSON、非单调的主键分布、原生的 `create/update/delete` 乱序状态变迁，以及面向列存 OLAP 标杆（DuckDB 2.0）的直接竞争压力。

本阶段完成了两项工作：**Part A** 修复了代码审查暴露的两处并发大锁并补齐 3 个魔鬼边界测试；**Part B** 在 1,000,000 条真实 Bluesky 事件 + 50,000 次历史在线突变构成的 **943,687 条存活记录** 上，跑通了 `asterix-lsm + DataFusion 56.0.0` 与 `DuckDB v2.0.1`（4 种配置）的全量逐行等价对打。核心实证结论如下：

1. **二级索引高选择性点查与 Index-Only 覆盖查询：`asterix-lsm` 全面击穿 DuckDB 2.0（含 ART 索引版）**
   - 在按用户 DID 回表聚合 150 条原始 JSON（`JQ3`）时，`asterix-lsm` 仅读取 **12 个主表块**，冷/热中位延迟 **`1.17 ms / 0.71 ms`**，比无索引 DuckDB 快 **`18.8× / 18.4×`**，比启用 DID ART 二级索引的 DuckDB 仍快 **`5.1×–5.7×`（冷态）与 `2.0×–2.1×`（热态）**。
   - 在 Index-Only 计数（`JQ4`）上，`asterix-lsm` 实现 **0 次主表块读取**，冷/热延迟低至 **`0.31 ms / 0.20 ms`**，比无索引 DuckDB 快 **`42.8× / 59.3×`**，比 ART 索引版 DuckDB 快 **`7.3×–7.8×`（冷态）与 `5.0×–5.3×`（热态）**。
2. **全表列式聚合：`DuckDB 2.0` 以 15×–194× 绝对统治，且暴露了行存 LSM 的 LRU 缓存颠簸**
   - 在 `JQ1`（全表 `GROUP BY collection`）上，DuckDB 仅扫字典编码的单列，热态耗时 **`3.59–3.80 ms`**；行存 `asterix-lsm` 必须解码全部 80,453 个包含平均 ~480 B 原始 JSON 的数据块，耗时 **`661.9 ms`**（慢 ~183×–194×）。
   - 同时观测到 `asterix-lsm` 在全表扫描类查询（JQ1/JQ2/JQ5/JQ6）的热态反而比冷态略慢（如 `661.9 -> 694.5 ms`），直接定位为 **256 MiB Sharded LRU 缓存面对 480+ MB 顺序扫描发生的经典 LRU Thrashing**。
3. **最大架构意外（JQ5）：真实数据上的“主键-时间正交陷阱”**
   - 在 Stage 2 合成表（顺序 `id` 与 `created_ts` 强相关）上，`MutableBitmap` 实现了 **97.1%（34/35）** 历史 SSTable 剪枝；但在 Bluesky 真实数据中，主键为 AT-URI `"{did}/{collection}/{rkey}"`，字典序按用户 DID 分布，**与 `time_us` 完全正交**。
   - Partitioned Leveling Compaction 按 DID 切分重排 L1–L3，彻底打碎了深层 SSTable 的时间局部性，导致即使跳过 `36.03k` 条位图过期项，`JQ5` 仅剪掉 **9/83（10.8%）** 组件（读取 `71,464` 块，耗时 `293.7 ms`）。而 DuckDB 按插入/时间顺序组织 Row Group，仅扫 **`1/10` 行组（`6.7 ms`）**。
4. **意外彩蛋（JQ6）：在 DuckDB 2.0 上复现了 Chen Luo Ch.4 的“原地更新 Zone-Map 污染定理”**
   - `duckdb-scan` 使用原地 `UPDATE` 执行 37,500 次历史编辑，把新时间戳写进老行组，污染了所有历史行组的 `max(time_us)`，导致最近 30 秒查询 `JQ6` 被迫扫满 **`10/10` 行组**（`31.9 ms`，`JQ6-json` `82.0 ms`）。
   - `duckdb-indexed` 使用 `INSERT OR REPLACE`（内部标记旧行删除 + 新行追加至尾部新行组，总行组从 10 增至 11），保护了老行组 Zone Map，使 `JQ6` 仅扫 **`3/11` 行组**（`15.0 ms`，`JQ6-json` `29.6 ms`，快 **2.1×–2.8×**）。
5. **5 万次历史单条持久化更新：三树独立 WAL 的 APFS `fsync` 天花板**
   - `asterix-lsm`（1 op/txn）达到 **`87 ops/s`（p50 `11.95 ms`，p99 `18.40 ms`）**，比无索引 DuckDB 单条全表扫描更新（`40 ops/s`，p99 `43.98 ms`）快 **2.2×**；但因为 `primary`、`pki`、`secondary_did` 各自同步独立 WAL，每笔写入串行触发 **3 次 APFS `sync_data()`（`~4 ms × 3`）**，大幅落后于单 WAL + ART 索引的 `duckdb-indexed`（`2,181 ops/s`，p50 `0.47 ms`）。这用硬数据论证了多树引擎共享 WAL + Group Commit 的工程必然性。

---

## 1. Part A：并发锁瓶颈修复与魔鬼边界测试

在进入真实大规模基准前，针对 Stage 2 代码审查暴露的两处并发大锁隐患完成了定点手术，并新增 3 项硬核并发/故障恢复测试，全工作区通过 `cargo test --workspace` 与 `cargo clippy --workspace --all-targets -- -D warnings`（零警告）：

| 修复项 | 源码位置 | 原隐患 | 修复方案 | 回归验证测试 |
| :--- | :--- | :--- | :--- | :--- |
| **`DB::scan_filtered` 持锁读盘** | [crates/lsm-engine/src/db.rs](../crates/lsm-engine/src/db.rs) | 扫描整个磁盘 SSTable 期间全程持有 `self.inner.state.lock()`，阻塞并发写入、MemTable 切换与 Compaction 安装 | 仅在锁内抓取 `MemTable` / `Immutable` / SSTable 句柄与 `MutableBitmap` 的 `Arc` 快照后立即释放锁；磁盘 I/O 与原子位图校验完全无锁并行 | `scan_filtered_does_not_block_concurrent_writers`（`lsm-engine/tests/stage2.rs`） |
| **`Dataset` 表级独占写锁** | [crates/lsm-table/src/dataset.rs](../crates/lsm-table/src/dataset.rs) | 使用 `healthy: RwLock<bool>` 作为整张表的粗粒度写互斥锁，导致不同主键的并发写入被迫串行 | 替换为 `AtomicBool` 健康标记 + **256 路分片主键条带锁（Striped `Mutex<()>`）**，同主键保序、异主键高并发 | `dataset_reconcile_recovers_partial_multi_tree_crash`（`lsm-table/tests/dataset_model.rs`） |
| **Side-file ABA 竞态边界** | [crates/lsm-engine/src/db.rs](../crates/lsm-engine/src/db.rs) | Compaction 进行中若发生“删除旧版 -> 同键重新插入新版”，须严格依靠 `delete_seq > entry_seq` 防止误杀新写入 | 保持单调序列号判定不变量，构造 Compaction 期间跨版本 Delete + Reinsert 的确定性 ABA 压测 | `side_file_aba_delete_then_reinsert_during_compaction`（`lsm-engine/tests/stage2.rs`） |

---

## 2. 实验设计、数据集画像与公平性控制

### 2.1 真实半结构化工作负载（Bluesky 1M + 50k 历史突变）

基准采用 ClickHouse 官方 JSONBench 公开的真实 Bluesky Firehose 数据分片 [`bluesky/file_0001.json.gz`](https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz)（压缩后 129 MB，原始 NDJSON **480,778,277 字节**，SHA-256 `2e781e75...0aa2`）：

- **阶段 1 — 100 万条原生事件流回放（Native Replay）**：
  - 时间跨度：`1732206349000167` 至 `1732207162789926`（约 **813.8 秒**，微秒级真实时间戳，0 处相邻逆序）。
  - 真实事件构成：**954,611 `create`**、**33,212 `delete`**、**6,849 `update`**、**5,328 `identity`**。
  - 主键设计为标准 AT-URI：`pk = "{did}/{collection}/{rkey}"`（`identity` 事件映射为 `"{did}/__identity/self"`）。原生回放中共有 `10,499` 条更新/删除命中当前存活键，回放结束后剩余 **956,187** 条存活记录。
  - 所有引擎完整保留原始 `raw_json` 负载（平均 ~480 B/条），从同一份确定性 CSV（`native.csv`）加载。
- **阶段 2 — 50,000 次历史在线随机突变（Historical Churn）**：
  - 从前 50 万条事件创建的历史存活键中不放回抽取 **37,500 条 post/profile 编辑**（同时更新 `raw_json` 与最新 `time_us`）+ **12,500 条 post/like 删除**，模拟真实社交媒体“老帖被编辑/删帖”的在线随机突变负载。
  - 全部操作完成后，最终存活数据集精确为 **943,687 行**。
  - 突变期间，`asterix-lsm` 在 `MutableBitmap` 中共标记了 **50,000** 条磁盘旧版本，其中 **29** 条标记命中了正在运行的后台 Compaction 并进入 Side-file 队列，**15** 条被精确迁移至输出 SSTable 位图。

### 2.2 对比引擎配置与正确性铁律

| 引擎配置 | 存储与索引结构 | 原生回放方式 | 50k 历史突变方式 | SQL 执行引擎 |
| :--- | :--- | :--- | :--- | :--- |
| **`asterix-lsm`** | 3 棵 Partitioned Leveling LSM 树（`primary` 16 MiB MemTable / 256 MiB Sharded LRU + `MutableBitmap` + `SideFile`；`pki`；`secondary_did`） | 逐条 `apply()`，缓冲 WAL + 结束 flush/compact drain | 逐条 `apply()`，**3 棵树各自同步 WAL (`sync_wal=true`)** | Apache DataFusion 56.0.0（1 分区，自定义 Pushdown `ExecutionPlan` + `json_get_str` UDF） |
| **`duckdb-scan`** | DuckDB v2.0.1 原生列存表（v2.0.0 存储格式，无主键/二级索引） | 50k 批事务分波 `MERGE` | `single`（1 op/txn `UPDATE`/`DELETE`）与 `microbatch`（1,000 ops/txn） | DuckDB v2.0.1（`threads=1`） |
| **`duckdb-indexed`** | DuckDB v2.0.1 列存表 + **`PRIMARY KEY (pk)` ART 索引** + **`idx_did (did)` ART 二级索引** | 50k 批事务分波 `MERGE`（实时维护双 ART） | `single`（1 op/txn `INSERT OR REPLACE`/`DELETE`）与 `microbatch`（1,000 ops/txn） | DuckDB v2.0.1（`threads=1`） |

> [!IMPORTANT]
> **严格等价性校验与环境透明披露**：
> 1. **943,687 行逐字段全量比对通过**：所有 5 个最终数据库导出的排序后存活全集与内存参考模型完全一致；7 条 SQL（`JQ1`–`JQ6` + `JQ6-json`）在全部 5 个引擎的每次冷/热采样中均与精确整数分子/分母参考值 **100% 匹配**。
> 2. **硬件与共享宿主说明**：测试在 Apple M5（10 核，32 GiB RAM，macOS 26.5.1，Rust 1.100.1）上串行执行（所有编译与测试均在基准启动前结束）。启动前 2 秒采样显示宿主空闲 CPU 介于 47.6%–79.5%（桌面/后台进程存在轻度活动），因此以下数据反映的是**真实共享开发机环境**下的串行对比，而非隔离裸金属实验室数据；所有跨数量级的架构差异（5×–194×）均远大于宿主噪声幅度。

---

## 3. SQL 查询延迟全景：LSM 二级索引与列存 OLAP 的分水岭

![Figure 9: Bluesky 1M JSONBench SQL Latency](figures/fig9_jsonbench_query_latency.png)

*图 9：(a) 7 条真实 Bluesky SQL 查询的冷态中位延迟（对数坐标，单条突变后数据库）；(b) 热态相对加速比边界（以 `1x` 为分界线，向右为 `asterix-lsm` 胜出，向左为 `DuckDB 2.0.1` 胜出）。*

### 3.1 完整冷/热中位延迟对比表（单位：ms，3 轮冷/热对中位数）

| 查询 | 查询特征与返回行数 | `asterix-lsm` (冷 / 热) | `duckdb-scan` (冷 / 热) | `duckdb-indexed` (冷 / 热) | LSM 读主表块 | 胜出方与热态倍率 |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **`JQ1`** | 全表 `GROUP BY collection TOP 10` (10 行) | `661.86 / 694.48` | `4.29 / 3.80` | `4.42 / 3.59` | `80,453` | **DuckDB 快 183×–194×** |
| **`JQ2`** | 过滤 `COUNT(DISTINCT did)` (10 行) | `616.56 / 677.15` | `48.31 / 44.66` | `47.00 / 43.33` | `80,453` | **DuckDB 快 15.2×–15.6×** |
| **`JQ3`** | 按 `did` 查 150 条记录 + `AVG(LENGTH(raw_json))` | **`1.17 / 0.71`** | `21.96 / 13.11` | `6.63 / 1.53` | **`12`** | **LSM 快 2.1× (ART) / 18.4× (Scan)** |
| **`JQ4`** | 按 `did` Index-Only `COUNT(pk)` (150 行) | **`0.31 / 0.20`** | `13.42 / 11.91` | `2.28 / 1.01` | **`0`** | **LSM 快 5.0× (ART) / 59.3× (Scan)** |
| **`JQ5`** | 历史前 30s `time_us < T0+30s` 分组聚合 (13 行) | `293.73 / 355.13` | `6.71 / 5.50` | `7.04 / 5.74` | `71,464` | **DuckDB 快 61.9×–64.5×** |
| **`JQ6`** | 最近 30s `time_us >= T1-30s` 帖子聚合 (38,039 行) | `147.86 / 197.69` | `31.95 / 20.29` | `14.97 / 12.24` | `34,626` | **DuckDB 快 9.7× (Scan) / 16.1× (ART)** |
| **`JQ6-json`** | `JQ6` + `$.commit.record.text <> ''` (37,929 行) | `239.85 / 301.38` | `81.99 / 68.61` | `29.61 / 26.66` | `34,626` | **DuckDB 快 4.4× (Scan) / 11.3× (ART)** |

### 3.2 发现一：为什么 `asterix-lsm` 在 `JQ3/JQ4` 能打赢开了 ART 二级索引的 DuckDB 2.0？

从 `EXPLAIN ANALYZE`（见 [jsonbench-raw-report.md](jsonbench-raw-report.md)）可以清晰看到两者的物理执行差异：

- **在 `JQ3`（按 DID 查询 150 条记录并计算原始 JSON 长度均值与时间极值）上**：
  - `asterix-lsm` 下推至 `BlueskySecondaryIndexExec(batched=true, stateful=true, index_only=false)`。由于 Bluesky 的主表键 `pk = "{did}/{collection}/{rkey}"` 恰好以 `did` 为前缀，这 150 条记录在主表 LSM SSTable 中高度聚集，经 Batched Point Lookup + Stateful Cursor 批量回表后**仅需读取 12 个主表块**，冷态 `1.17 ms`、热态 `0.71 ms`。
  - `duckdb-indexed` 虽然成功走了 `Index Scan`（`Row Groups Scanned: 0 / 11`），但 DuckDB 的底层是按插入时间组织的行组列存，同一个用户的 150 条帖子分散在不同时刻的多个行组与变长字符串页中；通过 ART 查出 `row_id` 后随机跳转到不同行组解压 `raw_json` 与 `time_us`，冷态需要 **`6.63 ms`（慢 5.7×）**，热态仍需 **`1.53 ms`（慢 2.1×）**。
- **在 `JQ4`（Index-Only `SELECT COUNT(pk) WHERE did = ...`）上**：
  - `asterix-lsm` 的 DataFusion Provider 识别到投影仅含 `pk`，触发 `index_only=true`，完全跳过 `primary` 树（`primary_block_reads=0`），仅扫描紧凑有序的 `secondary_did` 范围并对照极小的 `pki` 校验有效性，冷态 **`0.31 ms`**、热态 **`0.20 ms`**。
  - `duckdb-indexed` 的 ART 索引并不内嵌主键可见性/MVCC 全部元数据，仍需经 `Index Scan` 验证行可见性与统计计数，冷态 `2.28 ms`（慢 **7.3×**）、热态 `1.01 ms`（慢 **5.0×**）；无索引的 `duckdb-scan` 则被迫扫描全表 10/10 行组，耗时 `13.42 / 11.91 ms`（慢 **42.8× / 59.3×**）。

### 3.3 发现二：全表聚合差距（JQ1/JQ2）与行存 LRU 缓存颠簸诊断

在 `JQ1` 与 `JQ2` 上，列存与行存的物理鸿沟一览无遗：
- `JQ1` 仅需 `collection` 一列（基数仅 15），DuckDB 在列存字典压缩块上以向量化执行完成 94.3 万行分组仅需 **`3.59–4.29 ms`**；而行存 `asterix-lsm` 必须读取并解码全部 `80,453` 个 4 KiB 块（包含每行 ~480 B 的 `raw_json`），仅存储扫描便消耗 ~650 ms（DataFusion 的 `AggregateExec` 仅占 `8.43 ms`！）。
- **细心的读者会发现一个有趣现象**：`asterix-lsm` 在 `JQ1/JQ2/JQ5/JQ6` 上**热态比冷态慢了 5%–33%**（如 JQ5 `293.7 -> 355.1 ms`），而在 `JQ3/JQ4` 上热态却稳定快了 **35%–39%**。检查 [crates/lsm-jsonbench/src/dataset.rs](../crates/lsm-jsonbench/src/dataset.rs#L61-L66) 即可一针见血定位原因：
  - `primary` 配置的 `block_cache_bytes = 256 MiB`，而 `primary` 全表解压后的有效数据块总体积超过 **480 MiB**。
  - 当全表或大半表扫描（`71k–80k` 块）连续执行时，工作集远超 256 MiB，触发经典的 **LRU Sequential Scan Thrashing（顺序扫描缓存颠簸）**：冷态首次扫描时缓存为空、前 256 MiB 零淘汰；紧接着的热态扫描因队列头部早已在上一轮末尾被挤出，命中率近乎 0%，同时每读一块都要额外付出 **LRU 分片加锁 + 淘汰旧块 + 释放 `Arc<Vec<u8>>`** 的开销！
  - 这为后续工程优化指明了明确方向：**顺序扫描应当支持 `fill_cache = false` 旁路或 Scan-Resistant 缓存策略（如 S3-FIFO / TinyLFU / Clock-Pro）**。
- 此外在 `JQ6-json` 上，DataFusion `FilterExec` 执行标量 `serde_json` UDF 提取 `$.commit.record.text` 耗时 **`109.15 ms`**（`JQ6` `147.9 ms` -> `JQ6-json` `239.9 ms`），而 DuckDB 原生向量化 JSON 提取仅增加 `~15 ms`（`15.0 -> 29.6 ms`），说明半结构化分析中 **JSON 路径下推与 SIMD/列化 Shredding（如 Variant/JSONB 列拆解）** 与存储剪枝同等重要。

---

## 4. 真实数据上的两大 Zone-Map 架构发现（Fig 11）

![Figure 11: Real-World Zone-Map Physics](figures/fig11_jsonbench_pruning_orthogonality.png)

*图 11：(a) LSM Range Filter 在 Stage 2 合成表（主键与时间强相关）与 Bluesky 真实数据（DID 主键与时间正交）下的组件剪枝率断崖；(b) DuckDB 2.0 在 37,500 次历史编辑后，原地 `UPDATE`（`duckdb-scan`）与删除+尾部追加 `INSERT OR REPLACE`（`duckdb-indexed`）对行组 Zone-Map 剪枝的戏剧性分化。*

### 4.1 发现三：主键-时间正交陷阱（LSM 剪枝从 97.1% 骤降至 10.8%）

对比 Stage 2 报告中的 Fig 7 与本次 Bluesky 实测（Fig 11a），我们得到了整个项目最具生产警示意义的结论：

- **Stage 2 合成 `tweets` 表**：主键 `id` 按时间单调自增，因此即使经过 Partitioned Leveling 按 `id` 范围切分，每个 L1/L2 SSTable 仍然天然对应一段极窄的 `created_ts` 区间。在叠加 `MutableBitmap` 消除历史更新导致的区间膨胀后，历史 7 天查询剪掉了 **34 / 35（97.1%）** 的组件，仅读 **399 块（`2.02 ms`）**。
- **Bluesky 1M 真实数据**：自然主键是 AT-URI `"{did}/{collection}/{rkey}"`，按用户 DID 字典序排列，与事件时间戳 `time_us` **统计独立（完全正交）**。
  - 虽然新落盘的 L0 SSTable 仍保持了“按 flush 时刻自然分桶”的时间局部性（因此查询末尾 30 秒的 **`JQ6` 仍成功剪掉了 46 / 83 = 55.4% 的组件**，将主表块读从 `80,453` 砍半至 `34,626`）；
  - 但一旦进入后台 **Partitioned Leveling Compaction**，来自 813 秒全程的不同用户记录按 `did` 范围归并进各个 L1–L3 SSTable，**每个深层 SSTable 的 `[min(time_us), max(time_us)]` 都被拉宽至几乎覆盖整个 813 秒跨度**！
  - 结果在查询历史前 30 秒的 **`JQ5`** 上，尽管 `MutableBitmap` 精准跳过了 `36,030` 条被修改/删除的旧条目，LSM 依然只能剪掉 **9 / 83（10.8%）** 的组件（多为近期 L0 文件），被迫读取 **`71,464` 块（`293.7 ms`）**。
  - 与此相反，DuckDB 没有任何按 `did` 的全局重排，其 122,880 行/组的 Row Group 天然保持了原始流入的时间顺序，因此 `JQ5` 精准命中 **`1 / 10` 行组（`6.7 ms`，快 45×）**。

> [!TIP]
> **对存储引擎架构设计的直接启示**：
> **Component-level Range Filter（Zone Map）有效的前提是“Compaction 策略不破坏该过滤列的局部性”**。这解释了工业界两条经典设计路线：
> 1. **AsterixDB 路线**：对时间相关过滤表使用 **Full-Component Tiering / Correlated Merge Policy**，按时间批次保留组件边界而非跨时间范围做 Key-Range Leveling；
> 2. **ClickHouse / Apache Doris / Snowflake / Time-Series LSM 路线**：将 `time_bucket` 或 `created_date` 作为分区键或主键前导列（如 `(time_bucket, did, rkey)`），强制物理聚簇与时间轴对齐。

### 4.2 发现四：意外彩蛋 — DuckDB 2.0 在 `JQ6` 上的原地 `UPDATE` Zone-Map 污染

本实验原本只期望在 LSM 上观察 Zone-Map 污染，却在 DuckDB 2.0 的 `EXPLAIN ANALYZE` 里挖出了一个教科书级的列存彩蛋（图 11b）：

- 历史突变阶段对前 50 万行中的 37,500 条记录执行了编辑，将其 `time_us` 更新为**最新时间戳**。
- **`duckdb-scan` 使用标准 `UPDATE bluesky SET time_us = ?, raw_json = ? WHERE pk = ?`**：
  - DuckDB 在旧行组内就地覆盖/挂接更新版本，结果老行组（RG 0–4）的 `max(time_us)` 元数据被拉高到最新时间！
  - 对于 `JQ5`（`time_us < T0+30s`），由于只检查 `min(time_us)`，老行组下界未变，仍只扫 `1/10` 行组（`6.7 ms`）；
  - 但对于 **`JQ6`（`time_us >= T1-30s`）**，所有被污染的旧行组 `max(time_us)` 全部越过阈值，导致 Zone Map 彻底失效，被迫扫满 **`10 / 10` 行组（`Data Read: 4.4 MB`）**，`JQ6` 耗时 **`31.95 ms`**，`JQ6-json` 暴涨至 **`81.99 ms`**！
- **`duckdb-indexed` 使用 `INSERT OR REPLACE`（内部实现为 Delete Vector 标记旧行 + 追加新行到尾部新行组）**：
  - 仔细看 `EXPLAIN ANALYZE`：总行组数从 `10` 变成了 `11`，老行组里的旧版本仅被标记删除，新版本集中落入尾部新行组，老行组的 `max(time_us)` 保持干净！
  - 结果 `JQ6` 与 `JQ6-json` 仅扫描 **`3 / 11` 行组（`Data Read: 524.2 kB`，减少 8.4×）**，延迟分别降至 **`14.97 ms`（快 2.1×）** 与 **`29.61 ms`（快 2.8×）**！

**跨引擎共振**：无论是行存 LSM（Chen Luo Ch.4 的 `MutableBitmap`）还是现代列存 OLAP（DuckDB 2.0 的 Delete + Tail Append），**“用删除标记隔离旧版本 + 禁止把新时间戳原地覆写进历史块/行组”是保护时间 Zone Map 不被更新污染的普适物理定律。**

---

## 5. 写入回放与 5 万次在线突变剖析（Fig 10）

![Figure 10: Bluesky 1M Replay Ingestion & 50k Historical Online Mutations](figures/fig10_jsonbench_mutations_and_ingest.png)

*图 10：(a) 100 万条 Bluesky 原生事件回放吞吐、总耗时与最终磁盘占用；(b) 50,000 次历史在线随机编辑/删除的持久化吞吐（对数坐标）与 P99 延迟。*

### 5.1 100 万条原生事件回放（Bulk Replay）

| 引擎 | 回放耗时 (s) | Drain / 收尾 (s) | 总耗时 (s) | 端到端吞吐 (events/s) | 最终磁盘占用 (MB) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`asterix-lsm`** (3 树, 缓冲 WAL) | `32.99` | `0.45` | `33.44` | `29,905` | `719.01` |
| **`duckdb-scan`** (50k 批 `MERGE`) | `24.40` | `0.002` | `24.41` | `40,975` | `531.12` |
| **`duckdb-indexed`** (50k 批 `MERGE` + 双 ART) | `8.16` | `0.000` | `8.16` | **`122,505`** | **`497.56`** |

- `duckdb-indexed` 在批量回放阶段反超无索引 `duckdb-scan` 达 **3.0×**（`8.16 s` vs `24.41 s`），原因是原生事件流中包含 `40,061` 条 `update/delete` 事件，在每 50k 行一批的 `MERGE` 波次中，主键 ART 索引免去了每次匹配旧键的全表扫描。
- `asterix-lsm` 以逐条流式 `apply()`（而非 50k 批量关系代数 `MERGE`）完成 100 万次主表 + PKI + 二级索引实时更新及全部后台 Compaction，吞吐达 **`29,905 events/s`**（`33.44 s`），磁盘占用 `719 MB`（3 棵未压缩 JSON LSM 树合计，相比 481 MB 原始 JSON 的空间放大率约 `1.49×`）。

### 5.2 50,000 次历史在线持久化更新：三树独立 WAL 的 `fsync` 瓶颈

| 引擎与事务模式 | 每事务操作数 | 总耗时 (s) | 吞吐 (ops/s) | P50 延迟 (ms) | P99 延迟 (ms) | 收尾 Checkpoint (s) | 最终磁盘 (MB) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`duckdb-scan` (single)** | `1` | `1,245.06` | `40` | `23.54` | `43.98` | `1.062` | `531.12` |
| **`asterix-lsm` (single)** | `1` | `571.86` | **`87`** | **`11.95`** | **`18.40`** | `0.486` | `750.66` |
| **`duckdb-scan` (1k batch)** | `1,000` | `58.95` | `848` | `1,165.64` | `1,317.11` | `0.000` | `531.12` |
| **`duckdb-indexed` (single)** | `1` | `22.92` | **`2,181`** | **`0.47`** | **`0.80`** | `0.017` | `519.06` |
| **`duckdb-indexed` (1k batch)** | `1,000` | `7.18` | **`6,964`** | `100.13` | `1,629.93` | `0.046` | `516.70` |

这组数据暴露了极其清晰的工程物理规律：
1. **无索引列存的在线单行更新灾难**：`duckdb-scan (1 op/txn)` 每改一行都要扫描整张 95 万行表，吞吐跌至 **`40 ops/s`**（20 分钟才跑完 5 万次更新，p99 `44 ms`）。即便攒成 1,000 行微批（`848 ops/s`），单批事务尾延迟也高达 **`1.32 秒`**。
2. **`asterix-lsm` 的性能瓶颈定位（3× 独立 APFS `fsync`）**：
   - 尽管 `asterix-lsm` 的单条在线更新比无索引 DuckDB 快 **2.2×**（且 P99 稳定在 `18.40 ms`，无微批长尾），但 **`11.95 ms` 的 P50 延迟** 与单条 DuckDB ART（`0.47 ms`）存在明显差距。
   - 根因直接写在 [crates/lsm-jsonbench/src/dataset.rs](../crates/lsm-jsonbench/src/dataset.rs#L97-L118) 中：为了严格保证崩溃恢复语义，每笔 `mutate()` 依次写入 `primary`、`pki`、`secondary_did` 三棵独立 LSM 树，每棵树各自调用一次 `File::sync_data()`。在 macOS APFS 上，一次落盘屏障耗时约 `3.5–4.5 ms`，**3 次串行 `fsync` 直接吃掉了 `~12 ms` 中的几乎全部时间**（实际内存写入与位图标记不到 0.1 ms）！
   - 相比之下，DuckDB 2.0 仅维护**单一数据库级 WAL 文件**，且在 `wal_autocheckpoint` 配合下每次单条提交仅需单次低开销提交路径，因此在有 PK ART 索引定位时实现了 **`2,181 ops/s`（p50 `0.47 ms`）**。
   - **下一阶段直接可落地的 10×–30× 写入提速路线**：在 `asterix-lsm` 中引入 **Dataset 级共享 WAL（仅记 Primary 逻辑变更，崩溃时由 `reconcile_indexes()` 重建二级索引）+ 并发 Group Commit**，即可将每笔写入的 `fsync` 从 3 次降至 `1/N` 次！

---

## 6. 架构选型矩阵：什么时候用 LSM，什么时候用列存 OLAP？

基于 100 万真实 Bluesky 数据与 5 万次历史突变的同台实测，我们可以给出一张不带滤镜的工程选型对照表：

| 业务场景 | 推荐架构 | 本次实测依据 |
| :--- | :--- | :--- |
| **高选择性二级索引点查 / 用户画像拉取 / 覆盖计数** | **LSM-Tree + Batched Stateful Cursor**（如 `asterix-lsm` / RocksDB / Cassandra） | `JQ3` `0.71 ms`（快 ART DuckDB 2.1×，快无索引 18.4×）；`JQ4` `0.20 ms`（快 ART DuckDB 5.0×，快无索引 59.3×，0 主表读） |
| **全表聚合 / 宽表多维分析 / 即席半结构化 JSON 扫描** | **列存 OLAP**（如 DuckDB / ClickHouse / Doris 列存） | `JQ1` `3.6 ms`（快行存 LSM 194×）；`JQ2` `40–45 ms`（快 15×）；向量化 JSON 提取开销仅 ~15 ms |
| **时间窗口过滤 + 高频历史更新（HTAP / 流批一体）** | **时间分区/前导键 + Delete-Bitmap / Delete-Vector + Append-Only 写入** | 避开两大坑：(1) 主键与时间正交导致 Leveling 打碎 Zone Map（JQ5 `10.8%` vs `97.1%`）；(2) 原地 `UPDATE` 污染旧行组 `max(time_us)`（JQ6 `10/10` vs `3/11` 行组） |
| **高并发在线单条持久化写入（多二级索引）** | **共享 WAL + Group Commit + 延迟/异步索引修复** | 避免多树各自 `sync_data()` 放大 3× 落盘延迟（`87 ops/s` vs 单 WAL `2,181+ ops/s`） |

---

## 7. 一键复现指南

```bash
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH"

# 1. 运行全工作区测试（含 Part A 锁修复与 3 个魔鬼边界测试）与严格 Clippy 检查
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 2. 下载 ClickHouse JSONBench Bluesky 1M 原始数据（129 MB）
mkdir -p bench-data
curl -L -o bench-data/bluesky_file_0001.json.gz \
  https://clickhouse-public-datasets.s3.amazonaws.com/bluesky/file_0001.json.gz

# 3. 编译并运行 asterix-lsm + DataFusion 基准
cargo build --release -p lsm-jsonbench
target/release/lsm-jsonbench prepare bench-data/bluesky_file_0001.json.gz bench-data/jsonbench-run
target/release/lsm-jsonbench run bench-data/jsonbench-run

# 4. 运行 DuckDB 2.0.1 全部 4 种对照配置（scan/indexed × single/1k microbatch）
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_jsonbench.py

# 5. 执行 943,687 行全量等价校验、汇总 CSV 与原始报告，并重绘 Fig 9–11（300 DPI）
uv run python3 scripts/report_jsonbench.py
uv run --with matplotlib --with numpy scripts/plot_jsonbench_figures.py
```
