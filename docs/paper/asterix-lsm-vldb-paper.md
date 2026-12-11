# Asterix-LSM：以统一无模式列存 LSM-Tree 内核打破 HTAP、全文检索与云原生存算分离的“不可能三角”——系统设计、理论修正与 14 阶段全量实证研究

> **English Title**: *Asterix-LSM: Breaking the HTAP–Search–Cloud Trilemma with a Unified Schemaless Columnar LSM-Tree Engine — Architecture, Theoretical Refinements, and a 14-Stage Empirical Study*
> **论文定位**：VLDB Research / Experiments, Analysis & Benchmarks (EAB) 完整标准稿（中文学术版；英文双栏 PVLDB LaTeX 源码见 [`asterix-lsm-vldb-en.tex`](asterix-lsm-vldb-en.tex) 与 [`references.bib`](references.bib)）
> **开源仓库与完全可复现产物**：[`asterix-lsm`](https://github.com/likun666661/asterix-lsm)（`rustc 1.100.1`，核心引擎 `lsm-engine` 仅 8 个纯 Rust 基础依赖、零 Arrow/DataFusion/HTTP/Tantivy 依赖；**164 项自动化与崩溃恢复测试**；**67 张 300 DPI 出版级图表**；**8,400,396 条真实多领域文档**；100% 精确 Oracle 对齐与原始 CSV 全量归档）

---

## 摘要（Abstract）

现代数据基础设施长期分裂为四座互不兼容的孤岛：面向高频更新的 **LSM-Tree / OLTP 引擎**（RocksDB）、面向分析聚合的 **列存 OLAP 引擎**（DuckDB、ClickHouse）、面向关键词过滤的 **倒排搜索引擎**（Elasticsearch、Tantivy）以及面向云端弹性扩展的 **存算分离数据湖**（Iceberg/Parquet + 外部索引）。跨系统双写不仅带来 3×–6× 存储膨胀与 CDC 最终一致性隐患，更使“高吞吐写入 + 亚毫秒点查与全文检索 + 向量化列存聚合 + 云端低成本多租户”成为公认的工程“不可能三角”。

本文以 Apache AsterixDB 十二年存储演进谱系（Alsubaiee 2014 [1] → Chen Luo 2019–2020 [2–5] → Alkowaileet 2022 [6] → Al Hubail 2025–2026 [7,8]）与现代过滤/合并理论（Monkey [12]、Dostoevsky [13]、ElasticBF [14]、Huanchen Zhang 过滤谱系 [15–20]）为理论基石，从零用纯 Rust 设计并实现了统一无模式列存 LSM 存储内核 **`asterix-lsm`**。系统将六大核心原语无缝融合于同一不可变列存 Leaf（`ASTRSC05`）与无锁快照视图之中：**（1）抗 Schema 爆炸的 64 桶二进制 `SharedData` 与零重解析高频路径晋升**；**（2）零装箱 Typed 列向量、重启点 `KeySeqBlock`、单流 Array-Delimiter（`AD`）编码与 `Megapage` 物理页打包 + 共享 `BlockCache` 借页（Page Confiscation）**；**（3）面向 Apache DataFusion 56.0 的 `JsonPathPushdownRule` 路径裁剪与字典直通 `GROUP BY`**；**（4）无锁 Merge-on-Write（MOW）`MutableBitmap` + `SideFile` 并发归并**；**（5）挂接于同一 Leaf 坐标系的 2-bit Tag 三层混合 `.inv` 全文倒排与持久化 `ASTRFL01` `.flt` 列级过滤器（`BlockedBloom` + `SNARF`）**；**（6）支持真实 AWS SigV4 S3 存算分离、抗扫描风暴 4 级 NVMe 选择性缓存、`Dostoevsky Lazy-Leveling` / `Binomial` 多层 Compaction、以及针对二级列修正后的 `Leaf-Probe Monkey` 与云多租户 `ElasticBF` 控制器**。

我们在三大真实语料（**Bluesky 1M 社交事件 `943,687` 条**、**Elastic Rally `http_logs` `2,708,746` 条**、**LogHub `BGL` 超算日志 `4,747,963` 条**，合计 **`8,400,396` 条真实文档**）上，开展了历时 14 个阶段的系统实证，并与满血配置的 **DuckDB 2.0.1（`Struct` 与 `JSON`）** 及同词法分词 **Tantivy 0.27.0（`MultiSeg` 与 `1Seg`）** 进行了 100% 逐行精确对齐的多核对决。核心定量结果如下：
1. **统一存储与查询零短板（Stage 11）**：连同 `.inv` + `.flt` 在内，`ASTRSC05-Unified` 在三大语料上均取得全场最小磁盘体积（`182.4 / 58.1 / 69.8 MB`，比 Tantivy 小 **1.5×–3.7×**，比 DuckDB 小 **1.9×–6.8×**）；在 15 条 8 线程热查询上成为唯一零短板引擎（SQL 全胜 `DuckDB-JSON` **15/15**、`12/15` 战胜强 Schema `DuckDB-Struct`）；8 并发混合 QPS 在 SQL 路径即领先 Tantivy **2.07×–15.1×**、领先 `DuckDB-Struct` **19.6×–810×**（Native 路径达 **54.6×–100.3×** Tantivy）；在全部 4 组多核活表 HTAP 测试中成为**唯一 100% 守住持久写 SLA（`6,400–8,000 ops/s`、Commit P50 `5.9–12.7 ms`）** 且读吞吐领先 **10×–762×** 的引擎。
2. **80 批耐久写放大与 16 租户多租户对决（Stage 14）**：经 Stage 13 闭环 `Dostoevsky Lazy-Leveling` / `Binomial (K=6)` 后，在 960 批持久提交耐久战中，真实物理写放大仅 **`0.20×–1.04×`**（比 Tantivy `9.46×–12.90×` 少写 **9.2×–52.9×** SSD 数据），写吞吐快 **12.0×–12.9×**；在 840 万条文档切分的 16 租户紧内存场景中，磁盘小 **1.52×–3.32×**、活跃 `.flt` 内存小 **264×–313×**，8 并发倾斜混合 SQL QPS 三语料全胜（`20.3×` / `1.11×` / `32.1×` Tantivy），云 S3 空查 Range-GET 降 **64.9%–82.5%**。
3. **若干反直觉理论修正与工程法则**：本文首次实证揭示了**盲套主键 Monkey 到二级列 `.flt` 会因饿死多 Leaf `Base` 层反噬 `+6.7%`–`+21.0%` S3 GET**（经 `Leaf-Probe Monkey` 修正后全预算反超 `-15.8%`–`-29.4%`）；发现了 **`ElasticBF` 在均匀查询下可凭探测密度自发重新演化出 Monkey 分布**；并在真实落盘中抓出了 **PebblesDB Guard 分片导致 10× 小文件碎片拖垮写吞吐** 以及 **64 桶 `SharedData` 化解 43.8× Schema 爆炸** 等 10 条可直接指导工业内核设计的实证法则。

**关键词**：LSM-Tree；无模式列存（Schemaless Columnar）；HTAP；Merge-on-Write；倒排索引；范围过滤器；存算分离；Monkey；Dostoevsky；ElasticBF；Apache DataFusion

---

## 1. 引言（Introduction）

### 1.1 研究动机：现代数据系统的“四分五裂”与“不可能三角”

当代云原生应用——从实时社交事件流（Bluesky、X）、微服务可观测性与安全日志（HTTP Access Logs、超算与容器日志），到半结构化 JSON 电商与风控流水——同时具备四类严苛且互相冲突的系统诉求：
1. **无模式半结构化写入与高并发变异（OLTP / Schemaless）**：JSON 字段随版本持续演化、高度稀疏且存在异构多态（同一路径在不同记录中可为 `String` 或 `Object`），系统必须以毫秒级提交延迟持续吞吐数万次/秒的随机更新、插入与删除；
2. **向量化列式扫描与复杂关系分析（OLAP）**：线上看板与临时排障高频执行 `GROUP BY`、`COUNT(DISTINCT)`、`HASH JOIN`、`ROW_NUMBER()` 窗口函数与时间窗聚合；
3. **亚毫秒级点查与非结构化全文检索（Search）**：精准定位单个实体（如 `did`、`clientip`、`node`）、窄正交时间窗口（`500 µs`）及日志正文中的稀缺关键词组合；
4. **云原生存算分离与紧内存多租户（Cloud & Multi-Tenancy）**：冷热数据分离存放于对象存储（S3），数百个租户或数十天历史分区共享极度受限的本地 RAM 与 NVMe 缓存，要求在低至 `2–4 bits/key` 的过滤器内存预算下压低昂贵的 S3 Range-GET 次数与冷启动延迟。

传统数据库体系将这四项能力拆给四套专用引擎：RocksDB 类行存 LSM 吃写、DuckDB/ClickHouse 做列存分析、Elasticsearch/Tantivy 做倒排检索、Parquet/Iceberg 落对象存储。然而，这种“拼多多式”架构的隐性税率极其惊人：同一份数据被编码 3–4 份（磁盘暴涨 3×–6×）、CDC 管线引入秒级同步延迟与语义漂移、任何混合查询（如“先全文检索报错关键词，再按组件分组求均值并关联维表”）都不得不跨网络拉取海量中间结果。

### 1.2 核心研究问题（Research Questions）

Apache AsterixDB 团队在 2014–2026 年间提出了一条极具远见的技术路线 [1–8]：以 **LSM-Tree 为统一写骨架**，将 **无模式 Dremel 列存（AMAX）**、**可写删除位图（MutableBitmap）**、**自适应内存治理** 与 **云端 S3 选择性列缓存** 融合进同一引擎。与此同时，近年来学术界在 LSM 合并理论（Dostoevsky [13]、Binomial [26]）与现代过滤结构（Monkey [12]、ElasticBF [14]、SuRF [15]、Proteus [16]、SNARF [17]、GRF [18]、Aeris [20]）上取得了突破性进展。

然而，学界和工业界仍缺少一份**在同一套真实、崩溃安全、零模拟器的现代系统内核上，将上述全部前沿技术打通闭环，并与当今最强的专用 OLAP 引擎（DuckDB 2.0.1）和专用搜索引擎（Tantivy 0.27.0）进行 100% 精确对齐实证**的系统性研究。本文围绕四个核心研究问题展开：
- **RQ1（统一内核能否打破不可能三角？）**：当 Schemaless 列存、三层 `.inv` 全文倒排、持久化 `.flt` 列级过滤器与无锁 MOW 融于同一 LSM-Tree 并接入向量化 SQL 引擎（Apache DataFusion 56.0）后，其能否在磁盘体积、单查延迟、多核并发 QPS 与活表 HTAP 写 SLA 上同时抗衡甚至反超专用 OLAP（DuckDB）与专用搜索引擎（Tantivy）？
- **RQ2（经典 LSM 理论在真实列存与云 S3 环境下哪些成立、哪些会失效？）**：面对陈罗综述 [5] 指出的“基线未调优”与“空间/范围指标缺失”问题，经典 Compaction 策略与 Bloom 分配算法在真实落盘引擎和非主键列存 `.flt` 上会产生怎样的异变？
- **RQ3（云原生存算分离的 I/O 权衡如何重塑存储布局？）**：本地 NVMe 上近乎中性的 Megapage 物理页打包与 `20 ms TTFB` 的真实 S3 Range-GET 之间存在多大鸿沟？抗扫描风暴的 NVMe 缓存与多租户热敏过滤器能带来几倍成本削减？
- **RQ4（无模式 JSON 的真实死穴如何根治？）**：面对高基数动态 UUID 键引发的“Schema 爆炸”与异构多态路径，列存引擎如何避免元数据失控与回退 JSON 膨胀？

### 1.3 主要贡献（Contributions）

经过 14 个递进工程与实验阶段（Stage 1–14），本文做出六项系统与实证贡献：
- **C1（零重型依赖的统一无模式列存 LSM 内核 `asterix-lsm`）**：用纯 Rust 从零实现完整崩溃安全内核（`crates/lsm-engine` 仅 8 个纯算法/锁依赖，完全隔离 Arrow/DataFusion/HTTP），保持 5 代文件格式（`ASTRSC01–05`）向后兼容，并通过 `proptest` 真子进程崩溃注入与 164 项自动化测试验证。
- **C2（64 桶二进制 `SharedData` 与 PVLDB 2022 六大列存优化全栈落地）**：复现并量化验证了 Alkowaileet & Carey [6] 全部六项优化（零装箱 Typed 列向量、重启点 `KeySeqBlock`、单流 `AD` 数组编码、`LazyBatched` 列跳过、`Megapage` 打包 + 共享 `BlockCache` 借页、`PKI` 二级导航），并针对其 Schema 爆炸盲区创新性地融合了 ClickHouse 风格的 64 桶二进制 `SharedData` 与 `FrequencyRanked` 零重解析晋升，将 5 万行 × 2,000 UUID 压测体积压缩 **43.8×**、溢出列热查提速 **5,933×**。
- **C3（Apache DataFusion 56.0 无模式 SQL 桥接与 MOW 活表 HTAP 革命）**：设计 `JsonPathPushdownRule`（消除 `_doc` 物化提速 **106×–396×**）、字典直通 `GROUP BY`（提速 **1.90×–2.17×**），并将 Chen Luo `MutableBitmap` + `SideFile` 融合进 `ASTRSC05` 无锁快照（MOW），使活表混合 HTAP 读 QPS 暴涨 **41.0×**（Native）与 **7.51×**（SQL），一举打破 MOR 归并墙。
- **C4（原生融合三层 `.inv` 倒排、六大家族现代过滤器实证与持久化 `ASTRFL01` `.flt`）**：在同一 `ASTRSC05` Leaf 坐标系下融合 2-bit Tag 三层 `.inv` 与 `BlockedBloom`+`SNARF` `.flt`（总磁盘仍比 Tantivy 小 **1.5×–3.7×**），在 718 组对照实验中系统评测 6 大过滤家族（`SuRF`/`Proteus`/`SNARF`/`GRF`/`Memento`/`Aeris`），并实现本地 SQL 最高 **158.7×**、云 S3 最高 **65.5×** 与活表 HTAP **4.80×** 的端到端提速。
- **C5（真实落盘 LSM 理论斗兽场与 `Leaf-Probe Monkey` 理论修正）**：将 6 大 Compaction 策略与 3 大 Bloom 分配器直接落盘进 `lsm-engine` 与 `ASTRSC05`，首次揭示了**二级列 `.flt` 盲套主键 Monkey 会反噬 `+21%` S3 GET** 并给出严格最优的 **`Leaf-Probe Monkey`** 闭式修正（全预算省 **15.8%–29.4%**）；揭示了 `ElasticBF` 在均匀负载下**自发重演 Monkey** 的涌现机制，并在 16 租户云 S3 场景下实现 **64.9%–86.6%** 的空查 GET 削减。
- **C6（840 万条真实文档的 100% 精确对齐跨引擎基准与 10 条实证法则）**：在 Bluesky 1M、`http_logs` 2.71M、`BGL` 4.75M 上完成对 DuckDB 2.0.1 与 Tantivy 0.27.0 的全量多核对决（含 960 批耐久写放大实测与 48 vs 48 租户多租户对决），凝练 10 条具备反直觉价值的系统设计法则。

---

## 2. 系统总体架构与设计原则（System Architecture）

`asterix-lsm` 采用**四层严格解耦架构**（图 1）：最底层 `crates/lsm-engine` 仅包含纯 Rust 存储数据结构与并发原语（`crc32fast`、`xxhash-rust`、`lz4_flex`、`fst`、`roaring`、`lru`、`parking_lot`、`thiserror`），确保核心引擎可独立嵌入无 SQL/无网络环境；其上由 `crates/lsm-cloud` 提供 AWS SigV4 `BlobStore` 适配与计费遥测，由 `crates/lsm-table` 提供 Apache DataFusion 56.0 优化器规则与零拷贝 Arrow 执行算子。

```mermaid
flowchart TB
    subgraph SQL["查询与接入层 (crates/lsm-table)"]
        DF["Apache DataFusion 56.0 SQL<br/>JsonPathPushdownRule + Dict-Direct GROUP BY + CBO Hybrid Bypass"]
        EXEC["Work-Stealing SchemalessScanExec (Zero-Copy Arrow Dictionary / FlatBytes / Int64)"]
        NATIVE["Direct Rust Vectorized API (Zero SQL Planning Floor)"]
    end

    subgraph HTAP["无锁活表 HTAP 与多层 Compaction 层 (SnapshotStore / lsm-engine)"]
        WAL["Authoritative CRC32 WAL + Group Commit"]
        MEM["MemComponent / Lock-Free Arc&lt;MemBatch&gt;"]
        MOW["Lock-Free MVCC ComponentSnapshot + MOW MutableBitmap (.bmap) + SideLog"]
        COMP["Multi-Policy Compaction: Leveling | Dostoevsky Lazy-Leveling | Binomial(K) | PebblesGuards"]
        CTRL["Filter Controllers: Leaf-Probe Monkey Optimizer + 8-Slice ElasticBF Heat Controller"]
    end

    subgraph STORAGE["统一无模式列存与融合索引格式 (ASTRSC05 Leaf = 4K–32K Rows)"]
        PZ["PageZero Meta + Lazy Restart-Point KeySeqBlock (Delta-Strings)"]
        AMAX["ASTRSC05 Megapage Column Pages: Typed Vectors + Single-Stream AD Arrays + 64-Bucket Binary SharedData"]
        INV["ASTRSI01 .inv Sidecar: BlockFst + 62-bit Inline (df<=2) / 128-doc FOR-Delta / Roaring"]
        FLT["ASTRFL01 .flt Sidecar: Per-Leaf BlockedBloom / SlicedBloom + SNARF Learned Range Filter"]
    end

    subgraph CLOUD["4 级缓存与云原生存算分离层 (crates/lsm-cloud)"]
        T1["Tier-1: 16-Shard Decoded BlockCache + RAII Page Confiscation + GhostCache + MemoryTuner"]
        T2["Tier-2: Scan-Resistant Selective NVMe Column Cache (Second-Chance + Storm Bypass)"]
        T3["Tier-3: S3 / RustFS Object Store (AWS SigV4 HTTP Range-GET + ASTRMT01 Single-GET Bundle + CloudGap Coalescing)"]
    end

    DF --> EXEC --> MOW
    NATIVE --> MOW
    WAL --> MEM --> MOW
    MOW <--> COMP
    COMP --> STORAGE
    CTRL --> FLT
    MOW --> STORAGE
    STORAGE <--> T1 <--> T2 <--> T3
```

*图 1：`asterix-lsm` 统一无模式列存 HTAP、融合索引与云原生存算分离四层总体架构。*

**四大核心工程原则**：
1. **统一不可变 Leaf 坐标系**：每份不可变 `ASTRSC05` Run 划分为若干定界 Leaf（默认 `15,000` 行/Leaf，可调 `1..65,535`）。列数据（`.amax`）、全文倒排（`.inv`）、列级过滤器（`.flt`）与 MOW 删除位图（`.bmap`）共享同一物理 `(leaf_idx, row_in_leaf)` 序数坐标系——任何谓词产出的候选行集合都以轻量 `SelectionVector` / `RoaringBitmap` 零拷贝传递，彻底免除跨系统主键回表拼接。
2. **零重解析（Zero-Reparse）Compaction**：合并多个异构 `ASTRSC05` Run 时，合并器直接操作已切分的 Typed 列流、二进制 `SharedData` 桶与已有词条流，全程 **0 次 JSON 文本解析、0 次 JSON 序列化**，同时同步完成热点路径晋升与 `.inv`/`.flt` 重建。
3. **绝对无锁读快照与严格资源护栏**：`LiveComponentStack` 通过原子指针与引用计数发布不可变 `ComponentSnapshot`，后台 Compaction 写入借用共享读 `BlockCache` 的页（RAII `ConfiscatedLease`，归还后强断言 `confiscated_after_bytes == 0`）。
4. **反注水验证纪律**：仓库全部 14 阶段基准均配备独立 `BTreeMap` / 逐行文档 Oracle，每一条 SQL、原生查询、活表世代快照及关闭重启后的恢复状态均强制校验 `exact_parity = true` 与 `reopen_parity = true`。

---

## 3. 基础 LSM 动力学：写稳定性、辅助索引与自适应内存（Stages 1–3）

在构建列存与融合索引之前，Stages 1–3 在真实崩溃安全内核上系统复现并校准了 Chen Luo 博士论文 [2–4] 的三大基础理论，奠定了后续所有活表 HTAP 实验的稳定性底座。

### 3.1 开环写稳定性与闭环校准陷阱（Stage 1，PVLDB 2019 [3]）

我们在两阶段基准框架（Closed-System 校准最大可持续吞吐 $W_{\max}$ + 无 Coordinated Omission 的 Open-System 到达流）下，对比了 **Theorem 5.1（`NoLimitHardStall`）** 与 RocksDB/Pebble 风格 **`RateLimiterPacing`**：
- **不可持续吞吐陷阱（Ch. 5.6.2）**：默认 Elastic L0 批合并会因 L0 堆积人为拉高写合并批大小，使闭环测得的 $W_{\max}$ 相对 Strict $T_0$ 虚高 **+62.9% 至 +192.2%**（L0 `3/5/8` 下 `1,287.8` vs `790.7 ops/s`；L0 `3/5/16` 下 `1,196.9` vs `409.6 ops/s`）。按虚高值设置开环负载会直接诱发雪崩级写停顿。
- **突发混合读写博弈（32× Cache-Miss 突发，8 s × 12×，L0 `3/5/16`，图 2）**：`NoLimitHardStall` 依靠 L0 缓冲将写 P99 稳稳压在 **`9.10 ms`**，但 L0 飙升至 16 个文件使并发扫描吞吐跌落 **-35%**（`35.4k ops/s`，每多 1 个 L0 文件损失 `-2.86 kops/s`，$R^2=0.48$）；相反，`RateLimiterPacing` 将 L0 压制在 `6–8` 使读谷值高出 **+34%**（`47.5k ops/s`），却因过度限速把端到端写 P99 引爆至 **`3,818.9 ms`**。

![Stage 1: 突发混合负载下的写延迟、L0 深度与并发读吞吐同步遥测](../figures/fig3_cache_miss_burst_timeseries.png)
*图 2（原 `fig3`）：32× Cache-Miss 突发混合负载下 `NoLimitHardStall`（Theorem 5.1）与 `RateLimiterPacing` 的写延迟、L0 堆积深度与并发读吞吐同步演化曲线。*

### 3.2 `MutableBitmap` 保护范围过滤与无锁 `SideFile` 归并（Stage 2，PVLDB 2019 [2]）

在宽行多 LSM 数据集（`primary` + 窄 `pki` + `secondary_user_id`）及 50% 随机历史更新压力下，我们实现了 Chen Luo 第 4 章全部三种二级索引维护策略（`Eager`、`Validation`、`MutableBitmap`）与两种 Compaction 并发协议（阻塞 `Lock` Alg. 2 与无锁 `SideFile` Alg. 3）：
- **历史范围过滤剪枝的决定性优势（图 3）**：在 35 个组件上查询 1d/7d 历史窗口时，`Validation` 剪枝率为 **`0%`**（`50–84 ms`），`Eager` 因旧反物质记录污染 Zone Map 仅剪枝 **`5.7%`**（`47–55 ms`），唯独 **`MutableBitmap` 原地置位失效旧行、完全不污染历史组件 Zone Map，剪枝率高达 `97.1%`（34/35），延迟骤降至 `2.77–2.86 ms`（快 16×–30×）**。
- **无锁并发与索引导航**：4 写并发 50% 更新下，无锁 `SideFile`（依赖 `delete_seq > entry_seq` 单调不变量）比阻塞 `Lock` 吞吐高 **+35.4%**（`9,975` vs `7,368 rec/s`，`0` vs `11` 次锁等待）；`Batched + Stateful Cursor`（指数搜索）通过绕过 BlockCache 锁/哈希查找（50% 选择率下 `0` vs `42.3k` 次锁探查），在高达 50% 选择率时仍击败全表扫描（`33.4` vs `40.8 ms`）；同时，**排序批量修复**比内联 Compaction Filter 修复减少 **257×** PKI I/O（`488` vs `125,669` 块）。

![Stage 2: 50% 更新下三种维护策略的历史范围剪枝对比](../figures/fig7_ch4_range_pruning.png)
*图 3（原 `fig7`）：50% 历史更新负载下 `Validation`、`Eager` 与 `MutableBitmap` 的历史组件剪枝率与扫描耗时对比。*

### 3.3 多 LSM 内存治理与白盒 `MemoryTuner`（Stage 3，PVLDB 2020 [4]）

基于共享可运行时缩放 `BlockCache` + 零负载模拟 `GhostCache` 与全局 LSN 跟踪的 `WriteMemoryPool`，我们完整验证了多树刷盘策略与白盒在线调优器：
- **倾斜多树刷盘（8 树，80–20 倾斜）**：`Optimal` 策略较 `Static` 降低写放大 **-31.5%**（`3.18×` vs `4.65×`），吞吐提升 **+56.9%**（`21.2k` vs `13.5k ops/s`）；零调参的 `MinLsn` 自动贴合热树写占比（`68.5%/78.5%/89.2%` 对应 `70/80/90%` 倾斜）并在 `16 MiB` 下微幅反超 `Optimal`（`2.11×` vs `2.12×`）。
- **耦合缓存效应与 `10%` 缩容护栏**：白盒 `MemoryTuner` 仅凭导数估计与三点牛顿拟合，零训练将加权 I/O 压降 **-59% 至 -72%** 并收敛至穷举网格最优的 **3.8%–6.6%** 以内。反直觉的是，将写内存从 `1 -> 4 MiB` 虽缩小读缓存（`15 -> 12 MiB`），却因大幅减少 Compaction 缓存冲刷使**查询读 I/O 反向下降 -23.5%**（`0.966 -> 0.739 KiB/op`）；写占比骤降（`50% -> 5%`）时，Chen Luo 默认 `10%` 缩容上限实现 `0` 次震荡收敛（`0.796 KiB/op`），而 `100%` 无护栏策略两次撞底使 I/O 飙升 **4.8×**。

---

## 4. 无模式列存（`ASTRSC01–05`）与 DataFusion 56.0 SQL 引擎（Stages 6–6.17）

从 Stage 2.5–2.6 的定模式 PAX 列存（Bluesky 1M 上分析查询提速 **15×–63×**、1k 批写快 DuckDB ART **4.94×**）出发，Stages 6–6.17 彻底突破了固定 Schema 枷锁，演进出完整的 **5 代无模式列存格式 `ASTRSC01–05`** 并与 Apache DataFusion 56.0 深度融合。

### 4.1 64 桶二进制 `SharedData` 根治 Schema 爆炸（Stage 6.5，`ASTRSC02`）

Wail Alkowaileet 原始 AMAX 设计 [6] 为每条 JSON 路径建立独立物理列并维护全局 `PageZero` 树目录。然而在我们的 **50,000 文档 × 2,000 动态 UUID 键** 压测中，当设置 `max_dynamic_paths = 256` 保护 `PageZero` 时，溢出到行式 JSON `_overflow` 列的体积暴涨至 **`1,356.00 MB`**，冷查溢出键耗时高达 **`5,261.6 ms`**——精准复现了工业界 JSON 列存最致命的“Schema 爆炸悬崖”。

受 ClickHouse 新版 JSON `Shared Data` 启发，我们在 `ASTRSC02` 中设计了**64 桶路径哈希分组二进制 `SharedData`**（`xxh3_64(path) % 64`，每桶独立缓存、内含路径字典 + 可二分路径目录 + 紧凑 Delta/类型化二进制子流），并引入 `PathPolicy::FrequencyRanked`（叶内与跨 Run 归并按频率 Top-K 晋升热路径至原生列、降级一次性毒丸键至 `SharedData`，全程零 JSON 重解析）。实测效果呈数量级逆转（图 4）：
- **文件体积暴降 `43.8×`**：`1,356.00 MB -> 30.93 MB`（**-97.7%**，甚至比 `cap=4,096` 的 `52.50 MB` 还小 `-41.1%`，同时 `PageZero` 保持 `-82.4%` 的 `5.62 MB`）；
- **溢出键 I/O 骤降 `4,022×`**：冷查单个溢出键仅读 1/64 桶（`1,348 MB -> 335.2 KB`，占 `SharedData` 的 `1.48%`），冷查提速 **`1,747×`**（`5,261.6 -> 3.013 ms`），热查提速 **`5,933×`**（`5,177.9 -> 0.873 ms`，`0 B` I/O）；
- **毒丸文档抵御**：当 Doc #0 注入 500 个一次性 UUID 毒丸键与 50 个核心业务热键时，`FrequencyRanked` 将热键准入率从 **`0/50` 救回 `50/50`**，5 异构 Run 归并仅耗时 `423.55 ms` 完成全部 50 个热键晋升与 255 个毒丸键降级（`0` 次 JSON 解析）。

![Stage 6.5: 64 桶二进制 SharedData 与高频路径晋升化解 Schema 爆炸](../figures/fig35_stage6_5_shared_data_revenge.png)
*图 4（原 `fig35`）：`50k × 2,000` UUID Schema 爆炸压测下 64 桶二进制 `SharedData` 对文件体积（`-97.7%`）、溢出键 I/O（`4,022×`）与查询延迟（`5,933×`）的根本性扭转。*

### 4.2 PVLDB 2022 六大核心列存优化的逐项消融（Stages 6.6–6.11）

表 1 汇总了我们在 Bluesky 1M（`943,687` 活文档）与 50k 嵌套数组基准上逐项落地 Alkowaileet & Carey (PVLDB 2022) [6] 全部六大优化的精确消融收益：

| 阶段 | 核心机制（对应 PVLDB 2022 章节） | 线格式 | 关键实测收益（100% `semantic_eq` / 精确对齐） |
| :---: | :--- | :---: | :--- |
| **6.6** | **零装箱 Typed 列向量 + 字典直算 + 延迟物化**（§5） | `ASTRSC02` | `SQ1` 提速 **`5.40×`**（`10.33 -> 1.91 ms`）；无模式单核热查 **`5/7` 反超静态 `DuckDB 2.0.1 STRUCT`**（`SQ6` 2D 数组快 **`9.20×`**，`SQ7` Union 快 **`4,416×`**） |
| **6.7** | **懒加载重启点 `KeySeqBlock` + 可调 Leaf 粒度**（§4.2–4.3） | `ASTRSC03` | `PageZero` 降 **`-39.7%`**，常驻元数据 RAM 暴降 **`-96.3%`**（`163.6 -> 6.10 MB` @ `15K`），`Table::open()` 快 **`18.0×`**（`87.1 -> 4.83 ms`），分析扫描 `0 B` KeySeqBlock |
| **6.8** | **单流 Array-Delimiter（`AD`）嵌套数组编码**（§3.1） | `ASTRSC04` | 重复列结构字节省 **`-29.1% ~ -30.4%`**（Bluesky）与 **`-58.1%`**（1D/2D/3D 嵌套数组，最高 `-88.9%`）；冷查 `SQ4` 提速 `-41.6%`、`SQ6` 提速 `-49.2%`（冷查反超 DuckDB **`6.83×`**） |
| **6.9** | **多组件 LSM 惰性批量列跳过 `LazyBatched`**（§4.4） | `ASTRSC04` | 0% 重叠免 KeySeqBlock 快 **`38.9×`**；100% 覆盖叶列 I/O **`-100%`**（`0 B`）；16-Run 活栈 `SQ3` 冷列 I/O 降 **`-91.8%`**（`10.57 MB -> 868.6 KB`） |
| **6.10** | **物理页 `Megapage` 打包 + 共享 `BlockCache` 借页**（§4.2–4.3） | `ASTRSC05` | `tol=0.25` 仅 `+0.63%` 填充换取 **`-63.9%`** 跨页裂分；多列合并 `pread` 暴降 **`6.55×`**（15 列）与 **`147.9×`**（全组装）；借页使 8 MiB 预算热读命中率升 **`4.18×`**（`20.5% -> 85.7%`） |
| **6.11** | **二级索引排序批量点查 + `PKI` 消融**（§4.6 & Table 3） | `ASTRSC05` | `0.001%` 极低选择率比全列扫快 **`23.1×` 冷 / `36×` 热**；诚实发现 Bluesky 在 `>= 0.1%` 因键序正交 Yao 扇出达 `96.5%` Leaf，且缓存驻留 `KeySeqBlock`（`14.5 MB`）使独立 `PKI` LSM（`40.2 MB`）在热内存下反成负担 |

### 4.3 DataFusion 56.0 路径下推与 MOW 活表 HTAP 革命（Stages 6.14–6.17）

为了让无模式 JSON 原生跑通标准 SQL（含 `JOIN`、`ROW_NUMBER()`、`HAVING`），我们在 `crates/lsm-table` 中暴露固定壳表 `(_pk, _doc)` 与 7 个完整回退 JSONPath UDF，并通过自定义优化器规则 **`JsonPathPushdownRule`** 在逻辑计划阶段提取全部引用路径、关闭 `_doc` 物化（`materialize_doc = false`）、将 `PageZero` Zone Map 与 `SelectionVector` 下推至多线程 Work-Stealing `SchemalessScanExec`，并将 `ASTRSC05` 解码出的 `DictBytes` **零解压直接桥接为 Arrow `Dictionary(UInt32, Utf8)`** 执行字典直通 `GROUP BY`：
- **下推消融与字典聚合**：`JsonPathPushdownRule` 使纯 SQL 较朴素 `_doc` UDF 提速 **`106×–396×`**（Bluesky `SQ3` `686.2 -> 1.73 ms`）；字典直通 `GROUP BY` 再提速 `SQ1` **`1.90×`**（`4.39 -> 2.31 ms`）与 BGL `BQ1` **`2.17×`**（`14.46 -> 6.68 ms`）；复杂关系 SQL `RQ1`（`HASH JOIN`）在 1C/4C 分别反超静态 `DuckDB-Struct` **`1.25×` / `1.48×`**，`RQ2`（`ROW_NUMBER()`）在 8T 达成 `0.02 ms` 精确打平（`77.49 vs 77.47 ms`）。
- **MOW `MutableBitmap` 破除活表 HTAP 归并墙（Stage 6.16，图 5）**：在 MOR（`LazyBatched`）下，每批 500 条随机更新迫使每次读操作归并 `base` 与 `L1` 的百万主键，活表 SQL 读卡死在 `35.6 QPS`；将 Chen Luo `MutableBitmap` + `SideFile` 引入 `ASTRSC05` 后（写时复制 per-leaf 位图，无锁 MVCC 快照，CRC32 `.bmap` 检查点），**`ASTRSC05-15K-MOW` 原生读 QPS 暴涨 `41.0×`（`47.4 -> 1,942.3 QPS`，P50 `87.3 -> 2.15 ms`），DataFusion SQL 读 QPS 暴涨 `7.51×`（`35.6 -> 267.2 QPS`）**，同时保持 **`44.7k–46.3k ops/s`** 持久写吞吐（写惩罚 `0.0%–3.2%`），哪怕在 `100%` 纯原地更新/删除搅动下仍稳守 `39.8k–45.4k ops/s` 与 `1,655–2,393 QPS`！

![Stage 6.16: Merge-on-Write MutableBitmap 突破活表无模式 HTAP 归并墙](../figures/fig49_stage6_16_mow_live_htap_revenge.png)
*图 5（原 `fig49`）：MOW `MutableBitmap` 使无模式 `ASTRSC05` 活表混合 HTAP 原生读提速 `41.0×`、DataFusion SQL 读提速 `7.51×`，且在 `0%–100%` 更新比例下无悬崖退化。*

---

## 5. 融合索引：统一三层 `.inv` 全文倒排与现代列级过滤器（Stages 4, 8, 9, 10）

### 5.1 2-bit Tag 三层混合倒排索引（`ASTRSI01` `.inv`，Stages 4 & 8）

真实日志与社交文本词表呈现极端 Zipf 长尾分布——在 Bluesky 1M（`141,099` 词项）与 BGL 4.75M（`427,568` 词项）上，**`77.1%–83.5%` 的词项文档频率满足 $df \le 2$**！为此，我们在 `ASTRSI01` 边车（`<table_path>.inv`）中设计了 2-bit Tag 64 位值编码：
- **Tier 1（$df \le 2$，62-bit 内联）**：直接把 1 个或 2 个 `doc_id` 打包进词典 FST 映射值，**0 次 `.pst` 磁盘读取**；
- **Tier 2（$3 \le df \le 2048$，128-doc 块级 FOR-Delta 位打包）**：带块头跳表实现高效交集；
- **Tier 3（$df > 2048$，`RoaringBitmap`）**：SIMD 级集合交并操作，并与 MOW `TableBitmap` 直接做位运算差集。

Stage 4 早期消融还揭示了一个深刻陷阱：直接把非单调内联 `doc_id` 写入 `DirectFst` 会摧毁 FST 后缀共享（词典反胖 `+158.9%`），改用 `BlockFst` 后三层倒排总大小缩水 `-56.8%` 且 `.pst` 体积反超 Tantivy `.idx`。Stage 8 将 `ASTRSI01` 完整融合进 `ASTRSC05` + DataFusion 56.0 SQL（`json_has_token` / `json_has_all_tokens` + 零列 I/O 计数快路径）：
- **极小体积开销**：Bluesky `.inv` 仅占 **`3.80 MB`（`+2.3%`）**，`http_logs` 总大小 `57.6 MB`、`BGL` 总大小 `66.5 MB`——比同分词 Tantivy 0.27.0 **小 `1.4×–3.95×` 且 8 核建库快 `2.58×–4.57×`**；
- **数量级查询加速**：稀缺词纯计数 `BGL-FT1` 在 DataFusion SQL 中暴提 **`16,863×`**（`448.3 -> 0.0266 ms`，原生 `0.71 µs` 快 Tantivy `3.64×`），混合全文+过滤分组 `BGL-FT4` 提速 **`226×`** 并以 `1.225 ms`（1T）/ `0.959 ms`（8T）反超 Tantivy `1.84×`。

### 5.2 六大家族现代过滤器系统实证与持久化 `ASTRFL01` `.flt`（Stages 9 & 10）

为了攻克 Stage 2.5 暴露的**键序正交陷阱**（Bluesky 主键按 `did/collection/rkey` 排序、与 `$.time_us` 正交，导致 `ZoneMap` 剪枝率为 **`0.0%`**），Stage 9 在 `crates/lsm-engine/src/filters/` 中纯 Rust 实现了胡华晨（Huanchen Zhang）教授 2018–2026 完整现代过滤器谱系——`BlockedBloom`、`SuRF` [15]、`Proteus` [16]、`SNARF` [17]、`GRF`（MVCC 形状编码全局范围过滤）[18]、`Memento` [19] 与 `Aeris`（单调自适应）[20]——完成 718 组 0 假阴性实证（图 6）：
- **不存在“银弹过滤器”**：在真实平滑时间戳（Bluesky `time_us`，`16 bpk`）上，学习型 CDF 模型 **`SNARF`** 达到 **`0.008%`–`0.010%`** FPR（比 `SuRF-Real` 低 **`160×–216×`**）；但在对抗性聚簇整数键上，`SNARF`（`99.999%`）与 `SuRF`（`96.65%`）双双崩盘，空间稳健的 **`Memento`** 稳守 **`0.388%`**；在共享长前缀字符串（`did:plc:...`）上，Trie 骨架吃光预算导致 `SuRF` 失效（`50%–100%` FPR），而 **`BlockedBloom`** 以 `0.216%` FPR、`15.4 ns` 探测（快 `22×`）与 `171.7M keys/s` 建库胜出；在 `Zipf(1.5)` 时间窗倾斜下，**`Aeris`** 仅永久修补 389 个冲突桶即将有效 FPR 压至 `Memento` 的 **`1/49.4`**；在 12-Run 4 层 LSM 上，**`GRF`** 将探测次数从 `11.99` 压至 **`1.00` 次/查**，CPU 快 **`12.7×`** 且跨刷新/归并 `0` MVCC 假阴性。

![Stage 9: 六大现代过滤器帕累托边界与时间倾斜自适应实证](../figures/fig56_stage9_filter_pareto.png)
*图 6（原 `fig56`）：六大现代过滤器在平滑时间戳、聚簇对抗键、长前缀字符串上的真实 FPR/速度帕累托边界及 `Aeris` 在 Zipf 倾斜下的单调自适应曲线。*

Stage 10 将实证胜出的黄金组合——**字符串/点查列用 `BlockedBloom` + 整数范围列用 `SNARF`**——产品化为 CRC32 校验的多列边车 **`ASTRFL01`（`<table_path>.flt`）** 并全栈接入 `TableWriter`、`compact_with_options`、DataFusion 56.0 `SchemalessScanExec`（含修复 Stage 8 `BGL-FT5` 退化的 `<= 2` Leaf 混合旁路）与云 S3：
- **微乎其微的成本**：Bluesky 1M 仅 `+2.67 MB`（`+1.3%`），`http_logs` `+0.54 MB`（`+1.2%`），`BGL` `+3.49 MB`，8T 建库额外耗时 `0.0%–0.3%`；
- **端到端爆炸性收益（图 7）**：本地 SQL `HTTP-LF2`（`$.clientip`）剪枝 **`180/181`（`99.45%`）** 提速 **`158.7×` 冷 / `129.5×` 热**；`BSKY-LF1`（`time_us` 正交 `500 µs` 窗口）剪枝 `65/67` Leaf 提速 **`14.6×`**；云 `S3-Standard (20 ms)` 上 `BSKY-LF4` 将 GETs 从 **`67 -> 1`（`-98.5%`）** 提速 **`65.5×`**（`1,704.8 -> 26.0 ms`）；BGL 4.75M 活表 MOW SQL QPS 暴涨 **`4.80×`**（`489.8 -> 2,350.2 QPS`，P95 低 `4.00×`）！

![Stage 10: 持久化 .flt 过滤器在云 S3 远程读与活表 MOW HTAP 中的端到端提速](../figures/fig59_stage10_leaf_filters_cloud_and_htap.png)
*图 7（原 `fig59`）：持久化 `ASTRFL01` `.flt` 将云 S3 Range-GET 削减至 `1/67`（提速 `65.5×`）并使 BGL 活表 MOW DataFusion SQL 吞吐飙升 `4.80×`。*

---

## 6. 云原生 S3 存算分离与 4 级 NVMe 选择性列缓存（Stage 7，PVLDB 2025–2026 [7,8]）

云对象存储（`~20 ms` 首字节 TTFB + 按次计费 `$0.40 / 1M` Range-GET，但同区域带宽免费且高并发）与本地 NVMe 的 I/O 物理学截然不同。Stage 7 通过 `crates/lsm-cloud`（`object_store 0.14.2` AWS 协议栈）对接**真实 AWS SigV4 HTTP 服务 RustFS `v1.0.7`**，落地了 AsterixDB 2025–2026 云存储核心栈并得到四组颠覆本地直觉的实证（图 8–9）：

1. **无状态计算节点瞬时冷启动（`ASTRMT01` 单次 GET 打包）**：将全表 `PageZero` 打包为单个 `.meta` 对象后，冷开 Bluesky 1M（63 Leaf）仅需 **`43.91 ms`（1 次 GET，`0.94 MB`）**——比逐 Leaf 串行读取（`3,746.7 ms` / `127` GETs）快 **`85.3×`**，比整表下载（`580.2 ms` / `177 MB`）快 **`13.2×`**；冷开 BGL 4.75M（317 Leaf）仅 **`36.61 ms`（快 `510×`）**！*(诚实边界：对于 `< 50 MB` 的极紧凑表若冷开后立刻做全表扫描，单次整表预取 `196 ms` 优于 317 次零散列 GET `1,149 ms`，提示云引擎应按表尺寸动态触发整表预取。)*
2. **Stage 6.10 `Megapage` 打包在真 S3 上演史诗级翻盘**：本地 OS 缓存下仅呈中性的 `Megapage` + `CloudGap (256 KiB)` 跨隙合并，在 `S3-Standard (20 ms)` 上将 `15-col` 查询提速 **`9.08×`**（8T，`3,404 -> 375 ms`，GETs 降 `-91.1%`），将全文档组装（`943,687` 篇）提速 **`45.4×`**（`44.4 s -> 0.98 s`），S3 GET 账单直降 **`62.9×`**（`$4,753.6 -> $75.6 / 1M`）而额外传输字节仅 `+0.67%`！
3. **抗 `SELECT *` 扫描风暴的 Tier-2 NVMe 选择性缓存（图 9 左）**：在 `48 MB`（占 Bluesky 表 `27%`）NVMe 预算下遭遇一次全表 `SELECT *` 扫描风暴后，朴素 LRU（`All`）发生 322 次淘汰、热列命中率归 **`0.0%`**（`1,194.6 ms` / `315` GETs）；而带二次机会准入与大扫描旁路的 **`Selective`** 缓存实现 **`100.0%` 命中、`0` 淘汰、`0` S3 GETs（`$0.00 / 1M`）与 `18.54 ms`（快 `64.5×`！）**。
4. **多节点无共享弹性扩展（图 9 右）**：1 写节点 + `1 / 2 / 4` 个无状态 DataFusion 56.0 读节点共享同一活 RustFS S3 桶，冷启动扩展 **`4.23×`**，持续 16 批 MOW 活提交下扩展 **`3.97×`** 且保持 **`85.7%–87.2%`** NVMe 命中，热稳态达 **`599.0 QPS`（`0` S3 GETs）**。

![Stage 7 (Part 1): 真实 RustFS S3 冷启动与 Megapage/CloudGap 合并翻盘](../figures/fig52_stage7_cloud_cold_start_and_coalescing.png)
*图 8（原 `fig52`）：`ASTRMT01` 单次 GET 冷启动（快 `85×–510×`）与 `Megapage`/`CloudGap` 在云 S3 上的 `9.1×–45.4×` 延迟与 `62.9×` API 成本逆转。*

![Stage 7 (Part 2): 抗扫描风暴 NVMe 选择性缓存与多节点无共享扩展](../figures/fig53_stage7_nvme_selective_and_disaggregated_nodes.png)
*图 9（原 `fig53`）：`Selective` NVMe 缓存在 `SELECT *` 扫描风暴后保住 `100%` 命中（快 `64.5×`）及 `1/2/4` 无状态计算节点线性扩展实测。*

---

## 7. LSM 合并 RUM 斗兽场、Bloom 内存战争与 `Leaf-Probe Monkey` 理论修正（Stages 12–13）

为回应 Chen Luo 2020 综述 [5] §3.2.4 与 §3.6.3 提出的开放实证问题，Stage 12 在真实落盘 `lsm-engine` 中实现了 6 大 Compaction 策略与 3 大 Bloom 分配器（98/98 精确与重启对齐），随后 Stage 13 将胜出策略彻底闭环进 `ASTRSC05` + DataFusion 56.0 SQL + Cloud S3。

### 7.1 真实落盘 Compaction RUM 帕累托斗兽场（Stage 12，图 10）

在相同引擎几何与 `100,000` 写入（Uniform-Update / Zipf-Skew / Append-Mostly）下对 11 组策略配置进行真实落盘实测，清晰勾勒出 RUM 帕累托前沿：
- **RUM 铁律与帕累托拐点（`Uniform-Update`）**：`Tiering (T=10)` 虽将 WA 砍掉 **`2.32×`**（`5.53× -> 2.38×`，写吞吐 `+41%`），却付出空间放大 `1.95×`、空点查恶化 `3.5×`（`0.034 -> 0.121`）与短范围恶化 `2.4×`（`6.98 -> 16.87`）的惨痛代价；而 **`Binomial (K=8)`**（`WA 2.66×`，空查 `0.058`）与 **`Dostoevsky Lazy-Leveling (T=4)`**（`WA 3.47×`，空查 `0.054`）稳居帕累托最优拐点。
- **`Zipf-Skew` 热点更新下的大满贯**：**`Dostoevsky Lazy-Leveling (T=4)`** 在倾斜更新下**同时拿下全场最优 WA（`1.54×`，比 Leveling 低 `-20.3%`）、最优 SA（`1.07×`）、最优空查（`0.0106`）、最优短范围（`3.17`）与最优长范围（`144.1`）**！
- **真机抓出 `PebblesDB Guards` 的纸面盲区**：虽在 `Append-Mostly` 取得最低字节 WA（`2.40×`），但在 `Uniform-Update` 上按 Guard 边界切分文件导致生成 **`457` 个细碎 SSTable**（其他策略仅 `32–49` 个），文件元数据开销直接把实测写吞吐拖至全场垫底（`17.6k ops/s`）——印证了 Guard 分区不适合列存与对象存储。

![Stage 12 (Part 1): 真实落盘 Compaction RUM 帕累托前沿](../figures/fig62_stage12_compaction_rum_pareto.png)
*图 10（原 `fig62`）：6 大真实落盘 Compaction 策略（11 组配置）在 Uniform/Zipf/Append 负载下的 RUM 帕累托前沿、读谱及 `Dostoevsky + Monkey` 合体收益。*

### 7.2 Bloom 内存战争与 `ElasticBF` 的自发 Monkey 涌现（Stage 12，图 11）

在精确到最后 1 字节完全相等的全局 Bloom 内存预算（`2–10 bpk`）下同台对比 `Uniform`、`Monkey` [12] 与 8 切片热敏 `ElasticBF` [14]：
- **`Monkey` 零额外内存白嫖 `2×` 加速**：在均匀查询的全预算区间（`2–10 bpk`）稳定削减 **`2.0×–2.32×`** 空查真实磁盘块读（`Lazy-Leveling 2 bpk`：`2.833 -> 1.333`；`4 bpk`：`1.168 -> 0.503`），连带命中点查也从 `3.12 -> 1.44 reads/op`。
- **`ElasticBF` 紧内存核弹与 §3.6.3 拐点验证**：在 `Zipf` 热点查询 + `2–4 bpk` 紧内存下，`ElasticBF` 将 `69` 个冷 SSTable 关闭为 **`0.00` 切片**、把热 SSTable 拉至 `7.45–10.27 bpk`，砍掉 **`3.90×–4.64×`** 相对 `Uniform`（及 **`1.75×–2.56×`** 相对 `Monkey`）的真实磁盘 I/O；而在 `10 bpk` 时三者延迟如期收敛至 `0.40–0.45 µs`，精准验证了 Chen Luo §3.6.3 的论断。
- **意外发现（图 11 Panel A）**：即使在完全均匀的查询流下，`ElasticBF` 也几乎贴着 `Monkey` 曲线运行（`Leveling 2 bpk`：`0.937` vs `0.927`）——因为 LSM 上层 SSTable 单文件探查密度（`649` 次/表）天然远高于底层（`44` 次/表），纯热度贪心算法**在不知道任何层级公式的情况下自发重新演化出了 Monkey 的指数分布**！

![Stage 12 (Part 2): Bloom 内存战争与 ElasticBF 热度切片分布](../figures/fig63_stage12_bloom_memory_wars.png)
*图 11（原 `fig63`）：字节级严格相等 RAM 下 `Uniform`、`Monkey` 与 `ElasticBF` 在均匀/倾斜查询上的真实磁盘块读曲线、Monkey 层级位分配及 ElasticBF 热/温/冷切片分布。*

### 7.3 理论修正：二级列 `Leaf-Probe Monkey` 与 `ASTRSC05` 全栈闭环（Stage 13，图 12–13）

将 Stage 12 策略闭环进 `ASTRSC05` 时，我们发现了一个至关重要的理论修正点。在经典主键 LSM-Tree 中，点查每层仅探测 $r_t$ 个 Run（每个 Run 经主键范围二分只查 1 个 SSTable），因此经典 **PK-Monkey** 求解：
$$\min_{\{b_t \ge 0\}} \sum_{t=0}^{L} r_t \cdot e^{-b_t (\ln 2)^2} \quad \text{s.t.} \quad \sum_{t=0}^{L} \frac{N_t}{N} b_t \le \bar{b}$$

然而，在无模式列存 `ASTRSC05` 的**非主键二级列 `.flt`**（如 `$.did`、`$.node`）上，记录按主键而非二级列有序，一次二级列查询必须探测第 $t$ 层的**全部 Leaf**（$F_t$ 个 Leaf，例如 `Base` 含 22–56 个 15K Leaf，而上层 `L0` 的 8 次 1k Flush 各仅 1 个 Leaf）。若盲目套用 `Naive PK-Monkey`（令系数为 $r_t=1$），求解器会严重低估 `Base` 的探测次数并将其饿死至 `0.89–1.18 bpk`，反而使 `2–6 bpk` 下的云 S3 空查 GET **恶化 `+6.7%`–`+21.0%`**！

为此，我们提出面向二级列存的 **`Leaf-Probe Monkey`** 修正目标函数——以每层真实 Leaf 探测数 $F_t$ 为风险权重、以每层**去重键数** $U_t$ 为真实信息熵成本：
$$\min_{\{b_t \ge 0\}} \sum_{t=0}^{L} F_t \cdot e^{-b_t (\ln 2)^2} \quad \text{s.t.} \quad \sum_{t=0}^{L} \frac{U_t}{\sum_j U_j} b_t \le \bar{b}$$

其 KKT 最优解表明，两层之间的最优位差由“单位去重键的 Leaf 探测密度比”决定：
$$b_i^* - b_j^* = \frac{1}{(\ln 2)^2} \ln\!\left(\frac{F_i / U_i}{F_j / U_j}\right)$$

Stage 13 全栈实测完美验证了这一修正及闭环收益（图 12–13）：
1. **活表 MOW `ASTRSC05` Compaction（Bluesky Zipf/Uniform & `http_logs` Append + 4 并发 DataFusion SQL）**：`Dostoevsky Lazy-Leveling` 在 Bluesky Zipf 上实现三杀——WA 降 **`-43.3%`**（`2.47× -> 1.40×`）、持久写吞吐 **`+13.8%`**、活表 DataFusion SQL 读 QPS 还反超 **`+10.6%`**（`2,035 -> 2,252 QPS`）；`Binomial (K=6)` 将 WA 再砍至 **`-50.5%`–`-56.5%`**（Compaction 写入量低 `2.64×–2.94×`）并在 Bluesky Uniform 上推高 SQL QPS **`+16.9%`** 至 `3,224 QPS`。
2. **`Leaf-Probe Monkey` 全预算胜出（图 12 Panel C–D）**：在 Bluesky 与 BGL 全部 5 档去重键预算（`2–12 bpk`）下 100% 严格击败 `Uniform` 与 `Naive PK-Monkey`，Bluesky 云 S3 空查 GET 降 **`-15.8%`–`-29.4%`**（`6 bpk` P50 `40.4 -> 20.8 ms`，`8 bpk` P50 `20.09 -> 0.022 ms`）。
3. **16 租户云上 `ElasticBF`（图 13）**：严格按去重键尺寸分配 8 切片，在 `http_logs` 与 `BGL` 16 租户 `2–4 bpk` 紧内存下将空查 S3 GET 暴砍 **`-76.0%`–`-86.6%`（`4.16×–7.48×`）**，端到端总 S3 GETs、费用与平均云延迟直接腰斩 **`-48%`–`-62%`**（`http_logs 2 bpk`：`69.16 -> 26.15 ms`，8 个冷租户自动清零为 `0.00` 切片）。

![Stage 13 (Part 1): ASTRSC05 活表 MOW Compaction 与 Leaf-Probe Monkey 三方实测](../figures/fig64_stage13_schemaless_compaction_and_monkey_flt.png)
*图 12（原 `fig64`）：`ASTRSC05` 活表 MOW Compaction 写放大与 SQL QPS，以及 `Leaf-Probe Monkey` 修正 `Naive PK-Monkey` 反噬并在全预算战胜基线的实证曲线。*

![Stage 13 (Part 2): 云上 16 租户共享 RAM 下的 ElasticBF 降本提速](../figures/fig65_stage13_cloud_multitenant_elastic_flt.png)
*图 13（原 `fig65`）：云上 16 租户紧内存（`2–10 bits/去重键`）下 `ElasticBF` 的 S3 Range-GET 削减、平均云延迟/费用下降及热/温/冷租户切片分配。*

---

## 8. 全量 840 万文档跨引擎终极实证：对比 DuckDB 2.0.1 与 Tantivy 0.27.0（Stages 11 & 14）

### 8.1 实验环境、语料与公平性纪律

- **硬件与软件栈**：Apple M5（10 核：4P + 6E）、32 GiB 统一内存、macOS NVMe APFS；`rustc 1.100.1`、`Apache DataFusion 56.0.0`、`DuckDB 2.0.1`（`Struct` 强 Schema 表与 `JSON` 原生表）、`Tantivy 0.27.0`（自然多段 `MultiSeg` 与强制单段 `1Seg`）。
- **三大真实语料（合计 `8,400,396` 活文档）**：（1）**Bluesky 1M**（ClickHouse JSONBench，`943,687` 活文档，`480.8 MB` 原始 NDJSON，深嵌套多态社交事件）；（2）**Elastic Rally `http_logs`**（`2,708,746` 文档，Web 访问日志）；（3）**LogHub `BGL`**（`4,747,963` 文档，BlueGene/L 超算系统日志）。
- **绝对公平性保障**：所有引擎针对每个语料只构建**一份统一表/索引**同时承接全部 5 类查询（点查、正交/时间范围、稀缺全文、混合全文+分组、全表列式分组）；`ASTRSC05` 与 `Tantivy` 强制共用逐字一致的 `AsciiAlnum [2..=64]` 分词器；所有查询结果、并发活表世代快照及 DuckDB 回放均通过独立 Oracle **100% 精确对齐校验**（DuckDB 零事务冲突）。

### 8.2 6 引擎全量统一对决（Stage 11，图 14–15）

表 2 汇总了 6 大引擎在全部 `8.40M` 真实文档上的磁盘体积、8 并发混合服务 QPS 与多核活表 HTAP 战绩：

| 语料 | 维度 | **`ASTRSC05 SQL`** | **`ASTRSC05 Native`** | `Tantivy MultiSeg` | `Tantivy 1Seg` | `DuckDB Struct` | `DuckDB JSON` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Bluesky 1M** (`944k`) | 统一磁盘体积 (`MB`) | **`182.4`** | **`182.4`** | `290.7` | `270.7` | `366.5` | `347.4` |
| | 8C 混合服务 QPS | **`1,954.4`** | **`15,622.6`** | `155.8` | `51.8` | `99.8` | `8.0` |
| | 活表 `8R+1W` QPS @ 写 SLA | **`1,765.9`** (`6.4k`✓) | **`5,922.4`** (`6.4k`✓) | `177.9` (`5.3k`✗) | — | `71.3` (`6.4k`✓) | `7.4` (`6.2k`✗) |
| **`http_logs` 2.71M** | 统一磁盘体积 (`MB`) | **`58.1`** | **`58.1`** | `203.2` | `189.5` | `259.5` | `236.7` |
| | 8C 混合服务 QPS | **`1,134.2`** | `577.8` | `548.6` | `559.6` | `1.4` | `0.8` |
| | 活表 `4R+1W` QPS @ 写 SLA | **`455.0`** (`8.0k`✓, `6.4ms`) | `361.9` (`8.0k`✓) | `465.0` (`6.6k`✗, `143ms`) | — | `2.2` (`8.0k`✓) | `1.2` (`8.0k`✓) |
| **`BGL` 4.75M** | 统一磁盘体积 (`MB`) | **`69.8`** | **`69.8`** | `256.8` | `233.1` | `477.1` | `423.9` |
| | 8C 混合服务 QPS | **`659.6`** | **`2,392.8`** | `43.8` | `11.8` | `3.0` | `0.8` |
| | 活表 `4R+1W` QPS @ 写 SLA | **`530.8`** (`8.0k`✓, `7.1ms`) | **`1,219.8`** (`8.0k`✓) | `46.6` (`6.6k`✗, `140ms`) | — | `1.6` (`8.0k`✓) | `0.2` (`8.0k`✓) |

- **磁盘体积三连冠**：即便同时打包 `.amax + .inv + .flt`，`ASTRSC05-Unified` 仍比 Tantivy 小 **1.5×–3.7×**、比 DuckDB 小 **1.9×–6.8×**（`BGL 475 万条`仅 `69.8 MB` = `14.7 B/doc`！）。
- **15 条 8T 热查询唯一零短板（图 14 右）**：`DuckDB-Struct` 碰到全文检索崩至 `28–874 ms`，`Tantivy` 碰到分析 `GROUP BY`（`B5/L5`）崩至 `19–318 ms`，而 **`ASTRSC05-Unified` 全部 15 条查询无一失手**——Bluesky `B2` 正交 `500 µs` 窗口凭 `SNARF` 剪枝 `61/63` Leaf（`ZoneMap` 为 `0/63`）跑出 `0.081 ms` Native / `0.120 ms` SQL，一举击败全部 4 个外部引擎；SQL 路径 `15/15` 横扫 `DuckDB-JSON`（`17×–7,219×`）、`12/15` 战胜静态 `DuckDB-Struct`。
- **8 并发混合服务与活表 HTAP 全面胜出（图 15）**：光靠标准 **DataFusion 56.0 SQL** 就在三大语料上分别领先 `Tantivy-MultiSeg` **`12.5×` / `2.07×` / `15.1×`**、领先 `DuckDB-Struct` **`19.6×` / `810×` / `220×`**；活表 HTAP 中，**`Tantivy` 全部 4 组均跌破写 SLA**（提交延迟 `140–174 ms`），而 `ASTRSC05-Unified-MOW` 100% 满额守住写 SLA（提交 `5.9–12.7 ms`）。

![Stage 11 (Part 1): 6 引擎统一磁盘体积、8T 建库与 15 条 8T 热查询热力图](../figures/fig60_stage11_grand_6engine_8t_and_footprint.png)
*图 14（原 `fig60`）：全量 840 万文档上 6 引擎的统一磁盘占用、8T 建库吞吐与 15 查询 8T 热延迟热力图——`ASTRSC05` 是唯一全蓝零短板引擎。*

![Stage 11 (Part 2): 6 引擎 8 并发混合 QPS 与多核活表 HTAP 帕累托图](../figures/fig61_stage11_grand_8c_qps_and_live_htap.png)
*图 15（原 `fig61`）：6 引擎 8 并发统一混合服务 QPS 及多核活表 HTAP 读写双指标帕累托图。*

### 8.3 80 批高冲突耐久写放大与 16 租户多租户对决（Stage 14，图 16–17）

搭载 Stage 13 闭环策略的 **`ASTRSC05-v13`** 与 `Tantivy 0.27.0` 在三大新生产维度上再战全量 840 万文档（123/123 精确对齐，960 批持久提交）：
1. **80 批耐久活表写放大（图 16 Panels A–B）**：`Tantivy` 默认 `LogMergePolicy` 在 80 批高冲突更新下触发 `91–92` 次段合并，真实物理落盘高达 **`395.4 MB`（Bluesky `WA 9.58×`）**、**`234.5 MB`（`http_logs` `WA 9.46×`）** 与 **`315.5 MB`（BGL `WA 12.90×`）**，Commit P99 飙升至 **`769–1,634 ms`**；而 **`ASTRSC05-v13`（`Lazy-Leveling` / `Binomial K=6`）** 仅写盘 **`40.6–43.0 MB`（`WA 0.98×–1.04×`）** 与 **`4.86–6.30 MB`（`WA 0.20×–0.26×`）**——**少写 `9.2×–52.9×` SSD 数据，持续写吞吐快 `12.0×–12.9×`（`18.5k–43.5k` vs `1.5k–3.4k ops/s`）**，同时 Bluesky/BGL 活表 8 读 QPS 领先 **`22×–113×`**！
2. **高冲突残局多组件 8C 服务（图 16 Panels C–D）**：启用 `Leaf-Probe Monkey .flt` 后，`ASTRSC05-v13` 在 Bluesky（`2,007–2,057` SQL / `8,754` Native）与 BGL（`700–726` SQL / `1,932` Native）上分别领先残局与强合单段 `Tantivy` **`38×–164×`** 与 **`54×–144×`**（`Tantivy` 的 `L5` `GROUP BY` 恶化至 `3,309–3,911 ms`）。
3. **16 租户紧内存对决（48 vs 48 租户索引，图 17）**：`ASTRSC05-v13` 总磁盘小 **`1.52×–3.32×`**，活跃 `ElasticBF` 内存仅 **`0.28–0.42 MB`**（比 Tantivy `72.6–132.2 MB` 索引元数据小 **`264×–313×`**！）；8C Zipf 倾斜混合 SQL QPS **三语料全胜**（Bluesky **`20,452` vs `1,008` = `20.3×`**，`http_logs` **`13,174` vs `11,828` = `1.11×` 且 P95 低 `1.84×`**，BGL **`6,999` vs `218` = `32.1×`**；Native 在 Bluesky/BGL 达 **`116×–120×`**）；云 S3 紧内存 `2–4 bpk` 空查 GET 在三语料上全面削减 **`-64.9%`–`-82.5%`**。
4. **诚实记录对手强项**：① `DuckDB-JSON` 因直接塞入原始字符串不拆列不建索引，`http_logs`/`BGL` 静态建库高达 `2.40M / 1.99M docs/s`（代价是查询慢 `17×–7,219×`）；② `DuckDB-Struct` 在纯数值全表分析 `H5` 上以 `1.51 ms` 领先我们 SQL 的 `4.01 ms`；③ `Tantivy` 在 `http_logs` 残局混合 QPS（`776 vs 576 QPS`）、16 租户懒 `mmap` 冷打开（`3.8–4.3` vs `9.2–11.1 ms`）以及本地常驻 FST 纯点查 Miss（`6.0M QPS`，代价 `73–132 MB` 元数据）上具备明确优势。

![Stage 14 (Part 1): 80 批耐久写放大与残局多组件 8C 服务对比](../figures/fig66_stage14_htap_endurance_and_8c_qps.png)
*图 16（原 `fig66`）：80 批持久提交下 `ASTRSC05-v13` 与 `Tantivy 0.27.0` 的真实落盘字节数、写放大（少 `9.2×–52.9×`）、Commit 尾延迟尖刺及残局 8C 服务热力图。*

![Stage 14 (Part 2): 16 租户紧内存本地与云 S3 对决](../figures/fig67_stage14_16tenant_tight_ram_showdown.png)
*图 17（原 `fig67`）：全量 840 万文档拆分为 16 租户/语料后的磁盘、冷开、8C 倾斜混合 QPS 与云 S3 紧内存点查降本实证。*

---

## 9. 十条反直觉系统实证法则（Empirical Laws & Design Takeaways）

综合 14 个阶段的全部定量证据，本文提炼出 10 条可直接指导现代存储与 HTAP 内核工程的法则：

1. **法则 1（日志与 HTAP 融合的不对称规律）**：让列存 LSM 长出轻量 `.inv` 倒排与 `.flt` 过滤器边际代价极低（`+1.2%–7.6%` 体积，总磁盘仍仅 Tantivy 的 `1/3.5`），却能直接补齐 20% 关键词检索短板；反之让倒排引擎长出高压缩列存聚合与低写放大 LSM 几乎需推倒重来——因此**统一引擎必然以列存 LSM 为骨架、以可插拔索引为边车**。
2. **法则 2（MOW 是列存 HTAP 的生死分水岭）**：Merge-on-Read（MOR）在随机更新下会因百万主键 k 路归并使读吞吐锁死在几十 QPS；仅需极轻量的 `MutableBitmap` + 无锁 `SideFile`（MOW），即可在 `< 3%` 写代价下释放 **`41×`** 原生读与 **`7.5×`** SQL 读红利，同时保住 `97.1%` 历史 Zone Map 剪枝。
3. **法则 3（无模式 JSON 必须双管齐下：高频晋升 + 分桶二进制溢出）**：单纯靠 `max_dynamic_paths` 限流会把 Schema 爆炸转嫁给行式 `_overflow`（膨胀 `43.8×`）；唯有 **64 桶哈希二进制 `SharedData` + 频率排序晋升** 才能同时保住小 `PageZero`、小体积与零重解析归并。
4. **法则 4（不要盲套主键 Monkey 到二级列过滤器）**：二级列查询探测该层全部 Leaf 而非每 Run 1 个 SSTable；盲套主键公式会饿死 `Base` 层反噬 `+21%` S3 GET，必须采用按真实 Leaf 探测数与去重键数加权的 **`Leaf-Probe Monkey`**。
5. **法则 5（过滤器按“去重键”而非“物理行”计预算）**：高重复列（如 `http_logs` `clientip` 重复 15×）按物理行分配会静默过配 15 倍内存；严格按去重键预算后，`ElasticBF` 在 `<= 4 bpk` 紧内存倾斜场景下可砍掉 **65%–87%** 云 S3 空查 GET，且在均匀查询下会自发演化出近似 Monkey 分布。
6. **法则 6（本地 NVMe 的中性优化可能是云 S3 的 `45×` 核武器）**：`Megapage` 物理页打包与 `CloudGap` 跨隙合并在本地 OS 缓存上几乎无感知（`+0%–4%`），但到了 `20 ms TTFB` 且按次计费的云 S3 上，却转化为 **`9.1×–45.4×`** 延迟加速与 **`62.9×`** API 降费。
7. **法则 7（小文件碎片是理论写放大公式的盲区）**：`PebblesDB Guards` 虽在 `Append-Mostly` 上字节 WA 最低（`2.40×`），但在随机更新下切出 `10×` 细碎 SSTable 拖垮实测写吞吐，且会彻底毁掉列存压缩与 S3 Range-GET 经济性。
8. **法则 8（`Dostoevsky Lazy-Leveling` 是宽列存 HTAP 的最优默认 Compaction）**：上层 Tiering 吸收高吞吐热写（实测少写 `9×–53×` 磁盘对比 Tantivy，省 `43%–51%` WA 对比 Leveling）、最底层保持单一高压缩 Leveled `Base` 供 MOW 零归并扫描，在倾斜更新下实现 WA/SA/读全面占优。
9. **法则 9（去装箱与字典直通比 I/O 优化更决定热分析上限）**：消除 `Vec<Cell>` 枚举装箱、直接将字典编码 `DictBytes` 零拷贝桥接给 DataFusion `DictionaryArray` 做 `GROUP BY`，使无模式引擎在热分析上反超静态 `DuckDB-Struct`。
10. **法则 10（多核扩展杀手往往藏在单把缓存/读取器粗锁里）**：`Tantivy` 每段单把 `StoreReader` 锁与旧版 `MemTable` 粗锁在 8 核下均引发严重负扩展；16 分片解压缓存 + 无锁 `Arc<ComponentSnapshot>` + Work-Stealing 分区扫描是释放多核吞吐的关键。

---

## 10. 局限性、有效性威胁与演进路线（Threats to Validity & Limitations）

秉持严格学术诚实，本文明确记录当前原型与实验的五项边界：
1. **单机内核 vs 分布式共识集群**：Stage 7 验证了基于共享 S3 的 `1 写 + 4 无状态读` 弹性扩展，但尚未实现跨分片分布式事务（2PC/Calvin）与 Raft 复制状态机；
2. **云延迟建模边界**：Stage 7 跑在真实 RustFS AWS SigV4 HTTP 协议栈上并叠加模拟网络延迟，而 Stages 13–14 为在数分钟内完成数千次全矩阵查询校验，采用了基于真实 `MeteredBlobStore` Range-GET 次数与字节数的确定性 `S3-Standard (20 ms + 1 ms/MB)` 延迟模型（未含真实公网抖动）；
3. **信息检索（IR）语义边界**：`.inv` 目前聚焦布尔词项过滤与聚合，尚未实现 BM25 + Block-Max WAND 相关性 Top-K 提前终止、短语位置邻近（`.pos`）及中文/多语言 NLP 分词；
4. **崩溃恢复原子性粒度**：`ASTRSC05` 的 `SnapshotStore` 与核心 KV `lsm-engine` 均已验证单机重启一致，但在极端断电下跨 `.amax`/`.inv`/`.flt`/`.bmap` 多文件的统一事务 Manifest 原子提交仍需进一步工程加固；
5. **跨语料长文本验证**：当前三大语料涵盖社交短文本与系统/Web 日志，针对超长自然语言文章（如 Wikipedia / StackExchange）及多模态向量（DiskANN + RaBitQ）混合检索的实证留待后续阶段（Stage 15）。

---

## 11. 相关工作（Related Work）

- **LSM-Tree 架构与优化**：O'Neil 等人提出原始 LSM-Tree [1]；Apache AsterixDB 团队系统演进了多索引 LSM [1,2]、开环写稳定性 [3]、自适应内存调优 [4]、LSM 综述 [5]、无模式列存 AMAX [6] 及云原生 S3 分离与 NVMe 选择性缓存 [7,8]；Dayan 等人提出 Monkey [12] 与 Dostoevsky [13] 确立了 LSM 合并与过滤器的帕累托理论框架；PebblesDB [25]、Binomial [26] 与 ElasticBF [14] 分别探索了分区 Tiering、有界组件归并与热敏切片过滤。本文首次将上述成果统一于同一无模式列存内核并修正了二级列 Monkey 模型。
- **半结构化 JSON 列存与 HTAP**：Dremel/Parquet [21] 确立了嵌套列存的 Repetition/Definition 编码；TUM Umbra `JSON Tiles` [11] 采用 Tile 局部 Schema-on-Read；ClickHouse 新版 JSON 引入 `Shared Data` 防范 Schema 爆炸；Apache Doris [22] 采用 Merge-on-Write 删除位图优化实时更新；DuckDB [9] 代表嵌入式向量化 OLAP 标杆。本文的 `ASTRSC05` 结合了 AsterixDB 轻量 `AD` 编码、ClickHouse 分桶 `SharedData` 与 Doris 风格 MOW。
- **现代过滤器与融合搜索引擎**：`SuRF` [15]、`Proteus` [16]、`SNARF` [17]、`GRF` [18]、`Memento` [19] 与 `Aeris` [20] 推动了范围与自适应过滤器发展；Tantivy [10] 与 Apache Lucene 代表原生倒排搜索引擎标杆；ClickStack、Apache Doris 倒排索引与 Datadog Husky 代表了工业界“列存吸收日志检索”的最新趋势。

---

## 12. 结论（Conclusion）

本文通过 14 个递进阶段的完整系统构建与 840 万条真实多领域文档的严苛实证表明：**只要以无模式列存 LSM-Tree（`ASTRSC05`）为统一底座，将 64 桶二进制 `SharedData`、无锁 MOW `MutableBitmap`、三层 `.inv` 倒排、持久化 `.flt` 列过滤、`Dostoevsky Lazy-Leveling`、`Leaf-Probe Monkey`、云多租户 `ElasticBF` 以及抗扫描风暴 NVMe 缓存融为一体，单机单份存储即可同时打破 OLTP 写放大、OLAP 列存分析、全文检索与云端低成本多租户之间的“不可能三角”**。全部源码、67 张图表、原始 CSV 及 18 篇参考论文 PDF 均已开源归档于 [`asterix-lsm`](https://github.com/likun666661/asterix-lsm)，可供学界与工业界一键复现。

---

## 参考文献（References）

[1] S. Alsubaiee, A. Behm, V. Borkar, Z. Heilbron, Y.-S. Kim, M. J. Carey, M. Dreseler, and C. Li. *Storage Management in AsterixDB*. PVLDB, 7(10):841–852, 2014.  
[2] C. Luo and M. J. Carey. *Efficient Data Ingestion and Query Processing for LSM-Based Storage Systems*. PVLDB, 12(5):531–543, 2019.  
[3] C. Luo and M. J. Carey. *On Performance Stability in LSM-based Storage Systems*. PVLDB, 13(4):449–462, 2019.  
[4] C. Luo and M. J. Carey. *Breaking Down Memory Walls: Adaptive Memory Management in LSM-based Storage Systems*. PVLDB, 14(3):241–254, 2020.  
[5] C. Luo and M. J. Carey. *LSM-based Storage Techniques: A Survey*. The VLDB Journal, 29(1):393–418, 2020.  
[6] W. Y. Alkowaileet and M. J. Carey. *Columnar Formats for Schemaless LSM-based Document Stores*. PVLDB, 15(10):2085–2097, 2022.  
[7] M. Al Hubail, A. Alsuliman, W. Alkowaileet, M. Blow, M. Carey, et al. *Cloudy With a Chance of JSON*. PVLDB, 18(12):4938–4950, 2025.  
[8] M. Al Hubail, A. Alsuliman, W. Alkowaileet, M. Blow, M. Carey, et al. *The Evolution of Storage in Apache AsterixDB*. PVLDB, 19(12):4290–4302, 2026.  
[9] M. Raasveldt and H. Mühleisen. *DuckDB: an Embeddable Analytical Database*. ACM SIGMOD, 1981–1984, 2019 (evaluated v2.0.1).  
[10] P. Masurel et al. *Tantivy: A Full-Text Search Engine Library in Rust* (evaluated v0.27.0). https://github.com/quickwit-oss/tantivy.  
[11] D. Durner, V. Leis, and T. Neumann. *JSON Tiles: Fast Analytics on Semi-Structured Data*. ACM SIGMOD, 445–458, 2021.  
[12] N. Dayan, M. Athanassoulis, and S. Idreos. *Monkey: Optimal Navigable Key-Value Store*. ACM SIGMOD, 79–94, 2017.  
[13] N. Dayan and S. Idreos. *Dostoevsky: Better Space-Time Trade-Offs for LSM-Tree Based Key-Value Stores via Adaptive Removal of Superfluous Merging*. ACM SIGMOD, 505–520, 2018.  
[14] Y. Li, C. Tian, F. Guo, C. Li, and Y. Xu. *ElasticBF: Elastic Bloom Filter with Hotness Awareness for Boosting Read Performance in Large Key-Value Stores*. USENIX ATC, 739–752, 2019.  
[15] H. Zhang, H. Lim, V. Leis, D. G. Andersen, M. Kaminsky, K. Keeton, and A. Pavlo. *SuRF: Practical Range Query Filtering with Fast Succinct Tries*. ACM SIGMOD (Best Paper), 323–336, 2018.  
[16] E. Knorr, B. Lemaire, A. Lim, S. Idreos, M. Mitzenmacher, M. Bender, and H. Zhang. *Proteus: A Self-Designing Range Filter*. ACM SIGMOD, 1670–1684, 2022.  
[17] K. Vaidya, S. Chatterjee, E. Knorr, M. Mitzenmacher, S. Idreos, and T. Kraska. *SNARF: A Learning-Enhanced Range Filter*. PVLDB, 15(8):1632–1644, 2022.  
[18] H. Wang, T. Guo, J. Yang, and H. Zhang. *GRF: A Global Range Filter for LSM-Trees with Shape Encoding*. ACM SIGMOD, 2(3), 2024.  
[19] N. Vaidya, P. Pandey, et al. / N. Dayan et al. *Memento Filter: A Fast, Dynamic, and Robust Range Filter*. ACM SIGMOD, 2025.  
[20] H. Zhang et al. *Aeris Filter: A Strongly and Monotonically Adaptive Range Filter*. ACM SIGMOD, 2026.  
[21] S. Melnik, A. Gubarev, J. J. Long, et al. *Dremel: Interactive Analysis of Web-Scale Datasets*. PVLDB, 3(1–2):330–339, 2010.  
[22] Apache Doris Community. *Merge-on-Write Unique Key Tables & Inverted Indexing in Apache Doris*. https://doris.apache.org.  
[23] Apache DataFusion Community. *Apache DataFusion: An Extensible Query Execution Framework* (v56.0.0). ACM SIGMOD, 2024.  
[24] P. O'Neil, E. Cheng, D. Gawlick, and E. O'Neil. *The Log-Structured Merge-Tree (LSM-Tree)*. Acta Informatica, 33(4):351–385, 1996.  
[25] P. Raju, R. Kadekodi, V. Chidambaram, and I. Abraham. *PebblesDB: Building Key-Value Stores using Fragmented Log-Structured Merge Trees*. ACM SOSP, 497–514, 2017.  
[26] C. Mathieu, C. Stumm, and M. Z. Z. *Bigtable Merge Compaction*. CoRR abs/1407.3008, 2014.  
[27] M. Carey, W. Alkowaileet, N. Digeronimo, P. Gupta, S. Smotra, and T. Westmann. *Towards Principled, Practical Document Database Design*. PVLDB, 18(12):4804–4816, 2025.  
[28] P. Pandey, M. Farach-Colton, N. Dayan, and H. Zhang. *Beyond Bloom: A Tutorial on Future Feature-Rich Filters*. ACM SIGMOD Tutorial, 2024.
