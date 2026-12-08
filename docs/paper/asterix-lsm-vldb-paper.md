# Asterix-LSM：面向 HTAP 与日志可观测性的统一 PAX 列存、自适应内存与混合全文检索 LSM 引擎架构及实证研究

> **English Title**: *Asterix-LSM: Unifying HTAP Columnar Storage, Adaptive Memory Control, and Hybrid Full-Text Search in an LSM-Tree Engine — An Empirical Study Against DuckDB and Tantivy*  
> **格式定位**：VLDB Experiments, Analysis & Benchmarks (EAB) / Systems 论文格式（中文精读版）  
> **对应开源代码与全部可复现产物**：`asterix-lsm`（Rust 1.100.1，62 项自动化与崩溃恢复测试，31 张 300 DPI 图表，零抽样全量 CSV 与 SHA-256 校验）

---

## 摘要（Abstract）

现代数据基础设施长期处于“三足鼎立”的割裂状态：事务与高并发更新依赖 **LSM-Tree / B+-Tree**（如 RocksDB），分析聚合依赖 **列存 OLAP 引擎**（如 DuckDB、ClickHouse），全文检索依赖 **Lucene 派搜索引擎**（如 Elasticsearch、Tantivy）。维护跨系统双写与 CDC 同步带来了高昂的存储膨胀、数据一致性与运维成本。本文设计并从零用纯 Rust 实现了统一存储内核 **`asterix-lsm`**（核心 crate 零 Arrow/DataFusion/Tantivy 依赖），将 Chen Luo 博士论文中的核心 LSM 优化理论（可写删除位图 `MutableBitmap` 与无锁 `SideFile` 归并、开环写稳定性、共享多 LSM 内存池与白盒在线 `MemoryTuner`）与三项面向 HTAP 和日志场景的关键演进深度融合：**（1）支持 16 KiB 时间聚类 LZ4 子页与子页级解压态 `BlockCache` 的 PAX 列式 SSTable（`ASTRPX02`）**；**（2）面向齐夫分布长尾词表的 2-bit Tag 三层混合倒排索引（62-bit 内联 `df <= 2` / 128-doc 块级 FOR-Delta / Roaring Bitmap）**；**（3）锁外预建内存倒排与 PAX 列切片的无锁不可变微批次队列（`Arc<MemBatch>`）**。

我们在三大真实数据集（**100 万 Bluesky 社交事件 + 5 万次历史改删**、**474.8 万行 LogHub BGL 超算日志**、**270.9 万行 Elastic Rally `http_logs`**，合计 **845.7 万条真实记录**）上，与满血配置的 **DuckDB 2.0.1** 及 **Tantivy 0.27.0**（自然多段与单段强制合并双形态）进行了 100% 逐行精确对齐的端到端实证。核心发现包括：（1）在 Bluesky 1M HTAP 上，PAX 化使分析查询提速 **15×–63×**、在 4/7 条 SQL 上击败 DuckDB 2.0 ART 且 1k 批写快 **4.94×**；（2）在 2,941 万条 BGL 日志倒排项上，`83.50%` 的局部词条实现 62-bit 内联零 `.pst` 读，三层混合倒排总大小缩水 **-56.8%** 且 `.pst` 纯倒排体积（`15.84 MB`）反超 Tantivy `.idx`（`16.85–17.38 MB`）**-6.0% 至 -8.9%**；（3）升级 `ASTRPX02` LZ4 + 16 KiB 解压态子页缓存后，PAX 体积下降 **-46.4%**，低扇出回表提速 **11.6×–49.0×**，在 BGL 3 万行级正文回表（`BGL3`–`BGL5`）与时间窗检索（`BGL6`、`HTTP5`）上分别反超 Tantivy **7.0×–10.0×** 与 **4.1×–110.9×**；（4）8 线程并发读下，Tantivy 因每段单把 `StoreReader` `Mutex` 发生负扩展（`0.66×–0.87×`），而 `asterix-lsm` 16 分片解压缓存线性扩展 **5.01×–5.46×**（`BGL3` 领先 **61.6×**）；（5）在 4 读 + 1 持久化流式写的混合 HTAP 压力下，`Arc<MemBatch>` 实现对 Tantivy 的全面反超：持久化写吞吐 **`148,100` vs `15,700 rows/s`（9.43×）**、混合读 QPS **`512.6` vs `92.0 QPS`（5.57×）**、`BGL3` 读 P50 **`2.77` vs `40.85 ms`（14.8×）**。

---

## 1. 引言（Introduction）

过去十年中，数据密集型应用（社交媒体流、实时风控、基础设施日志与可观测性）呈现出高度耦合的 **HTAP + 全文检索（Hybrid Transactional, Analytical, and Search Processing）** 特征：系统既要以毫秒级延迟持久化接收高频写入与随机改删，又要支撑亚毫秒级时间窗过滤、数万行级文本正文聚合以及全表列式分组统计。

然而，工程界长期依赖三套异构引擎拼装：（i）基于 **LSM-Tree** [1] 的写优化主库（RocksDB、Apache AsterixDB [2]）；（ii）基于 **列存块压缩与向量化执行** 的分析引擎（DuckDB [9]、ClickHouse）；（iii）基于 **不可变倒排段与 LZ4 DocStore** 的搜索引擎（Lucene、Tantivy [10]）。这引出了一个根本性的体系结构问题：

> **将现代列存布局、混合倒排压缩、Zone Map 剪枝与无锁微批次并发原生融合进同一棵 LSM-Tree 后，它与最顶尖的专用 OLAP 引擎（DuckDB）和原生搜索引擎（Tantivy）之间的真实性能边界究竟在哪里？**

本文以 Chen Luo 2020 年 UC Irvine 博士论文 *On Optimizing LSM-based Storage for Big Data Management Systems* [2] 为理论基座，构建了干净、崩溃安全、零重型依赖的 Rust LSM 存储引擎 **`asterix-lsm`**，通过六个递进阶段的系统演化与严格控制变量的跨引擎实证，给出定量答案。本文的核心贡献总结如下：

- **C1（经典 LSM 理论的现代真机复现与边界校准）**：在真实崩溃安全 Rust 引擎上完整实现并实证评估了 Chen Luo 论文第 4/5/6 章核心机制，定量揭示了闭环校准虚高（`+62.9%` 至 `+192.2%`）、Theorem 5.1 与 Pacing 的读写博弈、`MutableBitmap` 保护 97.1% 历史 Zone Map 剪枝、以及白盒 `MemoryTuner` 耦合缓存效应与 `10%` 缩容步长护栏。
- **C2（PAX LZ4 16 KiB 子页与解压态子页缓存协同设计）**：提出面向 LSM-HTAP 的 `ASTRPX02` PAX 格式——磁盘与 OS Page Cache 存 LZ4 压缩的 16 KiB 时间聚类子页（带 `12.5%` 不可压缩自动回退），用户态 16 分片 `BlockCache` 按子页粒度存**已校验 CRC32 且已解压**的列视图，从根源上化解了冷读 I/O 与热读解压 CPU 的经典二律背反。
- **C3（面向齐夫日志词表的 2-bit Tag 三层混合倒排索引）**：实现 `DirectFst` / `BlockFst` 双词典布局 + 62-bit 2-bit Tag 三级编码（`df=1/2` 零 `.pst` 内联、`3..2048` 128-doc FOR-Delta、`>2048` Roaring），在 2,941 万条真实系统日志倒排项上量化了非单调内联 ID 引发的 `DirectFst` 后缀反噬（`+158.9%`），并验证了 `.pst` 体积超越 Tantivy 原生 `.idx`（`-6.0%` 至 `-8.9%`）。
- **C4（无锁索引化 `Arc<MemBatch>` 消除混合 HTAP 读写互阻）**：通过真实 4 读 + 1 写并发实验暴露出传统活跃 MemTable 互斥锁深拷贝与线性重分词瓶颈，进而提出锁外预建内存倒排与 PAX 列切片的 `Arc<MemBatch>` + 原子覆盖位图架构，将混合读 QPS 提升 **10.29×**、持久化写吞吐提升 **5.92×**、并发 `BGL3` 读 P50 降低 **30.3×**。
- **C5（846 万条真实数据的零水分跨引擎实证与设计法则）**：在 Bluesky 1M、LogHub BGL 4.75M 与 Elastic Rally `http_logs` 2.71M 上，与 DuckDB 2.0.1 和 Tantivy 0.27.0 完成 100% 逐行精确一致的单核与多核对决，提炼出 7 条可直接指导工业存储选型与引擎设计的反直觉实证法则。

---

## 2. 系统架构与核心存储原语（System Architecture）

`asterix-lsm` 采用严格的分层解耦设计：核心引擎 `crates/lsm-engine` 仅依赖纯 Rust 基础库（`crc32fast`、`xxhash-rust`、`lru`、`parking_lot`、`fst`、`roaring`、`lz4_flex`），完全独立于 SQL 执行层（Apache DataFusion 56.0 + Apache Arrow [12]），确保所有存储原语均可通过 Direct Rust API 与 SQL 两条路径分别评测，从而精确剥离 SQL 解析与计划开销。

```mermaid
flowchart TB
    subgraph Client["查询与写入接口层"]
        API["Direct Rust API (Zero SQL Floor)"]
        SQL["Apache DataFusion 56 SQL (Multi-Partition Pushdown)"]
    end

    subgraph WritePath["无锁混合写入与自适应内存层 (Ch. 5 / Ch. 6 / Stage 5.6)"]
        WL["Writer Lock + Authoritative WAL (1k Group Commit / CRC32)"]
        DRAFT["Off-Lock DraftBatch Builder (Tokenize + PAX Split + Zone Map)"]
        MB["Active & Immutable Vec<Arc<MemBatch>> (MemInverted + MemColumns + Atomic Deleted)"]
        POOL["Multi-LSM WriteMemoryPool (MinLsn / Optimal) + White-Box MemoryTuner"]
    end

    subgraph Storage["PAX 列式持久化存储层 (ASTRPX02 / Ch. 4 / Stage 4.6)"]
        SST["PAX SSTables: Uncompressed Int64/DictBytes + 16 KiB LZ4 Filter-Ordered Bytes Sub-Pages"]
        BMAP["Mutable Delete-Bitmap (.bmap) + Lock-Free SideFile Compaction"]
        INV["3-Tier Hybrid Inverted Sidecar (.inv: BlockFst/DirectFst + 62b Inline / FOR-Delta / Roaring)"]
    end

    subgraph Cache["16 分片解压态缓存与幽灵缓存"]
        BC["Sharded BlockCache (Decoded 16 KiB PAX Pages: 0 I/O, 0 CRC, 0 LZ4)"]
        GC["Zero-Payload GhostCache (Query vs Merge Marginal Saved Reads)"]
    end

    API --> MB
    SQL --> API
    WL --> DRAFT --> MB
    MB -.->|"Async Flush"| SST
    MB -.->|"Build .inv"| INV
    POOL -.->|"Resize & Evict"| BC
    POOL -.->|"Flush Selection"| MB
    SST --> BC
    BC -.->|"Evicted Keys"| GC
    SST --- BMAP
    SST --- INV
```

### 2.1 分区层级 LSM 内核与权威单 WAL 组提交
`lsm-engine` 实现标准 Partitioned Leveling LSM：L0 允许键范围重叠，L1 及以下每层由键范围互不重叠的 SSTable 组成，层容量按倍率 $T$ 指数增长。在多表结构化场景（`primary` + 轻量 `pki` + 二级索引 `secondary_did`）中，Stage 2.6 引入**权威单 WAL + 1,000 行 Group Commit**：由主表 WAL 承担唯一同步落盘职责（将 3 棵树串行 3 次 `sync_data()` 降至 1 次），辅助索引通过崩溃恢复重放保证最终一致。

### 2.2 Ch. 4 辅助结构：`MutableBitmap`、无锁 `SideFile` 与有状态游标
为解决异地更新破坏 Zone Map 与二级索引的问题 [3]，每个不可变 SSTable 挂载 CRC32 校验的 `.bmap` 1-bit-per-entry 删除位图（内存为单调 `0 -> 1` `AtomicU64` 数组）。当后台 Compaction 正在归并一批旧 SSTable 时，采用无锁 **`SideFile` 协议（Algorithm 3）**：前台更新原子置位旧 `.bmap` 并将 `(key, delete_seq)` 追加到归并专属 Side-file，Compaction 提交新版本前严格遵循不变式：

$$\text{mark\_deleted}(\text{out\_pos}) \iff \text{delete\_seq} > \text{entry\_seq}$$

从而杜绝并发覆盖引发的 ABA 误删。二级索引回表采用 **Batched Point Lookup + Stateful SSTable Cursor（指数搜索）+ 64-byte 对齐 Blocked Bloom Filter**，使有序主键批查几乎完全绕过 Block Cache 锁探测。

### 2.3 `ASTRPX02` PAX 列式存储与解压态子页缓存
参照 PAX [6] 与 Lethe 键交织思想 [7]，每个 SSTable 由约 `8 MiB`（或 `4,096` 行）的 Stripe 组成，键顺序不变以维持 LSM 点查与归并语义，但内部按列存储：
- **`Int64`（时间戳/指标）与 `DictBytes`（低基数枚举）**：保持未压缩紧凑列布局，支撑 Zone Map 过滤与零解压扫描。
- **宽 `Bytes` 列（`raw_json` / 日志正文）**：在每个 Stripe 内部按 `filter_column`（时间戳）重排并切分为 **`16 KiB` 子页**，按 1-Byte Codec 帧格式落盘：`[codec: u8][raw_len: u32 (if 1)][payload][crc32: u32]`。仅当 `1 + 4 + compressed.len() <= raw.len() * 7 / 8`（至少省 `12.5%`）时写入 `codec = 1`（纯 Rust `lz4_flex`），否则自动回退 `codec = 0`（原始）。
- **子页级解压态 `BlockCache`**：以 `(tree_id, table_id, page_offset)` 为键，**磁盘与 OS Page Cache 存 LZ4 压缩态（~6 KiB/页），用户态 16 分片 `BlockCache` 存已过 CRC32 且已解压的 16 KiB 原始列页**。缓存未命中时仍将相邻缺失子页合并为单次 `read_span` 顺序读盘，而热命中实现 **0 磁盘 I/O、0 CRC32、0 LZ4 解压**。大表冷扫支持 `fill_cache = false` 旁路保护。

### 2.4 三层混合倒排索引（`.inv` Sidecar）
针对日志与社交语料典型的极端齐夫分布，每个 SSTable 在 Flush/Compaction 期间同步构建不可变 CRC32 `.inv` Sidecar，每个词项映射为一个 2-bit Tag 的 `u64` 描述符：
- **`0b00`（Inline Single，`df == 1`）**：高 62 位直存唯一 `doc_id`（0 字节 `.pst` 读）。
- **`0b01`（Inline Pair，`df == 2`）**：高 62 位拆为 `31 + 31` bit 双 `doc_id`（单段支持 $2^{31}$ 行，0 字节 `.pst` 读）。
- **`0b10`（FOR-Delta，`3 <= df <= 2048`）**：高 62 位指向 `.pst` 中 128-doc 块级 **Gap-Minus-One 位打包流**，每块含 `[first_doc, last_doc]` 元数据支持 `AND` 交集块级跳过。
- **`0b11`（Roaring Bitmap，`df > 2048`）**：高 62 位指向序列化 Roaring Bitmap [8]，用于高频词高效位运算交并。

词典支持两种布局对比：**`DirectFst`**（全词直入 FST）与 **`BlockFst`**（稀疏块首词 FST + 前缀压缩 `.dct` 块），查询结果在线执行 `AND NOT MutableBitmap` 过滤以保证改删实时一致。

### 2.5 无锁索引化 `Arc<MemBatch>` 微批次队列
为消除高并发读写混合下的活跃 MemTable 竞争，`DB::write_batch` 在独立 `write_lock` 下于**锁外**完成分词构建内存倒排 `MemInverted`（`HashMap<Box<str>, Vec<u32>>`）、预切分 `Arc` 共享 `MemColumns`、计算 `Zone` 并完成 WAL `sync_data()`；进入 `inner.state.lock()` 仅微秒级发布不可变 `Arc<MemBatch>` 并原子置位被覆盖旧槽位的 `deleted: Box<[AtomicU64]>`。读线程在 `state.lock()` 内仅克隆 `Arc<MemBatch>` 指针和几十字节的 `deleted` 快照即刻释放锁，锁外零拷贝并发检索（单行 `put` 则通过上限 `1,024` 行 / `256 KiB` 的轻量 `staging` 缓冲自动封段为 `Arc<MemBatch>`）。

### 2.6 Ch. 6 共享多 LSM 内存池与白盒在线 `MemoryTuner`
多棵 LSM 树共享总内存 $M = M_{\text{write}} + M_{\text{cache}}$。`WriteMemoryPool` 维护全局单调 LSN 与 4 种刷盘策略（`Static`、`MaxMemory`、`MinLsn`、`Optimal`）及 $f = 1.5$ 磁盘层阈值滞回 [5]。`BlockCache` 搭配零载荷 `GhostCache` 分别追踪查询与合并的边际缓存收益（`saved_q`、`saved_m`）。白盒在线 `MemoryTuner` 基于解析一阶导数最小化加权 I/O 代价 $\text{cost}(x) = \omega \cdot \text{write}(x) + \gamma \cdot \text{read}(x)$（$x = M_{\text{write}}$）：

$$\text{write}'(x) = \sum_{i=1}^{K} -\frac{\text{merge}_i(x)}{x \cdot \ln\left(\frac{|L_{N_i}|}{a_i \cdot x}\right)} \cdot \frac{\text{flush}_{\text{mem},i}}{\text{flush}_{\text{mem},i} + \text{flush}_{\text{log},i}} \qquad \text{(Eq. 6.5)}$$

$$\text{read}'(x) = \frac{\text{saved}_q + \text{saved}_m}{\text{sim}} + \text{write}'(x) \cdot \frac{\text{read}_m(x)}{\text{merge}(x)} \qquad \text{(Eq. 6.6)}$$

随后对最近 3 轮样本做最小二乘线性拟合与 Newton-Raphson 步长求解，并对被缩减侧施加默认 **`10%`** 步长安全上限以防震荡。

---

## 3. 实验方法与验证纪律（Experimental Methodology）

- **实验平台**：Apple Silicon M5（4 性能核 + 6 能效核，32 GiB 统一内存，内部 APFS NVMe SSD，macOS 26.5.1，关闭低电量模式），`rustc 1.100.1`（release）、`Apache DataFusion 56.0.0`、`DuckDB v2.0.1`、`Tantivy 0.27.0`。
- **三大真实数据集（零抽样，SHA-256 固化）**：
  1. **ClickHouse JSONBench Bluesky 1M**：`1,000,000` 条原生 JSON 事件（`480.8 MB`）+ `50,000` 次历史改删 -> **`943,687` 存活行**（`141,099` 唯一词、`1,190,782` 倒排项；主键 AT-URI 与时间戳正交）。
  2. **LogHub `BGL`（全量）**：**`4,747,963`** 行 Blue Gene/L 超算系统日志（`743 MB`，跨度 214.7 天，时间戳 100% 严格单调，`427,568` 唯一词、**`29,414,997` 倒排项**，`77.13%` 全局 `df <= 2`）。
  3. **Elastic Rally `http_logs`（全量分片）**：**`2,708,746`** 行 1998 FIFA World Cup Web 访问日志（3.0 天，时间戳 100% 单调，`2,929` 唯一词、`17,939,951` 倒排项）。
- **零稻草人公平对标**：
  - **Tantivy 0.27.0**：注册完全相同的 ASCII `[a-z0-9]{2,64}` 流式分词器，关闭无关的词位置与打分 Norm（`IndexRecordOption::Basic`），结构化过滤/聚合列全部开启 `FAST` 字段，使用默认 16 KiB LZ4 DocStore；在纯追加日志场景下移除多余主键词典，同时评测自然多段 **`Tantivy-MultiSeg`** 与全量强制合并峰值 **`Tantivy-1Seg`**。
  - **DuckDB 2.0.1**：在日志场景按原始时间戳单调顺序导入（最优 Row Group Zone Map），全文过滤自动遴选精确等价词边界写法中最快的 `prefilter-boundary`。
  - **并发控制**：单核算法对决严格锁定 `1 vs 1 vs 1`；多核扩展与混合 HTAP 覆盖 `1 / 2 / 4 / 8` 线程。
- **反水正确性保证**：全工作区 **62 项测试**（含 256 轮真实子进程 `exit()` 崩溃 `proptest`、`.bmap` 与 `SideFile` ABA 压力测试、MemBatch 快照隔离与 4R+1W 压力测试）与 `cargo clippy --workspace --all-targets -- -D warnings` 全部通过；全部基准查询均与源扫描 Oracle 逐行核对精确行数、精确整数和及分组桶（100% 零误差）。

---

## 4. 实证研究 I：LSM 基础机制（Ch. 4 / Ch. 5 / Ch. 6）

### 4.1 写稳定性与 Theorem 5.1 vs. Pacing 博弈（Stage 1）
在两阶段开环压测中，Elastic L0 批处理在闭环测试中将最大可持续吞吐 $W_{\max}$ 虚高 **`+62.9%` 至 `+192.2%`**（`L0=3/5/8`：`1,287.8` vs `790.7 ops/s`；`L0=3/5/16`：`1,196.9` vs `409.6 ops/s`），验证了 Chen Luo Ch. 5.6.2 的“不可持续吞吐陷阱”。而在 **32× 缓存击穿混合突发负载**（8 s × 12× 突发，Fig 3）下，学术定理与工业实践的真实边界清晰浮现：
- **`NoLimitHardStall`（Theorem 5.1）**：全速吸收突发，写 P99 仅 **`9.10 ms`**，但放任 L0 冲至 `16`，将并发范围读吞吐砸低 **-35%**（谷底 `35.4k ops/s`）。
- **`RateLimiterPacing`（RocksDB/Pebble 范式）**：将 L0 稳锁在 `6–8`，并发读谷底高出 **+34%**（`47.5k ops/s`；实测每多 1 个 L0 损失 `-2.86 kops/s` 读吞吐，$R^2 = 0.48$），但过度限流在开环排队模型下把写 P99 引爆至 **`3,818.9 ms`**。

![Figure 3: Stage 1 Write Stability and Cache-Miss Burst Trade-Off](../figures/fig3_cache_miss_burst_timeseries.png)

### 4.2 辅助结构维护与 `MutableBitmap` 的现代意义（Stage 2）
在 100k 宽表 50% 更新负载（35 个 SSTable，Fig 7）下：`Validation` 与 `Eager` 对 1d/7d 历史范围查询的 Zone Map 剪枝率分别退化至 **`0%`（`50–84 ms`）** 与 **`5.7%`（`47–55 ms`）**，而 **`MutableBitmap` 保住 `97.1%`（34/35 组件）剪枝率并在 `2.77–2.86 ms` 完成（快 `16×–30×`）**；在 4 并发写归并压力下，无锁 **`SideFile`** 吞吐超越阻塞 **`Lock`** **`+35.4%`**（`9,975` vs `7,368 rec/s`，`0` vs `11` 次锁等待）。回表导航中，`Batched + Stateful Cursor` 将 100% 选择率下的 Block Cache 探测从 `92.3k` 降至 **`4` 次**，在 50% 选择率下仍击败全表扫描（`33.4` vs `40.8 ms`）。

![Figure 7: Stage 2 Range Filter Pruning Under 50% Updates](../figures/fig7_ch4_range_pruning.png)

### 4.3 多 LSM 共享写内存池与白盒在线 `MemoryTuner`（Stage 3）
在 8 棵 LSM 树（83.11 MiB 底座）、8 MiB 写内存与 80-20 写偏斜下，**`Optimal`** 相比 `Static` 将写放大降低 **-31.5%**（`3.183×` vs `4.648×`）、吞吐提升 **`+56.9%`**（90-10 偏斜达 **`+62.4%`**）；极简零调参的 **`MinLsn`** 使热点树内存占比以 **`68.5% / 78.5% / 89.2%`** 近 1:1 贴合真实写偏斜（`70/80/90%`），16 MiB 下写放大（`2.106×`）甚至微超 `Optimal`（`2.123×`）。白盒在线 `MemoryTuner`（Eq. 6.5/6.6 导数精度误差 `< 0.5%`）在 `12/16/24 MiB` 总预算下冷启动 12 轮即砍掉 **-59% 至 -72%** 加权 I/O，收敛在穷举网格最优解 **3.8%–6.6%** 以内（Fig 16）；且实测出显著的**耦合缓存效应**：在 16 MiB 下将写内存从 `1 -> 4 MiB`（读缓存从 `15 -> 12 MiB` 缩水），查询读 I/O 反而逆势下降 **-23.5%**（Compaction 冲刷缓存大幅缓解）。在 50% -> 5% 写突变中，默认 `10%` 缩容步长实现 **0 次震荡**与最低稳态 I/O（`0.796 KiB/op`），而 `100%` 步长两次砸穿地板引发 **4.8×** I/O 尖峰。

![Figure 16: Stage 3 White-Box Memory Tuner Cost Curve and Accuracy](../figures/fig16_ch6_cost_curve_and_accuracy.png)

---

## 5. 实证研究 II：半结构化 HTAP 社交数据流（Bluesky 1M vs. DuckDB & Tantivy）

### 5.1 从行存 LSM 到 HTAP PAX：反杀 DuckDB 2.0.1（Stages 2.5–2.6）
初版行存 LSM（`Row LSM v1`）虽在二级索引点查 `JQ3`/`JQ4` 上领先 DuckDB 2.0 ART `2.1×–5.0×`，但在分析扫描 `JQ1`/`JQ5` 上落后列存 DuckDB **`62×–194×`**，且 3 树独立 WAL 锁死了单笔写吞吐（`87 ops/s`）。演进至 **`HTAP PAX v2`**（PAX 条带 + 时间聚类子页 + 免归并 `MutableBitmap` 列扫 + 零分配流式 JSON 解析 + 权威单 WAL 1k 组提交，Fig 12）后：

| Bluesky 1M 负载（943,687 存活行，单线程） | `Row LSM v1` (冷/热) | **`HTAP PAX v2` (冷/热)** | `DuckDB 2.0` ART (冷/热) | `v2` 相对 `DuckDB ART` |
| :--- | :---: | :---: | :---: | :--- |
| `JQ1` (`GROUP BY collection`, 全表) | `661.9 / 694.5 ms` | **`10.99 / 10.98 ms`** (`63×` 提速) | `4.42 / 3.59 ms` | 差距从 `194×` 缩至 `2.5× / 3.1×` |
| `JQ2` (`COUNT(DISTINCT did)`) | `616.6 / 677.1 ms` | **`40.04 / 40.07 ms`** (`17×` 提速) | `47.00 / 43.33 ms` | **HTAP 胜 `1.17× / 1.08×`** |
| `JQ3` (`WHERE did = ...`, 150 行) | `1.17 / 0.71 ms` | **`0.436 / 0.301 ms`** | `6.63 / 1.53 ms` | **HTAP 胜 `15.2× / 5.07×`** |
| `JQ4` (`COUNT(pk) WHERE did = ...`) | `0.314 / 0.201 ms` | **`0.139 / 0.108 ms`** | `2.28 / 1.01 ms` | **HTAP 胜 `16.4× / 9.35×`** |
| `JQ5` (历史 30s 窗口) | `293.7 / 355.1 ms` | **`7.39 / 7.11 ms`** (`50×` 提速) | `7.04 / 5.74 ms` | 差距从 `65×` 逼平至 `1.05×` |
| `JQ6` (近期 30s 窗口) | `147.9 / 197.7 ms` | **`9.67 / 9.66 ms`** (`20×` 提速) | `14.97 / 12.24 ms` | **HTAP 胜 `1.55× / 1.27×`** |
| 50k 历史改删（1k 批提交） | — | **`34,415 ops/s`** (`P99 87.2 ms`) | `6,964 ops/s` (`P99 1,630 ms`) | **HTAP 胜 `4.94×` 吞吐 & `18.7×` P99** |

![Figure 12: HTAP PAX Columnar LSM Revenge vs DuckDB 2.0](../figures/fig12_htap_three_way_latency.png)

### 5.2 三层混合倒排 + `ASTRPX02` PAX LZ4 正面决战 Tantivy 0.27.0（Stages 4–4.6）
接入三层混合 `.inv` 后，`asterix-lsm` 在 Bluesky 1M 全部 5 条全文 SQL（`FTQ1`–`FTQ5`）上全部压进亚毫秒（`0.145–0.978 ms`），反超 DuckDB 2.0.1 高达 **`226×–3,624×`**；`BlockFst + Hybrid3Tier` 将 `.inv` 压至 `5.77 MB`（比 Pure Roaring 小 **`2.91×`**，常驻 FST 仅 `42.3 KB`）。

与满血 `Tantivy 0.27.0` 正面对决揭示了**写入剪刀差反转**（Fig 22）：1M 批量回放 Tantivy 靠 64 MiB 无 WAL 内存批构段快 **`10.69×`**（`350.7k` vs `32.8k events/s`）；但一旦切入在线持久化改删，无 WAL 的 Tantivy 在 `1k` 微批与 `1 op/commit` 单笔提交下分别暴跌至 `7,186` 与 `12.7 ops/s`（单笔 P50 **`84.1 ms`**），被 WAL + `MutableBitmap` 的 `asterix-lsm`（`35,553` 与 `238.0 ops/s`，单笔 P50 **`4.03 ms`**）反杀 **`4.95×` 与 `18.7×`**（P50 低 **`20.9×`**）！

![Figure 22: Bluesky 1M Ingestion and Durable Mutation Inversion vs Tantivy](../figures/fig22_tantivy_ingest_and_mutations.png)

进一步通过 Stage 4.6 将 PAX 宽列升级为 **`ASTRPX02` 16 KiB LZ4 子页 + 子页级解压态 `BlockCache`**（消除初版 8 MB Stripe 缓存读放大与热命中重算 CRC32 缺陷，Fig 25），写入吞吐几乎零损耗（`-1.2%`，微批 P99 反降 `-34.7%`），而磁盘与回表性能发生剧变：
- **落盘空间**：PAX `.sst` 从 `621.7 -> 333.2 MB`（**-46.4%**，整库 `746.0 -> 457.6 MB`）。
- **低扇出回表**：`FTQ2`（164 行）从 `19.15 / 5.275 ms` 暴降至 **`0.820 / 0.108 ms`（冷快 `23.4×`、热快 `49.0×`）**，逼平 `Tantivy-MultiSeg`（`0.096 ms`）并反杀 `Tantivy-1Seg`（`0.447 ms`）**`4.15×`**。
- **高扇出与时间窗全线反杀**：35,195 行 `FTQ3` 降至 **`11.56 / 4.57 ms`（`BlockFst`）**，冷热全面击败两档 Tantivy（冷快 `1.83×–2.06×`，热快 **`4.24×–5.02×`**）；时间窗混合 `FTQ5` 降至 **`1.033 / 0.108 ms`**，冷热通吃 `MultiSeg`（热快 **`3.68×`**）与 `1Seg`（热快 **`12.91×`**）！

![Figure 25: Stage 4.6 PAX LZ4 and Per-Page Decoded Cache Revenge vs Tantivy](../figures/fig25_pax_lz4_before_after_tantivy.png)

---

## 6. 实证研究 III：746 万行全量真实日志三国杀（BGL 4.75M + `http_logs` 2.71M）

进入纯追加、时间严格单调的日志主场后，`asterix-lsm` 卸掉 `pki` / `secondary_did` 辅助树，以单棵时序 PAX LZ4 LSM 树正面迎战纯追加精简 Schema 的 `Tantivy 0.27.0`（无主键词典）与时间戳有序导入的 `DuckDB 2.0.1`（全量 1,008 组采样 100% 精确一致）。

### 6.1 2,941 万倒排项缩放消融与流式日志追加（Fig 26）
在 BGL 475 万行（`427,568` 唯一词、`29,414,997` 倒排项，Bluesky 的 `25×` 规模）上：
- **`83.50%`** 的局部 SSTable 词项（`1,147,077 / 1,373,750`）命中 62-bit 内联层（0 字节 `.pst` I/O，`DirectFst` 暖查仅 **`91–93 ns`**，比 Pure Roaring 快 **`5.4×`**）。
- **FST 后缀反噬在真实日志上剧烈放大**：非单调内联 `doc_id` 使 `DirectFst` 暴涨 **`+158.9%`**（`4.04 -> 10.43 MB`），而 **`BlockFst`** 始终锁在 **`97.45 KB` 常驻 FST（省 `107×` 内存）**，总 `.inv` 较 Pure Roaring 缩水 **-56.8%**（`61.72 -> 26.65 MB`）。
- **纯倒排表体积反超 Tantivy**：`Hybrid3Tier` 的 `.pst` 仅 **`15.84 MB`（`4.31 bits/posting`）**，比 `Tantivy-MultiSeg` 的 `.idx`（`16.85 MB`）小 **`-6.0%`**，比 `Tantivy-1Seg`（`17.38 MB`）小 **`-8.9%`**！
- **流式日志追加（50k 行，1k/commit）**：单树批量写提速 `3.3×–4.7×` 至 `108k–153k rows/s`；在持久化流式微批追加下，**`asterix-lsm`（`235,819 rows/s` 在线，`P50 4.01 ms`）碾压 `Tantivy`（`14,071 rows/s`，`P50 61.98 ms`）`16.8×` 吞吐与 `15.4×` P50**。

![Figure 26: Stage 5 Full-Scale BGL Inverted Ablation and Streaming Append](../figures/fig26_logbench_bgl_ablation_and_ingest.png)

### 6.2 BGL 475 万行 SRE 排障与 `http_logs` 271 万行 Web 日志对决（Fig 27 & Fig 28）

| 核心查询（暖中位 ms，单线程） | 精确命中行数 | `asterix-lsm` (Rust / SQL) | `Tantivy-MultiSeg` | `Tantivy-1Seg` | `DuckDB 2.0.1` | 胜负结论 |
| :--- | ---: | :---: | :---: | :---: | :---: | :--- |
| `BGL1` 稀有地址 `0x0639e2e0` (payload) | `2` | `0.041 / 0.176` | `0.0025` | **`0.0018`** | `80.92` | Tantivy 胜；LSM 快 DuckDB **`1,974×`** |
| `BGL3` `errors` 正文聚合 | `34,214` | **`1.988 / 2.663`** | `16.55` | `17.98` | `103.42` | **LSM 胜 Tantivy `8.3×–9.0×`、DuckDB `52×`！** |
| `BGL4` `symbol AND bit` 正文聚合 | `35,745` | **`2.548 / 2.926`** | `17.93` | `18.60` | `73.35` | **LSM 胜 Tantivy `7.0×–7.3×`、DuckDB `29×`！** |
| `BGL5` `FATAL AND machine` 正文聚合 | `28,522` | **`1.204 / 1.616`** | `11.58` | `12.02` | `28.05` | **LSM 胜 Tantivy `9.6×–10.0×`、DuckDB `23×`！** |
| `BGL6` 近 7 天 + `error` 正文聚合 | `2,977` | **`0.159 / 0.298`** | `0.646` | `6.139` | `0.901` | **LSM 三杀：`4.1×` MultiSeg、`38.6×` 1Seg、`5.7×` DuckDB！** |
| `BGL7` 近 7 天 `GROUP BY level` | `4,832` | **`0.112 / 0.159`** | `0.184` | `5.185` | `0.234` (`0.458` 冷) | **LSM 三杀：`2.1×` 热 / `4.1×` 冷胜 DuckDB、`46.3×` 胜 1Seg！** |
| `HTTP1` 稀有 URL `SUM(size)` | `2` | **`0.016 / 0.129`** | `0.056` | `0.057` | `9.33` | **LSM 胜 Tantivy `3.5×`、DuckDB `583×`！** |
| `HTTP4` `status=404 AND images` | `762` | `12.25 / 13.85` | `3.255` | **`3.177`** | `5.135` | **Tantivy 胜 `3.8×`**（暴露数值列 `status` 未建倒排） |
| `HTTP5` 近 1 小时 + `html` `SUM(size)` | `1,741` | **`0.032 / 0.152`** | `1.264` | `2.994` | `0.901` | **LSM 狂虐：`39.5×` MultiSeg、`93.6×` 1Seg、`28.2×` DuckDB！** |
| `HTTP6` 全表 2.71M `GROUP BY status` | `2,708,746` | `19.91` (SQL) | `43.29` | `42.95` | **`6.865`** | **DuckDB 胜 `2.9×`；DataFusion SQL 胜 Tantivy `2.16×`！** |

![Figure 27: Stage 5 Full-Scale BGL 4.75M Query Showdown](../figures/fig27_logbench_bgl_queries.png)

![Figure 28: Stage 5 Elastic Rally http_logs Showdown and Storage Anatomy](../figures/fig28_logbench_http_and_footprint.png)

同时，落盘解剖（Fig 28b）诚实指出：`asterix-lsm`（`55.2 / 70.9 B/row`）比 Tantivy（`19.9 / 28.3 B/row`）和 DuckDB（`11.3 / 8.4 B/row`，0 字节倒排）多出的主要来源是每行未压缩存储的 `8B PK + 8B seq + 8B ts = 24 B/row` 通用 KV 元数据，后续对单调整型列引入 Delta+FOR 即可减半。

---

## 7. 实证研究 IV：多核扩展性与无锁 `Arc<MemBatch>` 混合 HTAP 复仇（Stages 5.5–5.6）

### 7.1 Suite A（并发多客户端读 QPS，1 -> 8 线程）与 Suite B（单查询多核并行，Fig 29）
在 475 万行 BGL 上执行 **1,695,176 次精确校验并发查询**，揪出了 Tantivy 在多核高并发下的核心暗礁：
- **Tantivy 负扩展崩盘**：Tantivy 每个 Segment 的 `StoreReader` 仅用一把未分片 `Mutex<LruCache>` 保护 100 块 LZ4 缓存。8 线程并发下，`Tantivy-MultiSeg` 在 `BGL3` 上从 `57.8 -> 87.2 (4T) ->` **`50.0 QPS（0.87× 负扩展，P99 160.3 ms）`**，在 `BGL2` 上从 `12,379 ->` **`8,126 QPS（0.66× 负扩展）`**！
- **`asterix-lsm` 线性扩展与 `61.6×` 碾压**：16 分片解压态 `BlockCache` 在 Apple M5 上跑出 **`5.01×`（`BGL3`：`615 -> 3,078 QPS`，领先 Tantivy `61.6×`！）**、**`5.46×`（`BGL6`：`6,239 -> 34,073 QPS`，P99 `0.37 ms`，领先 `17.0×`）**与 **`2.10×`（`BGL2`：`24,993 QPS`，反超 Tantivy `3.08×`）**。
- **Suite B 单查询内部并行（1 -> 8 线程）**：通过快照一致多分区扫描，`BGL3` 暖延迟降至 **`0.675 ms`（`3.14×`）** Direct / **`1.347 ms`（`2.67×`）** DataFusion SQL（分别快 8T Tantivy `12.3×` 与 8T DuckDB `34.4×`）；`HTTP6` 全表 2.71M 分组中，DuckDB 达 **`1.645 ms`（`4.57×`）**，`asterix-lsm` DataFusion SQL 达 **`6.125 ms`（`3.28×`）**，而 Tantivy 因仅 2 个段卡死在 **`24.38 ms`（`1.69×`）**。

![Figure 29: Stage 5.5 Multi-Core Read Scalability and Intra-Query Parallelism](../figures/fig29_concurrency_read_scaling_and_intra_query.png)

### 7.2 Suite C（10 秒 4 读 + 1 持久化写混合 HTAP）与 `Arc<MemBatch>` 6-0 复仇（Fig 31）
在 Stage 5.5 初版 Suite C 中，虽然 `asterix-lsm` 写吞吐赢过 Tantivy（`25,000` vs `15,500 rows/s`），但混合读 QPS 却从 `3,481 -> 49.8 QPS`（`BGL3` P99 飙至 `124.9 ms`），反落后于 Tantivy（`95.8 QPS`，`BGL3` P99 `52.9 ms`）。源码定位直指 `columnar_scan.rs:188-223`：读线程在独占 `inner.state.lock()` 内深拷贝 64 MiB 活跃 `MemTable` 与 25 万节点 `pending` 集合，并在锁外线性重分词。

Stage 5.6 落地**无锁索引化 `Arc<MemBatch>` + 独立 WAL `write_lock`** 后，混合 HTAP 实现全面 **6-0 横扫**（Fig 31）：

| Suite C 指标（10 s：4 并发读 + 1 持久化写） | Stage 5.5 改前 | **Stage 5.6 改后 (`Arc<MemBatch>`)** | `Tantivy-MultiSeg` | 改后 vs 改前 | **改后 vs Tantivy** |
| :--- | ---: | ---: | ---: | :---: | :---: |
| **持久化写吞吐（1k/批）** | `25,000 rows/s` | **`148,100 rows/s`** (`1,481` 批) | `15,700 rows/s` | **`5.92×`** | **赢 `9.43×`！** |
| **写提交 P50 / P99 (ms)** | `42.9 / 67.6` | **`4.91 / 24.66`** | `54.2 / 122.0` | **P50 降 `8.74×`** | **P50 赢 `11.0×` / P99 赢 `4.95×`！** |
| **混合并发读 QPS（4R + 1W）** | `49.8 QPS` | **`512.6 QPS`** | `92.0 QPS` | **`10.29×`** | **赢 `5.57×`！** |
| **`BGL3` 读 P50 / P99 (ms)** | `83.98 / 124.91` | **`2.77 / 15.06`** | `40.85 / 47.51` | **P50 降 `30.3×`！** | **P50 赢 `14.8×` / P99 赢 `3.16×`！** |
| **`BGL6` 读 P50 / P99 (ms)** | `88.30 / 128.94` | **`10.35 / 32.49`** (`133.4 万` 实时行) | `37.19 / 143.31` (`13.7 万` 行) | **P50 降 `8.53×`** | **在 `9.7×` 命中量下 P99 赢 `4.41×`！** |

![Figure 31: Stage 5.6 Lock-Free Indexed MemBatch HTAP Revenge](../figures/fig31_membatch_htap_revenge.png)

---

## 8. 系统设计法则与工业选型矩阵（Design Guidelines）

综合全部 31 张实验图谱，我们提炼出 **7 条经实证校验的反直觉存储引擎设计法则**：

1. **Law 1（双层缓存化解压缩 CPU 税）**：永远不要让用户态 `BlockCache` 存压缩态或未校验字节；**磁盘/OS Cache 存 16 KiB LZ4 + 用户态分片 Cache 存已校验解压页**，才能同时吃下 `-46.4%` 磁盘空间、冷读加速与 `6.2 GB/s` 零解压热扫红利。
2. **Law 2（非单调内联 ID 与 FST 后缀最小化冲突）**：在真实日志词表上，把 62-bit 内联 `doc_id` 直接塞进全词 `DirectFst` 会使 FST 体积反噬膨胀 **`+36%` 至 `+159%`**；必须用 **`BlockFst`（常驻 FST `< 100 KB`，省 `107×` 内存）** 隔离非单调载荷，方能兼顾极小内存与 `7.2 b/p` 总压缩率。
3. **Law 3（Force-Merge 是时间窗检索的毒药）**：将多段索引强行合并为 1 个巨型段（`Tantivy-1Seg`）虽能把单次纯词计数压至 `0.3 µs`，但会彻底摧毁段级时间边界，把时间窗联合查询拖慢 **`3×–111×`**，且把单段 DocStore 缓存打回 `1×100` 块导致暖回表反慢 `3×–4×`。
4. **Law 4（缓存锁分片决定多核上限）**：高并发检索下，每段一把未分片 `Mutex<LruCache>` 会令 8 线程吞吐跌破单线程（`0.66×–0.87×` 负扩展）；**16 分片解压态缓存**是撑起 `5×+` 多核读扩展的硬底线。
5. **Law 5（混合 HTAP 成败系于活跃写缓冲的锁外索引化）**：即便磁盘层已高度列式化与倒排化，只要活跃 MemTable 仍在状态锁内深拷贝或缺乏内存倒排，1 个流式写线程就足以把 4 线程读 QPS 打崩 98%；**锁外构造不可变索引化 `Arc<MemBatch>`** 才能实现真正零互阻 HTAP。
6. **Law 6（数值低基数列也须索引）**：面对 `status=404 AND has_token(request, 'images')`（`HTTP4`）这类“高选择率数值列 + 超高频词”组合，仅给文本列建倒排会退化为百万级位图回表；生产日志引擎必须对低/中基数过滤列同步建倒排或位图索引。
7. **Law 7（WAL 解耦持久化与刷段）**：在需要频繁持久化确认的流式日志与交易场景下，没有 WAL 的搜索引擎架构必然受困于数十至上百毫秒的段刷盘延迟（`11×–21×` 劣势）。

### 工业架构选型矩阵

| 目标工作负载 | 推荐引擎范式 | 实证核心依据 |
| :--- | :--- | :--- |
| **实时日志 / 可观测性 / HTAP 事务+检索一体化** | **统一 PAX LZ4 + 3-Tier `.inv` + `Arc<MemBatch>` LSM（`asterix-lsm` / Doris / ClickHouse 融合路线）** | 时间窗检索快 **`4×–111×`**，大扇出正文回表快 **`7×–10×`**，8T 并发读快 **`61.6×`**，混合 HTAP 写快 **`9.4×`** 且读快 **`5.6×`** |
| **离线暴力批量建索引 + BM25 / 短语 / Top-K 相关性搜索** | **原生搜索引擎（Tantivy / Lucene）** | 单核批量建索引 **`1.05M–1.25M rows/s`**（快 `8×–10×`），纯词计数 **`0.3 µs`**，具备 BM25 / Block-Max WAND 生态 |
| **纯海量离线数仓扫描与宽表列式聚合** | **纯列存 OLAP（DuckDB / ClickHouse 无倒排层）** | 导入 **`6.2M–7.2M rows/s`**，极致压缩 **`8.4–11.3 B/row`**，8T 全表 2.71M 行 `GROUP BY` 仅 **`1.65 ms`** |

---

## 9. 局限性、效度威胁与未来工作（Threats to Validity & Future Work）

秉持顶级实证论文的客观标准，本文明确列出当前实验的四项边界与后续工作：
1. **Out-of-Core 真实冷盘 I/O**：当前最大单库（BGL `250 MiB`）小于测试机 `32 GiB` 内存，冷测仅清空引擎用户态缓存而未清空 OS Page Cache；后续需在 Linux 上通过 `cgroup memory.max` 限制内存或扩展至 5,000 万–1 亿行日志（10–30 GiB）验证真冷盘 NVMe/S3 曲线。
2. **长周期稳态 Compaction 干扰**：Suite C 混合压测窗口为 10 秒，尚未覆盖 30–60 分钟长周期下多层 Compaction 持续竞争 I/O 带宽的稳态尾延迟表现（需联动 Stage 1 限流与 Stage 3 `MemoryTuner` 联合验证）。
3. **同赛道工业基线与硬件计数器**：后续可引入 ClickHouse（MergeTree + Inverted Index）或 Apache Doris 作为同赛道工业对照，并补充 Linux `perf stat / perf lock` 硬件计数器（IPC、L3 Miss、Futex 等待占比）做微架构级铁证归因。
4. **单调整型列压缩与多列倒排**：为 PAX 内单调递增的 `(PK, seq, ts)` 引入 Delta+FOR 编码可将日志落盘体积再砍一半以上，同时支持数值/枚举列倒排以攻克 `HTTP4` 短板，并向云原生 `object_store`（S3 + 本地 NVMe 缓存）演进。

---

## 10. 结论（Conclusion）

本文通过 `asterix-lsm` 的从零构建与 846 万条真实数据的全链路实证，证明了 **LSM-Tree、PAX 列存压缩、三层混合倒排索引与无锁微批次并发** 之间不仅不存在不可调和的冲突，反而能在物理层次上形成强协同效应：以一份统一的崩溃安全存储内核，同时在半结构化 HTAP 场景逼平并多线反超列存王者 DuckDB 2.0，在实时日志并发读与混合读写 HTAP 场景实现对原生搜索引擎 Tantivy 0.27 的全面超越。这一实证结果从底层物理代价模型上解释了当前数据库与可观测性工业界加速走向“湖仓 + 搜索一体化”的必然趋势。

---

## 参考文献（References）

- **[1]** P. O'Neil, E. Cheng, D. Gawlick, and E. O'Neil. *The Log-Structured Merge-Tree (LSM-Tree)*. Acta Informatica, 33(4):351–385, 1996.
- **[2]** C. Luo. *On Optimizing LSM-based Storage for Big Data Management Systems*. PhD Dissertation, University of California, Irvine, 2020.
- **[3]** C. Luo and M. J. Carey. *Efficient Data Ingestion and Query Processing for LSM-Based Storage Systems*. PVLDB, 12(5):531–543, 2019.
- **[4]** C. Luo and M. J. Carey. *On Performance Stability in LSM-based Storage Systems*. PVLDB, 13(4):449–462, 2019.
- **[5]** C. Luo and M. J. Carey. *Breaking Down Memory Walls: Adaptive Memory Management in LSM-based Storage Systems*. PVLDB, 14(3):241–254, 2020/2021.
- **[6]** A. Ailamaki, D. J. DeWitt, M. D. Hill, and M. Skounakis. *Weaving Relations for Cache Performance (PAX)*. VLDB, pp. 169–180, 2001.
- **[7]** S. Sarkar, T. I. Papon, D. Staratzis, and M. Athanassoulis. *Lethe: A Tunable Delete-Aware LSM Engine*. SIGMOD, pp. 893–908, 2020.
- **[8]** D. Lemire, G. Ssi-Yan-Kai, and O. Kaser. *Consistently Faster and Smaller Compressed Bitmaps with Roaring*. Software: Practice and Experience, 46(11):1547–1569, 2016.
- **[9]** M. Raasveldt and H. Mühleisen. *DuckDB: An Embeddable Analytical Database*. SIGMOD, pp. 1981–1984, 2019.
- **[10]** P. Masurel et al. *Tantivy: A Full-Text Search Engine Library Inspired by Apache Lucene and Written in Rust*. https://github.com/quickwit-oss/tantivy, v0.27.0.
- **[11]** S. He et al. *Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics*. ISSRE / Zenodo Record 8196385, 2023.
- **[12]** A. Lamb et al. *Apache Arrow DataFusion: A Fast, Embeddable, Modular Analytic Query Engine*. SIGMOD, 2024.
