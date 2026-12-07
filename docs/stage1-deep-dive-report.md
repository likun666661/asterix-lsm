# LSM-Tree 写入性能稳定性实证报告：从 Chen Luo 博士论文到 Rust 引擎真机对撞

> **对应代码仓库**：`asterix-lsm`（Stage 1，Rust 1.100.1）  
> **原始数据与可复现产物**：
> - 实验一（基准全场景）：[stage1-benchmark-report.md](stage1-benchmark-report.md) | [stage1-benchmark-timeseries.csv](stage1-benchmark-timeseries.csv)
> - 实验二（32× 缓存击穿 + 宽 L0 混合突发）：[stage1-cache-miss-mixed-report.md](stage1-cache-miss-mixed-report.md) | [stage1-cache-miss-mixed-timeseries.csv](stage1-cache-miss-mixed-timeseries.csv)

---

## 一、前因后果：为什么要做这次从零重写与实证？

### 1.1 缘起：Chen Luo 博士论文与 Apache AsterixDB

本项目的思想源头是 **Chen Luo（罗晨）** 于 2020 年在加州大学尔湾分校（UC Irvine，导师 Michael J. Carey）完成的博士论文：***On Optimizing LSM-based Storage for Big Data Management Systems***（[eScholarship](https://www.escholarship.org/uc/item/5x65p2dr)）。

在过去十余年学术界海量的 LSM-Tree 论文中，绝大多数工作只关注“单棵 KV 树在 YCSB 下的峰值吞吐”，而 Chen Luo 这篇论文罕见地直击真实数据库系统（多表、多二级索引、混合读写、尾延迟治理与内存隔离）的工程死穴，其主体对应四篇数据库顶会/顶刊代表作：
1. **LSM 全面综述与权衡批判**（*VLDB Journal 2020*）：用 RUM 猜想和工程落地复杂度视角系统梳理了 LSM 设计空间。
2. **二级索引与 Range Filter 辅助结构维护**（*PVLDB 2019*）：提出回表批查（Batched Point Lookup）+ Blocked Bloom Filter，以及用 **Mutable-Bitmap + Side-file** 维护 Range Filter（与后来 Apache Doris / StarRocks 的 Merge-on-Write Delete Bitmap 和 Iceberg Deletion Vectors 高度同源）。
3. **性能稳定性与 Write Stall 深度剖析**（*PVLDB 2019*，论文第 5 章）：提出两阶段压测法，揭露 LevelDB/RocksDB 闭环压测的“虚高吞吐陷阱”，并给出 **Theorem 5.1** 质疑主流的写入软限流策略。
4. **打破内存墙：多 LSM 共享写内存与白盒在线 Memory Tuner**（*PVLDB 2021*，论文第 6 章）：推导出极简高效的 `Min-LSN` 多表刷盘策略和基于解析导数 + 幽灵缓存的内存自动调优器。

论文全部原型落地于 **Apache AsterixDB**（一个开源半结构化大数据管理系统，商业上被嵌入成为 **Couchbase Analytics / Columnar** 的核心引擎）。虽然 AsterixDB 独立开源版因定位夹心层、Java 全栈历史包袱和商业生态缺失而在大众视野中较为小众，但这篇博士论文沉淀出的存储方法论极具工业界价值（Chen Luo 毕业后也加入 Snowflake 担任 Staff Engineer，深度参与 Unistore / Hybrid Tables 存储与事务研发）。

### 1.2 为什么要自己用 Rust 重写并实证第 5 章？

在精读论文第 5 章时，我们注意到一个极其尖锐的**学术定理 vs 工业界实践冲突**：
- **论文 Theorem 5.1** 从排队论出发证明：**不要提前给写入限流（pacing）**，而应全速写入直到触及 L0 文件上限再硬停（Hard Stall），这样才能严格最小化每条写请求的端到端延迟。
- **工业界引擎（RocksDB、CockroachDB/Pebble）** 却普遍坚持在 L0 远未达到硬停上限时就通过 `l0_slowdown_trigger` 启动**平滑软限流（Rate Limiter Pacing）**。

到底谁是对的？论文有没有忽略生产环境的边界条件（例如并发读 SLA 崩塌、整库冻结导致的 RPC 超时），而工业界常用的 Pacing 又在什么情况下会适得其反？

为了不靠“拍脑袋争论”，我们决定在现代 Rust 生态中构建一个干净、可控、具备严格崩溃恢复与线性一致性保证的 **Partitioned Leveling LSM 存储引擎（`lsm-engine`）** 与 **第 5 章两阶段压测框架（`lsm-bench`）**，在真实机器上跑出每秒级遥测数据，亲自验证每一条结论。

---

## 二、核心背景知识补足

为了便于不熟悉 LSM 存储引擎细节的读者理解后续实验数据，这里先补齐五个关键背景概念。

### 2.1 LSM-Tree 与 Partitioned Leveling（分区层级结构）

与传统 B+-Tree 原地更新（in-place update）不同，**LSM-Tree（Log-Structured Merge-Tree）** 采用异地追加写（out-of-place update）：
1. **写路径**：所有 `put` / `delete`（墓碑 Tombstone）先顺序追加到磁盘 **WAL（Write-Ahead Log）** 保证持久性，再写入内存有序结构 **MemTable**。
2. **Flush（刷盘）**：Active MemTable 写满后冻结为 Immutable MemTable，由后台线程顺序刷盘成为不可变的 **SSTable（Sorted String Table）** 文件，落入磁盘第 0 层（**L0**）。
3. **Compaction（归并）**：不同时间刷盘的 L0 文件之间 **Key 范围高度重叠**。如果不合并，读请求就必须扫描所有 L0 文件，读性能迅速退化。因此 **Partitioned Leveling**（LevelDB / RocksDB 采用的主流策略）将 L1 及以下每一层按 Key 范围切分为互不重叠、大小相近的 SSTable，每层容量呈指数增长（倍率 $T$，如 $4\times$ 或 $10\times$）。当某层超过配额时，后台 Compaction 将上层文件与下层重叠文件归并重写。

这天然带来数据库经典的 **RUM 权衡（Read / Update / Memory-Space Trade-off）**：
- **写放大（Write Amplification, WA）**：同一条数据从 MemTable 刷盘并逐层 Compaction 到最底层，会被磁盘反复读写多次（在 Leveling 中通常为 $6\times \sim 15\times$）。
- **读放大（Read Amplification, RA）**：点查（Point Lookup）可借助 **Bloom Filter** 跳过大多数不含目标 Key 的 SSTable；但**范围扫描（Range Scan）无法受益于 Bloom Filter**，必须同时打开并多路归并**所有重叠的 L0 文件**加上每层命中的文件——**L0 文件数越多，Range Scan 读放大越剧烈**。

### 2.2 什么是 Write Stall（写停顿）？

内存写入速度极快（轻松数百 MB/s 甚至 GB/s），而后台磁盘 Flush 和 Compaction 既受物理盘带宽约束，又受写放大（WA）放大。一旦前端写入速度持续超过后台 Compaction 的消化速度，L0 文件和未刷盘的 Immutable MemTable 就会无限堆积，最终耗尽内存、打爆磁盘空间或彻底拖垮读性能。

因此，任何生产级 LSM 引擎都必须引入**写入流控（Write Flow Control）**：当积压达到阈值时，强制放慢甚至暂停前台写入，等待后台归并追上。这种前台写入被迫减速或卡住的现象，就是臭名昭著的 **Write Stall**。

### 2.3 压测中的隐蔽大坑：Closed System vs Open System（Coordinated Omission）

很多数据库基准测试会犯一个被称为 **Coordinated Omission（协同遗漏）** 的经典统计错误：

```mermaid
flowchart LR
    subgraph Closed["Closed System（闭环压测）"]
        C1["客户端线程"] -->|"发请求并同步死等完成"| DB1["LSM 引擎"]
        DB1 -->|"完成后才发下一条"| C1
    end
    subgraph Open["Open System（开环压测）"]
        G["独立恒定/突发到达时钟<br/>按预定时间 t_arrive 产生请求"] --> Q["请求排队队列<br/>(记录 queue_latency)"]
        Q -->|"工作线程消费"| DB2["LSM 引擎<br/>(记录 service_latency)"]
    end
```

- **Closed System（闭环模型）**：客户端必须等上一条请求返回后才发下一条。如果数据库卡死 1 秒，5 个客户端线程只会记录到 **5 个** 1 秒延迟的请求——剩下本该在这 1 秒内到达的 995 个请求压根没发出来，P99 尾延迟被严重低估！
- **Open System（开环模型）**：真实业务中，用户请求的到达速率独立于数据库处理速度。如果数据库卡死 1 秒，这 1 秒内到达的 1,000 个请求会全部堆积在队列中，每个请求的真实端到端延迟等于：
  $$\text{Total Latency} = \underbrace{(t_{\text{start}} - t_{\text{arrive}})}_{\text{Queue Latency}} + \underbrace{(t_{\text{end}} - t_{\text{start}})}_{\text{Service Latency}}$$

**Chen Luo 的两阶段评测法（Ch.5.3.2）**：
- **Phase 1（Closed-System Testing）**：闭环全速打压，剔除预热期，标定引擎的最大写吞吐 $W_{\max}$。
- **Phase 2（Open-System Running）**：以略低于极限的到达率（如 $95\% \cdot W_{\max}$）构建严格开环系统，检验该吞吐是否真的能在低尾延迟下长期稳定运行。

### 2.4 LevelDB / RocksDB 的“虚高吞吐陷阱”（Ch.5.6.2）

在 LevelDB/RocksDB 默认的 Score-based Compaction 调度中，L0 触发合并的阈值是 $T_0$（如 3 或 4），而强制停写的上限是 $T'_0$（如 8、12 或 16）。

当我们在 Phase 1 进行**闭环满载压测**时，前台写入瞬间把 L0 塞满到 $T'_0$。此时调度器选择 L0→L1 合并时，默认会**把当前所有 L0 文件（全部 $T'_0$ 个）一次性打包合进 L1**，而不是只合 $T_0$ 个：
- **表面结果**：原本合并 $T_0$ 个 L0 文件就要重写一遍 L1，现在一次性塞进 $T'_0$ 个 L0 文件再重写 L1，单条数据的 L0→L1 写放大骤降，测出一个极其漂亮的“超高吞吐”。
- **真实隐患**：这种吞吐**完全不可持续**——它本质上把 LSM 树形临时扭曲了（各层实际比例失衡，空间放大从 $1/T$ 恶化到 $(T'_0/T_0)\cdot(1/T)$，且 L0 常年贴着停写红线跑）。一旦你拿这个“虚高 $W_{\max}$”去做生产容量规划，正常运行时必然频繁撞墙 Write Stall！
- **Chen Luo 的修正方案**：在 Phase 1 标定最大可持续吞吐时，必须使用 **`strict_l0_merge_count = true`**（严格每次只合并最老的 $T_0$ 个 L0 文件），测出真实可持续的稳态基准，再把 Elastic 弹性合并留给线上吸收偶发突发流量。

### 2.5 核心理论冲突：Theorem 5.1 vs 工业界 Pacing

| 维度 | `NoLimitHardStall`（论文 Theorem 5.1） | `RateLimiterPacing`（RocksDB / Pebble 风格） |
| :--- | :--- | :--- |
| **策略逻辑** | 在 `L0 < l0_stop` 前**绝不限速**，全速吃进写入；撞到 `l0_stop` 时硬阻塞（Condvar 等待） | 在 `L0 >= l0_slowdown`（远低于 `l0_stop`）或高层 Compaction 欠账超限时，按 EMA 估算的可持续吞吐动态平滑限速 |
| **理论依据** | 排队论单调性：提前人为延迟写入只会推迟完成时刻 $t_{\text{end}}$，从而严格拉大每条请求的端到端延迟 | 避免 L0 撞顶导致整库长时间冻结（防 RPC 超时与连接池雪崩），同时把 L0 压在低水位保护并发读 |
| **潜在盲区** | 忽略了 L0 堆积对**并发读 SLA** 的冲击，以及单次硬停过长引发的上游超时风险 | 启发式阈值极难调优：一旦提前踩刹车过度（Over-throttling），突发请求全部积压在外部队列，反而拉爆端到端写尾延迟 |

---

## 三、实验平台实现：`asterix-lsm`（Rust Stage 1）

我们在本仓库中完整实现了上述存储引擎与压测框架（Rust 1.100.1，6,395 行，0 `clippy` 警告）。

### 3.1 引擎整体架构

```mermaid
flowchart TD
    W["Open-System 写入线程<br/>(无 Coordinated Omission)"] --> FC["Flow Control<br/>NoLimitHardStall / RateLimiterPacing"]
    FC --> WAL["Framed WAL<br/>(CRC32 + 尾部半写恢复)"]
    FC --> MEM["Active MemTable<br/>+ Bounded Immutable Queue"]
    MEM -->|"后台 Flush 线程"| IO["Token-Bucket 后台 I/O 带宽限速器<br/>+ Periodic sync_data"]
    IO --> L0["L0 SSTables (范围重叠)<br/>Blocked Bloom (64B 对齐) + Min/Max Meta"]
    L0 -->|"Score-based Compaction<br/>(Elastic / Strict T0 开关)"| IO
    IO --> LK["L1..Lk 分区无重叠 SSTables"]
    L0 --> MAN["Durable Manifest<br/>(VersionEdit + 孤儿文件清理)"]
    LK --> MAN
    R["并发读线程<br/>(Point Lookup + Range Scan)"] --> MEM
    R --> BC["Sharded LRU Block Cache"]
    BC --> L0
    BC --> LK
```

### 3.2 关键工程细节与反 AI Slop 质量门禁

1. **64-Byte Cache-Line 对齐的 Blocked Bloom Filter**（[bloom.rs](../crates/lsm-engine/src/bloom.rs)）：显式 `#[repr(align(64))]` + Lemire 无除法 fastrange 定位，单测实测 10 bits/key 下 0 假阴性、FPR 稳定在 ~1%。
2. **严格的 `strict_l0_merge_count` 正确性保证**（[compaction.rs](../crates/lsm-engine/src/compaction.rs)）：L0 按刷盘顺序排列，仅取最老 $T_0$ 个文件合入 L1 时，由于未选中的较新 L0 文件拥有严格更大的 Sequence Number 且读路径按序列号归并并保留墓碑，彻底避免重叠 Key 覆盖倒挂（并配有专门回归测试）。
3. **硬核崩溃恢复与模型测试**（[model_proptest.rs](../crates/lsm-engine/tests/model_proptest.rs) & [wal.rs](../crates/lsm-engine/src/wal.rs)）：
   - WAL 逐字节截断恢复测试（`0..31` 每个截断偏移）+ 内部字节损坏严格拒绝。
   - **256 组 `proptest` 随机状态机测试**：对比内存 `BTreeMap`，期间随机拉起子进程执行同步写后 `std::process::exit` 强杀并向最新 WAL 尾部注入脏字节，重启后全量 `scan` + `get` 逐一核对。
   - 多线程并发读写 + 后台 Flush + 并行 Compaction 压力测试（[concurrency.rs](../crates/lsm-engine/tests/concurrency.rs)）。

---

## 四、两轮真机实证数据深度剖析

> **硬件环境**：Apple M5（10 核），32 GiB RAM，macOS 26.5.1（APFS），Rust 1.100.1 Release 编译。  
> 注：为了在极速本地 NVMe SSD 上复现真实生产中受磁盘带宽与 Compaction 写放大支配的 I/O 瓶颈，实验对齐 Chen Luo 论文 Ch.5.3.1，对后台 Flush + Compaction 的 SSTable 输出统一施加可控的 Token-Bucket 带宽预算。

---

### 4.1 实验一：基准全场景（写侧稳态 & 突发 + 缓存内混合读写）

**核心配置**：16,000 条 × 1 KiB 数据（~16 MiB）| 32 MiB Block Cache | 8 MB/s 后台带宽 | L0 `trigger=3 / slowdown=5 / stop=8` | 256 KiB MemTable | 8× 突发（8s 正常 / 4s 突发，均值归一化）| 2 写线程 + 2 读线程（10% 50-key Scan）。

#### （1）Phase 1 标定：完美复现 Ch.5.6.2「虚高吞吐陷阱」

| L0 合并模式 | 平均每次合并 L0 数 | 闭环测得 $W_{\max}$ | 虚高幅度 |
| :--- | :---: | :---: | :---: |
| **Elastic（默认合并全部 L0）** | `8.00` | **1,287.78 writes/s** (`1.329 MB/s`) | **+62.9%** |
| **Strict $T_0$（Chen Luo 修正）** | `3.00` | **790.72 writes/s** (`0.816 MB/s`) | 基线 |

![Figure 1: Closed-System Unsustainable Throughput Inflation](figures/fig1_calibration_inflation.png)

> **图 1（对应论文 Fig. 5.16–5.18）**：左图（a）展示了两组不同 L0 窗口配置下，Elastic 默认合批相比 Strict $T_0$ 标定导致的吞吐虚高幅度（+62.9% 至 +192.2%）；右图（b）为实验一 45 秒闭环标定的瞬时写吞吐时间序列，可见 12 秒预热结束后，Elastic 靠把 L0 撑满至 8 个文件再合批，系统性拉高了表观吞吐。

#### （2）Phase 2 开环运行（到达率统一设为 Strict 95% = `751.18 writes/s`，总计 27,043 笔写入）

| 场景 | 策略 | L0 硬停总时长 | 最长单次停顿 | Write Service P99.9 | **Write Total P99 (含排队)** | **写 >200ms / >1000ms** |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Steady（稳态）** | `hard-stall` | `0.000 s` | `0 ms` | `13.3 ms` | **`9.27 ms`** | `0%` / `0%` |
| **Steady（稳态）** | `pacing` | `0.000 s` | `0 ms` | `13.7 ms` | **`9.43 ms`** | `0%` / `0%` |
| **Write Burst（8×）** | `hard-stall` | `4.016 s` | `681 ms` | `56.3 ms` | **`592.4 ms`** | `11.93%` / **`0.00%`** |
| **Write Burst（8×）** | `pacing` | **`0.210 s`** (-95%) | **`143 ms`** | **`35.0 ms`** | `1,674.6 ms` | `37.28%` / `13.70%` |
| **Mixed Burst（8×）** | `hard-stall` | `3.225 s` | `598 ms` | `55.3 ms` | **`506.2 ms`** | `12.41%` / **`0.00%`** |
| **Mixed Burst（8×）** | `pacing` | **`0.317 s`** (-90%) | **`171 ms`** | **`38.9 ms`** | `1,377.8 ms` | `38.34%` / `12.62%` |

![Figure 2: Write-Only Burst Service vs End-to-End Latency and Stall Trade-Off](figures/fig2_burst_latency_and_stalls.png)

> **图 2（对应论文 Fig. 5.10）**：左图（a）在对数坐标下同时对比了 Service Latency（虚线）与 Total End-to-End Latency（实线）——Pacing 成功将单次写入服务 P99.9 从 `56.3 ms` 压低至 `35.0 ms`，却因把积压转嫁到开环队列而将端到端 P99 从 `592 ms` 恶化 2.8 倍至 `1,675 ms`；右图（b）直观呈现了“内部 L0 硬停时长暴降 90%–95%”与“外部写 SLA 违约率暴涨 3×”的零和博弈。

**实验一洞察**：
1. 按 Strict 吞吐的 95% 跑稳态，两种策略均 **0 硬停、写 P99 仅 9.3–9.4 ms**，证明 Strict 标定精确命中了可持续吞吐边界。
2. 突发流量下，**Theorem 5.1 展现出了反直觉的威力**：`pacing` 虽然把 L0 硬停时间压掉了 **90%–95%**、把数据库内部单次写服务尖刺从 56 ms 降到 35 ms，但把来不及处理的写请求提前挡在了外部队列里，反而导致**端到端写 P99 暴涨近 3 倍（`592 ms → 1,675 ms`）**！
3. **本轮局限**：16 MiB 数据完全装进了 32 MiB Block Cache，读请求几乎 100% 命中内存缓存（点查 P99.9 仅 `0.017 ms`），因此尚未观测到 L0 堆积对真实读 SLA 的打击。

---

### 4.2 实验二：32× 缓存击穿 + 宽 L0 窗口重扫混合突发（补齐读侧反例！）

为了把我们在分析论文时指出的“L0 堆积砸穿并发读 SLA”效应真正压出来，我们专门设计了第二轮极限对撞实验：

**核心配置**：
- **32 倍击穿用户态缓存**：64,000 条 × 1 KiB（~64 MiB）vs **`2 MiB` Block Cache**，Uniform 随机读命中率 < 5%，每次读几乎都走真实文件读取 + CRC 校验 + Block 解码。
- **拉宽 L0 区间（对齐 RocksDB 风格）**：`l0_trigger = 3 / slowdown = 5 / stop = 16`，并在开环期启用 `--strict-running` 防止 Elastic 合并悄悄抹平突发。
- **重范围扫描负载**：4 个并发读线程，**50% 点查 + 50% 100-key 短范围扫描**（Range Scan 无法用 Bloom Filter，直面 L0 重叠读放大）。
- **强突发脉冲**：10 MB/s 后台带宽，64 s 开环运行，24 s 正常 + 8 s **12× 突发**（迫使 L1/L2 级联 Compaction 占满后台线程，把 L0 真正推到天花板）。

#### （1）Phase 1 标定：宽 L0 窗口下，虚高幅度扩大至 +192%！
- **Elastic（均合并 13.55 个 L0）**：**1,196.90 writes/s**
- **Strict（固定合并 3.00 个 L0）**：**409.63 writes/s**（Elastic 虚高达近 **3 倍**！）

#### （2）Phase 2 开环运行（到达率 = `389.15 writes/s`，总计 24,906 笔写入）

| 指标 | `NoLimitHardStall` (Theorem 5.1) | `RateLimiterPacing` (RocksDB 风格) | 差异解读 |
| :--- | :---: | :---: | :--- |
| **L0 文件数峰值 / 均值** | **`16`**（撞停写红线）/ `3.58` | **`8`**（牢牢压低）/ `2.41` | Pacing 把 L0 峰值砍半 |
| **L0 硬停次数 / 最长单次停顿** | `1` 次 / `331 ms` | **`0` 次** / `54 ms`（仅 imm 刷盘） | Pacing 彻底消除 L0 硬停 |
| **写端到端 P99（含排队）** | **`9.10 ms`** | **`3,818.91 ms`（3.82 秒！）** | **HardStall 领先 420 倍** |
| **写端到端 P99.9** | **`15.16 ms`** | `3,963.62 ms` | Pacing 队列严重积压 |
| **写延迟 >1000ms 占比 / 排空耗时** | **`0.00%`** / `0.335 s` | `24.46%` / `3.908 s` | 近 1/4 写请求超 1 秒 |
| **突发峰值瞬间最低读吞吐** | **`35,430 ops/s`**（断崖暴跌） | **`47,540 ops/s`**（高出 **+34%**） | **Pacing 成功守住读底线** |

#### （3）决定性证据：第 58s → 64s 每秒级时间序列对撞

![Figure 3: Experiment 2 Synchronized Write, L0 Depth, and Read Telemetry](figures/fig3_cache_miss_burst_timeseries.png)

> **图 3（32× 缓存击穿混合突发三联遥测主图）**：共享时间轴同步展示（a）瞬时写吞吐、（b）L0 文件深度与（c）并发混合读吞吐（50% 100-key Range Scan）。阴影区为两波 8 秒 12× 突发窗口。在第二波突发期（56–64 s），`NoLimitHardStall` 依靠 L0 一路飙升至停写天花板 `16` 完美吸收写入脉冲，但直接引发并发读吞吐断崖式砸穿至 `35.4k ops/s`；`RateLimiterPacing` 将 L0 死死压在 `6–8` 并守住了 `47.5k ops/s` 读谷底（+34%），但代价是写入被削峰并在 64 s 后拖出长达 `3.91 s` 的排空长尾。

从 [stage1-cache-miss-mixed-timeseries.csv](stage1-cache-miss-mixed-timeseries.csv) 截取第二波 12× 突发爬坡的逐秒遥测：

| 时刻 | `hard-stall` L0 深度 | `hard-stall` 读吞吐 (ops/s) | `pacing` L0 深度 | `pacing` 读吞吐 (ops/s) |
| :---: | :---: | :---: | :---: | :---: |
| `t=58s` | `6` | `54,592` | `6` *(t=59s)* | `52,001` |
| `t=60s` | `7` | `53,681` | `7` | `52,461` |
| `t=61s` | `9` | `51,026` | `6` | `53,031` |
| `t=62s` | `11` | `48,537` | `8` | `47,540` |
| `t=63s` | `13` | `43,938` | `7` | `52,708` |
| `t=64s` | **`16`（硬停 331 ms）** | **`35,430`（暴跌 -35%）** | **`6`** | **`49,101`（保持平稳）** |

![Figure 4: Write Over-Throttling Penalty vs Empirical Cost of L0 Depth on Reads](figures/fig4_l0_read_vs_write_tradeoff.png)

> **图 4（写队列惩罚 vs L0 读放大实证量化）**：左图（a）展示实验二端到端写延迟分位数对比，激进 Pacing 将写 P99 从 `9.10 ms` 放大 420 倍至 `3,818.9 ms`；右图（b）将全部 1 秒采样点的 `l0_files` 与并发读吞吐做线性回归拟合，定量给出 **每多堆积 1 个 L0 文件，缓存击穿混合读吞吐平均下降 `2.86 kops/s`（$R^2 = 0.48$）** 的经验斜率。

这 6 秒的曲线几乎可以当作 LSM 流控的教科书插图：
- **`NoLimitHardStall`**：把 `L0 = 0..16` 当成天然蓄水池，几乎零延迟吞下了整波 8 秒 12× 突发（写 P99 仅 `9.10 ms`）；但随着 L0 从 6 涨到 16，4 个并发读线程的 100-key Range Scan 必须同时归并越来越多重叠 L0 文件，**瞬时读吞吐随 L0 深度几乎呈线性断崖下跌，从 `54.6k` 砸到 `35.4k`（-35%）**。需要特别指出：本机仍有 macOS APFS OS Page Cache 兜底，如果放在生产级 `O_DIRECT` 裸盘或云盘环境，这 16 个 L0 带来的物理读放大冲击会比 `-35%` 剧烈得多。
- **`RateLimiterPacing`**：从 `L0 = 5` 就果断踩刹车，把 L0 死死锁在 `6–8`，**瞬时读吞吐谷底保在 `47.5k ops/s`（比 HardStall 高 +34%）**，且 0 次 L0 硬停；但代价是提前限速产生了严重的 **Over-throttling（过度限流）**——突发流量全被挡在客户端排队队列里，写端到端 P99 飙升至 **`3.82 秒`**，且突发结束后用了近 4 秒才排空积压！

---

## 五、最终结论与工程架构选型指南

两轮实验结合，为 LSM 写入性能稳定性提供了四条硬核实证结论：

1. **永远不要拿默认 Elastic L0 的闭环满载压测数字做生产容量规划**：在本实验中，默认闭环吞吐比 Strict 可持续吞吐虚高了 **+63% 至 +192%**。做存储引擎 SLA 标定，必须引入类似 Chen Luo 的两阶段压测法（Strict 闭环标定 + 开环防 Coordinated Omission 检验）。
2. **Theorem 5.1 揭示了排队论本质：限流不会凭空消灭负载，只会转移延迟**：在底层 Compaction 带宽守恒的前提下，提前 Pacing 放弃了 L0 作为突发蓄水池的缓冲能力，必然将“数据库内部硬停”转移并放大为“外部队列的端到端写排队延迟”（实测写 P99 恶化 **3× 至 420×**）。
3. **工业界坚持 Pacing 的核心理由同样真实存在**：放任 L0 冲高会直接导致**瞬时并发读吞吐暴跌（本实验实测 -35%）**并诱发数百毫秒级整库写入硬冻结。
4. **选型决策矩阵（没有银弹，取决于业务瓶颈在哪一侧）**：

| 业务架构场景 | 推荐流控取向 | 核心原因 |
| :--- | :--- | :--- |
| **流式写入 / 日志采集 / 异步削峰队列（如 Kafka → 存储）**，读延迟不敏感、追求极致端到端写延迟 | **偏 `NoLimitHardStall`（宽 L0、推迟或关闭早期 Pacing）** | 充分利用 L0 吸收突发，避免过度限流把写 P99 炸到秒级 |
| **在线混合读写（OLTP / HTAP）、同步直连 RPC、强读 SLA 约束** | **启用 `RateLimiterPacing`，但必须精细调高 `l0_slowdown_trigger`** | 防止 L0 堆积打穿读吞吐和整库冻结触发超时雪崩；同时警惕 `slowdown` 设太低导致过度限流 |
| **下一代更优解（值得进一步探索）** | **Read-SLA-Aware 动态 Pacing + 并行 Sub-compaction** | 仅在无并发读压力时放开 L0 吸突发；一旦检测到活跃 Range Scan 或读延迟抬升再收紧 L0 水位 |

---

## 六、复现指南

在仓库根目录执行以下命令即可完整复现两轮实验：

```bash
# 1. 运行全量单元测试、并发压测与 256-case 真实崩溃恢复 proptest
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 2. 复现实验一（基准全场景：Steady + Burst + Mixed + Mixed-Burst）
cargo run --release -p lsm-bench -- \
  --profile quick --workload all \
  --warmup-secs 12 --closed-secs 32 --open-secs 36 --utilization 0.95 \
  --normal-secs 8 --burst-secs 4 --burst-ratio 8 --io-mb-per-sec 8 \
  --csv docs/stage1-benchmark-timeseries.csv \
  --report docs/stage1-benchmark-report.md

# 3. 复现实验二（32x 缓存击穿 + 宽 L0 区间 + 50% 100-key Scan + 12x 强突发）
cargo run --release -p lsm-bench -- \
  --profile quick --workload mixed-burst \
  --records 64000 --value-bytes 1024 --cache-mib 2 \
  --memtable-kib 256 --sstable-kib 512 --l1-mib 4 \
  --l0-trigger 3 --l0-slowdown 5 --l0-stop 16 --immutable 3 \
  --io-mb-per-sec 10 --readers 4 --writers 2 \
  --scan-fraction 0.5 --scan-keys 100 --strict-running \
  --warmup-secs 12 --closed-secs 30 --open-secs 64 --utilization 0.95 \
  --normal-secs 24 --burst-secs 8 --burst-ratio 12 \
  --csv docs/stage1-cache-miss-mixed-timeseries.csv \
  --report docs/stage1-cache-miss-mixed-report.md

# 4. 重新生成全部 300 DPI 论文级图表
uv run --with matplotlib --with numpy scripts/plot_figures.py
```

---

## 七、后续路线图

- **Stage 1（已完成）**：Partitioned Leveling LSM 内核 + 论文 Ch.5 两阶段压测台 + Theorem 5.1 vs RateLimiterPacing 实证分析。
- **Stage 2（规划中）**：复现论文 Ch.4 —— **Mutable Delete-Bitmap + Side-file 无锁并发 Compaction**、Range Filter 裁剪、二级索引 **Batched Point Lookup**，并接入 **Apache DataFusion**。
- **Stage 3（规划中）**：复现论文 Ch.6 —— 多 LSM 共享写内存池、`Min-LSN` 刷盘策略与**白盒在线 Memory Tuner**（解析导数 + 幽灵缓存动态划拨 Write Memory / Block Cache）。
