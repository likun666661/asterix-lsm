# Stage 3 深度实证报告：Chen Luo 论文第 6 章 — 多 LSM 共享内存池与白盒在线 Memory Tuner

> **实验主题**：在真实落盘的多 LSM 实例上完整实现并实证评估 Chen Luo 2020 年博士论文第 6 章（*Adaptive Memory Management for LSM-trees*，Sec. 6.3–6.6）：**共享动态缩容 Block Cache + Simulated Ghost Cache**、**多 LSM 共享写内存池（`Static` / `MaxMemory` / `MinLsn` / `Optimal` 四大刷盘策略 + 全局 LSN 日志截断 + 动态磁盘层阈值滞回调整）**，以及**零离线训练的白盒在线 Memory Tuner（Eq. 6.5 写导数 + Eq. 6.6 读导数 + 3 点线性拟合 Newton-Raphson + 非对称缩容步长护栏）**。
>
> **可复现产物**：
> - 架构规约：[SPEC-STAGE3.md](../SPEC-STAGE3.md)
> - 原始数据与硬件基线：[docs/stage3-ch6-raw-report.md](stage3-ch6-raw-report.md)
> - 结构化 CSV：[stage3-ch6-flush-policies.csv](stage3-ch6-flush-policies.csv) · [stage3-ch6-cost-curve.csv](stage3-ch6-cost-curve.csv) · [stage3-ch6-tuner-mechanics.csv](stage3-ch6-tuner-mechanics.csv) · [stage3-ch6-tuner-responsiveness.csv](stage3-ch6-tuner-responsiveness.csv)
> - 图表复现脚本：[scripts/plot_stage3_figures.py](../scripts/plot_stage3_figures.py)

---

## 0. 执行摘要（Executive Summary）

生产级存储引擎往往同时承载几十甚至上百张表与二级索引（多个异构 LSM-tree），所有树共享同一块物理内存总预算 $M = M_{\text{write}} + M_{\text{cache}}$。传统静态划分（如 RocksDB/AsterixDB 默认均分写内存、固定写缓存与读缓存比例）在偏斜负载或昼夜读写切换时会造成严重 I/O 浪费。

我们在保持 `crates/lsm-engine` **零 Arrow/DataFusion 依赖**与前序阶段 100% 兼容的前提下，落地了 [cache.rs](../crates/lsm-engine/src/cache.rs)、[memory_pool.rs](../crates/lsm-engine/src/memory_pool.rs)、[tuner.rs](../crates/lsm-engine/src/tuner.rs) 以及 4 组全量落盘基准 [crates/lsm-ch6-bench](../crates/lsm-ch6-bench)（39 项测试全绿 + Clippy 零警告；论文 Example 5.1 & 5.2 导数验算精确至 **$-1.86276\times 10^{-9}$** 与 **$-1.94724\times 10^{-9}$**，误差 $< 0.5\%$）。核心实证发现如下：

1. **多 LSM 刷盘策略（Fig 15，对应论文 Fig. 6.11）**：
   - 在 8 棵 LSM 树（83.11 MiB 底座）、8 MiB 写内存、80-20 偏斜下，**`Optimal`（Eq. 6.2）** 将写放大从 `Static` 的 `4.648×` 降至 **`3.183×`（-31.5%）**，吞吐从 `13.5k` 提至 **`21.2k ops/s`（+56.9%）**；在 90-10 强偏斜下吞吐优势扩大至 **`+62.4%`**（`21.6k` vs `13.3k ops/s`）。
   - **`MinLsn`** 在无需显式维护滑动速率窗口的前提下，使热点树内存占比以 **`68.5% / 78.5% / 89.2%`** 几乎 1:1 贴合真实写偏斜（`70% / 80% / 90%`），在 16 MiB 下写放大（`2.106×`）甚至微弱反超 `Optimal`（`2.123×`），完美印证 Chen Luo“MinLsn 是极简且极强的工程近似”的结论。
2. **实测 U 型代价曲线与白盒调优精度（Fig 16，对应论文 Fig. 6.5 & 6.15）**：
   - 在 `12 / 16 / 24 MiB` 总预算（66.49 MiB 磁盘底座，50% 写 / 50% 读，$\omega=2, \gamma=1$）下，均实测到清晰的内部极小值 U 型曲线。
   - 零离线训练的 `MemoryTuner` 从极差的 `1 MiB` 写内存冷启动，仅 12 轮调优即将加权 I/O 砍掉 **-59% 至 -72%**，最终收敛到 **`2.607 / 2.227 / 1.654 KiB/op`**，与穷举网格最优解仅差 **3.8%–6.6%**！
   - **真实引擎彩蛋（耦合缓存效应）**：在 16 MiB 网格上，将写内存从 `1 MiB` 增至 `4 MiB`（读缓存从 `15 MiB` 缩至 `12 MiB`），**查询读 I/O 反而逆势下降了 -23.5%（`0.966 -> 0.739 KiB/op`）**——因为写内存过小时高频 Compaction 剧烈冲刷共享缓存并制造大量 L0 文件，给写内存“解渴”连带救活了读缓存！
3. **写比例与预算单调缩放机制（Fig 17，对应论文 Fig. 6.14）**：
   - 随写比例升高（`10% -> 25% -> 50%`），白盒调优器单调增配写内存：12 MiB 下收敛至 **`2.20 / 2.58 / 4.95 MiB`**，24 MiB 下收敛至 **`3.43 / 6.28 / 9.66 MiB`**；且预算翻倍后（读缓存边际收益趋平），同写比例自动分配更大写内存，50% 写总 I/O 下降高达 **-64.7%**（`3.74 -> 1.32 KiB/op`）。
4. **负载突变在线响应与步长护栏（Fig 18，对应论文 Fig. 6.16 & 6.17）**：
   - 写密集（50% 写）在第 10 轮突变为读密集（5% 写）后，**Chen Luo 默认的 `10%` 缩容步长上限**以 **0 次反向震荡（0 reversals）** 平滑退回 `2.43 MiB`，收尾加权 I/O 最低（**`0.796 KiB/op`**）。
   - 而激进的 `30% / 50% / 100%` 上限虽然快 2 轮过半程，但触发 **3–4 次剧烈来回震荡**；`100%` 上限甚至两次砸穿 `1 MiB` 地板，每次过冲都令加权 I/O 暴涨 **4.8×（`3.84 KiB/op`）**、吞吐雪崩至 `91k ops/s`，收尾 I/O 反比 `10%` 上限高出 **+84%**！

---

## 1. 核心架构与数学公式落地

### 1.1 共享动态 `BlockCache` + Simulated `GhostCache`（Sec. 6.5.3）
- Cache Key 升级为全局唯一 `(tree_id, table_id, offset)`，支持 $K$ 棵 LSM 树无缝共享一个 `Arc<BlockCache>`，并支持运行时 `resize(new_capacity_bytes)` 即时缩容/扩容（超限分片按 LRU 立即驱逐）。
- 被驱逐的页不留任何数据字节，仅将 `(key, page_bytes)` 写入容量为 `sim` 的 `GhostCache`。当真实磁盘读发生缓存未命中时探查 `GhostCache`，并按调用方传入的 `ReadOrigin::{Query, Merge}` 分别累加 `saved_q` 与 `saved_m`，彻底隔离查询读收益与合并读收益。

### 1.2 多 LSM `WriteMemoryPool` 与 4 种刷盘策略（Sec. 6.4.2）
- 共享池维护全局单调 `AtomicU64` LSN 与所有注册树的活跃/冻结内存占用。为杜绝死锁，刷盘选主仅在极短池锁内拍取各树快照，**释放池锁后再触发目标树的 `flush_for_pool`**。
- 磁盘层目标大小随每棵树的动态写内存占比 $a_i \cdot M_{\text{write}}$ 自适应伸缩，并在缩减层数/抬升 L1 阈值时施加论文 Sec. 6.4.1 的 **$f = 1.5$ 滞回因子**防抖。
- 4 种刷盘策略：`Static`（每树均分 $M_{\text{write}}/K$）、`MaxMemory`（刷当前内存最大树）、`MinLsn`（始终刷持有最老未落盘 LSN 的树）、`Optimal`（Eq. 6.2：按滑动写速率窗口算 $a_i^{\text{opt}} = r_i / \sum_j r_j$，内存触发时优先刷超配 $a_i - a_i^{\text{opt}}$ 最大的树；日志截断触发时刷最老 LSN 树）。

### 1.3 白盒在线 `MemoryTuner`（Sec. 6.5）
设总内存 $M = x + (M - x)$（$x = M_{\text{write}}$），最小化加权每操作 I/O 代价 $\text{cost}(x) = \omega \cdot \text{write}(x) + \gamma \cdot \text{read}(x)$：

$$\text{write}'(x) = \sum_{i=1}^{K} -\frac{\text{merge}_i(x)}{x \cdot \ln\left(\frac{|L_{N_i}|}{a_i \cdot x}\right)} \cdot \frac{\text{flush}_{\text{mem},i}}{\text{flush}_{\text{mem},i} + \text{flush}_{\text{log},i}} \qquad \text{(Eq. 6.5)}$$

$$\text{read}'(x) = \frac{\text{saved}_q + \text{saved}_m}{\text{sim}} + \text{write}'(x) \cdot \frac{\text{read}_m(x)}{\text{merge}(x)} \qquad \text{(Eq. 6.6)}$$

随后对最近 $K_{\text{hist}} = 3$ 轮的 $(x_k, \text{cost}'(x_k))$ 做最小二乘线性拟合 $\text{cost}'(x) = Ax + B$，用 Newton-Raphson 步 $x_{i+1} = x_i - \text{cost}'(x_i)/A$ 直奔极小值；若样本不足或斜率非正，退回 `5%` 固定步长；对**被缩减的一侧区域**施加 `max_shrink_frac`（默认 `10%`）安全上限，并按最小步长与 `0.1%` 最小预期降幅自动停机。

---

## 2. 实验一：偏斜多 LSM 刷盘策略对决（Fig 15）

![Figure 15: Multi-LSM Shared Write Memory Pool Flush Policies](figures/fig15_ch6_flush_policies.png)

*图 15：8 棵 LSM 树（83.11 MiB 底座，每组 98,304 次随机更新）：(a) 80-20 偏斜下写放大随写内存变化；(b) 8 MiB 下吞吐随偏斜度变化；(c) 热点树在共享池中的实际内存占比与理想写比例（虚线星标）对照。*

### 关键实证数据（8 MiB，80-20 与 90-10 偏斜）

| 策略 | 80-20 写放大 | 80-20 吞吐 (ops/s) | 80-20 热点内存占比 | 90-10 写放大 | 90-10 吞吐 (ops/s) | 90-10 热点内存占比 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **`Static`** ($M/K$) | `4.648×` | `13,494` | `26.4%` | `4.727×` | `13,275` | `27.4%` |
| **`MaxMemory`** (RocksDB) | `3.639×` | `19,899` | `33.7%` | `3.919×` | `20,032` | `39.0%` |
| **`MinLsn`** (Luo Sec. 6.4.2) | `3.277×` | `19,115` | **`78.5%`** | `3.624×` | `18,620` | **`89.2%`** |
| **`Optimal`** (Luo Eq. 6.2) | **`3.183×`** | **`21,177`** | `62.3%` | **`3.329×`** | **`21,558`** | `70.7%` |

**反直觉洞察**：
- 为什么 `MaxMemory` 只能把热点树占比推到 `33.7%–39.0%`？因为热点树一长到池里最大就被立刻刷空，冷树则长期霸占着“略小于热点树”的大块内存纹丝不动！
- 为什么 **`MinLsn`** 几乎 1:1 复刻了真实写偏斜（`68.5% / 78.5% / 89.2%`）？因为冷树写入慢、其最老未刷 LSN 很快落后于全局水位，每次刷盘都会自然把最老的冷树清掉，把池子腾给热点树！它零调参、零速率统计窗口、顺手保 WAL 截断，综合写放大紧咬 `Optimal`（16 MiB 下甚至以 `2.106×` 略胜 `Optimal` 的 `2.123×`）。
- 而在极小预算 `2 MiB` 下，`MaxMemory`（`8.95×` WA）短暂领先 `Optimal`/`MinLsn`（`10.19×`），原因是 `2 MiB / 8` 树空间太紧，刷小冷树几乎腾不出连续空间，反而导致热点树高频小刷盘——这和论文里小内存退化分析完全吻合。

---

## 3. 实验二：真实 I/O 代价 U 型曲线与白盒调优精度（Fig 16）

![Figure 16: White-Box Memory Tuner U-Curve and Accuracy](figures/fig16_ch6_cost_curve_and_accuracy.png)

*图 16：(a) $M = 16\text{ MiB}$、50% 写 / 50% 读下的四条实测 I/O 分量曲线与白盒调优落点；(b) $M \in \{12, 16, 24\}\text{ MiB}$ 下白盒调优器与 `1 MiB` 冷启动、`50/50` 静态拆分及穷举网格最优解对比。*

| 总内存 $M$ | 穷举网格最优 $x^*$ | 网格最优代价 (KiB/op) | 白盒收敛 $x_{\text{tuned}}$ | 白盒最终代价 (KiB/op) | `1 MiB` 静态起点 | 相对起点降幅 | 相对网格最优偏差 |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`12 MiB`** | `8.0 MiB` | `2.445` | `5.58 MiB` | **`2.607`** | `6.397` | **-59.2%** | `+6.6%` |
| **`16 MiB`** | `8.0 MiB` | `2.146` | `6.28 MiB` | **`2.227`** | `6.270` | **-64.5%** | `+3.8%` |
| **`24 MiB`** | `14.0 MiB` | `1.582` | `9.76 MiB` | **`1.654`** | `6.000` | **-72.4%** | `+4.5%` |

**真实系统彩蛋 — 共享缓存上的“非单调读代价”**：
在理想理论教材里，读缓存缩小必然导致 `query_read_cost` 单调上升。但图 16a 的实测数据清晰显示：当写内存从 `1 MiB` 增加到 `4 MiB`（读缓存从 `15 MiB` 缩水到 `12 MiB`）时，**`query_read_kb_op` 反而从 `0.966` 降到了 `0.739 KiB/op`（-23.5%）**！根因是 `1 MiB` 写内存诱发的疯狂 Compaction（`merge_read_kb_op = 1.737`）把共享缓存里的热查询块全部冲刷掉了，同时增加了 L0 SSTable 探测层数。这证明：**写内存不足不仅害死写放大，还会通过共享缓存污染把点查一起拖下水**；而白盒调优器凭借 Eq. 6.6 中的 `write'(x) * read_m(x) / merge(x)` 耦合项，准确捕捉到了这一现象！

---

## 4. 实验三：跨写比例与预算的白盒调优机制（Fig 17）

![Figure 17: Memory Tuner Basic Mechanics Across Write Ratios](figures/fig17_ch6_tuner_mechanics.png)

*图 17：$\omega = \gamma = 1$、从 `1 MiB` 写内存冷启动，在 $M = 12\text{ MiB}$（上排）与 $M = 24\text{ MiB}$（下排）下，10% / 25% / 50% 写比例的 14 轮在线写内存演化与总 I/O 下降轨迹。*

- **写比例越高，自动分得越多写内存**：12 MiB 下终态写内存严格单调递增（`2.20 -> 2.58 -> 4.95 MiB`），24 MiB 下同样严格单调递增（`3.43 -> 6.28 -> 9.66 MiB`）。
- **总预算越大，读缓存边际收益越早饱和，写内存占比自动抬升**：50% 写负载下，总预算从 `12 -> 24 MiB` 时写内存从 `4.95` 跃升至 `9.66 MiB`，总 I/O 从第 1 轮的 `3.74 KiB/op` 砍至末尾三轮均值 **`1.32 KiB/op`（-64.7%）**。

---

## 5. 实验四：负载突变在线响应与步长护栏（Fig 18）

![Figure 18: Online Phase-Shift Responsiveness and Step-Size Stability](figures/fig18_ch6_phase_shift_stability.png)

*图 18：$M = 16\text{ MiB}$、$\omega = 2, \gamma = 1$，第 1–10 轮为 50% 写，第 11 轮突变为 5% 写（读密集）：(a) 四档缩容步长上限（10% / 30% / 50% / 100%）的写内存轨迹；(b) 对应加权 I/O 代价震荡曲线。*

| 缩容步长上限 | 突变点写内存 (MiB) | 突变后最低点 (MiB) | 终态写内存 (MiB) | 退回半程轮数 | 反向震荡次数 | 末尾 3 轮均值 I/O (KiB/op) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`10%`（Luo 默认）** | `6.570` | `2.433` | `2.433` | `6` | **`0`** | **`0.796`** |
| **`30%`** | `6.487` | `1.591` | `2.074` | `4` | `3` | `1.375`（+73%） |
| **`50%`** | `6.493` | `1.185` | `2.381` | `4` | `3` | `1.600`（+101%） |
| **`100%`** | `6.476` | `1.000`（砸穿地板） | `2.461` | `4` | **`4`** | `1.465`（+84%） |

这张图极其直观地解释了为什么工业界反馈控制器绝不能“一步到位”：
- 第 11 轮负载从 50% 写突变为 5% 写后，短期内写导数近乎归零，大步长（`50% / 100%`）在 Newton-Raphson 外推下直接把写内存一路砍穿 `1 MiB` 地板——紧接着仅剩的 5% 写入立刻触发高频刷盘与 Compaction，把该轮加权 I/O 打爆至 **`3.845 KiB/op`（+383%）**、吞吐从 `641k` 腰斩再腰斩至 `91k ops/s`，迫使控制器下一轮又把写内存拉回 `4.21 MiB`，陷入反复“砸地板→反弹→再砸地板”的极限环震荡！
- 相比之下，Chen Luo 论文默认 **`10%` 非对称缩容上限**只多花了 2 个窗口（6 轮 vs 4 轮），却实现了 **0 震荡单调收敛**，并将稳态 I/O 压到全组最低 **`0.796 KiB/op`**。

---

## 6. 一键复现指南

```bash
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH"

# 1. 运行全工作区测试（含全部 5 项 Ch.6 反水测试 & Example 5.1/5.2 导数校验）与严格 Clippy
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 2. 串行运行 Stage 3 Chapter 6 全部 4 组真实落盘实验（~6 分钟，生成 4 份 CSV 与原始报告）
cargo run --release -p lsm-ch6-bench

# 3. 重绘全部 4 张 Stage 3 出版级图表（Fig 15–18，300 DPI）
uv run --with matplotlib --with numpy scripts/plot_stage3_figures.py
```
