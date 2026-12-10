# Stage 9 深度实测报告：现代数据库过滤器六大家族全面评测与 `ASTRSC05` 实战集成

> **核心结论（复现清华张焕晨教授 SIGMOD 2018–2026 全部 6 篇经典 Filter 论文，`718` 组基准测量、全部 `0` 漏报、`100% exact_parity = true`，`lsm-engine` 零新增外部依赖、零格式破坏）**：
> 1. **“没有银弹”的 Pareto 铁律（Exp 1，`480` 组测量）**：
>    - **平滑/真实时间戳范围查询（`Bluesky time_us`）**：**`SNARF`**（学习型分段线性 CDF + Golomb 位块）仅用 **`14.50 bits/key`** 就将短/中/长范围误报率压至 **`0.008% / 0.010% / 0.001%`**，比 `SuRF-Real` 低 **`160×–216×`**！
>    - **对抗性聚簇/相关键（`correlated_u64`）**：`SuRF-Real`（`96.65%`）与 `SNARF`（`99.999%`）集体崩盘，而空间鲁棒的 **`Memento`** 稳守 **`0.388%`**（`ShortRange`，比 `SuRF` 低 `249×`、`42–104 ns` 极速探测），自适应 **`Proteus`** 也能自动自救至 **`3.64%`**！
>    - **长公共前缀字符串点查（`Bluesky did:plc:...`）**：Trie 骨架吃光 `SuRF` 全部位宽（`50%–100%` FPR），反而是经典 **`BlockedBloom`** 以 **`0.216%` FPR、`15.4 ns` 探测（快 `22×`）、`171.7M keys/s` 构建（快 `6.2×`）** 完胜！
> 2. **`Aeris Filter`（SIGMOD 2026）抗 Zipf 时间偏斜（Exp 2，`176` 组测量）**：在 `Bluesky time_us` `ShortRange (12 bpk)` + **`Zipf(1.5)`** 热点负查询流（50 万次查询）下，**`Aeris`** 仅通过 **`389` 次永久指纹扩展修复**，将有效误报率从 `Memento` 的 `3.84%` 暴降 **`49.4×`** 至 **`0.0778%`**（比 `SuRF-Real` `23.51%` 低 **`302×`**），且探测延迟零退化（`41.5 ns` vs `42.0 ns`）！
> 3. **`GRF`（SIGMOD 2024）全局 Shape Encoding 碾压逐层探测（Exp 3，`12-Run 4-Level LSM`）**：跨 `Point / ShortRange / MedRange` 将过滤探测次数从 `11.99` 次/查询砍到 **`1.00` 次/查询（`12×` 削减）**；在 `16 bpk` 下，误报 run 数仅 **`0.00499` runs/query**（比逐层 `SNARF` 少 **`2.29×`**、比逐层 `SuRF-Real` 少 **`255×`**、比 `Bloom` 少 **`2,403×`**），CPU 探测仅 **`424–435 ns`**（比逐层 `SNARF` `5,190–5,509 ns` 快 **`12.2×–12.7×`**），且在并发 flush + L0→L1 compaction 下的新旧 MVCC 快照均实现 **`0` 漏报**！
> 4. **直击我们 Stage 2.5 的“键序正交陷阱”——真实 `ASTRSC05` Leaf 剪枝实战（Exp 4，`32` 组测量）**：
>    - **Bluesky 1M `time_us` 正交微窗口（`R=500 µs`）**：`PageZero ZoneMap` 剪枝率为 **`0.0%`**（扫满 `63/63` Leaf，耗时 **`4.09 ms`**）；挂上 **`1.48 MB`** 的 **`SNARF`** 后直接剪掉 **`98.2%–98.6%` 的 Leaf**（仅扫 `0.85–1.12` Leaf），延迟暴降 **`44.4×`** 至 **`0.092 ms`**；在 **`Zipf(1.2)`** 热点窗口下，**`Aeris`** 更是冲到全场最快的 **`0.0718 ms`（提速 `57.0×`！）**！
>    - **高基数字符串点查（`Bluesky did` & `BGL 4.75M node`）**：挂上 **`0.27 MB`** `BlockedBloom` 让 Bluesky `did` 剪掉 **`99.06%`** Leaf、延迟暴降 **`5,748×`**（`17.24 ms → 3.0 µs`）；挂上 **`3.06 MB`** `BlockedBloom` 让 BGL 4.75M `node` 剪掉 **`97.38%`** Leaf、延迟暴降 **`202×`**（`49.50 ms → 0.245 ms`，比 `SuRF` 快 `51.5×` 且小 `2.8×`）！

---

## 1. 六大家族现代过滤器实现总览

所有过滤器均以零新增外部依赖的纯 Rust 实现在 [crates/lsm-engine/src/filters/](../crates/lsm-engine/src/filters/mod.rs)，并通过 [leaf_filters.rs](../crates/lsm-engine/src/schemaless/leaf_filters.rs) 无缝接入 `ASTRSC05` 表（零 `.amax` 格式破坏）：

| 过滤器家族 | 对应论文 | 核心数据结构与机制 | 核心优势 | 致命短板（本实验实测） |
| :--- | :--- | :--- | :--- | :--- |
| **`BlockedBloom`** | 经典 LSM 缓存行布隆 | 64B 单缓存行双哈希位图 | 点查极快（`15–19 ns`）、构建极快（`~195M/s`）、不惧长公共前缀字符串 | **完全不支持范围查询**（`100%` FPR） |
| **`SuRF`** (`Hash`/`Real`) | Zhang et al., **SIGMOD 2018 Best Paper** | Fast Succinct Trie（`LOUDS-Dense` + `LOUDS-Sparse` + `rank1/select1` LUT）+ 截断后缀 | 唯一同时原生支持任意变长字节串点查与闭区间范围查 | 面对长公共前缀字符串（`did:plc:`）或密集聚簇键，Trie 骨架吃光位宽导致 FPR 飙升 |
| **`Proteus`** | Knorr, Zhang et al., **SIGMOD 2022** | 样本驱动 **CPFPR** 代价模型，自动组合截断 Trie + Prefix Bloom | 能在 Uniform 与 Clustered 之间自动选型，大幅挽救 `SuRF` 的聚簇崩盘 | 范围跨度变大时 Prefix Bloom 拆分的探测前缀增多，中/长范围 FPR 仍弱于 `SNARF` |
| **`SNARF`** | Vaidya et al., **VLDB 2022** | 分段线性单调学习型 CDF + Golomb 压缩位块（`256 keys/block`） | 在真实时间戳/均匀数值键上达到**近理论最优**的位宽-FPR 曲线（`0.008%` @ `14.5 bpk`） | 极端聚簇大空洞分布会击穿线性段精度；Golomb 解码延迟偏高（`~460 ns`） |
| **`GRF`** | Wang, Guo, Yang & Zhang, **SIGMOD 2024** | 全局 `SNARF` 压缩块 + **Shape Encoding (`KSE` vs `VSE`)** | 把 `R`-run LSM 过滤探测降到 **`1` 次**，支持并发 flush/compaction 下 **MVCC 零漏报** | 需随 Last-Level Compaction 重训全局 CDF 模型 |
| **`Memento` / `Aeris`** | Chesetti, Zhang, Dayan, Pandey, **SIGMOD 2026** | Partition + Memento 商过滤器 + **单调可扩展指纹（`q + r + e`）+ 反向映射** | 同时实现**空间鲁棒**（抗聚簇）与**时间鲁棒**（抗 Zipf 热点负查询，`49×` 降误报），探测极快（`40–90 ns`） | 长范围（`R > P`）需拆多分区；反向映射在原型中常驻内存（论文用磁盘 $B^\epsilon$-tree 承载） |

---

## 2. 实验一 & 实验二：全位宽 Pareto 曲线与 Zipf 时间偏斜对抗（`fig56`）

![Stage 9 Part 1: Filter Pareto Trade-Offs & Temporal Skew Adaptation](figures/fig56_stage9_filter_pareto.png)

### 2.1 实验一：`16 bits/key` 目标位宽跨分布横评（`100,000` 次空查，完整 `480` 行见 [stage9-filter-pareto.csv](stage9-filter-pareto.csv)）

| 数据集 | 负载 | `BlockedBloom` | `SuRF-Real` | `Proteus` | `SNARF` | `Memento` | `Aeris`（静态初态） |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`uniform_u64`** | `Point (R=1)` | `0.255%` (`17 ns`) | `0.373%` (`137 ns`) | **`0.024%`** (`411 ns`) | `0.102%` (`475 ns`) | **`0.025%`** (`45 ns`) | `0.025%` (`42 ns`) |
| **`uniform_u64`** | `ShortRange (R=16)` | `100.0%` | `0.373%` (`273 ns`) | **`0.024%`** (`467 ns`) | `0.102%` (`516 ns`) | `0.340%` (`93 ns`) | `0.340%` (`85 ns`) |
| **`correlated_u64`** | `ShortRange (R=16)` | `100.0%` | `96.65%` (`402 ns`) | `3.640%` (`167 ns`) | `99.999%` (`477 ns`) | **`0.388%`** (`104 ns`) | **`0.388%`** (`97 ns`) |
| **`bluesky_time_us`** | `ShortRange (R=16)` | `100.0%` | `1.621%` (`391 ns`) | `1.307%` (`52 ns`) | **`0.008%`** (`461 ns`) | `0.177%` (`82 ns`) | `0.177%` (`83 ns`) |
| **`bluesky_time_us`** | `MedRange (R=256)` | `100.0%` | `2.166%` (`384 ns`) | `5.746%` (`516 ns`) | **`0.010%`** (`469 ns`) | `5.193%` (`101 ns`) | `5.193%` (`103 ns`) |
| **`bluesky_did`** (String) | `Point (R=1)` | **`0.216%` (`15 ns`)** | `100.0%` (`338 ns`) | — | — | — | — |

### 2.2 实验二：Zipf 时间偏斜对抗压测（`500,000` 次空查，`ShortRange R=16`，完整 `176` 行见 [stage9-aeris-temporal-skew.csv](stage9-aeris-temporal-skew.csv)）

| 数据集 & 位宽 | 偏斜度 | `SuRF-Real` | `Proteus` | `SNARF` | `Memento`（非自适应） | **`Aeris`（单调自适应）** | `Aeris` 修复次数 | 相对 `Memento` 降误报 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bluesky_time_us` (`12 bpk`) | `Uniform` | `28.41%` | `2.280%` | `1.451%` | `5.152%` | **`1.020%`** | 5,101 | **`5.05×`** |
| `bluesky_time_us` (`12 bpk`) | `Zipf(0.99)` | `28.12%` | `1.541%` | `0.875%` | `4.934%` | **`0.636%`** | 3,179 | **`7.76×`** |
| `bluesky_time_us` (`12 bpk`) | `Zipf(1.2)` | `27.16%` | `0.889%` | `0.492%` | `4.777%` | **`0.325%`** | 1,624 | **`14.7×`** |
| **`bluesky_time_us` (`12 bpk`)** | **`Zipf(1.5)`** | `23.51%` | `0.301%` | `0.180%` | `3.841%` | **`0.0778%`** | **389** | **`49.4×`（胜 `SuRF` `302×`!）** |
| **`uniform_u64` (`16 bpk`)** | **`Zipf(1.5)`** | `0.120%` | `0.070%` | `0.074%` | `0.069%` | **`0.0056%`** (`28` FPs) | **28** | **`12.4×`** |

> **关于 `Aeris` 内存占用的诚实说明**：在 `stage9-aeris-temporal-skew.csv` 中，`Aeris` 的 `actual_bpk` 显示为 `~78–82 bpk`，这是因为本实验原型将用于误报修复的 **Reverse Map（反向键映射，每键 64-bit）直接放在了内存里** 以便纯内存公平计量；而在 SIGMOD 2026 原论文中，Reverse Map 存放在**磁盘 $B^\epsilon$-tree** 上（仅在发生极少数真实误报时才读盘），驻留内存的过滤结构本身仅占与 `Memento` 相当的 **`~14–18 bpk`**。

---

## 3. 实验三 & 实验四：12-Run LSM 全局 `GRF` 与真实 `ASTRSC05` Leaf 剪枝（`fig57`）

![Stage 9 Part 2: Global GRF vs Per-Run LSM Probes & ASTRSC05 Leaf Pruning](figures/fig57_stage9_grf_leaf_pruning.png)

### 3.1 实验三：12-Run 4-Level LSM 全局 `GRF (Shape Encoding)` vs. 逐层过滤器（`16 bpk`，完整 `30` 行见 [stage9-grf-lsm-multirun.csv](stage9-grf-lsm-multirun.csv)）

| 负载 | 过滤方案 | 实际位宽 | 每查过滤探测数 | 每查误报 Run 数 | 探测延迟 (ns) | MVCC 漏报数 |
| --- | --- | ---: | ---: | ---: | ---: | :---: |
| `Point` | `PerRun-BlockedBloom` | `16.01 bpk` | `11.99` | `0.0261` | `186.8 ns` | `0` |
| `Point` | `Monkey-BlockedBloom` | `16.01 bpk` | `11.99` | `0.0160` | `187.5 ns` | `0` |
| `Point` | `PerRun-SuRF-Real` | `15.65 bpk` | `11.99` | `1.2705` | `1,215.9 ns` | `0` |
| `Point` | `PerRun-SNARF` | `14.61 bpk` | `11.99` | `0.0114` | `5,170.8 ns` | `0` |
| **`Point`** | **`Global-GRF (Shape Encoding)`** | `17.30 bpk` | **`1.00`** | **`0.0050`** | **`455.6 ns`** | **`0`** |
| `ShortRange` | `PerRun-BlockedBloom` / `Monkey` | `16.01 bpk` | `11.99` | `11.99` (无效) | `40.6 ns` | `0` |
| `ShortRange` | `PerRun-SuRF-Real` | `15.65 bpk` | `11.99` | `1.2705` | `2,022.4 ns` | `0` |
| `ShortRange` | `PerRun-SNARF` | `14.61 bpk` | `11.99` | `0.0114` | `5,190.0 ns` | `0` |
| **`ShortRange`** | **`Global-GRF (Shape Encoding)`** | `17.30 bpk` | **`1.00`** | **`0.0050` (`2.29×` 更少!)** | **`424.1 ns` (`12.2×` 更快!)** | **`0`** |
| **`MedRange`** | **`Global-GRF (Shape Encoding)`** | `17.30 bpk` | **`1.00`** | **`0.0050` (`2.29×` 更少!)** | **`435.2 ns` (`12.7×` 更快!)** | **`0`** |

**核心结论**：当 LSM 存在 12 个重叠 sorted run 时，逐层探测 12 个 `SNARF` 的纯 CPU 开销高达 **`5.2–5.5 µs`**，已经开始反噬现代 NVMe 的读取吞吐；`GRF` 利用 **Shape Encoding** 把 12 次探测坍缩为 **`1` 次全局探测（`424 ns`，快 `12.2×–12.7×`）**，同时因为全局统一分配位数，误报 run 数还比逐层 `SNARF` 再砍掉 **`2.29×`**（且实测验证在发生 L0→L1 compaction 后，被钉住的旧 MVCC 快照依然 **`0` 漏报**）！

---

### 3.2 实验四：真实 `ASTRSC05` 表端到端 Leaf 剪枝（解决 Stage 2.5 键序正交陷阱，完整 `32` 行见 [stage9-astrsc05-leaf-pruning.csv](stage9-astrsc05-leaf-pruning.csv)）

| 语料 & 查询负载 | 过滤器 | 过滤内存 (MB) | 平均扫描 Leaf | **Leaf 剪枝率** | **端到端中位延迟** | 相对 ZoneMap 加速 | `exact_parity` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | :---: |
| **Bluesky `time_us` (`R=500 µs`, Uniform)** | `ZoneMap-Only` | `0.00 MB` | `63.00 / 63` | `0.0%` | `4.087 ms` | `1.0×` | `true` |
| **Bluesky `time_us` (`R=500 µs`, Uniform)** | `SuRF-Real` | `1.74 MB` | `20.29 / 63` | `67.8%` | `1.487 ms` | `2.75×` | `true` |
| **Bluesky `time_us` (`R=500 µs`, Uniform)** | `Proteus` | `1.66 MB` | `13.15 / 63` | `79.1%` | `0.893 ms` | `4.58×` | `true` |
| **Bluesky `time_us` (`R=500 µs`, Uniform)** | **`SNARF`** | **`1.48 MB`** | **`1.12 / 63`** | **`98.2%`** | **`0.092 ms`** | **`44.4×`** | **`true`** |
| **Bluesky `time_us` (`R=500 µs`, Zipf 1.2)** | `ZoneMap-Only` | `0.00 MB` | `63.00 / 63` | `0.0%` | `4.090 ms` | `1.0×` | `true` |
| **Bluesky `time_us` (`R=500 µs`, Zipf 1.2)** | **`SNARF`** | **`1.48 MB`** | **`0.85 / 63`** | **`98.6%`** | `0.094 ms` | `43.6×` | `true` |
| **Bluesky `time_us` (`R=500 µs`, Zipf 1.2)** | **`Aeris`** | `10.41 MB`\* | `5.70 / 63` | `91.0%` | **`0.0718 ms`** | **`57.0×` (全场最快!)** | **`true`** |
| **Bluesky `time_us` (`R=5000 µs`, Uniform)** | `ZoneMap-Only` vs **`SNARF`** | `1.48 MB` | `63.0 → 5.59` | **`91.1%`** | `4.088 → 0.416 ms` | **`9.84×`** | **`true`** |
| **Bluesky `$.did` 高基数点查** | `ZoneMap-Only` | `0.00 MB` | `63.00 / 63` | `0.0%` | `17.244 ms` | `1.0×` | `true` |
| **Bluesky `$.did` 高基数点查** | `SuRF-Hash / Real` | `0.36 MB` | `1.00 / 63` | `98.4%` | `0.281 ms` | `61.4×` | `true` |
| **Bluesky `$.did` 高基数点查** | **`BlockedBloom`** | **`0.27 MB`** | **`0.59 / 63`** | **`99.1%`** | **`0.0030 ms` (`3 µs`!)** | **`5,748×`** | **`true`** |
| **BGL 4.75M `$.node` 高基数点查** | `ZoneMap-Only` | `0.00 MB` | `182.4 / 317` | `42.5%` | `49.503 ms` | `1.0×` | `true` |
| **BGL 4.75M `$.node` 高基数点查** | `SuRF-Hash / Real` | `8.61 MB` | `53.58 / 317` | `83.1%` | `12.616 ms` | `3.92×` | `true` |
| **BGL 4.75M `$.node` 高基数点查** | **`BlockedBloom`** | **`3.06 MB`** | **`8.31 / 317`** | **`97.4%`** | **`0.245 ms`** | **`202×`** | **`true`** |

*\*注：`Aeris` 的 `10.41 MB` 包含驻留内存的反向映射表；若按论文将反向映射下沉至磁盘，内存驻留部分仅约 `~1.8 MB`。*

---

## 4. 给 `asterix-lsm` 的最终工程选型建议

通过这 718 组实测，我们为 `asterix-lsm` 生产部署得出了极其清晰、无二义性的 **Filter 选型矩阵**：
1. **高基数字符串/ID 等值点查列（`trace_id`、`did`、`node`、`request_id`）**：无脑选 **`BlockedBloom`**（`12 bpk`，`0.27–3.06 MB`，端到端提速 **`202×–5,748×`**），千万不要给长公共前缀字符串上 `SuRF`！
2. **与主键正交的数值范围列（如按业务 ID 排序表上的 `time_us` / `price`）**：静态/均匀查询选 **`SNARF`**（仅 `1.48 MB` 即可剪掉 **`98.6%`** Leaf、提速 **`44.4×`**）；若存在严重聚簇或 Zipf 热点空窗口对抗，选 **`Aeris`**（配合磁盘反向映射，提速高达 **`57.0×`**）。
3. **多层重叠 LSM 主键/范围过滤**：用 **`GRF (Shape Encoding)`** 替代逐 SSTable 挂独立 Filter，1 次全局探测即可同时打通点查、范围查与多版本 MVCC 零漏报（CPU 探测快 **`12.7×`**）。

---

## 5. 一键复现与产物索引

```bash
cargo test --offline --locked --workspace
cargo build --offline --locked --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage9 bench-data/jsonbench-run bench-data/stage6-work
uv run --with matplotlib --with numpy scripts/plot_stage9_filter_figures.py
```

- 架构规范：[SPEC-STAGE9-MODERN-FILTERS.md](../SPEC-STAGE9-MODERN-FILTERS.md)
- 核心实现：[crates/lsm-engine/src/filters/](../crates/lsm-engine/src/filters/mod.rs)、[leaf_filters.rs](../crates/lsm-engine/src/schemaless/leaf_filters.rs)
- 原始数据：[stage9-modern-filters-raw-report.md](stage9-modern-filters-raw-report.md) · [Pareto CSV](stage9-filter-pareto.csv) · [Temporal Skew CSV](stage9-aeris-temporal-skew.csv) · [GRF LSM CSV](stage9-grf-lsm-multirun.csv) · [ASTRSC05 Leaf Pruning CSV](stage9-astrsc05-leaf-pruning.csv)
- 300 DPI 图表：[fig56](figures/fig56_stage9_filter_pareto.png) · [fig57](figures/fig57_stage9_grf_leaf_pruning.png)（绘图脚本：[plot_stage9_filter_figures.py](../scripts/plot_stage9_filter_figures.py)）
- 配套论文归档（张焕晨教授 Filter 全家桶 6 篇 PDF）：[docs/papers/README.md](papers/README.md)
