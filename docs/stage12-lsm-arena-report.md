# Stage 12 深度报告：LSM-Tree Compaction RUM 帕累托斗兽场 × Bloom 内存战争（真机实测）

> **理论来源**：Chen Luo & Michael J. Carey, *"LSM-based Storage Techniques: A Survey"*（VLDBJ 2020，已存档于 [`docs/papers/2020-luo-lsm-storage-techniques-survey.pdf`](papers/2020-luo-lsm-storage-techniques-survey.pdf)）§3.2.1 / §3.5 / §3.6.1 / §3.6.2 / §3.6.3。
> **工程原则**：不造纸面模拟器——**全部 6 大 Compaction 策略与 3 大 Bloom 内存分配策略直接落地进真实 `crates/lsm-engine`**（真实落盘 SSTable、真实 WAL/MANIFEST 重启恢复、真实 `BlockCache` 清理与磁盘块读计数，**`lsm-engine` 零新增外部依赖**，`151` 项 workspace 测试全绿，Clippy `0` 警告，全量 **98/98 组实验 `exact_parity = true` 且 `reopen_parity = true`**）。

---

## 1. 为什么要做这场斗兽场？（回应 Chen Luo §3.2.4 的犀利打假）

Chen Luo 在 2020 年 LSM 综述 §3.2.4 里点出了学术界最常见的一块遮羞布：
1. **不公平的基线**：几乎所有声称“大幅降低写放大”的新型 LSM 论文，都只拿**未调优的默认 Leveling (`T=10`)** 当靶子，却从不和调优过的基线（如小 `T` Leveling 或经典 Tiering）比；
2. **选择性失明**：论文往往只秀写放大（WA），却回避**空间放大（SA）**、**短/长范围扫描惩罚**以及**真实落盘后的文件碎片开销**；
3. **Bloom 内存分配的静态浪费**：传统 RocksDB / LevelDB 给每层分配相同 `bits/key`（Uniform），而 **Monkey（SIGMOD'17）** 从凸优化证明这是数学上最次优的方案；**ElasticBF（ATC'19）** 则指出热度倾斜下按 SSTable 切片动态调配在紧内存（`<= 4 bpk`）有奇效、但在宽内存（`10 bpk`）边际收敛。

Stage 12 直接把这些经典论文请进同一个 `lsm-engine` 铁笼里，在同一套磁盘引擎、同一份读写负载、字节级严格相等的 Bloom RAM 预算下正面硬刚。

---

## 2. 架构落地：一等公民合入 `crates/lsm-engine`

| 模块 | 新增真实引擎能力 | 关键设计 |
| --- | --- | --- |
| `CompactionPolicy` | `Leveling`（`RoundRobin` / `MinOverlap-ChooseBest`）、`Tiering`、`LazyLeveling`（Dostoevsky）、`FluidLsm(K, Z)`、`PebblesGuards`、`Binomial` | 持久化 `run_id` / `rank` / Guard 边界进 SSTable 元数据与 MANIFEST；触发计数按**逻辑 Run 数**而非 SSTable 文件数；支持 `DisjointSorted`、`OverlappingRuns`（新到旧每 Run 二分）、`GuardedPartitions` 三种物理读路由，崩溃重启 100% 恢复 |
| `BloomPolicy` | `Uniform`、`Monkey`、`ElasticBf` | `Bloom` 扩展至 24 SALTS 支持 `0.0–32.0` 任意小数位/键（含 `0 bpk` 零字节跳过）；精确 Lagrange 二分求解器 `monkey_bits_per_level()`；`SlicedBloom` 8 切片独立盐值 + 按 SSTable 实时探测热度贪心分配 `rebalance_elastic_blooms()`，严格封顶总字节预算 |
| `MetricsSnapshot` | `sstable_bytes`、`bloom_memory_bytes`、`bloom_probes`、`bloom_negatives`、`bloom_false_positives`、`block_reads` | 每次读压测前执行 `clear_block_cache()` + `reset_read_metrics()`，精确统计每一次 Bloom 假阳性触发的真实文件数据块读取 |

---

## 3. 实验 1：Compaction RUM 帕累托斗兽场（`stage12-compaction-rum.csv`）

![Stage 12 (Part 1): Compaction RUM Pareto Arena](figures/fig62_stage12_compaction_rum_pareto.png)

**统一引擎几何**：`memtable = 512 KiB`，`L1 = 2 MiB`，`target_sstable = 512 KiB`，`block = 4 KiB`，`levels = 6`，`bloom = 10 bpk`，`block_cache = 256 KiB`；每组写入 `100,000` 条（`16 B` Key + `256 B` Value = `27.2 MB` 逻辑写入），覆盖 **Uniform-Update（~2.3× 覆盖）**、**Zipf-Skew（`s=1.1` 强热点覆盖）**、**Append-Mostly（单调递增零覆盖）** 三大负载。

### 3.1 `Uniform-Update` 全维度 RUM 战报（`43,164` 活键，`11.74 MB` 活数据）

| 策略 | 写放大 WA | 空间放大 SA | 写吞吐 (`ops/s`) | Compactions / SSTables | 空点查 (`reads/op`) | 短范围 (`reads/op`) | 长范围 (`reads/op`) |
| --- | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| `Leveling-RR (T=10)` | `5.53×` | **`1.26×`** | `24,160` | `63 / 32` | **`0.034`** | `7.08` | **`173.0`** |
| `Leveling-MinOverlap (T=10)` | `5.28×` | `1.27×` | `24,259` | `64 / 34` | `0.035` | **`6.98`** | `175.6` |
| `Leveling-MinOverlap (T=4)` | `5.36×` | `1.43×` | `24,024` | `76 / 38` | `0.043` | `7.85` | `195.7` |
| `Tiering (T=4)` | `3.19×` | `1.43×` | `31,506` | `24 / 35` | `0.056` | `9.72` | `199.1` |
| **`Tiering (T=10)`** | **`2.38×`** | `1.95×` | **`34,045`** | `20 / 49` | `0.121` | `16.87` | `274.2` |
| **`Dostoevsky Lazy (T=4)`** | **`3.47×`** | `1.81×` | `30,674` | `25 / 45` | **`0.054`** | `10.56` | `250.9` |
| **`Dostoevsky Lazy (T=10)`** | **`2.56×`** | `1.79×` | `33,334` | `21 / 44` | `0.102` | `14.54` | `251.0` |
| `Dostoevsky Fluid (K=2, Z=1)` | `3.70×` | `1.80×` | `30,018` | `26 / 45` | `0.068` | `11.57` | `249.8` |
| `Dostoevsky Fluid (K=4, Z=2)` | `3.05×` | `1.93×` | `31,540` | `24 / 48` | `0.065` | `11.86` | `267.9` |
| `PebblesDB Guards (T=4)` | `3.48×` | `1.88×` | `17,577` | `65 / 457` | `0.055` | `11.46` | `269.3` |
| **`Binomial (K=8)`** | **`2.66×`** | `1.75×` | `33,483` | `21 / 42` | **`0.058`** | `10.38` | `242.0` |

### 3.2 四大核心发现（真机打出的干货结论）

1. **RUM 猜想的残酷物理定律（Panel A 帕累托前沿）**：
   - `Tiering (T=10)` 把写放大猛砍 **`2.32×`**（`5.53× -> 2.38×`）、写吞吐提升 **`+41%`**，但必须用 **空间放大飙升至 `1.95×`、空点查 I/O 恶化 `3.5×`（`0.034 -> 0.121`）、短范围恶化 `2.4×`（`6.98 -> 16.87`）、长范围恶化 `1.58×`（`173 -> 274`）** 来还债。
   - **`Binomial (K=8)`** 与 **`Dostoevsky Lazy-Leveling` / `Tiering (T=4)`** 稳稳压在帕累托前沿拐点上：`Binomial (K=8)` 仅比 `Tiering (T=10)` 高 `+0.28×` WA（`2.66×`），却把空点查 I/O 直接砍掉一半以上（`0.121 -> 0.058`）。
2. **`Zipf-Skew` 倾斜热点下，`Dostoevsky Lazy-Leveling (T=4)` 逆天全冠**：
   - 在真实世界最常见的 Zipf 倾斜更新下，`Dostoevsky Lazy (T=4)` 不仅把 WA 压低 **`-20.3%`**（`1.54×` vs Leveling `1.93×`），还**同时拿下全场最优空间放大（`1.07×` vs Leveling `1.15–1.24×`）、全场最低空点查 I/O（`0.0106`）、全场最低短范围扫描（`3.17`）与全场最低长范围扫描（`144.1`）**！原因是上层 Tiering 吃掉了大部分热点覆盖，底层保持单 Run Leveling 彻底清光了陈旧版本。
3. **`PebblesDB Guards` 的隐藏陷阱（只有真机落盘才能抓到的硬伤！）**：
   - 纸面数据非常性感：在 `Append-Mostly` 上拿下了 **全场最低写放大 `2.40×`**（完胜 Leveling `3.27–3.74×` 和 Tiering-T4 `3.85×`），在 `Uniform-Update` 上字节 WA 也是漂亮的 `3.48×`。
   - **但真机实测抓出了致命副作用**：按 Guard 边界切分输出导致 `Uniform-Update` 产生了 **`457` 个细碎小 SSTable**（其他策略仅 `32–49` 个），大量文件创建、目录同步与元数据碎片直接把实测写吞吐拖垮到 **`17,577 ops/s`（全场垫底！）**——这正是纯理论复杂度公式完全看不到的真实系统教训。
4. **`Append-Mostly` 单调追加负载**：所有策略空间放大均收敛至最优 `1.07×`，`PebblesDB (2.40×)`、`Tiering-T10 (2.65×)`、`Dostoevsky-Lazy-T10 (2.76×)`、`Binomial-K8 (3.03×)` 全面领先 `Leveling (3.27–3.74×)`。

---

## 4. 实验 2：Bloom Filter 内存战争——`Uniform` vs `Monkey` vs `ElasticBF`（`stage12-bloom-wars.csv`）

![Stage 12 (Part 2): Bloom Filter Memory Wars](figures/fig63_stage12_bloom_memory_wars.png)

**绝对公平控制变量**：在同一棵预构建好的 5 层（`L0..L4`）`120,000` 键不可变 SSTable 树（`Leveling T=4` `138` 文件 / `Lazy-Leveling T=4` `140` 文件）上，**三者每一组对比消耗的 `bloom_memory_bytes` 精确到最后一个字节完全相同**（`2 / 4 / 6 / 8 / 10 bpk` 对应 `29,952 / 59,968 / 89,984 / 120,000 / 149,952 B`），每次查询前清空 `64 KiB` 极小 `BlockCache`，测量 `20,000` 次空点查与 `5,000` 次命中点查的真实文件数据块读取量。

### 4.1 核心对比战报（真实空点查磁盘 `block_reads / op`，越低越好）

| 底层策略 | 预算 (`bpk`) | 精确 RAM | **Uniform 查询**：`Uniform` / **`Monkey`** / `ElasticBF` | `Monkey` 相对 `Uniform` | **Zipf 热点查询**：`Uniform` / `Monkey` / **`ElasticBF`** | `ElasticBF` 相对 `Uniform` / `Monkey` |
| --- | ---: | ---: | :---: | :---: | :---: | :---: |
| `Leveling T=4` | **`2`** | `29.3 KiB` | `1.942` / **`0.927`** / `0.937` | **`2.10×` (`-52.3%`)** | `2.025` / `1.117` / **`0.437`** | **`4.64×` / `2.56×`** |
| `Leveling T=4` | **`4`** | `58.6 KiB` | `0.789` / **`0.348`** / `0.375` | **`2.26×` (`-55.8%`)** | `0.790` / `0.425` / **`0.172`** | **`4.60×` / `2.47×`** |
| `Leveling T=4` | `6` | `87.8 KiB` | `0.282` / **`0.140`** / `0.149` | `2.02×` | `0.298` / `0.168` / **`0.071`** | `4.19×` / `2.36×` |
| `Leveling T=4` | `10` | `146.4 KiB` | `0.045` / **`0.021`** / `0.025` | **`2.17×`** | `0.050` / `0.027` / **`0.011`** | `4.39×`（延迟已收敛 `0.40 vs 0.45 µs`） |
| `Lazy-Leveling T=4` | **`2`** | `29.3 KiB` | `2.833` / **`1.333`** / `1.493` | **`2.12×` (`-52.9%`)** | `2.689` / `1.280` / **`0.689`** | **`3.90×` / `1.86×`** |
| `Lazy-Leveling T=4` | **`4`** | `58.6 KiB` | `1.168` / **`0.503`** / `0.595` | **`2.32×` (`-56.9%`)** | `1.101` / `0.487` / **`0.278`** | **`3.96×` / `1.75×`** |
| `Lazy-Leveling T=4` | `10` | `146.4 KiB` | `0.064` / **`0.033`** / `0.041` | **`1.96×`** | `0.062` / `0.029` / **`0.019`** | `3.17×`（延迟收敛 `0.47 vs 0.50 µs`） |

### 4.2 三大教科书级顿悟

1. **`Monkey`（SIGMOD'17）：零额外内存的纯数学免费午餐**
   - 在全部 `2–10 bpk` 区间、`Leveling` 与 `Lazy-Leveling` 双架构下，`Monkey` 把空点查真实磁盘 I/O 稳定砍掉 **`2.0×–2.32×`**！
   - 看 `fig63` Panel C 就能秒懂它的魔力：在 `Lazy-Leveling` `2 bpk` 下，Monkey 把 `L0` 拉到 **`10.5 bpk`**、`L1` **`7.6 bpk`**、`L2` **`4.6 bpk`**，而把占一半以上数据的最底层 `L4` 压缩到仅 **`0.99 bpk`**——连带着**命中点查（Hit Lookup）**也大幅提速（`2 bpk` Lazy-Leveling：`3.12 -> 1.44 reads/op`，延迟 `5.19 -> 2.82 µs`），因为上层不再产生假阳性误读！
2. **`ElasticBF`（ATC'19）：紧内存倾斜负载的核弹 + 精准验证 Chen Luo §3.6.3 拐点**
   - 在 `Zipf` 热点查询 + `2–4 bpk` 紧内存下，`ElasticBF` 直接把 `Uniform` 打穿 **`3.9×–4.64×`**，连 `Monkey` 都被它再甩开 **`1.75×–2.56×`**！
   - 看 `fig63` Panel D 切片分布：`Leveling 2 bpk` 下，28 个热 SSTable（均探测 `882` 次）分到 **`3.18` 切片（`7.45 bpk`）**，而 69 个冷 SSTable（均探测 `11.6` 次）直接被砍成 **`0.00` 切片（完全关闭！）**。
   - **同时完美验证了 Chen Luo §3.6.3 的原话**：当总内存涨到 **`10 bpk`** 时，每条查询省下的绝对 I/O 已经从 `2 bpk` 时的 **`1.59 reads/op`** 萎缩到仅 **`0.038 reads/op`**，实测查询延迟 `0.399 µs` vs `Monkey 0.398 µs` vs `Uniform 0.446 µs` 彻底收敛——宽内存下无需承担动态切片管理复杂度，直接上静态 `Monkey` 即可！
3. **意外惊喜：`ElasticBF` 在均匀查询下竟然“自发重新发明了 Monkey”！**
   - 看 `fig63` Panel A：在完全均匀的 `uniform_query` 下，`ElasticBF` 竟然几乎贴着 `Monkey` 跑（`Leveling 2 bpk`：`0.937` vs `0.927`）！
   - 原因极具美感：在 LSM 树里，**越靠上层的 SSTable 覆盖的 Key 范围越宽、单文件被探查频率天然越高**（`stage12-elastic-slices.csv` 显示热桶均被查 `649` 次、冷桶仅 `44` 次）。因此 `ElasticBF` 单靠纯热度贪心算法，**在完全不知道 LSM 层级公式的情况下，自动演化出了和 Monkey 几乎一模一样的“上厚下薄”分配！**

---

## 5. 实验 3：合体大招——`Dostoevsky + Monkey / ElasticBF` vs 默认 `RocksDB` 风格（`stage12-combo-synergy.csv`）

| 端到端配置（`Uniform-Update 100k`） | 写放大 WA | 写吞吐 (`ops/s`) | Compactions | 空点查 (`reads/op`) | 命中点查 (`reads/op` / `µs`) | 短范围 (`reads/op`) |
| --- | ---: | ---: | ---: | ---: | :---: | ---: |
| `RocksDB-Default` (`Leveling T=10 + Uniform 10 bpk`) | `5.28×` | `24,539` | `64` | `0.0363` | `1.022 / 2.67 µs` | **`7.13`** |
| `RocksDB-Tight` (`Leveling T=10 + Uniform 4 bpk`) | `5.27×` | `24,518` | `64` | `0.5890` | `1.436 / 3.09 µs` | **`7.13`** |
| **`Dostoevsky (T=4) + Monkey 10 bpk`** | **`3.47×` (`-34.3%`)** | **`31,100` (`+26.7%`)** | **`25` (`-60.9%`)** | **`0.0405`**（几乎打平！） | **`1.000 / 2.36 µs`**（反超！） | `10.58` |
| **`Dostoevsky (T=4) + ElasticBF 4 bpk`**（热点查） | **`3.45×` (`-34.5%`)** | **`29,729` (`+21.3%`)** | **`25` (`-60.9%`)** | **`0.3119` (`-47.0%` vs Tight!)** | **`1.023 / 2.27 µs`** | `10.59` |

**一句话工程选型指南**：
- **默认通用全能底座**：直接用 **`Dostoevsky Lazy-Leveling + Monkey`**——写放大直降 **`34%`**、Compaction 次数砍掉 **`61%`**、点查还顺手把 `RocksDB-Default` 反超了，只付出可控的短范围扫描微涨（`7.1 -> 10.6 reads/op`）；
- **内存吃紧（`<= 4–6 bpk`）+ 热点倾斜点查**：把 `Monkey` 切换成 **`ElasticBF`**，再砍掉 **`47%–78%`** 的空查磁盘 I/O；
- **极致短范围扫描 / 最低空间放大优先**：保留 **`Leveling (MinOverlap/ChooseBest)` + `Monkey`**。

---

## 6. 复现方式与原始产物

```bash
# 全量工作空间测试（151 passed, 0 failed, 4 ignored）& 严格 Clippy（0 warnings）
cargo test --offline --locked --workspace
cargo clippy --offline --locked --workspace --all-targets -- -D warnings

# 运行 Stage 12 全量真机斗兽场（输出 5 份 CSV + Raw Report）
cargo run --release --offline --locked -p lsm-bench --bin stage12_arena -- --out-dir docs

# 生成 fig62 & fig63
uv run --offline --with matplotlib --with numpy scripts/plot_stage12_arena_figures.py --in-dir docs --out-dir docs/figures
```

- 规格文档：[`SPEC-STAGE12-LSM-ARENA.md`](../SPEC-STAGE12-LSM-ARENA.md)
- 原始说明与数据表：[`stage12-arena-raw-report.md`](stage12-arena-raw-report.md) · [`stage12-compaction-rum.csv`](stage12-compaction-rum.csv) · [`stage12-bloom-wars.csv`](stage12-bloom-wars.csv) · [`stage12-monkey-levels.csv`](stage12-monkey-levels.csv) · [`stage12-elastic-slices.csv`](stage12-elastic-slices.csv) · [`stage12-combo-synergy.csv`](stage12-combo-synergy.csv)
