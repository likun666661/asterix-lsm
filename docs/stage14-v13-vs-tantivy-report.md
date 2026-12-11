# Stage 14 深度报告：原地复仇战——Stage 13 满配 `ASTRSC05-v13` vs. `Tantivy 0.27.0` 全量 `840 万` 文档三大全新战场对决

> **定位**：紧接 Stage 13 全栈闭环（`Dostoevsky Lazy-Leveling` + `Binomial (K=6)` + `Leaf-Probe Monkey` + `ElasticBF` 全部合入 `ASTRSC05` 主栈），复用本地缓存的 **全部 3 套真实语料（`Bluesky 1M` `943,687` + `http_logs` `2,708,746` + `BGL` `4,747,963` = `8,400,396` 文档）** 与同词法分词 **`Tantivy 0.27.0`（`AsciiAlnum [2..=64]`）**，正面开打 **Stage 11 尚未覆盖的三大硬核生产维度**。
> **严苛验证**：全仓库 **`164 passed, 0 failed, 4 ignored`**，Clippy `0` 警告，`Cargo.lock` 与所有 `Cargo.toml` 零变更；全量 **123/123 行数据 `exact_parity = true`**、**12/12 组耐久运行 `reopen_parity = true`**、**960 次持久提交 `0 B` 借用缓存泄漏**。

---

## 1. 战场 1：长时 80 批活表 HTAP 耐久战 & 真实写放大 WA（`stage14-htap-endurance.csv`）

![Stage 14 (Part 1): Sustained 80-Commit Live HTAP Endurance & Post-Churn 8C Serving](figures/fig66_stage14_htap_endurance_and_8c_qps.png)

**压测设定**：每个语料在完整实底库上连续打满 **`80` 批无节流持久提交**（`Bluesky` `80k` Zipf 热点变异 `60%` upd / `30%` ins / `10%` del；`http_logs` & `BGL` 各 `160k` 变异 `80%` ins / `15%` upd / `5%` del），同时 **`8` 个并发混合读线程** 持续轮询全部 5 类查询并逐条核验世代精确结果；首次精确计量双方的**真实物理磁盘写入量（`ASTRSC05` 计 `.amax+.inv+.flt` flush+compaction；`Tantivy` 计目录内所有新生成段/元数据文件累计落盘字节）**与 **Commit 尾延迟尖刺**。

| 语料 | 引擎 | 真实物理落盘 (`MB`) | **真实写放大 `WA`** | 终态体积 (`MB`) | 持久写吞吐 (`ops/s`) | Commit `P50 / P99` (`ms`) | **8 并发活表读 QPS** (`P95`) |
| --- | --- | ---: | ---: | ---: | ---: | :---: | :---: |
| **Bluesky 1M** (`80k` Zipf, `41.3 MB` 逻辑) | **`ASTRSC05-v13 Lazy SQL`** | `43.0` | **`1.04×`** | `233.5` | `18,533` | `49.5 / 133.7` | **`1,846 QPS`** (`17.4 ms`) |
| | **`ASTRSC05-v13 Lazy Native`** | `43.0` | **`1.04×`** | `233.5` | `17,733` | `53.6 / 80.6` | **`9,385 QPS`** (`3.31 ms`) |
| | **`ASTRSC05-v13 Binomial SQL`** | **`40.6`** | **`0.98×`** | **`232.4`** | **`19,146`** | **`39.8`** `/ 279.8` | **`1,951 QPS`** (`16.3 ms`) |
| | `Tantivy 0.27.0 MultiSeg` | **`395.4`** | **`9.58×`** | `282.0` | `1,485` | `631.1 / 1,634.2` | `83.2 QPS` (`697.8 ms`) |
| **`http_logs` 2.71M** (`160k`, `24.8 MB` 逻辑) | **`ASTRSC05-v13 Lazy SQL`** | `5.13` | **`0.21×`** | `87.1` | `41,232` | `38.8 / 68.5` | `533 QPS` (`70.9 ms`) |
| | **`ASTRSC05-v13 Lazy Native`** | `5.13` | **`0.21×`** | `87.1` | `38,186` | `47.7 / 74.8` | `604 QPS` (`62.8 ms`) |
| | **`ASTRSC05-v13 Binomial SQL`** | **`4.86`** | **`0.20×`** | **`87.1`** | **`43,175`** | **`37.6`** `/ 129.6` | `502 QPS` (`75.4 ms`) |
| | `Tantivy 0.27.0 MultiSeg` | **`234.5`** | **`9.46×`** | `201.4` | `3,423` | `570.4 / 768.5` | **`756 QPS`** (`48.7 ms`) |
| **`BGL` 4.75M** (`160k`, `24.5 MB` 逻辑) | **`ASTRSC05-v13 Lazy SQL`** | `6.30` | **`0.26×`** | `99.0` | `42,060` | `38.0 / 64.0` | **`738 QPS`** (`44.6 ms`) |
| | **`ASTRSC05-v13 Lazy Native`** | `6.30` | **`0.26×`** | `99.0` | `38,211` | `44.9 / 74.2` | **`2,104 QPS`** (`13.6 ms`) |
| | **`ASTRSC05-v13 Binomial SQL`** | **`5.97`** | **`0.24×`** | **`99.0`** | **`43,517`** | **`37.3`** `/ 119.1` | **`688 QPS`** (`46.5 ms`) |
| | `Tantivy 0.27.0 MultiSeg` | **`315.5`** | **`12.90×`** | `245.2` | `3,444` | `541.6 / 843.3` | `31.0 QPS` (`1,859 ms`, `P99 3,332 ms`!) |

### 关键洞察（兼顾诚实边界）
1. **SSD 写放大与写入吞吐的降维打击**：
   - `Tantivy` 默认 `LogMergePolicy` 在 80 批高冲突更新下触发 **`91–92` 次段生成与后台合并**，把 `24–41 MB` 逻辑变异写出了 **`234.5–395.4 MB`** 物理磁盘写入（**真实写放大 `9.46×–12.90×`!**），Commit P50 卡在 `542–631 ms`、P99 飙到 **`769–1,634 ms`**！
   - **`ASTRSC05-v13`（`Dostoevsky Lazy-Leveling` / `Binomial K=6`）** 借着列存高压缩 + 上层 Tiering 不重写 `Base`，物理落盘仅 **`4.86–43.0 MB`**（**`WA = 0.20×–1.04×`**），**比 Tantivy 少写 `9.2×–52.9×` 磁盘数据**，持续持久写吞吐快 **`12.0×–12.9×`（`18.5k–43.5k` vs `1.5k–3.4k ops/s`）**，Commit P99 仅 **`64–134 ms`**！
2. **8 并发活表读吞吐与诚实权衡**：
   - 在 `Bluesky` 和 `BGL` 上，`ASTRSC05-v13` 活表 8 并发混合 QPS 分别领先 Tantivy **`22×–113×`**（`1,846–9,385` vs `83.2`）和 **`22×–68×`**（`688–2,104` vs `31.0`，`P95` 更是低 **`137×`**！）；
   - **诚实记录 Tantivy 亮点**：① 在 `http_logs` 上，因为 `H5`（`status` 分组求和）走快字段很快，Tantivy 活表混合读 QPS 达到 `756 QPS` 领先 `ASTRSC05` 的 `502–604 QPS`（代价是写慢 `12×`、落盘多 `48×`）；② Tantivy 因为反复重写合并老段，把删除墓碑及时回收了（终态磁盘 `-2.3 ~ -12.2 MB`），而 `ASTRSC05-v13` 靠 MOW 保持 `Base` 不动（增量 `+29 ~ +51 MB`），但即便加上增量，**`ASTRSC05-v13` 终态体积仍然只有 Tantivy 的 `40%–83%`（`87–233 MB` vs `201–282 MB`）**！

---

## 2. 战场 2：高冲突残局多组件 8 并发混合 QPS（`stage14-8c-mixed-qps.csv`）

直接拿战场 1 跑完的**真实多组件/多段残局**（`ASTRSC05-v13` 启用 `Leaf-Probe Monkey .flt` @ `10 bpk`，同时为 Tantivy 额外构造强制合并后的 `Tantivy-1Seg` 上界），`8` 核轮询 5 类查询（`Point / Range / Rare Text / Hybrid / Group By`）热压 5 秒：

| 语料 | `Lazy-Monkey SQL` | `Lazy-Monkey Native` | `Binomial-Monkey SQL` | `Tantivy MultiSeg`（残局） | `Tantivy 1Seg`（强合上界） | 领先倍数（`SQL / Native` vs `MultiSeg`） |
| --- | ---: | ---: | ---: | ---: | ---: | :---: |
| **Bluesky 1M** | **`2,006.8 QPS`** (`P95 15.5 ms`) | **`8,754.0 QPS`** (`P95 3.27 ms`) | **`2,056.8 QPS`** (`3` Runs) | `53.4 QPS` (`P95 801 ms`) | `47.2 QPS` (`P95 810 ms`) | **`37.6×–38.5×` SQL / `163.9×` Native** |
| **`http_logs` 2.71M** | `509.4 QPS` (`P95 71.6 ms`) | `576.4 QPS` (`P95 63.0 ms`) | `492.4 QPS` (`5` Runs) | **`776.2 QPS`** (`P95 47.1 ms`) | `720.8 QPS` (`P95 45.3 ms`) | Tantivy `1.35×–1.52×`（`H5` 占优；`H2` 我们快 **`68×`**） |
| **`BGL` 4.75M** | **`725.6 QPS`** (`P95 43.6 ms`) | **`1,932.2 QPS`** (`P95 13.2 ms`) | **`700.2 QPS`** (`7` Runs) | `13.4 QPS` (`P95 3,674 ms`!) | `13.4 QPS` (`P95 3,920 ms`!) | **`54.1×` SQL / `144.2×` Native** |

看 `fig66` Panel D 热力图可以一眼看穿本质：`Tantivy` 哪怕强行合并成 `1Seg`，在纯点查（`Q1`）和稀缺词查（`Q3`）上极快（`0.002–0.30 ms`），但一撞上全表字符串列聚合（`B5`: `802 ms`、`L5`: **`3,911 ms`**）直接崩盘，拖垮整条混合流水线；而 **`ASTRSC05-v13` 在真实多组件残局下全 15 项均衡稳健，无一短板**。

---

## 3. 战场 3：全量 `840 万` 文档 16 租户紧内存多租户对决（`stage14-multitenant-*.csv`）

![Stage 14 (Part 2): 16-Tenant Tight-Memory Local & Cloud S3 Showdown](figures/fig67_stage14_16tenant_tight_ram_showdown.png)

把 3 套全量语料各自拆成 **`16` 个独立租户表/索引**（共 `48` 个 `ASTRSC05-15K` 表 vs `48` 个 `Tantivy 0.27.0` 索引），在 Zipf (`s=2.0`) 租户热度倾斜下同时测本地 8 并发与云 S3 紧内存（`2 & 4 bpk`）：

### 3.1 本地 16 租户磁盘、冷启动与 8 并发混合 / 纯点查 QPS

| 语料（16 租户合计） | 指标 | **`ASTRSC05-v13 ElasticBF SQL`** | **`ASTRSC05-v13 ElasticBF Native`** | `Tantivy 0.27.0 (16 租户)` | 胜负解析 |
| --- | --- | ---: | ---: | ---: | --- |
| **Bluesky** (`944k`) | 总磁盘 / 索引元数据 | **`225.2 MB`** / **`0.34 MB`** (`.flt`) | **`225.2 MB`** / **`0.34 MB`** | `341.7 MB` / `103.3 MB` | 磁盘小 **`1.52×`**，元数据小 **`301×`** |
| | 16 租户冷打开 (`ms`) | `9.17 ms` | `9.17 ms` | **`3.79 ms`** | Tantivy 懒 mmap 快 `2.42×` |
| | **8C 倾斜混合 QPS** (`P95`) | **`20,452 QPS`** (`1.28 ms`) | **`120,915 QPS`** (`0.18 ms`) | `1,008 QPS` (`48.9 ms`) | **`ASTRSC05` 快 `20.3×` SQL / `120.0×` Native!** |
| | 8C 纯点查 Miss QPS | `121.2k QPS` | `646.3k QPS` (`0.42 µs`) | **`6.07M QPS`** (`1.0 µs`) | Tantivy 常驻 FST 占优（代价 `103 MB`） |
| **`http_logs`** (`2.71M`) | 总磁盘 / 索引元数据 | **`65.6 MB`** / **`0.28 MB`** | **`65.6 MB`** / **`0.28 MB`** | `218.1 MB` / `72.6 MB` | 磁盘小 **`3.32×`**，元数据小 **`264×`** |
| | 16 租户冷打开 (`ms`) | `11.02 ms` | `11.02 ms` | **`4.06 ms`** | Tantivy 懒 mmap 快 `2.71×` |
| | **8C 倾斜混合 QPS** (`P95`) | **`13,174 QPS`** (`2.01 ms`) | `7,988 QPS` (`4.72 ms`) | `11,828 QPS` (`3.71 ms`) | **DataFusion SQL 反超 Tantivy `1.11×` & P95 低 `1.84×`!** |
| **`BGL`** (`4.75M`) | 总磁盘 / 索引元数据 | **`95.7 MB`** / **`0.42 MB`** | **`95.7 MB`** / **`0.42 MB`** | `301.6 MB` / `132.2 MB` | 磁盘小 **`3.15×`**，元数据小 **`313×`** |
| | 16 租户冷打开 (`ms`) | `11.15 ms` | `11.15 ms` | **`4.28 ms`** | Tantivy 懒 mmap 快 `2.60×` |
| | **8C 倾斜混合 QPS** (`P95`) | **`6,999 QPS`** (`3.66 ms`) | **`25,435 QPS`** (`0.91 ms`) | `218.4 QPS` (`236.7 ms`) | **`ASTRSC05` 快 `32.1×` SQL / `116.5×` Native!** |

### 3.2 16 租户云上 `S3-Standard (20 ms)` 紧内存点查降本（全 3 语料字节级严格相等 RAM）

| 语料（16 租户全量） | 预算 (`bits/去重键`) | 精确 `.flt` RAM | Miss S3 GETs (`Uniform` → **`ElasticBF`**) | 降幅 | 平均云延迟 (`Uniform` → **`ElasticBF`**) | S3 费用 (`$/1M`) |
| --- | ---: | ---: | :---: | :---: | :---: | :---: |
| **Bluesky** (`$.did`) | `2 bpk` | `167.6 KiB` | `1.60` → **`0.34`** | **`-78.7%` (`4.69×`)** | `39.3` → **`14.8 ms`** (`2.66×`) | `$0.761` → **`$0.285`** |
| **Bluesky** (`$.did`) | `4 bpk` | `335.2 KiB` | `0.57` → **`0.10`** | **`-82.5%` (`5.72×`)** | `19.1` → **`10.5 ms`** (`1.82×`) | `$0.369` → **`$0.202`** |
| **`http_logs`** (`$.clientip`) | `2 bpk` | `134.4 KiB` | `5.66` → **`1.48`** | **`-73.8%` (`3.82×`)** | `121.8` → **`38.8 ms`** (`3.14×`) | `$2.399` → **`$0.763`** |
| **`http_logs`** (`$.clientip`) | `4 bpk` | `268.8 KiB` | `2.41` → **`0.63`** | **`-73.9%` (`3.83×`)** | `57.6` → **`23.3 ms`** (`2.47×`) | `$1.134` → **`$0.458`** |
| **`BGL`** (`$.node`) | `2 bpk` | `206.5 KiB` | `13.45` → **`4.72`** | **`-64.9%` (`2.85×`)** | `292.2` → **`117.7 ms`** (`2.48×`) | `$5.740` → **`$2.313`** |
| **`BGL`** (`$.node`) | `4 bpk` | `413.1 KiB` | `9.09` → **`2.68`** | **`-70.5%` (`3.39×`)** | `206.2` → **`78.4 ms`** (`2.63×`) | `$4.055` → **`$1.541`** |

---

## 4. 复现方式与原始产物

```bash
# 全量测试（164 passed, 0 failed, 4 ignored）& 严格 Clippy（0 warnings）
cargo test --offline --locked --workspace
cargo clippy --offline --locked --workspace --all-targets -- -D warnings

# 运行 Stage 14 全量 8.40M 文档三大战场对决
cargo build --release --offline --locked -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage14 bench-data/jsonbench-run bench-data/stage6-work

# 生成 fig66 & fig67
uv run --offline --with matplotlib --with numpy scripts/plot_stage14_v13_vs_tantivy_figures.py --in-dir docs --out-dir docs/figures
```

- 规格文档：[`SPEC-STAGE14-V13-VS-TANTIVY-REVENGE.md`](../SPEC-STAGE14-V13-VS-TANTIVY-REVENGE.md)
- 原始说明与数据表：[`stage14-v13-vs-tantivy-raw-report.md`](stage14-v13-vs-tantivy-raw-report.md) · [`stage14-htap-endurance.csv`](stage14-htap-endurance.csv) · [`stage14-8c-mixed-qps.csv`](stage14-8c-mixed-qps.csv) · [`stage14-multitenant-tight-ram.csv`](stage14-multitenant-tight-ram.csv) · [`stage14-multitenant-cloud-s3.csv`](stage14-multitenant-cloud-s3.csv)
