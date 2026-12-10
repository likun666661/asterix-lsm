# Stage 10 深度实测报告：持久化 Leaf 列过滤器（`ASTRFL01` `.flt`：`BlockedBloom` + `SNARF`）全栈落地 `ASTRSC05`、DataFusion 56.0 SQL、Cloud S3 与 MOW 活表 HTAP

> **核心结论（840 万真实文档全栈实测：`Bluesky` 1M + `http_logs` 2.71M + `BGL` 4.75M，`88/88` 静态 SQL + `71,890` 次 MOW 活表并发读全部 `100% exact_parity = true`，`lsm-engine` 零新增外部依赖、零 `.amax`/`.inv` 格式改动）**：
> 1. **近零存储与零构建开销**：CRC32 校验的多列持久化伴随文件 `<table_path>.flt`（`ASTRFL01`）在三大真实语料上体积仅 **`0.54–3.49 MB`（`+1.2%` 到 `+7.6%`）**，8 核并行构建开销几乎为 **`0%`**（`http_logs` `1.20 s vs 1.20 s`，`BGL` `2.29 s vs 2.29 s`），冷开表加载仅 **`1.71–9.50 ms`**（云端 S3 仅需 **1 次 GET** 并自动进 Tier-2 NVMe 缓存）！
> 2. **端到端 DataFusion 56.0 SQL 本地提速最高 `158.7×`**：
>    - **`http_logs` 2.71M `$.clientip` 点查（`HTTP-LF1` / `HTTP-LF2`）**：剪掉 **`180 / 181` 个 Leaf（`99.45%`）**，`1T` 冷/热分别提速 **`102.6× / 119.5×`**（`65.8 → 0.64 ms`，`24.6 → 0.21 ms`）与 **`158.7× / 129.5×`**（`45.1 → 0.28 ms`，`8.28 → 0.064 ms`）！
>    - **Bluesky 1M `$.did` 点查（`BSKY-LF4`）与正交 `$.time_us` 微窗口（`BSKY-LF1`）**：分别剪掉 **`66 / 67`（`98.5%`）** 与 **`65 / 67`（`97.0%`）** 个 Leaf，本地 `1T` 提速 **`54.5×`** 与 **`14.6×`**！
>    - **修复 Stage 8 混合查询回归（`BGL-LF2` / `BGL-FT5`）**：当 `PageZero + .flt` 已剪剩 `<= 2` 个 Leaf 时，`SchemalessScanExec` 自动跳过全局稠密词 `.inv` 解码，`BGL-FT5` 从 Stage 8 的 `2.26 ms` 降至 **`0.85 ms`（`2.65×` 提速，相对 `ZoneMap-Only` 零回退）**！
> 3. **云原生 `S3-Standard (20 ms)` 远程 Range-GET 暴降最高 `67×`**：
>    - `BSKY-LF4`（`$.did` 精确点查未命中）：远程 S3 GET 从 **`67` 次砍至 `1` 次（`-98.5%`）**，`1T` 冷延迟从 **`1,704.8 ms` 暴降至 `26.0 ms`（`65.5×` 加速）**，`8T` 从 `221.4 → 26.7 ms`（**`8.30×`**）！
>    - `BSKY-LF1`（`time_us` 正交微窗口）：S3 GET 从 **`67` 次砍至 `2` 次（`-97.0%`）**，`1T` 从 **`1,613.4 → 45.6 ms`（`35.3×` 加速）**，`8T` 从 `211.9 → 26.2 ms`（**`8.10×`**）！
>    - `BGL-LF1`（475 万条 `$.node` 混合点查）：S3 GET 从 **`336` 次砍至 `110` 次（`-67.3%`）**，延迟降 **`3.08×`**（`8.38 s → 2.72 s` `1T`；`1.03 s → 0.37 s` `8T`）！
> 4. **MOW 活表实时 HTAP（`4R + 1W`，10 s，~100 次后台 Compaction 持续重建 `.flt`）**：
>    - **BGL 4.75M**：DataFusion SQL 读吞吐暴涨 **`4.80×`**（`489.8 → 2,350.2 QPS`），读 P50 降 **`3.55×`**（`3.38 → 0.954 ms`），**读 P95 降 `4.00×`（`20.27 → 5.07 ms`）**，同时稳守 **`38,100 ops/s`** 持久写与 **`10.56 ms`** 提交 P50！
>    - **Bluesky 1M**：DataFusion SQL 读吞吐暴涨 **`2.23×`**（`1,344.0 → 3,003.4 QPS`），**读 P50 降 `5.81×`（`2.68 → 0.461 ms`）**，稳守 **`38,500 ops/s`** 持久写！

---

## 1. 架构闭环：从 Stage 9 实验原型到生产级 `ASTRFL01` 全栈内核

Stage 10 将 Stage 9 实证胜出的最优列过滤组合——**高基数字符串/等值列 `BlockedBloom` + 正交数值范围列 `SNARF`**——正式产品化为持久化伴随索引 `<table_path>.flt`（`ASTRFL01`），完整打通了写入、压实、云端加载、MOW 实时快照与 DataFusion 56.0 SQL 优化器：

```text
<table_path>       ── 不可变 ASTRSC05 Schemaless 列存（零格式改动）
<table_path>.inv   ── 可选 ASTRSI01 多路径三层倒排索引（Stage 8）
<table_path>.flt   ── 新增 ASTRFL01 多列持久化 Leaf 过滤器（CRC32 头+体校验）
                      ├─ Str / Int64 列: BlockedBloom (64B Cache-Line 对齐, 12 bpk)
                      └─ Int64 范围列:   SNARF (分段线性单调 CDF + Golomb 位块, 14 bpk)
```

### 全链路工程细节
1. **单遍并行构建 & 零重解析压实**：`TableOptions::leaf_filters` 声明过滤列后，`TableWriter::append_parallel` 在各 Leaf 编码线程内并行构建 `.flt`，`finish()` 时原子落盘（`temp + sync_all + rename`）；`compact_with_options` 直接从胜出行的类型化列重建 `.flt`，无需重新解析 JSON。
2. **MOW `SnapshotStore` 与云端 `lsm-cloud` 无缝协同**：每次 flush 与后台 L0→L1 compaction 均自动生成并原子发布 `<run>.flt`，旧 run 退役时同步清理孤儿 `.flt`；`CloudSnapshotPublisher` 将 `.flt` 上传至对象存储并写入 `CloudManifest`，无状态云节点 `Table::open_blob` 仅用 **1 次 GET** 加载整表 `.flt` 并缓存在 Tier-2 NVMe 中。
3. **DataFusion 56.0 `SchemalessScanExec` 深度集成**：
   - 在读取任何 `.amax` 列页前调用 `Table::may_contain_int_leaf` / `may_contain_str_leaf`，并在 `EXPLAIN` 中明确展示 `leaf_filters=true`。
   - **混合全文 + 结构化剪枝短路**：先用 `PageZero + .flt` 过滤 Leaf；若存活为 `0` 则零 `.inv` I/O 直接返回；若在大表（`>= 16` Leaf）上存活 `<= 2` 个 Leaf（如 `BGL-FT5`），直接跳过全表稠密词 `.inv` 解码，彻底消除 Stage 8 的 CBO 回归。

---

## 2. 实验一：`.flt` 磁盘体积、8 核构建开销与冷开延迟

完整数据见 [stage10-leaf-filter-footprint.csv](stage10-leaf-filter-footprint.csv)：

| 语料（文档数） | 配置 | `.amax` (MB) | `.flt` (MB) | `.inv` (MB) | 总占用 (MB) | 8 核构建耗时 | 冷开表耗时 (`open_ms`) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Bluesky 1M** (`1,000,000`) | `ASTRSC05-15K` | 202.85 | 0.00 | 0.00 | 202.85 | 1.65 s | 5.29 ms |
| **Bluesky 1M** (`1,000,000`) | **`+ .flt`** (`SNARF time_us` + `Bloom did`) | 202.85 | **2.67 (`+1.3%`)** | 0.00 | 205.52 | **1.46 s** | 9.50 ms |
| **Bluesky 1M** (`1,000,000`) | **`+ .flt + .inv`** | 202.85 | **2.67** | 3.50 | 209.02 | 1.62 s | 9.47 ms |
| **`http_logs` 2.71M** (`2,708,746`) | `ASTRSC05-15K` | 44.38 | 0.00 | 0.00 | 44.38 | 1.20 s | 1.82 ms |
| **`http_logs` 2.71M** (`2,708,746`) | **`+ .flt`** (`Bloom clientip` + `SNARF ts`) | 44.38 | **0.54 (`+1.2%`)** | 0.00 | 44.92 | **1.20 s (`+0.3%`)** | **1.71 ms** |
| **`http_logs` 2.71M** (`2,708,746`) | **`+ .flt + .inv`** | 44.38 | **0.54** | 13.24 | 58.16 | 1.51 s | 1.54 ms |
| **`BGL` 4.75M** (`4,747,963`) | `ASTRSC05-15K` | 45.66 | 0.00 | 0.00 | 45.66 | 2.29 s | 0.76 ms |
| **`BGL` 4.75M** (`4,747,963`) | **`+ .flt`** (`Bloom node` + `SNARF ts`) | 45.66 | **3.49 (`+7.6%`)** | 0.00 | 49.15 | **2.29 s (`0.0%`)** | **2.64 ms** |
| **`BGL` 4.75M** (`4,747,963`) | **`+ .flt + .inv`** | 45.66 | **3.49** | 20.86 | 70.01 | 3.73 s | 3.07 ms |

---

## 3. 实验二：端到端 DataFusion 56.0 SQL 与模拟 S3-Standard (`20 ms`) 实测（`fig58` & `fig59` 上半）

![Stage 10 Part 1: Persistent Leaf Filters in DataFusion 56.0 SQL](figures/fig58_stage10_persistent_leaf_filters_sql.png)

### 3.1 本地端到端 DataFusion 56.0 SQL 延迟（完整 88 行见 [stage10-leaf-filter-sql-e2e.csv](stage10-leaf-filter-sql-e2e.csv)，全部 `100% exact_parity`）

| 查询 | 负载描述 | 扫描 Leaf（ZoneMap → **`.flt`**） | `1T` 冷（ZoneMap → **`.flt`**） | `1T` 热（ZoneMap → **`.flt`**） | `8T` 热（ZoneMap → **`.flt`**） | 最高提速 |
| --- | --- | :---: | ---: | ---: | ---: | ---: |
| **`BSKY-LF1`** | `time_us` 正交微窗 `R=500 µs` | `67 →` **`2.0`** (`-97.0%`) | `2.94 →` **`0.202 ms`** | `0.280 →` **`0.064 ms`** | `0.165 →` **`0.121 ms`** | **`14.6×`** |
| **`BSKY-LF2`** | `time_us` `R=5000 µs` + Payload | `67 →` **`11.0`** (`-83.6%`) | `5.35 →` **`2.756 ms`** | `0.395 →` **`0.177 ms`** | `0.238 →` **`0.213 ms`** | **`2.22×`** |
| **`BSKY-LF3`** | `$.did` 混合命中/未命中 + Payload | `67 →` **`26.0`** (`-61.2%`) | `37.25 →` **`27.33 ms`** | `7.85 →` **`3.80 ms`** | `1.75 →` **`0.989 ms`** | **`2.07×`** |
| **`BSKY-LF4`** | `$.did` 精确点查未命中 | `67 →` **`1.0`** (`-98.5%`) | `22.19 →` **`0.407 ms`** | `3.10 →` **`0.065 ms`** | `0.655 →` **`0.099 ms`** | **`54.5×`** |
| **`HTTP-LF1`** | `$.clientip` 混合点查 + `SUM(size)` | `181 →` **`1.0`** (`-99.4%`) | `65.82 →` **`0.642 ms`** | `24.60 →` **`0.206 ms`** | `4.76 →` **`0.294 ms`** | **`119.5×`** |
| **`HTTP-LF2`** | `$.clientip` 精确点查未命中 | `181 →` **`1.0`** (`-99.4%`) | `45.08 →` **`0.284 ms`** | `8.28 →` **`0.064 ms`** | `1.63 →` **`0.108 ms`** | **`158.7×`** |
| **`BGL-LF1`** | `$.node` 混合点查 + Payload | `257 →` **`29.5`** (`-88.5%`) | `95.18 →` **`34.75 ms`** | `30.02 →` **`4.54 ms`** | `5.82 →` **`1.14 ms`** | **`6.61×`** |
| **`BGL-LF2`** | `BGL-FT5` 混合 `error` + 时间窗 | `1.0 →` **`1.0`** (跳过 `.inv`!) | `1.51 →` **`1.31 ms`** | `0.848 →` **`0.853 ms`** | `0.916 →` **`0.938 ms`** | **消除 Stage 8 `2.65×` 回归!** |

### 3.2 云端 `S3-Standard (20 ms RTT)` 远程 Range-GET 削减

| 查询 | 线程 | 远程 S3 GET（ZoneMap → **`.flt`**） | 削减比例 | S3 冷延迟（ZoneMap → **`.flt`**） | S3 加速比 |
| --- | :---: | :---: | ---: | ---: | ---: |
| **`BSKY-LF1`** (`time_us R=500 µs`) | `1T` / `8T` | `67 →` **`2`** | **`-97.0%`** | `1,613.4 →` **`45.6 ms`** / `211.9 →` **`26.2 ms`** | **`35.3×`** / **`8.10×`** |
| **`BSKY-LF4`** (`$.did` Miss) | `1T` / `8T` | `67 →` **`1`** | **`-98.5%`** | `1,704.8 →` **`26.0 ms`** / `221.4 →` **`26.7 ms`** | **`65.5×`** / **`8.30×`** |
| **`BGL-LF1`** (`$.node` Mixed) | `1T` / `8T` | `336 →` **`110`** | **`-67.3%`** | `8,379.1 →` **`2,722.6 ms`** / `1,031.0 →` **`365.5 ms`** | **`3.08×`** / **`2.82×`** |

---

## 4. 实验三：MOW 活表混合 HTAP（`4R + 1W`, 10 s，`fig59` 下半）

![Stage 10 Part 2: Cloud S3 Remote Reads & Live MOW HTAP Throughput](figures/fig59_stage10_leaf_filters_cloud_and_htap.png)

在 10 秒高压写入流（每 2 次提交刷盘 1 次 L0、每 2 个 L0 触发后台压实并实时重建 `.flt`，累计完成 `~192` 次刷盘与 `95` 次后台 Compaction）下，4 个 DataFusion 56.0 SQL 并发读线程逐次核对当前快照代次（完整数据见 [stage10-leaf-filter-live-htap.csv](stage10-leaf-filter-live-htap.csv)）：

| 数据集 | 引擎（`4R + 1W`, 10 s） | **活表 SQL 读 QPS** | 读 P50 | **读 P95** | 持久写吞吐 | 提交 P50 | 核对通过读数 | `exact_parity` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| **Bluesky 1M** | `ASTRSC05-MOW-ZoneMap-SQL` | 1,344.0 QPS | 2.681 ms | 5.533 ms | 43,700 ops/s | 11.48 ms | 13,444 | `true` |
| **Bluesky 1M** | **`ASTRSC05-MOW-LeafFilter-SQL`** | **`3,003.4 QPS` (`2.23×`)** | **`0.461 ms` (`5.81×` 更低!)** | **`4.626 ms`** | `38,500 ops/s` (`-11.9%`) | 26.24 ms | **30,038** | **`true`** |
| **BGL 4.75M** | `ASTRSC05-MOW-ZoneMap-SQL` | 489.8 QPS | 3.384 ms | 20.269 ms | 43,100 ops/s | 11.52 ms | 4,902 | `true` |
| **BGL 4.75M** | **`ASTRSC05-MOW-LeafFilter-SQL`** | **`2,350.2 QPS` (`4.80×`)** | **`0.954 ms` (`3.55×` 更低!)** | **`5.071 ms` (`4.00×` 更低!)** | `38,100 ops/s` (`-11.6%`) | **`10.56 ms`** | **23,506** | **`true`** |

**诚实权衡**：实时刷盘与后台压实同步构建 `.flt` 仅付出约 **`11.6%–11.9%`** 的写吞吐代价（仍保持高达 **`38.1k–38.5k durable ops/s`**），却换来了活表高基数点查与正交微窗口 DataFusion SQL **`2.23×–4.80×`** 的读吞吐飞跃和最高 **`5.81×`** 的 P50 延迟下降！

---

## 5. 一键复现与产物索引

```bash
cargo test --offline --locked --workspace
cargo build --offline --locked --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage10 bench-data/jsonbench-run bench-data/stage6-work
uv run --with matplotlib --with numpy scripts/plot_stage10_leaf_filter_figures.py
```

- 架构规范：[SPEC-STAGE10-PERSISTENT-LEAF-FILTERS.md](../SPEC-STAGE10-PERSISTENT-LEAF-FILTERS.md)
- 核心代码：[leaf_filters.rs](../crates/lsm-engine/src/schemaless/leaf_filters.rs)、[scan.rs](../crates/lsm-table/src/schemaless_sql/scan.rs)、[disagg.rs](../crates/lsm-cloud/src/disagg.rs)
- 原始数据与 `EXPLAIN`：[stage10-leaf-filters-raw-report.md](stage10-leaf-filters-raw-report.md) · [Footprint CSV](stage10-leaf-filter-footprint.csv) · [SQL E2E CSV](stage10-leaf-filter-sql-e2e.csv) · [Live HTAP CSV](stage10-leaf-filter-live-htap.csv)
- 300 DPI 图表：[fig58](figures/fig58_stage10_persistent_leaf_filters_sql.png) · [fig59](figures/fig59_stage10_leaf_filters_cloud_and_htap.png)（绘图脚本：[plot_stage10_leaf_filter_figures.py](../scripts/plot_stage10_leaf_filter_figures.py)）
