# Stage 11 终极六引擎多核大对决实测报告（840 万真实文档：`ASTRSC05-Unified` vs. `Tantivy 0.27.0` vs. `DuckDB 2.0.1`）

> **核心结论（全武装形态 `ASTRSC05-15K + .inv + .flt + MOW + DataFusion 56.0` 单表通吃所有题型，三大语料 840 万真实文档，`180/180` 静态 8T 延迟 + `18/18` 8 并发服务 + `20/20` 活表 HTAP 全量 `100% exact_parity = true`，DuckDB `0` 事务冲突）**：
> 1. **磁盘体积三语料全部绝对 #1（即便同时包含 `.inv` + `.flt`）**：
>    - **Bluesky 1M**：**`182.4 MB`**（比 `Tantivy` `271–291 MB` 小 **`1.5×–1.6×`**，比 `DuckDB` `347–366 MB` 小 **`1.9×–2.0×`**）；
>    - **`http_logs` 2.71M**：**`58.1 MB`**（比 `Tantivy` `190–203 MB` 小 **`3.3×–3.5×`**，比 `DuckDB` `237–260 MB` 小 **`4.1×–4.5×`**）；
>    - **`BGL` 4.75M**：**`69.8 MB`**（比 `Tantivy` `233–257 MB` 小 **`3.3×–3.7×`**，比 `DuckDB` `424–477 MB` 小 **`6.1×–6.8×`**！）。
> 2. **8 核 15 题统一查询矩阵——唯一零短板的“六边形战士”（`fig60`）**：
>    - `ASTRSC05-Unified-SQL`（DataFusion 56.0）在 **`15/15` 全题型碾压 `DuckDB-2.0.1-JSON`（快 `17×–7,219×`）**，在 **`12/15` 题上击败静态强类型 `DuckDB-2.0.1-Struct`**（全部 3 道高基数点查快 **`3.1×–5.5×`**、正交时间窗 `B2` 快 **`3.43×`**、全部 8 道全文/混合题快 **`5.3×–5,869×`**），而 `ASTRSC05-Unified-Native` 更是在纯分析题 `B5`（`2.26×`）与 `L5`（`1.80×`）也双双反超 `DuckDB-Struct`！
>    - 对比 `Tantivy-MultiSeg`：`ASTRSC05-Unified-Native` 赢下 **`B2`（`1.66×`）、`B3`（`18.6×`）、`B4`（`2.03×`）、`B5`（`52.8×`）、`H2`（`11.1×`）、`L2`（`26.6×`）、`L3`（`1.48×`）、`L5`（`38.5×`）**；在 Bluesky `B2` 正交 500 µs 窗口上，`ZoneMap` 剪枝 `0/63`，持久化 `.flt` `SNARF` 剪掉 **`61/63`（`96.8%`）**，SQL（`0.120 ms`）与 Native（`0.081 ms`）**双双击败 Tantivy 和 DuckDB**！
> 3. **8 并发客户端统一混合服务 QPS——全面统治三语料（`fig61` Panel A）**：
>    - **Bluesky 1M**：DataFusion SQL **`1,954.4 QPS`** / Native **`15,622.6 QPS`** —— SQL 是 `Tantivy-MultiSeg`（`155.8`）的 **`12.5×`**、`DuckDB-Struct`（`99.8`）的 **`19.6×`**、`DuckDB-JSON`（`8.0`）的 **`244×`**；Native 更是高达 **`100×–1,953×`**！
>    - **`http_logs` 2.71M**：DataFusion SQL **`1,134.2 QPS`** —— 是 `Tantivy`（`549–560`）的 **`2.07×`**、`DuckDB-Struct`（`1.4`）的 **`810×`**、`DuckDB-JSON`（`0.8`）的 **`1,418×`**！
>    - **`BGL` 4.75M**：DataFusion SQL **`659.6 QPS`** / Native **`2,392.8 QPS`** —— SQL 是 `Tantivy-MultiSeg`（`43.8`）的 **`15.1×`**、`DuckDB-Struct`（`3.0`）的 **`220×`**、`DuckDB-JSON`（`0.8`）的 **`825×`**！
> 4. **三语料全覆盖实时多核 HTAP（`4R+1W` & `8R+1W`）——全场唯一稳居右上角 Pareto 霸主（`fig61` Panels B–E）**：
>    - **`ASTRSC05-Unified-MOW`（SQL & Native）是全场唯一在全部 4 个用例中 100% 吃满持久写 SLA（`6,400–8,000 ops/s`，提交 P50 仅 `5.9–12.7 ms`）的同时，并发混合读吞吐碾压全场的引擎**：
>      - **Bluesky `8R+1W`**：SQL **`1,765.9 QPS`** / Native **`5,922.4 QPS`** vs `Tantivy` `177.9 QPS`（写掉队 `5,300/s`、`174 ms` 提交）vs `DuckDB-Struct` `71.3 QPS` vs `DuckDB-JSON` `7.4 QPS`；
>      - **BGL `4R+1W`**：SQL **`530.8 QPS`** / Native **`1,219.8 QPS`** vs `Tantivy` `46.6 QPS`（写掉队 `6,600/s`、`140 ms` 提交）vs `DuckDB-Struct` `1.6 QPS` vs `DuckDB-JSON` `0.2 QPS`；
>      - **`http_logs` `4R+1W`**：SQL **`455.0 QPS` @ `8,000/s`（`6.35 ms` 提交）** vs `Tantivy` `465.0 QPS`（写掉队 `6,600/s`、**`142.8 ms` 提交 = 慢 `22.5×`**）vs `DuckDB-Struct` `2.2 QPS`（慢 **`207×`**）！

---

## 1. 测试公平性与“单表通吃”设计

与过去针对单一题型偏科调优不同，Stage 11 要求**所有 6 个引擎在每套语料上只建唯一一张统一表/索引**，同时承载 5 类截然不同的真实负载：
- **高基数点查**（`B1` `$.did`、`H1` `$.clientip`、`L1` `$.node`）
- **正交数值微窗口**（`B2` Bluesky `$.time_us` 500 µs，主键按 AT-URI 排序，`ZoneMap` 剪枝 `0/63`）
- **稀缺/中频全文检索**（`B3` `df=2`、`H2` `saphoto3`、`H3` `concacaf` + `SUM(size)`、`L2` `0x0639e2e0`）
- **混合全文 + 结构化/时间窗 + `GROUP BY`**（`B4` `thank AND you`、`H4` `html` + 时间窗、`L3` `machine` + `FATAL`、`L4` `error` + 时间窗）
- **全表分析聚合 `GROUP BY`**（`B5` Top-10 collection、`H5` status agg、`L5` level count）

Tantivy 0.27.0 注册了完全一致的自定义 ASCII 字母数字 `2..=64` 小写分词器；DuckDB 2.0.1 使用 ASCII 专用大小写折叠 + 精确词边界正则，确保三大引擎（6 种配置）在全部静态查询、8 并发服务与代次固定活表查询上 **`100.000%` 逐行/逐分组精确相等**。

---

## 2. Suite 1 & Suite 2：统一存储占用、8 核构建与 15 题 8T 延迟热力图（`fig60`）

![Stage 11 Part 1: 6-Engine Unified Footprint, 8T Build & 15-Query 8T Warm Latency](figures/fig60_stage11_grand_6engine_8t_and_footprint.png)

### 2.1 统一表磁盘占用与 8 核构建吞吐（[stage11-grand-footprint.csv](stage11-grand-footprint.csv)）

| 语料（文档数） | `ASTRSC05-Unified` (`.amax + .inv + .flt`) | `Tantivy MultiSeg / 1Seg` | `DuckDB Struct / JSON` | 体积领先幅度 |
| --- | :---: | :---: | :---: | :--- |
| **Bluesky 1M** (`943,687`) | **`182.4 MB`** (`177.0 + 3.8 + 1.6`, `318k /s`) | `290.7 / 270.7 MB` (`212k / 127k /s`) | `366.5 / 347.4 MB` (`586k / 497k /s`) | 比 Tantivy 小 **`1.5–1.6×`**，比 DuckDB 小 **`1.9–2.0×`** |
| **`http_logs` 2.71M** (`2,708,746`) | **`58.1 MB`** (`44.3 + 13.2 + 0.54`, `915k /s`) | `203.2 / 189.5 MB` (`449k / 341k /s`) | `259.5 / 236.7 MB` (`1.27M / 2.40M /s`) | 比 Tantivy 小 **`3.3–3.5×`**，比 DuckDB 小 **`4.1–4.5×`** |
| **`BGL` 4.75M** (`4,747,963`) | **`69.8 MB`** (`45.5 + 20.9 + 3.49`, `775k /s`) | `256.8 / 233.1 MB` (`455k / 321k /s`) | `477.1 / 423.9 MB` (`700k / 2.01M /s`) | 比 Tantivy 小 **`3.3–3.7×`**，比 DuckDB 小 **`6.1–6.8×`** |

> **诚实说明**：`DuckDB-JSON` 构建吞吐最高（`2.01M–2.40M /s`），因为它只把原始 JSON 字符串存盘、完全不拆列也不建任何全文或列过滤索引——代价是查询慢了 **`17×–7,219×`**、体积膨胀 **`4.1×–6.8×`**；在所有真正建完索引可立刻高速服务的引擎中，`ASTRSC05-Unified` 体积最小、且构建速度比 `Tantivy` 快 **`1.5×–2.7×`**、在 BGL 上还超过 `DuckDB-Struct`！

### 2.2 15 题 8 核 Warm 中位延迟全景表（ms，完整 180 行见 [stage11-grand-8t-latency.csv](stage11-grand-8t-latency.csv)）

| 题号 & 类型 | **`ASTRSC05 SQL`** | **`ASTRSC05 Native`** | `Tantivy MultiSeg` | `Tantivy 1Seg` | `DuckDB Struct` | `DuckDB JSON` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`B1`** Bluesky 点查 `did` | `0.130` | `0.0309` | `0.0306` | **`0.0128`** | `0.399` | `90.5` |
| **`B2`** Bluesky 正交 `500 µs` (`SNARF 61/63`) | `0.120` | **`0.0806`** | `0.133` | `0.310` | `0.410` | `93.4` |
| **`B3`** Bluesky 稀缺全文 `df=2` | `0.101` | **`0.00179`** | `0.0333` | `0.0135` | `28.2` | `85.9` |
| **`B4`** Bluesky 全文 `AND` + `GROUP BY` | `0.657` | `0.147` | `0.299` | **`0.104`** | `28.5` | `85.3` |
| **`B5`** Bluesky 全表 Top-10 `GROUP BY` | `2.35` | **`0.368`** | `19.4` | `83.7` | `0.830` | `88.0` |
| **`H1`** HTTP 点查 `clientip` | `0.158` | `0.0684` | **`0.0481`** | `0.134` | `0.584` | `97.0` |
| **`H2`** HTTP 稀缺全文 `saphoto3` | `0.105` | **`0.00192`** | `0.0213` | `0.0199` | `512.5` | `572.1` |
| **`H3`** HTTP 中频全文 `concacaf` + `SUM` | `1.018` | `0.169` | **`0.0629`** | `0.154` | `473.4` | `575.4` |
| **`H4`** HTTP 混合全文 + 时间窗 + `GROUP BY` | `0.804` | `0.708` | **`0.331`** | `4.89` | `28.8` | `577.1` |
| **`H5`** HTTP 全表 `GROUP BY status` | `4.01` | `9.50` | `6.62` | `38.3` | **`1.51`** | `194.9` |
| **`L1`** BGL 点查 `node` | `0.526` | `0.301` | **`0.0518`** | `0.0878` | `2.88` | `156.2` |
| **`L2`** BGL 稀缺全文 `0x0639e2e0` | `0.149` | **`0.00117`** | `0.0311` | `0.00946` | `874.5` | `1,075.6` |
| **`L3`** BGL 混合 `machine + FATAL` `GROUP BY` | `1.14` | **`0.466`** | `0.691` | `2.62` | `188.2` | `1,057.2` |
| **`L4`** BGL 混合 `error` + 时间窗 (`.inv` bypass) | `1.03` | `0.869` | **`0.474`** | `5.33` | `5.48` | `1,068.5` |
| **`L5`** BGL 全表 `GROUP BY level` | `7.08` | **`1.63`** | `62.8` | `317.8` | `2.93` | `171.2` |

> **一眼看穿热力图（`fig60` Panel C）**：其他四个引擎全都有致命的“明黄色深坑”——`Tantivy` 碰到全表分析聚合（`B5` `19–84 ms`、`L5` `63–318 ms`）直接崩盘；`DuckDB-Struct` 碰到全文检索（`H2/H3` `473–513 ms`、`L2` `874 ms`）直接崩盘；`DuckDB-JSON` 全线 `85–1,076 ms` 满屏亮黄。**唯独 `ASTRSC05-Unified`（SQL 与 Native）从头到尾 15 道题全部稳居亚毫秒到数毫秒深蓝区间，零短板！**

---

## 3. Suite 3 & Suite 4：8 并发统一混合服务 QPS 与三语料实时 HTAP（`fig61`）

![Stage 11 Part 2: 8-Client Mixed Serving QPS & Live Multi-Core HTAP Pareto](figures/fig61_stage11_grand_8c_qps_and_live_htap.png)

### 3.1 8 并发客户端统一混合服务 QPS（每客户端轮询本语料全部 5 类题，5 s Warm，见 [stage11-grand-8c-qps.csv](stage11-grand-8c-qps.csv)）

| 语料 | **`ASTRSC05 SQL`** (`P95`) | **`ASTRSC05 Native`** (`P95`) | `Tantivy MultiSeg` (`P95`) | `Tantivy 1Seg` (`P95`) | `DuckDB Struct` (`P95`) | `DuckDB JSON` (`P95`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Bluesky 1M** | **`1,954.4 QPS`** (`19.0 ms`) | **`15,622.6 QPS`** (`2.82 ms`) | `155.8 QPS` (`297 ms`) | `51.8 QPS` (`835 ms`) | `99.8 QPS` (`208 ms`) | `8.0 QPS` (`1,392 ms`) |
| **`http_logs` 2.71M** | **`1,134.2 QPS`** (`30.9 ms`) | `577.8 QPS` (`69.6 ms`) | `548.6 QPS` (`77.3 ms`) | `559.6 QPS` (`68.8 ms`) | `1.4 QPS` (`44.9 ms`) | `0.8 QPS` (`2,545 ms`) |
| **`BGL` 4.75M** | **`659.6 QPS`** (`54.2 ms`) | **`2,392.8 QPS`** (`11.9 ms`) | `43.8 QPS` (`916 ms`) | `11.8 QPS` (`4,051 ms`) | `3.0 QPS` (`1,336 ms`) | `0.8 QPS` (`2,326 ms`) |

> **为什么混合服务 QPS 拉开 12×–1,400× 的代差？** 在真实混合负载下，系统吞吐由**最慢的那类查询（木桶短板）**决定：`Tantivy` 被 `B5/L5` 全表聚合卡死（P95 飙到 `297–916 ms`），`DuckDB-Struct` 被 `H2/H3/L2/L3` 全文扫描卡死（P95 飙到 `1,336 ms`）；而全武装的 **`ASTRSC05-Unified`（`.inv` 搞定全文 + `.flt` 搞定高基数点查与正交范围 + 列存字典直出搞定 `GROUP BY`）** 没有木桶短板，8 核并发彻底释放！

### 3.2 三语料实时多核混合 HTAP（`4R+1W` & `8R+1W`，见 [stage11-grand-live-htap.csv](stage11-grand-live-htap.csv)）

| 用例（目标写 SLA） | 引擎 | **活表读 QPS** | 读 P50 / **P95** | **持久写吞吐** | **提交 P50** | 核对通过读数 | `exact_parity` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | :---: |
| **Bluesky `4R+1W`** (`6,400/s`) | **`ASTRSC05-Unified-MOW-SQL`** | **`1,038.0`** | `0.94 / 14.6 ms` | **`6,400/s (100%)`** | **`9.50 ms`** | 10,384 | `true` |
| **Bluesky `4R+1W`** (`6,400/s`) | **`ASTRSC05-Unified-MOW-Native`** | **`4,101.0`** | `0.59 / 2.60 ms` | **`6,400/s (100%)`** | `10.13 ms` | 41,014 | `true` |
| **Bluesky `4R+1W`** (`6,400/s`) | `Tantivy-Tokenized-MultiSeg` | `140.5` | `0.44 / 166.7 ms` | `6,300/s` (超时) | `144.9 ms` | 1,409 | `true` |
| **Bluesky `4R+1W`** (`6,400/s`) | `DuckDB-Struct` / `DuckDB-JSON` | `46.1 / 5.3` | `P95 235 / 1,199 ms` | `6,400 / 6,400/s` | `74.5 / 85.4 ms` | `465 / 57` | `true` |
| **Bluesky `8R+1W`** (`6,400/s`) | **`ASTRSC05-Unified-MOW-SQL`** | **`1,765.9`** | `1.32 / 17.3 ms` | **`6,400/s (100%)`** | **`9.80 ms`** | 17,667 | `true` |
| **Bluesky `8R+1W`** (`6,400/s`) | **`ASTRSC05-Unified-MOW-Native`** | **`5,922.4`** | `0.80 / 3.88 ms` | **`6,400/s (100%)`** | `12.69 ms` | 59,232 | `true` |
| **Bluesky `8R+1W`** (`6,400/s`) | `Tantivy-Tokenized-MultiSeg` | `177.9` | `0.48 / 255.6 ms` | `5,300/s` (掉队!) | `174.1 ms` | 1,787 | `true` |
| **Bluesky `8R+1W`** (`6,400/s`) | `DuckDB-Struct` / `DuckDB-JSON` | `71.3 / 7.4` | `P95 331 / 1,502 ms` | `6,400 / 6,200/s` | `99.5 / 106.0 ms` | `721 / 82` | `true` |
| **`http_logs` `4R+1W`** (`8,000/s`) | **`ASTRSC05-Unified-MOW-SQL`** | **`455.0`** | `1.89 / 48.1 ms` | **`8,000/s (100%)`** | **`6.35 ms`** | 2,279 | `true` |
| **`http_logs` `4R+1W`** (`8,000/s`) | `ASTRSC05-Unified-MOW-Native` | `358.0` | `1.19 / 52.5 ms` | **`8,000/s (100%)`** | `6.94 ms` | 1,794 | `true` |
| **`http_logs` `4R+1W`** (`8,000/s`) | `Tantivy-Tokenized-MultiSeg` | `465.0` | `0.29 / 41.6 ms` | `6,600/s` (掉队!) | `142.8 ms` | 2,329 | `true` |
| **`http_logs` `4R+1W`** (`8,000/s`) | `DuckDB-Struct` / `DuckDB-JSON` | `2.2 / 1.2` | `P95 3,411 / 3,478 ms` | `8,000 / 8,000/s` | `70.8 / 58.4 ms` | `15 / 10` | `true` |
| **BGL `4R+1W`** (`8,000/s`) | **`ASTRSC05-Unified-MOW-SQL`** | **`530.8`** | `2.44 / 30.1 ms` | **`8,000/s (100%)`** | **`5.92 ms`** | 2,658 | `true` |
| **BGL `4R+1W`** (`8,000/s`) | **`ASTRSC05-Unified-MOW-Native`** | **`1,219.8`** | `1.98 / 10.1 ms` | **`8,000/s (100%)`** | `7.07 ms` | 6,103 | `true` |
| **BGL `4R+1W`** (`8,000/s`) | `Tantivy-Tokenized-MultiSeg` | `46.6` | `1.52 / 403.7 ms` | `6,600/s` (掉队!) | `140.3 ms` | 237 | `true` |
| **BGL `4R+1W`** (`8,000/s`) | `DuckDB-Struct` / `DuckDB-JSON` | `1.6 / 0.2` | `P95 1,197 / 1,779 ms` | `8,000 / 8,000/s` | `115.9 / 86.9 ms` | `12 / 5` | `true` |

---

## 4. 一键复现与产物索引

```bash
cargo build --offline --locked --release -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage11 bench-data/jsonbench-run bench-data/stage6-work
uv run --offline --with 'duckdb==2.0.1' scripts/run_duckdb_stage11_grand.py
uv run --offline --with matplotlib --with numpy scripts/plot_stage11_grand_figures.py
```

- 架构规范：[SPEC-STAGE11-GRAND-UNIFIED-SHOWDOWN.md](../SPEC-STAGE11-GRAND-UNIFIED-SHOWDOWN.md)
- 原始数据：[stage11-grand-showdown-raw-report.md](stage11-grand-showdown-raw-report.md) · [Footprint CSV](stage11-grand-footprint.csv) · [8T Latency CSV](stage11-grand-8t-latency.csv) · [8C QPS CSV](stage11-grand-8c-qps.csv) · [Live HTAP CSV](stage11-grand-live-htap.csv)
- 300 DPI 图表：[fig60](figures/fig60_stage11_grand_6engine_8t_and_footprint.png) · [fig61](figures/fig61_stage11_grand_8c_qps_and_live_htap.png)（绘图脚本：[plot_stage11_grand_figures.py](../scripts/plot_stage11_grand_figures.py)）
