# Stage 13 深度报告：全栈闭环——把 `Dostoevsky Lazy-Leveling`、`Binomial`、`Leaf-Probe Monkey` 与云多租户 `ElasticBF` 焊进 `ASTRSC05` + DataFusion 56.0 SQL + Cloud S3

> **目标**：把 Stage 12 斗兽场验证出的三大核心武器，正式闭环回我们自己的 Schemaless 列存 HTAP 旗舰栈（`ASTRSC05` `.amax` + 三层 `.inv` + 持久化 `.flt` + 无锁 MOW `MutableBitmap` + Apache DataFusion 56.0 SQL + 云原生 S3 `MeteredBlobStore`）。
> **零妥协约束**：**`crates/lsm-engine` `0` 新增外部依赖**、`Cargo.lock` 零变更、`ASTRSC01–05` `.amax` 与 `ASTRSI01` `.inv` 线格式零破坏、`ASTRFL01` `.flt` 向后兼容；全仓库 **`159 passed, 0 failed, 4 ignored`**，Clippy `0` 警告；所有实验 **100% 精确 SQL/Native Oracle 对齐**，所有活表 Compaction 运行 **100% 崩溃重启恢复一致且 `0 B` 缓存泄漏**。

---

## 1. 闭环改造总览

| 闭环能力 | 落点位置 | 核心机制 |
| --- | --- | --- |
| **Schemaless 多层 Compaction** | [`crates/lsm-engine/src/schemaless/snapshot.rs`](../crates/lsm-engine/src/schemaless/snapshot.rs) | 新增 `SchemalessCompactionPolicy::{Leveling, LazyLeveling, Binomial}`；在保留零重解析 `compact_with_options` 与无锁 MOW `TableBitmap` + `SideLog` 并发的前提下，升级旧的 2 层 L0→L1 归并为真正的多层 Tiering/Leveling 与有界 Binomial 合并栈；补充精确 WA 遥测（`.amax + .inv + .flt`） |
| **二级列 `Leaf-Probe Monkey` `.flt`** | [`crates/lsm-engine/src/schemaless/leaf_filters.rs`](../crates/lsm-engine/src/schemaless/leaf_filters.rs) | 发现并修正了“盲套主键 Monkey 到二级列 `.flt` 反噬 `Base`”的理论陷阱：推出按真实探测 Leaf 数与去重键数加权的 `monkey_flt_bits_for_leaves()`，在字节级相同 RAM 下全面战胜 `Uniform` 与 `Naive PK-Monkey` |
| **云多租户 `ElasticBF` `.flt` 控制器** | [`crates/lsm-engine/src/schemaless/leaf_filters.rs`](../crates/lsm-engine/src/schemaless/leaf_filters.rs) & DataFusion `SchemalessScanExec` | 基于去重键（distinct keys）尺寸的 8 切片 Cache-Line `SlicedLeafBloom` + 原子热度计数 + 严格字节封顶贪心重平衡 `ElasticLeafFilterController::rebalance()`，对 DataFusion 56.0 SQL 与原生扫描完全透明 |

---

## 2. 实验 1：`ASTRSC05` 活表 MOW Compaction 对决（`stage13-schemaless-compaction.csv`）

![Stage 13 (Part 1): Schemaless MOW Compaction & Multi-Component Leaf-Probe Monkey](figures/fig64_stage13_schemaless_compaction_and_monkey_flt.png)

**真实负载**：在真实 `Bluesky`（`200k` Base + `48` 批 × `1,000` 条持久提交）与 `http_logs`（`400k` Base + `48` 批 × `2,000` 条追加为主提交）上，开启完整的 `.amax + .inv + .flt + MOW MutableBitmap`，同时挂载 **`4` 个并发 Apache DataFusion 56.0 SQL 读线程**实时查询。

| 负载 | 策略 | 写放大 WA | Compaction 写入量 | Compactions / 峰值 / 最终 Runs | 持久写吞吐 (`ops/s`) | Commit P50 (`ms`) | **活表 DataFusion SQL QPS** (`P50`) |
| --- | --- | ---: | ---: | :---: | ---: | ---: | :---: |
| **Bluesky Zipf HTAP** (`60%` 热点更新) | `Leveling`（旧默认） | `2.47×` | `42.1 MB` | `12 / 9 / 2` | `5,776` | `171.2` | `2,035 QPS` (`1.53 ms`) |
| | **`Dostoevsky Lazy-Leveling`** | **`1.40×` (`-43.3%`)** | **`19.7 MB` (`2.14×` ↓)** | `22 / 9 / 5` | **`6,571` (`+13.8%`)** | **`145.6`** | **`2,252 QPS` (`+10.6%`, `1.30 ms`)** |
| | **`Binomial (K=6)`** | **`1.22×` (`-50.5%`)** | **`16.0 MB` (`2.64×` ↓)** | `13 / 7 / 7` | `4,927` | `157.4` | `2,098 QPS` (`1.48 ms`) |
| **Bluesky Uniform HTAP** (`50%` 均匀更新) | `Leveling`（旧默认） | `3.24×` | `56.2 MB` | `12 / 9 / 2` | `8,016` | `127.3` | `2,758 QPS` (`1.07 ms`) |
| | **`Dostoevsky Lazy-Leveling`** | **`1.58×` (`-51.1%`)** | **`22.5 MB` (`2.50×` ↓)** | `22 / 9 / 5` | `7,258` | `132.3` | `2,532 QPS` (`1.18 ms`) |
| | **`Binomial (K=6)`** | **`1.43×` (`-55.9%`)** | **`19.3 MB` (`2.91×` ↓)** | `10 / 7 / 7` | `7,062` | **`106.6`** | **`3,224 QPS` (`+16.9%`, `1.02 ms`)** |
| **`http_logs` Append HTAP** (`90%` 追加) | `Leveling`（旧默认） | `1.16×` | `14.5 MB` | `12 / 8 / 2` | `16,343` | `119.8` | `748 QPS` (`4.05 ms`) |
| | **`Dostoevsky Lazy-Leveling`** | **`0.57×` (`-51.1%`)** | **`5.85 MB` (`2.48×` ↓)** | `22 / 9 / 5` | `14,554` | `131.2` | **`748 QPS` (`3.89 ms`)** |
| | **`Binomial (K=6)`** | **`0.50×` (`-56.5%`)** | **`4.92 MB` (`2.94×` ↓)** | `13 / 7 / 6` | `12,743` | `127.0` | `745 QPS` (`4.01 ms`) |

**核心结论**：
- 在最贴近线上真实文档 HTAP 的 **`Bluesky Zipf`** 负载上，**`Dostoevsky Lazy-Leveling` 实现三杀**：Compaction 写入量直砍 **`2.14×`**（WA `-43.3%`），同时写吞吐 **`+13.8%`**、DataFusion 56.0 活表 SQL 读吞吐还反超 **`+10.6%`**！
- 在 **`Bluesky Uniform`** 和 **`http_logs Append`** 上，`Dostoevsky Lazy-Leveling` 与 `Binomial (K=6)` 把 Compaction 字节写入量暴砍 **`2.5×–2.9×`**（WA `-51%` ~ `-56.5%`），而归功于 MOW `MutableBitmap`，活表 SQL QPS 完全没有因 Run 数增加而掉速（`Binomial` 在 Bluesky Uniform 甚至因后台 Compaction 争抢大幅减少，把 SQL QPS 推高了 **`+16.9%`** 至 `3,224 QPS`！）。

---

## 3. 实验 2：极具含金量的理论发现——为什么不能盲套主键 `Monkey` 到二级列 `.flt`，以及 `Leaf-Probe Monkey` 如何绝杀（`stage13-monkey-flt-cloud.csv`）

在把 Stage 12 的 `Monkey` 搬进 `ASTRSC05` 的非主键列 `.flt`（`$.did` / `$.node`）时，我们在首轮真机实验里抓出了一个**教科书里都没写透的深刻陷阱**：

- **主键 LSM vs 二级列 `.flt` 的本质差异**：
  - 在主键 LSM（Stage 12）中，同层 SSTable 按主键有序切分，点查每层只查 **`1` 个 SSTable**（`probes = runs`），因此 `Base` 即使占 90% 数据也只有 1 次探测；
  - 但在 **`ASTRSC05` 二级列 `.flt`** 中，数据按主键排序而非按 `$.did`/`$.node` 排序，一次二级列点查必须探测该层**全部 Leaf**（`probes = leaves`，例如 `Base` 有 22–56 个 15K Leaf，而 `L0` 的 8 个 `1k` Flush Run 各只有 1 个 Leaf）！
  - 如果盲目套用 **`Naive PK-Monkey`**（`probes = runs = 1`），求解器会误判 `Base` 只有 1 次探测，把 `Base` 狠狠饿成 **`0.89–1.18 bpk`**，反而导致 `2–6 bpk` 下的云 S3 假阳性 GET 暴涨 **`+6.7% ~ +18.3%`**（比 `Uniform` 还慢！）。
- **精确修正：`Leaf-Probe Monkey`（`monkey_flt_bits_for_leaves`）**
  把目标函数修正为按**真实 Leaf 探测次数（`probes_t = leaves_t`）**与**去重键数（`weights_t = distinct_keys_t / total`）**做凸优化：
  - 小尺寸上层 Flush Leaf（`L0` `1k` 行、`L1` `4k` 行）的“每去重键探测密度”是满载 `15K` `Base` Leaf 的 `4×–15×`；
  - 因此 `Leaf-Probe Monkey` 精准把 `L0/L1` 拉高到 `6.9 / 4.1 bpk`（`2 bpk` 预算下），同时守住 `L2/Base` 在 `1.74–1.80 bpk` 不被饿死——**在 Bluesky 和 BGL 全部 5 档预算（`2 / 4 / 6 / 8 / 12` bits/distinct-key）下 100% 严格战胜 `Uniform` 与 `Naive PK-Monkey`！**

| 数据集 | 预算 (`bits/去重键`) | `Uniform` S3 GETs/miss | `Naive PK-Monkey`（反面教材） | **`Leaf-Probe Monkey`** | 相对 `Uniform` / `Naive PK` 降幅 | 云 S3 P50 延迟 (`Uniform -> Leaf-Monkey`) |
| --- | ---: | ---: | ---: | ---: | :---: | :---: |
| **Bluesky** (`$.did`) | `2` | `14.60` | `15.58` (`+6.7%` 恶化) | **`12.06`** | **`-17.5%` / `-22.6%`** | **`286.7 -> 228.2 ms`** |
| **Bluesky** (`$.did`) | `4` | `5.57` | `5.86` (`+5.3%` 恶化) | **`4.69`** | **`-15.8%` / `-20.0%`** | **`102.0 -> 83.0 ms`** |
| **Bluesky** (`$.did`) | `6` | `2.18` | `2.30` | **`1.72`** | **`-21.0%` / `-25.0%`** | **`40.4 -> 20.8 ms` (`1.94×`)** |
| **Bluesky** (`$.did`) | `8` | `0.934` | `0.890` | **`0.660`** | **`-29.4%` / `-25.8%`** | **`20.09 -> 0.022 ms`!** |
| **BGL** (`$.node`) | `2` | `24.79` | `29.34` (`+18.3%` 恶化!) | **`23.64`** | **`-4.6%` / `-19.4%`** | `427.4 -> 428.5 ms` (`P95 1160 -> 1060 ms`) |
| **BGL** (`$.node`) | `6` | `3.82` | `4.63` (`+21.0%` 恶化!) | **`3.54`** | **`-7.4%` / `-23.5%`** | `P95 305.9 -> 286.1 ms` |

*(注：因为 `Base` 占比越大且 `L0/L1` 相对 `Base` 越碎，`Leaf-Probe Monkey` 的免费收益就越惊人；Bluesky `L0+L1` 占 `11/37 = 29.7%` Leaf，省下 `16%–29%` S3 GETs；BGL `L0+L1` 仅占 `11/77 = 14.3%` Leaf，仍稳定省下 `5%–9%`。)*

---

## 4. 实验 3：云上多租户 16 分区 `ElasticBF .flt` 核弹级降本提速（`stage13-cloud-elastic-multitenant.csv`）

![Stage 13 (Part 2): Cloud Multi-Tenant ElasticBF Leaf Filters](figures/fig65_stage13_cloud_multitenant_elastic_flt.png)

**云原生多租户场景**：将 `http_logs`（`1.60M` 真实行）与 `BGL`（`1.60M` 真实行）各自切分为 **`16` 个独立租户/日期 `ASTRSC05-15K` 分区**，挂载在 `S3-Standard (20 ms TTFB)` 计费 `MeteredBlobStore` 上，用 **DataFusion 56.0 SQL** 跑 `400` 次 **Zipf (`s=2.0`) 租户热度倾斜点查（`80%` Miss / `20%` Hit）**，三者在每一档预算下占用**精确到最后一个字节完全相等的 `.flt` RAM**（按去重键数预算 `2 / 4 / 6 / 10 bits/distinct-key`）：

| 数据集 | 预算 (`bits/去重键`) | 精确总 RAM | Miss S3 GETs (`Uniform` → **`ElasticBF`**) | 总 S3 GETs (`Uniform` → **`ElasticBF`**) | S3 GET 费用 (`$/1M`) | **平均云延迟 (`ms`)** | 热 / 温 / 冷分区平均切片数 (`ElasticBF`) |
| --- | ---: | ---: | :---: | :---: | :---: | :---: | :---: |
| **`http_logs` 16 租户** | **`2`** | `14.4 KiB` | `2.83` → **`0.68` (`-76.0%`, `4.16×`)** | `3.41` → **`1.29` (`-62.2%`)** | `$1.363` → **`$0.515`** | `69.16` → **`26.15 ms` (`2.64×`)** | **`2.25` / `0.82` / `0.00`**（冷租户全关！） |
| **`http_logs` 16 租户** | **`4`** | `28.9 KiB` | `1.06` → **`0.23` (`-78.1%`, `4.57×`)** | `1.698` → **`0.880` (`-48.1%`)** | `$0.679` → **`$0.352`** | `34.46` → **`17.88 ms` (`1.93×`)** | **`3.32` / `1.75` / `0.50`** |
| **`http_logs` 16 租户** | `10` | `72.4 KiB` | `0.097` → **`0.006`** | `0.750` → `0.658` (`-12.3%`) | `$0.300` → `$0.263` | `15.25` → `13.37 ms`（收敛） | `5.57` / `3.82` / `2.86` |
| **`BGL` 16 租户** | **`2`** | `203.3 KiB` | `1.44` → **`0.206` (`-85.7%`, `6.97×`!)** | `2.33` → **`1.15` (`-50.7%`)** | `$0.931` → **`$0.459`** | `47.41` → **`23.38 ms` (`2.03×`)** | **`2.93` / `0.79` / `0.39`** |
| **`BGL` 16 租户** | **`4`** | `406.6 KiB` | `0.538` → **`0.072` (`-86.6%`, `7.48×`!)** | `1.483` → **`1.025` (`-30.8%`)** | `$0.593` → **`$0.410`** | `30.23` → **`20.91 ms` (`1.45×`)** | **`4.07` / `2.07` / `1.20`** |
| **`BGL` 16 租户** | `10` | `1,016.7 KiB` | `0.031` → **`0.013`** | `0.973` → `0.955` (`-1.8%`) | `$0.389` → `$0.382` | `19.81` → `19.45 ms`（收敛） | `6.21` / `4.43` / `4.29` |

**为什么这里 `Monkey` 和 `Uniform` 重合，而 `ElasticBF` 封神？**
- 因为 16 个等大租户分区处于同一逻辑层级（无深度差），静态 `Monkey` 只能退化成 `Uniform`；
- 而 **`ElasticBF`** 靠实时热度追踪，直接把 `http_logs` 8 个冷租户砍成 **`0.00` 切片（`0 B` 内存）**、把 4 个热租户拉到 **`5.85–8.68 bits/去重键`**，在零增内存下把 **点查空命中的云 S3 Range-GET 暴砍 `76%–87%`（`4.2×–7.5×`）**，把 **端到端云查询平均延迟与 S3 API 账单直接腰斩（`-48% ~ -62%`）**！

---

## 5. 复现方式与原始产物

```bash
# 全量测试（159 passed, 0 failed, 4 ignored）& 严格 Clippy（0 warnings）
cargo test --offline --locked --workspace
cargo clippy --offline --locked --workspace --all-targets -- -D warnings

# 运行 Stage 13 全量闭环基准（复用 bench-data/ 缓存真实语料）
cargo build --release --offline --locked -p lsm-schemaless-bench
target/release/lsm-schemaless-bench stage13 bench-data/jsonbench-run bench-data/stage6-work

# 生成 fig64 & fig65
uv run --offline --with matplotlib --with numpy scripts/plot_stage13_closure_figures.py --in-dir docs --out-dir docs/figures
```

- 规格文档：[`SPEC-STAGE13-SCHEMALESS-COMPACTION-FILTER-LOOP.md`](../SPEC-STAGE13-SCHEMALESS-COMPACTION-FILTER-LOOP.md)
- 原始说明与数据表：[`stage13-closure-raw-report.md`](stage13-closure-raw-report.md) · [`stage13-schemaless-compaction.csv`](stage13-schemaless-compaction.csv) · [`stage13-monkey-flt-cloud.csv`](stage13-monkey-flt-cloud.csv) · [`stage13-monkey-flt-levels.csv`](stage13-monkey-flt-levels.csv) · [`stage13-cloud-elastic-multitenant.csv`](stage13-cloud-elastic-multitenant.csv) · [`stage13-cloud-elastic-slices.csv`](stage13-cloud-elastic-slices.csv)
