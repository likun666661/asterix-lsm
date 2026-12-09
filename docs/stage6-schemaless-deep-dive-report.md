# Stage 6 深度实证报告：无模式列存 LSM 格式（Schemaless Columnar AMAX）——复现 Alkowaileet & Carey (PVLDB 2022)

> **对应论文**：Wail Y. Alkowaileet & Michael J. Carey, *"Columnar Formats for Schemaless LSM-based Document Stores"*, *PVLDB*, Vol. 15, No. 10, pp. 2085–2097, 2022（[PDF](https://www.vldb.org/pvldb/vol15/p2085-alkowaileet.pdf)）  
> **设计规格**：[SPEC-STAGE6-SCHEMALESS.md](../SPEC-STAGE6-SCHEMALESS.md)  
> **原始数据**：[stage6-schemaless-raw-report.md](stage6-schemaless-raw-report.md) · [Footprint CSV](stage6-schemaless-footprint.csv) · [Queries CSV](stage6-schemaless-queries.csv) · [Ablation CSV](stage6-schemaless-ablation.csv) · [Schema CSV](stage6-schemaless-schema.csv)

---

## 1. 为什么在 Fixed-Schema PAX 之后还要做 Schemaless Columnar？

在 Stage 2.6 与 Stage 4.6 中，我们通过 **Fixed-Schema PAX LZ4 (`ASTRPX02`)** 已经把预声明的热字段（`did`、`collection`、`time_us`）的扫描速度拉到了与 DuckDB 同量级；但只要查询落到**未提前声明的动态 JSON 深层路径**（例如 Stage 2.6 里至今仍未彻底攻克的 `JQ6-json`：`$.commit.record.text`，或者数组字段 `langs[]`、二级嵌套数组 `facets[].features[].$type`、真实多态字段 `subject`），FixedPAX 就不得不退回流式扫描 `227.9 MB` 整列 `raw_json` 并做逐行 JSON 文本解析（单次查询 `416–493 ms`）。

在真实半结构化文档库（如 Bluesky Firehose、日志/事件总线、MongoDB/Couchbase 文档集合）中，**提前为数百个动态演化路径写死 DDL Schema 是不现实的**。更棘手的是，同一路径在不同文档里甚至会出现**原生类型冲突（Heterogeneous Union）**：例如在真实的 Bluesky 1M 事件中，`$.commit.record.subject` 在点赞/转发记录里是一个嵌套对象 `{ "cid": "...", "uri": "..." }`，而在关注/拉黑记录里却是一个裸字符串 `"did:plc:..."`！

Stage 6 完整落地了 Apache AsterixDB / Couchbase Capella Columnar 的核心存储格式——**Extended Dremel + 动态 SchemaTree + AMAX Mega Leaf Node (`ASTRSC01`) + Zero-Reparse Columnar Compaction**——且继续严格保持 **`crates/lsm-engine` 零新增外部依赖**（不引入 Arrow / DataFusion / `serde_json`），在 **1,000,000 条真实 Bluesky 事件 + 50,000 条在线历史改删（`943,687` 条存活文档）** 上，与 `asterix-lsm-FixedPAX` 及 `DuckDB 2.0.1`（`JSON`、`VARCHAR`、以及作为静态列存上限的 `read_json_auto` `STRUCT`）进行了逐行等价、单线程全量实测对决。

---

## 2. 核心架构与零依赖工程实现 (`crates/lsm-engine/src/schemaless/`)

我们在 `crates/lsm-engine/src/schemaless/` 下用纯 Rust 实现了 11 个高内聚模块（`json.rs`、`schema.rs`、`shred.rs`、`assemble.rs`、`codec.rs`、`format.rs`、`merge.rs`、`overflow.rs`、`wire.rs`、`mod.rs`、`tests.rs`），`cargo tree -p lsm-engine` 依赖列表与 Stage 5.6 完全一致：

1. **无损 RFC 8259 JSON 解析器（`json.rs`）**：
   - 不依赖 `serde_json`，完整支持 Unicode 标量与 UTF-16 代理对转义、精确保留无法无损往返 `f64` 的十进制字面量与重复对象 key，拒绝未配对代理转义并限制嵌套深度不超过 128 层。
2. **动态 `SchemaTree` 与多态 `Union` 演化（`schema.rs`）**：
   - 刷盘时无需任何预声明 Schema，自动从文档流中推断 `Object` / `Array` / `Primitive` / `Union` 树；
   - 原生支持 **Object-vs-Scalar** 与 **Scalar-vs-Scalar** 多态提升：在真实 Bluesky 1M 数据中，AMAX 不仅把 `$.commit.record.subject` 在 **242 / 242 个输出 Leaf** 全部自动演化为 `Union(Object, Str)`，还自动发现了第二个真实多态路径 `$.commit.record.skyfeedBuilder.blocks[].value -> Union(Int64, Str)`（出现在 15 个 Leaf 中）！
   - 全量自动发现 **232 个标量路径/变体列** 与 **102 个结构标记列**，`0` 行溢出。
3. **Extended Dremel 拆列与 100% 无损重组（`shred.rs` & `assemble.rs`）**：
   - 采用 `(DefLevel, RepLevel)` 编码任意深度的嵌套对象与多维数组；
   - 通过显式对象/数组结构标记精确区分 `missing`、`null`、空对象 `{}` 与空数组 `[]`；
   - 对稀疏重复的 `Union` 元素附加**坐标后缀（Coordinate Suffixes）**，确保多态数组中各变体拆入独立列后仍能按原始数组下标 100% 精确拼回。
4. **AMAX Mega Leaf Node (`ASTRSC01`) + Page Zero + 解码态 `BlockCache`（`format.rs` & `codec.rs`）**：
   - **Page Zero**：集中存放 Leaf 级 `SchemaTree`、有序主键/序列号/Tombstone 位图、每列 `present_count` 以及 8 字节大端序 **Min/Max Zone Map 前缀**；打开 run 时预加载 Page Zero，支撑零数据页 I/O 的元数据裁决与稀疏列跳过。
   - **按列独立压缩页**：Level 流采用 RLE + LZ4，字符串列自动选择字典编码（全库 `8,034` 个字典页）或 LZ4，整数列采用 Delta + LZ4，布尔列 1-bit 紧缩；空列仅写元数据项（`23,181` 项），占 `0` 字节数据页。
   - **解码态缓存复用**：直接接入引擎既有的 16-shard `BlockCache`（256 MiB），热读直接命中解码后的类型化列页，零磁盘 I/O、零解压。
5. **Zero-Reparse Columnar Compaction（`merge.rs`）**：
   - 合并多个异构 Schema 的 LSM Run 时，先计算并集 `merge_schemas`，再在流式归并阶段直接拷贝/对齐各列的 `(def, rep, val)` 元组并同步执行 `MutableBitmap` 实时失效过滤与版本号胜出裁决；
   - 当合并后路径数超过预算触发降级溢出时，使用类型化 cell 编码写入 `_overflow`，**全程零 JSON 文本解析、零 JSON 文本序列化**（单测中通过计数器严格断言 `0` 次）。
6. **`max_dynamic_paths` 防 Schema 爆炸机制（`overflow.rs`）**：
   - 超过动态路径预算的长尾键自动路由至 `_overflow` 保留列；若 Page Zero 表明查询目标路径已完整被类型化列覆盖，则直接跳过 `_overflow`，彻底隔离长尾脏键对热查询的影响。

---

## 3. 反水验证与正确性保障

在跑性能基准之前，全部正确性门禁严格通过：
- **68 个 Workspace 测试全绿 + `cargo clippy --workspace --all-targets -- -D warnings` 零告警**；
- **500-case `proptest` 随机深层嵌套异构 JSON 往返测试**：覆盖多层嵌套数组、空 `{}`/`[]`、`null` vs `missing`、`Union(Object, Str)`、以及路径超限溢出；
- **全量 `943,687` 条真实 Bluesky 存活文档无损验证**：无论是 Zero-Reparse Columnar Compaction 还是 Reassemble+Reshred Oracle 的输出，全部 `943,687` 条文档经 `JsonValue::semantic_eq` 与独立状态机回放模型 **100% 逐文档完全等价**（全量验证耗时 `4.91 s`）；
- **全部 210 组计时查询样本 100% 精确对齐**：`SQ1`–`SQ7` 在 5 个引擎布局（`Schemaless AMAX`、`FixedPAX`、`DuckDB JSON`、`DuckDB VARCHAR`、`DuckDB STRUCT`）× 3 组冷/热对上返回逐分组、逐计数的完全一致结果。

---

## 4. 核心实测结果与深度剖析

> **硬件与公平性配置**：Apple M5（10 核，32 GiB RAM），macOS 26.5.1，Rust 1.100.1，DuckDB 2.0.1；单线程公平对比（Rust 1 线程 vs DuckDB `threads=1`）；3 组冷/热对取中位数；所有计时包含完整结果消费。

### 4.1 端到端查询对决：`SQ1`–`SQ7`（Fig. 32）

下表汇总全部 7 类查询的 **冷读 / 热读中位数耗时（ms）** 以及 Rust 引擎冷读期间实际读取的**存储引擎列页字节数**：

| 查询 | 语义与结构特征 | 精确结果规模 | **Schemaless AMAX** (冷 / 热) | `FixedPAX` (冷 / 热) | `DuckDB 2.0` JSON (冷 / 热) | `DuckDB 2.0` STRUCT 上限 (冷 / 热) | AMAX 冷读 I/O vs FixedPAX |
| :--- | :--- | ---: | :---: | :---: | :---: | :---: | :---: |
| **`SQ1`** | `GROUP BY collection`（扁平热列） | `943,687` | `26.16 / 12.83 ms` | `13.52 / 12.39 ms` | `249.5 / 227.4 ms` | **`4.96 / 2.38 ms`** | `514 KB` vs `1.03 MB` |
| **`SQ2`** | `COUNT(DISTINCT did)`（高基数热列） | `177,106` | `65.61 / 31.06 ms` | `41.51 / 32.40 ms` | `260.2 / 236.6 ms` | **`24.98 / 21.23 ms`** | `4.93 MB` vs `10.06 MB` |
| **`SQ3`** | **`JQ6-json` 复仇**：`time_us >= T AND text <> ''` | `37,929` | **`32.12 / 5.24 ms`** | `47.85 / 36.98 ms` | `272.4 / 248.8 ms` | **`3.08 / 2.33 ms`** | `10.77 MB` vs `26.56 MB` |
| **`SQ4`** | **一维数组**：`langs[]` 包含 `'en'` | `57,009` | **`8.00 / 2.94 ms`** | `416.3 / 427.1 ms` | `268.3 / 246.7 ms` | `6.81 / 4.25 ms` | **`203 KB` vs `227.9 MB` (`1,123×`)** |
| **`SQ5`** | **深层可选对象**：`GROUP BY embed.$type` | `27,958` | **`6.07 / 2.57 ms`** | `423.2 / 429.8 ms` | `261.1 / 236.3 ms` | **`3.75 / 1.25 ms`** | **`116 KB` vs `227.9 MB` (`1,972×`)** |
| **`SQ6`** | **二维嵌套数组**：`GROUP BY facets[].features[].$type` | `29,358` | **`6.45 / 2.53 ms`** | `437.9 / 452.6 ms` | `269.1 / 246.8 ms` | `15.14 / 12.52 ms` | **`129 KB` vs `227.9 MB` (`1,767×`)** |
| **`SQ7`** | **真实异构多态 Union**：`subject` Object vs Str 计数 | `843,099` | **`0.043 / 0.029 ms`** | `492.8 / 460.6 ms` | `449.5 / 427.8 ms` | `117.6 / 110.4 ms` | **`0 B` vs `227.9 MB` (`∞`)** |

*(注：`DuckDB VARCHAR` 耗时与 `DuckDB JSON` 几乎重合，冷/热区间 `246–451 ms` / `226–434 ms`，完整数据见 [stage6-schemaless-queries.csv](stage6-schemaless-queries.csv)。)*

![Stage 6: Schemaless Columnar AMAX vs FixedPAX & DuckDB 2.0.1 on Bluesky 1M](figures/fig32_stage6_schemaless_queries.png)

**四项最硬核的实测突破**：
1. **彻底终结 `JQ6-json` 遗留短板（`SQ3`）**：无需提前声明 `$.commit.record.text`，AMAX 自动拆列后热读降至 **`5.24 ms`**——比 FixedPAX（`36.98 ms`）快 **`7.06×`**，比 DuckDB JSON（`248.84 ms`）快 **`47.5×`**。
2. **一维数组与深层稀疏对象实现 `1,100×–1,970×` I/O 裁剪（`SQ4` / `SQ5`）**：
   - `SQ4`（`langs[]`）：AMAX 冷读仅需 **`203 KB`**（对比 FixedPAX 扫 `227.9 MB` `raw_json`），热读 **`2.94 ms`** 不但比 FixedPAX 快 **`145×`**、比 DuckDB JSON 快 **`83.8×`**，甚至**反杀静态预拆列的 DuckDB 2.0.1 STRUCT（`4.25 ms`，快 `1.45×`）**！
   - `SQ5`（`embed.$type`，6 个分组共 `27,958` 行）：仅在包含 `embed` 的稀疏页中读取 **`116 KB`**，热读 **`2.57 ms`**（比 FixedPAX 快 **`167×`**，比 DuckDB JSON 快 **`91.9×`**）。
3. **二维嵌套数组冷热双杀 DuckDB STRUCT（`SQ6`：`facets[].features[].$type`）**：
   - AMAX 冷读 **`6.45 ms`**（仅读 **`129 KB`**）、热读 **`2.53 ms`**——比 FixedPAX（`452.6 ms`）快 **`179×`**，比 DuckDB JSON（`246.8 ms`）快 **`97.7×`**，而且**冷读比 DuckDB STRUCT（`15.14 ms`）快 `2.35×`，热读（`12.52 ms`）快 `4.95×`**！
   - **底层原因**：DuckDB 的 `read_json_auto` 将其映射为嵌套 `LIST<STRUCT<features: LIST<STRUCT<...>>>>`，查询时必须逐层展开两级偏移向量；而 Extended Dremel 直接把最深层叶子 `$type` 扁平化为**单一字典编码列页 + 极简 RLE Def/Rep 流**，读取 `129 KB` 即可直接聚合！
4. **原生异构 `Union(Object, Str)` 的降维打击（`SQ7`：`$.commit.record.subject`）**：
   - 在真实 Bluesky 数据中，`subject` 同时包含 `485,817` 个对象与 `357,282` 个字符串。面对这种“对象与标量混杂”的多态字段，**连 DuckDB 2.0.1 的 `read_json_auto` STRUCT 也无法将其拆成类型化列**，被迫退化为结构体内部嵌入 `JSON` 文本列，查询耗时飙升至 **`117.6 / 110.4 ms`**！
   - 反观 AMAX：原生将 `Union(Object, Str)` 拆成两个独立类型变体分支，并在 Page Zero 中直接记录各变体的 `present_count`。查询时零列页 I/O（`0 B`），冷读 **`0.043 ms`**、热读 **`0.029 ms`**——**比 DuckDB STRUCT 快 `3,807×`，比 DuckDB JSON 快 `14,751×`，比 FixedPAX 快 `15,884×`**！

---

### 4.2 存储体积反杀与冷热缓存动力学（Fig. 33）

| 存储布局 | 存活文档数 | 磁盘体积（Bytes） | 磁盘体积（MB） | 相对源 NDJSON | 备注 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| Raw NDJSON（全量 1M） | 1,000,000 | 480,778,277 | 480.78 | 100.0% | 原始文本 |
| Raw NDJSON（存活集） | 943,687 | 462,769,759 | 462.77 | 96.3% | 回放去重后 |
| `asterix-lsm` FixedPAX (`ASTRPX02`) | 943,687 | 336,218,866 | 336.22 | 69.9% | 主表 PAX+raw_json（含 3 树为 449.09 MB） |
| `DuckDB 2.0.1` JSON / VARCHAR | 943,687 | 273,690,624 | 273.69 | 56.9% | 存 PK + 原始文档 |
| `DuckDB 2.0.1` STRUCT (`read_json_auto`) | 943,687 | 197,406,720 | 197.41 | 41.1% | 静态全采样拆列，不含外部回放 PK 与 Tombstone |
| **`asterix-lsm` Schemaless AMAX (`ASTRSC01`)** | **943,687** | **195,850,843** | **195.85** | **40.7%** | **零预声明 Schema，含 `31.77 MB` Page Zero + 989,399 PK/Seq/Tombstone，100% 无损** |

![Stage 6: Storage Footprint Compression & Cold/Warm Cache Impact](figures/fig33_stage6_footprint_and_cold_warm.png)

- **反直觉发现**：在零预声明 Schema 且保留全部主键、版本号、Tombstone 以及 `31.77 MB` Page Zero 元数据的前提下，AMAX 的磁盘体积（**`195.85 MB`**）比 FixedPAX 狂省 **`-41.7%`**，比 DuckDB JSON/VARCHAR 省 **`-28.4%`**，甚至**反超了静态全采样拆列的 DuckDB 2.0.1 STRUCT（`197.41 MB`）**！核心贡献来自 JSON 键名被彻底抽离进 Leaf 级 `SchemaTree`（每页只存一次，不再重复出现百万次），加上 `8,034` 个字典编码字符串页和 `23,181` 个零字节空列项。
- **冷热缓存反差（Fig. 33b）**：AMAX 的解码态 `BlockCache` 在 `SQ3` 上带来 **`6.13×`** 热读加速（`32.12 -> 5.24 ms`），在 `SQ4`–`SQ6` 带来 `2.4×–2.7×` 加速；而 FixedPAX 在 `SQ4`–`SQ7` 上冷热耗时完全持平（`416–492 ms` vs `427–461 ms`），因为单次查询就要流式扫过 `227.9 MB` 原始 JSON，几乎直接打穿或旁路了 256 MiB 缓存。

---

### 4.3 架构消融：Zero-Reparse Compaction 与 Schema 爆炸护栏（Fig. 34）

![Stage 6 Ablations: Zero-Reparse Columnar Merge & Bounded Schema-Explosion Guard](figures/fig34_stage6_compaction_and_overflow_ablation.png)

#### （1）Zero-Reparse Columnar Compaction 消融（Fig. 34a）
将 Bluesky 1M + 50k churn 刷出的 **17 个持久化 AMAX Run（总计 `233.06 MB`、含 `12,503` 条瞬时位图失效与版本化 Tombstone）** 压缩合并为单个 Run（冷缓存起始，含落盘 `fsync`）：
- **Zero-Reparse Columnar Merge**：**`2,236.4 ms` (`2.24 s`)**，读取列页 `189.58 MB`，输出 `195.85 MB`，**`0` 次 JSON 解析/序列化**；
- **Reassemble + Reshred Oracle**：**`3,311.2 ms` (`3.31 s`)**，读取 `188.75 MB`，输出 `193.90 MB`；
- **结论**：直接按列归并跳过百万级文档对象重建与重新推断，实现 **`1.48×` 端到端冷合并加速**，同时与 Oracle 输出的 `943,687` 条存活文档 100% 逐字段等价。*(注：Oracle 输出略小 `1.95 MB` 是因为 Oracle 仅依据合并后存活行重新推断每个 Leaf 的 Schema，而 Columnar Merge 保留了输入 Schema 的结构并集。)*

#### （2）Schema 爆炸压力测试与诚实工程权衡（Fig. 34b）
构造极端对抗负载：**50,000 条文档 × 每条文档全部包含 2,000 个 UUID 风格动态键（共 1 亿个字段值）**，对比 `max_dynamic_paths = 256` vs `4,096`：

| `max_dynamic_paths` | Page Zero 体积 | 总文件体积 | 溢出文档数 | `first_key` 热读（类型化列） | `last_key` 热读（256 下溢出） |
| :---: | :---: | :---: | ---: | :---: | :---: |
| **`256`** | **`5.38 MB` (`-83.2%`)** | `1,356.00 MB` | `50,000` | **`0.092 ms`** (`0 B` 热读 / `8.8 KB` 冷读) | `5,177.9 ms` (`1.35 GB` 溢出扫描) |
| **`4,096`** | `31.94 MB` | **`52.51 MB`** | `0` | **`0.080 ms`** (`0 B` 热读 / `8.8 KB` 冷读) | **`0.086 ms`** (`8.2 KB` 冷读) |

这是一组极具教学意义的**诚实工程权衡数据**：
- **护栏生效**：`cap = 256` 成功把驻留内存的 Page Zero 元数据死死压低了 **`-83.2%`**（`31.94 -> 5.38 MB`），并且依靠 Page Zero 完整类型覆盖判断，热列 `first_key` 的查询性能完全不受 `_overflow` 拖累（`0.092 ms` vs `0.080 ms`，冷读同为 `8.8 KB`）！
- **诚实代价**：在这个合成对抗场景里，全部 1,744 个溢出 key 在**每一行**都密集重复出现，而每个溢出条目都需要携带路径帧与紧缩 JSON 载荷，导致总文件从 `52.51 MB` 膨胀到 `1.36 GB`，且专门查询溢出列 `last_key` 退化至 `5.18 s`。这精准印证了工业界（AsterixDB / ClickHouse JSON Type）为何在路径上限之外，还需要结合**基于频次的热路径晋升（Frequent-Path Promotion）**或**共享压缩二进制子列**来治理高密度溢出场景。

---

## 5. 诚实短板与边界分析

坚持本仓库一贯的实证诚实原则，Stage 6 同样暴露了三个清晰的工程边界：
1. **扁平标量全表聚合（`SQ1` / `SQ2` / `SQ3`）仍慢于 DuckDB STRUCT**：在扁平标量列上，DuckDB STRUCT 凭借向量化 SIMD 执行管线与 122K 大 Row Group，热读仍领先 AMAX `1.46×–5.39×`（`2.38 vs 12.83 ms` on `SQ1`；`2.33 vs 5.24 ms` on `SQ3`）。AMAX 的核心优势在于**嵌套数组扁平化（`SQ4`/`SQ6`）、原生多态 `Union`（`SQ7`）与零预声明 Schema 的无损可变写入**。
2. **主键顺序 vs 时间范围剪枝的正交性（`SQ3`）**：由于压缩后的 AMAX Run 按 AT-URI 主键有序排列，每个 Leaf 都横跨整个时间段，因此 `SQ3` 上 Page Zero 的时间范围 Zone Map 剪枝数为 `0`（而按入库时间序存储的 FixedPAX 剪枝了 `165` 个条带）。Page Zero 的范围/前缀/稀疏列剪枝已在独立单元测试中严格验证，但在真实数据上能否触发时间剪枝，依然取决于 LSM 排序键与过滤谓词的相关性（与 Stage 2.5 `JQ5` 的发现一脉相承）。
3. **当前持久化集成边界**：`crates/lsm-engine/src/schemaless/` 目前提供的是原子刷盘、不可变 `ASTRSC01` Run 与 Zero-Reparse Compaction 原语（文件与目录 `fsync` 保证崩溃安全）；将其接入全局 `DB` 的 WAL / Manifest 事务层与并发在线写入（Stage 5.6 `Arc<MemBatch>`）是下一阶段的自然衔接。

---

## 6. Stage 6.5 复仇实证：ClickHouse 风格 64-Bucket 二进制 `SharedData` + 频次 Top-$K$ 晋升（`ASTRSC02`，Fig. 35）

> **设计规格与原始数据**：[SPEC-STAGE6.5-SHARED-DATA.md](../SPEC-STAGE6.5-SHARED-DATA.md) · [Stage 6.5 Raw Report](stage6.5-shared-data-raw-report.md) · [Exp A CSV](stage6.5-shared-data-ablation.csv) · [Exp B CSV](stage6.5-poison-skew.csv) · [Exp C CSV](stage6.5-bluesky-nonregression.csv)

针对第 4.3（2）节暴露的 Schema 爆炸死穴（`cap = 256` 下单体行存 JSON `_overflow` 膨胀至 `1,356.00 MB`、`last_key` 退化至 `5,178 ms`，且先到先得准入易被脏文档投毒），我们在 **`crates/lsm-engine` 继续保持零新增外部依赖**的前提下升级了 **`ASTRSC02`**（并保留冻结固件对 `ASTRSC01` 的完全向下兼容）：

1. **64-Bucket 路径分组二进制 `SharedData`（`shared.rs`）**：
   - 无溢出时（如 Bluesky 1M）写 `shared_bucket_count = 0`，彻底省略桶目录、Bloom 过滤器和数据页，实现**零开销快路径**；
   - 有溢出时按 `xxh3_64(canonical_path) % 64` 拆成 **64 个独立 LZ4 压缩桶**（分别接入 16-shard 解码态 `BlockCache`）；
   - 桶内头部存放一次 **Leaf-Bucket Path Dictionary**（彻底消除 50,000 次 UUID 路径重复与 LZ4 64 KiB 滑窗击穿），并按 `(path_hash, path_id, variant_tag)` 排序构建定长目录；查询单个溢出路径时**仅拉取 1 / 64 个桶**，二分直达该路径的连续 Delta-varint 行号 + 紧凑二进制值切片。
2. **Flush & Compaction 双向频次 Top-$K$ 晋升/降级（`PathPolicy::FrequencyRanked`）**：
   - Flush 与 Compaction 均按存活文档出现频次 `(doc_freq DESC, depth ASC, path_lex ASC, variant_tag ASC)` 择优准入一等 Dremel 类型化列；
   - 跨 Run 合并时支持**零 JSON 解析/序列化**的双向升降级：在旧 Run 里被挤进 `SharedData` 的热路径可直接从二进制桶晋升为一等列，冷/脏路径直接降级回二进制桶（全程单测断言 **`0` 次 JSON 解析与序列化**）。

![Stage 6.5 Revenge: 64-Bucket Binary Shared Data & Top-K Frequency Promotion](figures/fig35_stage6_5_shared_data_revenge.png)

### 6.1 Exp A：Schema 爆炸彻底复仇（`50k docs × 2,000 UUID keys`，全量 50,000 文档无损验证）

| 格式与配置 | Page Zero 体积 | 总文件体积 | 构建耗时 | `last_key` 冷 / 热耗时 | `last_key` 冷 / 热读字节 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| Stage 6 `ASTRSC01` (`cap=256`, 单桶 JSON `_overflow`) | `5.38 MB` | `1,356.00 MB` | `14.54 s` | `5,261.6 / 5,177.9 ms` | `1,348.0 / 1,345.8 MB` |
| **Stage 6.5 `ASTRSC02` (`cap=256`, 64-Bucket `SharedData`)** | **`5.62 MB` (`-82.4%`)** | **`30.93 MB` (`43.8×` 缩小！)** | **`9.98 s`** | **`3.013 / 0.873 ms`** | **`335.2 KB / 0 B` (`4,022×` 省 I/O！)** |
| Stage 6.5 `ASTRSC02` (`cap=4,096`, 全量 2,000 列) | `31.93 MB` | `52.50 MB` | `10.21 s` | `0.968 / 0.135 ms` | `8.2 KB / 0 B` |

- **反直觉惊喜**：`cap = 256` 的 **`ASTRSC02` 总文件仅 `30.93 MB`**，不仅比 Stage 6 暴减 **`-97.72%`（`43.8×` 更小）**，甚至比全量拆列的 `cap = 4,096`（`52.50 MB`）还小 **`-41.1%`**（省掉了 1,744 个列的 `26.3 MB` Page Zero `ColumnMeta` 膨胀，同时保留了极高的路径字典 + Delta 压缩率）！
- **溢出查询跨越三个数量级**：`last_key` 仅读取 **196 个桶页（每 Leaf 恰好 1 / 64 个桶，仅占全部 SharedData 的 `1.48%`）**，冷读提速 **`1,747×`**（`5,261.6 -> 3.013 ms`），热读吃进 `BlockCache` 后 **`0 B` I/O、提速 `5,933×`**（`5,177.9 -> 0.873 ms`）！

### 6.2 Exp B：脏文档投毒 + Zipf 偏斜 & 跨 Run 零解析晋升（`50k docs`，`cap = 256`）

第 1 条文档注入 **500 个一次性垃圾 UUID**，后续 `49,999` 条文档携带 **50 个 100% 高频业务键** + 20 个来自 2,000 键池的 Zipf($s=1.1$) 长尾动态键：
- **抗投毒实测**：`ArrivalOrder` 在被投毒的首个 Leaf 里让 **0 / 50** 个高频业务键拿到类型化列；`FrequencyRanked` 拿到 **50 / 50**，`hot_key`（`49,999` 行）冷读 I/O 骤降 **`-85.5%`**（`6,348 -> 923 B`，热读 `0.132 -> 0.095 ms`），`SharedData` 载荷同时缩小 **`-15.9%`**（`2.42 -> 2.04 MB`）。
- **跨 Run 零解析晋升实测**：把 1 个被投毒的 `ArrivalOrder` Run 与 4 个干净 Run 合并（`cap = 256`），耗时 **`423.55 ms`**，将 **50 个热业务键**直接从二进制 `SharedData` 晋升为一等类型化列，将 **255 个垃圾 UUID** 降级回 `SharedData`，全程 **`0` 次 JSON 解析、`0` 次 JSON 序列化**，输出 50,000 文档 100% 精确还原。

### 6.3 Exp C：Bluesky 1M（`943,687` 存活文档）无回退验收

- **零开销快路径验证**：全部 242 个输出 Leaf 的 `shared_bucket_count = 0`，磁盘体积反而比 Stage 6 **再缩 `-1.00%` 至 `193.89 MB`**（`Page Zero: 31.77 -> 29.81 MB`，比 DuckDB STRUCT `197.41 MB` 小 `3.52 MB`）；
- **查询性能零回退**：全部 14 组 `SQ1`–`SQ7` 冷/热中位数均优于 Stage 6 历史记录（热读 `SQ1: 10.19 ms`、`SQ3: 4.90 ms`、`SQ4: 2.35 ms`、`SQ5: 2.21 ms`、`SQ6: 2.22 ms`、`SQ7: 0.026 ms`），冷读页字节与精确结果集 100% 一致；
- **诚实代价**：同会话对照下，因增加了频次统计与排序，Flush（`3.73 -> 4.04 s`，`+8.4%`）与 Columnar Compaction（`2.25 -> 2.51 s`，`+11.7%`）略有 CPU 开销，冷读 `SQ2` 波动 `+3.00 ms`。

---

## 7. Stage 6.6 复仇实证：零装箱类型化列向量 + 字典直聚 + 延迟物化（对应原文 §5，Fig. 36）

> **设计规格与原始数据**：[SPEC-STAGE6.6-TYPED-VECTORS.md](../SPEC-STAGE6.6-TYPED-VECTORS.md) · [Stage 6.6 Raw Report](stage6.6-typed-vectors-raw-report.md) · [Stage 6.6 Queries CSV](stage6.6-typed-vectors-queries.csv)

针对第 5 节指出的 CPU 装箱短板（以及 Alkowaileet & Carey §5 Fig. 9e 揭示的“急切拼装/装箱会吞噬列存 I/O 红利”），我们在**零磁盘格式变更**（17 个 flush run 与压缩后的 `193,893,801` 字节 `ASTRSC02` 文件与 Stage 6.5 **字节级完全一致**，SHA-256 `a6024bc3dc43783fedbb10d15644850ea9dd8cab6f7d468f6e4e65bbc7f2a8b6`）且**零新增外部依赖**的前提下，重构了解码态 `BlockCache` 与 `Leaf` 向量化执行原语：
- **零装箱 `TypedColumn`（`typed.rs`）**：把解码态缓存从 `Vec<Cell>`（百万次 `Arc<str>` 堆分配）替换为连续 `Vec<i64>`、`FlatBytes { data, offsets }` 以及**原样保留磁盘字典编码的 `DictBytes { dict_data, dict_offsets, codes }`**（4,096 行字典页常驻 20 KiB 缓存仅占 `< 17 KiB`！）；稠密标量列采用 1:1 直接行号索引，消除偏移间接寻址。
- **5 项通用列存算子（`execute.rs` & `distinct.rs`）**：`filter_int64` → `SelectionVector` + `count_nonempty_str_selected` 延迟物化（空选集直接 `0 B` 跳过 `text` 页）、`count_rows_containing_str`（单次字典查表 + `u32` 整数比对）、`aggregate_str_counts`（L1 缓存 `counts[code] += 1` 字典直聚）、`visit_distinct_str`（Leaf 内去重 + `xxh3_64` 共享 Arena **100% 精确字节比较**去重表，已通过强制哈希碰撞单测）。

![Stage 6.6: Zero-Boxing Typed Column Vectors & Dictionary-Direct Execution](figures/fig36_stage6_6_typed_vectors_revenge.png)

### 7.1 Bluesky 1M（`943,687` 存活文档）同会话实测：零 Schema 热读 5 胜 2 平正面硬刚 DuckDB 2.0.1 `STRUCT`！

| 查询 | 语义与结构 | Stage 6.5 Boxed (冷 / 热) | **Stage 6.6 Vectorized (冷 / 热)** | **DuckDB 2.0.1 `STRUCT` 上限** | Vectorized vs Boxed (冷 / 热) | **Vectorized vs DuckDB `STRUCT` (热)** |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- |
| **`SQ1`** | `GROUP BY collection` (`943.7k`) | `23.15 / 10.33 ms` | **`8.79 / 1.914 ms`** | `4.96 / 2.379 ms` | **`2.63× / 5.40×`** | **AMAX 反杀 `1.24×`！** |
| **`SQ2`** | `COUNT(DISTINCT did)` (`177k`) | `58.04 / 26.79 ms` | **`39.03 / 19.139 ms`** | `24.98 / 21.231 ms` | **`1.49× / 1.40×`** | **AMAX 反杀 `1.11×`！** |
| **`SQ3`** | `time_us + text<>''` (`JQ6` 复仇) | `30.22 / 5.236 ms` | **`23.47 / 2.494 ms`** | `3.08 / 2.334 ms` | **`1.29× / 2.10×`** | **几乎打平（差 `0.16 ms`）！** |
| **`SQ4`** | 一维数组 `langs[]` 含 `'en'` | `7.54 / 2.505 ms` | **`7.12 / 2.498 ms`** | `6.81 / 4.254 ms` | `1.06× / 1.00×` | **AMAX 领先 `1.70×`！** |
| **`SQ5`** | 深层可选对象 `embed.$type` | `5.66 / 2.296 ms` | **`4.75 / 1.438 ms`** | `3.75 / 1.246 ms` | **`1.19× / 1.60×`** | **几乎打平（差 `0.19 ms`）！** |
| **`SQ6`** | 二维嵌套数组 `facets[][].$type` | `6.22 / 2.375 ms` | **`5.09 / 1.361 ms`** | `15.14 / 12.516 ms` | **`1.22× / 1.75×`** | **AMAX 暴打 `9.20×`（冷读亦快 `2.98×`）！** |
| **`SQ7`** | 真实多态 `Union(Obj,Str)` `subject` | `0.027 / 0.026 ms` | **`0.026 / 0.025 ms`** | `117.6 / 110.4 ms` | `1.04× / 1.04×` | **AMAX 降维打击 `4,416×`！** |

- **历史性里程碑**：在**零预声明 Schema、100% 无损保真、且磁盘比 DuckDB STRUCT 更小（`193.89 vs 197.41 MB`）**的前提下，单线程热读在 **`SQ1`、`SQ2`、`SQ4`、`SQ6`、`SQ7` 全部 5 项反杀静态预拆列的 DuckDB 2.0.1 `STRUCT`**，并在其余 2 项（`SQ3`、`SQ5`）将差距压缩至 **`0.16–0.19 ms`**！
- **诚实观测**：在 Bluesky 的 AT-URI 主键序下，全部 242 个 Leaf 都至少包含 1 条满足 `SQ3` 时间阈值的存活行，因此 `SQ3` 冷读跳过 `0/242` 个 Leaf（仍读 `10.77 MB`，其中 `6.95 MB` 为 `text` 页，冷读 `23.47 ms` 落后按时间序排布的 DuckDB STRUCT `3.08 ms`）；独立延迟物化单测严格验证了空选集下 `text` 列读取精确为 **`0 B`**。

---

## 8. Stage 6.7 实证：`ASTRSC03` 惰性重启点 `KeySeqBlock` + 可调 Leaf 粒度权衡（对应原文 §4.2–4.3，Fig. 37）

> **设计规格与原始数据**：[SPEC-STAGE6.7-PAGE-ZERO-DELTA.md](../SPEC-STAGE6.7-PAGE-ZERO-DELTA.md) · [Stage 6.7 Raw Report](stage6.7-page-zero-delta-raw-report.md) · [Footprint CSV](stage6.7-leaf-granularity-footprint.csv) · [Queries CSV](stage6.7-leaf-granularity-queries.csv) · [Point Lookups CSV](stage6.7-leaf-granularity-point-lookups.csv)

针对原文 §4.2–4.3 的 Page Zero 主键压缩与 Leaf 行数粒度权衡（以及我们之前在 `ASTRSC02` 上发现的 `29.81 MB` Page Zero 与 `Table::open()` 急切分配 989,399 个堆上 `Vec<u8>` 导致 `163.6 MB` 常驻元数据的痛点），我们在**零新增外部依赖**且同时保持 **`ASTRSC01` + 冻结 `ASTRSC02` 固件完全向下兼容**的前提下升级了 **`ASTRSC03`**：
- **Page Zero 分离与按需加载（`key_seq.rs`）**：将 Page Zero 拆分为（1）LZ4 压缩的微型 **Meta Header**（`min_key`/`max_key`、位图化 `live_bits` 且全存活 Leaf 直接省略位图、`SchemaTree`、`ColumnMeta[]`），以及（2）独立的 LZ4 压缩 **16 行重启点 `KeySeqBlock`**（前缀压缩 PK + 独立 ZigZag Delta-Varint `seq`，仅在点查/Compaction 时按需经 `BlockCache` 加载）；纯分析扫描 **`SQ1`–`SQ7` 严格读取 `0 B` KeySeqBlock**；
- **可调 Leaf 粒度（`TableOptions::max_leaf_rows: 1..=65,535`）**：在 Bluesky 1M（`943,687` 存活文档）上横扫 **`4,096` / `15,000`（原文默认）/ `32,768`** 三档粒度，全部三档均完成全量 `943,687` 文档 `semantic_eq` 无损验证与 2,000 次（1,000 存活 + 1,000 区间内缺失）点查校验。

![Stage 6.7: ASTRSC03 Lazy Restart-Point KeySeqBlock & Tunable Leaf Granularity](figures/fig37_stage6_7_page_zero_and_leaf_tradeoff.png)

### 8.1 体积、常驻元数据 RAM 与 Open 耗时对比（Bluesky 1M）

| 格式与粒度 | Leaf 数 | Meta Header | KeySeqBlock | Page Zero 总计 | 总文件体积 | 常驻元数据 RAM 估算 | `Table::open()` | Compact 耗时 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `ASTRSC02` (`4,096`, 急切 PK) | 242 | — | — | `29.81 MB` | `193.89 MB` | `163.61 MB` | `87.10 ms` | `3.10 s` |
| **`ASTRSC03` (`4,096`, 惰性)** | 242 | `1.24 MB` | `17.54 MB` | **`18.78 MB` (`-37.0%`)** | **`182.86 MB`** | **`19.17 MB` (`-88.3%`)** | **`13.01 ms` (`6.7×`)** | `2.78 s` |
| **`ASTRSC03` (`15,000`, 原文默认)** | 66 | `0.47 MB` | `17.50 MB` | **`17.96 MB` (`-39.7%`)** | **`180.07 MB`** | **`6.10 MB` (`-96.3%`)** | **`4.83 ms` (`18.0×`)** | **`2.49 s`** |
| **`ASTRSC03` (`32,768`, 扫描向)** | 31 | `0.28 MB` | `17.48 MB` | **`17.76 MB` (`-40.4%`)** | **`179.21 MB`** | **`3.15 MB` (`-98.1%`)** | **`3.14 ms` (`27.7×`)** | `2.65 s` |
| `DuckDB 2.0.1 STRUCT`（对照） | — | — | — | — | `197.41 MB` | — | — | — |

- 总文件降至 **`179.21 MB`**（比静态拆列的 DuckDB 2.0.1 `STRUCT` 再小 **`-9.2%`**，比 FixedPAX 小 **`-46.7%`**），常驻元数据暴降 **`-88.3%` 至 `-98.1%`**，`Table::open()` 提速 **`6.7×` 至 `27.7×`**！

### 8.2 分析查询（`SQ1`–`SQ7`）与点查（`lookup_key` / `get_document`）黄金权衡

- **分析扫描再创新高（零 KeySeqBlock I/O）**：在 **`15,000` rows/leaf** 下，热读在 **`SQ1` (`1.786 ms` vs `2.379 ms`)、`SQ2` (`18.96 ms` vs `21.23 ms`)、`SQ3` (`2.326 ms` vs `2.334 ms`)、`SQ4` (`2.550 ms` vs `4.254 ms`)、`SQ6` (`1.454 ms` vs `12.52 ms`)、`SQ7` (`0.007 ms` vs `110.4 ms`, `32K` 下仅 `0.003 ms` = `3 µs`!)** 实现了对 DuckDB 2.0.1 `STRUCT` 的 **6 胜 1 微弱差（`SQ5` `1.44–1.57` vs `1.25 ms`）**！
- **完美复现原文 §4.3 点查权衡曲线（2,000 次混合命中/缺失实测）**：

| `max_leaf_rows` | `lookup_key` 冷中位 / P99 | `lookup_key` 热中位 / P99 | `get_document` 冷命中 / P99 | `get_document` 热命中 / P99 | 冷命中平均读字节 |
| ---: | :---: | :---: | :---: | :---: | ---: |
| **`4,096`（HTAP 甜点）** | **`18.92 / 94.17 µs`** | **`0.417 / 1.21 µs`** | **`2.56 / 7.42 ms`** | **`8.46 / 67.5 µs`** | `0.75 MB` |
| **`15,000`（原文默认）** | `88.17 / 201.0 µs` | **`0.458 / 1.17 µs`** | `10.84 / 17.77 ms` | `19.85 / 69.6 µs` | `2.72 MB` |
| **`32,768`（纯扫描向）** | `222.56 / 373.2 µs` | **`0.459 / 1.00 µs`** | `25.48 / 33.93 ms` | `26.92 / 67.9 µs` | `5.89 MB` |

- **实战选型结论**：热缓存下重启点二分让三档粒度的 `lookup_key` 全部稳在 **`< 0.46 µs`**（亚微秒）；但冷缓存下大 Leaf 必须解压整块 `KeySeqBlock` 和全列重组，导致 `32K` 的冷点查比 `4K` 慢 **`10×–11.8×`**。因此：**混合 HTAP / 点查敏感场景首选 `4,096`**，**纯分析扫描 / 超低常驻内存场景首选 `15,000`–`32,768`**！

---

## 9. Stage 6.8 实证：`ASTRSC04` 无 Repetition-Level 单流 `Array-Delimiter-Level (AD)` 编码（对应原文 §3.1，Fig. 38）

> **设计规格与原始数据**：[SPEC-STAGE6.8-ARRAY-DELIMITER.md](../SPEC-STAGE6.8-ARRAY-DELIMITER.md) · [Stage 6.8 Raw Report](stage6.8-array-delimiter-raw-report.md) · [Bluesky AD CSV](stage6.8-ad-bluesky.csv) · [Nested-Array AD CSV](stage6.8-ad-nested-arrays.csv)

针对原文 §3.1（Figure 3c）独创的无 Repetition-Level 编码，我们在 `codec.rs` 实现了广义 $d$ 维无损单流 **RLE+LZ4 `Array-Delimiter-Level (AD)`**（`ASTRSC04` 默认写格式，同时保留对冻结 `ASTRSC01`、`ASTRSC02`、`ASTRSC03` 的**四代向下兼容**，零新增外部依赖）：
- 将重复列原来的 **3 条独立 LZ4 结构流（`definition` + `repetition` + `coordinates`）** 合并为 **1 条 RLE+LZ4 `AD` 流**（符号 `0..=d+1`：`0` 结束行且严格校验 `total_zeros == rows`，`1..d` 结束内层数组，`d` 跳过稀疏空洞，`d+1` 发射连续现存值），全部空行/空洞/内层推进均走 **`O(1)` RLE 跳步**（单测验证 `100,000` 跨度稀疏多态数组结构开销 `< 64 B` 且零 OOM）。

![Stage 6.8: ASTRSC04 Single-Stream Array-Delimiter-Level Encoding](figures/fig38_stage6_8_array_delimiter.png)

### 9.1 同会话 A/B 实测：`ASTRSC03`（3 流） vs `ASTRSC04`（1 流 `AD`）

| 负载与路径 | 指标 | `ASTRSC03` (3 流) | **`ASTRSC04` (1 流 `AD`)** | 变化 |
| :--- | :--- | ---: | ---: | ---: |
| **Bluesky 1M (`4K`)** | 全部重复列结构字节（盘上） | `1,828.4 KB` | **`1,273.0 KB`** | **`-30.38%`** |
| **Bluesky 1M (`15K`)** | 全部重复列总页字节（盘上） | `3,917.0 KB` | **`3,444.8 KB`** | **`-12.06%`** |
| **Bluesky `SQ4` (`langs[]`, 4K / 15K)** | 冷读中位数 | `8.71 / 7.59 ms` | **`5.09 / 4.97 ms`** | **`-41.6% / -34.5%`（冷读反杀 DuckDB STRUCT `6.81 ms`！）** |
| **Bluesky `SQ6` (`facets[][]`, 4K / 15K)** | 冷读中位数（盘上页 `-28.5%/-30.7%`） | `5.00 / 4.37 ms` | **`2.74 / 2.22 ms`** | **`-45.1% / -49.2%`（冷读快 DuckDB STRUCT `6.83×`！）** |
| **50k 深层嵌套数组（1D/2D/3D）** | 重复列结构字节（压缩前 / 盘上） | `7.45 MB / 35.0 KB` | **`3.13 MB / 14.9 KB`** | **`-58.1% / -57.5%`** |
| **50k 1D `readings[32]`** | 结构字节（压缩前 / 盘上） & 冷读 | `1.80 MB / 8.04 KB`, `17.56 ms` | **`200 KB / 1.04 KB`, `4.73 ms`** | **结构 `-88.9% / -87.1%`，冷读 `3.71×` 提速！** |
| **50k 2D `games[].consoles[]` / `title`(空洞)** | 冷读中位数 | `7.40 / 1.85 ms` | **`4.23 / 1.04 ms`** | **`-42.8% / -43.7%`** |
| **50k 3D `matrix[2][2][4]`** | 冷读中位数 | `11.16 ms` | **`5.09 ms`** | **`-54.4%` (`2.19×` 提速！)** |

- **真实反直觉洞察（稀疏 1D 数组 `langs[]`）**：在 Bluesky `langs[]`（93% 空行 + 7% 单元素数组）上，`AD` 因在每个单元素后附加行结束符 `0`，页体积反而微增 `+15%–24%`（`203 -> 234 KB`），但**只需解压 1 条 RLE 流而非 3 条 LZ4 流**依然把冷读耗时砍掉了 **`-34.5%` 至 `-41.6%`**（从 `8.71` 降到 `5.09 ms`，直接反杀 DuckDB STRUCT 冷读 `6.81 ms`）！而在真正密集的嵌套数组（`readings[32]`、`facets[][]`、`matrix[2][2][4]`）上，体积与解码速度实现双杀！
- **诚实观测**：15K Bluesky 单次 Compaction 构表（`2.50 -> 2.99 s`）在本次单次计时中偏长，但 4K Bluesky（`-3.2%`）与 50k 嵌套数组 Flush（`-6.8%`）及全量校验（`-19.1%`）均更快；总文件体积在 15K 下进一步压至 **`179.60 MB`**。

---

## 10. Stage 6.9 实证：多组件 LSM 惰性批量列跳过（`LazyBatched` vs `EagerCursor`，对应原文 §4.4，Fig. 39）

> **设计规格与原始数据**：[SPEC-STAGE6.9-LAZY-SKIP.md](../SPEC-STAGE6.9-LAZY-SKIP.md) · [Stage 6.9 Raw Report](stage6.9-lazy-skip-raw-report.md) · [Bluesky Reconcile CSV](stage6.9-reconcile-bluesky.csv) · [Shadowing Sweep CSV](stage6.9-shadowing-sweep.csv)

针对原文 §4.4 的多组件 LSM 混合查询问题（内存行存 `MemComponent` + 盘上多个未合并 AMAX `Table` Run + `MutableBitmap` 实时删除），我们在 **`reconcile.rs`** 中实现了统一多组件栈 `ComponentStack`（零新增依赖、零磁盘格式变动），并对 **`LazyBatched`（原文 §4.4：先纯主键归并 → 不重叠 Leaf 零 KeySeqBlock 快路径 → 全覆盖 Leaf `0 B` 列跳过 → 存活 Leaf 批量向量化扫描）** 与 **`EagerCursor`（逐行进入 Leaf 即急切解码投影列）** 进行了 558 组严格等价同会话实测。

![Stage 6.9: Multi-Component LSM Reconciliation with Lazy Batched Column Skip](figures/fig39_stage6_9_lazy_batched_reconcile.png)

### 10.1 Exp B：覆盖率扫描（50k Bluesky 文档 × 13 Base Leaves，`SQ1+SQ3+SQ6` 汇总）

| 上层形态 | 覆盖模式 | 覆盖比例 | 跳过整 Leaf 数 | `Eager` 冷列读字节 | **`Lazy` 冷列读字节** | `Eager` 冷 / 热耗时 | **`Lazy` 冷 / 热耗时** |
| :--- | :--- | ---: | ---: | ---: | ---: | :---: | :---: |
| `MemComponent` | 连续区间 | `0%`（无重叠） | `0/13`（13/13 零 KeyBlock!） | `550.2 KB` | `550.2 KB` | `9.76 / 7.40 ms` | **`1.31 / 0.19 ms` (`7.4× / 38.9×`!)** |
| `MemComponent` | 连续区间 | `25%` | `3/13` | `550.2 KB` | **`408.2 KB` (`-25.8%`)** | `11.04 / 8.38 ms` | **`4.41 / 3.08 ms`** |
| `MemComponent` | 连续区间 | `50%` | `7/13` | `550.2 KB` | **`237.2 KB` (`-56.9%`)** | `12.27 / 9.51 ms` | **`8.76 / 7.27 ms`** |
| `MemComponent` | 连续区间 | `75%` | `10/13` | `550.2 KB` | **`101.0 KB` (`-81.6%`)** | `12.94 / 10.43 ms` | **`11.37 / 10.07 ms`** |
| `MemComponent` | 连续区间 | **`100%`** | **`13/13`** | `550.2 KB` | **`0 B` (`-100%`!)** | `14.39 / 11.51 ms` | `14.10 / 12.83 ms` |
| `MemComponent` | **散点对照** | `50%`（隔行） | `0/13` | `550.2 KB` | `550.2 KB`（无整页跳过） | `13.64 / 10.74 ms` | `14.14 / 11.61 ms` |
| `Disk Run 1` | 连续区间 | **`100%`** | **`13/13`** | `819.4 KB` | **`269.2 KB` (`-67.1%`, 底层 0 B!)** | `19.47 / 14.65 ms` | **`17.47 / 13.71 ms`** |

- **四条核心系统洞察**：
  1. **无重叠 Leaf 零 KeySeqBlock 快路径（`0%`）**：当 Leaf 键域与上层无重叠且无位图删除时，`LazyBatched` 彻底绕开 k 路归并（`0 B` KeySeqBlock），冷读提速 **`7.43×`**、热读提速 **`38.9×`**（`7.40 -> 0.19 ms`），直接证明 Partitioned Leveling 保持底层键域不重叠的巨大分析红利；
  2. **连续覆盖线性消融 I/O**：从 `0%` 到 `100%` 连续覆盖，`LazyBatched` 跳过全部被覆盖 Leaf（底层列 I/O 从 `550.2 KB` 线性归零至 **`0 B`**，即使被覆盖 Leaf 盘上列页损坏也零报错通过）；
  3. **未压缩 Bluesky 1M 活栈实测（Exp A：16 个原生 Run + 50k 改删 `MemComponent`）**：`LazyBatched` 在 6/7 冷查询与全部 7/7 热查询上胜过 `EagerCursor`（`SQ1` `159.5 -> 130.5 ms`、`SQ3` `167.9 -> 142.4 ms`），且 **`SQ3` 借助时间 Zone Map + 延迟物化狂砍 `-91.8%` 列页 I/O（`10.57 MB -> 868.6 KB`，甚至比单文件压缩态 `10.77 MB` 少读 `12.4×` 列字节，因为未压缩的按时间刷盘 L0 Run 保留了时间局部性！）**；
  4. **诚实边界暴露**：一方面，在 16 个键域全重叠的未压缩 Run 上，纯 1.04M 键 k 路堆归并（`24.27 MB` KeySeqBlock）耗时高达 `110–140 ms`，远超压缩态的 `1.5–2.6 ms`；另一方面，50% 均匀隔行散点覆盖下 `0/13` Leaf 被完全遮蔽，两模式列读字节相同——这诚实界定了 §4.4 的适用边界：**整 Leaf 遮蔽与分区不重叠靠 LazyBatched，散点高频更新靠 `MutableBitmap` + 后台 Compaction**！

---

## 11. Stage 6.10 实证：`ASTRSC05` 物理页级 Megapage 打包 + 共享 `BlockCache` 借页写列（对应原文 §4.2–4.3，Fig. 40）

> **设计规格与原始数据**：[SPEC-STAGE6.10-MEGAPAGE-CONFISCATION.md](../SPEC-STAGE6.10-MEGAPAGE-CONFISCATION.md) · [Stage 6.10 Raw Report](stage6.10-megapage-confiscation-raw-report.md) · [Tolerance Sweep CSV](stage6.10-megapage-tolerance.csv) · [Multi-Col IOPS CSV](stage6.10-multicol-iops.csv) · [Page Confiscation CSV](stage6.10-page-confiscation.csv)

针对原文 §4.2–4.3 的两大底层物理页与内存池优化，我们在**零新增外部依赖**且保持 **`ASTRSC01`–`ASTRSC05` 五代完整向下兼容**的前提下，实现了：
1. **`ASTRSC05` 物理页对齐 Megapage 打包（`empty_page_tolerance`）**：在 `PageZero` 头部持久化 `megapage_page_size` 与 `empty_page_tolerance_bps`；Leaf 落盘时按列页长度**从大到小排序**（大列优先独占连续物理页、小稀疏列紧凑拼接共享物理页，单页尾部剩余空间若 `<= page_size * tol` 则零填充跳至下一页边界以消除跨页撕裂），并配套**区间合并多列 `pread`**（`prefetch_columns` / `assemble_document` / `assemble_all` 自动将落入相同或邻近物理页的多个列合并为一次 `pread`）；
2. **共享 `BlockCache` 借页写列（Page Confiscation）**：Flush / Compaction 写每个 Leaf 时通过 RAII `ConfiscationLease` 向只读 `BlockCache` 动态借用暂存页缓冲（驱逐冷只读页而不是静态预留 50% 写内存池），Leaf 刷盘或发生 I/O 异常/unwind 时 **100% 立即归还**（`confiscated_after_bytes == 0`）。

![Stage 6.10: ASTRSC05 Physical Megapage Packing & Shared BlockCache Page Confiscation](figures/fig40_stage6_10_megapage_confiscation.png)

### 11.1 Exp A & Exp B：`empty_page_tolerance` 帕累托曲线与多列 `pread` 坍塌（Bluesky 1M，`943,687` 活文档全量 `semantic_eq`）

| 布局配置（`4,096` 行/Leaf） | 文件体积 | 填充字节（占比） | 列页总数 | 跨页额外分裂 | 相对未打包分裂降幅 |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `unpacked` / `tol=0.00` (`16 KiB`) | `183.97 MB` | `0.00 MB` (`0.00%`) | `45,776` | `2,493` | `0.0%`（基线） |
| `packed` (`16 KiB`, `tol=0.10`) | `184.55 MB` | `+0.58 MB` (`0.31%`) | `44,820` | `1,537` | **`-38.3%`** |
| **`packed` (`16 KiB`, `tol=0.25`, 默认)** | **`186.03 MB`** | **`+2.06 MB` (`1.11%`)** | **`44,378`** | **`1,095`** | **`-56.1%`（15K 下 `+0.63%` 换 `-63.9%`！）** |
| `packed` (`16 KiB`, `tol=0.50`) | `190.70 MB` | `+6.73 MB` (`3.53%`) | `43,838` | `555` | `-77.7%` |
| `packed` (`16 KiB`, `tol=1.00`) | `206.64 MB` | `+22.67 MB` (`10.97%`) | `43,283` | **`0`** | **`-100.0%`**（零跨页） |

| 稀疏多列/组装负载（`4K` Leaf，`16 KiB, tol=0.25`） | `Unpacked` `pread` | **`Packed` `pread`** | `pread` 缩减倍数 | `Unpacked -> Packed` 读字节 | 本地热 OS Cache 耗时 |
| :--- | ---: | ---: | ---: | :---: | :---: |
| **`5-col` 稀疏投影** | `1,210` | **`705`** | **`1.72×`** (`-41.7%`) | `14.03 -> 14.95 MB` | `53.3 -> 54.8 ms` |
| **`10-col` 稀疏投影** | `2,420` | **`614`** | **`3.94×`** (`-74.6%`) | `16.29 -> 21.75 MB` | `78.1 -> 80.0 ms` |
| **`15-col` 稀疏投影** | `3,630` | **`554`** | **`6.55×`** (`-84.7%`) | `17.63 -> 25.38 MB` (`+44%`) | `103.9 -> 104.0 ms` |
| **`1,000` 次单文档组装点查** | `148,969` | **`2,000`** | **`74.5×`** (`-98.7%`) | `749.1 -> 757.2 MB` (`+1.1%`) | `2,038 -> 2,074 ms` |
| **`Full Assembly` (`943,687` 篇全组装)** | `35,793` | **`242`**（每 Leaf `1` 次！） | **`147.9×`** (`-99.3%`) | `163.5 -> 165.5 MB` (`+1.2%`) | `1,533.6 -> 1,593.9 ms` |

- **诚实系统工程权衡**：
  - 在本机 macOS 热 OS 页缓存 + 本地 NVMe 环境下，因单次 `pread` 延迟仅微秒级、而跨列合并读取会多读少量间隙字节（如 `15-col` `+44%`），端到端耗时基本持平（`+0%` 到 `+4%`；`SQ1–SQ7` 全部 546 组与 DuckDB STRUCT 100% 精确一致，15K 下 `Packed` 轻微更优，4K 下冷 `SQ2` 因页布局微增 `+13.0%`）；
  - **但在 `O_DIRECT` 高队列 NVMe 或云对象存储（S3/GCS 单次 Range GET `5–20 ms` RTT）场景下**，把全量组装从 `35,793` 次请求压成 `242` 次（**`147.9×`**）、把 1,000 次点查从 `148,969` 次压成 `2,000` 次（**`74.5×`**），是决定性的架构红利！

### 11.2 Exp C：共享 `BlockCache` 借页写列（Page Confiscation） vs 静态 50/50 独立写缓冲

| 总内存预算 | 写操作（峰值借页 `0.86–0.89 MiB`） | `Dedicated 50/50` 稳态读命中率（Miss） | **`Shared Confiscation` 稳态读命中率（Miss）** | 写期驱逐页数 | 写后借页残留 | 写耗时（Ded → Shr） |
| :--- | :--- | :---: | :---: | ---: | ---: | :---: |
| **`4 MiB`** | `Flush` / `Compact` | `17.9%` (`276`) / `12.5%` (`294`) | **`20.5%` (`267`) / `26.8%` (`246`)** | `8` / `10` | **`0 B`** | `1.52 -> 1.58 s` / `1.76 -> 1.80 s` |
| **`8 MiB`** | **`Flush` / `Compact`** | `20.5%` (`267`) / `26.8%` (`246`) | **`85.7%` (`48`, `4.18×`!) / `69.6%` (`102`, `2.60×`!)** | **`1` / `1`** | **`0 B`** | `1.56 -> 1.62 s` / **`2.08 -> 1.82 s`** |
| **`16 MiB`** | **`Flush` / `Compact`** | `85.7%` (`48`) / `69.6%` (`102`) | **`100.0%` (`0` Miss!) / `100.0%` (`0` Miss!)** | **`0` / `0`** | **`0 B`** | **`1.56 -> 1.50 s` / `2.10 -> 1.79 s`** |

- **核心结论**：在同等 `8 MiB` 总预算下，取消静态 50/50 写缓冲池、让 Flush/Compaction 按需向只读 `BlockCache` 借用 `< 0.9 MiB` 暂存页，直接把热读命中率从 **`20.5%` 暴力拉升到 `85.7%`（`4.18×`，仅驱逐 `1` 个读页）**；在 `16 MiB` 下直接达到 **`100.0%` 零 Miss、零驱逐**，且所有 6 组实验写后 **`confiscated_after_bytes == 0`**（100% 无泄漏归还），Compaction 甚至因读侧命中反提速 **`-12.5%` 至 `-14.6%`**！

---

## 12. Stage 6.11 实证：`PKI` + 二级索引排序批量点查 → AMAX 单趟扫描（复现原文 §4.6 & Table 3，Fig. 41）

> **设计规格与原始数据**：[SPEC-STAGE6.11-PKI-SECONDARY-INDEX.md](../SPEC-STAGE6.11-PKI-SECONDARY-INDEX.md) · [Stage 6.11 Raw Report](stage6.11-pki-secondary-index-raw-report.md) · [Table 3 Secondary-Index CSV](stage6.11-table3-secondary-index.csv) · [PKI Upsert CSV](stage6.11-pki-upsert.csv)

针对 Alkowaileet & Carey PVLDB 2022 压轴一节（§4.6 & Table 3），我们在**零新增外部依赖**、**零磁盘格式变更**（直接复用现有 Blocked Bloom Filter `crate::DB` 与 `ASTRSC01–05` 五代兼容）的前提下，在 `crates/lsm-engine/src/schemaless/index.rs`、`key_seq.rs`、`format.rs`、`execute.rs` 中实现了完整的 **Primary Key Index (`PKI`)**、**`Int64SecondaryIndex`**，以及**单向前进重启组游标 `KeySeqBlock::lookup_sorted_batch` → `Table::lookup_sorted_keys` → 合并预取单趟 `Leaf::count_non_null_selected`**。

在真实 Bluesky 1M（`943,687` 活文档，`ASTRSC05` 打包态 `16 KiB, tol=0.25`，同时覆盖 `4K` 与 `15K` 两种 Leaf 粒度）上，以 `$.time_us` 为二级索引完成了 **672 组查询（100% 精确等价，240 组排序批量全部通过未命中 Leaf `0 B` 硬断言）** 与 **12 组 50k Upsert 维护实验（反物质与最终索引 100% 精确一致）**。

![Stage 6.11: PKI & Secondary Index Sorted Batched AMAX Scan](figures/fig41_stage6_11_pki_secondary_index.png)

### 12.1 Exp A：复现原文 Table 3（`$.time_us` 二级索引，`1 / 5 / 10` 列 + 全文档 × 5 档选择率，`4K` Leaf 中位数 `ms`）

| 选择率（命中行 / 触达 Leaf） | 列宽 | 冷 `FullScan` | 冷 `NaiveUnsorted` | **冷 `SortedBatched`** | 热 `FullScan` | 热 `NaiveUnsorted` | **热 `SortedBatched`** | 结论 |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **`0.001%`** (`9` 行, `4/231` Leaf) | `1` 列 | `5.36` | `0.26` | **`0.23`** (`23.1×`!) | `0.36` | `0.01` | **`0.01`** (`~36×`!) | **排序索引 16/16 全胜！** |
| **`0.001%`** (`9` 行, `4/231` Leaf) | `5` / `10` 列 | `5.11` / `5.71` | `0.70` / `1.68` | **`0.67` / `1.65`** | `0.31` / `0.30` | `0.01` / `0.01` | **`0.01` / `0.01`** | `7.6× / 3.5×` 冷读提速 |
| **`0.001%`** (`9` 行, `4/231` Leaf) | `full_doc` | `11.70` | `7.69` | **`7.56`** | `0.34` | `0.06` | **`0.05`** (`6.8×`!) | 4K 比 15K（`32.9 ms`）快 `4.3×` |
| **`0.01%`** (`94` 行, `61/231` Leaf) | `1` / `10` 列 | `6.47` / `30.41` | `3.88` / `28.57` | **`3.70` / `28.38`** | `0.37` / `0.50` | `0.12` / `0.34` | **`0.10` / `0.29`** | `4K` 仍 **8/8 全胜**；`15K` 触达 `41/63` 接近拐点 |
| **`0.1%`** (`944` 行, `223/231` Leaf) | `1` / `10` 列 | **`11.59` / `101.56`** | `15.31` / `107.35` | `14.30` / `103.54` | **`0.46` / `1.06`** | `1.05` / `2.51` | `1.03` / `1.50` | **Yao 扇出拐点（`96.5%` Leaf 命中）** |
| **`1.0%`** (`9,437` 行, `231/231` Leaf) | `10` 列 / `full_doc` | **`101.87` / `459.41`** | `123.46` / `547.44` | `108.67` / `460.27` | **`1.53` / `24.05`** | `16.31` / `97.85` | `4.00` / `26.70` | **排序批查吊打 Naive `4.08×` / `3.66×`（15K 下 `5.37×` / `4.09×`！）** |
| **`10.0%`** (`94,369` 行, `231/231` Leaf) | `1` / `10` / `full_doc` | **`12.63` / `106.53` / `522.58`** | — | `32.92` / `130.64` / `557.59` | **`1.29` / `3.14` / `83.37`** | — | `16.14` / `19.19` / `108.82` | **FullScan 16/16 全胜（`0 B` KeySeqBlock！）** |

- **核心机制洞察（为何我们的 Scan 拐点比原文 Table 3 更早？）**：
  1. **排序单趟游标 vs 朴素乱序点查**：在 `1.0%`（`9,437` 行）下，`SortedBatchedSinglePass` 比 `NaiveUnsortedPointLookup` 热读快 **`3.66×–4.08×`（4K）**、**`4.09×–5.37×`（15K：`10-col` `19.24 -> 3.58 ms`，`full_doc` `101.88 -> 24.91 ms`）**，冷读也快 `1.14×–1.40×`；
  2. **Yao 公式下的无相关键 Leaf 扇出**：Bluesky 主键 `did/collection/rkey` 与 `$.time_us` 完全不相关，导致 `0.1%` 选择率（仅 `944` 行）就已经把 `223/231`（`96.5%`）个 4K Leaf 与 `63/63`（`100%`）个 15K Leaf 全部打中；叠加我们 Stage 6.6 零装箱延迟物化与 Stage 6.7 `0 B` KeySeqBlock，全列扫在 `>= 0.1%` 时直接反超必须多读 `14.48 MB` KeySeqBlock 的二级索引——这精准界定了二级索引在 AMAX 上的**真实适用区（极高选择率 `<= 0.01%` 或聚簇键/百 GB 级超大盘表）**！

### 12.2 Exp B：`PKI` 写期二级索引维护（50k Upsert，`4K` & `15K` Leaf，诚实盈亏边界！）

| Leaf 粒度 | 更新比例 | 反物质条目 | AMAX 主键探测（`No-PKI` → `With-PKI`） | AMAX `pread` | AMAX `KeySeqBlock` 读量 | 端到端吞吐（`No-PKI` vs `With-PKI`） |
| :--- | ---: | ---: | :---: | :---: | :---: | :---: |
| **`4,096`** | **`0%`**（纯新写） | `0` | **`50,000 -> 0` (`-100%`!)** | **`231 -> 0`** | **`14.48 MB -> 0.00 MB`!** | `733.3k` vs `441.8k ops/s` |
| **`4,096`** | **`20%`**（混合） | `10,000` | **`50,000 -> 10,000` (`-80%`!)** | `462 -> 462` | `14.48 -> 14.48 MB` | `606.9k` vs `122.9k ops/s` |
| **`4,096`** | **`100%`**（全更新） | `50,000` | `50,000 -> 50,000` | `462 -> 462` | `14.48 -> 14.48 MB` | `567.3k` vs `67.6k ops/s` |
| **`15,000`** | **`0%`**（纯新写） | `0` | **`50,000 -> 0` (`-100%`!)** | **`63 -> 0`** | **`14.45 MB -> 0.00 MB`!** | `771.0k` vs `398.6k ops/s` |
| **`15,000`** | **`20%` / `100%`** | `10k` / `50k` | `50k -> 10k` / `50k -> 50k` | `126 -> 126` | `14.45 -> 14.45 MB` | `670.5k / 483.2k` vs `134.3k / 62.7k ops/s` |

- **极有价值的反常识实证结论**：
  - 在 `0%` 纯新写下，`With-PKI` 确实实现 **AMAX 主表 `0` 次探测、`0` 次 `pread`、`0.00 MB` 读量（`-100%`）**，`20%` 更新下也砍掉 **`-80%`** AMAX 探测；
  - **但在 1M 行、热缓存可容下全部 `KeySeqBlock` 的场景下，`With-PKI` 在所有更新比例上端到端吞吐都更低！** 原因一针见血：`ASTRSC03–05` 16 行重启点压缩把全部 `943,687` 个主键压到了区区 **`14.48 MB`**（进缓存后直接探查 `< 0.5 µs`），而单独维护一棵独立 `PKI` LSM-Tree 需要额外 **`40.24 MB` SSTable（比整张表全部 `KeySeqBlock` 加起来还大 `2.78×`！）** 以及 50k 次额外 LSM 读锁与写放大；
  - **架构推论**：独立的 `PKI` LSM-Tree 仅在 **`KeySeqBlock` 总量远超可用 `BlockCache` 内存**（例如原文 200 GB `tweet_2`、冷 SSD/S3 盘表）时才划算；对于中小规模或热缓存场景，更优的工程演进是**把每个 Leaf 的轻量化 Blocked Bloom Filter 直接内嵌进 `PageZero`**，零额外 LSM 树、零写放大！

---

## 13. Stage 6.12 实证：最终态 `ASTRSC05` 全量多核（`1 / 2 / 4 / 8` 线程）E2E 大决战 — vs. `DuckDB 2.0.1` & `Tantivy 0.27.0`（Fig. 42–43）

> **设计规格与原始数据**：[SPEC-STAGE6.12-MULTICORE-E2E-SHOWDOWN.md](../SPEC-STAGE6.12-MULTICORE-E2E-SHOWDOWN.md) · [Stage 6.12 Raw Report](stage6.12-multicore-e2e-raw-report.md) · [Footprint & Ingest CSV](stage6.12-footprint-ingest.csv) · [Intra-Query CSV](stage6.12-intra-query.csv) · [Concurrent QPS CSV](stage6.12-concurrent-qps.csv) · [Mixed HTAP CSV](stage6.12-mixed-htap.csv)

在 6 项 PVLDB 2022 优化全部合龙至 **`ASTRSC05`** 后，我们在 **`crates/lsm-engine/src/schemaless/parallel.rs`** 与 **`snapshot.rs`** 中以**零新增外部依赖**（纯标准库 `std::thread::scope` + `AtomicUsize` 动态 Leaf 工作窃取 + 无锁 `Arc<ComponentStack>` 快照）补齐了多核并行执行与并发 HTAP 能力，并在全量 **Bluesky 1M + 50k 改删（`943,687` 活文档，零抽样）** 上，把最终态 **`ASTRSC05-4K` / `ASTRSC05-15K`** 正面怼上 **`DuckDB 2.0.1`（`JSON` & 无损带索引 `Struct`）** 与 **`Tantivy 0.27.0`（原生动态 `JSON` 字段，`MultiSeg` & `1Seg`）**，跑满四套多核 E2E 基准（**1,008/1,008 单查询 100% 精确等价**、**2,965 万次并发服务请求含 930 万次全量 JSON 点查校验**、**10 秒 `4R+1W` 混合 HTAP 零丢数与 `0 B` 缓存借页泄漏**）。

![Stage 6.12 (Part 1): Footprint, 8T Ingest & 8T Intra-Query Showdown](figures/fig42_stage6_12_multicore_e2e_ingest_and_intra.png)

### 13.1 Suite 0：落盘体积 & `1T / 8T` 全量构建吞吐（`943,687` 活文档）

| 引擎 | 稳态落盘体积 | `1T` 构建耗时（吞吐） | **`8T` 构建耗时（吞吐）** | `open()` 耗时 | 相对 `ASTRSC05-15K` |
| :--- | ---: | :---: | :---: | ---: | :--- |
| **`ASTRSC05-15K`**（无模式） | **`176.95 MB`** | `2.63 s` (`359k/s`) | **`1.38 s` (`682,300 docs/s`)** | `4.43 ms` | **体积最小 + 8T 写入最快！** |
| **`ASTRSC05-4K`**（无模式） | **`181.50 MB`** | `2.64 s` (`358k/s`) | **`1.43 s` (`661,158 docs/s`)** | `14.14 ms` | 体积 #2，写入 #2 |
| `DuckDB-2.0.1-JSON` | `345.78 MB` | `3.58 s` (`264k/s`) | `2.33 s` (`404,339 docs/s`) | `6.24 ms` | 体积大 `1.95×`，8T 慢 `1.69×` |
| `Tantivy-0.27.0-JSON-1Seg` | `489.25 MB` | `26.51 s` (`36k/s`) | `18.56 s` (`50,839 docs/s`) | `0.25 ms` | 体积大 `2.76×`，8T 慢 `13.4×` |
| `DuckDB-2.0.1-Struct`（含原始 JSON + ART PK 索引） | `538.46 MB` | `8.68 s` (`109k/s`) | `7.25 s` (`130,079 docs/s`) | `6.75 ms` | 体积大 `3.04×`，8T 慢 `5.25×` |
| `Tantivy-0.27.0-JSON-MultiSeg` | `559.68 MB` | `13.76 s` (`69k/s`) | `5.60 s` (`168,571 docs/s`) | `41.90 ms` | 体积大 `3.16×`，8T 慢 `4.05×` |

### 13.2 Suite A：`1 / 2 / 4 / 8` 线程单查询扩展（`8T` 热读中位数 `ms`，1,008/1,008 精确等价）

| 查询 | **`ASTRSC05-15K` (1T → 8T, 加速比)** | `Tantivy-MultiSeg` (8T) | `Tantivy-1Seg` (8T) | `DuckDB-Struct` (8T) | `DuckDB-JSON` (8T) | 8T 胜负点评 |
| :--- | :---: | ---: | ---: | ---: | ---: | :--- |
| **`SQ1`** `GROUP BY coll` | **`1.52 -> 0.372 ms` (`4.09×`)** | `0.228 ms` | **`0.026 ms`** | `1.101 ms` | `55.40 ms` | **AMAX 胜 Duck-Struct `2.96×` / Duck-JSON `149×`** |
| **`SQ2`** `DISTINCT did` | `17.93 -> 11.34 ms` (`1.58×`) | `22.17 ms` | **`0.017 ms`** | `2.567 ms` | `60.92 ms` | **AMAX 胜 Tantivy-MS `1.96×` & Duck-JSON `5.4×`**；Duck-Struct 赢并行去重 |
| **`SQ3`** `time_us + text<>''` | **`0.93 -> 0.262 ms` (`3.54×`)** | `0.467 ms` | `0.742 ms` | `1.953 ms` | `68.38 ms` | **AMAX 全场 #1！横扫 Tantivy-MS `1.78×`、1Seg `2.83×`、Duck-Struct `7.45×`！** |
| **`SQ4`** `langs[]='en'` | **`1.84 -> 0.415 ms` (`4.45×`)** | `0.027 ms` | **`0.009 ms`** | `1.816 ms` | `55.53 ms` | **AMAX 胜 Duck-Struct `4.38×`**；Tantivy 靠倒排词频直出 |
| **`SQ5`** `embed.$type` | **`1.10 -> 0.286 ms` (`3.83×`)** | `0.151 ms` | **`0.023 ms`** | `1.106 ms` | `56.80 ms` | **AMAX 胜 Duck-Struct `3.87×` / Duck-JSON `199×`** |
| **`SQ6`** `facets[][]` 2D 数组 | **`1.08 -> 0.265 ms` (`4.06×`)** | `0.106 ms` | **`0.073 ms`** | `5.203 ms` | `58.31 ms` | **AMAX 碾压 Duck-Struct `19.6×` / Duck-JSON `220×`！** |
| **`SQ7`** `Union subject` | **`0.007 ms` (1T) / `0.097 ms` (8T)** | `0.147 ms` | `0.022 ms` | `27.11 ms` | `101.95 ms` | **1T `0.007 ms` 全场 #1（快 Duck-Struct `3,873×`！）**；8T 线程派发开销反向放大 |

![Stage 6.12 (Part 2): 8-Client Concurrent Serving QPS & 10 s Mixed HTAP Stress](figures/fig43_stage6_12_concurrent_serving_and_htap.png)

### 13.3 Suite B（`8` 并发客户端服务 QPS，2,965 万次校验） & Suite C（10 秒 `4R+1W` 混合 HTAP）

| 并发负载（`8` 客户端，5 s 持续） | **`ASTRSC05-15K`** (`8C / 1C`) | **`ASTRSC05-4K`** | `Tantivy-MultiSeg` | `Tantivy-1Seg` | `DuckDB-Struct` | `DuckDB-JSON` |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`SQ1`** `GROUP BY` | **`3,544 QPS`** (`5.40×`) | `3,337` (`5.27×`) | `14,319` (`4.15×`) | **`291,137`** (`3.64×`) | `2,433` (`5.86×`) | `17.6` (`4.19×`) |
| **`SQ3`** `range + text<>''` | **`7,304 QPS` (`5.42×`) — 全场 #1！** | `5,503` (`4.56×`) | `2,723` (`5.13×`) | `6,405` (`4.73×`) | `839` (`4.88×`) | `14.4` (`3.79×`) |
| **`SQ6`** `2D facets` | **`4,439 QPS`** (`4.77×`) | `4,443` (`4.99×`) | `22,301` (`4.18×`) | **`50,894`** (`2.95×`) | `360` (`4.65×`) | `16.0` (`4.21×`) |
| **`SQ7`** `Union` | **`810,177 QPS` (`5.20×`) — 全场 #1！** | `205,388` (`5.29×`) | `15,704` (`3.73×`) | `284,716` (`3.54×`) | `36.4` (`3.79×`) | `9.6` (`4.36×`) |
| **`PointLookup`**（全 JSON 点查） | `869` (`5.12×`) | `3,383` (`5.11×`) | `330,391` (`5.25×`) | **`377,311`** (`4.55×`) | `17,970`（4C `36.6k` → 8C 塌缩 `-50%`！） | `18,355`（8C 塌缩） |

- **Suite C（10 秒 `4` 并发读 + `1` 持续 `1k-doc` 落盘写，重启全量核验无丢数）**：
  - **`ASTRSC05-15K` / `4K`**：持续落盘写入 **`44,900` / `44,700 mutations/s`**（`449` / `447` 次 WAL-fsync 提交，**`P50 10.3 / 10.6 ms`**，`56` 次共享借页 Flush 后 **`confiscated_after_bytes == 0`**）——比 **`Tantivy-JSON-MultiSeg`（`2,700 mutations/s`，仅 `27` 次提交，`P50 361.3 ms`）写入快 `16.6×`、提交中位延迟低 `35.0×`！**
  - **诚实暴露下一瓶颈**：由于 10 秒内 AMAX 高速刷出了 **56 个未合并的重叠 L0 Run**（尚未挂后台 L0→L1 自动 Compaction 线程），`LazyBatched` 混合读 QPS 被 56 路归并拉低至 **`36.1 / 33.6 QPS`（`P50 112–116 ms`）**，而仅提交 27 次且开着后台自动 Merge 的 `Tantivy-MultiSeg` 保持 **`703.4 QPS`（`P50 5.70 ms`）**。这与 Stage 5.5→5.6 完全同理——给无模式 `ComponentStack` 加上**后台异步 L0→L1 Compaction 线程**（把活跃 Run 压在 `<= 4` 个）即可同时拿到 `45k/s` 写入与数千 QPS 并发混合读！

---

## 14. Stage 6.13 实证：跨库 746 万真实观测日志多核 E2E 大决战（`http_logs 2.71M` + `BGL 4.75M`，Fig. 44–45）

> **设计规格与原始数据**：[SPEC-STAGE6.13-MULTICORPUS-7M-E2E.md](../SPEC-STAGE6.13-MULTICORPUS-7M-E2E.md) · [Stage 6.13 Raw Report](stage6.13-multicorpus-raw-report.md) · [Footprint CSV](stage6.13-multicorpus-footprint.csv) · [Intra-Query CSV](stage6.13-multicorpus-intra.csv) · [Concurrent QPS CSV](stage6.13-multicorpus-qps.csv)

为验证 `ASTRSC05` 在 Bluesky 之外的跨领域扩展性，我们在 `execute.rs` 中零新增外部依赖地补齐了 3 个通用零装箱算子（`Leaf::sum_int64_selected`、`Leaf::aggregate_int64_sum_by_int64`、`Leaf::filter_str_eq_selected`），并将 **`ASTRSC05-15K`**（100% 无模式）正面怼上 **`Tantivy-0.27.0-JSON`（`MultiSeg` & `1Seg`）** 与 **`DuckDB-2.0.1`（`JSON` & 无损带索引 `Struct`）**，跑满 `bench-data/logbench/` 中的全部 **7,456,709 条真实观测日志**（**Elastic Rally `http_logs` 2,708,746 条原生 NDJSON** + **LogHub `BGL` 4,747,963 条超算 JSON 事件**；加上 Stage 6.12 Bluesky 合计 **840 万真实文档**）。全部 **960 组多核分析样本 100% 精确等价**，全部 **120 组 5 秒并发服务序列（`2,690` 万次实测请求）全部校验通过**。

![Stage 6.13 (Part 1): 7.46M Multi-Corpus Footprint, 8T Ingest & 8T Intra-Query Showdown](figures/fig44_stage6_13_multicorpus_footprint_and_intra.png)

### 14.1 Suite 0：落盘体积 & `8T` 全量构建吞吐（`7,456,709` 条真实文档）

| 数据集 | **`ASTRSC05-15K`**（体积 / `8T` 写入 / `open`） | `Tantivy-MultiSeg` | `Tantivy-1Seg` | `DuckDB-JSON` | `DuckDB-Struct`* | 体积优势 |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **`http_logs` (2.71M)** | **`46.69 MB` / `2.38M docs/s` / `0.46 ms`** | `203.1 MB` / `730k/s` | `182.1 MB` / `457k/s` | `258.2 MB` / `2.58M/s` | `297.5 MB` / `700k/s` | **小 `3.90×–6.37×`！** |
| **`BGL` (4.75M)** | **`49.62 MB` (`10.5 B/doc`!) / `2.00M docs/s` / `0.77 ms`** | `269.9 MB` / `725k/s` | `237.6 MB` / `416k/s` | `492.1 MB` / `2.08M/s` | `545.3 MB` / `661k/s` | **小 `4.79×–10.99×`！** |

### 14.2 Suite A（`8T` 热读中位数 `ms`，960/960 精确等价） & Suite B（`8` 并发客户端服务 QPS，2,690 万次请求）

| 查询 / 负载 | **`ASTRSC05-15K`** (`8T` 延迟 / 加速比) | `Tantivy-MultiSeg` (`8T`) | `Tantivy-1Seg` (`8T`) | `DuckDB-Struct` (`8T`) | `DuckDB-JSON` (`8T`) | **`ASTRSC05` `8C` 服务 QPS（vs 竞品）** |
| :--- | :---: | ---: | ---: | ---: | ---: | :--- |
| **`HQ1`** 2.71M `GROUP status + SUM(size)` | `7.45 ms` (`5.61×`) | `12.25` | `38.37` | **`1.88`** | `96.03` | `151 QPS` (`6.38×`) — 胜 Tantivy `1.6×–1.8×` |
| **`HQ2`** 2.71M `DISTINCT clientip` | `12.50 ms` (`4.12×`) | `10.03` | **`0.001`** | `1.82` | `49.50` | 胜 Duck-JSON `3.96×` |
| **`HQ3`** 2.71M `last-1h SUM(size)` | **`0.058` (2T) / `0.124` (8T) — #1！** | `0.282` | `2.940` | `0.311` | `53.90` | **`65,610 QPS` — 全场 #1（`3.85×` Duck-Struct / `13.3×` Tantivy-MS）！** |
| **`HQ4`** 2.71M `status=404 SUM(size)` | **`0.338 ms` (`2.68×`) — #1！** | `0.662` | `2.979` | `0.997` | `50.59` | **`5,952 QPS` — 全场 #1（`3.16×` Duck-Struct / `3.90×` Tantivy-MS）！** |
| **`HTTP-PointLookup`** (`8C`) | — | — | — | — | — | **`183,387 QPS` (`5.68×`) — 碾压 DuckDB-Struct `9.68×`！**（Tantivy `470k`） |
| **`BQ1`** 4.75M `GROUP BY level` | **`1.44 ms` (`5.40×`)** | `0.089` | **`0.073`** | `3.018` | `86.78` | `746 QPS` (`5.80×`) — 胜 DuckDB-Struct `1.81×` |
| **`BQ2`** 4.75M `DISTINCT node` | `73.39 ms` (`2.90×`) | `32.01` | **`0.092`** | `17.30` | `101.27` | 诚实短板：高基数串行集合并（仍胜 Duck-JSON `1.38×`） |
| **`BQ3`** 4.75M `last-7d GROUP level` | **`0.026` (1T) / `0.089` (8T) — #1！** | `0.238` | `5.043` | `0.370` | `96.51` | **`179,644 QPS` — 全场 #1（`12.6×` Tantivy-MS / `16.5×` Duck-Struct / `21,908×` Duck-JSON）！** |
| **`BQ4`** 4.75M `FATAL -> GROUP comp` | **`1.55 ms` (`4.99×`)** | **`0.579`** | `2.557` | `2.148` | `105.05` | `570 QPS` (`4.79×`) — 8T 单查胜 Duck-Struct `1.39×` & Tantivy-1Seg `1.65×` |
| **`BGL-PointLookup`** (`8C`) | — | — | — | — | — | **`31,153 QPS` (`5.50×`) — 胜 DuckDB-Struct `2.09×`！**（Tantivy `470k–503k`） |

![Stage 6.13 (Part 2): 8-Client Concurrent Serving QPS Across 7.46M Docs](figures/fig45_stage6_13_multicorpus_concurrent_qps.png)

- **跨 3 库（840 万真实文档）核心规律总结**：
  1. **体积与吞吐双杀**：在 271 万 `http_logs` 与 475 万 `BGL` 上，`ASTRSC05-15K` 仅占 **`46.7 MB` / `49.6 MB`（`10.5–17.2 B/doc`，比全部竞品小 `3.9×–11.0×`！）**，8 核写入飙至 **`2.00M–2.38M docs/s`**（快 Tantivy `2.8×–5.2×`、快 DuckDB-Struct `3.0×–3.4×`）；
  2. **时间窗 + 选择性过滤绝对统治**：当主键与时间单调相关时，PageZero Min/Max Zone Map + 零装箱延迟物化让 `ASTRSC05` 在 `HQ3`（`65.6k QPS`）、`HQ4`（`5.95k QPS`）、`BQ3`（`179.6k QPS`）上**横扫全部 5 个引擎**；
  3. **窄/中宽度 JSON 并发点查反杀 DuckDB**：与 232 列超宽 Bluesky 不同，在 5–6 列的 `http_logs` / `BGL` 上，`ASTRSC05` 8 并发点查飙出 **`183.4k` / `31.2k QPS`（线性 `5.5×–5.7×`）**，直接反杀在 8 客户端锁塌缩的 `DuckDB-Struct` **`9.68×` / `2.09×`**！

---

## 15. Stage 6.14 实证：`ASTRSC05` × Apache DataFusion 56.0 无模式 SQL 引擎深度融合（Fig. 46）

> **设计规格与原始数据**：[SPEC-STAGE6.14-DATAFUSION-SCHEMALESS-SQL.md](../SPEC-STAGE6.14-DATAFUSION-SCHEMALESS-SQL.md) · [Stage 6.14 Raw Report & EXPLAIN Plans](stage6.14-datafusion-sql-raw-report.md) · [Pushdown Ablation CSV](stage6.14-sql-pushdown-ablation.csv) · [Multi-Core SQL Showdown CSV](stage6.14-sql-multicore-showdown.csv)

在保持 **`crates/lsm-engine` 100% 零 Arrow / 零 DataFusion 依赖**与 **`ASTRSC01–05` 零磁盘格式变更**的前提下，我们在 **`crates/lsm-table/src/schemaless_sql.rs`** 中把无模式列存 `ASTRSC05` 完整接入了 **Apache DataFusion 56.0**：
- **表级动态契约 + 7 个标准 JSONPath UDF**：`SchemalessTableProvider` 向 SQL 暴露固定逻辑壳 `(_pk: Binary, _doc: Utf8)`，并注册 `json_get_str / i64 / f64 / bool`、`json_contains_str`、`json_get_str_list`（配合标准 `UNNEST`）、`json_type`（全部附带完整 `_doc` 解析兜底实现，保证下推关掉也能 100% 等价运行）；
- **核心改写器 `JsonPathPushdownRule`（自定义 `OptimizerRule`）**：自动遍历 SQL AST，将 `json_get_* / json_contains_str / json_get_str_list / json_type` 改写成裁剪后的虚拟物理列（**`materialize_doc = false`**），把范围/等值/非空/数组包含谓词全部下推到 Leaf（PageZero Zone Map 裁剪 + 延迟物化 `SelectionVector`），并对纯 `json_type` 聚合开启 `page_zero_type_summary = true`（`SQ7` 冷读 **`0` 次 `pread`、`0 B` 列读**！）；
- **多核工作窃取 `SchemalessScanExec` + 零拷贝 Arrow 桥接**：跨 `target_partitions` 共享 `AtomicUsize` Leaf 游标，密集扁平列与 Arrow 共享底层 buffer，全 3 库（`8,400,396` 篇活文档）16 道真实 SQL 查询（含新增 `SQ8` Top-10 活跃发帖用户）在 `1 / 2 / 4 / 8` 线程下 **100% 精确对拍真值与 Fallback 兜底**！

![Stage 6.14: Schemaless ASTRSC05 x Apache DataFusion 56.0 SQL Engine](figures/fig46_stage6_14_datafusion_schemaless_sql.png)

### 15.1 Exp A：`JsonPathPushdownRule` 消融（8 线程热读，Bluesky 1M）

| 查询 | 关下推 Fallback（`_doc` 逐行解析） | **开 `JsonPathPushdownRule`（`materialize_doc=false`）** | 加速倍数 |
| :--- | ---: | ---: | ---: |
| **`SQ1`** `GROUP BY collection` | `698.18 ms` | **`6.59 ms`** | **`106.0×`！** |
| **`SQ3`** `time_us + text <> ''` | `686.19 ms` | **`1.73 ms`** | **`396.4×`！** |
| **`SQ6`** `UNNEST(facets[][])` | `626.97 ms` | **`3.08 ms`** | **`203.9×`！** |
| **`SQ7`** `Union json_type` | `807.08 ms` | **`3.59 ms`**（冷读 **`0` preads / `0 B`！**） | **`225.0×`！** |

### 15.2 Exp B：全 3 库（840 万文档）`8T` 纯 SQL 对决 & `COUNT(DISTINCT)` 8 核逆袭！

| 查询（8 线程热读中位数 `ms`） | **`ASTRSC05 + DataFusion 56 SQL`** | Native Rust `ASTRSC05-15K` | `DuckDB 2.0.1 Struct` | `DuckDB 2.0.1 JSON` | 核心点评 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| **`SQ2`** 1M `COUNT(DISTINCT did)` | **`7.21 ms`** | `11.34` | `2.57` | `60.92` | **比 Native Rust 快 `1.57×`，胜 Duck-JSON `8.45×`！** |
| **`SQ3`** 1M `time_us + text <> ''` | **`1.05 ms`** | `0.26` | `1.95` | `68.38` | **纯无模式 SQL 胜静态 DuckDB-Struct `1.85×` / Duck-JSON `65×`！** |
| **`SQ4`** 1M `langs[]='en'` | **`0.96 ms`** | `0.42` | `1.82` | `55.53` | **纯 SQL 胜静态 DuckDB-Struct `1.90×` / Duck-JSON `58×`！** |
| **`SQ6`** 1M `UNNEST(facets[][])` | **`2.40 ms`** | `0.27` | `5.20` | `58.31` | **纯 SQL 胜静态 DuckDB-Struct `2.17×` / Duck-JSON `24×`！** |
| **`SQ7`** 1M `Union subject` | **`2.71 ms`** | `0.10` | `27.11` | `101.95` | **纯 SQL 胜静态 DuckDB-Struct `10.0×` / Duck-JSON `38×`！** |
| **`SQ8`** 1M `WHERE + GROUP + Top-10` | **`1.74 ms`**（冷 `6.03 ms`） | — | — | — | **完整关系 SQL（过滤+聚合+排序+TopK）亚 2 ms！** |
| **`HQ1`** 2.71M `GROUP status + SUM(size)` | **`4.37 ms`** | `7.45` | `1.88` | `96.03` | **比 Native Rust 快 `1.71×`！胜 Duck-JSON `22.0×`！** |
| **`HQ2`** 2.71M `COUNT(DISTINCT ip)` | **`7.59 ms`** (`4.23×`) | `12.50` | `1.82` | `49.50` | **比 Native Rust 快 `1.65×`，胜 Duck-JSON `6.53×`！** |
| **`HQ3`** 2.71M `last-1h SUM(size)` | **`0.28 ms` (2T) / `0.33` (8T)** | `0.12` | `0.31` | `53.90` | 冷读仅 `6` 次 `pread` (`96 KB`)，与 Duck-Struct 持平、胜 Duck-JSON `163×`！ |
| **`BQ2`** 4.75M `COUNT(DISTINCT node)` | **`14.81 ms` — 逆袭反杀！** | `73.39` | `17.30` | `101.27` | **比 Native Rust 暴涨 `4.96×`，并直接反杀静态 DuckDB-Struct `1.17×`！** |
| **`BQ3`** 4.75M `last-7d GROUP level` | **`0.42 ms` (1T) / `0.54` (8T)** | `0.09` | `0.37` | `96.51` | 冷读仅 `2` 次 `pread` (`4.68 KB`)，胜 Duck-JSON `179×`！ |

- **诚实观测（Arrow 字符串表示消融）**：在 3 库各 240k 行实测中，因为 JSONPath UDF 声明返回 `Utf8`，强行让扫描输出 `Dictionary(UInt32, Utf8)` 或 `Utf8View` 再在输入端强转 `Utf8` 反而引入拷贝开销，直接输出零拷贝共享 buffer 的 `Utf8` 在 6/6 保类型对比中全部最快；但代价是 `SQ1`（`4.95 vs 0.37 ms`）与 `BQ1`（`15.54 vs 1.44 ms`）等超低基数 `GROUP BY` 需将字典页展开为 `Utf8`，不如 Native Rust 直接在 `dict_id` 上计数——这精准指明了下一步把 UDF 返回类型升级为原生 `Dictionary(UInt32, Utf8)` 的演进方向！

---

## 16. Stage 6.15 实证：DataFusion 56.0 并发 SQL 服务、复杂关系 SQL、字典直算 `GROUP BY` 与后台异步 Compaction 活表 HTAP（Fig. 47–48）

> **设计规格与原始数据**：[SPEC-STAGE6.15-DATAFUSION-FULL-SQL-AND-LIVE-HTAP.md](../SPEC-STAGE6.15-DATAFUSION-FULL-SQL-AND-LIVE-HTAP.md) · [Stage 6.15 Raw Report & EXPLAIN Plans](stage6.15-full-sql-htap-raw-report.md) · [Concurrent SQL Serving CSV](stage6.15-sql-concurrent-qps.csv) · [Relational SQL CSV](stage6.15-relational-sql.csv) · [Live HTAP SQL CSV](stage6.15-live-htap-sql.csv)

针对 Stage 6.14 暴露的低基数字典展开开销、以及 Stage 6.12 混合 HTAP 缺少后台 Compaction 与活表 SQL 的两大缺口，我们在继续保持 **`crates/lsm-engine` 零新增依赖（100% 无 Arrow/DataFusion）** 与 **`ASTRSC01–05` 零磁盘格式变更**的前提下，一次性补齐四块生产级闭环能力：
1. **原生 `Dictionary(UInt32, Utf8)` 直推 `GROUP BY`**：在 `JsonPathPushdownRule` 中识别纯低基数字符串分组键，让 `SchemalessScanExec` 直接将 `ASTRSC05` 的 `DictBytes`（字典值 + `u32` IDs）零展开封装成 Arrow `DictionaryArray<UInt32Type>` 喂入 DataFusion `AggregateExec`，仅在 `Aggregate` 之上插入一次 `CAST(... AS Utf8)` 输出转换（`EXPLAIN` 实证）；
2. **Suite 1 — 跨 3 库（840 万活文档）高并发 DataFusion SQL 服务 QPS（`1 / 4 / 8` 客户端，5 s 热读）**：覆盖 11 道真实查询，同时对比每请求完整规划（`DataFusion-56-SQL`）与复用物理计划（`DataFusion-56-Prepared`），正面迎战 `DuckDB 2.0.1 Struct` 与 `DuckDB 2.0.1 JSON`；
3. **Suite 2 — 复杂关系 SQL 8 核对决（`RQ1`–`RQ4`，Tantivy 无法原生执行的 `HASH JOIN` / `ROW_NUMBER()` 窗口 / `HAVING`）**：`1 / 4 / 8` 线程冷/热读共 216 组样本，三引擎 100% 逐行有序精确等价；
4. **Suite 3 — 后台异步 Zero-Reparse L0→L1 Compaction + `LiveSchemalessTableProvider` 活表 HTAP SQL**：在 `10.0 s` 4 读者 + 1 写者（每 1k 变更持久化 WAL `fsync`）高压风暴下，让 4 个 DataFusion 56.0 并发 SQL 读者直接查询无锁 `Arc<ComponentStack>` 快照并实时合并 MemTable + L0 + 后台异步归并产出的 L1！

![Stage 6.15 (Part 1): 8-Client Concurrent SQL Serving QPS & Dictionary-Direct GROUP BY](figures/fig47_stage6_15_sql_concurrent_qps_and_dict.png)

### 16.1 字典直推 `GROUP BY` 同轮消融（`8T` 热读，12 组交替配对）

| 查询 | Stage 6.14 热读（含规划） | Stage 6.15 `Utf8` 基准 | **Stage 6.15 `Dictionary(UInt32, Utf8)`** | 同轮净加速 |
| :--- | ---: | ---: | ---: | ---: |
| **`SQ1`** Bluesky 944k `GROUP BY collection` | `4.946 ms` | `4.391 ms` | **`2.313 ms`** | **`1.90×`！** |
| **`BQ1`** BGL 4.75M `GROUP BY level` | `15.544 ms` | `14.458 ms` | **`6.675 ms`** | **`2.17×`！** |

`EXPLAIN` 清晰显示 `SchemalessScanExec` 直接产出 `Dictionary(UInt32, Utf8)` 进入两阶段 `Partial -> FinalPartitioned` `AggregateExec`，直到顶层 `ProjectionExec` 才对少量分组结果做 `CAST`——零磁盘改动、零额外依赖，直接砍掉约一半 CPU 时间！

### 16.2 Suite 1：8 客户端并发 SQL 服务 QPS（`5.0 s` 热读，1 线程/客户端，全 3 库 840 万文档）

| 语料 / 查询 | **`DataFusion-56-SQL`** (`8C`) | **`DataFusion-56-Prepared`** (`8C`) | `DuckDB-2.0.1-Struct` (`8C`) | `DuckDB-2.0.1-JSON` (`8C`) | 结论（vs 静态 `DuckDB-Struct` / `DuckDB-JSON`） |
| :--- | ---: | ---: | ---: | ---: | :--- |
| Bluesky **`SQ1`** | `438.0` | `445.6` | **`2,432.8`** | `17.6` | Duck-Struct 胜 `5.5×`；DF 胜 JSON **`25.3×`** |
| Bluesky **`SQ3`** | `1,553.2` | **`1,647.6`** | `838.6` | `14.4` | **DF 无模式 SQL 胜静态 Struct `1.96×` / JSON `114×`！** |
| Bluesky **`SQ6`** | `479.2` | **`533.2`** | `360.2` | `16.0` | **DF 胜静态 Struct `1.48×` / JSON `33.3×`！** |
| Bluesky **`SQ7`** | `494.6` | **`502.2`** | `36.4` | `9.6` | **DF 胜静态 Struct `13.8×` / JSON `52.3×`！** |
| Bluesky **`SQ8`** (Top-10) | **`1,276.0`** | `1,259.4` | `813.4` | `16.0` | **DF 胜静态 Struct `1.57×` / JSON `79.8×`！** |
| `http_logs` **`HQ1`** | `250.2` | `262.4` | **`738.2`** | `10.4` | Duck-Struct 胜 `2.8×`；DF 胜 JSON **`25.2×`** |
| `http_logs` **`HQ3`** (1h) | `13,933.8` | **`27,986.0`** | `17,036.6` | `19.2` | **Prepared 胜静态 Struct `1.64×`（Duck 4C→8C 回退）/ JSON `1,458×`！** |
| `http_logs` **`HQ4`** (404) | `1,078.4` | `585.6` | **`1,882.6`** | `17.6` | Duck-Struct 胜 `1.75×`；DF 胜 JSON **`61.3×`** |
| `BGL` **`BQ1`** | `74.2` | `99.6` | **`411.0`** | `9.6` | Duck-Struct 胜 `4.1×`；DF 胜 JSON **`10.4×`** |
| `BGL` **`BQ3`** (7d) | `18,544.8` | **`46,831.2`** | `10,867.2` | `8.2` | **Prepared 胜静态 Struct `4.31×`（SQL `1.71×`）/ JSON `5,711×`！** |
| `BGL` **`BQ4`** (`FATAL`) | `311.8` | `317.6` | **`684.4`** | `9.6` | Duck-Struct 胜 `2.15×`；DF 胜 JSON **`33.1×`** |

- **关键发现**：在纯 SQL 服务模式下，无模式 `ASTRSC05 + DataFusion 56.0` **11/11 全胜 `DuckDB-JSON`（`10.4×` 至 `5,711×`）**，并在 **6/11 负载上反杀静态预拆列 `DuckDB-Struct`（`SQ3/SQ6/SQ7/SQ8/HQ3/BQ3`）**；同时在亚毫秒时间窗查询（`HQ3` / `BQ3`）上清晰量化了 DataFusion 每次 SQL 规划的固定税——复用物理计划 `Prepared` 直接带来 **`2.0×–2.5×` QPS 跃升**（`BQ3` 飙至 **`46,831 QPS`**，而 DuckDB 在 4C→8C 时因内部竞争不升反降：`17.6k -> 10.9k`）。

![Stage 6.15 (Part 2): Complex Relational SQL (8T) & 10 s Live Mixed HTAP with BgCompaction + DataFusion SQL](figures/fig48_stage6_15_relational_sql_and_live_htap.png)

### 16.3 Suite 2：复杂关系 SQL 8 核对决（`RQ1`–`RQ4`，216/216 样本 100% 精确对拍）

| 查询 | 负载语义（Tantivy 无法原生执行） | **`ASTRSC05 + DataFusion 56`** (`8T` 冷 / 热) | `DuckDB-2.0.1-Struct` (`8T` 冷 / 热) | `DuckDB-2.0.1-JSON` (`8T` 冷 / 热) | 结论 |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **`RQ1`** | Bluesky 1M `HASH JOIN` 15 行维表 + 时间窗 + 加权聚合 | `3.55 / 1.734 ms` | **`3.25 / 1.533 ms`** | `73.60 / 64.89 ms` | 与静态 Struct 几乎打平（`+0.20 ms`）；**胜 JSON `37.4×`！** |
| **`RQ2`** | Bluesky 1M `ROW_NUMBER() OVER (PARTITION BY col ORDER BY time_us DESC, pk ASC)` Top-3 | `83.09 / 77.492 ms` | **`76.24 / 77.472 ms`** | `332.9 / 248.72 ms` | **1T（`226 vs 281 ms`）与 4T（`87.9 vs 90.0 ms`）反杀 Struct，8T `0.02 ms` 精确平手；胜 JSON `3.21×`！** |
| **`RQ3`** | `http_logs` 2.71M `GROUP BY ip HAVING SUM(size) > 10MB Top-20` | `14.94 / 7.833 ms` | **`3.48 / 3.086 ms`** | `122.7 / 112.92 ms` | Duck-Struct 胜 `2.54×`；**胜 JSON `14.4×`！** |
| **`RQ4`** | `BGL` 4.75M `HASH JOIN` 级别维表 + `COUNT(DISTINCT node)` + `HAVING >= 100` | `42.99 / 31.777 ms` | **`10.96 / 10.059 ms`** | `279.9 / 277.29 ms` | Duck-Struct 胜 `3.16×`；**胜 JSON `8.73×`！** |

### 16.4 Suite 3：后台异步 Zero-Reparse Compaction 与活表 HTAP SQL（`10.0 s`，4 读者 + 1 持久化写者）

| 引擎配置（Bluesky 1M 基表 + 每 1k 变更 WAL `fsync`） | 混合读 QPS | 持久化写吞吐 | Flush / Compaction 次数 | 峰值 / 最终磁盘 Run 数 | 借页峰值 / 结束残留 | 重开恢复活文档数 |
| :--- | ---: | ---: | :---: | :---: | :---: | ---: |
| `ASTRSC05-15K-NoCompact`（Native 读者） | `32.6 QPS` | **`47,300 ops/s`** | `59 / 0` | `60 / 60` | `2.61 MB / 0 B` | `1,062,187` |
| **`ASTRSC05-15K-BgCompact`**（Native 读者） | **`38.6 QPS`** (`+18.4%`) | `43,100 ops/s` | `54 / 13` | **`9 / 4`** | `6.47 MB / 0 B` | `1,051,687` |
| **`ASTRSC05-15K-BgCompact-DataFusionSQL`**（4 个活表 SQL 读者） | **`33.2 QPS`** | **`46,200 ops/s`** (`17.1×` Tantivy!) | `57 / 14` | **`9 / 3`** | **`6.54 MB / 0 B`** | `1,059,437` |
| *历史参考：`Tantivy-0.27.0-JSON-MultiSeg`（Stage 6.12）* | *`703.4 QPS`* | *`2,700 ops/s`* | — | — | — | — |

- **诚实架构洞察（MOR vs. MOW 的真正分水岭）**：
  - 后台异步 Zero-Reparse L0→L1 Compaction 把磁盘 Run 数从 `60` 压到了 **`3–4`（峰值仅 `9`）**，且 4 个活表 DataFusion SQL 读者与 1 个高频 WAL `fsync` 写者并跑 10 秒维持了 **`46,200 ops/s`（`17.1×` 于 Tantivy 的 `2,700 ops/s`！）**、**`0 B` 借页泄漏**与 **100% 重开后全量等价**；
  - 但为什么磁盘 Run 从 `60 -> 3` 后读 QPS 仅从 `32.6 -> 38.6 QPS`（`+18.4%`），而没有一举冲破 `1,000+ QPS`？原因非常深刻且诚实：每次提交的 500 条随机历史更新均匀散布在 `943.7k` 行静态 `base` 表里，因此在当前的 **Merge-on-Read (`LazyBatched`)** 架构下，只要 `base` 未被重做，每次读都必须把 `base` 与 `L1` 的 `~1.05M` 个主键做一遍 k 路归并（单次 `~100 ms`）！这也为 **Stage 7** 指出了最锋利的下一步架构跃迁：在 `ASTRSC05` 的 `base` Leaf 上引入类似 Stage 2/2.6 的 **Merge-on-Write (`MutableBitmap` 原地失效位图)**，在 Flush/Compaction 写入时顺手把 `base` 中被覆盖的旧行打上失效 bit，从而彻底免去读路径上的百万主键归并——让无模式 HTAP 活表 SQL 在保持 `45k+ ops/s` 写入的同时，把混合读 QPS 一举推过 `3,000+ QPS`！

---

## 17. Stage 6.16 实证：Merge-on-Write (`MutableBitmap`) 活表 HTAP 彻底破壁——`41.0×` 读暴涨与 Tantivy 全面双杀（Fig. 49）

> **设计规格与原始数据**：[SPEC-STAGE6.16-MOW-LIVE-HTAP.md](../SPEC-STAGE6.16-MOW-LIVE-HTAP.md) · [Stage 6.16 Raw Report & EXPLAIN Plans](stage6.16-mow-htap-raw-report.md) · [Live HTAP Showdown CSV](stage6.16-mow-live-htap.csv) · [Update-Ratio Sweep CSV](stage6.16-mow-update-sweep.csv)

针对 Stage 6.15 暴露的 MOR（Merge-on-Read）`~100 ms` 百万主键归并墙，我们在 **`crates/lsm-engine/src/schemaless/mow.rs`**、**`snapshot.rs`**、**`reconcile.rs`** 与 **`crates/lsm-table/src/schemaless_sql/`** 中将陈洛（Chen Luo）第四章的 **`MutableBitmap` + 算法 3 `SideFile` Compaction 并发控制** 直接融进了无模式列存 `ASTRSC05`（继续保持 **`crates/lsm-engine` 0 新增外部依赖**、**`ASTRSC01–05` 0 磁盘格式变更**，且所有 CRC32 `.bmap` 检查点严格存放在 `SnapshotStore` 的 `root` 内，绝不污染共享 `base` 文件）：

- **版本化写时复制 `LeafMask` / `TableBitmap`（100% 无锁 MVCC 快照隔离）**：提交时脱锁调用 Stage 6.11 `lookup_sorted_keys_physical` 探测 `base + runs`（`seq >= entry_seq` 精确防 ABA），仅对命中的 Leaf 做 CoW 克隆（`< 15 µs`）并原子发布新快照，彻底杜绝旧 generation 读者读到未来失效位；
- **Chen Luo 算法 3 `SideFile` 后台 Compaction**：一次性归并当前全部 `runs`（起点零更新盘 Run），归并期间把并发写入的 `(key, seq)` 记录进 `side_log`，切入 `L1_new` 前用 `initial_mem ∪ side_log` 补打失效位图并落盘 CRC32 `mow-*.bmap`（若崩溃丢失 `.bmap` 自动按 Run 精确重建）；
- **读路径零归并 + 活表 SQL 全加速**：MOW 模式下 `ComponentStack` 与 `LiveSchemalessTableProvider` 完全跳过 `lazy_selections()` / `merge_keys()`（**0 次 `KeySeqBlock` 读、0 `BinaryHeap`**），先走 PageZero Zone Map 裁剪，`SQ7` 走 `PageZero - deleted_ordinals` 稀疏减法，并为活表开启 `Dictionary(UInt32, Utf8)` 直推 `GROUP BY`（`EXPLAIN` 实证 `leaves=live (MOW)`）。

![Stage 6.16: Merge-on-Write (MutableBitmap) Live Schemaless HTAP Revenge](figures/fig49_stage6_16_mow_live_htap_revenge.png)

### 17.1 Suite 1：10 秒五路活表 HTAP 正面对决（Bluesky 1M，`4R + 1W`，每批 1k 变更持久化 WAL `fsync`）

| 引擎（`500` 更新 / `375` 插入 / `125` 删除每批，`FLUSH_AT=8,000`，`trigger=4`） | 活表读 QPS | 读延迟 `P50 / P95 / P99` | 持久化写吞吐 | 写提交 `P50 / P99` | Flush / Compaction / 最终 Run | 借页残留 / 验证读数 |
| :--- | ---: | :---: | ---: | :---: | :---: | :---: |
| `ASTRSC05-15K-BgCompact-MOR`（Native 基线） | `47.4 QPS` | `87.29 / 115.48 / 145.51 ms` | `46,200 ops/s` | `11.04 / 67.25 ms` | `57 / 14 / 3` | `0 B` / `478` |
| `ASTRSC05-15K-BgCompact-MOR-DataFusionSQL` | `35.6 QPS` | `110.05 / 156.97 / 173.98 ms` | `46,300 ops/s` | `10.71 / 66.26 ms` | `58 / 14 / 4` | `0 B` / `360` |
| **`ASTRSC05-15K-BgCompact-MOW`（Native）** | **`1,942.3 QPS` (`41.0×`!)** | **`2.15 / 3.90 / 5.28 ms` (`40.6×`!)** | **`44,700 ops/s`** (`-3.2%`) | `10.72 / 70.54 ms` | `56 / 14 / 2` | **`0 B` / `19,427`!** |
| **`ASTRSC05-15K-BgCompact-MOW-DataFusionSQL`** | **`244.5 QPS` (`6.87×`!)** | `15.95 / 27.72 / 40.47 ms` | `43,200 ops/s` | `10.55 / 82.72 ms` | `54 / 13 / 4` | **`0 B` / `2,449`!** |
| **`ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared`** | **`267.2 QPS` (`7.51×`!)** | **`15.09 / 23.09 / 33.98 ms`** | **`46,300 ops/s` (`0.0%` 损耗!)** | **`9.98 / 70.36 ms`** | `58 / 14 / 4` | **`0 B` / `2,676`!** |
| *历史参考：`Tantivy-0.27.0-JSON-MultiSeg`（Stage 6.12）* | *`703.4 QPS`* | — | *`2,700 ops/s`* | — | — | — |

- **里程碑级双杀**：**`ASTRSC05-15K-BgCompact-MOW`** 以 **`1,942.3 QPS`（`41.0×` 暴涨、`P50 2.15 ms`、`P99 5.28 ms`）** 与 **`44,700 mutations/s`**，在无模式 JSON 活表 HTAP 战场上首次**同时双杀 `Tantivy-0.27.0-JSON-MultiSeg`：活表读快 `2.76×`、持久化写快 `16.6×`！**
- **DataFusion 56.0 活表 SQL 彻底消除归并墙**：`DataFusionPrepared` 暴涨 **`7.51×`** 至 **`267.2 QPS`（`P50 15.09 ms`，写吞吐 `46,300 ops/s` 零损耗）**，已经逼近静态只读单线程 DataFusion SQL 的全表执行上限（~`10–15 ms`）；全套测试共 **`71,796` 次并发读 100% 精确匹配 pinned generation 真值**，且所有 MOW 实例在保留 `.bmap` 与删除 `.bmap`（强制崩溃重建）两种重开路径下全部通过 `192` 主键 + `4` 道 SQL 完整校验！

### 17.2 Suite 2：更新比例敏感性扫描（`0% / 20% / 50% / 100%`，`5.0 s`，`4R + 1W`）

| 更新比例（每批 1k 变更） | Native MOW 读 QPS (`P50`) | Native MOW 写吞吐 | DataFusion Prepared 读 QPS (`P50`) | DataFusion Prepared 写吞吐 |
| :---: | :---: | ---: | :---: | ---: |
| **`0%`**（纯追加 `1,000 ins`） | **`2,393.0 QPS`** (`1.71 ms`) | **`61,400 ops/s`** | `259.4 QPS` (`15.92 ms`) | **`64,600 ops/s`** |
| **`20%`**（`200 upd / 750 ins / 50 del`） | `1,655.0 QPS` (`2.44 ms`) | `48,000 ops/s` | `272.2 QPS` (`15.30 ms`) | `55,800 ops/s` |
| **`50%`**（`500 upd / 375 ins / 125 del`） | `1,937.2 QPS` (`2.15 ms`) | `44,600 ops/s` | `296.2 QPS` (`14.10 ms`) | `48,200 ops/s` |
| **`100%`**（纯原地改删 `800 upd / 200 del`） | **`2,131.6 QPS`** (`2.00 ms`) | `39,800 ops/s` | **`330.2 QPS`** (`12.65 ms`) | `45,400 ops/s` |

- **诚实权衡量化**：从纯追加（`0%`）走到极端纯原地改删（`100%`），由于每批 1,000 个主键全部需要探测 `base + L1` 的 `KeySeqBlock`，写吞吐平滑回落 `-30% ~ -35%`（`61.4k–64.6k` → **`39.8k–45.4k ops/s`**，依然是 Tantivy 的 `15×–17×`！），而活表读 QPS 全程坚如磐石（Native MOW **`1,655–2,393 QPS`**、DataFusion Prepared **`259–330 QPS`**），彻底告别 MOR 时代的读悬崖！

---

## 18. Stage 6.17 实证：全 3 库（840 万文档）五引擎多端 E2E 活表 HTAP 与复杂关系 SQL 总决战（Fig. 50–51）

> **设计规格与原始数据**：[SPEC-STAGE6.17-GRAND-MULTICLIENT-E2E.md](../SPEC-STAGE6.17-GRAND-MULTICLIENT-E2E.md) · [Stage 6.17 Raw Report](stage6.17-grand-multiclient-e2e-raw-report.md) · [Suite A Live HTAP CSV](stage6.17-live-htap-scaling.csv) · [Suite B Relational QPS CSV](stage6.17-relational-concurrent-qps.csv) · [Suite C Multi-Corpus HTAP CSV](stage6.17-multicorpus-live-htap.csv)

在 Stage 6.16 完成 MOW 活表破壁后，我们将 **5 大引擎**（`ASTRSC05-15K-MOW`、`ASTRSC05-15K-MOW-DataFusionPrepared`、`Tantivy-0.27.0-JSON-MultiSeg`、`DuckDB-2.0.1-Struct`、`DuckDB-2.0.1-JSON`）放入同一套**全多端 E2E 擂台**，覆盖全部 **8,400,396 篇真实文档**（Bluesky 1M + `http_logs` 2.71M + `BGL` 4.75M）：
- 所有活表压测使用 **Rust 导出的同一套确定性批次流**，全部 **36,972 条活表读观测**逐条校验 pinned generation 真值，**DuckDB 0 读写冲突**，全部 23 组活表重开校验 100% 匹配终态文档数与查询结果，全部 **20,274 次并发复杂关系 SQL** 100% 逐行有序等价（注：本轮部分 Rust 活表测试与全量单元测试存在时间重叠，因此 Rust 侧数据实为保守下界）。

![Stage 6.17 (Part 1): Grand 5-Engine Multi-Client Live HTAP Showdown](figures/fig50_stage6_17_grand_live_htap_showdown.png)

### 18.1 Suite A：Bluesky 1M 多端活表 HTAP（`4R+1W` & `8R+1W`，Offered `6,400 ops/s`，含 `SQ8` Top-10 与活表 `HASH JOIN RQ1`）

| 负载 / 读者数 | 引擎 | 活表读 QPS | 读 `P50 / P95` ms | 实得写吞吐（目标 `6,400`） | 写 `P50` ms | 64 批总耗时 |
| :---: | :--- | ---: | :---: | ---: | ---: | ---: |
| **A1 / `4R`** | **`ASTRSC05-15K-MOW`** | **`538.0 QPS`** | **`3.51 / 24.91`** | **`6,400` (`100%`!)** | **`15.9`** | **`9.95 s`** |
| **A1 / `4R`** | **`ASTRSC05-15K-MOW-DataFusionPrepared`** | **`256.1 QPS`** | **`15.17 / 25.28`** | **`6,400` (`100%`!)** | **`13.9`** | **`9.93 s`** |
| A1 / `4R` | `DuckDB-2.0.1-Struct` | `44.5 QPS` | `24.33 / 416.70` | `2,300`（掉队 `2.8×`） | `411.3` | `19.58 s` |
| A1 / `4R` | `Tantivy-0.27.0-JSON-MultiSeg` | `57.3 QPS` | `11.01 / 336.21` | `900`（掉队 `7.1×`） | `1,066.0` | `61.58 s` |
| A1 / `4R` | `DuckDB-2.0.1-JSON` | `9.6 QPS` | `368.9 / 616.85` | `6,300` | `156.4` | `10.10 s` |
| **A1 / `8R`** | **`ASTRSC05-15K-MOW`** | **`971.1 QPS` (`1.81×`!)** | **`3.78 / 30.55`** | **`6,400` (`100%`!)** | **`21.1`** | **`9.97 s`** |
| **A1 / `8R`** | **`ASTRSC05-15K-MOW-DataFusionPrepared`** | **`353.2 QPS` (`1.38×`!)** | **`20.77 / 41.24`** | **`6,300`** | **`18.7`** | **`10.01 s`** |
| A1 / `8R` | `DuckDB-2.0.1-Struct` | `70.0 QPS` | `33.06 / 481.12` | `1,900` | `466.2` | `22.31 s` |
| A1 / `8R` | `Tantivy-0.27.0-JSON-MultiSeg` | `61.9 QPS` | `17.36 / 638.59` | `1,300` | `760.4` | `40.17 s` |
| A1 / `8R` | `DuckDB-2.0.1-JSON` | `12.7 QPS` | `573.6 / 906.51` | `4,200` | `228.7` | `12.81 s` |
| **A2 (`+RQ1 JOIN`) / `4R`** | **`ASTRSC05-15K-MOW-DataFusionPrepared`** | **`266.9 QPS`** | **`13.77 / 25.60`** | **`6,400` (`100%`!)** | **`15.0`** | **`9.93 s`** |
| A2 (`+RQ1 JOIN`) / `4R` | `DuckDB-2.0.1-Struct` | `49.3 QPS` | `19.11 / 414.85` | `2,200` | `425.7` | `22.48 s` |
| A2 (`+RQ1 JOIN`) / `4R` | `DuckDB-2.0.1-JSON` | `9.9 QPS` | `365.7 / 604.24` | `6,300` | `154.7` | `10.01 s` |

- **Bluesky 1M 活表全维度碾压**：在 `8R+1W` 下，**`ASTRSC05-15K-MOW` 飙出 `971.1 QPS`（胜 `DuckDB-Struct` `13.9×`、胜 `Tantivy` `15.7×`、胜 `DuckDB-JSON` `76.5×`）** 且 100% 吃满 `6,400 ops/s` 写入；而带 **`SQ8` Top-10 与活表 `HASH JOIN (RQ1)`** 的 **`DataFusionPrepared`** 飙出 **`266.9 QPS`（`P95 25.6 ms`）**，比静态预拆列 **`DuckDB-Struct` 快 `5.41×` 读、`16.2×` 低 P95、`2.91×` 写、`28.3×` 低提交 P50**（`Tantivy` 无法执行 `HASH JOIN`）！

### 18.2 Suite C：746 万日志库活表 HTAP（`http_logs` 2.71M & `BGL` 4.75M，`4R+1W`，Offered `8,000 ops/s`）

| 语料 | 引擎 | 活表读 QPS | 读 `P95` ms | 实得写吞吐（目标 `8,000`） | 40 批总耗时 | 核心点评 |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| **`BGL` 4.75M** | **`ASTRSC05-15K-MOW`** | **`374.6`** | **`19.48`** | **`8,000` (`100%`!)** | **`4.93 s`** | **读胜 Duck-Struct `4.81×` / Duck-JSON `58.5×`，写胜 Tantivy `6.67×`！** |
| **`BGL` 4.75M** | **`ASTRSC05-15K-MOW-DataFusionPrepared`** | **`151.6`** | `58.86` | **`8,000` (`100%`!)** | **`4.93 s`** | **纯活表 SQL 读写双杀 DuckDB-Struct (`1.95×` 读 / `2.67×` 写)！** |
| `BGL` 4.75M | `Tantivy-0.27.0-JSON-MultiSeg` | `627.6` | `27.32` | `1,200`（掉队 `6.67×`） | `28.08 s` | Fast-field 读最快，但写入严重积压 |
| `BGL` 4.75M | `DuckDB-2.0.1-Struct` / `JSON` | `77.8` / `6.4` | `180.6` / `664.6` | `3,000` / `8,000` | `10.72` / `4.99 s` | Struct 写掉队 `2.67×`；JSON 读仅 `6.4 QPS` |
| **`http_logs` 2.71M** | **`ASTRSC05-15K-MOW`** | **`170.4`** | `70.30` | **`8,000` (`100%`!)** | **`4.95 s`** | **唯一同时满足 100% `8k/s` 写 SLA + 高 QPS 读！** |
| **`http_logs` 2.71M** | **`ASTRSC05-15K-MOW-DataFusionPrepared`** | **`126.0`** | `93.49` | **`8,000` (`100%`!)** | **`4.93 s`** | **胜 Duck-JSON 读 `13.7×`，写胜 Struct `2.35×` / Tantivy `4.44×`！** |
| `http_logs` 2.71M | `DuckDB-2.0.1-Struct` | `254.2` | `47.63` | `3,400`（掉队 `2.35×`） | `8.64 s` | 扁平列读领跑，但写入掉队 `2.35×` |
| `http_logs` 2.71M | `Tantivy-0.27.0-JSON-MultiSeg` / `DuckDB-JSON` | `173.2` / `9.2` | `70.4` / `599.5` | `1,800` / `8,000` | `14.40` / `4.97 s` | Tantivy 写掉队 `4.44×`；Duck-JSON 读仅 `9.2 QPS` |

![Stage 6.17 (Part 2): Multi-Client Concurrent Complex Relational SQL Serving (1/4/8 Clients)](figures/fig51_stage6_17_relational_concurrent_sql.png)

### 18.3 Suite B：复杂关系 SQL 多端并发服务（`1 / 4 / 8` 客户端，5 s 热读，`Tantivy N/A`）

| 语料 / 查询 | **`DataFusion-56-Prepared`** (`1C / 4C / 8C` QPS) | `DuckDB-2.0.1-Struct` (`1C / 4C / 8C` QPS) | `DuckDB-2.0.1-JSON` (`1C / 4C / 8C` QPS) | 结论 |
| :--- | :---: | :---: | :---: | :--- |
| Bluesky **`RQ1`** (`HASH JOIN`) | **`190.6` / `520.4` / `677.8`** (`3.56×`) | `152.8` / `351.6` / **`804.4`** | `3.4` / `10.4` / `11.0` | **DF 在 `1C` (`1.25×`) 与 `4C` (`1.48×`, P95 低 `2.2×`) 反杀静态 Struct；`8C` 胜 JSON `61.6×`！** |
| Bluesky **`RQ2`** (`ROW_NUMBER()`) | **`2.6`** / `5.4` / `8.0` (`3.08×`) | **`2.6`** / **`8.8`** / **`11.2`** | `1.0` / `2.4` / `3.2` | `1C` 与 Struct 精确平手；`8C` 胜 JSON **`2.50×`** |
| `http_logs` **`RQ3`** (`HAVING Top-20`) | `8.6` / `29.8` / `52.2` (**`6.07×`**) | **`95.0` / `334.8` / `480.4`** | `2.0` / `7.2` / `8.0` | DF 线性扩展 `6.07×`、胜 JSON **`6.53×`**；静态 Struct 统治高密度 IP 聚合 |
| `BGL` **`RQ4`** (`JOIN + DISTINCT`) | `1.6` / `5.0` / `7.8` (**`4.88×`**) | **`26.6` / `92.8` / `128.8`** | `1.0` / `2.4` / `3.2` | DF 扩展 `4.88×`、胜 JSON **`2.44×`**；静态 Struct 统治高密度 `DISTINCT` |

---

## 19. 复现命令

```bash
# 1. 运行全部 111 个测试与严格 Clippy 检查
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 2. 复现 Bluesky 1M + http_logs 2.71M + BGL 4.75M 全套 Stage 6–6.17 压测、多核 E2E、DataFusion SQL 与五引擎多端活表 HTAP 总决战
cargo build --release -p lsm-schemaless-bench
source_data=bench-data/jsonbench-run
log_data=bench-data/logbench
rust_work=bench-data/stage6-work
duck_work=bench-data/stage6-duck

uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --source "$source_data" --work "$duck_work" --phase build
for phase in flush compact verify pax query; do
  target/release/lsm-schemaless-bench "$phase" "$source_data" "$rust_work"
done
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --work "$duck_work" --phase measure
target/release/lsm-schemaless-bench stress "$source_data" "$rust_work"
target/release/lsm-schemaless-bench poison "$source_data" "$rust_work"
target/release/lsm-schemaless-bench stage67 "$source_data" "$rust_work"
target/release/lsm-schemaless-bench stage68 "$source_data" "$rust_work"
target/release/lsm-schemaless-bench stage69 "$source_data" "$rust_work"
target/release/lsm-schemaless-bench stage610 "$source_data" "$rust_work"
target/release/lsm-schemaless-bench stage611 "$source_data" "$rust_work"
target/release/lsm-schemaless-bench stage612 "$source_data" "$rust_work"
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_12_e2e.py --source "$source_data" --work "$rust_work"
target/release/lsm-schemaless-bench stage613 "$log_data" "$rust_work"
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_13_e2e.py
target/release/lsm-schemaless-bench stage614 "$source_data" "$rust_work"
target/release/lsm-schemaless-bench stage615 "$source_data" "$rust_work"
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_15_sql.py
target/release/lsm-schemaless-bench stage616 "$source_data" "$rust_work"
target/release/lsm-schemaless-bench stage617 "$source_data" "$rust_work"
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_stage6_17_e2e.py
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --work "$duck_work" --rust-work "$rust_work" --phase export

# 3. 重新生成 Stage 6–6.17 二十张 300 DPI 高清论文配图 (fig32-fig51)
uv run --with matplotlib --with numpy scripts/plot_stage6_schemaless_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_5_shared_data_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_6_typed_vectors_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_7_page_zero_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_8_array_delimiter_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_9_lazy_skip_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_10_megapage_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_11_pki_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_12_e2e_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_13_multicorpus_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_14_datafusion_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_15_sql_htap_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_16_mow_figures.py
uv run --with matplotlib --with numpy scripts/plot_stage6_17_grand_e2e_figures.py
```
