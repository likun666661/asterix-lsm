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

## 6. 复现命令

```bash
# 1. 运行全部 68 个测试与严格 Clippy 检查
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 2. 复现 Bluesky 1M + 50k churn 全套 Stage 6 压测与消融
cargo build --release -p lsm-schemaless-bench
source_data=bench-data/jsonbench-run
rust_work=bench-data/stage6-work
duck_work=bench-data/stage6-duck

uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --source "$source_data" --work "$duck_work" --phase build
for phase in flush compact verify pax query; do
  target/release/lsm-schemaless-bench "$phase" "$source_data" "$rust_work"
done
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --work "$duck_work" --phase measure
target/release/lsm-schemaless-bench stress "$source_data" "$rust_work"
uv run --with 'duckdb==2.0.1' scripts/run_duckdb_schemaless.py --work "$duck_work" --rust-work "$rust_work" --phase export

# 3. 重新生成 Stage 6 三张 300 DPI 高清论文配图 (fig32-fig34)
uv run --with matplotlib --with numpy scripts/plot_stage6_schemaless_figures.py
```
