# Stage 15 Specification: Integrating `datafusion-tpde-jit` into `asterix-lsm` + 3-Corpus Analytical SQL Compute Benchmark

## 1. Objective

Embed our pure-Rust PLDI'25 TPDE single-pass AArch64 (`MAP_JIT`) JIT compiler (`tpde-aarch64` + `datafusion-tpde-jit`) directly into `asterix-lsm`'s DataFusion 56.0 SQL layer (`lsm-table`), extend expression lowering to support real-world integer-to-float SQL analytics (`CAST(i64 AS f64)` + `NegativeExpr`), and benchmark **real end-to-end analytical SQL + pure compute phase breakdown** across all **3 real corpora (`Bluesky` ~950K, `HttpLogs` 182K, `BGL` 4.75M)** stored in `ASTRSC05` `.amax` tables at both **`1T` and `8T`**.

---

## 2. Workspace Integration

1. **Vendor/copy the two pure-Rust JIT crates into `asterix-lsm/crates/`** (copy from `../datafusion-tpde-jit/crates/tpde-aarch64` and `../datafusion-tpde-jit/crates/datafusion-tpde-jit`, keeping `asterix-lsm` 100% self-contained with zero Cranelift/LLVM dependencies):
   - Add `"crates/tpde-aarch64"` and `"crates/datafusion-tpde-jit"` to `asterix-lsm/Cargo.toml` `[workspace] members`.
   - Align `datafusion` dependency in `crates/datafusion-tpde-jit/Cargo.toml` with `asterix-lsm`'s workspace `datafusion` (`56.0.0`, `arrow = "60.2.0"` — use `datafusion::arrow` or matching `arrow = "60.2.0"` so there is zero duplicate arrow version!).
2. **Extend `tpde-aarch64` & `datafusion-tpde-jit` for Real-World `Int64`-Heavy JSON Logs**:
   - Add **`Op::I64ToF64(Value)`** in `tpde-aarch64/src/ir.rs`:
     - Scalar AArch64: `SCVTF Dd, Xn` (`0x9e620000 | (Xn << 5) | Dd`).
     - NEON 128-bit 2×64b: `SCVTF Vd.2D, Vn.2D` (`0x4e61d800 | (Vn << 5) | Vd`).
     - Propagates validity bitmap transparently if operand is nullable.
   - Add **`Op::Neg(Value)`** (or lower `NegativeExpr` as `0 - x` for `I64` and `FNEG`/`0.0 - x` for `F64` — `FNEG Dd, Dn` = `0x1e614000`, NEON `FNEG Vd.2D, Vn.2D` = `0x6ee0f800`, integer `NEG Xd, Xn` = `SUB Xd, XZR, Xn`).
   - In `datafusion-tpde-jit/src/lower.rs`:
     - Lower DataFusion `CastExpr` when source is `Int64` and target is `Float64` (`I64ToF64`), and no-op `CastExpr` when source == target type.
     - Lower `NegativeExpr` (`Int64` and `Float64`).
     - Lower `ScalarValue::Int32` / `UInt32` / `Int8` / `Float32` literals when safely castable or matching `Int64`/`Float64` expressions if DataFusion produces them.
     - Lower `COUNT(*)` / `COUNT(1)` (note: DataFusion represents `COUNT(*)` as `Count` over `Literal(Int64(1))` or empty/wildcard arg — verify `rule.rs` handles `COUNT(*)` cleanly!).
   - In `datafusion-tpde-jit/src/rule.rs`:
     - Ensure `JitFusionRule` cleanly fuses `AggregateExec` / `FilterExec` / `ProjectionExec` sitting directly on top of `SchemalessScanExec` (even when `SchemalessScanExec` emits nullable columns or `Precision::Absent` row statistics!).
     - Ensure `Dictionary(UInt32, Utf8)` columns (which have per-leaf local dictionary IDs!) are NOT treated as globally consistent `Int64` keys — `JitFusionRule` must safely fall back to DataFusion Native when a `GROUP BY` key or unsupported expression involves `Dictionary(_, Utf8)` or `Utf8`!
   - Add dedicated unit tests in `tpde-aarch64` (`SCVTF` scalar + NEON, `FNEG`/`NEG`) and `datafusion-tpde-jit` (`CAST(i64 AS DOUBLE)`, `COUNT(*)`, `GROUP BY (ts / 3600)` at `1T` & `8T`).
3. **Wire into `crates/lsm-table/src/schemaless_sql.rs`**:
   - Add `datafusion-tpde-jit` dependency to `crates/lsm-table/Cargo.toml`.
   - Re-export `JitConfig`, `JitFusionRule`, `CodegenMode` from `lsm_table`.
   - Add public session builders:
     ```rust
     pub fn create_schemaless_jit_session(
         target_partitions: usize,
         enable_pushdown: bool,
         jit: JitConfig,
     ) -> (SessionContext, Arc<JitFusionRule>)
     ```
     which attaches `JsonPathPushdownRule` (logical optimizer) AND `JitFusionRule` (physical optimizer, appended after DataFusion's default physical rules!) to the same `SessionStateBuilder`.
   - Add an integration test in `crates/lsm-table` building a real in-memory/temp `ASTRSC05` `Table`, running SQL with `create_schemaless_jit_session`, asserting:
     1. `EXPLAIN` contains BOTH `SchemalessScanExec` AND `JitFusedFilterAggExec` (or `JitProjectionExec`), AND
     2. Results match `create_schemaless_session` (DataFusion Native) bit-for-bit at both `1T` and `8T`!

---

## 3. Stage 15: 3-Corpus Analytical SQL Compute Benchmark (`crates/lsm-schemaless-bench/src/stage15/`)

Add a new subcommand **`stage15`** to `lsm-schemaless-bench` (CLI: `lsm-schemaless-bench stage15 --source bench-data --work /tmp/asterix-stage15-work --out docs/stage15` plus `--fixture` mode for fast unit/smoke verification).

### 3.1 The 3 Real Corpora (Full Scale on Host, Built into Real `ASTRSC05` `.amax` Tables)
Reuse the exact existing corpus loaders from `stage11::workload::Corpus` (`Bluesky`, `HttpLogs`, `Bgl`) and `stage11::engines::build_amax`:
1. **`Bluesky`** (`950,000` real Bluesky firehose JSON docs, `leaf_rows = 15_000`)
2. **`HttpLogs`** (`181,998` real NASA/HTTP JSON logs, `leaf_rows = 15_000`)
3. **`BGL`** (`4,747,963` real BlueGene/L supercomputer logs, `leaf_rows = 15_000`)

### 3.2 12 Real Analytical SQL Queries (4 per Corpus, Tested at BOTH `1T` and `8T`)
Every query runs through the **EXACT same `ASTRSC05` `.amax` table** and `SchemalessTableProvider`, comparing:
- **`ASTRSC05 + DataFusion-Native`** (`create_schemaless_session(threads, true)`)
- **`ASTRSC05 + DataFusion + TPDE-JIT`** (`create_schemaless_jit_session(threads, true, JitConfig { mode: CodegenMode::NeonSimd, force_jit: false, ..Default::default() })`)
- **`Scan-Only Baseline`**: Executing the underlying `SchemalessScanExec` alone (collecting projected RecordBatches with zero compute operator above it) to report the **honest Amdahl's Law decomposition**:
  - `scan_ms`: Pure `ASTRSC05` leaf read + column decode + Arrow RecordBatch construction
  - `native_e2e_ms`: End-to-End `ASTRSC05 + DataFusion-Native`
  - `jit_e2e_ms`: End-to-End `ASTRSC05 + DataFusion + TPDE-JIT`
  - `native_compute_ms = max(0.001, native_e2e_ms - scan_ms)`
  - `jit_compute_ms = max(0.001, jit_e2e_ms - scan_ms)`
  - `e2e_speedup = native_e2e_ms / jit_e2e_ms`
  - `compute_speedup = native_compute_ms / jit_compute_ms`
  - `jit_compile_us`: Cold compile latency recorded by `JitFusionRule::compilation_time()`
  - `jit_operator`: Which JIT operator appeared in `EXPLAIN` (`JitFusedFilterAggExec`, `JitFilterProjectExec`, `JitProjectionExec`, or `Fallback-Native`)
  - `verified`: Must be `true` (exact parity check on every row/group against `DataFusion-Native`, rel_tol `1e-9` for `f64`, exact for `i64`/`str`; fail loud on any mismatch!).

#### Exact 12 SQL Queries (All on `events` table via `json_get_i64`!)

**Bluesky (`950K` rows)**:
1. **`BS1-PolyScore`** (Deep 10+ op `f64` scoring expression + global `SUM`/`COUNT`):
   ```sql
   SELECT SUM((((CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 0.015 + 1.25)
             * ((CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 0.002 - 0.5)
             + (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 0.75) * 0.5) AS score,
          COUNT(json_get_i64(_doc, '$.time_us')) AS cnt
   FROM events
   ```
2. **`BS2-CaseWindow`** (Multi-branch `CASE WHEN` + compound non-pushable predicate + `SUM`/`MIN`/`MAX`/`COUNT`):
   ```sql
   SELECT SUM(CASE WHEN CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001 > 7130.0
                        AND CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001 < 7135.0
                        THEN (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 1.75 + 12.5
                   WHEN CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001 >= 7135.0
                        THEN (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 2.5 - 30.0
                   ELSE (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) * 0.5 + 1.0 END) AS weighted,
          MIN(json_get_i64(_doc, '$.time_us')) AS min_ts,
          MAX(json_get_i64(_doc, '$.time_us')) AS max_ts,
          COUNT(json_get_i64(_doc, '$.time_us')) AS cnt
   FROM events
   WHERE (CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) > 7100.0
   ```
3. **`BS3-SecBucketAgg`** (`GROUP BY (time_us / 1000000)` computed time-bucket multi-agg rollup):
   ```sql
   SELECT (json_get_i64(_doc, '$.time_us') / 1000000) AS sec_bucket,
          COUNT(json_get_i64(_doc, '$.time_us')) AS cnt,
          MIN(json_get_i64(_doc, '$.time_us')) AS first_ts,
          MAX(json_get_i64(_doc, '$.time_us')) AS last_ts,
          SUM(CAST(json_get_i64(_doc, '$.time_us') - 1732200000000000 AS DOUBLE) * 0.000001) AS sum_dt
   FROM events
   GROUP BY 1
   ```
4. **`BS4-StorageBoundAgg`** (Honest scan-bound baseline: `SELECT COUNT(json_get_i64(_doc, '$.time_us')), SUM(json_get_i64(_doc, '$.time_us')) FROM events`).

**HttpLogs (`182K` rows — 3 real integer columns `timestamp`, `status`, `size`!)**:
5. **`HL1-SlaBilling`** (Multi-column `CASE WHEN` SLA billing + `NULLIF` div-by-zero + `SUM`/`COUNT`):
   ```sql
   SELECT SUM(CASE WHEN json_get_i64(_doc, '$.status') >= 500
                        THEN CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 2.5 + 100.0
                   WHEN json_get_i64(_doc, '$.status') >= 400
                        THEN CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 1.25 + 10.0
                   ELSE CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.1 + 0.5 END) AS sla_cost,
          SUM(CAST(json_get_i64(_doc, '$.size') AS DOUBLE) / NULLIF(CAST(json_get_i64(_doc, '$.status') AS DOUBLE), 0.0)) AS bytes_per_code,
          COUNT(json_get_i64(_doc, '$.size')) AS cnt
   FROM events
   ```
6. **`HL2-StatusRollup`** (Compound non-pushable OR filter + `GROUP BY status` + 6 multi-agg — TPC-H Q1 style over real HTTP logs!):
   ```sql
   SELECT json_get_i64(_doc, '$.status') AS status,
          SUM(json_get_i64(_doc, '$.size')) AS sum_bytes,
          SUM(CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.0009765625) AS sum_kib,
          SUM(CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * (1.0 + CAST(json_get_i64(_doc, '$.status') - 200 AS DOUBLE) * 0.001)) AS weighted_bytes,
          MIN(json_get_i64(_doc, '$.size')) AS min_bytes,
          MAX(json_get_i64(_doc, '$.size')) AS max_bytes,
          COUNT(json_get_i64(_doc, '$.size')) AS reqs
   FROM events
   WHERE (json_get_i64(_doc, '$.size') > 256 AND json_get_i64(_doc, '$.status') <> 304)
      OR json_get_i64(_doc, '$.status') >= 500
   GROUP BY 1
   ```
7. **`HL3-HourStatusCube`** (2-key `GROUP BY (timestamp / 3600), status` + multi-agg):
   ```sql
   SELECT (json_get_i64(_doc, '$.timestamp') / 3600) AS hour_bucket,
          json_get_i64(_doc, '$.status') AS status,
          SUM(json_get_i64(_doc, '$.size')) AS sum_bytes,
          SUM(CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.001) AS sum_kb,
          COUNT(json_get_i64(_doc, '$.size')) AS reqs
   FROM events
   WHERE json_get_i64(_doc, '$.size') >= 0
   GROUP BY 1, 2
   ```
8. **`HL4-TrafficAnomaly`** (Deep multi-column arithmetic expression over `size`, `status`, `timestamp` + global `SUM`/`COUNT`).

**BGL (`4,747,963` rows — 4.75M real supercomputer logs!)**:
9. **`BGL1-DecayScore`** (Deep 10+ op `f64` decay polynomial over `timestamp` across **4.75M rows** + `SUM`/`COUNT`):
   ```sql
   SELECT SUM((((CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.0001) * 0.25 + 1.5)
             * ((CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.0001) * 0.05 - 0.75)
             + (CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.0001) * 0.33) * 0.5) AS score,
          COUNT(json_get_i64(_doc, '$.timestamp')) AS cnt
   FROM events
   ```
10. **`BGL2-CaseWindow`** (Multi-branch `CASE WHEN` + computed filter + `SUM`/`MIN`/`MAX`/`COUNT` across **4.75M rows**!):
    ```sql
    SELECT SUM(CASE WHEN (json_get_i64(_doc, '$.timestamp') - 1117838570) > 10000000
                         THEN CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 1.5 + 50.0
                    WHEN (json_get_i64(_doc, '$.timestamp') - 1117838570) > 5000000
                         THEN CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.75 + 10.0
                    ELSE CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.25 + 1.0 END) AS weighted,
           MIN(json_get_i64(_doc, '$.timestamp')) AS min_ts,
           MAX(json_get_i64(_doc, '$.timestamp')) AS max_ts,
           COUNT(json_get_i64(_doc, '$.timestamp')) AS cnt
    FROM events
    WHERE (CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.001) >= 0.0
    ```
11. **`BGL3-HourRollup`** (`GROUP BY (timestamp / 3600)` computed time-bucket multi-agg across **4.75M rows**!):
    ```sql
    SELECT (json_get_i64(_doc, '$.timestamp') / 3600) AS hour_bucket,
           COUNT(json_get_i64(_doc, '$.timestamp')) AS cnt,
           MIN(json_get_i64(_doc, '$.timestamp')) AS min_ts,
           MAX(json_get_i64(_doc, '$.timestamp')) AS max_ts,
           SUM(CAST(json_get_i64(_doc, '$.timestamp') - 1117838570 AS DOUBLE) * 0.001) AS sum_ksec
    FROM events
    GROUP BY 1
    ```
12. **`BGL4-StorageBoundAgg`** (Honest scan-bound baseline across **4.75M rows**: `SELECT COUNT(json_get_i64(_doc, '$.timestamp')), SUM(json_get_i64(_doc, '$.timestamp')) FROM events`).

### 3.3 Output CSV
Write `docs/stage15/stage15-3corpus-jit-compute.csv` with columns:
`corpus,rows,query,threads,jit_operator,jit_compile_us,scan_ms,native_e2e_ms,jit_e2e_ms,native_compute_ms,jit_compute_ms,e2e_speedup,compute_speedup,verified`

### 3.4 Verification Requirements
1. `cargo test --workspace` passes 100% (including new `SCVTF`/`FNEG`/`CAST` tests, `lsm-table` JIT EXPLAIN + parity tests, and `stage15` `--fixture` test!).
2. `cargo clippy --workspace --all-targets -- -D warnings` passes with 0 warnings.
3. `RUSTFLAGS="-C target-cpu=native" cargo build --release -p lsm-schemaless-bench` succeeds cleanly.
4. Do NOT run the full 4.75M-row benchmark inside Codex; I will run it on the host myself!
