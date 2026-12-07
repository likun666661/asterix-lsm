# SPEC-STAGE3 — Chen Luo Ch. 6 Adaptive Memory Management for Multi-LSM Systems

## Goal

Implement and empirically evaluate **Chapter 6** of Chen Luo's 2020 UC Irvine PhD dissertation (*On Optimizing LSM-based Storage for Big Data Management Systems*, Sec. 6.3–6.6):
1. **Shared Multi-LSM Write Memory Pool** across $K$ concurrent LSM-trees with global LSN tracking, log-truncation triggers, dynamic disk level sizing, and all four flush policies: **`Static`**, **`MaxMemory`**, **`MinLsn`**, and **`Optimal`** (Eq. 6.2 Lagrange-multiplier proportional-to-write-rate allocation).
2. **Shared Resizable Block Cache + Simulated Ghost Cache** (Sec. 6.5.3) tracking evicted page IDs (zero payload overhead) and separately attributing hypothetical saved I/Os to **query reads (`saved_q`)** and **merge/compaction reads (`saved_m`)**.
3. **White-Box Online Memory Tuner** (Sec. 6.5) implementing exact **Eq. 6.5 (`write'(x)`)**, **Eq. 6.6 (`read'(x)`)**, **Newton-Raphson root-finding via 3-point linear fit**, **asymmetric shrinking step-size cap (default 10%, configurable to 100%)**, and **stopping thresholds** — with zero offline training.
4. **Reproducible Benchmark Suite (`crates/lsm-ch6-bench`)** reproducing the core empirical curves of **Luo Fig. 6.5, Fig. 6.11, Fig. 6.14, Fig. 6.15, Fig. 6.16, and Fig. 6.17** on real on-disk `asterix-lsm` instances.

---

## Non-Negotiable Engineering Constraints

1. **Zero Arrow/DataFusion dependency in `crates/lsm-engine`**: Keep `lsm-engine` lean, self-contained, and strictly free of analytical/SQL crates.
2. **100% Backward Compatibility**: All existing Stage 1 (`lsm-bench`), Stage 2 (`lsm-table`, `lsm-ch4-bench`), and Stage 2.5/2.6 (`lsm-jsonbench`) tests, PAX columnar features, and benchmarks MUST continue passing with zero modifications to existing CSV/report baselines.
3. **Zero Warnings**: `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` MUST pass 100% BEFORE starting benchmark timing.
4. **Real Storage I/O (No Fake Simulators)**: All 4 Chapter 6 experiments MUST run against real `lsm_engine::DB` instances writing/compacting/reading real SSTables on disk, using genuine `BlockCache` + `GhostCache` + `WriteMemoryPool` + `MemoryTuner` runtime metrics.
5. **Serial Execution & Honesty**: Run all benchmarks serially after tests/clippy/release build finish. Record exact hardware/CPU idle baseline and report any counter-intuitive findings honestly (e.g., if `MinLsn` vs `Optimal` behaves differently under specific skews, or if `read_m(x)` non-monotonicity creates minor overshoot).
6. **Git Isolation**: Commit cleanly on `main` using local git config (`kunli`). Do NOT `git push`.

---

## Architecture & Implementation Details

### Part 1 — Shared Resizable `BlockCache` + Simulated `GhostCache` (`crates/lsm-engine/src/cache.rs`)

Upgrade `BlockCache` so multiple `DB` instances can share one `Arc<BlockCache>` (with globally unique cache keys `(tree_id, table_id, offset)` so distinct LSM-trees never collide!):
1. **Dynamic Runtime Resizing (`BlockCache::resize(new_capacity_bytes: usize)`)**:
   - Adjusts per-shard capacity proportionally and immediately evicts excess LRU entries into the `GhostCache` so memory reallocation by `MemoryTuner` takes effect on real cached blocks without restarting any `DB`.
2. **Simulated Ghost Cache (`GhostCache`, Sec. 6.5.3)**:
   - Optional (enabled when `ghost_capacity_bytes > 0`, e.g., `sim = 10%–25%` of total memory $M$).
   - Stores ONLY `(tree_id, table_id, offset) -> page_bytes: u32` (page IDs + size, ZERO payload bytes!) in a bounded LRU queue capped by `ghost_capacity_bytes`.
   - On **eviction** from the live `BlockCache`: insert `(key, page_bytes)` into `GhostCache`.
   - On **cache miss** (actual disk read):
     - Probe `GhostCache` (and remove on hit to prevent double-counting until re-evicted, or track faithfully per Luo Sec. 6.5.3).
     - Caller passes a `ReadOrigin::{Query, Merge}` tag (point lookups / range scans / columnar scans pass `Query`; compaction SSTable readers pass `Merge`).
     - Increment atomic counters:
       - `query_pins`, `query_disk_reads`, `ghost_saved_query_reads`, `ghost_saved_query_bytes`
       - `merge_pins`, `merge_disk_reads`, `ghost_saved_merge_reads`, `ghost_saved_merge_bytes`
   - Expose `take_tuner_read_window()` (or snapshot delta) returning exact per-cycle read/merge/ghost counts cleanly without breaking existing `MetricsSnapshot` fields.

### Part 2 — Shared Multi-LSM `WriteMemoryPool` & Flush Policies (`crates/lsm-engine/src/memory_pool.rs`)

Create a `WriteMemoryPool` shared via `Arc<WriteMemoryPool>` across $K$ `DB` instances (configured via `EngineConfig { tree_id, shared_cache, write_pool, .. }`, defaulting to `None` so single-DB usage stays 100% backward compatible):
1. **Global LSN & Per-Tree Accounting**:
   - Pool owns a monotonic `AtomicU64` global LSN (`next_lsn()`), total `write_memory_budget: AtomicUsize`, `max_log_bytes: AtomicUsize`, and registry of attached trees (`TreeHandle` with weak/strong callback to trigger flush + query live stats).
   - Each attached `DB` reports:
     - `active_mem_bytes`, `imm_mem_bytes` (current write memory usage $M_{w,i}$),
     - `min_unflushed_lsn: Option<u64>` (oldest WAL LSN still only in memory for this tree),
     - `window_write_bytes` (recent write rate $r_i$ over rolling window `max_log_bytes`),
     - `last_level_bytes` ($|L_{N_i}|$),
     - per-cycle `merge_write_bytes` / `merge_write_pages`, `flush_mem_bytes` ($\text{flush}_{\text{mem},i}$), `flush_log_bytes` ($\text{flush}_{\text{log},i}$).
2. **Four Flush Policies (`FlushPolicy`)**:
   - **`Static`**: Each tree has a hard static cap `M_write / K` (no borrowing across trees); flushes itself when its own memtable exceeds `M_write / K`.
   - **`MaxMemory`** (RocksDB / HBase style): Trees allocate dynamically from the shared pool; when $\sum_i M_{w,i} \ge M_{\text{write}}$, select the tree with the largest active memtable to flush.
   - **`MinLsn`** (Chen Luo Sec. 6.4.2): When $\sum_i M_{w,i} \ge M_{\text{write}}$ OR accumulated unflushed WAL bytes $\ge \text{max\_log\_bytes}$, select the active tree with the smallest `min_unflushed_lsn` to flush!
   - **`Optimal`** (Chen Luo Eq. 6.2):
     - For log-triggered flushes (unflushed WAL $\ge \text{max\_log\_bytes}$), flush the tree with minimum `min_unflushed_lsn` (required for WAL truncation).
     - For memory-triggered flushes ($\sum_i M_{w,i} \ge M_{\text{write}}$), compute windowed write-rate shares $a_i^{\text{opt}} = r_i / \sum_j r_j$ and current write-memory shares $a_i = M_{w,i} / \sum_j M_{w,j}$. Select the active tree maximizing excess ratio $a_i - a_i^{\text{opt}}$ (i.e., $a_i > a_i^{\text{opt}}$, falling back to largest $M_{w,i}$ if tied), so every tree converges to $a_i \approx a_i^{\text{opt}}$!
3. **Dynamic Disk Level Target Sizing (Sec. 6.4.1)**:
   - Allow `DB` compaction level targets (`L1_max`, `L2_max`, ...) to adapt cleanly to the tree's effective dynamic write memory $a_i \cdot M_{\text{write}}$ (with hysteresis factor $f = 1.5$ when shrinking level count / expanding L1 threshold to prevent level oscillation, per Sec. 6.4.1).
4. **Deadlock-Free Flush Orchestration**:
   - Pool selection MUST NOT hold the pool mutex while invoking `tree.flush_for_pool(reason)` (which acquires `DB`'s `state` lock). Snapshot tree metrics under a brief pool lock, drop the pool lock, then trigger the selected tree's flush!

### Part 3 — White-Box Online `MemoryTuner` (`crates/lsm-engine/src/tuner.rs`)

Implement Chen Luo's exact Sec. 6.5 white-box controller operating on `(Arc<WriteMemoryPool>, Arc<BlockCache>, TunerConfig)`:
1. **Configuration (`TunerConfig`)**:
   - `total_memory_bytes: usize` ($M$)
   - `min_write_memory_bytes: usize` (floor, e.g. `1 MiB` or `5%` of $M$)
   - `min_cache_bytes: usize` (floor, e.g. `1 MiB` or `5%` of $M$)
   - `write_weight: f64` ($\omega$, default `1.0`; `2.0` for SSD-weighted experiment)
   - `read_weight: f64` ($\gamma$, default `1.0`)
   - `history_window: usize` ($K_{\text{hist}} = 3$ for linear fit of $\text{cost}'(x) = Ax + B$)
   - `fallback_step_frac: f64` (`0.05` of total memory $M$)
   - `max_shrink_frac: f64` (default `0.10` of the shrinking region's current size; configurable to `0.30`, `0.50`, `1.00` for Fig. 6.17!)
   - `min_step_bytes: usize` (stopping threshold, e.g., `256 KiB` at benchmark scale)
   - `min_cost_reduction_frac: f64` (`0.001`, i.e., `0.1%` expected relative cost reduction)
   - `page_bytes: usize` (`4096` matching SSTable block size)
2. **Exact Analytical Derivatives**:
   - **Eq. 6.5 (`write'(x)`)** (in pages per op per byte):
     $$\text{write}'(x) = \sum_{i=1}^{K} -\frac{\text{merge}_i(x)}{x \cdot \ln\left(\max\left(e,\; \frac{|L_{N_i}|}{\max(a_i \cdot x,\, 1)}\right)\right)} \cdot \frac{\text{flush}_{\text{mem},i}}{\max(\text{flush}_{\text{mem},i} + \text{flush}_{\text{log},i},\; 1)}$$
     (Guard $\ln(\cdot) \ge 1.0$ when a cold tree's last level is small so derivative remains physically bounded; if `flush_mem + flush_log == 0`, use scale factor `1.0` if `merge_i > 0` else `0.0`.)
   - **Eq. 6.6 (`read'(x)`)** (in pages per op per byte):
     $$\text{read}'(x) = \frac{\text{saved}_q + \text{saved}_m}{\text{sim}} + \text{write}'(x) \cdot \frac{\text{read}_m(x)}{\max(\text{merge}(x),\; \epsilon)}$$
     (When `merge(x) == 0`, the second term is `0.0`.)
   - **Combined weighted derivative**:
     $$\text{cost}'(x) = \omega \cdot \text{write}'(x) + \gamma \cdot \text{read}'(x)$$
3. **Newton-Raphson Step with Guardrails (Sec. 6.5.4)**:
   - Append `(x_curr, cost_deriv)` to the last $K_{\text{hist}} = 3$ samples.
   - Compute OLS slope $A$ of $\text{cost}'(x) = A x + B$.
   - If $\ge 2$ distinct $x$ samples and $A > 0$, propose $x_{\text{next}} = x_{\text{curr}} - \text{cost}'(x_{\text{curr}}) / A$; check that $\Delta x = x_{\text{next}} - x_{\text{curr}}$ moves opposite the sign of $\text{cost}'(x_{\text{curr}})$ (reduces cost). Otherwise fall back to $\Delta x = -\text{sign}(\text{cost}'(x_{\text{curr}})) \cdot (\text{fallback\_step\_frac} \cdot M)$.
   - Apply shrinking-region cap:
     - If $\Delta x < 0$ (shrinking write memory): $|\Delta x| \le \text{max\_shrink\_frac} \cdot x_{\text{curr}}$.
     - If $\Delta x > 0$ (shrinking buffer cache): $|\Delta x| \le \text{max\_shrink\_frac} \cdot (M - x_{\text{curr}})$.
   - Clamp $x_{\text{next}} \in [M_{\text{write,min}},\; M - M_{\text{cache,min}}]$.
   - Check stopping criteria (`|Δx| < min_step_bytes` or `|cost'(x) * Δx| / current_weighted_cost < min_cost_reduction_frac`).
   - Apply atomically: `pool.set_write_memory_budget(x_next)` and `cache.resize(M - x_next)`!
   - Return a rich `TuningDecision` struct (all inputs, derivatives, predicted reduction, old/new budgets, reason) for logging & CSV output.

---

## Mandatory Anti-Slop Tests

Add all 5 unit/integration tests in `crates/lsm-engine`:
1. `ghost_cache_tracks_query_and_merge_saved_reads_across_resize`: verifies live cache eviction populates ghost cache, query vs merge hits increment separate counters, and `BlockCache::resize()` immediately enforces new byte budget.
2. `write_memory_pool_min_lsn_and_optimal_favor_hot_trees_over_static`: 4 concurrent LSM-trees under 80-20 skew; verifies `Static` starves the hot tree (highest write amplification / flush count) while `Optimal` and `MinLsn` allocate proportionally more write memory to the hot tree and reduce total disk bytes written.
3. `write_memory_pool_log_truncation_flushes_oldest_lsn_tree`: verifies that when `max_log_bytes` is hit while a cold tree holds the oldest LSN, `MinLsn` and `Optimal` flush that cold tree so `pool.min_unflushed_lsn()` advances!
4. `memory_tuner_equations_match_luo_examples_5_1_and_5_2`: unit test plugging Chen Luo's exact numerical values from **Example 5.1** ($x = 128\text{ MB}, a_1=0.8, |L_{N_1}|=100\text{ GB}, \text{merge}_1=1, a_2=0.2, |L_{N_2}|=50\text{ GB}, \text{merge}_2=0.8 \implies \text{write}'(x) \approx -1.86 \times 10^{-9}$) and **Example 5.2** ($\text{sim}=32\text{ MB}, \text{saved}_q=0.01, \text{saved}_m=0.008, \text{read}_m=2.4 \implies \text{read}'(x) \approx -1.94 \times 10^{-9}$) into `MemoryTuner` and asserting numerical agreement within 2%!
5. `memory_tuner_converges_and_adapts_on_real_multi_lsm_phase_shift`: integration test running real on-disk LSMs from write-heavy to read-heavy and verifying `MemoryTuner` first expands `M_write`, then shrinks `M_write` (expanding `M_cache`) after the workload shift without panics, deadlocks, or data loss (checked against reference `BTreeMap`).

---

## Benchmark Suite (`crates/lsm-ch6-bench`)

Design parameters so the entire 4-experiment suite runs cleanly on real on-disk SSTables (with real disk I/O exceeding memory budget $M$) in **~3–6 minutes total** on Apple M5:

### Exp 1 — Multi-LSM Flush Policies Under Skew (Luo Fig. 6.11)
- $K = 8$ primary LSM-trees sharing one `WriteMemoryPool` (record size ~1 KB, preloaded base so each tree has real L1/L2 SSTables on disk, e.g. ~8–12 MB/tree -> ~80 MB total DB).
- Compare all 4 policies: `Static`, `MaxMemory`, `MinLsn`, `Optimal`.
- **Sweep (a) Write Memory**: `2, 4, 8, 16 MiB` under **80-20 hot-cold tree skew** (2 hot trees receive 80% of writes, 6 cold trees receive 20%) with `max_log_bytes = 24 MiB`.
- **Sweep (b) Tree Skewness** at fixed `8 MiB` write memory: `50-50` (uniform), `70-30`, `80-20`, `90-10`.
- Emit `docs/stage3-ch6-flush-policies.csv`: `sweep,policy,write_mem_mb,skew,ops,elapsed_s,ops_per_sec,disk_write_kb_per_op,write_amp,flush_mem_count,flush_log_count,hot_mem_share_pct,cold_mem_share_pct`.

### Exp 2 — I/O Cost U-Curve & Tuner Accuracy vs. Exhaustive Grid (Luo Fig. 6.5 & 6.15)
- $K = 4$ primary LSM-trees, preloaded ~`64 MiB` total on-disk data (well above memory budgets $M \in \{12, 24\}\text{ MiB}$ so cache misses and compaction I/O are genuine!).
- Mixed workload: **50% writes / 50% point reads** with 80-20 key skew (Zipf/hotspot so cache size genuinely moves `read_q(x)`!).
- Run with SSD-realistic weights **$\omega = 2.0, \gamma = 1.0$** (and also record unweighted `write_kb_op`, `merge_read_kb_op`, `query_read_kb_op`).
- **(a) Exhaustive static sweep** at $M = 16\text{ MiB}$: $x \in \{1, 2, 4, 6, 8, 10, 12, 14\}\text{ MiB}$ -> directly plots the U-curve of `write_cost(x)`, `merge_read_cost(x)`, `query_read_cost(x)`, and `weighted_cost(x)`!
- **(b) Accuracy comparison** at $M \in \{12, 16, 24\}\text{ MiB}$ comparing:
  - `tuned` (MemoryTuner starting from `1 MiB` write memory, `sim = 25%` of $M$, `max_shrink_frac = 0.10`),
  - `opt` (best point from exhaustive static sweep),
  - `min-static` (fixed `1 MiB` write memory — small write mem baseline, analogous to Luo's `64M`),
  - `50%-static` (50/50 static split).
- Emit `docs/stage3-ch6-cost-curve.csv`.

### Exp 3 — Tuner Basic Mechanics Across Write Ratios (Luo Fig. 6.14)
- Fixed budgets $M = 12\text{ MiB}$ and $M = 24\text{ MiB}$, starting at $x_0 = 1\text{ MiB}$, sweeping write ratios **`10%`, `25%`, `50%`** (with $\omega = 1.0, \gamma = 1.0$), running 12–16 tuning cycles per configuration.
- Log every single tuning cycle to `docs/stage3-ch6-tuner-mechanics.csv`: `total_mem_mb,write_ratio_pct,cycle,ops_cum,write_mem_mb,cache_mem_mb,write_kb_op,merge_read_kb_op,query_read_kb_op,total_io_kb_op,write_deriv,read_deriv`.

### Exp 4 — Workload Phase-Shift Responsiveness & Step-Size Stability (Luo Fig. 6.16 & 6.17)
- Fixed budget $M = 16\text{ MiB}$, $\omega = 2.0, \gamma = 1.0$, starting at $x_0 = 1\text{ MiB}$.
- **Phase 1 (cycles 1–10)**: Write-heavy (`50%` writes / `50%` reads) -> tuner expands `M_write`.
- **Phase 2 (cycles 11–22)**: Abrupt shift to read-mostly (`5%` writes / `95%` reads) -> tuner shrinks `M_write` and expands `M_cache`!
- Compare `max_shrink_frac` across **`10%`**, **`30%`**, **`50%`**, and **`100%`** to empirically measure responsiveness vs. oscillation!
- Emit `docs/stage3-ch6-tuner-responsiveness.csv`: `max_step_pct,phase,cycle,ops_cum,write_mem_mb,cache_mem_mb,weighted_io_kb_op,ops_per_sec,cost_deriv`.

### Raw Report & Commit
- Write `docs/stage3-ch6-raw-report.md` summarizing all 4 experiments, host baseline, exact tables, and reproduction commands.
- Commit cleanly on `main` using local git config (`kunli`). Do NOT `git push`.
