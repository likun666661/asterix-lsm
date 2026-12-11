# SPEC-STAGE14-V13-VS-TANTIVY-REVENGE: Stage 13 Fully-Armed `ASTRSC05-v13` vs. `Tantivy 0.27.0` Across All 3 Real Corpora (`8.40M` Docs) on New Production Dimensions

## 1. Objective

Pit our **Stage 13 fully-armed `ASTRSC05-v13`** (`ASTRSC05-15K` + `.inv` + `.flt` + `Dostoevsky Lazy-Leveling` / `Binomial (K=6)` + `Leaf-Probe Monkey` + `ElasticBF` + MOW `MutableBitmap` + DataFusion 56.0 SQL / Native) head-to-head against fair-tokenized **`Tantivy 0.27.0`** across **all 3 cached real corpora (`8.40M` docs: `Bluesky 1M`, `http_logs 2.71M`, `BGL 4.75M`)** on **three production battlefields that Stage 11 did NOT test**:

1. **Arena 1 — Sustained High-Churn Live HTAP Endurance & Write Amplification War**:
   80 durable high-churn commits per corpus (`80k` Bluesky Zipf mutations, `160k` `http_logs` mutations, `160k` `BGL` mutations) under **8 concurrent mixed readers**, measuring **real physical disk bytes written**, **Write Amplification (`WA`)**, **disk growth**, **Commit P50/P95/P99/Max tail latency**, and **8-reader live QPS** (`100%` generation-exact parity & `reopen_parity`).
2. **Arena 2 — Post-Churn Multi-Component 8-Client Unified Mixed Serving QPS**:
   8-client mixed serving (`5.0 s` warm) directly over the **settled post-churn multi-component stacks** (with `Leaf-Probe Monkey .flt` on `ASTRSC05-v13` vs post-churn `Tantivy-MultiSeg` and force-merged `Tantivy-1Seg`) cycling all 5 unified workload archetypes (`Point`, `Orthogonal Range`, `Rare Full-Text`, `Hybrid Text + Agg`, `Full-Table Analytical GROUP BY`).
3. **Arena 3 — 16-Tenant Tight-Memory Multi-Tenant Showdown (`8.40M` Docs Split Across 16 Tenants/Corpus)**:
   All 3 corpora partitioned into **16 independent tenant tables/indexes**, measuring **16-tenant disk footprint**, **16-tenant cold-open time**, **8-client Zipf (`s=2.0`) skewed multi-tenant mixed QPS** (`ASTRSC05-v13 ElasticBF` SQL & Native vs `Tantivy 0.27.0`), and **16-tenant Cloud `S3-Standard (20 ms)` point-miss GET & cost reduction** (`ElasticBF` vs `Uniform` at `2 bpk` & `4 bpk` per distinct key).

---

## 2. Non-Negotiable Constraints

- **Zero new external dependencies**: Do NOT modify `Cargo.lock` or any `Cargo.toml` dependencies.
- **Reuse existing cached real datasets** (`bench-data/jsonbench-run` and `bench-data/logbench`) read-only — NEVER download, modify, or delete them! Put temporary working artifacts under `bench-data/stage6-work/stage14-work` (gitignored) and clean up bulky temporary Tantivy/AMAX scratch dirs after exporting CSVs if desired, or keep strictly gitignored.
- **100% exact correctness & fairness**:
  - Identical ASCII-alnum `[2..=64]` tokenizer (`AsciiAlnum`) between `ASTRSC05` `.inv` and `Tantivy 0.27.0` (reusing `stage11::tantivy` & `stage11::workload`!).
  - Every engine & every measured query MUST pass `exact_parity = true` against the independent oracle; every Arena 1 endurance run MUST pass `reopen_parity = true` and `confiscated_after_bytes == 0`.
  - Stay on `main`, do NOT commit, zero warnings under `cargo clippy --offline --locked --workspace --all-targets -- -D warnings`, all workspace tests green!
- **No private/work identifiers or absolute home paths** anywhere in source, docs, CSVs, or scripts.

---

## 3. Benchmark Implementation (`crates/lsm-schemaless-bench/src/stage14/` & `src/main.rs`)

Add `stage14` subcommand to `crates/lsm-schemaless-bench`:
```bash
target/release/lsm-schemaless-bench stage14 bench-data/jsonbench-run bench-data/stage6-work
```
Support `--quick` flag for fast smoke testing while default runs full scale on all 3 corpora!

### 3.1 Arena 1 — Sustained Live HTAP Endurance & Write Amplification (`docs/stage14-htap-endurance.csv`)

- **Corpora & Durable Commit Streams** (using full real bases from `Bluesky 1M` `943,687`, `http_logs` `2,708,746`, `BGL` `4,747,963` — reuse `stage11::workload`!):
  1. `bluesky`: `80` durable commits × `1,000` mutations = `80,000` live mutations (`60%` Zipfian `s=1.2` hot updates on existing keys, `30%` new inserts, `10%` deletes), `8` concurrent mixed readers cycling `{B1 Point, B2 Range, B3 Rare Text, B4 Hybrid Text+Agg, B5 Analytical GROUP BY}`.
  2. `http_logs`: `80` durable commits × `2,000` mutations = `160,000` live mutations (`80%` inserts, `15%` updates, `5%` deletes), `8` concurrent mixed readers cycling `{H1, H2, H3, H4, H5}`.
  3. `bgl`: `80` durable commits × `2,000` mutations = `160,000` live mutations (`80%` inserts, `15%` updates, `5%` deletes), `8` concurrent mixed readers cycling `{L1, L2, L3, L4, L5}`.
  - Note on commit pacing: Run **unthrottled sustained durable commit loop** (or paced if needed — unthrottled durable `commit()` back-to-back with `8` concurrent readers directly measures true maximum sustained durable write throughput, real commit P50/P95/P99/Max tail spikes during background compaction/merges, real physical bytes written, and live 8-reader QPS simultaneously!). Make sure the writer runs all `80` commits cleanly while 8 readers continuously query and verify generation-exact answers!
- **4 Contenders**:
  1. `astrsc05_v13_lazy_sql` (`SchemalessCompactionPolicy::LazyLeveling { runs_per_level: 3, max_levels: 3 }`, MOW, `.inv`, `.flt`, DataFusion 56.0 SQL)
  2. `astrsc05_v13_lazy_native` (same storage, Native executor)
  3. `astrsc05_v13_binomial_sql` (`SchemalessCompactionPolicy::Binomial { max_components: 6 }`, MOW, `.inv`, `.flt`, DataFusion 56.0 SQL)
  4. `tantivy_multiseg` (`Tantivy 0.27.0` with default `LogMergePolicy`, fair `AsciiAlnum` tokenizer, `delete_term + add_document + commit() + reload()`, measuring newly created files in the index directory after every commit + final settle after `wait_merging_threads()` so **exact physical bytes written by Tantivy's flushes + background segment merges** are captured!).
- **Physical Bytes Written Accounting (Strict & Transparent)**:
  - `ASTRSC05-v13`: `flushed_bytes + compacted_bytes` from `SnapshotStoreStats` (includes `.amax + .inv + .flt` bytes written by flushes and compactions).
  - `Tantivy 0.27.0`: Maintain a `HashSet<PathBuf>` of pre-existing base files before Commit #1; after each commit (and once more after `wait_merging_threads()`), scan the Tantivy directory and record the maximum observed file size of every new file created (excluding `meta.json` overwrite churn? No — track new segment files + delta `meta.json` writes transparently and document exact accounting in raw report!).
  - `logical_mutation_bytes`: identical across all 4 contenders (total bytes of keys + JSON documents mutated across the 80 commits).
  - `write_amp = physical_bytes_written / logical_mutation_bytes`.
- **CSV Columns (`docs/stage14-htap-endurance.csv`)**:
  `corpus,engine,commits,mutations,logical_mutation_bytes,physical_bytes_written,write_amp,base_disk_mb,final_disk_mb,disk_growth_mb,elapsed_s,write_ops_per_sec,commit_p50_ms,commit_p95_ms,commit_p99_ms,commit_max_ms,read_8c_qps,read_p50_ms,read_p95_ms,read_p99_ms,compactions_or_merges,final_runs_or_segments,confiscated_after_bytes,reopen_parity,exact_parity`

### 3.2 Arena 2 — Post-Churn Multi-Component 8-Client Unified Mixed Serving QPS (`docs/stage14-8c-mixed-qps.csv`)

- Evaluate **immediately on the settled post-churn stacks from Arena 1** (so `ASTRSC05-v13` has its real post-churn multi-level runs with **`Leaf-Probe Monkey .flt`** rebalanced at `10 bpk` across its settled stack, and `Tantivy-MultiSeg` has its real post-churn multi-segment layout; ALSO create a force-merged `Tantivy-1Seg` copy via `merge(&segment_ids)` for an honest static ceiling comparison!):
- **5 Engines**:
  1. `astrsc05_v13_lazy_monkey_sql`
  2. `astrsc05_v13_lazy_monkey_native`
  3. `astrsc05_v13_binomial_monkey_sql`
  4. `tantivy_multiseg_postchurn`
  5. `tantivy_1seg_forcemerged`
- **Protocol**: `8` concurrent threads × `5.0 s` warm (after 1 warmup cycle), cycling all 5 queries per corpus (`B1–B5`, `H1–H5`, `L1–L5`). Record BOTH an `ALL_MIXED` summary row AND per-query rows (`query_id` in `{MIXED, Q1, Q2, Q3, Q4, Q5}`)!
- **CSV Columns (`docs/stage14-8c-mixed-qps.csv`)**:
  `corpus,engine,query_id,disk_mb,runs_or_segments,requests,elapsed_s,qps,p50_ms,p95_ms,p99_ms,exact_parity`

### 3.3 Arena 3 — 16-Tenant Tight-Memory Multi-Tenant Showdown Across All 3 Real Corpora (`docs/stage14-multitenant-tight-ram.csv`, `docs/stage14-multitenant-cloud-s3.csv`)

- Partition **ALL 8.40M real docs** across all 3 corpora into **16 independent tenant tables/indexes per corpus** (`Bluesky`: `~59k/tenant`, `http_logs`: `~169k/tenant`, `BGL`: `~297k/tenant` — total `48` `ASTRSC05-15K` tenant tables vs `48` `Tantivy 0.27.0` tenant indexes!):
- **Part 3A — Local 16-Tenant Serving, Disk & Cold-Open (`docs/stage14-multitenant-tight-ram.csv`)**:
  - Compare `astrsc05_v13_elastic_4bpk_sql`, `astrsc05_v13_elastic_4bpk_native`, and `tantivy_16tenant` across all 3 corpora:
    - `total_disk_mb` (sum across all 16 tenant dirs)
    - `cold_open_16_ms` (wall time to open all 16 tenant tables/indexes fresh!)
    - `filter_or_index_meta_mb` (exact `ElasticBF` active `.flt` RAM in MB vs Tantivy `.term + .idx + .fast` on-disk index bytes in MB!)
    - `mixed_8c_qps`, `mixed_p50_ms`, `mixed_p95_ms` (`8` concurrent clients × `5.0 s` warm firing Zipf `s=2.0` skewed tenant selection cycling `{Point, Rare Full-Text, Hybrid Text+Agg, Analytical GROUP BY}`!)
    - `point_miss_8c_qps`, `point_miss_p50_ms` (pure point misses across the 16 skewed tenants — honest direct check against Tantivy's mmap FST!)
    - `exact_parity = true`
- **Part 3B — 16-Tenant Cloud `S3-Standard (20 ms)` Tight-RAM Point-Miss Cost (`docs/stage14-multitenant-cloud-s3.csv`)**:
  - Across **all 3 corpora's 16 tenants** (`Bluesky $.did`, `http_logs $.clientip`, `BGL $.node`), run `400` Zipf (`s=2.0`) skewed queries (`80%` miss / `20%` hit) under byte-identical `2 bpk` & `4 bpk` (bits per distinct key) budgets comparing `Uniform .flt` vs `ElasticBF .flt` via DataFusion 56.0 SQL over `MeteredBlobStore` (`S3-Standard 20 ms`):
  - Columns: `corpus,budget_bpk,policy,flt_memory_bytes,effective_bpk,miss_s3_gets_per_query,total_s3_gets_per_query,s3_cost_per_1m_usd,mean_cloud_ms,exact_parity`.

---

## 4. Plotting Script (`scripts/plot_stage14_v13_vs_tantivy_figures.py`)

Generate two crisp, overlap-free, publication-grade 300-DPI figures (`--in-dir docs --out-dir docs/figures`):
1. `docs/figures/fig66_stage14_htap_endurance_and_8c_qps.png` (2×2):
   - A: Sustained 80-Commit Live HTAP Write Amplification (`WA`) & Physical Bytes Written (`MB`) (`Lazy-Leveling` vs `Binomial` vs `Tantivy-MultiSeg`) across all 3 corpora
   - B: Sustained Live HTAP 8-Reader QPS & Commit P95/P99 Latency (highlighting Tantivy merge-stall spikes vs `ASTRSC05-v13`!)
   - C: Post-Churn Multi-Component 8-Client Unified Mixed QPS across all 3 corpora (`ASTRSC05-v13 SQL / Native` vs `Tantivy MultiSeg / 1Seg`)
   - D: Post-Churn Per-Query 8C Latency Heatmap (all 15 queries × 5 engines)
2. `docs/figures/fig67_stage14_16tenant_tight_ram_showdown.png` (2×2):
   - A: 16-Tenant Total Disk Footprint (`MB`) & 16-Tenant Cold-Open Time (`ms`) (`ASTRSC05-v13` vs `Tantivy 0.27.0` across all 3 corpora)
   - B: 16-Tenant 8-Client Skewed Unified Mixed QPS (`ASTRSC05-v13 ElasticBF SQL / Native` vs `Tantivy 0.27.0`)
   - C: 16-Tenant Cloud `S3-Standard (20 ms)` Point-Miss GETs & Mean Cloud Latency (`Uniform` vs `ElasticBF` at `2 & 4 bpk` across Bluesky / `http_logs` / BGL!)
   - D: 16-Tenant Space & Efficiency Multiplier (`Disk Ratio`, `Cold-Open Ratio`, `Mixed QPS Ratio`, `Cloud S3 Miss GET Cut`)

---

## 5. Verification Checklist

1. `cargo test --offline --locked --workspace` — ALL tests green (`0` failures).
2. `cargo clippy --offline --locked --workspace --all-targets -- -D warnings` — `0` warnings.
3. `git diff --exit-code -- Cargo.lock crates/lsm-engine/Cargo.toml` — zero new deps.
4. Full 8.40M-doc `stage14` run completes cleanly with `100% exact_parity = true`, `100% reopen_parity = true`, `0 B` confiscated cache leaked, and generates crisp, overlap-free `fig66` & `fig67`.
