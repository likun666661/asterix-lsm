use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{Array, BinaryArray};
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use lsm_cloud::{CloudProfile, MeteredBlobStore};
use lsm_engine::schemaless::{
    BlobStore, CloudReadOptions, ElasticFilterBundle, ElasticLeafFilterController,
    LeafFilterInputs, LeafFilterSpec, LocalFsBlobStore, Table, extract_meta_bundle,
    monkey_flt_bits_for_leaves, monkey_flt_bits_for_stack,
};
use lsm_table::{LiveSchemalessTableProvider, SchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use tokio::runtime::Runtime;

use super::{
    Record, Scale, Zipf, build_table, missing, options, point_field, point_filter, random,
    range_filter, sql_string, time_field,
};
use crate::stage8::{Corpus, find_scan, sql_plan};
use crate::stage612::percentiles;
use crate::stage614::runtime;
use crate::{Result, elapsed};
use lsm_engine::schemaless::{ComponentSnapshot, LiveComponentStack};

const S3: CloudProfile = CloudProfile::S3Standard;
const LINE: usize = 64;
const PARTITIONS: usize = 16;
const TIER_NAMES: [&str; 4] = ["L0", "L1", "L2", "Base"];

struct Run {
    path: PathBuf,
    rows: Range<usize>,
    level: u8,
}

impl Run {
    fn build(
        root: &Path,
        name: &str,
        rows: Range<usize>,
        level: u8,
        order: &[usize],
        records: &[Record],
        options: lsm_engine::schemaless::TableOptions,
    ) -> Result<Self> {
        let path = root.join(format!("{name}.amax"));
        build_table(
            &path,
            options,
            rows.start,
            order[rows.clone()].iter().copied(),
            records,
        )?;
        fs::write(
            path.with_file_name(format!("{name}.amax.meta")),
            extract_meta_bundle(&path)?,
        )?;
        Ok(Self { path, rows, level })
    }

    fn open(&self, meter: Option<&Arc<MeteredBlobStore>>) -> Result<Arc<Table>> {
        let table = if let Some(meter) = meter {
            Table::open_blob(
                Arc::clone(meter) as Arc<dyn BlobStore>,
                self.path.file_name().unwrap().to_string_lossy(),
                None,
                CloudReadOptions {
                    load_leaf_filters: false,
                    load_inverted: false,
                    ..Default::default()
                },
            )?
        } else {
            Table::open_without_filters(&self.path, None)?
        };
        Ok(Arc::new(table))
    }
}

struct Query {
    sql: String,
    partition: usize,
    expected: Vec<u64>,
    matching_leaves: usize,
}

struct Oracle {
    points: HashMap<String, Vec<u64>>,
    ordered_time: Vec<(i64, u64)>,
}

impl Oracle {
    fn new(rows: Range<usize>, order: &[usize], records: &[Record], index_time: bool) -> Self {
        let mut points = HashMap::<_, Vec<_>>::new();
        let mut ordered_time = Vec::new();
        for id in rows.clone() {
            let doc = &records[order[id]];
            if let Some(point) = &doc.point {
                points.entry(point.clone()).or_default().push(id as u64);
            }
            if index_time && let Some(time) = doc.time {
                ordered_time.push((time, id as u64));
            }
        }
        ordered_time.sort_unstable();
        Self {
            points,
            ordered_time,
        }
    }

    fn point(&self, corpus: Corpus, partition: usize, needle: &str, leaves: &[usize]) -> Query {
        let expected = self.points.get(needle).cloned().unwrap_or_default();
        let field = point_field(corpus);
        let sql = format!(
            "SELECT _pk FROM p{partition} WHERE json_get_str(_doc, '$.{field}') = {}",
            sql_string(needle)
        );
        Query::new(sql, partition, expected, leaves)
    }

    fn range(&self, low: i64, high: i64, leaves: &[usize]) -> Query {
        let field = time_field(Corpus::Bluesky);
        let begin = self.ordered_time.partition_point(|&(time, _)| time < low);
        let end = self.ordered_time.partition_point(|&(time, _)| time <= high);
        let expected = self.ordered_time[begin..end]
            .iter()
            .map(|&(_, key)| key)
            .collect();
        let sql = format!(
            "SELECT _pk FROM p0 WHERE json_get_i64(_doc, '$.{field}') BETWEEN {low} AND {high}"
        );
        Query::new(sql, 0, expected, leaves)
    }
}

impl Query {
    fn new(sql: String, partition: usize, mut expected: Vec<u64>, leaves: &[usize]) -> Self {
        expected.sort_unstable();
        let matching_leaves = expected
            .iter()
            .map(|&key| leaves.partition_point(|&start| start <= key as usize))
            .fold((0, 0), |(last, count), leaf| {
                (leaf, count + usize::from(last != leaf))
            })
            .1;
        Self {
            sql,
            partition,
            expected,
            matching_leaves,
        }
    }
}

fn order(rows: usize, shuffle: bool) -> Vec<usize> {
    let mut order: Vec<_> = (0..rows).collect();
    if shuffle {
        let mut seed = 13;
        for end in (1..rows).rev() {
            order.swap(end, random(&mut seed) as usize % (end + 1));
        }
    }
    order
}

fn leaf_starts(runs: &[Run], leaf_rows: usize) -> Vec<usize> {
    runs.iter()
        .flat_map(|run| run.rows.clone().step_by(leaf_rows))
        .collect()
}

pub(crate) fn meter(root: &Path) -> Result<Arc<MeteredBlobStore>> {
    let fs = Arc::new(LocalFsBlobStore::new(root)?);
    // Virtual query latency is derived from actual S3-compatible Range GETs.
    Ok(Arc::new(MeteredBlobStore::new(fs, CloudProfile::LocalS3)))
}

struct Pass {
    latencies: Vec<f64>,
    leaves: usize,
    pruned: usize,
    fp: usize,
    gets: u64,
    bytes: u64,
    miss_queries: usize,
    miss_gets: u64,
}

impl Pass {
    fn stats(&mut self) -> [f64; 3] {
        percentiles(&mut self.latencies)
    }

    fn gets_per_query(&self) -> f64 {
        self.gets as f64 / self.latencies.len() as f64
    }

    fn cost(&self) -> f64 {
        self.gets_per_query() * S3.rates().get_per_1k_usd * 1_000.0
    }
}

fn run_queries(
    rt: &Runtime,
    session: &SessionContext,
    queries: &[Query],
    meter: Option<&MeteredBlobStore>,
) -> Result<Pass> {
    let mut result = Pass {
        latencies: Vec::with_capacity(queries.len()),
        leaves: 0,
        pruned: 0,
        fp: 0,
        gets: 0,
        bytes: 0,
        miss_queries: 0,
        miss_gets: 0,
    };
    for query in queries {
        let plan = sql_plan(rt, session, &query.sql)?;
        let before = meter.map(MeteredBlobStore::stats);
        let start = Instant::now();
        let context = session.task_ctx();
        let batches = rt.block_on(collect(Arc::clone(&plan), Arc::clone(&context)))?;
        let cpu_ms = elapsed(start);
        let stats = find_scan(plan.as_ref())
            .and_then(|scan| scan.scan_stats(&context))
            .ok_or("missing Stage 13 SQL scan stats")?;
        let mut actual = Vec::new();
        for batch in batches {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or("unexpected primary-key type")?;
            for row in 0..keys.len() {
                actual.push(u64::from_be_bytes(keys.value(row).try_into()?));
            }
        }
        actual.sort_unstable();
        if actual != query.expected || stats.leaves_scanned < query.matching_leaves {
            return Err(format!(
                "Stage 13 exact SQL parity failure in p{}: {} (expected {} keys, got {})",
                query.partition,
                query.sql,
                query.expected.len(),
                actual.len()
            )
            .into());
        }
        let (gets, bytes) =
            before
                .zip(meter.map(MeteredBlobStore::stats))
                .map_or((0, 0), |(before, after)| {
                    (
                        after.get_calls - before.get_calls,
                        after.get_bytes - before.get_bytes,
                    )
                });
        result.gets += gets;
        result.bytes += bytes;
        if query.expected.is_empty() {
            result.miss_queries += 1;
            result.miss_gets += gets;
        }
        result.latencies.push(
            cpu_ms
                + gets as f64 * S3.ttfb_ms() as f64
                + bytes as f64 / (1_000.0 * S3.bandwidth_mb_per_s()),
        );
        result.leaves += stats.leaves_total;
        result.pruned += stats.filter_pruned_leaves;
        result.fp += stats.leaves_scanned - query.matching_leaves;
    }
    Ok(result)
}

fn stack_session(tables: Vec<Arc<Table>>) -> Result<SessionContext> {
    let session = create_schemaless_session(1, true);
    session.register_table(
        "p0",
        Arc::new(LiveSchemalessTableProvider::new(Arc::new(
            LiveComponentStack::new(Arc::new(ComponentSnapshot {
                generation: 0,
                mem: None,
                tables,
                mow_bitmaps: None,
            })),
        ))),
    )?;
    Ok(session)
}

fn tenant_session(tables: &[Arc<Table>]) -> Result<SessionContext> {
    let session = create_schemaless_session(1, true);
    for (index, table) in tables.iter().enumerate() {
        session.register_table(
            format!("p{index}"),
            Arc::new(SchemalessTableProvider::new(Arc::clone(table))),
        )?;
    }
    Ok(session)
}

struct BudgetedFilters {
    tables: Vec<Arc<Table>>,
    bundles_bytes: Vec<usize>,
    alignment: Box<[u8]>,
}

impl BudgetedFilters {
    fn bytes(&self) -> usize {
        self.bundles_bytes.iter().sum::<usize>() + self.alignment.len()
    }
}

/// Round fractional Bloom cache-line targets to a shared whole-line budget.
pub(crate) fn allocate_lines(weights: &[f64], caps: &[usize], total: usize) -> Vec<usize> {
    let active = weights.iter().filter(|&&weight| weight > 0.0).count();
    // A positive target builds at least one cache line when it fits. Skipping
    // small leaves entirely would turn every probe of those leaves into a pass.
    let mut lines: Vec<_> = weights
        .iter()
        .map(|&weight| usize::from(active <= total && weight > 0.0))
        .collect();
    let weights: Vec<_> = weights
        .iter()
        .zip(&lines)
        .map(|(&weight, &line)| (weight - line as f64).max(0.0))
        .collect();
    let mut remaining = total - lines.iter().sum::<usize>();
    while remaining > 0 {
        let weight: f64 = (0..caps.len())
            .filter(|&i| lines[i] < caps[i])
            .map(|i| weights[i])
            .sum();
        let mut remainders = Vec::new();
        let before = remaining;
        for (i, &cap) in caps.iter().enumerate() {
            if cap == lines[i] {
                continue;
            }
            let share = if weight > 0.0 {
                before as f64 * weights[i] / weight
            } else {
                0.0
            };
            let grant = (share.floor() as usize).min(cap - lines[i]).min(remaining);
            lines[i] += grant;
            remaining -= grant;
            if lines[i] < cap {
                remainders.push((share.fract(), i));
            }
        }
        remainders.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        for (_, i) in remainders {
            if remaining == 0 {
                break;
            }
            lines[i] += 1;
            remaining -= 1;
        }
        if remaining == before {
            break;
        }
    }
    lines
}

fn budgeted_filters(
    tables: &[Arc<Table>],
    inputs: &[LeafFilterInputs],
    leaf_keys: &[Vec<usize>],
    desired: &[f64],
    budget: usize,
) -> Result<BudgetedFilters> {
    let mut weights = Vec::new();
    let mut caps = Vec::new();
    for (keys, &bits) in leaf_keys.iter().zip(desired) {
        for &distinct in keys {
            weights.push(distinct as f64 * bits / (8 * LINE) as f64);
            caps.push((distinct * 32).div_ceil(8 * LINE));
        }
    }
    let all_lines = allocate_lines(&weights, &caps, budget / LINE);
    let mut next = 0;
    let mut views = Vec::with_capacity(tables.len());
    let mut bundles_bytes = Vec::new();
    for (i, (table, input)) in tables.iter().zip(inputs).enumerate() {
        let end = next + table.leaves().len();
        let bundle = input.build(&[desired[i]], &[Some(all_lines[next..end].to_vec())])?;
        next = end;
        bundles_bytes.push(bundle.memory_bytes());
        views.push(table.with_filter_bundle(Some(bundle))?);
    }
    let slack = budget
        .checked_sub(bundles_bytes.iter().sum())
        .ok_or("filter allocation exceeds requested bytes")?;
    if slack >= LINE {
        return Err(format!(
            "filter capacity could not use {slack} bytes of {budget} allocated bytes"
        )
        .into());
    }
    Ok(BudgetedFilters {
        tables: views,
        bundles_bytes,
        alignment: vec![0; slack].into_boxed_slice(),
    })
}

#[derive(Serialize)]
struct MonkeyRow {
    corpus: &'static str,
    query_kind: &'static str,
    backend: &'static str,
    budget_bpk: usize,
    policy: &'static str,
    flt_memory_bytes: usize,
    effective_bpk: f64,
    queries: usize,
    total_leaves: usize,
    pruned_leaves: usize,
    fp_leaves: usize,
    s3_gets_per_query: f64,
    s3_cost_per_1m_usd: f64,
    p50_ms: f64,
    p95_ms: f64,
    exact_parity: bool,
    distinct_keys: usize,
}

#[derive(Serialize)]
struct LevelRow {
    corpus: &'static str,
    budget_bpk: usize,
    tier: &'static str,
    runs: usize,
    rows: usize,
    uniform_bpk: f64,
    monkey_bpk: f64,
    leaf_monkey_bpk: f64,
    distinct_keys: usize,
    leaves: usize,
    exact_parity: bool,
}

pub(super) fn monkey(
    root: &Path,
    corpus: Corpus,
    records: &[Record],
    scale: Scale,
    csv: &mut csv::Writer<File>,
    levels_csv: &mut csv::Writer<File>,
) -> Result<()> {
    let root = root.join("monkey");
    fs::create_dir(&root)?;
    let rows = match (corpus, scale.quick) {
        (Corpus::Bluesky, _) => scale.sky_rows,
        (_, true) => 4_800,
        (_, false) => 1_000_000,
    };
    // Mix each real corpus across the runs to isolate the effect of tier size
    // on probes per distinct key.
    let order = order(rows, true);
    let l2 = rows * 15 / 100;
    let (l1, l0) = if scale.quick {
        (rows / 100, rows / 400)
    } else {
        (4_000, 1_000)
    };
    let base = rows - l2 - 3 * l1 - 8 * l0;
    let mut start = 0;
    let runs = [(3, base), (2, l2)]
        .into_iter()
        .chain(std::iter::repeat_n((1, l1), 3))
        .chain(std::iter::repeat_n((0, l0), 8))
        .enumerate()
        .map(|(i, (level, count))| {
            let run_rows = start..start + count;
            start = run_rows.end;
            Run::build(
                &root,
                &format!("run-{i}"),
                run_rows,
                level,
                &order,
                records,
                options(corpus, scale.leaf, false),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let oracle = Oracle::new(0..rows, &order, records, corpus == Corpus::Bluesky);
    let leaves = leaf_starts(&runs, scale.leaf);
    let (misses, extra_misses, hits, ranges) = if scale.quick {
        (12, 12, 5, 8)
    } else {
        (900, 6_000, 50, 100)
    };
    let mut miss_seed = 102;
    let mut seen = HashSet::new();
    let point_misses: Vec<_> = (0..extra_misses)
        .map(|_| {
            loop {
                let id = random(&mut miss_seed) as usize % 10_000_000;
                let needle = missing(corpus, id);
                if !oracle.points.contains_key(&needle) && seen.insert(needle.clone()) {
                    break oracle.point(corpus, 0, &needle, &leaves);
                }
            }
        })
        .collect();
    let mut seed = 101;
    let point_hits: Vec<_> = (0..hits)
        .map(|_| {
            let mut id = random(&mut seed) as usize % rows;
            while records[order[id]].point.is_none() {
                id = (id + 1) % rows;
            }
            oracle.point(
                corpus,
                0,
                records[order[id]].point.as_deref().unwrap(),
                &leaves,
            )
        })
        .collect();
    let range_samples = (corpus == Corpus::Bluesky).then(|| {
        (0..ranges)
            .map(|_| {
                let (time, _) =
                    oracle.ordered_time[random(&mut seed) as usize % oracle.ordered_time.len()];
                oracle.range(time - 250, time + 249, &leaves)
            })
            .collect::<Vec<_>>()
    });
    let rt = runtime(1)?;
    let tiers: Vec<_> = runs.iter().map(|run| run.level).collect();
    let point_spec = point_filter(corpus, 8.0);
    for (backend, meter) in [("local", None), ("S3Standard", Some(meter(&root)?))] {
        let tables = runs
            .iter()
            .map(|run| run.open(meter.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let mut record = |kind,
                          policy,
                          bpk,
                          bytes,
                          distinct_keys,
                          session: &SessionContext,
                          queries: &[Query]|
         -> Result<()> {
            let mut pass = run_queries(&rt, session, queries, meter.as_deref())?;
            let [p50_ms, p95_ms, _] = pass.stats();
            csv.serialize(MonkeyRow {
                corpus: corpus.name(),
                query_kind: kind,
                backend,
                budget_bpk: bpk,
                policy,
                flt_memory_bytes: bytes,
                effective_bpk: bytes as f64 * 8.0 / distinct_keys as f64,
                queries: queries.len(),
                total_leaves: pass.leaves,
                pruned_leaves: pass.pruned,
                fp_leaves: pass.fp,
                s3_gets_per_query: pass.gets_per_query(),
                s3_cost_per_1m_usd: pass.cost(),
                p50_ms,
                p95_ms,
                exact_parity: true,
                distinct_keys,
            })?;
            Ok(())
        };
        let point_inputs = inputs(&tables, std::slice::from_ref(&point_spec))?;
        let leaf_keys = distinct_keys_per_leaf(&point_inputs, &point_spec);
        let table_keys: Vec<usize> = leaf_keys.iter().map(|keys| keys.iter().sum()).collect();
        let table_leaves: Vec<_> = tables.iter().map(|table| table.leaves().len()).collect();
        let distinct_keys: usize = table_keys.iter().sum();
        for bpk in [2, 4, 6, 8, 12] {
            let budget = distinct_keys * bpk / 8;
            let target = bpk as f64;
            // At 12 bpk, sample more misses to resolve rare false positives.
            let miss_count = if bpk == 12 { extra_misses } else { misses };
            let samples = [
                ("point_miss", &point_misses[..miss_count]),
                ("point_hit", point_hits.as_slice()),
            ];
            let mut bytes_by_policy = Vec::new();
            for (policy, desired) in [
                ("uniform", vec![target; tables.len()]),
                (
                    "pk_monkey_naive",
                    monkey_flt_bits_for_stack(target, &table_keys, &tiers),
                ),
                (
                    "leaf_monkey",
                    monkey_flt_bits_for_leaves(target, &table_keys, &table_leaves, &tiers),
                ),
            ] {
                let filters =
                    budgeted_filters(&tables, &point_inputs, &leaf_keys, &desired, budget)?;
                assert_eq!(filters.bytes(), budget);
                let session = stack_session(filters.tables)?;
                for (kind, queries) in samples {
                    record(kind, policy, bpk, budget, distinct_keys, &session, queries)?;
                }
                bytes_by_policy.push(filters.bundles_bytes);
            }
            if backend == "local" {
                for (tier, name) in TIER_NAMES.iter().enumerate() {
                    let indices: Vec<_> = (0..runs.len())
                        .filter(|&i| tiers[i] as usize == tier)
                        .collect();
                    let tier_keys: usize = indices.iter().map(|&i| table_keys[i]).sum();
                    let budget_bpk = |bytes: &[usize]| {
                        indices.iter().map(|&i| bytes[i]).sum::<usize>() as f64 * 8.0
                            / tier_keys as f64
                    };
                    levels_csv.serialize(LevelRow {
                        corpus: corpus.name(),
                        budget_bpk: bpk,
                        tier: name,
                        runs: indices.len(),
                        rows: indices.iter().map(|&i| runs[i].rows.len()).sum(),
                        uniform_bpk: budget_bpk(&bytes_by_policy[0]),
                        monkey_bpk: budget_bpk(&bytes_by_policy[1]),
                        leaf_monkey_bpk: budget_bpk(&bytes_by_policy[2]),
                        distinct_keys: tier_keys,
                        leaves: indices.iter().map(|&i| table_leaves[i]).sum(),
                        exact_parity: true,
                    })?;
                }
            }
        }
        if let Some(queries) = &range_samples {
            let spec = range_filter(corpus, 8.0);
            let range_inputs = inputs(&tables, std::slice::from_ref(&spec))?;
            let distinct_keys = distinct_keys_per_leaf(&range_inputs, &spec)
                .into_iter()
                .flatten()
                .sum();
            let mut bytes = 0;
            let mut views = Vec::with_capacity(tables.len());
            for (table, input) in tables.iter().zip(range_inputs) {
                let bundle = input.build(&[spec.bits_per_key], &[None])?;
                bytes += bundle.memory_bytes();
                views.push(table.with_filter_bundle(Some(bundle))?);
            }
            let session = stack_session(views)?;
            record(
                "range_500us",
                "snarf",
                8,
                bytes,
                distinct_keys,
                &session,
                queries,
            )?;
        }
    }
    Ok(())
}

fn inputs(tables: &[Arc<Table>], specs: &[LeafFilterSpec]) -> Result<Vec<LeafFilterInputs>> {
    Ok(tables
        .iter()
        .map(|table| LeafFilterInputs::read(table, specs))
        .collect::<lsm_engine::Result<_>>()?)
}

fn distinct_keys_per_leaf(inputs: &[LeafFilterInputs], spec: &LeafFilterSpec) -> Vec<Vec<usize>> {
    inputs
        .iter()
        .map(|input| {
            input
                .unique_values(&spec.path, spec.value_type)
                .unwrap()
                .collect()
        })
        .collect()
}

fn tenant_queries(
    corpus: Corpus,
    oracles: &[Oracle],
    hit_keys: &[Vec<&str>],
    leaves: &[usize],
    count: usize,
    mut seed: u64,
) -> Vec<Query> {
    let zipf = Zipf::new(PARTITIONS, 2.0);
    (0..count)
        .map(|i| {
            let partition = zipf.sample(&mut seed);
            let oracle = &oracles[partition];
            if i % 5 == 0 {
                let keys = &hit_keys[partition];
                let needle = keys[random(&mut seed) as usize % keys.len()];
                oracle.point(corpus, partition, needle, leaves)
            } else {
                let mut id = random(&mut seed) as usize % 10_000_000;
                loop {
                    let needle = missing(corpus, id);
                    if !oracle.points.contains_key(&needle) {
                        break oracle.point(corpus, partition, &needle, leaves);
                    }
                    id += 1;
                }
            }
        })
        .collect()
}

#[derive(Serialize)]
struct ElasticRow {
    corpus: &'static str,
    budget_bpk: usize,
    policy: &'static str,
    flt_memory_bytes: usize,
    effective_bpk: f64,
    queries: usize,
    s3_gets_per_query: f64,
    s3_bytes_per_query: f64,
    s3_cost_per_1m_usd: f64,
    fp_leaves_per_query: f64,
    p50_ms: f64,
    p95_ms: f64,
    exact_parity: bool,
    distinct_keys: usize,
    budget_bytes: usize,
    miss_queries: usize,
    fp_s3_gets_per_query: f64,
    miss_s3_gets_per_query: f64,
    mean_ms: f64,
}

#[derive(Serialize)]
struct SliceRow {
    corpus: &'static str,
    budget_bpk: usize,
    heat_bucket: &'static str,
    partitions: usize,
    avg_probes: f64,
    avg_active_slices: f64,
    avg_effective_bpk: f64,
}

pub(super) fn elastic(
    root: &Path,
    corpus: Corpus,
    records: &[Record],
    scale: Scale,
    csv: &mut csv::Writer<File>,
    slices_csv: &mut csv::Writer<File>,
) -> Result<()> {
    let root = root.join("elastic");
    fs::create_dir(&root)?;
    let order = order(scale.log_rows, false);
    let per_partition = order.len() / PARTITIONS;
    let runs = (0..PARTITIONS)
        .map(|i| {
            Run::build(
                &root,
                &format!("tenant-{i}"),
                i * per_partition..(i + 1) * per_partition,
                0,
                &order,
                records,
                options(corpus, scale.leaf, false),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let oracles: Vec<_> = runs
        .iter()
        .map(|run| Oracle::new(run.rows.clone(), &order, records, false))
        .collect();
    let hit_keys: Vec<_> = oracles
        .iter()
        .map(|oracle| {
            let mut keys: Vec<_> = oracle.points.keys().map(String::as_str).collect();
            keys.sort_unstable();
            keys
        })
        .collect();
    let leaves = leaf_starts(&runs, scale.leaf);
    let warmup = tenant_queries(
        corpus,
        &oracles,
        &hit_keys,
        &leaves,
        scale.elastic_queries * 4,
        202,
    );
    let queries = tenant_queries(
        corpus,
        &oracles,
        &hit_keys,
        &leaves,
        scale.elastic_queries,
        303,
    );
    let meter = meter(&root)?;
    let tables = runs
        .iter()
        .map(|run| run.open(Some(&meter)))
        .collect::<Result<Vec<_>>>()?;
    let rt = runtime(1)?;
    let specs = [point_filter(corpus, 8.0)];
    let inputs = inputs(&tables, &specs)?;
    let leaf_keys = distinct_keys_per_leaf(&inputs, &specs[0]);
    let entries: Vec<usize> = leaf_keys.iter().map(|keys| keys.iter().sum()).collect();
    let distinct_keys: usize = entries.iter().sum();
    let mut controller = ElasticLeafFilterController::default();
    let elastic = tables
        .iter()
        .map(|table| {
            let bundle = ElasticFilterBundle::build(table, &specs, 16.0)?;
            table.with_elastic_filters(bundle)
        })
        .collect::<lsm_engine::Result<Vec<_>>>()?;
    let elastic_session = tenant_session(&elastic)?;
    run_queries(&rt, &elastic_session, &warmup, Some(&meter))?;
    for bpk in [2, 4, 6, 10] {
        let target = distinct_keys * bpk / 8;
        controller.rebalance(&elastic, target)?;
        let budget = controller.active_filter_memory_bytes();
        if budget > target {
            return Err("ElasticBF exceeded the byte cap".into());
        }
        let mut stats = controller.slice_stats();
        stats.sort_by_key(|(i, _, probes, _)| (std::cmp::Reverse(*probes), *i));
        for (name, bucket) in [
            ("Hot", &stats[..4]),
            ("Warm", &stats[4..8]),
            ("Cold", &stats[8..]),
        ] {
            let partitions = bucket.len();
            slices_csv.serialize(SliceRow {
                corpus: corpus.name(),
                budget_bpk: bpk,
                heat_bucket: name,
                partitions,
                avg_probes: bucket.iter().map(|s| s.2).sum::<u64>() as f64 / partitions as f64,
                avg_active_slices: bucket.iter().map(|s| s.1).sum::<f64>() / partitions as f64,
                avg_effective_bpk: bucket.iter().map(|s| s.3).sum::<usize>() as f64 * 8.0
                    / bucket.iter().map(|s| entries[s.0]).sum::<usize>() as f64,
            })?;
        }
        let actual_bpk = budget as f64 * 8.0 / distinct_keys as f64;
        let monkey_bits = monkey_flt_bits_for_stack(actual_bpk, &entries, &[0; PARTITIONS]);
        let uniform = budgeted_filters(
            &tables,
            &inputs,
            &leaf_keys,
            &[actual_bpk; PARTITIONS],
            budget,
        )?;
        let monkey = budgeted_filters(&tables, &inputs, &leaf_keys, &monkey_bits, budget)?;
        for (policy, session, bytes) in [
            ("uniform", tenant_session(&uniform.tables)?, uniform.bytes()),
            ("monkey", tenant_session(&monkey.tables)?, monkey.bytes()),
            ("elastic", elastic_session.clone(), budget),
        ] {
            assert_eq!(bytes, budget);
            let mut pass = run_queries(&rt, &session, &queries, Some(&meter))?;
            assert_eq!(pass.miss_queries, queries.len() * 4 / 5);
            let [p50_ms, p95_ms, _] = pass.stats();
            csv.serialize(ElasticRow {
                corpus: corpus.name(),
                budget_bpk: bpk,
                policy,
                flt_memory_bytes: bytes,
                effective_bpk: actual_bpk,
                queries: queries.len(),
                s3_gets_per_query: pass.gets_per_query(),
                s3_bytes_per_query: pass.bytes as f64 / queries.len() as f64,
                s3_cost_per_1m_usd: pass.cost(),
                fp_leaves_per_query: pass.fp as f64 / queries.len() as f64,
                p50_ms,
                p95_ms,
                exact_parity: true,
                distinct_keys,
                budget_bytes: target,
                miss_queries: pass.miss_queries,
                // All GETs on oracle misses are wasted. Normalize by the whole
                // workload here, and by just the miss queries in the next field.
                fp_s3_gets_per_query: pass.miss_gets as f64 / queries.len() as f64,
                miss_s3_gets_per_query: pass.miss_gets as f64 / pass.miss_queries as f64,
                mean_ms: pass.latencies.iter().sum::<f64>() / queries.len() as f64,
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::allocate_lines;

    #[test]
    fn a_small_positive_target_keeps_one_bloom_line_when_it_fits() {
        assert_eq!(
            allocate_lines(&[0.1, 2.2, 7.7, 0.0], &[1, 4, 16, 160], 10),
            [1, 2, 7, 0],
        );
    }
}
