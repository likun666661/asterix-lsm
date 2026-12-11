use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use lsm_engine::schemaless::{
    ElasticFilterBundle, ElasticLeafFilterController, LeafFilterSpec, Table,
};
use serde::Serialize;
use tokio::runtime::Runtime;

use super::readers;
use super::workload::{self, point};
use super::{CLIENTS, Corpus, Profile, TENANTS, cloud, mb};
use crate::stage11::engines::{self, AmaxBuilder, Engine, Reader, Source};
use crate::stage11::tantivy::TextIndex;
use crate::stage11::workload::{Answers, Field, Filter, Oracle, Query, Statement};
use crate::stage13::{Zipf, missing, random};
use crate::stage612::disk_bytes;
use crate::{Result, cache, elapsed};

const MIXED: usize = 4;

pub(super) type PointKeys = HashMap<String, Vec<Vec<u8>>>;

pub(super) struct Tenant {
    pub amax: PathBuf,
    text: PathBuf,
    queries: Vec<Query>,
    answers: [Answers; 1],
    pub points: PointKeys,
    pub hit_values: Vec<String>,
}

fn point_query(value: String) -> Query {
    Query {
        id: "point-miss",
        archetype: "point-miss",
        statements: vec![Statement {
            terms: Vec::new(),
            filter: Some(Filter::Eq {
                field: Field::Point,
                value,
            }),
            group: None,
            sum: None,
            limit: None,
        }],
    }
}

fn build(
    root: &Path,
    corpus: Corpus,
    profile: Profile,
    tenant: usize,
    suite: &[Query],
) -> Result<Tenant> {
    let amax_dir = root.join(format!("amax-{tenant}"));
    fs::create_dir(&amax_dir)?;
    let amax = amax_dir.join("data.amax");
    let text = root.join(format!("text-{tenant}"));
    let index = TextIndex::create(&text, corpus)?;
    let mut writer = index.writer(CLIENTS, true)?;
    let mut options = engines::options(corpus, profile.leaf_rows());
    options.leaf_filters.truncate(1);
    let mut am = AmaxBuilder::new(&amax, options)?;

    let mut points = PointKeys::new();
    let n = workload::visit_tenant(root, tenant, |row| {
        if let Some(key) = point(corpus, &row) {
            points.entry(key).or_default().push(row.pk.into_bytes());
        }
        Ok(())
    })?;
    if n != (profile.rows(corpus) - tenant).div_ceil(TENANTS) || points.is_empty() {
        return Err(format!("Stage 14 {tenant} partition size or point-key mismatch").into());
    }
    let mut hit_values: Vec<_> = points.keys().cloned().collect();
    hit_values.sort_unstable();
    let mut queries: Vec<_> = [0, 2, 3, 4].map(|i| suite[i].clone()).into();
    if let Some(Filter::Eq { value, .. }) = &mut queries[0].statements[0].filter {
        *value = hit_values[hit_values.len() / 2].clone();
    }
    if points.contains_key("~stage11-miss~") {
        return Err("Stage 14 point pair miss exists in tenant input".into());
    }
    // Pre-plan a bank of in-domain misses. The same bank is read by all engines.
    let mut seed = tenant as u64 + 140;
    let mut negatives = std::collections::HashSet::new();
    while negatives.len() < 16 {
        let value = missing(corpus.stage8(), random(&mut seed) as usize % 10_000_000);
        if !points.contains_key(&value) && negatives.insert(value.clone()) {
            queries.push(point_query(value));
        }
    }
    let mut oracle = Oracle::new(corpus, &queries[..MIXED]);
    workload::visit_tenant(root, tenant, |row| {
        oracle.apply(&row.doc, 1);
        index.add(&writer, &row.pk, row.doc.clone())?;
        am.add(row)
    })?;
    let mut answers = oracle.answers();
    answers.extend(Oracle::new(corpus, &queries[MIXED..]).answers());
    am.finish()?;
    writer.commit()?;
    writer.wait_merging_threads()?;
    if index.reader()?.searcher().num_docs() != n as u64 {
        return Err("Stage 14 tenant Tantivy row count mismatch".into());
    }
    let table = Table::open(&amax, None)?;
    if table
        .leaves()
        .iter()
        .map(|leaf| leaf.zero.live_rows)
        .sum::<usize>()
        != n
    {
        return Err("Stage 14 tenant ASTRSC05 row count mismatch".into());
    }
    Ok(Tenant {
        amax,
        text,
        queries,
        answers: [answers],
        points,
        hit_values,
    })
}

pub(super) fn elastic(tables: &[Arc<Table>], spec: &LeafFilterSpec) -> Result<Vec<Arc<Table>>> {
    tables
        .iter()
        .map(|table| {
            table
                .with_elastic_filters(ElasticFilterBundle::build(
                    table,
                    std::slice::from_ref(spec),
                    16.0,
                )?)
                .map_err(Into::into)
        })
        .collect()
}

pub(super) struct Probe {
    pub tenant: usize,
    pub value: String,
    pub hit: bool,
}

pub(super) fn probes(
    corpus: Corpus,
    tenants: &[Tenant],
    zipf: &Zipf,
    count: usize,
    mut seed: u64,
) -> Vec<Probe> {
    (0..count)
        .map(|i| {
            let tenant = zipf.sample(&mut seed);
            let keys = &tenants[tenant];
            let hit = i.is_multiple_of(5);
            let value = if hit {
                keys.hit_values[random(&mut seed) as usize % keys.hit_values.len()].clone()
            } else {
                let mut id = random(&mut seed) as usize % 10_000_000;
                loop {
                    let value = missing(corpus.stage8(), id);
                    if !keys.points.contains_key(&value) {
                        break value;
                    }
                    id += 1;
                }
            };
            Probe { tenant, value, hit }
        })
        .collect()
}

pub(super) fn train(tables: &[Arc<Table>], spec: &LeafFilterSpec, training: &[Probe]) {
    for probe in training {
        let table = &tables[probe.tenant];
        for leaf in 0..table.leaves().len() {
            table.may_contain_str_leaf(leaf, &spec.path, &probe.value);
        }
    }
}

#[derive(Serialize)]
struct LocalRow {
    corpus: Corpus,
    engine: &'static str,
    total_disk_mb: f64,
    cold_open_16_ms: f64,
    filter_or_index_meta_mb: f64,
    mixed_8c_qps: f64,
    mixed_p50_ms: f64,
    mixed_p95_ms: f64,
    point_miss_8c_qps: f64,
    point_miss_p50_ms: f64,
    exact_parity: bool,
}

struct Arena<'a> {
    corpus: Corpus,
    profile: Profile,
    tenants: &'a [Tenant],
    rt: &'a Runtime,
    zipf: &'a Zipf,
}

impl Arena<'_> {
    fn client(&self, engine: Engine, sources: &[Source]) -> Result<Vec<Reader>> {
        sources
            .iter()
            .zip(self.tenants)
            .map(|(source, tenant)| {
                readers::prepare(engine, source, self.corpus, &tenant.queries, self.rt)
            })
            .collect()
    }

    fn measure(
        &self,
        name: &'static str,
        engine: Engine,
        sources: &[Source],
        footprint: (u64, f64, u64),
        csv: &mut csv::Writer<File>,
    ) -> Result<()> {
        let clients = (0..CLIENTS)
            .map(|_| self.client(engine, sources))
            .collect::<Result<Vec<_>>>()?;
        for (reader, tenant) in clients[0].iter().zip(self.tenants) {
            readers::verify(reader, &tenant.queries, &tenant.answers, 0, self.rt)?;
        }
        let duration = self.profile.serving;
        let phase = |misses| -> Result<_> {
            let request = |client: usize, sequence: usize, seed: &mut u64| {
                let partition = self.zipf.sample(seed);
                let tenant = &self.tenants[partition];
                let query = if misses {
                    MIXED + (random(seed) as usize % (tenant.queries.len() - MIXED))
                } else {
                    sequence % MIXED
                };
                readers::check(
                    &clients[client][partition],
                    query,
                    &tenant.queries[query],
                    &tenant.answers,
                    self.rt,
                )?;
                Ok(0)
            };
            // Each measured phase uses the same deterministic streams.
            let mut samples = readers::timed(duration, 1, request)?.remove(0);
            let [p50, p95, _] = samples.percentiles();
            if samples.0.is_empty() {
                return Err("Stage 14 tenant workload produced no samples".into());
            }
            Ok((samples.qps(duration.as_secs_f64()), p50, p95))
        };
        let (mixed_8c_qps, mixed_p50_ms, mixed_p95_ms) = phase(false)?;
        let (point_miss_8c_qps, point_miss_p50_ms, _) = phase(true)?;
        csv.serialize(LocalRow {
            corpus: self.corpus,
            engine: name,
            total_disk_mb: mb(footprint.0),
            cold_open_16_ms: footprint.1,
            filter_or_index_meta_mb: mb(footprint.2),
            mixed_8c_qps,
            mixed_p50_ms,
            mixed_p95_ms,
            point_miss_8c_qps,
            point_miss_p50_ms,
            exact_parity: true,
        })?;
        Ok(())
    }

    fn local(
        &self,
        spec: &LeafFilterSpec,
        distinct: usize,
        training: &[Probe],
        csv: &mut csv::Writer<File>,
    ) -> Result<()> {
        let disk = self
            .tenants
            .iter()
            .try_fold(0, |sum, tenant| -> Result<_> {
                Ok(sum + disk_bytes(tenant.amax.parent().unwrap())?)
            })?;
        let start = Instant::now();
        let cache = cache();
        let tables = self
            .tenants
            .iter()
            .map(|tenant| Table::open(&tenant.amax, Some(Arc::clone(&cache))).map(Arc::new))
            .collect::<lsm_engine::Result<Vec<_>>>()?;
        let open_ms = elapsed(start);
        let views = elastic(&tables, spec)?;
        train(&views, spec, training);
        let mut controller = ElasticLeafFilterController::default();
        controller.rebalance(&views, distinct * 4 / 8)?;
        let active = controller.active_filter_memory_bytes();
        let sources: Vec<_> = views.into_iter().map(Source::Settled).collect();
        for (name, engine) in [
            ("astrsc05_v13_elastic_4bpk_sql", Engine::Sql),
            ("astrsc05_v13_elastic_4bpk_native", Engine::Native),
        ] {
            self.measure(name, engine, &sources, (disk, open_ms, active as u64), csv)?;
        }
        drop((sources, controller, tables));

        let mut disk = 0;
        let mut index_meta = 0;
        for tenant in self.tenants {
            disk += disk_bytes(&tenant.text)?;
            for entry in fs::read_dir(&tenant.text)? {
                let entry = entry?;
                if entry
                    .path()
                    .extension()
                    .is_some_and(|ext| matches!(ext.to_str(), Some("term" | "idx" | "fast")))
                {
                    index_meta += entry.metadata()?.len();
                }
            }
        }
        let start = Instant::now();
        let sources = self
            .tenants
            .iter()
            .map(|tenant| Source::text(TextIndex::open(&tenant.text, self.corpus, 1)?, 0))
            .collect::<Result<Vec<_>>>()?;
        let open_ms = elapsed(start);
        self.measure(
            "tantivy_16tenant",
            Engine::Multi,
            &sources,
            (disk, open_ms, index_meta),
            csv,
        )
    }
}

pub(super) fn run(
    root: &Path,
    corpus: Corpus,
    profile: Profile,
    queries: &[Query],
    rt: &Runtime,
    csv: &mut super::Outputs,
) -> Result<()> {
    let tenant_root = root.join("tenants");
    fs::create_dir(&tenant_root)?;
    if workload::partition(root, &tenant_root, corpus)? != profile.rows(corpus) {
        return Err("Stage 14 partition lost input documents".into());
    }
    let tenants = (0..TENANTS)
        .map(|tenant| {
            println!(
                "stage14 {}: building tenant {}/{}",
                corpus.name(),
                tenant + 1,
                TENANTS
            );
            build(&tenant_root, corpus, profile, tenant, queries)
        })
        .collect::<Result<Vec<_>>>()?;
    let distinct = tenants.iter().map(|tenant| tenant.points.len()).sum();
    let zipf = Zipf::new(TENANTS, 2.0);
    let training = probes(corpus, &tenants, &zipf, profile.cloud_queries * 4, 141);
    let held_out = probes(corpus, &tenants, &zipf, profile.cloud_queries, 142);
    let arena = Arena {
        corpus,
        profile,
        tenants: &tenants,
        rt,
        zipf: &zipf,
    };
    let spec = super::filters::point_spec(corpus);
    arena.local(&spec, distinct, &training, &mut csv.local)?;
    cloud::run(
        arena.tenants,
        &spec,
        corpus,
        &training,
        &held_out,
        rt,
        &mut csv.cloud,
    )
}
