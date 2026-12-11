use std::fs::{self, File};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{Array, BinaryArray};
use datafusion::physical_plan::collect;
use lsm_cloud::{CloudProfile, MeteredBlobStore};
use lsm_engine::schemaless::{
    BlobStore, CloudReadOptions, ElasticLeafFilterController, LeafFilterInputs, LeafFilterSpec,
    Table, extract_meta_bundle,
};
use lsm_table::{SchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use tokio::runtime::Runtime;

use super::Corpus;
use super::filters::{LINE_BYTES, bloom_lines, leaf_keys};
use super::tenants::{Probe, Tenant, elastic, train};
use crate::stage8::sql_plan;
use crate::stage11::workload::Field;
use crate::stage13::{cloud::meter, sql_string};
use crate::{Result, elapsed};

const S3: CloudProfile = CloudProfile::S3Standard;

#[derive(Serialize)]
struct CloudRow {
    corpus: Corpus,
    budget_bpk: usize,
    policy: &'static str,
    flt_memory_bytes: usize,
    effective_bpk: f64,
    miss_s3_gets_per_query: f64,
    total_s3_gets_per_query: f64,
    s3_cost_per_1m_usd: f64,
    mean_cloud_ms: f64,
    exact_parity: bool,
}

struct Bench<'a> {
    corpus: Corpus,
    tenants: &'a [Tenant],
    meters: &'a [Arc<MeteredBlobStore>],
    queries: &'a [Probe],
    rt: &'a Runtime,
}

impl Bench<'_> {
    fn measure(&self, tables: &[Arc<Table>]) -> Result<[f64; 3]> {
        let session = create_schemaless_session(1, true);
        for (i, table) in tables.iter().enumerate() {
            session.register_table(
                format!("p{i}"),
                Arc::new(SchemalessTableProvider::new(Arc::clone(table))),
            )?;
        }
        let mut total = 0;
        let mut miss_gets = 0;
        let mut misses = 0;
        let mut total_ms = 0.0;
        for query in self.queries {
            let partition = query.tenant;
            let path = Field::Point.path(self.corpus);
            let plan = sql_plan(
                self.rt,
                &session,
                &format!(
                    "SELECT _pk FROM p{partition} WHERE json_get_str(_doc, '$.{path}') = {}",
                    sql_string(&query.value),
                ),
            )?;
            let meter = &self.meters[partition];
            let before = meter.stats();
            let start = Instant::now();
            let batches = self.rt.block_on(collect(plan, session.task_ctx()))?;
            let cpu_ms = elapsed(start);
            let after = meter.stats();
            let mut actual = Vec::new();
            for batch in &batches {
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or("unexpected Stage 14 cloud primary-key type")?;
                actual.extend((0..keys.len()).map(|i| keys.value(i)));
            }
            actual.sort_unstable();
            let expected = self.tenants[partition]
                .points
                .get(&query.value)
                .map_or(&[][..], Vec::as_slice);
            if query.hit == expected.is_empty()
                || !actual
                    .iter()
                    .copied()
                    .eq(expected.iter().map(Vec::as_slice))
            {
                return Err(format!("Stage 14 cloud exact key parity failed for tenant {partition}, expected {} keys, got {}",
                    expected.len(), actual.len()).into());
            }
            let gets = after.get_calls - before.get_calls;
            let bytes = after.get_bytes - before.get_bytes;
            total += gets;
            if !query.hit {
                misses += 1;
                miss_gets += gets;
            }
            total_ms += cpu_ms
                + gets as f64 * S3.ttfb_ms() as f64
                + bytes as f64 / (1_000.0 * S3.bandwidth_mb_per_s());
        }
        let count = self.queries.len() as f64;
        Ok([
            miss_gets as f64 / f64::from(misses),
            total as f64 / count,
            total_ms / count,
        ])
    }
}

pub(super) fn run(
    tenants: &[Tenant],
    spec: &LeafFilterSpec,
    corpus: Corpus,
    training: &[Probe],
    queries: &[Probe],
    rt: &Runtime,
    csv: &mut csv::Writer<File>,
) -> Result<()> {
    let distinct: usize = tenants.iter().map(|tenant| tenant.points.len()).sum();
    let mut meters = Vec::new();
    let mut tables = Vec::new();
    for tenant in tenants {
        fs::write(
            tenant.amax.with_file_name("data.amax.meta"),
            extract_meta_bundle(&tenant.amax)?,
        )?;
        let meter = meter(tenant.amax.parent().unwrap())?;
        tables.push(Arc::new(Table::open_blob(
            Arc::clone(&meter) as Arc<dyn BlobStore>,
            "data.amax",
            None,
            CloudReadOptions {
                load_leaf_filters: false,
                load_inverted: false,
                ..Default::default()
            },
        )?));
        meters.push(meter);
    }
    let specs = std::slice::from_ref(spec);
    let inputs = tables
        .iter()
        .map(|table| LeafFilterInputs::read(table, specs))
        .collect::<lsm_engine::Result<Vec<_>>>()?;
    let keys = inputs
        .iter()
        .map(|input| leaf_keys(input, spec))
        .collect::<Result<Vec<_>>>()?;
    let bench = Bench {
        corpus,
        tenants,
        meters: &meters,
        queries,
        rt,
    };
    for target in [2, 4] {
        let views = elastic(&tables, spec)?;
        train(&views, spec, training);
        let mut controller = ElasticLeafFilterController::default();
        let cap = distinct * target / 8;
        controller.rebalance(&views, cap)?;
        let budget = controller.active_filter_memory_bytes();
        if budget > cap || budget % LINE_BYTES != 0 {
            return Err("Stage 14 ElasticBF allocation violates its byte cap".into());
        }
        let effective_bpk = budget as f64 * 8.0 / distinct as f64;
        let lines = bloom_lines(&keys, &vec![effective_bpk; tenants.len()], budget);
        let mut offset = 0;
        let mut uniform = Vec::new();
        let mut uniform_bytes = 0;
        for (table, input) in tables.iter().zip(&inputs) {
            let end = offset + table.leaves().len();
            let bundle = input.build(&[effective_bpk], &[Some(lines[offset..end].to_vec())])?;
            uniform_bytes += bundle.memory_bytes();
            uniform.push(table.with_filter_bundle(Some(bundle))?);
            offset = end;
        }
        if uniform_bytes != budget {
            return Err(
                format!("Stage 14 Uniform {uniform_bytes} B vs ElasticBF {budget} B").into(),
            );
        }
        for (policy, views) in [("uniform", uniform), ("elastic", views)] {
            let [
                miss_s3_gets_per_query,
                total_s3_gets_per_query,
                mean_cloud_ms,
            ] = bench.measure(&views)?;
            csv.serialize(CloudRow {
                corpus,
                budget_bpk: target,
                policy,
                flt_memory_bytes: budget,
                effective_bpk,
                miss_s3_gets_per_query,
                total_s3_gets_per_query,
                s3_cost_per_1m_usd: total_s3_gets_per_query * S3.rates().get_per_1k_usd * 1_000.0,
                mean_cloud_ms,
                exact_parity: true,
            })?;
        }
    }
    Ok(())
}
