use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use datafusion::physical_plan::ExecutionPlan;
use lsm_engine::{DictLayout, Error};
use lsm_jsonbench::{BlueskyDataset, BlueskyRow};
use lsm_tantivy_bench::{
    Aggregate, QUERIES, Query, Reference, TantivyIndex, inverted_config, lsm_aggregate,
    lsm_reference, sql_aggregate, sql_context, sql_reference,
};
use serde::Serialize;

use crate::ingest::ms;
use crate::{BLOCK, DIRECT, MULTI, Manifest, SINGLE};

const REPEATS: usize = 3;

pub(crate) async fn run(
    input: &Path,
    work: &Path,
    output: &Path,
    manifest: &Manifest,
) -> Result<()> {
    let model = csv::Reader::from_path(input.join("live-model.csv"))?
        .deserialize::<BlueskyRow>()
        .collect::<csv::Result<Vec<_>>>()?;
    ensure!(model.len() == manifest.live, "wrong live-model row count");
    ensure!(
        model.windows(2).all(|pair| pair[0].pk < pair[1].pk),
        "live-model keys are unsorted or duplicated"
    );
    let references = Reference::from_rows(&model);
    for (query, reference) in QUERIES.iter().zip(&references) {
        ensure!(
            query.expected == (reference.keys.len(), reference.length_sum),
            "{} live-model aggregate differs from the spec",
            query.id
        );
    }

    // Verify the settled snapshots before any timed pair. Model bytes are
    // released before running queries to keep them out of the timed working set.
    let layouts = [
        (DIRECT, DictLayout::DirectFst),
        (BLOCK, DictLayout::BlockFst),
    ];
    for (engine, layout) in layouts {
        let dataset = open_lsm(work, engine, layout)?;
        verify_lsm_live(&dataset, &model).with_context(|| engine)?;
        dataset.close()?;
        eprintln!("{engine}: matched all {} live model rows", model.len());
    }
    let tantivy_model: HashMap<_, _> = model
        .iter()
        .map(|row| (row.pk.as_str(), (row.time_us, row.raw_json.as_str())))
        .collect();
    for engine in [MULTI, SINGLE] {
        let index = TantivyIndex::open(&work.join(engine))?;
        index.verify_live(&tantivy_model).with_context(|| engine)?;
        eprintln!("{engine}: matched all {} live model rows", model.len());
    }
    drop(tantivy_model);
    drop(model);

    let mut samples = Vec::new();
    for (engine, layout) in layouts {
        measure_lsm(work, engine, layout, &references, &mut samples).await?;
    }
    for engine in [MULTI, SINGLE] {
        measure_tantivy(work, engine, &references, &mut samples)?;
    }
    ensure!(
        samples.len() == 6 * QUERIES.len() * 2 * REPEATS * 2,
        "missing query samples"
    );

    let mut csv = csv::Writer::from_path(output.join("stage4-tantivy-queries.csv"))?;
    for sample in samples {
        csv.serialize(sample)?;
    }
    csv.flush()?;
    Ok(())
}

fn open_lsm(work: &Path, engine: &str, layout: DictLayout) -> Result<BlueskyDataset> {
    Ok(BlueskyDataset::open_with_inverted(
        work.join(engine),
        false,
        Some(inverted_config(layout)),
    )?)
}

fn verify_lsm_live(dataset: &BlueskyDataset, model: &[BlueskyRow]) -> Result<()> {
    let mut reference = model.iter();
    dataset.visit_rows(|row| {
        if reference.next() != Some(&row) {
            return Err(Error::Corruption(format!(
                "live-model mismatch at {}",
                row.pk
            )));
        }
        Ok(())
    })?;
    ensure!(
        reference.next().is_none(),
        "asterix-lsm snapshot is missing rows"
    );
    Ok(())
}

async fn measure_lsm(
    work: &Path,
    engine: &'static str,
    layout: DictLayout,
    references: &[Reference],
    samples: &mut Vec<Sample>,
) -> Result<()> {
    let dataset = Arc::new(open_lsm(work, engine, layout)?);
    let context = sql_context(Arc::clone(&dataset))?;
    for (query, reference) in QUERIES.into_iter().zip(references) {
        let direct = Series {
            engine,
            api: "direct",
            query,
            reference,
        };
        let sql = Series {
            engine,
            api: "datafusion",
            query,
            reference,
        };
        for payload in [false, true] {
            let statement = query.sql(if payload {
                "COUNT(*), AVG(LENGTH(raw_json))"
            } else {
                "COUNT(*)"
            });
            for pair in 1..=REPEATS {
                dataset.clear_block_caches();
                let cold = timed(|| lsm_aggregate(&dataset, query, payload))?;
                let warm = timed(|| lsm_aggregate(&dataset, query, payload))?;
                direct.record(samples, payload, pair, [cold, warm])?;
            }
            for pair in 1..=REPEATS {
                dataset.clear_block_caches();
                let started = Instant::now();
                let (cold, cold_plan) = sql_aggregate(&context, &statement).await?;
                let cold = (cold, ms(started.elapsed()));
                let started = Instant::now();
                let (warm, warm_plan) = sql_aggregate(&context, &statement).await?;
                let warm = (warm, ms(started.elapsed()));
                check_sql_projection(cold_plan.as_ref(), payload)?;
                check_sql_projection(warm_plan.as_ref(), payload)?;
                sql.record(samples, payload, pair, [cold, warm])?;
            }
        }
        direct.verify(&lsm_reference(&dataset, query)?)?;
        sql.verify(&sql_reference(&context, query).await?)?;
        eprintln!("{engine} {}: Direct API and SQL verified", query.id);
    }
    drop(context);
    Arc::try_unwrap(dataset)
        .map_err(|_| anyhow::anyhow!("SQL retained dataset"))?
        .close()?;
    Ok(())
}

fn check_sql_projection(plan: &dyn ExecutionPlan, payload: bool) -> Result<()> {
    fn inverted(plan: &dyn ExecutionPlan) -> Option<&dyn ExecutionPlan> {
        if plan.name() == "BlueskyInvertedIndexExec" {
            return Some(plan);
        }
        plan.children()
            .into_iter()
            .find_map(|child| inverted(child.as_ref()))
    }
    let scan = inverted(plan).context("SQL did not use BlueskyInvertedIndexExec")?;
    let schema = scan.schema();
    ensure!(
        if payload {
            schema.fields().len() == 1 && schema.field(0).name() == "raw_json"
        } else {
            schema.fields().is_empty()
        },
        "unexpected SQL scan projection: {:?}",
        schema.fields()
    );
    Ok(())
}

fn measure_tantivy(
    work: &Path,
    engine: &'static str,
    references: &[Reference],
    samples: &mut Vec<Sample>,
) -> Result<()> {
    let index = TantivyIndex::open(&work.join(engine))?;
    for (query, reference) in QUERIES.into_iter().zip(references) {
        let series = Series {
            engine,
            api: "searcher",
            query,
            reference,
        };
        for payload in [false, true] {
            for pair in 1..=REPEATS {
                let reader = index.reader()?;
                let searcher = reader.searcher();
                let execute = || index.aggregate(&searcher, index.query(query).as_ref(), payload);
                let cold = timed(execute)?;
                let warm = timed(execute)?;
                series.record(samples, payload, pair, [cold, warm])?;
            }
        }
        let searcher = index.reader()?.searcher();
        series.verify(&index.reference(&searcher, index.query(query).as_ref())?)?;
        eprintln!("{engine} {}: Searcher verified", query.id);
    }
    Ok(())
}

fn timed(operation: impl FnOnce() -> Result<Aggregate>) -> Result<(Aggregate, f64)> {
    let started = Instant::now();
    let value = operation()?;
    Ok((value, ms(started.elapsed())))
}

struct Series<'a> {
    engine: &'static str,
    api: &'static str,
    query: Query,
    reference: &'a Reference,
}

impl Series<'_> {
    fn verify(&self, actual: &Reference) -> Result<()> {
        self.reference
            .verify(actual)
            .with_context(|| format!("{} {} {}", self.engine, self.api, self.query.id))
    }

    fn record(
        &self,
        samples: &mut Vec<Sample>,
        payload: bool,
        pair: usize,
        results: [(Aggregate, f64); 2],
    ) -> Result<()> {
        let mode = if payload { "payload-agg" } else { "count-only" };
        for (temperature, (result, elapsed_ms)) in ["cold", "warm"].into_iter().zip(results) {
            result.verify(self.reference, payload).with_context(|| {
                format!(
                    "{} {} {} {mode} {temperature} {pair}",
                    self.engine, self.api, self.query.id
                )
            })?;
            samples.push(Sample {
                engine: self.engine,
                api: self.api,
                query: self.query.id,
                mode,
                pair,
                temperature,
                elapsed_ms,
                rows: result.count,
                length_sum: result.length_sum,
                average: result.average,
                verified_length_sum: self.reference.length_sum,
            });
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct Sample {
    engine: &'static str,
    api: &'static str,
    query: &'static str,
    mode: &'static str,
    pair: usize,
    temperature: &'static str,
    elapsed_ms: f64,
    rows: usize,
    length_sum: Option<u64>,
    average: Option<f64>,
    verified_length_sum: u64,
}
