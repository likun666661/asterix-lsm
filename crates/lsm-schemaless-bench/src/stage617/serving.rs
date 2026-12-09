use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::physical_plan::{ExecutionPlan, collect, execution_plan::reset_plan_states};
use datafusion::prelude::SessionContext;
use lsm_engine::schemaless::Table;
use lsm_table::{SchemalessTableProvider, create_schemaless_session};
use serde::Serialize;

use crate::{
    Result, cache,
    query::Answer,
    stage612::{percentiles, workers},
    stage614::{answer_batches, explain, runtime},
    stage615::relational::Layout,
};

use super::{CLIENTS, Corpus, RELATIONAL, write_json};

const SECONDS: u64 = 5;
const DURATION: Duration = Duration::from_secs(SECONDS);

#[derive(Serialize)]
struct Sample {
    corpus: &'static str,
    query: &'static str,
    engine: &'static str,
    clients: usize,
    duration_s: u64,
    requests: usize,
    qps: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    scaling_vs_1c: f64,
}

fn open(table: &Arc<Table>) -> Result<SessionContext> {
    let session = create_schemaless_session(1, true);
    session.register_table(
        "events",
        Arc::new(SchemalessTableProvider::new(Arc::clone(table))),
    )?;
    Ok(session)
}

async fn execute(session: &SessionContext, plan: &Arc<dyn ExecutionPlan>) -> Result<Answer> {
    let plan = reset_plan_states(Arc::clone(plan))?;
    answer_batches(&collect(plan, session.task_ctx()).await?)
}

pub(super) fn run(run: &Path, corpora: &[Corpus; 3]) -> Result<()> {
    let mut output = csv::Writer::from_path(run.join(RELATIONAL))?;
    let mut specs = BTreeMap::new();
    let statements = Layout::Amax.queries();
    let structs = Layout::DuckStruct.queries();
    let jsons = Layout::DuckJson.queries();
    let tables = corpora
        .iter()
        .map(|c| Table::open(&c.amax, Some(cache())).map(Arc::new))
        .collect::<lsm_engine::Result<Vec<_>>>()?;
    for (index, query) in ["RQ1", "RQ2", "RQ3", "RQ4"].into_iter().enumerate() {
        let corpus_id = index.saturating_sub(1);
        let corpus = &corpora[corpus_id];
        let table = &tables[corpus_id];
        let sql = &statements[index];
        let mut baseline = 0.0;
        let rt = runtime(1)?;
        let session = open(table)?;
        let plan = rt.block_on(explain(&session, sql))?;
        let operator = [
            "HashJoinExec",
            "WindowAggExec",
            "AggregateExec",
            "HashJoinExec",
        ][index];
        assert!(
            plan.contains(operator) && plan.contains("materialize_doc=false"),
            "{query}: {plan}"
        );
        fs::write(run.join(format!("B-{query}.plan")), plan)?;
        let expected = rt.block_on(crate::stage614::answer(&session, sql))?;
        assert!(!expected.is_empty(), "{query}");
        if query == "RQ1" {
            let replay: serde_json::Value =
                serde_json::from_reader(fs::File::open(run.join("bluesky-expected.json"))?)?;
            assert_eq!(
                serde_json::to_value(&expected)?,
                replay["generations"][0]["RQ1"]
            );
        }
        drop(rt);
        for clients in CLIENTS {
            let rt = runtime(clients)?;
            let mut prepared = Vec::new();
            for _ in 0..clients {
                let session = open(table)?;
                let plan =
                    rt.block_on(async { session.sql(sql).await?.create_physical_plan().await })?;
                assert_eq!(
                    rt.block_on(execute(&session, &plan))?,
                    expected,
                    "{query} warmup"
                );
                prepared.push((session, plan));
            }
            let mut samples: Vec<_> = workers(clients, DURATION, |client, deadline| {
                let (session, plan) = &prepared[client];
                let mut times = Vec::new();
                while Instant::now() < deadline {
                    let start = Instant::now();
                    let result = rt.block_on(execute(session, plan))?;
                    let end = Instant::now();
                    assert_eq!(result, expected, "{query} client {client}");
                    if end <= deadline {
                        times.push((end - start).as_secs_f64() * 1000.0);
                    }
                }
                Ok(times)
            })?
            .into_iter()
            .flatten()
            .collect();
            assert!(
                !samples.is_empty(),
                "{query} {clients} clients: no completions"
            );
            let qps = samples.len() as f64 / SECONDS as f64;
            if clients == 1 {
                baseline = qps;
            }
            let [p50_ms, p95_ms, p99_ms] = percentiles(&mut samples);
            output.serialize(Sample {
                corpus: corpus.name,
                query,
                engine: "DataFusion-56-Prepared",
                clients,
                duration_s: SECONDS,
                requests: samples.len(),
                qps,
                p50_ms,
                p95_ms,
                p99_ms,
                scaling_vs_1c: qps / baseline,
            })?;
            output.flush()?;
            println!(
                "{} {query} {clients} clients: {} timed DataFusion requests verified",
                corpus.name,
                samples.len()
            );
        }
        specs.insert(query, serde_json::json!({
            "corpus": corpus.name, "Struct": structs[index], "JSON": jsons[index], "answer": expected,
        }));
    }
    specs.insert(
        "SQ8",
        serde_json::json!({
            "Struct": Layout::DuckStruct.sq8(), "JSON": Layout::DuckJson.sq8(),
        }),
    );
    write_json(&run.join("duckdb-queries.json"), &specs)
}
