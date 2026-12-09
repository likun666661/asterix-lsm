pub(crate) mod live;
pub(super) mod relational;

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use datafusion::physical_plan::{ExecutionPlan, collect, execution_plan::reset_plan_states};
use lsm_table::{
    SchemalessTableProvider, create_schemaless_session, create_schemaless_session_with_dictionary,
};
use serde::Serialize;

use crate::{
    Result, elapsed, stage612,
    stage614::{self, Corpus, answer, answer_batches, context, explain, runtime},
};

const CLIENTS: [usize; 3] = [1, 4, 8];
const SERVING: [&str; 11] = [
    "SQ1", "SQ3", "SQ6", "SQ7", "SQ8", "HQ1", "HQ3", "HQ4", "BQ1", "BQ3", "BQ4",
];
const QPS: &str = "stage6.15-sql-concurrent-qps.csv";
const RELATIONAL: &str = "stage6.15-relational-sql.csv";
const HTAP: &str = "stage6.15-live-htap-sql.csv";

#[derive(Serialize)]
struct Qps<'a> {
    corpus: &'a str,
    engine: &'a str,
    query: &'a str,
    readers: usize,
    duration_s: f64,
    requests: usize,
    qps: f64,
    speedup_vs_1t: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    method: &'a str,
    source: &'a str,
}

fn serving(corpus: &Corpus, run: &Path) -> Result<()> {
    let mut output = csv::Writer::from_path(run.join(format!("{}-qps.csv", corpus.name)))?;
    let (_, table) = context(corpus, 1, true, true)?;
    let duration = Duration::from_secs(5);
    for (id, sql) in corpus.queries.iter().filter(|(id, _)| SERVING.contains(id)) {
        let expected = &corpus.answers[*id];
        for (engine, prepared) in [
            ("DataFusion-56-SQL", false),
            ("DataFusion-56-Prepared", true),
        ] {
            let mut baseline = 0.0;
            for readers in CLIENTS {
                let runtime = runtime(readers)?;
                let mut clients = Vec::with_capacity(readers);
                for _ in 0..readers {
                    let session = create_schemaless_session(1, true);
                    session.register_table(
                        "events",
                        Arc::new(SchemalessTableProvider::new(Arc::clone(&table))),
                    )?;
                    let plan: Option<Arc<dyn ExecutionPlan>> = if prepared {
                        Some(runtime.block_on(async {
                            session.sql(sql).await?.create_physical_plan().await
                        })?)
                    } else {
                        None
                    };
                    let warmup = runtime.block_on(async {
                        if let Some(plan) = &plan {
                            answer_batches(
                                &collect(reset_plan_states(Arc::clone(plan))?, session.task_ctx())
                                    .await?,
                            )
                        } else {
                            answer(&session, sql).await
                        }
                    })?;
                    assert_eq!(&warmup, expected, "{engine} {id} warmup");
                    clients.push((session, plan));
                }
                let samples = stage612::workers(readers, duration, |client, deadline| {
                    let (session, plan) = &clients[client];
                    let mut times = Vec::new();
                    while Instant::now() < deadline {
                        let start = Instant::now();
                        let result = runtime.block_on(async {
                            if let Some(plan) = plan {
                                answer_batches(
                                    &collect(
                                        reset_plan_states(Arc::clone(plan))?,
                                        session.task_ctx(),
                                    )
                                    .await?,
                                )
                            } else {
                                answer(session, sql).await
                            }
                        })?;
                        let completed = Instant::now();
                        assert_eq!(&result, expected, "{engine} {id}");
                        if completed <= deadline {
                            times.push((completed - start).as_secs_f64() * 1000.0);
                        }
                    }
                    Ok(times)
                })?;
                let mut samples: Vec<_> = samples.into_iter().flatten().collect();
                let requests = samples.len();
                assert!(requests > 0, "{engine} {id} at {readers} clients");
                let qps = requests as f64 / duration.as_secs_f64();
                if readers == 1 {
                    baseline = qps;
                }
                let [p50_ms, p95_ms, p99_ms] = stage612::percentiles(&mut samples);
                output.serialize(Qps {
                    corpus: corpus.name,
                    engine,
                    query: id,
                    readers,
                    duration_s: duration.as_secs_f64(),
                    requests,
                    qps,
                    speedup_vs_1t: qps / baseline,
                    p50_ms,
                    p95_ms,
                    p99_ms,
                    method: if prepared {
                        "reused-execution-plan"
                    } else {
                        "full-sql-planning"
                    },
                    source: "6.15",
                })?;
                output.flush()?;
            }
            println!("{} {id} {engine}: 1/4/8 clients verified", corpus.name);
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct DictionarySample<'a> {
    query: &'a str,
    mode: &'a str,
    pair: usize,
    elapsed_ms: f64,
}

fn dictionary(corpora: &[Corpus], run: &Path) -> Result<()> {
    let mut output = csv::Writer::from_path(run.join("dictionary.csv"))?;
    let runtime = runtime(8)?;
    for (corpus, id) in [(0, "SQ1"), (2, "BQ1")] {
        let corpus = &corpora[corpus];
        let sql = &corpus
            .queries
            .iter()
            .find(|(query, _)| *query == id)
            .unwrap()
            .1;
        let (direct, table) = context(corpus, 8, true, true)?;
        let utf8 = create_schemaless_session_with_dictionary(8, true, false);
        utf8.register_table("events", Arc::new(SchemalessTableProvider::new(table)))?;
        let phases = [("Utf8", &utf8), ("Dictionary", &direct)];
        let mut plans = Vec::new();
        for (mode, session) in phases {
            let plan = runtime.block_on(explain(session, sql))?;
            assert_eq!(
                plan.contains("Dictionary(UInt32, Utf8)"),
                mode == "Dictionary",
                "{id}: {plan}"
            );
            assert!(plan.contains("materialize_doc=false"), "{id}: {plan}");
            fs::write(run.join(format!("{id}-{mode}.plan")), plan)?;
            let plan =
                runtime.block_on(async { session.sql(sql).await?.create_physical_plan().await })?;
            assert_eq!(
                answer_batches(&runtime.block_on(collect(Arc::clone(&plan), session.task_ctx()))?)?,
                corpus.answers[id],
            );
            plans.push(plan);
        }
        for pair in 1..=12 {
            for index in [pair % 2, 1 - pair % 2] {
                let (mode, session) = phases[index];
                let start = Instant::now();
                let result = runtime.block_on(collect(
                    reset_plan_states(Arc::clone(&plans[index]))?,
                    session.task_ctx(),
                ))?;
                let elapsed_ms = elapsed(start);
                assert_eq!(answer_batches(&result)?, corpus.answers[id]);
                output.serialize(DictionarySample {
                    query: id,
                    mode,
                    pair,
                    elapsed_ms,
                })?;
            }
        }
        println!("{id}: dictionary EXPLAIN and 8T ablation verified");
    }
    output.flush()?;
    Ok(())
}

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let id = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let name = format!("stage615-{id}");
    let run = work.join(&name);
    fs::create_dir_all(&run)?;
    let corpora = stage614::corpora(source, work, &run)?;
    let answers = corpora
        .iter()
        .map(|corpus| (corpus.name, &corpus.answers))
        .collect::<std::collections::BTreeMap<_, _>>();
    fs::write(
        run.join("serving-oracle.json"),
        serde_json::to_vec_pretty(&answers)?,
    )?;
    dictionary(&corpora, &run)?;
    relational::run(&corpora, &run)?;
    live::run(source, &corpora[0], &run)?;
    for corpus in &corpora {
        serving(corpus, &run)?;
    }
    let mut output = csv::Writer::from_path(run.join(QPS))?;
    for corpus in &corpora {
        let mut input = csv::Reader::from_path(run.join(format!("{}-qps.csv", corpus.name)))?;
        if corpus.name == "bluesky" {
            output.write_record(input.headers()?)?;
        }
        for row in input.records() {
            output.write_record(&row?)?;
        }
    }
    output.flush()?;
    let latest = work.join("stage615-latest.tmp");
    fs::write(&latest, format!("{name}\n"))?;
    fs::rename(latest, work.join("stage615-latest"))?;
    println!("Stage 6.15 Rust suites verified");
    Ok(())
}
