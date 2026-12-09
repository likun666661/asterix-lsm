use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datafusion::execution::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, collect, execution_plan::reset_plan_states};
use datafusion::prelude::SessionContext;
use lsm_engine::schemaless::{
    ComponentSnapshot, ReconcileMode, SnapshotMode, SnapshotStore, SnapshotStoreStats, Table,
    TableOptions,
};
use lsm_table::{LiveSchemalessTableProvider, SchemalessScanExec, create_schemaless_session};
use serde::Serialize;

use crate::{
    Result, cache, elapsed, query,
    query::Answer,
    stage612::{
        check_doc,
        mixed::{BATCH, FLUSH_AT, Ledger, QUERIES, Workload, decode},
        oracle, percentiles, random_index, workers,
    },
    stage614::{Corpus, answer, answer_batches, explain, runtime},
};

use super::HTAP;

const READERS: usize = 4;
const DURATION: Duration = Duration::from_secs(10);

struct Observation {
    generation: usize,
    query: usize,
    answer: Answer,
    in_window: Option<f64>,
}

enum Worker<'a> {
    Reader(Vec<Observation>),
    Writer(Box<(Ledger<'a>, Vec<f64>, SnapshotStoreStats)>),
}

#[derive(Serialize)]
pub(crate) struct Sample<'a> {
    pub engine: &'a str,
    pub readers: usize,
    pub reader_mode: &'a str,
    pub duration_s: f64,
    pub read_requests: usize,
    pub read_qps: f64,
    pub sq1_qps: f64,
    pub sq3_qps: f64,
    pub sq6_qps: f64,
    pub sq7_qps: f64,
    pub read_p50_ms: f64,
    pub read_p95_ms: f64,
    pub read_p99_ms: f64,
    pub commits: usize,
    pub all_commits: usize,
    pub write_docs_per_s: f64,
    pub commit_p50_ms: f64,
    pub commit_p95_ms: f64,
    pub commit_p99_ms: f64,
    pub flushes: usize,
    pub compactions: usize,
    pub peak_disk_runs: usize,
    pub final_disk_runs: usize,
    pub peak_confiscated_bytes: usize,
    pub confiscated_after_bytes: usize,
    pub final_docs: usize,
    pub checked_documents: usize,
    pub verified_reads: usize,
}

fn open(root: &Path, table: &Path, compact: bool, mode: SnapshotMode) -> Result<SnapshotStore> {
    let cache = cache();
    let base = Arc::new(Table::open(table, Some(Arc::clone(&cache)))?);
    Ok(SnapshotStore::open_with_mode(
        root,
        base,
        cache,
        TableOptions {
            max_leaf_rows: 15_000,
            ..TableOptions::default()
        },
        FLUSH_AT,
        compact.then_some(4),
        mode,
    )?)
}

pub(crate) fn session(
    live: Arc<lsm_engine::schemaless::LiveComponentStack>,
) -> Result<SessionContext> {
    let session = create_schemaless_session(1, true);
    session.register_table("events", Arc::new(LiveSchemalessTableProvider::new(live)))?;
    Ok(session)
}

fn generation(plan: &dyn ExecutionPlan, task: &Arc<TaskContext>) -> Option<usize> {
    if let Some(scan) = plan.downcast_ref::<SchemalessScanExec>() {
        scan.snapshot_generation(task)
    } else {
        plan.children()
            .iter()
            .find_map(|child| generation(child.as_ref(), task))
    }
}

pub(crate) async fn sql_query(
    session: &SessionContext,
    sql: &str,
    prepared: Option<&Arc<dyn ExecutionPlan>>,
) -> Result<(usize, Answer)> {
    let plan = if let Some(plan) = prepared {
        reset_plan_states(Arc::clone(plan))?
    } else {
        session.sql(sql).await?.create_physical_plan().await?
    };
    let task = session.task_ctx();
    let batches = collect(Arc::clone(&plan), Arc::clone(&task)).await?;
    let generation =
        generation(plan.as_ref(), &task).ok_or("live SQL scan had no pinned generation")?;
    Ok((generation, answer_batches(&batches)?))
}

fn validate_pks(snapshot: &ComponentSnapshot, ledger: &Ledger<'_>) -> Result<usize> {
    let mut changed: Vec<_> = ledger.changed.iter().collect();
    changed.sort_unstable_by_key(|(pk, _)| *pk);
    snapshot.with_stack(|stack| {
        let mut checked = 0;
        for group in 0..3 {
            let mut random = 0xd21f_31c6_2469_a875 ^ group;
            let candidates: Vec<_> = changed
                .iter()
                .filter(|(pk, raw)| match group {
                    0 => raw.is_none(),
                    1 => raw.is_some() && pk.starts_with("stage612/"),
                    _ => raw.is_some() && !pk.starts_with("stage612/"),
                })
                .collect();
            let checks = 64.min(candidates.len());
            for index in 0..checks {
                let start = index * candidates.len() / checks;
                let end = (index + 1) * candidates.len() / checks;
                let (pk, raw) = candidates[start + random_index(&mut random, end - start)];
                check_doc(stack.get_document(pk.as_bytes())?, raw.as_deref(), pk)?;
                checked += 1;
            }
        }
        Ok(checked)
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReaderMode {
    Native,
    Sql,
    Prepared,
}

pub(crate) struct Storm<'a> {
    pub engine: &'a str,
    pub mode: SnapshotMode,
    pub reader: ReaderMode,
    pub compact: bool,
    pub duration: Duration,
    pub workload: Workload,
}

pub(crate) fn storm<'a>(
    root: &Path,
    table: &Path,
    queries: [&str; 4],
    oracle: &oracle::Corpus,
    config: Storm<'a>,
) -> Result<Sample<'a>> {
    let Storm {
        engine,
        mode,
        reader,
        compact,
        duration,
        workload,
    } = config;
    fs::create_dir(root)?;
    let store = open(root, table, compact, mode)?;
    let live = store.live();
    let writer = Mutex::new(Some(store));
    let paths = query::paths();
    let rt = runtime(READERS)?;
    let sessions = (0..READERS)
        .map(|_| session(Arc::clone(&live)))
        .collect::<Result<Vec<_>>>()?;
    let mut prepared = vec![Vec::new(); READERS];
    for (index, statement) in queries.iter().enumerate() {
        if reader == ReaderMode::Native {
            let id = QUERIES[index];
            let snapshot = live.snapshot();
            let (answer, _) = snapshot.with_stack(|stack| {
                query::stack(stack, id, &paths[id], ReconcileMode::LazyBatched)
            })?;
            assert_eq!(answer, oracle.answers[id]);
        } else {
            let plan = rt.block_on(explain(&sessions[index], statement))?;
            let path = if mode == SnapshotMode::Mow {
                "live (MOW)"
            } else {
                "LazyBatched"
            };
            assert!(
                plan.contains(path) && plan.contains("materialize_doc=false"),
                "{plan}"
            );
            if reader == ReaderMode::Prepared {
                for (session, plans) in sessions.iter().zip(&mut prepared) {
                    plans.push(rt.block_on(async {
                        session.sql(statement).await?.create_physical_plan().await
                    })?);
                }
            }
            assert_eq!(
                rt.block_on(sql_query(
                    &sessions[index],
                    statement,
                    prepared[index].get(index)
                ))?,
                (0, oracle.answers[QUERIES[index]].clone())
            );
        }
    }
    let results = workers(READERS + 1, duration, |client, deadline| {
        if client == READERS {
            let mut writer = writer.lock().unwrap().take().unwrap();
            let mut ledger = Ledger::with_workload(oracle, workload);
            let mut times = Vec::new();
            while Instant::now() < deadline {
                let batch = ledger.next()?;
                let start = Instant::now();
                assert_eq!(writer.commit(decode(&batch)?)?, ledger.expected.len());
                let completed = Instant::now();
                if completed <= deadline {
                    times.push((completed - start).as_secs_f64() * 1000.0);
                }
                ledger.record(batch)?;
            }
            return Ok(Worker::Writer(Box::new((ledger, times, writer.finish()?))));
        }
        let mut observations = Vec::new();
        let mut iteration = client;
        let mut previous = 0;
        while Instant::now() < deadline {
            let index = iteration % QUERIES.len();
            let start = Instant::now();
            let (generation, answer) = if reader != ReaderMode::Native {
                rt.block_on(sql_query(
                    &sessions[client],
                    queries[index],
                    prepared[client].get(index),
                ))?
            } else {
                let snapshot = live.snapshot();
                let id = QUERIES[index];
                let (answer, _) = snapshot.with_stack(|stack| {
                    query::stack(stack, id, &paths[id], ReconcileMode::LazyBatched)
                })?;
                (snapshot.generation, answer)
            };
            let completed = Instant::now();
            assert!(generation >= previous, "{engine} reader went backwards");
            previous = generation;
            observations.push(Observation {
                generation,
                query: index,
                answer,
                in_window: (completed <= deadline)
                    .then(|| (completed - start).as_secs_f64() * 1000.0),
            });
            iteration += 1;
        }
        Ok(Worker::Reader(observations))
    })?;
    let mut observations = Vec::new();
    let mut writer = None;
    for result in results {
        match result {
            Worker::Reader(reader) => observations.extend(reader),
            Worker::Writer(result) => writer = Some(result),
        }
    }
    let (ledger, mut commits, stats) = *writer.unwrap();
    let verified_reads = observations.len();
    let all_commits = ledger.expected.len() - 1;
    let mut read_times = Vec::new();
    let mut counts = [0; READERS];
    for observation in observations {
        assert_eq!(
            observation.answer,
            ledger.expected[observation.generation][observation.query],
            "{engine}: SQ{} generation {}",
            QUERIES[observation.query] + 1,
            observation.generation
        );
        if let Some(ms) = observation.in_window {
            counts[observation.query] += 1;
            read_times.push(ms);
        }
    }
    assert!(counts.iter().all(|count| *count > 0) && !commits.is_empty());
    assert!(stats.flushes > 0 && stats.peak_confiscated_bytes > 0);
    assert_eq!(stats.compactions > 0, compact);
    assert_eq!(stats.confiscated_after_bytes, 0);
    assert_eq!(live.snapshot().generation, all_commits);
    let verify_reopened = || -> Result<(usize, usize)> {
        let reopened = open(root, table, false, mode)?;
        let snapshot = reopened.live().snapshot();
        assert_eq!(snapshot.generation, all_commits);
        assert_eq!(snapshot.tables.len(), stats.final_disk_runs);
        let final_docs = snapshot.with_stack(|stack| stack.live_row_count())?;
        assert_eq!(final_docs, workload.final_docs(all_commits));
        let sql_session = session(reopened.live())?;
        for (index, sql) in queries.iter().enumerate() {
            assert_eq!(
                rt.block_on(answer(&sql_session, sql))?,
                ledger.expected[all_commits][index],
                "{engine} reopened SQL"
            );
        }
        Ok((final_docs, validate_pks(&snapshot, &ledger)?))
    };
    let (final_docs, checked_documents) = verify_reopened()?;
    if mode == SnapshotMode::Mow {
        let mut checkpoints = 0;
        for entry in fs::read_dir(root)? {
            let path = entry?.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "bmap")
            {
                fs::remove_file(path)?;
                checkpoints += 1;
            }
        }
        assert_eq!(checkpoints, 1);
        assert_eq!(verify_reopened()?, (final_docs, checked_documents));
    }
    let [read_p50_ms, read_p95_ms, read_p99_ms] = percentiles(&mut read_times);
    let [commit_p50_ms, commit_p95_ms, commit_p99_ms] = percentiles(&mut commits);
    let duration_s = duration.as_secs_f64();
    let [sq1_qps, sq3_qps, sq6_qps, sq7_qps] = counts.map(|count| count as f64 / duration_s);
    Ok(Sample {
        engine,
        readers: READERS,
        reader_mode: match (reader, mode) {
            (ReaderMode::Sql, _) => "DataFusion SQL",
            (ReaderMode::Prepared, _) => "DataFusion Prepared",
            (ReaderMode::Native, SnapshotMode::Mor) => "Native LazyBatched",
            (ReaderMode::Native, SnapshotMode::Mow) => "Native MOW",
        },
        duration_s,
        read_requests: read_times.len(),
        read_qps: read_times.len() as f64 / duration_s,
        sq1_qps,
        sq3_qps,
        sq6_qps,
        sq7_qps,
        read_p50_ms,
        read_p95_ms,
        read_p99_ms,
        commits: commits.len(),
        all_commits,
        write_docs_per_s: (commits.len() * BATCH) as f64 / duration_s,
        commit_p50_ms,
        commit_p95_ms,
        commit_p99_ms,
        flushes: stats.flushes,
        compactions: stats.compactions,
        peak_disk_runs: stats.peak_disk_runs,
        final_disk_runs: stats.final_disk_runs,
        peak_confiscated_bytes: stats.peak_confiscated_bytes,
        confiscated_after_bytes: stats.confiscated_after_bytes,
        final_docs,
        checked_documents,
        verified_reads,
    })
}

pub(super) fn run(source: &Path, corpus: &Corpus, run: &Path) -> Result<()> {
    let start = Instant::now();
    let oracle = oracle::Corpus::load(source)?;
    println!(
        "HTAP independent replay ledger loaded in {:.0} ms",
        elapsed(start)
    );
    let mut output = csv::Writer::from_path(run.join(HTAP))?;
    for (engine, compact, sql) in [
        ("ASTRSC05-15K-NoCompact", false, false),
        ("ASTRSC05-15K-BgCompact", true, false),
        ("ASTRSC05-15K-BgCompact-DataFusionSQL", true, true),
    ] {
        let sample = storm(
            &run.join(engine),
            &corpus.table,
            QUERIES.map(|index| corpus.queries[index].1.as_str()),
            &oracle,
            Storm {
                engine,
                compact,
                mode: SnapshotMode::Mor,
                duration: DURATION,
                workload: Workload::STANDARD,
                reader: if sql {
                    ReaderMode::Sql
                } else {
                    ReaderMode::Native
                },
            },
        )?;
        println!(
            "{engine}: {} verified reads, {} flushes, {} compactions, {} reopened docs",
            sample.verified_reads, sample.flushes, sample.compactions, sample.final_docs
        );
        output.serialize(sample)?;
        output.flush()?;
    }
    Ok(())
}
