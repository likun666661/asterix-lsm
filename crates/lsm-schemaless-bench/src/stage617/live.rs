use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use datafusion::physical_plan::ExecutionPlan;
use lsm_engine::schemaless::{
    ComponentSnapshot, LiveComponentStack, PathStep, ReconcileMode, SnapshotMode, SnapshotStore,
    Table, TableOptions,
};
use serde::Serialize;
use tantivy::{IndexReader, IndexWriter, Searcher, Term};

use crate::{
    Result, cache,
    query::{self, Answer, THRESHOLD},
    stage612::{
        mixed::{BATCH, Commit, FLUSH_AT, decode},
        percentiles,
        tantivy_json::JsonIndex,
        workers,
    },
    stage613::query::Query as LogQuery,
    stage614::{explain, runtime},
    stage615::live::{session, sql_query},
};

use super::{
    Case, Corpus, TANTIVY,
    oracle::{POST, Replay, top_k},
    statements,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Engine {
    Native,
    Prepared,
    Tantivy,
}

impl Engine {
    fn name(self) -> &'static str {
        match self {
            Self::Native => "ASTRSC05-15K-MOW",
            Self::Prepared => "ASTRSC05-15K-MOW-DataFusionPrepared",
            Self::Tantivy => TANTIVY,
        }
    }

    fn mode(self) -> &'static str {
        match self {
            Self::Native => "Native MOW",
            Self::Prepared => "DataFusion Prepared",
            Self::Tantivy => "Tantivy fast fields",
        }
    }
}

// Every disposable writer has its own directory, including on a failed check.
struct Scratch(PathBuf);

impl Scratch {
    fn create(parent: &Path) -> Result<Self> {
        fs::create_dir(parent)?;
        Ok(Self(parent.to_path_buf()))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("could not remove Stage 6.17 scratch directory: {error}");
        }
    }
}

struct TantivyCopy {
    index: JsonIndex,
    reader: IndexReader,
}

impl TantivyCopy {
    fn open(path: &Path, indexed_subject: bool) -> Result<Self> {
        let index = JsonIndex::open(path, 1, indexed_subject)?;
        let reader = index.reader()?;
        Ok(Self { index, reader })
    }

    fn copy(source: &Path, target: &Path, indexed_subject: bool) -> Result<Self> {
        fs::create_dir(target)?;
        for entry in fs::read_dir(source)? {
            let entry = entry?;
            if entry.file_type()?.is_file()
                && !entry.file_name().to_string_lossy().ends_with(".lock")
            {
                fs::copy(entry.path(), target.join(entry.file_name()))?;
            }
        }
        Self::open(target, indexed_subject)
    }
}

enum StoreReader {
    Mow(Arc<LiveComponentStack>),
    Tantivy(Box<TantivyCopy>),
}

enum Writer {
    Mow(Box<SnapshotStore>),
    Tantivy(Box<IndexWriter>),
}

impl Writer {
    fn commit(&mut self, reader: &StoreReader, batch: &Commit) -> Result<()> {
        match (self, reader) {
            (Self::Mow(store), _) => assert_eq!(store.commit(decode(batch)?)?, batch.generation),
            (Self::Tantivy(writer), StoreReader::Tantivy(copy)) => {
                for op in &batch.ops {
                    writer.delete_term(Term::from_field_text(copy.index.pk, &op.pk));
                    if let Some(raw) = &op.raw {
                        copy.index.add(writer, &op.pk, raw)?;
                    }
                }
                writer.commit()?;
                copy.reader.reload()?;
            }
            _ => unreachable!(),
        }
        Ok(())
    }
}

fn open_mow(root: &Path, corpus: &Corpus, compact: bool) -> Result<SnapshotStore> {
    let cache = cache();
    let base = Arc::new(Table::open(&corpus.amax, Some(Arc::clone(&cache)))?);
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
        SnapshotMode::Mow,
    )?)
}

fn log_query(id: &str) -> LogQuery {
    match id {
        "HQ1" => LogQuery::Hq1,
        "HQ3" => LogQuery::Hq3,
        "HQ4" => LogQuery::Hq4,
        "BQ1" => LogQuery::Bq1,
        "BQ3" => LogQuery::Bq3,
        "BQ4" => LogQuery::Bq4,
        _ => unreachable!(),
    }
}

fn bluesky_query(id: &str) -> Option<usize> {
    match id {
        "SQ1" => Some(0),
        "SQ3" => Some(2),
        "SQ6" => Some(5),
        "SQ7" => Some(6),
        _ => None,
    }
}

fn native(snapshot: &ComponentSnapshot, id: &str) -> Result<Answer> {
    if let Some(query) = bluesky_query(id) {
        let paths = query::paths();
        return Ok(snapshot
            .with_stack(|stack| {
                query::stack(stack, query, &paths[query], ReconcileMode::LazyBatched)
            })?
            .0);
    }
    if id == "SQ8" {
        let paths = query::paths();
        let counts = snapshot.with_stack(|stack| {
            stack.aggregate_str_counts_filtered(
                &paths[1],
                &[PathStep::field("time_us")],
                THRESHOLD,
                &paths[0],
                POST,
            )
        })?;
        return Ok(top_k(&counts));
    }
    log_query(id).live_amax(snapshot)
}

fn tantivy_top_k(searcher: &Searcher) -> Result<Answer> {
    let mut posters = BTreeMap::<Option<String>, u64>::new();
    for segment in searcher.segment_readers() {
        let fast = segment.fast_fields();
        let time = fast.i64("doc.time_us")?;
        if time.max_value() < THRESHOLD {
            continue;
        }
        let Some(collection) = fast.str("doc.commit.collection")? else {
            continue;
        };
        let Some(post) = collection.dictionary().term_ord(POST.as_bytes())? else {
            continue;
        };
        let did = fast.str("doc.did")?;
        let mut rows = Vec::new();
        time.get_docids_for_value_range(THRESHOLD..=i64::MAX, 0..segment.max_doc(), &mut rows);
        let mut local = BTreeMap::<Option<u64>, u64>::new();
        for row in rows {
            if !segment.is_deleted(row) && collection.term_ords(row).any(|ord| ord == post) {
                *local
                    .entry(did.as_ref().and_then(|column| column.term_ords(row).next()))
                    .or_default() += 1;
            }
        }
        let mut text = String::new();
        for (ord, count) in local {
            let key = if let Some(ord) = ord {
                did.as_ref().unwrap().ord_to_str(ord, &mut text)?;
                Some(text.clone())
            } else {
                None
            };
            *posters.entry(key).or_default() += count;
        }
    }
    Ok(top_k(&posters))
}

impl StoreReader {
    fn native(&self, id: &str, replay: &Replay) -> Result<(usize, Answer)> {
        match self {
            Self::Mow(live) => {
                let snapshot = live.snapshot();
                Ok((snapshot.generation, native(&snapshot, id)?))
            }
            Self::Tantivy(copy) => {
                let searcher = copy.reader.searcher();
                let growth = usize::try_from(searcher.num_docs())?
                    .checked_sub(replay.base_docs)
                    .ok_or("Tantivy live count below the settled baseline")?;
                assert_eq!(growth % replay.growth, 0, "partial Tantivy commit");
                let answer = if let Some(query) = bluesky_query(id) {
                    copy.index.query(&searcher, query)?
                } else if id == "SQ8" {
                    tantivy_top_k(&searcher)?
                } else {
                    log_query(id).tantivy(&copy.index, &searcher)?
                };
                Ok((growth / replay.growth, answer))
            }
        }
    }

    fn docs(&self) -> Result<usize> {
        match self {
            Self::Mow(live) => Ok(live.snapshot().with_stack(|stack| stack.live_row_count())?),
            Self::Tantivy(copy) => Ok(copy.reader.searcher().num_docs().try_into()?),
        }
    }
}

type Plans = Vec<Arc<dyn ExecutionPlan>>;

struct SqlReaders {
    runtime: tokio::runtime::Runtime,
    sessions: Vec<datafusion::prelude::SessionContext>,
    plans: Vec<Plans>,
}

impl SqlReaders {
    fn new(run: &Path, case: Case, live: &Arc<LiveComponentStack>, clients: usize) -> Result<Self> {
        let runtime = runtime(clients)?;
        let sessions = (0..clients)
            .map(|_| session(Arc::clone(live)))
            .collect::<Result<Vec<_>>>()?;
        let sql: BTreeMap<_, _> = statements(case.corpus).into_iter().collect();
        for id in case.queries {
            let plan = runtime.block_on(explain(&sessions[0], &sql[id]))?;
            assert!(
                plan.contains("live (MOW)") && plan.contains("materialize_doc=false"),
                "{id}: {plan}"
            );
            if *id == "RQ1" {
                assert!(plan.contains("HashJoinExec"), "{plan}");
                fs::write(run.join("A2-live-RQ1.plan"), &plan)?;
            }
            if matches!(*id, "SQ1" | "BQ1") {
                assert!(plan.contains("Dictionary(UInt32, Utf8)"), "{id}: {plan}");
            }
        }
        let plans = runtime.block_on(async {
            let mut plans = Vec::new();
            for session in &sessions {
                let mut client = Vec::new();
                for id in case.queries {
                    client.push(session.sql(&sql[id]).await?.create_physical_plan().await?);
                }
                plans.push(client);
            }
            Ok::<_, datafusion::error::DataFusionError>(plans)
        })?;
        Ok(Self {
            runtime,
            sessions,
            plans,
        })
    }

    fn read(&self, client: usize, query: usize) -> Result<(usize, Answer)> {
        self.runtime.block_on(sql_query(
            &self.sessions[client],
            "",
            Some(&self.plans[client][query]),
        ))
    }
}

#[derive(Serialize)]
pub(super) struct Sample {
    readers: usize,
    engine: &'static str,
    reader_mode: &'static str,
    duration_s: u64,
    read_requests: usize,
    read_qps: f64,
    read_p50_ms: f64,
    read_p95_ms: f64,
    read_p99_ms: f64,
    commits: usize,
    write_docs_per_s: f64,
    commit_p50_ms: f64,
    commit_p95_ms: f64,
    commit_p99_ms: f64,
    final_docs: usize,
    verified_reads: usize,
    confiscated_after_bytes: usize,
}

#[derive(Serialize)]
pub(super) struct Detail {
    case: Case,
    engine: &'static str,
    total_commits: usize,
    last_commit_s: f64,
    read_counts: BTreeMap<&'static str, usize>,
    flushes: usize,
    compactions: usize,
}

enum Worker {
    Reads {
        times: Vec<f64>,
        checked: usize,
        counts: Vec<usize>,
    },
    Writes {
        times: Vec<f64>,
        last_commit_s: f64,
    },
}

pub(super) fn measure(
    run: &Path,
    corpus: &Corpus,
    case: Case,
    engine: Engine,
    replay: &Replay,
    indexed_subject: bool,
) -> Result<(Sample, Detail)> {
    let label = format!(
        "{} {} {}R {}",
        case.corpus,
        case.name,
        case.readers,
        engine.name()
    );
    let scratch = Scratch::create(&run.join(label.replace(' ', "-")))?;
    let root = scratch.0.join("db");
    let (reader, writer) = if engine == Engine::Tantivy {
        let copy = TantivyCopy::copy(&corpus.tantivy, &root, indexed_subject)?;
        let writer = copy.index.writer(1)?;
        (
            StoreReader::Tantivy(Box::new(copy)),
            Writer::Tantivy(Box::new(writer)),
        )
    } else {
        fs::create_dir(&root)?;
        let writer = open_mow(&root, corpus, true)?;
        (
            StoreReader::Mow(writer.live()),
            Writer::Mow(Box::new(writer)),
        )
    };
    let writer = Mutex::new(writer);
    let prepared = match &reader {
        StoreReader::Mow(live) if engine == Engine::Prepared => {
            Some(SqlReaders::new(run, case, live, case.readers)?)
        }
        _ => None,
    };
    let read = |client, query: usize| match &prepared {
        Some(sql) => sql.read(client, query),
        None => reader.native(case.queries[query], replay),
    };
    assert_eq!(reader.docs()?, replay.base_docs);
    for (query, id) in case.queries.iter().enumerate() {
        assert_eq!(
            read(0, query)?,
            (0, replay.generations[0][id].clone()),
            "{label} warmup {id}"
        );
    }

    let results = workers(case.readers + 1, case.duration(), |client, deadline| {
        let started = deadline - case.duration();
        if client == case.readers {
            let mut writer = writer.lock().unwrap();
            let mut times = Vec::new();
            for (index, batch) in replay.batches.iter().enumerate() {
                let release =
                    started + case.duration() * index as u32 / replay.batches.len() as u32;
                std::thread::sleep(release.saturating_duration_since(Instant::now()));
                let start = Instant::now();
                writer.commit(&reader, batch)?;
                let end = Instant::now();
                if end <= deadline {
                    times.push((end - start).as_secs_f64() * 1000.0);
                }
            }
            return Ok(Worker::Writes {
                times,
                last_commit_s: started.elapsed().as_secs_f64(),
            });
        }
        let mut times = Vec::new();
        let mut counts = vec![0; case.queries.len()];
        let mut checked = 0;
        let mut previous = 0;
        let mut turn = client;
        while Instant::now() < deadline {
            let query = turn % case.queries.len();
            let start = Instant::now();
            let (generation, answer) = read(client, query)?;
            let end = Instant::now();
            let id = case.queries[query];
            assert!(
                generation >= previous,
                "{label}: reader generation went backwards"
            );
            previous = generation;
            assert_eq!(
                answer, replay.generations[generation][id],
                "{label} {id} generation {generation}"
            );
            checked += 1;
            if end <= deadline {
                times.push((end - start).as_secs_f64() * 1000.0);
                counts[query] += 1;
            }
            turn += 1;
        }
        Ok(Worker::Reads {
            times,
            checked,
            counts,
        })
    })?;
    let mut reads = Vec::new();
    let mut counts = vec![0; case.queries.len()];
    let mut verified_reads = 0;
    let mut writes = Vec::new();
    let mut last_commit_s = 0.0;
    for result in results {
        match result {
            Worker::Reads {
                times,
                checked,
                counts: local,
            } => {
                reads.extend(times);
                verified_reads += checked;
                for (n, more) in counts.iter_mut().zip(local) {
                    *n += more;
                }
            }
            Worker::Writes {
                times,
                last_commit_s: finished,
            } => {
                writes = times;
                last_commit_s = finished;
            }
        }
    }
    assert!(
        !reads.is_empty() && !writes.is_empty(),
        "{label}: empty timing window"
    );
    let final_generation = replay.batches.len();
    assert_eq!(reader.docs()?, replay.docs(final_generation), "{label}");
    drop(prepared);
    drop(reader);
    let (reopened, flushes, compactions, confiscated_after_bytes) =
        match writer.into_inner().unwrap() {
            Writer::Mow(writer) => {
                let stats = writer.finish()?;
                assert!(stats.flushes > 0 && stats.compactions > 0, "{label}");
                let reopened = open_mow(&root, corpus, false)?;
                (
                    StoreReader::Mow(reopened.live()),
                    stats.flushes,
                    stats.compactions,
                    stats.confiscated_after_bytes,
                )
            }
            Writer::Tantivy(writer) => {
                writer.wait_merging_threads()?;
                (
                    StoreReader::Tantivy(Box::new(TantivyCopy::open(&root, indexed_subject)?)),
                    0,
                    0,
                    0,
                )
            }
        };
    assert_eq!(confiscated_after_bytes, 0, "{label}");
    let final_docs = reopened.docs()?;
    assert_eq!(
        final_docs,
        replay.docs(final_generation),
        "{label} reopened"
    );
    let final_sql = match &reopened {
        StoreReader::Mow(live) if engine == Engine::Prepared => {
            Some(SqlReaders::new(run, case, live, 1)?)
        }
        _ => None,
    };
    for (query, id) in case.queries.iter().enumerate() {
        let result = match &final_sql {
            Some(sql) => sql.read(0, query)?,
            None => reopened.native(id, replay)?,
        };
        assert_eq!(
            result,
            (
                final_generation,
                replay.generations[final_generation][id].clone()
            ),
            "{label} reopened {id}"
        );
    }
    let [read_p50_ms, read_p95_ms, read_p99_ms] = percentiles(&mut reads);
    let [commit_p50_ms, commit_p95_ms, commit_p99_ms] = percentiles(&mut writes);
    let commits = writes.len();
    println!(
        "{label}: {} timed reads, {verified_reads} exact live reads, {commits}/{final_generation} timed commits, {final_docs} reopened docs ({:.1} s writer)",
        reads.len(),
        last_commit_s
    );
    Ok((
        Sample {
            readers: case.readers,
            engine: engine.name(),
            reader_mode: engine.mode(),
            duration_s: case.duration_s,
            read_requests: reads.len(),
            read_qps: reads.len() as f64 / case.duration_s as f64,
            read_p50_ms,
            read_p95_ms,
            read_p99_ms,
            commits,
            write_docs_per_s: (commits * BATCH) as f64 / case.duration_s as f64,
            commit_p50_ms,
            commit_p95_ms,
            commit_p99_ms,
            final_docs,
            verified_reads,
            confiscated_after_bytes,
        },
        Detail {
            case,
            engine: engine.name(),
            total_commits: final_generation,
            last_commit_s,
            read_counts: case.queries.iter().copied().zip(counts).collect(),
            flushes,
            compactions,
        },
    ))
}
