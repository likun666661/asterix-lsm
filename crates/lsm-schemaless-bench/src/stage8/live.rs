use std::collections::BTreeMap;
use std::fmt::Write;
use std::fs::{self, File};
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use ::tantivy::{IndexReader, IndexWriter, Searcher};
use datafusion::{physical_plan::ExecutionPlan, prelude::SessionContext};
use lsm_engine::inverted::InvertedQuery;
use lsm_engine::schemaless::{LiveComponentStack, SnapshotMode, SnapshotStore, Table};
use lsm_table::{LiveSchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use serde_json::{Value, json};

use super::query::Aggregate;
use super::{
    Corpus, CorpusFiles, Query, TextIndex, document, execute_sql, oracle_tokens, percentiles,
    raw_path, runtime, sql_plan,
};
use crate::{Result, cache, elapsed, stage612::workers};

const READERS: usize = 4;
const DURATION: Duration = Duration::from_secs(10);
const MUTATED_BASE: u64 = 1024;
const BATCH: usize = 96;

#[derive(Clone, Copy)]
enum Engine {
    Column,
    Sql,
    Native,
    Tantivy,
}

impl Engine {
    const ALL: [Self; 4] = [Self::Column, Self::Sql, Self::Native, Self::Tantivy];

    fn name(self) -> &'static str {
        match self {
            Self::Column => "ASTRSC05-MOW-ColScan-SQL",
            Self::Sql => "ASTRSC05-MOW-Inv-SQL",
            Self::Native => "ASTRSC05-MOW-Inv-Native",
            Self::Tantivy => "Tantivy-Tokenized-MultiSeg",
        }
    }
}

#[derive(Serialize)]
struct LiveRow {
    corpus: &'static str,
    engine: &'static str,
    readers: usize,
    writers: usize,
    seconds: f64,
    read_qps: f64,
    read_p50_ms: f64,
    read_p95_ms: f64,
    write_ops_per_s: f64,
    commit_p50_ms: f64,
    verified_reads: usize,
    exact_parity: bool,
}

enum Writer {
    Amax(Box<SnapshotStore>),
    Tantivy {
        index: Arc<TextIndex>,
        writer: Box<IndexWriter>,
        reader: IndexReader,
        published: Arc<RwLock<(usize, Searcher)>>,
    },
}

impl Writer {
    fn commit(&mut self, generation: usize, batch: &[(u64, Option<Value>)]) -> Result<()> {
        match self {
            Self::Amax(store) => {
                let docs = batch
                    .iter()
                    .map(|(id, value)| {
                        let raw = value.as_ref().map(Value::to_string);
                        document(*id, generation as u64, raw.as_deref())
                    })
                    .collect::<Result<_>>()?;
                assert_eq!(store.commit(docs)?, generation);
            }
            Self::Tantivy {
                index,
                writer,
                reader,
                published,
            } => {
                for (id, value) in batch {
                    index.delete(writer, *id);
                    if let Some(value) = value {
                        index.add(writer, *id, value.clone())?;
                    }
                }
                writer.commit()?;
                reader.reload()?;
                *published.write().unwrap() = (generation, reader.searcher());
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<()> {
        match self {
            Self::Amax(store) => {
                store.finish()?;
            }
            Self::Tantivy { writer, .. } => writer.wait_merging_threads()?,
        }
        Ok(())
    }
}

enum Reader {
    Sql {
        session: SessionContext,
        plans: Vec<Arc<dyn ExecutionPlan>>,
    },
    Native(Arc<LiveComponentStack>),
    Tantivy(Arc<TextIndex>, Arc<RwLock<(usize, Searcher)>>),
}

impl Reader {
    fn execute(
        &self,
        index: usize,
        query: &Query,
        rt: &tokio::runtime::Runtime,
    ) -> Result<(usize, crate::query::Answer)> {
        match self {
            Self::Sql { session, plans } => {
                let (answer, _, generation) = rt.block_on(execute_sql(session, &plans[index]))?;
                Ok((generation.ok_or("missing SQL snapshot generation")?, answer))
            }
            Self::Native(live) => {
                let snapshot = live.snapshot();
                Ok((
                    snapshot.generation,
                    query.answer(&query.native_live(&snapshot)?),
                ))
            }
            Self::Tantivy(text, published) => {
                let (generation, searcher) = published.read().unwrap().clone();
                Ok((generation, query.answer(&text.query(&searcher, query)?)))
            }
        }
    }
}

fn open(
    engine: Engine,
    root: &Path,
    files: &CorpusFiles,
    queries: &[Query],
    rt: &tokio::runtime::Runtime,
) -> Result<(Writer, Reader)> {
    let corpus = queries[0].corpus;
    if matches!(engine, Engine::Tantivy) {
        fs::create_dir(root)?;
        for entry in fs::read_dir(&files.multi)? {
            let entry = entry?;
            let name = entry.file_name();
            if name.to_string_lossy().starts_with('.') && name != ".managed.json" {
                continue;
            }
            if entry.file_type()?.is_file() {
                let target = root.join(&name);
                if name == "meta.json" || name == ".managed.json" {
                    fs::copy(entry.path(), target)?;
                } else {
                    fs::hard_link(entry.path(), target)?;
                }
            }
        }
        let index = Arc::new(TextIndex::open(root, corpus, 1)?);
        let writer = index.writer(1)?;
        writer.set_merge_policy(Box::new(::tantivy::indexer::LogMergePolicy::default()));
        let reader = index.reader()?;
        let published = Arc::new(RwLock::new((0, reader.searcher())));
        return Ok((
            Writer::Tantivy {
                index: Arc::clone(&index),
                writer: Box::new(writer),
                reader,
                published: Arc::clone(&published),
            },
            Reader::Tantivy(index, published),
        ));
    }
    fs::create_dir(root)?;
    let cache = cache();
    let inverted = !matches!(engine, Engine::Column);
    let base = Arc::new(if inverted {
        Table::open(&files.indexed, Some(Arc::clone(&cache)))?
    } else {
        Table::open_without_inverted(&files.indexed, Some(Arc::clone(&cache)))?
    });
    let store = SnapshotStore::open_with_mode(
        root,
        base,
        cache,
        corpus.options(inverted),
        512,
        Some(4),
        SnapshotMode::Mow,
    )?;
    let reader = if matches!(engine, Engine::Native) {
        Reader::Native(store.live())
    } else {
        let session = create_schemaless_session(1, true);
        session.register_table(
            corpus.relation(),
            Arc::new(LiveSchemalessTableProvider::new(store.live())),
        )?;
        let plans = queries
            .iter()
            .map(|query| sql_plan(rt, &session, &query.sql()))
            .collect::<Result<_>>()?;
        Reader::Sql { session, plans }
    };
    Ok((Writer::Amax(Box::new(store)), reader))
}

fn mutation(
    corpus: Corpus,
    queries: &[Query],
    generation: usize,
    slot: usize,
) -> (u64, Option<Value>) {
    let iteration = (generation - 1) * BATCH + slot;
    let base = (iteration as u64 / 3) % MUTATED_BASE;
    let id = match slot % 3 {
        0 => base,
        1 => (base + MUTATED_BASE / 2) % MUTATED_BASE,
        _ => corpus.documents() as u64 + iteration as u64,
    };
    if slot % 3 == 1 {
        return (id, None);
    }
    let query = &queries[(generation + slot / 3) % queries.len()];
    let words = match &query.text {
        InvertedQuery::Term(term) => term.clone(),
        InvertedQuery::All(terms) | InvertedQuery::Any(terms) => terms.join(" "),
        _ => unreachable!("live benchmark expression"),
    };
    let text = format!("Stage8 {words} mutation{generation}");
    let doc = match corpus {
        Corpus::Bluesky => json!({"time_us": 1732207132789926_i64 + generation as i64,
            "commit":{"record":{"text":text},"collection":"app.bsky.feed.post"}}),
        Corpus::Bgl => json!({"timestamp": 1135785605_i64 + generation as i64,
            "level":"FATAL","component":"KERNEL","message":text}),
        Corpus::Http => unreachable!("live matrix"),
    };
    (id, Some(doc))
}

fn apply(queries: &[Query], summaries: &mut [Aggregate], doc: &Value, sign: i64) {
    let words = oracle_tokens(
        raw_path(doc, queries[0].corpus.text())
            .as_str()
            .unwrap_or_default(),
    );
    for (query, summary) in queries.iter().zip(summaries) {
        query.raw(doc, &words, sign, summary);
    }
}

pub(super) fn run(
    run: &Path,
    files: &CorpusFiles,
    queries: &[Query],
    expected: &[Aggregate],
    out: &mut csv::Writer<File>,
    report: &mut String,
) -> Result<()> {
    let corpus = queries[0].corpus;
    // Seed just the key range that can be updated or deleted. The immutable
    // remainder is represented by its independently computed aggregates.
    let mut seed = BTreeMap::new();
    use std::io::BufRead;
    let source = std::io::BufReader::new(File::open(&files.raw)?);
    for (id, line) in source.lines().take(MUTATED_BASE as usize).enumerate() {
        seed.insert(id as u64, serde_json::from_str::<Value>(&line?)?);
    }
    let rt = runtime(READERS)?;
    for engine in Engine::ALL {
        let root = run.join(corpus.name()).join(engine.name());
        let (writer, reader) = open(engine, &root, files, queries, &rt)?;
        let writer = Mutex::new(Some(writer));
        let oracle = RwLock::new(vec![expected.to_vec()]);
        for (index, query) in queries.iter().enumerate() {
            let (generation, answer) = reader.execute(index, query, &rt)?;
            assert_eq!(generation, 0);
            assert_eq!(
                answer,
                query.answer(&expected[index]),
                "live baseline {} {}",
                query.id,
                engine.name()
            );
        }
        let samples = workers(READERS + 1, DURATION, |client, deadline| {
            let mut read = Vec::new();
            let mut commits = Vec::new();
            let mut verified = 0;
            if client == READERS {
                let mut writer = writer.lock().unwrap().take().unwrap();
                let mut docs = seed.clone();
                let mut summary = expected.to_vec();
                let mut generation = 0;
                while Instant::now() < deadline {
                    generation += 1;
                    let mut batch = BTreeMap::new();
                    for slot in 0..BATCH {
                        let (id, value) = mutation(corpus, queries, generation, slot);
                        batch.insert(id, value);
                    }
                    for (&id, value) in &batch {
                        if let Some(old) = docs.remove(&id) {
                            apply(queries, &mut summary, &old, -1);
                        }
                        if let Some(value) = value {
                            apply(queries, &mut summary, value, 1);
                            // New keys are never overwritten later.
                            if id < MUTATED_BASE {
                                docs.insert(id, value.clone());
                            }
                        }
                    }
                    oracle.write().unwrap().push(summary.clone());
                    let batch: Vec<_> = batch.into_iter().collect();
                    let start = Instant::now();
                    writer.commit(generation, &batch)?;
                    if Instant::now() <= deadline {
                        commits.push((elapsed(start), batch.len()));
                    }
                }
                writer.finish()?;
            } else {
                let mut next = client;
                while Instant::now() < deadline {
                    let index = next % queries.len();
                    let query = &queries[index];
                    let start = Instant::now();
                    let (generation, answer) = reader.execute(index, query, &rt)?;
                    let ms = elapsed(start);
                    let finished = Instant::now() <= deadline;
                    let expected = {
                        let oracle = oracle.read().unwrap();
                        query.answer(&oracle[generation][index])
                    };
                    assert_eq!(
                        answer,
                        expected,
                        "live {} {} at generation {generation}",
                        engine.name(),
                        query.id
                    );
                    verified += 1;
                    if finished {
                        read.push(ms);
                    }
                    next += 1;
                }
            }
            Ok((read, commits, verified))
        })?;
        let mut reads = Vec::new();
        let mut commits = Vec::new();
        let mut writes = 0;
        let mut verified_reads = 0;
        for (read, commit, verified) in samples {
            reads.extend(read);
            for (ms, ops) in commit {
                commits.push(ms);
                writes += ops;
            }
            verified_reads += verified;
        }
        assert!(
            !reads.is_empty() && !commits.is_empty(),
            "no live samples for {} {}",
            corpus.name(),
            engine.name()
        );
        let [read_p50_ms, read_p95_ms, _] = percentiles(&mut reads);
        let [commit_p50_ms, _, _] = percentiles(&mut commits);
        let seconds = DURATION.as_secs_f64();
        out.serialize(LiveRow {
            corpus: corpus.name(),
            engine: engine.name(),
            readers: READERS,
            writers: 1,
            seconds,
            read_qps: reads.len() as f64 / seconds,
            read_p50_ms,
            read_p95_ms,
            write_ops_per_s: writes as f64 / seconds,
            commit_p50_ms,
            verified_reads,
            exact_parity: true,
        })?;
        out.flush()?;
        writeln!(
            report,
            "- {} live 4R+1W checked {verified_reads} reads and completed {} commits.",
            engine.name(),
            commits.len()
        )?;
        println!(
            "{} {}: {verified_reads} live reads verified",
            corpus.name(),
            engine.name()
        );
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn check_fixture(
    root: &Path,
    files: &CorpusFiles,
    queries: &[Query],
    samples: &[Value],
    rt: &tokio::runtime::Runtime,
) -> Result<()> {
    let mut expected = vec![Aggregate::default(); queries.len()];
    for sample in samples {
        apply(queries, &mut expected, sample, 1);
    }
    let replacement = json!({"timestamp":1135785700_i64,"level":"FATAL","component":"NEW",
        "message":"Error machine symbol bit 0x0b8580c0"});
    let batch = vec![
        (0, Some(replacement.clone())),
        (1, None),
        (20, Some(replacement.clone())),
    ];
    let mut updated = expected.clone();
    apply(queries, &mut updated, &samples[0], -1);
    apply(queries, &mut updated, &samples[1], -1);
    apply(queries, &mut updated, &replacement, 1);
    apply(queries, &mut updated, &replacement, 1);
    for engine in Engine::ALL {
        let (mut writer, reader) = open(engine, &root.join(engine.name()), files, queries, rt)?;
        for (index, query) in queries.iter().enumerate() {
            assert_eq!(
                reader.execute(index, query, rt)?,
                (0, query.answer(&expected[index]))
            );
        }
        writer.commit(1, &batch)?;
        for (index, query) in queries.iter().enumerate() {
            assert_eq!(
                reader.execute(index, query, rt)?,
                (1, query.answer(&updated[index]))
            );
        }
        writer.finish()?;
    }
    Ok(())
}
