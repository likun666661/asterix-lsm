use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    ComponentSnapshot, Document, JsonValue, LiveComponentStack, MemComponent, ReconcileMode, Table,
    TableWriter,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tantivy::{IndexReader, IndexWriter};

use super::oracle::{Corpus, Groups, accumulate_answer, contribute, groups_answer, scalar};
use super::tantivy_json::JsonIndex;
use super::{Engine, QUERY, amax, cache, check_doc, open_base, percentiles, random_index, workers};
use crate::{
    LIVE, Result, elapsed,
    query::{self, Answer},
};

pub(crate) const QUERIES: [usize; 4] = [0, 2, 5, 6];
pub(crate) const BATCH: usize = 1000;
const UPDATE: usize = 500;
const INSERT: usize = 375;
const DELETE: usize = BATCH - UPDATE - INSERT;
pub(crate) const GROWTH: usize = INSERT - DELETE;
pub(crate) const FLUSH_AT: usize = 8000;

#[derive(Clone, Copy)]
pub(crate) struct Workload {
    pub updates: usize,
    pub inserts: usize,
    pub deletes: usize,
}

impl Workload {
    pub const STANDARD: Self = Self {
        updates: UPDATE,
        inserts: INSERT,
        deletes: DELETE,
    };

    pub fn final_docs(self, commits: usize) -> usize {
        LIVE + commits * self.inserts - commits * self.deletes
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Mutation {
    pub pk: String,
    pub raw: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Commit {
    pub generation: usize,
    pub ops: Vec<Mutation>,
}

pub(crate) struct Ledger<'a> {
    corpus: &'a Corpus,
    pub(crate) expected: Vec<[Answer; 4]>,
    counts: [Groups; 7],
    pub(crate) changed: HashMap<String, Option<String>>,
    random: u64,
    workload: Workload,
}

impl<'a> Ledger<'a> {
    pub(crate) fn new(corpus: &'a Corpus) -> Self {
        Self::with_workload(corpus, Workload::STANDARD)
    }

    pub(crate) fn with_workload(corpus: &'a Corpus, workload: Workload) -> Self {
        assert_eq!(
            workload.updates + workload.inserts + workload.deletes,
            BATCH
        );
        let mut counts = [(); 7].map(|_| Groups::new());
        for id in [0, 5, 6] {
            accumulate_answer(&mut counts[id], corpus.answers[id].clone());
        }
        counts[2].insert(None, corpus.answers[2][0][0].as_i64().unwrap());
        Self {
            corpus,
            expected: vec![QUERIES.map(|id| corpus.answers[id].clone())],
            counts,
            changed: HashMap::new(),
            random: 0x49d2ab72136e53f1,
            workload,
        }
    }

    pub(crate) fn next(&mut self) -> Result<Commit> {
        let batch = self.expected.len() - 1;
        let generation = batch + 1;
        let mut ops = Vec::with_capacity(BATCH);
        let Workload {
            updates,
            inserts,
            deletes,
        } = self.workload;
        for offset in 0..updates {
            let source = &self.corpus.edits[(batch * updates + offset) % self.corpus.edits.len()];
            let mut value: Value = serde_json::from_str(&source.raw)?;
            let time = value["time_us"]
                .as_i64()
                .ok_or("churn update has no integral time")?;
            value["time_us"] = json!(time + generation as i64);
            ops.push(Mutation {
                pk: source.pk.clone(),
                raw: Some(serde_json::to_string(&value)?),
            });
        }
        for offset in 0..inserts {
            let source = &self.corpus.live[random_index(&mut self.random, LIVE)];
            ops.push(Mutation {
                pk: format!("stage612/{generation}/{offset}/{}", source.pk),
                raw: Some(source.raw.clone()),
            });
        }
        for offset in 0..deletes {
            // Each position is unique until the benchmark exhausts the input.
            let position = batch * deletes + offset;
            assert!(
                position < self.corpus.deletable.len(),
                "delete stream exhausted"
            );
            let index = self.corpus.deletable[position];
            ops.push(Mutation {
                pk: self.corpus.live[index].pk.clone(),
                raw: None,
            });
        }
        Ok(Commit { generation, ops })
    }

    pub(crate) fn record(&mut self, batch: Commit) -> Result<()> {
        assert_eq!(batch.generation, self.expected.len());
        for Mutation { pk, raw } in batch.ops {
            let old = self
                .changed
                .get(&pk)
                .map(Option::as_deref)
                .unwrap_or_else(|| {
                    self.corpus
                        .live
                        .binary_search_by(|row| row.pk.cmp(&pk))
                        .ok()
                        .map(|index| self.corpus.live[index].raw.as_str())
                });
            if let Some(previous) = old {
                contribute(&mut self.counts, &serde_json::from_str(previous)?, -1);
            }
            if let Some(value) = &raw {
                contribute(&mut self.counts, &serde_json::from_str(value)?, 1);
            }
            self.changed.insert(pk, raw);
        }
        self.expected.push(QUERIES.map(|id| {
            if id == 2 {
                scalar(&self.counts[id])
            } else {
                groups_answer(&self.counts[id])
            }
        }));
        Ok(())
    }
}

enum Readers {
    Amax(Arc<LiveComponentStack>),
    Tantivy {
        index: Arc<JsonIndex>,
        reader: IndexReader,
    },
}

impl Readers {
    fn query(
        &self,
        id: usize,
        path: &[lsm_engine::schemaless::PathStep],
    ) -> Result<(usize, Answer)> {
        match self {
            Self::Amax(stack) => {
                let snapshot = stack.snapshot();
                let result = snapshot
                    .with_stack(|stack| query::stack(stack, id, path, ReconcileMode::LazyBatched))?
                    .0;
                Ok((snapshot.generation, result))
            }
            Self::Tantivy { index, reader } => {
                let searcher = reader.searcher();
                let growth = searcher.num_docs() as usize - LIVE;
                assert_eq!(growth % GROWTH, 0, "partially visible Tantivy commit");
                Ok((growth / GROWTH, index.query(&searcher, id)?))
            }
        }
    }

    fn lookup(&self, key: &str) -> Result<Option<JsonValue>> {
        match self {
            Self::Amax(stack) => Ok(stack
                .snapshot()
                .with_stack(|stack| stack.get_document(key.as_bytes()))?),
            Self::Tantivy { index, reader } => index.lookup(&reader.searcher(), key),
        }
    }

    fn live_count(&self) -> Result<usize> {
        match self {
            Self::Amax(stack) => Ok(stack
                .snapshot()
                .with_stack(|stack| stack.live_row_count())?),
            Self::Tantivy { reader, .. } => Ok(reader.searcher().num_docs() as usize),
        }
    }
}

struct AmaxWriter {
    live: Arc<LiveComponentStack>,
    root: PathBuf,
    wal: File,
    buffered: Vec<Document>,
    tables: Vec<Arc<Table>>,
    cache: Arc<BlockCache>,
    leaf_rows: usize,
    flushes: Vec<(usize, PathBuf)>,
}

impl AmaxWriter {
    fn new(root: &Path, base: &Path, leaf_rows: usize) -> Result<Self> {
        let cache = cache();
        let tables = vec![open_base(base, Arc::clone(&cache))?];
        let live = Arc::new(LiveComponentStack::new(Arc::new(ComponentSnapshot {
            mow_bitmaps: None,
            generation: 0,
            mem: None,
            tables: tables.clone(),
        })));
        let wal = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(root.join("commits.jsonl"))?;
        File::open(root)?.sync_all()?;
        Ok(Self {
            live,
            root: root.to_owned(),
            wal,
            buffered: Vec::new(),
            tables,
            cache,
            leaf_rows,
            flushes: Vec::new(),
        })
    }

    fn commit(&mut self, commit: &Commit) -> Result<()> {
        let documents = decode(commit)?;
        let mut frame = serde_json::to_vec(commit)?;
        frame.push(b'\n');
        self.wal.write_all(&frame)?;
        self.wal.sync_all()?;
        self.buffered.extend(documents);
        let mem = Arc::new(MemComponent::new(self.buffered.clone()));
        self.publish(commit.generation, Some(mem));
        if self.buffered.len() >= FLUSH_AT {
            let path = self.root.join(format!("flush-{}.amax", commit.generation));
            let mut writer = TableWriter::create_with_options(
                &path,
                lsm_engine::schemaless::TableOptions {
                    write_cache: Some(Arc::clone(&self.cache)),
                    ..amax::options(self.leaf_rows)
                },
            )?;
            self.buffered
                .sort_by(|a, b| a.key.cmp(&b.key).then(b.seq.cmp(&a.seq)));
            self.buffered.dedup_by(|a, b| a.key == b.key);
            writer.append(&self.buffered)?;
            writer.finish()?;
            self.tables
                .push(Arc::new(Table::open(&path, Some(Arc::clone(&self.cache)))?));
            self.buffered.clear();
            self.flushes.push((commit.generation, path));
            let (used, confiscated, capacity) = self.cache.budget_usage();
            assert_eq!(confiscated, 0);
            assert!(used <= capacity);
            self.publish(commit.generation, None);
        }
        Ok(())
    }

    fn publish(&self, generation: usize, mem: Option<Arc<MemComponent>>) {
        self.live.publish(Arc::new(ComponentSnapshot {
            mow_bitmaps: None,
            generation,
            mem,
            tables: self.tables.clone(),
        }));
    }

    fn reopen(&self, base: &Path, expected: usize) -> Result<Readers> {
        let tables = std::iter::once(base)
            .chain(self.flushes.iter().map(|(_, path)| path.as_path()))
            .map(|path| open_base(path, Arc::clone(&self.cache)))
            .collect::<Result<Vec<_>>>()?;
        let flushed = self.flushes.last().map_or(0, |(generation, _)| *generation);
        let mut documents = Vec::new();
        let mut generation = 0;
        for line in BufReader::new(File::open(self.root.join("commits.jsonl"))?).lines() {
            let commit: Commit = serde_json::from_str(&line?)?;
            generation += 1;
            assert_eq!((commit.generation, commit.ops.len()), (generation, BATCH));
            if generation > flushed {
                documents.extend(decode(&commit)?);
            }
        }
        assert_eq!(generation, expected);
        Ok(Readers::Amax(Arc::new(LiveComponentStack::new(Arc::new(
            ComponentSnapshot {
                mow_bitmaps: None,
                generation,
                mem: Some(Arc::new(MemComponent::new(documents))),
                tables,
            },
        )))))
    }
}

pub(crate) fn decode(commit: &Commit) -> Result<Vec<Document>> {
    commit
        .ops
        .iter()
        .map(|op| {
            Ok(Document {
                key: op.pk.as_bytes().to_vec(),
                seq: commit.generation as u64,
                value: op.raw.as_deref().map(JsonValue::parse).transpose()?,
            })
        })
        .collect()
}

enum Writer {
    Amax(Box<AmaxWriter>),
    Tantivy {
        index: Arc<JsonIndex>,
        reader: IndexReader,
        writer: Box<IndexWriter>,
        path: PathBuf,
    },
}

impl Writer {
    fn commit(&mut self, batch: &Commit) -> Result<()> {
        match self {
            Self::Amax(writer) => writer.commit(batch),
            Self::Tantivy {
                index,
                reader,
                writer,
                ..
            } => {
                for op in &batch.ops {
                    writer.delete_term(tantivy::Term::from_field_text(index.pk, &op.pk));
                    if let Some(raw) = &op.raw {
                        index.add(writer, &op.pk, raw)?;
                    }
                }
                writer.commit()?;
                reader.reload()?;
                Ok(())
            }
        }
    }
}

struct Observation {
    query: usize,
    generation: usize,
    answer: Answer,
    in_window_ms: Option<f64>,
}

enum Worker<'a> {
    Reader(Vec<Observation>),
    Writer(Box<(Writer, Ledger<'a>, Vec<f64>)>),
}

#[derive(Serialize)]
struct Row {
    engine: &'static str,
    readers: usize,
    duration_s: f64,
    read_requests: usize,
    read_qps: f64,
    sq1_qps: f64,
    sq3_qps: f64,
    sq6_qps: f64,
    sq7_qps: f64,
    read_p50_ms: f64,
    read_p95_ms: f64,
    read_p99_ms: f64,
    commits: usize,
    all_commits: usize,
    write_docs_per_s: f64,
    commit_p50_ms: f64,
    commit_p95_ms: f64,
    commit_p99_ms: f64,
    flushes: usize,
    cache_leases: u64,
    peak_confiscated_bytes: usize,
    confiscated_after_bytes: usize,
    final_docs: usize,
    checked_documents: usize,
    verified_reads: usize,
}

pub(super) fn run(
    engine: Engine,
    work: &Path,
    base: &Path,
    corpus: &Corpus,
    out: &mut csv::Writer<File>,
) -> Result<()> {
    let root = work.join(format!("{}-mixed", engine.name()));
    fs::create_dir(&root)?;
    File::open(work)?.sync_all()?;
    let (readers, writer) = match engine {
        Engine::Amax(leaf_rows) => {
            let writer = Box::new(AmaxWriter::new(&root, base, leaf_rows)?);
            (
                Readers::Amax(Arc::clone(&writer.live)),
                Writer::Amax(writer),
            )
        }
        Engine::Tantivy { single: false } => {
            for file in fs::read_dir(base)? {
                let file = file?;
                if !file.file_name().to_string_lossy().ends_with(".lock") {
                    fs::copy(file.path(), root.join(file.file_name()))?;
                }
            }
            let index = Arc::new(JsonIndex::open(&root, 1, corpus.indexed_subject)?);
            let reader = index.reader()?;
            let writer = index.writer(1)?;
            (
                Readers::Tantivy {
                    index: Arc::clone(&index),
                    reader: reader.clone(),
                },
                Writer::Tantivy {
                    index,
                    reader,
                    writer: Box::new(writer),
                    path: root,
                },
            )
        }
        Engine::Tantivy { single: true } => unreachable!(),
    };

    let paths = query::paths();
    for id in QUERIES {
        assert_eq!(
            readers.query(id, &paths[id])?,
            (0, corpus.answers[id].clone())
        );
    }
    let writer = std::sync::Mutex::new(Some(writer));
    let duration = Duration::from_secs(10);
    let results = workers(5, duration, |client, deadline| {
        if client == 4 {
            let mut writer = writer.lock().unwrap().take().unwrap();
            let mut ledger = Ledger::new(corpus);
            let mut times = Vec::new();
            while Instant::now() < deadline {
                let batch = ledger.next()?;
                let start = Instant::now();
                writer.commit(&batch)?;
                let ms = elapsed(start);
                if Instant::now() <= deadline {
                    times.push(ms);
                }
                ledger.record(batch)?;
            }
            return Ok(Worker::Writer(Box::new((writer, ledger, times))));
        }
        let mut results = Vec::new();
        let mut turn = client;
        let mut previous = 0;
        while Instant::now() < deadline {
            let query = turn % QUERIES.len();
            let id = QUERIES[query];
            let started = Instant::now();
            let (generation, answer) = readers.query(id, &paths[id])?;
            let ms = elapsed(started);
            assert!(
                generation >= previous,
                "reader moved backwards in the publication order"
            );
            previous = generation;
            results.push(Observation {
                query,
                generation,
                answer,
                in_window_ms: (Instant::now() <= deadline).then_some(ms),
            });
            turn += 1;
        }
        Ok(Worker::Reader(results))
    })?;
    let mut all_reads = Vec::new();
    let mut finished = None;
    for result in results {
        match result {
            Worker::Reader(read) => all_reads.extend(read),
            Worker::Writer(writer) => finished = Some(writer),
        }
    }
    let (writer, ledger, mut write_times) = *finished.unwrap();
    let all_commits = ledger.expected.len() - 1;
    assert!(!write_times.is_empty(), "no measured commits");
    let mut per_query = [0; 4];
    let mut read_times = Vec::new();
    let verified_reads = all_reads.len();
    for observation in all_reads {
        assert_eq!(
            observation.answer,
            ledger.expected[observation.generation][observation.query],
            "{} snapshot {} {}",
            engine.name(),
            observation.generation,
            QUERY[QUERIES[observation.query]]
        );
        if let Some(ms) = observation.in_window_ms {
            read_times.push(ms);
            per_query[observation.query] += 1;
        }
    }
    assert!(
        per_query.iter().all(|&count| count > 0),
        "missing mixed query completions"
    );
    let expected_docs = LIVE + all_commits * GROWTH;
    assert_eq!(readers.live_count()?, expected_docs);
    drop(readers);
    let (reopened, flushes, cache_leases, peak_confiscated_bytes, confiscated_after_bytes) =
        match writer {
            Writer::Amax(writer) => {
                let confiscated = writer.cache.confiscated_bytes();
                assert_eq!(confiscated, 0);
                assert!(
                    !writer.flushes.is_empty() && writer.cache.confiscation_count() > 0,
                    "no shared-cache flush was exercised"
                );
                (
                    writer.reopen(base, all_commits)?,
                    writer.flushes.len(),
                    writer.cache.confiscation_count(),
                    writer.cache.peak_confiscated_bytes(),
                    confiscated,
                )
            }
            Writer::Tantivy { writer, path, .. } => {
                (*writer).wait_merging_threads()?;
                let index = Arc::new(JsonIndex::open(&path, 1, corpus.indexed_subject)?);
                let reader = index.reader()?;
                (Readers::Tantivy { index, reader }, 0, 0, 0, 0)
            }
        };
    let final_docs = reopened.live_count()?;
    assert_eq!(final_docs, expected_docs);
    for (query, id) in QUERIES.into_iter().enumerate() {
        assert_eq!(
            reopened.query(id, &paths[id])?,
            (all_commits, ledger.expected[all_commits][query].clone())
        );
    }
    let mut changed: Vec<_> = ledger.changed.iter().collect();
    changed.sort_unstable_by_key(|(pk, _)| *pk);
    let mut checked_documents = 0;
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
        assert!(!candidates.is_empty());
        let checks = 64.min(candidates.len());
        for index in 0..checks {
            let start = index * candidates.len() / checks;
            let end = (index + 1) * candidates.len() / checks;
            let (pk, raw) = candidates[start + random_index(&mut random, end - start)];
            check_doc(reopened.lookup(pk)?, raw.as_deref(), pk)?;
            checked_documents += 1;
        }
    }
    let commits = write_times.len();
    let requests = read_times.len();
    let duration_s = duration.as_secs_f64();
    let [read_p50_ms, read_p95_ms, read_p99_ms] = percentiles(&mut read_times);
    let [commit_p50_ms, commit_p95_ms, commit_p99_ms] = percentiles(&mut write_times);
    let [sq1_qps, sq3_qps, sq6_qps, sq7_qps] = per_query.map(|n| n as f64 / duration_s);
    out.serialize(Row {
        engine: engine.name(),
        readers: 4,
        duration_s,
        read_requests: requests,
        read_qps: requests as f64 / duration_s,
        sq1_qps,
        sq3_qps,
        sq6_qps,
        sq7_qps,
        read_p50_ms,
        read_p95_ms,
        read_p99_ms,
        commits,
        all_commits,
        write_docs_per_s: (commits * BATCH) as f64 / duration_s,
        commit_p50_ms,
        commit_p95_ms,
        commit_p99_ms,
        flushes,
        cache_leases,
        peak_confiscated_bytes,
        confiscated_after_bytes,
        final_docs,
        checked_documents,
        verified_reads,
    })?;
    out.flush()?;
    println!(
        "{} mixed HTAP verified: {commits} timed commits, {verified_reads} checked reads, {final_docs} final docs",
        engine.name()
    );
    Ok(())
}
