mod amax;
pub(super) mod mixed;
pub(super) mod oracle;
pub(super) mod tantivy_json;

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lsm_engine::schemaless::{JsonValue, Table};
use serde::Serialize;

use self::oracle::{Corpus, Row};
use self::tantivy_json::JsonIndex;
use crate::{
    LIVE, Result, cache, elapsed,
    query::{self, Answer},
};

const THREADS: [usize; 4] = [1, 2, 4, 8];
const SERVING: [usize; 5] = [0, 2, 5, 6, 7];
const QUERY: [&str; 8] = [
    "SQ1",
    "SQ2",
    "SQ3",
    "SQ4",
    "SQ5",
    "SQ6",
    "SQ7",
    "PointLookup",
];
const FILES: [&str; 4] = [
    "stage6.12-footprint-ingest.csv",
    "stage6.12-intra-query.csv",
    "stage6.12-concurrent-qps.csv",
    "stage6.12-mixed-htap.csv",
];

#[derive(Clone, Copy)]
enum Engine {
    Amax(usize),
    Tantivy { single: bool },
}

impl Engine {
    fn name(self) -> &'static str {
        match self {
            Self::Amax(4096) => "ASTRSC05-4K",
            Self::Amax(_) => "ASTRSC05-15K",
            Self::Tantivy { single: false } => "Tantivy-0.27.0-JSON-MultiSeg",
            Self::Tantivy { single: true } => "Tantivy-0.27.0-JSON-1Seg",
        }
    }

    fn open(self, path: &Path, threads: usize, corpus: &Corpus) -> Result<Reader> {
        Ok(match self {
            Self::Amax(_) => Reader::Amax(Table::open(path, Some(cache()))?),
            Self::Tantivy { .. } => {
                let index = JsonIndex::open(path, threads, corpus.indexed_subject)?;
                let reader = index.reader()?;
                Reader::Tantivy { index, reader }
            }
        })
    }
}

enum Reader {
    Amax(Table),
    Tantivy {
        index: JsonIndex,
        reader: tantivy::IndexReader,
    },
}

impl Reader {
    fn size(&self) -> (usize, usize) {
        match self {
            Self::Amax(table) => (
                table.leaves().iter().map(|leaf| leaf.zero.live_rows).sum(),
                table.leaves().len(),
            ),
            Self::Tantivy { reader, .. } => {
                let searcher = reader.searcher();
                (
                    searcher.num_docs() as usize,
                    searcher.segment_readers().len(),
                )
            }
        }
    }

    fn method(&self, id: usize) -> &'static str {
        match self {
            Self::Amax(_) if id == 7 => "key-sequence-and-assemble",
            Self::Amax(_) => "typed-leaf-kernels",
            Self::Tantivy { index, .. } => index.method(id),
        }
    }

    fn query(
        &self,
        threads: usize,
        id: usize,
        path: &[lsm_engine::schemaless::PathStep],
    ) -> Result<Answer> {
        match self {
            Self::Amax(table) => Ok(query::amax_parallel(table, threads, id, path)?),
            Self::Tantivy { index, reader } => index.query(&reader.searcher(), id),
        }
    }

    fn lookup(&self, pk: &str) -> Result<Option<JsonValue>> {
        match self {
            Self::Amax(table) => Ok(table.get_document(pk.as_bytes())?),
            Self::Tantivy { index, reader } => index.lookup(&reader.searcher(), pk),
        }
    }
}

pub(crate) fn run(source: &Path, work: &Path) -> Result<()> {
    println!("Stage 6.12: replaying native and churn, then checking the independent live oracle");
    let corpus = Corpus::load(source)?;
    let id = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_nanos()
        .to_string();
    let run = work.join(format!("stage612-{id}"));
    fs::create_dir(&run)?;
    let mut footprint = csv::Writer::from_path(run.join(FILES[0]))?;
    let mut intra = csv::Writer::from_path(run.join(FILES[1]))?;
    let mut serving = csv::Writer::from_path(run.join(FILES[2]))?;
    let mut htap = csv::Writer::from_path(run.join(FILES[3]))?;
    let engines = [
        Engine::Amax(4096),
        Engine::Amax(15_000),
        Engine::Tantivy { single: false },
        Engine::Tantivy { single: true },
    ];
    let snapshots = engines
        .into_iter()
        .map(|engine| Ok((engine, lifecycle(engine, &run, &corpus, &mut footprint)?)))
        .collect::<Result<Vec<_>>>()?;
    for (engine, path) in &snapshots {
        measure_intra(*engine, path, &corpus, &mut intra)?;
    }
    for (engine, path) in &snapshots {
        measure_serving(*engine, path, &corpus, &mut serving)?;
    }
    for (engine, path) in &snapshots {
        if !matches!(engine, Engine::Tantivy { single: true }) {
            mixed::run(*engine, &run, path, &corpus, &mut htap)?;
        }
    }
    for writer in [&mut footprint, &mut intra, &mut serving, &mut htap] {
        writer.flush()?;
    }
    let manifest = serde_json::json!({
        "run_id": id,
        "documents": LIVE,
        "oracle": corpus.answers,
        "tantivy_subject_uri": corpus.indexed_subject,
    });
    serde_json::to_writer_pretty(File::create(run.join("oracle.json"))?, &manifest)?;
    let docs = Path::new("docs");
    fs::create_dir_all(docs)?;
    for file in FILES {
        let temporary = docs.join(format!(".{file}-{id}"));
        fs::copy(run.join(file), &temporary)?;
        fs::rename(temporary, docs.join(file))?;
    }
    let pointer = work.join(format!(".stage612-latest-{id}"));
    fs::write(&pointer, format!("stage612-{id}\n"))?;
    fs::rename(pointer, work.join("stage612-latest"))?;
    println!("Stage 6.12 Rust suites verified and exported to docs");
    Ok(())
}

#[derive(Serialize)]
struct Footprint {
    engine: &'static str,
    threads: usize,
    live_docs: usize,
    bytes: u64,
    mb: f64,
    ingest_ms: f64,
    docs_per_s: f64,
    open_ms: f64,
    components: usize,
}

fn lifecycle(
    engine: Engine,
    run: &Path,
    corpus: &Corpus,
    out: &mut csv::Writer<File>,
) -> Result<PathBuf> {
    let mut settled = PathBuf::new();
    for threads in [1, 8] {
        let path = run.join(format!("{}-{threads}t", engine.name()));
        let start = Instant::now();
        match engine {
            Engine::Amax(rows) => amax::build(&path, &corpus.live, threads, rows)?,
            Engine::Tantivy { single } => JsonIndex::build(&path, &corpus.live, threads, single)?,
        }
        let ingest_ms = elapsed(start);
        let bytes = disk_bytes(&path)?;
        let start = Instant::now();
        let reader = engine.open(&path, 1, corpus)?;
        let open_ms = elapsed(start);
        let (live_docs, components) = reader.size();
        assert_eq!(live_docs, LIVE);
        if let Engine::Tantivy { single } = engine {
            assert_eq!(components == 1, single, "wrong segment count");
        }
        for index in (0..LIVE).step_by(8191) {
            let row = &corpus.live[index];
            check_doc(reader.lookup(&row.pk)?, Some(&row.raw), &row.pk)?;
        }
        out.serialize(Footprint {
            engine: engine.name(),
            threads,
            live_docs,
            bytes,
            mb: bytes as f64 / 1e6,
            ingest_ms,
            docs_per_s: LIVE as f64 * 1000.0 / ingest_ms,
            open_ms,
            components,
        })?;
        out.flush()?;
        println!(
            "{} {threads}T ingest {ingest_ms:.1} ms, {components} leaves/segments",
            engine.name()
        );
        settled = path;
    }
    Ok(settled)
}

pub(super) fn disk_bytes(path: &Path) -> Result<u64> {
    let meta = path.metadata()?;
    if meta.is_file() {
        return Ok(meta.len());
    }
    let mut bytes = 0;
    for entry in path.read_dir()? {
        bytes += disk_bytes(&entry?.path())?;
    }
    Ok(bytes)
}

#[derive(Serialize)]
struct Intra<'a> {
    engine: &'static str,
    query: &'static str,
    threads: usize,
    pair: usize,
    cache: &'static str,
    elapsed_ms: f64,
    method: &'static str,
    exact_result_json: &'a str,
}

fn measure_intra(
    engine: Engine,
    path: &Path,
    corpus: &Corpus,
    out: &mut csv::Writer<File>,
) -> Result<()> {
    for threads in THREADS {
        for (id, column) in query::paths().iter().enumerate() {
            let expected = &corpus.answers[id];
            let answer_json = serde_json::to_string(expected)?;
            for pair in 1..=3 {
                let reader = engine.open(path, threads, corpus)?;
                for cache in ["cold", "warm"] {
                    let start = Instant::now();
                    let actual = reader.query(threads, id, column)?;
                    let elapsed_ms = elapsed(start);
                    assert_eq!(
                        &actual,
                        expected,
                        "{} {} {threads}T {cache} pair {pair}",
                        engine.name(),
                        QUERY[id]
                    );
                    out.serialize(Intra {
                        engine: engine.name(),
                        query: QUERY[id],
                        threads,
                        pair,
                        cache,
                        elapsed_ms,
                        method: reader.method(id),
                        exact_result_json: &answer_json,
                    })?;
                }
            }
        }
        out.flush()?;
        println!("{} {threads}T intra-query verified", engine.name());
    }
    Ok(())
}

#[derive(Serialize)]
struct Serving {
    engine: &'static str,
    query: &'static str,
    readers: usize,
    duration_s: f64,
    requests: usize,
    qps: f64,
    speedup_vs_1t: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    method: &'static str,
}

fn measure_serving(
    engine: Engine,
    path: &Path,
    corpus: &Corpus,
    out: &mut csv::Writer<File>,
) -> Result<()> {
    let reader = engine.open(path, 1, corpus)?;
    let paths = query::paths();
    let duration = Duration::from_secs(5);
    for id in SERVING {
        let execute = |row: &Row| -> Result<f64> {
            let started = Instant::now();
            if id == 7 {
                let value = reader.lookup(&row.pk)?;
                let ms = elapsed(started);
                check_doc(value, Some(&row.raw), &row.pk)?;
                Ok(ms)
            } else {
                let answer = reader.query(1, id, &paths[id])?;
                let ms = elapsed(started);
                assert_eq!(
                    answer,
                    corpus.answers[id],
                    "{} {}",
                    engine.name(),
                    QUERY[id]
                );
                Ok(ms)
            }
        };
        let mut baseline = 0.0;
        for readers in THREADS {
            execute(&corpus.live[id])?;
            let mut samples = workers(readers, duration, |client, deadline| {
                let mut random = 0x9e3779b97f4a7c15 ^ client as u64;
                let mut times = Vec::new();
                while Instant::now() < deadline {
                    let index = if id == 7 {
                        random_index(&mut random, LIVE)
                    } else {
                        0
                    };
                    let ms = execute(&corpus.live[index])?;
                    if Instant::now() <= deadline {
                        times.push(ms);
                    }
                }
                Ok(times)
            })?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
            let requests = samples.len();
            assert!(requests > 0);
            let qps = requests as f64 / duration.as_secs_f64();
            if readers == 1 {
                baseline = qps;
            }
            let [p50_ms, p95_ms, p99_ms] = percentiles(&mut samples);
            out.serialize(Serving {
                engine: engine.name(),
                query: QUERY[id],
                readers,
                duration_s: duration.as_secs_f64(),
                requests,
                qps,
                speedup_vs_1t: qps / baseline,
                p50_ms,
                p95_ms,
                p99_ms,
                method: reader.method(id),
            })?;
        }
        out.flush()?;
        println!("{} {} serving verified", engine.name(), QUERY[id]);
    }
    Ok(())
}

pub(super) fn random_index(state: &mut u64, len: usize) -> usize {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    (*state % len as u64) as usize
}

pub(super) fn check_doc(actual: Option<JsonValue>, expected: Option<&str>, pk: &str) -> Result<()> {
    match (actual, expected) {
        (Some(actual), Some(raw)) if actual.semantic_eq(&JsonValue::parse(raw)?) => Ok(()),
        (None, None) => Ok(()),
        (actual, _) => Err(format!("full document mismatch for {pk}: {actual:?}").into()),
    }
}

pub(super) fn percentiles(samples: &mut [f64]) -> [f64; 3] {
    samples.sort_unstable_by(f64::total_cmp);
    [50, 95, 99].map(|p| {
        samples
            .get((samples.len() * p).div_ceil(100).saturating_sub(1))
            .copied()
            .unwrap_or(0.0)
    })
}

/// Release all clients against one monotonic measurement deadline.
pub(super) fn workers<T: Send>(
    count: usize,
    duration: Duration,
    job: impl Fn(usize, Instant) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    let gate = Barrier::new(count + 1);
    let deadline = std::sync::OnceLock::new();
    thread::scope(|scope| {
        let handles: Vec<_> = (0..count)
            .map(|client| {
                let (gate, deadline, job) = (&gate, &deadline, &job);
                scope.spawn(move || {
                    gate.wait();
                    gate.wait();
                    job(client, *deadline.get().unwrap()).map_err(|err| err.to_string())
                })
            })
            .collect();
        gate.wait();
        deadline.set(Instant::now() + duration).unwrap();
        gate.wait();
        handles
            .into_iter()
            .map(|handle| Ok(handle.join().unwrap()?))
            .collect()
    })
}

fn open_base(path: &Path, cache: Arc<lsm_engine::BlockCache>) -> Result<Arc<Table>> {
    Ok(Arc::new(Table::open(path, Some(cache))?))
}

pub(super) fn build_sql_input(source: &Path, table: &Path) -> Result<[Answer; 7]> {
    let corpus = Corpus::load(source)?;
    if !table.is_file() {
        amax::build(table, &corpus.live, 8, 15_000)?;
    }
    Ok(corpus.answers)
}
