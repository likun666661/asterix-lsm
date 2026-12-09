mod corpus;
pub(super) mod query;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lsm_engine::schemaless::{
    Document, JsonValue, PackingOptions, Table, TableOptions, TableWriter,
};
use lsm_logbench::corpus::Dataset;
use serde::Serialize;

use self::corpus::Corpus;
use self::query::Query;
pub(super) use self::query::{BGL_WINDOW, HTTP_WINDOW};
use crate::stage612::{
    check_doc, disk_bytes, percentiles, random_index, tantivy_json::JsonIndex, workers,
};
use crate::{Result, cache, elapsed, query::Answer};

const THREADS: [usize; 4] = [1, 2, 4, 8];
const CLIENTS: [usize; 3] = [1, 4, 8];
const INGEST_THREADS: usize = 8;
const LEAF_ROWS: usize = 15_000;
const SERVING_DURATION: Duration = Duration::from_secs(5);
const FILES: [&str; 3] = [
    "stage6.13-multicorpus-footprint.csv",
    "stage6.13-multicorpus-intra.csv",
    "stage6.13-multicorpus-qps.csv",
];

#[derive(Clone, Copy)]
enum Engine {
    Amax,
    Tantivy { single: bool },
}

impl Engine {
    fn name(self) -> &'static str {
        match self {
            Self::Amax => "ASTRSC05-15K",
            Self::Tantivy { single: false } => "Tantivy-0.27.0-JSON-MultiSeg",
            Self::Tantivy { single: true } => "Tantivy-0.27.0-JSON-1Seg",
        }
    }

    fn build(self, path: &Path, corpus: &Corpus) -> Result<()> {
        let rows = corpus.dataset.rows();
        match self {
            Self::Amax => {
                let mut writer = TableWriter::create_with_options(
                    path,
                    TableOptions {
                        max_leaf_rows: LEAF_ROWS,
                        packing: PackingOptions {
                            physical_page_size: 16 << 10,
                            empty_page_tolerance: 0.25,
                        },
                        ..TableOptions::default()
                    },
                )?;
                for start in (0..rows).step_by(LEAF_ROWS * INGEST_THREADS) {
                    let documents = (start..(start + LEAF_ROWS * INGEST_THREADS).min(rows))
                        .map(|i| {
                            let (pk, raw) = corpus.row(i);
                            Ok(Document {
                                key: pk.as_bytes().to_vec(),
                                seq: 0,
                                value: Some(JsonValue::parse(raw)?),
                            })
                        })
                        .collect::<lsm_engine::Result<Vec<_>>>()?;
                    writer.append_parallel(&documents, INGEST_THREADS)?;
                }
                writer.finish()?;
            }
            Self::Tantivy { single } => {
                JsonIndex::build_rows(
                    path,
                    (0..rows).map(|i| corpus.row(i)),
                    INGEST_THREADS,
                    single,
                )?;
            }
        }
        Ok(())
    }

    fn open(self, path: &Path, threads: usize) -> Result<Reader> {
        Ok(match self {
            Self::Amax => Reader::Amax(Table::open(path, Some(cache()))?),
            Self::Tantivy { .. } => {
                let index = JsonIndex::open(path, threads, false)?;
                let reader = index.reader()?;
                Reader::Tantivy { index, reader }
            }
        })
    }

    fn method(self, query: Query) -> &'static str {
        match self {
            Self::Amax => query.amax_method(),
            Self::Tantivy { .. } => query.tantivy_method(),
        }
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

    fn query(&self, query: Query, threads: usize) -> Result<Answer> {
        match self {
            Self::Amax(table) => query.amax(table, threads),
            Self::Tantivy { index, reader } => query.tantivy(index, &reader.searcher()),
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
    let id = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_nanos()
        .to_string();
    let name = format!("stage613-{id}");
    let run = work.join(&name);
    fs::create_dir(&run)?;
    println!("Stage 6.13 run {name}");
    let [footprint, intra, serving] = FILES.map(|file| csv::Writer::from_path(run.join(file)));
    let (mut footprint, mut intra, mut serving) = (footprint?, intra?, serving?);
    let mut manifest = BTreeMap::new();
    let engines = [
        Engine::Amax,
        Engine::Tantivy { single: false },
        Engine::Tantivy { single: true },
    ];
    for dataset in [Dataset::HttpLogs, Dataset::Bgl] {
        let label = dataset.name();
        let root = run.join(label);
        fs::create_dir(&root)?;
        let corpus = Corpus::load(dataset, source, &run)?;
        println!(
            "{label}: materialized all {} rows and computed the oracle",
            dataset.rows()
        );
        for engine in engines {
            let path = root.join(engine.name());
            lifecycle(engine, &path, &corpus, &mut footprint)?;
            measure_intra(engine, &path, &corpus, &mut intra)?;
            measure_serving(engine, &path, &corpus, &mut serving)?;
        }
        manifest.insert(label, corpus.oracle);
    }
    for writer in [&mut footprint, &mut intra, &mut serving] {
        writer.flush()?;
    }
    serde_json::to_writer_pretty(
        File::create(run.join("oracle.json"))?,
        &serde_json::json!({"run_id": id, "corpora": manifest}),
    )?;
    let pointer = work.join(format!(".{name}-latest"));
    fs::write(&pointer, format!("{name}\n"))?;
    fs::rename(pointer, work.join("stage613-latest"))?;
    println!("Stage 6.13 Rust suites verified");
    Ok(())
}

#[derive(Serialize)]
struct Footprint {
    corpus: &'static str,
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
    path: &Path,
    corpus: &Corpus,
    out: &mut csv::Writer<File>,
) -> Result<()> {
    let start = Instant::now();
    engine.build(path, corpus)?;
    let ingest_ms = elapsed(start);
    let bytes = disk_bytes(path)?;
    let start = Instant::now();
    let reader = engine.open(path, 1)?;
    let open_ms = elapsed(start);
    let (live_docs, components) = reader.size();
    assert_eq!(live_docs, corpus.dataset.rows());
    match engine {
        Engine::Amax => assert_eq!(components, live_docs.div_ceil(LEAF_ROWS)),
        Engine::Tantivy { single } => assert_eq!(components == 1, single, "wrong segment count"),
    }
    for i in (0..live_docs).step_by(8191).chain([live_docs - 1]) {
        let (pk, doc) = corpus.row(i);
        check_doc(reader.lookup(pk)?, Some(doc), pk)?;
    }
    out.serialize(Footprint {
        corpus: corpus.dataset.name(),
        engine: engine.name(),
        threads: INGEST_THREADS,
        live_docs,
        bytes,
        mb: bytes as f64 / 1e6,
        ingest_ms,
        docs_per_s: live_docs as f64 * 1000.0 / ingest_ms,
        open_ms,
        components,
    })?;
    out.flush()?;
    println!(
        "{} {} 8T ingest {ingest_ms:.1} ms, {components} leaves/segments",
        corpus.dataset.name(),
        engine.name()
    );
    Ok(())
}

#[derive(Serialize)]
struct Intra<'a> {
    corpus: &'static str,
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
        for query in Query::analytical(corpus.dataset) {
            let expected = &corpus.oracle.answers[query.name()];
            let answer = serde_json::to_string(expected)?;
            for pair in 1..=3 {
                let reader = engine.open(path, threads)?;
                for cache in ["cold", "warm"] {
                    let start = Instant::now();
                    let result = reader.query(query, threads)?;
                    let elapsed_ms = elapsed(start);
                    assert_eq!(
                        &result,
                        expected,
                        "{} {} {threads}T {cache} pair {pair}",
                        engine.name(),
                        query.name()
                    );
                    out.serialize(Intra {
                        corpus: corpus.dataset.name(),
                        engine: engine.name(),
                        query: query.name(),
                        threads,
                        pair,
                        cache,
                        elapsed_ms,
                        method: engine.method(query),
                        exact_result_json: &answer,
                    })?;
                }
            }
        }
    }
    out.flush()?;
    println!(
        "{} {} intra-query verified",
        corpus.dataset.name(),
        engine.name()
    );
    Ok(())
}

#[derive(Serialize)]
struct Serving {
    corpus: &'static str,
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
    let reader = engine.open(path, 1)?;
    for query in Query::serving(corpus.dataset) {
        let execute = |index| -> Result<f64> {
            if query.is_point() {
                let (pk, doc) = corpus.row(index);
                let start = Instant::now();
                let result = reader.lookup(pk)?;
                let millis = elapsed(start);
                check_doc(result, Some(doc), pk)?;
                Ok(millis)
            } else {
                let start = Instant::now();
                let result = reader.query(query, 1)?;
                let millis = elapsed(start);
                assert_eq!(
                    result,
                    corpus.oracle.answers[query.name()],
                    "{} {}",
                    engine.name(),
                    query.name()
                );
                Ok(millis)
            }
        };
        let mut baseline = 0.0;
        for readers in CLIENTS {
            execute(0)?;
            let mut samples = workers(readers, SERVING_DURATION, |client, deadline| {
                let mut seed = 0x9e3779b97f4a7c15 ^ client as u64;
                let mut samples = Vec::new();
                while Instant::now() < deadline {
                    let index = if query.is_point() {
                        random_index(&mut seed, corpus.dataset.rows())
                    } else {
                        0
                    };
                    let sample = execute(index)?;
                    if Instant::now() <= deadline {
                        samples.push(sample);
                    }
                }
                Ok(samples)
            })?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
            let requests = samples.len();
            assert!(
                requests > 0,
                "{} {} {readers} readers",
                engine.name(),
                query.name()
            );
            let duration = SERVING_DURATION.as_secs_f64();
            let qps = requests as f64 / duration;
            if readers == 1 {
                baseline = qps;
            }
            let [p50_ms, p95_ms, p99_ms] = percentiles(&mut samples);
            out.serialize(Serving {
                corpus: corpus.dataset.name(),
                engine: engine.name(),
                query: query.name(),
                readers,
                duration_s: duration,
                requests,
                qps,
                speedup_vs_1t: qps / baseline,
                p50_ms,
                p95_ms,
                p99_ms,
                method: engine.method(query),
            })?;
        }
        out.flush()?;
        println!(
            "{} {} {} serving verified",
            corpus.dataset.name(),
            engine.name(),
            query.name()
        );
    }
    Ok(())
}

pub(super) fn build_sql_input(
    dataset: Dataset,
    source: &Path,
    run: &Path,
    table: &Path,
) -> Result<BTreeMap<&'static str, Answer>> {
    let corpus = Corpus::load(dataset, source, run)?;
    if !table.is_file() {
        Engine::Amax.build(table, &corpus)?;
    }
    Ok(corpus.oracle.answers)
}
