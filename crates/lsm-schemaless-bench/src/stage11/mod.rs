pub(crate) mod engines;
mod native;
pub(crate) mod tantivy;
pub(crate) mod workload;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lsm_engine::schemaless::{Table, filter_sidecar_path, inverted_sidecar_path};
use serde::Serialize;
use serde_json::json;
use tokio::runtime::Runtime;

use self::engines::{Engine, Reader, Source};
use self::workload::{Answers, Batch, Corpus, Field, FieldSpec, Kind, Query, RangeAudit, Replay};
use crate::{
    Result, elapsed,
    query::Answer,
    stage8,
    stage612::{disk_bytes, percentiles, workers},
    stage614::runtime,
};

const THREADS: usize = 8;
const CLIENTS: usize = 8;
const FOOTPRINT: &str = "stage11-grand-footprint.csv";
const LATENCY: &str = "stage11-grand-8t-latency.csv";
const QPS: &str = "stage11-grand-8c-qps.csv";
const LIVE: &str = "stage11-grand-live-htap.csv";
const REPORT: &str = "stage11-grand-showdown-raw-report.md";

#[derive(Clone, Copy)]
struct Profile {
    leaf_rows: usize,
    samples: usize,
    qps_seconds: f64,
    fixture: bool,
}

const HOST: Profile = Profile {
    leaf_rows: 15_000,
    samples: 5,
    qps_seconds: 5.0,
    fixture: false,
};

#[derive(Clone, Copy, Serialize)]
struct Case {
    corpus: Corpus,
    name: &'static str,
    readers: usize,
    duration_s: f64,
    offered_ops_per_s: usize,
}

impl Case {
    fn for_corpus(corpus: Corpus, fixture: bool) -> Vec<Self> {
        let (cases, duration_s, offered_ops_per_s): (&[(&str, usize)], _, _) = match corpus {
            Corpus::Bluesky => (&[("Bluesky-4R1W", 4), ("Bluesky-8R1W", 8)], 10.0, 6400),
            Corpus::HttpLogs => (&[("HttpLogs-4R1W", 4)], 5.0, 8000),
            Corpus::Bgl => (&[("BGL-4R1W", 4)], 5.0, 8000),
        };
        cases
            .iter()
            .map(|&(name, readers)| Self {
                corpus,
                name,
                readers,
                duration_s: if fixture { 0.3 } else { duration_s },
                offered_ops_per_s: if fixture { 40 } else { offered_ops_per_s },
            })
            .collect()
    }

    fn duration(self) -> Duration {
        Duration::from_secs_f64(self.duration_s)
    }
}

#[derive(Serialize)]
struct CorpusManifest {
    ndjson: String,
    rows: usize,
    fields: BTreeMap<&'static str, FieldSpec>,
    queries: Vec<Query>,
    b2_pruning: Option<RangeAudit>,
    ops: String,
    batch_count: usize,
    batch_size: usize,
    mix: [usize; 3],
    final_rows: usize,
}

#[derive(Serialize)]
struct Footprint {
    corpus: &'static str,
    engine: &'static str,
    amax_mb: f64,
    inv_mb: f64,
    flt_mb: f64,
    total_mb: f64,
    build_8t_secs: f64,
    build_8t_docs_per_s: f64,
}

#[derive(Serialize)]
struct Latency {
    corpus: &'static str,
    query: &'static str,
    archetype: &'static str,
    threads: usize,
    mode: &'static str,
    engine: &'static str,
    median_ms: f64,
    exact_parity: bool,
}

#[derive(Serialize)]
struct Qps {
    corpus: &'static str,
    engine: &'static str,
    clients: usize,
    duration_s: f64,
    requests: usize,
    qps: f64,
    p50_ms: f64,
    p95_ms: f64,
    exact_parity: bool,
}

#[derive(Serialize)]
struct Live {
    corpus: &'static str,
    case: &'static str,
    readers: usize,
    writers: usize,
    offered_ops_per_s: usize,
    duration_s: f64,
    engine: &'static str,
    read_qps: f64,
    read_p50_ms: f64,
    read_p95_ms: f64,
    write_ops_per_s: f64,
    commit_p50_ms: f64,
    verified_reads: usize,
    exact_parity: bool,
}

fn build(
    run: &Path,
    corpus: Corpus,
    rows: usize,
    leaf_rows: usize,
    csv: &mut csv::Writer<File>,
) -> Result<()> {
    fs::create_dir(run.join(corpus.name()))?;
    let path = Engine::Sql.path(run, corpus);
    let start = Instant::now();
    engines::build_amax(run, &path, corpus, rows, leaf_rows)?;
    let seconds = start.elapsed().as_secs_f64();
    let mb = |path: &Path| -> Result<f64> { Ok(disk_bytes(path)? as f64 / 1_000_000.0) };
    let amax_mb = mb(&path)?;
    let inv_mb = mb(&inverted_sidecar_path(&path))?;
    let flt_mb = mb(&filter_sidecar_path(&path))?;
    for engine in [Engine::Sql, Engine::Native] {
        csv.serialize(Footprint {
            corpus: corpus.name(),
            engine: engine.name(false),
            amax_mb,
            inv_mb,
            flt_mb,
            total_mb: amax_mb + inv_mb + flt_mb,
            build_8t_secs: seconds,
            build_8t_docs_per_s: rows as f64 / seconds,
        })?;
    }
    for (engine, single) in [(Engine::Multi, false), (Engine::Single, true)] {
        let path = engine.path(run, corpus);
        let start = Instant::now();
        let segments = tantivy::build(run, &path, corpus, rows, single)?;
        let seconds = start.elapsed().as_secs_f64();
        if !single && segments < 2 {
            return Err("multi-segment Tantivy build had fewer than two segments".into());
        }
        csv.serialize(Footprint {
            corpus: corpus.name(),
            engine: engine.name(false),
            amax_mb: 0.0,
            inv_mb: 0.0,
            flt_mb: 0.0,
            total_mb: mb(&path)?,
            build_8t_secs: seconds,
            build_8t_docs_per_s: rows as f64 / seconds,
        })?;
    }
    Ok(())
}

struct Suite<'a> {
    run: &'a Path,
    corpus: Corpus,
    queries: &'a [Query],
    generations: &'a [Answers],
    rt: &'a Runtime,
    profile: Profile,
}

impl Suite<'_> {
    fn check(
        &self,
        engine: Engine,
        query: usize,
        generation: usize,
        actual: &[Answer],
        live: bool,
    ) -> Result<()> {
        let expected = self
            .generations
            .get(generation)
            .and_then(|answers| answers.get(query))
            .ok_or("unknown oracle generation/query")?;
        if actual != expected {
            return Err(format!(
                "{} {} generation {generation}: expected {expected:?}, got {actual:?}",
                engine.name(live),
                self.queries[query].id
            )
            .into());
        }
        Ok(())
    }

    fn execute(&self, reader: &Reader, index: usize) -> Result<(usize, Vec<Answer>)> {
        reader.execute(index, &self.queries[index], self.rt)
    }

    fn check_all(
        &self,
        reader: &Reader,
        engine: Engine,
        generation: usize,
        live: bool,
    ) -> Result<()> {
        for index in 0..self.queries.len() {
            let (pinned, answer) = self.execute(reader, index)?;
            if pinned != generation {
                return Err("unexpected generation outside measurement".into());
            }
            self.check(engine, index, pinned, &answer, live)?;
        }
        Ok(())
    }

    fn latency(&self, engine: Engine, csv: &mut csv::Writer<File>) -> Result<()> {
        for (index, query) in self.queries.iter().enumerate() {
            let mut samples = [Vec::new(), Vec::new()];
            for _ in 0..self.profile.samples {
                let source = Source::settled(engine, self.run, self.corpus, THREADS)?;
                let reader =
                    Reader::prepare(engine, source, self.corpus, self.queries, THREADS, self.rt)?;
                for times in &mut samples {
                    let start = Instant::now();
                    let (generation, answer) = self.execute(&reader, index)?;
                    times.push(elapsed(start) / query.statements.len() as f64);
                    self.check(engine, index, generation, &answer, false)?;
                }
            }
            for (mode, mut times) in ["cold", "warm"].into_iter().zip(samples) {
                csv.serialize(Latency {
                    corpus: self.corpus.name(),
                    query: query.id,
                    archetype: query.archetype,
                    threads: THREADS,
                    mode,
                    engine: engine.name(false),
                    median_ms: percentiles(&mut times)[0],
                    exact_parity: true,
                })?;
            }
        }
        Ok(())
    }

    fn readers(
        &self,
        engine: Engine,
        source: Source,
        clients: usize,
        live: bool,
    ) -> Result<Vec<Reader>> {
        (0..clients)
            .map(|_| {
                let reader = Reader::prepare(
                    engine,
                    source.clone(),
                    self.corpus,
                    self.queries,
                    1,
                    self.rt,
                )?;
                self.check_all(&reader, engine, 0, live)?;
                Ok(reader)
            })
            .collect()
    }

    fn cycle(
        &self,
        reader: &Reader,
        engine: Engine,
        offset: usize,
        deadline: Instant,
        live: bool,
        cancelled: &AtomicBool,
    ) -> Result<Reads> {
        let mut measured = Reads::default();
        let mut index = offset % self.queries.len();
        let mut previous = 0;
        while !cancelled.load(Ordering::Relaxed) {
            let start = Instant::now();
            if start >= deadline {
                break;
            }
            let (pinned, answer) = self.execute(reader, index)?;
            let end = Instant::now();
            if pinned < previous || (!live && pinned != 0) {
                return Err("snapshot generation moved backwards or unexpectedly changed".into());
            }
            previous = pinned;
            self.check(engine, index, pinned, &answer, live)?;
            measured.verified += 1;
            if end <= deadline {
                measured.times.push((end - start).as_secs_f64() * 1_000.0);
            }
            index = (index + 1) % self.queries.len();
        }
        Ok(measured)
    }

    fn qps(&self, engine: Engine, csv: &mut csv::Writer<File>) -> Result<()> {
        let source = Source::settled(engine, self.run, self.corpus, 1)?;
        let readers = self.readers(engine, source, CLIENTS, false)?;
        let cancelled = AtomicBool::new(false);
        let duration = Duration::from_secs_f64(self.profile.qps_seconds);
        let mut samples: Vec<_> = workers(CLIENTS, duration, |client, deadline| {
            cancel_on_error(
                &cancelled,
                self.cycle(
                    &readers[client],
                    engine,
                    client,
                    deadline,
                    false,
                    &cancelled,
                ),
            )
        })?
        .into_iter()
        .flat_map(|sample| sample.times)
        .collect();
        if samples.is_empty() {
            return Err("no timed mixed-serving requests".into());
        }
        let [p50_ms, p95_ms, _] = percentiles(&mut samples);
        csv.serialize(Qps {
            corpus: self.corpus.name(),
            engine: engine.name(false),
            clients: CLIENTS,
            duration_s: self.profile.qps_seconds,
            requests: samples.len(),
            qps: samples.len() as f64 / self.profile.qps_seconds,
            p50_ms,
            p95_ms,
            exact_parity: true,
        })?;
        Ok(())
    }

    fn live(
        &self,
        engine: Engine,
        case: Case,
        batches: &[Batch],
        replay: &Replay,
        csv: &mut csv::Writer<File>,
    ) -> Result<()> {
        let root = self
            .run
            .join(format!("{}-{}", case.name, engine.name(true)));
        let (source, writer) =
            Source::live(engine, self.run, &root, self.corpus, self.profile.leaf_rows)?;
        let readers = self.readers(engine, source.clone(), case.readers, true)?;
        let verifier = Reader::prepare(
            engine,
            source.clone(),
            self.corpus,
            self.queries,
            1,
            self.rt,
        )?;
        let writer = Mutex::new(Some(writer));
        let cancelled = AtomicBool::new(false);
        let results = workers(case.readers + 1, case.duration(), |client, deadline| {
            let job = || {
                if client < case.readers {
                    return Ok(Worker::Reads(self.cycle(
                        &readers[client],
                        engine,
                        client,
                        deadline,
                        true,
                        &cancelled,
                    )?));
                }
                let mut writer = writer.lock().unwrap().take().unwrap();
                let origin = deadline - case.duration();
                let mut times = Vec::new();
                for (index, batch) in batches.iter().enumerate() {
                    if cancelled.load(Ordering::Relaxed) {
                        break;
                    }
                    let scheduled = origin
                        + Duration::from_secs_f64(
                            (index * replay.batch_size) as f64 / case.offered_ops_per_s as f64,
                        );
                    thread::sleep(scheduled.saturating_duration_since(Instant::now()));
                    let start = Instant::now();
                    writer.commit(batch)?;
                    let end = Instant::now();
                    if end <= deadline {
                        times.push((end - start).as_secs_f64() * 1_000.0);
                    }
                    if self.profile.fixture {
                        self.check_all(&verifier, engine, batch.generation, true)?;
                    }
                }
                Ok(Worker::Writes(times, writer))
            };
            cancel_on_error(&cancelled, job())
        })?;
        let mut reads = Reads::default();
        let mut commits = None;
        for result in results {
            match result {
                Worker::Reads(result) => {
                    reads.times.extend(result.times);
                    reads.verified += result.verified;
                }
                Worker::Writes(times, writer) => {
                    commits = Some(times);
                    writer.finish()?;
                }
            }
        }
        let mut commits = commits.ok_or("missing writer")?;
        if reads.times.is_empty() {
            return Err("no timed HTAP reads".into());
        }
        let (generation, rows) = source.generation_and_rows()?;
        if generation != replay.batch_count || rows != replay.final_rows {
            return Err(format!(
                "{} {} ended at generation {generation} with {rows} rows",
                case.name,
                engine.name(true)
            )
            .into());
        }
        self.check_all(&verifier, engine, generation, true)?;
        let [read_p50_ms, read_p95_ms, _] = percentiles(&mut reads.times);
        let commit_p50_ms = percentiles(&mut commits)[0];
        csv.serialize(Live {
            corpus: self.corpus.name(),
            case: case.name,
            readers: case.readers,
            writers: 1,
            offered_ops_per_s: case.offered_ops_per_s,
            duration_s: case.duration_s,
            engine: engine.name(true),
            read_qps: reads.times.len() as f64 / case.duration_s,
            read_p50_ms,
            read_p95_ms,
            write_ops_per_s: (commits.len() * replay.batch_size) as f64 / case.duration_s,
            commit_p50_ms,
            verified_reads: reads.verified,
            exact_parity: true,
        })?;
        println!(
            "stage11 {} {}: {} verified reads, {}/{} commits in-window",
            case.name,
            engine.name(true),
            reads.verified,
            commits.len(),
            batches.len()
        );
        drop((readers, source, verifier));
        fs::remove_dir_all(root)?;
        Ok(())
    }
}

fn cancel_on_error<T>(cancelled: &AtomicBool, result: Result<T>) -> Result<T> {
    if result.is_err() {
        cancelled.store(true, Ordering::Relaxed);
    }
    result
}

#[derive(Default)]
struct Reads {
    times: Vec<f64>,
    verified: usize,
}

enum Worker {
    Reads(Reads),
    Writes(Vec<f64>, engines::Writer),
}

fn load_batches(
    run: &Path,
    corpus: Corpus,
    replay: &Replay,
    mix: [usize; 3],
) -> Result<Vec<Batch>> {
    let mut batches = Vec::new();
    stage8::visit_lines(&run.join(corpus.ops()), |_, raw| {
        let batch: Batch = serde_json::from_str(raw)?;
        let counts = [Kind::Update, Kind::Insert, Kind::Delete]
            .map(|kind| batch.ops.iter().filter(|op| op.op == kind).count());
        if batch.generation != batches.len() + 1
            || counts != mix
            || batch
                .ops
                .iter()
                .any(|op| (op.op == Kind::Delete) != op.doc.is_none())
        {
            return Err("invalid Stage 11 mutation batch".into());
        }
        batches.push(batch);
        Ok(())
    })?;
    if batches.len() != replay.batch_count {
        return Err("wrong Stage 11 batch count".into());
    }
    Ok(batches)
}

fn experiment(
    run: &Path,
    docs: &Path,
    profile: Profile,
    counts: [usize; 3],
    prepare: impl Fn(Corpus) -> Result<()>,
) -> Result<()> {
    let mut footprint = csv::Writer::from_path(run.join(FOOTPRINT))?;
    let mut latency = csv::Writer::from_path(run.join(LATENCY))?;
    let mut qps = csv::Writer::from_path(run.join(QPS))?;
    let mut live = csv::Writer::from_path(run.join(LIVE))?;
    let mut corpora = BTreeMap::new();
    let mut oracles = BTreeMap::new();
    let mut cases = Vec::new();
    let rt = runtime(THREADS)?;
    for (corpus, rows) in Corpus::ALL.into_iter().zip(counts) {
        println!("stage11 {}: preparing {rows} rows", corpus.name());
        prepare(corpus)?;
        build(run, corpus, rows, profile.leaf_rows, &mut footprint)?;
        let base = Table::open(Engine::Sql.path(run, corpus), None)?;
        if base.inverted().is_none()
            || base
                .leaf_filters()
                .is_none_or(|filters| filters.specs().count() != 2)
        {
            return Err("unified AMAX is missing its sidecars".into());
        }
        let anchors = workload::anchors(run, corpus, rows, &base, profile.fixture)?;
        drop(base);
        let queries = workload::matrix(corpus, &anchors.hit, &anchors.rare, anchors.low);
        let live_cases = Case::for_corpus(corpus, profile.fixture);
        let mix = if profile.fixture {
            [2, 1, 1]
        } else if corpus == Corpus::Bluesky {
            [500, 375, 125]
        } else {
            [150, 800, 50]
        };
        let count = (live_cases[0].duration_s * live_cases[0].offered_ops_per_s as f64) as usize
            / mix.iter().sum::<usize>();
        let replay = workload::replay(run, corpus, rows, &queries, &anchors, count, mix)?;
        let suite = Suite {
            run,
            corpus,
            queries: &queries,
            generations: &replay.generations,
            rt: &rt,
            profile,
        };
        for engine in Engine::ALL {
            suite.latency(engine, &mut latency)?;
            suite.qps(engine, &mut qps)?;
        }
        let batches = load_batches(run, corpus, &replay, mix)?;
        for case in live_cases {
            for engine in Engine::LIVE {
                suite.live(engine, case, &batches, &replay, &mut live)?;
            }
            cases.push(case);
        }
        corpora.insert(
            corpus.name(),
            CorpusManifest {
                ndjson: corpus.ndjson(),
                rows,
                fields: Field::for_corpus(corpus)
                    .iter()
                    .map(|field| (field.name(), field.spec(corpus)))
                    .collect(),
                queries,
                b2_pruning: anchors.audit,
                ops: corpus.ops(),
                batch_count: replay.batch_count,
                batch_size: replay.batch_size,
                mix,
                final_rows: replay.final_rows,
            },
        );
        oracles.insert(corpus.name(), replay.generations);
    }
    for mut csv in [footprint, latency, qps, live] {
        csv.flush()?;
    }
    let manifest = json!({
        "version": 1, "fixture": profile.fixture, "threads": THREADS, "clients": CLIENTS,
        "samples": profile.samples, "qps_duration_s": profile.qps_seconds,
        "corpora": corpora, "cases": cases,
    });
    serde_json::to_writer_pretty(File::create(run.join("manifest.json"))?, &manifest)?;
    serde_json::to_writer_pretty(File::create(run.join("oracle.json"))?, &oracles)?;
    let audit = &manifest["corpora"]["bluesky"]["b2_pruning"];
    let mut report = format!(
        "# Stage 11 Grand Unified Showdown — raw report\n\nRun: `{}`. Profile: {}.\n\n",
        run.file_name().unwrap().to_string_lossy(),
        if profile.fixture { "fixture" } else { "host" }
    );
    writeln!(
        report,
        "Bluesky B2: inclusive `{}`..`{}`, {} leaves; ZoneMap pruned {}, SNARF pruned another {}.",
        audit["low"],
        audit["high"],
        audit["leaves"],
        audit["zonemap_pruned"],
        audit["snarf_extra_pruned"]
    )?;
    report.push_str("\nThe two ASTRSC05 readers share one AT-URI/key-ordered table per corpus. Footprint uses decimal MB; non-AMAX engines report their full size in `total_mb`. Cold means a new engine reader/cache, not an OS page-cache eviction. Plans are prepared before timing. Point pairs count as one serving request; 8T latency divides pair time by two. HTAP counts only completions within the shared window, drains every offered batch, and checks the final generation. All reported Rust samples passed exact parity.\n\nRun the DuckDB companion on this snapshot to add its rows.\n\n");
    for filename in [FOOTPRINT, LATENCY, QPS, LIVE] {
        writeln!(report, "- [{filename}]({filename})")?;
    }
    fs::write(run.join(REPORT), report)?;
    fs::create_dir_all(docs)?;
    for file in [FOOTPRINT, LATENCY, QPS, LIVE, REPORT] {
        let draft = docs.join(format!(".{file}.tmp"));
        fs::copy(run.join(file), &draft)?;
        fs::rename(draft, docs.join(file))?;
    }
    Ok(())
}

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let name = format!(
        "stage11-{}",
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let run = work.join(&name);
    fs::create_dir_all(work)?;
    fs::create_dir(&run)?;
    experiment(
        &run,
        Path::new("docs"),
        HOST,
        Corpus::ALL.map(Corpus::count),
        |corpus| corpus.prepare(source, &run),
    )?;
    let pointer = work.join(format!(".{name}.pointer"));
    fs::write(&pointer, format!("{name}\n"))?;
    fs::rename(pointer, work.join("stage11-latest"))?;
    println!("stage11 snapshot ready at {}", run.display());
    Ok(())
}
