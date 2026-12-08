mod mixed;
mod window;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use lsm_engine::DictLayout;
use lsm_logbench::corpus::{BATCH_ROWS, Dataset, Row};
use lsm_logbench::search::LogIndex;
use lsm_logbench::workload::{Answer, Mode, Query, queries};
use lsm_logbench::{lsm, sql};
use serde::Serialize;

use crate::load_truth;
use crate::measure::{
    BLOCK, DIRECT, MULTI, PAIRS, copy_snapshot, ingest_lsm, ingest_tantivy, ms, validate_tantivy,
};

const THREADS: [usize; 4] = [1, 2, 4, 8];
const READ_SECONDS: Duration = Duration::from_secs(5);
const SUITES: [&str; 3] = ["read-qps", "intra-query", "mixed-htap"];
const BGL: Dataset = Dataset::Bgl;

pub fn run(work: &Path, output: &Path, [read, intra, htap]: [bool; 3]) -> Result<()> {
    let scratch = work.join("concurrency");
    fs::create_dir(&scratch)?;
    let (_, bgl_truth) = load_truth(work, BGL)?;
    let mut bgl = load_rows(work, BGL)?;
    let tail = bgl.split_off(BGL.bulk_rows());
    let oracle = mixed::Oracle::new(&bgl_truth, &tail)?;
    let bgl_dir = scratch.join(BGL.name());
    fs::create_dir(&bgl_dir)?;
    let bulk_lsm = scratch.join("bulk-lsm");
    let bulk_tantivy = scratch.join("bulk-tantivy");
    prepare_bgl(&bgl_dir, &bulk_lsm, &bulk_tantivy, &bgl, &tail)?;
    drop(bgl);

    let mut snapshots = vec![snapshot_components(&bgl_dir, BGL)?];
    let http_dir = scratch.join(Dataset::HttpLogs.name());
    let http_truth = if intra {
        let (_, truth) = load_truth(work, Dataset::HttpLogs)?;
        fs::create_dir(&http_dir)?;
        let http = load_rows(work, Dataset::HttpLogs)?;
        ingest_lsm(
            &http_dir.join(DIRECT),
            Dataset::HttpLogs,
            DictLayout::DirectFst,
            &http,
            &[],
        )?;
        ingest_tantivy(&http_dir.join(MULTI), Dataset::HttpLogs, &http, &[])?;
        snapshots.push(snapshot_components(&http_dir, Dataset::HttpLogs)?);
        Some(truth)
    } else {
        None
    };
    eprintln!("Settled snapshots verified. Allowing CPU to settle before measurement.");
    std::thread::sleep(Duration::from_secs(5));
    fs::write(scratch.join("host-before-a.log"), host_sample()?)?;

    let files = SUITES.map(|name| scratch.join(format!("stage5-concurrency-{name}.csv")));
    if read {
        let mut csv = csv::Writer::from_path(&files[0])?;
        suite_a(&bgl_dir, &bgl_truth, &mut csv)?;
        csv.flush()?;
    }
    if let Some(http_truth) = http_truth {
        let mut csv = csv::Writer::from_path(&files[1])?;
        suite_b(&bgl_dir, BGL, &bgl_truth, &mut csv)?;
        suite_b(&http_dir, Dataset::HttpLogs, &http_truth, &mut csv)?;
        csv.flush()?;
    }
    let mixed = if htap {
        let mut csv = csv::Writer::from_path(&files[2])?;
        let metrics = mixed::run(&scratch, &bulk_lsm, &bulk_tantivy, &tail, &oracle, &mut csv)?;
        csv.flush()?;
        metrics
    } else {
        Vec::new()
    };
    serde_json::to_writer_pretty(
        File::create(scratch.join("run.json"))?,
        &RunMetadata { snapshots, mixed },
    )?;

    fs::create_dir_all(output)?;
    for (file, selected) in files.iter().zip([read, intra, htap]) {
        if selected {
            fs::copy(file, output.join(file.file_name().unwrap()))?;
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct RunMetadata {
    snapshots: Vec<Snapshot>,
    mixed: Vec<mixed::Verification>,
}

fn host_sample() -> Result<String> {
    let timestamp = std::process::Command::new("date")
        .arg("+%FT%T%z")
        .output()?;
    let mut sample = String::from_utf8(timestamp.stdout)?;
    if cfg!(target_os = "macos") {
        let top = std::process::Command::new("top")
            .args(["-l", "2", "-s", "1", "-n", "0"])
            .output()?;
        ensure!(top.status.success(), "host CPU sampling failed");
        for line in String::from_utf8(top.stdout)?.lines() {
            if line.starts_with("CPU usage:") {
                sample.push_str(line);
                sample.push('\n');
            }
        }
        eprint!("{sample}");
    }
    Ok(sample)
}

fn load_rows(work: &Path, dataset: Dataset) -> Result<Vec<(usize, Row)>> {
    let mut rows = Vec::with_capacity(dataset.rows());
    dataset.read_csv(&work.join(format!("{}.csv", dataset.name())), |id, row| {
        rows.push((id, row));
        Ok(())
    })?;
    ensure!(
        rows.len() == dataset.rows(),
        "{} source size",
        dataset.name()
    );
    Ok(rows)
}

fn prepare_bgl(
    dir: &Path,
    bulk_lsm: &Path,
    bulk_tantivy: &Path,
    bulk: &[(usize, Row)],
    tail: &[(usize, Row)],
) -> Result<()> {
    ingest_lsm(bulk_lsm, BGL, DictLayout::BlockFst, bulk, &[])?;
    copy_snapshot(bulk_lsm, &dir.join(BLOCK))?;
    let db = lsm::open(&dir.join(BLOCK), BGL, DictLayout::BlockFst, true)?;
    for batch in tail.as_chunks::<BATCH_ROWS>().0 {
        lsm::append(&db, batch)?;
    }
    lsm::settle(db)?;
    ingest_lsm(&dir.join(DIRECT), BGL, DictLayout::DirectFst, bulk, tail)?;
    ingest_tantivy(&dir.join(MULTI), BGL, bulk, tail)?;

    let index = LogIndex::create_with_row_ids(bulk_tantivy, BGL)?;
    let mut writer = index.writer()?;
    for (id, row) in bulk {
        index.append_at(&writer, *id, row)?;
    }
    writer.commit()?;
    writer.wait_merging_threads()?;
    validate_tantivy(&index, bulk.len())?;
    Ok(())
}

#[derive(Serialize)]
struct Snapshot {
    dataset: &'static str,
    engine: &'static str,
    components: usize,
    rows: usize,
}

fn snapshot_components(dir: &Path, dataset: Dataset) -> Result<Snapshot> {
    let index = LogIndex::open(&dir.join(MULTI), dataset)?;
    let segments = validate_tantivy(&index, dataset.rows())?;
    if dataset == BGL {
        ensure!(
            segments == 12,
            "full BGL requires 12 settled Tantivy segments, got {segments}"
        );
    } else {
        ensure!(segments > 1, "HTTP Tantivy snapshot must be multi-segment");
    }
    eprintln!("{} {MULTI} has {segments} settled segments", dataset.name());
    Ok(Snapshot {
        dataset: dataset.name(),
        engine: MULTI,
        components: segments,
        rows: dataset.rows(),
    })
}

pub(super) fn query(dataset: Dataset, id: &str) -> Query {
    *queries(dataset)
        .iter()
        .find(|query| query.id == id)
        .unwrap()
}

fn checked(actual: Answer, expected: &Answer, label: &str) -> Result<Answer> {
    ensure!(
        actual == *expected,
        "{label}: actual {actual:?}, expected {expected:?}"
    );
    Ok(actual)
}

#[derive(Serialize)]
struct ReadQps {
    dataset: &'static str,
    engine: &'static str,
    query: &'static str,
    mode: &'static str,
    threads: usize,
    duration_s: f64,
    total_queries: usize,
    qps: f64,
    speedup_vs_1t: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
}

pub(super) fn percentiles(latencies: &mut [Duration]) -> [f64; 3] {
    latencies.sort_unstable();
    [50, 95, 99].map(|p| {
        if latencies.is_empty() {
            0.0
        } else {
            ms(latencies[(p * latencies.len()).div_ceil(100) - 1])
        }
    })
}

fn suite_a(
    dir: &Path,
    truth: &BTreeMap<String, Answer>,
    output: &mut csv::Writer<File>,
) -> Result<()> {
    for (engine, layout) in [
        (DIRECT, DictLayout::DirectFst),
        (BLOCK, DictLayout::BlockFst),
    ] {
        let db = lsm::open(&dir.join(engine), BGL, layout, true)?;
        ensure!(
            lsm::count(&db)? == BGL.rows() as u64,
            "{engine} full BGL count"
        );
        read_scaling(
            engine,
            truth,
            |query| lsm::aggregate(&db, BGL, query, Mode::Aggregate),
            output,
        )?;
        db.close()?;
    }
    let index = LogIndex::open(&dir.join(MULTI), BGL)?;
    let reader = index.reader()?;
    read_scaling(
        MULTI,
        truth,
        |query| index.aggregate_searcher(&reader.searcher(), query, Mode::Aggregate),
        output,
    )?;
    Ok(())
}

fn read_scaling(
    engine: &'static str,
    truth: &BTreeMap<String, Answer>,
    run: impl Fn(Query) -> Result<Answer> + Sync,
    output: &mut csv::Writer<File>,
) -> Result<()> {
    for id in ["BGL3", "BGL6", "BGL2"] {
        let query = query(BGL, id);
        let expected = &truth[id];
        checked(run(query)?, expected, id)?;
        let mut baseline = 0.0;
        for threads in THREADS {
            let (samples, _) = window::run::<_, ()>(
                threads,
                READ_SECONDS,
                |_, window| {
                    let mut latencies = Vec::new();
                    while let Some(start) = window.next() {
                        let answer = run(query)?;
                        let end = Instant::now();
                        checked(answer, expected, id)?;
                        if window.measured(start, end) {
                            latencies.push(end - start);
                        }
                    }
                    Ok(latencies)
                },
                None,
            )?;
            let mut latencies = samples.into_iter().flatten().collect::<Vec<_>>();
            let total_queries = latencies.len();
            ensure!(
                total_queries > 0,
                "{engine} {id} {threads}T: no measured queries"
            );
            let duration_s = READ_SECONDS.as_secs_f64();
            let qps = total_queries as f64 / duration_s;
            if threads == 1 {
                baseline = qps;
            }
            let [p50_ms, p95_ms, p99_ms] = percentiles(&mut latencies);
            output.serialize(ReadQps {
                dataset: BGL.name(),
                engine,
                query: id,
                mode: Mode::Aggregate.name(BGL),
                threads,
                duration_s,
                total_queries,
                qps,
                speedup_vs_1t: qps / baseline,
                p50_ms,
                p95_ms,
                p99_ms,
            })?;
            output.flush()?;
            eprintln!("A {engine} {id} {threads}T {qps:.1} QPS");
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct IntraQuery {
    dataset: &'static str,
    engine: &'static str,
    api: &'static str,
    query: &'static str,
    mode: &'static str,
    threads: usize,
    pair: usize,
    temperature: &'static str,
    elapsed_ms: f64,
    rows: u64,
    sum: i64,
}

struct IntraSeries<'a> {
    dataset: Dataset,
    engine: &'static str,
    api: &'static str,
    query: Query,
    mode: Mode,
    threads: usize,
    expected: &'a Answer,
}

impl IntraSeries<'_> {
    fn measure<S>(
        &self,
        output: &mut csv::Writer<File>,
        cold: impl Fn() -> Result<S>,
        run: impl Fn(&S) -> Result<Answer>,
    ) -> Result<()> {
        for pair in 1..=PAIRS {
            let state = cold()?;
            for temperature in ["cold", "warm"] {
                let start = Instant::now();
                let actual = run(&state)?;
                let elapsed_ms = ms(start.elapsed());
                checked(actual, self.expected, self.query.id).with_context(|| {
                    format!(
                        "{} {} {}T {pair} {temperature}",
                        self.engine, self.api, self.threads
                    )
                })?;
                output.serialize(IntraQuery {
                    dataset: self.dataset.name(),
                    engine: self.engine,
                    api: self.api,
                    query: self.query.id,
                    mode: self.mode.name(self.dataset),
                    threads: self.threads,
                    pair,
                    temperature,
                    elapsed_ms,
                    rows: self.expected.total.rows,
                    sum: self.expected.total.sum,
                })?;
            }
        }
        output.flush()?;
        eprintln!(
            "B {} {} {} {}T verified",
            self.engine, self.api, self.query.id, self.threads
        );
        Ok(())
    }
}

fn suite_b(
    dir: &Path,
    dataset: Dataset,
    truth: &BTreeMap<String, Answer>,
    output: &mut csv::Writer<File>,
) -> Result<()> {
    let ids: &[&str] = if dataset == BGL {
        &["BGL3", "BGL4"]
    } else {
        &["HTTP6"]
    };
    let db = Arc::new(lsm::open(
        &dir.join(DIRECT),
        dataset,
        DictLayout::DirectFst,
        true,
    )?);
    let mut index = LogIndex::open(&dir.join(MULTI), dataset)?;
    for threads in THREADS {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()?;
        index.set_search_threads(threads)?;
        for id in ids {
            let query = query(dataset, id);
            let mode = if query.group {
                Mode::Group
            } else {
                Mode::Aggregate
            };
            let direct = IntraSeries {
                dataset,
                engine: DIRECT,
                api: "direct",
                query,
                mode,
                threads,
                expected: &truth[*id],
            };
            direct.measure(
                output,
                || {
                    db.clear_block_cache();
                    Ok(())
                },
                |()| lsm::aggregate_parallel(&db, dataset, query, mode, threads),
            )?;
            IntraSeries {
                api: "datafusion",
                ..direct
            }
            .measure(
                output,
                || {
                    db.clear_block_cache();
                    sql::context_with_partitions(Arc::clone(&db), dataset, threads)
                },
                |context| {
                    let context = context.clone();
                    runtime.block_on(async {
                        tokio::spawn(
                            async move { sql::aggregate(&context, dataset, query, mode).await },
                        )
                        .await?
                    })
                },
            )?;
            IntraSeries {
                engine: MULTI,
                api: "searcher",
                ..direct
            }
            .measure(
                output,
                || index.reader(),
                |reader| index.aggregate(reader, query, mode),
            )?;
        }
    }
    Arc::try_unwrap(db)
        .ok()
        .context("SQL retained the database")?
        .close()?;
    Ok(())
}
