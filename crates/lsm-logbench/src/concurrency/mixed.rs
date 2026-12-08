use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use lsm_engine::DictLayout;
use lsm_logbench::corpus::{BATCH_ROWS, Row};
use lsm_logbench::search::LogIndex;
use lsm_logbench::workload::{Answer, Metric, Mode, Query};
use lsm_logbench::{lsm, tokenize};
use serde::Serialize;

use super::window::{self, Window};
use super::{BGL, BLOCK, MULTI, copy_snapshot, percentiles, query, validate_tantivy};

const READERS: usize = 4;
const DURATION: Duration = Duration::from_secs(10);
const IDS: [&str; 2] = ["BGL6", "BGL3"];
const STREAM_TS: i64 = 1_136_390_405;

pub struct Oracle {
    queries: [Query; 2],
    bulk: [Metric; 2],
    tail_batches: Vec<[Metric; 2]>,
}

impl Oracle {
    pub fn new(full: &BTreeMap<String, Answer>, tail: &[(usize, Row)]) -> Result<Self> {
        ensure!(tail.len() == 50_000, "unexpected BGL tail size");
        let queries = IDS.map(|id| query(BGL, id));
        let mut bulk = IDS.map(|id| full[id].total);
        let mut tail_batches = Vec::new();
        for batch in tail.as_chunks::<BATCH_ROWS>().0 {
            let mut appended = [Answer::default(), Answer::default()];
            for (_, row) in batch {
                let mut terms = Vec::new();
                tokenize(row.text.as_bytes(), &mut |term| {
                    if let Some(term) = queries
                        .iter()
                        .flat_map(|query| query.terms)
                        .copied()
                        .find(|&candidate| candidate == term)
                    {
                        terms.push(term);
                    }
                });
                for (index, query) in queries.iter().enumerate() {
                    let mut original = Answer::default();
                    query.reference(row, &terms, &mut original);
                    bulk[index].rows -= original.total.rows;
                    bulk[index].sum -= original.total.sum;
                    if query.min_ts.is_none_or(|min| row.ts >= min) {
                        appended[index].merge(original);
                    } else {
                        let mut shifted = row.clone();
                        shifted.ts = STREAM_TS;
                        query.reference(&shifted, &terms, &mut appended[index]);
                    }
                }
            }
            tail_batches.push(appended.map(|answer| answer.total));
        }
        ensure!(
            tail_batches.iter().any(|batch| batch[0].rows > 0),
            "BGL tail has no BGL6 matches"
        );
        Ok(Self {
            queries,
            bulk,
            tail_batches,
        })
    }

    fn reachable(&self, commits: usize) -> ([BTreeSet<(u64, i64)>; 2], [Metric; 2]) {
        let mut current = self.bulk;
        let mut valid = current.map(|metric| BTreeSet::from([(metric.rows, metric.sum)]));
        for delta in self.tail_batches.iter().cycle().take(commits) {
            for index in 0..IDS.len() {
                current[index].rows += delta[index].rows;
                current[index].sum += delta[index].sum;
                valid[index].insert((current[index].rows, current[index].sum));
            }
        }
        (valid, current)
    }
}

#[derive(Default)]
struct Writes {
    total: usize,
    latencies: Vec<Duration>,
}

fn stream(
    window: &Window,
    tail: &[(usize, Row)],
    mut commit: impl FnMut(&[(usize, Row)]) -> Result<()>,
) -> Result<Writes> {
    let mut writes = Writes::default();
    for source in tail.as_chunks::<BATCH_ROWS>().0.iter().cycle() {
        let Some(start) = window.next() else {
            break;
        };
        let next = writes.total * BATCH_ROWS;
        let batch = source
            .iter()
            .enumerate()
            .map(|(offset, (_, row))| {
                let offset = next + offset;
                let mut row = row.clone();
                row.ts = STREAM_TS + offset as i64;
                (BGL.bulk_rows() + offset, row)
            })
            .collect::<Vec<_>>();
        commit(&batch)?;
        let end = Instant::now();
        writes.total += 1;
        if window.measured(start, end) {
            writes.latencies.push(end - start);
        }
    }
    Ok(writes)
}

#[derive(Default)]
struct ReadSamples {
    observed: Vec<Metric>,
    latencies: Vec<Duration>,
    min_rows: Option<u64>,
    max_rows: u64,
}

#[derive(Serialize)]
struct MixedHtap {
    engine: &'static str,
    phase: &'static str,
    reader_threads: usize,
    writer_threads: usize,
    duration_s: f64,
    write_commits: usize,
    write_rows: usize,
    write_rows_per_s: f64,
    write_p50_ms: f64,
    write_p95_ms: f64,
    write_p99_ms: f64,
    read_total_queries: usize,
    read_qps: f64,
    bgl3_p50_ms: f64,
    bgl3_p95_ms: f64,
    bgl3_p99_ms: f64,
    bgl6_p50_ms: f64,
    bgl6_p95_ms: f64,
    bgl6_p99_ms: f64,
    bgl6_min_rows: u64,
    bgl6_max_rows: u64,
}

#[derive(Serialize)]
pub struct Verification {
    engine: &'static str,
    phase: &'static str,
    starting_segments: Option<usize>,
    all_commits: usize,
    all_queries: [usize; 2],
    measured_queries: [usize; 2],
    bgl6_readers_with_growth: usize,
    starting_rows: usize,
    final_rows: usize,
    final_metrics: [Metric; 2],
}

struct Phase {
    csv: MixedHtap,
    verification: Verification,
}

fn measure(
    engine: &'static str,
    oracle: &Oracle,
    read: impl Fn(Query) -> Result<Answer> + Sync,
    writer: Option<window::Writer<'_, Writes>>,
    starting_segments: Option<usize>,
) -> Result<Phase> {
    for (query, expected) in oracle.queries.into_iter().zip(oracle.bulk) {
        ensure!(
            read(query)?.total == expected,
            "{engine} {} starting oracle mismatch",
            query.id
        );
    }
    let mixed = writer.is_some();
    let phase = if mixed { "mixed-htap" } else { "read-only" };
    let (samples, writes) = window::run(
        READERS,
        DURATION,
        |reader, window| {
            let mut samples = [ReadSamples::default(), ReadSamples::default()];
            let mut index = reader % IDS.len();
            while let Some(start) = window.next() {
                let answer = read(oracle.queries[index])?;
                let end = Instant::now();
                let sample = &mut samples[index];
                if let Some(previous) = sample.observed.last() {
                    ensure!(
                        answer.total.rows >= previous.rows,
                        "{engine} reader {reader} {} regressed from {} to {} rows",
                        IDS[index],
                        previous.rows,
                        answer.total.rows,
                    );
                }
                sample.observed.push(answer.total);
                if window.measured(start, end) {
                    let rows = answer.total.rows;
                    sample.latencies.push(end - start);
                    sample.min_rows = Some(sample.min_rows.map_or(rows, |min| min.min(rows)));
                    sample.max_rows = sample.max_rows.max(rows);
                }
                index ^= 1;
            }
            Ok(samples)
        },
        writer,
    )?;
    let mut writes = writes.unwrap_or_default();
    let (reachable, final_metrics) = oracle.reachable(writes.total);
    let mut latencies = [Vec::new(), Vec::new()];
    let mut all_queries = [0; 2];
    let mut bgl6_min_rows = u64::MAX;
    let mut bgl6_max_rows = 0;
    let mut bgl6_readers_with_growth = 0;
    for samples in samples {
        for (index, mut sample) in samples.into_iter().enumerate() {
            ensure!(
                !sample.latencies.is_empty(),
                "{engine} {phase}: reader has no {} samples",
                IDS[index]
            );
            for metric in &sample.observed {
                ensure!(
                    reachable[index].contains(&(metric.rows, metric.sum)),
                    "{engine} {phase} {} observed {metric:?} outside the durable commit prefixes",
                    IDS[index]
                );
            }
            all_queries[index] += sample.observed.len();
            latencies[index].append(&mut sample.latencies);
            if index == 0 {
                let min = sample.min_rows.unwrap();
                bgl6_min_rows = bgl6_min_rows.min(min);
                bgl6_max_rows = bgl6_max_rows.max(sample.max_rows);
                bgl6_readers_with_growth += usize::from(sample.max_rows > min);
            }
        }
    }
    let write_commits = writes.latencies.len();
    ensure!(
        !mixed || write_commits > 0,
        "{engine}: no measured durable commits"
    );
    ensure!(
        !mixed || bgl6_max_rows > bgl6_min_rows,
        "{engine}: BGL6 saw no live growth"
    );
    let duration_s = DURATION.as_secs_f64();
    let measured_queries = latencies.each_ref().map(Vec::len);
    let read_total_queries = measured_queries.iter().sum::<usize>();
    let [bgl6_p50_ms, bgl6_p95_ms, bgl6_p99_ms] = percentiles(&mut latencies[0]);
    let [bgl3_p50_ms, bgl3_p95_ms, bgl3_p99_ms] = percentiles(&mut latencies[1]);
    let [write_p50_ms, write_p95_ms, write_p99_ms] = percentiles(&mut writes.latencies);
    let write_rows = write_commits * BATCH_ROWS;
    Ok(Phase {
        csv: MixedHtap {
            engine,
            phase,
            reader_threads: READERS,
            writer_threads: usize::from(mixed),
            duration_s,
            write_commits,
            write_rows,
            write_rows_per_s: write_rows as f64 / duration_s,
            write_p50_ms,
            write_p95_ms,
            write_p99_ms,
            read_total_queries,
            read_qps: read_total_queries as f64 / duration_s,
            bgl3_p50_ms,
            bgl3_p95_ms,
            bgl3_p99_ms,
            bgl6_p50_ms,
            bgl6_p95_ms,
            bgl6_p99_ms,
            bgl6_min_rows,
            bgl6_max_rows,
        },
        verification: Verification {
            engine,
            phase,
            starting_segments,
            all_commits: writes.total,
            all_queries,
            measured_queries,
            bgl6_readers_with_growth,
            starting_rows: BGL.bulk_rows(),
            final_rows: BGL.bulk_rows() + writes.total * BATCH_ROWS,
            final_metrics,
        },
    })
}

impl Phase {
    fn verify_and_record(
        self,
        oracle: &Oracle,
        rows: u64,
        read: impl Fn(Query) -> Result<Answer>,
        output: &mut csv::Writer<File>,
    ) -> Result<Verification> {
        let engine = self.csv.engine;
        let phase = self.csv.phase;
        ensure!(
            rows == self.verification.final_rows as u64,
            "{engine} {phase}: reopened row count {rows}"
        );
        for (query, expected) in oracle
            .queries
            .into_iter()
            .zip(self.verification.final_metrics)
        {
            let actual = read(query)?.total;
            ensure!(
                actual == expected,
                "{engine} {phase} reopened {}: {actual:?} != {expected:?}",
                query.id
            );
        }
        output.serialize(&self.csv)?;
        output.flush()?;
        eprintln!(
            "C {engine} {phase} {:.1} read QPS, {:.0} durable rows/s, BGL6 {}..{}",
            self.csv.read_qps,
            self.csv.write_rows_per_s,
            self.csv.bgl6_min_rows,
            self.csv.bgl6_max_rows
        );
        Ok(self.verification)
    }
}

pub fn run(
    scratch: &Path,
    bulk_lsm: &Path,
    bulk_tantivy: &Path,
    tail: &[(usize, Row)],
    oracle: &Oracle,
    output: &mut csv::Writer<File>,
) -> Result<Vec<Verification>> {
    let mut results = Vec::new();
    for (engine, bulk) in [(BLOCK, bulk_lsm), (MULTI, bulk_tantivy)] {
        for (mixed, label) in [(false, "read-only"), (true, "mixed-htap")] {
            let dir = scratch.join(format!("{engine}-{label}"));
            copy_snapshot(bulk, &dir)?;
            let result = if engine == BLOCK {
                let layout = DictLayout::BlockFst;
                let db = lsm::open(&dir, BGL, layout, true)?;
                ensure!(
                    lsm::count(&db)? == BGL.bulk_rows() as u64,
                    "{engine}: bulk row count"
                );
                let writer: Option<window::Writer<'_, Writes>> = mixed.then(|| {
                    Box::new(|window: &Window| {
                        stream(window, tail, |batch| lsm::append(&db, batch))
                    }) as _
                });
                let sample = measure(
                    engine,
                    oracle,
                    |q| lsm::aggregate(&db, BGL, q, Mode::Aggregate),
                    writer,
                    None,
                )?;
                // Reopen the WAL-backed database before flushing any leftover active rows.
                drop(db);
                let reopened = lsm::open(&dir, BGL, layout, true)?;
                let result = sample.verify_and_record(
                    oracle,
                    lsm::count(&reopened)?,
                    |q| lsm::aggregate(&reopened, BGL, q, Mode::Aggregate),
                    output,
                )?;
                reopened.close()?;
                result
            } else {
                let index = LogIndex::open(&dir, BGL)?;
                let segments = validate_tantivy(&index, BGL.bulk_rows())?;
                let reader = index.reader()?;
                let mut index_writer = mixed.then(|| index.writer()).transpose()?;
                let writer: Option<window::Writer<'_, Writes>> =
                    index_writer.as_mut().map(|writer| {
                        let (index, reader) = (&index, &reader);
                        Box::new(move |window: &Window| {
                            stream(window, tail, |batch| {
                                for (id, row) in batch {
                                    index.append_at(writer, *id, row)?;
                                }
                                writer.commit()?;
                                reader.reload()?;
                                Ok(())
                            })
                        }) as _
                    });
                let sample = measure(
                    engine,
                    oracle,
                    |q| index.aggregate(&reader, q, Mode::Aggregate),
                    writer,
                    Some(segments),
                )?;
                if let Some(writer) = index_writer {
                    writer.wait_merging_threads()?;
                }
                drop(reader);
                drop(index);
                let reopened = LogIndex::open(&dir, BGL)?;
                let reader = reopened.reader()?;
                sample.verify_and_record(
                    oracle,
                    reader.searcher().num_docs(),
                    |q| reopened.aggregate(&reader, q, Mode::Aggregate),
                    output,
                )?
            };
            results.push(result);
        }
    }
    Ok(results)
}
