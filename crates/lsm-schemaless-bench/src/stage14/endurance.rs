use std::fs::{self, File};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

use ::tantivy::Index;
use lsm_engine::schemaless::{
    SchemalessCompactionPolicy, SnapshotMode, SnapshotStore, Table, filter_sidecar_path,
    inverted_sidecar_path,
};
use serde::Serialize;
use tokio::runtime::Runtime;

use super::readers::{self, Samples};
use super::tantivy_io::MeasuredDirectory;
use super::workload::Replay;
use super::{CLIENTS, Corpus, Profile, filters, mb};
use crate::stage11::engines::{self, Engine, Source, Writer};
use crate::stage11::tantivy::{self, TextIndex};
use crate::stage11::workload::Query;
use crate::stage612::disk_bytes;
use crate::{Result, cache, elapsed};

const LAZY: SchemalessCompactionPolicy = SchemalessCompactionPolicy::LazyLeveling {
    runs_per_level: 3,
    max_levels: 3,
};
const BINOMIAL: SchemalessCompactionPolicy =
    SchemalessCompactionPolicy::Binomial { max_components: 6 };

#[derive(Clone, Copy)]
struct Case {
    engine: Engine,
    policy: Option<SchemalessCompactionPolicy>,
    name: &'static str,
    serving: &'static str,
}

const CASES: [Case; 4] = [
    Case {
        engine: Engine::Sql,
        policy: Some(LAZY),
        name: "astrsc05_v13_lazy_sql",
        serving: "astrsc05_v13_lazy_monkey_sql",
    },
    Case {
        engine: Engine::Native,
        policy: Some(LAZY),
        name: "astrsc05_v13_lazy_native",
        serving: "astrsc05_v13_lazy_monkey_native",
    },
    Case {
        engine: Engine::Sql,
        policy: Some(BINOMIAL),
        name: "astrsc05_v13_binomial_sql",
        serving: "astrsc05_v13_binomial_monkey_sql",
    },
    Case {
        engine: Engine::Multi,
        policy: None,
        name: "tantivy_multiseg",
        serving: "tantivy_multiseg_postchurn",
    },
];

#[derive(Serialize)]
struct EnduranceRow {
    corpus: Corpus,
    engine: &'static str,
    commits: usize,
    mutations: usize,
    logical_mutation_bytes: usize,
    physical_bytes_written: u64,
    write_amp: f64,
    base_disk_mb: f64,
    final_disk_mb: f64,
    disk_growth_mb: f64,
    elapsed_s: f64,
    write_ops_per_sec: f64,
    commit_p50_ms: f64,
    commit_p95_ms: f64,
    commit_p99_ms: f64,
    commit_max_ms: f64,
    read_8c_qps: f64,
    read_p50_ms: f64,
    read_p95_ms: f64,
    read_p99_ms: f64,
    compactions_or_merges: usize,
    final_runs_or_segments: usize,
    confiscated_after_bytes: usize,
    reopen_parity: bool,
    exact_parity: bool,
}

#[derive(Serialize)]
struct ServingRow {
    corpus: Corpus,
    engine: &'static str,
    query_id: &'static str,
    disk_mb: f64,
    runs_or_segments: usize,
    requests: usize,
    elapsed_s: f64,
    qps: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    exact_parity: bool,
}

struct Measurement {
    commits: Samples,
    reads: Samples,
    seconds: f64,
}

struct Suite<'a> {
    corpus: Corpus,
    profile: Profile,
    queries: &'a [Query],
    replay: &'a Replay,
    rt: &'a Runtime,
}

struct Settlement {
    physical: u64,
    compactions: usize,
    runs: usize,
    confiscated: usize,
    source: Source,
}

impl Suite<'_> {
    fn live(&self, engine: Engine, source: &Source, writer: &mut Writer) -> Result<Measurement> {
        let readers = (0..CLIENTS)
            .map(|_| readers::prepare(engine, source, self.corpus, self.queries, self.rt))
            .collect::<Result<Vec<_>>>()?;
        let gate = Barrier::new(CLIENTS + 1);
        let started = Barrier::new(CLIENTS + 1);
        let done = AtomicBool::new(false);
        let failed = AtomicBool::new(false);
        thread::scope(|scope| {
            let runs: Vec<_> = readers
                .into_iter()
                .enumerate()
                .map(|(client, reader)| {
                    let (gate, started, done, failed) = (&gate, &started, &done, &failed);
                    scope.spawn(move || {
                        let mut samples = Vec::new();
                        gate.wait();
                        started.wait();
                        while samples.is_empty() || !done.load(Ordering::Acquire) {
                            let i = (client + samples.len()) % self.queries.len();
                            let now = Instant::now();
                            if let Err(error) = readers::check(
                                &reader,
                                i,
                                &self.queries[i],
                                &self.replay.generations,
                                self.rt,
                            ) {
                                failed.store(true, Ordering::Release);
                                return Err(error.to_string());
                            }
                            let end = Instant::now();
                            samples.push((end, (end - now).as_secs_f64() * 1_000.0));
                        }
                        Ok(samples)
                    })
                })
                .collect();
            gate.wait();
            let start = Instant::now();
            started.wait();
            let mut commits = Samples::default();
            let result = (|| -> Result<()> {
                for batch in &self.replay.batches {
                    if failed.load(Ordering::Acquire) {
                        break;
                    }
                    let now = Instant::now();
                    writer.commit(batch)?;
                    commits.0.push(elapsed(now));
                }
                Ok(())
            })();
            let end = Instant::now();
            let seconds = (end - start).as_secs_f64();
            done.store(true, Ordering::Release);
            let mut reads = Samples::default();
            for run in runs {
                reads.0.extend(
                    run.join()
                        .map_err(|_| "Stage 14 reader panicked")??
                        .into_iter()
                        .filter_map(|(finished, ms)| (finished <= end).then_some(ms)),
                );
            }
            result?;
            if reads.0.is_empty() {
                return Err("Stage 14 endurance produced no in-window reads".into());
            }
            Ok(Measurement {
                commits,
                reads,
                seconds,
            })
        })
    }

    fn verify(&self, engine: Engine, source: &Source) -> Result<()> {
        let expected = (self.replay.batches.len(), self.replay.final_rows);
        let actual = source.generation_and_rows()?;
        if actual != expected {
            return Err(
                format!("Stage 14 generation/live rows {actual:?}, expected {expected:?}").into(),
            );
        }
        let reader = readers::prepare(engine, source, self.corpus, self.queries, self.rt)?;
        readers::verify(
            &reader,
            self.queries,
            &self.replay.generations,
            expected.0,
            self.rt,
        )
    }

    fn serving(
        &self,
        case: Case,
        settled: Settlement,
        disk: u64,
        csv: &mut csv::Writer<File>,
    ) -> Result<()> {
        let clients = (0..CLIENTS)
            .map(|_| {
                readers::prepare(
                    case.engine,
                    &settled.source,
                    self.corpus,
                    self.queries,
                    self.rt,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let generation = self.replay.batches.len();
        thread::scope(|scope| -> Result<()> {
            let handles: Vec<_> = clients
                .iter()
                .map(|reader| {
                    scope.spawn(move || {
                        readers::verify(
                            reader,
                            self.queries,
                            &self.replay.generations,
                            generation,
                            self.rt,
                        )
                        .map_err(|error| error.to_string())
                    })
                })
                .collect();
            for handle in handles {
                handle.join().map_err(|_| "Stage 14 warmup panicked")??;
            }
            Ok(())
        })?;
        let duration = self.profile.serving;
        let mut samples = readers::timed(duration, self.queries.len(), |client, sequence, _| {
            let i = sequence % self.queries.len();
            readers::check(
                &clients[client],
                i,
                &self.queries[i],
                &self.replay.generations,
                self.rt,
            )?;
            Ok(i)
        })?;
        const IDS: [&str; 5] = ["Q1", "Q2", "Q3", "Q4", "Q5"];
        let mut mixed = Samples(
            samples
                .iter()
                .flat_map(|samples| samples.0.iter().copied())
                .collect(),
        );
        let seconds = duration.as_secs_f64();
        for (query_id, sample) in
            std::iter::once(("MIXED", &mut mixed)).chain(IDS.into_iter().zip(&mut samples))
        {
            if sample.0.is_empty() {
                return Err(format!("Stage 14 serving window did not sample {query_id}").into());
            }
            let [p50_ms, p95_ms, p99_ms] = sample.percentiles();
            csv.serialize(ServingRow {
                corpus: self.corpus,
                engine: case.serving,
                query_id,
                disk_mb: mb(disk),
                runs_or_segments: settled.runs,
                requests: sample.0.len(),
                elapsed_s: seconds,
                qps: sample.qps(seconds),
                p50_ms,
                p95_ms,
                p99_ms,
                exact_parity: true,
            })?;
        }
        Ok(())
    }

    fn export(
        &self,
        case: Case,
        mut measurement: Measurement,
        settled: &Settlement,
        disk: [u64; 2],
        csv: &mut csv::Writer<File>,
    ) -> Result<()> {
        if settled.confiscated != 0 || measurement.commits.0.len() != self.replay.batches.len() {
            return Err("Stage 14 incomplete commits or confiscated cache leak".into());
        }
        let mutations = self
            .replay
            .batches
            .iter()
            .map(|batch| batch.ops.len())
            .sum::<usize>();
        let [commit_p50_ms, commit_p95_ms, commit_p99_ms] = measurement.commits.percentiles();
        let [read_p50_ms, read_p95_ms, read_p99_ms] = measurement.reads.percentiles();
        csv.serialize(EnduranceRow {
            corpus: self.corpus,
            engine: case.name,
            commits: measurement.commits.0.len(),
            mutations,
            logical_mutation_bytes: self.replay.logical_bytes,
            physical_bytes_written: settled.physical,
            write_amp: settled.physical as f64 / self.replay.logical_bytes as f64,
            base_disk_mb: mb(disk[0]),
            final_disk_mb: mb(disk[1]),
            disk_growth_mb: mb(disk[1]) - mb(disk[0]),
            elapsed_s: measurement.seconds,
            write_ops_per_sec: mutations as f64 / measurement.seconds,
            commit_p50_ms,
            commit_p95_ms,
            commit_p99_ms,
            commit_max_ms: measurement.commits.0.last().copied().unwrap(),
            read_8c_qps: measurement.reads.qps(measurement.seconds),
            read_p50_ms,
            read_p95_ms,
            read_p99_ms,
            compactions_or_merges: settled.compactions,
            final_runs_or_segments: settled.runs,
            confiscated_after_bytes: settled.confiscated,
            reopen_parity: true,
            exact_parity: true,
        })?;
        Ok(())
    }

    fn amax(
        &self,
        case: Case,
        base_path: &Path,
        root: &Path,
        endurance: &mut csv::Writer<File>,
        serving: &mut csv::Writer<File>,
    ) -> Result<()> {
        fs::create_dir(root)?;
        let base_disk = disk_bytes(base_path)?
            + disk_bytes(&inverted_sidecar_path(base_path))?
            + disk_bytes(&filter_sidecar_path(base_path))?;
        let options = engines::options(self.corpus, self.profile.leaf_rows());
        let flush_size = self.replay.batches[0].ops.len();
        let open = |policy| -> Result<SnapshotStore> {
            let cache = cache();
            let base = Arc::new(Table::open(base_path, Some(Arc::clone(&cache)))?);
            Ok(SnapshotStore::open_with_policy(
                root,
                base,
                cache,
                options.clone(),
                flush_size,
                policy,
                SnapshotMode::Mow,
            )?)
        };
        let store = open(case.policy)?;
        let source = Source::Mow(store.live());
        let mut writer = Writer::Mow(Box::new(store));
        let measurement = self.live(case.engine, &source, &mut writer)?;
        let Writer::Mow(store) = writer else {
            unreachable!()
        };
        let stats = store.finish()?;
        self.verify(case.engine, &source)?;
        drop(source);

        let reopened = open(None)?;
        self.verify(case.engine, &Source::Mow(reopened.live()))?;
        let snapshot = reopened.live().snapshot();
        let paths = reopened.with_settled_snapshot(|_, paths| Ok(paths.to_vec()))?;
        let reopened_stats = reopened.finish()?;
        if reopened_stats.final_disk_runs != stats.final_disk_runs
            || reopened_stats.confiscated_after_bytes != 0
        {
            return Err("Stage 14 ASTRSC05 reopen changed the settled stack".into());
        }
        let base_level = if case.policy == Some(LAZY) {
            3
        } else {
            // The immutable base sits below every binomial carry.
            u8::MAX
        };
        let (source, point_bytes, leaf_distinct) =
            filters::monkey(&snapshot, &paths, self.corpus, base_level)?;
        let settled = Settlement {
            physical: stats.flushed_bytes + stats.compacted_bytes,
            compactions: stats.compactions,
            runs: stats.final_disk_runs,
            confiscated: stats.confiscated_after_bytes,
            source,
        };
        println!(
            "stage14 {} {}: {} runs, Monkey {} B across {} leaf-distinct entries",
            self.corpus.name(),
            case.name,
            settled.runs,
            point_bytes,
            leaf_distinct
        );
        let final_disk = base_disk + disk_bytes(root)?;
        self.export(
            case,
            measurement,
            &settled,
            [base_disk, final_disk],
            endurance,
        )?;
        self.serving(case, settled, final_disk, serving)?;
        Ok(())
    }

    fn text(
        &self,
        case: Case,
        base: &Path,
        root: &Path,
        endurance: &mut csv::Writer<File>,
        serving: &mut csv::Writer<File>,
    ) -> Result<()> {
        let base_disk = disk_bytes(base)?;
        tantivy::copy_for_live(base, root)?;
        let directory = MeasuredDirectory::open(root)?;
        let index = TextIndex::configure(Index::open(directory.clone())?, self.corpus, 1)?;
        let (source, mut writer) = Source::text_writer(index, CLIENTS)?;
        let measurement = self.live(case.engine, &source, &mut writer)?;
        self.verify(case.engine, &source)?;
        drop(source);
        writer.finish()?;

        // GC once after all searchers and merging threads from endurance drop.
        let index = TextIndex::configure(Index::open(directory.clone())?, self.corpus, 1)?;
        let gc_writer = index.writer(1, false)?;
        gc_writer.garbage_collect_files().wait()?;
        gc_writer.wait_merging_threads()?;
        drop(index);
        directory.audit_files(root)?;
        let totals = directory.totals();
        if totals.commits != self.replay.batches.len() {
            return Err("Stage 14 Tantivy metadata publication count mismatch".into());
        }
        let index = TextIndex::open(root, self.corpus, 1)?;
        let runs = index.segment_count()?;
        let source = Source::text(index, self.replay.batches.len())?;
        self.verify(case.engine, &source)?;
        let settled = Settlement {
            physical: totals.bytes,
            compactions: totals.merges,
            runs,
            confiscated: 0,
            source,
        };
        let final_disk = disk_bytes(root)?;
        self.export(
            case,
            measurement,
            &settled,
            [base_disk, final_disk],
            endurance,
        )?;
        self.serving(case, settled, final_disk, serving)?;

        let copy = root.with_file_name("tantivy-force-merged");
        tantivy::copy_for_live(root, &copy)?;
        let index = TextIndex::open(&copy, self.corpus, 1)?;
        let mut writer = index.writer(CLIENTS, false)?;
        index.force_merge(&mut writer)?;
        writer.wait_merging_threads()?;
        drop(index);
        let index = TextIndex::open(&copy, self.corpus, 1)?;
        if index.segment_count()? != 1 {
            return Err("Stage 14 force merge did not produce exactly one Tantivy segment".into());
        }
        let source = Source::text(index, self.replay.batches.len())?;
        self.verify(case.engine, &source)?;
        self.serving(
            Case {
                serving: "tantivy_1seg_forcemerged",
                ..case
            },
            Settlement {
                runs: 1,
                physical: 0,
                compactions: 0,
                confiscated: 0,
                source,
            },
            disk_bytes(&copy)?,
            serving,
        )
    }
}

pub(super) fn run(
    root: &Path,
    corpus: Corpus,
    profile: Profile,
    queries: &[Query],
    replay: &Replay,
    rt: &Runtime,
    csv: &mut super::Outputs,
) -> Result<()> {
    let base = root.join("base.amax");
    let text_base = root.join("tantivy-base");
    let suite = Suite {
        corpus,
        profile,
        queries,
        replay,
        rt,
    };
    for case in CASES {
        println!(
            "stage14 {}: {} endurance and serving",
            corpus.name(),
            case.name
        );
        let dir = root.join(case.name);
        if case.policy.is_some() {
            suite.amax(case, &base, &dir, &mut csv.endurance, &mut csv.serving)?;
        } else {
            tantivy::build(root, &text_base, corpus, profile.rows(corpus), false)?;
            suite.text(case, &text_base, &dir, &mut csv.endurance, &mut csv.serving)?;
        }
    }
    Ok(())
}
