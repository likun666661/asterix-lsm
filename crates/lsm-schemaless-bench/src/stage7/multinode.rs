use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool,
    Ordering::{Acquire, Release},
};
use std::time::{Duration, Instant};

use datafusion::prelude::SessionContext;
use lsm_cloud::{CloudProfile, CloudSnapshotPublisher, CloudSnapshotReader, MeteredBlobStore};
use lsm_engine::schemaless::{
    BlobStore, CloudReadOptions, NvmeCachePolicy, SnapshotMode, SnapshotStore, Table, TableOptions,
};
use lsm_table::{LiveSchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use tokio::runtime::Runtime;

use crate::stage612::{mixed::decode, percentiles};
use crate::stage617::oracle::Replay;
use crate::{Result, elapsed, stage614};

use super::{MB, MIB, NODES, hit_rate, sql, verify};

const FLUSH_COMMITS: usize = 8;
const WARM_WINDOW: Duration = Duration::from_secs(5);
const QUERY_IDS: [&str; 6] = ["SQ1", "SQ3", "SQ6", "SQ7", "SQ8", "RQ1"];

struct Node {
    reader: CloudSnapshotReader,
    io: Arc<MeteredBlobStore>,
    sql: SessionContext,
    runtime: Runtime,
}

impl Node {
    fn new(origin: Arc<dyn BlobStore>, prefix: &str, dir: &Path) -> Result<Self> {
        let io = Arc::new(MeteredBlobStore::new(origin, CloudProfile::S3Standard));
        let reader = CloudSnapshotReader::new(
            io.clone(),
            prefix,
            64 * MIB,
            dir,
            48_000_000,
            NvmeCachePolicy::Selective {
                max_admit_bytes: 256 << 10,
            },
            CloudReadOptions::default(),
        )?;
        let sql = create_schemaless_session(8, true);
        sql.register_table(
            "events",
            Arc::new(LiveSchemalessTableProvider::new(reader.live())),
        )?;
        Ok(Self {
            reader,
            io,
            sql,
            runtime: stage614::runtime(8)?,
        })
    }

    fn refresh(&self, replay: &Replay) -> Result<usize> {
        let manifest = self.reader.refresh()?;
        if manifest.generation >= replay.generations.len()
            || manifest.expected_live_docs != replay.docs(manifest.generation)
        {
            return Err(format!("manifest diverged from the writer ledger: {manifest:?}").into());
        }
        Ok(manifest.generation)
    }

    fn read(&self, query: &(&str, String), replay: &Replay, generation: usize) -> Result<f64> {
        let start = Instant::now();
        let answer = self
            .runtime
            .block_on(stage614::answer(&self.sql, &query.1))?;
        let ms = elapsed(start);
        verify(query.0, &answer, &replay.generations[generation][query.0])?;
        Ok(ms)
    }
}

#[derive(Default)]
struct Samples {
    latencies: Vec<f64>,
    within_window: usize,
}

#[derive(Serialize)]
struct ScalingRow {
    reader_nodes: usize,
    phase: &'static str,
    aggregate_qps: f64,
    p50_ms: f64,
    p95_ms: f64,
    s3_get_calls: u64,
    s3_get_mb: f64,
    nvme_hit_rate_pct: f64,
    verified_reads: usize,
    exact_parity: bool,
}

fn run_nodes(
    nodes: &[Node],
    run: impl Fn(usize, &Node) -> Result<Samples> + Sync,
) -> Result<Vec<Samples>> {
    // An inner scope lets callers run the writer beside all independent nodes.
    std::thread::scope(|scope| {
        let run = &run;
        let handles: Vec<_> = nodes
            .iter()
            .enumerate()
            .map(|(index, node)| {
                scope.spawn(move || run(index, node).map_err(|error| error.to_string()))
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| {
                Ok(handle
                    .join()
                    .map_err(|_| "Stage 7 reader node panicked")??)
            })
            .collect()
    })
}

fn reset(nodes: &[Node]) {
    for node in nodes {
        node.io.reset_stats();
        node.reader.nvme().reset_stats();
    }
}

fn summarize(
    nodes: &[Node],
    phase: &'static str,
    seconds: f64,
    samples: Vec<Samples>,
) -> ScalingRow {
    let mut latencies = Vec::new();
    let mut reads = 0;
    for sample in samples {
        latencies.extend(sample.latencies);
        reads += sample.within_window;
    }
    let [p50_ms, p95_ms, _] = percentiles(&mut latencies);
    let mut get_calls = 0;
    let mut get_bytes = 0;
    let (mut hits, mut misses) = (0, 0);
    for node in nodes {
        let io = node.io.stats();
        let cache = node.reader.nvme().stats();
        get_calls += io.get_calls;
        get_bytes += io.get_bytes;
        hits += cache.nvme_hits;
        misses += cache.nvme_misses;
    }
    ScalingRow {
        reader_nodes: nodes.len(),
        phase,
        aggregate_qps: reads as f64 / seconds,
        p50_ms,
        p95_ms,
        s3_get_calls: get_calls,
        s3_get_mb: get_bytes as f64 / MB,
        nvme_hit_rate_pct: hit_rate(hits, misses),
        verified_reads: latencies.len(),
        exact_parity: true,
    }
}

struct SignalOnDrop<'a>(&'a AtomicBool);

impl Drop for SignalOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Release);
    }
}

struct Writer<'a> {
    local: Option<SnapshotStore>,
    origin: CloudSnapshotPublisher,
    root: &'a Path,
    base: &'a Path,
}

impl<'a> Writer<'a> {
    fn new(
        origin: Arc<dyn BlobStore>,
        prefix: &str,
        root: &'a Path,
        base: &'a Path,
    ) -> Result<Self> {
        fs::create_dir(root)?;
        let mut writer = Self {
            local: Some(Self::open(root, base, Some(2))?),
            origin: CloudSnapshotPublisher::new(origin, prefix),
            root,
            base,
        };
        let manifest = writer
            .origin
            .publish(base, writer.local.as_ref().unwrap())?;
        if manifest.generation != 0 {
            return Err("initial cloud snapshot is not generation zero".into());
        }
        Ok(writer)
    }

    fn open(root: &Path, base: &Path, trigger: Option<usize>) -> Result<SnapshotStore> {
        let ram = crate::cache();
        let table = Arc::new(Table::open(base, Some(ram.clone()))?);
        Ok(SnapshotStore::open_with_mode(
            root,
            table,
            ram,
            TableOptions {
                max_leaf_rows: 15_000,
                ..TableOptions::default()
            },
            FLUSH_COMMITS * crate::stage612::mixed::BATCH,
            trigger,
            SnapshotMode::Mow,
        )?)
    }

    fn advance(&mut self, replay: &Replay, target: usize) -> Result<()> {
        let local = self.local.as_mut().unwrap();
        for batch in &replay.batches[target - FLUSH_COMMITS..target] {
            if local.commit(decode(batch)?)? != batch.generation {
                return Err("local writer generation diverged from the ledger".into());
            }
        }
        if target == replay.batches.len() {
            let stats = self.local.take().unwrap().finish()?;
            if (stats.flushes, stats.compactions) != (2, 1) {
                return Err(
                    format!("expected two flushes and one compaction, got {stats:?}").into(),
                );
            }
            self.local = Some(Self::open(self.root, self.base, None)?);
        }
        let manifest = self
            .origin
            .publish(self.base, self.local.as_ref().unwrap())?;
        if manifest.generation != target || manifest.expected_live_docs != replay.docs(target) {
            return Err("published writer snapshot diverged from its ledger".into());
        }
        Ok(())
    }
}

fn live_wave(
    nodes: &[Node],
    writer: &mut Writer<'_>,
    replay: &Replay,
    queries: &[(&str, String)],
    target: usize,
) -> Result<Vec<Samples>> {
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let done = &done;
        let handle = scope.spawn(move || {
            let _signal = SignalOnDrop(done);
            writer
                .advance(replay, target)
                .map_err(|error| error.to_string())
        });
        let reads = run_nodes(nodes, |index, node| {
            let mut sample = Samples::default();
            let mut generation = target - FLUSH_COMMITS;
            let mut step = index;
            loop {
                let query = &queries[step % queries.len()];
                sample.latencies.push(node.read(query, replay, generation)?);
                step += 1;
                let published = done.load(Acquire);
                generation = node.refresh(replay)?;
                if generation == target {
                    break;
                }
                if published {
                    return Err(
                        format!("reader {index} did not observe generation {target}").into(),
                    );
                }
            }
            for query in queries {
                sample.latencies.push(node.read(query, replay, target)?);
            }
            sample.within_window = sample.latencies.len();
            Ok(sample)
        });
        handle.join().map_err(|_| "Stage 7 writer panicked")??;
        reads
    })
}

pub(super) fn run(
    run: &Path,
    origin: Arc<dyn BlobStore>,
    prefix: &str,
    base: &Path,
    all_queries: &[(&str, String)],
    replay: &Replay,
) -> Result<()> {
    let queries: Vec<_> = QUERY_IDS
        .into_iter()
        .map(|id| Ok((id, sql(all_queries, id)?)))
        .collect::<Result<_>>()?;
    let mut output = csv::Writer::from_path(run.join(NODES))?;
    for count in [1, 2, 4] {
        let prefix = format!("{prefix}/multinode-{count}");
        let case = run.join(format!("multinode-{count}"));
        fs::create_dir(&case)?;
        let writer_path = case.join("writer");
        let mut writer = Writer::new(origin.clone(), &prefix, &writer_path, base)?;
        let nodes: Vec<_> = (0..count)
            .map(|index| {
                Node::new(
                    origin.clone(),
                    &prefix,
                    &case.join(format!("reader-{index}")),
                )
            })
            .collect::<Result<_>>()?;

        let start = Instant::now();
        let cold = run_nodes(&nodes, |_, node| {
            let generation = node.refresh(replay)?;
            let latencies = queries
                .iter()
                .map(|query| node.read(query, replay, generation))
                .collect::<Result<Vec<_>>>()?;
            Ok(Samples {
                within_window: latencies.len(),
                latencies,
            })
        })?;
        output.serialize(summarize(
            &nodes,
            "ColdStart",
            start.elapsed().as_secs_f64(),
            cold,
        ))?;

        reset(&nodes);
        let deadline = Instant::now() + WARM_WINDOW;
        let warm = run_nodes(&nodes, |index, node| {
            let mut sample = Samples::default();
            for query in queries.iter().cycle().skip(index) {
                if Instant::now() >= deadline {
                    break;
                }
                sample.latencies.push(node.read(query, replay, 0)?);
                sample.within_window += usize::from(Instant::now() <= deadline);
            }
            Ok(sample)
        })?;
        output.serialize(summarize(&nodes, "Warm", WARM_WINDOW.as_secs_f64(), warm))?;

        reset(&nodes);
        let start = Instant::now();
        let mut live = Vec::new();
        for target in [FLUSH_COMMITS, 2 * FLUSH_COMMITS] {
            live.extend(live_wave(&nodes, &mut writer, replay, &queries, target)?);
        }
        output.serialize(summarize(
            &nodes,
            "LiveCommits",
            start.elapsed().as_secs_f64(),
            live,
        ))?;
        output.flush()?;
        println!("Stage 7 verified {count} independent reader nodes through 16 durable commits");
    }
    Ok(())
}
