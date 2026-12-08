use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use lsm_engine::DictLayout;
use lsm_jsonbench::{BlueskyDataset, BlueskyRow};
use lsm_tantivy_bench::{TantivyIndex, inverted_config};
use serde::Serialize;

use crate::footprint::{self, Footprint};
use crate::{BLOCK, MULTI, Manifest};

const MICROBATCH: usize = 1_000;
const SINGLE_OPS: usize = 250;

pub(crate) fn run(input: &Path, work: &Path, output: &Path, manifest: &Manifest) -> Result<()> {
    fs::create_dir(work)?;
    let churn = load_churn(input, manifest)?;
    let mut results = Vec::new();

    let lsm = work.join(BLOCK);
    let lsm_single = work.join("lsm-single-op");
    let native = lsm_native(input, &lsm, DictLayout::BlockFst, manifest)?;
    results.push(native.row(BLOCK, footprint::lsm(&lsm, BLOCK, DictLayout::BlockFst)?));
    copy_database(&lsm, &lsm_single)?;
    for (path, rows, batch_size) in [
        (&lsm, churn.as_slice(), MICROBATCH),
        (&lsm_single, &churn[..SINGLE_OPS], 1),
    ] {
        let measurement = lsm_churn(path, rows, batch_size, DictLayout::BlockFst)?;
        results.push(measurement.row(BLOCK, footprint::lsm(path, BLOCK, DictLayout::BlockFst)?));
    }

    let tantivy = work.join(MULTI);
    let tantivy_single = work.join("tantivy-single-op");
    let native = tantivy_native(input, &tantivy, manifest)?;
    results.push(native.row(MULTI, footprint::tantivy(&tantivy, MULTI)?));
    copy_database(&tantivy, &tantivy_single)?;
    for (path, rows, batch_size) in [
        (&tantivy, churn.as_slice(), MICROBATCH),
        (&tantivy_single, &churn[..SINGLE_OPS], 1),
    ] {
        let measurement = tantivy_churn(path, rows, batch_size)?;
        results.push(measurement.row(MULTI, footprint::tantivy(path, MULTI)?));
    }

    for row in &results {
        eprintln!(
            "{} {}: {:.2} ms, {} components",
            row.engine, row.phase, row.total_ms, row.components
        );
    }
    let mut csv = csv::Writer::from_path(output.join("stage4-tantivy-ingest.csv"))?;
    for row in results {
        csv.serialize(row)?;
    }
    csv.flush()?;
    Ok(())
}

pub(crate) fn build_lsm_direct(input: &Path, path: &Path, manifest: &Manifest) -> Result<()> {
    let churn = load_churn(input, manifest)?;
    lsm_native(input, path, DictLayout::DirectFst, manifest)?;
    lsm_churn(path, &churn, MICROBATCH, DictLayout::DirectFst)?;
    Ok(())
}

fn load_churn(input: &Path, manifest: &Manifest) -> Result<Vec<BlueskyRow>> {
    let rows = csv::Reader::from_path(input.join("churn.csv"))?
        .deserialize::<BlueskyRow>()
        .collect::<csv::Result<Vec<_>>>()?;
    let edits = rows.iter().filter(|row| row.operation == "update").count();
    let deletes = rows.iter().filter(|row| row.operation == "delete").count();
    ensure!(
        edits == manifest.historical_edits
            && deletes == manifest.historical_deletes
            && rows.len() == edits + deletes,
        "unexpected churn workload"
    );
    Ok(rows)
}

fn lsm_native(
    input: &Path,
    path: &Path,
    layout: DictLayout,
    manifest: &Manifest,
) -> Result<Measurement> {
    fs::create_dir(path)?;
    let mut dataset =
        BlueskyDataset::open_with_inverted(path, false, Some(inverted_config(layout)))?;
    let mut measure = replay_native(input, "asterix-lsm", manifest, |row| {
        Ok(dataset.apply(&row)?)
    })?;
    measure.finish(|| {
        dataset.checkpoint()?;
        dataset.close()?;
        Ok(())
    })?;
    let dataset = BlueskyDataset::open_with_inverted(path, false, Some(inverted_config(layout)))?;
    let mut live = 0;
    dataset.visit_rows(|_| {
        live += 1;
        Ok(())
    })?;
    dataset.close()?;
    ensure!(
        live == manifest.native_live,
        "asterix-lsm native live count was {live}"
    );
    Ok(measure)
}

fn tantivy_native(input: &Path, path: &Path, manifest: &Manifest) -> Result<Measurement> {
    let index = TantivyIndex::create(path)?;
    let mut writer = index.writer()?;
    let mut live = HashSet::with_capacity(manifest.native_live);
    let mut measure = replay_native(input, MULTI, manifest, |row| {
        let is_live = live.contains(&row.pk);
        index.apply(&writer, &row, is_live)?;
        if row.operation == "delete" {
            live.remove(&row.pk);
        } else if !is_live {
            live.insert(row.pk);
        }
        Ok(())
    })?;
    measure.finish(|| {
        writer.commit()?;
        writer.wait_merging_threads()?;
        Ok(())
    })?;
    let docs = index.reader()?.searcher().num_docs();
    ensure!(
        docs == manifest.native_live as u64 && live.len() == manifest.native_live,
        "Tantivy native live count was {docs}"
    );
    Ok(measure)
}

fn replay_native(
    input: &Path,
    engine: &str,
    manifest: &Manifest,
    mut apply: impl FnMut(BlueskyRow) -> Result<()>,
) -> Result<Measurement> {
    let mut native = csv::Reader::from_path(input.join("native.csv"))?;
    let started = Instant::now();
    let mut operations = 0;
    for row in native.deserialize() {
        apply(row?)?;
        operations += 1;
        if operations % 250_000 == 0 {
            eprintln!("{engine} native replay {operations}/{}", manifest.events);
        }
    }
    ensure!(
        operations == manifest.events,
        "{engine} replayed {operations} native rows"
    );
    Ok(Measurement {
        operations,
        batch_size: operations,
        elapsed: started.elapsed(),
        drain: Duration::ZERO,
        samples: Vec::new(),
        deletes: None,
    })
}

fn lsm_churn(
    path: &Path,
    rows: &[BlueskyRow],
    batch_size: usize,
    layout: DictLayout,
) -> Result<Measurement> {
    let mut dataset =
        BlueskyDataset::open_with_inverted(path, true, Some(inverted_config(layout)))?;
    let mut measure = replay_churn(rows, batch_size, |batch| {
        if let [row] = batch {
            dataset.apply(row)?;
        } else {
            dataset.apply_batch(batch)?;
        }
        Ok(())
    })?;
    measure.finish(|| {
        dataset.checkpoint()?;
        dataset.close()?;
        Ok(())
    })?;
    Ok(measure)
}

fn tantivy_churn(path: &Path, rows: &[BlueskyRow], batch_size: usize) -> Result<Measurement> {
    let index = TantivyIndex::open(path)?;
    let mut writer = index.writer()?;
    let mut measure = replay_churn(rows, batch_size, |batch| {
        for row in batch {
            index.apply(&writer, row, false)?;
        }
        writer.commit()?;
        Ok(())
    })?;
    measure.finish(|| Ok(writer.wait_merging_threads()?))?;
    Ok(measure)
}

fn replay_churn(
    rows: &[BlueskyRow],
    batch_size: usize,
    mut apply: impl FnMut(&[BlueskyRow]) -> Result<()>,
) -> Result<Measurement> {
    let mut samples = Vec::with_capacity(rows.len().div_ceil(batch_size));
    let started = Instant::now();
    for batch in rows.chunks(batch_size) {
        let start = Instant::now();
        apply(batch)?;
        samples.push(start.elapsed());
    }
    let elapsed = started.elapsed();
    samples.sort_unstable();
    Ok(Measurement {
        operations: rows.len(),
        batch_size,
        elapsed,
        drain: Duration::ZERO,
        samples,
        deletes: Some(rows.iter().filter(|row| row.operation == "delete").count()),
    })
}

pub(crate) fn copy_database(source: &Path, destination: &Path) -> std::io::Result<()> {
    fs::create_dir(destination)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_database(&entry.path(), &target)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

struct Measurement {
    operations: usize,
    batch_size: usize,
    elapsed: Duration,
    drain: Duration,
    samples: Vec<Duration>,
    deletes: Option<usize>,
}

impl Measurement {
    fn finish(&mut self, settle: impl FnOnce() -> Result<()>) -> Result<()> {
        let start = Instant::now();
        settle()?;
        self.drain = start.elapsed();
        Ok(())
    }

    fn row(&self, engine: &'static str, size: Footprint) -> IngestRow {
        let native = self.samples.is_empty();
        let total = self.elapsed + self.drain;
        let percentile = |p: usize| {
            (!native).then(|| ms(self.samples[(self.samples.len() * p).div_ceil(100) - 1]))
        };
        IngestRow {
            engine,
            phase: if native {
                "native"
            } else if self.batch_size == 1 {
                "single-op"
            } else {
                "microbatch"
            },
            operations: self.operations,
            deletes: self.deletes,
            ops_per_commit: self.batch_size,
            commits: self.samples.len().max(1),
            ingest_ms: ms(self.elapsed),
            commit_merge_ms: ms(self.drain),
            total_ms: ms(total),
            events_per_sec: self.operations as f64 / total.as_secs_f64(),
            online_ops_per_sec: (!native)
                .then(|| self.operations as f64 / self.elapsed.as_secs_f64()),
            p50_ms: percentile(50),
            p99_ms: percentile(99),
            components: size.components,
            total_bytes: size.total_bytes,
            inverted_only_bytes: size.inverted_only_bytes,
            docstore_bytes: size.sst_bytes + size.store_bytes,
            bitmap_bytes: size.bitmap_bytes,
            del_bytes: size.del_bytes,
        }
    }
}

#[derive(Serialize)]
struct IngestRow {
    engine: &'static str,
    phase: &'static str,
    operations: usize,
    deletes: Option<usize>,
    ops_per_commit: usize,
    commits: usize,
    ingest_ms: f64,
    commit_merge_ms: f64,
    total_ms: f64,
    events_per_sec: f64,
    online_ops_per_sec: Option<f64>,
    p50_ms: Option<f64>,
    p99_ms: Option<f64>,
    components: usize,
    total_bytes: u64,
    inverted_only_bytes: u64,
    docstore_bytes: u64,
    bitmap_bytes: u64,
    del_bytes: u64,
}

pub(crate) fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}
