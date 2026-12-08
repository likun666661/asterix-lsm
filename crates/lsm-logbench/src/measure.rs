use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use lsm_engine::DictLayout;
use lsm_logbench::corpus::{BATCH_ROWS, Dataset, Row};
use lsm_logbench::search::LogIndex;
use lsm_logbench::workload::{Answer, Mode, queries};
use lsm_logbench::{lsm, sql};
use serde::Serialize;

use crate::{ablation, load_truth};

pub(crate) const BLOCK: &str = "asterix-lsm-BlockFst";
pub(crate) const DIRECT: &str = "asterix-lsm-DirectFst";
pub(crate) const MULTI: &str = "Tantivy-MultiSeg";
const SINGLE: &str = "Tantivy-1Seg";
pub(crate) const PAIRS: usize = 3;

pub fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1e3
}

pub async fn run(work: &Path) -> Result<()> {
    let output = work.join("rust");
    fs::create_dir(&output)?;
    let mut ingest = csv::Writer::from_path(output.join("ingest.csv"))?;
    let mut footprints = csv::Writer::from_path(output.join("footprint.csv"))?;
    let mut ablations = csv::Writer::from_path(output.join("ablation.csv"))?;
    let mut samples = csv::Writer::from_path(output.join("queries.csv"))?;
    for dataset in Dataset::ALL {
        let (corpus, answers) = load_truth(work, dataset)?;
        let path = work.join(dataset.name());
        fs::create_dir(&path)?;
        let mut rows = Vec::with_capacity(corpus.rows);
        dataset.read_csv(&work.join(format!("{}.csv", dataset.name())), |id, row| {
            rows.push((id, row));
            Ok(())
        })?;
        ensure!(rows.len() == corpus.rows, "canonical input count mismatch");
        let (bulk, stream) = rows.split_at(corpus.bulk_rows);
        for (engine, layout) in [
            (BLOCK, DictLayout::BlockFst),
            (DIRECT, DictLayout::DirectFst),
        ] {
            let dir = path.join(engine);
            let timings = ingest_lsm(&dir, dataset, layout, bulk, stream)?;
            if engine == BLOCK {
                for sample in timings {
                    ingest.serialize(sample)?;
                }
                ingest.flush()?;
            }
            ablation::verify(&dir, &corpus, layout)?;
            let footprint = footprint(&dir, dataset, engine, corpus.rows, None, None)?;
            ensure!(
                footprint.index_bytes > 0 && footprint.data_bytes > 0,
                "missing settled PAX or inverted files"
            );
            footprints.serialize(footprint)?;
            eprintln!("{} {engine} settled and verified", dataset.name());
        }

        let multi = path.join(MULTI);
        for sample in ingest_tantivy(&multi, dataset, bulk, stream)? {
            ingest.serialize(sample)?;
        }
        ingest.flush()?;
        drop(rows);
        let index = LogIndex::open(&multi, dataset)?;
        let segments = validate_tantivy(&index, corpus.rows)?;
        ensure!(
            segments > 1,
            "natural merge policy yielded no MultiSeg comparison"
        );
        footprints.serialize(footprint(
            &multi,
            dataset,
            MULTI,
            corpus.rows,
            Some(segments),
            None,
        )?)?;

        let single = path.join(SINGLE);
        copy_snapshot(&multi, &single)?;
        let index = LogIndex::open(&single, dataset)?;
        let started = Instant::now();
        index.force_merge()?;
        let merge_ms = ms(started.elapsed());
        let segments = validate_tantivy(&index, corpus.rows)?;
        footprints.serialize(footprint(
            &single,
            dataset,
            SINGLE,
            corpus.rows,
            Some(segments),
            Some(merge_ms),
        )?)?;
        footprints.flush()?;
        eprintln!("{} Tantivy settled and verified", dataset.name());

        if dataset == Dataset::Bgl {
            ablation::run(
                &path.join(BLOCK),
                &path.join("ablation"),
                &corpus,
                &mut ablations,
            )?;
        }
        for (engine, layout) in [
            (BLOCK, DictLayout::BlockFst),
            (DIRECT, DictLayout::DirectFst),
        ] {
            let db = Arc::new(lsm::open(&path.join(engine), dataset, layout, true)?);
            ensure!(
                lsm::count(&db)? == corpus.rows as u64,
                "{engine} settled row count mismatch"
            );
            measure_lsm(db, dataset, engine, &answers, &mut samples).await?;
        }
        for engine in [MULTI, SINGLE] {
            let index = LogIndex::open(&path.join(engine), dataset)?;
            measure_tantivy(&index, dataset, engine, &answers, &mut samples)?;
        }
        samples.flush()?;
    }
    Ok(())
}

#[derive(Serialize)]
pub(crate) struct Ingest {
    dataset: &'static str,
    engine: &'static str,
    phase: &'static str,
    rows: usize,
    commits: usize,
    online_ms: f64,
    settled_ms: f64,
    online_rows_per_s: f64,
    settled_rows_per_s: f64,
    p50_commit_ms: Option<f64>,
    p99_commit_ms: Option<f64>,
}

struct Phase {
    start: Instant,
    online: Option<Duration>,
    commits: Vec<f64>,
}

impl Phase {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            online: None,
            commits: Vec::new(),
        }
    }

    fn commit(&mut self, operation: impl FnOnce() -> Result<()>) -> Result<()> {
        let started = Instant::now();
        operation()?;
        self.commits.push(ms(started.elapsed()));
        Ok(())
    }

    fn acknowledged(&mut self) {
        self.online = Some(self.start.elapsed());
    }

    fn finish(
        mut self,
        dataset: Dataset,
        engine: &'static str,
        rows: usize,
        stream: bool,
    ) -> Ingest {
        let online = self.online.expect("commit acknowledgement");
        let settled = self.start.elapsed();
        self.commits.sort_by(f64::total_cmp);
        let percentile = |percent: usize| {
            stream.then(|| self.commits[(percent * self.commits.len()).div_ceil(100) - 1])
        };
        Ingest {
            dataset: dataset.name(),
            engine,
            phase: if stream { "streaming" } else { "bulk" },
            rows,
            commits: if stream { self.commits.len() } else { 1 },
            online_ms: ms(online),
            settled_ms: ms(settled),
            online_rows_per_s: rows as f64 / online.as_secs_f64(),
            settled_rows_per_s: rows as f64 / settled.as_secs_f64(),
            p50_commit_ms: percentile(50),
            p99_commit_ms: percentile(99),
        }
    }
}

pub(crate) fn ingest_lsm(
    path: &Path,
    dataset: Dataset,
    layout: DictLayout,
    bulk: &[(usize, Row)],
    stream: &[(usize, Row)],
) -> Result<Vec<Ingest>> {
    let db = lsm::open(path, dataset, layout, false)?;
    let mut phase = Phase::new();
    for (id, row) in bulk {
        lsm::append_one(&db, *id, row)?;
    }
    db.flush()?;
    phase.acknowledged();
    lsm::settle(db)?;
    let mut result = vec![phase.finish(dataset, BLOCK, bulk.len(), false)];
    if !stream.is_empty() {
        let db = lsm::open(path, dataset, layout, true)?;
        ensure!(
            lsm::count(&db)? == bulk.len() as u64,
            "bulk checkpoint row count mismatch"
        );
        let mut phase = Phase::new();
        for batch in stream.as_chunks::<BATCH_ROWS>().0 {
            phase.commit(|| lsm::append(&db, batch))?;
        }
        ensure!(
            phase.commits.len() * BATCH_ROWS == stream.len(),
            "partial streaming batch"
        );
        phase.acknowledged();
        lsm::settle(db)?;
        result.push(phase.finish(dataset, BLOCK, stream.len(), true));
    }
    Ok(result)
}

pub(crate) fn ingest_tantivy(
    path: &Path,
    dataset: Dataset,
    bulk: &[(usize, Row)],
    stream: &[(usize, Row)],
) -> Result<Vec<Ingest>> {
    let index = LogIndex::create(path, dataset)?;
    let mut writer = index.writer()?;
    let mut phase = Phase::new();
    for (_, row) in bulk {
        index.append(&writer, row)?;
    }
    writer.commit()?;
    phase.acknowledged();
    writer.wait_merging_threads()?;
    let mut result = vec![phase.finish(dataset, MULTI, bulk.len(), false)];
    if !stream.is_empty() {
        validate_tantivy(&index, bulk.len())?;
        let mut writer = index.writer()?;
        let mut phase = Phase::new();
        for batch in stream.as_chunks::<BATCH_ROWS>().0 {
            phase.commit(|| {
                for (_, row) in batch {
                    index.append(&writer, row)?;
                }
                writer.commit()?;
                Ok(())
            })?;
        }
        ensure!(
            phase.commits.len() * BATCH_ROWS == stream.len(),
            "partial streaming batch"
        );
        phase.acknowledged();
        writer.wait_merging_threads()?;
        result.push(phase.finish(dataset, MULTI, stream.len(), true));
    }
    Ok(result)
}

pub(crate) fn validate_tantivy(index: &LogIndex, rows: usize) -> Result<usize> {
    let searcher = index.reader()?.searcher();
    ensure!(
        searcher.num_docs() == rows as u64,
        "Tantivy row count mismatch"
    );
    ensure!(
        searcher
            .segment_readers()
            .iter()
            .all(|segment| segment.num_deleted_docs() == 0),
        "append-only Tantivy index has deletes"
    );
    Ok(searcher.segment_readers().len())
}

pub(crate) fn copy_snapshot(source: &Path, dest: &Path) -> Result<()> {
    fs::create_dir(dest)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        ensure!(entry.file_type()?.is_file(), "unexpected snapshot entry");
        fs::copy(entry.path(), dest.join(entry.file_name()))?;
    }
    Ok(())
}

#[derive(Serialize, Default)]
struct Footprint {
    dataset: &'static str,
    engine: &'static str,
    rows: usize,
    components: usize,
    data_bytes: u64,
    index_bytes: u64,
    dictionary_bytes: u64,
    postings_bytes: u64,
    fast_field_bytes: u64,
    bitmap_bytes: u64,
    wal_bytes: u64,
    metadata_other_bytes: u64,
    total_bytes: u64,
    bytes_per_row: f64,
    force_merge_ms: Option<f64>,
}

fn footprint(
    path: &Path,
    dataset: Dataset,
    engine: &'static str,
    rows: usize,
    segments: Option<usize>,
    force_merge_ms: Option<f64>,
) -> Result<Footprint> {
    let mut result = Footprint {
        dataset: dataset.name(),
        engine,
        rows,
        components: segments.unwrap_or_default(),
        force_merge_ms,
        ..Footprint::default()
    };
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let filename = entry.path();
        let size = entry.metadata()?.len();
        result.total_bytes += size;
        match filename.extension().and_then(|ext| ext.to_str()) {
            Some("sst") => {
                let mut file = File::open(filename)?;
                file.seek(SeekFrom::End(-12))?;
                let mut magic = [0; 8];
                file.read_exact(&mut magic)?;
                ensure!(&magic == b"ASTRPX02", "SSTable is not LZ4 PAX v2");
                result.components += 1;
                result.data_bytes += size;
            }
            Some("store") => result.data_bytes += size,
            Some("term") | Some("idx") | Some("pos") | Some("inv") => {
                result.index_bytes += size;
                match filename.extension().and_then(|ext| ext.to_str()) {
                    Some("inv") => {
                        let stats = lsm_engine::inverted::IndexReader::open(&filename)?.stats;
                        result.dictionary_bytes += stats.fst_bytes + stats.dct_bytes;
                        result.postings_bytes += stats.pst_bytes;
                    }
                    Some("term") => result.dictionary_bytes += size,
                    _ => result.postings_bytes += size,
                }
            }
            Some("fast") => result.fast_field_bytes += size,
            Some("bmap") => result.bitmap_bytes += size,
            Some("wal") => result.wal_bytes += size,
            _ => result.metadata_other_bytes += size,
        }
    }
    result.bytes_per_row = result.total_bytes as f64 / rows as f64;
    Ok(result)
}

#[derive(Serialize)]
struct Sample<'a> {
    dataset: &'static str,
    engine: &'static str,
    api: &'static str,
    query: &'static str,
    mode: &'static str,
    pair: usize,
    temperature: &'static str,
    elapsed_ms: f64,
    rows: u64,
    sum: Option<i64>,
    groups_json: &'a str,
}

struct Series<'a> {
    dataset: Dataset,
    engine: &'static str,
    api: &'static str,
    query: &'static str,
    mode: Mode,
    expected: &'a Answer,
}

impl Series<'_> {
    fn record(
        &self,
        output: &mut csv::Writer<File>,
        pair: usize,
        temperature: &'static str,
        elapsed: Duration,
        actual: Answer,
    ) -> Result<()> {
        let sums = self.mode.sum(self.dataset);
        let mut expected = self.expected.clone();
        if !sums {
            expected.total.sum = 0;
        }
        ensure!(
            actual == expected,
            "{} {} {} {} pair {pair} {temperature}: actual {actual:?}, expected {expected:?}",
            self.dataset.name(),
            self.engine,
            self.api,
            self.query
        );
        let groups = if actual.groups.is_empty() {
            String::new()
        } else {
            serde_json::to_string(&actual.groups)?
        };
        output.serialize(Sample {
            dataset: self.dataset.name(),
            engine: self.engine,
            api: self.api,
            query: self.query,
            mode: self.mode.name(self.dataset),
            pair,
            temperature,
            elapsed_ms: ms(elapsed),
            rows: actual.total.rows,
            sum: sums.then_some(actual.total.sum),
            groups_json: &groups,
        })?;
        Ok(())
    }
}

async fn measure_lsm(
    db: Arc<lsm_engine::DB>,
    dataset: Dataset,
    engine: &'static str,
    answers: &BTreeMap<String, Answer>,
    output: &mut csv::Writer<File>,
) -> Result<()> {
    for &query in queries(dataset) {
        for &mode in query.modes() {
            for api in ["direct", "datafusion"] {
                let series = Series {
                    dataset,
                    engine,
                    api,
                    query: query.id,
                    mode,
                    expected: &answers[query.id],
                };
                for pair in 1..=PAIRS {
                    db.clear_block_cache();
                    let context = (api == "datafusion")
                        .then(|| sql::context(Arc::clone(&db), dataset))
                        .transpose()?;
                    for temperature in ["cold", "warm"] {
                        let started = Instant::now();
                        let actual = match &context {
                            Some(context) => sql::aggregate(context, dataset, query, mode).await?,
                            None => lsm::aggregate(&db, dataset, query, mode)?,
                        };
                        series.record(output, pair, temperature, started.elapsed(), actual)?;
                    }
                }
            }
        }
        eprintln!(
            "{} {engine} {} verified via Direct and SQL",
            dataset.name(),
            query.id
        );
    }
    Arc::try_unwrap(db)
        .ok()
        .context("SQL retained the database")?
        .close()?;
    Ok(())
}

fn measure_tantivy(
    index: &LogIndex,
    dataset: Dataset,
    engine: &'static str,
    answers: &BTreeMap<String, Answer>,
    output: &mut csv::Writer<File>,
) -> Result<()> {
    for &query in queries(dataset) {
        for &mode in query.modes() {
            let series = Series {
                dataset,
                engine,
                api: "searcher",
                query: query.id,
                mode,
                expected: &answers[query.id],
            };
            for pair in 1..=PAIRS {
                let reader = index.reader()?;
                for temperature in ["cold", "warm"] {
                    let started = Instant::now();
                    let actual = index.aggregate(&reader, query, mode)?;
                    series.record(output, pair, temperature, started.elapsed(), actual)?;
                }
            }
        }
        eprintln!("{} {engine} {} verified", dataset.name(), query.id);
    }
    Ok(())
}
