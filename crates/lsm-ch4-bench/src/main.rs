mod report;
mod workload;

use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use clap::Parser;
use datafusion::arrow::array::StringArray;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{SessionConfig, SessionContext};
use lsm_engine::{BitmapConcurrencyMode, LookupStats};
use lsm_table::{
    AsterixTableProvider, Bounds, Dataset, DatasetConfig, MaintenanceStrategy, Navigation,
    RepairMode, ValidationMode,
};

use report::{Cell, Report};
use workload::{DAY, Distribution, YEAR, config, initial, operations};

type BenchResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Parser)]
#[command(about = "Run and cross-check the Stage 2 Chapter 4 benchmark suite")]
struct Args {
    #[arg(long, default_value_t = 100_000, value_parser = clap::value_parser!(u32).range(10_000..=2_000_000))]
    records: u32,
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..=15))]
    repetitions: u32,
    #[arg(long, default_value_t = 550, value_parser = clap::value_parser!(u32).range(500..=1024))]
    payload_bytes: u32,
    #[arg(long, default_value_t = 4622)]
    seed: u64,
    #[arg(long, default_value = "docs")]
    output: PathBuf,
}

#[tokio::main(worker_threads = 4)]
async fn main() -> BenchResult {
    let args = Args::parse();
    let started = Instant::now();
    let scratch = tempfile::tempdir()?;
    let mut report = Report::new(&args);
    eprintln!("2.1 Navigation / selectivity");
    navigation(&args, scratch.path(), &mut report)?;
    eprintln!("2.2 Upsert ingestion");
    ingestion(&args, scratch.path(), &mut report)?;
    eprintln!("2.3 Range filter pruning");
    pruning(&args, scratch.path(), &mut report)?;
    eprintln!("2.4a Compaction concurrency");
    concurrency(&args, scratch.path(), &mut report)?;
    eprintln!("2.4b DataFusion SQL");
    sql(&args, scratch.path(), &mut report).await?;
    report.finish(started.elapsed())?;
    scratch.close()?;
    Ok(())
}

fn setup(path: &Path, config: DatasetConfig, args: &Args) -> BenchResult<Dataset> {
    let dataset = Dataset::open(path, config)?;
    for row in initial(args, 0..i64::from(args.records)) {
        dataset.upsert(&row)?;
    }
    dataset.checkpoint()?;
    Ok(dataset)
}

fn navigation(args: &Args, scratch: &Path, report: &mut Report) -> BenchResult {
    let folder = scratch.join("navigation");
    let mut config = config(MaintenanceStrategy::Eager);
    if args.records < 70_000 {
        config.primary.memtable_bytes = 512 << 10;
        config.primary.compaction.l1_base_size = 2 << 20;
        config.primary.compaction.target_sstable_size = 768 << 10;
    }
    let dataset = setup(&folder, config.clone(), args)?;
    let layout = dataset.metrics().primary;
    report.navigation_layout = format!("{:?}", layout.level_files);
    assert!(
        layout
            .level_files
            .iter()
            .filter(|&&files| files > 0)
            .count()
            >= 2
    );
    let all = dataset.full_scan()?;
    for selectivity_bps in [1, 10, 100, 500, 1000, 2000, 5000, 7000, 9000, 10_000] {
        let count = i64::from(args.records) * selectivity_bps / 10_000;
        let bounds = Bounds::closed(0, count - 1);
        let expected: Vec<_> = all
            .iter()
            .filter(|row| bounds.contains(row.user_id))
            .cloned()
            .collect();
        assert_eq!(expected.len() as i64, count);
        for (path, navigation) in [
            ("naive-sorted", Some(Navigation::NaiveSorted)),
            ("batched", Some(Navigation::Batched)),
            ("batched-stateful", Some(Navigation::BatchedStateful)),
            ("full-scan", None),
        ] {
            let mut samples = Vec::new();
            for _ in 0..args.repetitions {
                dataset.clear_block_caches();
                let before = dataset.metrics();
                let started = Instant::now();
                let (rows, stats) = if let Some(navigation) = navigation {
                    let (rows, stats) =
                        dataset.query_users(bounds, navigation, ValidationMode::Direct)?;
                    (rows, stats.primary)
                } else {
                    let rows = dataset
                        .full_scan()?
                        .into_iter()
                        .filter(|row| bounds.contains(row.user_id))
                        .collect();
                    (rows, LookupStats::default())
                };
                let elapsed = started.elapsed();
                assert_eq!(rows, expected);
                let after = dataset.metrics();
                let reads = after.primary.block_reads - before.primary.block_reads;
                let index_reads = after.secondary.block_reads - before.secondary.block_reads;
                if navigation.is_some() {
                    assert_eq!(stats.keys_found, rows.len() as u64);
                    assert_eq!(reads, stats.blocks_fetched);
                    assert_eq!(stats.cache_misses, stats.blocks_fetched);
                    assert!(stats.bloom_positives <= stats.bloom_checks);
                }
                samples.push((elapsed, reads, index_reads, stats));
            }
            samples.sort_unstable_by_key(|sample| sample.0);
            let (elapsed, reads, index_reads, stats) = samples[samples.len() / 2];
            report.navigation.push(vec![
                Cell::float(selectivity_bps as f64 / 100.0),
                path.into(),
                count.into(),
                Cell::ms(elapsed),
                reads.into(),
                index_reads.into(),
                stats.bloom_checks.into(),
                stats.bloom_positives.into(),
                stats.cache_hits.into(),
                stats.cache_misses.into(),
            ]);
        }
    }
    Ok(())
}

fn ingestion(args: &Args, scratch: &Path, report: &mut Report) -> BenchResult {
    for (name, strategy, repair) in [
        ("eager", MaintenanceStrategy::Eager, RepairMode::None),
        (
            "validation",
            MaintenanceStrategy::Validation,
            RepairMode::None,
        ),
        (
            "validation-merge",
            MaintenanceStrategy::Validation,
            RepairMode::Merge,
        ),
        (
            "validation-standalone",
            MaintenanceStrategy::Validation,
            RepairMode::Standalone,
        ),
        (
            "mutable-bitmap",
            MaintenanceStrategy::MutableBitmap,
            RepairMode::None,
        ),
    ] {
        for (updates, distribution) in [
            (0, Distribution::Uniform),
            (50, Distribution::Uniform),
            (50, Distribution::Zipf),
        ] {
            let folder = tempfile::tempdir_in(scratch)?;
            let mut config = config(strategy);
            config.repair = repair;
            let dataset = setup(folder.path(), config, args)?;
            let stream = operations(args, args.records / 2, updates, distribution);
            let write_count = stream.len();
            let before = dataset.metrics();
            let started = Instant::now();
            for row in &stream {
                dataset.upsert(row)?;
            }
            dataset.checkpoint()?;
            let elapsed = started.elapsed();
            let after = dataset.metrics();
            let expected = workload::model(args, stream);
            assert!(dataset.full_scan()?.into_iter().eq(expected.into_values()));
            let primary_reads = after.primary.block_reads - before.primary.block_reads;
            let pki_reads = after.pki.block_reads - before.pki.block_reads;
            if strategy == MaintenanceStrategy::MutableBitmap {
                assert_eq!(primary_reads, 0);
            }
            if strategy == MaintenanceStrategy::Validation && repair == RepairMode::None {
                assert_eq!((primary_reads, pki_reads), (0, 0));
            }
            report.ingestion.push(vec![
                name.into(),
                updates.into(),
                distribution.name().into(),
                write_count.into(),
                Cell::ms(elapsed),
                Cell::float(write_count as f64 / elapsed.as_secs_f64()),
                primary_reads.into(),
                pki_reads.into(),
                Cell::ms(after.repair_time - before.repair_time),
                (after.merge_rejected - before.merge_rejected).into(),
            ]);
        }
    }
    Ok(())
}

fn pruning(args: &Args, scratch: &Path, report: &mut Report) -> BenchResult {
    let stream = operations(args, args.records, 50, Distribution::Uniform);
    let expected = workload::model(args, stream.iter().cloned());
    for (name, strategy) in [
        ("eager", MaintenanceStrategy::Eager),
        ("validation", MaintenanceStrategy::Validation),
        ("mutable-bitmap", MaintenanceStrategy::MutableBitmap),
    ] {
        let folder = tempfile::tempdir_in(scratch)?;
        let mut config = config(strategy);
        config.primary.compaction.l1_base_size = 34 << 20;
        config.primary.compaction.l0_compaction_trigger = 7;
        let dataset = setup(folder.path(), config.clone(), args)?;
        for row in &stream {
            dataset.upsert(row)?;
        }
        dataset.checkpoint()?;
        for days in [1, 7, 30, 90, 180] {
            for (direction, bounds) in [
                (
                    "old",
                    Bounds {
                        min: None,
                        max: Some(days * DAY - 1),
                    },
                ),
                (
                    "recent",
                    Bounds {
                        min: Some(YEAR - days * DAY + 1),
                        max: None,
                    },
                ),
            ] {
                let mut timings = Vec::new();
                for _ in 0..args.repetitions {
                    dataset.clear_block_caches();
                    let started = Instant::now();
                    let (rows, stats) = dataset.range_scan(bounds)?;
                    timings.push((started.elapsed(), stats, rows.len()));
                    assert!(
                        rows.into_iter().eq(expected
                            .values()
                            .filter(|row| bounds.contains(row.created_ts))
                            .cloned())
                    );
                    assert_eq!(
                        stats.components_total,
                        stats.components_pruned + stats.components_scanned
                    );
                    assert!(stats.entries_bitmap_skipped <= stats.entries_scanned);
                }
                timings.sort_unstable_by_key(|sample| sample.0);
                let (elapsed, stats, rows) = timings[timings.len() / 2];
                report.pruning.push(vec![
                    name.into(),
                    direction.into(),
                    days.into(),
                    rows.into(),
                    Cell::ms(elapsed),
                    stats.components_total.into(),
                    stats.components_pruned.into(),
                    stats.components_scanned.into(),
                    stats.entries_scanned.into(),
                    stats.entries_bitmap_skipped.into(),
                    stats.blocks_read.into(),
                ]);
            }
        }
    }
    Ok(())
}

fn concurrency(args: &Args, scratch: &Path, report: &mut Report) -> BenchResult {
    for (name, strategy, mode) in [
        (
            "baseline",
            MaintenanceStrategy::Validation,
            BitmapConcurrencyMode::SideFile,
        ),
        (
            "side-file",
            MaintenanceStrategy::MutableBitmap,
            BitmapConcurrencyMode::SideFile,
        ),
        (
            "lock",
            MaintenanceStrategy::MutableBitmap,
            BitmapConcurrencyMode::Lock,
        ),
    ] {
        for updates in [0, 25, 50] {
            let folder = tempfile::tempdir_in(scratch)?;
            let mut config = config(strategy);
            config.bitmap_concurrency = mode;
            config.primary.compaction.l0_compaction_trigger = 2;
            drop(setup(folder.path(), config.clone(), args)?);
            config.primary.bg_io_bandwidth_mb_per_sec = Some(75.0);
            let dataset = Dataset::open(folder.path(), config)?;
            let writes = operations(args, args.records / 2, updates, Distribution::Uniform);
            let write_count = writes.len();
            let before = dataset.metrics();
            let start = Barrier::new(5);
            let started = thread::scope(|scope| -> BenchResult<Instant> {
                let mut workers = Vec::new();
                for worker in 0..4 {
                    let (dataset, start, writes) = (&dataset, &start, &writes);
                    workers.push(scope.spawn(move || -> BenchResult {
                        start.wait();
                        for row in writes.iter().filter(|row| row.id % 4 == worker) {
                            dataset.upsert(row)?;
                        }
                        Ok(())
                    }));
                }
                let started = Instant::now();
                start.wait();
                for worker in workers {
                    worker.join().map_err(|_| "writer panicked")??;
                }
                Ok(started)
            })?;
            let elapsed = started.elapsed();
            dataset.checkpoint()?;
            let after = dataset.metrics();
            assert!(after.primary.compactions > before.primary.compactions);
            let expected = workload::model(args, writes);
            assert!(
                dataset
                    .range_scan(Bounds::ALL)?
                    .0
                    .into_iter()
                    .eq(expected.into_values())
            );
            report.concurrency.push(vec![
                name.into(),
                updates.into(),
                write_count.into(),
                Cell::ms(elapsed),
                Cell::float(write_count as f64 / elapsed.as_secs_f64()),
                (after.primary.compactions - before.primary.compactions).into(),
                Cell::ms(after.primary.compaction_time - before.primary.compaction_time),
                (after.bitmap.mutations - before.bitmap.mutations).into(),
                (after.bitmap.side_mutations - before.bitmap.side_mutations).into(),
                (after.bitmap.side_transfers - before.bitmap.side_transfers).into(),
                (after.bitmap.lock_waits - before.bitmap.lock_waits).into(),
            ]);
        }
    }
    Ok(())
}

async fn sql(args: &Args, scratch: &Path, report: &mut Report) -> BenchResult {
    let folder = scratch.join("sql");
    let config = config(MaintenanceStrategy::MutableBitmap);
    let dataset = setup(&folder, config.clone(), args)?;
    for row in operations(args, args.records / 2, 50, Distribution::Uniform) {
        dataset.upsert(&row)?;
    }
    dataset.checkpoint()?;
    let dataset = Arc::new(dataset);
    for (name, query, operator) in [
        (
            "user-payload",
            format!(
                "SELECT COUNT(*), AVG(LENGTH(payload)) FROM tweets WHERE user_id BETWEEN 0 AND {}",
                args.records / 100 - 1
            ),
            "AsterixSecondaryIndexExec",
        ),
        (
            "time-payload",
            format!(
                "SELECT COUNT(*), AVG(LENGTH(payload)) FROM tweets WHERE created_ts < {}",
                7 * DAY
            ),
            "AsterixRangeFilterScanExec",
        ),
        (
            "index-only",
            format!(
                "SELECT COUNT(id) FROM tweets WHERE user_id BETWEEN 0 AND {}",
                args.records / 100 - 1
            ),
            "AsterixSecondaryIndexExec",
        ),
    ] {
        let mut expected: Option<Vec<RecordBatch>> = None;
        let mut baseline = None;
        for optimized in [false, true] {
            let mut times = Vec::new();
            for repetition in 0..args.repetitions {
                dataset.clear_block_caches();
                let before = dataset.metrics();
                let context =
                    SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
                let provider = AsterixTableProvider::new(Arc::clone(&dataset));
                let provider = if optimized {
                    provider
                } else {
                    provider.with_full_scan()
                };
                context.register_table("tweets", Arc::new(provider))?;
                let started = Instant::now();
                let actual = context.sql(&query).await?.collect().await?;
                let elapsed = started.elapsed();
                if let Some(expected) = &expected {
                    assert_eq!(actual, *expected, "{query}");
                } else {
                    expected = Some(actual.clone());
                }
                let after = dataset.metrics();
                times.push((
                    elapsed,
                    after.primary.block_reads - before.primary.block_reads,
                    after.pki.block_reads - before.pki.block_reads,
                    after.secondary.block_reads - before.secondary.block_reads,
                ));
                if repetition == 0 {
                    let explain = context
                        .sql(&format!("EXPLAIN {query}"))
                        .await?
                        .collect()
                        .await?;
                    let mut actual_plan = None;
                    for batch in explain {
                        let kind = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or("unexpected EXPLAIN kind")?;
                        let nodes = batch
                            .column(1)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or("unexpected EXPLAIN plan")?;
                        for row in 0..batch.num_rows() {
                            if kind.value(row) == "physical_plan" {
                                actual_plan = Some(nodes.value(row).to_owned());
                            }
                        }
                    }
                    let actual_plan = actual_plan.ok_or("missing physical EXPLAIN")?;
                    assert!(
                        actual_plan.contains(if optimized {
                            operator
                        } else {
                            "AsterixFullScanExec"
                        }),
                        "{actual_plan}"
                    );
                    if optimized && name == "index-only" {
                        assert!(actual_plan.contains("index_only=true"));
                        assert_eq!(times[0].1, 0);
                    }
                    report.explains.push((
                        format!("{name} / {}", if optimized { "optimized" } else { "full" }),
                        query.clone(),
                        actual_plan,
                    ));
                }
            }
            times.sort_unstable_by_key(|sample| sample.0);
            let (elapsed, primary, pki, secondary) = times[times.len() / 2];
            let baseline = *baseline.get_or_insert(elapsed);
            report.sql.push(vec![
                name.into(),
                if optimized {
                    operator.into()
                } else {
                    "AsterixFullScanExec".into()
                },
                Cell::ms(elapsed),
                Cell::float(speedup(baseline, elapsed)),
                primary.into(),
                pki.into(),
                secondary.into(),
            ]);
        }
    }
    Ok(())
}

fn speedup(baseline: Duration, current: Duration) -> f64 {
    baseline.as_secs_f64() / current.as_secs_f64()
}
