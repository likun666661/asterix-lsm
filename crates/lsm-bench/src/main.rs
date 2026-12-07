use std::error::Error;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::{Parser, ValueEnum};
use lsm_engine::{CompactionConfig, CompactionSelection, DB, EngineConfig, FlowControlPolicy};
use rand::{Rng, SeedableRng, rngs::SmallRng};

mod report;
mod stats;
mod workload;

type BenchError = Box<dyn Error + Send + Sync>;
type BenchResult<T> = Result<T, BenchError>;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Profile {
    Quick,
    Full,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum DistributionKind {
    Uniform,
    Zipf,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Scenario {
    All,
    Steady,
    Burst,
    Mixed,
    MixedBurst,
}

impl Scenario {
    fn name(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Steady => "steady",
            Self::Burst => "burst",
            Self::Mixed => "mixed",
            Self::MixedBurst => "mixed-burst",
        }
    }

    fn mixed(self) -> bool {
        matches!(self, Self::Mixed | Self::MixedBurst)
    }

    fn burst(self) -> bool {
        matches!(self, Self::Burst | Self::MixedBurst)
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Selection {
    RoundRobin,
    MinOverlap,
}

#[derive(Parser)]
#[command(about = "Two-phase partitioned LSM write-stability benchmark")]
struct Args {
    #[arg(long, value_enum, default_value = "quick")]
    profile: Profile,
    /// All runs steady and burst loads, both with and without concurrent readers.
    #[arg(long, value_enum, default_value = "all")]
    workload: Scenario,
    #[arg(long, value_enum, default_value = "uniform")]
    distribution: DistributionKind,
    #[arg(long, default_value_t = 1.15)]
    zipf_exponent: f64,
    #[arg(long)]
    records: Option<u64>,
    #[arg(long, default_value_t = 1024)]
    value_bytes: usize,
    #[arg(long, default_value_t = 2)]
    writers: usize,
    #[arg(long, default_value_t = 2)]
    readers: usize,
    #[arg(long, default_value_t = 50)]
    scan_keys: u64,
    #[arg(long, default_value_t = 0.10)]
    scan_fraction: f64,
    #[arg(long, default_value_t = 42)]
    seed: u64,
    #[arg(long)]
    warmup_secs: Option<u64>,
    #[arg(long)]
    closed_secs: Option<u64>,
    #[arg(long)]
    open_secs: Option<u64>,
    #[arg(long, default_value_t = 0.95)]
    utilization: f64,
    #[arg(long, default_value_t = 6)]
    normal_secs: u64,
    #[arg(long, default_value_t = 2)]
    burst_secs: u64,
    /// Ratio between high and normal offered arrival rates, at the same mean.
    #[arg(long, default_value_t = 4.0)]
    burst_ratio: f64,
    #[arg(long)]
    memtable_kib: Option<usize>,
    #[arg(long)]
    sstable_kib: Option<usize>,
    #[arg(long)]
    l1_mib: Option<u64>,
    #[arg(long, default_value_t = 3)]
    l0_trigger: usize,
    #[arg(long, default_value_t = 5)]
    l0_slowdown: usize,
    #[arg(long, default_value_t = 8)]
    l0_stop: usize,
    #[arg(long, default_value_t = 3)]
    immutable: usize,
    #[arg(long, default_value_t = 1)]
    compaction_threads: usize,
    #[arg(long, value_enum, default_value = "min-overlap")]
    selection: Selection,
    /// Decimal MB/s shared by flush and compaction output.
    #[arg(long)]
    io_mb_per_sec: Option<f64>,
    #[arg(long, default_value_t = 16)]
    sync_mib: usize,
    #[arg(long, default_value_t = 32)]
    cache_mib: usize,
    /// Include a data sync in every write's latency.
    #[arg(long)]
    sync_wal: bool,
    /// Also use strict oldest-batch compaction during open-system runs.
    #[arg(long)]
    strict_running: bool,
    /// Parent directory for automatically cleaned database copies.
    #[arg(long)]
    scratch_dir: Option<PathBuf>,
    #[arg(long, default_value = "bench-data/timeseries.csv")]
    csv: PathBuf,
    #[arg(long, default_value = "bench-data/report.md")]
    report: PathBuf,
}

struct Settings {
    engine: EngineConfig,
    workload: workload::Workload,
    warmup: Duration,
    closed: Duration,
    open_secs: u64,
    burst: workload::Burst,
}

impl Args {
    fn settings(&self) -> BenchResult<Settings> {
        let (records, warmup, closed, open, memtable, sstable, l1, bandwidth) = match self.profile {
            Profile::Quick => (16_000, 8, 24, 24, 256, 512, 2, 8.0),
            Profile::Full => (262_144, 60, 180, 180, 2048, 4096, 24, 32.0),
        };
        let records = self.records.unwrap_or(records);
        let warmup = self.warmup_secs.unwrap_or(warmup);
        let closed = self.closed_secs.unwrap_or(closed);
        let open_secs = self.open_secs.unwrap_or(open);
        if !(1..=1 << 53).contains(&records)
            || self.value_bytes > (64 << 20) - 25
            || self.writers == 0
            || self.readers == 0
            || self.scan_keys == 0
            || !(0.0..=1.0).contains(&self.scan_fraction)
            || !self.zipf_exponent.is_finite()
            || self.zipf_exponent <= 0.0
            || !(0.0 < self.utilization && self.utilization <= 1.0)
            || !self.burst_ratio.is_finite()
            || !(1.0..=100.0).contains(&self.burst_ratio)
            || self.normal_secs == 0
            || self.burst_secs == 0
            || !(1..=86_400).contains(&closed)
            || !(1..=86_400).contains(&open_secs)
            || warmup > 86_400
            || self.csv == self.report
        {
            return Err("invalid workload parameters or duplicate output paths".into());
        }
        let mut value = vec![0; self.value_bytes];
        SmallRng::seed_from_u64(self.seed).fill(value.as_mut_slice());
        let engine = EngineConfig {
            memtable_bytes: scaled(self.memtable_kib.unwrap_or(memtable), 1024)?,
            max_imm_memtables: self.immutable,
            block_cache_bytes: scaled(self.cache_mib, 1 << 20)?,
            bg_io_bandwidth_mb_per_sec: Some(self.io_mb_per_sec.unwrap_or(bandwidth)),
            periodic_sync_bytes: scaled(self.sync_mib, 1 << 20)?,
            sync_wal: self.sync_wal,
            compaction: CompactionConfig {
                levels: 6,
                level_size_multiplier: 4,
                l0_compaction_trigger: self.l0_trigger,
                l0_slowdown_trigger: self.l0_slowdown,
                l0_stop_writes_trigger: self.l0_stop,
                l1_base_size: self
                    .l1_mib
                    .unwrap_or(l1)
                    .checked_mul(1 << 20)
                    .ok_or("L1 size overflow")?,
                target_sstable_size: scaled(self.sstable_kib.unwrap_or(sstable), 1024)?,
                max_compaction_threads: self.compaction_threads,
                selection: match self.selection {
                    Selection::RoundRobin => CompactionSelection::RoundRobin,
                    Selection::MinOverlap => CompactionSelection::MinOverlap,
                },
                ..CompactionConfig::default()
            },
            ..EngineConfig::default()
        };
        let workload = workload::Workload {
            records,
            value,
            distribution: self.distribution,
            zipf_exponent: self.zipf_exponent,
            writers: self.writers,
            readers: self.readers,
            scan_keys: self.scan_keys,
            scan_fraction: self.scan_fraction,
            seed: self.seed,
        };
        Ok(Settings {
            engine,
            workload,
            warmup: Duration::from_secs(warmup),
            closed: Duration::from_secs(closed),
            open_secs,
            burst: workload::Burst {
                normal: self.normal_secs,
                high: self.burst_secs,
                ratio: self.burst_ratio,
            },
        })
    }
}

fn scaled(amount: usize, unit: usize) -> BenchResult<usize> {
    amount
        .checked_mul(unit)
        .ok_or_else(|| "configured byte size overflows usize".into())
}

fn output(path: &Path) -> BenchResult<BufWriter<File>> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)?;
    }
    Ok(BufWriter::new(File::create(path)?))
}

fn open_copy(seed: &Path, dest: &Path, config: EngineConfig) -> BenchResult<DB> {
    fs::create_dir(dest)?;
    for entry in fs::read_dir(seed)? {
        let entry = entry?;
        fs::copy(entry.path(), dest.join(entry.file_name()))?;
    }
    Ok(DB::open(dest, config)?)
}

fn main() -> BenchResult<()> {
    let args = Args::parse();
    let settings = args.settings()?;
    let mut temp = tempfile::Builder::new();
    temp.prefix("asterix-lsm-").suffix(".bench-data");
    let scratch = match &args.scratch_dir {
        Some(dir) => temp.tempdir_in(dir)?,
        None => temp.tempdir()?,
    };
    let seeddir = scratch.path().join("seed");
    let seed = DB::open(&seeddir, settings.engine.clone())?;
    eprintln!(
        "Preloading {} keys of {} value bytes",
        settings.workload.records,
        settings.workload.value.len()
    );
    for key in 0..settings.workload.records {
        seed.put(&key.to_be_bytes(), &settings.workload.value)?;
    }
    seed.flush()?;
    seed.wait_for_compaction()?;
    let seed_levels = seed.metrics().level_files;
    seed.close()?;

    let mut csv = output(&args.csv)?;
    stats::csv_header(&mut csv)?;
    let mut calibrations = Vec::new();
    for strict in [false, true] {
        let mut config = settings.engine.clone();
        config.compaction.strict_l0_merge_count = strict;
        let name = if strict {
            "closed-strict"
        } else {
            "closed-elastic"
        };
        eprintln!("Running {name}");
        let path = scratch.path().join(name);
        let db = open_copy(&seeddir, &path, config)?;
        let result = workload::closed(
            &db,
            &settings.workload,
            settings.warmup,
            settings.closed,
            strict,
        )?;
        eprintln!(
            "{name}: {:.1} ops/s, L0 batch {:.2}",
            result.ops_per_sec, result.l0_input_mean
        );
        stats::csv_rows(&mut csv, name, &result.samples)?;
        csv.flush()?;
        calibrations.push(result);
        db.close()?;
        fs::remove_dir_all(path)?;
    }

    let rate = calibrations[1].ops_per_sec * args.utilization;
    if rate <= 0.0 {
        return Err(
            "strict calibration completed no measured writes; extend the closed phase".into(),
        );
    }
    let scenarios = if args.workload == Scenario::All {
        vec![
            Scenario::Steady,
            Scenario::Burst,
            Scenario::Mixed,
            Scenario::MixedBurst,
        ]
    } else {
        vec![args.workload]
    };
    let mut runs = Vec::new();
    let policies = [
        FlowControlPolicy::NoLimitHardStall,
        FlowControlPolicy::RateLimiterPacing,
    ];
    for (index, scenario) in scenarios.into_iter().enumerate() {
        // Alternate policy order across scenarios to reduce systematic order effects.
        for policy in [policies[index % 2], policies[(index + 1) % 2]] {
            let name = format!("{}-{}", scenario.name(), report::policy_id(policy));
            let mut config = settings.engine.clone();
            config.compaction.strict_l0_merge_count = args.strict_running;
            config.flow_control = policy;
            eprintln!("Running {name} at {rate:.1} offered writes/s");
            let path = scratch.path().join(&name);
            let db = open_copy(&seeddir, &path, config)?;
            let result = workload::open(
                &db,
                &settings.workload,
                settings.open_secs,
                rate,
                scenario.burst().then_some(settings.burst),
                scenario.mixed(),
            )?;
            eprintln!(
                "{name}: p99 {:.2} ms, hard stalls {} (L0 {}), drain {:.3} s",
                result.writes.total.quantiles_ms()[3],
                result.metrics.hard_stalls,
                result.metrics.l0_hard_stalls,
                result.drain.as_secs_f64(),
            );
            stats::csv_rows(&mut csv, &name, &result.samples)?;
            csv.flush()?;
            runs.push(report::Run {
                scenario,
                policy,
                result,
            });
            db.close()?;
            fs::remove_dir_all(path)?;
        }
    }
    let mut report = output(&args.report)?;
    report::write(
        &mut report,
        &args,
        &settings,
        &seed_levels,
        &calibrations,
        &runs,
    )?;
    report.flush()?;
    eprintln!(
        "Report written to {} with series in {}",
        args.report.display(),
        args.csv.display()
    );
    Ok(())
}
