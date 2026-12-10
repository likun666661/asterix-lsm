mod bloom_wars;
mod workload;

use std::error::Error;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use clap::Parser;
use lsm_engine::{
    BloomPolicy, CompactionConfig, CompactionPolicy, CompactionSelection, DB, EngineConfig,
};

use workload::{Distribution, Suite, Workload, build, check_reopen};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Parser)]
#[command(about = "Run the on-disk Stage 12 LSM arena against a BTreeMap oracle")]
struct Args {
    #[arg(long, default_value = "docs")]
    out_dir: PathBuf,
    #[arg(long)]
    quick: bool,
}

#[derive(Clone, Copy)]
struct Policy {
    name: &'static str,
    ratio: u32,
    selection: CompactionSelection,
    compaction: CompactionPolicy,
}

use CompactionPolicy::*;
use CompactionSelection::{MinOverlap, RoundRobin};

const fn policy(
    name: &'static str,
    ratio: u32,
    selection: CompactionSelection,
    compaction: CompactionPolicy,
) -> Policy {
    Policy {
        name,
        ratio,
        selection,
        compaction,
    }
}

const POLICIES: [Policy; 11] = [
    policy("leveling_rr_t10", 10, RoundRobin, Leveling),
    policy("leveling_minoverlap_t10", 10, MinOverlap, Leveling),
    policy("leveling_minoverlap_t4", 4, MinOverlap, Leveling),
    policy("tiering_t4", 4, MinOverlap, Tiering { runs_per_level: 4 }),
    policy(
        "tiering_t10",
        10,
        MinOverlap,
        Tiering { runs_per_level: 10 },
    ),
    policy(
        "dostoevsky_lazy_t4",
        4,
        MinOverlap,
        LazyLeveling { runs_per_level: 3 },
    ),
    policy(
        "dostoevsky_lazy_t10",
        10,
        MinOverlap,
        LazyLeveling { runs_per_level: 9 },
    ),
    policy(
        "dostoevsky_fluid_k2_z1_t4",
        4,
        MinOverlap,
        FluidLsm {
            k_runs: 2,
            z_last_runs: 1,
        },
    ),
    policy(
        "dostoevsky_fluid_k4_z2_t4",
        4,
        MinOverlap,
        FluidLsm {
            k_runs: 4,
            z_last_runs: 2,
        },
    ),
    policy(
        "pebbles_guards_t4",
        4,
        MinOverlap,
        PebblesGuards {
            max_tables_per_guard: 4,
            guard_prob: 0.0005,
        },
    ),
    policy("binomial_k8", 4, MinOverlap, Binomial { max_components: 8 }),
];

fn config(policy: Policy, bloom_wars: bool) -> EngineConfig {
    let target = if bloom_wars { 256 << 10 } else { 512 << 10 };
    EngineConfig {
        memtable_bytes: target,
        max_imm_memtables: 2,
        data_block_bytes: 4 << 10,
        block_cache_bytes: if bloom_wars { 64 << 10 } else { 256 << 10 },
        block_cache_shards: 1,
        sync_wal: false,
        compaction: CompactionConfig {
            levels: 6,
            l0_compaction_trigger: 4,
            l0_slowdown_trigger: 12,
            l0_stop_writes_trigger: 20,
            l1_base_size: 4 * target as u64,
            target_sstable_size: target,
            level_size_multiplier: policy.ratio,
            strict_l0_merge_count: true,
            max_compaction_threads: 1,
            selection: policy.selection,
            policy: policy.compaction,
        },
        ..EngineConfig::default()
    }
}

fn csv(out: &Path, name: &str, header: &str) -> Result<BufWriter<File>> {
    let mut file = BufWriter::new(File::create(out.join(name))?);
    writeln!(file, "{header}")?;
    Ok(file)
}

const RUM_HEADER: &str = "workload,policy,size_ratio,writes,live_keys,logical_write_bytes,live_logical_bytes,sstable_bytes,write_amp,space_amp,write_ops_per_sec,compactions,sstables,active_levels,zero_point_reads_per_op,zero_point_us,hit_point_reads_per_op,hit_point_us,short_range_reads_per_op,short_range_us,long_range_reads_per_op,long_range_us,bloom_fpr,reopen_parity,exact_parity";

fn compaction_arena(out: &Path, scratch: &Path, quick: bool) -> Result<()> {
    let mut csv = csv(out, "stage12-compaction-rum.csv", RUM_HEADER)?;
    for workload in [Workload::Uniform, Workload::ZipfSkew, Workload::Append] {
        for policy in POLICIES {
            let count = if quick { 14_000 } else { 100_000 };
            let case = RumCase {
                workload,
                policy,
                name: policy.name,
                config: config(policy, false),
                count,
                queries: if quick {
                    [150, 100, 16, 4]
                } else {
                    [5_000, 5_000, 500, 40]
                },
                distribution: Distribution::Uniform,
            };
            let row = case.run(scratch)?;
            writeln!(csv, "{}", row.csv)?;
        }
    }
    csv.flush()?;
    Ok(())
}

const fn elastic(avg_bits_per_key: f64) -> BloomPolicy {
    BloomPolicy::ElasticBf {
        avg_bits_per_key,
        num_slices: 8,
        max_bits_per_key: 16.0,
    }
}

fn combos(out: &Path, scratch: &Path, quick: bool) -> Result<()> {
    let mut csv = csv(
        out,
        "stage12-combo-synergy.csv",
        &format!("{RUM_HEADER},bloom_policy,budget_bpk,bloom_memory_bytes,query_dist"),
    )?;
    for (name, policy, bloom_policy, budget, distribution) in [
        (
            "rocksdb_default",
            POLICIES[1],
            BloomPolicy::Uniform,
            10,
            Distribution::Uniform,
        ),
        (
            "rocksdb_tight",
            POLICIES[1],
            BloomPolicy::Uniform,
            4,
            Distribution::Uniform,
        ),
        (
            "dostoevsky_monkey_10bpk",
            POLICIES[5],
            BloomPolicy::Monkey {
                avg_bits_per_key: 10.0,
            },
            10,
            Distribution::Uniform,
        ),
        (
            "dostoevsky_monkey_4bpk",
            POLICIES[5],
            BloomPolicy::Monkey {
                avg_bits_per_key: 4.0,
            },
            4,
            Distribution::Uniform,
        ),
        (
            "dostoevsky_elastic_4bpk_skew",
            POLICIES[5],
            elastic(4.0),
            4,
            Distribution::ZipfHot,
        ),
    ] {
        let mut config = config(policy, false);
        config.bloom_bits_per_key = budget;
        config.bloom_policy = bloom_policy;
        let case = RumCase {
            workload: Workload::Uniform,
            policy,
            name,
            config,
            count: if quick { 14_000 } else { 100_000 },
            queries: if quick {
                [150, 100, 16, 4]
            } else {
                [10_000, 5_000, 200, 40]
            },
            distribution,
        };
        let row = case.run(scratch)?;
        writeln!(
            csv,
            "{},{},{},{},{}",
            row.csv,
            bloom_name(bloom_policy),
            budget,
            row.bloom_bytes,
            distribution.name()
        )?;
    }
    csv.flush()?;
    Ok(())
}

fn bloom_name(policy: BloomPolicy) -> &'static str {
    match policy {
        BloomPolicy::Uniform => "uniform",
        BloomPolicy::Monkey { .. } => "monkey",
        BloomPolicy::ElasticBf { .. } => "elastic_bf",
    }
}

struct RumCase {
    workload: Workload,
    policy: Policy,
    name: &'static str,
    config: EngineConfig,
    count: usize,
    queries: [usize; 4],
    distribution: Distribution,
}

struct RumRow {
    csv: String,
    bloom_bytes: u64,
}

impl RumCase {
    fn run(&self, scratch: &Path) -> Result<RumRow> {
        eprintln!("{} / {}", self.workload.name(), self.name);
        let dir = tempfile::tempdir_in(scratch)?;
        let db = DB::open(dir.path(), self.config.clone())?;
        let (oracle, write_time) = build(&db, self.workload, self.count)?;
        let seconds = write_time.as_secs_f64();
        let suite = Suite::new(
            &oracle,
            self.workload.key_space(self.count),
            self.queries,
            self.distribution,
        );
        match self.config.bloom_policy {
            BloomPolicy::Uniform => {}
            BloomPolicy::Monkey { .. } => db.rebalance_blooms()?,
            BloomPolicy::ElasticBf { .. } => {
                Suite::seeded(
                    &oracle,
                    self.workload.key_space(self.count),
                    [4 * self.queries[0] / 10, self.queries[1] / 5, 0, 0],
                    self.distribution,
                    0x1201,
                )
                .warm(&db)?;
                db.rebalance_elastic_blooms()?;
            }
        }
        let reads = suite.measure(&db)?;
        let metrics = db.metrics();
        let live_bytes: usize = oracle
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        let written = self.count * workload::RECORD_BYTES;
        let write_amp = (metrics.flushed_bytes + metrics.compacted_bytes) as f64 / written as f64;
        let space_amp = metrics.sstable_bytes as f64 / live_bytes as f64;
        db.close()?;
        check_reopen(
            dir.path(),
            &self.config,
            &oracle,
            self.workload.key_space(self.count),
        )?;
        Ok(RumRow {
            csv: format!(
                "{},{},{},{},{},{},{},{},{:.6},{:.6},{:.3},{},{},{},{:.6},{:.4},{:.6},{:.4},{:.6},{:.4},{:.6},{:.4},{:.6},true,true",
                self.workload.name(),
                self.name,
                self.policy.ratio,
                self.count,
                oracle.len(),
                written,
                live_bytes,
                metrics.sstable_bytes,
                write_amp,
                space_amp,
                self.count as f64 / seconds,
                metrics.compactions,
                metrics.level_files.iter().sum::<usize>(),
                metrics
                    .level_files
                    .iter()
                    .filter(|&&files| files > 0)
                    .count(),
                reads.zero.blocks_per_op(),
                reads.zero.micros_per_op(),
                reads.hit.blocks_per_op(),
                reads.hit.micros_per_op(),
                reads.short.blocks_per_op(),
                reads.short.micros_per_op(),
                reads.long.blocks_per_op(),
                reads.long.micros_per_op(),
                reads.zero.metrics.bloom_fpr(),
            ),
            bloom_bytes: metrics.bloom_memory_bytes,
        })
    }
}

fn report(out: &Path, quick: bool) -> Result<()> {
    let scale = if quick { "Quick smoke" } else { "Full scale" };
    fs::write(out.join("stage12-arena-raw-report.md"), format!("# Stage 12 LSM arena

{scale} run. Every measured result and reopen sample matched the exact BTreeMap oracle.

| Experiment | Rows | Results |
|---|---:|---|
| Compaction RUM | 33 | [Compaction CSV](stage12-compaction-rum.csv) |
| Bloom Memory Wars | 60 | [Bloom CSV](stage12-bloom-wars.csv) · [Monkey levels](stage12-monkey-levels.csv) · [ElasticBF slices](stage12-elastic-slices.csv) |
| Combo Synergy | 5 | [Combo CSV](stage12-combo-synergy.csv) |

Write amplification counts flush and compaction SSTable bytes divided by logical key/value write bytes.
Space amplification divides live SSTable bytes by live logical key/value bytes. Write throughput includes
flush and compaction drain. Write and query timings exclude workload generation and oracle checks. Every measured phase clears the engine
block cache, and block reads count file reads through the engine, including those served by the OS page cache.

Each Bloom comparison reopens the same immutable SSTable layout and uses the same query stream.
The nominal memory cap is rounded to bytes. Filters allocate in whole cache lines, and ElasticBF allocates
whole groups of lines per slice. Uniform and Monkey use exactly the bytes ElasticBF spends for that tree,
budget and query distribution. The CSV records both the nominal cap and the actual matched bytes.

The skewed stream draws key-space windows by Zipf rank (s = 1.25), then samples keys within each window.
Missing-key suffixes vary within the same hot windows. ElasticBF adapts after a separate mixed warmup.
The slice diagnostic ranks SSTables by observed warmup probes and reports their actual allocated bits.
The Monkey diagnostic reports actual post-rounding bits/key per level for the uniform query comparison.
With four single-run levels and exact T=10 geometric entry weights, the continuous Monkey objective puts
the bottom-level bypass threshold at approximately 0.53 bits/key. The actual threshold depends on entry
counts and run counts. [Monkey paper](https://stratos.seas.harvard.edu/publications/monkey-optimal-navigable-key-value-store)

ElasticBF uses one heat counter per SSTable and rebalances whole slices as described by the arena spec.
[ElasticBF paper](https://www.usenix.org/conference/atc19/presentation/li-yongkun)
"))?;
    Ok(())
}

fn main() -> Result<()> {
    let args = Args::parse();
    fs::create_dir_all(&args.out_dir)?;
    let scratch = tempfile::Builder::new()
        .prefix(".stage12-")
        .tempdir_in(&args.out_dir)?;
    compaction_arena(&args.out_dir, scratch.path(), args.quick)?;
    bloom_wars::run(&args.out_dir, scratch.path(), args.quick)?;
    combos(&args.out_dir, scratch.path(), args.quick)?;
    report(&args.out_dir, args.quick)?;
    scratch.close()?;
    Ok(())
}
