use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;

use lsm_engine::{BloomPolicy, DB, EngineConfig, LevelBloomStat, TableBloomStat};

use super::workload::{Distribution, Phase, Suite, Workload, build, check_reopen};
use super::{POLICIES, Result, bloom_name, config, csv, elastic};

const HEADER: &str = "compaction_policy,budget_bpk,query_dist,bloom_policy,budget_bytes,bloom_memory_bytes,effective_bpk,sstable_bytes,entries,sstables,active_levels,zero_queries,hit_queries,zero_point_reads_per_op,zero_point_us,hit_point_reads_per_op,hit_point_us,bloom_probes,bloom_negatives,bloom_false_positives,bloom_fpr,reopen_parity,exact_parity";

pub(super) fn run(out: &Path, scratch: &Path, quick: bool) -> Result<()> {
    let mut results = csv(out, "stage12-bloom-wars.csv", HEADER)?;
    let mut levels = csv(
        out,
        "stage12-monkey-levels.csv",
        "compaction_policy,budget_bpk,level,runs,entries,uniform_bpk,monkey_bpk",
    )?;
    let mut slices = csv(
        out,
        "stage12-elastic-slices.csv",
        "compaction_policy,budget_bpk,query_dist,table_rank_bucket,sstables,avg_accesses,avg_active_slices,avg_effective_bpk",
    )?;
    let count = if quick { 22_000 } else { 120_000 };
    let (zeros, hits, warmup) = if quick {
        (600, 150, 300)
    } else {
        (20_000, 5_000, 5_000)
    };
    for (name, policy) in [
        ("leveling_t4", POLICIES[2]),
        ("lazy_leveling_t4", POLICIES[5]),
    ] {
        eprintln!("Building Bloom arena baseline / {name}");
        let dir = tempfile::tempdir_in(scratch)?;
        let base = config(policy, true);
        let db = DB::open(dir.path(), base.clone())?;
        let (oracle, _) = build(&db, Workload::UniqueShuffled, count)?;
        let layout = Layout::read(&db);
        db.close()?;
        for bpk in [2_u8, 4, 6, 8, 10] {
            for distribution in [Distribution::Uniform, Distribution::ZipfHot] {
                eprintln!("{name} / {bpk} bpk / {}", distribution.name());
                let budget = (layout.entries as f64 * f64::from(bpk) / 8.0).round() as u64;
                let suite = Suite::new(&oracle, count, [zeros, hits, 0, 0], distribution);
                let warm = Suite::seeded(
                    &oracle,
                    count,
                    [warmup * 4 / 5, warmup / 5, 0, 0],
                    distribution,
                    0x1201,
                );
                let verification =
                    Suite::seeded(&oracle, count, [0, 0, 4, 4], distribution, 0x1203);
                let mut uniform_levels = Vec::new();
                let mut matched_bytes = None;
                for bloom in [
                    elastic(f64::from(bpk)),
                    BloomPolicy::Uniform,
                    BloomPolicy::Monkey {
                        avg_bits_per_key: f64::from(bpk),
                    },
                ] {
                    let cfg = EngineConfig {
                        bloom_policy: bloom,
                        bloom_bits_per_key: bpk,
                        ..base.clone()
                    };
                    let db = DB::open(dir.path(), cfg.clone())?;
                    if Layout::read(&db) != layout {
                        return Err("Bloom experiment SSTable layout changed during reopen".into());
                    }
                    if let Some(bytes) = matched_bytes {
                        db.rebalance_blooms_to_bytes(bytes as usize)?;
                    } else {
                        warm.warm(&db)?;
                        db.rebalance_elastic_blooms()?;
                        matched_bytes = Some(db.metrics().bloom_memory_bytes);
                        write_heat(&mut slices, &db, name, bpk, distribution)?;
                    }
                    let memory = db.metrics().bloom_memory_bytes;
                    if Some(memory) != matched_bytes || memory > budget {
                        return Err(
                            format!("unmatched Bloom allocation for {name} at {bpk} bpk").into(),
                        );
                    }
                    let (zero, hit) = suite.measure_points(&db)?;
                    verification.measure(&db)?;
                    let by_level = db.bloom_stats_by_level();
                    if bloom == BloomPolicy::Uniform {
                        uniform_levels = by_level;
                    } else if matches!(bloom, BloomPolicy::Monkey { .. })
                        && matches!(distribution, Distribution::Uniform)
                    {
                        write_levels(&mut levels, name, bpk, &uniform_levels, &by_level)?;
                    }
                    db.close()?;
                    check_reopen(dir.path(), &cfg, &oracle, count)?;
                    let result = BloomRow {
                        name,
                        bpk,
                        distribution,
                        bloom,
                        budget,
                        memory,
                        zero,
                        hit,
                    };
                    result.write(&mut results, &layout)?;
                }
            }
        }
    }
    results.flush()?;
    levels.flush()?;
    slices.flush()?;
    Ok(())
}

#[derive(PartialEq, Eq)]
struct Layout {
    bytes: u64,
    entries: u64,
    levels: Vec<(usize, u64)>,
    tables: Vec<(u64, u64)>,
}

impl Layout {
    fn read(db: &DB) -> Self {
        let metrics = db.metrics();
        let mut tables: Vec<_> = db
            .sstable_bloom_stats()
            .into_iter()
            .map(|table| (table.id, table.entries))
            .collect();
        tables.sort_unstable();
        Self {
            bytes: metrics.sstable_bytes,
            entries: metrics.live_entries_in_sstables,
            levels: db
                .bloom_stats_by_level()
                .into_iter()
                .map(|level| (level.runs, level.entries))
                .collect(),
            tables,
        }
    }
}

struct BloomRow {
    name: &'static str,
    bpk: u8,
    distribution: Distribution,
    bloom: BloomPolicy,
    budget: u64,
    memory: u64,
    zero: Phase,
    hit: Phase,
}

impl BloomRow {
    fn write(&self, output: &mut impl Write, layout: &Layout) -> Result<()> {
        let miss = &self.zero.metrics;
        writeln!(
            output,
            "{},{},{},{},{},{},{:.6},{},{},{},{},{},{},{:.6},{:.4},{:.6},{:.4},{},{},{},{:.6},true,true",
            self.name,
            self.bpk,
            self.distribution.name(),
            bloom_name(self.bloom),
            self.budget,
            self.memory,
            self.memory as f64 * 8.0 / layout.entries as f64,
            layout.bytes,
            layout.entries,
            layout.tables.len(),
            layout
                .levels
                .iter()
                .filter(|(_, entries)| *entries != 0)
                .count(),
            self.zero.ops,
            self.hit.ops,
            self.zero.blocks_per_op(),
            self.zero.micros_per_op(),
            self.hit.blocks_per_op(),
            self.hit.micros_per_op(),
            miss.bloom_probes,
            miss.bloom_negatives,
            miss.bloom_false_positives,
            miss.bloom_fpr(),
        )?;
        Ok(())
    }
}

fn write_levels(
    out: &mut impl Write,
    name: &str,
    bpk: u8,
    uniform: &[LevelBloomStat],
    monkey: &[LevelBloomStat],
) -> Result<()> {
    for (uniform, monkey) in uniform
        .iter()
        .zip(monkey)
        .filter(|(_, monkey)| monkey.entries > 0)
    {
        writeln!(
            out,
            "{name},{bpk},{},{},{},{:.6},{:.6}",
            monkey.level, monkey.runs, monkey.entries, uniform.bits_per_key, monkey.bits_per_key
        )?;
    }
    Ok(())
}

fn write_heat(
    out: &mut impl Write,
    db: &DB,
    name: &str,
    bpk: u8,
    distribution: Distribution,
) -> Result<()> {
    let stats: BTreeMap<_, _> = db
        .sstable_bloom_stats()
        .into_iter()
        .map(|table| (table.id, table))
        .collect();
    let mut heat = db.elastic_slice_histogram();
    heat.sort_unstable_by_key(|&(id, _, accesses)| (std::cmp::Reverse(accesses), id));
    #[derive(Default)]
    struct Bucket {
        tables: usize,
        accesses: u64,
        slices: u64,
        bpk: f64,
    }
    impl Bucket {
        fn add(&mut self, table: &TableBloomStat, slices: u8, accesses: u64) {
            self.tables += 1;
            self.accesses += accesses;
            self.slices += u64::from(slices);
            self.bpk += table.memory_bytes as f64 * 8.0 / table.entries as f64;
        }
    }
    let mut buckets: [Bucket; 3] = std::array::from_fn(|_| Bucket::default());
    let hot = heat.len().div_ceil(5);
    let warm = heat.len().div_ceil(2);
    for (rank, (id, active, accesses)) in heat.into_iter().enumerate() {
        let index = usize::from(rank >= hot) + usize::from(rank >= warm);
        buckets[index].add(&stats[&id], active, accesses);
    }
    for (label, bucket) in ["hot", "warm", "cold"].into_iter().zip(buckets) {
        let count = bucket.tables.max(1) as f64;
        writeln!(
            out,
            "{name},{bpk},{},{label},{},{:.3},{:.3},{:.6}",
            distribution.name(),
            bucket.tables,
            bucket.accesses as f64 / count,
            bucket.slices as f64 / count,
            bucket.bpk / count
        )?;
    }
    Ok(())
}
