use std::collections::BTreeMap;

use lsm_engine::{CompactionConfig, EngineConfig};
use lsm_table::{DatasetConfig, MaintenanceStrategy, Tweet};
use rand::{Rng, SeedableRng, rngs::SmallRng};

use crate::Args;

pub(crate) const DAY: i64 = 86_400;
pub(crate) const YEAR: i64 = 365 * DAY;

#[derive(Clone, Copy)]
pub(crate) enum Distribution {
    Uniform,
    Zipf,
}

impl Distribution {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Uniform => "uniform",
            Self::Zipf => "zipf-0.99",
        }
    }
}

pub(crate) fn config(strategy: MaintenanceStrategy) -> DatasetConfig {
    let primary = EngineConfig {
        memtable_bytes: 3 << 20,
        max_imm_memtables: 4,
        block_cache_bytes: 4 << 20,
        block_cache_shards: 4,
        periodic_sync_bytes: 0,
        sync_wal: false,
        compaction: CompactionConfig {
            levels: 5,
            l0_compaction_trigger: 4,
            l0_slowdown_trigger: 16,
            l0_stop_writes_trigger: 24,
            l1_base_size: 21 << 20,
            target_sstable_size: 3 << 20,
            level_size_multiplier: 6,
            strict_l0_merge_count: true,
            ..CompactionConfig::default()
        },
        ..EngineConfig::default()
    };
    let auxiliary = |memtable_bytes, target_sstable_size| EngineConfig {
        memtable_bytes,
        compaction: CompactionConfig {
            l1_base_size: 3 << 20,
            target_sstable_size,
            ..primary.compaction.clone()
        },
        ..primary.clone()
    };
    DatasetConfig {
        strategy,
        pki: auxiliary(384 << 10, 512 << 10),
        secondary: auxiliary(512 << 10, 512 << 10),
        primary,
        ..DatasetConfig::default()
    }
}

pub(crate) fn initial(args: &Args, ids: std::ops::Range<i64>) -> impl Iterator<Item = Tweet> + '_ {
    let (multiplier, offset) = permutation(args);
    ids.map(move |id| Tweet {
        id,
        user_id: (id * multiplier + offset) % i64::from(args.records),
        created_ts: (YEAR / 2) * id / i64::from(args.records),
        payload: payload(args, id as u64),
    })
}

pub(crate) fn operations(
    args: &Args,
    count: u32,
    updates: i64,
    distribution: Distribution,
) -> Vec<Tweet> {
    let mut rng = SmallRng::seed_from_u64(args.seed ^ 0x0187_6a4d);
    let mut next = i64::from(args.records);
    let mut picks = Vec::new();
    if matches!(distribution, Distribution::Zipf) {
        let mut total = 0.0;
        for rank in 1..=args.records {
            total += f64::from(rank).powf(-0.99);
            picks.push(total);
        }
    }
    let history = i64::from(args.records);
    let (multiplier, offset) = permutation(args);
    (0..count)
        .map(|pos| {
            let id = if i64::from(pos + 1) * updates / 100 > i64::from(pos) * updates / 100 {
                match distribution {
                    Distribution::Uniform => rng.random_range(0..history),
                    Distribution::Zipf => {
                        let sample = rng.random::<f64>() * picks.last().copied().unwrap();
                        let rank = picks.partition_point(|&end| end <= sample);
                        (rank as i64 * multiplier + offset) % history
                    }
                }
            } else {
                let id = next;
                next += 1;
                id
            };
            Tweet {
                id,
                user_id: rng.random_range(0..history),
                created_ts: YEAR / 2 + (YEAR / 2) * i64::from(pos + 1) / i64::from(count),
                payload: payload(args, u64::from(args.records) + u64::from(pos)),
            }
        })
        .collect()
}

fn permutation(args: &Args) -> (i64, i64) {
    let records = i64::from(args.records);
    let mut rng = SmallRng::seed_from_u64(args.seed);
    let multiplier = loop {
        let candidate = rng.random_range(2..records);
        let (mut left, mut right) = (candidate, records);
        while right != 0 {
            (left, right) = (right, left % right);
        }
        if left == 1 {
            break candidate;
        }
    };
    (multiplier, rng.random_range(0..records))
}

fn payload(args: &Args, key: u64) -> String {
    let mut rng = SmallRng::seed_from_u64(args.seed.wrapping_add(key));
    (0..args.payload_bytes)
        .map(|_| char::from(rng.random_range(b'a'..=b'z')))
        .collect()
}

pub(crate) fn model(args: &Args, writes: impl IntoIterator<Item = Tweet>) -> BTreeMap<i64, Tweet> {
    initial(args, 0..i64::from(args.records))
        .chain(writes)
        .map(|row| (row.id, row))
        .collect()
}
