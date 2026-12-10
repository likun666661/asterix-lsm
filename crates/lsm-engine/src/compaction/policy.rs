use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use xxhash_rust::xxh3::xxh3_64;

use super::{Plan, Version, validate_disjoint};
use crate::error::corrupt;
use crate::sstable::Table;
use crate::{CompactionConfig, CompactionPolicy, Result};

type Tables = Vec<Arc<Table>>;

#[derive(Clone)]
pub(super) enum Routing {
    DisjointSorted,
    OverlappingRuns(Vec<Tables>),
    GuardedPartitions(Vec<Tables>),
}

impl Routing {
    pub(super) fn build(
        tables: &mut Tables,
        guards: &[Vec<u8>],
        policy: CompactionPolicy,
        bottom: bool,
    ) -> Result<Self> {
        if matches!(policy, CompactionPolicy::PebblesGuards { .. }) {
            tables.sort_unstable_by_key(|table| Reverse(table.meta.id));
            let mut partitions = vec![Vec::new(); guards.len() + 1];
            for table in tables {
                let index = guard_index(guards, &table.meta.min_key);
                if guards
                    .get(index)
                    .is_some_and(|end| end <= &table.meta.max_key)
                {
                    return Err(corrupt("SSTable crosses a persisted guard boundary"));
                }
                partitions[index].push(Arc::clone(table));
            }
            return Ok(Self::GuardedPartitions(partitions));
        }
        if policy == CompactionPolicy::Leveling {
            validate_disjoint(tables)?;
            return Ok(Self::DisjointSorted);
        }
        if bottom && single_bottom_run(policy) {
            tables.sort_unstable_by(|a, b| a.meta.min_key.cmp(&b.meta.min_key));
            if tables
                .windows(2)
                .all(|pair| pair[0].meta.max_key < pair[1].meta.min_key)
            {
                return Ok(Self::DisjointSorted);
            }
            // A whole bottom run can disappear when bitmap-aware compaction
            // finds no surviving entries. Route the exposed tiered run stack
            // until it has been normalized into a disjoint bottom run.
        }
        let mut by_run = BTreeMap::new();
        for table in tables.iter() {
            by_run
                .entry(Reverse(table.meta.run_id))
                .or_insert_with(Vec::new)
                .push(Arc::clone(table));
        }
        let mut runs = by_run.into_values().collect::<Vec<_>>();
        for run in &mut runs {
            validate_disjoint(run)?;
            if run.iter().any(|table| table.meta.rank != run[0].meta.rank) {
                return Err(corrupt("inconsistent SSTable run rank"));
            }
        }
        Ok(Self::OverlappingRuns(runs))
    }

    pub(super) fn run_count(&self, tables: &[Arc<Table>]) -> usize {
        match self {
            Self::DisjointSorted => usize::from(!tables.is_empty()),
            Self::OverlappingRuns(runs) => runs.len(),
            Self::GuardedPartitions(_) => tables
                .iter()
                .map(|table| table.meta.run_id)
                .collect::<BTreeSet<_>>()
                .len(),
        }
    }
}

pub(super) fn guard_index(guards: &[Vec<u8>], key: &[u8]) -> usize {
    guards.partition_point(|guard| guard.as_slice() <= key)
}

fn single_bottom_run(policy: CompactionPolicy) -> bool {
    matches!(
        policy,
        CompactionPolicy::LazyLeveling { .. } | CompactionPolicy::FluidLsm { z_last_runs: 1, .. }
    )
}

// One non-leveling plan in flight keeps stack order and guard refinement
// transactional. Partitioned leveling still supports concurrent disjoint plans.
pub(super) fn pick(version: &Version, config: &CompactionConfig) -> Option<Plan> {
    let last = version.levels.len() - 1;
    let l0 = &version.levels[0];
    let tier_capacity = |runs: usize| {
        if runs == 0 {
            config.level_size_multiplier as usize
        } else {
            runs
        }
        .max(2)
    };
    let fluid = match config.policy {
        CompactionPolicy::LazyLeveling { runs_per_level } => Some((
            if runs_per_level == 0 {
                (config.level_size_multiplier as usize - 1).max(1)
            } else {
                runs_per_level
            },
            1,
        )),
        CompactionPolicy::FluidLsm {
            k_runs,
            z_last_runs,
        } => Some((k_runs, z_last_runs)),
        _ => None,
    };
    let deepest = version.deepest();
    if l0.len() >= config.l0_compaction_trigger {
        let count = if config.strict_l0_merge_count {
            config.l0_compaction_trigger
        } else {
            l0.len()
        };
        return Some(Plan::for_destination(
            version,
            0,
            1,
            l0[..count].to_vec(),
            deepest == 1 && single_bottom_run(config.policy) && version.is_disjoint(1),
            0,
        ));
    }
    let whole_level = |level: usize, dest, overlap| {
        Plan::for_destination(
            version,
            level,
            dest,
            version.levels[level].clone(),
            overlap,
            0,
        )
    };
    for level in 1..=last {
        match config.policy {
            CompactionPolicy::Tiering { runs_per_level } => {
                let runs = version.run_count(level);
                let limit = tier_capacity(runs_per_level);
                if (level < last && runs >= limit) || (level == last && runs > limit) {
                    return Some(whole_level(level, (level + 1).min(last), false));
                }
            }
            CompactionPolicy::LazyLeveling { .. } | CompactionPolicy::FluidLsm { .. } => {
                let runs = version.run_count(level);
                let (k_runs, z_last_runs) = fluid.unwrap();
                if level < deepest && runs > k_runs {
                    return Some(whole_level(
                        level,
                        level + 1,
                        level + 1 == deepest && z_last_runs == 1 && version.is_disjoint(deepest),
                    ));
                }
                if level == deepest
                    && level < last
                    && version.bytes[level] > config.level_limit(level)
                {
                    return Some(whole_level(level, level + 1, false));
                }
                if level == deepest && runs > z_last_runs {
                    return Some(whole_level(level, level, false));
                }
            }
            CompactionPolicy::PebblesGuards {
                max_tables_per_guard,
                ..
            } if level < last => {
                let Routing::GuardedPartitions(buckets) = &version.routing[level] else {
                    unreachable!()
                };
                if let Some(bucket) = buckets
                    .iter()
                    .filter(|bucket| bucket.len() >= max_tables_per_guard)
                    .max_by_key(|bucket| bucket.len())
                {
                    return Some(Plan::for_destination(
                        version,
                        level,
                        level + 1,
                        bucket.clone(),
                        false,
                        0,
                    ));
                }
            }
            CompactionPolicy::Binomial { max_components }
                if level == 1 && version.run_count(level) > max_components =>
            {
                let Routing::OverlappingRuns(runs) = &version.routing[level] else {
                    unreachable!()
                };
                // Merge adjacent newest components, carrying the rank into
                // each following component with rank no greater than the carry.
                let mut suffix = runs.iter();
                let mut source = suffix.next().unwrap().clone();
                let second = suffix.next().unwrap();
                let mut rank = source[0]
                    .meta
                    .rank
                    .max(second[0].meta.rank)
                    .saturating_add(1);
                source.extend(second.iter().cloned());
                for run in suffix {
                    if run[0].meta.rank > rank {
                        break;
                    }
                    source.extend(run.iter().cloned());
                    rank = rank.saturating_add(1);
                }
                return Some(Plan::for_destination(
                    version, level, level, source, false, rank,
                ));
            }
            _ => {}
        }
    }
    None
}

impl Version {
    /// A probabilistic boundary may refine the current partition only when
    /// all unchanged tables at this level and below already lie on one side.
    pub(crate) fn can_install_guard(
        &self,
        config: &CompactionConfig,
        level: usize,
        key: &[u8],
    ) -> bool {
        let CompactionPolicy::PebblesGuards { guard_prob, .. } = config.policy else {
            return false;
        };
        if guard_prob == 0.0 {
            return false;
        }
        let probability =
            (guard_prob * f64::from(config.level_size_multiplier).powi(level as i32 - 1)).min(0.5);
        (xxh3_64(key) as f64) < probability * (u64::MAX as f64 + 1.0)
            && self.levels[level..].iter().flatten().all(|table| {
                table.meta.min_key.as_slice() >= key || table.meta.max_key.as_slice() < key
            })
    }
}
