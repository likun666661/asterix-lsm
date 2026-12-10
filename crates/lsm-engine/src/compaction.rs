mod policy;

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::bitmap::Mutation;

use crate::memtable::Entry;
use crate::sstable::Table;
use crate::{CompactionConfig, CompactionPolicy, CompactionSelection, Result};
use policy::{Routing, guard_index};

#[derive(Clone)]
pub(crate) struct Version {
    pub(crate) levels: Vec<Vec<Arc<Table>>>,
    bytes: Vec<u64>,
    targets: Option<LevelTargets>,
    policy: CompactionPolicy,
    routing: Vec<Routing>,
    pub(crate) guards: Vec<Vec<Vec<u8>>>,
}

impl Version {
    pub(crate) fn new(
        mut levels: Vec<Vec<Arc<Table>>>,
        policy: CompactionPolicy,
        guards: Vec<Vec<Vec<u8>>>,
    ) -> Result<Self> {
        let bytes: Vec<u64> = levels
            .iter()
            .map(|tables| tables.iter().map(|table| table.meta.size).sum())
            .collect();
        let deepest = bytes
            .iter()
            .rposition(|&bytes| bytes > 0)
            .unwrap_or(1)
            .max(1);
        let mut routing = vec![Routing::DisjointSorted];
        for (level, tables) in levels.iter_mut().enumerate().skip(1) {
            routing.push(Routing::build(
                tables,
                &guards[level],
                policy,
                level == deepest,
            )?);
        }
        Ok(Self {
            levels,
            bytes,
            targets: None,
            policy,
            routing,
            guards,
        })
    }

    pub(crate) fn replace_levels(
        &self,
        levels: Vec<Vec<Arc<Table>>>,
        guards: Vec<Vec<Vec<u8>>>,
    ) -> Result<Self> {
        Ok(Self {
            targets: self.targets,
            ..Self::new(levels, self.policy, guards)?
        })
    }

    pub(crate) fn inherit_targets(&mut self, current: &Self) {
        self.targets = current.targets;
    }

    pub(crate) fn deepest(&self) -> usize {
        self.bytes
            .iter()
            .rposition(|&bytes| bytes > 0)
            .unwrap_or(1)
            .max(1)
    }

    pub(crate) fn run_count(&self, level: usize) -> usize {
        if level == 0 {
            self.levels[0].len()
        } else {
            self.routing[level].run_count(&self.levels[level])
        }
    }

    pub(crate) fn is_disjoint(&self, level: usize) -> bool {
        matches!(self.routing[level], Routing::DisjointSorted)
    }

    pub(crate) fn last_level_bytes(&self) -> u64 {
        self.bytes[1..]
            .iter()
            .rfind(|&&bytes| bytes > 0)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn adjust_targets(&mut self, effective_bytes: usize, config: &CompactionConfig) {
        if self.policy != CompactionPolicy::Leveling {
            return;
        }
        let mut first = self.first_level();
        let l1 = (effective_bytes as u64).saturating_mul(u64::from(config.level_size_multiplier));
        while first > 1 && self.bytes[first] > l1 {
            first -= 1;
        }
        // Delay removal until the next level is 1.5x smaller than the new
        // target. Physical IDs stay stable. Compactions drain bypassed levels
        // and send new L0 merges directly to the first remaining level.
        while first + 1 < self.levels.len()
            && self.bytes[first + 1] > 0
            && u128::from(l1) * 2 > u128::from(self.bytes[first + 1]) * 3
        {
            first += 1;
        }
        self.targets = Some(LevelTargets { first, l1 });
    }

    pub(crate) fn first_level(&self) -> usize {
        self.targets.map_or(1, |targets| targets.first)
    }

    pub(crate) fn level_limit(&self, level: usize, config: &CompactionConfig) -> u64 {
        self.targets.map_or_else(
            || config.level_limit(level),
            |targets| {
                if level < targets.first {
                    0
                } else {
                    targets.l1.saturating_mul(
                        u64::from(config.level_size_multiplier)
                            .saturating_pow((level - targets.first) as u32),
                    )
                }
            },
        )
    }

    fn scores<'a>(
        &'a self,
        config: &'a CompactionConfig,
    ) -> impl Iterator<Item = (usize, f64)> + 'a {
        let l0_score = self.levels[0].len() as f64 / config.l0_compaction_trigger as f64;
        std::iter::once((0, l0_score))
            .chain((1..self.levels.len() - 1).map(|level| {
                (
                    level,
                    if self.bytes[level] == 0 {
                        0.0
                    } else if level < self.first_level() {
                        // Drain inactive shallow levels after normally eligible work.
                        1.0
                    } else {
                        self.bytes[level] as f64 / self.level_limit(level, config) as f64
                    },
                )
            }))
            .filter(|&(_, score)| score >= 1.0)
    }

    pub(crate) fn needs_compaction(&self, config: &CompactionConfig) -> bool {
        if self.policy == CompactionPolicy::Leveling {
            self.scores(config).next().is_some()
        } else {
            policy::pick(self, config).is_some()
        }
    }

    pub(crate) fn pending_bytes(&self, config: &CompactionConfig) -> u64 {
        let l0 = if self.levels[0].len() >= config.l0_compaction_trigger {
            self.bytes[0]
        } else {
            0
        };
        l0.saturating_add(self.higher_debt(config))
    }

    pub(crate) fn higher_debt(&self, config: &CompactionConfig) -> u64 {
        if self.policy != CompactionPolicy::Leveling {
            return policy::pick(self, config)
                .filter(|plan| plan.level > 0)
                .map_or(0, |plan| {
                    plan.source.iter().map(|table| table.meta.size).sum()
                });
        }
        (1..self.levels.len() - 1)
            .map(|level| self.bytes[level].saturating_sub(self.level_limit(level, config)))
            .fold(0, u64::saturating_add)
    }

    pub(crate) fn point_tables(&self, key: &[u8]) -> impl Iterator<Item = &Arc<Table>> {
        self.levels[0].iter().rev().chain(
            (1..self.levels.len()).flat_map(move |level| self.level_point_tables(level, key)),
        )
    }

    pub(crate) fn level_point_tables(
        &self,
        level: usize,
        key: &[u8],
    ) -> impl Iterator<Item = &Arc<Table>> {
        let (runs, bucket, disjoint) = match &self.routing[level] {
            Routing::DisjointSorted => (&[][..], &[][..], &self.levels[level][..]),
            Routing::OverlappingRuns(runs) => (&runs[..], &[][..], &[][..]),
            Routing::GuardedPartitions(buckets) => (
                &[][..],
                &buckets[guard_index(&self.guards[level], key)][..],
                &[][..],
            ),
        };
        find_in_run(disjoint, key)
            .into_iter()
            .chain(runs.iter().filter_map(move |run| find_in_run(run, key)))
            .chain(
                bucket
                    .iter()
                    .filter(move |table| table.meta.overlaps(key, key)),
            )
    }

    pub(crate) fn range_tables<'a>(
        &'a self,
        start: &'a [u8],
        end: &'a [u8],
    ) -> impl Iterator<Item = &'a Arc<Table>> {
        let overlaps = move |table: &&Arc<Table>| {
            table.meta.min_key.as_slice() < end && table.meta.max_key.as_slice() >= start
        };
        self.levels[0]
            .iter()
            .filter(overlaps)
            .chain((1..self.levels.len()).flat_map(move |level| {
                let (runs, buckets, disjoint) = match &self.routing[level] {
                    Routing::DisjointSorted => (&[][..], &[][..], &self.levels[level][..]),
                    Routing::OverlappingRuns(runs) => (&runs[..], &[][..], &[][..]),
                    Routing::GuardedPartitions(buckets) => {
                        let guards = &self.guards[level];
                        let first = guard_index(guards, start);
                        let last = guards.partition_point(|guard| guard.as_slice() < end);
                        (&[][..], &buckets[first..first.max(last + 1)], &[][..])
                    }
                };
                range_in_run(disjoint, start, end)
                    .chain(
                        runs.iter()
                            .flat_map(move |run| range_in_run(run, start, end)),
                    )
                    .chain(buckets.iter().flatten().filter(overlaps))
            }))
    }
}

fn find_in_run<'a>(tables: &'a [Arc<Table>], key: &[u8]) -> Option<&'a Arc<Table>> {
    let index = tables.partition_point(|table| table.meta.max_key.as_slice() < key);
    tables
        .get(index)
        .filter(|table| table.meta.min_key.as_slice() <= key)
}

fn range_in_run<'a>(
    tables: &'a [Arc<Table>],
    start: &[u8],
    end: &'a [u8],
) -> impl Iterator<Item = &'a Arc<Table>> {
    let first = tables.partition_point(|table| table.meta.max_key.as_slice() < start);
    tables[first..]
        .iter()
        .take_while(move |table| table.meta.min_key.as_slice() < end)
}

fn validate_disjoint(tables: &mut [Arc<Table>]) -> Result<()> {
    tables.sort_unstable_by(|a, b| a.meta.min_key.cmp(&b.meta.min_key));
    if tables
        .windows(2)
        .any(|pair| pair[0].meta.max_key >= pair[1].meta.min_key)
    {
        return Err(crate::error::corrupt(
            "overlapping tables in a disjoint run",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct LevelTargets {
    first: usize,
    l1: u64,
}

pub(crate) struct Plan {
    pub(crate) level: usize,
    pub(crate) destination: usize,
    pub(crate) source: Vec<Arc<Table>>,
    pub(crate) target: Vec<Arc<Table>>,
    pub(crate) run_id: Option<u64>,
    pub(crate) rank: u32,
    start: Vec<u8>,
    end: Vec<u8>,
    pub(crate) side: Mutex<Vec<Mutation>>,
}

impl Plan {
    fn new(version: &Version, level: usize, source: Vec<Arc<Table>>) -> Self {
        Self::for_destination(
            version,
            level,
            (level + 1).max(version.first_level()),
            source,
            true,
            0,
        )
    }

    fn for_destination(
        version: &Version,
        level: usize,
        destination: usize,
        source: Vec<Arc<Table>>,
        overlap: bool,
        rank: u32,
    ) -> Self {
        let start = &source
            .iter()
            .min_by_key(|table| &table.meta.min_key)
            .unwrap()
            .meta
            .min_key;
        let end = &source
            .iter()
            .max_by_key(|table| &table.meta.max_key)
            .unwrap()
            .meta
            .max_key;
        let target_level = &version.levels[destination];
        let target = if overlap {
            let first = target_level.partition_point(|table| &table.meta.max_key < start);
            target_level[first..]
                .iter()
                .take_while(|table| &table.meta.min_key <= end)
                .cloned()
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let run_id = if overlap && version.policy != CompactionPolicy::Leveling {
            target_level.first().map(|table| table.meta.run_id)
        } else {
            None
        };
        let start = target
            .first()
            .map_or(start, |first| start.min(&first.meta.min_key))
            .clone();
        let end = target
            .last()
            .map_or(end, |last| end.max(&last.meta.max_key))
            .clone();
        Self {
            level,
            destination,
            source,
            target,
            run_id,
            rank,
            start,
            end,
            side: Mutex::default(),
        }
    }

    fn conflicts(&self, other: &Self) -> bool {
        if self.level == 0 && other.level == 0 {
            return true;
        }
        self.level <= other.destination
            && other.level <= self.destination
            && self.start <= other.end
            && other.start <= self.end
    }

    fn overlap_ratio(&self) -> f64 {
        let overlap: u64 = self.target.iter().map(|table| table.meta.size).sum();
        overlap as f64 / self.source[0].meta.size as f64
    }

    pub(crate) fn inputs(&self) -> impl Iterator<Item = (usize, &Arc<Table>)> {
        self.source
            .iter()
            .map(|table| (self.level, table))
            .chain(self.target.iter().map(|table| (self.destination, table)))
    }

    pub(crate) fn contains_table(&self, id: u64) -> bool {
        self.inputs().any(|(_, table)| table.meta.id == id)
    }
}

pub(crate) fn pick(
    version: &Version,
    config: &CompactionConfig,
    in_progress: &[Arc<Plan>],
    round_robin: &mut [Option<Vec<u8>>],
) -> Option<Plan> {
    if config.policy != CompactionPolicy::Leveling {
        return if in_progress.is_empty() {
            policy::pick(version, config)
        } else {
            None
        };
    }
    let mut scores: Vec<_> = version.scores(config).collect();
    scores.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

    let available = |plan: &Plan| in_progress.iter().all(|active| !plan.conflicts(active));
    for (level, _) in scores {
        let tables = &version.levels[level];
        if level == 0 {
            // L0 files are in flush order. Every key in the unselected suffix
            // has a later sequence than the selected prefix. Resolution uses
            // sequence numbers at every level and merges retain tombstones,
            // so overlaps with that suffix need no expansion of the batch.
            let count = if config.strict_l0_merge_count {
                config.l0_compaction_trigger
            } else {
                tables.len()
            };
            let plan = Plan::new(version, level, tables[..count].to_vec());
            if available(&plan) {
                return Some(plan);
            }
            continue;
        }
        let choice = match config.selection {
            CompactionSelection::RoundRobin => {
                let first = round_robin[level].as_ref().map_or(0, |after| {
                    tables.partition_point(|table| &table.meta.min_key <= after)
                });
                tables[first..]
                    .iter()
                    .chain(&tables[..first])
                    .map(|table| Plan::new(version, level, vec![Arc::clone(table)]))
                    .find(available)
            }
            CompactionSelection::MinOverlap => tables
                .iter()
                .map(|table| Plan::new(version, level, vec![Arc::clone(table)]))
                .filter(available)
                .min_by(|a, b| a.overlap_ratio().total_cmp(&b.overlap_ratio())),
        };
        if let Some(plan) = choice {
            if config.selection == CompactionSelection::RoundRobin {
                round_robin[level] = Some(plan.source[0].meta.min_key.clone());
            }
            return Some(plan);
        }
    }
    None
}

type Source<'a> = Box<dyn Iterator<Item = Result<Entry>> + 'a>;

/// Streaming merge shared by scans and compaction. Equal user keys resolve to
/// their greatest sequence, regardless of source, and retain the tombstone.
pub(crate) struct Merge<'a> {
    sources: Vec<Source<'a>>,
    heap: BinaryHeap<Reverse<(Entry, usize)>>,
}

impl<'a> Merge<'a> {
    pub(crate) fn new(sources: Vec<Source<'a>>) -> Result<Self> {
        let mut merge = Self {
            sources,
            heap: BinaryHeap::new(),
        };
        for i in 0..merge.sources.len() {
            merge.advance(i)?;
        }
        Ok(merge)
    }

    fn advance(&mut self, source: usize) -> Result<()> {
        if let Some(next) = self.sources[source].next() {
            self.heap.push(Reverse((next?, source)));
        }
        Ok(())
    }

    pub(crate) fn next(&mut self) -> Result<Option<Entry>> {
        let Some(Reverse((mut winner, source))) = self.heap.pop() else {
            return Ok(None);
        };
        self.advance(source)?;
        while self
            .heap
            .peek()
            .is_some_and(|Reverse((entry, _))| entry.key == winner.key)
        {
            let Reverse((entry, source)) = self.heap.pop().unwrap();
            if entry.seq > winner.seq {
                winner = entry;
            }
            self.advance(source)?;
        }
        Ok(Some(winner))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EngineConfig, sstable::Builder};

    #[test]
    fn parallel_plans_reserve_ranges_in_both_levels() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            compaction: CompactionConfig {
                levels: 4,
                l1_base_size: 1,
                level_size_multiplier: 2,
                selection: CompactionSelection::RoundRobin,
                ..CompactionConfig::default()
            },
            ..EngineConfig::default()
        };
        let table = |id, keys: [u8; 2]| {
            let mut builder = Builder::new(dir.path(), id, &config, None).unwrap();
            for key in keys {
                builder
                    .push(&Entry {
                        key: vec![key],
                        seq: id,
                        value: Some(vec![key]),
                        filter: None,
                    })
                    .unwrap();
            }
            Arc::new(Table::open(dir.path(), &builder.finish().unwrap()).unwrap())
        };
        let version = Version::new(
            vec![
                vec![],
                vec![table(1, [1, 2]), table(2, [9, 10])],
                vec![table(3, [1, 4]), table(4, [8, 10])],
                vec![],
            ],
            config.compaction.policy,
            vec![Vec::new(); 4],
        )
        .unwrap();
        let mut cursors = vec![None; 4];
        let first = Arc::new(pick(&version, &config.compaction, &[], &mut cursors).unwrap());
        assert_eq!(first.level, 1);
        assert_eq!(first.source[0].meta.id, 1);
        assert_eq!(first.target[0].meta.id, 3);
        let second = Arc::new(
            pick(
                &version,
                &config.compaction,
                &[Arc::clone(&first)],
                &mut cursors,
            )
            .unwrap(),
        );
        assert_eq!(second.source[0].meta.id, 2);
        assert_eq!(second.target[0].meta.id, 4);
        assert!(pick(&version, &config.compaction, &[first, second], &mut cursors).is_none());
    }
}
