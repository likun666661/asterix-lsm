use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::bitmap::Mutation;

use crate::memtable::Entry;
use crate::sstable::Table;
use crate::{CompactionConfig, CompactionSelection, Result};

#[derive(Clone)]
pub(crate) struct Version {
    pub(crate) levels: Vec<Vec<Arc<Table>>>,
    bytes: Vec<u64>,
}

impl Version {
    pub(crate) fn new(levels: Vec<Vec<Arc<Table>>>) -> Self {
        let bytes = levels
            .iter()
            .map(|tables| tables.iter().map(|table| table.meta.size).sum())
            .collect();
        Self { levels, bytes }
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
                    self.bytes[level] as f64 / config.level_limit(level) as f64,
                )
            }))
            .filter(|&(_, score)| score >= 1.0)
    }

    pub(crate) fn needs_compaction(&self, config: &CompactionConfig) -> bool {
        self.scores(config).next().is_some()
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
        (1..self.levels.len() - 1)
            .map(|level| self.bytes[level].saturating_sub(config.level_limit(level)))
            .fold(0, u64::saturating_add)
    }

    pub(crate) fn point_tables(&self, key: &[u8]) -> impl Iterator<Item = &Arc<Table>> {
        self.levels[0]
            .iter()
            .rev()
            .chain(self.levels[1..].iter().filter_map(move |level| {
                let index = level.partition_point(|table| table.meta.max_key.as_slice() < key);
                level
                    .get(index)
                    .filter(|table| table.meta.min_key.as_slice() <= key)
            }))
    }

    pub(crate) fn range_tables(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> impl Iterator<Item = &Arc<Table>> {
        self.levels[0]
            .iter()
            .filter(move |table| {
                table.meta.min_key.as_slice() < end && table.meta.max_key.as_slice() >= start
            })
            .chain(self.levels[1..].iter().flat_map(move |level| {
                let first = level.partition_point(|table| table.meta.max_key.as_slice() < start);
                level[first..]
                    .iter()
                    .take_while(move |table| table.meta.min_key.as_slice() < end)
            }))
    }
}

pub(crate) struct Plan {
    pub(crate) level: usize,
    pub(crate) source: Vec<Arc<Table>>,
    pub(crate) target: Vec<Arc<Table>>,
    start: Vec<u8>,
    end: Vec<u8>,
    pub(crate) side: Mutex<Vec<Mutation>>,
}

impl Plan {
    fn new(version: &Version, level: usize, source: Vec<Arc<Table>>) -> Self {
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
        let target_level = &version.levels[level + 1];
        let first = target_level.partition_point(|table| &table.meta.max_key < start);
        let target = target_level[first..]
            .iter()
            .take_while(|table| &table.meta.min_key <= end)
            .cloned()
            .collect::<Vec<_>>();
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
            source,
            target,
            start,
            end,
            side: Mutex::default(),
        }
    }

    fn conflicts(&self, other: &Self) -> bool {
        if self.level == 0 && other.level == 0 {
            return true;
        }
        self.level.abs_diff(other.level) <= 1 && self.start <= other.end && other.start <= self.end
    }

    fn overlap_ratio(&self) -> f64 {
        let overlap: u64 = self.target.iter().map(|table| table.meta.size).sum();
        overlap as f64 / self.source[0].meta.size as f64
    }

    pub(crate) fn inputs(&self) -> impl Iterator<Item = (usize, &Arc<Table>)> {
        self.source
            .iter()
            .map(|table| (self.level, table))
            .chain(self.target.iter().map(|table| (self.level + 1, table)))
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
        let version = Version::new(vec![
            vec![],
            vec![table(1, [1, 2]), table(2, [9, 10])],
            vec![table(3, [1, 4]), table(4, [8, 10])],
            vec![],
        ]);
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
