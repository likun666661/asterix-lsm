use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;

use super::{DB, Inner};
use crate::bloom::{Bloom, FPR_EXPONENT, LINE_BYTES, MAX_BPK, SlicedBloom, monkey_bits_per_level};
use crate::compaction::Version;
use crate::sstable::{Table, TableBloom};
use crate::{BloomPolicy, Result};

#[derive(Clone, Debug)]
pub struct LevelBloomStat {
    pub level: usize,
    pub runs: usize,
    pub entries: u64,
    pub memory_bytes: u64,
    pub bits_per_key: f64,
}

#[derive(Clone, Debug)]
pub struct TableBloomStat {
    pub id: u64,
    pub entries: u64,
    pub memory_bytes: u64,
}

fn byte_budget(entries: u64, bits_per_key: f64) -> usize {
    (entries as f64 * bits_per_key / 8.0).round() as usize
}

fn level_shape(version: &Version) -> (Vec<u64>, Vec<f64>) {
    let entries = version
        .levels
        .iter()
        .map(|tables| tables.iter().map(|table| table.meta.entries).sum())
        .collect();
    let runs = (0..version.levels.len())
        .map(|level| version.run_count(level) as f64)
        .collect();
    (entries, runs)
}

fn weights(entries: &[u64], total: u64) -> Vec<f64> {
    entries
        .iter()
        .map(|&entries| entries as f64 / total as f64)
        .collect()
}

type PreparedBlooms = Vec<(Arc<Table>, Vec<u64>)>;

impl Inner {
    pub(super) fn bloom_bits_for_level(&self, level: usize) -> f64 {
        match self.config.bloom_policy {
            BloomPolicy::Uniform => f64::from(self.config.bloom_bits_per_key),
            BloomPolicy::ElasticBf { .. } => 0.0,
            BloomPolicy::Monkey { avg_bits_per_key } => {
                let state = self.state.lock();
                let (mut entries, mut runs) = level_shape(&state.version);
                if entries[level] == 0 {
                    entries[level] = (self.config.memtable_bytes / 256).max(1) as u64;
                    runs[level] = 1.0;
                }
                monkey_bits_per_level(
                    avg_bits_per_key,
                    &weights(&entries, entries.iter().sum()),
                    &runs,
                    MAX_BPK,
                )[level]
            }
        }
    }

    pub(super) fn prepare_elastic(&self, tables: &[Arc<Table>]) -> Result<PreparedBlooms> {
        let BloomPolicy::ElasticBf {
            avg_bits_per_key, ..
        } = self.config.bloom_policy
        else {
            return Ok(Vec::new());
        };
        tables
            .iter()
            .map(|table| {
                let hashes = if avg_bits_per_key == 0.0 {
                    Vec::new()
                } else {
                    table.bloom_hashes()?
                };
                Ok((Arc::clone(table), hashes))
            })
            .collect()
    }

    // Called under the version publication lock. Release obsolete bitmaps
    // before charging new slices, including when compaction shrinks the budget.
    pub(super) fn install_elastic<'a>(
        &self,
        version: &Version,
        retired: impl Iterator<Item = &'a Arc<Table>>,
        prepared: PreparedBlooms,
    ) {
        let BloomPolicy::ElasticBf {
            avg_bits_per_key,
            num_slices,
            max_bits_per_key,
        } = self.config.bloom_policy
        else {
            return;
        };
        for table in retired {
            if let TableBloom::Sliced(filter) = &mut *table.bloom.write() {
                filter.truncate(0);
            }
        }
        let live = version.levels.iter().flatten();
        let budget = byte_budget(
            live.clone().map(|table| table.meta.entries).sum(),
            avg_bits_per_key,
        );
        let mut used: usize = live
            .clone()
            .map(|table| table.bloom.read().memory_bytes())
            .sum();
        let slice_bpk = max_bits_per_key / f64::from(num_slices);
        if used > budget {
            for table in live {
                if let TableBloom::Sliced(filter) = &mut *table.bloom.write() {
                    let cost = slice_bytes(table, slice_bpk);
                    let trim = (used - budget)
                        .div_ceil(cost)
                        .min(usize::from(filter.active_slices()));
                    filter.truncate(filter.active_slices() - trim as u8);
                    used -= trim * cost;
                    if used <= budget {
                        break;
                    }
                }
            }
        }
        let initial = (avg_bits_per_key / slice_bpk).floor() as u8;
        for (table, hashes) in prepared {
            let cost = slice_bytes(&table, slice_bpk);
            let active = usize::from(initial).min((budget - used) / cost) as u8;
            let mut filter = SlicedBloom::default();
            filter.grow(table.meta.entries as usize, slice_bpk, active, &hashes);
            *table.bloom.write() = TableBloom::Sliced(filter);
            used += usize::from(active) * cost;
        }
    }
}

impl DB {
    /// Rebuild live filters from physical entry counts. Blocked filters spend
    /// the configured budget down to the nearest complete cache line.
    pub fn rebalance_blooms(&self) -> Result<()> {
        self.rebalance_blooms_to_bytes(usize::MAX)
    }

    /// Apply a tighter shared byte cap, for example when comparing blocked
    /// filters to an allocation constrained to whole ElasticBF slices.
    pub fn rebalance_blooms_to_bytes(&self, cap: usize) -> Result<()> {
        let policy = self.inner.config.bloom_policy;
        let avg = match policy {
            BloomPolicy::Uniform => f64::from(self.inner.config.bloom_bits_per_key),
            BloomPolicy::Monkey { avg_bits_per_key } => avg_bits_per_key,
            BloomPolicy::ElasticBf { .. } => return self.rebalance_elastic_to_bytes(cap),
        };
        let state = self.inner.state.lock();
        let (entries, runs) = level_shape(&state.version);
        let total = entries.iter().sum();
        if total == 0 {
            return Ok(());
        }
        let lines = cap.min(byte_budget(total, avg)) / LINE_BYTES;
        let avg = (lines * LINE_BYTES * 8) as f64 / total as f64;
        let max_bpk = if policy == BloomPolicy::Uniform {
            f64::from(self.inner.config.bloom_bits_per_key)
        } else {
            MAX_BPK
        };
        let bpk = if policy == BloomPolicy::Uniform {
            vec![avg; entries.len()]
        } else {
            monkey_bits_per_level(avg, &weights(&entries, total), &runs, max_bpk)
        };
        let mut remaining = lines;
        let mut allocation: Vec<_> = state
            .version
            .levels
            .iter()
            .zip(bpk)
            .flat_map(|(tables, bpk)| {
                tables.iter().map(move |table| {
                    (
                        table,
                        table.meta.entries as f64 * bpk / (LINE_BYTES * 8) as f64,
                    )
                })
            })
            .map(|(table, proposed)| {
                let floor = (proposed.floor() as usize).min(remaining);
                remaining -= floor;
                (table, proposed.fract(), floor)
            })
            .collect();
        // Largest remainder apportionment charges each rounded line once and
        // leaves exact KKT-bypassed levels at zero whenever possible.
        allocation.sort_unstable_by(|a, b| {
            b.1.total_cmp(&a.1)
                .then_with(|| a.0.meta.id.cmp(&b.0.meta.id))
        });
        for (table, _, count) in &mut allocation {
            if remaining == 0 {
                break;
            }
            if *count < Bloom::line_count(table.meta.entries as usize, max_bpk) {
                *count += 1;
                remaining -= 1;
            }
        }
        // Free each old bit array before building its replacement. The
        // unfiltered interval accepts all keys and preserves lookup correctness.
        for (table, _, _) in &allocation {
            *table.bloom.write() = TableBloom::Blocked(Bloom::empty());
        }
        for (table, _, lines) in allocation {
            if lines == 0 {
                continue;
            }
            let effective_bpk = (lines * LINE_BYTES * 8) as f64 / table.meta.entries as f64;
            let mut bloom = Bloom::with_lines(lines, effective_bpk.min(max_bpk));
            for hash in table.bloom_hashes()? {
                bloom.insert_hash(hash);
            }
            *table.bloom.write() = TableBloom::Blocked(bloom);
        }
        Ok(())
    }

    /// Reallocate whole slices by marginal false-positive I/O saved per byte.
    /// A rebalance starts a fresh heat window.
    pub fn rebalance_elastic_blooms(&self) -> Result<()> {
        self.rebalance_elastic_to_bytes(usize::MAX)
    }

    fn rebalance_elastic_to_bytes(&self, cap: usize) -> Result<()> {
        let BloomPolicy::ElasticBf {
            avg_bits_per_key,
            num_slices,
            max_bits_per_key,
        } = self.inner.config.bloom_policy
        else {
            return Ok(());
        };
        let state = self.inner.state.lock();
        let tables: Vec<_> = state.version.levels.iter().flatten().collect();
        let mut remaining = cap.min(byte_budget(
            tables.iter().map(|table| table.meta.entries).sum(),
            avg_bits_per_key,
        ));
        let slice_bpk = max_bits_per_key / f64::from(num_slices);
        let heat: Vec<_> = tables
            .iter()
            .map(|table| {
                let mut bloom = table.bloom.write();
                if let TableBloom::Sliced(filter) = &mut *bloom {
                    filter.take_heat()
                } else {
                    *bloom = TableBloom::Sliced(SlicedBloom::default());
                    0
                }
            })
            .collect();
        let cold_start = heat.iter().all(|&accesses| accesses == 0);
        let decay = (-slice_bpk * FPR_EXPONENT).exp();
        let mut next: BinaryHeap<_> = tables
            .iter()
            .zip(heat)
            .enumerate()
            .map(|(index, (table, accesses))| {
                let cost = slice_bytes(table, slice_bpk);
                let heat = if cold_start {
                    table.meta.entries
                } else {
                    accesses
                };
                SliceChoice {
                    index,
                    cost,
                    gain: heat as f64 * (1.0 - decay) / cost as f64,
                }
            })
            .collect();
        let mut desired = vec![0; tables.len()];
        while let Some(mut choice) = next.pop() {
            if choice.cost > remaining {
                continue;
            }
            remaining -= choice.cost;
            desired[choice.index] += 1;
            if desired[choice.index] < num_slices {
                choice.gain *= decay;
                next.push(choice);
            }
        }
        for (&table, &active) in tables.iter().zip(&desired) {
            if let TableBloom::Sliced(filter) = &mut *table.bloom.write() {
                filter.truncate(active);
            }
        }
        for (&table, active) in tables.iter().zip(desired) {
            let mut bloom = table.bloom.write();
            let TableBloom::Sliced(filter) = &mut *bloom else {
                unreachable!()
            };
            if active > filter.active_slices() {
                let hashes = table.bloom_hashes()?;
                filter.grow(table.meta.entries as usize, slice_bpk, active, &hashes);
            }
        }
        Ok(())
    }

    pub fn bloom_stats_by_level(&self) -> Vec<LevelBloomStat> {
        let state = self.inner.state.lock();
        state
            .version
            .levels
            .iter()
            .enumerate()
            .map(|(level, tables)| {
                let entries = tables.iter().map(|table| table.meta.entries).sum();
                let memory_bytes = tables
                    .iter()
                    .map(|table| table.bloom.read().memory_bytes() as u64)
                    .sum();
                let bits_per_key = if entries == 0 {
                    0.0
                } else {
                    memory_bytes as f64 * 8.0 / entries as f64
                };
                LevelBloomStat {
                    level,
                    runs: state.version.run_count(level),
                    entries,
                    memory_bytes,
                    bits_per_key,
                }
            })
            .collect()
    }

    pub fn elastic_slice_histogram(&self) -> Vec<(u64, u8, u64)> {
        let state = self.inner.state.lock();
        state
            .version
            .levels
            .iter()
            .flatten()
            .filter_map(|table| {
                let bloom = table.bloom.read();
                if let TableBloom::Sliced(filter) = &*bloom {
                    Some((table.meta.id, filter.active_slices(), filter.accesses()))
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn sstable_bloom_stats(&self) -> Vec<TableBloomStat> {
        let state = self.inner.state.lock();
        state
            .version
            .levels
            .iter()
            .flatten()
            .map(|table| TableBloomStat {
                id: table.meta.id,
                entries: table.meta.entries,
                memory_bytes: table.bloom.read().memory_bytes() as u64,
            })
            .collect()
    }
}

fn slice_bytes(table: &Table, bits_per_key: f64) -> usize {
    Bloom::line_count(table.meta.entries as usize, bits_per_key) * LINE_BYTES
}

struct SliceChoice {
    index: usize,
    cost: usize,
    gain: f64,
}

impl Ord for SliceChoice {
    fn cmp(&self, other: &Self) -> Ordering {
        self.gain
            .total_cmp(&other.gain)
            .then_with(|| other.index.cmp(&self.index))
    }
}

impl PartialOrd for SliceChoice {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for SliceChoice {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for SliceChoice {}
