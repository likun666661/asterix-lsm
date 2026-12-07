use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use lsm_engine::{CompactionFilter, DB, LookupStats, Result};

use crate::dataset::{IndexRow, RepairCounters};
use crate::query::validate;
use crate::{Bounds, Dataset, MaintenanceStrategy, Navigation};

#[derive(Clone, Copy, Debug, Default)]
pub struct RepairStats {
    pub candidates: usize,
    pub removed: usize,
    pub pki: LookupStats,
    pub elapsed: Duration,
}

impl Dataset {
    /// Validate a stable secondary snapshot and retire obsolete keys with
    /// tombstones so an older secondary version cannot reappear after merging.
    pub fn repair_secondary(&self) -> Result<RepairStats> {
        let mut healthy = self.healthy.write();
        Self::check(*healthy)?;
        if self.strategy == MaintenanceStrategy::Eager {
            return Ok(RepairStats::default());
        }
        let started = Instant::now();
        let mut rows = self.index_rows(Bounds::ALL)?;
        rows.sort_unstable_by_key(|row| row.id);
        let (keep, pki) = validate(&self.pki, &rows, Navigation::BatchedStateful, true)?;
        let mut stats = RepairStats {
            candidates: rows.len(),
            pki,
            ..RepairStats::default()
        };
        for (row, keep) in rows.into_iter().zip(keep) {
            if !keep {
                if let Err(error) = self.secondary.delete(&row.key) {
                    *healthy = false;
                    return Err(error);
                }
                stats.removed += 1;
            }
        }
        stats.elapsed = started.elapsed();
        self.repair_counters
            .nanos
            .fetch_add(stats.elapsed.as_nanos() as u64, Relaxed);
        Ok(stats)
    }
}

pub(crate) fn merge_filter(pki: Arc<DB>, counters: Arc<RepairCounters>) -> Arc<CompactionFilter> {
    Arc::new(move |entries| {
        let started = Instant::now();
        let mut rows = entries
            .iter()
            .enumerate()
            .map(|(pos, (key, value))| IndexRow::decode(key.clone(), value).map(|row| (pos, row)))
            .collect::<Result<Vec<_>>>()?;
        rows.sort_unstable_by_key(|(_, row)| row.id);
        let (positions, rows): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
        let (keep, _) = validate(&pki, &rows, Navigation::BatchedStateful, true)?;
        let mut result = vec![true; entries.len()];
        for (pos, keep) in positions.into_iter().zip(keep) {
            result[pos] = keep;
        }
        counters
            .merge_rejected
            .fetch_add(result.iter().filter(|&&keep| !keep).count() as u64, Relaxed);
        counters
            .nanos
            .fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        Ok(result)
    })
}
