use lsm_engine::{DB, FilterScanMode, LookupResult, LookupStats, Result, ScanStats};

use crate::dataset::IndexRow;
use crate::record::{END, key, sequence};
use crate::{Dataset, MaintenanceStrategy, Tweet};

const BATCH_BYTES: usize = 256 << 10;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Bounds {
    pub min: Option<i64>,
    pub max: Option<i64>,
}

impl Bounds {
    pub const ALL: Self = Self {
        min: None,
        max: None,
    };
    pub const EMPTY: Self = Self {
        min: Some(1),
        max: Some(0),
    };

    pub fn closed(min: i64, max: i64) -> Self {
        Self {
            min: Some(min),
            max: Some(max),
        }
    }
    pub fn is_empty(self) -> bool {
        self.min.zip(self.max).is_some_and(|(lo, hi)| lo > hi)
    }
    pub fn contains(self, value: i64) -> bool {
        self.min.is_none_or(|min| value >= min) && self.max.is_none_or(|max| value <= max)
    }

    pub(crate) fn intersect(&mut self, other: Self) {
        if let Some(min) = other.min {
            self.min = Some(self.min.map_or(min, |old| old.max(min)));
        }
        if let Some(max) = other.max {
            self.max = Some(self.max.map_or(max, |old| old.min(max)));
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ValidationMode {
    Direct,
    #[default]
    Timestamp,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Navigation {
    NaiveSorted,
    Batched,
    #[default]
    BatchedStateful,
}

impl Navigation {
    fn get(self, db: &DB, keys: &[&[u8]]) -> Result<LookupResult> {
        match self {
            Self::NaiveSorted => db.multi_get_naive(keys),
            Self::Batched => db.multi_get_batched(keys, BATCH_BYTES, false),
            Self::BatchedStateful => db.multi_get_batched(keys, BATCH_BYTES, true),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct QueryStats {
    pub index_candidates: usize,
    pub primary: LookupStats,
    pub pki: LookupStats,
}

impl Dataset {
    pub fn full_scan(&self) -> Result<Vec<Tweet>> {
        let healthy = self.healthy.read();
        Self::check(*healthy)?;
        self.primary
            .scan(b"", END)?
            .into_iter()
            .map(|(key, value)| Tweet::decode(&key, value))
            .collect()
    }

    pub fn range_scan(&self, bounds: Bounds) -> Result<(Vec<Tweet>, ScanStats)> {
        let healthy = self.healthy.read();
        Self::check(*healthy)?;
        let mode = match self.strategy {
            MaintenanceStrategy::Eager => FilterScanMode::PruneOverlapOnly,
            MaintenanceStrategy::Validation => FilterScanMode::ReconcileNewer,
            MaintenanceStrategy::MutableBitmap => FilterScanMode::PruneWithBitmap,
        };
        let (rows, stats) = self.primary.scan_filtered(bounds.min, bounds.max, mode)?;
        let rows = rows
            .into_iter()
            .map(|(key, value)| Tweet::decode(&key, value))
            .filter(|row| {
                row.as_ref().is_err()
                    || row
                        .as_ref()
                        .is_ok_and(|row| bounds.contains(row.created_ts))
            })
            .collect::<Result<_>>()?;
        Ok((rows, stats))
    }

    pub fn query_users(
        &self,
        bounds: Bounds,
        navigation: Navigation,
        validation: ValidationMode,
    ) -> Result<(Vec<Tweet>, QueryStats)> {
        let healthy = self.healthy.read();
        Self::check(*healthy)?;
        let mut candidates = self.index_rows(bounds)?;
        candidates.sort_unstable_by_key(|row| row.id);
        let mut stats = QueryStats {
            index_candidates: candidates.len(),
            ..QueryStats::default()
        };
        if self.strategy != MaintenanceStrategy::Eager && validation == ValidationMode::Timestamp {
            let (keep, pki) = validate(&self.pki, &candidates, navigation, false)?;
            stats.pki = pki;
            candidates = candidates
                .into_iter()
                .zip(keep)
                .filter_map(|(row, keep)| keep.then_some(row))
                .collect();
        }
        candidates.dedup_by_key(|row| row.id);
        let keys: Vec<_> = candidates.iter().map(|row| key(row.id)).collect();
        let (values, primary) = navigation.get(&self.primary, &key_slices(&keys))?;
        stats.primary = primary;
        let mut rows = Vec::new();
        for (pk, value) in keys.iter().zip(values) {
            if let Some(value) = value {
                let row = Tweet::decode(pk, value)?;
                if bounds.contains(row.user_id) {
                    rows.push(row);
                }
            }
        }
        Ok((rows, stats))
    }

    pub fn query_users_index_only(&self, bounds: Bounds) -> Result<(Vec<(i64, i64)>, QueryStats)> {
        let healthy = self.healthy.read();
        Self::check(*healthy)?;
        let mut candidates = self.index_rows(bounds)?;
        candidates.sort_unstable_by_key(|row| row.id);
        let mut stats = QueryStats {
            index_candidates: candidates.len(),
            ..QueryStats::default()
        };
        let rows = if self.strategy == MaintenanceStrategy::Eager {
            candidates
                .into_iter()
                .map(|row| (row.id, row.user))
                .collect()
        } else {
            let (keep, pki) = validate(&self.pki, &candidates, Navigation::BatchedStateful, false)?;
            stats.pki = pki;
            candidates
                .into_iter()
                .zip(keep)
                .filter_map(|(row, keep)| keep.then_some((row.id, row.user)))
                .collect()
        };
        Ok((rows, stats))
    }
}

fn key_slices(keys: &[[u8; 8]]) -> Vec<&[u8]> {
    keys.iter().map(|key| key.as_slice()).collect()
}

pub(crate) fn validate(
    pki: &DB,
    candidates: &[IndexRow],
    navigation: Navigation,
    skip_unchanged: bool,
) -> Result<(Vec<bool>, LookupStats)> {
    let pending: Vec<_> = candidates
        .iter()
        .enumerate()
        .filter_map(|(pos, row)| {
            let pk = key(row.id);
            (!skip_unchanged || pki.may_have_newer(&pk, row.stamp.pki)).then_some((pos, pk))
        })
        .collect();
    let mut keys: Vec<_> = pending.iter().map(|(_, key)| *key).collect();
    keys.dedup();
    let (values, stats) = navigation.get(pki, &key_slices(&keys))?;
    let sequences = values
        .iter()
        .map(|value| value.as_deref().map(sequence).transpose())
        .collect::<Result<Vec<_>>>()?;
    let mut keep = vec![true; candidates.len()];
    let mut slot = 0;
    for (pos, pk) in pending {
        while keys[slot] < pk {
            slot += 1;
        }
        keep[pos] = sequences[slot] == Some(candidates[pos].stamp.primary);
    }
    Ok((keep, stats))
}
