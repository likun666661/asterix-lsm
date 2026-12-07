#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum Zone {
    #[default]
    Empty,
    Bounds(i64, i64),
    Unknown,
}

impl Zone {
    pub(crate) fn add(&mut self, value: i64) {
        self.union(Self::Bounds(value, value));
    }

    pub(crate) fn union(&mut self, other: Self) {
        *self = match (*self, other) {
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
            (Self::Empty, zone) | (zone, Self::Empty) => zone,
            (Self::Bounds(lo, hi), Self::Bounds(other_lo, other_hi)) => {
                Self::Bounds(lo.min(other_lo), hi.max(other_hi))
            }
        };
    }

    pub(crate) fn bounds(self) -> Option<(i64, i64)> {
        match self {
            Self::Bounds(lo, hi) => Some((lo, hi)),
            _ => None,
        }
    }

    pub(crate) fn overlaps(self, min: Option<i64>, max: Option<i64>) -> bool {
        self.bounds().is_none_or(|(lo, hi)| {
            min.is_none_or(|min| hi >= min) && max.is_none_or(|max| lo <= max)
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterScanMode {
    ReconcileNewer,
    PruneOverlapOnly,
    PruneWithBitmap,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ScanStats {
    pub components_total: u64,
    pub components_pruned: u64,
    pub components_scanned: u64,
    pub entries_scanned: u64,
    pub entries_bitmap_skipped: u64,
    /// Data blocks fetched from the file, excluding decoded-cache hits.
    pub blocks_read: u64,
}
