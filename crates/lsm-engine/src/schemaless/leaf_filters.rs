//! Optional in-memory filters for immutable AMAX column values.

use crate::filters::{
    AerisFilter, BlockedBloom, MementoFilter, PointFilter, Proteus, RangeFilter, Snarf, SuRF,
    SuffixMode,
};
use crate::{Error, Result};

use super::{CellRef, Leaf, MutableBitmap, PathStep, Table, VariantTag};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeafFilterKind {
    None,
    BlockedBloom,
    SurfHash,
    SurfReal,
    Proteus,
    Snarf,
    Memento,
    Aeris,
}

impl LeafFilterKind {
    fn suffix(self) -> SuffixMode {
        match self {
            Self::SurfHash => SuffixMode::Hash(16),
            _ => SuffixMode::Real(16),
        }
    }
}

enum LeafFilter {
    Static(Box<dyn RangeFilter>),
    Aeris(Box<AerisFilter>),
}

impl LeafFilter {
    fn filter(&self) -> &dyn RangeFilter {
        match self {
            Self::Static(filter) => &**filter,
            Self::Aeris(filter) => &**filter,
        }
    }
}

/// Companion index for one path, one type and one opened table. The mutable
/// bitmap only removes values, so pruning stays conservative after deletes.
pub struct TableLeafFilters {
    leaves: Vec<LeafFilter>,
    kind: VariantTag,
    path: Vec<PathStep>,
    table: std::sync::Weak<MutableBitmap>,
}

fn ordered(value: i64) -> u64 {
    (value as u64) ^ (1 << 63)
}

impl TableLeafFilters {
    pub fn build_int64(
        table: &Table,
        path: &[PathStep],
        kind: LeafFilterKind,
        bits_per_key: f64,
        max_range: u64,
    ) -> Result<Self> {
        let mut index = Self::new(table, path, VariantTag::Int64);
        if kind == LeafFilterKind::None {
            return Ok(index);
        }
        for leaf in table.leaves() {
            let mut keys = Vec::new();
            visit_values(leaf, path, VariantTag::Int64, |cell| {
                if let CellRef::Int64(value) = cell {
                    keys.push(ordered(value));
                }
            })?;
            keys.sort_unstable();
            keys.dedup();
            let filter: Box<dyn RangeFilter> = match kind {
                LeafFilterKind::BlockedBloom => {
                    Box::new(BlockedBloom::build_u64(&keys, bits_per_key))
                }
                LeafFilterKind::SurfHash | LeafFilterKind::SurfReal => {
                    Box::new(SuRF::build_u64(&keys, kind.suffix(), bits_per_key))
                }
                LeafFilterKind::Proteus => {
                    Box::new(Proteus::build_for_range(&keys, bits_per_key, max_range))
                }
                LeafFilterKind::Snarf => Box::new(Snarf::build(&keys, bits_per_key)),
                LeafFilterKind::Memento => {
                    Box::new(MementoFilter::build(&keys, bits_per_key, max_range))
                }
                LeafFilterKind::Aeris => {
                    index
                        .leaves
                        .push(LeafFilter::Aeris(Box::new(AerisFilter::build(
                            &keys,
                            bits_per_key,
                            max_range,
                        ))));
                    continue;
                }
                LeafFilterKind::None => unreachable!(),
            };
            index.leaves.push(LeafFilter::Static(filter));
        }
        Ok(index)
    }

    pub fn build_str(
        table: &Table,
        path: &[PathStep],
        kind: LeafFilterKind,
        bits_per_key: f64,
    ) -> Result<Self> {
        let mut index = Self::new(table, path, VariantTag::Str);
        match kind {
            LeafFilterKind::None => return Ok(index),
            LeafFilterKind::BlockedBloom | LeafFilterKind::SurfHash | LeafFilterKind::SurfReal => {}
            _ => {
                return Err(Error::InvalidConfig(
                    "string column filters require BlockedBloom or SuRF",
                ));
            }
        }
        for leaf in table.leaves() {
            let mut keys = Vec::new();
            visit_values(leaf, path, VariantTag::Str, |cell| {
                if let CellRef::Str(value) = cell {
                    keys.push(value.as_bytes().to_vec());
                }
            })?;
            keys.sort_unstable();
            keys.dedup();
            let filter: Box<dyn RangeFilter> = if kind == LeafFilterKind::BlockedBloom {
                Box::new(BlockedBloom::build(&keys, bits_per_key))
            } else {
                Box::new(SuRF::build_for_budget(&keys, kind.suffix(), bits_per_key))
            };
            index.leaves.push(LeafFilter::Static(filter));
        }
        Ok(index)
    }

    fn new(table: &Table, path: &[PathStep], kind: VariantTag) -> Self {
        Self {
            leaves: Vec::new(),
            kind,
            path: path.to_vec(),
            table: std::sync::Arc::downgrade(&table.bitmap),
        }
    }

    pub fn may_contain_int64_range(&self, leaf_idx: usize, low: i64, high: i64) -> bool {
        low <= high
            && (self.kind != VariantTag::Int64
                || self.leaves.get(leaf_idx).is_none_or(|filter| {
                    filter
                        .filter()
                        .may_contain_range_u64(ordered(low), ordered(high))
                }))
    }

    pub fn may_contain_str(&self, leaf_idx: usize, value: &str) -> bool {
        self.kind != VariantTag::Str
            || self
                .leaves
                .get(leaf_idx)
                .is_none_or(|filter| filter.filter().may_contain_bytes(value.as_bytes()))
    }

    pub fn adapt_int64_range(&mut self, leaf_idx: usize, low: i64, high: i64) -> bool {
        match self.leaves.get_mut(leaf_idx) {
            Some(LeafFilter::Aeris(filter)) => filter.adapt_range(ordered(low), ordered(high)),
            _ => false,
        }
    }

    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.leaves.capacity() * size_of::<LeafFilter>()
            + self.path.capacity() * size_of::<PathStep>()
            + self
                .path
                .iter()
                .map(|step| match step {
                    PathStep::Field(name) => name.len(),
                    PathStep::Each => 0,
                })
                .sum::<usize>()
            + self
                .leaves
                .iter()
                .map(LeafFilter::filter)
                .map(PointFilter::memory_bytes)
                .sum::<usize>()
    }
}

/// Visit physical values so an independent live-row view cannot invalidate a
/// filter. Typed projections include SharedData and legacy overflow paths.
pub(crate) fn visit_values(
    leaf: &Leaf,
    path: &[PathStep],
    kind: VariantTag,
    mut visit: impl FnMut(CellRef<'_>),
) -> Result<()> {
    let mut projection = leaf.typed_projection(Vec::new())?;
    let values = projection.variant(path, kind)?;
    for row in 0..leaf.zero.row_count {
        values.visit_row(row, |_, cell| visit(cell))?;
    }
    Ok(())
}

impl Table {
    /// Exact live row ordinals, applying the companion filter before reading
    /// column pages. An index for a different table, path or type is ignored.
    pub fn filter_int64_with_leaf_filters(
        &self,
        path: &[PathStep],
        low: i64,
        high: i64,
        filters: &TableLeafFilters,
    ) -> Result<Vec<(usize, Vec<u16>)>> {
        self.filter_leaves(
            path,
            VariantTag::Int64,
            filters,
            |i| filters.may_contain_int64_range(i, low, high),
            |leaf| leaf.filter_int64(path, Some(low), Some(high)),
        )
    }

    pub fn filter_str_with_leaf_filters(
        &self,
        path: &[PathStep],
        value: &str,
        filters: &TableLeafFilters,
    ) -> Result<Vec<(usize, Vec<u16>)>> {
        self.filter_leaves(
            path,
            VariantTag::Str,
            filters,
            |i| filters.may_contain_str(i, value),
            |leaf| leaf.filter_str_eq_selected(path, value, None),
        )
    }

    fn filter_leaves(
        &self,
        path: &[PathStep],
        kind: VariantTag,
        filters: &TableLeafFilters,
        mut probe: impl FnMut(usize) -> bool,
        mut scan: impl FnMut(&Leaf) -> Result<Vec<u16>>,
    ) -> Result<Vec<(usize, Vec<u16>)>> {
        let use_filters = filters.kind == kind
            && filters.path == path
            && filters.table.as_ptr() == std::sync::Arc::as_ptr(&self.bitmap);
        let mut matches = Vec::new();
        for (i, leaf) in self.leaves().iter().enumerate() {
            if !use_filters || probe(i) {
                let mut rows = scan(leaf)?;
                rows.retain(|&row| leaf.is_live(usize::from(row)));
                if !rows.is_empty() {
                    matches.push((i, rows));
                }
            }
        }
        Ok(matches)
    }
}
