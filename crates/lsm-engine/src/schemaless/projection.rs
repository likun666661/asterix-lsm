use std::collections::HashMap;
use std::sync::Arc;

use super::assemble::VariantColumns;
use super::shared::{SharedBucket, bucket_for};
use super::{CellRef, ColumnId, Leaf, PathStep, TypedColumn, VariantTag};
use crate::{ReadOrigin, Result};

impl Leaf {
    /// Physical typed column IDs needed for exact-path projections.
    /// SharedData is addressed separately by bucket and loaded on demand.
    pub fn column_ids_for_paths(&self, paths: &[&[PathStep]]) -> Vec<ColumnId> {
        let mut ids = Vec::new();
        for path in paths {
            ids.extend(
                self.zero
                    .schema
                    .variants(path)
                    .filter_map(|(_, id)| (self.zero.columns[id].present_count != 0).then_some(id)),
            );
        }
        if let Some(overflow) = self.zero.legacy_overflow()
            && paths
                .iter()
                .any(|path| self.zero.overflow_may_affect_value(path))
        {
            ids.push(overflow);
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Coalesce reads and retain the decoded pages, including without a cache.
    pub fn typed_projection(&self, columns: Vec<ColumnId>) -> Result<TypedProjection<'_>> {
        Ok(TypedProjection {
            leaf: self,
            columns: self.load_columns(columns, ReadOrigin::Query)?,
            buckets: HashMap::new(),
        })
    }

    /// Sorted, unique ordinals from the selection that are currently live.
    pub fn live_selection(&self, selected: Option<&[u16]>) -> Result<Vec<u16>> {
        let selected = self.checked_selection(selected)?;
        Ok(self
            .live_ordinals(selected.as_deref())
            .filter(|&row| self.is_live(row))
            .map(|row| row as u16)
            .collect())
    }

    /// Exact live type counts for a scalar path when Page Zero supplies all
    /// the information. Missing paths have no type entry.
    pub fn page_zero_type_counts(&self, path: &[PathStep]) -> Option<Vec<(&'static str, usize)>> {
        self.page_zero_type_summary(path)
            .map(|summary| summary.counts)
    }

    /// Return type counts and the live row count from the same bitmap read.
    pub fn page_zero_type_summary(&self, path: &[PathStep]) -> Option<PageZeroTypeSummary> {
        if path.contains(&PathStep::Each) || self.zero.overflow_may_affect_value(path) {
            return None;
        }
        let live = self.live_row_count();
        let mut counts = Vec::new();
        for (tag, id) in self.zero.schema.variants(path) {
            let present = self.zero.columns[id].present_count;
            let present = if live == self.zero.live_rows {
                present
            } else if present == self.zero.live_rows {
                live
            } else if present == 0 {
                0
            } else {
                return None;
            };
            if present != 0 {
                counts.push((tag.json_type(), present));
            }
        }
        Some(PageZeroTypeSummary {
            live_rows: live,
            counts,
        })
    }
}

/// Metadata-only type counts. The difference between live rows and the sum
/// of the counts is the number of rows with a missing path.
pub struct PageZeroTypeSummary {
    pub live_rows: usize,
    pub counts: Vec<(&'static str, usize)>,
}

/// A leaf’s retained typed pages and lazily opened SharedData buckets.
pub struct TypedProjection<'a> {
    leaf: &'a Leaf,
    columns: Vec<(ColumnId, Arc<TypedColumn>)>,
    buckets: HashMap<usize, Option<Arc<SharedBucket>>>,
}

impl TypedProjection<'_> {
    pub fn variant<'p>(&mut self, path: &'p [PathStep], kind: VariantTag) -> Result<TypedPath<'p>> {
        let id = self.leaf.zero.typed_variant(path, kind);
        let mut column = id
            .filter(|&id| self.leaf.zero.columns[id].present_count != 0)
            .map(|id| self.column(id))
            .transpose()?;
        let mut legacy = None;
        if self.leaf.zero.overflow_may_affect_value(path) {
            if let Some(id) = self.leaf.zero.legacy_overflow() {
                legacy = Some(self.column(id)?);
            } else if id.is_none() {
                let id = bucket_for(path);
                let bucket = match self.buckets.entry(id) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(self.leaf.read_bucket(id, ReadOrigin::Query)?)
                    }
                };
                if let Some(bucket) = bucket {
                    column = bucket.lookup(path, kind)?.map(Arc::new);
                }
            }
        }
        Ok(TypedPath(VariantColumns {
            column,
            legacy,
            path,
            kind,
        }))
    }

    fn column(&self, id: ColumnId) -> Result<Arc<TypedColumn>> {
        match self.columns.binary_search_by_key(&id, |&(id, _)| id) {
            Ok(index) => Ok(Arc::clone(&self.columns[index].1)),
            Err(_) => self.leaf.read(id, ReadOrigin::Query),
        }
    }
}

/// One exact-path variant. Repeated values are visited in array coordinate
/// order. Callers can obtain live ordinals with [Leaf::live_selection].
pub struct TypedPath<'a>(VariantColumns<'a>);

impl TypedPath<'_> {
    /// A direct slice is available when no legacy overflow needs to be merged.
    pub fn column(&self) -> Option<&Arc<TypedColumn>> {
        self.0
            .legacy
            .is_none()
            .then_some(self.0.column.as_ref())
            .flatten()
    }

    pub fn is_empty(&self) -> bool {
        self.0.column.is_none() && self.0.legacy.is_none()
    }

    pub fn visit_row(&self, row: usize, visit: impl FnMut(&[u32], CellRef<'_>)) -> Result<()> {
        self.0.visit_row(row, visit)
    }
}
