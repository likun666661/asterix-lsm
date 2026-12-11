use std::borrow::Cow;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap};
use std::iter::Enumerate;
use std::sync::Arc;
use std::vec::IntoIter;

use super::assemble::VariantColumns;
use super::typed::CellRef;
use super::{
    Document, ExactStringSet, JsonValue, Leaf, LookupHit, PathStep, RowMeta, Table, TableBitmap,
    VariantTag,
};
use crate::{Result, bitmap::is_deleted};

/// Immutable row-major snapshot sorted by primary key.
pub struct MemComponent {
    docs: Vec<Document>,
}

impl MemComponent {
    pub fn new(mut docs: Vec<Document>) -> Self {
        // Reverse input order so stable sorting keeps the last equally ranked
        // version, as if the input documents were separate runs in that order.
        docs.reverse();
        docs.sort_by(|a, b| {
            a.key
                .cmp(&b.key)
                .then_with(|| (b.seq, b.value.is_none()).cmp(&(a.seq, a.value.is_none())))
        });
        docs.dedup_by(|a, b| a.key == b.key);
        Self { docs }
    }

    /// Merge already sorted mem winners. A batch row dominated by a durable
    /// version can be dropped because that version survives every compaction.
    pub(super) fn merge_visible(previous: Option<&Self>, batch: Self, dominated: &[bool]) -> Self {
        let mut older = previous
            .into_iter()
            .flat_map(|mem| mem.docs.iter())
            .peekable();
        let mut docs = Vec::with_capacity(older.size_hint().1.unwrap_or(0) + batch.docs.len());
        for (doc, &dominated) in batch.docs.into_iter().zip(dominated) {
            if dominated {
                continue;
            }
            while older.peek().is_some_and(|old| old.key < doc.key) {
                docs.push(older.next().unwrap().clone());
            }
            if older.peek().is_some_and(|old| old.key == doc.key) {
                let old = older.next().unwrap();
                if (old.seq, old.value.is_none()) > (doc.seq, doc.value.is_none()) {
                    docs.push(old.clone());
                    continue;
                }
            }
            docs.push(doc);
        }
        docs.extend(older.cloned());
        Self { docs }
    }

    pub fn documents(&self) -> &[Document] {
        &self.docs
    }

    pub fn min_key(&self) -> Option<&[u8]> {
        self.docs.first().map(|doc| doc.key.as_slice())
    }

    pub fn max_key(&self) -> Option<&[u8]> {
        self.docs.last().map(|doc| doc.key.as_slice())
    }

    pub fn len(&self) -> usize {
        self.docs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    pub fn lookup_key(&self, key: &[u8]) -> Option<LookupHit> {
        let ordinal = self
            .docs
            .binary_search_by(|doc| doc.key.as_slice().cmp(key))
            .ok()?;
        let doc = &self.docs[ordinal];
        Some(LookupHit {
            ordinal,
            seq: doc.seq,
            live: doc.value.is_some(),
        })
    }

    fn overlaps(&self, min: &[u8], max: &[u8]) -> bool {
        let first = self.docs.partition_point(|doc| doc.key.as_slice() < min);
        self.docs
            .get(first)
            .is_some_and(|doc| doc.key.as_slice() <= max)
    }
}

impl From<&[Document]> for MemComponent {
    fn from(docs: &[Document]) -> Self {
        Self::new(docs.to_vec())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReconcileMode {
    #[default]
    LazyBatched,
    EagerCursor,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReconcileStats {
    pub total_disk_leaves: usize,
    /// Leaves with no surviving rows whose column pages were never requested.
    pub fully_shadowed_leaves: usize,
    pub disjoint_fast_leaves: usize,
    pub surviving_disk_rows: usize,
    pub skipped_disk_rows: usize,
    pub surviving_mem_rows: usize,
}

/// A query view of immutable runs and an optional row-major snapshot.
/// On equally sequenced live versions, later runs take precedence, then mem.
pub struct ComponentStack<'a> {
    mem: Option<&'a MemComponent>,
    tables: &'a [&'a Table],
    mow_bitmaps: Option<&'a [Arc<TableBitmap>]>,
}

type SelectionVector = Vec<u16>;

/// Leaf selections from LazyBatched reconciliation. A whole leaf needs no
/// ordinal vector. Shadowed leaves never need their document columns read.
pub enum LiveLeafRows {
    Shadowed,
    Whole,
    Selected(Vec<u16>),
}

/// Intersect sorted, unique physical ordinals in place.
pub fn retain_ordinals(rows: &mut Vec<u16>, allowed: &[u16]) {
    let mut allowed = allowed.iter().copied().peekable();
    rows.retain(|row| {
        while allowed.peek().is_some_and(|next| next < row) {
            allowed.next();
        }
        allowed.peek() == Some(row)
    });
}

pub struct LiveSelections {
    /// Ordinals in the pinned MemComponent's sorted document slice.
    pub mem: Vec<usize>,
    /// One selection per leaf, in the same run and leaf order as the stack.
    pub disk: Vec<Vec<LiveLeafRows>>,
}

impl<'a> ComponentStack<'a> {
    pub fn new(mem: Option<&'a MemComponent>, tables: &'a [&'a Table]) -> Self {
        Self {
            mem,
            tables,
            mow_bitmaps: None,
        }
    }

    pub fn new_mow(
        mem: Option<&'a MemComponent>,
        tables: &'a [&'a Table],
        bitmaps: &'a [Arc<TableBitmap>],
    ) -> Self {
        assert_eq!(tables.len(), bitmaps.len());
        Self {
            mem,
            tables,
            mow_bitmaps: Some(bitmaps),
        }
    }

    /// Filter a reconciled snapshot by a text query. MOW uses immutable
    /// snapshot masks directly, while MOR resolves each key before filtering.
    pub fn eval_inverted(
        &self,
        path: &[PathStep],
        query: &crate::inverted::InvertedQuery,
        stats: &mut crate::inverted::InvertedIndexStats,
    ) -> Result<LiveSelections> {
        self.match_text(&[(path, query)], stats)
    }

    /// Evaluate conjunctive text predicates across the current snapshot.
    pub fn match_text(
        &self,
        predicates: &[(&[PathStep], &crate::inverted::InvertedQuery)],
        stats: &mut crate::inverted::InvertedIndexStats,
    ) -> Result<LiveSelections> {
        let mor = self
            .mow_bitmaps
            .is_none()
            .then(|| self.lazy_selections())
            .transpose()?;
        let mor_mem = mor.as_ref().map(|mor| {
            mor.mem
                .iter()
                .copied()
                .collect::<std::collections::HashSet<_>>()
        });
        let mem = self
            .mem
            .into_iter()
            .flat_map(|mem| mem.docs.iter().enumerate())
            .filter_map(|(row, doc)| {
                if mor_mem.as_ref().is_some_and(|mem| !mem.contains(&row)) {
                    return None;
                }
                let doc = doc.value.as_ref()?;
                predicates
                    .iter()
                    .all(|(path, query)| {
                        query.matches(|emit| super::tokenize_json_path(doc, path, emit))
                    })
                    .then_some(row)
            })
            .collect();
        let mut disk = Vec::with_capacity(self.tables.len());
        for (run, table) in self.tables.iter().enumerate() {
            let bitmap = self.mow_bitmaps.map(|bitmaps| bitmaps[run].as_ref());
            let (hits, covered) = table.intersect_inverted(predicates, bitmap, stats)?;
            let indexed = hits.is_some();
            let mut hits = hits.into_iter().flatten().peekable();
            let mut leaves = Vec::with_capacity(table.leaves().len());
            for (index, leaf) in table.leaves().iter().enumerate() {
                let seed = hits
                    .next_if(|(found, _)| *found == index)
                    .map(|(_, rows)| rows);
                let mor_rows = mor.as_ref().map(|mor| &mor.disk[run][index]);
                let rows = match (seed, mor_rows) {
                    (None, _) if indexed => Vec::new(),
                    (_, Some(LiveLeafRows::Shadowed)) => Vec::new(),
                    (Some(mut seed), Some(LiveLeafRows::Selected(rows))) => {
                        retain_ordinals(&mut seed, rows);
                        seed
                    }
                    (Some(seed), _) => seed,
                    (None, Some(LiveLeafRows::Selected(rows))) => rows.clone(),
                    (None, _) => match bitmap.and_then(|bitmap| bitmap.leaf(index)) {
                        Some(mask) => mask.live_ordinals(leaf).to_vec(),
                        None => leaf.live_selection(None)?,
                    },
                };
                let mut rows = rows;
                for ((path, query), covered) in predicates.iter().zip(&covered) {
                    if !covered && !rows.is_empty() {
                        rows = leaf.filter_text_selected(path, query, Some(&rows))?;
                    }
                }
                leaves.push(if rows.is_empty() {
                    LiveLeafRows::Shadowed
                } else {
                    LiveLeafRows::Selected(rows)
                });
            }
            disk.push(leaves);
        }
        Ok(LiveSelections { mem, disk })
    }

    pub fn count_inverted(
        &self,
        path: &[PathStep],
        query: &crate::inverted::InvertedQuery,
        stats: &mut crate::inverted::InvertedIndexStats,
    ) -> Result<usize> {
        if let Some(bitmaps) = self.mow_bitmaps {
            let mut count = self
                .mem
                .into_iter()
                .flat_map(|mem| mem.documents())
                .filter(|doc| {
                    doc.value.as_ref().is_some_and(|doc| {
                        query.matches(|emit| super::tokenize_json_path(doc, path, emit))
                    })
                })
                .count();
            for (table, bitmap) in self.tables.iter().zip(bitmaps) {
                if let Some(hits) = table.count_inverted(path, query, Some(bitmap), stats)? {
                    count += hits;
                } else {
                    for (index, leaf) in table.leaves().iter().enumerate() {
                        let rows = bitmap.leaf(index).map(|mask| mask.live_ordinals(leaf));
                        count += leaf.filter_text_selected(path, query, rows)?.len();
                    }
                }
            }
            return Ok(count);
        }
        let hits = self.eval_inverted(path, query, stats)?;
        Ok(hits.mem.len()
            + hits
                .disk
                .iter()
                .flatten()
                .map(|rows| match rows {
                    LiveLeafRows::Selected(rows) => rows.len(),
                    _ => 0,
                })
                .sum::<usize>())
    }

    pub fn is_mow(&self) -> bool {
        self.mow_bitmaps.is_some()
    }

    pub fn aggregate_str_counts(
        &self,
        path: &[PathStep],
        include_missing_as_null: bool,
        mode: ReconcileMode,
    ) -> Result<(BTreeMap<Option<String>, u64>, ReconcileStats)> {
        let mut counts = StringCounts::default();
        let stats = self.scan(
            mode,
            Scan::Aggregate(path, include_missing_as_null, &mut counts),
        )?;
        let mut groups: BTreeMap<_, _> = counts
            .groups
            .into_iter()
            .map(|(k, v)| (Some(k), v))
            .collect();
        if counts.missing != 0 {
            groups.insert(None, counts.missing);
        }
        Ok((groups, stats))
    }

    /// Group live string values after an integer lower bound and a string equality.
    /// Rows without a string at the group path contribute to the null group.
    pub fn aggregate_str_counts_filtered(
        &self,
        group: &[PathStep],
        time: &[PathStep],
        lower: i64,
        filter: &[PathStep],
        needle: &str,
    ) -> Result<BTreeMap<Option<String>, u64>> {
        let mut counts = StringCounts::default();
        let selections = self.lazy_selections()?;
        if let Some(mem) = self.mem {
            for ordinal in selections.mem {
                let doc = mem.docs[ordinal].value.as_ref().unwrap();
                if any_at(
                    doc,
                    time,
                    &mut |v| matches!(v, JsonValue::Int64(n) if *n >= lower),
                ) && any_at(
                    doc,
                    filter,
                    &mut |v| matches!(v, JsonValue::Str(s) if s == needle),
                ) {
                    let mut present = false;
                    any_at(doc, group, &mut |v| {
                        if let JsonValue::Str(s) = v {
                            counts.add(Some(s), 1);
                            present = true;
                        }
                        false
                    });
                    if !present {
                        counts.add(None, 1);
                    }
                }
            }
        }
        for (table, run) in self.tables.iter().zip(selections.disk) {
            for (index, (leaf, live)) in table.leaves().iter().zip(run).enumerate() {
                if matches!(live, LiveLeafRows::Shadowed)
                    || !table.may_contain_str_leaf(index, filter, needle)
                    || !table.may_contain_int_leaf(index, time, Some(lower), None)
                {
                    continue;
                }
                let selected = match &live {
                    LiveLeafRows::Shadowed => continue,
                    LiveLeafRows::Whole => None,
                    LiveLeafRows::Selected(rows) => Some(rows.as_slice()),
                };
                let recent = leaf.filter_int64_selected(time, Some(lower), None, selected)?;
                let matched = leaf.filter_str_eq_selected(filter, needle, Some(&recent))?;
                leaf.aggregate_str_counts(group, true, Some(&matched), &mut |key, count| {
                    counts.add(key, count);
                })?;
            }
        }
        let mut result: BTreeMap<_, _> = counts
            .groups
            .into_iter()
            .map(|(k, v)| (Some(k), v))
            .collect();
        if counts.missing != 0 {
            result.insert(None, counts.missing);
        }
        Ok(result)
    }

    pub fn count_distinct_str(
        &self,
        path: &[PathStep],
        mode: ReconcileMode,
    ) -> Result<(usize, ReconcileStats)> {
        let mut seen = ExactStringSet::default();
        let stats = self.scan(mode, Scan::Distinct(path, &mut seen))?;
        Ok((seen.len(), stats))
    }

    pub fn filter_int64_and_count_nonempty_str(
        &self,
        int_path: &[PathStep],
        lo: Option<i64>,
        hi: Option<i64>,
        str_path: &[PathStep],
        mode: ReconcileMode,
    ) -> Result<(usize, ReconcileStats)> {
        let mut count = 0;
        let stats = self.scan(mode, Scan::Filter(int_path, lo, hi, str_path, &mut count))?;
        Ok((count, stats))
    }

    pub fn count_rows_containing_str(
        &self,
        path: &[PathStep],
        needle: &str,
        mode: ReconcileMode,
    ) -> Result<(usize, ReconcileStats)> {
        let mut count = 0;
        let stats = self.scan(mode, Scan::Contains(path, needle, &mut count))?;
        Ok((count, stats))
    }

    /// Count defined tuples of each requested variant in input order.
    pub fn count_union_variants(
        &self,
        path: &[PathStep],
        variants: &[VariantTag],
        mode: ReconcileMode,
    ) -> Result<(Vec<usize>, ReconcileStats)> {
        let mut counts = vec![0; variants.len()];
        let stats = self.scan(mode, Scan::Variants(path, variants, &mut counts))?;
        Ok((counts, stats))
    }

    /// Assemble only the winning live version of an exact key.
    pub fn get_document(&self, key: &[u8]) -> Result<Option<JsonValue>> {
        if let Some(bitmaps) = self.mow_bitmaps {
            if let Some(mem) = self.mem
                && let Some(hit) = mem.lookup_key(key)
            {
                return Ok(mem.docs[hit.ordinal].value.clone());
            }
            for (table, bitmap) in self.tables.iter().zip(bitmaps).rev() {
                // A winning tombstone masks all physical live versions. A
                // lower-sequence tombstone can coexist with a surviving row.
                if let Some((leaf, hit)) = table.lookup_key(key)?
                    && hit.live
                    && !bitmap.is_deleted(leaf, hit.ordinal)
                {
                    return Ok(table.leaves()[leaf]
                        .assemble(&[hit.ordinal])?
                        .pop()
                        .unwrap());
                }
            }
            return Ok(None);
        }
        let mut best = self
            .mem
            .and_then(|mem| mem.lookup_key(key))
            .map(|hit| Version {
                source: self.tables.len(),
                leaf: 0,
                ordinal: hit.ordinal,
                seq: hit.seq,
                live: hit.live,
            });
        for (source, table) in self.tables.iter().enumerate() {
            if let Some((leaf, hit)) = table.lookup_key(key)? {
                let pos = table.leaves()[leaf].zero.first_pos as usize + hit.ordinal;
                let version = Version {
                    source,
                    leaf,
                    ordinal: hit.ordinal,
                    seq: hit.seq,
                    live: hit.live && !table.bitmap().is_deleted(pos),
                };
                if best.is_none_or(|best| version.rank() > best.rank()) {
                    best = Some(version);
                }
            }
        }
        let Some(best) = best.filter(|best| best.live) else {
            return Ok(None);
        };
        if let Some(table) = self.tables.get(best.source) {
            Ok(table.leaves()[best.leaf]
                .assemble(&[best.ordinal])?
                .pop()
                .unwrap())
        } else {
            Ok(self.mem.unwrap().docs[best.ordinal].value.clone())
        }
    }

    /// Count live winning versions without reading document columns.
    pub fn live_row_count(&self) -> Result<usize> {
        if let Some(bitmaps) = self.mow_bitmaps {
            return Ok(self
                .tables
                .iter()
                .zip(bitmaps)
                .map(|(table, bitmap)| bitmap.live_rows(table))
                .sum::<usize>()
                + self
                    .mem
                    .into_iter()
                    .flat_map(|mem| &mem.docs)
                    .filter(|doc| doc.value.is_some())
                    .count());
        }
        let masks = self.snapshot_bitmaps();
        let mut count = 0;
        self.merge_keys(&masks, None, None, |_, winner| {
            count += usize::from(winner.live);
        })?;
        Ok(count)
    }

    /// Assemble winners in primary-key order, retaining versioned tombstones
    /// so the result can be written as a run and merged with older runs.
    pub fn assemble_all(&self) -> Result<Vec<Document>> {
        let mut docs = Vec::new();
        let mut picks = self.per_leaf(Vec::<(usize, usize)>::new);
        let mut visit = |key: Cow<'a, [u8]>, version: Version| {
            let mut value = None;
            if version.live {
                if let Some(run) = picks.get_mut(version.source) {
                    run[version.leaf].push((docs.len(), version.ordinal));
                } else {
                    value = self.mem.unwrap().docs[version.ordinal].value.clone();
                }
            }
            docs.push(Document {
                key: key.into_owned(),
                seq: version.seq,
                value,
            });
        };
        if let Some(bitmaps) = self.mow_bitmaps {
            // Full export explicitly requests keys and versioned tombstones.
            let mut versions = BTreeMap::new();
            for (source, (table, bitmap)) in self.tables.iter().zip(bitmaps).enumerate() {
                for (leaf, disk) in table.leaves().iter().enumerate() {
                    for (ordinal, row) in disk.rows()?.into_iter().enumerate() {
                        if !row.live || !bitmap.is_deleted(leaf, ordinal) {
                            insert_version(
                                &mut versions,
                                Cow::Owned(row.key),
                                Version {
                                    source,
                                    leaf,
                                    ordinal,
                                    seq: row.seq,
                                    live: row.live,
                                },
                            );
                        }
                    }
                }
            }
            if let Some(mem) = self.mem {
                for (ordinal, doc) in mem.docs.iter().enumerate() {
                    insert_version(
                        &mut versions,
                        Cow::Borrowed(&doc.key),
                        Version {
                            source: self.tables.len(),
                            leaf: 0,
                            ordinal,
                            seq: doc.seq,
                            live: doc.value.is_some(),
                        },
                    );
                }
            }
            for (key, version) in versions {
                visit(key, version);
            }
        } else {
            self.merge_keys(&self.snapshot_bitmaps(), None, None, visit)?;
        }
        for (table, run) in self.tables.iter().zip(picks) {
            for (leaf, rows) in table.leaves().iter().zip(run) {
                if !rows.is_empty() {
                    let ordinals: Vec<_> = rows.iter().map(|&(_, ordinal)| ordinal).collect();
                    for ((index, _), value) in rows.into_iter().zip(leaf.assemble(&ordinals)?) {
                        docs[index].value = value;
                    }
                }
            }
        }
        Ok(docs)
    }

    pub fn lazy_selections(&self) -> Result<LiveSelections> {
        if let Some(bitmaps) = self.mow_bitmaps {
            let mem = self
                .mem
                .into_iter()
                .flat_map(|mem| mem.docs.iter().enumerate())
                .filter_map(|(row, doc)| doc.value.is_some().then_some(row))
                .collect();
            let disk = self
                .tables
                .iter()
                .zip(bitmaps)
                .map(|(table, bitmap)| {
                    table
                        .leaves()
                        .iter()
                        .enumerate()
                        .map(|(index, leaf)| match bitmap.leaf(index) {
                            Some(mask) if mask.live_rows() != 0 => {
                                LiveLeafRows::Selected(mask.live_ordinals(leaf).to_vec())
                            }
                            None if leaf.zero.live_rows != 0 => LiveLeafRows::Whole,
                            _ => LiveLeafRows::Shadowed,
                        })
                        .collect()
                })
                .collect();
            return Ok(LiveSelections { mem, disk });
        }
        let masks = self.snapshot_bitmaps();
        let bypass = self.disjoint_leaves(&masks);
        let mut disk = self.per_leaf(SelectionVector::new);
        let mut mem = Vec::new();
        self.merge_keys(&masks, Some(&bypass), None, |_, winner| {
            if winner.live {
                if let Some(run) = disk.get_mut(winner.source) {
                    run[winner.leaf].push(winner.ordinal as u16);
                } else {
                    mem.push(winner.ordinal);
                }
            }
        })?;
        let disk = self
            .tables
            .iter()
            .zip(disk)
            .zip(bypass)
            .map(|((table, run), bypass)| {
                table
                    .leaves()
                    .iter()
                    .zip(run)
                    .zip(bypass)
                    .map(|((leaf, rows), fast)| {
                        if fast && leaf.zero.live_rows != 0 {
                            LiveLeafRows::Whole
                        } else if rows.is_empty() {
                            LiveLeafRows::Shadowed
                        } else {
                            LiveLeafRows::Selected(rows)
                        }
                    })
                    .collect()
            })
            .collect();
        Ok(LiveSelections { mem, disk })
    }

    fn scan(&self, mode: ReconcileMode, mut scan: Scan<'_>) -> Result<ReconcileStats> {
        let mut stats = ReconcileStats::default();
        for leaf in self.tables.iter().flat_map(|table| table.leaves()) {
            stats.total_disk_leaves += 1;
            stats.skipped_disk_rows += leaf.zero.row_count;
        }
        if let Some(bitmaps) = self.mow_bitmaps {
            for value in self
                .mem
                .into_iter()
                .flat_map(|mem| &mem.docs)
                .filter_map(|doc| doc.value.as_ref())
            {
                stats.surviving_mem_rows += 1;
                scan.mem_row(value);
            }
            for (table, bitmap) in self.tables.iter().zip(bitmaps) {
                for (index, leaf) in table.leaves().iter().enumerate() {
                    let mask = bitmap.leaf(index);
                    let live = mask.map_or(leaf.zero.live_rows, |mask| mask.live_rows());
                    stats.surviving_disk_rows += live;
                    if live == 0 {
                        stats.fully_shadowed_leaves += 1;
                        continue;
                    }
                    stats.disjoint_fast_leaves += usize::from(mask.is_none());
                    if !scan.may_scan(table, index) {
                        continue;
                    }
                    if let Scan::Variants(path, variants, counts) = &mut scan
                        && let Some(summary) = leaf.count_union_variants_with_deleted(
                            path,
                            variants,
                            mask.map_or(&[], |mask| mask.deleted_ordinals()),
                        )?
                    {
                        for (count, add) in counts.iter_mut().zip(summary) {
                            *count += add;
                        }
                        continue;
                    }
                    scan.batch(leaf, mask.map(|mask| mask.live_ordinals(leaf)))?;
                }
            }
        } else if mode == ReconcileMode::LazyBatched {
            let selections = self.lazy_selections()?;
            stats.surviving_mem_rows = selections.mem.len();
            if let Some(mem) = self.mem {
                for ordinal in selections.mem {
                    scan.mem_row(mem.docs[ordinal].value.as_ref().unwrap());
                }
            }
            for (table, run) in self.tables.iter().zip(selections.disk) {
                for (index, (leaf, rows)) in table.leaves().iter().zip(run).enumerate() {
                    match rows {
                        LiveLeafRows::Shadowed => stats.fully_shadowed_leaves += 1,
                        LiveLeafRows::Whole => {
                            stats.disjoint_fast_leaves += 1;
                            stats.surviving_disk_rows += leaf.zero.live_rows;
                            if scan.may_scan(table, index) {
                                scan.batch(leaf, None)?;
                            }
                        }
                        LiveLeafRows::Selected(rows) => {
                            stats.surviving_disk_rows += rows.len();
                            let selected =
                                (rows.len() != leaf.zero.live_rows).then_some(rows.as_slice());
                            if scan.may_scan(table, index) {
                                scan.batch(leaf, selected)?;
                            }
                        }
                    }
                }
            }
        } else {
            self.merge_keys(
                &self.snapshot_bitmaps(),
                None,
                Some(&mut scan),
                |_, winner| {
                    if winner.live {
                        if winner.source == self.tables.len() {
                            stats.surviving_mem_rows += 1;
                        } else {
                            stats.surviving_disk_rows += 1;
                        }
                    }
                },
            )?;
        }
        stats.skipped_disk_rows -= stats.surviving_disk_rows;
        Ok(stats)
    }

    fn snapshot_bitmaps(&self) -> Vec<Vec<u64>> {
        self.tables
            .iter()
            .map(|table| table.bitmap().snapshot())
            .collect()
    }

    fn per_leaf<T>(&self, create: impl Fn() -> T) -> Vec<Vec<T>> {
        self.tables
            .iter()
            .map(|table| table.leaves().iter().map(|_| create()).collect())
            .collect()
    }

    fn disjoint_leaves(&self, masks: &[Vec<u64>]) -> Vec<Vec<bool>> {
        self.tables
            .iter()
            .enumerate()
            .map(|(source, table)| {
                table
                    .leaves()
                    .iter()
                    .map(|leaf| {
                        let min = leaf.zero.min_key();
                        let max = leaf.zero.max_key();
                        !self.mem.is_some_and(|mem| mem.overlaps(min, max))
                            && !self.tables.iter().enumerate().any(|(other, table)| {
                                other != source && overlaps(table.leaves(), min, max)
                            })
                            && !leaf_has_deletes(leaf, &masks[source])
                    })
                    .collect()
            })
            .collect()
    }

    fn merge_keys<'q>(
        &self,
        masks: &[Vec<u64>],
        bypass: Option<&[Vec<bool>]>,
        mut eager: Option<&mut Scan<'q>>,
        mut visit: impl FnMut(Cow<'a, [u8]>, Version),
    ) -> Result<()> {
        let mut cursors: Vec<_> = self
            .tables
            .iter()
            .enumerate()
            .map(|(source, table)| DiskCursor {
                table,
                mask: &masks[source],
                bypass: bypass.map(|runs| runs[source].as_slice()),
                next_leaf: 0,
                rows: Vec::new().into_iter().enumerate(),
                columns: Vec::new(),
            })
            .collect();
        let mut mem = self.mem.into_iter().flat_map(|mem| &mem.docs).enumerate();
        let mut queue = BinaryHeap::new();
        let mut advance = |source: usize,
                           cursors: &mut [DiskCursor<'_, 'q>],
                           queue: &mut BinaryHeap<_>,
                           eager: Option<&Scan<'q>>|
         -> Result<()> {
            if let Some(cursor) = cursors.get_mut(source) {
                if let Some((key, version)) = cursor.next(source, eager)? {
                    queue.push(Reverse((Cow::Owned(key), version)));
                }
            } else if let Some((ordinal, doc)) = mem.next() {
                queue.push(Reverse((
                    Cow::Borrowed(doc.key.as_slice()),
                    Version {
                        source,
                        leaf: 0,
                        ordinal,
                        seq: doc.seq,
                        live: doc.value.is_some(),
                    },
                )));
            }
            Ok(())
        };
        for source in 0..=self.tables.len() {
            advance(source, &mut cursors, &mut queue, eager.as_deref())?;
        }
        let mut ties = Vec::new();
        while let Some(Reverse((key, first))) = queue.pop() {
            let mut winner = first;
            while queue.peek().is_some_and(|Reverse((next, _))| *next == key) {
                let Reverse((_, next)) = queue.pop().unwrap();
                ties.push(next.source);
                if next.rank() > winner.rank() {
                    winner = next;
                }
            }
            // The winning cursor's projections remain pinned until after evaluation.
            if winner.live {
                if let Some(cursor) = cursors.get(winner.source) {
                    if let Some(scan) = eager.as_deref_mut()
                        && (!matches!(scan, Scan::Filter(..)) || !cursor.columns.is_empty())
                    {
                        scan.eager_row(&cursor.columns, winner.ordinal)?;
                    }
                } else if let Some(scan) = eager.as_deref_mut() {
                    scan.mem_row(
                        self.mem.unwrap().docs[winner.ordinal]
                            .value
                            .as_ref()
                            .unwrap(),
                    );
                }
            }
            visit(key, winner);
            for source in std::iter::once(first.source).chain(ties.drain(..)) {
                advance(source, &mut cursors, &mut queue, eager.as_deref())?;
            }
        }
        Ok(())
    }
}

fn overlaps(leaves: &[Leaf], min: &[u8], max: &[u8]) -> bool {
    let first = leaves.partition_point(|leaf| leaf.zero.max_key() < min);
    leaves
        .get(first)
        .is_some_and(|leaf| leaf.zero.min_key() <= max)
}

fn leaf_has_deletes(leaf: &Leaf, mask: &[u64]) -> bool {
    let first = leaf.zero.first_pos as usize;
    let last = first + leaf.zero.row_count - 1;
    let first_bits = u64::MAX << (first % 64);
    let last_bits = u64::MAX >> (63 - last % 64);
    let (tail, rest) = mask[first / 64..=last / 64].split_last().unwrap();
    match rest.split_first() {
        None => tail & first_bits & last_bits != 0,
        Some((head, middle)) => {
            head & first_bits != 0 || tail & last_bits != 0 || middle.iter().any(|&word| word != 0)
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Version {
    source: usize,
    leaf: usize,
    ordinal: usize,
    seq: u64,
    live: bool,
}

impl Version {
    fn rank(self) -> (u64, bool, usize) {
        (self.seq, !self.live, self.source)
    }
}

fn insert_version<'a>(
    versions: &mut BTreeMap<Cow<'a, [u8]>, Version>,
    key: Cow<'a, [u8]>,
    version: Version,
) {
    versions
        .entry(key)
        .and_modify(|best| {
            if version.rank().cmp(&best.rank()) == Ordering::Greater {
                *best = version;
            }
        })
        .or_insert(version);
}

struct DiskCursor<'a, 'q> {
    table: &'a Table,
    mask: &'a [u64],
    bypass: Option<&'a [bool]>,
    next_leaf: usize,
    rows: Enumerate<IntoIter<RowMeta>>,
    columns: Vec<VariantColumns<'q>>,
}

impl<'q> DiskCursor<'_, 'q> {
    fn next(
        &mut self,
        source: usize,
        eager: Option<&Scan<'q>>,
    ) -> Result<Option<(Vec<u8>, Version)>> {
        let (ordinal, row) = loop {
            if let Some(row) = self.rows.next() {
                break row;
            }
            self.columns.clear();
            let Some(leaf) = self.table.leaves().get(self.next_leaf) else {
                return Ok(None);
            };
            let index = self.next_leaf;
            self.next_leaf += 1;
            if self.bypass.is_some_and(|bypass| bypass[index]) {
                continue;
            }
            if let Some(scan) = eager
                && scan.may_scan(self.table, index)
            {
                scan.open_columns(leaf, &mut self.columns)?;
            }
            self.rows = leaf.rows()?.into_iter().enumerate();
        };
        let leaf = self.next_leaf - 1;
        let pos = self.table.leaves()[leaf].zero.first_pos as u32 + ordinal as u32;
        let version = Version {
            source,
            leaf,
            ordinal,
            seq: row.seq,
            live: row.live && !is_deleted(self.mask, pos),
        };
        Ok(Some((row.key, version)))
    }
}

#[derive(Default)]
struct StringCounts {
    groups: BTreeMap<String, u64>,
    missing: u64,
}

impl StringCounts {
    fn add(&mut self, text: Option<&str>, count: u64) {
        if let Some(text) = text {
            if let Some(total) = self.groups.get_mut(text) {
                *total += count;
            } else {
                self.groups.insert(text.to_owned(), count);
            }
        } else {
            self.missing += count;
        }
    }
}

enum Scan<'a> {
    Aggregate(&'a [PathStep], bool, &'a mut StringCounts),
    Distinct(&'a [PathStep], &'a mut ExactStringSet),
    Filter(
        &'a [PathStep],
        Option<i64>,
        Option<i64>,
        &'a [PathStep],
        &'a mut usize,
    ),
    Contains(&'a [PathStep], &'a str, &'a mut usize),
    Variants(&'a [PathStep], &'a [VariantTag], &'a mut [usize]),
}

impl<'a> Scan<'a> {
    fn may_scan(&self, table: &Table, leaf: usize) -> bool {
        match self {
            Self::Filter(path, low, high, ..) => {
                table.may_contain_int_leaf(leaf, path, *low, *high)
            }
            _ => true,
        }
    }

    fn batch(&mut self, leaf: &Leaf, selected: Option<&[u16]>) -> Result<()> {
        match self {
            Self::Aggregate(path, missing, counts) => {
                leaf.aggregate_str_counts(path, *missing, selected, &mut |text, count| {
                    counts.add(text, count)
                })?;
            }
            Self::Distinct(path, seen) => {
                leaf.visit_distinct_str_selected(path, selected, &mut |text| {
                    seen.insert(text);
                })?;
            }
            Self::Filter(int, lo, hi, text, count) => {
                let matches = leaf.filter_int64_selected(int, *lo, *hi, selected)?;
                **count += leaf.count_nonempty_str_selected(text, &matches)?;
            }
            Self::Contains(path, needle, count) => {
                **count += leaf.count_rows_containing_str(path, needle, selected)?;
            }
            Self::Variants(path, kinds, counts) => {
                for (&kind, count) in kinds.iter().zip(counts.iter_mut()) {
                    *count += leaf.count_variant_selected(path, kind, selected)?;
                }
            }
        }
        Ok(())
    }

    fn open_columns(&self, leaf: &Leaf, columns: &mut Vec<VariantColumns<'a>>) -> Result<()> {
        let mut open = |path: &'a [PathStep], kind| -> Result<()> {
            columns.push(leaf.variant_columns(path, kind)?);
            Ok(())
        };
        match self {
            Self::Aggregate(path, ..) | Self::Distinct(path, ..) | Self::Contains(path, ..) => {
                open(path, VariantTag::Str)?;
            }
            Self::Filter(int, _, _, text, _) => {
                open(int, VariantTag::Int64)?;
                open(text, VariantTag::Str)?;
            }
            Self::Variants(path, kinds, _) => {
                for &kind in *kinds {
                    open(path, kind)?;
                }
            }
        }
        Ok(())
    }

    fn eager_row(&mut self, columns: &[VariantColumns<'_>], row: usize) -> Result<()> {
        match self {
            Self::Aggregate(_, missing, counts) => {
                let mut present = false;
                columns[0].visit_row(row, |_, cell| {
                    if let CellRef::Str(text) = cell {
                        counts.add(Some(text), 1);
                        present = true;
                    }
                })?;
                if *missing && !present {
                    counts.add(None, 1);
                }
            }
            Self::Distinct(_, seen) => {
                columns[0].visit_row(row, |_, cell| {
                    if let CellRef::Str(text) = cell {
                        seen.insert(text);
                    }
                })?;
            }
            Self::Filter(_, lo, hi, _, count) => {
                let mut found = false;
                columns[0].visit_row(row, |_, cell| {
                    found |= matches!(cell, CellRef::Int64(val) if in_range(val, *lo, *hi));
                })?;
                if found {
                    let mut nonempty = false;
                    columns[1].visit_row(row, |_, cell| {
                        nonempty |= matches!(cell, CellRef::Str(text) if !text.is_empty());
                    })?;
                    **count += usize::from(nonempty);
                }
            }
            Self::Contains(_, needle, count) => {
                let mut found = false;
                columns[0].visit_row(row, |_, cell| {
                    found |= matches!(cell, CellRef::Str(text) if text == *needle);
                })?;
                **count += usize::from(found);
            }
            Self::Variants(_, _, counts) => {
                for (column, count) in columns.iter().zip(counts.iter_mut()) {
                    column.visit_row(row, |_, _| *count += 1)?;
                }
            }
        }
        Ok(())
    }

    fn mem_row(&mut self, doc: &JsonValue) {
        match self {
            Self::Aggregate(path, missing, counts) => {
                let mut present = false;
                any_at(doc, path, &mut |value| {
                    if let JsonValue::Str(text) = value {
                        counts.add(Some(text), 1);
                        present = true;
                    }
                    false
                });
                if *missing && !present {
                    counts.add(None, 1);
                }
            }
            Self::Distinct(path, seen) => {
                any_at(doc, path, &mut |value| {
                    if let JsonValue::Str(text) = value {
                        seen.insert(text);
                    }
                    false
                });
            }
            Self::Filter(int, lo, hi, text, count) => {
                let found = any_at(
                    doc,
                    int,
                    &mut |value| matches!(value, JsonValue::Int64(val) if in_range(*val, *lo, *hi)),
                ) && any_at(
                    doc,
                    text,
                    &mut |value| matches!(value, JsonValue::Str(text) if !text.is_empty()),
                );
                **count += usize::from(found);
            }
            Self::Contains(path, needle, count) => {
                **count += usize::from(any_at(
                    doc,
                    path,
                    &mut |value| matches!(value, JsonValue::Str(text) if text == *needle),
                ));
            }
            Self::Variants(path, kinds, counts) => {
                any_at(doc, path, &mut |value| {
                    let kind = VariantTag::of(value);
                    for (&requested, count) in kinds.iter().zip(counts.iter_mut()) {
                        *count += usize::from(kind == requested);
                    }
                    false
                });
            }
        }
    }
}

fn in_range(value: i64, lo: Option<i64>, hi: Option<i64>) -> bool {
    (lo.unwrap_or(i64::MIN)..=hi.unwrap_or(i64::MAX)).contains(&value)
}

fn any_at(
    value: &JsonValue,
    path: &[PathStep],
    visit: &mut impl FnMut(&JsonValue) -> bool,
) -> bool {
    match path.split_first() {
        None => visit(value),
        Some((PathStep::Field(name), rest)) => value
            .field(name)
            .is_some_and(|child| any_at(child, rest, visit)),
        Some((PathStep::Each, rest)) => {
            matches!(value, JsonValue::Array(items) if items.iter().any(|child| any_at(child, rest, visit)))
        }
    }
}
