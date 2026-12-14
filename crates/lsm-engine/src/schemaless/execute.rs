use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::assemble::VariantColumns;
use super::shared::bucket_for;
use super::typed::{CellRef, TypedValues};
use super::{ExactStringSet, JsonValue, Leaf, PathStep, VariantTag};
use crate::{Error, ReadOrigin, Result};

impl Leaf {
    /// Count live rows with any non-null value at each path. Empty arrays and
    /// objects count at their own paths. An Each step matches array elements.
    pub fn count_non_null_selected(
        &self,
        paths: &[&[PathStep]],
        selected: Option<&[u16]>,
    ) -> Result<Vec<usize>> {
        let selected = self.checked_selection(selected)?;
        let mut rows = self
            .live_ordinals(selected.as_deref())
            .filter(|&row| self.is_live(row))
            .peekable();
        let mut counts = vec![0; paths.len()];
        if paths.is_empty() || rows.peek().is_none() {
            return Ok(counts);
        }
        let typed: Vec<Vec<_>> = paths
            .iter()
            .map(|path| {
                self.zero
                    .schema
                    .variants(path)
                    .filter_map(|(kind, id)| (kind != VariantTag::Null).then_some(id))
                    .collect()
            })
            .collect();
        let legacy = self.zero.legacy_overflow().filter(|_| {
            paths
                .iter()
                .any(|path| self.zero.overflow_index.may_affect(path, false))
        });
        let ids = if legacy.is_some() {
            // ASTRSC01 patches can replace an ancestor with an entire JSON
            // subtree. Keep the typed context for reconstructing those rows.
            (0..self.zero.columns.len()).collect()
        } else {
            typed.iter().flatten().copied().collect()
        };
        // Use the same coalesced prefetch as prefetch_columns, retaining the
        // decoded pages even when there is no cache or its budget is smaller.
        let columns = self.load_columns(ids, ReadOrigin::Query)?;
        let get = |id| {
            columns
                .binary_search_by_key(&id, |&(id, _)| id)
                .ok()
                .map(|index| &columns[index].1)
        };
        let legacy = legacy.and_then(get);
        let mut shared = HashMap::new();
        let mut projected = Vec::with_capacity(paths.len());
        for (&path, ids) in paths.iter().zip(typed) {
            let mut variants: Vec<_> = ids.into_iter().filter_map(get).cloned().collect();
            if self.zero.shared_bucket_count() != 0 && self.zero.overflow_may_affect_value(path) {
                let bucket = match shared.entry(bucket_for(path)) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let bucket = self.read_bucket(*entry.key(), ReadOrigin::Query)?;
                        entry.insert(bucket)
                    }
                };
                if let Some(bucket) = bucket {
                    for kind in VariantTag::ALL
                        .into_iter()
                        .filter(|&kind| kind != VariantTag::Null)
                    {
                        if self.zero.typed_variant(path, kind).is_none()
                            && let Some(column) = bucket.lookup(path, kind)?
                        {
                            variants.push(Arc::new(column));
                        }
                    }
                }
            }
            projected.push(variants);
        }
        for row in rows {
            if legacy.is_some_and(|column| !column.range(row).is_empty()) {
                let mut doc = [None];
                self.assemble_columns(&columns, &[row], &mut doc)?;
                if let Some(doc) = &doc[0] {
                    for (count, path) in counts.iter_mut().zip(paths) {
                        *count += usize::from(non_null_at(doc, path));
                    }
                }
            } else {
                for (count, variants) in counts.iter_mut().zip(&projected) {
                    *count +=
                        usize::from(variants.iter().any(|column| !column.range(row).is_empty()));
                }
            }
        }
        Ok(counts)
    }

    /// Read a scalar integer from one live row. A missing field, other JSON
    /// variant, or deleted row returns None.
    pub fn read_int64_row(&self, path: &[PathStep], ordinal: usize) -> Result<Option<i64>> {
        if path.contains(&PathStep::Each) {
            return Err(Error::InvalidConfig(
                "AMAX integer row read requires a scalar path",
            ));
        }
        if ordinal >= self.zero.row_count {
            return Err(Error::InvalidConfig("AMAX row ordinal outside leaf"));
        }
        if !self.is_live(ordinal) {
            return Ok(None);
        }
        let columns = self.variant_columns(path, VariantTag::Int64)?;
        let mut value = None;
        columns.visit_row(ordinal, |_, cell| {
            if let CellRef::Int64(integer) = cell {
                value = Some(integer);
            }
        })?;
        Ok(value)
    }

    /// Return sorted live row ordinals with at least one integer in the
    /// inclusive range. An absent bound leaves that side of the range open.
    pub fn filter_int64(
        &self,
        path: &[PathStep],
        lo: Option<i64>,
        hi: Option<i64>,
    ) -> Result<Vec<u16>> {
        self.filter_int64_selected(path, lo, hi, None)
    }

    /// Filter selected live rows, returning sorted, unique physical ordinals.
    pub fn filter_int64_selected(
        &self,
        path: &[PathStep],
        lo: Option<i64>,
        hi: Option<i64>,
        selected: Option<&[u16]>,
    ) -> Result<Vec<u16>> {
        let selected = self.checked_selection(selected)?;
        let selected = selected.as_deref();
        if selected.is_some_and(<[u16]>::is_empty) || !self.zero.may_contain_int(path, lo, hi) {
            return Ok(Vec::new());
        }
        let lo = lo.unwrap_or(i64::MIN);
        let hi = hi.unwrap_or(i64::MAX);
        let matches = |value| (lo..=hi).contains(&value);
        let columns = self.variant_columns(path, VariantTag::Int64)?;
        let mut matches_rows = Vec::new();
        if columns.legacy.is_some() {
            for row in self.live_ordinals(selected) {
                let mut found = false;
                columns.visit_row(row, |_, cell| {
                    found |= matches!(cell, CellRef::Int64(value) if matches(value));
                })?;
                if found {
                    matches_rows.push(row as u16);
                }
            }
        } else if let Some(column) = &columns.column
            && let TypedValues::Int64(values) = &column.values
        {
            if column.offsets.is_empty() && selected.is_none() {
                for (row, &value) in values.iter().enumerate() {
                    if matches(value) && self.zero.is_live(row) {
                        matches_rows.push(row as u16);
                    }
                }
            } else {
                for row in self.live_ordinals(selected) {
                    if values[column.range(row)].iter().copied().any(matches) {
                        matches_rows.push(row as u16);
                    }
                }
            }
        }
        Ok(matches_rows)
    }

    /// Sum all integers at the path, counting each selected live row that
    /// contributes an integer once. Missing and non-integer values are skipped.
    pub fn sum_int64_selected(
        &self,
        path: &[PathStep],
        selected: Option<&[u16]>,
    ) -> Result<(usize, i128)> {
        let selected = self.checked_selection(selected)?;
        let mut rows = self
            .live_ordinals(selected.as_deref())
            .filter(|&row| self.is_live(row))
            .peekable();
        if rows.peek().is_none() {
            return Ok((0, 0));
        }
        let columns = self.variant_columns(path, VariantTag::Int64)?;
        if columns.legacy.is_none() {
            let Some(column) = &columns.column else {
                return Ok((0, 0));
            };
            let TypedValues::Int64(values) = &column.values else {
                unreachable!("integer variant has an integer payload");
            };
            if column.offsets.is_empty() {
                return Ok(rows.fold((0, 0), |(count, sum), row| {
                    (count + 1, sum + i128::from(values[row]))
                }));
            }
            return Ok(rows.fold((0, 0), |(count, sum), row| {
                let values = &values[column.range(row)];
                (
                    count + usize::from(!values.is_empty()),
                    sum + sum_ints(values),
                )
            }));
        }
        let mut result = (0, 0);
        for row in rows {
            let (present, sum) = int64_row_sum(&columns, row)?;
            result.0 += usize::from(present);
            result.1 += sum;
        }
        Ok(result)
    }

    /// Count selected live rows per integer key and sum their integer values.
    /// A row with a repeated key contributes once to each distinct key at
    /// that path. A group row without an integer at the sum path adds zero.
    pub fn aggregate_int64_sum_by_int64(
        &self,
        group_path: &[PathStep],
        sum_path: &[PathStep],
        selected: Option<&[u16]>,
    ) -> Result<HashMap<i64, (usize, i128)>> {
        let selected = self.checked_selection(selected)?;
        let mut rows = self
            .live_ordinals(selected.as_deref())
            .filter(|&row| self.is_live(row))
            .peekable();
        let mut groups = HashMap::new();
        if rows.peek().is_none() {
            return Ok(groups);
        }
        let keys = self.variant_columns(group_path, VariantTag::Int64)?;
        if keys.column.is_none() && keys.legacy.is_none() {
            return Ok(groups);
        }
        let values = self.variant_columns(sum_path, VariantTag::Int64)?;
        if keys.legacy.is_none()
            && values.legacy.is_none()
            && let (Some(keys), Some(values)) = (&keys.column, &values.column)
            && keys.offsets.is_empty()
            && values.offsets.is_empty()
            && let (TypedValues::Int64(keys), TypedValues::Int64(values)) =
                (&keys.values, &values.values)
        {
            for row in rows {
                let (count, sum) = groups.entry(keys[row]).or_insert((0, 0));
                *count += 1;
                *sum += i128::from(values[row]);
            }
            return Ok(groups);
        }
        let mut row_keys = Vec::new();
        for row in rows {
            keys.visit_row(row, |_, cell| {
                if let CellRef::Int64(key) = cell {
                    row_keys.push(key);
                }
            })?;
            if row_keys.is_empty() {
                continue;
            }
            row_keys.sort_unstable();
            row_keys.dedup();
            let (_, row_sum) = int64_row_sum(&values, row)?;
            for key in row_keys.drain(..) {
                let (count, sum) = groups.entry(key).or_insert((0, 0));
                *count += 1;
                *sum += row_sum;
            }
        }
        Ok(groups)
    }

    /// Return sorted, unique selected live rows with an exact string match.
    pub fn filter_str_eq_selected(
        &self,
        path: &[PathStep],
        needle: &str,
        selected: Option<&[u16]>,
    ) -> Result<Vec<u16>> {
        self.filter_strings(path, needle, selected, false)
    }

    pub fn filter_str_prefix_selected(
        &self,
        path: &[PathStep],
        prefix: &str,
        selected: Option<&[u16]>,
    ) -> Result<Vec<u16>> {
        self.filter_strings(path, prefix, selected, true)
    }

    fn filter_strings(
        &self,
        path: &[PathStep],
        needle: &str,
        selected: Option<&[u16]>,
        prefix: bool,
    ) -> Result<Vec<u16>> {
        let selected = self.checked_selection(selected)?;
        let mut rows = self
            .live_ordinals(selected.as_deref())
            .filter(|&row| self.is_live(row))
            .peekable();
        if (!prefix && !self.zero.may_contain_str(path, needle)) || rows.peek().is_none() {
            return Ok(Vec::new());
        }
        if let Some(id) = self.zero.typed_variant(path, VariantTag::Str)
            && matches!(
                self.zero.columns[id].encoding,
                super::Encoding::Fsst12Strings | super::Encoding::DictFsst12
            )
        {
            let matches = self.compressed_matches(id, needle.as_bytes(), prefix)?;
            let TypedValues::Bool(bits) = matches.values() else {
                unreachable!()
            };
            return Ok(rows
                .filter(|&row| {
                    matches
                        .range(row)
                        .any(|i| bits[i / 8] & (1 << (i % 8)) != 0)
                })
                .map(|row| row as u16)
                .collect());
        }
        let columns = self.variant_columns(path, VariantTag::Str)?;
        let mut matches_rows = Vec::new();
        if prefix || columns.legacy.is_some() {
            for row in rows {
                let mut found = false;
                columns.visit_row(row, |_, cell| {
                    if let CellRef::Str(text) = cell {
                        found |= if prefix {
                            text.starts_with(needle)
                        } else {
                            text == needle
                        };
                    }
                })?;
                if found {
                    matches_rows.push(row as u16);
                }
            }
        } else if let Some(column) = &columns.column {
            let needle = needle.as_bytes();
            match &column.values {
                TypedValues::DictStrings(dict) => {
                    if let Some(code) = dict.find(needle) {
                        matches_rows.extend(
                            rows.filter(|&row| dict.codes[column.range(row)].contains(&code))
                                .map(|row| row as u16),
                        );
                    }
                }
                TypedValues::FlatStrings(flat) => {
                    matches_rows.extend(
                        rows.filter(|&row| column.range(row).any(|i| flat.get(i) == needle))
                            .map(|row| row as u16),
                    );
                }
                _ => unreachable!("string variant has a string payload"),
            }
        }
        Ok(matches_rows)
    }

    /// Filter selected live rows to those with a nonempty string at the path.
    pub fn filter_str_nonempty_selected(
        &self,
        path: &[PathStep],
        selected: Option<&[u16]>,
    ) -> Result<Vec<u16>> {
        let selected = self.checked_selection(selected)?;
        if selected.as_deref().is_some_and(<[u16]>::is_empty) {
            return Ok(Vec::new());
        }
        let columns = self.variant_columns(path, VariantTag::Str)?;
        let mut output = Vec::new();
        for row in self
            .live_ordinals(selected.as_deref())
            .filter(|&row| self.is_live(row))
        {
            let mut found = false;
            columns.visit_row(row, |_, cell| {
                found |= matches!(cell, CellRef::Str(text) if !text.is_empty());
            })?;
            if found {
                output.push(row as u16);
            }
        }
        Ok(output)
    }

    /// Count selected live rows containing at least one nonempty string.
    /// Empty selections perform no reads. Repeated ordinals select a row once.
    pub fn count_nonempty_str_selected(
        &self,
        path: &[PathStep],
        selected: &[u16],
    ) -> Result<usize> {
        self.count_matching_str(path, None, Some(selected))
    }

    /// Count live rows with at least one exact match, optionally restricted
    /// to the selection. Repeated ordinals and repeated elements count once.
    pub fn count_rows_containing_str(
        &self,
        path: &[PathStep],
        needle: &str,
        selected: Option<&[u16]>,
    ) -> Result<usize> {
        if self
            .zero
            .typed_variant(path, VariantTag::Str)
            .is_some_and(|id| self.zero.columns[id].encoding.unwrapped())
        {
            return Ok(self.filter_str_eq_selected(path, needle, selected)?.len());
        }
        self.count_matching_str(path, Some(needle), selected)
    }

    fn count_matching_str(
        &self,
        path: &[PathStep],
        needle: Option<&str>,
        selected: Option<&[u16]>,
    ) -> Result<usize> {
        let selected = self.checked_selection(selected)?;
        let selected = selected.as_deref();
        if selected.is_some_and(<[u16]>::is_empty)
            || needle.is_some_and(|needle| !self.zero.may_contain_str(path, needle))
        {
            return Ok(0);
        }
        let columns = self.variant_columns(path, VariantTag::Str)?;
        let rows = self.live_ordinals(selected);
        if columns.legacy.is_some() {
            let mut count = 0;
            for row in rows {
                let mut found = false;
                columns.visit_row(row, |_, cell| {
                    if let CellRef::Str(text) = cell {
                        found |= needle.map_or(!text.is_empty(), |needle| text == needle);
                    }
                })?;
                count += usize::from(found);
            }
            return Ok(count);
        }
        let Some(column) = &columns.column else {
            return Ok(0);
        };
        Ok(match (&column.values, needle) {
            (TypedValues::DictStrings(dict), Some(needle)) => {
                let Some(code) = dict.find(needle.as_bytes()) else {
                    return Ok(0);
                };
                rows.filter(|&row| dict.codes[column.range(row)].contains(&code))
                    .count()
            }
            (TypedValues::DictStrings(dict), None) => rows
                .filter(|&row| {
                    dict.codes[column.range(row)]
                        .iter()
                        .any(|&code| dict.nonempty(code))
                })
                .count(),
            (TypedValues::FlatStrings(flat), Some(needle)) => rows
                .filter(|&row| column.range(row).any(|i| flat.get(i) == needle.as_bytes()))
                .count(),
            (TypedValues::FlatStrings(flat), None) => rows
                .filter(|&row| column.range(row).any(|i| flat.nonempty(i)))
                .count(),
            _ => unreachable!("string variant has a string payload"),
        })
    }

    /// Count every string element of the selected live rows. When requested,
    /// emit one null per row without a string at this path. The sink adds
    /// counts, since a legacy overflow page may emit multiple counts per key.
    pub fn aggregate_str_counts(
        &self,
        path: &[PathStep],
        include_missing_as_null: bool,
        selected: Option<&[u16]>,
        sink: &mut impl FnMut(Option<&str>, u64),
    ) -> Result<()> {
        let selected = self.checked_selection(selected)?;
        let selected = selected.as_deref();
        if selected.is_some_and(<[u16]>::is_empty) {
            return Ok(());
        }
        let columns = self.variant_columns(path, VariantTag::Str)?;
        let rows = self.live_ordinals(selected);
        let mut missing = 0;
        if columns.legacy.is_some() {
            for row in rows {
                let mut present = false;
                columns.visit_row(row, |_, cell| {
                    if let CellRef::Str(text) = cell {
                        sink(Some(text), 1);
                        present = true;
                    }
                })?;
                missing += u64::from(!present);
            }
        } else if let Some(column) = &columns.column {
            match &column.values {
                TypedValues::DictStrings(dict) => {
                    let mut counts = vec![0; dict.len()];
                    for row in rows {
                        let codes = &dict.codes[column.range(row)];
                        missing += u64::from(codes.is_empty());
                        for &code in codes {
                            counts[code as usize] += 1;
                        }
                    }
                    for (code, count) in counts.into_iter().enumerate() {
                        if count != 0 {
                            sink(Some(dict.text(code)), count);
                        }
                    }
                }
                TypedValues::FlatStrings(flat) => {
                    let mut counts = HashMap::new();
                    for row in rows {
                        let range = column.range(row);
                        missing += u64::from(range.is_empty());
                        for i in range {
                            *counts.entry(flat.get(i)).or_insert(0) += 1;
                        }
                    }
                    for (bytes, count) in counts {
                        sink(Some(std::str::from_utf8(bytes).unwrap()), count);
                    }
                }
                _ => unreachable!("string variant has a string payload"),
            }
        } else if include_missing_as_null {
            missing = rows.count() as u64;
        }
        if include_missing_as_null && missing != 0 {
            sink(None, missing);
        }
        Ok(())
    }

    /// Emit each distinct string in live rows once per leaf.
    pub fn visit_distinct_str(&self, path: &[PathStep], sink: &mut impl FnMut(&str)) -> Result<()> {
        self.visit_distinct_str_selected(path, None, sink)
    }

    /// Emit each distinct string among the selected live rows once per leaf.
    pub fn visit_distinct_str_selected(
        &self,
        path: &[PathStep],
        selected: Option<&[u16]>,
        sink: &mut impl FnMut(&str),
    ) -> Result<()> {
        let selected = self.checked_selection(selected)?;
        let selected = selected.as_deref();
        if selected.is_some_and(<[u16]>::is_empty) {
            return Ok(());
        }
        let columns = self.variant_columns(path, VariantTag::Str)?;
        let rows = self.live_ordinals(selected);
        if columns.legacy.is_some() {
            let mut seen = ExactStringSet::default();
            for row in rows {
                columns.visit_row(row, |_, cell| {
                    if let CellRef::Str(text) = cell
                        && seen.insert(text)
                    {
                        sink(text);
                    }
                })?;
            }
        } else if let Some(column) = &columns.column {
            match &column.values {
                TypedValues::DictStrings(dict) => {
                    let mut seen = vec![false; dict.len()];
                    for row in rows {
                        for &code in &dict.codes[column.range(row)] {
                            seen[code as usize] = true;
                        }
                    }
                    for (code, seen) in seen.into_iter().enumerate() {
                        if seen {
                            sink(dict.text(code));
                        }
                    }
                }
                TypedValues::FlatStrings(flat) => {
                    let mut seen = HashSet::new();
                    let mut previous = None;
                    for row in rows {
                        for i in column.range(row) {
                            let bytes = flat.get(i);
                            if previous != Some(bytes) {
                                previous = Some(bytes);
                                if seen.insert(bytes) {
                                    sink(flat.text(i));
                                }
                            }
                        }
                    }
                }
                _ => unreachable!("string variant has a string payload"),
            }
        }
        Ok(())
    }

    /// Count defined tuples of an immutable leaf's path variant. The directory
    /// answers this without reading any pages unless overflow can affect the path.
    pub fn count_variant(&self, path: &[PathStep], kind: VariantTag) -> Result<usize> {
        self.count_variant_selected(path, kind, None)
    }

    /// Count every defined tuple of the variant among the selected live rows.
    pub fn count_variant_selected(
        &self,
        path: &[PathStep],
        kind: VariantTag,
        selected: Option<&[u16]>,
    ) -> Result<usize> {
        let selected = self.checked_selection(selected)?;
        let selected = selected.as_deref();
        if selected.is_some_and(<[u16]>::is_empty) {
            return Ok(0);
        }
        let col = self.zero.typed_variant(path, kind);
        if selected.is_none()
            && self.variant_counts_respect_live_mask()
            && !((col.is_none() || self.zero.legacy_overflow().is_some())
                && self.zero.overflow_may_affect_value(path))
        {
            return Ok(col.map_or(0, |col| self.zero.columns[col].present_count));
        }
        let columns = self.variant_columns(path, kind)?;
        let rows = self.live_ordinals(selected);
        if columns.legacy.is_some() {
            let mut count = 0;
            for row in rows {
                columns.visit_row(row, |_, _| count += 1)?;
            }
            Ok(count)
        } else {
            Ok(columns
                .column
                .as_ref()
                .map_or(0, |col| rows.map(|row| col.range(row).len()).sum()))
        }
    }

    fn variant_counts_respect_live_mask(&self) -> bool {
        // With a complete typed root and one root per live document, no
        // tombstone can own any tuples. Otherwise apply the live mask to
        // decoded ordinals, including leaves retaining physical dead values.
        self.zero.all_live()
            || (!self.zero.overflow_index.may_contain_exact(&[])
                && self
                    .zero
                    .schema
                    .variants(&[])
                    .map(|(_, col)| self.zero.columns[col].present_count)
                    .sum::<usize>()
                    == self.zero.live_rows)
    }

    pub(super) fn checked_selection<'a>(
        &self,
        selected: Option<&'a [u16]>,
    ) -> Result<Option<Cow<'a, [u16]>>> {
        let Some(selected) = selected else {
            return Ok(None);
        };
        let selected = if selected.windows(2).all(|pair| pair[0] < pair[1]) {
            Cow::Borrowed(selected)
        } else {
            let mut sorted = selected.to_vec();
            sorted.sort_unstable();
            sorted.dedup();
            Cow::Owned(sorted)
        };
        if selected
            .last()
            .is_some_and(|&row| usize::from(row) >= self.zero.row_count)
        {
            return Err(Error::InvalidConfig("AMAX row ordinal outside leaf"));
        }
        Ok(Some(selected))
    }

    pub(crate) fn live_ordinals<'a>(
        &'a self,
        selected: Option<&'a [u16]>,
    ) -> impl Iterator<Item = usize> + 'a {
        let all_rows = if selected.is_none() {
            self.zero.row_count
        } else {
            0
        };
        (0..all_rows)
            .chain(
                selected
                    .unwrap_or_default()
                    .iter()
                    .copied()
                    .map(usize::from),
            )
            .filter(|&row| self.zero.all_live() || self.zero.is_live(row))
    }
}

fn sum_ints(values: &[i64]) -> i128 {
    values.iter().copied().map(i128::from).sum()
}

fn int64_row_sum(columns: &VariantColumns<'_>, row: usize) -> Result<(bool, i128)> {
    let mut present = false;
    let mut sum = 0;
    columns.visit_row(row, |_, cell| {
        if let CellRef::Int64(value) = cell {
            present = true;
            sum += i128::from(value);
        }
    })?;
    Ok((present, sum))
}

fn non_null_at(value: &JsonValue, path: &[PathStep]) -> bool {
    match path.split_first() {
        None => !matches!(value, JsonValue::Null),
        Some((PathStep::Field(name), tail)) => value
            .field(name)
            .is_some_and(|value| non_null_at(value, tail)),
        Some((PathStep::Each, tail)) => {
            matches!(value, JsonValue::Array(items) if items.iter().any(|value| non_null_at(value, tail)))
        }
    }
}
