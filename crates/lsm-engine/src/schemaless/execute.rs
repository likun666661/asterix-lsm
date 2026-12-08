use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use super::typed::{CellRef, TypedValues};
use super::{ExactStringSet, Leaf, PathStep, VariantTag};
use crate::{Error, Result};

impl Leaf {
    /// Return sorted live row ordinals with at least one integer in the
    /// inclusive range. An absent bound leaves that side of the range open.
    pub fn filter_int64(
        &self,
        path: &[PathStep],
        lo: Option<i64>,
        hi: Option<i64>,
    ) -> Result<Vec<u16>> {
        if !self.zero.may_contain_int(path, lo, hi) {
            return Ok(Vec::new());
        }
        let lo = lo.unwrap_or(i64::MIN);
        let hi = hi.unwrap_or(i64::MAX);
        let matches = |value| (lo..=hi).contains(&value);
        let columns = self.variant_columns(path, VariantTag::Int64)?;
        let mut selected = Vec::new();
        if columns.legacy.is_some() {
            for row in self.live_ordinals(None) {
                let mut found = false;
                columns.visit_row(row, |_, cell| {
                    found |= matches!(cell, CellRef::Int64(value) if matches(value));
                })?;
                if found {
                    selected.push(row as u16);
                }
            }
        } else if let Some(column) = &columns.column
            && let TypedValues::Int64(values) = &column.values
        {
            if column.offsets.is_empty() {
                for (row, &value) in values.iter().enumerate() {
                    if matches(value) && self.zero.is_live(row) {
                        selected.push(row as u16);
                    }
                }
            } else {
                for row in self.live_ordinals(None) {
                    if values[column.range(row)].iter().copied().any(matches) {
                        selected.push(row as u16);
                    }
                }
            }
        }
        Ok(selected)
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
        let columns = self.variant_columns(path, VariantTag::Str)?;
        let rows = self.live_ordinals(None);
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

    fn checked_selection<'a>(&self, selected: Option<&'a [u16]>) -> Result<Option<Cow<'a, [u16]>>> {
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
