use std::collections::BTreeMap;
use std::sync::Arc;

use super::overflow::{Patch, for_each_patch};
use super::shared::{SharedBucket, Stream, bucket_for, decode_duplicates};
use super::{Cell, Column, JsonValue, Leaf, PathStep, VariantTag};
use crate::{Error, ReadOrigin, Result, error::corrupt};

/// Zero or more values per row, in source array order. A missing path yields
/// an empty iterator, while explicit null yields a JSON null.
pub struct Projection(Vec<BTreeMap<Vec<u32>, JsonValue>>);

impl Projection {
    pub fn row(&self, row: usize) -> impl ExactSizeIterator<Item = &JsonValue> {
        self.0[row].values()
    }
}

/// A typed path variant. The common case holds a single shared decoded page.
pub struct ScalarProjection(Option<Arc<Column>>);

impl ScalarProjection {
    pub fn row(&self, row: usize) -> impl Iterator<Item = &Cell> {
        self.0
            .iter()
            .flat_map(move |column| column.row(row).map(|(_, cell)| cell))
    }
}

impl Leaf {
    pub fn assemble(&self, rows: &[usize]) -> Result<Vec<Option<JsonValue>>> {
        self.assemble_with(rows, ReadOrigin::Query)
    }

    pub(crate) fn assemble_with(
        &self,
        rows: &[usize],
        origin: ReadOrigin,
    ) -> Result<Vec<Option<JsonValue>>> {
        if rows.iter().any(|&row| row >= self.zero.rows.len()) {
            return Err(Error::InvalidConfig("AMAX row ordinal outside leaf"));
        }
        let mut output = vec![None; rows.len()];
        for (col, descriptor) in self.zero.schema.columns().iter().enumerate() {
            if self.zero.columns[col].present_count == 0 || rows.is_empty() {
                continue;
            }
            let column = self.read(col, origin)?;
            for (value, &row) in output.iter_mut().zip(rows) {
                for (coords, cell) in column.row(row) {
                    place(value, &descriptor.path, coords, cell.to_json()?)?;
                }
            }
        }
        if let Some(overflow) = self.zero.legacy_overflow().filter(|_| !rows.is_empty()) {
            let column = self.read(overflow, origin)?;
            for (value, &row) in output.iter_mut().zip(rows) {
                for (_, cell) in column.row(row) {
                    for_each_patch(overflow_bytes(cell)?, |path, coords, patch| {
                        place(value, path, coords, patch.value()?)
                    })?;
                }
            }
        }
        if !rows.is_empty() {
            self.visit_shared(&[], origin, |path, kind, column| {
                for (value, &row) in output.iter_mut().zip(rows) {
                    for (coords, cell) in column.row(row) {
                        if kind.is_some() {
                            place(value, path, coords, cell.to_json()?)?;
                        } else {
                            let root = value
                                .as_mut()
                                .ok_or_else(|| corrupt("AMAX missing document root"))?;
                            append_duplicates(root, path, coords, cell, path.len())?;
                        }
                    }
                }
                Ok(())
            })?;
        }
        if rows
            .iter()
            .zip(&output)
            .any(|(&row, value)| self.zero.rows[row].live != value.is_some())
        {
            return Err(corrupt("AMAX document/live mask mismatch"));
        }
        Ok(output)
    }

    pub fn project(&self, path: &[PathStep]) -> Result<Projection> {
        let mut output = vec![BTreeMap::new(); self.zero.rows.len()];
        let depth = path
            .iter()
            .filter(|step| matches!(step, PathStep::Each))
            .count();
        for (col, descriptor) in self.zero.schema.columns().iter().enumerate() {
            if !descriptor.path.starts_with(path) || self.zero.columns[col].present_count == 0 {
                continue;
            }
            let column = self.read_column(col)?;
            for (row, output) in output.iter_mut().enumerate() {
                for (coords, cell) in column.row(row) {
                    place_projected(
                        output,
                        &descriptor.path[path.len()..],
                        coords,
                        depth,
                        cell.to_json()?,
                    )?;
                }
            }
        }
        let container = self
            .zero
            .schema
            .variants(path)
            .any(|(kind, _)| matches!(kind, VariantTag::Object | VariantTag::Array));
        let affected = if container {
            self.zero.overflow_index.may_affect(path, true)
        } else {
            self.zero.overflow_may_affect_value(path)
        };
        if let Some(overflow) = self.zero.legacy_overflow().filter(|_| affected) {
            let column = self.read_column(overflow)?;
            for (row, output) in output.iter_mut().enumerate() {
                for (_, cell) in column.row(row) {
                    for_each_patch(overflow_bytes(cell)?, |spilled, coords, patch| {
                        if let Some(relative) = spilled.strip_prefix(path) {
                            place_projected(output, relative, coords, depth, patch.value()?)?;
                        } else if let Some(relative) = path.strip_prefix(spilled)
                            && let Patch::Json(text) = patch
                        {
                            visit(
                                &JsonValue::parse(text)?,
                                relative,
                                &mut coords.to_vec(),
                                &mut |coords, value| {
                                    output.insert(coords.to_vec(), value.clone());
                                    Ok(())
                                },
                            )?;
                        }
                        Ok(())
                    })?;
                }
            }
        }
        if self.zero.overflow_index.may_affect(path, true) {
            self.visit_shared(path, ReadOrigin::Query, |spilled, kind, column| {
                let relative = &spilled[path.len()..];
                for (row, output) in output.iter_mut().enumerate() {
                    for (coords, cell) in column.row(row) {
                        if kind.is_some() {
                            place_projected(output, relative, coords, depth, cell.to_json()?)?;
                        } else {
                            let root = output
                                .get_mut(&coords[..depth])
                                .ok_or_else(|| corrupt("AMAX missing projected object"))?;
                            append_duplicates(
                                root,
                                relative,
                                &coords[depth..],
                                cell,
                                spilled.len(),
                            )?;
                        }
                    }
                }
                Ok(())
            })?;
        }
        Ok(Projection(output))
    }

    fn visit_shared(
        &self,
        prefix: &[PathStep],
        origin: ReadOrigin,
        mut visit: impl FnMut(&[PathStep], Option<VariantTag>, &Column) -> Result<()>,
    ) -> Result<()> {
        struct PathStream {
            path: Vec<PathStep>,
            stream: Stream,
            bucket: Arc<SharedBucket>,
        }
        let mut streams = Vec::new();
        for id in 0..self.zero.shared_bucket_count() {
            if let Some(bucket) = self.read_bucket(id, origin)? {
                for stream in bucket.streams() {
                    let stream = stream?;
                    let path = bucket.path(&stream)?;
                    if path.starts_with(prefix) {
                        streams.push(PathStream {
                            path,
                            stream,
                            bucket: Arc::clone(&bucket),
                        });
                    }
                }
            }
        }
        // Place ancestor markers before descendants, then append subsequent
        // duplicate members after all first members have been reconstructed.
        streams.sort_unstable_by(|a, b| {
            a.stream
                .kind
                .is_none()
                .cmp(&b.stream.kind.is_none())
                .then_with(|| a.path.cmp(&b.path))
        });
        for PathStream {
            path,
            stream,
            bucket,
        } in streams
        {
            visit(&path, stream.kind, &bucket.column(&stream, &path)?)?;
        }
        Ok(())
    }

    /// Count defined tuples of an immutable leaf's path variant. The directory
    /// answers this without reading any pages unless overflow can affect the path.
    pub fn count_variant(&self, path: &[PathStep], kind: VariantTag) -> Result<usize> {
        let col = self.zero.typed_variant(path, kind);
        if (col.is_none() || self.zero.legacy_overflow().is_some())
            && self.zero.overflow_may_affect_value(path)
        {
            let projection = self.project_variant(path, kind)?;
            return Ok((0..self.zero.rows.len())
                .map(|row| projection.row(row).count())
                .sum());
        }
        Ok(col.map_or(0, |col| self.zero.columns[col].present_count))
    }

    /// Project a single variant without reading sibling or descendant columns.
    /// Containers yield presence markers, and arrays carry their lengths.
    pub fn project_variant(&self, path: &[PathStep], kind: VariantTag) -> Result<ScalarProjection> {
        let col = self.zero.typed_variant(path, kind);
        let stored = col
            .filter(|&col| self.zero.columns[col].present_count != 0)
            .map(|col| self.read_column(col))
            .transpose()?;
        if self.zero.legacy_overflow().is_none() {
            if col.is_some() || !self.zero.overflow_may_affect_value(path) {
                return Ok(ScalarProjection(stored));
            }
            let column = self
                .read_bucket(bucket_for(path), ReadOrigin::Query)?
                .map(|bucket| bucket.lookup(path, kind))
                .transpose()?
                .flatten();
            return Ok(ScalarProjection(column.map(Arc::new)));
        }
        if !self.zero.overflow_may_affect_value(path) {
            return Ok(ScalarProjection(stored));
        }
        let depth = path
            .iter()
            .filter(|step| matches!(step, PathStep::Each))
            .count();
        let overflow = self.read_column(self.zero.legacy_overflow().unwrap())?;
        let mut output = Column::new(depth as u8);
        for row in 0..self.zero.rows.len() {
            let mut values: BTreeMap<Vec<u32>, Cell> = stored
                .iter()
                .flat_map(|column| {
                    column
                        .row(row)
                        .map(|(coords, cell)| (coords.to_vec(), cell.clone()))
                })
                .collect();
            for (_, cell) in overflow.row(row) {
                for_each_patch(overflow_bytes(cell)?, |spilled, coords, patch| {
                    if let Some(relative) = path.strip_prefix(spilled) {
                        if relative.is_empty() {
                            let value = patch.value()?;
                            if VariantTag::of(&value) == kind {
                                values.insert(coords.to_vec(), Cell::from_json(&value)?);
                            }
                        } else if let Patch::Json(text) = patch {
                            visit(
                                &JsonValue::parse(text)?,
                                relative,
                                &mut coords.to_vec(),
                                &mut |coords, value| {
                                    if VariantTag::of(value) == kind {
                                        values.insert(coords.to_vec(), Cell::from_json(value)?);
                                    }
                                    Ok(())
                                },
                            )?;
                        }
                    }
                    Ok(())
                })?;
            }
            for (coords, cell) in values {
                output.push(row, &coords, cell);
            }
        }
        Ok(ScalarProjection(Some(Arc::new(output))))
    }
}

pub(crate) fn overflow_bytes(cell: &Cell) -> Result<&[u8]> {
    match cell {
        Cell::Overflow(value) => Ok(value),
        _ => Err(corrupt("AMAX overflow type")),
    }
}

fn place_projected(
    output: &mut BTreeMap<Vec<u32>, JsonValue>,
    path: &[PathStep],
    coords: &[u32],
    depth: usize,
    value: JsonValue,
) -> Result<()> {
    if path.is_empty() {
        output.insert(coords.to_vec(), value);
        return Ok(());
    }
    let target = output
        .get_mut(&coords[..depth])
        .ok_or_else(|| corrupt("AMAX missing projected ancestor"))?;
    place_under(target, path, &coords[depth..], value)
}

fn place(
    root: &mut Option<JsonValue>,
    path: &[PathStep],
    coords: &[u32],
    value: JsonValue,
) -> Result<()> {
    if path.is_empty() {
        *root = Some(value);
        return Ok(());
    }
    let root = root
        .as_mut()
        .ok_or_else(|| corrupt("AMAX missing document root"))?;
    place_under(root, path, coords, value)
}

fn append_duplicates(
    root: &mut JsonValue,
    path: &[PathStep],
    mut coords: &[u32],
    cell: &Cell,
    depth: usize,
) -> Result<()> {
    let JsonValue::Object(fields) = descend(root, path, &mut coords)? else {
        return Err(corrupt("AMAX missing duplicate member object"));
    };
    fields.extend(decode_duplicates(cell, depth)?);
    Ok(())
}

fn descend<'a>(
    mut root: &'a mut JsonValue,
    path: &[PathStep],
    coords: &mut &[u32],
) -> Result<&'a mut JsonValue> {
    for step in path {
        root = match (step, root) {
            (PathStep::Field(name), JsonValue::Object(fields)) => fields
                .iter_mut()
                .find(|(key, _)| key.as_str() == name.as_ref())
                .map(|(_, value)| value)
                .ok_or_else(|| corrupt("AMAX missing object ancestor"))?,
            (PathStep::Each, JsonValue::Array(items)) => array_slot(items, coords)?,
            _ => return Err(corrupt("AMAX ancestor type")),
        };
    }
    Ok(root)
}

fn place_under(
    root: &mut JsonValue,
    path: &[PathStep],
    mut coords: &[u32],
    value: JsonValue,
) -> Result<()> {
    let (last, rest) = path.split_last().unwrap();
    let root = descend(root, rest, &mut coords)?;
    match (last, root) {
        (PathStep::Field(name), JsonValue::Object(fields)) => {
            fields.push((name.to_string(), value))
        }
        (PathStep::Each, JsonValue::Array(items)) => *array_slot(items, &mut coords)? = value,
        _ => return Err(corrupt("AMAX container type")),
    }
    if !coords.is_empty() {
        return Err(corrupt("AMAX extra array coordinate"));
    }
    Ok(())
}

fn array_slot<'a>(items: &'a mut [JsonValue], coords: &mut &[u32]) -> Result<&'a mut JsonValue> {
    let (at, rest) = coords
        .split_first()
        .ok_or_else(|| corrupt("AMAX missing array coordinate"))?;
    *coords = rest;
    items
        .get_mut(*at as usize)
        .ok_or_else(|| corrupt("AMAX array coordinate outside container"))
}

fn visit(
    value: &JsonValue,
    path: &[PathStep],
    coords: &mut Vec<u32>,
    apply: &mut impl FnMut(&[u32], &JsonValue) -> Result<()>,
) -> Result<()> {
    match path.split_first() {
        None => apply(coords, value)?,
        Some((PathStep::Field(name), rest)) => {
            if let Some(child) = value.field(name) {
                visit(child, rest, coords, apply)?;
            }
        }
        Some((PathStep::Each, rest)) => {
            if let JsonValue::Array(items) = value {
                for (i, child) in items.iter().enumerate() {
                    coords.push(i as u32);
                    visit(child, rest, coords, apply)?;
                    coords.pop();
                }
            }
        }
    }
    Ok(())
}
