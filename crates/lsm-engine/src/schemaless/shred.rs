use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::shared::encode_duplicates;
use super::{
    JsonValue, PathPolicy, PathStep, SchemaTree, VariantTag, json::MAX_DEPTH, schema::StepRef,
};
use crate::{Error, Result, error::corrupt};

/// A tombstone has a sequence number and no document. JSON null is a document.
#[derive(Debug)]
pub struct Document {
    pub key: Vec<u8>,
    pub seq: u64,
    pub value: Option<JsonValue>,
}

/// Container cells preserve empty containers and the physical indices of
/// subsequent elements, including elements of a different union variant.
#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Number(Arc<str>),
    Str(Arc<str>),
    Object,
    Array(u32),
    #[doc(hidden)]
    Overflow(Arc<[u8]>),
}

impl Cell {
    pub(crate) fn from_json(value: &JsonValue) -> Result<Self> {
        Ok(match value {
            JsonValue::Null => Self::Null,
            JsonValue::Bool(v) => Self::Bool(*v),
            JsonValue::Int64(v) => Self::Int64(*v),
            JsonValue::Float64(v) if v.is_finite() => Self::Float64(*v),
            JsonValue::Float64(_) => return Err(corrupt("non-finite JSON float")),
            JsonValue::Number(v) => Self::Number(Arc::from(v.as_str())),
            JsonValue::Str(v) => Self::Str(Arc::from(v.as_str())),
            JsonValue::Object(_) => Self::Object,
            JsonValue::Array(v) => {
                Self::Array(u32::try_from(v.len()).map_err(|_| Error::Exhausted)?)
            }
        })
    }

    pub(crate) fn to_json(&self) -> Result<JsonValue> {
        Ok(match self {
            Self::Null => JsonValue::Null,
            Self::Bool(v) => JsonValue::Bool(*v),
            Self::Int64(v) => JsonValue::Int64(*v),
            Self::Float64(v) => JsonValue::Float64(*v),
            Self::Number(v) => JsonValue::Number(v.to_string()),
            Self::Str(v) => JsonValue::Str(v.to_string()),
            Self::Object => JsonValue::Object(Vec::new()),
            Self::Array(len) => {
                let len = *len as usize;
                let mut values = Vec::new();
                values
                    .try_reserve_exact(len)
                    .map_err(|_| Error::Exhausted)?;
                values.resize(len, JsonValue::Null);
                JsonValue::Array(values)
            }
            Self::Overflow(_) => return Err(corrupt("unexpected AMAX overflow cell")),
        })
    }
}

#[derive(Debug)]
pub struct Column {
    pub(crate) offsets: Vec<usize>,
    pub(crate) coordinates: Vec<u32>,
    pub(crate) values: Vec<Cell>,
    pub(crate) depth: usize,
}

impl Column {
    pub(crate) fn new(depth: u8) -> Self {
        Self {
            offsets: Vec::new(),
            coordinates: Vec::new(),
            values: Vec::new(),
            depth: usize::from(depth),
        }
    }

    pub(crate) fn push(&mut self, row: usize, coords: &[u32], value: Cell) {
        debug_assert_eq!(coords.len(), self.depth);
        if self.offsets.len() <= row {
            self.offsets.resize(row + 1, self.values.len());
        }
        self.coordinates.extend_from_slice(coords);
        self.values.push(value);
    }

    pub fn row(&self, row: usize) -> impl ExactSizeIterator<Item = (&[u32], &Cell)> {
        let start = self.offsets.get(row).copied().unwrap_or(self.values.len());
        let end = self
            .offsets
            .get(row + 1)
            .copied()
            .unwrap_or(self.values.len());
        (start..end).map(|i| (self.coords(i), &self.values[i]))
    }

    pub(crate) fn coords(&self, i: usize) -> &[u32] {
        &self.coordinates[i * self.depth..(i + 1) * self.depth]
    }

    pub(crate) fn memory_size(&self) -> usize {
        size_of::<Self>()
            + self.offsets.capacity() * size_of::<usize>()
            + self.coordinates.capacity() * size_of::<u32>()
            + self.values.capacity() * size_of::<Cell>()
            + self
                .values
                .iter()
                .map(|cell| match cell {
                    Cell::Str(v) | Cell::Number(v) => v.len(),
                    Cell::Overflow(v) => v.len(),
                    _ => 0,
                })
                .sum::<usize>()
    }
}

/// Pending candidates keep an offset per present row. One-off keys late
/// in a leaf do not allocate offsets for preceding missing documents.
pub(crate) struct CandidateColumn {
    pub rows: Vec<(usize, usize)>,
    pub coordinates: Vec<u32>,
    pub values: Vec<Cell>,
    depth: usize,
}

impl CandidateColumn {
    fn new(depth: usize) -> Self {
        Self {
            rows: Vec::new(),
            coordinates: Vec::new(),
            values: Vec::new(),
            depth,
        }
    }

    pub fn push(&mut self, row: usize, coords: &[u32], value: Cell) {
        debug_assert_eq!(coords.len(), self.depth);
        debug_assert!(self.rows.last().is_none_or(|&(last, _)| last <= row));
        if self.rows.last().is_none_or(|&(last, _)| last != row) {
            self.rows.push((row, self.values.len()));
        }
        self.coordinates.extend_from_slice(coords);
        self.values.push(value);
    }

    pub fn coords(&self, i: usize) -> &[u32] {
        &self.coordinates[i * self.depth..(i + 1) * self.depth]
    }

    pub fn into_dense(self) -> Column {
        let mut offsets = Vec::with_capacity(self.rows.last().map_or(0, |&(row, _)| row + 1));
        for (row, offset) in self.rows {
            offsets.resize(row + 1, offset);
        }
        Column {
            offsets,
            coordinates: self.coordinates,
            values: self.values,
            depth: self.depth,
        }
    }
}

/// A typed path/variant or a binary side stream of subsequent duplicate members.
pub(crate) struct PathColumn {
    pub path: Vec<PathStep>,
    pub kind: Option<VariantTag>,
    pub column: CandidateColumn,
}

impl PathColumn {
    pub fn new(path: Vec<PathStep>, kind: Option<VariantTag>) -> Self {
        let depth = path.iter().filter(|step| **step == PathStep::Each).count();
        Self {
            path,
            kind,
            column: CandidateColumn::new(depth),
        }
    }
}

pub(crate) struct Shredded {
    pub schema: SchemaTree,
    pub columns: Vec<Column>,
    pub shared: Vec<PathColumn>,
}

impl Shredded {
    pub fn from_docs(docs: &[Document], limit: usize, policy: PathPolicy) -> Result<Self> {
        let mut shred = Shredder::default();
        let mut path = Vec::new();
        let mut coords = Vec::new();
        for (row, doc) in docs.iter().enumerate() {
            if let Some(value) = &doc.value {
                shred.visit(row, &mut path, &mut coords, value)?;
            }
        }
        Ok(Self::admit(shred.columns, limit, policy))
    }

    pub fn admit(mut candidates: Vec<PathColumn>, limit: usize, policy: PathPolicy) -> Self {
        if policy == PathPolicy::FrequencyRanked {
            candidates.sort_unstable_by(|a, b| {
                b.column
                    .rows
                    .len()
                    .cmp(&a.column.rows.len())
                    .then_with(|| a.path.len().cmp(&b.path.len()))
                    .then_with(|| a.path.cmp(&b.path))
                    .then_with(|| a.kind.cmp(&b.kind))
            });
        }
        let mut output = Self {
            schema: SchemaTree::default(),
            columns: Vec::new(),
            shared: Vec::new(),
        };
        for candidate in candidates {
            // A child appears in a subset of its parent's documents. Frequency
            // rank with the depth tie break therefore admits ancestors first.
            if let Some(kind) = candidate.kind
                && output.columns.len() < limit
            {
                let steps: Vec<_> = candidate.path.iter().map(StepRef::from).collect();
                if output.schema.admit(&steps, kind, limit).is_some() {
                    output.columns.push(candidate.column.into_dense());
                    continue;
                }
            }
            output.shared.push(candidate);
        }
        output
    }
}

#[derive(Default)]
pub(crate) struct Shredder<'a> {
    paths: HashMap<Vec<StepRef<'a>>, [Option<usize>; 9]>,
    pub columns: Vec<PathColumn>,
}

impl<'a> Shredder<'a> {
    pub fn visit(
        &mut self,
        row: usize,
        path: &mut Vec<StepRef<'a>>,
        coords: &mut Vec<u32>,
        value: &'a JsonValue,
    ) -> Result<()> {
        if path.len() > MAX_DEPTH {
            return Err(corrupt("JSON nesting limit exceeded"));
        }
        self.push(
            row,
            path,
            coords,
            Some(VariantTag::of(value)),
            Cell::from_json(value)?,
        );
        match value {
            JsonValue::Object(fields) => {
                let mut seen = HashSet::new();
                let mut duplicates = Vec::new();
                for (i, (key, child)) in fields.iter().enumerate() {
                    let first = if fields.len() <= 12 {
                        !fields[..i].iter().any(|(other, _)| other == key)
                    } else {
                        seen.insert(key)
                    };
                    if first {
                        path.push(StepRef::Field(key));
                        self.visit(row, path, coords, child)?;
                        path.pop();
                    } else {
                        duplicates.push((key, child));
                    }
                }
                if !duplicates.is_empty() {
                    let bytes = encode_duplicates(&duplicates, path.len())?;
                    self.push(row, path, coords, None, Cell::Overflow(bytes.into()));
                }
            }
            JsonValue::Array(items) => {
                path.push(StepRef::Each);
                for (index, item) in items.iter().enumerate() {
                    coords.push(index as u32);
                    self.visit(row, path, coords, item)?;
                    coords.pop();
                }
                path.pop();
            }
            _ => {}
        }
        Ok(())
    }

    fn push(
        &mut self,
        row: usize,
        path: &[StepRef<'a>],
        coords: &[u32],
        kind: Option<VariantTag>,
        value: Cell,
    ) {
        let ids = match self.paths.get_mut(path) {
            Some(ids) => ids,
            None => self.paths.entry(path.to_vec()).or_default(),
        };
        let id = *ids[kind.map_or(8, |kind| kind as usize)].get_or_insert_with(|| {
            self.columns.push(PathColumn::new(
                path.iter().copied().map(PathStep::from).collect(),
                kind,
            ));
            self.columns.len() - 1
        });
        self.columns[id].column.push(row, coords, value);
    }
}
