use std::collections::HashSet;
use std::sync::Arc;

use super::overflow::{OverflowIndex, spill_json};
use super::{
    JsonValue, SchemaTree, VariantTag,
    json::MAX_DEPTH,
    schema::{NodeId, StepRef},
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

pub(crate) struct Shredded {
    pub schema: SchemaTree,
    pub columns: Vec<Column>,
    pub overflow: Column,
    pub overflow_index: OverflowIndex,
}

impl Shredded {
    pub fn new() -> Self {
        Self {
            schema: SchemaTree::default(),
            columns: Vec::new(),
            overflow: Column::new(0),
            overflow_index: OverflowIndex::default(),
        }
    }

    pub fn from_docs(docs: &[Document], limit: usize) -> Result<Self> {
        let mut output = Self::new();
        let mut shred = Shredder {
            output: &mut output,
            row: 0,
            limit,
            coords: Vec::new(),
            spilled: Vec::new(),
        };
        let mut path = Vec::new();
        for (row, doc) in docs.iter().enumerate() {
            if let Some(value) = &doc.value {
                shred.row = row;
                shred.visit(None, &mut path, value)?;
                if !shred.spilled.is_empty() {
                    shred.output.overflow.push(
                        row,
                        &[],
                        Cell::Overflow(Arc::from(shred.spilled.as_slice())),
                    );
                    shred.spilled.clear();
                }
            }
        }
        Ok(output)
    }
}

struct Shredder<'a> {
    output: &'a mut Shredded,
    row: usize,
    limit: usize,
    coords: Vec<u32>,
    spilled: Vec<u8>,
}

impl Shredder<'_> {
    fn visit<'a>(
        &mut self,
        parent: Option<(NodeId, StepRef<'a>)>,
        path: &mut Vec<StepRef<'a>>,
        value: &'a JsonValue,
    ) -> Result<()> {
        if path.len() > MAX_DEPTH {
            return Err(corrupt("JSON nesting limit exceeded"));
        }
        let kind = VariantTag::of(value);
        // A single opaque subtree preserves repeated object names verbatim.
        if let JsonValue::Object(fields) = value
            && fields.len() > 1
            && has_duplicate_names(fields)
        {
            return self.spill(path, value);
        }
        let node = match parent {
            None => 0,
            Some((node, step)) => match self.child(node, step) {
                Some(child) => child,
                None => return self.spill(path, value),
            },
        };
        let col = match self.output.schema.column(node, kind) {
            Some(col) => col,
            None if self.room() => {
                let col = self.output.schema.add_column(node, path, kind);
                self.output
                    .columns
                    .push(Column::new(self.coords.len() as u8));
                col
            }
            None => return self.spill(path, value),
        };
        self.output.columns[col].push(self.row, &self.coords, Cell::from_json(value)?);
        match value {
            JsonValue::Object(fields) => {
                for (key, child) in fields {
                    let step = StepRef::Field(key);
                    path.push(step);
                    self.visit(Some((node, step)), path, child)?;
                    path.pop();
                }
            }
            JsonValue::Array(items) => {
                path.push(StepRef::Each);
                for (index, item) in items.iter().enumerate() {
                    self.coords.push(index as u32);
                    self.visit(Some((node, StepRef::Each)), path, item)?;
                    self.coords.pop();
                }
                path.pop();
            }
            _ => {}
        }
        Ok(())
    }

    fn child(&mut self, node: NodeId, step: StepRef<'_>) -> Option<NodeId> {
        self.output.schema.child(node, step).or_else(|| {
            self.room()
                .then(|| self.output.schema.add_child(node, step))
        })
    }

    fn room(&self) -> bool {
        self.output.schema.columns.len() < self.limit
    }

    fn spill(&mut self, path: &[StepRef<'_>], value: &JsonValue) -> Result<()> {
        self.output.overflow_index.insert(path);
        spill_json(&mut self.spilled, path, &self.coords, value)
    }
}

fn has_duplicate_names(fields: &[(String, JsonValue)]) -> bool {
    if fields.len() <= 12 {
        return fields
            .iter()
            .enumerate()
            .any(|(i, (name, _))| fields[..i].iter().any(|(other, _)| other == name));
    }
    let mut seen = HashSet::with_capacity(fields.len());
    fields.iter().any(|(name, _)| !seen.insert(name))
}
