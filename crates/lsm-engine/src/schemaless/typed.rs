use std::mem::size_of;
use std::ops::Range;

use xxhash_rust::xxh3::xxh3_64;

use super::{Cell, Column, JsonValue, VariantTag};
use crate::{Error, Result, error::corrupt};

#[derive(Debug)]
pub struct TypedColumn {
    pub(crate) offsets: Vec<u32>,
    coordinates: Vec<u32>,
    depth: usize,
    rows: usize,
    pub(crate) values: TypedValues,
}

impl TypedColumn {
    /// Decoded row boundaries. An empty slice denotes one value per row.
    pub fn row_offsets(&self) -> &[u32] {
        &self.offsets
    }

    pub fn values(&self) -> &TypedValues {
        &self.values
    }

    pub(crate) fn empty(rows: usize, depth: u8, kind: Option<VariantTag>) -> Self {
        Self {
            offsets: vec![0; rows + 1],
            coordinates: Vec::new(),
            depth: usize::from(depth),
            rows,
            values: TypedValues::LevelsOnly(kind.unwrap_or(VariantTag::Null)),
        }
    }

    pub fn range(&self, row: usize) -> Range<usize> {
        if row >= self.rows {
            return 0..0;
        }
        if self.offsets.is_empty() {
            row..row + 1
        } else {
            self.offsets[row] as usize..self.offsets[row + 1] as usize
        }
    }

    pub fn row(&self, row: usize) -> impl ExactSizeIterator<Item = (&[u32], CellRef<'_>)> {
        self.range(row).map(|index| {
            (
                &self.coordinates[index * self.depth..(index + 1) * self.depth],
                self.values.cell(index),
            )
        })
    }

    pub fn boxed(&self) -> Column {
        let mut output = Column::new(self.depth as u8);
        let dictionary = match &self.values {
            TypedValues::DictStrings(dict) | TypedValues::DictNumbers(dict) => (0..dict.len())
                .map(|code| {
                    let text = dict.text(code);
                    if matches!(self.values, TypedValues::DictStrings(_)) {
                        Cell::Str(text.into())
                    } else {
                        Cell::Number(text.into())
                    }
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        for row in 0..self.rows {
            for index in self.range(row) {
                let cell = match &self.values {
                    TypedValues::DictStrings(dict) | TypedValues::DictNumbers(dict) => {
                        dictionary[dict.codes[index] as usize].clone()
                    }
                    _ => self.values.cell(index).boxed(),
                };
                let coords = &self.coordinates[index * self.depth..(index + 1) * self.depth];
                output.push(row, coords, cell);
            }
        }
        output
    }

    pub fn memory_size(&self) -> usize {
        size_of::<Self>()
            + allocated(&self.offsets)
            + allocated(&self.coordinates)
            + self.values.heap_bytes()
    }
}

/// Collect row boundaries separately from the value stream. Depth zero and
/// one tuple per row imply a dense page, so no row offsets are allocated.
pub(crate) struct Layout {
    offsets: Vec<u32>,
    coordinates: Vec<u32>,
    depth: usize,
    rows: usize,
    count: u32,
}

impl Layout {
    pub fn new(rows: usize, depth: u8, dense: bool) -> Self {
        Self {
            offsets: if dense {
                Vec::new()
            } else {
                Vec::with_capacity(rows + 1)
            },
            coordinates: Vec::new(),
            depth: usize::from(depth),
            rows,
            count: 0,
        }
    }

    pub fn push(&mut self, row: usize, coords: &[u32]) {
        self.start_row(row);
        self.coordinates.extend_from_slice(coords);
        self.count += 1;
    }

    pub fn push_consecutive(&mut self, row: usize, coords: &[u32], end: u32) {
        self.start_row(row);
        let (&start, outer) = coords.split_last().unwrap();
        let count = end - start;
        self.coordinates.reserve(count as usize * self.depth);
        for inner in start..end {
            self.coordinates.extend_from_slice(outer);
            self.coordinates.push(inner);
        }
        self.count += count;
    }

    fn start_row(&mut self, row: usize) {
        if self.offsets.capacity() != 0 && self.offsets.len() <= row {
            self.offsets.resize(row + 1, self.count);
        }
    }

    pub fn finish(mut self, values: TypedValues) -> TypedColumn {
        if self.offsets.capacity() != 0 {
            self.offsets.resize(self.rows + 1, self.count);
        }
        TypedColumn {
            offsets: self.offsets,
            coordinates: self.coordinates,
            depth: self.depth,
            rows: self.rows,
            values,
        }
    }
}

#[derive(Debug)]
pub enum TypedValues {
    LevelsOnly(VariantTag),
    Bool(Vec<u8>),
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    FlatStrings(FlatBytes),
    DictStrings(DictBytes),
    FlatNumbers(FlatBytes),
    DictNumbers(DictBytes),
    ArrayLengths(Vec<u32>),
    LegacyOverflow(FlatBytes),
}

impl TypedValues {
    fn cell(&self, i: usize) -> CellRef<'_> {
        match self {
            Self::LevelsOnly(VariantTag::Null) => CellRef::Null,
            Self::LevelsOnly(_) => CellRef::Object,
            Self::Bool(bits) => CellRef::Bool(bits[i / 8] & (1 << (i % 8)) != 0),
            Self::Int64(values) => CellRef::Int64(values[i]),
            Self::Float64(values) => CellRef::Float64(values[i]),
            Self::FlatStrings(bytes) => CellRef::Str(bytes.text(i)),
            Self::DictStrings(dict) => CellRef::Str(dict.text(dict.codes[i] as usize)),
            Self::FlatNumbers(bytes) => CellRef::Number(bytes.text(i)),
            Self::DictNumbers(dict) => CellRef::Number(dict.text(dict.codes[i] as usize)),
            Self::ArrayLengths(values) => CellRef::Array(values[i]),
            Self::LegacyOverflow(bytes) => CellRef::Overflow(bytes.get(i)),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::LevelsOnly(_) => 0,
            Self::Bool(bits) => allocated(bits),
            Self::Int64(values) => allocated(values),
            Self::Float64(values) => allocated(values),
            Self::FlatStrings(bytes) | Self::FlatNumbers(bytes) | Self::LegacyOverflow(bytes) => {
                bytes.heap_bytes()
            }
            Self::DictStrings(dict) | Self::DictNumbers(dict) => {
                dict.bytes.heap_bytes() + allocated(&dict.codes) + allocated(&dict.lookup)
            }
            Self::ArrayLengths(values) => allocated(values),
        }
    }
}

fn allocated<T>(values: &Vec<T>) -> usize {
    values.capacity() * size_of::<T>()
}

#[derive(Debug)]
pub struct FlatBytes {
    data: Vec<u8>,
    offsets: Vec<u32>,
}

impl FlatBytes {
    pub(crate) fn from_strings(data: Vec<u8>, offsets: Vec<u32>) -> Result<Self> {
        let text = std::str::from_utf8(&data).map_err(|_| corrupt("AMAX FSST UTF-8"))?;
        if offsets
            .iter()
            .any(|&at| !text.is_char_boundary(at as usize))
        {
            return Err(corrupt("AMAX FSST string boundary"));
        }
        Ok(Self { data, offsets })
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    pub fn offsets(&self) -> &[u32] {
        &self.offsets
    }

    pub(crate) fn new(count: usize, bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(count + 1);
        offsets.push(0);
        Self {
            data: Vec::with_capacity(bytes),
            offsets,
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) {
        self.data.extend_from_slice(bytes);
        // Both page formats limit the input stream to at most 256 MiB.
        self.offsets.push(self.data.len() as u32);
    }

    pub fn get(&self, i: usize) -> &[u8] {
        &self.data[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    pub fn nonempty(&self, i: usize) -> bool {
        self.offsets[i] != self.offsets[i + 1]
    }

    pub fn text(&self, i: usize) -> &str {
        std::str::from_utf8(self.get(i)).expect("AMAX string validated during decode")
    }

    fn heap_bytes(&self) -> usize {
        allocated(&self.data) + allocated(&self.offsets)
    }
}

#[derive(Debug)]
pub struct DictBytes {
    // Same contiguous data/offsets layout as a flat page, indexed by code.
    bytes: FlatBytes,
    pub(crate) codes: Vec<u32>,
    lookup: Vec<u32>,
}

impl DictBytes {
    pub fn dictionary(&self) -> &FlatBytes {
        &self.bytes
    }

    pub fn codes(&self) -> &[u32] {
        &self.codes
    }

    pub(crate) fn new(bytes: FlatBytes, mut codes: Vec<u32>) -> Self {
        let len = bytes.offsets.len() - 1;
        let mut dict = Self {
            bytes,
            codes: Vec::new(),
            lookup: vec![0; (len * 2).next_power_of_two()],
        };
        let mut canonical = vec![0; len];
        for (code, first) in canonical.iter_mut().enumerate() {
            let slot = dict.slot(dict.bytes.get(code));
            if dict.lookup[slot] == 0 {
                dict.lookup[slot] = code as u32 + 1;
            }
            *first = dict.lookup[slot] - 1;
        }
        // The writer emits unique entries. Also accept older/noncanonical
        // dictionaries with equivalent entries and use their first code.
        for code in &mut codes {
            *code = canonical[*code as usize];
        }
        dict.codes = codes;
        dict
    }

    fn slot(&self, needle: &[u8]) -> usize {
        let mask = self.lookup.len() - 1;
        let mut i = xxh3_64(needle) as usize & mask;
        while self.lookup[i] != 0 && self.bytes.get((self.lookup[i] - 1) as usize) != needle {
            i = (i + 1) & mask;
        }
        i
    }

    pub fn find(&self, needle: &[u8]) -> Option<u32> {
        self.lookup[self.slot(needle)].checked_sub(1)
    }

    pub fn len(&self) -> usize {
        self.bytes.offsets.len() - 1
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn nonempty(&self, code: u32) -> bool {
        self.bytes.nonempty(code as usize)
    }

    pub fn text(&self, code: usize) -> &str {
        self.bytes.text(code)
    }
}

#[derive(Clone, Copy)]
pub enum CellRef<'a> {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Number(&'a str),
    Str(&'a str),
    Object,
    Array(u32),
    Overflow(&'a [u8]),
}

impl<'a> CellRef<'a> {
    pub fn from_json(value: &'a JsonValue) -> Result<Self> {
        Ok(match value {
            JsonValue::Null => Self::Null,
            JsonValue::Bool(v) => Self::Bool(*v),
            JsonValue::Int64(v) => Self::Int64(*v),
            JsonValue::Float64(v) if v.is_finite() => Self::Float64(*v),
            JsonValue::Float64(_) => return Err(corrupt("non-finite JSON float")),
            JsonValue::Number(v) => Self::Number(v),
            JsonValue::Str(v) => Self::Str(v),
            JsonValue::Object(_) => Self::Object,
            JsonValue::Array(v) => {
                Self::Array(u32::try_from(v.len()).map_err(|_| Error::Exhausted)?)
            }
        })
    }

    pub fn boxed(self) -> Cell {
        match self {
            Self::Null => Cell::Null,
            Self::Bool(v) => Cell::Bool(v),
            Self::Int64(v) => Cell::Int64(v),
            Self::Float64(v) => Cell::Float64(v),
            Self::Number(v) => Cell::Number(v.into()),
            Self::Str(v) => Cell::Str(v.into()),
            Self::Object => Cell::Object,
            Self::Array(v) => Cell::Array(v),
            Self::Overflow(v) => Cell::Overflow(v.into()),
        }
    }

    pub fn to_json(self) -> Result<JsonValue> {
        Ok(match self {
            Self::Null => JsonValue::Null,
            Self::Bool(v) => JsonValue::Bool(v),
            Self::Int64(v) => JsonValue::Int64(v),
            Self::Float64(v) => JsonValue::Float64(v),
            Self::Number(v) => JsonValue::Number(v.to_owned()),
            Self::Str(v) => JsonValue::Str(v.to_owned()),
            Self::Object => JsonValue::Object(Vec::new()),
            Self::Array(len) => {
                let len = len as usize;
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

    pub fn kind(self) -> Option<VariantTag> {
        Some(match self {
            Self::Null => VariantTag::Null,
            Self::Bool(_) => VariantTag::Bool,
            Self::Int64(_) => VariantTag::Int64,
            Self::Float64(_) => VariantTag::Float64,
            Self::Number(_) => VariantTag::Number,
            Self::Str(_) => VariantTag::Str,
            Self::Object => VariantTag::Object,
            Self::Array(_) => VariantTag::Array,
            Self::Overflow(_) => return None,
        })
    }

    pub fn overflow(self) -> Result<&'a [u8]> {
        match self {
            Self::Overflow(bytes) => Ok(bytes),
            _ => Err(corrupt("AMAX overflow type")),
        }
    }
}
