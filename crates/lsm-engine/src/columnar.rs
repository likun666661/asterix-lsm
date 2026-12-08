//! Arrow-independent tuple schema, projections, and scan results.

use std::ops::Range;
use std::sync::Arc;

use crate::sstable::pax_pages::locate;

use crate::error::corrupt;
use crate::format::{Decoder, put_bytes};
use crate::{Error, Result};

/// System columns accepted by columnar projections.
pub const PRIMARY_KEY_COLUMN: usize = usize::MAX;
pub const SEQUENCE_COLUMN: usize = usize::MAX - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ColumnType {
    Int64,
    DictBytes,
    Bytes,
}

/// The WAL and row APIs use a packed tuple. Int64 is little-endian. Byte
/// fields have a little-endian u32 length prefix, except for a trailing Bytes
/// field, which consumes the remainder of the tuple.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnarSchema {
    pub columns: Vec<ColumnType>,
    /// Int64 column used by inclusive scan bounds and component Zone Maps.
    pub filter_column: Option<usize>,
    /// Maximum entries in a stripe. Large entries can produce shorter stripes.
    pub stripe_rows: usize,
}

pub(crate) fn row_schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![ColumnType::Bytes],
        filter_column: None,
        stripe_rows: 4096,
    }
}

impl ColumnarSchema {
    pub(crate) fn validate(&self) -> Result<()> {
        if !(1..=256).contains(&self.columns.len())
            || !(1..=65536).contains(&self.stripe_rows)
            || self
                .filter_column
                .is_some_and(|i| self.columns.get(i) != Some(&ColumnType::Int64))
        {
            return Err(Error::InvalidConfig("invalid columnar schema"));
        }
        Ok(())
    }

    pub(crate) fn column_type(&self, index: usize) -> Option<ColumnType> {
        match index {
            PRIMARY_KEY_COLUMN => Some(ColumnType::Bytes),
            SEQUENCE_COLUMN => Some(ColumnType::Int64),
            _ => self.columns.get(index).copied(),
        }
    }

    pub(crate) fn split<'a>(
        &self,
        value: &'a [u8],
        mut visit: impl FnMut(usize, &'a [u8]),
    ) -> Result<()> {
        let mut input = Decoder::new(value);
        for (i, kind) in self.columns.iter().enumerate() {
            let field = match kind {
                ColumnType::Int64 => input.take(8)?,
                ColumnType::Bytes if i + 1 == self.columns.len() => input.remaining(),
                _ => input.bytes()?,
            };
            visit(i, field);
        }
        input.finish()
    }

    pub(crate) fn join<'a>(&self, fields: impl Iterator<Item = &'a [u8]>) -> Vec<u8> {
        let mut value = Vec::new();
        for (i, field) in fields.enumerate() {
            match self.columns[i] {
                ColumnType::Int64 => value.extend_from_slice(field),
                ColumnType::Bytes if i + 1 == self.columns.len() => value.extend_from_slice(field),
                _ => put_bytes(&mut value, field),
            }
        }
        value
    }

    pub(crate) fn filter(&self, value: &[u8], provided: Option<i64>) -> Result<Option<i64>> {
        let mut filter = None;
        self.split(value, |i, field| {
            if self.filter_column == Some(i) {
                filter = Some(i64::from_le_bytes(field.try_into().unwrap()));
            }
        })?;
        if self.filter_column.is_some() {
            if provided.is_some() && provided != filter {
                return Err(Error::InvalidConfig(
                    "write filter disagrees with the columnar tuple",
                ));
            }
            Ok(filter)
        } else {
            Ok(provided)
        }
    }

    pub(crate) fn layout(&self) -> Vec<u8> {
        let mut result = (self.filter_column.map_or(0, |i| i + 1) as u32)
            .to_le_bytes()
            .to_vec();
        result.extend(self.columns.iter().map(|kind| *kind as u8));
        result
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ColumnarScanOptions<'a> {
    pub projected_columns: &'a [usize],
    pub filter_bounds: (Option<i64>, Option<i64>),
    pub eq_filters: &'a [(usize, &'a [u8])],
    /// When false, neither look up nor populate decoded cache entries.
    pub fill_cache: bool,
}

#[derive(Debug, Default)]
pub struct ColumnarScanStats {
    pub components_total: u64,
    pub components_pruned: u64,
    pub stripes_total: u64,
    pub stripes_pruned: u64,
    pub stripes_read: u64,
    pub primary_block_reads: u64,
    pub bitmap_entries_skipped: u64,
    /// Physical PAX chunk bytes by payload column, including checksums.
    /// Legacy row blocks are attributed by logical field bytes.
    pub column_bytes_read: Vec<u64>,
    pub primary_key_bytes_read: u64,
    pub sequence_bytes_read: u64,
}

type Dictionary = Arc<[Vec<u8>]>;

/// A validated PAX column. Access by physical row index from the batch selection.
#[derive(Clone)]
pub struct ColumnChunk {
    bytes: Arc<Vec<u8>>,
    dictionary: Option<Dictionary>,
    kind: ColumnType,
    rows: usize,
    span: Range<usize>,
    pages: Option<Arc<ColumnPages>>,
}

struct ColumnPages {
    positions: Arc<[u32]>,
    chunks: Vec<Option<ColumnChunk>>,
}

impl ColumnChunk {
    pub(crate) fn decode(
        kind: ColumnType,
        rows: usize,
        bytes: Arc<Vec<u8>>,
        dictionary: Option<Dictionary>,
    ) -> Result<Self> {
        let len = bytes.len();
        Self::decode_slice(kind, rows, bytes, 0..len, dictionary)
    }

    pub(crate) fn decode_slice(
        kind: ColumnType,
        rows: usize,
        bytes: Arc<Vec<u8>>,
        span: Range<usize>,
        dictionary: Option<Dictionary>,
    ) -> Result<Self> {
        let chunk = Self {
            bytes,
            dictionary,
            kind,
            rows,
            span,
            pages: None,
        };
        let valid = match kind {
            ColumnType::Int64 => chunk.span.len() == rows * 8,
            ColumnType::DictBytes => {
                let len = chunk.dictionary.as_ref().map_or(0, |dict| dict.len());
                // A zero code is valid for a tombstone-only stripe.
                chunk.span.len() == rows * chunk.code_width()
                    && (0..rows).all(|i| chunk.code(i) < len.max(1))
            }
            ColumnType::Bytes => {
                let offsets_len = (rows + 1) * 4;
                chunk.span.len() >= offsets_len
                    && chunk.offset(0) == 0
                    && chunk.offset(rows) == chunk.span.len() - offsets_len
                    && (1..=rows).all(|i| chunk.offset(i - 1) <= chunk.offset(i))
            }
        };
        if !valid {
            return Err(corrupt("invalid column chunk"));
        }
        Ok(chunk)
    }

    pub(crate) fn memory_size(&self) -> usize {
        let arc_header = 2 * size_of::<usize>();
        arc_header
            + size_of::<Vec<u8>>()
            + self.bytes.capacity()
            + self.dictionary.as_ref().map_or(0, |dict| {
                arc_header
                    + dict.len() * size_of::<Vec<u8>>()
                    + dict.iter().map(Vec::capacity).sum::<usize>()
            })
    }

    pub(crate) fn paged(positions: Arc<[u32]>, chunks: Vec<Option<Self>>) -> Self {
        Self {
            kind: ColumnType::Bytes,
            rows: positions.len(),
            bytes: Arc::default(),
            dictionary: None,
            span: 0..0,
            pages: Some(Arc::new(ColumnPages { positions, chunks })),
        }
    }

    #[inline]
    fn data(&self) -> &[u8] {
        &self.bytes[self.span.clone()]
    }

    pub fn kind(&self) -> ColumnType {
        self.kind
    }

    #[inline]
    pub fn int64(&self, row: usize) -> i64 {
        i64::from_le_bytes(self.value(row).try_into().expect("Int64 column"))
    }

    /// Sequence system column values use unsigned little-endian integers.
    #[inline]
    pub fn sequence(&self, row: usize) -> u64 {
        u64::from_le_bytes(self.value(row).try_into().expect("sequence column"))
    }

    #[inline]
    pub fn value(&self, row: usize) -> &[u8] {
        assert!(row < self.rows, "column row out of bounds");
        if let Some(pages) = &self.pages {
            let (page, slot) = locate(pages.positions[row]);
            return pages.chunks[page]
                .as_ref()
                .expect("page selected for this row")
                .value(slot);
        }
        match self.kind {
            ColumnType::Int64 => &self.data()[row * 8..row * 8 + 8],
            ColumnType::DictBytes => self
                .dictionary
                .as_ref()
                .unwrap()
                .get(self.code(row))
                .map_or(&[], Vec::as_slice),
            ColumnType::Bytes => {
                let slab = (self.rows + 1) * 4;
                &self.data()[slab + self.offset(row)..slab + self.offset(row + 1)]
            }
        }
    }

    #[inline]
    pub fn dictionary(&self) -> Option<&[Vec<u8>]> {
        self.dictionary.as_deref()
    }

    #[inline]
    pub fn code(&self, row: usize) -> usize {
        if self.code_width() == 1 {
            usize::from(self.data()[row])
        } else {
            usize::from(u16::from_le_bytes(
                self.data()[row * 2..row * 2 + 2].try_into().unwrap(),
            ))
        }
    }

    #[inline]
    fn code_width(&self) -> usize {
        1 + usize::from(
            self.dictionary
                .as_ref()
                .is_some_and(|dict| dict.len() > 256),
        )
    }

    #[inline]
    fn offset(&self, row: usize) -> usize {
        u32::from_le_bytes(self.data()[row * 4..row * 4 + 4].try_into().unwrap()) as usize
    }
}

/// A possibly sparse selection over projected column chunks, in projection order.
pub struct ColumnarBatch {
    pub selection: Vec<u32>,
    pub columns: Vec<ColumnChunk>,
}

pub(crate) fn pack_bytes<'a>(values: impl ExactSizeIterator<Item = &'a [u8]>) -> Result<Vec<u8>> {
    let header = (values.len() + 1) * 4;
    let mut bytes = vec![0; header];
    for (i, value) in values.enumerate() {
        bytes.extend_from_slice(value);
        let end = u32::try_from(bytes.len() - header).map_err(|_| Error::Exhausted)?;
        bytes[(i + 1) * 4..(i + 2) * 4].copy_from_slice(&end.to_le_bytes());
    }
    Ok(bytes)
}

/// One projected point result. Fields are in request order and borrow the
/// compact result buffer.
pub struct ProjectedValue(pub(crate) Vec<u8>);

impl ProjectedValue {
    pub fn fields(&self) -> impl Iterator<Item = &[u8]> {
        let mut decoder = Decoder::new(&self.0);
        std::iter::from_fn(move || decoder.bytes().ok())
    }
}

pub struct ProjectedLookup {
    pub values: Vec<Option<ProjectedValue>>,
    pub lookup_stats: crate::LookupStats,
    pub column_stats: ColumnarScanStats,
}

pub(crate) struct LookupProjection<'a> {
    pub(crate) schema: &'a ColumnarSchema,
    pub(crate) columns: &'a [usize],
    pub(crate) stats: std::cell::RefCell<ColumnarScanStats>,
}

impl LookupProjection<'_> {
    pub(crate) fn encode_row(
        &self,
        mut entry: crate::memtable::Entry,
    ) -> Result<crate::memtable::Entry> {
        if let Some(value) = &mut entry.value {
            let mut fields = vec![&[][..]; self.schema.columns.len()];
            self.schema.split(value, |i, field| fields[i] = field)?;
            let mut projected = Vec::new();
            for &i in self.columns {
                let field = match i {
                    PRIMARY_KEY_COLUMN => &entry.key,
                    SEQUENCE_COLUMN => &entry.seq.to_le_bytes()[..],
                    _ => fields[i],
                };
                put_bytes(&mut projected, field);
            }
            *value = projected;
        }
        Ok(entry)
    }

    pub(crate) fn record(&self, column: usize, bytes: u64) {
        let mut stats = self.stats.borrow_mut();
        match column {
            PRIMARY_KEY_COLUMN => stats.primary_key_bytes_read += bytes,
            SEQUENCE_COLUMN => stats.sequence_bytes_read += bytes,
            i => stats.column_bytes_read[i] += bytes,
        }
    }
}
