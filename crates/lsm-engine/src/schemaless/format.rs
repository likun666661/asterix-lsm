use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::num::NonZeroU64;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{
        AtomicBool, AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
};

use super::blob::BlobStore;
use super::codec::{self, DecodePage, Encoding, LevelEncoding, ValueEncoding};
use super::inverted::{self, Builders, SchemalessInvertedIndex, inverted_sidecar_path};
use super::key_seq::KeySeqBlock;
use super::leaf_filters::{
    self, ElasticFilterBundle, FilterBuilder, LeafFilterSpec, TableFilterBundle,
    filter_sidecar_path,
};
use super::overflow::OverflowIndex;
use super::schema::StepRef;
use super::shared::{self, MAX_BUCKET_RAW, SHARED_BUCKETS, SharedBucket};
use super::shred::Shredded;
use super::typed::TypedColumn;
use super::wire::{
    FRAME_OVERHEAD, Input, check_crc, frame, frame_uncompressed, put_bytes, put_path, put_u32,
    unframe,
};
use super::{
    Column, ColumnId, DEFAULT_MAX_DYNAMIC_PATHS, Document, JsonValue, PathPolicy, PathStep,
    SchemaTree, VariantTag,
};
use crate::bitmap::DeleteBitmap;
use crate::cache::{CacheTree, CachedBlock};
use crate::inverted::{DictLayout, InvSource, PostingPolicy};
use crate::{BlockCache, ConfiscatedLease, Error, ReadOrigin, Result, error::corrupt};

const HEADER: u64 = 16;
const META_MAGIC: &[u8; 8] = b"ASTRMT01";
const MAX_PAGE_ZERO: usize = 64 << 20;
const MAX_WIRE_PAGE: usize = 512 << 20;
const PACKING_HEADER: usize = 20;
const DIRECTORY_ENTRY: usize = 40;
pub const DEFAULT_MAX_LEAF_ROWS: usize = 4096;
pub const MAX_LEAF_ROWS_LIMIT: usize = u16::MAX as usize;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Version {
    V1 = 1,
    V2,
    V3,
    V4,
    V5,
    V6,
}

impl Version {
    fn from_number(number: u8) -> Result<Self> {
        match number {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            3 => Ok(Self::V3),
            4 => Ok(Self::V4),
            5 => Ok(Self::V5),
            6 => Ok(Self::V6),
            _ => Err(corrupt("AMAX version")),
        }
    }

    fn packed(self) -> bool {
        matches!(self, Self::V5 | Self::V6)
    }

    fn has_key_block(self) -> bool {
        matches!(self, Self::V3 | Self::V4 | Self::V5 | Self::V6)
    }

    fn level_encoding(self) -> LevelEncoding {
        match self {
            Self::V4 | Self::V5 | Self::V6 => LevelEncoding::ArrayDelimiter,
            _ => LevelEncoding::RepCoords,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PackingOptions {
    /// Zero writes columns sequentially in schema order. Other sizes are
    /// powers of two from 4 KiB through 1 MiB.
    pub physical_page_size: usize,
    pub empty_page_tolerance: f64,
}

impl Default for PackingOptions {
    fn default() -> Self {
        Self {
            physical_page_size: 16 << 10,
            empty_page_tolerance: 0.25,
        }
    }
}

impl PackingOptions {
    fn valid_page_size(bytes: usize) -> bool {
        bytes == 0 || ((4096..=1_048_576).contains(&bytes) && bytes.is_power_of_two())
    }

    fn padding(self, cursor: u64, wire_size: usize) -> usize {
        let page = self.physical_page_size;
        if page == 0 {
            return 0;
        }
        let remaining = page - (cursor % page as u64) as usize;
        if remaining < page
            && wire_size > remaining
            && remaining as f64 <= self.empty_page_tolerance * page as f64
        {
            remaining
        } else {
            0
        }
    }
}

#[derive(Clone, Debug)]
pub struct TableOptions {
    pub max_dynamic_paths: usize,
    pub max_leaf_rows: usize,
    pub path_policy: PathPolicy,
    pub value_encoding: ValueEncoding,
    pub level_encoding: LevelEncoding,
    pub packing: PackingOptions,
    /// Optionally reserve encoded-leaf staging buffers against a shared cache.
    pub write_cache: Option<Arc<BlockCache>>,
    /// Each encoded block up to this size stays in its scratch buffer.
    pub scratch_threshold_bytes: usize,
    /// Select the original ASTRSC04 envelope for historical AD ablations.
    /// RepCoords continues to select ASTRSC03.
    pub legacy_array_delimiter: bool,
    pub inverted_paths: Vec<Vec<PathStep>>,
    pub inverted_layout: DictLayout,
    pub inverted_policy: PostingPolicy,
    pub inverted_roaring_threshold: u32,
    pub leaf_filters: Vec<LeafFilterSpec>,
}

impl Default for TableOptions {
    fn default() -> Self {
        Self {
            max_dynamic_paths: DEFAULT_MAX_DYNAMIC_PATHS,
            max_leaf_rows: DEFAULT_MAX_LEAF_ROWS,
            path_policy: PathPolicy::default(),
            value_encoding: ValueEncoding::default(),
            level_encoding: LevelEncoding::default(),
            packing: PackingOptions::default(),
            write_cache: None,
            scratch_threshold_bytes: 4 << 10,
            legacy_array_delimiter: false,
            inverted_paths: Vec::new(),
            inverted_layout: DictLayout::BlockFst,
            inverted_policy: PostingPolicy::Hybrid3Tier,
            inverted_roaring_threshold: 2048,
            leaf_filters: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowMeta {
    pub key: Vec<u8>,
    pub seq: u64,
    pub live: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LookupHit {
    pub ordinal: usize,
    pub seq: u64,
    pub live: bool,
}

#[derive(Clone, Debug)]
pub struct ColumnMeta {
    pub offset: u64,
    pub wire_size: usize,
    pub raw_size: usize,
    /// Overflow has its own variable-width encoding and no JSON variant.
    pub kind: Option<VariantTag>,
    pub encoding: Encoding,
    pub max_def: u8,
    pub max_rep: u8,
    /// Counts defined tuples, including explicitly null values and containers.
    pub present_count: usize,
    pub min_prefix: [u8; 8],
    pub max_prefix: [u8; 8],
}

impl ColumnMeta {
    pub fn may_contain_int(&self, lo: Option<i64>, hi: Option<i64>) -> bool {
        self.present_count != 0
            && self.kind == Some(VariantTag::Int64)
            && lo.is_none_or(|lo| self.max_prefix >= codec::int_prefix(lo))
            && hi.is_none_or(|hi| self.min_prefix <= codec::int_prefix(hi))
    }

    pub fn may_contain_str(&self, key: &str) -> bool {
        let key = codec::str_prefix(key);
        self.present_count != 0
            && self.kind == Some(VariantTag::Str)
            && self.min_prefix <= key
            && key <= self.max_prefix
    }
}

pub struct PageZero {
    pub first_pos: u64,
    pub row_count: usize,
    pub live_rows: usize,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    live_bits: Vec<u64>,
    keys: Keys,
    pub schema: SchemaTree,
    /// Typed column metadata, followed by the overflow column for ASTRSC01.
    pub columns: Vec<ColumnMeta>,
    /// On-disk bytes for the complete Page Zero, including its length prefix.
    pub wire_size: usize,
    pub shared_buckets: Vec<SharedBucketMeta>,
    pub(crate) overflow_index: OverflowIndex,
    physical_page_size: usize,
    padding_bytes: u64,
}

enum Keys {
    Inline(Vec<RowMeta>),
    Block(KeySeqMeta),
}

struct KeySeqMeta {
    offset: u64,
    wire_size: usize,
    raw_size: usize,
}

#[derive(Clone, Debug)]
pub struct SharedBucketMeta {
    pub offset: u64,
    pub wire_size: usize,
    pub raw_size: usize,
    pub distinct_paths: usize,
}

impl PageZero {
    pub fn min_key(&self) -> &[u8] {
        &self.min_key
    }
    pub fn max_key(&self) -> &[u8] {
        &self.max_key
    }
    pub fn all_live(&self) -> bool {
        self.live_rows == self.row_count
    }
    pub fn is_live(&self, ordinal: usize) -> bool {
        ordinal < self.row_count
            && (self.all_live() || self.live_bits[ordinal / 64] & (1 << (ordinal % 64)) != 0)
    }
    pub fn key_seq_block_bytes(&self) -> usize {
        match &self.keys {
            Keys::Inline(_) => 0,
            Keys::Block(meta) => meta.wire_size,
        }
    }
    pub fn meta_header_bytes(&self) -> usize {
        self.wire_size - self.key_seq_block_bytes()
    }

    fn heap_bytes_estimate(&self) -> usize {
        let key_bytes = match &self.keys {
            Keys::Inline(rows) => {
                rows.capacity() * size_of::<RowMeta>()
                    + rows.iter().map(|row| row.key.capacity()).sum::<usize>()
            }
            Keys::Block(_) => 0,
        };
        key_bytes
            + self.min_key.capacity()
            + self.max_key.capacity()
            + self.live_bits.capacity() * size_of::<u64>()
            + self.schema.heap_bytes_estimate()
            + self.columns.capacity() * size_of::<ColumnMeta>()
            + self.shared_buckets.capacity() * size_of::<SharedBucketMeta>()
            + self.overflow_index.heap_bytes()
    }
    pub fn shared_bucket_count(&self) -> usize {
        self.shared_buckets.len()
    }

    pub(crate) fn legacy_overflow(&self) -> Option<ColumnId> {
        let id = self.schema.columns.len();
        self.columns
            .get(id)
            .filter(|meta| meta.present_count != 0)
            .map(|_| id)
    }

    pub(crate) fn typed_variant(&self, path: &[PathStep], kind: VariantTag) -> Option<ColumnId> {
        self.schema.column(self.schema.node_id(path)?, kind)
    }

    pub(crate) fn overflow_may_affect_value(&self, path: &[PathStep]) -> bool {
        if self.overflow_index.is_empty() {
            return false;
        }
        // Without an array step, all variants combined define at most one
        // tuple per live row. Full typed coverage rules out a spilled value.
        (if self.legacy_overflow().is_some() {
            self.overflow_index.may_affect(path, false)
        } else {
            self.overflow_index.may_contain_exact(path)
        }) && (path.contains(&PathStep::Each)
            || self
                .schema
                .variants(path)
                .map(|(_, col)| self.columns[col].present_count)
                .sum::<usize>()
                != self.live_rows)
    }

    /// Whether a scalar string path can be projected using only its
    /// on-disk dictionary and definition levels.
    pub fn has_string_dictionary(&self, path: &[PathStep]) -> bool {
        !path.contains(&PathStep::Each)
            && !self.overflow_may_affect_value(path)
            && self.typed_variant(path, VariantTag::Str).is_some_and(|id| {
                matches!(
                    self.columns[id].encoding,
                    Encoding::Dictionary | Encoding::DictFsst12
                )
            })
    }

    pub fn may_contain_int(&self, path: &[PathStep], lo: Option<i64>, hi: Option<i64>) -> bool {
        lo.zip(hi).is_none_or(|(lo, hi)| lo <= hi)
            && (self.overflow_may_affect_value(path)
                || self
                    .schema
                    .variants(path)
                    .any(|(_, col)| self.columns[col].may_contain_int(lo, hi)))
    }

    pub fn may_contain_str(&self, path: &[PathStep], key: &str) -> bool {
        self.overflow_may_affect_value(path)
            || self
                .schema
                .variants(path)
                .any(|(_, col)| self.columns[col].may_contain_str(key))
    }
}

/// Monotonic transient invalidation for a table's physical row ordinals.
/// Publish a versioned tombstone to durably delete a key across reopen.
pub struct MutableBitmap {
    inner: DeleteBitmap,
    len: usize,
    has_deletes: AtomicBool,
}

impl MutableBitmap {
    pub fn mark_deleted(&self, pos: usize) -> Result<bool> {
        if pos >= self.len {
            return Err(Error::InvalidConfig("AMAX bitmap position outside table"));
        }
        self.has_deletes.store(true, Release);
        Ok(self.inner.mark(pos as u32))
    }

    pub(crate) fn is_deleted(&self, pos: usize) -> bool {
        self.inner.contains(pos as u32)
    }

    pub(crate) fn snapshot(&self) -> Vec<u64> {
        self.inner.snapshot()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CoalesceMode {
    Disabled,
    #[default]
    Megapage,
    CloudGap {
        max_gap_bytes: usize,
        max_span_bytes: usize,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct CloudReadOptions {
    pub use_meta_bundle: bool,
    pub coalesce: CoalesceMode,
    pub load_inverted: bool,
    pub load_leaf_filters: bool,
}

impl Default for CloudReadOptions {
    fn default() -> Self {
        Self {
            use_meta_bundle: true,
            coalesce: CoalesceMode::Megapage,
            load_inverted: true,
            load_leaf_filters: true,
        }
    }
}

enum TableSource {
    Local(File),
    Blob {
        store: Arc<dyn BlobStore>,
        key: String,
    },
}

impl TableSource {
    fn read_exact(&self, reads: &FileReads, bytes: &mut [u8], offset: u64) -> Result<()> {
        match self {
            Self::Local(file) => reads.read_exact(file, bytes, offset),
            Self::Blob { .. } => {
                bytes.copy_from_slice(&self.read_span(reads, bytes.len(), offset)?);
                Ok(())
            }
        }
    }

    fn read_span(&self, reads: &FileReads, len: usize, offset: u64) -> Result<Vec<u8>> {
        match self {
            Self::Local(file) => {
                let mut data = vec![0; len];
                reads.read_exact(file, &mut data, offset)?;
                Ok(data)
            }
            Self::Blob { store, key } => {
                reads.calls.fetch_add(1, Relaxed);
                let data = store.get_range(key, offset, len)?;
                reads.bytes.fetch_add(data.len() as u64, Relaxed);
                if data.len() != len {
                    return Err(corrupt("incorrect AMAX blob range length"));
                }
                Ok(data)
            }
        }
    }
}

struct TableFile {
    source: TableSource,
    coalesce: CoalesceMode,
    reads: FileReads,
    cache: CacheTree,
    levels: LevelEncoding,
}

#[derive(Default)]
struct FileReads {
    calls: AtomicU64,
    bytes: AtomicU64,
}

impl FileReads {
    fn read_exact(&self, file: &File, mut bytes: &mut [u8], mut offset: u64) -> Result<()> {
        while !bytes.is_empty() {
            self.calls.fetch_add(1, Relaxed);
            match file.read_at(bytes, offset) {
                Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into()),
                Ok(n) => {
                    self.bytes.fetch_add(n as u64, Relaxed);
                    offset += n as u64;
                    bytes = &mut bytes[n..];
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

impl TableFile {
    fn read_span(&self, len: usize, offset: u64) -> Result<Vec<u8>> {
        self.source.read_span(&self.reads, len, offset)
    }
}

impl Drop for TableFile {
    fn drop(&mut self) {
        if let Some(cache) = &self.cache.shared {
            cache.clear_tree(self.cache.id);
        }
    }
}

pub struct Leaf {
    pub zero: PageZero,
    file: Arc<TableFile>,
    bitmap: Arc<MutableBitmap>,
    bytes_read: Vec<AtomicU64>,
    shared_bytes_read: Vec<AtomicU64>,
    key_seq_bytes_read: AtomicU64,
}

impl Leaf {
    /// Tests the immutable live mask and the table’s mutable deletion bitmap.
    pub fn is_live(&self, ordinal: usize) -> bool {
        self.zero.is_live(ordinal)
            && !self
                .bitmap
                .is_deleted(self.zero.first_pos as usize + ordinal)
    }

    pub(super) fn live_row_count(&self) -> usize {
        if !self.bitmap.has_deletes.load(Acquire) {
            return self.zero.live_rows;
        }
        let first = self.zero.first_pos as usize;
        let last = first + self.zero.row_count;
        if first == last {
            return 0;
        }
        // Match the leaf-relative live mask against the same physical bitmap
        // words used by is_live. The leaf can start at an unaligned position.
        let mut deleted = 0;
        for offset in (0..self.zero.row_count).step_by(64) {
            let position = first + offset;
            let shift = position % 64;
            let mut bits = self.bitmap.inner.word(position / 64) >> shift;
            if shift != 0 && last - position > 64 - shift {
                bits |= self.bitmap.inner.word(position / 64 + 1) << (64 - shift);
            }
            let valid_bits = (last - position).min(64);
            let mask = u64::MAX >> (64 - valid_bits);
            let live = if self.zero.all_live() {
                u64::MAX
            } else {
                self.zero.live_bits[offset / 64]
            };
            deleted += (bits & mask & live).count_ones() as usize;
        }
        self.zero.live_rows - deleted
    }

    pub fn physical_page_size(&self) -> usize {
        self.zero.physical_page_size
    }

    pub fn padding_bytes(&self) -> u64 {
        self.zero.padding_bytes
    }

    /// File-aligned pages touched by this column. For an unpacked or older
    /// format there is no configured page size, so this returns zero.
    pub fn column_physical_pages(&self, col: ColumnId) -> usize {
        self.column_pages_at(col, self.physical_page_size())
    }

    /// Also allows measuring a sequential control on the same page grid.
    pub fn column_pages_at(&self, col: ColumnId, page_size: usize) -> usize {
        let meta = &self.zero.columns[col];
        if page_size == 0 || meta.wire_size == 0 {
            return 0;
        }
        let page_size = page_size as u64;
        let last = meta.offset + meta.wire_size as u64 - 1;
        (last / page_size - meta.offset / page_size + 1) as usize
    }

    pub fn total_column_physical_pages(&self) -> usize {
        (0..self.zero.columns.len())
            .map(|col| self.column_physical_pages(col))
            .sum()
    }

    /// Columns that use one extra page compared with a page-aligned placement.
    pub fn cross_page_split_columns(&self) -> usize {
        self.cross_page_split_columns_at(self.physical_page_size())
    }

    pub fn cross_page_split_columns_at(&self, page_size: usize) -> usize {
        if page_size == 0 {
            return 0;
        }
        self.zero
            .columns
            .iter()
            .enumerate()
            .filter(|&(col, meta)| {
                self.column_pages_at(col, page_size) > meta.wire_size.div_ceil(page_size)
            })
            .count()
    }

    pub fn column_bytes_read(&self, col: ColumnId) -> u64 {
        self.bytes_read[col].load(Relaxed)
    }

    pub fn shared_bucket_bytes_read(&self, id: usize) -> u64 {
        self.shared_bytes_read[id].load(Relaxed)
    }

    pub fn key_seq_bytes_read(&self) -> u64 {
        self.key_seq_bytes_read.load(Relaxed)
    }

    pub fn reset_read_stats(&self) {
        for counter in self.bytes_read.iter().chain(&self.shared_bytes_read) {
            counter.store(0, Relaxed);
        }
        self.key_seq_bytes_read.store(0, Relaxed);
    }

    /// Find an exact physical key, including versioned tombstones.
    pub fn lookup_key(&self, key: &[u8]) -> Result<Option<LookupHit>> {
        if key < self.zero.min_key() || key > self.zero.max_key() {
            return Ok(None);
        }
        let hit = match &self.zero.keys {
            Keys::Inline(rows) => rows
                .binary_search_by(|row| row.key.as_slice().cmp(key))
                .ok()
                .map(|ordinal| (ordinal, rows[ordinal].seq)),
            Keys::Block(meta) => self
                .read_key_seq(meta, ReadOrigin::Query)?
                .lookup(key, self.zero.row_count)?,
        };
        Ok(hit.map(|(ordinal, seq)| LookupHit {
            ordinal,
            seq,
            live: self.zero.is_live(ordinal),
        }))
    }

    /// Find live keys in ascending input order, including repeated probes.
    pub fn lookup_sorted_keys(&self, sorted_keys: &[&[u8]]) -> Result<Vec<(usize, LookupHit)>> {
        if self.zero.live_rows == 0 {
            return Ok(Vec::new());
        }
        let mut matches = self.lookup_sorted_keys_physical(sorted_keys)?;
        matches.retain(|(_, hit)| self.is_live(hit.ordinal));
        Ok(matches)
    }

    /// Find sorted probes in the immutable Page Zero live mask.
    pub fn lookup_sorted_keys_physical(
        &self,
        sorted_keys: &[&[u8]],
    ) -> Result<Vec<(usize, LookupHit)>> {
        if self.zero.live_rows == 0 {
            return Ok(Vec::new());
        }
        let mut matches = self.lookup_sorted_versions(sorted_keys)?;
        matches.retain(|(_, hit)| hit.live);
        Ok(matches)
    }

    fn lookup_sorted_versions(&self, sorted_keys: &[&[u8]]) -> Result<Vec<(usize, LookupHit)>> {
        let start = sorted_keys.partition_point(|key| *key < self.zero.min_key());
        let keys = &sorted_keys[start..];
        let keys = &keys[..keys.partition_point(|key| *key <= self.zero.max_key())];
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let matches = match &self.zero.keys {
            Keys::Inline(rows) => {
                let mut ordinal = 0;
                let mut matches = Vec::new();
                for (input, &key) in keys.iter().enumerate() {
                    while rows
                        .get(ordinal)
                        .is_some_and(|row| row.key.as_slice() < key)
                    {
                        ordinal += 1;
                    }
                    if let Some(row) = rows.get(ordinal).filter(|row| row.key == key) {
                        matches.push((input, ordinal, row.seq));
                    }
                }
                matches
            }
            Keys::Block(meta) => self
                .read_key_seq(meta, ReadOrigin::Query)?
                .lookup_sorted_batch(keys, self.zero.row_count)?,
        };
        Ok(matches
            .into_iter()
            .map(|(input, ordinal, seq)| {
                (
                    start + input,
                    LookupHit {
                        ordinal,
                        seq,
                        live: self.zero.is_live(ordinal),
                    },
                )
            })
            .collect())
    }

    /// Materialize the leaf's keys, sequences and liveness in physical order.
    pub fn rows(&self) -> Result<Vec<RowMeta>> {
        self.rows_with(ReadOrigin::Query)
    }

    pub(crate) fn rows_with(&self, origin: ReadOrigin) -> Result<Vec<RowMeta>> {
        match &self.zero.keys {
            Keys::Inline(rows) => Ok(rows.clone()),
            Keys::Block(meta) => self.read_key_seq(meta, origin)?.rows(&self.zero),
        }
    }

    fn read_key_seq(&self, meta: &KeySeqMeta, origin: ReadOrigin) -> Result<Arc<KeySeqBlock>> {
        let key = (self.file.cache.id, 0, meta.offset);
        let cache = self.file.cache.shared.as_deref();
        if let Some(CachedBlock::KeySeq(block)) = cache.and_then(|cache| cache.get(key, origin)) {
            return Ok(block);
        }
        let bytes = self.file.read_span(meta.wire_size, meta.offset)?;
        self.key_seq_bytes_read
            .fetch_add(meta.wire_size as u64, Relaxed);
        let block = Arc::new(KeySeqBlock::decode(
            unframe(&bytes, meta.raw_size)?,
            &self.zero,
        )?);
        if let Some(cache) = cache {
            cache.record_read(Some(key), origin, meta.wire_size as u64);
            cache.insert(
                key,
                CachedBlock::KeySeq(Arc::clone(&block)),
                meta.wire_size as u64,
            );
        }
        Ok(block)
    }

    /// Materialize a column as cells for callers of the boxed projection API.
    pub fn read_column(&self, col: ColumnId) -> Result<Arc<Column>> {
        Ok(Arc::new(self.read(col, ReadOrigin::Query)?.boxed()))
    }

    /// Raw and on-disk structural stream bytes for one column page.
    /// Wire sizes include stream framing and exclude page-level headers and CRC.
    pub fn column_structure_bytes(&self, col: ColumnId) -> Result<(usize, usize)> {
        let meta = self
            .zero
            .columns
            .get(col)
            .ok_or(Error::InvalidConfig("unknown AMAX column"))?;
        if meta.wire_size == 0 {
            return Ok((0, 0));
        }
        let bytes = self.file.read_span(meta.wire_size, meta.offset)?;
        codec::structure_bytes(&bytes, meta.raw_size, meta.max_rep, self.file.levels)
    }

    pub(crate) fn read(&self, col: ColumnId, origin: ReadOrigin) -> Result<Arc<TypedColumn>> {
        let meta = self
            .zero
            .columns
            .get(col)
            .ok_or(Error::InvalidConfig("unknown AMAX column"))?;
        if meta.present_count == 0 {
            return Ok(Arc::new(TypedColumn::empty(
                self.zero.row_count,
                meta.max_rep,
                meta.kind,
            )));
        }
        if let Some(decoded) = self.cached_column(meta, origin) {
            return Ok(decoded);
        }
        let bytes = self.file.read_span(meta.wire_size, meta.offset)?;
        self.decode_column(col, &bytes, origin)
    }

    /// Read selected columns into the decoded cache in physical file order.
    pub fn prefetch_columns(&self, cols: &[ColumnId], origin: ReadOrigin) -> Result<()> {
        self.load_columns(cols.to_vec(), origin)?;
        Ok(())
    }

    /// Return the requested non-empty columns, once each, in column ID order.
    pub fn read_columns(&self, cols: &[ColumnId]) -> Result<Vec<(ColumnId, Arc<Column>)>> {
        Ok(self
            .load_columns(cols.to_vec(), ReadOrigin::Query)?
            .into_iter()
            .map(|(id, col)| (id, Arc::new(col.boxed())))
            .collect())
    }

    pub(crate) fn load_columns(
        &self,
        mut cols: Vec<ColumnId>,
        origin: ReadOrigin,
    ) -> Result<Vec<(ColumnId, Arc<TypedColumn>)>> {
        if cols.iter().any(|&id| id >= self.zero.columns.len()) {
            return Err(Error::InvalidConfig("unknown AMAX column"));
        }
        let directory = &self.zero.columns;
        cols.sort_unstable_by_key(|&id| (directory[id].offset, id));
        cols.dedup();
        let mut columns = Vec::with_capacity(cols.len());
        cols.retain(|&id| {
            let meta = &directory[id];
            if meta.wire_size == 0 {
                return false;
            }
            if let Some(column) = self.cached_column(meta, origin) {
                columns.push((id, column));
                return false;
            }
            true
        });

        const MAX_COALESCED_BYTES: u64 = 1 << 20;
        let page = NonZeroU64::new(self.physical_page_size() as u64);
        let mut remaining = cols.as_slice();
        while let Some((&first, tail)) = remaining.split_first() {
            let start = directory[first].offset;
            let mut end = start + directory[first].wire_size as u64;
            let mut count = 1;
            for &id in tail {
                let meta = &directory[id];
                let next_end = meta.offset + meta.wire_size as u64;
                let merge = match self.file.coalesce {
                    CoalesceMode::Disabled => false,
                    CoalesceMode::Megapage => page.is_some_and(|page| {
                        let page = page.get();
                        meta.offset / page <= (end - 1) / page + 1
                            && next_end - start <= MAX_COALESCED_BYTES
                    }),
                    CoalesceMode::CloudGap {
                        max_gap_bytes,
                        max_span_bytes,
                    } => {
                        meta.offset <= end.saturating_add(max_gap_bytes as u64)
                            && next_end - start <= max_span_bytes as u64
                    }
                };
                if !merge {
                    break;
                }
                count += 1;
                end = next_end;
            }
            let bytes = self.file.read_span((end - start) as usize, start)?;
            let (span, rest) = remaining.split_at(count);
            for &id in span {
                let meta = &directory[id];
                let at = (meta.offset - start) as usize;
                columns.push((
                    id,
                    self.decode_column(id, &bytes[at..at + meta.wire_size], origin)?,
                ));
            }
            remaining = rest;
        }
        columns.sort_unstable_by_key(|&(id, _)| id);
        Ok(columns)
    }

    fn cached_column(&self, meta: &ColumnMeta, origin: ReadOrigin) -> Option<Arc<TypedColumn>> {
        let key = (self.file.cache.id, 0, meta.offset);
        match self.file.cache.shared.as_ref()?.get(key, origin) {
            Some(CachedBlock::Schemaless(column)) => Some(column),
            _ => None,
        }
    }

    fn decode_page(&self, meta: &ColumnMeta) -> DecodePage {
        DecodePage {
            rows: self.zero.row_count,
            max_def: meta.max_def,
            max_rep: meta.max_rep,
            kind: meta.kind,
            encoding: meta.encoding,
            count: meta.present_count,
            raw_size: meta.raw_size,
            levels: self.file.levels,
        }
    }

    /// Predicate-only reads must not populate the decoded column cache.
    pub(super) fn compressed_matches(
        &self,
        id: ColumnId,
        needle: &[u8],
        prefix: bool,
    ) -> Result<TypedColumn> {
        let meta = &self.zero.columns[id];
        let bytes = self.file.read_span(meta.wire_size, meta.offset)?;
        self.bytes_read[id].fetch_add(meta.wire_size as u64, Relaxed);
        codec::string_matches(&bytes, self.decode_page(meta), needle, prefix)
    }

    fn decode_column(
        &self,
        col: ColumnId,
        bytes: &[u8],
        origin: ReadOrigin,
    ) -> Result<Arc<TypedColumn>> {
        let meta = &self.zero.columns[col];
        self.bytes_read[col].fetch_add(meta.wire_size as u64, Relaxed);
        let decoded = Arc::new(codec::decode(bytes, self.decode_page(meta))?);
        if let Some(cache) = &self.file.cache.shared {
            let key = (self.file.cache.id, 0, meta.offset);
            cache.record_read(Some(key), origin, meta.wire_size as u64);
            cache.insert(
                key,
                CachedBlock::Schemaless(Arc::clone(&decoded)),
                meta.wire_size as u64,
            );
        }
        Ok(decoded)
    }

    pub(crate) fn read_bucket(
        &self,
        id: usize,
        origin: ReadOrigin,
    ) -> Result<Option<Arc<SharedBucket>>> {
        let Some(meta) = self
            .zero
            .shared_buckets
            .get(id)
            .filter(|meta| meta.wire_size != 0)
        else {
            return Ok(None);
        };
        let key = (self.file.cache.id, 0, meta.offset);
        let cache = self.file.cache.shared.as_deref();
        if let Some(CachedBlock::SharedData(bucket)) =
            cache.and_then(|cache| cache.get(key, origin))
        {
            return Ok(Some(bucket));
        }
        let bytes = self.file.read_span(meta.wire_size, meta.offset)?;
        self.shared_bytes_read[id].fetch_add(meta.wire_size as u64, Relaxed);
        let bucket = Arc::new(SharedBucket::decode(
            &bytes,
            meta.raw_size,
            meta.distinct_paths,
            self.zero.row_count,
            id,
        )?);
        if let Some(cache) = cache {
            cache.record_read(Some(key), origin, meta.wire_size as u64);
            cache.insert(
                key,
                CachedBlock::SharedData(Arc::clone(&bucket)),
                meta.wire_size as u64,
            );
        }
        Ok(Some(bucket))
    }
}

/// One sorted, immutable run. ASTRSC03 and later open only Page Zero meta headers.
/// Key/sequence blocks and column pages are read and cached on demand.
#[derive(Clone)]
pub struct Table {
    file: Arc<TableFile>,
    leaves: Arc<[Leaf]>,
    pub(super) bitmap: Arc<MutableBitmap>,
    bytes: u64,
    inverted: Option<Arc<SchemalessInvertedIndex>>,
    leaf_filters: Option<Arc<TableFilterBundle>>,
    elastic_filters: Option<Arc<ElasticFilterBundle>>,
}

impl Table {
    pub fn open(path: impl AsRef<Path>, cache: Option<Arc<BlockCache>>) -> Result<Self> {
        let path = path.as_ref();
        let mut table = Self::open_without_filters(path, cache)?;
        table.leaf_filters = TableFilterBundle::open_local(path, table.leaves.len())?.map(Arc::new);
        Ok(table)
    }

    pub fn open_without_filters(
        path: impl AsRef<Path>,
        cache: Option<Arc<BlockCache>>,
    ) -> Result<Self> {
        let path = path.as_ref();
        let mut table = Self::open_local_data(path, cache)?;
        table.inverted = inverted::open_local(path, table.leaves())?.map(Arc::new);
        Ok(table)
    }

    pub fn open_without_inverted(
        path: impl AsRef<Path>,
        cache: Option<Arc<BlockCache>>,
    ) -> Result<Self> {
        let path = path.as_ref();
        let mut table = Self::open_local_data(path, cache)?;
        table.leaf_filters = TableFilterBundle::open_local(path, table.leaves.len())?.map(Arc::new);
        Ok(table)
    }

    fn open_local_data(path: &Path, cache: Option<Arc<BlockCache>>) -> Result<Self> {
        let file = File::open(path)?;
        let bytes = file.metadata()?.len();
        Self::open_source(
            TableSource::Local(file),
            bytes,
            cache,
            CoalesceMode::Megapage,
        )
    }

    /// Open an immutable object. When the sidecar exists, it contains all
    /// metadata needed to open the table in one GET without issuing a HEAD.
    pub fn open_blob(
        store: Arc<dyn BlobStore>,
        key: impl Into<String>,
        cache: Option<Arc<BlockCache>>,
        options: CloudReadOptions,
    ) -> Result<Self> {
        let key = key.into();
        let mut table = Self::open_blob_data(Arc::clone(&store), key.clone(), cache, options)?;
        if options.load_leaf_filters {
            match store.get(&format!("{key}.flt")) {
                Ok(bytes) => {
                    table.leaf_filters = Some(Arc::new(TableFilterBundle::decode(
                        &bytes,
                        table.leaves.len(),
                    )?))
                }
                Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        if options.load_inverted {
            let key = format!("{key}.inv");
            if store.exists(&key)? {
                let bytes = store.head_len(&key)?;
                table.inverted = Some(Arc::new(SchemalessInvertedIndex::open(
                    InvSource::Blob { store, key },
                    bytes,
                    table.leaves(),
                )?));
            }
        }
        Ok(table)
    }

    fn open_blob_data(
        store: Arc<dyn BlobStore>,
        key: String,
        cache: Option<Arc<BlockCache>>,
        options: CloudReadOptions,
    ) -> Result<Self> {
        if options.use_meta_bundle
            && let Ok(bundle) = store.get(&format!("{key}.meta"))
        {
            let (bytes, version, headers) = decode_meta_bundle(&bundle)?;
            let reads = FileReads::default();
            reads.calls.store(1, Relaxed);
            reads.bytes.store(bundle.len() as u64, Relaxed);
            return Self::from_headers(
                TableFile {
                    source: TableSource::Blob { store, key },
                    reads,
                    cache: CacheTree::new(cache, false)?,
                    levels: version.level_encoding(),
                    coalesce: options.coalesce,
                },
                bytes,
                headers,
            );
        }
        let bytes = store.head_len(&key)?;
        Self::open_source(
            TableSource::Blob { store, key },
            bytes,
            cache,
            options.coalesce,
        )
    }

    fn open_source(
        source: TableSource,
        bytes: u64,
        cache: Option<Arc<BlockCache>>,
        coalesce: CoalesceMode,
    ) -> Result<Self> {
        let reads = FileReads::default();
        let read = |buf: &mut [u8], offset| source.read_exact(&reads, buf, offset);
        let version = read_version(&read, bytes)?;
        let headers = walk_zeros(&read, bytes, version, |_, _, _, _| {})?;
        Self::from_headers(
            TableFile {
                source,
                reads,
                cache: CacheTree::new(cache, false)?,
                levels: version.level_encoding(),
                coalesce,
            },
            bytes,
            headers,
        )
    }

    fn from_headers(file: TableFile, bytes: u64, headers: Vec<PageZero>) -> Result<Self> {
        let file = Arc::new(file);
        let first_pos = headers
            .last()
            .map_or(0, |zero| zero.first_pos + zero.row_count as u64);
        let bitmap = Arc::new(MutableBitmap {
            inner: DeleteBitmap::new(first_pos)?,
            len: first_pos as usize,
            has_deletes: AtomicBool::new(false),
        });
        let leaves = headers
            .into_iter()
            .map(|zero| Leaf {
                bytes_read: (0..zero.columns.len()).map(|_| AtomicU64::new(0)).collect(),
                shared_bytes_read: (0..zero.shared_bucket_count())
                    .map(|_| AtomicU64::new(0))
                    .collect(),
                key_seq_bytes_read: AtomicU64::new(0),
                zero,
                file: Arc::clone(&file),
                bitmap: Arc::clone(&bitmap),
            })
            .collect();
        Ok(Self {
            file,
            leaves,
            bytes,
            bitmap,
            inverted: None,
            leaf_filters: None,
            elastic_filters: None,
        })
    }

    pub fn inverted(&self) -> Option<&SchemalessInvertedIndex> {
        self.inverted.as_deref()
    }

    pub fn leaf_filters(&self) -> Option<&TableFilterBundle> {
        self.leaf_filters.as_deref()
    }

    /// Attach filters to a new view sharing the same immutable data and cache.
    pub fn with_filter_bundle(&self, bundle: Option<TableFilterBundle>) -> Result<Arc<Self>> {
        if bundle
            .as_ref()
            .is_some_and(|bundle| !bundle.matches_table(self))
        {
            return Err(Error::InvalidConfig(
                "leaf filter bundle belongs to a different table",
            ));
        }
        Ok(Arc::new(Self {
            leaf_filters: bundle.map(Arc::new),
            elastic_filters: None,
            ..self.clone()
        }))
    }

    pub fn with_elastic_filters(&self, bundle: ElasticFilterBundle) -> Result<Arc<Self>> {
        if !bundle.matches_table(self) {
            return Err(Error::InvalidConfig(
                "elastic filter bundle belongs to a different table",
            ));
        }
        Ok(Arc::new(Self {
            elastic_filters: Some(Arc::new(bundle)),
            ..self.clone()
        }))
    }

    pub fn elastic_filters(&self) -> Option<&ElasticFilterBundle> {
        self.elastic_filters.as_deref()
    }

    pub fn has_leaf_filters(&self) -> bool {
        self.leaf_filters.is_some() || self.elastic_filters.is_some()
    }

    pub fn filter_bytes(&self) -> usize {
        self.leaf_filters().map_or(0, TableFilterBundle::file_bytes)
    }

    pub fn may_contain_int_leaf(
        &self,
        leaf: usize,
        path: &[PathStep],
        low: Option<i64>,
        high: Option<i64>,
    ) -> bool {
        self.leaves[leaf].zero.may_contain_int(path, low, high)
            && low.zip(high).is_none_or(|(low, high)| {
                self.may_contain_bounded_int_filter(leaf, path, low, high)
            })
    }

    pub fn may_contain_int64_range_leaf(
        &self,
        leaf: usize,
        path: &[PathStep],
        low: i64,
        high: i64,
    ) -> bool {
        self.may_contain_int_leaf(leaf, path, Some(low), Some(high))
    }

    fn may_contain_bounded_int_filter(
        &self,
        leaf: usize,
        path: &[PathStep],
        low: i64,
        high: i64,
    ) -> bool {
        if low > high {
            return false;
        }
        if low == high
            && let Some(result) = self.elastic_filters().and_then(|bundle| {
                bundle.probe(
                    leaf,
                    path,
                    VariantTag::Int64,
                    &leaf_filters::ordered(low).to_be_bytes(),
                )
            })
        {
            return result;
        }
        self.leaf_filters()
            .is_none_or(|bundle| bundle.may_contain_int(leaf, path, low, high))
    }

    pub fn may_contain_str_leaf(&self, leaf: usize, path: &[PathStep], value: &str) -> bool {
        self.leaves[leaf].zero.may_contain_str(path, value)
            && self
                .elastic_filters()
                .and_then(|bundle| bundle.probe(leaf, path, VariantTag::Str, value.as_bytes()))
                .unwrap_or_else(|| {
                    self.leaf_filters()
                        .is_none_or(|bundle| bundle.may_contain_str(leaf, path, value))
                })
    }

    pub fn leaves(&self) -> &[Leaf] {
        &self.leaves
    }

    /// Find the candidate leaf by its key range, then look up the exact key.
    pub fn lookup_key(&self, key: &[u8]) -> Result<Option<(usize, LookupHit)>> {
        let index = self
            .leaves
            .partition_point(|leaf| leaf.zero.max_key() < key);
        let Some(leaf) = self.leaves.get(index) else {
            return Ok(None);
        };
        Ok(leaf.lookup_key(key)?.map(|hit| (index, hit)))
    }

    /// Walk leaf fences and ascending probes together. Only a leaf whose
    /// range contains at least one probe can read its key block.
    pub fn lookup_sorted_keys(
        &self,
        sorted_keys: &[&[u8]],
    ) -> Result<Vec<(usize, Vec<LookupHit>)>> {
        let mut output = Vec::new();
        self.visit_sorted_keys(sorted_keys, |index, hits| {
            output.push((index, hits.into_iter().map(|(_, hit)| hit).collect()));
            Ok(())
        })?;
        Ok(output)
    }

    /// Find physically live entries, ignoring the transient table bitmap.
    pub fn lookup_sorted_keys_physical(
        &self,
        sorted_keys: &[&[u8]],
    ) -> Result<Vec<(usize, usize, LookupHit)>> {
        self.lookup_sorted_physical(sorted_keys, Leaf::lookup_sorted_keys_physical)
    }

    /// Include physical tombstones for sequence and equal-sequence precedence.
    pub(super) fn lookup_sorted_versions(
        &self,
        sorted_keys: &[&[u8]],
    ) -> Result<Vec<(usize, usize, LookupHit)>> {
        self.lookup_sorted_physical(sorted_keys, Leaf::lookup_sorted_versions)
    }

    fn lookup_sorted_physical(
        &self,
        sorted_keys: &[&[u8]],
        lookup: impl Fn(&Leaf, &[&[u8]]) -> Result<Vec<(usize, LookupHit)>>,
    ) -> Result<Vec<(usize, usize, LookupHit)>> {
        let mut output = Vec::new();
        self.visit_key_ranges(sorted_keys, |index, range| {
            let hits = lookup(&self.leaves[index], &sorted_keys[range.clone()])?;
            output.extend(
                hits.into_iter()
                    .map(|(input, hit)| (range.start + input, index, hit)),
            );
            Ok(())
        })?;
        Ok(output)
    }

    pub(crate) fn visit_sorted_keys(
        &self,
        sorted_keys: &[&[u8]],
        mut visit: impl FnMut(usize, Vec<(usize, LookupHit)>) -> Result<()>,
    ) -> Result<()> {
        self.visit_key_ranges(sorted_keys, |index, range| {
            let hits = self.leaves[index].lookup_sorted_keys(&sorted_keys[range])?;
            if !hits.is_empty() {
                visit(index, hits)?;
            }
            Ok(())
        })
    }

    fn visit_key_ranges(
        &self,
        sorted_keys: &[&[u8]],
        mut visit: impl FnMut(usize, std::ops::Range<usize>) -> Result<()>,
    ) -> Result<()> {
        let mut end = 0;
        for (index, leaf) in self.leaves.iter().enumerate() {
            end += sorted_keys[end..].partition_point(|key| *key < leaf.zero.min_key());
            let start = end;
            end += sorted_keys[end..].partition_point(|key| *key <= leaf.zero.max_key());
            if start != end {
                visit(index, start..end)?;
            }
            if end == sorted_keys.len() {
                break;
            }
        }
        Ok(())
    }

    pub fn get_document(&self, key: &[u8]) -> Result<Option<JsonValue>> {
        let Some((index, hit)) = self.lookup_key(key)?.filter(|(_, hit)| hit.live) else {
            return Ok(None);
        };
        Ok(self.leaves[index].assemble(&[hit.ordinal])?.pop().unwrap())
    }
    pub fn bitmap(&self) -> &MutableBitmap {
        &self.bitmap
    }
    pub fn file_bytes(&self) -> u64 {
        self.bytes
    }

    /// The on-disk page size, or zero for an unpacked, legacy or empty table.
    pub fn physical_page_size(&self) -> usize {
        self.leaves.first().map_or(0, Leaf::physical_page_size)
    }

    pub fn padding_bytes(&self) -> u64 {
        self.leaves.iter().map(Leaf::padding_bytes).sum()
    }

    pub fn total_column_physical_pages(&self) -> usize {
        self.leaves
            .iter()
            .map(Leaf::total_column_physical_pages)
            .sum()
    }

    pub fn cross_page_split_columns(&self) -> usize {
        self.leaves.iter().map(Leaf::cross_page_split_columns).sum()
    }

    /// Counts every positioned read attempt, including short reads and retries.
    pub fn pread_count(&self) -> u64 {
        self.file.reads.calls.load(Relaxed)
    }

    /// Bytes returned to userspace by positioned reads.
    pub fn pread_bytes(&self) -> u64 {
        self.file.reads.bytes.load(Relaxed)
    }

    /// Reset the positioned-read call and byte counters together.
    pub fn reset_pread_count(&self) {
        self.file.reads.calls.store(0, Relaxed);
        self.file.reads.bytes.store(0, Relaxed);
    }

    /// Source read calls and transferred bytes, including the metadata GET
    /// when opened with a bundle. HEAD requests are excluded.
    pub fn file_reads(&self) -> (u64, u64) {
        (self.pread_count(), self.pread_bytes())
    }

    pub fn reset_file_reads(&self) {
        self.reset_pread_count();
    }

    /// Approximate resident table metadata, excluding decoded blocks and
    /// filesystem caching, allocator overhead and unused B-tree node storage.
    pub fn metadata_bytes_estimate(&self) -> usize {
        size_of::<Self>()
            + size_of::<TableFile>()
            + self.leaves.len() * size_of::<Leaf>()
            + self.bitmap.len.div_ceil(64) * size_of::<AtomicU64>()
            + self
                .leaves
                .iter()
                .map(|leaf| {
                    leaf.zero.heap_bytes_estimate()
                        + (leaf.bytes_read.capacity() + leaf.shared_bytes_read.capacity())
                            * size_of::<AtomicU64>()
                })
                .sum::<usize>()
    }
    pub fn clear_cache(&self) {
        if let Some(cache) = &self.file.cache.shared {
            cache.clear_tree(self.file.cache.id);
        }
    }
}

pub struct TableWriter {
    path: PathBuf,
    temp: PathBuf,
    file: Option<BufWriter<File>>,
    last_key: Option<Vec<u8>>,
    rows: u64,
    bytes: u64,
    options: TableOptions,
    version: Version,
    failed: bool,
    inverted: Builders,
    leaf_filters: FilterBuilder,
    leaf_count: u32,
}

struct EncodedLeaf {
    zero: Vec<u8>,
    pages: Vec<StagedPage>,
    typed_pages: usize,
    wire_bytes: u64,
    key_page: StagedPage,
}

struct StagedPage {
    pointer: usize,
    padding: usize,
    bytes: Box<[u8]>,
}

impl TableWriter {
    pub fn create(path: impl AsRef<Path>, max_dynamic_paths: usize) -> Result<Self> {
        Self::create_with_policy(path, max_dynamic_paths, PathPolicy::default())
    }

    pub fn create_with_policy(
        path: impl AsRef<Path>,
        max_dynamic_paths: usize,
        policy: PathPolicy,
    ) -> Result<Self> {
        Self::create_with_options(
            path,
            TableOptions {
                max_dynamic_paths,
                path_policy: policy,
                ..TableOptions::default()
            },
        )
    }

    pub fn create_with_options(path: impl AsRef<Path>, mut options: TableOptions) -> Result<Self> {
        if !(1..=MAX_LEAF_ROWS_LIMIT).contains(&options.max_leaf_rows) {
            return Err(Error::InvalidConfig(
                "AMAX max_leaf_rows must be in 1..=65535",
            ));
        }
        if !PackingOptions::valid_page_size(options.packing.physical_page_size)
            || !(0.0..=1.0).contains(&options.packing.empty_page_tolerance)
        {
            return Err(Error::InvalidConfig("invalid AMAX packing options"));
        }
        options.inverted_paths.sort_unstable();
        options.inverted_paths.dedup();
        if !options.inverted_paths.is_empty()
            && (options.inverted_paths.len() > u16::MAX as usize
                || options.inverted_roaring_threshold < 3
                || options
                    .inverted_paths
                    .iter()
                    .any(|path| path.len() > super::json::MAX_DEPTH))
        {
            return Err(Error::InvalidConfig("invalid schemaless inverted options"));
        }
        let inverted = inverted::new_builders(&options.inverted_paths);
        let leaf_filters = FilterBuilder::new(&mut options.leaf_filters)?;
        let (version, magic) = match options.level_encoding {
            _ if options.value_encoding == ValueEncoding::FastLanes => {
                if options.legacy_array_delimiter
                    || options.level_encoding != LevelEncoding::ArrayDelimiter
                {
                    return Err(Error::InvalidConfig(
                        "FastLanes requires ASTRSC06 array delimiters",
                    ));
                }
                (Version::V6, b"ASTRSC06")
            }
            LevelEncoding::RepCoords => (Version::V3, b"ASTRSC03"),
            LevelEncoding::ArrayDelimiter if options.legacy_array_delimiter => {
                (Version::V4, b"ASTRSC04")
            }
            LevelEncoding::ArrayDelimiter => (Version::V5, b"ASTRSC05"),
        };
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = path.as_ref();
        let parent = parent(path);
        let (temp, file) = loop {
            let temp = parent.join(format!(
                ".amax-{}-{}.tmp",
                std::process::id(),
                NEXT.fetch_add(1, Relaxed)
            ));
            match OpenOptions::new().write(true).create_new(true).open(&temp) {
                Ok(file) => break (temp, file),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        };
        let mut writer = Self {
            path: path.to_owned(),
            temp,
            file: Some(BufWriter::new(file)),
            last_key: None,
            rows: 0,
            bytes: HEADER,
            options,
            version,
            failed: false,
            inverted,
            leaf_filters,
            leaf_count: 0,
        };
        writer.file().write_all(magic)?;
        writer.file().write_all(&0u64.to_le_bytes())?;
        Ok(writer)
    }

    pub(crate) fn policy(&self) -> PathPolicy {
        self.options.path_policy
    }

    fn file(&mut self) -> &mut BufWriter<File> {
        self.file.as_mut().unwrap()
    }

    pub fn append(&mut self, documents: &[Document]) -> Result<()> {
        if self.failed {
            return Err(Error::InvalidConfig(
                "cannot append after an AMAX writer error",
            ));
        }
        let result = self.append_documents(documents);
        self.failed = result.is_err();
        result
    }

    fn append_documents(&mut self, documents: &[Document]) -> Result<()> {
        for docs in documents.chunks(self.options.max_leaf_rows) {
            let (rows, shredded) = Self::shred(docs, &self.options)?;
            let base = self.inverted_base(rows.len())?;
            inverted::index_documents(&self.options.inverted_paths, &mut self.inverted, base, docs);
            self.append_columns(&rows, shredded)?;
        }
        Ok(())
    }

    /// Shred and encode bounded groups of leaves in parallel, then write in
    /// key order. Writers with a shared cache retain the sequential staging
    /// path so each leaf can release its reservation before the next begins.
    pub fn append_parallel(&mut self, documents: &[Document], threads: usize) -> Result<()> {
        let leaf_rows = self.options.max_leaf_rows;
        if threads <= 1 || documents.len() <= leaf_rows || self.options.write_cache.is_some() {
            return self.append(documents);
        }
        if self.failed {
            return Err(Error::InvalidConfig(
                "cannot append after an AMAX writer error",
            ));
        }
        let result = self.append_parallel_documents(documents, threads);
        self.failed = result.is_err();
        result
    }

    fn append_parallel_documents(&mut self, documents: &[Document], threads: usize) -> Result<()> {
        let leaf_rows = self.options.max_leaf_rows;
        let batch_rows = leaf_rows.saturating_mul(threads);
        for batch in documents.chunks(batch_rows) {
            let chunks: Vec<_> = batch.chunks(leaf_rows).collect();
            let options = &self.options;
            let version = self.version;
            let encoded = super::parallel::parallel_map(&chunks, threads, |docs| {
                let (rows, shredded) = Self::shred(docs, options)?;
                let filters = FilterBuilder::build_leaf(&options.leaf_filters, &shredded)?;
                let leaf = Self::encode_leaf(&rows, shredded, options, version, None)?;
                let mut inverted = inverted::new_builders(&options.inverted_paths);
                inverted::index_documents(&options.inverted_paths, &mut inverted, 0, docs);
                Ok((rows, leaf, inverted, filters))
            })?;
            for (rows, leaf, inverted, filters) in encoded {
                self.check_rows(&rows)?;
                let base = self.inverted_base(rows.len())?;
                for (builder, chunk) in self.inverted.iter_mut().zip(inverted) {
                    builder.merge_at(chunk, base);
                }
                self.write_leaf(&rows, leaf, false)?;
                self.leaf_filters.append(filters);
            }
        }
        Ok(())
    }

    fn shred(docs: &[Document], options: &TableOptions) -> Result<(Vec<RowMeta>, Shredded)> {
        let rows = docs
            .iter()
            .map(|doc| RowMeta {
                key: doc.key.clone(),
                seq: doc.seq,
                live: doc.value.is_some(),
            })
            .collect();
        let shredded = Shredded::from_docs(docs, options.max_dynamic_paths, options.path_policy)?;
        Ok((rows, shredded))
    }

    fn inverted_base(&self, rows: usize) -> Result<u32> {
        if !self.inverted.is_empty() && self.rows + rows as u64 > u64::from(u32::MAX) {
            return Err(Error::Exhausted);
        }
        Ok(self.rows as u32)
    }

    pub(super) fn index_compaction_columns(
        &mut self,
        rows: usize,
        columns: &[super::shred::PathColumn],
    ) -> Result<()> {
        let base = self.inverted_base(rows)?;
        inverted::index_columns(
            &self.options.inverted_paths,
            &mut self.inverted,
            base,
            columns,
        );
        Ok(())
    }

    pub(crate) fn append_columns(&mut self, rows: &[RowMeta], shredded: Shredded) -> Result<()> {
        self.check_rows(rows)?;
        let filters = FilterBuilder::build_leaf(&self.options.leaf_filters, &shredded)?;
        let cache = self.options.write_cache.clone();
        let mut lease = cache
            .as_ref()
            .map(|cache| cache.confiscate(0))
            .transpose()?;
        let leaf = Self::encode_leaf(rows, shredded, &self.options, self.version, lease.as_mut())?;
        self.write_leaf(rows, leaf, lease.is_some())?;
        self.leaf_filters.append(filters);
        Ok(())
    }

    fn check_rows(&self, rows: &[RowMeta]) -> Result<()> {
        if rows.is_empty()
            || rows.len() > self.options.max_leaf_rows
            || self
                .last_key
                .as_ref()
                .is_some_and(|key| key >= &rows[0].key)
            || rows.windows(2).any(|pair| pair[0].key >= pair[1].key)
        {
            return Err(Error::InvalidConfig(
                "AMAX rows must be strictly sorted within and across leaves",
            ));
        }
        Ok(())
    }

    fn encode_leaf(
        rows: &[RowMeta],
        shredded: Shredded,
        options: &TableOptions,
        version: Version,
        mut lease: Option<&mut ConfiscatedLease<'_>>,
    ) -> Result<EncodedLeaf> {
        let mut zero = if version.packed() {
            vec![0; PACKING_HEADER]
        } else {
            Vec::new()
        };
        zero.extend_from_slice(&0u64.to_le_bytes());
        put_u32(&mut zero, rows.len())?;
        let live_rows = rows.iter().filter(|row| row.live).count();
        put_u32(&mut zero, live_rows)?;
        put_bytes(&mut zero, &rows[0].key);
        put_bytes(&mut zero, &rows[rows.len() - 1].key);
        if live_rows != rows.len() {
            for chunk in rows.chunks(64) {
                let bits = chunk
                    .iter()
                    .enumerate()
                    .fold(0, |bits, (i, row)| bits | (u64::from(row.live) << i));
                zero.extend_from_slice(&bits.to_le_bytes());
            }
        }
        put_u32(&mut zero, shredded.columns.len())?;
        for col in &shredded.schema.columns {
            put_path(
                &mut zero,
                col.path.len(),
                col.path.iter().map(StepRef::from),
            );
            zero.push(col.kind as u8);
        }
        let mut pages = Vec::new();
        let mut offset = 0u64;
        for (column, descriptor) in shredded.columns.iter().zip(&shredded.schema.columns) {
            let kind = Some(descriptor.kind);
            let max_def = descriptor.max_def;
            let max_rep = descriptor.max_rep;
            let (wire, raw, tag) = if column.values.is_empty() {
                (0, 0, 255)
            } else {
                let encoded = codec::encode(
                    column,
                    rows.len(),
                    max_def,
                    kind,
                    options.level_encoding,
                    options.value_encoding,
                )?;
                let wire_size = encoded.bytes.len();
                if wire_size > MAX_WIRE_PAGE {
                    return Err(Error::RecordTooLarge(MAX_WIRE_PAGE));
                }
                pages.push(Self::stage_page(
                    options,
                    zero.len(),
                    encoded.bytes,
                    lease.as_deref_mut(),
                )?);
                (wire_size, encoded.raw_size, encoded.encoding as u8)
            };
            let mut min = [0xff; 8];
            let mut max = [0; 8];
            for value in column.values.iter().filter_map(codec::prefix) {
                min = min.min(value);
                max = max.max(value);
            }
            zero.extend_from_slice(&offset.to_le_bytes());
            put_u32(&mut zero, wire)?;
            put_u32(&mut zero, raw)?;
            zero.extend_from_slice(&[kind.map_or(255, |v| v as u8), tag, max_def, max_rep]);
            put_u32(&mut zero, column.values.len())?;
            zero.extend_from_slice(&min);
            zero.extend_from_slice(&max);
            offset += wire as u64;
        }
        let typed_pages = pages.len();
        let mut overflow_index = OverflowIndex::default();
        for descriptor in &shredded.shared {
            overflow_index.insert(descriptor.path.iter().map(StepRef::from));
        }
        let buckets = shared::encode(shredded.shared)?;
        zero.push(buckets.len() as u8);
        if !buckets.is_empty() {
            overflow_index.encode(&mut zero);
        }
        for bucket in buckets {
            let pointer = zero.len();
            zero.extend_from_slice(&offset.to_le_bytes());
            if let Some(bucket) = bucket {
                if bucket.bytes.len() > MAX_WIRE_PAGE {
                    return Err(Error::RecordTooLarge(MAX_WIRE_PAGE));
                }
                put_u32(&mut zero, bucket.bytes.len())?;
                put_u32(&mut zero, bucket.raw_size)?;
                put_u32(&mut zero, bucket.distinct_paths)?;
                offset += bucket.bytes.len() as u64;
                pages.push(Self::stage_page(
                    options,
                    pointer,
                    bucket.bytes,
                    lease.as_deref_mut(),
                )?);
            } else {
                zero.extend_from_slice(&[0; 12]);
            }
        }
        let key_raw = KeySeqBlock::encode(rows)?;
        if key_raw.len() > MAX_PAGE_ZERO {
            return Err(Error::RecordTooLarge(MAX_PAGE_ZERO));
        }
        let key_wire = frame(&key_raw);
        let key_pointer = zero.len();
        zero.extend_from_slice(&0u64.to_le_bytes());
        put_u32(&mut zero, key_wire.len())?;
        put_u32(&mut zero, key_raw.len())?;
        let zero_raw_size = zero.len();
        if zero_raw_size > MAX_PAGE_ZERO {
            return Err(Error::RecordTooLarge(MAX_PAGE_ZERO));
        }
        let key_page = Self::stage_page(options, key_pointer, key_wire, lease)?;
        Ok(EncodedLeaf {
            zero,
            pages,
            typed_pages,
            wire_bytes: offset,
            key_page,
        })
    }

    fn write_leaf(&mut self, rows: &[RowMeta], leaf: EncodedLeaf, flush: bool) -> Result<()> {
        let EncodedLeaf {
            mut zero,
            mut pages,
            typed_pages,
            wire_bytes,
            key_page,
        } = leaf;
        let packed = self.version.packed();
        let position = if packed { PACKING_HEADER } else { 0 };
        zero[position..position + 8].copy_from_slice(&self.rows.to_le_bytes());
        let zero_raw_size = zero.len();
        let (zero, payload_bytes, leading_key) = if packed {
            // The fixed-length CRC frame makes absolute file alignment
            // independent of the directory offsets we are about to fill in.
            let data = self.bytes + 8 + (zero_raw_size + FRAME_OVERHEAD) as u64;
            let packing = self.options.packing;
            if packing.physical_page_size != 0 {
                // Stable ties preserve ascending column ID.
                pages[..typed_pages].sort_by_key(|page| std::cmp::Reverse(page.bytes.len()));
            }
            pages.push(key_page);
            let mut cursor = data;
            let mut padding = 0;
            for (i, page) in pages.iter_mut().enumerate() {
                if i < typed_pages {
                    page.padding = packing.padding(cursor, page.bytes.len());
                    padding += page.padding as u64;
                    cursor += page.padding as u64;
                }
                zero[page.pointer..page.pointer + 8]
                    .copy_from_slice(&(cursor - data).to_le_bytes());
                cursor += page.bytes.len() as u64;
            }
            let payload_bytes = cursor - data;
            zero[..4].copy_from_slice(&(packing.physical_page_size as u32).to_le_bytes());
            zero[4..12].copy_from_slice(&payload_bytes.to_le_bytes());
            zero[12..PACKING_HEADER].copy_from_slice(&padding.to_le_bytes());
            (frame_uncompressed(&zero), payload_bytes, None)
        } else {
            // V3/V4 store keys first and use offsets relative to column data.
            let payload_bytes = wire_bytes + key_page.bytes.len() as u64;
            (frame(&zero), payload_bytes, Some(key_page))
        };
        self.file().write_all(&(zero.len() as u32).to_le_bytes())?;
        self.file()
            .write_all(&(zero_raw_size as u32).to_le_bytes())?;
        self.file().write_all(&zero)?;
        if let Some(page) = leading_key {
            self.file().write_all(&page.bytes)?;
        }
        const ZEROS: [u8; 4096] = [0; 4096];
        for page in pages {
            let mut padding = page.padding;
            while padding != 0 {
                let chunk = padding.min(ZEROS.len());
                self.file().write_all(&ZEROS[..chunk])?;
                padding -= chunk;
            }
            self.file().write_all(&page.bytes)?;
        }
        if flush {
            self.file().flush()?;
        }
        self.rows += rows.len() as u64;
        if !self.inverted.is_empty() || !self.options.leaf_filters.is_empty() {
            self.leaf_count = self.leaf_count.checked_add(1).ok_or(Error::Exhausted)?;
        }
        self.bytes += 8 + zero.len() as u64 + payload_bytes;
        self.last_key = rows.last().map(|r| r.key.clone());
        Ok(())
    }

    fn stage_page(
        options: &TableOptions,
        pointer: usize,
        bytes: Vec<u8>,
        lease: Option<&mut ConfiscatedLease<'_>>,
    ) -> Result<StagedPage> {
        if let Some(lease) = lease
            && bytes.len() > options.scratch_threshold_bytes
        {
            let page = match options.packing.physical_page_size {
                0 => 4096,
                size => size,
            };
            lease.grow(bytes.len().next_multiple_of(page))?;
        }
        Ok(StagedPage {
            pointer,
            padding: 0,
            bytes: bytes.into_boxed_slice(),
        })
    }

    pub fn finish(mut self) -> Result<()> {
        if self.failed {
            return Err(Error::InvalidConfig(
                "cannot publish after an AMAX writer error",
            ));
        }
        let mut file = self.file.take().unwrap();
        file.seek(SeekFrom::Start(8))?;
        file.write_all(&self.bytes.to_le_bytes())?;
        file.flush()?;
        file.get_ref().sync_all()?;
        let has_inverted = !self.inverted.is_empty();
        if has_inverted {
            inverted::write_sidecar(
                &inverted_sidecar_path(&self.temp),
                self.rows as u32,
                self.leaf_count,
                &self.options,
                std::mem::take(&mut self.inverted),
            )?;
        }
        let has_filters = !self.options.leaf_filters.is_empty();
        if has_filters {
            self.leaf_filters
                .write(&self.temp, &self.options.leaf_filters, self.leaf_count)?;
        }

        // The immutable AMAX name is also the recovery checkpoint. Install
        // sidecars first, excluding competing writers only during publication.
        let directory = File::open(parent(&self.path))?;
        directory.lock()?;
        match self.path.symlink_metadata() {
            Ok(_) => return Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists).into()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let install = || -> Result<()> {
            let inverted = install_sidecar(inverted_sidecar_path, &self, has_inverted)?;
            let filters = install_sidecar(filter_sidecar_path, &self, has_filters)?;
            if inverted || filters {
                directory.sync_all()?;
            }
            fs::hard_link(&self.temp, &self.path)?;
            Ok(())
        };
        if let Err(error) = install() {
            let _ = inverted::remove_sidecar(&self.path);
            let _ = leaf_filters::remove_sidecar(&self.path);
            return Err(error);
        }
        fs::remove_file(&self.temp)?;
        directory.sync_all()?;
        Ok(())
    }
}

fn install_sidecar(
    path: fn(&Path) -> PathBuf,
    writer: &TableWriter,
    enabled: bool,
) -> Result<bool> {
    let target = path(&writer.path);
    if enabled {
        fs::rename(path(&writer.temp), target)?;
        return Ok(true);
    }
    match fs::remove_file(target) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

impl Drop for TableWriter {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.temp);
        if !self.options.inverted_paths.is_empty() {
            let _ = inverted::remove_sidecar(&self.temp);
        }
        if !self.options.leaf_filters.is_empty() {
            let _ = leaf_filters::remove_sidecar(&self.temp);
        }
    }
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn read_version(read: &impl Fn(&mut [u8], u64) -> Result<()>, bytes: u64) -> Result<Version> {
    let mut header = [0; HEADER as usize];
    read(&mut header, 0)?;
    if &header[..7] != b"ASTRSC0" {
        return Err(corrupt("AMAX file magic"));
    }
    let version = Version::from_number(header[7].wrapping_sub(b'0'))?;
    if u64::from_le_bytes(header[8..].try_into().unwrap()) != bytes {
        return Err(corrupt("AMAX file length"));
    }
    Ok(version)
}

fn push_zero(headers: &mut Vec<PageZero>, zero: PageZero) -> Result<()> {
    if let Some(prev) = headers.last() {
        if prev.max_key() >= zero.min_key() {
            return Err(corrupt("unordered AMAX leaf keys"));
        }
        if prev.physical_page_size != zero.physical_page_size {
            return Err(corrupt("inconsistent AMAX physical page size"));
        }
    }
    headers.push(zero);
    Ok(())
}

fn walk_zeros(
    read: &impl Fn(&mut [u8], u64) -> Result<()>,
    bytes: u64,
    version: Version,
    mut visit: impl FnMut(u64, u64, &[u8], &[u8]),
) -> Result<Vec<PageZero>> {
    let mut headers = Vec::new();
    let mut offset = HEADER;
    let mut pos = 0;
    let prefix_len = zero_prefix_len(version);
    while offset < bytes {
        if bytes - offset < prefix_len as u64 {
            return Err(corrupt("truncated AMAX Page Zero length"));
        }
        let mut prefix = [0; 8];
        let prefix = &mut prefix[..prefix_len];
        read(prefix, offset)?;
        let start = offset + prefix_len as u64;
        let (wire_size, raw_size) = zero_sizes(prefix, bytes - start, version)?;
        let mut wire = vec![0; wire_size];
        read(&mut wire, start)?;
        let (zero, next) = decode_zero_wire(&wire, start, bytes, pos, version, raw_size)?;
        pos += zero.row_count as u64;
        push_zero(&mut headers, zero)?;
        visit(offset, next, prefix, &wire);
        offset = next;
    }
    Ok(headers)
}

fn zero_prefix_len(version: Version) -> usize {
    if version.has_key_block() { 8 } else { 4 }
}

fn zero_sizes(prefix: &[u8], available: u64, version: Version) -> Result<(usize, usize)> {
    let mut sizes = Input(prefix);
    let wire_size = sizes.u32()?;
    let max_wire = MAX_PAGE_ZERO
        + if version.has_key_block() {
            FRAME_OVERHEAD
        } else {
            0
        };
    if !(4..=max_wire).contains(&wire_size) || wire_size as u64 > available {
        return Err(corrupt("AMAX Page Zero length"));
    }
    let raw_size = if version.has_key_block() {
        sizes.u32()?
    } else {
        0
    };
    if raw_size > MAX_PAGE_ZERO {
        return Err(corrupt("AMAX meta header raw size"));
    }
    Ok((wire_size, raw_size))
}

fn decode_zero_wire(
    wire: &[u8],
    start: u64,
    end: u64,
    pos: u64,
    version: Version,
    raw_size: usize,
) -> Result<(PageZero, u64)> {
    let data = start + wire.len() as u64;
    let header_bytes = zero_prefix_len(version) + wire.len();
    if version.has_key_block() {
        decode_zero(
            &unframe(wire, raw_size)?,
            data,
            end,
            pos,
            version,
            header_bytes,
        )
    } else {
        decode_zero(check_crc(wire)?, data, end, pos, version, header_bytes)
    }
}

/// Extract the exact on-disk Page Zero frames of a settled AMAX file.
pub fn extract_meta_bundle(path: impl AsRef<Path>) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    let bytes = file.metadata()?.len();
    let read = |buf: &mut [u8], offset| Ok(file.read_exact_at(buf, offset)?);
    let version = read_version(&read, bytes)?;
    let mut bundle = META_MAGIC.to_vec();
    bundle.extend_from_slice(&bytes.to_le_bytes());
    bundle.push(version as u8);
    let count_at = bundle.len();
    bundle.extend_from_slice(&[0; 4]);
    let headers = walk_zeros(&read, bytes, version, |offset, next, prefix, wire| {
        bundle.extend_from_slice(&offset.to_le_bytes());
        bundle.extend_from_slice(&next.to_le_bytes());
        bundle.extend_from_slice(prefix);
        bundle.extend_from_slice(wire);
    })?;
    let count = u32::try_from(headers.len()).map_err(|_| Error::Exhausted)?;
    bundle[count_at..count_at + 4].copy_from_slice(&count.to_le_bytes());
    bundle.extend_from_slice(&crc32fast::hash(&bundle).to_le_bytes());
    Ok(bundle)
}

fn decode_meta_bundle(bytes: &[u8]) -> Result<(u64, Version, Vec<PageZero>)> {
    let mut input = Input(check_crc(bytes)?);
    if input.take(8)? != META_MAGIC {
        return Err(corrupt("AMAX metadata bundle magic"));
    }
    let end = input.u64()?;
    let version = Version::from_number(input.byte()?)?;
    let count = input.u32()?;
    let prefix_len = zero_prefix_len(version);
    let mut headers = Vec::new();
    let mut offset = HEADER;
    let mut pos = 0;
    for _ in 0..count {
        if input.u64()? != offset || end.saturating_sub(offset) < prefix_len as u64 {
            return Err(corrupt("AMAX metadata bundle leaf offset"));
        }
        let expected_next = input.u64()?;
        let start = offset + prefix_len as u64;
        let (size, raw_size) = zero_sizes(input.take(prefix_len)?, end - start, version)?;
        let (zero, next) = decode_zero_wire(input.take(size)?, start, end, pos, version, raw_size)?;
        if next != expected_next {
            return Err(corrupt("AMAX metadata bundle next leaf offset"));
        }
        offset = next;
        pos += zero.row_count as u64;
        push_zero(&mut headers, zero)?;
    }
    input.finish()?;
    if offset != end {
        return Err(corrupt("AMAX metadata bundle file length"));
    }
    Ok((end, version, headers))
}

fn decode_zero(
    body: &[u8],
    data: u64,
    end: u64,
    pos: u64,
    version: Version,
    header_bytes: usize,
) -> Result<(PageZero, u64)> {
    let legacy = version == Version::V1;
    let packed_format = version.packed();
    let mut layout = Input(body);
    let (physical_page_size, payload_end, padding_bytes) = if packed_format {
        let page = layout.u32()?;
        let bytes = layout.u64()?;
        let padding = layout.u64()?;
        if !PackingOptions::valid_page_size(page)
            || bytes > end - data
            || padding > bytes
            || (page == 0 && padding != 0)
        {
            return Err(corrupt("AMAX packing metadata"));
        }
        (page, data + bytes, padding)
    } else {
        (0, end, 0)
    };
    let (body, key_block, column_data) = if version.has_key_block() {
        let (body, directory) = layout
            .0
            .split_last_chunk::<16>()
            .ok_or_else(|| corrupt("missing AMAX key block directory"))?;
        let mut directory = Input(directory);
        let relative = directory.u64()?;
        let wire_size = directory.u32()?;
        let raw_size = directory.u32()?;
        if !(FRAME_OVERHEAD..=MAX_PAGE_ZERO + FRAME_OVERHEAD).contains(&wire_size)
            || !(1..=MAX_PAGE_ZERO).contains(&raw_size)
        {
            return Err(corrupt("AMAX key block metadata"));
        }
        let block = KeySeqMeta {
            offset: slice_offset(data, data, payload_end, packed_format, relative, wire_size)?,
            wire_size,
            raw_size,
        };
        let columns = if packed_format {
            data
        } else {
            data + wire_size as u64
        };
        (body, Some(block), columns)
    } else {
        (layout.0, None, data)
    };
    let mut input = Input(body);
    let first_pos = input.u64()?;
    let count = input.u32()?;
    let max_rows = if version.has_key_block() {
        MAX_LEAF_ROWS_LIMIT
    } else {
        DEFAULT_MAX_LEAF_ROWS
    };
    if !(1..=max_rows).contains(&count) || first_pos != pos {
        return Err(corrupt("AMAX leaf ordinals"));
    }
    let declared_live = if version.has_key_block() {
        Some(input.u32()?)
    } else {
        None
    };
    let min = input.bytes()?;
    let max = input.bytes()?;
    if (count == 1 && min != max) || (count > 1 && min >= max) {
        return Err(corrupt("AMAX key range"));
    }
    let (keys, live_rows, live_bits) = if let Some(block) = key_block {
        let live_rows = declared_live.unwrap();
        (
            Keys::Block(block),
            live_rows,
            read_live_bits(&mut input, count, live_rows)?,
        )
    } else {
        read_inline_keys(&mut input, count, min, max)?
    };
    let mut schema = SchemaTree::default();
    let columns = input.u32()?;
    let directory_len = columns + usize::from(legacy);
    if directory_len > input.0.len() / DIRECTORY_ENTRY {
        return Err(corrupt("AMAX column count"));
    }
    for id in 0..columns {
        let path = input.path()?;
        let kind = VariantTag::decode(input.byte()?)?;
        let path: Vec<_> = path.iter().map(StepRef::from).collect();
        if schema.admit(&path, kind, columns) != Some(id) {
            return Err(corrupt("invalid or duplicate AMAX schema path"));
        }
    }
    let mut overflow_index = if legacy {
        OverflowIndex::decode(&mut input)?
    } else {
        OverflowIndex::default()
    };
    let mut directory = Vec::with_capacity(directory_len);
    let mut next = column_data;
    for id in 0..directory_len {
        let relative = input.u64()?;
        let wire_size = input.u32()?;
        let raw_size = input.u32()?;
        let kind = match input.byte()? {
            255 => None,
            tag => Some(VariantTag::decode(tag)?),
        };
        let tag = input.byte()?;
        let max_def = input.byte()?;
        let max_rep = input.byte()?;
        let present_count = input.u32()?;
        let min_prefix = input.fixed()?;
        let max_prefix = input.fixed()?;
        let expected = schema.columns.get(id);
        let encoding = if present_count == 0 {
            if wire_size != 0 || raw_size != 0 || tag != 255 {
                return Err(corrupt("AMAX empty page"));
            }
            if kind.is_none() {
                Encoding::Overflow
            } else {
                Encoding::LevelsOnly
            }
        } else {
            let encoding = Encoding::decode(tag)?;
            if !(4..=MAX_WIRE_PAGE).contains(&wire_size)
                || !encoding.valid(kind)
                || (encoding.unwrapped() && version != Version::V6)
            {
                return Err(corrupt("AMAX column encoding or size"));
            }
            encoding
        };
        if kind != expected.map(|c| c.kind)
            || max_def != expected.map_or(1, |c| c.max_def)
            || max_rep != expected.map_or(0, |c| c.max_rep)
            || (max_rep == 0 && present_count > count)
        {
            return Err(corrupt("AMAX column metadata"));
        }
        let offset = slice_offset(
            column_data,
            next,
            payload_end,
            packed_format,
            relative,
            wire_size,
        )?;
        directory.push(ColumnMeta {
            offset,
            wire_size,
            raw_size,
            kind,
            encoding,
            max_def,
            max_rep,
            present_count,
            min_prefix,
            max_prefix,
        });
        next = offset + wire_size as u64;
    }
    let mut shared_buckets = Vec::new();
    if !legacy {
        match usize::from(input.byte()?) {
            0 => {}
            SHARED_BUCKETS => {
                overflow_index = OverflowIndex::decode(&mut input)?;
                if overflow_index.is_empty() {
                    return Err(corrupt("missing AMAX Shared Data index"));
                }
                shared_buckets.reserve(SHARED_BUCKETS);
                for _ in 0..SHARED_BUCKETS {
                    let relative = input.u64()?;
                    let wire_size = input.u32()?;
                    let raw_size = input.u32()?;
                    let distinct_paths = input.u32()?;
                    let valid = if wire_size == 0 {
                        raw_size == 0 && distinct_paths == 0
                    } else {
                        (5..=MAX_WIRE_PAGE).contains(&wire_size)
                            && raw_size <= MAX_BUCKET_RAW
                            && (1..=raw_size / 4).contains(&distinct_paths)
                    };
                    if !valid {
                        return Err(corrupt("AMAX Shared Data bucket metadata"));
                    }
                    let offset = slice_offset(
                        column_data,
                        next,
                        payload_end,
                        packed_format,
                        relative,
                        wire_size,
                    )?;
                    shared_buckets.push(SharedBucketMeta {
                        offset,
                        wire_size,
                        raw_size,
                        distinct_paths,
                    });
                    next = offset + wire_size as u64;
                }
                if shared_buckets.iter().all(|bucket| bucket.wire_size == 0) {
                    return Err(corrupt("empty AMAX Shared Data directory"));
                }
            }
            _ => return Err(corrupt("AMAX Shared Data bucket count")),
        }
    }
    input.finish()?;
    if packed_format {
        let key = match &keys {
            Keys::Block(key) => key,
            Keys::Inline(_) => unreachable!(),
        };
        let mut ranges = directory
            .iter()
            .map(|col| (col.offset, col.wire_size))
            .chain(
                shared_buckets
                    .iter()
                    .map(|bucket| (bucket.offset, bucket.wire_size)),
            )
            .chain([(key.offset, key.wire_size)])
            .filter(|&(_, size)| size != 0)
            .collect::<Vec<_>>();
        ranges.sort_unstable();
        let mut occupied = 0;
        next = data;
        for (offset, size) in ranges {
            if offset < next {
                return Err(corrupt("overlapping AMAX payload slices"));
            }
            next = offset + size as u64;
            occupied += size as u64;
        }
        if payload_end - data - occupied != padding_bytes {
            return Err(corrupt("AMAX payload padding size"));
        }
        next = payload_end;
    }
    let wire_size = header_bytes
        + match &keys {
            Keys::Inline(_) => 0,
            Keys::Block(meta) => meta.wire_size,
        };
    Ok((
        PageZero {
            first_pos,
            row_count: count,
            live_rows,
            min_key: min.to_vec(),
            max_key: max.to_vec(),
            live_bits,
            keys,
            schema,
            columns: directory,
            wire_size,
            shared_buckets,
            overflow_index,
            physical_page_size,
            padding_bytes,
        },
        next,
    ))
}

fn slice_offset(
    data: u64,
    next: u64,
    end: u64,
    packed_format: bool,
    relative: u64,
    size: usize,
) -> Result<u64> {
    if !packed_format && relative != next - data {
        return Err(corrupt("nonsequential AMAX payload slice"));
    }
    if relative > end - data || size as u64 > end - data - relative {
        return Err(corrupt("AMAX payload slice outside leaf"));
    }
    Ok(data + relative)
}

fn read_live_bits(input: &mut Input<'_>, count: usize, live_rows: usize) -> Result<Vec<u64>> {
    if live_rows > count {
        return Err(corrupt("AMAX live row count"));
    }
    if live_rows == count {
        return Ok(Vec::new());
    }
    let words: Vec<_> = (0..count.div_ceil(64))
        .map(|_| input.u64())
        .collect::<Result<_>>()?;
    let tail = count % 64;
    if (tail != 0 && words.last().unwrap() >> tail != 0)
        || words
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum::<usize>()
            != live_rows
    {
        return Err(corrupt("AMAX live bit mask"));
    }
    Ok(words)
}

fn read_inline_keys(
    input: &mut Input<'_>,
    count: usize,
    min: &[u8],
    max: &[u8],
) -> Result<(Keys, usize, Vec<u64>)> {
    let mut rows: Vec<RowMeta> = Vec::with_capacity(count);
    for _ in 0..count {
        let shared = input.len()?;
        let previous = rows.last().map_or(&[][..], |row| row.key.as_slice());
        let mut key = previous
            .get(..shared)
            .ok_or_else(|| corrupt("AMAX key prefix"))?
            .to_vec();
        key.extend_from_slice(input.bytes()?);
        if !rows.is_empty() && previous >= key.as_slice() {
            return Err(corrupt("unordered AMAX keys"));
        }
        rows.push(RowMeta {
            key,
            seq: input.u64()?,
            live: false,
        });
    }
    if rows[0].key != min || rows[count - 1].key != max {
        return Err(corrupt("AMAX key range"));
    }
    let bits = input.take(count.div_ceil(8))?;
    let mut live_rows = 0;
    let mut live_bits = vec![0; count.div_ceil(64)];
    for (i, row) in rows.iter_mut().enumerate() {
        row.live = bits[i / 8] & (1 << (i % 8)) != 0;
        live_rows += usize::from(row.live);
        live_bits[i / 64] |= u64::from(row.live) << (i % 64);
    }
    if live_rows == count {
        live_bits = Vec::new();
    }
    Ok((Keys::Inline(rows), live_rows, live_bits))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_io_error_releases_staged_leaf_reservation() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("unpublished");
        let cache = Arc::new(BlockCache::new(1 << 20, 16));
        let mut writer = TableWriter::create_with_options(
            &target,
            TableOptions {
                write_cache: Some(Arc::clone(&cache)),
                scratch_threshold_bytes: 0,
                ..TableOptions::default()
            },
        )
        .unwrap();
        // The encoded leaf still goes through staging, but the first write
        // fails with an OS error on the read-only file descriptor.
        writer.file = Some(BufWriter::with_capacity(
            1,
            File::open(&writer.temp).unwrap(),
        ));
        let doc = Document {
            key: vec![1],
            seq: 1,
            value: Some(JsonValue::Int64(1)),
        };
        assert!(matches!(writer.append(&[doc]), Err(Error::Io(_))));
        assert!(cache.peak_confiscated_bytes() > 0);
        assert_eq!(cache.confiscated_bytes(), 0);
        assert!(writer.finish().is_err());
        assert!(!target.exists());
    }
}
