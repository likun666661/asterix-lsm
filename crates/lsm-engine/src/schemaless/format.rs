use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

use super::codec::{self, DecodePage, Encoding};
use super::overflow::OverflowIndex;
use super::schema::StepRef;
use super::shared::{self, MAX_BUCKET_RAW, SHARED_BUCKETS, SharedBucket};
use super::shred::Shredded;
use super::typed::TypedColumn;
use super::wire::{Input, put_bytes, put_path, put_u32};
use super::{Column, ColumnId, Document, PathPolicy, PathStep, SchemaTree, VariantTag};
use crate::bitmap::DeleteBitmap;
use crate::cache::{CacheTree, CachedBlock};
use crate::{BlockCache, Error, ReadOrigin, Result, error::corrupt};

const LEGACY_MAGIC: &[u8; 8] = b"ASTRSC01";
const MAGIC: &[u8; 8] = b"ASTRSC02";
const HEADER: u64 = 16;
const MAX_PAGE_ZERO: usize = 64 << 20;
const MAX_WIRE_PAGE: usize = 512 << 20;
pub const MAX_LEAF_ROWS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowMeta {
    pub key: Vec<u8>,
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
    pub rows: Vec<RowMeta>,
    pub live_rows: usize,
    pub schema: SchemaTree,
    /// Typed column metadata, followed by the overflow column for ASTRSC01.
    pub columns: Vec<ColumnMeta>,
    pub wire_size: usize,
    pub shared_buckets: Vec<SharedBucketMeta>,
    pub(crate) overflow_index: OverflowIndex,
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
        &self.rows[0].key
    }
    pub fn max_key(&self) -> &[u8] {
        &self.rows[self.rows.len() - 1].key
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
}

impl MutableBitmap {
    pub fn mark_deleted(&self, pos: usize) -> Result<bool> {
        if pos >= self.len {
            return Err(Error::InvalidConfig("AMAX bitmap position outside table"));
        }
        Ok(self.inner.mark(pos as u32))
    }

    pub(crate) fn snapshot(&self) -> Vec<u64> {
        self.inner.snapshot()
    }
}

struct TableFile {
    file: File,
    cache: CacheTree,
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
    bytes_read: Vec<AtomicU64>,
    shared_bytes_read: Vec<AtomicU64>,
}

impl Leaf {
    pub fn column_bytes_read(&self, col: ColumnId) -> u64 {
        self.bytes_read[col].load(Relaxed)
    }

    pub fn shared_bucket_bytes_read(&self, id: usize) -> u64 {
        self.shared_bytes_read[id].load(Relaxed)
    }

    pub fn reset_read_stats(&self) {
        for counter in self.bytes_read.iter().chain(&self.shared_bytes_read) {
            counter.store(0, Relaxed);
        }
    }

    /// Materialize a column as cells for callers of the boxed projection API.
    pub fn read_column(&self, col: ColumnId) -> Result<Arc<Column>> {
        Ok(Arc::new(self.read(col, ReadOrigin::Query)?.boxed()))
    }

    pub(crate) fn read(&self, col: ColumnId, origin: ReadOrigin) -> Result<Arc<TypedColumn>> {
        let meta = self
            .zero
            .columns
            .get(col)
            .ok_or(Error::InvalidConfig("unknown AMAX column"))?;
        if meta.present_count == 0 {
            return Ok(Arc::new(TypedColumn::empty(
                self.zero.rows.len(),
                meta.max_rep,
                meta.kind,
            )));
        }
        let key = (self.file.cache.id, 0, meta.offset);
        let cache = self.file.cache.shared.as_deref();
        if let Some(CachedBlock::Schemaless(decoded)) =
            cache.and_then(|cache| cache.get(key, origin))
        {
            return Ok(decoded);
        }
        let mut bytes = vec![0; meta.wire_size];
        self.file.file.read_exact_at(&mut bytes, meta.offset)?;
        self.bytes_read[col].fetch_add(meta.wire_size as u64, Relaxed);
        let decoded = Arc::new(codec::decode(
            &bytes,
            DecodePage {
                rows: self.zero.rows.len(),
                max_def: meta.max_def,
                max_rep: meta.max_rep,
                kind: meta.kind,
                encoding: meta.encoding,
                count: meta.present_count,
                raw_size: meta.raw_size,
            },
        )?);
        if let Some(cache) = cache {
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
        let mut bytes = vec![0; meta.wire_size];
        self.file.file.read_exact_at(&mut bytes, meta.offset)?;
        self.shared_bytes_read[id].fetch_add(meta.wire_size as u64, Relaxed);
        let bucket = Arc::new(SharedBucket::decode(
            &bytes,
            meta.raw_size,
            meta.distinct_paths,
            self.zero.rows.len(),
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

/// One sorted, immutable run. Page Zero is read on open, while column pages
/// are read and validated on first use and cached as typed columns.
pub struct Table {
    file: Arc<TableFile>,
    leaves: Vec<Leaf>,
    bitmap: MutableBitmap,
    bytes: u64,
}

impl Table {
    pub fn open(path: impl AsRef<Path>, cache: Option<Arc<BlockCache>>) -> Result<Self> {
        let file = File::open(path)?;
        let bytes = file.metadata()?.len();
        let mut header = [0; HEADER as usize];
        file.read_exact_at(&mut header, 0)?;
        let legacy = &header[..8] == LEGACY_MAGIC;
        if (!legacy && &header[..8] != MAGIC)
            || u64::from_le_bytes(header[8..].try_into().unwrap()) != bytes
        {
            return Err(corrupt("AMAX header or file length"));
        }
        let file = Arc::new(TableFile {
            file,
            cache: CacheTree::new(cache, false)?,
        });
        let mut offset = HEADER;
        let mut first_pos = 0;
        let mut leaves: Vec<Leaf> = Vec::new();
        while offset < bytes {
            let mut len = [0; 4];
            file.file.read_exact_at(&mut len, offset)?;
            let len = u32::from_le_bytes(len) as usize;
            let start = offset + 4;
            if !(4..=MAX_PAGE_ZERO).contains(&len) || len as u64 > bytes - start {
                return Err(corrupt("AMAX Page Zero length"));
            }
            let mut page = vec![0; len];
            file.file.read_exact_at(&mut page, start)?;
            let (zero, next) = decode_zero(&page, start + len as u64, bytes, first_pos, legacy)?;
            if leaves
                .last()
                .is_some_and(|prev| prev.zero.max_key() >= zero.min_key())
            {
                return Err(corrupt("unordered AMAX leaf keys"));
            }
            first_pos += zero.rows.len() as u64;
            offset = next;
            let bytes_read = (0..zero.columns.len()).map(|_| AtomicU64::new(0)).collect();
            let shared_bytes_read = (0..zero.shared_bucket_count())
                .map(|_| AtomicU64::new(0))
                .collect();
            leaves.push(Leaf {
                zero,
                file: Arc::clone(&file),
                bytes_read,
                shared_bytes_read,
            });
        }
        Ok(Self {
            file,
            leaves,
            bytes,
            bitmap: MutableBitmap {
                inner: DeleteBitmap::new(first_pos)?,
                len: first_pos as usize,
            },
        })
    }

    pub fn leaves(&self) -> &[Leaf] {
        &self.leaves
    }
    pub fn bitmap(&self) -> &MutableBitmap {
        &self.bitmap
    }
    pub fn file_bytes(&self) -> u64 {
        self.bytes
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
    limit: usize,
    policy: PathPolicy,
    failed: bool,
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
            limit: max_dynamic_paths,
            policy,
            failed: false,
        };
        writer.file().write_all(MAGIC)?;
        writer.file().write_all(&0u64.to_le_bytes())?;
        Ok(writer)
    }

    pub(crate) fn policy(&self) -> PathPolicy {
        self.policy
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
        for docs in documents.chunks(MAX_LEAF_ROWS) {
            let rows = docs
                .iter()
                .map(|doc| RowMeta {
                    key: doc.key.clone(),
                    seq: doc.seq,
                    live: doc.value.is_some(),
                })
                .collect::<Vec<_>>();
            self.append_columns(&rows, Shredded::from_docs(docs, self.limit, self.policy)?)?;
        }
        Ok(())
    }

    pub(crate) fn append_columns(&mut self, rows: &[RowMeta], shredded: Shredded) -> Result<()> {
        if rows.is_empty()
            || rows.len() > MAX_LEAF_ROWS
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
        let mut zero = Vec::new();
        zero.extend_from_slice(&self.rows.to_le_bytes());
        put_u32(&mut zero, rows.len())?;
        put_bytes(&mut zero, &rows[0].key);
        put_bytes(&mut zero, &rows[rows.len() - 1].key);
        // Prefix coding reduces Page Zero PK bytes without reading any column.
        let mut previous: &[u8] = &[];
        for row in rows {
            let shared = previous
                .iter()
                .zip(&row.key)
                .take_while(|(a, b)| a == b)
                .count();
            super::wire::put_var(&mut zero, shared as u64);
            put_bytes(&mut zero, &row.key[shared..]);
            zero.extend_from_slice(&row.seq.to_le_bytes());
            previous = &row.key;
        }
        for chunk in rows.chunks(8) {
            zero.push(
                chunk
                    .iter()
                    .enumerate()
                    .fold(0, |bits, (i, row)| bits | (u8::from(row.live) << i)),
            );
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
                let encoded = codec::encode(column, rows.len(), max_def, kind)?;
                let wire_size = encoded.bytes.len();
                if wire_size > MAX_WIRE_PAGE {
                    return Err(Error::RecordTooLarge(MAX_WIRE_PAGE));
                }
                pages.push(encoded.bytes);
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
            zero.extend_from_slice(&offset.to_le_bytes());
            if let Some(bucket) = bucket {
                if bucket.bytes.len() > MAX_WIRE_PAGE {
                    return Err(Error::RecordTooLarge(MAX_WIRE_PAGE));
                }
                put_u32(&mut zero, bucket.bytes.len())?;
                put_u32(&mut zero, bucket.raw_size)?;
                put_u32(&mut zero, bucket.distinct_paths)?;
                offset += bucket.bytes.len() as u64;
                pages.push(bucket.bytes);
            } else {
                zero.extend_from_slice(&[0; 12]);
            }
        }
        zero.extend_from_slice(&crc32fast::hash(&zero).to_le_bytes());
        if zero.len() > MAX_PAGE_ZERO {
            return Err(Error::RecordTooLarge(MAX_PAGE_ZERO));
        }
        self.file().write_all(&(zero.len() as u32).to_le_bytes())?;
        self.file().write_all(&zero)?;
        for bytes in pages {
            self.file().write_all(&bytes)?;
        }
        self.rows += rows.len() as u64;
        self.bytes += 4 + zero.len() as u64 + offset;
        self.last_key = rows.last().map(|r| r.key.clone());
        Ok(())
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
        // Install without replacing an existing immutable run.
        fs::hard_link(&self.temp, &self.path)?;
        fs::remove_file(&self.temp)?;
        File::open(parent(&self.path))?.sync_all()?;
        Ok(())
    }
}

impl Drop for TableWriter {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.temp);
    }
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn decode_zero(
    page: &[u8],
    data: u64,
    end: u64,
    pos: u64,
    legacy: bool,
) -> Result<(PageZero, u64)> {
    let (body, crc) = page
        .split_last_chunk::<4>()
        .ok_or_else(|| corrupt("short AMAX Page Zero"))?;
    if crc32fast::hash(body).to_le_bytes() != *crc {
        return Err(corrupt("AMAX Page Zero CRC"));
    }
    let mut input = Input(body);
    let first_pos = input.u64()?;
    let count = input.u32()?;
    if !(1..=MAX_LEAF_ROWS).contains(&count) || first_pos != pos {
        return Err(corrupt("AMAX leaf ordinals"));
    }
    let min = input.bytes()?;
    let max = input.bytes()?;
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
    for (i, row) in rows.iter_mut().enumerate() {
        row.live = bits[i / 8] & (1 << (i % 8)) != 0;
    }
    let mut schema = SchemaTree::default();
    let columns = input.u32()?;
    const DIRECTORY_ENTRY: usize = 40;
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
    let mut next = data;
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
            if !(4..=MAX_WIRE_PAGE).contains(&wire_size) || !encoding.valid(kind) {
                return Err(corrupt("AMAX column encoding or size"));
            }
            encoding
        };
        if kind != expected.map(|c| c.kind)
            || max_def != expected.map_or(1, |c| c.max_def)
            || max_rep != expected.map_or(0, |c| c.max_rep)
            || relative != next - data
            || (max_rep == 0 && present_count > count)
            || wire_size as u64 > end - next
        {
            return Err(corrupt("AMAX column metadata"));
        }
        directory.push(ColumnMeta {
            offset: next,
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
        next += wire_size as u64;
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
                    if !valid || relative != next - data || wire_size as u64 > end - next {
                        return Err(corrupt("AMAX Shared Data bucket metadata"));
                    }
                    shared_buckets.push(SharedBucketMeta {
                        offset: next,
                        wire_size,
                        raw_size,
                        distinct_paths,
                    });
                    next += wire_size as u64;
                }
                if shared_buckets.iter().all(|bucket| bucket.wire_size == 0) {
                    return Err(corrupt("empty AMAX Shared Data directory"));
                }
            }
            _ => return Err(corrupt("AMAX Shared Data bucket count")),
        }
    }
    input.finish()?;
    Ok((
        PageZero {
            first_pos,
            live_rows: rows.iter().filter(|row| row.live).count(),
            rows,
            schema,
            columns: directory,
            wire_size: page.len() + 4,
            shared_buckets,
            overflow_index,
        },
        next,
    ))
}
