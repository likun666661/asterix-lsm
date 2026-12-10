use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;
use xxhash_rust::xxh3::xxh3_64;

use self::block::{BlockBuilder, DataBlock};
use crate::ColumnarSchema;
use crate::bitmap::DeleteBitmap;
use crate::bloom::{Bloom, SlicedBloom};
use crate::cache::{BlockCache, BlockKey, CacheTree, CachedBlock, ReadOrigin};
use crate::columnar::LookupProjection;
use crate::error::corrupt;
use crate::filter::Zone;
use crate::format::{Decoder, put_bytes};
use crate::inverted::{self, IndexBuilder, IndexReader};
use crate::io::{BackgroundWriter, Bandwidth};
use crate::lookup::{self, LookupStats};
use crate::memtable::Entry;
use crate::{EngineConfig, Error, Result};
use pax::{PaxTable, PaxVersion, STRIPE_TARGET_BYTES, Stripe};

pub(crate) mod block;
pub(crate) mod pax;
pub(crate) mod pax_pages;

const MAGIC: &[u8; 8] = b"ASTRLS01";
const PAX_MAGIC_V1: &[u8; 8] = b"ASTRPX01";
const PAX_MAGIC_V2: &[u8; 8] = b"ASTRPX02";
const FOOTER_LEN: usize = 3 * 16 + MAGIC.len() + 4;

pub(crate) fn path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.sst"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TableMeta {
    pub(crate) id: u64,
    pub(crate) run_id: u64,
    pub(crate) rank: u32,
    pub(crate) size: u64,
    pub(crate) min_key: Vec<u8>,
    pub(crate) max_key: Vec<u8>,
    pub(crate) entries: u64,
    pub(crate) min_seq: u64,
    pub(crate) max_seq: u64,
    pub(crate) filter_min: Option<i64>,
    pub(crate) filter_max: Option<i64>,
    pub(crate) inv_size: u64,
}

impl TableMeta {
    pub(crate) fn encode(&self, out: &mut Vec<u8>, version: u8) {
        out.extend_from_slice(&self.id.to_le_bytes());
        out.extend_from_slice(&self.size.to_le_bytes());
        self.encode_range(out);
        self.encode_filter(out);
        if version >= 3 {
            out.extend_from_slice(&self.inv_size.to_le_bytes());
        }
        if version >= 5 {
            out.extend_from_slice(&self.encode_run());
        }
    }

    fn encode_run(&self) -> [u8; 12] {
        let mut run = [0; 12];
        run[..8].copy_from_slice(&self.run_id.to_le_bytes());
        run[8..].copy_from_slice(&self.rank.to_le_bytes());
        run
    }

    fn decode_run(&mut self, input: &mut Decoder<'_>) -> Result<()> {
        self.run_id = input.u64()?;
        self.rank = input.u32()?;
        if self.run_id == 0 || self.run_id > self.id {
            return Err(corrupt("invalid table run identity"));
        }
        Ok(())
    }

    fn encode_range(&self, out: &mut Vec<u8>) {
        put_bytes(out, &self.min_key);
        put_bytes(out, &self.max_key);
        out.extend_from_slice(&self.entries.to_le_bytes());
        out.extend_from_slice(&self.min_seq.to_le_bytes());
        out.extend_from_slice(&self.max_seq.to_le_bytes());
    }

    pub(crate) fn zone(&self) -> Zone {
        self.filter_min
            .zip(self.filter_max)
            .map_or(Zone::Unknown, |(lo, hi)| Zone::Bounds(lo, hi))
    }

    fn encode_filter(&self, out: &mut Vec<u8>) {
        out.push(u8::from(self.filter_min.is_some()));
        if let Some((lo, hi)) = self.filter_min.zip(self.filter_max) {
            out.extend_from_slice(&lo.to_le_bytes());
            out.extend_from_slice(&hi.to_le_bytes());
        }
    }

    fn decode_filter(&mut self, input: &mut Decoder<'_>) -> Result<()> {
        match input.u8()? {
            0 => Ok(()),
            1 => {
                let lo = input.u64()? as i64;
                let hi = input.u64()? as i64;
                if lo > hi {
                    return Err(corrupt("inverted zone map"));
                }
                self.filter_min = Some(lo);
                self.filter_max = Some(hi);
                Ok(())
            }
            _ => Err(corrupt("invalid zone map tag")),
        }
    }

    pub(crate) fn decode(input: &mut Decoder<'_>, version: u8) -> Result<Self> {
        let id = input.u64()?;
        let size = input.u64()?;
        let mut meta = Self::decode_range(id, size, input)?;
        if version >= 2 {
            meta.decode_filter(input)?;
        }
        if version >= 3 {
            meta.inv_size = input.u64()?;
        }
        if version >= 5 {
            meta.decode_run(input)?;
        }
        Ok(meta)
    }

    fn decode_range(id: u64, size: u64, input: &mut Decoder<'_>) -> Result<Self> {
        let meta = Self {
            id,
            run_id: id,
            rank: 0,
            size,
            min_key: input.bytes()?.to_vec(),
            max_key: input.bytes()?.to_vec(),
            entries: input.u64()?,
            min_seq: input.u64()?,
            max_seq: input.u64()?,
            filter_min: None,
            filter_max: None,
            inv_size: 0,
        };
        if id == 0
            || size <= FOOTER_LEN as u64
            || meta.entries == 0
            || meta.min_key > meta.max_key
            || meta.min_seq == 0
            || meta.min_seq > meta.max_seq
        {
            return Err(corrupt("invalid table metadata"));
        }
        Ok(meta)
    }

    pub(crate) fn overlaps(&self, start: &[u8], end: &[u8]) -> bool {
        self.min_key.as_slice() <= end && self.max_key.as_slice() >= start
    }
}

#[derive(Clone, Copy)]
struct Handle {
    offset: u64,
    size: u64,
}

impl Handle {
    fn encode(self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.size.to_le_bytes());
    }

    fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        Ok(Self {
            offset: input.u64()?,
            size: input.u64()?,
        })
    }

    fn end(self) -> Result<u64> {
        if self.size < 4 {
            return Err(corrupt("short block handle"));
        }
        self.offset
            .checked_add(self.size)
            .ok_or_else(|| corrupt("block handle overflow"))
    }
}

struct IndexEntry {
    key: Vec<u8>,
    handle: Handle,
    first_pos: u32,
}

pub(crate) struct Builder<'a> {
    writer: BackgroundWriter<'a>,
    meta: TableMeta,
    block: BlockBuilder,
    block_size: usize,
    index: Vec<IndexEntry>,
    hashes: Vec<u64>,
    bits_per_key: f64,
    pax: Option<PaxBuilder>,
    inverted: Option<(crate::InvertedIndexConfig, IndexBuilder, PathBuf)>,
    sync_bytes: usize,
    bandwidth: Option<&'a Bandwidth>,
}

struct PaxBuilder {
    schema: ColumnarSchema,
    entries: Vec<Entry>,
    bytes: usize,
    stripes: Vec<Stripe>,
}

impl<'a> Builder<'a> {
    #[cfg(test)]
    pub(crate) fn new(
        dir: &Path,
        id: u64,
        config: &EngineConfig,
        io: Option<&'a Bandwidth>,
    ) -> Result<Self> {
        Self::new_with_bloom_bits(dir, id, config, io, f64::from(config.bloom_bits_per_key))
    }

    pub(crate) fn new_with_bloom_bits(
        dir: &Path,
        id: u64,
        config: &EngineConfig,
        io: Option<&'a Bandwidth>,
        bits_per_key: f64,
    ) -> Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path(dir, id))?;
        Ok(Self {
            writer: BackgroundWriter::new(file, io, config.periodic_sync_bytes),
            meta: TableMeta {
                id,
                run_id: id,
                rank: 0,
                size: 0,
                min_key: Vec::new(),
                max_key: Vec::new(),
                entries: 0,
                min_seq: u64::MAX,
                max_seq: 0,
                filter_min: None,
                filter_max: None,
                inv_size: 0,
            },
            inverted: config
                .inverted_index
                .clone()
                .map(|config| (config, IndexBuilder::default(), inverted::path(dir, id))),
            sync_bytes: config.periodic_sync_bytes,
            bandwidth: io,
            block: BlockBuilder::default(),
            block_size: config.data_block_bytes,
            index: Vec::new(),
            hashes: Vec::new(),
            bits_per_key,
            pax: config.columnar_schema.clone().map(|schema| PaxBuilder {
                schema,
                entries: Vec::new(),
                bytes: 0,
                stripes: Vec::new(),
            }),
        })
    }

    pub(crate) fn run(&mut self, run_id: &mut Option<u64>, rank: u32) {
        self.meta.run_id = *run_id.get_or_insert(self.meta.id);
        self.meta.rank = rank;
    }

    pub(crate) fn push(&mut self, entry: &Entry) -> Result<()> {
        if self.meta.entries == 0 {
            self.meta.min_key.clone_from(&entry.key);
        } else if self.meta.max_key >= entry.key {
            return Err(corrupt("unordered table builder input"));
        }
        let full = self.pax.as_ref().map_or_else(
            || {
                self.block.len() != 0
                    && self.block.size() + entry.encoded_size() + 15 > self.block_size
            },
            |pax| {
                !pax.entries.is_empty()
                    && (pax.entries.len() == pax.schema.stripe_rows
                        || pax.bytes + entry.encoded_size() > STRIPE_TARGET_BYTES)
            },
        );
        if full {
            self.finish_block()?;
        }
        self.meta.entries += 1;
        if self.meta.entries > u64::from(u32::MAX) {
            return Err(Error::Exhausted);
        }
        if let (Some((config, index, _)), Some(value)) = (&mut self.inverted, &entry.value) {
            index.add(self.meta.entries as u32 - 1, |visit| {
                (config.tokenizer)(value, visit)
            });
        }
        self.meta.min_seq = self.meta.min_seq.min(entry.seq);
        self.meta.max_seq = self.meta.max_seq.max(entry.seq);
        self.meta.max_key.clone_from(&entry.key);
        if self.bits_per_key > 0.0 {
            self.hashes.push(xxh3_64(&entry.key));
        }
        if let Some(pax) = &mut self.pax {
            pax.bytes += entry.encoded_size();
            pax.entries.push(entry.clone());
        } else {
            self.block.push(entry);
        }
        Ok(())
    }

    pub(crate) fn zone(&mut self, zone: Zone) {
        (self.meta.filter_min, self.meta.filter_max) = zone.bounds().unzip();
    }

    fn finish_block(&mut self) -> Result<()> {
        if let Some(pax) = &mut self.pax {
            if !pax.entries.is_empty() {
                let first = (self.meta.entries - pax.entries.len() as u64) as u32;
                pax.stripes.push(Stripe::write(
                    &mut self.writer,
                    &pax.schema,
                    &pax.entries,
                    first,
                )?);
                pax.entries.clear();
                pax.bytes = 0;
            }
            return Ok(());
        }
        let block = std::mem::take(&mut self.block);
        if block.len() == 0 {
            return Ok(());
        }
        let first_pos = (self.meta.entries - block.len() as u64) as u32;
        let key = block.last_key().to_vec();
        let handle = write_block(&mut self.writer, &block.finish())?;
        self.index.push(IndexEntry {
            key,
            handle,
            first_pos,
        });
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<TableMeta> {
        self.finish_block()?;
        if let Some(pax) = &self.pax
            && let Some(column) = pax.schema.filter_column
        {
            let mut zone = self.meta.zone();
            for stripe in &pax.stripes {
                zone.union(stripe.zones[column]);
            }
            (self.meta.filter_min, self.meta.filter_max) = zone.bounds().unzip();
        }
        let mut index = Vec::new();
        if let Some(pax) = &self.pax {
            for stripe in &pax.stripes {
                stripe.encode(&mut index);
            }
        } else {
            for entry in &self.index {
                put_bytes(&mut index, &entry.key);
                entry.handle.encode(&mut index);
            }
        }
        let index_handle = write_block(&mut self.writer, &index)?;
        let mut bloom = Bloom::new(self.hashes.len(), self.bits_per_key);
        for hash in self.hashes {
            bloom.insert_hash(hash);
        }
        let bloom_handle = write_block(&mut self.writer, &bloom.encode())?;

        let mut meta = Vec::new();
        self.meta.encode_range(&mut meta);
        let mut zone = Vec::new();
        self.meta.encode_filter(&mut zone);
        let mut properties = BTreeMap::from([
            (b"filter".as_slice(), zone),
            (
                b"entry_positions".as_slice(),
                self.index
                    .iter()
                    .flat_map(|entry| entry.first_pos.to_le_bytes())
                    .collect(),
            ),
            (
                b"bloom_bits_per_key".as_slice(),
                vec![self.bits_per_key as u8],
            ),
            (
                b"data_block_target_bytes".as_slice(),
                (self.block_size as u64).to_le_bytes().to_vec(),
            ),
        ]);
        if self.meta.run_id != self.meta.id || self.meta.rank != 0 {
            properties.insert(b"run".as_slice(), self.meta.encode_run().to_vec());
        }
        if let Some(pax) = &self.pax {
            properties.remove(b"entry_positions".as_slice());
            properties.insert(b"pax_layout".as_slice(), pax.schema.layout());
        }
        meta.extend_from_slice(&(properties.len() as u32).to_le_bytes());
        for (key, value) in properties {
            put_bytes(&mut meta, key);
            put_bytes(&mut meta, &value);
        }
        let meta_handle = write_block(&mut self.writer, &meta)?;

        let mut footer = Vec::with_capacity(FOOTER_LEN);
        index_handle.encode(&mut footer);
        bloom_handle.encode(&mut footer);
        meta_handle.encode(&mut footer);
        footer.extend_from_slice(if self.pax.is_some() {
            PAX_MAGIC_V2
        } else {
            MAGIC
        });
        footer.extend_from_slice(&crc32fast::hash(&footer).to_le_bytes());
        self.writer.write(&footer)?;
        self.meta.size = self.writer.finish()?;
        if let Some((config, builder, path)) = self.inverted {
            self.meta.inv_size = builder
                .write_with_io(
                    &path,
                    self.meta.id,
                    self.meta.entries as u32,
                    config.layout,
                    config.policy,
                    config.roaring_threshold,
                    self.bandwidth,
                    self.sync_bytes,
                )?
                .total_inv_bytes;
        }
        Ok(self.meta)
    }
}

fn write_block(writer: &mut BackgroundWriter<'_>, payload: &[u8]) -> Result<Handle> {
    write_block_parts(writer, &[payload])
}

fn write_block_parts(writer: &mut BackgroundWriter<'_>, parts: &[&[u8]]) -> Result<Handle> {
    let offset = writer.offset;
    let mut crc = crc32fast::Hasher::new();
    for part in parts {
        writer.write(part)?;
        crc.update(part);
    }
    writer.write(&crc.finalize().to_le_bytes())?;
    Ok(Handle {
        offset,
        size: writer.offset - offset,
    })
}

fn read_span(file: &File, handle: Handle) -> Result<Vec<u8>> {
    let size = usize::try_from(handle.size).map_err(|_| Error::Exhausted)?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .map_err(|_| corrupt("cannot allocate table block"))?;
    bytes.resize(size, 0);
    file.read_exact_at(&mut bytes, handle.offset)?;
    Ok(bytes)
}

fn checked_payload(bytes: &[u8], offset: u64) -> Result<&[u8]> {
    let (payload, checksum) = bytes
        .split_last_chunk::<4>()
        .ok_or_else(|| corrupt("short table block checksum"))?;
    if u32::from_le_bytes(*checksum) != crc32fast::hash(payload) {
        return Err(corrupt(format!(
            "table block checksum mismatch at byte {offset}"
        )));
    }
    Ok(payload)
}

fn read_block(file: &File, handle: Handle) -> Result<Vec<u8>> {
    let mut bytes = read_span(file, handle)?;
    let length = checked_payload(&bytes, handle.offset)?.len();
    bytes.truncate(length);
    Ok(bytes)
}

pub(crate) enum TableBloom {
    Blocked(Bloom),
    Sliced(SlicedBloom),
}

impl TableBloom {
    pub(crate) fn memory_bytes(&self) -> usize {
        match self {
            Self::Blocked(bloom) => bloom.memory_bytes(),
            Self::Sliced(bloom) => bloom.active_memory_bytes(),
        }
    }

    fn contains(&self, key: &[u8]) -> bool {
        match self {
            Self::Blocked(bloom) => bloom.contains(key),
            Self::Sliced(bloom) => bloom.contains(key),
        }
    }
}

pub(crate) struct Table {
    cache_tree: Arc<CacheTree>,
    pub(crate) meta: TableMeta,
    file: File,
    path: PathBuf,
    retired: AtomicBool,
    index: Vec<IndexEntry>,
    pub(crate) bloom: RwLock<TableBloom>,
    pub(crate) bitmap: OnceLock<DeleteBitmap>,
    pub(crate) inverted: OnceLock<IndexReader>,
    legacy_positions: OnceLock<Vec<u32>>,
    pub(crate) pax: Option<PaxTable>,
}

impl Table {
    #[cfg(test)]
    pub(crate) fn open(dir: &Path, expected: &TableMeta) -> Result<Self> {
        Self::open_with_schema(dir, expected, None, Arc::new(CacheTree::new(None, false)?))
    }

    pub(crate) fn open_with_schema(
        dir: &Path,
        expected: &TableMeta,
        schema: Option<&ColumnarSchema>,
        cache_tree: Arc<CacheTree>,
    ) -> Result<Self> {
        let path = path(dir, expected.id);
        let file = File::open(&path)?;
        let size = file.metadata()?.len();
        if size != expected.size || size <= FOOTER_LEN as u64 {
            return Err(corrupt(format!(
                "table {} size disagrees with manifest",
                expected.id
            )));
        }
        let footer_offset = size - FOOTER_LEN as u64;
        let mut bytes = [0; FOOTER_LEN];
        file.read_exact_at(&mut bytes, footer_offset)?;
        let mut footer = Decoder::new(&bytes);
        let index = Handle::decode(&mut footer)?;
        let bloom = Handle::decode(&mut footer)?;
        let meta = Handle::decode(&mut footer)?;
        let magic: &[u8; MAGIC.len()] = footer.take(MAGIC.len())?.try_into().unwrap();
        let pax_version = match magic {
            MAGIC => None,
            PAX_MAGIC_V1 => Some(PaxVersion::V1),
            PAX_MAGIC_V2 => Some(PaxVersion::V2),
            _ => return Err(corrupt("invalid table magic")),
        };
        if footer.u32()? != crc32fast::hash(&bytes[..FOOTER_LEN - 4])
            || index.end()? != bloom.offset
            || bloom.end()? != meta.offset
            || meta.end()? != footer_offset
        {
            return Err(corrupt("invalid table footer"));
        }
        let bytes = read_block(&file, meta)?;
        let mut input = Decoder::new(&bytes);
        let mut meta = TableMeta::decode_range(expected.id, size, &mut input)?;
        let mut properties = BTreeMap::new();
        for _ in 0..input.u32()? {
            let key = input.bytes()?.to_vec();
            let value = input.bytes()?.to_vec();
            if properties.insert(key, value).is_some() {
                return Err(corrupt("duplicate table property"));
            }
        }
        input.finish()?;
        if let Some(raw) = properties.get(b"filter".as_slice()) {
            let mut input = Decoder::new(raw);
            meta.decode_filter(&mut input)?;
            input.finish()?;
        }
        if let Some(raw) = properties.get(b"run".as_slice()) {
            let mut input = Decoder::new(raw);
            meta.decode_run(&mut input)?;
            input.finish()?;
        }
        meta.inv_size = expected.inv_size;
        if &meta != expected {
            return Err(corrupt(format!(
                "table {} metadata disagrees with manifest",
                expected.id
            )));
        }
        let bloom = Bloom::decode(&read_block(&file, bloom)?)?;
        let bytes = read_block(&file, index)?;
        let mut entries: Vec<IndexEntry> = Vec::new();
        let mut input = Decoder::new(&bytes);
        let mut offset = 0;
        let mut pax = None;
        if let Some(version) = pax_version {
            let schema = schema.ok_or(Error::InvalidConfig(
                "PAX SSTable requires its columnar schema",
            ))?;
            if properties.get(b"pax_layout".as_slice()) != Some(&schema.layout()) {
                return Err(Error::InvalidConfig(
                    "PAX SSTable layout disagrees with columnar schema",
                ));
            }
            let mut stripes = Vec::new();
            let mut pos = 0u32;
            while offset < index.offset {
                let stripe =
                    Stripe::decode(&mut input, schema, version, pos, &mut offset, index.offset)?;
                if entries
                    .last()
                    .map_or(stripe.min_key != meta.min_key, |last| {
                        last.key >= stripe.min_key
                    })
                {
                    return Err(corrupt("overlapping PAX stripe key ranges"));
                }
                entries.push(IndexEntry {
                    key: stripe.max_key.clone(),
                    handle: stripe.handles[0],
                    first_pos: pos,
                });
                pos = pos
                    .checked_add(stripe.rows as u32)
                    .ok_or(Error::Exhausted)?;
                stripes.push(stripe);
            }
            if u64::from(pos) != meta.entries {
                return Err(corrupt("PAX stripe counts disagree with table metadata"));
            }
            pax = Some(PaxTable {
                schema: schema.clone(),
                stripes,
                version,
            });
        }
        while offset < index.offset {
            let key = input.bytes()?.to_vec();
            let handle = Handle::decode(&mut input)?;
            if handle.offset != offset || entries.last().is_some_and(|last| last.key >= key) {
                return Err(corrupt("invalid table block index"));
            }
            offset = handle.end()?;
            entries.push(IndexEntry {
                key,
                handle,
                first_pos: 0,
            });
        }
        input.finish()?;
        if offset != index.offset
            || entries.first().is_none_or(|first| first.key < meta.min_key)
            || entries.last().is_none_or(|last| last.key != meta.max_key)
        {
            return Err(corrupt("table block index disagrees with range metadata"));
        }
        let legacy_positions = OnceLock::new();
        if pax.is_some() {
            let _ = legacy_positions.set(Vec::new());
        } else if let Some(raw) = properties.get(b"entry_positions".as_slice()) {
            let mut input = Decoder::new(raw);
            let mut last = None;
            for entry in &mut entries {
                entry.first_pos = input.u32()?;
                if last.map_or(entry.first_pos != 0, |pos| pos >= entry.first_pos)
                    || u64::from(entry.first_pos) >= meta.entries
                {
                    return Err(corrupt("invalid SSTable ordinal index"));
                }
                last = Some(entry.first_pos);
            }
            input.finish()?;
            let _ = legacy_positions.set(Vec::new());
        }
        let inverted = if expected.inv_size == 0 {
            OnceLock::new()
        } else {
            let reader = IndexReader::open(&inverted::path(dir, meta.id))?;
            if reader.table_id != meta.id
                || reader.stats.total_inv_bytes != meta.inv_size
                || u64::from(reader.docs) != meta.entries
            {
                return Err(corrupt("inverted index disagrees with table metadata"));
            }
            OnceLock::from(reader)
        };
        Ok(Self {
            cache_tree,
            meta,
            file,
            path,
            retired: AtomicBool::new(false),
            index: entries,
            bloom: RwLock::new(TableBloom::Blocked(bloom)),
            bitmap: OnceLock::new(),
            inverted,
            legacy_positions,
            pax,
        })
    }

    pub(crate) fn pax_stripe_count(&self) -> usize {
        self.pax.as_ref().map_or(0, |pax| pax.stripes.len())
    }

    pub(crate) fn block_count(&self) -> usize {
        self.index.len()
    }

    pub(crate) fn ordinal_range(&self, slot: usize) -> std::ops::Range<u32> {
        self.pos(slot, 0)..if slot + 1 < self.index.len() {
            self.pos(slot + 1, 0)
        } else {
            self.meta.entries as u32
        }
    }

    pub(crate) fn row_block_for_scan(
        &self,
        slot: usize,
        cache: Option<&BlockCache>,
        reads: &Cell<u64>,
    ) -> Result<(Arc<DataBlock>, u32)> {
        Ok((
            self.read_data(slot, cache, None, Some(reads), ReadOrigin::Query)?,
            self.pos(slot, 0),
        ))
    }

    pub(crate) fn enable_bitmap(&self) -> Result<()> {
        self.prepare_positions()?;
        let _ = self.bitmap.set(DeleteBitmap::new(self.meta.entries)?);
        Ok(())
    }

    pub(crate) fn prepare_positions(&self) -> Result<()> {
        if self.legacy_positions.get().is_none() {
            let mut pos = 0u32;
            let mut positions = Vec::with_capacity(self.index.len());
            for slot in 0..self.index.len() {
                positions.push(pos);
                pos = pos
                    .checked_add(self.block_at(slot, None)?.entries.len() as u32)
                    .ok_or(Error::Exhausted)?;
            }
            if u64::from(pos) != self.meta.entries {
                return Err(corrupt("invalid legacy SSTable entry count"));
            }
            let _ = self.legacy_positions.set(positions);
        }
        Ok(())
    }

    pub(crate) fn save_bitmap(&self) -> Result<()> {
        if let Some(bitmap) = self.bitmap.get() {
            bitmap.save(&self.path, self.meta.entries)?;
        }
        Ok(())
    }

    pub(crate) fn validate_bitmap(&self) -> Result<()> {
        self.bitmap
            .get()
            .unwrap()
            .validate_checkpoint(&self.path, self.meta.entries)
    }

    fn pos(&self, slot: usize, entry: usize) -> u32 {
        entry as u32
            + self
                .legacy_positions
                .get()
                .and_then(|positions| positions.get(slot))
                .copied()
                .unwrap_or(self.index[slot].first_pos)
    }

    fn block_at(&self, index: usize, cache: Option<&BlockCache>) -> Result<Arc<DataBlock>> {
        self.read_data(index, cache, None, None, ReadOrigin::Query)
    }

    fn cache_key(&self, offset: u64) -> BlockKey {
        (self.cache_tree.id, self.meta.id, offset)
    }

    fn record_page_read(
        &self,
        cache: Option<&BlockCache>,
        key: BlockKey,
        origin: ReadOrigin,
        bytes: u64,
        observe_uncached: bool,
    ) {
        if origin == ReadOrigin::Query {
            self.cache_tree.reads.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(cache) = cache {
            cache.record_read(Some(key), origin, bytes);
        } else if observe_uncached && let Some(cache) = &self.cache_tree.shared {
            cache.record_read(None, origin, bytes);
        }
    }

    fn read_data(
        &self,
        index: usize,
        cache: Option<&BlockCache>,
        mut stats: Option<&mut crate::LookupStats>,
        reads: Option<&Cell<u64>>,
        origin: ReadOrigin,
    ) -> Result<Arc<DataBlock>> {
        if self.pax.is_some() {
            let entries = self.pax_block(index, cache.map(|cache| (cache, origin)), |bytes| {
                if bytes == 0 {
                    if let Some(stats) = stats.as_deref_mut() {
                        stats.cache_hits += 1;
                    }
                    return;
                }
                if let Some(stats) = stats.as_deref_mut() {
                    stats.blocks_fetched += 1;
                    stats.cache_misses += 1;
                }
                if cache.is_none() && origin == ReadOrigin::Query {
                    self.cache_tree.reads.fetch_add(1, Ordering::Relaxed);
                }
                if let Some(reads) = reads {
                    reads.set(reads.get() + 1);
                    if cache.is_none()
                        && let Some(shared) = &self.cache_tree.shared
                    {
                        shared.record_read(None, origin, bytes);
                    }
                }
            })?;
            return Ok(Arc::new(DataBlock::from_sorted_entries(entries)));
        }
        let entry = &self.index[index];
        let key = self.cache_key(entry.handle.offset);
        if let Some(CachedBlock::Row(block)) = cache.and_then(|cache| cache.get(key, origin)) {
            if let Some(stats) = stats {
                stats.cache_hits += 1;
            }
            return Ok(block);
        }
        if let Some(stats) = stats {
            stats.blocks_fetched += 1;
            stats.cache_misses += 1;
        }
        if let Some(reads) = reads {
            reads.set(reads.get() + 1);
        }
        let block = DataBlock::decode(&read_block(&self.file, entry.handle)?)?;
        self.record_page_read(cache, key, origin, entry.handle.size, reads.is_some());
        let first = &block.entries.first().unwrap().key;
        if block.entries.last().unwrap().key != entry.key
            || (index == 0 && first != &self.meta.min_key)
            || (index > 0 && first <= &self.index[index - 1].key)
            || (self.legacy_positions.get().is_some_and(Vec::is_empty)
                && u64::from(entry.first_pos) + block.entries.len() as u64
                    != self
                        .index
                        .get(index + 1)
                        .map_or(self.meta.entries, |next| u64::from(next.first_pos)))
        {
            return Err(corrupt("data block disagrees with its index"));
        }
        let block = Arc::new(block);
        if let Some(cache) = cache {
            cache.insert(key, CachedBlock::Row(Arc::clone(&block)), entry.handle.size);
        }
        Ok(block)
    }

    fn index_of(&self, key: &[u8]) -> usize {
        self.index
            .partition_point(|entry| entry.key.as_slice() < key)
    }

    #[cfg(test)]
    fn get(&self, key: &[u8], cache: &BlockCache) -> Result<Option<Entry>> {
        self.lookup(key, cache, &mut crate::LookupStats::default(), None, None)
    }

    pub(crate) fn lookup(
        &self,
        key: &[u8],
        cache: &BlockCache,
        stats: &mut LookupStats,
        cursor: Option<&mut lookup::Cursor>,
        projection: Option<&LookupProjection<'_>>,
    ) -> Result<Option<Entry>> {
        if !self.meta.overlaps(key, key) {
            return Ok(None);
        }
        stats.bloom_checks += 1;
        let counters = &self.cache_tree.bloom;
        counters.probes.fetch_add(1, Ordering::Relaxed);
        if !self.bloom.read().contains(key) {
            counters.negatives.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        stats.bloom_positives += 1;
        let found = self.lookup_after_bloom(key, cache, stats, cursor, projection)?;
        if found.is_none() {
            counters.false_positives.fetch_add(1, Ordering::Relaxed);
        }
        Ok(found)
    }

    fn lookup_after_bloom(
        &self,
        key: &[u8],
        cache: &BlockCache,
        stats: &mut LookupStats,
        cursor: Option<&mut lookup::Cursor>,
        projection: Option<&LookupProjection<'_>>,
    ) -> Result<Option<Entry>> {
        if self.pax.is_some() {
            if let Some(cursor) = cursor {
                let slot =
                    lookup::gallop(&self.index, cursor.slot, |entry| entry.key.as_slice() < key);
                if slot != cursor.slot {
                    cursor.pax = None;
                    cursor.slot = slot;
                }
                return self.pax_point(slot, key, cache, stats, &mut cursor.pax, projection);
            }
            return self.pax_point(self.index_of(key), key, cache, stats, &mut None, projection);
        }
        let found = if let Some(cursor) = cursor {
            let slot = lookup::gallop(&self.index, cursor.slot, |entry| entry.key.as_slice() < key);
            if slot != cursor.slot || cursor.block.is_none() {
                cursor.block = Some(self.read_data(
                    slot,
                    Some(cache),
                    Some(stats),
                    None,
                    ReadOrigin::Query,
                )?);
                cursor.slot = slot;
                cursor.entry = 0;
            }
            let block = cursor.block.as_ref().unwrap();
            cursor.entry = lookup::gallop(&block.entries, cursor.entry, |entry| {
                entry.key.as_slice() < key
            });
            block
                .entries
                .get(cursor.entry)
                .filter(|entry| entry.key == key)
                .cloned()
        } else {
            let block = self.read_data(
                self.index_of(key),
                Some(cache),
                Some(stats),
                None,
                ReadOrigin::Query,
            )?;
            block
                .entries
                .get(block.lower_bound(key))
                .filter(|entry| entry.key == key)
                .cloned()
        };
        match (found, projection) {
            (Some(entry), Some(projection)) => projection.encode_row(entry).map(Some),
            (found, _) => Ok(found),
        }
    }

    /// Read physical keys, including tombstones and bitmap-invalidated rows:
    /// the replacement Bloom filter must never reject a stored key.
    pub(crate) fn bloom_hashes(&self) -> Result<Vec<u64>> {
        self.maintenance_cursor()
            .map(|entry| entry.map(|entry| xxh3_64(&entry.key)))
            .collect()
    }

    pub(crate) fn full_cursor(&self) -> Cursor<'_> {
        Cursor {
            table: self,
            block: None,
            index: 0,
            entry: 0,
            end: None,
            cache: None,
            reads: None,
            ordinal: 0,
            origin: ReadOrigin::Query,
        }
    }

    pub(crate) fn maintenance_cursor(&self) -> Cursor<'_> {
        Cursor {
            origin: ReadOrigin::Merge,
            ..self.full_cursor()
        }
    }

    pub(crate) fn compaction_cursor<'a>(
        &'a self,
        cache: Option<&'a BlockCache>,
    ) -> impl Iterator<Item = Result<Entry>> + 'a {
        let mut cursor = Cursor {
            cache,
            ..self.maintenance_cursor()
        };
        std::iter::from_fn(move || {
            loop {
                let next = cursor.next()?;
                if !self
                    .bitmap
                    .get()
                    .is_some_and(|bitmap| bitmap.contains(cursor.ordinal))
                {
                    return Some(next);
                }
            }
        })
    }

    pub(crate) fn scan_cursor<'a>(
        &'a self,
        cache: &'a BlockCache,
        reads: &'a Cell<u64>,
    ) -> Cursor<'a> {
        Cursor {
            cache: Some(cache),
            reads: Some(reads),
            ..self.full_cursor()
        }
    }

    pub(crate) fn cursor<'a>(
        &'a self,
        start: Option<&[u8]>,
        end: Option<&'a [u8]>,
        cache: Option<&'a BlockCache>,
    ) -> Result<Cursor<'a>> {
        let index = start.map_or(0, |start| self.index_of(start));
        let mut cursor = Cursor {
            index,
            end,
            cache,
            ..self.full_cursor()
        };
        if let Some(start) = start
            && index < self.index.len()
        {
            let block = self.block_at(index, cache)?;
            cursor.entry = block.lower_bound(start);
            cursor.block = Some(block);
            cursor.index += 1;
        }
        Ok(cursor)
    }

    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::Relaxed);
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        if self.retired.load(Ordering::Relaxed) {
            // Existing version snapshots keep the file alive. If unlink fails
            // or is lost in a crash, recovery removes the orphan.
            let _ = fs::remove_file(&self.path);
            if self.inverted.get().is_some() {
                let _ = fs::remove_file(inverted::path(self.path.parent().unwrap(), self.meta.id));
            }
            if self.bitmap.get().is_some() {
                let _ = fs::remove_file(self.path.with_extension("bmap"));
            }
        }
    }
}

pub(crate) struct Cursor<'a> {
    table: &'a Table,
    block: Option<Arc<DataBlock>>,
    index: usize,
    entry: usize,
    end: Option<&'a [u8]>,
    cache: Option<&'a BlockCache>,
    reads: Option<&'a Cell<u64>>,
    pub(crate) ordinal: u32,
    origin: ReadOrigin,
}

impl Iterator for Cursor<'_> {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(entry) = self
            .block
            .as_ref()
            .and_then(|block| block.entries.get(self.entry))
        {
            if self.end.is_some_and(|end| entry.key.as_slice() >= end) {
                return None;
            }
            self.ordinal = self.table.pos(self.index - 1, self.entry);
            self.entry += 1;
            return Some(Ok(entry.clone()));
        }
        if self.index == self.table.index.len() {
            return None;
        }
        let index = self.index;
        self.index += 1;
        match self
            .table
            .read_data(index, self.cache, None, self.reads, self.origin)
        {
            Ok(block) => {
                self.block = Some(block);
                self.entry = 0;
                self.next()
            }
            Err(error) => {
                self.index = self.table.index.len();
                Some(Err(error))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::FileExt;

    #[test]
    fn build_reopen_seek_scan_and_detect_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            data_block_bytes: 1024,
            periodic_sync_bytes: 257,
            ..EngineConfig::default()
        };
        let entries: Vec<_> = (0..200u64)
            .map(|n| Entry {
                key: format!("shared-prefix-{n:04}").into_bytes(),
                seq: n + 1,
                value: (n % 5 != 0).then(|| vec![n as u8; 13]),
                filter: None,
            })
            .collect();
        let mut builder = Builder::new(dir.path(), 1, &config, None).unwrap();
        for entry in &entries {
            builder.push(entry).unwrap();
        }
        let meta = builder.finish().unwrap();
        let table = Table::open(dir.path(), &meta).unwrap();
        let cache = BlockCache::new(16 << 10, 2);
        assert!(table.index.len() > 1);
        assert_eq!(meta.entries, 200);
        assert_eq!((meta.min_seq, meta.max_seq), (1, 200));
        for entry in &entries {
            assert_eq!(table.get(&entry.key, &cache).unwrap().as_ref(), Some(entry));
        }
        assert_eq!(table.get(b"shared-prefix-0041a", &cache).unwrap(), None);
        let range = table
            .cursor(
                Some(&entries[31].key),
                Some(&entries[164].key),
                Some(&cache),
            )
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(range, entries[31..164]);
        let file = OpenOptions::new()
            .write(true)
            .open(path(dir.path(), 1))
            .unwrap();
        file.write_all_at(&[42], 1).unwrap();
        assert!(
            table
                .cursor(None, None, None)
                .unwrap()
                .next()
                .unwrap()
                .is_err()
        );
        file.write_all_at(&[42], meta.size - 1).unwrap();
        assert!(Table::open(dir.path(), &meta).is_err());
    }
}
