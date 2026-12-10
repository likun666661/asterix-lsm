//! One immutable file: header, .pst frames, .dct blocks, FST, frame lengths,
//! footer. Frame lengths let lookups read and verify a whole posting at once.
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Cursor, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fst::{Map, MapBuilder};
use roaring::RoaringBitmap;

use super::{DictLayout, InvertedIndexStats, InvertedQuery, PostingPolicy, for_delta};
use crate::error::corrupt;
use crate::format::Decoder;
use crate::io::{BackgroundWriter, Bandwidth};
use crate::{Error, Result};

const MAGIC: &[u8; 8] = b"ASTRINV1";
const HEADER: usize = 36;
const FOOTER: usize = 8 * 8 + 2 * 4 + 4 * 3 * 8 + 4;
const BLOCK_TERMS: usize = 128;
const TAG_SINGLE: u64 = 0b00;
const TAG_PAIR: u64 = 0b01;
const TAG_FOR: u64 = 0b10;
const TAG_ROARING: u64 = 0b11;
const LIMIT_31: u32 = 1 << 31;
const MAX_OFFSET: u64 = u64::MAX >> 2;

pub(crate) fn path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:06}.inv"))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TierStats {
    pub terms: u64,
    pub postings: u64,
    /// Posting-region bytes. Includes the frame header and checksum.
    pub bytes: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexStats {
    pub pst_bytes: u64,
    pub dct_bytes: u64,
    pub fst_bytes: u64,
    pub total_inv_bytes: u64,
    /// Indexed by the two-bit tag.
    pub tiers: [TierStats; 4],
}

#[derive(Default)]
pub struct IndexBuilder {
    terms: BTreeMap<Box<str>, Vec<u32>>,
}

impl IndexBuilder {
    /// Add terms in ascending ordinal order. Repeated terms in a row are
    /// coalesced without a separate per-document deduplication map.
    pub fn add(&mut self, doc: u32, tokenize: impl FnOnce(&mut dyn FnMut(&str))) {
        tokenize(&mut |term| {
            if !term.is_empty() {
                let ids = if let Some(ids) = self.terms.get_mut(term) {
                    ids
                } else {
                    self.terms.entry(term.into()).or_default()
                };
                if ids.last() != Some(&doc) {
                    ids.push(doc);
                }
            }
        });
    }

    pub(crate) fn merge_at(&mut self, other: Self, base: u32) {
        for (term, mut ids) in other.terms {
            for id in &mut ids {
                *id += base;
            }
            self.terms.entry(term).or_default().append(&mut ids);
        }
    }

    pub fn write_to_vec(
        self,
        docs: u32,
        layout: DictLayout,
        policy: PostingPolicy,
        threshold: u32,
    ) -> Result<(Vec<u8>, IndexStats)> {
        let mut bytes = Vec::new();
        let stats = self.write_region(&mut bytes, docs, layout, policy, threshold)?;
        Ok((bytes, stats))
    }

    /// Write a self-contained ASTRINV1 region at the current sink position.
    pub fn write_region(
        self,
        mut sink: impl Write,
        docs: u32,
        layout: DictLayout,
        policy: PostingPolicy,
        threshold: u32,
    ) -> Result<IndexStats> {
        self.encode(0, docs, layout, policy, threshold, |bytes| {
            Ok(sink.write_all(bytes)?)
        })
    }

    pub fn write(
        self,
        path: &Path,
        docs: u32,
        layout: DictLayout,
        policy: PostingPolicy,
        threshold: u32,
    ) -> Result<IndexStats> {
        self.write_with_io(path, 0, docs, layout, policy, threshold, None, 0)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_with_io(
        self,
        path: &Path,
        table_id: u64,
        docs: u32,
        layout: DictLayout,
        policy: PostingPolicy,
        threshold: u32,
        limiter: Option<&Bandwidth>,
        periodic_sync: usize,
    ) -> Result<IndexStats> {
        validate_threshold(threshold)?;
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        let mut writer = BackgroundWriter::new(file, limiter, periodic_sync);
        let result = self.encode(table_id, docs, layout, policy, threshold, |bytes| {
            writer.write(bytes)
        })?;
        writer.finish()?;
        Ok(result)
    }

    fn encode(
        self,
        table_id: u64,
        docs: u32,
        layout: DictLayout,
        policy: PostingPolicy,
        threshold: u32,
        mut write: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<IndexStats> {
        validate_threshold(threshold)?;
        let mut header = MAGIC.to_vec();
        header.extend_from_slice(&[1, layout as u8, policy as u8, 0]);
        header.extend_from_slice(&threshold.to_le_bytes());
        header.extend_from_slice(&docs.to_le_bytes());
        header.extend_from_slice(&table_id.to_le_bytes());
        header.extend_from_slice(&[0; 4]);
        append_crc(&mut header);
        write(&header)?;
        let mut stats = IndexStats::default();
        let mut pst_lengths = Vec::new();
        let mut dct_lengths = Vec::new();
        let mut dct = Vec::new();
        let mut fst = MapBuilder::memory();
        let mut dictionary = DictBlock::default();
        for (term, ids) in self.terms {
            if ids.last().is_none_or(|&last| last >= docs)
                || ids.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(Error::InvalidConfig(
                    "invalid inverted index ordinal order or range",
                ));
            }
            let offset = stats.pst_bytes;
            let inline = policy != PostingPolicy::PureRoaring && docs < LIMIT_31;
            let (tag, payload) = match *ids.as_slice() {
                [one] if inline => (TAG_SINGLE, u64::from(one)),
                [first, second] if inline => {
                    (TAG_PAIR, u64::from(first) | (u64::from(second) << 31))
                }
                _ => {
                    let (tag, mut frame) = if (policy == PostingPolicy::Hybrid3Tier
                        && ids.len() as u64 <= u64::from(threshold))
                        || (policy != PostingPolicy::PureRoaring && ids.len() <= 2)
                    {
                        (TAG_FOR, for_delta::encode(&ids)?)
                    } else {
                        let mut bitmap = RoaringBitmap::from_sorted_iter(ids.iter().copied())
                            .map_err(|_| corrupt("unordered Roaring posting"))?;
                        if ids.len() > 2 {
                            bitmap.optimize();
                        }
                        let len = u32::try_from(bitmap.serialized_size())
                            .map_err(|_| Error::Exhausted)?;
                        let mut frame = Vec::with_capacity(len as usize + 8);
                        frame.extend_from_slice(&len.to_le_bytes());
                        bitmap.serialize_into(&mut frame)?;
                        (TAG_ROARING, frame)
                    };
                    append_crc(&mut frame);
                    put_varint(&mut pst_lengths, frame.len() as u64);
                    write(&frame)?;
                    stats.pst_bytes += frame.len() as u64;
                    stats.tiers[tag as usize].bytes += frame.len() as u64;
                    (tag, offset)
                }
            };
            if payload > MAX_OFFSET {
                return Err(Error::Exhausted);
            }
            let tier = &mut stats.tiers[tag as usize];
            tier.terms += 1;
            tier.postings += ids.len() as u64;
            let descriptor = (payload << 2) | tag;
            match layout {
                DictLayout::DirectFst => {
                    fst.insert(term.as_bytes(), descriptor).map_err(fst_error)?
                }
                DictLayout::BlockFst => {
                    if dictionary.count == 0 {
                        fst.insert(term.as_bytes(), dct.len() as u64)
                            .map_err(fst_error)?;
                    }
                    dictionary.push(term.as_bytes(), descriptor);
                    if dictionary.count == BLOCK_TERMS {
                        dictionary.flush(&mut dct, &mut dct_lengths);
                    }
                }
            }
        }
        dictionary.flush(&mut dct, &mut dct_lengths);
        let fst = fst.into_inner().map_err(fst_error)?;
        stats.dct_bytes = dct.len() as u64;
        stats.fst_bytes = fst.len() as u64;
        let mut lengths = pst_lengths;
        lengths.extend(dct_lengths);
        let mut footer = Vec::with_capacity(FOOTER);
        let mut section_at = HEADER as u64;
        for len in [
            stats.pst_bytes,
            stats.dct_bytes,
            stats.fst_bytes,
            lengths.len() as u64,
        ] {
            footer.extend_from_slice(&section_at.to_le_bytes());
            footer.extend_from_slice(&len.to_le_bytes());
            section_at = section_at.checked_add(len).ok_or(Error::Exhausted)?;
        }
        for bytes in [&fst, &lengths] {
            footer.extend_from_slice(&crc32fast::hash(bytes).to_le_bytes());
        }
        for tier in &stats.tiers {
            for value in [tier.terms, tier.postings, tier.bytes] {
                footer.extend_from_slice(&value.to_le_bytes());
            }
        }
        append_crc(&mut footer);
        for bytes in [&dct, &fst, &lengths, &footer] {
            write(bytes)?;
        }
        stats.total_inv_bytes = section_at + FOOTER as u64;
        Ok(stats)
    }
}

fn validate_threshold(threshold: u32) -> Result<()> {
    if threshold < 3 {
        return Err(Error::InvalidConfig(
            "inverted index threshold must be at least 3",
        ));
    }
    Ok(())
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn varint(input: &mut Decoder<'_>) -> Result<u64> {
    let mut out = 0;
    for shift in (0..64).step_by(7) {
        let byte = input.u8()?;
        if shift == 63 && byte > 1 {
            break;
        }
        out |= u64::from(byte & 0x7f) << shift;
        if byte < 128 {
            return Ok(out);
        }
    }
    Err(corrupt("inverted index variable-length integer overflow"))
}

fn append_crc(bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(&crc32fast::hash(bytes).to_le_bytes());
}

fn checked(bytes: &[u8]) -> Result<&[u8]> {
    let (body, crc) = bytes
        .split_last_chunk::<4>()
        .ok_or_else(|| corrupt("short inverted index frame"))?;
    if crc32fast::hash(body) != u32::from_le_bytes(*crc) {
        return Err(corrupt("inverted index checksum mismatch"));
    }
    Ok(body)
}

fn fst_error(error: fst::Error) -> Error {
    corrupt(format!("invalid inverted index FST: {error}"))
}

#[derive(Default)]
struct DictBlock {
    count: usize,
    last: Vec<u8>,
    bytes: Vec<u8>,
}

impl DictBlock {
    fn push(&mut self, term: &[u8], descriptor: u64) {
        let shared = self
            .last
            .iter()
            .zip(term)
            .take_while(|(a, b)| a == b)
            .count();
        put_varint(&mut self.bytes, shared as u64);
        put_varint(&mut self.bytes, (term.len() - shared) as u64);
        self.bytes.extend_from_slice(&term[shared..]);
        put_varint(&mut self.bytes, descriptor);
        self.last.clear();
        self.last.extend_from_slice(term);
        self.count += 1;
    }

    fn flush(&mut self, out: &mut Vec<u8>, lengths: &mut Vec<u8>) {
        if self.count != 0 {
            let start = out.len();
            out.push(self.count as u8);
            out.extend_from_slice(&self.bytes);
            out.extend_from_slice(&crc32fast::hash(&out[start..]).to_le_bytes());
            put_varint(lengths, (out.len() - start) as u64);
            self.count = 0;
            self.bytes.clear();
            self.last.clear();
        }
    }
}

struct DictEntries<'a> {
    input: Decoder<'a>,
    key: Vec<u8>,
    remaining: usize,
}

impl<'a> DictEntries<'a> {
    fn new(bytes: &'a [u8]) -> Result<Self> {
        let mut input = Decoder::new(checked(bytes)?);
        let remaining = usize::from(input.u8()?);
        if !(1..=BLOCK_TERMS).contains(&remaining) {
            return Err(corrupt("invalid inverted dictionary block length"));
        }
        Ok(Self {
            input,
            key: Vec::new(),
            remaining,
        })
    }

    fn next(&mut self) -> Result<Option<(&[u8], u64)>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let prefix = usize::try_from(varint(&mut self.input)?).map_err(|_| Error::Exhausted)?;
        let suffix = usize::try_from(varint(&mut self.input)?).map_err(|_| Error::Exhausted)?;
        if prefix > self.key.len() || suffix == 0 {
            return Err(corrupt("invalid inverted dictionary prefix or suffix"));
        }
        let tail = self.input.take(suffix)?;
        if self
            .key
            .get(prefix)
            .is_some_and(|&previous| previous >= tail[0])
        {
            return Err(corrupt("unordered inverted dictionary block"));
        }
        self.key.truncate(prefix);
        self.key.extend_from_slice(tail);
        let descriptor = varint(&mut self.input)?;
        self.remaining -= 1;
        if self.remaining == 0 && !self.input.remaining().is_empty() {
            return Err(corrupt("trailing inverted dictionary block bytes"));
        }
        Ok(Some((&self.key, descriptor)))
    }
}

fn term_str(term: &[u8]) -> Result<&str> {
    std::str::from_utf8(term).map_err(|_| corrupt("invalid inverted dictionary UTF-8"))
}

/// Positioned reads from a local file or an immutable object.
#[derive(Clone)]
pub enum InvSource {
    File(Arc<File>),
    Blob {
        store: Arc<dyn crate::schemaless::BlobStore>,
        key: String,
    },
}

impl InvSource {
    pub(crate) fn read_range(&self, offset: u64, len: u64) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let len = usize::try_from(len).map_err(|_| Error::Exhausted)?;
        match self {
            Self::File(file) => {
                let mut bytes = Vec::new();
                bytes.try_reserve_exact(len).map_err(|_| Error::Exhausted)?;
                bytes.resize(len, 0);
                file.read_exact_at(&mut bytes, offset)?;
                Ok(bytes)
            }
            Self::Blob { store, key } => {
                let bytes = store.get_range(key, offset, len)?;
                if bytes.len() != len {
                    return Err(corrupt("incorrect inverted index blob range length"));
                }
                Ok(bytes)
            }
        }
    }
}

pub struct IndexReader {
    source: InvSource,
    base_offset: u64,
    fst: Map<Vec<u8>>,
    pst: Vec<u64>,
    dct: Vec<u64>,
    pub layout: DictLayout,
    pub policy: PostingPolicy,
    pub roaring_threshold: u32,
    pub docs: u32,
    pub(crate) table_id: u64,
    pub stats: IndexStats,
}

impl IndexReader {
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        let size = file.metadata()?.len();
        Self::open_region(InvSource::File(Arc::new(file)), 0, size)
    }

    pub fn open_region(source: InvSource, base_offset: u64, byte_len: u64) -> Result<Self> {
        let size = byte_len;
        let end = base_offset.checked_add(size).ok_or(Error::Exhausted)?;
        if let InvSource::File(file) = &source
            && end > file.metadata()?.len()
        {
            return Err(corrupt("inverted index region exceeds file"));
        }
        let read = |offset, len| source.read_range(base_offset + offset, len);
        let footer_at = size
            .checked_sub(FOOTER as u64)
            .filter(|&at| at >= HEADER as u64)
            .ok_or_else(|| corrupt("short inverted index"))?;
        let header = read(0, HEADER as u64)?;
        let mut input = Decoder::new(checked(&header)?);
        if input.take(8)? != MAGIC || input.u8()? != 1 {
            return Err(corrupt("invalid inverted index magic or version"));
        }
        let layout = match input.u8()? {
            0 => DictLayout::DirectFst,
            1 => DictLayout::BlockFst,
            _ => return Err(corrupt("invalid inverted index layout")),
        };
        let policy = match input.u8()? {
            0 => PostingPolicy::Hybrid3Tier,
            1 => PostingPolicy::InlineRoaring,
            2 => PostingPolicy::PureRoaring,
            _ => return Err(corrupt("invalid inverted index posting policy")),
        };
        if input.u8()? != 0 {
            return Err(corrupt("invalid inverted index flags"));
        }
        let roaring_threshold = input.u32()?;
        let docs = input.u32()?;
        let table_id = input.u64()?;
        if roaring_threshold < 3 || input.remaining() != [0; 4] {
            return Err(corrupt("invalid inverted index header"));
        }
        let footer = read(footer_at, FOOTER as u64)?;
        let mut input = Decoder::new(checked(&footer)?);
        let mut read_section = |previous_end: u64| {
            let offset = input.u64()?;
            let len = input.u64()?;
            if offset != previous_end {
                return Err(corrupt("noncontiguous inverted index sections"));
            }
            let end = offset
                .checked_add(len)
                .ok_or_else(|| corrupt("inverted index section overflow"))?;
            Ok((len, end))
        };
        let (pst_bytes, dct_at) = read_section(HEADER as u64)?;
        let (dct_bytes, fst_at) = read_section(dct_at)?;
        let (fst_bytes, lengths_at) = read_section(fst_at)?;
        let (lengths_size, end) = read_section(lengths_at)?;
        let mut stats = IndexStats {
            pst_bytes,
            dct_bytes,
            fst_bytes,
            total_inv_bytes: size,
            ..IndexStats::default()
        };
        let fst_crc = input.u32()?;
        let lengths_crc = input.u32()?;
        for tier in &mut stats.tiers {
            *tier = TierStats {
                terms: input.u64()?,
                postings: input.u64()?,
                bytes: input.u64()?,
            };
        }
        input.finish()?;
        if end != footer_at
            || (layout == DictLayout::DirectFst && stats.dct_bytes != 0)
            || stats.tiers[2].bytes.checked_add(stats.tiers[3].bytes) != Some(stats.pst_bytes)
        {
            return Err(corrupt("invalid inverted index sections"));
        }
        let fst = read(fst_at, stats.fst_bytes)?;
        let lengths = read(lengths_at, lengths_size)?;
        if crc32fast::hash(&fst) != fst_crc || crc32fast::hash(&lengths) != lengths_crc {
            return Err(corrupt(
                "inverted index dictionary or lengths checksum mismatch",
            ));
        }
        let fst = Map::new(fst).map_err(fst_error)?;
        let mut input = Decoder::new(&lengths);
        let pst = offsets(&mut input, stats.pst_bytes)?;
        let dct = offsets(&mut input, stats.dct_bytes)?;
        input.finish()?;
        let terms = stats
            .tiers
            .iter()
            .try_fold(0u64, |sum, tier| sum.checked_add(tier.terms));
        if stats.tiers[2].terms.checked_add(stats.tiers[3].terms) != Some(pst.len() as u64 - 1)
            || match layout {
                DictLayout::DirectFst => terms != Some(fst.len() as u64),
                DictLayout::BlockFst => {
                    terms.map(|n| n.div_ceil(BLOCK_TERMS as u64)) != Some(fst.len() as u64)
                        || fst.len() != dct.len() - 1
                }
            }
        {
            return Err(corrupt("inverted index term and frame counts disagree"));
        }
        Ok(Self {
            source,
            base_offset,
            fst,
            pst,
            dct,
            layout,
            policy,
            roaring_threshold,
            docs,
            table_id,
            stats,
        })
    }

    pub fn descriptor(&self, term: &str, stats: &mut InvertedIndexStats) -> Result<Option<u64>> {
        if self.layout == DictLayout::DirectFst {
            return Ok(self.fst.get(term));
        }
        let Some(offset) = predecessor(&self.fst, term.as_bytes()) else {
            return Ok(None);
        };
        let bytes = self.dict_block(offset)?;
        stats.dict_bytes_read += bytes.len() as u64;
        let mut block = DictEntries::new(&bytes)?;
        while let Some((key, value)) = block.next()? {
            match key.cmp(term.as_bytes()) {
                std::cmp::Ordering::Less => (),
                std::cmp::Ordering::Equal => return Ok(Some(value)),
                std::cmp::Ordering::Greater => break,
            }
        }
        Ok(None)
    }

    fn dict_block(&self, offset: u64) -> Result<Vec<u8>> {
        let (offset, len) = frame(&self.dct, offset)?;
        self.source.read_range(
            self.base_offset + HEADER as u64 + self.stats.pst_bytes + offset,
            len,
        )
    }

    /// Visit exact term descriptors in byte order.
    pub fn visit_terms(&self, mut visit: impl FnMut(&str, u64)) -> Result<()> {
        use fst::Streamer;
        if self.layout == DictLayout::DirectFst {
            let mut stream = self.fst.stream();
            while let Some((term, descriptor)) = stream.next() {
                visit(term_str(term)?, descriptor);
            }
        } else {
            for &offset in &self.dct[..self.dct.len() - 1] {
                let bytes = self.dict_block(offset)?;
                let mut block = DictEntries::new(&bytes)?;
                while let Some((term, descriptor)) = block.next()? {
                    visit(term_str(term)?, descriptor);
                }
            }
        }
        Ok(())
    }

    fn posting(&self, term: &str, stats: &mut InvertedIndexStats) -> Result<Documents> {
        let Some(descriptor) = self.descriptor(term, stats)? else {
            return Ok(Documents::Empty);
        };
        self.posting_at(descriptor, stats)
    }

    fn posting_at(&self, descriptor: u64, stats: &mut InvertedIndexStats) -> Result<Documents> {
        let payload = descriptor >> 2;
        let tag = descriptor & 3;
        if tag < TAG_FOR {
            let (first, second) = if tag == TAG_SINGLE {
                let one = u32::try_from(payload).map_err(|_| corrupt("invalid inline ordinal"))?;
                (one, None)
            } else {
                let low = (payload & u64::from(LIMIT_31 - 1)) as u32;
                let high = (payload >> 31) as u32;
                if low >= high {
                    return Err(corrupt("unordered inline pair"));
                }
                (low, Some(high))
            };
            if second.unwrap_or(first) >= self.docs {
                return Err(corrupt("inline ordinal out of range"));
            }
            stats.inline_hits += 1;
            return Ok(Documents::Inline(first, second));
        }
        let (offset, len) = frame(&self.pst, payload)?;
        let mut bytes = self
            .source
            .read_range(self.base_offset + HEADER as u64 + offset, len)?;
        stats.pst_bytes_read += len;
        let body = checked(&bytes)?;
        if tag == TAG_FOR {
            let posting = for_delta::Posting::parse(body)?;
            if posting.last().is_none_or(|last| last >= self.docs) {
                return Err(corrupt("FOR-Delta ordinal out of range"));
            }
            let count = posting.len;
            bytes.truncate(body.len());
            stats.for_delta_hits += 1;
            Ok(Documents::For(bytes, count))
        } else {
            let mut input = Decoder::new(body);
            let len = input.u32()? as usize;
            let mut cursor = Cursor::new(input.take(len)?);
            input.finish()?;
            let bitmap = RoaringBitmap::deserialize_from(&mut cursor)?;
            if cursor.position() != len as u64 || bitmap.max().is_none_or(|last| last >= self.docs)
            {
                return Err(corrupt("invalid Roaring posting length or ordinal"));
            }
            stats.roaring_hits += 1;
            Ok(Documents::Roaring(bitmap))
        }
    }

    pub fn query(
        &self,
        query: &InvertedQuery,
        stats: &mut InvertedIndexStats,
    ) -> Result<RoaringBitmap> {
        match query {
            InvertedQuery::Term(term) => self.posting(term, stats)?.into_bitmap(),
            InvertedQuery::All(terms) => {
                let mut descriptors = Vec::with_capacity(terms.len());
                for term in terms {
                    let Some(descriptor) = self.descriptor(term, stats)? else {
                        return Ok(RoaringBitmap::new());
                    };
                    descriptors.push(descriptor);
                }
                let mut lists = descriptors
                    .into_iter()
                    .map(|descriptor| self.posting_at(descriptor, stats))
                    .collect::<Result<Vec<_>>>()?;
                lists.sort_by_key(Documents::len);
                let mut lists = lists.into_iter();
                let Some(first) = lists.next() else {
                    return Ok(RoaringBitmap::new());
                };
                let mut result = match (first, lists.next()) {
                    (Documents::For(left, _), Some(Documents::For(right, _))) => {
                        for_delta::intersect_for_delta(&left, &right)?
                    }
                    (Documents::For(bytes, _), Some(Documents::Roaring(roaring))) => {
                        for_delta::intersect_for_with_roaring(&bytes, &roaring)?
                    }
                    (first, Some(second)) => second.intersect(first.into_bitmap()?)?,
                    (first, None) => first.into_bitmap()?,
                };
                for list in lists {
                    if result.is_empty() {
                        break;
                    }
                    result = list.intersect(result)?;
                }
                Ok(result)
            }
            InvertedQuery::Any(terms) => {
                let mut out = RoaringBitmap::new();
                for term in terms {
                    out |= self.posting(term, stats)?.into_bitmap()?;
                }
                Ok(out)
            }
            InvertedQuery::And(queries) | InvertedQuery::Or(queries) => {
                let mut children = queries.iter();
                let Some(first) = children.next() else {
                    return Ok(RoaringBitmap::new());
                };
                let mut out = self.query(first, stats)?;
                for query_part in children {
                    if matches!(query, InvertedQuery::And(_)) {
                        if out.is_empty() {
                            break;
                        }
                        out &= self.query(query_part, stats)?;
                    } else {
                        out |= self.query(query_part, stats)?;
                    }
                }
                Ok(out)
            }
        }
    }
}

enum Documents {
    Empty,
    Inline(u32, Option<u32>),
    For(Vec<u8>, u32),
    Roaring(RoaringBitmap),
}

impl Documents {
    fn len(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Inline(_, second) => 1 + u64::from(second.is_some()),
            Self::For(_, len) => u64::from(*len),
            Self::Roaring(bitmap) => bitmap.len(),
        }
    }

    fn into_bitmap(self) -> Result<RoaringBitmap> {
        Ok(match self {
            Self::Empty => RoaringBitmap::new(),
            Self::Inline(first, second) => std::iter::once(first).chain(second).collect(),
            Self::For(bytes, _) => {
                let mut out = RoaringBitmap::new();
                for_delta::Posting::parse(&bytes)?.visit(|doc| {
                    let _ = out.try_push(doc);
                })?;
                out
            }
            Self::Roaring(bitmap) => bitmap,
        })
    }

    fn intersect(self, mut rhs: RoaringBitmap) -> Result<RoaringBitmap> {
        match self {
            Self::For(bytes, _) => for_delta::intersect_for_with_roaring(&bytes, &rhs),
            Self::Inline(first, second) => Ok(std::iter::once(first)
                .chain(second)
                .filter(|&doc| rhs.contains(doc))
                .collect()),
            other => {
                rhs &= other.into_bitmap()?;
                Ok(rhs)
            }
        }
    }
}

fn offsets(input: &mut Decoder<'_>, size: u64) -> Result<Vec<u64>> {
    let mut positions = vec![0];
    let mut pos = 0u64;
    while pos < size {
        let len = varint(input)?;
        pos = pos
            .checked_add(len)
            .filter(|&next| len > 4 && next <= size)
            .ok_or_else(|| corrupt("invalid inverted index frame length"))?;
        positions.push(pos);
    }
    Ok(positions)
}

fn frame(positions: &[u64], offset: u64) -> Result<(u64, u64)> {
    let slot = positions
        .binary_search(&offset)
        .map_err(|_| corrupt("inverted index descriptor is not a frame start"))?;
    let next = positions
        .get(slot + 1)
        .ok_or_else(|| corrupt("inverted index offset past section"))?;
    Ok((offset, next - offset))
}

/// Follow the exact prefix, remembering the greatest available smaller branch.
/// Once the input is exhausted or absent, finish that branch lexicographically.
fn predecessor(map: &Map<Vec<u8>>, key: &[u8]) -> Option<u64> {
    if map.is_empty() {
        return None;
    }
    let fst = map.as_fst();
    let mut node = fst.root();
    let mut output = 0;
    let mut less = None;
    for &byte in key {
        if node.is_final() {
            less = Some((None, output + node.final_output().value()));
        }
        let mut lo = 0;
        let mut hi = node.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            if node.transition(mid).inp < byte {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo > 0 {
            let edge = node.transition(lo - 1);
            less = Some((Some(edge.addr), output + edge.out.value()));
        }
        if lo == node.len() || node.transition(lo).inp != byte {
            return finish_predecessor(fst, less);
        }
        let edge = node.transition(lo);
        output += edge.out.value();
        node = fst.node(edge.addr);
    }
    if node.is_final() {
        Some(output + node.final_output().value())
    } else {
        finish_predecessor(fst, less)
    }
}

fn finish_predecessor(
    fst: &fst::raw::Fst<Vec<u8>>,
    less: Option<(Option<fst::raw::CompiledAddr>, u64)>,
) -> Option<u64> {
    let (address, mut output) = less?;
    if let Some(address) = address {
        let mut node = fst.node(address);
        while !node.is_empty() {
            let edge = node.transition(node.len() - 1);
            output += edge.out.value();
            node = fst.node(edge.addr);
        }
        output += node.final_output().value();
    }
    Some(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hybrid_inverted_index_all_three_tiers_and_both_fst_layouts() {
        let root = tempfile::tempdir().unwrap();
        for layout in [DictLayout::DirectFst, DictLayout::BlockFst] {
            for policy in [
                PostingPolicy::Hybrid3Tier,
                PostingPolicy::InlineRoaring,
                PostingPolicy::PureRoaring,
            ] {
                let file = root.path().join(format!("{layout:?}-{policy:?}.inv"));
                let mut builder = IndexBuilder::default();
                for doc in 0..260 {
                    builder.add(doc, |emit| {
                        emit("dense");
                        if doc == 7 {
                            emit("single");
                            emit("single");
                        }
                        if [12, 185].contains(&doc) {
                            emit("pair");
                        }
                        if doc % 7 == 0 {
                            emit("medium");
                        }
                        emit(&format!("z{doc:03}"));
                    });
                }
                let written = builder.write(&file, 260, layout, policy, 64).unwrap();
                let reader = IndexReader::open(&file).unwrap();
                assert_eq!(written, reader.stats);
                let mut stats = InvertedIndexStats::default();
                for (term, docs, tag) in [
                    ("single", vec![7], TAG_SINGLE),
                    ("pair", vec![12, 185], TAG_PAIR),
                    ("medium", (0..260).step_by(7).collect(), TAG_FOR),
                    ("dense", (0..260).collect(), TAG_ROARING),
                ] {
                    let expected = match policy {
                        PostingPolicy::PureRoaring => TAG_ROARING,
                        PostingPolicy::InlineRoaring if tag == TAG_FOR => TAG_ROARING,
                        _ => tag,
                    };
                    let descriptor = reader.descriptor(term, &mut stats).unwrap().unwrap();
                    assert_eq!(descriptor & 3, expected);
                    let before = stats.pst_bytes_read;
                    let result = reader
                        .query(&InvertedQuery::Term(term.into()), &mut stats)
                        .unwrap();
                    assert_eq!(result.iter().collect::<Vec<_>>(), docs);
                    if expected < TAG_FOR {
                        let payload = if expected == TAG_SINGLE {
                            7
                        } else {
                            12 | 185 << 31
                        };
                        assert_eq!(descriptor, payload << 2 | expected);
                        assert_eq!(stats.pst_bytes_read, before);
                    } else {
                        assert!(stats.pst_bytes_read > before);
                    }
                }
                for doc in 0..260 {
                    let term = format!("z{doc:03}");
                    assert_eq!(
                        reader
                            .query(&InvertedQuery::Term(term), &mut stats)
                            .unwrap()
                            .min(),
                        Some(doc)
                    );
                }
                for miss in ["", "aa", "medi", "mediums", "z012X", "z800", "zz"] {
                    assert_eq!(reader.descriptor(miss, &mut stats).unwrap(), None, "{miss}");
                }
                let result = reader
                    .query(
                        &InvertedQuery::All(vec!["dense".into(), "medium".into(), "pair".into()]),
                        &mut stats,
                    )
                    .unwrap();
                assert!(result.is_empty());
                let handle = OpenOptions::new().write(true).open(&file).unwrap();
                let corrupt_byte = |offset| {
                    let mut byte = [0];
                    File::open(&file)
                        .unwrap()
                        .read_exact_at(&mut byte, offset)
                        .unwrap();
                    byte[0] ^= 1;
                    handle.write_all_at(&byte, offset).unwrap();
                };
                corrupt_byte(HEADER as u64);
                let error = reader
                    .query(&InvertedQuery::Term("dense".into()), &mut stats)
                    .unwrap_err();
                assert!(
                    matches!(error, Error::Corruption(message) if message.contains("checksum"))
                );
                corrupt_byte(HEADER as u64);
                if layout == DictLayout::BlockFst {
                    corrupt_byte(HEADER as u64 + written.pst_bytes);
                    assert!(matches!(
                        reader.descriptor("dense", &mut stats),
                        Err(Error::Corruption(_))
                    ));
                    corrupt_byte(HEADER as u64 + written.pst_bytes);
                }
                corrupt_byte(written.total_inv_bytes - 1);
                assert!(matches!(
                    IndexReader::open(&file),
                    Err(Error::Corruption(_))
                ));
            }
        }
        let file = root.path().join("wide.inv");
        let mut builder = IndexBuilder::default();
        builder.add(LIMIT_31 - 1, |emit| emit("wide"));
        builder.add(LIMIT_31, |emit| emit("wide"));
        builder
            .write(
                &file,
                LIMIT_31 + 1,
                DictLayout::DirectFst,
                PostingPolicy::InlineRoaring,
                3,
            )
            .unwrap();
        let reader = IndexReader::open(&file).unwrap();
        let mut stats = InvertedIndexStats::default();
        assert_eq!(
            reader.descriptor("wide", &mut stats).unwrap().unwrap() & 3,
            TAG_FOR
        );
        assert_eq!(
            reader
                .query(&InvertedQuery::Term("wide".into()), &mut stats)
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [LIMIT_31 - 1, LIMIT_31]
        );
    }
}
