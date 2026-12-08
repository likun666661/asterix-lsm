//! ASTRSC02 Shared Data. Bucket offsets identify independently cached LZ4
//! pages. Fixed-width directory entries point into a path dictionary and
//! contiguous typed streams in the uncompressed page.

use std::cmp::Ordering;
use std::ops::Range;

use xxhash_rust::xxh3::xxh3_64;

use super::codec::{self, Encoding, Values};
use super::schema::StepRef;
use super::shred::PathColumn;
use super::wire::{Input, put_bytes, put_path, put_u32, put_var};
use super::{Column, JsonValue, PathStep, VariantTag, json::MAX_DEPTH};
use crate::{Error, Result, error::corrupt};

pub const SHARED_BUCKETS: usize = 64;
pub(crate) const MAX_BUCKET_RAW: usize = 256 << 20;
const ENTRY_SIZE: usize = 29;
const DUPLICATES: u8 = 255;

fn tag(kind: Option<VariantTag>) -> u8 {
    kind.map_or(DUPLICATES, |kind| kind as u8)
}

fn canonical(path: &[PathStep]) -> Vec<u8> {
    let mut bytes = Vec::new();
    put_path(&mut bytes, path.len(), path.iter().map(StepRef::from));
    bytes
}

fn bucket_id(hash: u64) -> usize {
    (hash % SHARED_BUCKETS as u64) as usize
}

pub(crate) struct EncodedBucket {
    pub bytes: Vec<u8>,
    pub raw_size: usize,
    pub distinct_paths: usize,
}

pub(crate) fn encode(columns: Vec<PathColumn>) -> Result<Vec<Option<EncodedBucket>>> {
    if columns.is_empty() {
        return Ok(Vec::new());
    }
    let mut buckets: [_; SHARED_BUCKETS] = std::array::from_fn(|_| Vec::new());
    for column in columns {
        let path = canonical(&column.path);
        let hash = xxh3_64(&path);
        buckets[bucket_id(hash)].push((hash, path, column));
    }
    buckets
        .into_iter()
        .map(|bucket| {
            if bucket.is_empty() {
                Ok(None)
            } else {
                encode_bucket(bucket).map(Some)
            }
        })
        .collect()
}

fn encode_bucket(mut columns: Vec<(u64, Vec<u8>, PathColumn)>) -> Result<EncodedBucket> {
    columns.sort_unstable_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| tag(a.2.kind).cmp(&tag(b.2.kind)))
    });
    let mut dictionary = Vec::new();
    let mut ends = Vec::new();
    let mut directory = Vec::new();
    let mut streams = Vec::new();
    let mut previous: Option<&[u8]> = None;
    for (hash, path, descriptor) in &columns {
        if previous != Some(path) {
            dictionary.extend_from_slice(path);
            ends.push(dictionary.len());
            previous = Some(path);
        }
        let column = &descriptor.column;
        if column.values.len() > codec::MAX_ENTRIES {
            return Err(Error::RecordTooLarge(codec::MAX_ENTRIES));
        }
        let start = streams.len();
        let mut values = Vec::new();
        let encoding = codec::encode_values(&mut values, &column.values, descriptor.kind);
        streams.push(encoding as u8);
        streams.extend_from_slice(&[0; 4]);
        let mut last = 0;
        let rows = &column.rows;
        for (index, &(row, start)) in rows.iter().enumerate() {
            let end = rows
                .get(index + 1)
                .map_or(column.values.len(), |&(_, end)| end);
            for at in start..end {
                put_var(&mut streams, (row - last) as u64);
                for &coord in column.coords(at) {
                    put_var(&mut streams, u64::from(coord));
                }
                last = row;
            }
        }
        let position_bytes =
            u32::try_from(streams.len() - start - 5).map_err(|_| Error::Exhausted)?;
        streams[start + 1..start + 5].copy_from_slice(&position_bytes.to_le_bytes());
        streams.extend_from_slice(&values);
        directory.push((*hash, ends.len() - 1, descriptor, start..streams.len()));
    }
    let dict_start = 4 + ends.len() * 4 + directory.len() * ENTRY_SIZE;
    let streams_start = dict_start + dictionary.len();
    let raw_size = streams_start + streams.len();
    if raw_size > MAX_BUCKET_RAW {
        return Err(Error::RecordTooLarge(MAX_BUCKET_RAW));
    }
    let mut raw = Vec::with_capacity(raw_size);
    put_u32(&mut raw, directory.len())?;
    for end in &ends {
        put_u32(&mut raw, dict_start + end)?;
    }
    for (hash, id, descriptor, stream) in directory {
        raw.extend_from_slice(&hash.to_le_bytes());
        put_u32(&mut raw, id)?;
        raw.push(tag(descriptor.kind));
        put_u32(&mut raw, descriptor.column.rows.len())?;
        put_u32(&mut raw, descriptor.column.values.len())?;
        put_u32(&mut raw, streams_start + stream.start)?;
        put_u32(&mut raw, stream.len())?;
    }
    raw.extend_from_slice(&dictionary);
    raw.extend_from_slice(&streams);
    let mut bytes = lz4_flex::block::compress(&raw);
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    Ok(EncodedBucket {
        bytes,
        raw_size,
        distinct_paths: ends.len(),
    })
}

pub(crate) struct SharedBucket {
    raw: Vec<u8>,
    paths: usize,
    stream_count: usize,
    dir_start: usize,
    dict_start: usize,
    streams_start: usize,
    rows: usize,
    id: usize,
}

pub(crate) struct Stream {
    hash: u64,
    path_id: usize,
    pub kind: Option<VariantTag>,
    pub present_rows: usize,
    entries: usize,
    range: Range<usize>,
}

impl SharedBucket {
    pub fn decode(
        bytes: &[u8],
        raw_size: usize,
        paths: usize,
        rows: usize,
        id: usize,
    ) -> Result<Self> {
        let (body, crc) = bytes
            .split_last_chunk::<4>()
            .ok_or_else(|| corrupt("short AMAX Shared Data bucket"))?;
        if crc32fast::hash(body).to_le_bytes() != *crc {
            return Err(corrupt("AMAX Shared Data CRC"));
        }
        let raw = lz4_flex::block::decompress(body, raw_size)
            .map_err(|_| corrupt("AMAX Shared Data LZ4"))?;
        if raw.len() != raw_size || paths == 0 || paths > raw.len() / 4 {
            return Err(corrupt("AMAX Shared Data size"));
        }
        let stream_count = Input(&raw).u32()?;
        let dir_start = 4 + paths * 4;
        if stream_count < paths || stream_count > raw.len() / ENTRY_SIZE {
            return Err(corrupt("AMAX Shared Data stream count"));
        }
        let dict_start = dir_start + stream_count * ENTRY_SIZE;
        let streams_start = Input(&raw[dir_start - 4..]).u32()?;
        if !(dict_start..raw.len()).contains(&streams_start) {
            return Err(corrupt("AMAX Shared Data dictionary"));
        }
        Ok(Self {
            raw,
            paths,
            stream_count,
            dir_start,
            dict_start,
            streams_start,
            rows,
            id,
        })
    }

    pub fn memory_size(&self) -> usize {
        size_of::<Self>() + self.raw.capacity()
    }

    fn path_bytes(&self, id: usize) -> Result<&[u8]> {
        if id >= self.paths {
            return Err(corrupt("AMAX Shared Data path id"));
        }
        let start = if id == 0 {
            self.dict_start
        } else {
            Input(&self.raw[id * 4..]).u32()?
        };
        let end = Input(&self.raw[(id + 1) * 4..]).u32()?;
        if start < self.dict_start || start >= end || end > self.streams_start {
            return Err(corrupt("AMAX Shared Data path bounds"));
        }
        Ok(&self.raw[start..end])
    }

    pub fn path(&self, stream: &Stream) -> Result<Vec<PathStep>> {
        let bytes = self.path_bytes(stream.path_id)?;
        if xxh3_64(bytes) != stream.hash {
            return Err(corrupt("AMAX Shared Data path hash"));
        }
        let mut input = Input(bytes);
        let path = input.path()?;
        input.finish()?;
        Ok(path)
    }

    fn entry(&self, index: usize) -> Result<Stream> {
        let mut input = Input(&self.raw[self.dir_start + index * ENTRY_SIZE..]);
        let hash = input.u64()?;
        let path_id = input.u32()?;
        let kind = match input.byte()? {
            DUPLICATES => None,
            kind => Some(VariantTag::decode(kind)?),
        };
        let present_rows = input.u32()?;
        let entries = input.u32()?;
        let start = input.u32()?;
        let len = input.u32()?;
        if bucket_id(hash) != self.id
            || path_id >= self.paths
            || !(1..=self.rows.min(entries)).contains(&present_rows)
            || entries > codec::MAX_ENTRIES
            || !(self.streams_start..self.raw.len()).contains(&start)
            || len == 0
            || len > self.raw.len() - start
        {
            return Err(corrupt("AMAX Shared Data stream directory"));
        }
        Ok(Stream {
            hash,
            path_id,
            kind,
            present_rows,
            entries,
            range: start..start + len,
        })
    }

    pub fn streams(&self) -> impl Iterator<Item = Result<Stream>> + '_ {
        (0..self.stream_count).map(|i| self.entry(i))
    }

    pub fn lookup(&self, path: &[PathStep], kind: VariantTag) -> Result<Option<Column>> {
        let bytes = canonical(path);
        let hash = xxh3_64(&bytes);
        let mut bounds = 0..self.stream_count;
        while !bounds.is_empty() {
            let mid = bounds.start + bounds.len() / 2;
            let stream = self.entry(mid)?;
            let mut order = stream.hash.cmp(&hash);
            if order == Ordering::Equal {
                order = self
                    .path_bytes(stream.path_id)?
                    .cmp(&bytes)
                    .then_with(|| tag(stream.kind).cmp(&(kind as u8)));
            }
            match order {
                Ordering::Less => bounds.start = mid + 1,
                Ordering::Greater => bounds.end = mid,
                Ordering::Equal => return self.column(&stream, path).map(Some),
            }
        }
        Ok(None)
    }

    pub fn column(&self, stream: &Stream, path: &[PathStep]) -> Result<Column> {
        let depth = path.iter().filter(|step| **step == PathStep::Each).count();
        let mut input = Input(&self.raw[stream.range.clone()]);
        let encoding = Encoding::decode(input.byte()?)?;
        if !encoding.valid(stream.kind) {
            return Err(corrupt("AMAX Shared Data stream encoding or length"));
        }
        let len = input.u32()?;
        let mut positions = Input(input.take(len)?);
        if stream.entries > len / (depth + 1) {
            return Err(corrupt("AMAX Shared Data position count"));
        }
        let mut values = Values::new(input.0, encoding, stream.kind, stream.entries)?;
        let mut output = Column::new(depth as u8);
        let mut row = 0usize;
        let mut coords = vec![0; depth];
        let mut previous = coords.clone();
        let mut present_rows = 0;
        for index in 0..stream.entries {
            let delta = positions.len()?;
            row = row
                .checked_add(delta)
                .filter(|&row| row < self.rows)
                .ok_or_else(|| corrupt("AMAX Shared Data ordinal"))?;
            for coord in &mut coords {
                *coord = u32::try_from(positions.var()?)
                    .map_err(|_| corrupt("AMAX Shared Data coordinate"))?;
            }
            if index != 0 && delta == 0 && coords <= previous {
                return Err(corrupt("unordered AMAX Shared Data coordinates"));
            }
            present_rows += usize::from(index == 0 || delta != 0);
            output.push(row, &coords, values.next()?);
            std::mem::swap(&mut coords, &mut previous);
        }
        if stream.present_rows != present_rows {
            return Err(corrupt("AMAX Shared Data presence count"));
        }
        positions.finish()?;
        values.finish()?;
        Ok(output)
    }
}

pub(crate) fn bucket_for(path: &[PathStep]) -> usize {
    bucket_id(xxh3_64(&canonical(path)))
}

// Subsequent duplicate members are invisible to point projections (which use
// the first member), but keep their occurrence order for reconstruction.
pub(crate) fn encode_duplicates(fields: &[(&String, &JsonValue)], depth: usize) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    for (name, value) in fields {
        put_bytes(&mut output, name.as_bytes());
        write_value(&mut output, value, depth + 1)?;
    }
    Ok(output)
}

pub(crate) fn decode_duplicates(
    cell: &super::Cell,
    depth: usize,
) -> Result<Vec<(String, JsonValue)>> {
    let super::Cell::Overflow(bytes) = cell else {
        return Err(corrupt("AMAX duplicate member cell"));
    };
    let mut input = Input(bytes);
    let mut fields = Vec::new();
    while !input.0.is_empty() {
        fields.push((
            input.string()?.to_owned(),
            read_value(&mut input, depth + 1)?,
        ));
    }
    Ok(fields)
}

fn write_value(out: &mut Vec<u8>, value: &JsonValue, depth: usize) -> Result<()> {
    if depth > MAX_DEPTH {
        return Err(corrupt("JSON nesting limit exceeded"));
    }
    out.push(VariantTag::of(value) as u8);
    match value {
        JsonValue::Null => {}
        JsonValue::Bool(v) => out.push(u8::from(*v)),
        JsonValue::Int64(v) => out.extend_from_slice(&v.to_le_bytes()),
        JsonValue::Float64(v) if v.is_finite() => out.extend_from_slice(&v.to_le_bytes()),
        JsonValue::Float64(_) => return Err(corrupt("non-finite JSON float")),
        JsonValue::Str(v) | JsonValue::Number(v) => put_bytes(out, v.as_bytes()),
        JsonValue::Array(items) => {
            put_var(out, items.len() as u64);
            for item in items {
                write_value(out, item, depth + 1)?;
            }
        }
        JsonValue::Object(fields) => {
            put_var(out, fields.len() as u64);
            for (name, child) in fields {
                put_bytes(out, name.as_bytes());
                write_value(out, child, depth + 1)?;
            }
        }
    }
    Ok(())
}

fn read_value(input: &mut Input<'_>, depth: usize) -> Result<JsonValue> {
    if depth > MAX_DEPTH {
        return Err(corrupt("JSON nesting limit exceeded"));
    }
    Ok(match VariantTag::decode(input.byte()?)? {
        VariantTag::Null => JsonValue::Null,
        VariantTag::Bool => match input.byte()? {
            0 => JsonValue::Bool(false),
            1 => JsonValue::Bool(true),
            _ => return Err(corrupt("AMAX binary boolean")),
        },
        VariantTag::Int64 => JsonValue::Int64(i64::from_le_bytes(input.fixed()?)),
        VariantTag::Float64 => {
            let value = f64::from_le_bytes(input.fixed()?);
            if !value.is_finite() {
                return Err(corrupt("AMAX non-finite float"));
            }
            JsonValue::Float64(value)
        }
        VariantTag::Str => JsonValue::Str(input.string()?.to_owned()),
        VariantTag::Number => JsonValue::Number(input.string()?.to_owned()),
        VariantTag::Array => {
            let count = input.len()?;
            if count > input.0.len() {
                return Err(corrupt("AMAX binary array length"));
            }
            JsonValue::Array(
                (0..count)
                    .map(|_| read_value(input, depth + 1))
                    .collect::<Result<_>>()?,
            )
        }
        VariantTag::Object => {
            let count = input.len()?;
            if count > input.0.len() / 2 {
                return Err(corrupt("AMAX binary object length"));
            }
            JsonValue::Object(
                (0..count)
                    .map(|_| Ok((input.string()?.to_owned(), read_value(input, depth + 1)?)))
                    .collect::<Result<_>>()?,
            )
        }
    })
}
