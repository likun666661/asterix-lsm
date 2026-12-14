//! Byte sizes include offsets, block directories and serialized symbol tables.
//! General compressors use independent 1024-row frames for bounded seeks.
use std::collections::HashSet;
use std::time::Instant;

use lsm_fastlanes::{
    DictFsst12Column, FastLanesI64, Fsst8Decoder, Fsst8Encoder, Fsst12Decoder, Fsst12Encoder,
    Fsst12PrefixColumn, fastlanes::BLOCK,
};
use serde::Serialize;

use crate::{Result, elapsed, stage11::workload::Corpus};

#[derive(Serialize)]
pub(super) struct Score {
    corpus: &'static str,
    column: &'static str,
    kind: &'static str,
    rows: usize,
    distinct_cnt: usize,
    contender: &'static str,
    raw_mb: f64,
    compressed_mb: f64,
    ratio: f64,
    encode_mb_s: f64,
    decode_gb_s: f64,
    random_10k_us: f64,
    filter_eq_ms: f64,
    filter_prefix_ms: f64,
    prefix_prune_pct: f64,
    verified: bool,
}

struct Input {
    corpus: Corpus,
    column: &'static str,
    kind: &'static str,
    rows: usize,
    distinct: usize,
    raw: usize,
}
impl Input {
    fn score(&self, contender: &'static str, bytes: usize, times: [f64; 5], prune: f64) -> Score {
        let [enc, dec, random, eq, pre] = times;
        let raw_mb = self.raw as f64 / 1e6;
        Score {
            corpus: self.corpus.name(),
            column: self.column,
            kind: self.kind,
            rows: self.rows,
            distinct_cnt: self.distinct,
            contender,
            raw_mb,
            compressed_mb: bytes as f64 / 1e6,
            ratio: self.raw as f64 / bytes as f64,
            encode_mb_s: raw_mb * 1000. / enc,
            decode_gb_s: raw_mb / dec,
            random_10k_us: random * 1000.,
            filter_eq_ms: eq,
            filter_prefix_ms: pre,
            prefix_prune_pct: prune,
            verified: true,
        }
    }
}

fn timed<T>(f: impl FnOnce() -> Result<T>) -> Result<(T, f64)> {
    let start = Instant::now();
    let value = f()?;
    Ok((value, elapsed(start).max(1e-6)))
}
fn picks(n: usize) -> Vec<usize> {
    let mut state = 0x123456789abcdefu64;
    (0..10000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as usize % n
        })
        .collect()
}

#[derive(Clone, Copy)]
enum Compression {
    Lz4,
    Zstd,
    Varint,
}
struct Blocks {
    frames: Vec<(usize, Vec<u8>)>,
    codec: Compression,
}
impl Blocks {
    fn new(codec: Compression) -> Self {
        Self {
            frames: vec![],
            codec,
        }
    }
    fn push(&mut self, bytes: &[u8]) -> Result<()> {
        let frame = match self.codec {
            Compression::Lz4 => lz4_flex::block::compress(bytes),
            _ => zstd::bulk::compress(bytes, 3)?,
        };
        self.frames.push((bytes.len(), frame));
        Ok(())
    }
    fn unpack(&self, i: usize) -> Result<Vec<u8>> {
        let (len, data) = &self.frames[i];
        Ok(match self.codec {
            Compression::Lz4 => lz4_flex::block::decompress(data, *len)?,
            _ => zstd::bulk::decompress(data, *len)?,
        })
    }
    fn size(&self) -> usize {
        self.frames.iter().map(|(_, b)| b.len() + 8).sum()
    }
}

enum Ints {
    Raw(Vec<i64>),
    Fast(Vec<u8>),
    Blocks(Blocks),
}
impl Ints {
    fn encode(name: &str, values: &[i64]) -> Result<Self> {
        let codec = match name {
            "Raw-I64" => return Ok(Self::Raw(values.to_vec())),
            "FastLanes-1024" => {
                let mut out = vec![];
                FastLanesI64::encode_i64_slice(values, &mut out);
                return Ok(Self::Fast(out));
            }
            "ASTRSC05-Varint+Zstd" => Compression::Varint,
            "LZ4" => Compression::Lz4,
            _ => Compression::Zstd,
        };
        let mut blocks = Blocks::new(codec);
        for chunk in values.chunks(BLOCK) {
            let mut b = Vec::with_capacity(chunk.len() * 8);
            let mut prev = 0;
            for &v in chunk {
                if matches!(codec, Compression::Varint) {
                    let d = v.wrapping_sub(prev);
                    let mut z = ((d as u64) << 1) ^ ((d >> 63) as u64);
                    while z >= 128 {
                        b.push(z as u8 | 128);
                        z >>= 7;
                    }
                    b.push(z as u8);
                    prev = v;
                } else {
                    b.extend(v.to_le_bytes());
                }
            }
            blocks.push(&b)?;
        }
        Ok(Self::Blocks(blocks))
    }
    fn unpack(blocks: &Blocks, i: usize, out: &mut Vec<i64>) -> Result<()> {
        let bytes = blocks.unpack(i)?;
        if matches!(blocks.codec, Compression::Varint) {
            let (mut prev, mut z, mut shift) = (0i64, 0u64, 0);
            for b in bytes {
                z |= u64::from(b & 127) << shift;
                if b & 128 != 0 {
                    shift += 7;
                    continue;
                }
                prev = prev.wrapping_add((z >> 1) as i64 ^ -((z & 1) as i64));
                out.push(prev);
                z = 0;
                shift = 0;
            }
        } else {
            out.extend(bytes.as_chunks().0.iter().copied().map(i64::from_le_bytes));
        }
        Ok(())
    }
    fn decode(&self, n: usize) -> Result<Vec<i64>> {
        let mut out = Vec::with_capacity(n);
        match self {
            Self::Raw(v) => out.extend_from_slice(v),
            Self::Fast(b) => FastLanesI64::decode_i64_slice(b, n, &mut out)?,
            Self::Blocks(blocks) => {
                for i in 0..blocks.frames.len() {
                    Self::unpack(blocks, i, &mut out)?
                }
            }
        }
        Ok(out)
    }
    fn random(&self, n: usize, rows: &[usize]) -> Result<Vec<i64>> {
        let mut scratch = Vec::with_capacity(BLOCK);
        rows.iter()
            .map(|&i| {
                Ok(match self {
                    Self::Raw(v) => v[i],
                    Self::Fast(b) => FastLanesI64::get_i64(b, n, i)?,
                    Self::Blocks(b) => {
                        scratch.clear();
                        Self::unpack(b, i / BLOCK, &mut scratch)?;
                        scratch[i % BLOCK]
                    }
                })
            })
            .collect()
    }
}

pub(super) fn integers(
    corpus: Corpus,
    column: &'static str,
    values: &[i64],
    scores: &mut Vec<Score>,
) -> Result<()> {
    let n = values.len();
    let needle = *values.get(n / 2).ok_or("empty integer column")?;
    let input = Input {
        corpus,
        column,
        kind: "integer",
        rows: n,
        distinct: values.iter().collect::<HashSet<_>>().len(),
        raw: n * 8,
    };
    let random = picks(n);
    // Integer prefix uses the high seven bytes of the timestamp.
    let filter = |v: &[i64], prefix: bool| {
        let shift = if prefix { 8 } else { 0 };
        v.iter()
            .enumerate()
            .filter_map(|(i, &x)| ((x >> shift) == (needle >> shift)).then_some(i))
            .collect::<Vec<_>>()
    };
    let reference = [filter(values, false), filter(values, true)];
    for name in [
        "Raw-I64",
        "ASTRSC05-Varint+Zstd",
        "LZ4",
        "Zstd-3",
        "FastLanes-1024",
    ] {
        let (data, enc) = timed(|| Ints::encode(name, values))?;
        let size = match &data {
            Ints::Raw(_) => input.raw,
            Ints::Fast(b) => b.len(),
            Ints::Blocks(b) => b.size(),
        };
        let (decoded, dec) = timed(|| data.decode(n))?;
        let (sample, seek) = timed(|| data.random(n, &random))?;
        if decoded != values || !sample.iter().copied().eq(random.iter().map(|&i| values[i])) {
            return Err(format!("{column} {name} round trip").into());
        }
        let mut times = [enc, dec, seek, 0., 0.];
        for (i, expected) in reference.iter().enumerate() {
            let (hits, t) = timed(|| {
                Ok(match &data {
                    Ints::Raw(v) => filter(v, i == 1),
                    _ => filter(&data.decode(n)?, i == 1),
                })
            })?;
            if &hits != expected {
                return Err(format!("{column} {name} filter").into());
            }
            times[3 + i] = t;
        }
        scores.push(input.score(name, size, times, 0.));
    }
    Ok(())
}

#[derive(Clone, PartialEq)]
struct Flat {
    bytes: Vec<u8>,
    offsets: Vec<u32>,
}
impl Flat {
    fn new() -> Self {
        Self {
            bytes: vec![],
            offsets: vec![0],
        }
    }
    fn push(&mut self, s: &[u8]) {
        self.bytes.extend_from_slice(s);
        self.end();
    }
    fn end(&mut self) {
        self.offsets
            .push(self.bytes.len().try_into().expect("column exceeds 4 GiB"));
    }
    fn get(&self, i: usize) -> &[u8] {
        &self.bytes[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }
    fn size(&self) -> usize {
        self.bytes.len() + self.offsets.len() * 4
    }
    fn build(rows: &[&[u8]]) -> Self {
        let mut data = Self::new();
        for s in rows {
            data.push(s);
        }
        data
    }
    fn filter(&self, q: &[u8], prefix: bool) -> Vec<u32> {
        (0..self.offsets.len() - 1)
            .filter(|&i| {
                if prefix {
                    self.get(i).starts_with(q)
                } else {
                    self.get(i) == q
                }
            })
            .map(|i| i as u32)
            .collect()
    }
}

enum Strings {
    Raw(Flat),
    Blocks(Blocks),
    Eight(Flat, Fsst8Decoder),
    Twelve(Flat, Fsst12Decoder),
    Dict(Vec<u8>),
    German(Vec<u8>),
}
impl Strings {
    fn encode(name: &str, values: &[&[u8]]) -> Result<Self> {
        Ok(match name {
            "Raw-UTF8" => Self::Raw(Flat::build(values)),
            "LZ4" | "Zstd-3" => {
                let mut b = Blocks::new(if name == "LZ4" {
                    Compression::Lz4
                } else {
                    Compression::Zstd
                });
                for chunk in values.chunks(BLOCK) {
                    let mut data = vec![];
                    for s in chunk {
                        data.extend((s.len() as u32).to_le_bytes());
                        data.extend_from_slice(s);
                    }
                    b.push(&data)?;
                }
                Self::Blocks(b)
            }
            "FSST8" => {
                let e = Fsst8Encoder::train(values);
                let mut f = Flat::new();
                for s in values {
                    e.encode(s, &mut f.bytes);
                    f.end();
                }
                Self::Eight(f, e.decoder())
            }
            "FSST12" => {
                let e = Fsst12Encoder::train(values);
                let mut f = Flat::new();
                for s in values {
                    e.encode(s, &mut f.bytes);
                    f.end();
                }
                Self::Twelve(f, e.decoder())
            }
            "DICT_FSST12" => Self::Dict(DictFsst12Column::encode(values)),
            _ => Self::German(Fsst12PrefixColumn::encode(values)),
        })
    }
    fn size(&self) -> usize {
        let mut t = vec![];
        match self {
            Self::Raw(v) => v.size(),
            Self::Blocks(b) => b.size(),
            Self::Eight(f, d) => {
                d.serialize(&mut t);
                f.size() + t.len()
            }
            Self::Twelve(f, d) => {
                d.serialize(&mut t);
                f.size() + t.len()
            }
            Self::Dict(b) | Self::German(b) => b.len(),
        }
    }
    fn rows(mut data: &[u8]) -> impl Iterator<Item = &[u8]> {
        std::iter::from_fn(move || {
            let n = u32::from_le_bytes(data.split_off(..4)?.try_into().ok()?) as usize;
            data.split_off(..n)
        })
    }
    fn decode(&self) -> Result<Flat> {
        let mut out = Flat::new();
        match self {
            Self::Raw(f) => return Ok(f.clone()),
            Self::Blocks(b) => {
                for i in 0..b.frames.len() {
                    for row in Self::rows(&b.unpack(i)?) {
                        out.push(row)
                    }
                }
            }
            Self::Eight(f, _) | Self::Twelve(f, _) => return self.random(0..f.offsets.len() - 1),
            Self::Dict(b) => {
                let (bytes, offsets, ids) = DictFsst12Column::open(b)?.decode_to_dict()?;
                let dict = Flat { bytes, offsets };
                for i in ids {
                    out.push(dict.get(i as usize));
                }
            }
            Self::German(b) => {
                let (bytes, offsets) = Fsst12PrefixColumn::open(b)?.to_flat_bytes()?;
                return Ok(Flat { bytes, offsets });
            }
        }
        Ok(out)
    }
    fn random(&self, indices: impl Iterator<Item = usize>) -> Result<Flat> {
        let mut out = Flat::new();
        let mut scratch = Vec::new();
        match self {
            Self::Raw(f) => {
                for i in indices {
                    out.push(f.get(i));
                }
            }
            Self::Blocks(b) => {
                for i in indices {
                    let frame = b.unpack(i / BLOCK)?;
                    out.push(Self::rows(&frame).nth(i % BLOCK).ok_or("invalid frame")?);
                }
            }
            Self::Eight(f, d) => {
                for i in indices {
                    d.decode_one(f.get(i), &mut scratch)?;
                    out.push(&scratch);
                }
            }
            Self::Twelve(f, d) => {
                for i in indices {
                    d.decode_one(f.get(i), &mut scratch)?;
                    out.push(&scratch);
                }
            }
            Self::Dict(b) => {
                let col = DictFsst12Column::open(b)?;
                for i in indices {
                    out.push(col.get_row(i, &mut scratch)?);
                }
            }
            Self::German(b) => {
                let col = Fsst12PrefixColumn::open(b)?;
                for i in indices {
                    out.push(col.get_row(i, &mut scratch)?);
                }
            }
        }
        Ok(out)
    }
    fn filter(&self, q: &[u8], prefix: bool) -> Result<(Vec<u32>, f64)> {
        let ((hits, stats), total) = match self {
            Self::Dict(b) => {
                let col = DictFsst12Column::open(b)?;
                (
                    if prefix {
                        col.filter_prefix(q)?
                    } else {
                        col.filter_eq(q)?
                    },
                    col.dict_len(),
                )
            }
            Self::German(b) => {
                let col = Fsst12PrefixColumn::open(b)?;
                (
                    if prefix {
                        col.filter_prefix(q)?
                    } else {
                        col.filter_eq(q)?
                    },
                    col.row_count(),
                )
            }
            Self::Raw(f) => return Ok((f.filter(q, prefix), 0.)),
            _ => return Ok((self.decode()?.filter(q, prefix), 0.)),
        };
        Ok((hits, 100. * stats.prefix_rejected as f64 / total as f64))
    }
}

pub(super) fn strings(
    corpus: Corpus,
    column: &'static str,
    values: &[&[u8]],
    scores: &mut Vec<Score>,
) -> Result<()> {
    let n = values.len();
    let needle = *values.get(n / 2).ok_or("empty string column")?;
    let prefix = &needle[..needle.len().min(4)];
    let raw = Flat::build(values);
    let input = Input {
        corpus,
        column,
        kind: "string",
        rows: n,
        distinct: values.iter().collect::<HashSet<_>>().len(),
        raw: raw.size(),
    };
    let random = picks(n);
    let reference = [raw.filter(needle, false), raw.filter(prefix, true)];
    for name in [
        "Raw-UTF8",
        "LZ4",
        "Zstd-3",
        "FSST8",
        "FSST12",
        "DICT_FSST12",
        "German-Lazy-FSST12",
    ] {
        let (data, enc) = timed(|| Strings::encode(name, values))?;
        let (decoded, dec) = timed(|| data.decode())?;
        if decoded != raw {
            return Err(format!("{column} {name} round trip").into());
        }
        drop(decoded);
        let (sample, seek) = timed(|| data.random(random.iter().copied()))?;
        if random
            .iter()
            .enumerate()
            .any(|(i, &row)| sample.get(i) != values[row])
        {
            return Err(format!("{column} {name} random seek").into());
        }
        let ((eq, _), eq_ms) = timed(|| data.filter(needle, false))?;
        let ((pre, prune), prefix_ms) = timed(|| data.filter(prefix, true))?;
        if eq != reference[0] || pre != reference[1] {
            return Err(format!("{column} {name} filter").into());
        }
        scores.push(input.score(name, data.size(), [enc, dec, seek, eq_ms, prefix_ms], prune));
    }
    Ok(())
}
