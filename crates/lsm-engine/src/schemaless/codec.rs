use std::collections::HashMap;
use std::sync::Arc;

use super::wire::{Input, put_bytes, put_var};
use super::{Cell, Column, VariantTag};
use crate::{Error, Result, error::corrupt};

const MAX_STREAM_BYTES: usize = 256 << 20;
pub(crate) const MAX_ENTRIES: usize = 8 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Encoding {
    LevelsOnly,
    Bits,
    Delta,
    Float,
    Strings,
    Dictionary,
    ArrayLengths,
    Overflow,
}

impl Encoding {
    pub(crate) fn decode(tag: u8) -> Result<Self> {
        [
            Self::LevelsOnly,
            Self::Bits,
            Self::Delta,
            Self::Float,
            Self::Strings,
            Self::Dictionary,
            Self::ArrayLengths,
            Self::Overflow,
        ]
        .get(tag as usize)
        .copied()
        .ok_or_else(|| corrupt("AMAX encoding"))
    }

    pub(crate) fn valid(self, kind: Option<VariantTag>) -> bool {
        matches!(
            (self, kind),
            (
                Self::LevelsOnly,
                Some(VariantTag::Null | VariantTag::Object)
            ) | (Self::Bits, Some(VariantTag::Bool))
                | (Self::Delta, Some(VariantTag::Int64))
                | (Self::Float, Some(VariantTag::Float64))
                | (
                    Self::Strings | Self::Dictionary,
                    Some(VariantTag::Str | VariantTag::Number)
                )
                | (Self::ArrayLengths, Some(VariantTag::Array))
                | (Self::Overflow, None)
        )
    }
}

pub(crate) fn prefix(cell: &Cell) -> Option<[u8; 8]> {
    match cell {
        Cell::Int64(v) => Some(int_prefix(*v)),
        Cell::Float64(v) => {
            let bits = v.to_bits();
            let ordered = if bits >> 63 != 0 {
                !bits
            } else {
                bits ^ (1 << 63)
            };
            Some(ordered.to_be_bytes())
        }
        Cell::Str(text) => Some(str_prefix(text)),
        _ => None,
    }
}

pub(crate) fn int_prefix(value: i64) -> [u8; 8] {
    ((value as u64) ^ (1 << 63)).to_be_bytes()
}

pub(crate) fn str_prefix(value: &str) -> [u8; 8] {
    let mut prefix = [0; 8];
    let bytes = &value.as_bytes()[..value.len().min(8)];
    prefix[..bytes.len()].copy_from_slice(bytes);
    prefix
}

pub(crate) struct Encoded {
    pub bytes: Vec<u8>,
    pub raw_size: usize,
    pub encoding: Encoding,
}

pub(crate) fn encode(
    column: &Column,
    rows: usize,
    max_def: u8,
    kind: Option<VariantTag>,
) -> Result<Encoded> {
    let mut definition = Runs::default();
    let mut repetition = Runs::default();
    let mut coordinates = Vec::new();
    let mut entries = 0;
    for row in 0..rows {
        let mut cells = column.row(row).peekable();
        if cells.peek().is_none() {
            definition.push(0);
            repetition.push(0);
            entries += 1;
            continue;
        }
        let mut previous: Option<&[u32]> = None;
        for (coords, _) in cells {
            let shared = previous.map_or(0, |previous| {
                previous
                    .iter()
                    .zip(coords)
                    .take_while(|(a, b)| a == b)
                    .count()
            });
            debug_assert!(previous.is_none_or(|p| p < coords));
            definition.push(max_def);
            repetition.push(if previous.is_some() {
                shared as u8 + 1
            } else {
                0
            });
            for &coord in &coords[shared..] {
                put_var(&mut coordinates, u64::from(coord));
            }
            previous = Some(coords);
            entries += 1;
        }
    }
    if entries > MAX_ENTRIES {
        return Err(Error::RecordTooLarge(MAX_ENTRIES));
    }
    let mut bytes = Vec::new();
    put_var(&mut bytes, entries as u64);
    let mut raw_size = pack(&mut bytes, &definition.finish())?;
    if column.depth != 0 {
        raw_size += pack(&mut bytes, &repetition.finish())?;
        raw_size += pack(&mut bytes, &coordinates)?;
    }
    let mut values = Vec::new();
    let encoding = encode_values(&mut values, &column.values, kind);
    raw_size += pack(&mut bytes, &values)?;
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    Ok(Encoded {
        bytes,
        raw_size,
        encoding,
    })
}

pub(crate) fn encode_values(
    out: &mut Vec<u8>,
    values: &[Cell],
    kind: Option<VariantTag>,
) -> Encoding {
    match kind {
        Some(VariantTag::Null | VariantTag::Object) => Encoding::LevelsOnly,
        Some(VariantTag::Bool) => {
            out.resize(values.len().div_ceil(8), 0);
            for (i, value) in values.iter().enumerate() {
                if matches!(value, Cell::Bool(true)) {
                    out[i / 8] |= 1 << (i % 8);
                }
            }
            Encoding::Bits
        }
        Some(VariantTag::Int64) => {
            let mut last = 0i64;
            for value in values {
                let Cell::Int64(value) = value else {
                    unreachable!()
                };
                let delta = value.wrapping_sub(last);
                put_var(out, ((delta as u64) << 1) ^ ((delta >> 63) as u64));
                last = *value;
            }
            Encoding::Delta
        }
        Some(VariantTag::Float64) => {
            for value in values {
                let Cell::Float64(value) = value else {
                    unreachable!()
                };
                out.extend_from_slice(&value.to_le_bytes());
            }
            Encoding::Float
        }
        Some(VariantTag::Str | VariantTag::Number) => {
            fn string(cell: &Cell) -> &str {
                match cell {
                    Cell::Str(v) | Cell::Number(v) => v.as_ref(),
                    _ => unreachable!(),
                }
            }
            let mut dictionary = Vec::new();
            let mut ids = HashMap::new();
            let mut codes = Vec::with_capacity(values.len());
            for value in values {
                let value = string(value);
                let id = *ids.entry(value).or_insert_with(|| {
                    dictionary.push(value);
                    dictionary.len() - 1
                });
                if id == 256 {
                    break;
                }
                codes.push(id as u8);
            }
            if codes.len() == values.len() {
                let dictionary_bytes: usize =
                    dictionary.iter().map(|v| v.len() + var_len(v.len())).sum();
                let raw_bytes: usize = values
                    .iter()
                    .map(|v| {
                        let v = string(v);
                        v.len() + var_len(v.len())
                    })
                    .sum();
                if dictionary_bytes + var_len(dictionary.len()) + codes.len() < raw_bytes {
                    put_var(out, dictionary.len() as u64);
                    for v in dictionary {
                        put_bytes(out, v.as_bytes());
                    }
                    out.extend_from_slice(&codes);
                    return Encoding::Dictionary;
                }
            }
            for value in values {
                put_bytes(out, string(value).as_bytes());
            }
            Encoding::Strings
        }
        Some(VariantTag::Array) => {
            for value in values {
                let Cell::Array(len) = value else {
                    unreachable!()
                };
                put_var(out, u64::from(*len));
            }
            Encoding::ArrayLengths
        }
        None => {
            for value in values {
                let Cell::Overflow(bytes) = value else {
                    unreachable!()
                };
                put_bytes(out, bytes);
            }
            Encoding::Overflow
        }
    }
}

fn var_len(value: usize) -> usize {
    ((usize::BITS - value.leading_zeros()) as usize)
        .div_ceil(7)
        .max(1)
}

#[derive(Default)]
struct Runs {
    bytes: Vec<u8>,
    count: u64,
    value: u8,
}

impl Runs {
    fn flush(&mut self) {
        if self.count != 0 {
            self.bytes.push(self.value);
            put_var(&mut self.bytes, self.count);
        }
    }

    fn push(&mut self, value: u8) {
        if value == self.value {
            self.count += 1;
        } else {
            self.flush();
            self.count = 1;
            self.value = value;
        }
    }

    fn finish(mut self) -> Vec<u8> {
        self.flush();
        self.bytes
    }
}

struct RunReader<'a> {
    input: Input<'a>,
    left: usize,
    value: u8,
}

impl<'a> RunReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self {
            input: Input(bytes),
            left: 0,
            value: 0,
        }
    }

    fn next(&mut self) -> Result<u8> {
        if self.left == 0 {
            self.value = self.input.byte()?;
            self.left = self.input.len()?;
            if self.left == 0 {
                return Err(corrupt("zero-length AMAX run"));
            }
        }
        self.left -= 1;
        Ok(self.value)
    }

    fn finish(self) -> Result<()> {
        if self.left != 0 {
            return Err(corrupt("incomplete AMAX run"));
        }
        self.input.finish()
    }
}

fn pack(out: &mut Vec<u8>, stream: &[u8]) -> Result<usize> {
    if stream.len() > MAX_STREAM_BYTES {
        return Err(Error::RecordTooLarge(MAX_STREAM_BYTES));
    }
    let compressed = if stream.len() >= 16 {
        lz4_flex::block::compress(stream)
    } else {
        Vec::new()
    };
    let use_lz4 = !compressed.is_empty() && compressed.len() < stream.len() - stream.len() / 8;
    put_var(out, stream.len() as u64);
    out.push(u8::from(use_lz4));
    put_bytes(out, if use_lz4 { &compressed } else { stream });
    Ok(stream.len())
}

fn unpack<'a>(input: &mut Input<'a>, remaining: &mut usize) -> Result<std::borrow::Cow<'a, [u8]>> {
    let len = input.len()?;
    if len > MAX_STREAM_BYTES || len > *remaining {
        return Err(corrupt("AMAX stream size"));
    }
    *remaining -= len;
    let tag = input.byte()?;
    let bytes = input.bytes()?;
    match tag {
        0 if bytes.len() == len => Ok(std::borrow::Cow::Borrowed(bytes)),
        1 => {
            let unpacked =
                lz4_flex::block::decompress(bytes, len).map_err(|_| corrupt("AMAX LZ4"))?;
            if unpacked.len() != len {
                return Err(corrupt("AMAX decoded length"));
            }
            Ok(std::borrow::Cow::Owned(unpacked))
        }
        _ => Err(corrupt("AMAX stream encoding")),
    }
}

pub(crate) struct DecodePage {
    pub rows: usize,
    pub max_def: u8,
    pub max_rep: u8,
    pub kind: Option<VariantTag>,
    pub encoding: Encoding,
    pub count: usize,
    pub raw_size: usize,
}

pub(crate) fn decode(bytes: &[u8], page: DecodePage) -> Result<Column> {
    let (body, crc) = bytes
        .split_last_chunk::<4>()
        .ok_or_else(|| corrupt("short AMAX column"))?;
    if crc32fast::hash(body).to_le_bytes() != *crc {
        return Err(corrupt("AMAX column CRC"));
    }
    let mut input = Input(body);
    let entries = input.len()?;
    if entries < page.rows || entries > MAX_ENTRIES || page.count > entries {
        return Err(corrupt("AMAX entry count"));
    }
    let mut remaining = page.raw_size;
    let defs = unpack(&mut input, &mut remaining)?;
    let (reps, coords) = if page.max_rep == 0 {
        (None, None)
    } else {
        (
            Some(unpack(&mut input, &mut remaining)?),
            Some(unpack(&mut input, &mut remaining)?),
        )
    };
    let values = unpack(&mut input, &mut remaining)?;
    if remaining != 0 {
        return Err(corrupt("AMAX raw page length"));
    }
    input.finish()?;
    let mut def = RunReader::new(&defs);
    let mut rep = reps.as_deref().map(RunReader::new);
    let mut coords = Input(coords.as_deref().unwrap_or_default());
    let mut value = Values::new(&values, page.encoding, page.kind, page.count)?;
    let mut column = Column::new(page.max_rep);
    let mut previous = vec![0; usize::from(page.max_rep)];
    let mut current = previous.clone();
    let mut row = 0;
    let mut present = false;
    for i in 0..entries {
        let definition = def.next()?;
        let repetition = rep.as_mut().map_or(Ok(0), RunReader::next)?;
        if repetition == 0 {
            row += 1;
        }
        if row == 0 || row > page.rows || repetition > page.max_rep {
            return Err(corrupt("AMAX repetition level"));
        }
        if definition == 0 {
            if repetition != 0 {
                return Err(corrupt("AMAX missing repeated value"));
            }
            present = false;
            continue;
        }
        if definition != page.max_def || (repetition != 0 && (!present || i == 0)) {
            return Err(corrupt("AMAX definition level"));
        }
        let shared = usize::from(repetition.saturating_sub(1));
        current[..shared].copy_from_slice(&previous[..shared]);
        for coord in &mut current[shared..] {
            *coord =
                u32::try_from(coords.var()?).map_err(|_| corrupt("AMAX coordinate overflow"))?;
        }
        if repetition != 0 && (previous[shared] >= current[shared]) {
            return Err(corrupt("unordered AMAX coordinates"));
        }
        column.push(row - 1, &current, value.next()?);
        std::mem::swap(&mut previous, &mut current);
        present = true;
    }
    if row != page.rows || column.values.len() != page.count {
        return Err(corrupt("AMAX row or value count"));
    }
    def.finish()?;
    if let Some(rep) = rep {
        rep.finish()?;
    }
    coords.finish()?;
    value.finish()?;
    Ok(column)
}

pub(crate) struct Values<'a> {
    input: Input<'a>,
    encoding: Encoding,
    kind: Option<VariantTag>,
    dictionary: Vec<Arc<str>>,
    last: i64,
    bits: &'a [u8],
    index: usize,
    limit: usize,
}

impl<'a> Values<'a> {
    pub(crate) fn new(
        bytes: &'a [u8],
        encoding: Encoding,
        kind: Option<VariantTag>,
        limit: usize,
    ) -> Result<Self> {
        let mut input = Input(bytes);
        let dictionary = if encoding == Encoding::Dictionary {
            let len = input.len()?;
            if len == 0 || len > 256 {
                return Err(corrupt("AMAX dictionary size"));
            }
            (0..len)
                .map(|_| input.string().map(Arc::from))
                .collect::<Result<_>>()?
        } else {
            Vec::new()
        };
        let bits = if encoding == Encoding::Bits {
            input.take(limit.div_ceil(8))?
        } else {
            &[]
        };
        Ok(Self {
            input,
            encoding,
            kind,
            dictionary,
            last: 0,
            bits,
            index: 0,
            limit,
        })
    }

    pub(crate) fn finish(self) -> Result<()> {
        self.input.finish()
    }

    pub(crate) fn next(&mut self) -> Result<Cell> {
        let i = self.index;
        if i >= self.limit {
            return Err(corrupt("AMAX value count"));
        }
        self.index += 1;
        Ok(match self.encoding {
            Encoding::LevelsOnly if self.kind == Some(VariantTag::Null) => Cell::Null,
            Encoding::LevelsOnly => Cell::Object,
            Encoding::Bits => Cell::Bool(self.bits[i / 8] & (1 << (i % 8)) != 0),
            Encoding::Delta => {
                let n = self.input.var()?;
                self.last = self.last.wrapping_add((n >> 1) as i64 ^ -((n & 1) as i64));
                Cell::Int64(self.last)
            }
            Encoding::Float => {
                let value = f64::from_le_bytes(self.input.fixed()?);
                if !value.is_finite() {
                    return Err(corrupt("AMAX non-finite float"));
                }
                Cell::Float64(value)
            }
            Encoding::Strings | Encoding::Dictionary => {
                let text = if self.encoding == Encoding::Dictionary {
                    let code = usize::from(self.input.byte()?);
                    self.dictionary
                        .get(code)
                        .cloned()
                        .ok_or_else(|| corrupt("AMAX dictionary code"))?
                } else {
                    Arc::from(self.input.string()?)
                };
                if self.kind == Some(VariantTag::Number) {
                    Cell::Number(text)
                } else {
                    Cell::Str(text)
                }
            }
            Encoding::ArrayLengths => Cell::Array(
                u32::try_from(self.input.var()?).map_err(|_| corrupt("AMAX array length"))?,
            ),
            Encoding::Overflow => Cell::Overflow(Arc::from(self.input.bytes()?)),
        })
    }
}
