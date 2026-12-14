use lsm_fastlanes::{DictFsst12Column, FastLanesI64, Fsst12PrefixColumn, InvalidData};
use std::collections::HashMap;

use super::json::MAX_DEPTH;
use super::typed::{DictBytes, FlatBytes, Layout, TypedColumn, TypedValues};
use super::wire::{Input, check_crc, put_bytes, put_var};
use super::{Cell, Column, VariantTag};
use crate::{Error, Result, error::corrupt};

const MAX_STREAM_BYTES: usize = 256 << 20;
pub(crate) const MAX_ENTRIES: usize = 8 << 20;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LevelEncoding {
    /// ASTRSC04: one array delimiter stream for repeated columns.
    #[default]
    ArrayDelimiter,
    /// ASTRSC03: separate definition, repetition and coordinate streams.
    RepCoords,
}

impl LevelEncoding {
    fn uses_ad(self, depth: usize) -> bool {
        self == Self::ArrayDelimiter && depth != 0
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ValueEncoding {
    /// ASTRSC05 varints, small dictionaries and optional LZ4.
    #[default]
    Legacy,
    /// ASTRSC06 transposed integers and unwrapped FSST12 strings.
    FastLanes,
}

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
    FastLanesInt = 8,
    Fsst12Strings = 9,
    DictFsst12 = 10,
}

impl Encoding {
    pub(crate) fn unwrapped(self) -> bool {
        matches!(
            self,
            Self::FastLanesInt | Self::Fsst12Strings | Self::DictFsst12
        )
    }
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
            Self::FastLanesInt,
            Self::Fsst12Strings,
            Self::DictFsst12,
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
                | (Self::Delta | Self::FastLanesInt, Some(VariantTag::Int64))
                | (Self::Float, Some(VariantTag::Float64))
                | (
                    Self::Strings | Self::Dictionary | Self::Fsst12Strings | Self::DictFsst12,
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
    levels: LevelEncoding,
    mode: ValueEncoding,
) -> Result<Encoded> {
    let mut bytes = Vec::new();
    let mut raw_size = if levels.uses_ad(column.depth) {
        pack(&mut bytes, &encode_ad(column, rows)?)?
    } else {
        encode_legacy_levels(&mut bytes, column, rows, max_def)?
    };
    let mut values = Vec::new();
    let encoding = match (mode, kind) {
        (ValueEncoding::FastLanes, Some(VariantTag::Int64)) => {
            let ints: Vec<_> = column
                .values
                .iter()
                .map(|cell| match cell {
                    Cell::Int64(i) => *i,
                    _ => unreachable!(),
                })
                .collect();
            FastLanesI64::encode_i64_slice(&ints, &mut values);
            Encoding::FastLanesInt
        }
        (ValueEncoding::FastLanes, Some(VariantTag::Str | VariantTag::Number)) => {
            let strings: Vec<_> = column
                .values
                .iter()
                .map(|cell| match cell {
                    Cell::Str(s) | Cell::Number(s) => s.as_bytes(),
                    _ => unreachable!(),
                })
                .collect();
            if let Some(dict) = DictFsst12Column::try_encode(&strings, strings.len() * 55 / 100) {
                values = dict;
                Encoding::DictFsst12
            } else {
                values = Fsst12PrefixColumn::encode(&strings);
                Encoding::Fsst12Strings
            }
        }
        _ => encode_values(&mut values, &column.values, kind),
    };
    if encoding.unwrapped() {
        if values.len() > MAX_STREAM_BYTES {
            return Err(Error::RecordTooLarge(MAX_STREAM_BYTES));
        }
        put_bytes(&mut bytes, &values);
        raw_size += values.len();
    } else {
        raw_size += pack(&mut bytes, &values)?;
    }
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    Ok(Encoded {
        bytes,
        raw_size,
        encoding,
    })
}

fn encode_legacy_levels(
    bytes: &mut Vec<u8>,
    column: &Column,
    rows: usize,
    max_def: u8,
) -> Result<usize> {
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
    put_var(bytes, entries as u64);
    let mut raw_size = pack(bytes, &definition.finish())?;
    if column.depth != 0 {
        raw_size += pack(bytes, &repetition.finish())?;
        raw_size += pack(bytes, &coordinates)?;
    }
    Ok(raw_size)
}

fn encode_ad(column: &Column, rows: usize) -> Result<Vec<u8>> {
    if column.values.len() > MAX_ENTRIES {
        return Err(Error::RecordTooLarge(MAX_ENTRIES));
    }
    let depth = column.depth;
    let inner = depth - 1;
    let origin = [0; MAX_DEPTH];
    let mut runs = Runs::default();
    // At depth d, 0 ends a row, 1..d advances an outer axis and resets
    // its suffix, d skips an inner position, and d+1 emits a value.
    // Each run stores a symbol byte and a varint count.
    for row in 0..rows {
        let mut previous = &origin[..depth];
        let mut next_inner = 0;
        for (coords, _) in column.row(row) {
            // The first changing outer axis advances from its old index.
            // Every deeper axis starts at zero after that delimiter.
            if let Some(axis) = previous[..inner]
                .iter()
                .zip(&coords[..inner])
                .position(|(a, b)| a != b)
            {
                runs.extend(axis as u8 + 1, coords[axis] - previous[axis]);
                for (axis, &coord) in coords.iter().enumerate().take(inner).skip(axis + 1) {
                    runs.extend(axis as u8 + 1, coord);
                }
                next_inner = 0;
            }
            runs.extend(depth as u8, coords[inner] - next_inner);
            runs.push(depth as u8 + 1);
            next_inner = coords[inner]
                .checked_add(1)
                .ok_or_else(|| corrupt("AMAX coordinate overflow"))?;
            previous = coords;
        }
        runs.push(0);
    }
    Ok(runs.finish())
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
        self.extend(value, 1);
    }

    fn extend(&mut self, value: u8, count: u32) {
        if count == 0 {
            return;
        }
        if value != self.value {
            self.flush();
            self.count = 0;
            self.value = value;
        }
        self.count += u64::from(count);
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
            (self.value, self.left) = self.read_run()?;
        }
        self.left -= 1;
        Ok(self.value)
    }

    fn read_run(&mut self) -> Result<(u8, usize)> {
        let symbol = self.input.byte()?;
        let count = self.input.len()?;
        if count == 0 {
            return Err(corrupt("zero-length AMAX run"));
        }
        Ok((symbol, count))
    }

    fn check_constant(mut self, mut count: usize, value: u8) -> Result<()> {
        while count != 0 {
            if self.next()? != value || self.left >= count {
                return Err(corrupt("AMAX dense definition level"));
            }
            count -= self.left + 1;
            self.left = 0;
        }
        self.finish()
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

fn packed_stream<'a>(
    input: &mut Input<'a>,
    remaining: &mut usize,
) -> Result<(usize, u8, &'a [u8])> {
    let len = input.len()?;
    if len > MAX_STREAM_BYTES || len > *remaining {
        return Err(corrupt("AMAX stream size"));
    }
    *remaining -= len;
    let tag = input.byte()?;
    let bytes = input.bytes()?;
    Ok((len, tag, bytes))
}

fn unpack<'a>(input: &mut Input<'a>, remaining: &mut usize) -> Result<std::borrow::Cow<'a, [u8]>> {
    let (len, tag, bytes) = packed_stream(input, remaining)?;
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
    pub levels: LevelEncoding,
}

fn value_stream<'a>(
    input: &mut Input<'a>,
    remaining: &mut usize,
    encoding: Encoding,
) -> Result<std::borrow::Cow<'a, [u8]>> {
    if !encoding.unwrapped() {
        return unpack(input, remaining);
    }
    let bytes = input.bytes()?;
    if bytes.len() != *remaining || bytes.len() > MAX_STREAM_BYTES {
        return Err(corrupt("AMAX unwrapped length"));
    }
    *remaining = 0;
    Ok(std::borrow::Cow::Borrowed(bytes))
}

fn invalid(_: InvalidData) -> Error {
    corrupt("AMAX FastLanes payload")
}

pub(crate) fn string_matches(
    bytes: &[u8],
    page: DecodePage,
    needle: &[u8],
    prefix: bool,
) -> Result<TypedColumn> {
    decode_with(bytes, page, |src, encoding, _, count| {
        let (matches, _) = match encoding {
            Encoding::DictFsst12 => {
                let col = DictFsst12Column::open(src).map_err(invalid)?;
                if col.row_count() != count {
                    return Err(corrupt("AMAX dictionary count"));
                }
                if prefix {
                    col.filter_prefix(needle)
                } else {
                    col.filter_eq(needle)
                }
            }
            Encoding::Fsst12Strings => {
                let col = Fsst12PrefixColumn::open(src).map_err(invalid)?;
                if col.row_count() != count {
                    return Err(corrupt("AMAX FSST count"));
                }
                if prefix {
                    col.filter_prefix(needle)
                } else {
                    col.filter_eq(needle)
                }
            }
            _ => return Err(corrupt("AMAX filter encoding")),
        }
        .map_err(invalid)?;
        let mut bits = vec![0; count.div_ceil(8)];
        for i in matches {
            bits[i as usize / 8] |= 1 << (i % 8);
        }
        Ok(TypedValues::Bool(bits))
    })
}

pub(crate) fn decode(bytes: &[u8], page: DecodePage) -> Result<TypedColumn> {
    decode_with(bytes, page, decode_values)
}

fn decode_with(
    bytes: &[u8],
    page: DecodePage,
    decode_values: impl FnOnce(&[u8], Encoding, Option<VariantTag>, usize) -> Result<TypedValues>,
) -> Result<TypedColumn> {
    let mut input = Input(check_crc(bytes)?);
    if page.levels.uses_ad(usize::from(page.max_rep)) {
        return decode_ad(&mut input, page, decode_values);
    }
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
    let values = value_stream(&mut input, &mut remaining, page.encoding)?;
    if remaining != 0 {
        return Err(corrupt("AMAX raw page length"));
    }
    input.finish()?;
    let mut def = RunReader::new(&defs);
    let mut rep = reps.as_deref().map(RunReader::new);
    let mut coords = Input(coords.as_deref().unwrap_or_default());
    let dense = page.max_rep == 0 && page.count == page.rows;
    let mut column = Layout::new(page.rows, page.max_rep, dense);
    if dense {
        if entries != page.rows {
            return Err(corrupt("AMAX dense entry count"));
        }
        def.check_constant(entries, page.max_def)?;
        return Ok(column.finish(decode_values(
            &values,
            page.encoding,
            page.kind,
            page.count,
        )?));
    }
    let mut previous = vec![0; usize::from(page.max_rep)];
    let mut current = previous.clone();
    let mut row = 0;
    let mut present = false;
    let mut count = 0;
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
        column.push(row - 1, &current);
        count += 1;
        std::mem::swap(&mut previous, &mut current);
        present = true;
    }
    if row != page.rows || count != page.count {
        return Err(corrupt("AMAX row or value count"));
    }
    def.finish()?;
    if let Some(rep) = rep {
        rep.finish()?;
    }
    coords.finish()?;
    Ok(column.finish(decode_values(
        &values,
        page.encoding,
        page.kind,
        page.count,
    )?))
}

fn decode_ad(
    input: &mut Input<'_>,
    page: DecodePage,
    decode_values: impl FnOnce(&[u8], Encoding, Option<VariantTag>, usize) -> Result<TypedValues>,
) -> Result<TypedColumn> {
    let depth = usize::from(page.max_rep);
    if depth > MAX_DEPTH || page.count > MAX_ENTRIES {
        return Err(corrupt("AMAX AD depth or value count"));
    }
    let mut remaining = page.raw_size;
    let levels = unpack(input, &mut remaining)?;
    let values = value_stream(input, &mut remaining, page.encoding)?;
    if remaining != 0 || !input.0.is_empty() {
        return Err(corrupt("AMAX AD page length"));
    }
    let values = decode_values(&values, page.encoding, page.kind, page.count)?;
    let mut runs = RunReader::new(&levels);
    let mut coordinates = [0u32; MAX_DEPTH];
    let coords = &mut coordinates[..depth];
    let mut layout = Layout::new(page.rows, page.max_rep, false);
    let mut row = 0usize;
    let mut emitted = 0;
    while !runs.input.0.is_empty() {
        let (symbol, count) = runs.read_run()?;
        let symbol = usize::from(symbol);
        if row == page.rows || symbol > depth + 1 {
            return Err(corrupt("AMAX AD row or symbol"));
        }
        if symbol == 0 {
            if count > page.rows - row {
                return Err(corrupt("AMAX AD row count"));
            }
            row += count;
            // Layout fills the skipped offsets when the next row emits
            // values or when the page ends.
            coords.fill(0);
            continue;
        }
        let axis = (symbol - 1).min(depth - 1);
        let advance = u32::try_from(count).map_err(|_| corrupt("AMAX coordinate overflow"))?;
        let end = coords[axis]
            .checked_add(advance)
            .ok_or_else(|| corrupt("AMAX coordinate overflow"))?;
        if symbol == depth + 1 {
            if count > page.count - emitted {
                return Err(corrupt("AMAX AD value count"));
            }
            layout.push_consecutive(row, coords, end);
            emitted += count;
        } else {
            coords[axis + 1..].fill(0);
        }
        coords[axis] = end;
    }
    if row != page.rows || emitted != page.count {
        return Err(corrupt("AMAX AD row or value count"));
    }
    Ok(layout.finish(values))
}

/// Count structural frames without decompressing their payloads.
pub(crate) fn structure_bytes(
    bytes: &[u8],
    mut raw_size: usize,
    depth: u8,
    levels: LevelEncoding,
) -> Result<(usize, usize)> {
    let mut input = Input(check_crc(bytes)?);
    let count = if levels.uses_ad(usize::from(depth)) {
        1
    } else {
        input.len()?; // Legacy entry count, outside the stream frames.
        if depth == 0 { 1 } else { 3 }
    };
    let start = input.0.len();
    let total_raw = raw_size;
    for _ in 0..count {
        packed_stream(&mut input, &mut raw_size)?;
    }
    Ok((total_raw - raw_size, start - input.0.len()))
}

pub(crate) fn decode_values(
    bytes: &[u8],
    encoding: Encoding,
    kind: Option<VariantTag>,
    count: usize,
) -> Result<TypedValues> {
    let mut input = Input(bytes);
    let min_bytes = match encoding {
        Encoding::LevelsOnly
        | Encoding::FastLanesInt
        | Encoding::DictFsst12
        | Encoding::Fsst12Strings => 0,
        Encoding::Bits => count.div_ceil(8),
        Encoding::Float => count * size_of::<f64>(),
        _ => count,
    };
    if bytes.len() < min_bytes {
        return Err(corrupt("AMAX value count"));
    }
    let values = match encoding {
        Encoding::LevelsOnly => TypedValues::LevelsOnly(kind.unwrap()),
        Encoding::Bits => TypedValues::Bool(input.take(min_bytes)?.to_vec()),
        Encoding::FastLanesInt => {
            let mut values = Vec::with_capacity(count);
            FastLanesI64::decode_i64_slice(bytes, count, &mut values).map_err(invalid)?;
            return Ok(TypedValues::Int64(values));
        }
        Encoding::Fsst12Strings => {
            let col = Fsst12PrefixColumn::open(bytes).map_err(invalid)?;
            if col.row_count() != count {
                return Err(corrupt("AMAX FSST count"));
            }
            let (data, offsets) = col.to_flat_bytes().map_err(invalid)?;
            let flat = FlatBytes::from_strings(data, offsets)?;
            return Ok(if kind == Some(VariantTag::Number) {
                TypedValues::FlatNumbers(flat)
            } else {
                TypedValues::FlatStrings(flat)
            });
        }
        Encoding::DictFsst12 => {
            let col = DictFsst12Column::open(bytes).map_err(invalid)?;
            if col.row_count() != count {
                return Err(corrupt("AMAX dictionary count"));
            }
            let (data, offsets, codes) = col.decode_to_dict().map_err(invalid)?;
            let dict = DictBytes::new(FlatBytes::from_strings(data, offsets)?, codes);
            return Ok(if kind == Some(VariantTag::Number) {
                TypedValues::DictNumbers(dict)
            } else {
                TypedValues::DictStrings(dict)
            });
        }
        Encoding::Delta => {
            let mut values = Vec::with_capacity(count);
            let mut last = 0i64;
            for _ in 0..count {
                let n = input.var()?;
                last = last.wrapping_add((n >> 1) as i64 ^ -((n & 1) as i64));
                values.push(last);
            }
            TypedValues::Int64(values)
        }
        Encoding::Float => {
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                let value = f64::from_le_bytes(input.fixed()?);
                if !value.is_finite() {
                    return Err(corrupt("AMAX non-finite float"));
                }
                values.push(value);
            }
            TypedValues::Float64(values)
        }
        Encoding::Strings | Encoding::Overflow => {
            let mut values = FlatBytes::new(count, bytes.len() - count);
            for _ in 0..count {
                let bytes = if encoding == Encoding::Overflow {
                    input.bytes()?
                } else {
                    input.string()?.as_bytes()
                };
                values.push(bytes);
            }
            match (encoding, kind) {
                (Encoding::Overflow, _) => TypedValues::LegacyOverflow(values),
                (_, Some(VariantTag::Number)) => TypedValues::FlatNumbers(values),
                _ => TypedValues::FlatStrings(values),
            }
        }
        Encoding::Dictionary => {
            let len = input.len()?;
            if !(1..=256).contains(&len) || input.0.len() < len + count {
                return Err(corrupt("AMAX dictionary size"));
            }
            let mut flat = FlatBytes::new(len, input.0.len() - len - count);
            for _ in 0..len {
                flat.push(input.string()?.as_bytes());
            }
            let codes = input.take(count)?;
            if codes.iter().any(|&code| usize::from(code) >= len) {
                return Err(corrupt("AMAX dictionary code"));
            }
            let dict = DictBytes::new(flat, codes.iter().copied().map(u32::from).collect());
            if kind == Some(VariantTag::Number) {
                TypedValues::DictNumbers(dict)
            } else {
                TypedValues::DictStrings(dict)
            }
        }
        Encoding::ArrayLengths => {
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                values.push(u32::try_from(input.var()?).map_err(|_| corrupt("AMAX array length"))?);
            }
            TypedValues::ArrayLengths(values)
        }
    };
    input.finish()?;
    Ok(values)
}
