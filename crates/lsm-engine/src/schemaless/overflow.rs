//! _overflow is one variable-width column. Ingress spills compact JSON
//! subtrees. Compaction copies those frames and can append typed cells when
//! the output schema budget is smaller than the input schemas' union.

use super::wire::{Input, put_bytes, put_path, put_var};
use super::{Cell, JsonValue, PathStep, VariantTag, schema::StepRef};
use crate::{Result, error::corrupt};

const WORDS: usize = 256;
type Bits = [u64; WORDS];

#[derive(Clone, Default)]
pub(crate) struct OverflowIndex(Option<Box<[Bits; 2]>>);

impl OverflowIndex {
    pub fn insert(&mut self, path: &[StepRef<'_>]) {
        let bits = self.0.get_or_insert_with(|| Box::new([[0; WORDS]; 2]));
        let mut last = 0;
        for hash in hashes(path.iter().copied()) {
            last = hash;
            set(&mut bits[1], hash);
        }
        set(&mut bits[0], last);
    }

    pub fn may_affect(&self, path: &[PathStep], subtree: bool) -> bool {
        let Some(bits) = &self.0 else {
            return false;
        };
        let mut last = 0;
        for hash in hashes(path.iter().map(StepRef::from)) {
            if has(&bits[0], hash) {
                return true;
            }
            last = hash;
        }
        subtree && has(&bits[1], last)
    }

    pub fn union(&mut self, other: &Self) {
        if let Some(src) = &other.0 {
            let dst = self.0.get_or_insert_with(|| Box::new([[0; WORDS]; 2]));
            for (dst, src) in dst.iter_mut().flatten().zip(src.iter().flatten()) {
                *dst |= src;
            }
        }
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.push(u8::from(self.0.is_some()));
        if let Some(bits) = &self.0 {
            for word in bits.iter().flatten() {
                out.extend_from_slice(&word.to_le_bytes());
            }
        }
    }

    pub fn decode(input: &mut Input<'_>) -> Result<Self> {
        match input.byte()? {
            0 => Ok(Self(None)),
            1 => {
                let mut bits = Box::new([[0; WORDS]; 2]);
                for word in bits.iter_mut().flatten() {
                    *word = input.u64()?;
                }
                Ok(Self(Some(bits)))
            }
            _ => Err(corrupt("AMAX overflow index flag")),
        }
    }
}

fn hashes<'a>(steps: impl Iterator<Item = StepRef<'a>>) -> impl Iterator<Item = u64> {
    std::iter::once(0xa0761d6478bd642f).chain(steps.scan(0xa0761d6478bd642f_u64, |prefix, step| {
        let part = match step {
            StepRef::Field(name) => xxhash_rust::xxh3::xxh3_64(name.as_bytes()),
            StepRef::Each => 0xe7037ed1a0b428db,
        };
        *prefix = (*prefix ^ part)
            .wrapping_mul(0x9e3779b185ebca87)
            .rotate_left(29);
        Some(*prefix)
    }))
}

fn positions(hash: u64) -> impl Iterator<Item = usize> {
    [0, 16, 32, 48]
        .into_iter()
        .map(move |shift| ((hash >> shift) as usize) & (WORDS * 64 - 1))
}

fn set(bits: &mut Bits, hash: u64) {
    for i in positions(hash) {
        bits[i / 64] |= 1 << (i % 64);
    }
}

fn has(bits: &Bits, hash: u64) -> bool {
    positions(hash).all(|i| bits[i / 64] & (1 << (i % 64)) != 0)
}

fn header(out: &mut Vec<u8>, path: &[StepRef<'_>], coords: &[u32]) {
    put_path(out, path.len(), path.iter().copied());
    for &coord in coords {
        put_var(out, u64::from(coord));
    }
}

pub(crate) fn spill_json(
    out: &mut Vec<u8>,
    path: &[StepRef<'_>],
    coords: &[u32],
    value: &JsonValue,
) -> Result<()> {
    header(out, path, coords);
    out.push(255);
    let json = value.to_json()?;
    put_bytes(out, json.as_bytes());
    Ok(())
}

pub(crate) fn spill_cell(
    out: &mut Vec<u8>,
    path: &[StepRef<'_>],
    coords: &[u32],
    kind: VariantTag,
    cell: &Cell,
) {
    header(out, path, coords);
    out.push(kind as u8);
    match cell {
        Cell::Null | Cell::Object => {}
        Cell::Bool(v) => out.push(u8::from(*v)),
        Cell::Int64(v) => out.extend_from_slice(&v.to_le_bytes()),
        Cell::Float64(v) => out.extend_from_slice(&v.to_le_bytes()),
        Cell::Number(v) | Cell::Str(v) => put_bytes(out, v.as_bytes()),
        Cell::Array(len) => put_var(out, u64::from(*len)),
        Cell::Overflow(_) => unreachable!(),
    }
}

pub(crate) fn for_each_patch(
    bytes: &[u8],
    mut apply: impl FnMut(&[PathStep], &[u32], Patch<'_>) -> Result<()>,
) -> Result<()> {
    let mut input = Input(bytes);
    let mut coords = Vec::new();
    while !input.0.is_empty() {
        let path = input.path()?;
        coords.clear();
        for _ in path.iter().filter(|p| matches!(p, PathStep::Each)) {
            coords.push(
                u32::try_from(input.var()?).map_err(|_| corrupt("AMAX coordinate overflow"))?,
            );
        }
        let tag = input.byte()?;
        let value = if tag == 255 {
            Patch::Json(input.string()?)
        } else {
            Patch::Typed(match VariantTag::decode(tag)? {
                VariantTag::Null => Cell::Null,
                VariantTag::Bool => Cell::Bool(input.byte()? != 0),
                VariantTag::Int64 => Cell::Int64(i64::from_le_bytes(input.fixed()?)),
                VariantTag::Float64 => Cell::Float64(f64::from_le_bytes(input.fixed()?)),
                VariantTag::Number => Cell::Number(input.string()?.into()),
                VariantTag::Str => Cell::Str(input.string()?.into()),
                VariantTag::Object => Cell::Object,
                VariantTag::Array => Cell::Array(
                    u32::try_from(input.var()?).map_err(|_| corrupt("AMAX array length"))?,
                ),
            })
        };
        apply(&path, &coords, value)?;
    }
    Ok(())
}

pub(crate) enum Patch<'a> {
    Json(&'a str),
    Typed(Cell),
}

impl Patch<'_> {
    pub fn value(self) -> Result<JsonValue> {
        match self {
            Self::Json(text) => JsonValue::parse(text),
            Self::Typed(cell) => cell.to_json(),
        }
    }
}
