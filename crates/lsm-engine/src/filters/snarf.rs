use super::bits::Bits;
use super::{PointFilter, RangeFilter, numeric_range};
use crate::{Result, error::corrupt, format::Decoder};

pub const BLOCK_KEYS: usize = 256;

pub(super) struct Cdf {
    knots: Vec<(u64, u64)>,
}

impl Cdf {
    pub fn train(keys: &[u64], rice_bits: usize) -> Self {
        let mut knots = Vec::with_capacity(keys.len().div_ceil(BLOCK_KEYS) + 1);
        for (i, &key) in keys.iter().enumerate().step_by(BLOCK_KEYS) {
            knots.push((key, (i as u64) << rice_bits));
        }
        if let Some((&key, rest)) = keys.split_last()
            && knots.last().is_some_and(|&(k, _)| k != key)
        {
            knots.push((key, (rest.len() as u64) << rice_bits));
        }
        Self { knots }
    }

    pub fn position(&self, key: u64) -> u64 {
        let i = self.knots.partition_point(|&(k, _)| k <= key);
        match (
            i.checked_sub(1).and_then(|j| self.knots.get(j)),
            self.knots.get(i),
        ) {
            (Some(&(left, base)), Some(&(right, end))) => {
                let numerator = u128::from(key - left) * u128::from(end - base);
                base + (numerator / u128::from(right - left)) as u64
            }
            (Some(&(_, pos)), None) => pos,
            _ => 0,
        }
    }

    pub fn heap_bytes(&self) -> usize {
        self.knots.capacity() * size_of::<(u64, u64)>()
    }
}

/// Golomb coding with a power-of-two divisor. The unary code stores gaps
/// between position quotients. The packed array stores position remainders
/// and optional KSE IDs.
pub(super) struct GolombBlock {
    pub base: u64,
    pub last: u64,
    payload_start: usize,
    data: Bits,
    len: u16,
    rice_bits: u8,
    tag_bits: u8,
}

impl GolombBlock {
    pub fn encode(entries: &[(u64, u32)], rice_bits: usize) -> Self {
        let base = entries[0].0;
        let last = entries[entries.len() - 1].0;
        let max_tag = entries.iter().map(|&(_, tag)| tag).max().unwrap_or(0);
        let tag_bits = (u32::BITS - max_tag.leading_zeros()) as usize;
        let mut data = Bits::default();
        // Quotients, then a contiguous payload of remainders and KSE IDs.
        let mut previous = base >> rice_bits;
        for &(position, _) in entries {
            let quotient = position >> rice_bits;
            data.zeros((quotient - previous) as usize);
            data.push(1, 1);
            previous = quotient;
        }
        let payload_start = data.len();
        for &(position, tag) in entries {
            data.push(position & ((1 << rice_bits) - 1), rice_bits);
            data.push(u64::from(tag), tag_bits);
        }
        data.shrink();
        Self {
            base,
            last,
            data,
            payload_start,
            len: entries.len() as u16,
            rice_bits: rice_bits as u8,
            tag_bits: tag_bits as u8,
        }
    }

    pub fn entries(&self) -> impl Iterator<Item = (u64, u32)> + '_ {
        let rice_bits = usize::from(self.rice_bits);
        let mut quotient = self.base >> rice_bits;
        let mut bit = 0;
        let tag_bits = usize::from(self.tag_bits);
        (0..usize::from(self.len)).map(move |i| {
            let next = self.data.next_one(bit).expect("encoded quotient");
            let start = self.payload_start + i * (rice_bits + tag_bits);
            quotient += (next - bit) as u64;
            let position = (quotient << rice_bits) | self.data.get(start, rice_bits);
            bit = next + 1;
            (position, self.data.get(start + rice_bits, tag_bits) as u32)
        })
    }

    pub fn heap_bytes(&self) -> usize {
        self.data.memory_bytes()
    }

    fn encode_wire(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.base.to_le_bytes());
        out.extend_from_slice(&self.last.to_le_bytes());
        out.extend_from_slice(&self.len.to_le_bytes());
        out.extend_from_slice(&[self.rice_bits, self.tag_bits]);
        out.extend_from_slice(&(self.payload_start as u32).to_le_bytes());
        out.extend_from_slice(&(self.data.len() as u32).to_le_bytes());
        out.extend_from_slice(&(self.data.words().len() as u32).to_le_bytes());
        for word in self.data.words() {
            out.extend_from_slice(&word.to_le_bytes());
        }
    }

    const WIRE_HEADER: usize = 32;

    fn decode_wire(input: &mut Decoder<'_>) -> Result<Self> {
        let base = input.u64()?;
        let last = input.u64()?;
        let len = u16::from_le_bytes(input.take(2)?.try_into().unwrap());
        let rice_bits = input.u8()?;
        let tag_bits = input.u8()?;
        let payload_start = input.u32()? as usize;
        let bit_len = input.u32()? as usize;
        let word_count = input.u32()? as usize;
        let count = usize::from(len);
        let width = usize::from(rice_bits) + usize::from(tag_bits);
        if !(1..=BLOCK_KEYS).contains(&count)
            || !(1..=32).contains(&rice_bits)
            || tag_bits > 32
            || base > last
            || (last >> rice_bits) - (base >> rice_bits)
                != (payload_start as u64).saturating_sub(count as u64)
            || payload_start < count
            || payload_start.checked_add(count * width) != Some(bit_len)
            || word_count != bit_len.div_ceil(64)
            || word_count > input.remaining_len() / 8
        {
            return Err(corrupt("invalid SNARF block shape"));
        }
        let words = (0..word_count)
            .map(|_| input.u64())
            .collect::<Result<Vec<_>>>()?;
        if !bit_len.is_multiple_of(64) && words[word_count - 1] >> (bit_len % 64) != 0 {
            return Err(corrupt("invalid SNARF padding"));
        }
        let block = Self {
            base,
            last,
            payload_start,
            data: Bits::from_words(words, bit_len),
            len,
            rice_bits,
            tag_bits,
        };
        block.validate_entries()?;
        Ok(block)
    }

    fn validate_entries(&self) -> Result<()> {
        let mut bit = 0;
        let mut previous = None;
        let mut quotient = self.base >> self.rice_bits;
        let rice_bits = usize::from(self.rice_bits);
        let width = rice_bits + usize::from(self.tag_bits);
        for i in 0..usize::from(self.len) {
            let next = self
                .data
                .next_one(bit)
                .filter(|&next| next < self.payload_start)
                .ok_or_else(|| corrupt("truncated SNARF quotient"))?;
            quotient += (next - bit) as u64;
            let remainder = self.data.get(self.payload_start + i * width, rice_bits);
            let position = (quotient << rice_bits) | remainder;
            if previous.map_or(position != self.base, |last| position <= last) {
                return Err(corrupt("invalid SNARF position order"));
            }
            previous = Some(position);
            bit = next + 1;
        }
        if bit != self.payload_start || previous != Some(self.last) {
            return Err(corrupt("invalid SNARF block end"));
        }
        Ok(())
    }
}

pub(super) fn rice_width(bits_per_key: f64) -> usize {
    // CDF knots, block headers and unary gap quotients also occupy space.
    (bits_per_key.floor() as usize)
        .saturating_sub(6)
        .clamp(1, 32)
}

pub struct Snarf {
    model: Cdf,
    blocks: Vec<GolombBlock>,
    bounds: Option<(u64, u64)>,
}

impl Snarf {
    pub fn build(sorted_keys: &[u64], bits_per_key: f64) -> Self {
        assert!(
            sorted_keys.windows(2).all(|w| w[0] < w[1]),
            "SNARF requires sorted unique keys"
        );
        let width = rice_width(bits_per_key);
        let model = Cdf::train(sorted_keys, width);
        let mut blocks = Vec::with_capacity(sorted_keys.len().div_ceil(BLOCK_KEYS));
        let mut entries = Vec::with_capacity(BLOCK_KEYS);
        let mut previous = None;
        for &key in sorted_keys {
            let position = model.position(key);
            if previous.replace(position) == Some(position) {
                continue;
            }
            entries.push((position, 0));
            if entries.len() == BLOCK_KEYS {
                blocks.push(GolombBlock::encode(&entries, width));
                entries.clear();
            }
        }
        if !entries.is_empty() {
            blocks.push(GolombBlock::encode(&entries, width));
        }
        blocks.shrink_to_fit();
        let bounds = sorted_keys
            .first()
            .zip(sorted_keys.last())
            .map(|(&lo, &hi)| (lo, hi));
        Self {
            model,
            blocks,
            bounds,
        }
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.push(u8::from(self.bounds.is_some()));
        if let Some((min, max)) = self.bounds {
            out.extend_from_slice(&min.to_le_bytes());
            out.extend_from_slice(&max.to_le_bytes());
        }
        out.extend_from_slice(&(self.model.knots.len() as u32).to_le_bytes());
        for &(key, position) in &self.model.knots {
            out.extend_from_slice(&key.to_le_bytes());
            out.extend_from_slice(&position.to_le_bytes());
        }
        out.extend_from_slice(&(self.blocks.len() as u32).to_le_bytes());
        for block in &self.blocks {
            block.encode_wire(out);
        }
    }

    pub(crate) fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let bounds = match input.u8()? {
            0 => None,
            1 => Some((input.u64()?, input.u64()?)),
            _ => return Err(corrupt("invalid SNARF bounds flag")),
        };
        let count = input.u32()? as usize;
        if count > input.remaining_len() / 16 {
            return Err(corrupt("invalid SNARF knot count"));
        }
        let knots = (0..count)
            .map(|_| Ok((input.u64()?, input.u64()?)))
            .collect::<Result<Vec<_>>>()?;
        let count = input.u32()? as usize;
        if count > input.remaining_len() / GolombBlock::WIRE_HEADER {
            return Err(corrupt("invalid SNARF block count"));
        }
        let blocks = (0..count)
            .map(|_| GolombBlock::decode_wire(input))
            .collect::<Result<Vec<_>>>()?;
        let valid = match bounds {
            None => knots.is_empty() && blocks.is_empty(),
            Some((min, max)) => {
                knots.first() == Some(&(min, 0))
                    && knots.last().is_some_and(|&(key, pos)| {
                        key == max && blocks.last().is_some_and(|block| block.last == pos)
                    })
                    && knots.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 < w[1].1)
                    && blocks.first().is_some_and(|block| block.base == 0)
                    && blocks.windows(2).all(|w| {
                        w[0].last < w[1].base
                            && w[0].rice_bits == w[1].rice_bits
                            && usize::from(w[0].len) == BLOCK_KEYS
                    })
            }
        };
        if !valid || input.remaining_len() != 0 {
            return Err(corrupt("invalid SNARF model or trailing bytes"));
        }
        Ok(Self {
            model: Cdf { knots },
            blocks,
            bounds,
        })
    }
}

impl PointFilter for Snarf {
    fn may_contain_u64(&self, key: u64) -> bool {
        self.may_contain_range_u64(key, key)
    }

    fn may_contain_bytes(&self, key: &[u8]) -> bool {
        <[u8; 8]>::try_from(key).is_ok_and(|key| self.may_contain_u64(u64::from_be_bytes(key)))
    }

    fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.model.heap_bytes()
            + self.blocks.capacity() * size_of::<GolombBlock>()
            + self
                .blocks
                .iter()
                .map(GolombBlock::heap_bytes)
                .sum::<usize>()
    }
}

impl RangeFilter for Snarf {
    fn may_contain_range_bytes(&self, low: &[u8], high: &[u8]) -> bool {
        numeric_range(low, high).is_some_and(|(lo, hi)| self.may_contain_range_u64(lo, hi))
    }

    fn may_contain_range_u64(&self, low: u64, high: u64) -> bool {
        if low > high
            || !self
                .bounds
                .is_some_and(|(min, max)| low <= max && high >= min)
        {
            return false;
        }
        let lo = self.model.position(low);
        let hi = self.model.position(high);
        let index = self.blocks.partition_point(|block| block.last < lo);
        self.blocks.get(index).is_some_and(|block| {
            block.base <= hi
                && (block.base >= lo
                    || block
                        .entries()
                        .find(|&(p, _)| p >= lo)
                        .is_some_and(|(p, _)| p <= hi))
        })
    }
}
