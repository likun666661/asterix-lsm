//! Full blocks store stripes of 1024 bits. The short last block is a
//! contiguous little-endian bitstream. A trailing directory contains one
//! u32 byte offset per block after the first (length is known externally).
use crate::{InvalidData, Result, read32, take};

pub const BLOCK: usize = 1024;
pub const FLS_ORDER: [usize; 8] = [0, 4, 2, 6, 1, 5, 3, 7];

fn index(row: usize) -> usize {
    FLS_ORDER[row / 8] * 16 + row % 8 * 128
}

fn encode_blocks<T>(values: &[T], out: &mut Vec<u8>, encode: impl Fn(&[T], &mut Vec<u8>)) {
    let start = out.len();
    let mut offsets = Vec::new();
    for (i, block) in values.chunks(BLOCK).enumerate() {
        if i > 0 {
            offsets.push(u32::try_from(out.len() - start).expect("column exceeds 4 GiB"));
        }
        encode(block, out);
    }
    for offset in offsets {
        out.extend(offset.to_le_bytes());
    }
}

fn block(src: &[u8], len: usize, i: usize) -> Result<&[u8]> {
    let count = len.div_ceil(BLOCK);
    if i >= count {
        return Err(InvalidData);
    }
    let end = src.len().checked_sub((count - 1) * 4).ok_or(InvalidData)?;
    let offset = |n: usize| match n {
        0 => Ok(0),
        _ if n == count => Ok(end),
        _ => read32(&mut &src[end + 4 * (n - 1)..]),
    };
    src[..end]
        .get(offset(i)?..offset(i + 1)?)
        .ok_or(InvalidData)
}

fn pack_tail(values: impl Iterator<Item = u64>, bw: usize, out: &mut Vec<u8>) {
    let (mut bits, mut used) = (0u128, 0);
    for v in values {
        bits |= u128::from(v) << used;
        used += bw;
        while used >= 8 {
            out.push(bits as u8);
            bits >>= 8;
            used -= 8;
        }
    }
    if used > 0 {
        out.push(bits as u8);
    }
}

fn tail(src: &[u8], n: usize, bw: usize) -> impl Iterator<Item = u64> + '_ {
    let mut bytes = src.iter();
    let (mut bits, mut used) = (0u128, 0);
    (0..n).map(move |_| {
        while used < bw {
            bits |= u128::from(*bytes.next().unwrap()) << used;
            used += 8;
        }
        let value = bits & ((1u128 << bw) - 1);
        bits >>= bw;
        used -= bw;
        value as u64
    })
}

// Only the width dispatch is dynamic. Each shift, mask and straddling
// word decision is shared by every lane in the inner loop.
macro_rules! kernel {
    ($module:ident, $ty:ty, $($width:literal),+) => {
        mod $module {
            use super::*;
            const BITS: usize = <$ty>::BITS as usize;
            const LANES: usize = BLOCK / BITS;

            pub(super) fn pack(values: &[$ty; BLOCK], bw: usize, out: &mut Vec<u8>) {
                match bw {
                    0 => (),
                    $($width => pack_fixed::<$width>(values, out),)+
                    _ => unreachable!(),
                }
            }

            fn pack_fixed<const W: usize>(values: &[$ty; BLOCK], out: &mut Vec<u8>) {
                let mut packed = [0 as $ty; BLOCK];
                for row in 0..BITS {
                    let at = row * W / BITS * LANES;
                    let shift = row * W % BITS;
                    let stripe = &values[index(row)..][..LANES];
                    for lane in 0..LANES {
                        packed[at + lane] |= stripe[lane] << shift;
                    }
                    if shift + W > BITS {
                        for lane in 0..LANES {
                            packed[at + LANES + lane] = stripe[lane] >> (BITS - shift);
                        }
                    }
                }
                out.reserve(W * 128);
                for word in &packed[..W * LANES] {
                    out.extend(word.to_le_bytes());
                }
            }

            pub(super) fn unpack(src: &[u8], bw: usize, base: $ty, dst: &mut [$ty; BLOCK]) {
                match bw {
                    0 => dst.fill(base),
                    $($width => unpack_fixed::<$width>(src, base, dst),)+
                    _ => unreachable!(),
                }
            }

            fn unpack_fixed<const W: usize>(src: &[u8], base: $ty, dst: &mut [$ty; BLOCK]) {
                let (words, _) = src.as_chunks::<{size_of::<$ty>()}>();
                let mask = <$ty>::MAX >> (BITS - W);
                for row in 0..BITS {
                    let at = row * W / BITS * LANES;
                    let shift = row * W % BITS;
                    let dst = &mut dst[index(row)..][..LANES];
                    let lo = &words[at..][..LANES];
                    if shift + W > BITS {
                        let hi = &words[at + LANES..][..LANES];
                        for lane in 0..LANES {
                            let v = (<$ty>::from_le_bytes(lo[lane]) >> shift)
                                | (<$ty>::from_le_bytes(hi[lane]) << (BITS - shift));
                            dst[lane] = base.wrapping_add(v & mask);
                        }
                    } else {
                        for lane in 0..LANES {
                            let v = <$ty>::from_le_bytes(lo[lane]) >> shift;
                            dst[lane] = base.wrapping_add(v & mask);
                        }
                    }
                }
            }

            /// Read one lane from a validated full block or contiguous tail.
            pub(super) fn get(src: &[u8], full: bool, w: usize, r: usize) -> $ty {
                if w == 0 { return 0; }
                let mask = <$ty>::MAX >> (BITS - w);
                if !full {
                    let byte = r * w / 8;
                    let mut buf = [0; 16];
                    let size = (src.len() - byte).min(16);
                    buf[..size].copy_from_slice(&src[byte..byte + size]);
                    return (u128::from_le_bytes(buf) >> (r * w % 8)) as $ty & mask;
                }
                // Remove the lane before applying the self-inverse permutation.
                let row = FLS_ORDER[(r % 128) / LANES * LANES / 16] * 8 + r / 128;
                let bit = row * w;
                let (words, _) = src.as_chunks::<{size_of::<$ty>()}>();
                let at = bit / BITS * LANES + r % LANES;
                let shift = bit % BITS;
                let mut v = <$ty>::from_le_bytes(words[at]) >> shift;
                if shift + w > BITS {
                    v |= <$ty>::from_le_bytes(words[at + LANES]) << (BITS - shift);
                }
                v & mask
            }
        }
    }
}
kernel!(
    words32, u32, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
    23, 24, 25, 26, 27, 28, 29, 30, 31, 32
);
kernel!(
    words64, u64, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
    23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46,
    47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64
);

pub struct FastLanesU32;
impl FastLanesU32 {
    pub fn encode_u32_slice(values: &[u32], out: &mut Vec<u8>) {
        encode_blocks(values, out, |v, out| {
            let base = *v.iter().min().unwrap();
            let bw = 32 - (*v.iter().max().unwrap() - base).leading_zeros();
            out.extend(base.to_le_bytes());
            out.push(bw as u8);
            if v.len() == BLOCK {
                words32::pack(&std::array::from_fn(|i| v[i] - base), bw as usize, out);
            } else {
                pack_tail(v.iter().map(|x| u64::from(x - base)), bw as usize, out);
            }
        });
    }

    fn visit(src: &[u8], len: usize, mut f: impl FnMut(usize, &[u32]) -> Result<()>) -> Result<()> {
        if len == 0 && !src.is_empty() {
            return Err(InvalidData);
        }
        let mut buf = [0; BLOCK];
        for i in 0..len.div_ceil(BLOCK) {
            let mut s = block(src, len, i)?;
            let n = (len - i * BLOCK).min(BLOCK);
            let base = read32(&mut s)? as u32;
            let bw = take(&mut s, 1)?[0] as usize;
            if bw > 32 || s.len() != (n * bw).div_ceil(8) {
                return Err(InvalidData);
            }
            if n == BLOCK {
                words32::unpack(s, bw, base, &mut buf);
            } else {
                for (x, v) in buf.iter_mut().zip(tail(s, n, bw)) {
                    *x = base.wrapping_add(v as u32);
                }
            }
            f(i * BLOCK, &buf[..n])?;
        }
        Ok(())
    }
    pub fn decode_u32_slice(src: &[u8], len: usize, out: &mut Vec<u32>) -> Result<()> {
        Self::visit(src, len, |_, v| {
            out.extend_from_slice(v);
            Ok(())
        })
    }
    pub fn filter_u32_in_bitmap(
        src: &[u8],
        len: usize,
        match_bits: &[u64],
        out_rows: &mut Vec<u32>,
    ) -> Result<()> {
        Self::visit(src, len, |start, v| {
            for (i, &id) in v.iter().enumerate() {
                if match_bits.get((id >> 6) as usize).ok_or(InvalidData)? & (1 << (id & 63)) != 0 {
                    out_rows.push((start + i) as u32);
                }
            }
            Ok(())
        })
    }
    pub fn get_u32(src: &[u8], len: usize, row: usize) -> Result<u32> {
        if row >= len {
            return Err(InvalidData);
        }
        let mut s = block(src, len, row / BLOCK)?;
        let n = (len - row / BLOCK * BLOCK).min(BLOCK);
        let base = read32(&mut s)? as u32;
        let w = take(&mut s, 1)?[0] as usize;
        if w > 32 || s.len() != (n * w).div_ceil(8) {
            return Err(InvalidData);
        }
        Ok(base.wrapping_add(words32::get(s, n == BLOCK, w, row % BLOCK)))
    }
}

pub struct FastLanesI64;
impl FastLanesI64 {
    pub fn encode_i64_slice(values: &[i64], out: &mut Vec<u8>) {
        encode_blocks(values, out, |v, out| {
            let base = *v.iter().min().unwrap();
            let bw = (64
                - v.iter()
                    .max()
                    .unwrap()
                    .wrapping_sub(base)
                    .cast_unsigned()
                    .leading_zeros()) as usize;
            if v.len() != BLOCK {
                out.push(bw as u8);
                out.extend(base.to_le_bytes());
                pack_tail(v.iter().map(|x| x.wrapping_sub(base) as u64), bw, out);
                return;
            }
            let mut deltas = [0; BLOCK];
            let mut union = 0;
            for i in 16..BLOCK {
                let d = v[i].wrapping_sub(v[i - 16]);
                deltas[i] = ((d as u64) << 1) ^ ((d >> 63) as u64);
                union |= deltas[i];
            }
            let dbw = (64 - union.leading_zeros()) as usize;
            // One saved bit per value pays for the extra 15 bases.
            if dbw < bw {
                out.push(0x80 | dbw as u8);
                for x in &v[..16] {
                    out.extend(x.to_le_bytes());
                }
                words64::pack(&deltas, dbw, out);
            } else {
                out.push(bw as u8);
                out.extend(base.to_le_bytes());
                words64::pack(
                    &std::array::from_fn(|i| v[i].wrapping_sub(base) as u64),
                    bw,
                    out,
                );
            }
        });
    }
    fn parts(mut s: &[u8], n: usize) -> Result<(usize, &[u8], &[u8])> {
        let tag = take(&mut s, 1)?[0];
        let delta = tag & 128 != 0;
        let w = (tag & 127) as usize;
        let bases = take(&mut s, if delta { 128 } else { 8 })?;
        if w > 64 || s.len() != (n * w).div_ceil(8) || (delta && n != BLOCK) {
            return Err(InvalidData);
        }
        Ok((w, bases, s))
    }

    fn decode_block(s: &[u8], dst: &mut [i64]) -> Result<()> {
        let (w, bases, s) = Self::parts(s, dst.len())?;
        let delta = bases.len() == 128;
        let base = |i: usize| u64::from_le_bytes(bases[i * 8..][..8].try_into().unwrap());
        if dst.len() != BLOCK {
            let n = dst.len();
            for (x, v) in dst.iter_mut().zip(tail(s, n, w)) {
                *x = base(0).wrapping_add(v) as i64;
            }
            return Ok(());
        }
        let mut buf = [0; BLOCK];
        words64::unpack(s, w, if delta { 0 } else { base(0) }, &mut buf);
        if delta {
            let mut prev: [u64; 16] = std::array::from_fn(base);
            for stripe in buf.as_chunks_mut::<16>().0 {
                for lane in 0..16 {
                    let z = stripe[lane];
                    prev[lane] = prev[lane].wrapping_add((z >> 1) ^ 0u64.wrapping_sub(z & 1));
                    stripe[lane] = prev[lane];
                }
            }
        }
        for (x, v) in dst.iter_mut().zip(buf) {
            *x = v as i64;
        }
        Ok(())
    }
    pub fn decode_i64_slice(src: &[u8], len: usize, out: &mut Vec<i64>) -> Result<()> {
        if len == 0 && !src.is_empty() {
            return Err(InvalidData);
        }
        for i in 0..len.div_ceil(BLOCK) {
            let s = block(src, len, i)?;
            let start = out.len();
            out.resize(start + (len - i * BLOCK).min(BLOCK), 0);
            Self::decode_block(s, &mut out[start..])?;
        }
        Ok(())
    }
    pub fn get_i64(src: &[u8], len: usize, row: usize) -> Result<i64> {
        if row >= len {
            return Err(InvalidData);
        }
        let i = row / BLOCK;
        let n = (len - i * BLOCK).min(BLOCK);
        let r = row % BLOCK;
        let (w, bases, data) = Self::parts(block(src, len, i)?, n)?;
        if bases.len() == 8 {
            let base = u64::from_le_bytes(bases.try_into().unwrap());
            return Ok(base.wrapping_add(words64::get(data, n == BLOCK, w, r)) as i64);
        }
        // Only the requested lane, including its initial zero delta.
        let lane = r % 16;
        let mut v = u64::from_le_bytes(bases[lane * 8..][..8].try_into().unwrap());
        for pos in (lane..=r).step_by(16) {
            let z = words64::get(data, true, w, pos);
            v = v.wrapping_add((z >> 1) ^ 0u64.wrapping_sub(z & 1));
        }
        Ok(v as i64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permutation_is_bijective_at_both_lane_widths() {
        for lanes in [16, 32] {
            let mut seen = [false; BLOCK];
            for stripe in 0..BLOCK / lanes {
                for lane in 0..lanes {
                    let r = index(stripe) + lane;
                    assert!(!seen[r]);
                    seen[r] = true;
                }
            }
            assert!(seen.into_iter().all(|x| x));
        }
    }

    #[test]
    fn blocks_choose_modes_independently() {
        let mut values = vec![-9; BLOCK];
        values.extend((0..BLOCK as i64).map(|i| i * 1000));
        values.extend([i64::MIN, i64::MAX]);
        let mut bytes = vec![];
        FastLanesI64::encode_i64_slice(&values, &mut bytes);
        assert_eq!(block(&bytes, values.len(), 0).unwrap()[0], 0);
        assert_eq!(block(&bytes, values.len(), 1).unwrap()[0], 128 | 15);
        assert_eq!(block(&bytes, values.len(), 2).unwrap()[0], 64);
        for (i, v) in values.iter().enumerate() {
            assert_eq!(FastLanesI64::get_i64(&bytes, values.len(), i).unwrap(), *v);
        }
        let end = bytes.len();
        bytes[end - 4..].fill(255);
        assert!(FastLanesI64::decode_i64_slice(&bytes, values.len(), &mut vec![]).is_err());
    }
}
