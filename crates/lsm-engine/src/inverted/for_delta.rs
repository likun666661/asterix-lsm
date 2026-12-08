//! Gap-minus-one bitpacking with independently seekable 128-document frames.
use roaring::RoaringBitmap;

use crate::error::corrupt;
use crate::format::Decoder;
use crate::{Error, Result};

pub const BLOCK_SIZE: usize = 128;

pub fn encode(docs: &[u32]) -> Result<Vec<u8>> {
    if docs.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(Error::InvalidConfig(
            "FOR-Delta requires strictly increasing ordinals",
        ));
    }
    let count = u32::try_from(docs.len()).map_err(|_| Error::Exhausted)?;
    let mut out = count.to_le_bytes().to_vec();
    for block in docs.chunks(BLOCK_SIZE) {
        let gaps = || block.windows(2).map(|pair| pair[1] - pair[0] - 1);
        let width = u32::BITS - gaps().max().unwrap_or(0).leading_zeros();
        out.extend_from_slice(&block[0].to_le_bytes());
        out.extend_from_slice(&block[block.len() - 1].to_le_bytes());
        out.extend_from_slice(&[block.len() as u8, width as u8]);
        let mut word = 0u64;
        let mut bits = 0;
        for gap in gaps() {
            word |= u64::from(gap) << bits;
            bits += width;
            if bits >= 64 {
                out.extend_from_slice(&word.to_le_bytes());
                bits -= 64;
                word = u64::from(gap) >> (width - bits);
            }
        }
        out.extend_from_slice(&word.to_le_bytes()[..bits.div_ceil(8) as usize]);
    }
    Ok(out)
}

#[derive(Clone, Copy)]
struct Block<'a> {
    first: u32,
    last: u32,
    count: usize,
    width: u32,
    packed: &'a [u8],
}

impl Block<'_> {
    fn decode(self, docs: &mut [u32; BLOCK_SIZE]) -> Result<()> {
        docs[0] = self.first;
        let mut words = self.packed.chunks(8).map(|chunk| {
            let mut bytes = [0; 8];
            bytes[..chunk.len()].copy_from_slice(chunk);
            u64::from_le_bytes(bytes)
        });
        let mut word = words.next().unwrap_or(0);
        let mut bits = 64;
        let mask = (1u64 << self.width) - 1;
        for i in 1..self.count {
            let mut gap = word & mask;
            if bits >= self.width {
                word >>= self.width;
                bits -= self.width;
            } else {
                word = words.next().unwrap();
                gap |= (word << bits) & mask;
                let used = self.width - bits;
                word >>= used;
                bits = 64 - used;
            }
            let gap = gap as u32;
            docs[i] = docs[i - 1]
                .checked_add(gap)
                .and_then(|doc| doc.checked_add(1))
                .ok_or_else(|| corrupt("FOR-Delta ordinal overflow"))?;
        }
        if docs[self.count - 1] != self.last || word != 0 {
            return Err(corrupt(
                "FOR-Delta block disagrees with its bounds or padding",
            ));
        }
        Ok(())
    }
}

pub(crate) struct Posting<'a> {
    blocks: Vec<Block<'a>>,
    pub(crate) len: u32,
}

impl<'a> Posting<'a> {
    pub(crate) fn parse(bytes: &'a [u8]) -> Result<Self> {
        let mut input = Decoder::new(bytes);
        let len = input.u32()?;
        let mut remaining = len as usize;
        let mut blocks: Vec<Block<'_>> = Vec::new();
        while remaining != 0 {
            let first = input.u32()?;
            let last = input.u32()?;
            let count = input.u8()? as usize;
            let width = u32::from(input.u8()?);
            if count != remaining.min(BLOCK_SIZE)
                || width > 32
                || last
                    .checked_sub(first)
                    .is_none_or(|span| span < count as u32 - 1)
                || (count == 1 && (first != last || width != 0))
                || blocks.last().is_some_and(|prev| prev.last >= first)
            {
                return Err(corrupt("invalid FOR-Delta block header"));
            }
            let packed = input.take(((count - 1) * width as usize).div_ceil(8))?;
            blocks.push(Block {
                first,
                last,
                count,
                width,
                packed,
            });
            remaining -= count;
        }
        input.finish()?;
        Ok(Self { blocks, len })
    }

    pub(crate) fn last(&self) -> Option<u32> {
        self.blocks.last().map(|block| block.last)
    }

    pub(crate) fn visit(&self, mut visit: impl FnMut(u32)) -> Result<()> {
        let mut docs = [0; BLOCK_SIZE];
        for &block in &self.blocks {
            block.decode(&mut docs)?;
            docs[..block.count].iter().copied().for_each(&mut visit);
        }
        Ok(())
    }

    fn intersect(&self, rhs: &Self, mut visit: impl FnMut(u32)) -> Result<()> {
        let (mut a, mut b) = (0, 0);
        let (mut left, mut right) = ([0; BLOCK_SIZE], [0; BLOCK_SIZE]);
        let (mut loaded_a, mut loaded_b) = (usize::MAX, usize::MAX);
        while let (Some(&x), Some(&y)) = (self.blocks.get(a), rhs.blocks.get(b)) {
            if x.last < y.first {
                a += self.blocks[a..].partition_point(|block| block.last < y.first);
                continue;
            }
            if y.last < x.first {
                b += rhs.blocks[b..].partition_point(|block| block.last < x.first);
                continue;
            }
            if loaded_a != a {
                x.decode(&mut left)?;
                loaded_a = a;
            }
            if loaded_b != b {
                y.decode(&mut right)?;
                loaded_b = b;
            }
            let (mut i, mut j) = (0, 0);
            while i < x.count && j < y.count {
                match left[i].cmp(&right[j]) {
                    std::cmp::Ordering::Less => i += 1,
                    std::cmp::Ordering::Greater => j += 1,
                    std::cmp::Ordering::Equal => {
                        visit(left[i]);
                        i += 1;
                        j += 1;
                    }
                }
            }
            a += usize::from(x.last <= y.last);
            b += usize::from(y.last <= x.last);
        }
        Ok(())
    }

    pub(crate) fn intersect_roaring(&self, rhs: &RoaringBitmap) -> Result<RoaringBitmap> {
        let mut docs = [0; BLOCK_SIZE];
        let mut out = RoaringBitmap::new();
        for &block in &self.blocks {
            let mut candidates = rhs.range(block.first..=block.last).peekable();
            if candidates.peek().is_none() {
                continue;
            }
            block.decode(&mut docs)?;
            for doc in docs[..block.count].iter().copied() {
                while candidates.next_if(|&candidate| candidate < doc).is_some() {}
                match candidates.peek() {
                    Some(&candidate) if doc == candidate => {
                        let _ = out.try_push(doc);
                    }
                    None => break,
                    _ => (),
                }
            }
        }
        Ok(out)
    }
}

pub fn decode(bytes: &[u8]) -> Result<Vec<u32>> {
    let posting = Posting::parse(bytes)?;
    let mut out = Vec::with_capacity(posting.len as usize);
    posting.visit(|doc| out.push(doc))?;
    Ok(out)
}

pub fn intersect_for_delta(left: &[u8], right: &[u8]) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    Posting::parse(left)?.intersect(&Posting::parse(right)?, |doc| {
        let _ = out.try_push(doc);
    })?;
    Ok(out)
}

pub fn intersect_for_with_roaring(left: &[u8], right: &RoaringBitmap) -> Result<RoaringBitmap> {
    Posting::parse(left)?.intersect_roaring(right)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::BTreeSet;

    fn check(left: Vec<u32>, right: Vec<u32>) {
        let left = left.into_iter().collect::<BTreeSet<_>>();
        let right = right.into_iter().collect::<BTreeSet<_>>();
        let l = encode(&left.iter().copied().collect::<Vec<_>>()).unwrap();
        let r = encode(&right.iter().copied().collect::<Vec<_>>()).unwrap();
        assert_eq!(
            decode(&l).unwrap(),
            left.iter().copied().collect::<Vec<_>>()
        );
        let expected = left
            .intersection(&right)
            .copied()
            .collect::<RoaringBitmap>();
        assert_eq!(intersect_for_delta(&l, &r).unwrap(), expected);
        assert_eq!(
            intersect_for_with_roaring(&l, &right.into_iter().collect()).unwrap(),
            expected
        );
    }

    #[test]
    fn for_delta_codec_roundtrip_and_skip_intersection_proptest() {
        for count in [0, 1, 2, 3, 127, 128, 129, 4096] {
            check((0..count).collect(), (64..512).collect());
            check(
                (0..count).map(|i| i * 129_011).collect(),
                vec![0, 129_011, u32::MAX],
            );
        }
        check(vec![0, u32::MAX], vec![u32::MAX]);
        // Bad packed data is only visited if the block's range overlaps.
        let mut left = encode(&(0..256).map(|i| i * 2).collect::<Vec<_>>()).unwrap();
        left[4 + 10] ^= 1;
        assert!(decode(&left).is_err());
        let right = encode(&[300, 500]).unwrap();
        assert_eq!(
            intersect_for_delta(&left, &right)
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            [300, 500]
        );
        proptest!(|(left in prop::collection::vec(0u32..500_000, 0..600),
                   right in prop::collection::vec(0u32..500_000, 0..600))| {
            check(left, right);
        });
    }
}
