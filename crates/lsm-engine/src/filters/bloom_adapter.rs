use xxhash_rust::xxh3::xxh3_64;

use super::{PointFilter, RangeFilter};
use crate::{Result, error::corrupt, format::Decoder};

#[derive(Clone, Default)]
#[repr(align(64))]
struct CacheLine([u64; 8]);

/// Each lookup touches at most one aligned 512-bit block.
pub struct BlockedBloom {
    blocks: Vec<CacheLine>,
    probes: usize,
}

pub type BlockedBloomAdapter = BlockedBloom;

impl BlockedBloom {
    pub fn build(keys: &[impl AsRef<[u8]>], bits_per_key: f64) -> Self {
        Self::from_hashes(
            keys.iter().map(|key| xxh3_64(key.as_ref())),
            keys.len(),
            bits_per_key,
        )
    }

    pub fn build_u64(keys: &[u64], bits_per_key: f64) -> Self {
        Self::from_hashes(
            keys.iter().map(|key| xxh3_64(&key.to_be_bytes())),
            keys.len(),
            bits_per_key,
        )
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
        out.push(self.probes as u8);
        out.extend_from_slice(&(self.blocks.len() as u32).to_le_bytes());
        for block in &self.blocks {
            for word in block.0 {
                out.extend_from_slice(&word.to_le_bytes());
            }
        }
    }

    pub(crate) fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let probes = usize::from(input.u8()?);
        let count = input.u32()? as usize;
        if probes > 64 || count.checked_mul(64) != Some(input.remaining_len()) {
            return Err(corrupt("invalid BlockedBloom shape"));
        }
        let mut blocks = Vec::with_capacity(count);
        for _ in 0..count {
            let mut block = CacheLine::default();
            for word in &mut block.0 {
                *word = input.u64()?;
            }
            blocks.push(block);
        }
        Ok(Self { blocks, probes })
    }

    pub(super) fn from_hashes(hashes: impl Iterator<Item = u64>, count: usize, bpk: f64) -> Self {
        let bpk = if bpk.is_nan() {
            8.0
        } else {
            bpk.clamp(4.0, 32.0)
        };
        let blocks = ((count as f64 * bpk).ceil() as usize).div_ceil(512);
        Self::with_blocks(hashes, blocks, bpk)
    }

    pub(crate) fn with_blocks(hashes: impl Iterator<Item = u64>, blocks: usize, bpk: f64) -> Self {
        let probes = (bpk * std::f64::consts::LN_2).round().clamp(1.0, 64.0) as usize;
        let mut filter = Self {
            blocks: vec![CacheLine::default(); blocks],
            probes,
        };
        for hash in hashes.take(if blocks == 0 { 0 } else { usize::MAX }) {
            let block = filter.block(hash);
            for bit in Self::positions(hash, probes) {
                filter.blocks[block].0[bit / 64] |= 1 << (bit % 64);
            }
        }
        filter
    }

    fn block(&self, hash: u64) -> usize {
        ((u128::from(hash) * self.blocks.len() as u128) >> 64) as usize
    }

    fn positions(hash: u64, probes: usize) -> impl Iterator<Item = usize> {
        let start = hash as usize;
        let stride = ((hash >> 32) as usize) | 1;
        (0..probes).map(move |i| (start.wrapping_add(i.wrapping_mul(stride))) & 511)
    }

    pub(super) fn contains_hash(&self, hash: u64) -> bool {
        !self.blocks.is_empty() && {
            let block = &self.blocks[self.block(hash)].0;
            Self::positions(hash, self.probes).all(|bit| block[bit / 64] & (1 << (bit % 64)) != 0)
        }
    }

    pub(super) fn estimated_fpr(bits_per_prefix: f64) -> f64 {
        let probes = (bits_per_prefix * std::f64::consts::LN_2).round();
        // Average over the binomial variation in block load (Poisson limit).
        let mean = 512.0 / bits_per_prefix;
        let mut weight = (-mean).exp();
        let mut fpr = 0.0;
        for load in 1..=(mean + 10.0 * mean.sqrt()).ceil() as usize {
            weight *= mean / load as f64;
            fpr += weight * (1.0 - (-probes * load as f64 / 512.0).exp()).powf(probes);
        }
        fpr
    }
}

impl PointFilter for BlockedBloom {
    fn may_contain_bytes(&self, key: &[u8]) -> bool {
        self.contains_hash(xxh3_64(key))
    }

    fn memory_bytes(&self) -> usize {
        size_of::<Self>() + self.blocks.capacity() * size_of::<CacheLine>()
    }
}

impl RangeFilter for BlockedBloom {
    fn may_contain_range_bytes(&self, low: &[u8], high: &[u8]) -> bool {
        low < high || (low == high && self.may_contain_bytes(low))
    }
}
