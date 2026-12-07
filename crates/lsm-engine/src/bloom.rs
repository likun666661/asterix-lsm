use xxhash_rust::xxh3::xxh3_64;

use crate::Result;
use crate::error::corrupt;

const LANES: usize = 8;

#[derive(Clone, Default)]
#[repr(align(64))]
struct CacheLine([u64; LANES]);

pub(crate) struct Bloom {
    lines: Vec<CacheLine>,
    probes: u8,
}

impl Bloom {
    pub(crate) fn new(entries: usize, bits_per_key: u8) -> Self {
        let lines = entries
            .saturating_mul(usize::from(bits_per_key))
            .div_ceil(512)
            .max(1);
        let probes = ((f64::from(bits_per_key) * 0.8).round() as u8).clamp(1, 16);
        Self {
            lines: vec![CacheLine::default(); lines],
            probes,
        }
    }

    pub(crate) fn insert_hash(&mut self, hash: u64) {
        let (line, masks) = self.positions(hash);
        for (lane, mask) in self.lines[line].0.iter_mut().zip(masks) {
            *lane |= mask;
        }
    }

    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        let (line, masks) = self.positions(xxh3_64(key));
        self.lines[line]
            .0
            .iter()
            .zip(masks)
            .all(|(lane, mask)| lane & mask == mask)
    }

    fn positions(&self, hash: u64) -> (usize, [u64; LANES]) {
        const SALTS: [u32; 16] = [
            0x47b6_137b,
            0x4497_4d91,
            0x8824_ad5b,
            0xa2b7_289d,
            0x7054_95c7,
            0x2df1_424b,
            0x9efc_4947,
            0x5c6b_fb31,
            0x9e37_79b9,
            0x85eb_ca77,
            0xc2b2_ae3d,
            0x27d4_eb2f,
            0x1656_67b1,
            0xd3a2_646d,
            0xfd70_46c5,
            0xb55a_4f09,
        ];
        let line = (((hash >> 32) * self.lines.len() as u64) >> 32) as usize;
        let bits = hash as u32;
        let first_lane = bits as usize % LANES;
        let mut masks = [0; LANES];
        for (probe, salt) in SALTS[..usize::from(self.probes)].iter().enumerate() {
            masks[(first_lane + probe) % LANES] |= 1 << (bits.wrapping_mul(*salt) >> 26);
        }
        (line, masks)
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(1 + self.lines.len() * 64);
        bytes.push(self.probes);
        for line in &self.lines {
            for lane in line.0 {
                bytes.extend_from_slice(&lane.to_le_bytes());
            }
        }
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let (&probes, lines) = bytes
            .split_first()
            .ok_or_else(|| corrupt("missing Bloom filter"))?;
        if !(1..=16).contains(&probes) || lines.is_empty() || !lines.len().is_multiple_of(64) {
            return Err(corrupt("invalid Bloom filter dimensions"));
        }
        let lines = lines
            .as_chunks::<64>()
            .0
            .iter()
            .map(|line| {
                CacheLine(std::array::from_fn(|i| {
                    u64::from_le_bytes(line[i * 8..i * 8 + 8].try_into().unwrap())
                }))
            })
            .collect();
        Ok(Self { lines, probes })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_lines_and_false_positive_rate() {
        let mut bloom = Bloom::new(100_000, 10);
        assert_eq!(size_of::<CacheLine>(), 64);
        assert_eq!(bloom.lines.as_ptr().align_offset(64), 0);
        for key in 0..100_000u64 {
            bloom.insert_hash(xxh3_64(&key.to_le_bytes()));
        }
        let bloom = Bloom::decode(&bloom.encode()).unwrap();
        for key in 0..100_000u64 {
            assert!(bloom.contains(&key.to_le_bytes()));
        }
        let false_positives = (100_000..300_000u64)
            .filter(|key| bloom.contains(&key.to_le_bytes()))
            .count();
        let fpr = false_positives as f64 / 200_000.0;
        assert!((0.005..0.02).contains(&fpr), "FPR = {fpr}");
    }
}
