use std::sync::atomic::{AtomicU8, AtomicU64, Ordering::Relaxed};

use xxhash_rust::xxh3::xxh3_64;

use crate::Result;
use crate::error::corrupt;

const LANES: usize = 8;
pub(crate) const LINE_BYTES: usize = 64;
pub(crate) const MAX_BPK: f64 = 32.0;
pub(crate) const FPR_EXPONENT: f64 = std::f64::consts::LN_2 * std::f64::consts::LN_2;

#[derive(Clone, Default)]
#[repr(align(64))]
struct CacheLine([u64; LANES]);

pub(crate) struct Bloom {
    lines: Vec<CacheLine>,
    probes: u8,
}

impl Bloom {
    pub(crate) fn empty() -> Self {
        Self {
            lines: Vec::new(),
            probes: 0,
        }
    }

    pub(crate) fn line_count(entries: usize, bits_per_key: f64) -> usize {
        if bits_per_key <= 0.0 {
            0
        } else {
            (entries as f64 * bits_per_key / (LINE_BYTES * 8) as f64)
                .ceil()
                .max(1.0) as usize
        }
    }

    pub(crate) fn new(entries: usize, bits_per_key: f64) -> Self {
        Self::with_lines(Self::line_count(entries, bits_per_key), bits_per_key)
    }

    pub(crate) fn with_lines(lines: usize, bits_per_key: f64) -> Self {
        if lines == 0 || bits_per_key <= 0.0 {
            return Self::empty();
        }
        let probes = (bits_per_key * std::f64::consts::LN_2)
            .round()
            .clamp(1.0, 24.0) as u8;
        Self {
            lines: vec![CacheLine::default(); lines],
            probes,
        }
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        self.lines.len() * LINE_BYTES
    }

    pub(crate) fn insert_hash(&mut self, hash: u64) {
        if self.lines.is_empty() {
            return;
        }
        let (line, masks) = self.positions(hash);
        for (lane, mask) in self.lines[line].0.iter_mut().zip(masks) {
            *lane |= mask;
        }
    }

    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        self.lines.is_empty() || self.contains_hash(xxh3_64(key))
    }

    pub(crate) fn contains_hash(&self, hash: u64) -> bool {
        if self.lines.is_empty() {
            return true;
        }
        let (line, masks) = self.positions(hash);
        self.lines[line]
            .0
            .iter()
            .zip(masks)
            .all(|(lane, mask)| lane & mask == mask)
    }

    fn positions(&self, hash: u64) -> (usize, [u64; LANES]) {
        const SALTS: [u32; 24] = [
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
            0x94d0_49bb,
            0x369d_ea0f,
            0xa076_1d65,
            0xe703_7ed1,
            0x8ebc_6af1,
            0x5899_65cd,
            0x1d8e_4e27,
            0xeb44_accb,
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
        if probes > 24
            || (probes == 0) != lines.is_empty()
            || !lines.len().is_multiple_of(LINE_BYTES)
        {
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

/// Minimize the expected number of false positives, subject to a weighted
/// average bits-per-key cap. Each level contributes `runs * exp(-b * ln(2)^2)`.
/// Weights are fractions of the total physical entry count and runs model the
/// number of filters consulted on a miss. Empty levels get no allocation.
pub fn monkey_bits_per_level(
    avg_bpk: f64,
    level_weights: &[f64],
    level_runs: &[f64],
    max_bpk: f64,
) -> Vec<f64> {
    assert_eq!(level_weights.len(), level_runs.len());
    let slopes: Vec<_> = level_weights
        .iter()
        .zip(level_runs)
        .map(|(&weight, &runs)| {
            if runs > 0.0 && weight >= 0.0 {
                runs.ln() - weight.ln()
            } else {
                f64::NEG_INFINITY
            }
        })
        .collect();
    let at =
        |slope: f64, multiplier: f64| ((slope - multiplier) / FPR_EXPONENT).clamp(0.0, max_bpk);
    let cost = |multiplier| {
        slopes
            .iter()
            .zip(level_weights)
            .map(|(&slope, weight)| at(slope, multiplier) * weight)
            .sum::<f64>()
    };
    // Solve in log space so tiny level weights do not limit precision. At
    // b=0 the exponential equals 1 exactly, so the KKT clamp handles bypass.
    let mut low = f64::INFINITY;
    let mut high = f64::NEG_INFINITY;
    for &slope in slopes.iter().filter(|slope| slope.is_finite()) {
        low = low.min(slope - max_bpk * FPR_EXPONENT);
        high = high.max(slope);
    }
    let multiplier = if !low.is_finite() || avg_bpk <= 0.0 {
        high
    } else if cost(low) <= avg_bpk {
        low
    } else {
        for _ in 0..96 {
            let mid = f64::midpoint(low, high);
            if cost(mid) > avg_bpk {
                low = mid;
            } else {
                high = mid;
            }
        }
        high
    };
    slopes
        .into_iter()
        .map(|slope| {
            if slope == f64::INFINITY {
                max_bpk
            } else if slope.is_finite() {
                at(slope, multiplier)
            } else {
                0.0
            }
        })
        .collect()
}

/// Only activated slices own bitmaps. A deactivated slice can be rebuilt from
/// immutable SSTable keys when a later access window earns it a slot.
#[derive(Default)]
pub(crate) struct SlicedBloom {
    slices: Vec<Bloom>,
    active_slices: AtomicU8,
    access_count: AtomicU64,
    last_heat: u64,
}

impl SlicedBloom {
    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        self.access_count.fetch_add(1, Relaxed);
        let active = self.active_slices.load(Relaxed);
        if active == 0 {
            return true;
        }
        let hash = xxh3_64(key);
        self.slices[..usize::from(active)]
            .iter()
            .enumerate()
            .all(|(index, slice)| slice.contains_hash(slice_hash(hash, index)))
    }

    pub(crate) fn active_slices(&self) -> u8 {
        self.active_slices.load(Relaxed)
    }

    pub(crate) fn accesses(&self) -> u64 {
        self.last_heat
            .saturating_add(self.access_count.load(Relaxed))
    }

    pub(crate) fn take_heat(&mut self) -> u64 {
        self.last_heat = self.access_count.swap(0, Relaxed);
        self.last_heat
    }

    pub(crate) fn active_memory_bytes(&self) -> usize {
        self.slices.iter().map(Bloom::memory_bytes).sum()
    }

    pub(crate) fn truncate(&mut self, slices: u8) {
        self.slices.truncate(usize::from(slices));
        self.active_slices.store(self.slices.len() as u8, Relaxed);
    }

    pub(crate) fn grow(&mut self, entries: usize, slice_bpk: f64, active: u8, hashes: &[u64]) {
        while self.slices.len() < usize::from(active) {
            let index = self.slices.len();
            let mut slice = Bloom::new(entries, slice_bpk);
            for &hash in hashes {
                slice.insert_hash(slice_hash(hash, index));
            }
            self.slices.push(slice);
        }
        self.active_slices.store(active, Relaxed);
    }
}

pub(crate) fn slice_hash(hash: u64, index: usize) -> u64 {
    let salt = (index as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    xxh3_64(&(hash ^ salt).to_le_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_fractional_and_high_density_round_trip() {
        for (bits, bytes, probes) in [(0.0, 0, 0), (0.25, 64, 1), (3.5, 448, 2), (32.0, 4_032, 22)]
        {
            let mut bloom = Bloom::new(1_000, bits);
            assert_eq!(bloom.memory_bytes(), bytes);
            assert_eq!(bloom.probes, probes);
            for hash in 0..1_000 {
                bloom.insert_hash(xxh3_64(&u64::to_le_bytes(hash)));
            }
            let bloom = Bloom::decode(&bloom.encode()).unwrap();
            for hash in 0..1_000 {
                assert!(bloom.contains_hash(xxh3_64(&u64::to_le_bytes(hash))));
            }
            if bits == 0.0 {
                assert!(bloom.contains_hash(u64::MAX));
            }
        }
        assert!(Bloom::decode(&[0, 0]).is_err());
        assert!(Bloom::decode(&[25]).is_err());
    }

    #[test]
    fn monkey_equalizes_interior_marginals_and_beats_uniform() {
        let weights = [1.0, 4.0, 16.0, 64.0].map(|n| n / 85.0);
        let runs = [1.0; 4];
        let bits = monkey_bits_per_level(4.0, &weights, &runs, 32.0);
        assert!(bits.windows(2).all(|pair| pair[0] > pair[1]));
        let spent: f64 = bits.iter().zip(weights).map(|(b, w)| b * w).sum();
        assert!((spent - 4.0).abs() < 1e-12);
        let fpr = |b: f64| (-FPR_EXPONENT * b).exp();
        let cost: f64 = bits.iter().copied().map(fpr).sum();
        assert!(cost < 4.0 * fpr(4.0));
        let marginal = fpr(bits[0]) / weights[0];
        for (&bits, weight) in bits.iter().zip(weights) {
            assert!((fpr(bits) / weight - marginal).abs() < 1e-12);
        }
    }

    #[test]
    fn monkey_honors_zero_and_upper_kkt_bounds() {
        let weights = [1.0, 10.0, 100.0, 1000.0].map(|n| n / 1111.0);
        let runs = [1.0; 4];
        let bits = monkey_bits_per_level(0.4, &weights, &runs, 32.0);
        assert!((10.0..20.0).contains(&bits[0]));
        assert_eq!(bits[3], 0.0);
        assert_eq!(
            monkey_bits_per_level(0.0, &weights, &runs, 32.0),
            vec![0.0; 4]
        );
        assert_eq!(
            monkey_bits_per_level(100.0, &weights, &runs, 32.0),
            vec![32.0; 4]
        );
        let tiered = monkey_bits_per_level(2.0, &weights, &[2048.0, 2048.0, 2048.0, 1.0], 32.0);
        assert_eq!(tiered[3], 0.0);
        assert!(tiered[0] > tiered[1] && tiered[1] > tiered[2]);
        // Under the stated objective, four single runs with geometric T=10
        // weights cross the bypass boundary below 2 bpk.
        assert!(monkey_bits_per_level(2.0, &weights, &runs, 32.0)[3] > 0.0);
    }

    #[test]
    fn cache_lines_and_false_positive_rate() {
        let mut bloom = Bloom::new(100_000, 10.0);
        assert_eq!(size_of::<CacheLine>(), 64);
        assert_eq!(bloom.lines.as_ptr().align_offset(64), 0);
        for key in 0..100_000u64 {
            bloom.insert_hash(xxh3_64(&key.to_le_bytes()));
        }
        let bloom = Bloom::decode(&bloom.encode()).unwrap();
        for key in 0..100_000u64 {
            assert!(bloom.contains_hash(xxh3_64(&key.to_le_bytes())));
        }
        let false_positives = (100_000..300_000u64)
            .filter(|key| bloom.contains_hash(xxh3_64(&key.to_le_bytes())))
            .count();
        let fpr = false_positives as f64 / 200_000.0;
        assert!((0.005..0.02).contains(&fpr), "FPR = {fpr}");
    }
}
