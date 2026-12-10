use xxhash_rust::xxh3::xxh3_64;

use super::bits::{Bits, Ranked};
use super::{BlockedBloom, PointFilter, RangeFilter, numeric_range};

const MAX_BUCKET_PROBES: u64 = 64;

fn prefix(key: u64, depth: u8) -> u64 {
    key.checked_shr(u32::from(64 - depth)).unwrap_or(0)
}

fn prefix_contains(keys: &[u64], low: u64, high: u64, depth: u8) -> bool {
    let low = prefix(low, depth);
    let high = prefix(high, depth);
    let i = keys.partition_point(|&key| prefix(key, depth) < low);
    keys.get(i).is_some_and(|&key| prefix(key, depth) <= high)
}

/// Elias–Fano radix prefix table. The upper bits delimit occupied subtrees;
/// the corresponding packed low bits identify the occupied prefixes within.
struct PrefixTrie {
    high: Ranked,
    low: Bits,
    width: u8,
    len: usize,
}

impl PrefixTrie {
    fn width(depth: u8, len: usize) -> u8 {
        depth.saturating_sub(len.max(1).ilog2() as u8)
    }

    fn upper_len(depth: u8, width: u8, len: usize) -> usize {
        (1_usize << (depth - width)) + len
    }

    fn estimate_bits(depth: u8, len: usize) -> usize {
        let width = Self::width(depth, len);
        let upper = Self::upper_len(depth, width, len);
        size_of::<Self>() * 8
            + upper.div_ceil(64) * 64
            + (len * usize::from(width)).div_ceil(64) * 64
            + (len.div_ceil(64) + upper.div_ceil(512) + 1) * usize::BITS as usize
    }

    fn build(prefixes: impl Iterator<Item = u64>, depth: u8, len: usize) -> Self {
        let width = Self::width(depth, len);
        let mut high = Bits::default();
        let mut low = Bits::default();
        for (i, value) in prefixes.enumerate() {
            let upper = value.checked_shr(u32::from(width)).unwrap_or(0) as usize;
            high.zeros(upper + i - high.len());
            high.push(1, 1);
            let remainder = value
                & (1_u64
                    .checked_shl(u32::from(width))
                    .unwrap_or(0)
                    .wrapping_sub(1));
            low.push(remainder, usize::from(width));
        }
        high.zeros(Self::upper_len(depth, width, len) - high.len());
        low.shrink();
        Self {
            high: Ranked::build(high, true),
            low,
            width,
            len,
        }
    }

    fn get(&self, i: usize) -> u64 {
        let upper = (self.high.select1(i) - i) as u64;
        upper.checked_shl(u32::from(self.width)).unwrap_or(0)
            | self
                .low
                .get(i * usize::from(self.width), usize::from(self.width))
    }

    fn intersects(&self, low: u64, high: u64) -> bool {
        let (mut start, mut end) = (0, self.len);
        while start < end {
            let mid = start + (end - start) / 2;
            if self.get(mid) < low {
                start = mid + 1;
            } else {
                end = mid;
            }
        }
        start < self.len && self.get(start) <= high
    }

    fn heap_bytes(&self) -> usize {
        self.high.memory_bytes() + self.low.memory_bytes()
    }
}

#[derive(Clone, Copy)]
struct Design {
    trie_depth: u8,
    prefix_len: u8,
    bloom_bpk: f64,
}

/// Self-designing hybrid using contextual prefix FPR over sampled empty queries.
pub struct Proteus {
    design: Design,
    trie: Option<PrefixTrie>,
    bloom: Option<BlockedBloom>,
    bounds: Option<(u64, u64)>,
}

impl Proteus {
    /// Train on sorted unique keys and representative closed query ranges.
    /// Positive samples are excluded from the FPR model.
    pub fn build(keys: &[u64], bits_per_key: f64, samples: &[(u64, u64)]) -> Self {
        assert!(
            keys.windows(2).all(|w| w[0] < w[1]),
            "Proteus requires sorted unique keys"
        );
        let bounds = keys.first().zip(keys.last()).map(|(&lo, &hi)| (lo, hi));
        let design = Self::choose(keys, bits_per_key, samples);
        let prefixes = |depth| {
            let mut previous = None;
            keys.iter()
                .map(move |&key| prefix(key, depth))
                .filter(move |p| previous.replace(*p) != Some(*p))
        };
        let trie = (design.trie_depth > 0).then(|| {
            let depth = design.trie_depth;
            let len = prefixes(depth).count();
            PrefixTrie::build(prefixes(depth), depth, len)
        });
        let bloom = (design.prefix_len > 0).then(|| {
            let len = prefixes(design.prefix_len).count();
            let hashes = prefixes(design.prefix_len).map(|p| xxh3_64(&p.to_be_bytes()));
            BlockedBloom::from_hashes(hashes, len, design.bloom_bpk)
        });
        Self {
            design,
            trie,
            bloom,
            bounds,
        }
    }

    /// Generate a mix of uniform and key-correlated training queries.
    pub fn build_for_range(keys: &[u64], bits_per_key: f64, max_range: u64) -> Self {
        let mut samples = Vec::new();
        if let Some((&min, &max)) = keys.first().zip(keys.last()) {
            let mut seed = 0_u64;
            for i in 0..256 {
                seed = xxh3_64(&(seed ^ i).to_be_bytes());
                let span = u128::from(max) - u128::from(min) + 1;
                let uniform = min + ((u128::from(seed) * span) >> 64) as u64;
                let distance = max_range.max(1) - 1;
                let flank = 1 + ((seed >> 32) & 15);
                let near = keys[(seed as usize) % keys.len()].saturating_add(flank);
                for low in [uniform, near] {
                    samples.push((low, low.saturating_add(distance)));
                }
            }
        }
        Self::build(keys, bits_per_key, &samples)
    }

    pub fn configuration(&self) -> (u8, u8) {
        (self.design.trie_depth, self.design.prefix_len)
    }

    fn choose(keys: &[u64], bpk: f64, samples: &[(u64, u64)]) -> Design {
        let mut best = Design {
            trie_depth: 0,
            prefix_len: 0,
            bloom_bpk: 0.0,
        };
        if keys.is_empty() {
            return best;
        }
        let mut counts = [0; 65];
        for pair in keys.windows(2) {
            counts[(pair[0] ^ pair[1]).leading_zeros() as usize + 1] += 1;
        }
        counts[0] = 1;
        for i in 1..counts.len() {
            counts[i] += counts[i - 1];
        }
        let samples: Vec<_> = samples
            .iter()
            .copied()
            .filter(|&(lo, hi)| {
                lo <= hi
                    && lo <= keys[keys.len() - 1]
                    && hi >= keys[0]
                    && !prefix_contains(keys, lo, hi, 64)
            })
            .collect();
        let overlaps: Vec<Vec<bool>> = (0..=64)
            .map(|depth| {
                samples
                    .iter()
                    .map(|&(lo, hi)| prefix_contains(keys, lo, hi, depth))
                    .collect()
            })
            .collect();
        let budget = (keys.len() as f64 * bpk) as usize;
        let mut best_cost = (samples.len() as f64 + 1.0, f64::INFINITY);
        for trie in 0..=64 {
            let trie_bits = if trie == 0 {
                0
            } else {
                PrefixTrie::estimate_bits(trie, counts[usize::from(trie)])
            };
            if trie_bits > budget {
                continue;
            }
            let live = &overlaps[usize::from(trie)];
            let trie_fps = live.iter().filter(|&&has_match| has_match).count() as f64;
            let trie_cost = (trie_fps, 0.0);
            if trie != 0 && trie_cost < best_cost && !samples.is_empty() {
                best_cost = trie_cost;
                best = Design {
                    trie_depth: trie,
                    prefix_len: 0,
                    bloom_bpk: 0.0,
                };
            }
            for depth in trie + 1..=64 {
                let prefixes = counts[usize::from(depth)];
                let remaining = (budget - trie_bits) / 512 * 512;
                let bloom_bpk = (remaining as f64 / prefixes as f64).min(32.0);
                if bloom_bpk < 4.0 {
                    continue;
                }
                let fpr = BlockedBloom::estimated_fpr(bloom_bpk);
                let mut cost = 0.0;
                let mut probes = 0.0;
                for (i, &(lo, hi)) in samples.iter().enumerate().filter(|(i, _)| live[*i]) {
                    let span = prefix(hi, depth) - prefix(lo, depth);
                    if span >= MAX_BUCKET_PROBES || overlaps[usize::from(depth)][i] {
                        cost += 1.0;
                    } else {
                        let count = (span + 1) as f64;
                        cost += -((1.0 - fpr).ln() * count).exp_m1();
                        probes += count;
                    }
                }
                let score = if samples.is_empty() {
                    (fpr, f64::from(64 - depth))
                } else {
                    (cost, probes)
                };
                if score < best_cost {
                    best_cost = score;
                    best = Design {
                        trie_depth: trie,
                        prefix_len: depth,
                        bloom_bpk,
                    };
                }
            }
        }
        if best.prefix_len == 0 && best.trie_depth == 0 && keys.len() < 128 {
            best = Design {
                trie_depth: 0,
                prefix_len: 64,
                bloom_bpk: bpk.clamp(4.0, 32.0),
            };
        }
        best
    }
}

impl PointFilter for Proteus {
    fn may_contain_bytes(&self, key: &[u8]) -> bool {
        <[u8; 8]>::try_from(key).is_ok_and(|key| self.may_contain_u64(u64::from_be_bytes(key)))
    }

    fn may_contain_u64(&self, key: u64) -> bool {
        self.may_contain_range_u64(key, key)
    }

    fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.trie.as_ref().map_or(0, PrefixTrie::heap_bytes)
            + self
                .bloom
                .as_ref()
                .map_or(0, |bloom| bloom.memory_bytes() - size_of::<BlockedBloom>())
    }
}

impl RangeFilter for Proteus {
    fn may_contain_range_bytes(&self, low: &[u8], high: &[u8]) -> bool {
        numeric_range(low, high).is_some_and(|(lo, hi)| self.may_contain_range_u64(lo, hi))
    }

    fn may_contain_range_u64(&self, low: u64, high: u64) -> bool {
        let Some((min, max)) = self.bounds else {
            return false;
        };
        let (low, high) = (low.max(min), high.min(max));
        if low > high
            || self.trie.as_ref().is_some_and(|trie| {
                !trie.intersects(
                    prefix(low, self.design.trie_depth),
                    prefix(high, self.design.trie_depth),
                )
            })
        {
            return false;
        }
        let Some(bloom) = &self.bloom else {
            return true;
        };
        let lo = prefix(low, self.design.prefix_len);
        let hi = prefix(high, self.design.prefix_len);
        hi - lo >= MAX_BUCKET_PROBES
            || (lo..=hi).any(|p| bloom.contains_hash(xxh3_64(&p.to_be_bytes())))
    }
}
