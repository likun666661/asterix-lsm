use crate::Result;

#[derive(Clone, Copy)]
pub(super) struct Workload(pub &'static str, pub u64);

pub(super) const WORKLOADS: [Workload; 4] = [
    Workload("Point", 1),
    Workload("ShortRange", 16),
    Workload("MedRange", 256),
    Workload("LongRange", 4096),
];

#[derive(Clone, Copy)]
pub(super) enum Skew {
    Uniform,
    Zipf(f64),
}

impl Skew {
    pub fn name(self) -> &'static str {
        match self {
            Self::Uniform => "Uniform",
            Self::Zipf(0.99) => "Zipf(0.99)",
            Self::Zipf(1.2) => "Zipf(1.2)",
            Self::Zipf(_) => "Zipf(1.5)",
        }
    }

    pub fn stream(self, pool: usize, count: usize, seed: u64) -> Vec<usize> {
        let mut rng = Generator(seed);
        match self {
            Self::Uniform => (0..count).map(|_| rng.index(pool)).collect(),
            Self::Zipf(s) => {
                let mut sum = 0.0;
                let cdf: Vec<_> = (1..=pool)
                    .map(|rank| {
                        sum += (rank as f64).powf(-s);
                        sum
                    })
                    .collect();
                (0..count)
                    .map(|_| {
                        let unit = (rng.next() >> 11) as f64 / (1_u64 << 53) as f64;
                        cdf.partition_point(|&weight| weight <= unit * sum)
                            .min(pool - 1)
                    })
                    .collect()
            }
        }
    }
}

pub(super) struct Generator(pub u64);

impl Generator {
    pub fn next(&mut self) -> u64 {
        // SplitMix64, a permutation over successive 64-bit states.
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    pub fn index(&mut self, count: usize) -> usize {
        ((u128::from(self.next()) * count as u128) >> 64) as usize
    }

    pub fn in_range(&mut self, min: u64, max: u64) -> u64 {
        min + ((u128::from(self.next()) * (u128::from(max) - u128::from(min) + 1)) >> 64) as u64
    }
}

pub(super) fn uniform_keys(count: usize, rng: &mut Generator) -> Vec<u64> {
    let mut keys: Vec<_> = (0..count).map(|_| rng.next()).collect();
    keys.sort_unstable();
    keys
}

pub(super) fn correlated_keys(count: usize) -> Vec<u64> {
    let mut rng = Generator(8);
    let mut keys: Vec<_> = (0..count as u64)
        .map(|i| {
            // Odd multiplication permutes cluster IDs, while jitter perturbs
            // the positions within each cluster without collapsing distinct keys.
            let cluster = (i / 64).wrapping_mul(0x9e3779b97f4a7c15) << 20;
            cluster | ((i % 64) << 14) | (rng.next() & 1023)
        })
        .collect();
    keys.sort_unstable();
    keys
}

pub(super) fn intersects<T: Ord>(keys: &[T], lo: &T, hi: &T) -> bool {
    keys.get(keys.partition_point(|key| key < lo))
        .is_some_and(|key| key <= hi)
}

pub(super) fn negative_ranges(
    keys: &[u64],
    width: u64,
    count: usize,
    correlated: bool,
    seed: u64,
) -> Result<Vec<(u64, u64)>> {
    let mut rng = Generator(seed);
    let mut out = Vec::with_capacity(count);
    let (&min, &max) = keys
        .first()
        .zip(keys.last())
        .ok_or("empty numeric dataset")?;
    let min = if max - min > width { min } else { 0 };
    let max = if max - min > width {
        max
    } else {
        u64::MAX - (width - 1)
    };
    for _ in 0..count.saturating_mul(128) {
        let low = if correlated {
            keys[rng.index(keys.len())].saturating_add(rng.in_range(1, 16))
        } else {
            rng.in_range(min, max)
        };
        let high = low.saturating_add(width - 1);
        if !intersects(keys, &low, &high) {
            out.push((low, high));
            if out.len() == count {
                return Ok(out);
            }
        }
    }
    Err(format!(
        "found only {} empty numeric windows for width {width}",
        out.len()
    )
    .into())
}

pub(super) fn negative_strings(
    keys: &[Vec<u8>],
    width: u64,
    count: usize,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    const ALPHABET: &[u8; 32] = b"234567abcdefghijklmnopqrstuvwxyz";
    let mut rng = Generator(0x33da75 + width);
    let mut out = Vec::with_capacity(count);
    for _ in 0..count.saturating_mul(128) {
        let key = &keys[rng.index(keys.len())];
        let stem = &key[..key.len().saturating_sub(8)];
        let encode = |mut value: u64| {
            let mut tail = [0; 8];
            for digit in tail.iter_mut().rev() {
                *digit = ALPHABET[(value & 31) as usize];
                value >>= 5;
            }
            let mut result = Vec::with_capacity(stem.len() + tail.len());
            result.extend_from_slice(stem);
            result.extend_from_slice(&tail);
            result
        };
        let left = rng.in_range(0, (1_u64 << 40) - width);
        let low = encode(left);
        let high = encode(left + width - 1);
        if !intersects(keys, &low, &high) {
            out.push((low, high));
            if out.len() == count {
                return Ok(out);
            }
        }
    }
    Err(format!(
        "found only {} empty string windows for width {width}",
        out.len()
    )
    .into())
}
