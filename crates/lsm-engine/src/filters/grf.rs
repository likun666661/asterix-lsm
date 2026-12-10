use super::snarf::{BLOCK_KEYS, Cdf, GolombBlock, rice_width};

/// A version shape for tiered upper levels and a single last-level base run.
/// Intermediate compaction merges all runs in levels `0..to_level` and
/// appends a run at `to_level`. Indices returned by GRF are zero-based.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LsmShape {
    counts: Vec<u16>,
    round: usize,
}

impl LsmShape {
    pub fn new(levels: usize) -> Self {
        assert!(levels >= 2);
        Self {
            counts: vec![0; levels],
            round: 0,
        }
    }

    pub fn run_counts(&self) -> &[u16] {
        &self.counts
    }

    pub fn on_flush(&mut self) {
        self.counts[0] = self.counts[0].checked_add(1).expect("L0 run count");
    }

    pub fn on_compaction(&mut self, from_level: usize, to_level: usize) {
        assert!(from_level < to_level && to_level < self.counts.len() - 1);
        assert!(self.counts[..to_level].iter().any(|&count| count != 0));
        let next = self.counts[to_level]
            .checked_add(1)
            .expect("compaction run count");
        self.counts[..to_level].fill(0);
        self.counts[to_level] = next;
    }

    pub fn on_last_level_compaction(&mut self) {
        self.round += 1;
        self.counts.fill(0);
        *self.counts.last_mut().unwrap() = 1;
    }

    /// Decode the common suffix of flush-time counts and snapshot counts.
    /// In the paper's one-based Full KSE the prospective run index for
    /// higher levels is the flush-time count plus one.
    pub fn decode_in(&self, version: &Self) -> Option<(usize, usize)> {
        if self.round != version.round || self.counts.len() != version.counts.len() {
            return None;
        }
        let (level, inserted, visible) = self
            .counts
            .iter()
            .zip(&version.counts)
            .enumerate()
            .rev()
            .find_map(|(level, (&inserted, &visible))| {
                (inserted != visible).then_some((level, inserted, visible))
            })
            .unwrap_or((0, self.counts[0], version.counts[0]));
        if inserted > visible {
            return None;
        }
        if level == 0 {
            inserted.checked_sub(1).map(|run| (0, usize::from(run)))
        } else {
            Some((level, usize::from(inserted)))
        }
    }
}

/// Most probes produce at most a few candidates. The first 16 stay inline.
pub struct SmallRunSet {
    inline: [(usize, usize); 16],
    len: usize,
    overflow: Vec<(usize, usize)>,
}

impl SmallRunSet {
    fn new() -> Self {
        Self {
            inline: [(0, 0); 16],
            len: 0,
            overflow: Vec::new(),
        }
    }

    fn insert(&mut self, value: (usize, usize)) {
        if !self.contains(&value) {
            if self.len < self.inline.len() {
                self.inline[self.len] = value;
                self.len += 1;
            } else {
                self.overflow.push(value);
            }
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &(usize, usize)> {
        self.inline[..self.len].iter().chain(&self.overflow)
    }

    pub fn contains(&self, value: &(usize, usize)) -> bool {
        self.iter().any(|run| run == value)
    }

    pub fn len(&self) -> usize {
        self.len + self.overflow.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

struct Round {
    model: Cdf,
    buckets: Vec<Vec<GolombBlock>>,
    shapes: Vec<LsmShape>,
    width: usize,
    bounds: Option<(u64, u64)>,
    // Extend the learned domain on both sides for out-of-distribution flushes.
    base_min: u64,
    base_max: u64,
    base_end: u64,
    margin: u64,
}

impl Round {
    fn new(base: &[u64], width: usize) -> Self {
        let (base_min, base_max) = base
            .first()
            .zip(base.last())
            .map_or((0, u64::MAX), |(&min, &max)| (min, max));
        let model = Cdf::train(base, width);
        let base_end = if base.is_empty() {
            65_536 << width
        } else {
            model.position(base_max)
        };
        let margin = if base.is_empty() {
            0
        } else {
            (base.len().max(BLOCK_KEYS) as u64).div_ceil(16) << width
        };
        let len = ((base_end + 2 * margin) >> width) as usize / BLOCK_KEYS + 1;
        let mut round = Self {
            model,
            buckets: (0..len).map(|_| Vec::new()).collect(),
            shapes: Vec::new(),
            width,
            bounds: None,
            base_min,
            base_max,
            base_end,
            margin,
        };
        round.insert(base, 0);
        round
    }

    fn position(&self, key: u64) -> u64 {
        let interpolate = |offset, length, span| {
            (u128::from(offset) * u128::from(length) / u128::from(span)) as u64
        };
        if self.margin == 0 {
            interpolate(key, self.base_end, u64::MAX)
        } else if key < self.base_min {
            interpolate(key, self.margin, self.base_min)
        } else if key > self.base_max {
            self.margin
                + self.base_end
                + interpolate(key - self.base_max, self.margin, u64::MAX - self.base_max)
        } else {
            self.margin + self.model.position(key)
        }
    }

    fn bucket(&self, position: u64) -> usize {
        (position >> self.width) as usize / BLOCK_KEYS
    }

    fn insert(&mut self, keys: &[u64], tag: u32) {
        if keys.is_empty() {
            return;
        }
        assert!(keys.is_sorted(), "GRF requires sorted flush keys");
        let min = keys[0];
        let max = keys[keys.len() - 1];
        self.bounds = Some(
            self.bounds
                .map_or((min, max), |(a, b)| (a.min(min), b.max(max))),
        );
        let entries: Vec<_> = keys.iter().map(|&key| (self.position(key), tag)).collect();
        let width = self.width;
        let bucket_index = |position: u64| (position >> width) as usize / BLOCK_KEYS;
        for group in entries.chunk_by(|a, b| bucket_index(a.0) == bucket_index(b.0)) {
            let i = bucket_index(group[0].0);
            let bucket = &mut self.buckets[i];
            let mut combined: Vec<_> = bucket.iter().flat_map(GolombBlock::entries).collect();
            combined.extend_from_slice(group);
            combined.sort_unstable();
            combined.dedup();
            *bucket = combined
                .chunks(BLOCK_KEYS)
                .map(|chunk| GolombBlock::encode(chunk, self.width))
                .collect();
        }
    }

    fn probe(&self, low: u64, high: u64, version: &LsmShape, runs: &mut SmallRunSet) {
        if low > high
            || !self
                .bounds
                .is_some_and(|(min, max)| low <= max && high >= min)
        {
            return;
        }
        let lo = self.position(low);
        let hi = self.position(high);
        for bucket in &self.buckets[self.bucket(lo)..=self.bucket(hi)] {
            let start = bucket.partition_point(|block| block.last < lo);
            for block in bucket[start..].iter().take_while(|block| block.base <= hi) {
                for (_, tag) in block
                    .entries()
                    .skip_while(|&(p, _)| p < lo)
                    .take_while(|&(p, _)| p <= hi)
                {
                    let run = if tag == 0 {
                        Some((version.counts.len() - 1, 0))
                    } else {
                        self.shapes[tag as usize - 1].decode_in(version)
                    };
                    if let Some(run) = run {
                        runs.insert(run);
                    }
                }
            }
        }
    }

    fn heap_bytes(&self) -> usize {
        self.model.heap_bytes()
            + self.buckets.capacity() * size_of::<Vec<GolombBlock>>()
            + self
                .buckets
                .iter()
                .map(|bucket| {
                    bucket.capacity() * size_of::<GolombBlock>()
                        + bucket.iter().map(GolombBlock::heap_bytes).sum::<usize>()
                })
                .sum::<usize>()
            + self.shapes.capacity() * size_of::<LsmShape>()
            + self
                .shapes
                .iter()
                .map(|shape| shape.counts.capacity() * size_of::<u16>())
                .sum::<usize>()
    }
}

/// A single global learned-fingerprint index per compaction round. Callers
/// pin a shape by cloning it under the same synchronization as their LSM
/// manifest. Sealed rounds stay queryable across last-level compactions.
pub struct Grf {
    rounds: Vec<Round>,
    shape: LsmShape,
    width: usize,
}

impl Grf {
    pub fn build(base_run: &[u64], levels: usize, bits_per_key: f64) -> Self {
        assert!(
            base_run.windows(2).all(|w| w[0] < w[1]),
            "GRF requires sorted unique base keys"
        );
        let mut shape = LsmShape::new(levels);
        shape.counts[levels - 1] = u16::from(!base_run.is_empty());
        let width = rice_width(bits_per_key - 2.0);
        Self {
            rounds: vec![Round::new(base_run, width)],
            shape,
            width,
        }
    }

    pub fn shape(&self) -> &LsmShape {
        &self.shape
    }

    pub fn on_flush(&mut self, sorted_keys: &[u64]) {
        self.shape.on_flush();
        let round = &mut self.rounds[self.shape.round];
        round.shapes.push(self.shape.clone());
        round.insert(
            sorted_keys,
            u32::try_from(round.shapes.len()).expect("KSE ID"),
        );
    }

    pub fn on_compaction(&mut self, from_level: usize, to_level: usize) {
        self.shape.on_compaction(from_level, to_level);
    }

    /// The caller supplies the new last-level run after merging all levels.
    pub fn on_last_level_compaction(&mut self, sorted_base: &[u64]) {
        assert!(
            sorted_base.windows(2).all(|w| w[0] < w[1]),
            "GRF requires sorted unique base keys"
        );
        self.rounds.push(Round::new(sorted_base, self.width));
        self.shape.on_last_level_compaction();
    }

    pub fn probe_point(&self, key: u64, vse: &LsmShape) -> SmallRunSet {
        self.probe_range(key, key, vse)
    }

    pub fn probe_range(&self, low: u64, high: u64, vse: &LsmShape) -> SmallRunSet {
        let mut runs = SmallRunSet::new();
        if let Some(round) = self.rounds.get(vse.round) {
            round.probe(low, high, vse, &mut runs);
        }
        runs
    }

    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.rounds.capacity() * size_of::<Round>()
            + self.rounds.iter().map(Round::heap_bytes).sum::<usize>()
            + self.shape.counts.capacity() * size_of::<u16>()
    }
}
