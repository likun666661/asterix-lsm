use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use lsm_engine::{DB, EngineConfig, KeyValue, MetricsSnapshot};
use rand::{Rng, SeedableRng, rngs::SmallRng, seq::SliceRandom};
use rand_distr::{Distribution as _, Zipf};

use super::Result;

type Key = [u8; 16];
type Oracle = BTreeMap<Vec<u8>, Vec<u8>>;
pub(super) const RECORD_BYTES: usize = 16 + 256;

#[derive(Clone, Copy)]
pub(super) enum Workload {
    Uniform,
    ZipfSkew,
    Append,
    UniqueShuffled,
}

impl Workload {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Uniform => "uniform_update",
            Self::ZipfSkew => "zipf_skew",
            Self::Append => "append_mostly",
            Self::UniqueShuffled => "unique_shuffled",
        }
    }

    pub(super) fn key_space(self, count: usize) -> usize {
        match self {
            Self::Uniform | Self::ZipfSkew => count / 2,
            Self::Append | Self::UniqueShuffled => count,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Distribution {
    Uniform,
    ZipfHot,
}

impl Distribution {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Uniform => "uniform_query",
            Self::ZipfHot => "zipf_hot_query",
        }
    }
}

fn key(id: usize, suffix: u64) -> Key {
    let mut key = [0; 16];
    key[..8].copy_from_slice(&(id as u64).to_be_bytes());
    key[8..].copy_from_slice(&suffix.to_be_bytes());
    key
}

pub(super) fn build(db: &DB, workload: Workload, count: usize) -> Result<(Oracle, Duration)> {
    let mut oracle = BTreeMap::new();
    let mut writes = Vec::with_capacity(count);
    let mut rng = SmallRng::seed_from_u64(12);
    let space = workload.key_space(count);
    let zipf = Zipf::new(space as f64, 1.1)?;
    let mut shuffled = Vec::new();
    if matches!(workload, Workload::UniqueShuffled) {
        shuffled.extend(0..count);
        shuffled.shuffle(&mut rng);
    }
    let mut shuffled = shuffled.into_iter();
    for n in 0..count {
        let id = match workload {
            Workload::Uniform => rng.random_range(0..space),
            Workload::ZipfSkew => zipf.sample(&mut rng) as usize - 1,
            Workload::Append => n,
            Workload::UniqueShuffled => shuffled.next().unwrap(),
        };
        let key = key(id, 0);
        let mut value = [0; 256];
        for bytes in value.as_chunks_mut::<8>().0 {
            bytes.copy_from_slice(&rng.random::<u64>().to_le_bytes());
        }
        oracle.insert(key.to_vec(), value.to_vec());
        writes.push((key, value));
    }
    let started = Instant::now();
    for (key, value) in &writes {
        db.put(key, value)?;
    }
    db.flush()?;
    db.wait_for_compaction()?;
    Ok((oracle, started.elapsed()))
}

pub(super) struct Suite<'a> {
    oracle: &'a Oracle,
    zero: Vec<Key>,
    hit: Vec<Key>,
    short: Vec<(Key, Key)>,
    long: Vec<(Key, Key)>,
}

impl<'a> Suite<'a> {
    pub(super) fn new(
        oracle: &'a Oracle,
        space: usize,
        counts: [usize; 4],
        distribution: Distribution,
    ) -> Self {
        Self::seeded(oracle, space, counts, distribution, 0x1200)
    }

    pub(super) fn seeded(
        oracle: &'a Oracle,
        space: usize,
        [zero, hit, short, long]: [usize; 4],
        distribution: Distribution,
        seed: u64,
    ) -> Self {
        let mut rng = SmallRng::seed_from_u64(seed);
        let keys: Vec<Key> = oracle
            .keys()
            .map(|key| key.as_slice().try_into().unwrap())
            .collect();
        const WINDOWS: usize = 32;
        let zipf = Zipf::new(WINDOWS as f64, 1.25).unwrap();
        let choose = |len: usize, rng: &mut SmallRng| match distribution {
            Distribution::Uniform => rng.random_range(0..len),
            Distribution::ZipfHot => {
                let width = len.div_ceil(WINDOWS);
                let window = (zipf.sample(rng) as usize - 1).min((len - 1) / width);
                let start = window * width;
                rng.random_range(start..(start + width).min(len))
            }
        };
        let zero = (0..zero)
            .map(|_| key(choose(space - 1, &mut rng), rng.random::<u64>() | 1))
            .collect();
        let hit = (0..hit)
            .map(|_| keys[choose(keys.len(), &mut rng)])
            .collect();
        let mut ranges = |count, length: usize| {
            (0..count)
                .map(|_| {
                    let start = rng.random_range(0..keys.len().saturating_sub(length).max(1));
                    let end = keys
                        .get(start + length)
                        .copied()
                        .unwrap_or_else(|| key(space, 0));
                    (keys[start], end)
                })
                .collect()
        };
        Self {
            oracle,
            zero,
            hit,
            short: ranges(short, 32),
            long: ranges(long, 2_000),
        }
    }

    pub(super) fn warm(&self, db: &DB) -> Result<()> {
        // Interleave the point streams to expose the controller to both hits and misses.
        let mut hits = self.hit.iter();
        for (index, key) in self.zero.iter().enumerate() {
            self.point(db, key)?;
            if index.is_multiple_of(4)
                && let Some(hit) = hits.next()
            {
                self.point(db, hit)?;
            }
        }
        for hit in hits {
            self.point(db, hit)?;
        }
        Ok(())
    }

    pub(super) fn measure(&self, db: &DB) -> Result<ReadResults> {
        Ok(ReadResults {
            zero: self.points(db, &self.zero)?,
            hit: self.points(db, &self.hit)?,
            short: self.ranges(db, &self.short)?,
            long: self.ranges(db, &self.long)?,
        })
    }

    pub(super) fn measure_points(&self, db: &DB) -> Result<(Phase, Phase)> {
        Ok((self.points(db, &self.zero)?, self.points(db, &self.hit)?))
    }

    fn points(&self, db: &DB, keys: &[Key]) -> Result<Phase> {
        db.clear_block_cache();
        db.reset_read_metrics();
        let mut elapsed = Duration::ZERO;
        for key in keys {
            elapsed += self.point(db, key)?;
        }
        Ok(Phase {
            elapsed,
            ops: keys.len(),
            metrics: db.metrics(),
        })
    }

    fn point(&self, db: &DB, key: &Key) -> Result<Duration> {
        let started = Instant::now();
        let found = db.get(key)?;
        let duration = started.elapsed();
        if found.as_ref() != self.oracle.get(key.as_slice()) {
            return Err(format!("point lookup differs from the oracle for {key:?}").into());
        }
        Ok(duration)
    }

    fn ranges(&self, db: &DB, ranges: &[(Key, Key)]) -> Result<Phase> {
        db.clear_block_cache();
        db.reset_read_metrics();
        let mut elapsed = Duration::ZERO;
        for (start, end) in ranges {
            let started = Instant::now();
            let found = db.scan(start, end)?;
            elapsed += started.elapsed();
            if !self.range_matches(&found, start, end) {
                return Err(
                    format!("range scan differs from the oracle for {start:?}..{end:?}").into(),
                );
            }
        }
        Ok(Phase {
            elapsed,
            ops: ranges.len(),
            metrics: db.metrics(),
        })
    }

    fn range_matches(&self, found: &[KeyValue], start: &Key, end: &Key) -> bool {
        self.oracle
            .range(start.to_vec()..end.to_vec())
            .eq(found.iter().map(|(key, value)| (key, value)))
    }
}

pub(super) struct ReadResults {
    pub(super) zero: Phase,
    pub(super) hit: Phase,
    pub(super) short: Phase,
    pub(super) long: Phase,
}

pub(super) struct Phase {
    elapsed: Duration,
    pub(super) ops: usize,
    pub(super) metrics: MetricsSnapshot,
}

impl Phase {
    pub(super) fn blocks_per_op(&self) -> f64 {
        self.metrics.block_reads as f64 / self.ops as f64
    }
    pub(super) fn micros_per_op(&self) -> f64 {
        self.elapsed.as_secs_f64() * 1e6 / self.ops as f64
    }
}

pub(super) fn check_reopen(
    dir: &Path,
    config: &EngineConfig,
    oracle: &Oracle,
    space: usize,
) -> Result<()> {
    let db = DB::open(dir, config.clone())?;
    Suite::seeded(
        oracle,
        space,
        [250, 250, 10, 10],
        Distribution::Uniform,
        0x1202,
    )
    .measure(&db)?;
    db.close()?;
    Ok(())
}
