use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use crate::CompactionConfig;
use crate::compaction::Version;

#[derive(Clone, Debug, Default)]
pub struct MetricsSnapshot {
    pub writes: u64,
    pub logical_write_bytes: u64,
    pub point_lookups: u64,
    pub range_scans: u64,
    pub flushed_bytes: u64,
    pub compacted_bytes: u64,
    pub flushes: u64,
    pub compactions: u64,
    pub compaction_time: Duration,
    /// Query data blocks read from the file, including cache misses and bypasses.
    pub block_reads: u64,
    pub sstable_bytes: u64,
    pub live_entries_in_sstables: u64,
    pub bloom_memory_bytes: u64,
    pub bloom_probes: u64,
    pub bloom_negatives: u64,
    pub bloom_false_positives: u64,
    pub l0_compactions: u64,
    pub l0_compaction_input_files: u64,
    pub l0_files: usize,
    pub level_files: Vec<usize>,
    pub immutable_memtables: usize,
    pub pending_compaction_bytes: u64,
    pub active_compactions: usize,
    /// Number of database-wide intervals in which at least one writer blocked.
    pub hard_stalls: u64,
    pub hard_stall_time: Duration,
    pub max_hard_stall: Duration,
    pub l0_hard_stalls: u64,
    pub l0_hard_stall_time: Duration,
    pub paced_writes: u64,
    pub pacing_wait_time: Duration,
}

impl MetricsSnapshot {
    /// Fraction of negative table lookups accepted by the filter.
    pub fn bloom_fpr(&self) -> f64 {
        let absent = self.bloom_negatives + self.bloom_false_positives;
        if absent == 0 {
            0.0
        } else {
            self.bloom_false_positives as f64 / absent as f64
        }
    }

    /// SSTable output bytes (flush plus compaction) per logical byte written.
    pub fn write_amplification(&self) -> f64 {
        if self.logical_write_bytes == 0 {
            return 0.0;
        }
        self.flushed_bytes.saturating_add(self.compacted_bytes) as f64
            / self.logical_write_bytes as f64
    }
}

#[derive(Default)]
pub(crate) struct BloomCounters {
    pub(crate) probes: AtomicU64,
    pub(crate) negatives: AtomicU64,
    pub(crate) false_positives: AtomicU64,
}

impl BloomCounters {
    pub(crate) fn reset(&self) {
        self.probes.store(0, Relaxed);
        self.negatives.store(0, Relaxed);
        self.false_positives.store(0, Relaxed);
    }
}

#[derive(Default)]
pub(crate) struct Counters {
    pub(crate) writes: AtomicU64,
    pub(crate) logical_write_bytes: AtomicU64,
    pub(crate) point_lookups: AtomicU64,
    pub(crate) range_scans: AtomicU64,
    pub(crate) flushed_bytes: AtomicU64,
    pub(crate) compacted_bytes: AtomicU64,
    pub(crate) flushes: AtomicU64,
    pub(crate) compactions: AtomicU64,
    pub(crate) compaction_nanos: AtomicU64,
    pub(crate) l0_compactions: AtomicU64,
    pub(crate) l0_compaction_input_files: AtomicU64,
    pub(crate) paced_writes: AtomicU64,
    pub(crate) pacing_wait_nanos: AtomicU64,
}

#[derive(Default)]
struct StallIntervals {
    active: Option<Instant>,
    count: u64,
    elapsed: Duration,
    max: Duration,
}

impl StallIntervals {
    fn begin(&mut self, now: Instant) {
        if self.active.is_none() {
            self.active = Some(now);
            self.count += 1;
        }
    }

    fn end(&mut self, now: Instant) {
        if let Some(start) = self.active.take() {
            let elapsed = now - start;
            self.elapsed += elapsed;
            self.max = self.max.max(elapsed);
        }
    }
}

#[derive(Default)]
pub(crate) struct Stalls {
    overall: StallIntervals,
    l0: StallIntervals,
}

impl Stalls {
    pub(crate) fn begin(&mut self, now: Instant, l0: bool) {
        self.overall.begin(now);
        if l0 {
            self.l0.begin(now);
        }
    }

    pub(crate) fn update(&mut self, stopped: bool, at_l0_ceiling: bool) {
        if !stopped {
            self.end();
        } else if !at_l0_ceiling {
            self.l0.end(Instant::now());
        } else if self.overall.active.is_some() {
            self.l0.begin(Instant::now());
        }
    }

    pub(crate) fn end(&mut self) {
        let now = Instant::now();
        self.overall.end(now);
        self.l0.end(now);
    }
}

impl Counters {
    pub(crate) fn snapshot(
        &self,
        version: &Version,
        config: &CompactionConfig,
        immutable_memtables: usize,
        active_compactions: usize,
        stalls: &Stalls,
    ) -> MetricsSnapshot {
        let now = Instant::now();
        let ongoing = stalls
            .overall
            .active
            .map_or(Duration::ZERO, |start| now - start);
        let l0_ongoing = stalls.l0.active.map_or(Duration::ZERO, |start| now - start);
        MetricsSnapshot {
            writes: self.writes.load(Relaxed),
            logical_write_bytes: self.logical_write_bytes.load(Relaxed),
            point_lookups: self.point_lookups.load(Relaxed),
            range_scans: self.range_scans.load(Relaxed),
            flushed_bytes: self.flushed_bytes.load(Relaxed),
            compacted_bytes: self.compacted_bytes.load(Relaxed),
            flushes: self.flushes.load(Relaxed),
            compactions: self.compactions.load(Relaxed),
            compaction_time: Duration::from_nanos(self.compaction_nanos.load(Relaxed)),
            block_reads: 0,
            sstable_bytes: version
                .levels
                .iter()
                .flatten()
                .map(|table| table.meta.size)
                .sum(),
            live_entries_in_sstables: version
                .levels
                .iter()
                .flatten()
                .map(|table| table.meta.entries)
                .sum(),
            bloom_memory_bytes: version
                .levels
                .iter()
                .flatten()
                .map(|table| table.bloom.read().memory_bytes() as u64)
                .sum(),
            bloom_probes: 0,
            bloom_negatives: 0,
            bloom_false_positives: 0,
            l0_compactions: self.l0_compactions.load(Relaxed),
            l0_compaction_input_files: self.l0_compaction_input_files.load(Relaxed),
            l0_files: version.levels[0].len(),
            level_files: version.levels.iter().map(Vec::len).collect(),
            immutable_memtables,
            pending_compaction_bytes: version.pending_bytes(config),
            active_compactions,
            hard_stalls: stalls.overall.count,
            hard_stall_time: stalls.overall.elapsed + ongoing,
            max_hard_stall: stalls.overall.max.max(ongoing),
            l0_hard_stalls: stalls.l0.count,
            l0_hard_stall_time: stalls.l0.elapsed + l0_ongoing,
            paced_writes: self.paced_writes.load(Relaxed),
            pacing_wait_time: Duration::from_nanos(self.pacing_wait_nanos.load(Relaxed)),
        }
    }
}
