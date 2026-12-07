use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, RecvTimeoutError};
use hdrhistogram::Histogram;
use lsm_engine::{DB, MetricsSnapshot};

pub(crate) const SLA_MS: [u64; 3] = [50, 200, 1000];
const QUANTILES: [f64; 5] = [0.5, 0.9, 0.95, 0.99, 0.999];

pub(crate) struct Latency {
    histogram: Histogram<u64>,
    violations: [u64; 3],
}

impl Default for Latency {
    fn default() -> Self {
        Self {
            histogram: Histogram::new(3).expect("valid histogram precision"),
            violations: [0; 3],
        }
    }
}

impl Latency {
    pub(crate) fn record(&mut self, duration: Duration) {
        self.histogram
            .record(duration.as_nanos() as u64)
            .expect("auto-resizing histogram");
        for (limit, violations) in SLA_MS.into_iter().zip(&mut self.violations) {
            *violations += u64::from(duration > Duration::from_millis(limit));
        }
    }

    pub(crate) fn add(&mut self, other: &Self) {
        self.histogram
            .add(&other.histogram)
            .expect("matching histogram precision");
        for (count, other) in self.violations.iter_mut().zip(other.violations) {
            *count += other;
        }
    }

    pub(crate) fn count(&self) -> u64 {
        self.histogram.len()
    }

    pub(crate) fn quantiles_ms(&self) -> [f64; 5] {
        QUANTILES.map(|q| self.histogram.value_at_quantile(q) as f64 / 1_000_000.0)
    }

    pub(crate) fn violations_pct(&self) -> [f64; 3] {
        self.violations
            .map(|count| 100.0 * count as f64 / self.count().max(1) as f64)
    }
}

#[derive(Default)]
pub(crate) struct Writes {
    pub(crate) queue: Latency,
    pub(crate) service: Latency,
    pub(crate) total: Latency,
}

impl Writes {
    pub(crate) fn record(&mut self, intended: Instant, dequeued: Instant, completed: Instant) {
        self.queue.record(dequeued - intended);
        self.service.record(completed - dequeued);
        self.total.record(completed - intended);
    }

    pub(crate) fn add(&mut self, other: &Self) {
        self.queue.add(&other.queue);
        self.service.add(&other.service);
        self.total.add(&other.total);
    }
}

#[derive(Default)]
pub(crate) struct Reads {
    pub(crate) point: Latency,
    pub(crate) scan: Latency,
}

impl Reads {
    pub(crate) fn add(&mut self, other: &Self) {
        self.point.add(&other.point);
        self.scan.add(&other.scan);
    }
}

#[derive(Default)]
pub(crate) struct Progress {
    pub(crate) writes: AtomicU64,
    pub(crate) reads: AtomicU64,
}

#[derive(Clone, Copy)]
pub(crate) struct Window {
    pub(crate) start: Instant,
    pub(crate) measure_from: Instant,
    pub(crate) end: Instant,
}

impl Window {
    fn interval(&self, from: Instant, to: Instant) -> &'static str {
        if to <= self.measure_from {
            "warmup"
        } else if from < self.measure_from {
            "warmup+measure"
        } else if from >= self.end {
            "drain"
        } else if to > self.end {
            "measure+drain"
        } else {
            "measure"
        }
    }
}

struct Snapshot {
    at: Instant,
    writes: u64,
    reads: u64,
    engine: MetricsSnapshot,
}

impl Snapshot {
    fn new(db: &DB, progress: &Progress, at: Instant) -> Self {
        Self {
            at,
            writes: progress.writes.load(Relaxed),
            reads: progress.reads.load(Relaxed),
            engine: db.metrics(),
        }
    }
}

pub(crate) struct Sample {
    elapsed: Duration,
    interval: Duration,
    phase: &'static str,
    writes: u64,
    reads: u64,
    metrics: MetricsSnapshot,
    stall: Duration,
    l0_stall: Duration,
}

fn sample(window: Window, previous: &Snapshot, current: &Snapshot) -> Sample {
    Sample {
        elapsed: current.at - window.start,
        interval: current.at - previous.at,
        phase: window.interval(previous.at, current.at),
        writes: current.writes - previous.writes,
        reads: current.reads - previous.reads,
        stall: current
            .engine
            .hard_stall_time
            .saturating_sub(previous.engine.hard_stall_time),
        l0_stall: current
            .engine
            .l0_hard_stall_time
            .saturating_sub(previous.engine.l0_hard_stall_time),
        metrics: current.engine.clone(),
    }
}

pub(crate) fn collect(
    db: &DB,
    progress: &Progress,
    window: Window,
    done: Receiver<()>,
) -> Vec<Sample> {
    let initial = Snapshot::new(db, progress, window.start);
    let mut previous = initial;
    let mut samples = Vec::new();
    let mut next = window.start + Duration::from_secs(1);
    loop {
        let end = match done.recv_deadline(next) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => true,
            Err(RecvTimeoutError::Timeout) => false,
        };
        let now = Instant::now();
        if now > previous.at {
            let current = Snapshot::new(db, progress, now);
            samples.push(sample(window, &previous, &current));
            previous = current;
        }
        if end {
            return samples;
        }
        while next <= now {
            next += Duration::from_secs(1);
        }
    }
}

pub(crate) fn csv_header(out: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        out,
        "run,phase,elapsed_s,interval_s,writes_completed,reads_completed,write_ops_s,read_ops_s,l0_files,immutable_memtables,pending_compaction_bytes,hard_stall_ms,l0_hard_stall_ms,flush_bytes_total,compaction_bytes_total,l0_input_files_total"
    )
}

pub(crate) fn csv_rows(out: &mut impl Write, run: &str, samples: &[Sample]) -> std::io::Result<()> {
    for row in samples {
        let seconds = row.interval.as_secs_f64();
        writeln!(
            out,
            "{run},{},{:.6},{seconds:.6},{},{},{:.3},{:.3},{},{},{},{:.3},{:.3},{},{},{}",
            row.phase,
            row.elapsed.as_secs_f64(),
            row.writes,
            row.reads,
            row.writes as f64 / seconds,
            row.reads as f64 / seconds,
            row.metrics.l0_files,
            row.metrics.immutable_memtables,
            row.metrics.pending_compaction_bytes,
            row.stall.as_secs_f64() * 1000.0,
            row.l0_stall.as_secs_f64() * 1000.0,
            row.metrics.flushed_bytes,
            row.metrics.compacted_bytes,
            row.metrics.l0_compaction_input_files,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_keeps_queue_delay_and_strict_sla_cutoffs() {
        let mut writes = Writes::default();
        let first = Instant::now();
        writes.record(
            first,
            first + Duration::from_millis(195),
            first + Duration::from_millis(200),
        );
        writes.record(
            first,
            first + Duration::from_millis(995),
            first + Duration::from_millis(1001),
        );
        assert_eq!(writes.total.violations_pct(), [100.0, 50.0, 50.0]);
        assert!(writes.queue.quantiles_ms()[4] > 990.0);
        assert!(writes.service.quantiles_ms()[4] < 7.0);
    }
}
