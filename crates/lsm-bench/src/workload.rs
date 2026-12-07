use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::thread::{self, ScopedJoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::unbounded;
use lsm_engine::{DB, MetricsSnapshot};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use rand_distr::{Distribution, Zipf};

use crate::stats::{self, Progress, Reads, Sample, Window, Writes};
use crate::{BenchResult, DistributionKind};

pub(crate) struct Workload {
    pub(crate) records: u64,
    pub(crate) value: Vec<u8>,
    pub(crate) distribution: DistributionKind,
    pub(crate) zipf_exponent: f64,
    pub(crate) writers: usize,
    pub(crate) readers: usize,
    pub(crate) scan_keys: u64,
    pub(crate) scan_fraction: f64,
    pub(crate) seed: u64,
}

impl Workload {
    fn keys(&self, seed: u64) -> Keys {
        let zipf = match self.distribution {
            DistributionKind::Uniform => None,
            DistributionKind::Zipf => Some(
                Zipf::new(self.records as f64, self.zipf_exponent)
                    .expect("validated Zipf parameters"),
            ),
        };
        Keys {
            random: SmallRng::seed_from_u64(seed),
            records: self.records,
            zipf,
        }
    }
}

struct Keys {
    random: SmallRng,
    records: u64,
    zipf: Option<Zipf<f64>>,
}

impl Keys {
    fn next(&mut self) -> u64 {
        match self.zipf {
            Some(zipf) => (zipf.sample(&mut self.random) as u64)
                .saturating_sub(1)
                .min(self.records - 1),
            None => self.random.random_range(0..self.records),
        }
    }
}

fn sleep_until(deadline: Instant) {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return;
        }
        thread::sleep(remaining);
    }
}

fn join<T>(handle: ScopedJoinHandle<'_, T>) -> BenchResult<T> {
    handle
        .join()
        .map_err(|_| "benchmark worker panicked".into())
}

struct Request {
    intended: Instant,
    key: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct Burst {
    pub(crate) normal: u64,
    pub(crate) high: u64,
    pub(crate) ratio: f64,
}

struct Segment {
    start: f64,
    stop: f64,
    weight: f64,
}

struct Schedule {
    segments: Vec<Segment>,
    index: usize,
    integrated: f64,
    base_rate: f64,
    ordinal: u64,
    count: u64,
}

impl Schedule {
    fn new(seconds: u64, mean_rate: f64, burst: Option<Burst>) -> Self {
        let mut segments = Vec::new();
        let mut start = 0;
        let mut high = false;
        while start < seconds {
            let (length, weight) = match burst {
                Some(burst) if high => (burst.high, burst.ratio),
                Some(burst) => (burst.normal, 1.0),
                None => (seconds, 1.0),
            };
            let stop = start.saturating_add(length).min(seconds);
            segments.push(Segment {
                start: start as f64,
                stop: stop as f64,
                weight,
            });
            start = stop;
            high = !high;
        }
        let weights: f64 = segments.iter().map(|s| (s.stop - s.start) * s.weight).sum();
        Self {
            segments,
            index: 0,
            integrated: 0.0,
            base_rate: mean_rate * seconds as f64 / weights,
            ordinal: 0,
            count: (mean_rate * seconds as f64).ceil() as u64,
        }
    }
}

impl Iterator for Schedule {
    type Item = Duration;

    fn next(&mut self) -> Option<Duration> {
        if self.ordinal == self.count {
            return None;
        }
        while let Some(segment) = self.segments.get(self.index) {
            let rate = self.base_rate * segment.weight;
            let offset = (self.ordinal as f64 - self.integrated) / rate;
            if offset.max(0.0) < segment.stop - segment.start {
                self.ordinal += 1;
                return Some(Duration::from_secs_f64(segment.start + offset.max(0.0)));
            }
            self.integrated += (segment.stop - segment.start) * rate;
            self.index += 1;
        }
        None
    }
}

pub(crate) struct Closed {
    pub(crate) strict: bool,
    pub(crate) measured_writes: u64,
    pub(crate) ops_per_sec: f64,
    pub(crate) mb_per_sec: f64,
    pub(crate) l0_input_mean: f64,
    pub(crate) hard_stall: Duration,
    pub(crate) l0_stall: Duration,
    pub(crate) pending_bytes: u64,
    pub(crate) samples: Vec<Sample>,
}

pub(crate) fn closed(
    db: &DB,
    workload: &Workload,
    warmup: Duration,
    measure: Duration,
    strict: bool,
) -> BenchResult<Closed> {
    let progress = Progress::default();
    let start = Instant::now() + Duration::from_millis(100);
    let window = Window {
        start,
        measure_from: start + warmup,
        end: start + warmup + measure,
    };
    let (done, receive_done) = crossbeam_channel::bounded(1);
    thread::scope(|scope| {
        let sampler = scope.spawn(|| stats::collect(db, &progress, window, receive_done));
        let workers: Vec<_> = (0..workload.writers)
            .map(|worker| {
                let progress = &progress;
                scope.spawn(move || -> BenchResult<u64> {
                    let mut keys = workload.keys(workload.seed.wrapping_add(worker as u64));
                    sleep_until(start);
                    let mut measured = 0;
                    while Instant::now() < window.end {
                        let began = Instant::now();
                        db.put(&keys.next().to_be_bytes(), &workload.value)?;
                        let done = Instant::now();
                        progress.writes.fetch_add(1, Relaxed);
                        if began >= window.measure_from && done < window.end {
                            measured += 1;
                        }
                    }
                    Ok(measured)
                })
            })
            .collect();
        // When warmup is zero, take the baseline before writes can start.
        if !warmup.is_zero() {
            sleep_until(window.measure_from);
        }
        let before = db.metrics();
        sleep_until(window.end);
        let after = db.metrics();
        let count = workers
            .into_iter()
            .map(|worker| join(worker)?)
            .sum::<BenchResult<u64>>();
        let _ = done.send(());
        let samples = join(sampler)?;
        let count = count?;
        let ops_per_sec = count as f64 / measure.as_secs_f64();
        let l0_inputs = after.l0_compaction_input_files - before.l0_compaction_input_files;
        let l0_jobs = after.l0_compactions - before.l0_compactions;
        Ok(Closed {
            strict,
            measured_writes: count,
            ops_per_sec,
            mb_per_sec: ops_per_sec * (8 + workload.value.len()) as f64 / 1_000_000.0,
            l0_input_mean: l0_inputs as f64 / l0_jobs.max(1) as f64,
            hard_stall: after.hard_stall_time.saturating_sub(before.hard_stall_time),
            l0_stall: after
                .l0_hard_stall_time
                .saturating_sub(before.l0_hard_stall_time),
            pending_bytes: after.pending_compaction_bytes,
            samples,
        })
    })
}

pub(crate) struct Open {
    pub(crate) writes: Writes,
    pub(crate) reads: Reads,
    pub(crate) offered: u64,
    pub(crate) rate: f64,
    pub(crate) elapsed: Duration,
    pub(crate) drain: Duration,
    pub(crate) metrics: MetricsSnapshot,
    pub(crate) samples: Vec<Sample>,
}

pub(crate) fn open(
    db: &DB,
    workload: &Workload,
    seconds: u64,
    rate: f64,
    burst: Option<Burst>,
    mixed: bool,
) -> BenchResult<Open> {
    let progress = Progress::default();
    let stop_reading = AtomicBool::new(false);
    let (send_requests, requests) = unbounded::<Request>();
    let (done, receive_done) = crossbeam_channel::bounded(1);
    let start = Instant::now() + Duration::from_millis(100);
    let end = start + Duration::from_secs(seconds);
    let window = Window {
        start,
        measure_from: start,
        end,
    };
    thread::scope(|scope| {
        let sampler = scope.spawn(|| stats::collect(db, &progress, window, receive_done));
        let writers: Vec<_> = (0..workload.writers)
            .map(|_| {
                let requests = requests.clone();
                let progress = &progress;
                scope.spawn(move || -> BenchResult<Writes> {
                    let mut latency = Writes::default();
                    for request in &requests {
                        let dequeued = Instant::now();
                        db.put(&request.key.to_be_bytes(), &workload.value)?;
                        latency.record(request.intended, dequeued, Instant::now());
                        progress.writes.fetch_add(1, Relaxed);
                    }
                    Ok(latency)
                })
            })
            .collect();
        drop(requests);
        let readers: Vec<_> = (0..if mixed { workload.readers } else { 0 })
            .map(|reader| {
                let progress = &progress;
                let stop = &stop_reading;
                scope.spawn(move || read(db, workload, reader, progress, start, stop))
            })
            .collect();

        let mut keys = workload.keys(workload.seed);
        let dispatch = (|| -> BenchResult<u64> {
            let mut count = 0;
            for offset in Schedule::new(seconds, rate, burst) {
                let intended = start + offset;
                sleep_until(intended);
                send_requests.send(Request {
                    intended,
                    key: keys.next(),
                })?;
                count += 1;
            }
            sleep_until(end);
            Ok(count)
        })();
        drop(send_requests);

        let writes = writers
            .into_iter()
            .try_fold(Writes::default(), |mut total, worker| {
                total.add(&join(worker)??);
                Ok::<_, crate::BenchError>(total)
            });
        let drained = Instant::now();
        stop_reading.store(true, Relaxed);
        let reads = readers
            .into_iter()
            .try_fold(Reads::default(), |mut total, worker| {
                total.add(&join(worker)??);
                Ok::<_, crate::BenchError>(total)
            });
        let elapsed = start.elapsed();
        let _ = done.send(());
        let samples = join(sampler)?;
        let offered = dispatch?;
        let writes = writes?;
        if offered != writes.total.count() {
            return Err("number of completed writes differs from scheduled arrivals".into());
        }
        Ok(Open {
            writes,
            reads: reads?,
            offered,
            rate,
            elapsed,
            drain: drained.saturating_duration_since(end),
            metrics: db.metrics(),
            samples,
        })
    })
}

fn read(
    db: &DB,
    workload: &Workload,
    reader: usize,
    progress: &Progress,
    start: Instant,
    stop: &AtomicBool,
) -> BenchResult<Reads> {
    let mut keys =
        workload.keys(workload.seed ^ (0x9e37_79b9_7f4a_7c15u64.wrapping_mul(reader as u64 + 1)));
    let mut stats = Reads::default();
    sleep_until(start);
    while !stop.load(Relaxed) {
        let key = keys.next();
        let scan = keys.random.random_bool(workload.scan_fraction);
        let began = Instant::now();
        if scan {
            let start_key = key.min(workload.records.saturating_sub(workload.scan_keys));
            let end = start_key + workload.scan_keys.min(workload.records);
            std::hint::black_box(db.scan(&start_key.to_be_bytes(), &end.to_be_bytes())?);
            stats.scan.record(began.elapsed());
        } else {
            std::hint::black_box(db.get(&key.to_be_bytes())?);
            stats.point.record(began.elapsed());
        }
        progress.reads.fetch_add(1, Relaxed);
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn burst_changes_local_rate_and_preserves_mean() {
        let arrivals: Vec<_> = Schedule::new(
            10,
            100.0,
            Some(Burst {
                normal: 3,
                high: 2,
                ratio: 4.0,
            }),
        )
        .collect();
        assert_eq!(arrivals.len(), 1000);
        let normal = arrivals
            .iter()
            .filter(|&&at| at < Duration::from_secs(3))
            .count();
        let high = arrivals
            .iter()
            .filter(|&&at| at >= Duration::from_secs(3) && at < Duration::from_secs(5))
            .count();
        assert!((high as f64 / 2.0 / (normal as f64 / 3.0) - 4.0).abs() < 0.05);
        assert!(arrivals.windows(2).all(|p| p[0] < p[1]));
    }

    #[test]
    fn intended_arrivals_survive_late_dispatch() {
        let start = Instant::now();
        let mut schedule = Schedule::new(2, 4.0, None);
        assert_eq!(schedule.next(), Some(Duration::ZERO));
        let stalled_until = start + Duration::from_millis(800);
        let arrivals: Vec<_> = schedule.take(3).map(|offset| start + offset).collect();
        assert_eq!(
            arrivals
                .iter()
                .map(|&at| stalled_until - at)
                .collect::<Vec<_>>(),
            vec![
                Duration::from_millis(550),
                Duration::from_millis(300),
                Duration::from_millis(50)
            ]
        );
    }
}
