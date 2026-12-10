use std::fs::File;
use std::hint::black_box;
use std::time::Instant;

use lsm_engine::filters::{BlockedBloom, Grf, LsmShape, RangeFilter, Snarf, SuRF, SuffixMode};
use serde::Serialize;

use super::Scale;
use super::workload::{Generator, WORKLOADS, negative_ranges, uniform_keys};
use crate::Result;

struct Run {
    level: usize,
    index: usize,
    keys: Vec<u64>,
}

fn layout(count: usize) -> Vec<Run> {
    let mut rng = Generator(781);
    let mut left = count;
    let mut runs = Vec::new();
    for (level, run_count) in [4, 4, 3, 1].into_iter().enumerate() {
        for index in 0..run_count {
            let len = if level == 3 {
                left
            } else {
                (count * 10usize.pow(level as u32) / 1344).max(1)
            };
            left -= len;
            runs.push(Run {
                level,
                index,
                keys: uniform_keys(len, &mut rng),
            });
        }
    }
    runs
}

fn seeded_grf(runs: &[Run], bpk: f64) -> (Grf, LsmShape, &Run) {
    let mut updated = Grf::build(&runs.last().unwrap().keys, 4, bpk);
    for run in runs.iter().filter(|run| run.level == 2) {
        updated.on_flush(&run.keys);
        updated.on_compaction(0, 2);
    }
    let old_l0 = &runs[4];
    updated.on_flush(&old_l0.keys);
    let older = updated.shape().clone();
    updated.on_compaction(0, 1);
    for run in &runs[5..8] {
        updated.on_flush(&run.keys);
        updated.on_compaction(0, 1);
    }
    for run in &runs[..4] {
        updated.on_flush(&run.keys);
    }
    assert_eq!(updated.shape().run_counts(), &[4, 4, 3, 1]);
    (updated, older, old_l0)
}

/// Minimize the sum of run FPRs subject to the shared bit budget. The
/// continuous optimum for FPR exp(-ln(2)^2 * b) gives a single Lagrange
/// multiplier. Clamp to the supported BlockedBloom bit allocations.
fn monkey_budget(runs: &[Run], bpk: f64, n: usize) -> Vec<f64> {
    let c = std::f64::consts::LN_2.powi(2);
    let distribution = |offset: f64| {
        runs.iter()
            .map(move |run| (offset - (run.keys.len() as f64).ln() / c).clamp(4.0, 32.0))
    };
    let (mut low, mut high) = (0.0, 32.0 + (n as f64).ln() / c);
    for _ in 0..48 {
        let mid = (low + high) / 2.0;
        let bits: f64 = distribution(mid)
            .zip(runs)
            .map(|(bits, run)| bits * run.keys.len() as f64)
            .sum();
        if bits < n as f64 * bpk {
            low = mid;
        } else {
            high = mid;
        }
    }
    distribution(high).collect()
}

#[derive(Clone, Copy)]
enum Engine {
    Bloom,
    Monkey,
    Surf,
    Snarf,
    Global,
}

impl Engine {
    fn name(self) -> &'static str {
        match self {
            Self::Bloom => "PerRun-BlockedBloom",
            Self::Monkey => "Monkey-BlockedBloom",
            Self::Surf => "PerRun-SuRF-Real",
            Self::Snarf => "PerRun-SNARF",
            Self::Global => "Global-GRF (Shape Encoding)",
        }
    }

    fn build(self, keys: &[u64], bpk: f64) -> Box<dyn RangeFilter> {
        match self {
            Self::Bloom | Self::Monkey => Box::new(BlockedBloom::build_u64(keys, bpk)),
            Self::Surf => Box::new(SuRF::build_u64(keys, SuffixMode::Real(16), bpk)),
            Self::Snarf => Box::new(Snarf::build(keys, bpk)),
            Self::Global => unreachable!("GRF uses one index per round"),
        }
    }
}

#[derive(Serialize)]
struct RunRow {
    workload: &'static str,
    target_bpk: u8,
    engine: &'static str,
    actual_bpk: f64,
    filter_probes_per_query: f64,
    fp_runs_per_query: f64,
    probe_ns: f64,
    mvcc_false_negatives: usize,
}

pub(super) fn run(out: &mut csv::Writer<File>, scale: Scale) -> Result<()> {
    let runs = layout(scale.keys);
    let mut keys: Vec<_> = runs
        .iter()
        .flat_map(|run| run.keys.iter().copied())
        .collect();
    keys.sort_unstable();
    let negatives: Vec<_> = WORKLOADS[..3]
        .iter()
        .map(|workload| negative_ranges(&keys, workload.1, scale.negatives, false, 771))
        .collect::<Result<_>>()?;
    for budget in [12_u8, 16] {
        let bpk = f64::from(budget);
        let monkey = monkey_budget(&runs, bpk, keys.len());
        let (grf, older, old_l0) = seeded_grf(&runs, bpk);
        for engine in [
            Engine::Bloom,
            Engine::Monkey,
            Engine::Surf,
            Engine::Snarf,
            Engine::Global,
        ] {
            let global = matches!(engine, Engine::Global);
            let filters: Vec<_> = if global {
                Vec::new()
            } else {
                runs.iter()
                    .zip(&monkey)
                    .map(|(run, &monkey_bpk)| {
                        engine.build(
                            &run.keys,
                            if matches!(engine, Engine::Monkey) {
                                monkey_bpk
                            } else {
                                bpk
                            },
                        )
                    })
                    .collect()
            };
            let bytes = if global {
                grf.memory_bytes()
            } else {
                filters.iter().map(|filter| filter.memory_bytes()).sum()
            };
            for (workload, negatives) in WORKLOADS[..3].iter().zip(&negatives) {
                let mut probes = 0;
                let mut fp_runs = 0;
                let start = Instant::now();
                for &(lo, hi) in negatives {
                    if global {
                        probes += 1;
                        fp_runs += black_box(grf.probe_range(lo, hi, grf.shape())).len();
                    } else {
                        for (run, filter) in runs.iter().zip(&filters) {
                            if lo <= run.keys[run.keys.len() - 1] && hi >= run.keys[0] {
                                probes += 1;
                                fp_runs +=
                                    usize::from(black_box(filter.may_contain_range_u64(lo, hi)));
                            }
                        }
                    }
                }
                let time = start.elapsed();
                let range = |key: u64| {
                    let lo = key.saturating_sub(workload.1 / 2);
                    (lo, lo.saturating_add(workload.1 - 1))
                };
                let mut false_negatives = 0;
                for (i, run) in runs.iter().enumerate() {
                    for &key in &run.keys {
                        let (lo, hi) = range(key);
                        let expected = (run.level, run.index);
                        let hit = if global {
                            grf.probe_range(lo, hi, grf.shape()).contains(&expected)
                        } else {
                            filters[i].may_contain_range_u64(lo, hi)
                        };
                        false_negatives += usize::from(!hit);
                        if global && (run.level >= 2 || std::ptr::eq(run, old_l0)) {
                            let expected = if run.level >= 2 { expected } else { (0, 0) };
                            false_negatives +=
                                usize::from(!grf.probe_range(lo, hi, &older).contains(&expected));
                        }
                    }
                }
                let n = negatives.len() as f64;
                out.serialize(RunRow {
                    workload: workload.0,
                    target_bpk: budget,
                    engine: engine.name(),
                    actual_bpk: bytes as f64 * 8.0 / keys.len() as f64,
                    filter_probes_per_query: probes as f64 / n,
                    fp_runs_per_query: fp_runs as f64 / n,
                    probe_ns: time.as_nanos() as f64 / n,
                    mvcc_false_negatives: false_negatives,
                })?;
                if false_negatives != 0 {
                    return Err(format!(
                        "{} missed {false_negatives} visible run entries",
                        engine.name()
                    )
                    .into());
                }
            }
        }
    }
    Ok(())
}
