use std::fs::File;
use std::hint::black_box;
use std::time::{Duration, Instant};

use lsm_engine::filters::{
    AerisFilter, BlockedBloom, MementoFilter, Proteus, RangeFilter, Snarf, SuRF, SuffixMode,
};
use serde::Serialize;

use super::Scale;
use super::workload::{Generator, Skew, WORKLOADS, negative_ranges, negative_strings};
use crate::Result;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bloom,
    SurfHash,
    SurfReal,
    Proteus,
    Snarf,
    Memento,
    Aeris,
}

impl Kind {
    const STRINGS: [Self; 3] = [Self::Bloom, Self::SurfHash, Self::SurfReal];
    const ALL: [Self; 7] = [
        Self::Bloom,
        Self::SurfHash,
        Self::SurfReal,
        Self::Proteus,
        Self::Snarf,
        Self::Memento,
        Self::Aeris,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Bloom => "BlockedBloom",
            Self::SurfHash => "SuRF-Hash",
            Self::SurfReal => "SuRF-Real",
            Self::Proteus => "Proteus",
            Self::Snarf => "SNARF",
            Self::Memento => "Memento",
            Self::Aeris => "Aeris",
        }
    }

    fn string(self, keys: &[Vec<u8>], bpk: f64) -> Box<dyn RangeFilter> {
        match self {
            Self::Bloom => Box::new(BlockedBloom::build(keys, bpk)),
            Self::SurfHash => Box::new(SuRF::build_for_budget(keys, SuffixMode::Hash(16), bpk)),
            Self::SurfReal => Box::new(SuRF::build_for_budget(keys, SuffixMode::Real(16), bpk)),
            _ => unreachable!("numeric filter in string experiment"),
        }
    }

    fn numeric(
        self,
        keys: &[u64],
        bpk: f64,
        width: u64,
        training: &[(u64, u64)],
    ) -> Box<dyn RangeFilter> {
        match self {
            Self::Bloom => Box::new(BlockedBloom::build_u64(keys, bpk)),
            Self::SurfHash => Box::new(SuRF::build_u64(keys, SuffixMode::Hash(16), bpk)),
            Self::SurfReal => Box::new(SuRF::build_u64(keys, SuffixMode::Real(16), bpk)),
            Self::Proteus => Box::new(Proteus::build(keys, bpk, training)),
            Self::Snarf => Box::new(Snarf::build(keys, bpk)),
            Self::Memento => Box::new(MementoFilter::build(keys, bpk, width)),
            Self::Aeris => Box::new(AerisFilter::build(keys, bpk, width)),
        }
    }
}

#[derive(Serialize)]
struct ParetoRow {
    dataset: &'static str,
    workload: &'static str,
    target_bpk: u8,
    filter: &'static str,
    actual_bpk: f64,
    fpr_pct: f64,
    build_mkeys_per_s: f64,
    probe_ns: f64,
    false_negatives: usize,
}

pub(super) fn pareto_numeric(
    out: &mut csv::Writer<File>,
    dataset: &'static str,
    keys: &[u64],
    correlated: bool,
    scale: Scale,
) -> Result<()> {
    for workload in WORKLOADS {
        let negatives = negative_ranges(keys, workload.1, scale.negatives, correlated, 42)?;
        let training = negative_ranges(keys, workload.1, scale.training, correlated, 57)?;
        for budget in [8, 12, 16, 20, 24] {
            for kind in Kind::ALL {
                let start = Instant::now();
                let filter = kind.numeric(keys, f64::from(budget), workload.1, &training);
                let build = start.elapsed();
                let start = Instant::now();
                let fps = negatives
                    .iter()
                    .filter(|&&(lo, hi)| black_box(filter.may_contain_range_u64(lo, hi)))
                    .count();
                let probe = start.elapsed();
                let false_negatives = keys
                    .iter()
                    .filter(|&&key| {
                        let lo = key.saturating_sub(workload.1 / 2);
                        !filter.may_contain_u64(key)
                            || !filter.may_contain_range_u64(lo, lo.saturating_add(workload.1 - 1))
                    })
                    .count();
                out.serialize(ParetoRow {
                    dataset,
                    workload: workload.0,
                    target_bpk: budget,
                    filter: kind.name(),
                    actual_bpk: filter.bits_per_key(keys.len()),
                    fpr_pct: 100.0 * fps as f64 / negatives.len() as f64,
                    build_mkeys_per_s: keys.len() as f64 / build.as_secs_f64().max(1e-9) / 1e6,
                    probe_ns: probe.as_nanos() as f64 / negatives.len() as f64,
                    false_negatives,
                })?;
                if false_negatives != 0 {
                    return Err(format!(
                        "{dataset} {} {} lost {false_negatives} keys",
                        workload.0,
                        kind.name()
                    )
                    .into());
                }
            }
        }
    }
    Ok(())
}

pub(super) fn pareto_strings(
    out: &mut csv::Writer<File>,
    keys: &[Vec<u8>],
    scale: Scale,
) -> Result<()> {
    for workload in WORKLOADS {
        let negatives = negative_strings(keys, workload.1, scale.negatives)?;
        for budget in [8, 12, 16, 20, 24] {
            for kind in Kind::STRINGS {
                let start = Instant::now();
                let filter = kind.string(keys, f64::from(budget));
                let build = start.elapsed();
                let start = Instant::now();
                let fps = negatives
                    .iter()
                    .filter(|(lo, hi)| black_box(filter.may_contain_range_bytes(lo, hi)))
                    .count();
                let probe = start.elapsed();
                let false_negatives = keys
                    .iter()
                    .filter(|key| {
                        if !filter.may_contain_bytes(key) {
                            return true;
                        }
                        if workload.1 == 1 {
                            return false;
                        }
                        let mut high = key.to_vec();
                        high.push(255);
                        !filter.may_contain_range_bytes(key, &high)
                    })
                    .count();
                out.serialize(ParetoRow {
                    dataset: "bluesky_did",
                    workload: workload.0,
                    target_bpk: budget,
                    filter: kind.name(),
                    actual_bpk: filter.bits_per_key(keys.len()),
                    fpr_pct: 100.0 * fps as f64 / negatives.len() as f64,
                    build_mkeys_per_s: keys.len() as f64 / build.as_secs_f64().max(1e-9) / 1e6,
                    probe_ns: probe.as_nanos() as f64 / negatives.len() as f64,
                    false_negatives,
                })?;
                if false_negatives != 0 {
                    return Err(
                        format!("{} lost {false_negatives} Bluesky DIDs", kind.name()).into(),
                    );
                }
            }
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct SkewRow {
    dataset: &'static str,
    workload: &'static str,
    target_bpk: u8,
    skew: &'static str,
    filter: &'static str,
    actual_bpk: f64,
    effective_fpr_pct: f64,
    false_positives: usize,
    adaptations: usize,
    probe_ns: f64,
    false_negatives: usize,
}

enum TemporalFilter {
    Static(Box<dyn RangeFilter>),
    Adaptive(Box<AerisFilter>),
}

impl TemporalFilter {
    fn filter(&self) -> &dyn RangeFilter {
        match self {
            Self::Static(filter) => &**filter,
            Self::Adaptive(filter) => &**filter,
        }
    }
}

pub(super) fn temporal(
    out: &mut csv::Writer<File>,
    dataset: &'static str,
    keys: &[u64],
    scale: Scale,
) -> Result<()> {
    for workload in &WORKLOADS[..2] {
        let mut pool = negative_ranges(keys, workload.1, scale.negatives, false, 31)?;
        pool.sort_unstable();
        pool.dedup();
        // Randomize ranks independent of numerical key order.
        let mut rng = Generator(789);
        for i in (1..pool.len()).rev() {
            pool.swap(i, rng.index(i + 1));
        }
        let training = negative_ranges(keys, workload.1, scale.training, false, 37)?;
        for skew in [
            Skew::Uniform,
            Skew::Zipf(0.99),
            Skew::Zipf(1.2),
            Skew::Zipf(1.5),
        ] {
            let stream = skew.stream(pool.len(), scale.stream, 667);
            let kinds = Kind::ALL
                .into_iter()
                .filter(|&kind| kind != Kind::SurfHash && (workload.1 == 1 || kind != Kind::Bloom));
            for budget in [12, 16] {
                for kind in kinds.clone() {
                    let bpk = f64::from(budget);
                    let mut filter = if kind == Kind::Aeris {
                        TemporalFilter::Adaptive(Box::new(AerisFilter::build(
                            keys, bpk, workload.1,
                        )))
                    } else {
                        TemporalFilter::Static(kind.numeric(keys, bpk, workload.1, &training))
                    };
                    let mut repaired = vec![false; pool.len()];
                    let mut false_positives = 0;
                    let mut repair_time = Duration::ZERO;
                    let start = Instant::now();
                    for &index in &stream {
                        let (lo, hi) = pool[index];
                        if !black_box(filter.filter().may_contain_range_u64(lo, hi)) {
                            continue;
                        }
                        false_positives += 1;
                        if let TemporalFilter::Adaptive(aeris) = &mut filter {
                            let repair = Instant::now();
                            if repaired[index]
                                || !aeris.adapt_range(lo, hi)
                                || aeris.may_contain_range_u64(lo, hi)
                            {
                                return Err(
                                    "Aeris failed to repair a verified false positive".into()
                                );
                            }
                            repaired[index] = true;
                            repair_time += repair.elapsed();
                        }
                    }
                    let probe = start.elapsed().saturating_sub(repair_time);
                    let false_negatives = keys
                        .iter()
                        .filter(|&&key| {
                            let lo = key.saturating_sub(workload.1 / 2);
                            !filter.filter().may_contain_u64(key)
                                || !filter
                                    .filter()
                                    .may_contain_range_u64(lo, lo.saturating_add(workload.1 - 1))
                        })
                        .count();
                    let adaptations = match &filter {
                        TemporalFilter::Adaptive(aeris) => {
                            if pool.iter().zip(&repaired).any(|(&(lo, hi), &done)| {
                                done && aeris.may_contain_range_u64(lo, hi)
                            }) {
                                return Err(
                                    "Aeris reintroduced a previously repaired false positive"
                                        .into(),
                                );
                            }
                            aeris.adaptations()
                        }
                        TemporalFilter::Static(_) => 0,
                    };
                    out.serialize(SkewRow {
                        dataset,
                        workload: workload.0,
                        target_bpk: budget,
                        skew: skew.name(),
                        filter: kind.name(),
                        actual_bpk: filter.filter().bits_per_key(keys.len()),
                        effective_fpr_pct: 100.0 * false_positives as f64 / stream.len() as f64,
                        false_positives,
                        adaptations,
                        probe_ns: probe.as_nanos() as f64 / stream.len() as f64,
                        false_negatives,
                    })?;
                    if false_negatives != 0 {
                        return Err(format!(
                            "{dataset} {} lost {false_negatives} keys after the temporal stream",
                            kind.name()
                        )
                        .into());
                    }
                }
            }
        }
    }
    Ok(())
}
