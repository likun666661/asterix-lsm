mod report;
mod workload;

use std::error::Error;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use lsm_engine::{FlushPolicy, MemoryTuner, TunerConfig};

use crate::report::{Host, Report};
use crate::workload::{Cost, Fixture, KIB, MIB, PAGE_BYTES, System, Workload, write_amplification};

const FLUSH_OPS: usize = 98_304;
const SCORE_OPS: usize = 65_536;
const WARM_OPS: usize = 16_384;
const CYCLE_OPS: usize = 24_576;
const SEED: u64 = 0xa3bc_41d8_19ce_af57;
const SSD_WEIGHT: f64 = 2.0;
const POLICIES: [FlushPolicy; 4] = [
    FlushPolicy::Static,
    FlushPolicy::MaxMemory,
    FlushPolicy::MinLsn,
    FlushPolicy::Optimal,
];

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn main() -> Result<()> {
    let host = Host::capture()?;
    let started = Instant::now();
    let mut report = Report::new(host);
    eprintln!("Experiment 1 · shared write memory and flush policies");
    let fixture = Fixture::new(10 * 1024)?;
    report.flush_base = fixture.disk_bytes * 8;
    let flush = flush_policies(&fixture, &mut report)?;
    drop(fixture);

    let fixture = Fixture::new(16 * 1024)?;
    report.mixed_base = fixture.disk_bytes * 4;
    eprintln!("Experiment 2 · static cost curves and tuned splits");
    let curve = cost_curve(&fixture, &mut report)?;
    eprintln!("Experiment 3 · write ratio and memory tuning");
    let mechanics = tuner_mechanics(&fixture, &mut report)?;
    eprintln!("Experiment 4 · phase shift and shrinking-region caps");
    let shift = phase_shift(&fixture, &mut report)?;
    let elapsed = started.elapsed();

    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs");
    for (name, contents) in [
        ("flush-policies.csv", flush),
        ("cost-curve.csv", curve),
        ("tuner-mechanics.csv", mechanics),
        ("tuner-responsiveness.csv", shift),
        ("raw-report.md", report.render(elapsed)?),
    ] {
        std::fs::write(docs.join(format!("stage3-ch6-{name}")), contents)?;
    }
    eprintln!(
        "Completed four experiments in {:.1} seconds",
        elapsed.as_secs_f64()
    );
    Ok(())
}

fn flush_policies(fixture: &Fixture, report: &mut Report) -> Result<String> {
    let mut csv = String::from(
        "sweep,policy,write_mem_mb,skew,ops,elapsed_s,ops_per_sec,disk_write_kb_per_op,write_amp,flush_mem_count,flush_log_count,hot_mem_share_pct,cold_mem_share_pct\n",
    );
    let sizes = [2, 4, 8, 16].map(|write| ("memory", write, 80));
    let skews = [50, 70, 80, 90].map(|hot| ("skew", 8, hot));
    for (sweep, write, hot) in sizes.into_iter().chain(skews) {
        for policy in POLICIES {
            let system = System::new(fixture, 8, write * MIB, 4 * MIB, 0, policy)?;
            let run = Workload::new(SEED).writes(&system, fixture.keys, FLUSH_OPS, hot)?;
            let elapsed = run.elapsed.as_secs_f64();
            let stats = system.counters();
            let bytes = stats.bytes_written();
            let amp = write_amplification(bytes, FLUSH_OPS);
            let throughput = FLUSH_OPS as f64 / elapsed;
            assert!(bytes > (write * MIB) as u64 && stats.flush_mem + stats.flush_log > 0);
            assert!((0.0..=1.0).contains(&run.hot_share));
            writeln!(
                csv,
                "{sweep},{policy:?},{write},{hot}-{},{},{elapsed:.6},{throughput:.3},{:.6},{amp:.6},{},{},{:.4},{:.4}",
                100 - hot,
                FLUSH_OPS,
                bytes as f64 / (KIB * FLUSH_OPS as f64),
                stats.flush_mem,
                stats.flush_log,
                run.hot_share * 100.0,
                (1.0 - run.hot_share) * 100.0
            )?;
            if sweep == "memory" && write == 8 {
                writeln!(
                    report.flush_table,
                    "| {policy:?} | {throughput:.0} | {amp:.3} | {} | {} | {:.1}% |",
                    stats.flush_mem,
                    stats.flush_log,
                    run.hot_share * 100.0
                )?;
            }
            eprintln!(
                "  {sweep} {policy:?}, {write} MiB, {hot}-{} · {amp:.3}×, {elapsed:.1}s",
                100 - hot
            );
        }
    }
    Ok(csv)
}

#[derive(Clone, Copy)]
struct Score {
    write: usize,
    cost: Cost,
}

impl Score {
    fn weighted(self) -> f64 {
        self.cost.weighted(SSD_WEIGHT)
    }
}

fn score(fixture: &Fixture, memory: usize, write: usize) -> Result<Score> {
    let system = System::new(
        fixture,
        4,
        write,
        memory - write,
        memory / 4,
        FlushPolicy::Optimal,
    )?;
    let mut workload = Workload::new(SEED);
    workload.mixed(&system, fixture.keys, WARM_OPS, 50)?;
    system.settle(true)?;
    let before = system.counters();
    system.cache.take_tuner_read_window();
    workload.mixed(&system, fixture.keys, SCORE_OPS, 50)?;
    system.settle(true)?;
    let reads = system.cache.take_tuner_read_window();
    let after = system.counters();
    let cost = Cost::observed(SCORE_OPS, before, after, reads);
    assert!(cost.write > 0.0 && cost.merge_read > 0.0 && cost.query_read > 0.0);
    Ok(Score { write, cost })
}

fn cost_curve(fixture: &Fixture, report: &mut Report) -> Result<String> {
    let mut csv = String::from(
        "experiment,mode,total_mem_mb,write_mem_mb,cache_mem_mb,ops,write_kb_op,merge_read_kb_op,query_read_kb_op,weighted_cost_kb_op\n",
    );
    for memory in [12, 16, 24] {
        let total = memory * MIB;
        let mut grid = Vec::new();
        for write in std::iter::once(1).chain((2..memory).step_by(2)) {
            let scores = score(fixture, total, write * MIB)?;
            curve_row(&mut csv, "grid", "static", total, scores)?;
            eprintln!(
                "  {memory:2} MiB grid, {write:2} MiB write · {:.3} KiB/op",
                scores.weighted()
            );
            if memory == 16 {
                writeln!(
                    report.curve_table,
                    "| {write} | {} | {:.3} | {:.3} | {:.3} | {:.3} |",
                    memory - write,
                    scores.cost.write,
                    scores.cost.merge_read,
                    scores.cost.query_read,
                    scores.weighted()
                )?;
            }
            grid.push(scores);
        }
        let opt = *grid
            .iter()
            .min_by(|a, b| a.weighted().total_cmp(&b.weighted()))
            .unwrap();
        let half = *grid.iter().find(|row| row.write == total / 2).unwrap();
        let system = tuning_system(fixture, total)?;
        let mut tuner = new_tuner(&system, total, SSD_WEIGHT, 0.10)?;
        let mut workload = Workload::new(SEED ^ 0xf73a_910e_5443_6d9a);
        for _ in 0..12 {
            workload.mixed(&system, fixture.keys, CYCLE_OPS, 50)?;
            tuner.tune(CYCLE_OPS as u64)?;
        }
        let tuned_write = system.pool.write_memory_budget();
        drop(system);
        let tuned = score(fixture, total, tuned_write)?;
        for (mode, scores) in [
            ("tuned", tuned),
            ("opt", opt),
            ("min-static", grid[0]),
            ("50%-static", half),
        ] {
            curve_row(&mut csv, "comparison", mode, total, scores)?;
        }
        writeln!(
            report.accuracy_table,
            "| {memory} | {:.3} | {:.3} | {:.3} | {:.3} | {:.3} | {:.3} | {:+.1}% |",
            opt.write as f64 / MIB as f64,
            opt.weighted(),
            tuned.write as f64 / MIB as f64,
            tuned.weighted(),
            grid[0].weighted(),
            half.weighted(),
            100.0 * (tuned.weighted() / opt.weighted() - 1.0)
        )?;
        eprintln!(
            "  {memory:2} MiB tuned, {:.3} MiB write · {:.3} KiB/op",
            tuned.write as f64 / MIB as f64,
            tuned.weighted()
        );
    }
    Ok(csv)
}

fn curve_row(
    csv: &mut String,
    experiment: &str,
    mode: &str,
    total: usize,
    score: Score,
) -> Result<()> {
    writeln!(
        csv,
        "{experiment},{mode},{:.6},{:.6},{:.6},{SCORE_OPS},{:.6},{:.6},{:.6},{:.6}",
        total as f64 / MIB as f64,
        score.write as f64 / MIB as f64,
        (total - score.write) as f64 / MIB as f64,
        score.cost.write,
        score.cost.merge_read,
        score.cost.query_read,
        score.weighted()
    )?;
    Ok(())
}

fn tuning_system(fixture: &Fixture, total: usize) -> Result<System> {
    Ok(System::new(
        fixture,
        4,
        MIB,
        total - MIB,
        total / 4,
        FlushPolicy::Optimal,
    )?)
}

fn new_tuner(system: &System, total: usize, weight: f64, cap: f64) -> Result<MemoryTuner> {
    Ok(MemoryTuner::new(
        Arc::clone(&system.pool),
        Arc::clone(&system.cache),
        TunerConfig {
            total_memory_bytes: total,
            write_weight: weight,
            max_shrink_frac: cap,
            ..TunerConfig::default()
        },
    )?)
}

fn tuner_mechanics(fixture: &Fixture, report: &mut Report) -> Result<String> {
    let mut csv = String::from(
        "total_mem_mb,write_ratio_pct,cycle,ops_cum,write_mem_mb,cache_mem_mb,write_kb_op,merge_read_kb_op,query_read_kb_op,total_io_kb_op,write_deriv,read_deriv\n",
    );
    for memory in [12, 24] {
        for ratio in [10, 25, 50] {
            let system = tuning_system(fixture, memory * MIB)?;
            let mut tuner = new_tuner(&system, memory * MIB, 1.0, 0.10)?;
            let mut workload = Workload::new(SEED);
            let mut first = 0.0;
            let mut tail = 0.0;
            for cycle in 1..=14 {
                workload.mixed(&system, fixture.keys, CYCLE_OPS, ratio)?;
                let decision = tuner.tune(CYCLE_OPS as u64)?;
                let factor = PAGE_BYTES as f64 / KIB;
                let io = decision.weighted_pages_per_op * factor;
                writeln!(
                    csv,
                    "{memory},{ratio},{cycle},{},{:.6},{:.6},{:.6},{:.6},{:.6},{io:.6},{:.12e},{:.12e}",
                    cycle * CYCLE_OPS,
                    decision.old_write_bytes as f64 / MIB as f64,
                    decision.old_cache_bytes as f64 / MIB as f64,
                    decision.write_pages_per_op * factor,
                    decision.merge_read_pages_per_op * factor,
                    decision.query_read_pages_per_op * factor,
                    decision.derivatives.write,
                    decision.derivatives.read
                )?;
                if cycle == 1 {
                    first = io;
                }
                if cycle >= 12 {
                    tail += io / 3.0;
                }
            }
            let write = system.pool.write_memory_budget() as f64 / MIB as f64;
            writeln!(
                report.mechanics_table,
                "| {memory} | {ratio}% | {write:.3} | {first:.3} | {tail:.3} |"
            )?;
            eprintln!("  {memory:2} MiB, {ratio}% writes · {write:.3} MiB write");
        }
    }
    Ok(csv)
}

fn phase_shift(fixture: &Fixture, report: &mut Report) -> Result<String> {
    let mut csv = String::from(
        "max_step_pct,phase,cycle,ops_cum,write_mem_mb,cache_mem_mb,weighted_io_kb_op,ops_per_sec,cost_deriv\n",
    );
    for cap in [10, 30, 50, 100] {
        let system = tuning_system(fixture, 16 * MIB)?;
        let mut tuner = new_tuner(&system, 16 * MIB, SSD_WEIGHT, cap as f64 / 100.0)?;
        let mut workload = Workload::new(SEED);
        let mut at_shift = 0.0;
        let mut lowest = f64::INFINITY;
        let mut tail = 0.0;
        let mut changes = 0;
        let mut direction = 0_i8;
        let mut half_drop = None;
        for cycle in 1..=22 {
            let (phase, ratio) = if cycle <= 10 {
                ("write-heavy", 50)
            } else {
                ("read-heavy", 5)
            };
            let elapsed = workload.mixed(&system, fixture.keys, CYCLE_OPS, ratio)?;
            let decision = tuner.tune(CYCLE_OPS as u64)?;
            let io = decision.weighted_pages_per_op * (PAGE_BYTES as f64 / KIB);
            let write = decision.old_write_bytes as f64 / MIB as f64;
            let next = decision.new_write_bytes as f64 / MIB as f64;
            writeln!(
                csv,
                "{cap},{phase},{cycle},{},{write:.6},{:.6},{io:.6},{:.3},{:.12e}",
                cycle * CYCLE_OPS,
                decision.old_cache_bytes as f64 / MIB as f64,
                CYCLE_OPS as f64 / elapsed.as_secs_f64(),
                decision.derivatives.weighted
            )?;
            if cycle == 10 {
                at_shift = next;
            }
            if cycle > 10 {
                lowest = lowest.min(next);
                if next <= 1.0 + (at_shift - 1.0) / 2.0 && at_shift > 1.0 {
                    half_drop.get_or_insert(cycle - 10);
                }
                let current = match decision.new_write_bytes.cmp(&decision.old_write_bytes) {
                    std::cmp::Ordering::Less => -1,
                    std::cmp::Ordering::Equal => 0,
                    std::cmp::Ordering::Greater => 1,
                };
                if current != 0 {
                    changes += usize::from(direction != 0 && current != direction);
                    direction = current;
                }
            }
            if cycle >= 20 {
                tail += io / 3.0;
            }
        }
        let final_write = system.pool.write_memory_budget() as f64 / MIB as f64;
        let half_drop = half_drop.map_or_else(|| "—".into(), |cycle| cycle.to_string());
        writeln!(
            report.shift_table,
            "| {cap}% | {at_shift:.3} | {lowest:.3} | {final_write:.3} | {half_drop} | {changes} | {tail:.3} |"
        )?;
        eprintln!("  {cap:3}% cap · {at_shift:.3} → {final_write:.3} MiB write");
    }
    Ok(csv)
}
