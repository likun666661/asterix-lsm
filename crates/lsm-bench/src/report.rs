use std::io::{self, Write};

use lsm_engine::FlowControlPolicy;

use crate::stats::Latency;
use crate::workload::{Closed, Open};
use crate::{Args, Scenario, Settings};

pub(crate) struct Run {
    pub(crate) scenario: Scenario,
    pub(crate) policy: FlowControlPolicy,
    pub(crate) result: Open,
}

pub(crate) fn policy_id(policy: FlowControlPolicy) -> &'static str {
    match policy {
        FlowControlPolicy::NoLimitHardStall => "hard-stall",
        FlowControlPolicy::RateLimiterPacing => "pacing",
    }
}

fn distribution_row(
    w: &mut impl Write,
    run: &Run,
    kind: &str,
    latency: &Latency,
) -> io::Result<()> {
    let [p50, p90, p95, p99, p999] = latency.quantiles_ms();
    let [sla50, sla200, sla1000] = latency.violations_pct();
    writeln!(
        w,
        "| {} | {} | {kind} | {} | {p50:.3} | {p90:.3} | {p95:.3} | {p99:.3} | {p999:.3} | {sla50:.3} | {sla200:.3} | {sla1000:.3} |",
        run.scenario.name(),
        policy_id(run.policy),
        latency.count()
    )
}

pub(crate) fn write(
    w: &mut impl Write,
    args: &Args,
    settings: &Settings,
    seed_levels: &[usize],
    closed: &[Closed],
    open: &[Run],
) -> io::Result<()> {
    let e = &settings.engine;
    let c = &e.compaction;
    let workload = &settings.workload;
    writeln!(w, "# Stage 1 benchmark report\n")?;
    writeln!(w, "## Configuration\n")?;
    writeln!(
        w,
        "- Preload {} keys with {}-byte values and 8-byte keys. Seed {}. Key selection {:?} (Zipf exponent {}). The same settled preload was copied to each run. Initial file counts by level were {:?}.",
        workload.records,
        workload.value.len(),
        workload.seed,
        workload.distribution,
        workload.zipf_exponent,
        seed_levels
    )?;
    writeln!(
        w,
        "- {} writers and {} closed-loop readers in mixed runs, with {:.0}% of read requests using scans of {} keys. Readers continued while queued writes drained.",
        workload.writers,
        workload.readers,
        workload.scan_fraction * 100.0,
        workload.scan_keys
    )?;
    writeln!(
        w,
        "- Flush and compaction shared a {:.3} MB/s SSTable output budget. Each run used {} compaction worker(s), {:?} selection, {} KiB memtables, up to {} immutable memtables, {} KiB output partitions, and {} KiB data blocks.",
        e.bg_io_bandwidth_mb_per_sec.unwrap_or(f64::INFINITY),
        c.max_compaction_threads,
        c.selection,
        e.memtable_bytes / 1024,
        e.max_imm_memtables,
        c.target_sstable_size / 1024,
        e.data_block_bytes / 1024
    )?;
    writeln!(
        w,
        "- L0 compaction / slowdown / stop thresholds were {} / {} / {}. L1 budget was {} MiB with a {}× multiplier and {} levels including L0. Decoded block cache was {} MiB. Periodic SSTable sync was {} MiB and per-write WAL sync was {}.",
        c.l0_compaction_trigger,
        c.l0_slowdown_trigger,
        c.l0_stop_writes_trigger,
        c.l1_base_size >> 20,
        c.level_size_multiplier,
        c.levels,
        e.block_cache_bytes >> 20,
        e.periodic_sync_bytes >> 20,
        e.sync_wal
    )?;
    writeln!(
        w,
        "- Open arrivals ran for {} s at {:.0}% of the strict closed-system rate. Burst cycles used {} s normal and {} s high at a {:.2}× rate ratio, normalized to the same scheduled mean. Strict L0 batching in the open phase was {}. Policy IDs `hard-stall` and `pacing` denote `NoLimitHardStall` and `RateLimiterPacing`.\n",
        settings.open_secs,
        args.utilization * 100.0,
        settings.burst.normal,
        settings.burst.high,
        settings.burst.ratio,
        args.strict_running
    )?;

    writeln!(w, "## Closed-system testing\n")?;
    writeln!(
        w,
        "Both runs used NoLimitHardStall with a {} s warmup and {} s measured window. Throughput counts writes that began and completed inside the measured window. MB/s includes the logical key and value bytes.\n",
        settings.warmup.as_secs(),
        settings.closed.as_secs()
    )?;
    writeln!(
        w,
        "| L0 batching | Writes | Wmax ops/s | Wmax MB/s | Mean L0 inputs/job | Hard-stall s | L0 hard-stall s | Compaction debt at cutoff (bytes) |"
    )?;
    writeln!(w, "|---|---:|---:|---:|---:|---:|---:|---:|")?;
    for run in closed {
        let label = if run.strict { "Strict" } else { "Elastic" };
        writeln!(
            w,
            "| {label} | {} | {:.2} | {:.3} | {:.2} | {:.3} | {:.3} | {} |",
            run.measured_writes,
            run.ops_per_sec,
            run.mb_per_sec,
            run.l0_input_mean,
            run.hard_stall.as_secs_f64(),
            run.l0_stall.as_secs_f64(),
            run.pending_bytes
        )?;
    }
    writeln!(w, "\n## Open-system running\n")?;
    writeln!(
        w,
        "Each scheduled write retained its intended monotonic timestamp through dispatch, queueing, and completion. The elapsed time used for achieved throughput includes queue drain. Hard-stall durations are database-wide blocked intervals. L0 stall time is the portion at the L0 stop threshold. SSTable write amplification covers work completed during the run and excludes the WAL.\n"
    )?;
    writeln!(
        w,
        "| Workload | Policy | Offered ops/s | Writes completed | Write ops/s | Point ops/s | Scan ops/s | Drain s | Hard stalls | Hard-stall s | Longest stall ms | L0 stalls | L0 stall s | Paced writes | SSTable WA | Debt at end (bytes) |"
    )?;
    writeln!(
        w,
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    )?;
    for run in open {
        let r = &run.result;
        let elapsed = r.elapsed.as_secs_f64();
        let m = &r.metrics;
        writeln!(
            w,
            "| {} | {} | {:.2} | {} | {:.2} | {:.2} | {:.2} | {:.3} | {} | {:.3} | {:.3} | {} | {:.3} | {} | {:.3} | {} |",
            run.scenario.name(),
            policy_id(run.policy),
            r.rate,
            r.offered,
            r.offered as f64 / elapsed,
            r.reads.point.count() as f64 / elapsed,
            r.reads.scan.count() as f64 / elapsed,
            r.drain.as_secs_f64(),
            m.hard_stalls,
            m.hard_stall_time.as_secs_f64(),
            m.max_hard_stall.as_secs_f64() * 1e3,
            m.l0_hard_stalls,
            m.l0_hard_stall_time.as_secs_f64(),
            m.paced_writes,
            m.write_amplification(),
            m.pending_compaction_bytes
        )?;
    }
    writeln!(w, "\n### Latency and SLA\n")?;
    writeln!(
        w,
        "Latency is in milliseconds. SLA columns are percentages strictly greater than each threshold. Read times measure the point or scan call in closed-loop readers.\n"
    )?;
    writeln!(
        w,
        "| Workload | Policy | Measurement | Samples | P50 | P90 | P95 | P99 | P99.9 | >50 ms % | >200 ms % | >1000 ms % |"
    )?;
    writeln!(
        w,
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    )?;
    for run in open {
        for (kind, latency) in [
            ("Write queue", &run.result.writes.queue),
            ("Write service", &run.result.writes.service),
            ("Write total", &run.result.writes.total),
            ("Point lookup", &run.result.reads.point),
            ("Short scan", &run.result.reads.scan),
        ] {
            if latency.count() > 0 {
                distribution_row(w, run, kind, latency)?;
            }
        }
    }
    Ok(())
}
