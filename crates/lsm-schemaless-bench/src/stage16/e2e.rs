use super::Dataset;
use crate::{
    Result, elapsed,
    stage11::workload::Field,
    stage15::{find_scan, queries::queries, verify},
};
use datafusion::arrow::{array::Int64Array, record_batch::RecordBatch};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, collect_partitioned, displayable,
    execution_plan::reset_plan_states,
};
use datafusion::prelude::SessionContext;
use lsm_table::{CodegenMode, JitConfig, create_schemaless_jit_session, create_schemaless_session};
use serde::Serialize;
use std::sync::Arc;
use std::time::Instant;

#[derive(Serialize)]
pub(super) struct Measurement {
    corpus: &'static str,
    rows: usize,
    query: &'static str,
    threads: usize,
    amax_v5_mb: f64,
    amax_v6_mb: f64,
    v5_native_ms: f64,
    v6_native_ms: f64,
    v6_jit_ms: f64,
    v5_scan_ms: f64,
    v6_scan_ms: f64,
    scan_speedup: f64,
    e2e_v6jit_vs_v5native: f64,
    verified: bool,
}

async fn execute(
    ctx: &SessionContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<(Vec<RecordBatch>, f64)> {
    let plan = reset_plan_states(plan.clone())?;
    let task = ctx.task_ctx();
    let start = Instant::now();
    let batches = collect_partitioned(plan, task).await?;
    let ms = elapsed(start);
    Ok((batches.into_iter().flatten().collect(), ms))
}

fn median(mut samples: Vec<f64>) -> f64 {
    samples.sort_by(f64::total_cmp);
    (samples[(samples.len() - 1) / 2] + samples[samples.len() / 2]) / 2.
}

pub(crate) async fn plan(
    ctx: &SessionContext,
    sql: &str,
    threads: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let scan = find_scan(&plan).ok_or("missing schemaless scan")?;
    if scan.output_partitioning().partition_count() != threads {
        return Err("wrong scan partition count".into());
    }
    Ok(plan)
}

// Partition scheduling can reorder batches. Compare every timestamp and
// null outside the timer, without imposing a sort on the physical scan.
fn sorted_int64(batches: &[RecordBatch]) -> Result<Vec<Option<i64>>> {
    let mut values = vec![];
    for batch in batches {
        let a = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64 scan")?;
        values.extend(a.iter());
    }
    values.sort_unstable();
    Ok(values)
}

pub(super) async fn measure(
    data: &Dataset,
    threads: usize,
    samples: usize,
) -> Result<Vec<Measurement>> {
    let (jit, _rule) = create_schemaless_jit_session(
        threads,
        true,
        JitConfig {
            mode: CodegenMode::NeonSimd,
            ..Default::default()
        },
    );
    let sessions = [
        create_schemaless_session(threads, true),
        create_schemaless_session(threads, true),
        jit,
    ];
    for (ctx, provider) in sessions.iter().zip([0, 1, 1]) {
        ctx.register_table("events", data.providers[provider].clone())?;
    }
    let sql = format!(
        "SELECT json_get_i64(_doc, '$.{}') FROM events",
        Field::Time.path(data.corpus)
    );
    let mut scans = vec![];
    for ctx in &sessions[..2] {
        let p = plan(ctx, &sql, threads).await?;
        scans.push(find_scan(&p).unwrap().clone());
    }
    let mut floor = [vec![], vec![]];
    for round in 0..=samples {
        let mut output = [vec![], vec![]];
        for step in 0..2 {
            let i = (round + step) % 2;
            let (batches, ms) = execute(&sessions[i], &scans[i]).await?;
            output[i] = batches;
            if round > 0 {
                floor[i].push(ms);
            }
        }
        let v5 = sorted_int64(&output[0])?;
        if v5.len() != data.rows || v5 != sorted_int64(&output[1])? {
            return Err("timestamp scan mismatch".into());
        }
    }
    let [v5_scan_ms, v6_scan_ms] = floor.map(median);
    let mut results = vec![];
    let strings = data
        .predicates
        .iter()
        .map(|(name, sql, count)| (*name, sql.as_str(), 0, Some(*count)));
    let compute = queries(data.corpus)
        .iter()
        .filter(|q| {
            matches!(
                q.name,
                "BS1-PolyScore"
                    | "HL1-SlaBilling"
                    | "HL2-StatusRollup"
                    | "BGL1-DecayScore"
                    | "BGL3-HourRollup"
            )
        })
        .map(|q| (q.name, q.sql, q.group_keys, None));
    for (name, sql, keys, expected) in strings.chain(compute) {
        let mut plans = vec![];
        for ctx in &sessions {
            plans.push(plan(ctx, sql, threads).await?);
        }
        let explain = displayable(plans[2].as_ref()).indent(false).to_string();
        if expected.is_none()
            && cfg!(all(target_os = "macos", target_arch = "aarch64"))
            && !explain.contains("JitFusedFilterAggExec")
        {
            return Err(format!("{name} did not use TPDE:\n{explain}").into());
        }
        if expected.is_some()
            && !explain.contains(if name.ends_with("prefix") {
                "StrPrefix"
            } else {
                "StrEq"
            })
        {
            return Err(format!("missing string pushdown for {name}: {explain}").into());
        }
        let mut times = [vec![], vec![], vec![]];
        for round in 0..=samples {
            let mut outputs = [vec![], vec![], vec![]];
            for step in 0..3 {
                let i = (round + step) % 3;
                let (batches, ms) = execute(&sessions[i], &plans[i]).await?;
                outputs[i] = batches;
                if round > 0 {
                    times[i].push(ms);
                }
            }
            if let Some(n) = expected
                && sorted_int64(&outputs[0])? != [Some(n)]
            {
                return Err(format!("{name} count differs from raw input ({n})").into());
            }
            for other in &outputs[1..] {
                verify(&outputs[0], other, keys).map_err(|e| format!("{name} {threads}T: {e}"))?;
            }
        }
        let [v5_native_ms, v6_native_ms, v6_jit_ms] = times.map(median);
        results.push(Measurement {
            corpus: data.corpus.name(),
            rows: data.rows,
            query: name,
            threads,
            amax_v5_mb: data.sizes[0],
            amax_v6_mb: data.sizes[1],
            v5_native_ms,
            v6_native_ms,
            v6_jit_ms,
            v5_scan_ms,
            v6_scan_ms,
            scan_speedup: v5_scan_ms / v6_scan_ms,
            e2e_v6jit_vs_v5native: v5_native_ms / v6_jit_ms,
            verified: true,
        });
    }
    Ok(results)
}
