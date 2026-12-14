pub(crate) mod queries;

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, collect_partitioned, displayable,
};
use datafusion::prelude::SessionContext;
use lsm_engine::schemaless::Table;
use lsm_table::{
    CodegenMode, JitConfig, SchemalessScanExec, SchemalessTableProvider,
    create_schemaless_jit_session, create_schemaless_session,
};
use serde::Serialize;
use serde_json::json;

use crate::stage11::{
    engines::build_amax,
    workload::{self, Corpus, InputRow},
};
use crate::{Result, cache, elapsed};
use queries::{Query, queries};

const CSV_NAME: &str = "stage15-3corpus-jit-compute.csv";
const LEAF_ROWS: usize = 15_000;
const HTTP_ROWS: usize = 181_998;
const FIXTURE_ROWS: usize = 162;
const FIXTURE_LEAF_ROWS: usize = 9;
const THREADS: [usize; 2] = [1, 8];

struct Options {
    source: PathBuf,
    work: PathBuf,
    out: PathBuf,
    fixture: bool,
}

impl Options {
    fn parse(args: &[OsString]) -> Result<Self> {
        let mut source = None;
        let mut work = None;
        let mut out = None;
        let mut fixture = false;
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            let path = match arg.to_str() {
                Some("--source") if source.is_none() => &mut source,
                Some("--work") if work.is_none() => &mut work,
                Some("--out") if out.is_none() => &mut out,
                Some("--fixture") if !fixture => {
                    fixture = true;
                    continue;
                }
                _ => return Err(format!("unknown or repeated stage15 option {arg:?}").into()),
            };
            *path = Some(PathBuf::from(
                args.next()
                    .filter(|arg| !arg.to_string_lossy().starts_with("--"))
                    .ok_or_else(|| format!("stage15 option {arg:?} requires a path"))?,
            ));
        }
        let work = work.unwrap_or_else(|| {
            std::env::temp_dir().join(if fixture {
                "asterix-stage15-fixture-work"
            } else {
                "asterix-stage15-work"
            })
        });
        let out = out.unwrap_or_else(|| {
            if fixture {
                work.join("results")
            } else {
                PathBuf::from("docs/stage15")
            }
        });
        Ok(Self {
            source: source.unwrap_or_else(|| PathBuf::from("bench-data")),
            work,
            out,
            fixture,
        })
    }
}

#[derive(Serialize)]
struct Measurement {
    corpus: &'static str,
    rows: usize,
    query: &'static str,
    threads: usize,
    jit_operator: &'static str,
    jit_compile_us: f64,
    scan_ms: f64,
    native_e2e_ms: f64,
    jit_e2e_ms: f64,
    native_compute_ms: f64,
    jit_compute_ms: f64,
    e2e_speedup: f64,
    compute_speedup: f64,
    verified: bool,
}

pub(super) fn run(args: &[OsString]) -> Result<()> {
    let options = Options::parse(args)?;
    let source = if options.source.join("live-model.csv").is_file() {
        options.source.clone()
    } else {
        options.source.join("jsonbench-run")
    };
    let mut results = Vec::new();
    for corpus in Corpus::ALL {
        println!("stage15: preparing {}", corpus.name());
        let work = options
            .work
            .join(if options.fixture { "fixture" } else { "full" })
            .join(corpus.name());
        fs::create_dir_all(&work)?;
        let (rows, leaf_rows) = if options.fixture {
            write_fixture(&work, corpus)?;
            (FIXTURE_ROWS, FIXTURE_LEAF_ROWS)
        } else {
            let rows = if corpus == Corpus::HttpLogs {
                // Stage 15 uses a prefix of the larger Stage 11 HTTP corpus.
                corpus.prepare_prefix(&source, &work, HTTP_ROWS)?;
                HTTP_ROWS
            } else {
                corpus.prepare(&source, &work)?;
                corpus.count()
            };
            (rows, LEAF_ROWS)
        };
        let path = work.join("stage15.amax");
        build_amax(&work, &path, corpus, rows, leaf_rows)?;
        let table = Arc::new(Table::open(&path, Some(cache()))?);
        let provider = Arc::new(SchemalessTableProvider::new(table));
        for threads in THREADS {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(threads)
                .enable_all()
                .build()?;
            runtime.block_on(async {
                let native = create_schemaless_session(threads, true);
                native.register_table("events", provider.clone())?;
                for query in queries(corpus) {
                    let result = measure(
                        &native,
                        &provider,
                        query,
                        threads,
                        options.fixture,
                        corpus,
                        rows,
                    )
                    .await
                    .map_err(|err| format!("{} {} {threads}T: {err}", corpus.name(), query.name))?;
                    results.push(result);
                }
                Ok::<(), Box<dyn std::error::Error>>(())
            })?;
        }
    }
    fs::create_dir_all(&options.out)?;
    let path = options.out.join(CSV_NAME);
    let mut writer = csv::Writer::from_path(&path)?;
    for row in &results {
        writer.serialize(row)?;
    }
    writer.flush()?;
    println!(
        "stage15: verified all {} query/thread combinations in {}",
        results.len(),
        path.display()
    );
    Ok(())
}

async fn measure(
    native: &SessionContext,
    provider: &Arc<SchemalessTableProvider>,
    query: &Query,
    threads: usize,
    fixture: bool,
    corpus: Corpus,
    rows: usize,
) -> Result<Measurement> {
    let (jit, rule) = create_schemaless_jit_session(
        threads,
        true,
        JitConfig {
            mode: CodegenMode::NeonSimd,
            force_jit: false,
            ..Default::default()
        },
    );
    jit.register_table("events", provider.clone())?;
    let native_plan = native.sql(query.sql).await?.create_physical_plan().await?;
    let jit_plan = jit.sql(query.sql).await?.create_physical_plan().await?;
    let jit_compile_us = rule.compilation_time().as_secs_f64() * 1e6;
    let scan = find_scan(&native_plan).ok_or("no native SchemalessScanExec")?;
    let jit_scan = find_scan(&jit_plan).ok_or("no JIT SchemalessScanExec")?;
    if scan.output_partitioning().partition_count() != threads
        || scan.schema() != jit_scan.schema()
        || displayable(scan.as_ref()).one_line().to_string()
            != displayable(jit_scan.as_ref()).one_line().to_string()
    {
        return Err("native and JIT must use the same scan and requested partition count".into());
    }
    if native_plan.schema() != jit_plan.schema() {
        return Err("native and JIT result schemas differ".into());
    }

    // DataFusion EXPLAIN uses this same physical plan formatter. Read the plan
    // we will execute, so the cold compilation measurement only includes it.
    let explain = displayable(jit_plan.as_ref()).indent(false).to_string();
    let jit_operator = [
        "JitFusedFilterAggExec",
        "JitFilterProjectExec",
        "JitProjectionExec",
    ]
    .into_iter()
    .find(|name| explain.contains(name))
    .unwrap_or("Fallback-Native");
    if cfg!(all(target_os = "macos", target_arch = "aarch64"))
        && query.expects_jit
        && jit_operator != "JitFusedFilterAggExec"
    {
        return Err(format!("expected JitFusedFilterAggExec in physical plan:\n{explain}").into());
    }

    // Time execution and collection with the plans already built. Rotate the
    // order across samples so each path runs first once against the shared cache.
    let plans = [scan, &native_plan, &jit_plan];
    let sessions = [native, native, &jit];
    let mut times = [Vec::new(), Vec::new(), Vec::new()];
    let total_iters = if fixture { 2 } else { 4 };
    for sample in 0..total_iters {
        let mut outputs = [Vec::new(), Vec::new()];
        for step in 0..3 {
            let path = (sample + step) % 3;
            let context = sessions[path].task_ctx();
            let plan = reset_plan_states(plans[path].clone())?;
            let start = Instant::now();
            let batches = collect_partitioned(plan, context).await?;
            if fixture || sample > 0 {
                times[path].push(elapsed(start));
            }
            if path != 0 {
                outputs[path - 1] = batches.into_iter().flatten().collect();
            }
        }
        verify(&outputs[0], &outputs[1], query.group_keys)?;
    }
    let [scan_ms, native_e2e_ms, jit_e2e_ms] = times.map(|mut samples| {
        samples.sort_by(f64::total_cmp);
        samples[samples.len() / 2]
    });
    let native_compute_ms = (native_e2e_ms - scan_ms).max(0.001);
    let jit_compute_ms = (jit_e2e_ms - scan_ms).max(0.001);
    Ok(Measurement {
        corpus: corpus.name(),
        rows,
        query: query.name,
        threads,
        jit_operator,
        jit_compile_us,
        scan_ms,
        native_e2e_ms,
        jit_e2e_ms,
        native_compute_ms,
        jit_compute_ms,
        e2e_speedup: native_e2e_ms / jit_e2e_ms,
        compute_speedup: native_compute_ms / jit_compute_ms,
        verified: true,
    })
}

pub(crate) fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    if plan.is::<SchemalessScanExec>() {
        return Some(plan);
    }
    plan.children().into_iter().find_map(find_scan)
}

fn sorted_rows(batches: &[RecordBatch], keys: usize) -> Result<Vec<Vec<ScalarValue>>> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|array| ScalarValue::try_from_array(array, row))
                    .collect::<datafusion::common::Result<Vec<_>>>()?,
            );
        }
    }
    if !rows.iter().all(|row| {
        row.get(..keys)
            .is_some_and(|keys| keys.iter().all(|key| matches!(key, ScalarValue::Int64(_))))
    }) {
        return Err("expected Int64 stage15 group keys".into());
    }
    rows.sort_unstable_by(|a, b| a[..keys].partial_cmp(&b[..keys]).unwrap());
    if rows
        .windows(2)
        .any(|pair| pair[0][..keys] == pair[1][..keys])
    {
        return Err("duplicate result group".into());
    }
    Ok(rows)
}

pub(crate) fn verify(native: &[RecordBatch], jit: &[RecordBatch], keys: usize) -> Result<()> {
    let native = sorted_rows(native, keys)?;
    let jit = sorted_rows(jit, keys)?;
    if native.len() != jit.len() {
        return Err(format!(
            "row count differs: native {}, JIT {}",
            native.len(),
            jit.len()
        )
        .into());
    }
    for (row, (expected, actual)) in native.iter().zip(&jit).enumerate() {
        if expected.len() != actual.len() {
            return Err(format!("column count differs in result row {row}").into());
        }
        for (column, (a, b)) in expected.iter().zip(actual).enumerate() {
            let equal = match (a, b) {
                (ScalarValue::Float64(Some(a)), ScalarValue::Float64(Some(b))) => {
                    a == b
                        || (a.is_finite()
                            && b.is_finite()
                            && (a - b).abs() <= 1e-9 * a.abs().max(b.abs()))
                }
                _ => a == b,
            };
            if !equal {
                return Err(
                    format!("result row {row}, column {column}: native {a:?}, JIT {b:?}").into(),
                );
            }
        }
    }
    Ok(())
}

fn write_fixture(work: &Path, corpus: Corpus) -> Result<()> {
    let mut output = BufWriter::new(File::create(work.join(corpus.ndjson()))?);
    for i in 0..FIXTURE_ROWS {
        let number = i as i64;
        let mut doc = match corpus {
            Corpus::Bluesky => json!({
                "time_us": (!i.is_multiple_of(17)).then_some(1_732_200_000_000_000i64 + 7_075_000_000 + number * 500_000),
                "did": format!("did:stage15:{}", i % 7),
                "commit": {"collection": "app.bsky.feed.post"},
            }),
            Corpus::HttpLogs => json!({
                "timestamp": (!i.is_multiple_of(13)).then_some(894_221_900 + number * 1200),
                "status": (!i.is_multiple_of(17)).then_some([0, 200, 304, 403, 501][i % 5]),
                "size": (!i.is_multiple_of(19)).then_some(number * 19 - 100),
                "clientip": format!("192.0.2.{}", i % 7),
            }),
            Corpus::Bgl => json!({
                "timestamp": (!i.is_multiple_of(17)).then_some(1_117_838_570 + (number - 1) * 80_000),
                "node": format!("node{}", i % 7),
                "level": if i.is_multiple_of(3) { "FATAL" } else { "INFO" },
            }),
        };
        // Exercise missing paths as well as explicit JSON nulls.
        if i % 34 == 17 {
            let key = if corpus == Corpus::Bluesky {
                "time_us"
            } else {
                "timestamp"
            };
            doc.as_object_mut().unwrap().remove(key);
        }
        workload::line(
            &mut output,
            &InputRow {
                pk: format!("fixture/{i:04}"),
                doc,
            },
        )?;
    }
    output.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stage15_fixture_exports_verified_matrix() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let work = scratch.path().join("work");
        let out = scratch.path().join("out");
        run(&[
            "--fixture".into(),
            "--work".into(),
            work.into_os_string(),
            "--out".into(),
            out.clone().into_os_string(),
        ])?;
        let mut reader = csv::Reader::from_path(out.join(CSV_NAME))?;
        assert_eq!(
            reader.headers()?.iter().collect::<Vec<_>>(),
            [
                "corpus",
                "rows",
                "query",
                "threads",
                "jit_operator",
                "jit_compile_us",
                "scan_ms",
                "native_e2e_ms",
                "jit_e2e_ms",
                "native_compute_ms",
                "jit_compute_ms",
                "e2e_speedup",
                "compute_speedup",
                "verified",
            ]
        );
        let records = reader.records().collect::<csv::Result<Vec<_>>>()?;
        assert_eq!(records.len(), 24);
        for (row, (corpus, threads, query)) in
            records
                .iter()
                .zip(Corpus::ALL.into_iter().flat_map(|corpus| {
                    THREADS.into_iter().flat_map(move |threads| {
                        queries(corpus)
                            .iter()
                            .map(move |query| (corpus, threads, query))
                    })
                }))
        {
            assert_eq!(&row[0], corpus.name());
            assert_eq!(row[1].parse::<usize>()?, FIXTURE_ROWS);
            assert_eq!(&row[2], query.name);
            assert_eq!(row[3].parse::<usize>()?, threads);
            assert_eq!(&row[13], "true");
            let expected_jit =
                cfg!(all(target_os = "macos", target_arch = "aarch64")) && query.expects_jit;
            if expected_jit {
                assert_eq!(&row[4], "JitFusedFilterAggExec");
                assert!(row[5].parse::<f64>()? > 0.0);
            } else {
                assert_eq!(&row[4], "Fallback-Native");
                assert_eq!(row[5].parse::<f64>()?, 0.0);
            }
            let timing = row
                .iter()
                .skip(6)
                .take(7)
                .map(str::parse::<f64>)
                .collect::<std::result::Result<Vec<_>, _>>()?;
            assert!(timing.iter().all(|value| value.is_finite() && *value > 0.0));
            let [
                scan,
                native,
                jit,
                native_compute,
                jit_compute,
                e2e_speedup,
                compute_speedup,
            ] = timing.as_slice()
            else {
                unreachable!()
            };
            assert_eq!(*native_compute, (native - scan).max(0.001));
            assert_eq!(*jit_compute, (jit - scan).max(0.001));
            assert_eq!(*e2e_speedup, native / jit);
            assert_eq!(*compute_speedup, native_compute / jit_compute);
        }
        Ok(())
    }
}
