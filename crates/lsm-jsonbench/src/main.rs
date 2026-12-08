mod inverted_bench;
mod workload;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::common::ScalarValue;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use lsm_jsonbench::{BlueskyDataset, BlueskyRow, BlueskyTableProvider, register_json_udf};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use workload::{Manifest, Query, prepare, write_json};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const REPEATS: usize = 3;
const ENGINES: [&str; 2] = ["duckdb-scan", "duckdb-indexed"];

#[tokio::main(flavor = "multi_thread", worker_threads = 1)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match args.as_slice() {
        [command, source, directory] if command == "prepare" => {
            prepare(Path::new(source), Path::new(directory))
        }
        [command, directory] if command == "run-htap" || command == "run" => {
            run(Path::new(directory)).await
        }
        [command, directory] if command == "run-inverted" => {
            let root = Path::new(directory);
            inverted_bench::run(root, &root.join("stage4-inverted")).await
        }
        [command, directory, output] if command == "run-inverted" => {
            inverted_bench::run(Path::new(directory), Path::new(output)).await
        }
        _ => Err("usage: lsm-jsonbench prepare SOURCE.json.gz RUN_DIR | run-htap RUN_DIR | run-inverted RUN_DIR [OUTPUT_DIR]".into()),
    }
}

#[derive(Deserialize, Serialize)]
struct NativeMeasurement {
    operations: usize,
    ingest_ms: f64,
    drain_ms: f64,
    size_bytes: u64,
}

#[derive(Serialize)]
struct MutationMeasurement {
    mode: &'static str,
    operations: usize,
    transaction_size: usize,
    wal_group_commits: usize,
    elapsed_ms: f64,
    checkpoint_ms: f64,
    p50_ms: f64,
    p99_ms: f64,
}

type QueryRows = Vec<Vec<Value>>;
type ScanMetrics = BTreeMap<String, usize>;

#[derive(Deserialize, Serialize)]
struct QueryReference {
    id: String,
    rows: QueryRows,
    exact_rows: QueryRows,
}

#[derive(Serialize)]
struct QueryMeasurement {
    id: String,
    cold_ms: Vec<f64>,
    warm_ms: Vec<f64>,
    cold_primary_block_reads: Vec<usize>,
    cold_scan_metrics: Vec<ScanMetrics>,
    warm_scan_metrics: Vec<ScanMetrics>,
    cold_exact_rows: Vec<QueryRows>,
    warm_exact_rows: Vec<QueryRows>,
    rows: QueryRows,
    exact_rows: QueryRows,
    plan: String,
}

#[derive(Clone, Copy)]
struct Mode {
    label: &'static str,
    transaction_size: usize,
}

const MODES: [Mode; 2] = [
    Mode {
        label: "single",
        transaction_size: 1,
    },
    Mode {
        label: "microbatch",
        transaction_size: 1_000,
    },
];

async fn run(root: &Path) -> Result<()> {
    let manifest: Manifest = read_json(&root.join("manifest.json"))?;
    let v1 = references(&root.join("lsm-results.json"), "asterix-lsm", "single")?;
    let mut duck = BTreeMap::new();
    for engine in ENGINES {
        for mode in MODES {
            let baseline = references(
                &root.join(format!("{engine}-{}.json", mode.label)),
                engine,
                mode.label,
            )?;
            for query in &manifest.queries {
                let row = &baseline[&query.id];
                let previous = &v1[&query.id];
                if row.rows != previous.rows || row.exact_rows != previous.exact_rows {
                    return Err(format!(
                        "baseline mismatch for {} {engine} {}",
                        query.id, mode.label
                    )
                    .into());
                }
            }
            duck.insert((engine, mode.label), baseline);
        }
    }

    let storage = root.join("lsm-htap-native");
    let native_result = root.join("lsm-htap-native.json");
    let native: NativeMeasurement = if storage.try_exists()? {
        read_json(&native_result)?
    } else {
        let measured = replay_native(root, &storage, &manifest)?;
        write_result(&native_result, &measured)?;
        measured
    };
    if native.operations != manifest.events {
        return Err("native HTAP snapshot has an unexpected event count".into());
    }
    let churn = csv::Reader::from_path(root.join("churn.csv"))?
        .deserialize::<BlueskyRow>()
        .collect::<csv::Result<Vec<_>>>()?;
    assert_eq!(
        churn.len(),
        manifest.historical_edits + manifest.historical_deletes
    );

    for mode in MODES {
        let destination = root.join(format!("lsm-htap-{}", mode.label));
        let result = root.join(format!("lsm-htap-{}.json", mode.label));
        if result.try_exists()? {
            let completed: Value = read_json(&result)?;
            if !destination.is_dir()
                || completed["engine"] != "asterix-lsm-htap"
                || completed["live"] != manifest.live
                || completed["native"] != serde_json::to_value(&native)?
                || completed["mutations"][0]["mode"] != mode.label
            {
                return Err(
                    format!("inconsistent completed HTAP run at {}", result.display()).into(),
                );
            }
            eprintln!(
                "HTAP {} already completed; preserving its measurements",
                mode.label
            );
            continue;
        }
        copy_database(&storage, &destination).map_err(|error| {
            std::io::Error::other(format!(
                "copying native HTAP database to {}: {error}",
                destination.display()
            ))
        })?;
        let mut dataset = BlueskyDataset::open(&destination, mode.transaction_size == 1)?;
        dataset.clear_block_caches();
        let before_bitmap = dataset.bitmap_stats();
        let mutation = replay_churn(&mut dataset, &churn, mode)?;
        let after_bitmap = dataset.bitmap_stats();
        let dataset = Arc::new(dataset);
        let context =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        context.register_table(
            "bluesky",
            Arc::new(BlueskyTableProvider::new(Arc::clone(&dataset))),
        )?;
        register_json_udf(&context);
        let mut queries = Vec::with_capacity(manifest.queries.len());
        for query in &manifest.queries {
            let reference = &duck[&("duckdb-scan", mode.label)][&query.id];
            queries.push(measure_query(&context, &dataset, query, reference, mode).await?);
        }
        let live = verify_live(root, &dataset, manifest.live)?;
        eprintln!(
            "HTAP {} verified {live} live rows against live-model.csv",
            mode.label
        );
        drop(context);
        Arc::into_inner(dataset)
            .ok_or("Bluesky provider retained the dataset after query")?
            .close()?;
        let mut mutation = serde_json::to_value(mutation)?;
        mutation["size_bytes"] = json!(size(&destination)?);
        write_result(
            &result,
            &json!({
                "engine": "asterix-lsm-htap",
                "sql_engine": "Apache DataFusion 56.0.0",
                "sql_target_partitions": 1,
                "sql_worker_threads": 1,
                "native": native,
                "mutations": [mutation],
                "queries": queries,
                "live": live,
                "bitmap_churn": {
                    "disk_entries_invalidated": after_bitmap.mutations - before_bitmap.mutations,
                    "side_mutations": after_bitmap.side_mutations - before_bitmap.side_mutations,
                    "side_transfers": after_bitmap.side_transfers - before_bitmap.side_transfers,
                },
            }),
        )?;
    }
    Ok(())
}

fn replay_native(root: &Path, storage: &Path, manifest: &Manifest) -> Result<NativeMeasurement> {
    fs::create_dir(storage)?;
    let mut dataset = BlueskyDataset::open(storage, false)?;
    let mut native = csv::Reader::from_path(root.join("native.csv"))?;
    let started = Instant::now();
    let mut operations = 0;
    for row in native.deserialize::<BlueskyRow>() {
        dataset.apply(&row?)?;
        operations += 1;
        if operations % 100_000 == 0 {
            eprintln!("HTAP native replay {operations}/{}", manifest.events);
        }
    }
    let ingest_ms = ms(started.elapsed());
    assert_eq!(operations, manifest.events);
    let started = Instant::now();
    dataset.checkpoint()?;
    dataset.close()?;
    Ok(NativeMeasurement {
        operations,
        ingest_ms,
        drain_ms: ms(started.elapsed()),
        size_bytes: size(storage)?,
    })
}

fn replay_churn(
    dataset: &mut BlueskyDataset,
    churn: &[BlueskyRow],
    mode: Mode,
) -> Result<MutationMeasurement> {
    let mut samples = Vec::with_capacity(churn.len().div_ceil(mode.transaction_size));
    let started = Instant::now();
    for batch in churn.chunks(mode.transaction_size) {
        let operation = Instant::now();
        if mode.transaction_size == 1 {
            dataset.apply(&batch[0])?;
        } else {
            dataset.apply_batch(batch)?;
        }
        samples.push(ms(operation.elapsed()));
    }
    let elapsed_ms = ms(started.elapsed());
    eprintln!(
        "HTAP {} applied {} historical mutations in {:.2} s",
        mode.label,
        churn.len(),
        elapsed_ms / 1_000.0
    );
    let checkpoint = Instant::now();
    dataset
        .checkpoint()
        .map_err(|error| std::io::Error::other(format!("{} checkpoint: {error}", mode.label)))?;
    Ok(MutationMeasurement {
        mode: mode.label,
        operations: churn.len(),
        transaction_size: mode.transaction_size,
        wal_group_commits: samples.len(),
        elapsed_ms,
        checkpoint_ms: ms(checkpoint.elapsed()),
        p50_ms: percentile(&mut samples, 50),
        p99_ms: percentile(&mut samples, 99),
    })
}

async fn measure_query(
    context: &SessionContext,
    dataset: &BlueskyDataset,
    query: &Query,
    reference: &QueryReference,
    mode: Mode,
) -> Result<QueryMeasurement> {
    let mut measured = QueryMeasurement {
        id: query.id.clone(),
        cold_ms: Vec::new(),
        warm_ms: Vec::new(),
        cold_primary_block_reads: Vec::new(),
        cold_scan_metrics: Vec::new(),
        warm_scan_metrics: Vec::new(),
        cold_exact_rows: Vec::new(),
        warm_exact_rows: Vec::new(),
        rows: Vec::new(),
        exact_rows: Vec::new(),
        plan: String::new(),
    };
    for repeat in 0..REPEATS {
        dataset.clear_block_caches();
        let (cold, cold_ms, cold_metrics) = query_rows(context, &query.sql).await?;
        let (warm, warm_ms, warm_metrics) = query_rows(context, &query.sql).await?;
        validate_metrics(&query.id, &cold_metrics)?;
        validate_metrics(&query.id, &warm_metrics)?;
        measured.cold_ms.push(cold_ms);
        measured.warm_ms.push(warm_ms);
        measured
            .cold_primary_block_reads
            .push(cold_metrics["primary_block_reads"]);
        measured.cold_scan_metrics.push(cold_metrics);
        measured.warm_scan_metrics.push(warm_metrics);
        let (cold_exact, warm_exact) = if query.sql == query.exact_sql {
            (cold.clone(), warm.clone())
        } else {
            dataset.clear_block_caches();
            let cold_exact = query_rows(context, &query.exact_sql).await?.0;
            let warm_exact = query_rows(context, &query.exact_sql).await?.0;
            (cold_exact, warm_exact)
        };
        for (cache, rows, exact) in [("cold", &cold, &cold_exact), ("warm", &warm, &warm_exact)] {
            if rows != &reference.rows || exact != &reference.exact_rows {
                return Err(format!("{} {} {cache} repeat {} differs from DuckDB\nactual {rows:?} / {exact:?}\nreference {:?} / {:?}", mode.label, query.id, repeat + 1, reference.rows, reference.exact_rows).into());
            }
        }
        if repeat == 0 {
            measured.rows = cold;
            measured.exact_rows = cold_exact.clone();
        }
        measured.cold_exact_rows.push(cold_exact);
        measured.warm_exact_rows.push(warm_exact);
    }
    dataset.clear_block_caches();
    let (plan, _, _) = query_rows(context, &format!("EXPLAIN ANALYZE {}", query.sql)).await?;
    measured.plan = plan
        .iter()
        .filter_map(|row| row.last().and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    let expected = if matches!(query.id.as_str(), "JQ3" | "JQ4") {
        "BlueskySecondaryIndexExec"
    } else {
        "BlueskyColumnarScanExec"
    };
    if !measured.plan.contains(expected)
        || (query.id == "JQ4" && !measured.plan.contains("index_only=true"))
    {
        return Err(format!("{} plan lacks expected scan\n{}", query.id, measured.plan).into());
    }
    eprintln!(
        "HTAP {} {} cold {:?} ms, warm {:?} ms",
        mode.label, query.id, measured.cold_ms, measured.warm_ms
    );
    Ok(measured)
}

fn validate_metrics(id: &str, metrics: &ScanMetrics) -> Result<()> {
    for (ids, key) in [
        (&["JQ1", "JQ2", "JQ4"][..], "raw_json_bytes_read"),
        (&["JQ4"][..], "primary_block_reads"),
    ] {
        if ids.contains(&id) && metrics.get(key) != Some(&0) {
            return Err(format!("{id} expected zero {key}, got {:?}", metrics.get(key)).into());
        }
    }
    Ok(())
}

async fn query_rows(context: &SessionContext, sql: &str) -> Result<(QueryRows, f64, ScanMetrics)> {
    let started = Instant::now();
    let frame = context.sql(sql).await?;
    let task_ctx = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    let batches = collect(Arc::clone(&plan), task_ctx).await?;
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let values = batch
                .columns()
                .iter()
                .map(|array| {
                    let scalar = ScalarValue::try_from_array(array, row)?;
                    match scalar {
                        ScalarValue::Int64(value) => Ok(json!(value)),
                        ScalarValue::UInt64(value) => Ok(json!(value)),
                        ScalarValue::Float64(value) => Ok(json!(value)),
                        ScalarValue::Utf8(value)
                        | ScalarValue::Utf8View(value)
                        | ScalarValue::LargeUtf8(value) => Ok(json!(value)),
                        _ => Err(format!("unexpected query scalar {scalar:?}").into()),
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            rows.push(values);
        }
    }
    let elapsed = ms(started.elapsed());
    let mut scan = BTreeMap::new();
    visit_scan_metrics(plan.as_ref(), &mut scan);
    Ok((rows, elapsed, scan))
}

fn visit_scan_metrics(plan: &dyn ExecutionPlan, scan: &mut ScanMetrics) {
    if matches!(
        plan.name(),
        "BlueskyColumnarScanExec" | "BlueskySecondaryIndexExec" | "BlueskyInvertedIndexExec"
    ) && let Some(metrics) = plan.metrics()
    {
        for metric in metrics.iter() {
            let value = metric.value();
            *scan.entry(value.name().to_owned()).or_default() += value.as_usize();
        }
    }
    for child in plan.children() {
        visit_scan_metrics(child.as_ref(), scan);
    }
}

fn verify_live(root: &Path, dataset: &BlueskyDataset, expected: usize) -> Result<usize> {
    let mut model = csv::Reader::from_path(root.join("live-model.csv"))?;
    let mut rows = model.deserialize::<BlueskyRow>();
    let mut verified = 0;
    dataset.visit_rows(|actual| {
        let expected = rows.next().transpose().map_err(std::io::Error::other)?;
        if expected.as_ref() != Some(&actual) {
            return Err(std::io::Error::other(format!(
                "live-model mismatch at row {} ({})",
                verified + 1,
                actual.pk
            ))
            .into());
        }
        verified += 1;
        Ok(())
    })?;
    if rows.next().is_some() || verified != expected {
        return Err(format!("verified {verified} live rows, expected {expected}").into());
    }
    Ok(verified)
}

fn references(path: &Path, engine: &str, mode: &str) -> Result<BTreeMap<String, QueryReference>> {
    let value: Value = read_json(path)?;
    if value["engine"] != engine
        || value["mutations"][0]["mode"] != mode
        || value["live"] != 943_687
    {
        return Err(format!(
            "unexpected baseline identity or row count in {}",
            path.display()
        )
        .into());
    }
    if engine.starts_with("duckdb") && value["sql_engine"] != "DuckDB v2.0.1" {
        return Err(format!("unexpected DuckDB version in {}", path.display()).into());
    }
    let queries: Vec<QueryReference> = serde_json::from_value(value["queries"].clone())?;
    Ok(queries
        .into_iter()
        .map(|query| (query.id.clone(), query))
        .collect())
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    Ok(serde_json::from_reader(BufReader::new(File::open(path)?))?)
}

fn copy_database(source: &Path, target: &Path) -> std::io::Result<()> {
    fs::create_dir(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let destination = target.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_database(&entry.path(), &destination)?;
        } else {
            fs::copy(entry.path(), destination)?;
        }
    }
    Ok(())
}

fn write_result(path: &Path, value: &impl Serialize) -> Result<()> {
    let temporary = path.with_extension("json.tmp");
    write_json(&temporary, value)?;
    fs::rename(temporary, path)?;
    Ok(())
}

fn size(path: &Path) -> std::io::Result<u64> {
    let mut bytes = 0;
    for file in fs::read_dir(path)? {
        let file = file?;
        let metadata = file.metadata()?;
        bytes += if metadata.is_dir() {
            size(&file.path())?
        } else {
            metadata.len()
        };
    }
    Ok(bytes)
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

fn percentile(samples: &mut [f64], percentile: usize) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    samples[(samples.len() * percentile).div_ceil(100) - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn htap_sql_pushdowns_match_duckdb_and_skip_raw_json_on_narrow_queries() {
        let root = tempfile::tempdir().unwrap();
        let mut dataset = BlueskyDataset::open(root.path(), true).unwrap();
        let events =
            csv::Reader::from_reader(&include_bytes!("../tests/fixtures/htap-events.csv")[..])
                .deserialize::<BlueskyRow>()
                .collect::<csv::Result<Vec<_>>>()
                .unwrap();
        let (seed, updates) = events.split_at(9);
        dataset.apply_batch(seed).unwrap();
        dataset.checkpoint().unwrap();
        dataset.apply_batch(updates).unwrap();
        let dataset = Arc::new(dataset);
        let context =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        context
            .register_table(
                "bluesky",
                Arc::new(BlueskyTableProvider::new(Arc::clone(&dataset))),
            )
            .unwrap();
        register_json_udf(&context);
        let reference: Vec<QueryReference> =
            serde_json::from_str(include_str!("../tests/fixtures/htap-duckdb-2.0.1.json")).unwrap();
        assert_eq!(reference.len(), 7);
        for (query, reference) in workload::queries("did:a", 0, 100_000_000)
            .into_iter()
            .zip(reference)
        {
            assert_eq!(query.id, reference.id);
            dataset.clear_block_caches();
            let (rows, _, metrics) = query_rows(&context, &query.sql).await.unwrap();
            assert_eq!(rows, reference.rows, "{}", query.id);
            let (exact, _, _) = query_rows(&context, &query.exact_sql).await.unwrap();
            assert_eq!(exact, reference.exact_rows, "{}", query.id);
            validate_metrics(&query.id, &metrics).unwrap();
            if query.id == "JQ1" {
                assert_eq!(metrics["primary_key_bytes_read"], 0);
                assert!(metrics["collection_bytes_read"] > 0);
            }
            if query.id == "JQ2" {
                assert!(metrics["kind_bytes_read"] > 0);
            }
            if query.id == "JQ3" {
                assert!(metrics["raw_json_bytes_read"] > 0);
            }
        }

        let (rows, _, metrics) = query_rows(
            &context,
            "SELECT count(*) FROM bluesky WHERE 'absent' = collection",
        )
        .await
        .unwrap();
        assert_eq!(rows, vec![vec![json!(0)]]);
        assert_eq!(metrics["stripes_total"], metrics["stripes_pruned"]);
        assert_eq!(metrics["primary_block_reads"], 0);

        let (rows, _, metrics) = query_rows(&context,
            "SELECT count(*) FROM bluesky WHERE did = 'did:a' AND operation = 'create' AND time_us < 30000000"
        ).await.unwrap();
        assert_eq!(rows, vec![vec![json!(1)]]);
        assert_eq!(metrics["raw_json_bytes_read"], 0);

        let (rows, _, _) = query_rows(&context,
            "SELECT count(*) FROM bluesky WHERE (did = 'did:a' AND operation = 'create') OR did = 'did:c'"
        ).await.unwrap();
        assert_eq!(rows, vec![vec![json!(3)]]);
    }
}
