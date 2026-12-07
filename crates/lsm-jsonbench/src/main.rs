mod workload;

use std::fs::{self, File};
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::common::ScalarValue;
use datafusion::prelude::{SessionConfig, SessionContext};
use lsm_jsonbench::{BlueskyDataset, BlueskyRow, BlueskyTableProvider, register_json_udf};
use serde::Serialize;
use serde_json::{Value, json};

use workload::{Manifest, prepare, write_json};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const REPEATS: usize = 3;

#[tokio::main(flavor = "multi_thread", worker_threads = 1)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    match args.as_slice() {
        [command, source, directory] if command == "prepare" => {
            prepare(Path::new(source), Path::new(directory))
        }
        [command, directory] if command == "run" => run(Path::new(directory)).await,
        _ => Err("usage: lsm-jsonbench prepare SOURCE.json.gz RUN_DIR | run RUN_DIR".into()),
    }
}

#[derive(Serialize)]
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
    elapsed_ms: f64,
    checkpoint_ms: f64,
    p50_ms: f64,
    p99_ms: f64,
    size_bytes: u64,
}

#[derive(Serialize)]
struct QueryMeasurement {
    id: String,
    cold_ms: Vec<f64>,
    warm_ms: Vec<f64>,
    cold_primary_block_reads: Vec<u64>,
    rows: Vec<Vec<Value>>,
    exact_rows: Vec<Vec<Value>>,
    plan: String,
}

async fn run(root: &Path) -> Result<()> {
    let manifest: Manifest =
        serde_json::from_reader(BufReader::new(File::open(root.join("manifest.json"))?))?;
    let storage = root.join("lsm-db");
    fs::create_dir(&storage)?;

    let mut dataset = BlueskyDataset::open(&storage, false)?;
    let mut native = csv::Reader::from_path(root.join("native.csv"))?;
    let started = Instant::now();
    let mut operations = 0;
    for row in native.deserialize::<BlueskyRow>() {
        dataset.apply(&row?)?;
        operations += 1;
        if operations % 100_000 == 0 {
            eprintln!("LSM native replay {operations}/{}", manifest.events);
        }
    }
    let ingest_ms = ms(started.elapsed());
    assert_eq!(operations, manifest.events);
    let started = Instant::now();
    dataset.checkpoint()?;
    dataset.close()?;
    let native = NativeMeasurement {
        operations,
        ingest_ms,
        drain_ms: ms(started.elapsed()),
        size_bytes: size(&storage)?,
    };

    let mut dataset = BlueskyDataset::open(&storage, true)?;
    dataset.checkpoint()?;
    let mut churn = csv::Reader::from_path(root.join("churn.csv"))?;
    let churn = churn
        .deserialize::<BlueskyRow>()
        .collect::<csv::Result<Vec<_>>>()?;
    assert_eq!(
        churn.len(),
        manifest.historical_edits + manifest.historical_deletes
    );
    dataset.clear_block_caches();
    let before_bitmap = dataset.bitmap_stats();
    let mut samples = Vec::with_capacity(churn.len());
    let started = Instant::now();
    for row in &churn {
        let operation = Instant::now();
        dataset.apply(row)?;
        samples.push(ms(operation.elapsed()));
    }
    let elapsed_ms = ms(started.elapsed());
    eprintln!(
        "LSM applied {} historical mutations in {:.2} s",
        churn.len(),
        elapsed_ms / 1000.0
    );
    let checkpoint = Instant::now();
    dataset.checkpoint()?;
    let mutation = MutationMeasurement {
        mode: "single",
        operations: churn.len(),
        transaction_size: 1,
        elapsed_ms,
        checkpoint_ms: ms(checkpoint.elapsed()),
        p50_ms: percentile(&mut samples, 50),
        p99_ms: percentile(&mut samples, 99),
        size_bytes: size(&storage)?,
    };
    let after_bitmap = dataset.bitmap_stats();

    let dataset = Arc::new(dataset);
    let context = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    context.register_table(
        "bluesky",
        Arc::new(BlueskyTableProvider::new(Arc::clone(&dataset))),
    )?;
    register_json_udf(&context);
    let mut queries = Vec::new();
    for query in manifest.queries {
        let mut measured = QueryMeasurement {
            id: query.id,
            cold_ms: Vec::with_capacity(REPEATS),
            warm_ms: Vec::with_capacity(REPEATS),
            cold_primary_block_reads: Vec::with_capacity(REPEATS),
            rows: Vec::new(),
            exact_rows: Vec::new(),
            plan: String::new(),
        };
        for repeat in 0..REPEATS {
            dataset.clear_block_caches();
            let reads_before = dataset.primary_metrics().block_reads;
            let (cold, elapsed) = query_rows(&context, &query.sql).await?;
            measured.cold_ms.push(elapsed);
            measured
                .cold_primary_block_reads
                .push(dataset.primary_metrics().block_reads - reads_before);
            let (warm, elapsed) = query_rows(&context, &query.sql).await?;
            measured.warm_ms.push(elapsed);
            if repeat == 0 {
                measured.rows = cold;
            } else {
                assert_eq!(cold, measured.rows, "{} cold result changed", measured.id);
            }
            assert_eq!(warm, measured.rows, "{} warm result changed", measured.id);
        }
        if measured.id == "JQ4" {
            assert_eq!(measured.cold_primary_block_reads, [0; REPEATS]);
        }
        measured.exact_rows = query_rows(&context, &query.exact_sql).await?.0;
        dataset.clear_block_caches();
        let (plan, _) = query_rows(&context, &format!("EXPLAIN ANALYZE {}", query.sql)).await?;
        measured.plan = plan
            .iter()
            .filter_map(|row| row.last().and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        let expected_exec = match measured.id.as_str() {
            "JQ1" | "JQ2" => "BlueskyFullScanExec",
            "JQ3" | "JQ4" => "BlueskySecondaryIndexExec",
            _ => "BlueskyRangeFilterScanExec",
        };
        assert!(
            measured.plan.contains(expected_exec),
            "{} plan lacks {expected_exec}",
            measured.id
        );
        if measured.id == "JQ4" {
            assert!(measured.plan.contains("index_only=true"));
        }
        eprintln!(
            "LSM {} cold {:?} ms, warm {:?} ms",
            measured.id, measured.cold_ms, measured.warm_ms
        );
        queries.push(measured);
    }

    let mut dump = csv::Writer::from_path(root.join("lsm-live.csv"))?;
    let mut live = 0;
    for row in dataset.rows()? {
        dump.serialize(row?)?;
        live += 1;
    }
    dump.flush()?;
    assert_eq!(live, manifest.live);
    drop(context);
    let dataset =
        Arc::into_inner(dataset).ok_or("Bluesky provider retained the dataset after query")?;
    dataset.close()?;
    write_json(
        &root.join("lsm-results.json"),
        &json!({
            "engine": "asterix-lsm",
            "sql_engine": "Apache DataFusion 56.0.0",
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
    )
}

async fn query_rows(context: &SessionContext, sql: &str) -> Result<(Vec<Vec<Value>>, f64)> {
    let started = Instant::now();
    let batches = context.sql(sql).await?.collect().await?;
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
    Ok((rows, ms(started.elapsed())))
}

fn size(path: &Path) -> std::io::Result<u64> {
    let mut size = 0;
    for file in fs::read_dir(path)? {
        let file = file?;
        size += if file.file_type()?.is_dir() {
            self::size(&file.path())?
        } else {
            file.metadata()?.len()
        };
    }
    Ok(size)
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn percentile(samples: &mut [f64], percentile: usize) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    samples[(samples.len() * percentile).div_ceil(100) - 1]
}
