mod report;

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use datafusion::arrow::array::{Array, StringArray};
use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;
use lsm_engine::schemaless::Table;
use lsm_logbench::corpus::Dataset;
use lsm_table::{SchemalessTableProvider, create_schemaless_session_with_dictionary};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::runtime::{Builder, Runtime};

use crate::{
    LIVE, Result, cache, elapsed,
    query::{Answer, THRESHOLD},
    rows, stage612, stage613,
};

const THREADS: [usize; 4] = [1, 2, 4, 8];
const PAIRS: usize = 3;
const ABLATION: [&str; 4] = ["SQ1", "SQ3", "SQ6", "SQ7"];
const EXPLAIN: [&str; 6] = ["SQ1", "SQ3", "SQ6", "SQ7", "HQ3", "BQ3"];
const ABLATION_FILE: &str = "stage6.14-sql-pushdown-ablation.csv";
const SHOWDOWN_FILE: &str = "stage6.14-sql-multicore-showdown.csv";
const REPORT_FILE: &str = "stage6.14-datafusion-sql-raw-report.md";

type Queries = Vec<(&'static str, String)>;

pub(super) struct Corpus {
    pub(super) name: &'static str,
    pub(super) table: PathBuf,
    documents: usize,
    reused: bool,
    pub(super) queries: Queries,
    pub(super) answers: BTreeMap<String, Answer>,
}

pub(super) fn latest(work: &Path, stage: &str) -> Result<Option<PathBuf>> {
    let path = work.join(format!("{stage}-latest"));
    match fs::read_to_string(path) {
        Ok(name) => {
            let name = name.trim();
            if !name.starts_with(&format!("{stage}-")) || Path::new(name).components().count() != 1
            {
                return Err(format!("Invalid {stage} snapshot pointer").into());
            }
            Ok(Some(work.join(name)))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn settled(work: &Path, stage: &str, table: &Path) -> Result<Option<PathBuf>> {
    if let Some(snapshot) = latest(work, stage)?
        && snapshot.join(table).is_file()
    {
        return Ok(Some(snapshot));
    }
    let prefix = format!("{stage}-");
    let mut snapshots = Vec::new();
    for entry in fs::read_dir(work)? {
        let entry = entry?;
        let name = entry.file_name();
        let generation = name
            .to_str()
            .and_then(|name| name.strip_prefix(&prefix))
            .and_then(|suffix| suffix.parse::<u128>().ok());
        if let Some(generation) = generation
            && entry.path().join(table).is_file()
        {
            snapshots.push((generation, entry.path()));
        }
    }
    Ok(snapshots
        .into_iter()
        .max_by_key(|(generation, _)| *generation)
        .map(|(_, path)| path))
}

fn oracle(path: Option<&Path>) -> Result<Option<Value>> {
    let Some(path) = path else {
        return Ok(None);
    };
    match File::open(path.join("oracle.json")) {
        Ok(file) => Ok(Some(serde_json::from_reader(file)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn top_posters(source: &Path) -> Result<Answer> {
    let mut posters = HashMap::<Option<String>, u64>::new();
    for row in rows(source, "live-model.csv")? {
        let doc: Value = serde_json::from_str(&row?.raw_json)?;
        if doc["time_us"]
            .as_i64()
            .is_some_and(|time| time >= THRESHOLD)
            && doc["commit"]["collection"].as_str() == Some("app.bsky.feed.post")
        {
            *posters
                .entry(doc["did"].as_str().map(str::to_owned))
                .or_default() += 1;
        }
    }
    let mut posters: Vec<_> = posters.into_iter().collect();
    posters.sort_unstable_by(|(a, ac), (b, bc)| {
        bc.cmp(ac)
            .then(a.is_none().cmp(&b.is_none()))
            .then(a.cmp(b))
    });
    Ok(posters
        .into_iter()
        .take(10)
        .map(|(did, n)| vec![json!(did), json!(n)])
        .collect())
}

pub(super) fn settled_bluesky_table(source: &Path, work: &Path, run: &Path) -> Result<PathBuf> {
    let name = Path::new("ASTRSC05-15K-8t");
    if let Some(snapshot) = settled(work, "stage612", name)? {
        return Ok(snapshot.join(name));
    }
    let table = run.join("bluesky.amax");
    stage612::build_sql_input(source, &table)?;
    Ok(table)
}

pub(super) fn corpora(source: &Path, work: &Path, run: &Path) -> Result<Vec<Corpus>> {
    let bluesky_table = Path::new("ASTRSC05-15K-8t");
    let previous = settled(work, "stage612", bluesky_table)?;
    let reused = previous.is_some();
    let table = previous
        .as_ref()
        .map_or_else(|| run.join("bluesky.amax"), |path| path.join(bluesky_table));
    let saved = oracle(previous.as_deref())?;
    let bluesky: [Answer; 7] = if let Some(saved) = saved {
        serde_json::from_value(saved["oracle"].clone())?
    } else {
        stage612::build_sql_input(source, &table)?
    };
    let mut answers: BTreeMap<_, _> = bluesky
        .into_iter()
        .enumerate()
        .map(|(index, answer)| (format!("SQ{}", index + 1), answer))
        .collect();
    answers.insert("SQ8".into(), top_posters(source)?);
    let mut corpus = vec![Corpus {
        name: "bluesky",
        table,
        documents: LIVE,
        reused,
        queries: bluesky_sql(),
        answers,
    }];
    let logs = source
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("logbench");
    for dataset in [Dataset::HttpLogs, Dataset::Bgl] {
        let name = dataset.name();
        let log_table = Path::new(name).join("ASTRSC05-15K");
        let previous = settled(work, "stage613", &log_table)?;
        let reused = previous.is_some();
        let table = previous.as_ref().map_or_else(
            || run.join(format!("{name}.amax")),
            |path| path.join(log_table),
        );
        let saved = oracle(previous.as_deref())?;
        let answers = if let Some(saved) = saved {
            serde_json::from_value(saved["corpora"][name]["answers"].clone())?
        } else {
            stage613::build_sql_input(dataset, &logs, run, &table)?
                .into_iter()
                .map(|(name, answer)| (name.to_owned(), answer))
                .collect()
        };
        corpus.push(Corpus {
            name,
            table,
            documents: dataset.rows(),
            reused,
            queries: log_sql(dataset),
            answers,
        });
    }
    Ok(corpus)
}

pub(super) fn bluesky_sql() -> Queries {
    let get = |path| format!("json_get_str(_doc,'$.{path}')");
    let recent = format!("json_get_i64(_doc,'$.time_us') >= {THRESHOLD}");
    let collection = get("commit.collection");
    let did = get("did");
    let text = get("commit.record.text");
    let embed = get("commit.record.embed.$type");
    let subject = "json_type(_doc,'$.commit.record.subject')";
    let list = "json_get_str_list(_doc,'$.commit.record.facets[].features[].$type')";
    vec![
        ("SQ1", format!("SELECT {collection}, count(*) FROM events GROUP BY 1 ORDER BY 1 NULLS FIRST")),
        ("SQ2", format!("SELECT count(DISTINCT {did}) FROM events")),
        ("SQ3", format!("SELECT count(*) FROM events WHERE {recent} AND {text} <> ''")),
        ("SQ4", "SELECT count(*) FROM events WHERE json_contains_str(_doc,'$.commit.record.langs[]','en')".into()),
        ("SQ5", format!("SELECT {embed}, count(*) FROM events WHERE {embed} IS NOT NULL GROUP BY 1 ORDER BY 1")),
        ("SQ6", format!("SELECT tag, count(*) FROM (SELECT unnest({list}) AS tag FROM events) GROUP BY tag ORDER BY tag")),
        ("SQ7", format!("SELECT tag, n FROM (SELECT {subject} AS tag, count(*) AS n FROM events GROUP BY 1) WHERE tag IN ('object', 'str') ORDER BY tag")),
        ("SQ8", format!("SELECT {did} AS did, count(*) AS cnt FROM events WHERE {recent} AND {collection} = 'app.bsky.feed.post' GROUP BY 1 ORDER BY 2 DESC, 1 ASC LIMIT 10")),
    ]
}

pub(super) fn log_sql(dataset: Dataset) -> Queries {
    let time = |field| format!("json_get_i64(_doc,'$.{field}')");
    let get = |field| format!("json_get_str(_doc,'$.{field}')");
    match dataset {
        Dataset::HttpLogs => {
            let status = time("status");
            let size = time("size");
            let ts = time("@timestamp");
            let ip = get("clientip");
            vec![
                (
                    "HQ1",
                    format!(
                        "SELECT {status}, count(*), sum({size}) FROM events GROUP BY 1 ORDER BY 1"
                    ),
                ),
                ("HQ2", format!("SELECT count(DISTINCT {ip}) FROM events")),
                (
                    "HQ3",
                    format!(
                        "SELECT count(*), sum({size}) FROM events WHERE {ts} >= {}",
                        stage613::HTTP_WINDOW
                    ),
                ),
                (
                    "HQ4",
                    format!("SELECT count(*), sum({size}) FROM events WHERE {status} = 404"),
                ),
            ]
        }
        Dataset::Bgl => {
            let level = get("level");
            let node = get("node");
            let ts = time("timestamp");
            let component = get("component");
            vec![
                (
                    "BQ1",
                    format!("SELECT {level}, count(*) FROM events GROUP BY 1 ORDER BY 1"),
                ),
                ("BQ2", format!("SELECT count(DISTINCT {node}) FROM events")),
                (
                    "BQ3",
                    format!(
                        "SELECT {level}, count(*) FROM events WHERE {ts} >= {} GROUP BY 1 ORDER BY 1",
                        stage613::BGL_WINDOW
                    ),
                ),
                (
                    "BQ4",
                    format!(
                        "SELECT {component}, count(*) FROM events WHERE {level} = 'FATAL' GROUP BY 1 ORDER BY 1"
                    ),
                ),
            ]
        }
    }
}

pub(super) fn runtime(threads: usize) -> Result<Runtime> {
    Ok(Builder::new_multi_thread()
        .worker_threads(threads)
        .max_blocking_threads(threads)
        .enable_all()
        .build()?)
}

pub(super) fn context(
    corpus: &Corpus,
    threads: usize,
    pushdown: bool,
    dictionary: bool,
) -> Result<(SessionContext, Arc<Table>)> {
    let context = create_schemaless_session_with_dictionary(threads, pushdown, dictionary);
    let table = Arc::new(Table::open(&corpus.table, Some(cache()))?);
    let total = table
        .leaves()
        .iter()
        .map(|leaf| leaf.zero.live_rows)
        .sum::<usize>();
    if total != corpus.documents {
        return Err(format!(
            "{} snapshot has {total} rows, expected {}",
            corpus.name, corpus.documents
        )
        .into());
    }
    context.register_table(
        "events",
        Arc::new(SchemalessTableProvider::new(Arc::clone(&table))),
    )?;
    Ok((context, table))
}

pub(super) async fn answer(context: &SessionContext, sql: &str) -> Result<Answer> {
    answer_batches(&context.sql(sql).await?.collect().await?)
}

pub(super) fn answer_batches(
    batches: &[datafusion::arrow::record_batch::RecordBatch],
) -> Result<Answer> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        let value = ScalarValue::try_from_array(column, row)?;
                        Ok(match value {
                            ScalarValue::Int64(value) => json!(value),
                            ScalarValue::UInt64(value) => json!(value),
                            ScalarValue::Float64(Some(value)) if value.is_finite() => json!(value),
                            ScalarValue::Utf8(value)
                            | ScalarValue::Utf8View(value)
                            | ScalarValue::LargeUtf8(value) => json!(value),
                            ScalarValue::Decimal128(value, _, 0) => json!(value),
                            _ if value.is_null() => Value::Null,
                            other => return Err(format!("Unexpected SQL result {other:?}").into()),
                        })
                    })
                    .collect()
            })
        })
        .collect()
}

pub(super) async fn explain(context: &SessionContext, sql: &str) -> Result<String> {
    let batches = context
        .sql(&format!("EXPLAIN {sql}"))
        .await?
        .collect()
        .await?;
    let mut output = Vec::new();
    for batch in &batches {
        let labels = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let plans = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for (label, plan) in labels.iter().zip(plans.iter()) {
            output.push(format!("{}\n{}", label.unwrap(), plan.unwrap().trim_end()));
        }
    }
    Ok(output.join("\n\n"))
}

#[derive(Serialize)]
struct Sample<'a> {
    corpus: &'a str,
    engine: &'a str,
    query: &'a str,
    threads: usize,
    pair: usize,
    cache: &'a str,
    elapsed_ms: f64,
    preads: u64,
    pread_bytes: u64,
    key_seq_bytes: u64,
    exact_result_json: &'a str,
}

fn measure(
    corpus: &Corpus,
    run: &Path,
    plans: &mut BTreeMap<String, String>,
    showdown: &mut csv::Writer<File>,
    ablation: &mut csv::Writer<File>,
) -> Result<()> {
    let rt = runtime(8)?;
    let (baseline, raw_table) = context(corpus, 8, false, false)?;
    for (id, sql) in &corpus.queries {
        let result = rt.block_on(answer(&baseline, sql))?;
        assert_eq!(result, corpus.answers[*id], "{} {id} fallback", corpus.name);
    }
    println!("{}: all fallback SQL answers verified", corpus.name);

    if corpus.name == "bluesky" {
        let (optimized, typed_table) = context(corpus, 8, true, false)?;
        for (id, sql) in corpus
            .queries
            .iter()
            .filter(|(id, _)| ABLATION.contains(id))
        {
            let exact_result_json = serde_json::to_string(&corpus.answers[*id])?;
            let modes = [
                (&baseline, &raw_table, "DataFusion-56.0.0-Fallback"),
                (&optimized, &typed_table, "DataFusion-56.0.0-Pushdown"),
            ];
            for (context, _, _) in modes {
                rt.block_on(answer(context, sql))?;
            }
            for pair in 1..=PAIRS {
                for (context, table, engine) in modes {
                    ablation.serialize(sample(
                        &rt,
                        context,
                        table,
                        sql,
                        &corpus.answers[*id],
                        Sample {
                            corpus: corpus.name,
                            engine,
                            query: id,
                            threads: 8,
                            pair,
                            cache: "warm",
                            elapsed_ms: 0.0,
                            preads: 0,
                            pread_bytes: 0,
                            key_seq_bytes: 0,
                            exact_result_json: &exact_result_json,
                        },
                    )?)?;
                }
            }
            ablation.flush()?;
            println!("{} {id}: warm pushdown ablation verified", corpus.name);
        }
    }
    drop(baseline);
    drop(raw_table);
    drop(rt);

    for threads in THREADS {
        let rt = runtime(threads)?;
        let (context, table) = context(corpus, threads, true, false)?;
        for (id, sql) in &corpus.queries {
            let exact_result_json = serde_json::to_string(&corpus.answers[*id])?;
            if threads == 8 && EXPLAIN.contains(id) {
                plans.insert((*id).to_owned(), rt.block_on(explain(&context, sql))?);
            }
            for pair in 1..=PAIRS {
                table.clear_cache();
                for mode in ["cold", "warm"] {
                    showdown.serialize(sample(
                        &rt,
                        &context,
                        &table,
                        sql,
                        &corpus.answers[*id],
                        Sample {
                            corpus: corpus.name,
                            engine: "DataFusion-56.0.0-Pushdown",
                            query: id,
                            threads,
                            pair,
                            cache: mode,
                            elapsed_ms: 0.0,
                            preads: 0,
                            pread_bytes: 0,
                            key_seq_bytes: 0,
                            exact_result_json: &exact_result_json,
                        },
                    )?)?;
                }
            }
        }
        showdown.flush()?;
        println!("{} {threads}T: all cold/warm pairs verified", corpus.name);
    }
    fs::write(
        run.join(format!("{}-oracle.json", corpus.name)),
        serde_json::to_vec_pretty(&corpus.answers)?,
    )?;
    Ok(())
}

fn sample<'a>(
    runtime: &Runtime,
    context: &SessionContext,
    table: &Table,
    sql: &str,
    expected: &Answer,
    mut sample: Sample<'a>,
) -> Result<Sample<'a>> {
    table.reset_pread_count();
    for leaf in table.leaves() {
        leaf.reset_read_stats();
    }
    let start = Instant::now();
    let result = runtime.block_on(answer(context, sql))?;
    sample.elapsed_ms = elapsed(start);
    assert_eq!(
        &result, expected,
        "{} {} {}T {} pair {}",
        sample.corpus, sample.query, sample.threads, sample.cache, sample.pair
    );
    sample.preads = table.pread_count();
    sample.pread_bytes = table.pread_bytes();
    sample.key_seq_bytes = table
        .leaves()
        .iter()
        .map(|leaf| leaf.key_seq_bytes_read())
        .sum();
    Ok(sample)
}

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let id = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let run = work.join(format!("stage614-{id}"));
    fs::create_dir_all(&run)?;
    let corpora = corpora(source, work, &run)?;
    let mut showdown = csv::Writer::from_path(run.join(SHOWDOWN_FILE))?;
    let mut ablation = csv::Writer::from_path(run.join(ABLATION_FILE))?;
    let mut plans = BTreeMap::new();
    for corpus in &corpora {
        println!(
            "{}: {} documents ({})",
            corpus.name,
            corpus.documents,
            if corpus.reused {
                "settled snapshot"
            } else {
                "new snapshot"
            }
        );
        measure(corpus, &run, &mut plans, &mut showdown, &mut ablation)?;
    }
    let docs = Path::new("docs");
    fs::create_dir_all(docs)?;
    let representations = report::representations(&corpora)?;
    let report = report::render(&run, docs, &corpora, &plans, &representations)?;
    fs::write(run.join(REPORT_FILE), report)?;
    for file in [ABLATION_FILE, SHOWDOWN_FILE, REPORT_FILE] {
        let temp = docs.join(format!(".{file}-{id}"));
        fs::copy(run.join(file), &temp)?;
        fs::rename(temp, docs.join(file))?;
    }
    println!("Stage 6.14 results exported to docs/");
    Ok(())
}
