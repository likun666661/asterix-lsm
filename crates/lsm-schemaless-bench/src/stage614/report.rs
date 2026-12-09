use std::collections::BTreeMap;
use std::fmt::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{Array, StringArray, StringDictionaryBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::prelude::{SessionConfig, SessionContext};
use serde::Deserialize;

use super::{
    ABLATION, ABLATION_FILE, Corpus, EXPLAIN, PAIRS, SHOWDOWN_FILE, THREADS, answer, context,
    runtime,
};
use crate::{Result, elapsed};

pub(super) struct Representation {
    corpus: &'static str,
    representation: &'static str,
    distinct_ms: f64,
    group_ms: f64,
    utf8_distinct_ms: f64,
    utf8_group_ms: f64,
}

pub(super) fn representations(corpora: &[Corpus]) -> Result<Vec<Representation>> {
    let rt = runtime(8)?;
    rt.block_on(async {
        let mut results = Vec::new();
        for (corpus, path) in corpora.iter().zip(["did", "clientip", "level"]) {
            let (source, _) = context(corpus, 1, true, false)?;
            let batches = source.sql(&format!(
                "SELECT json_get_str(_doc,'$.{path}') FROM events LIMIT 240000"
            )).await?.collect().await?;
            let mut expected = None;
            for (name, kind) in [
                ("Utf8", DataType::Utf8),
                ("Utf8View", DataType::Utf8View),
                ("Dictionary(UInt32, Utf8)", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))),
            ] {
                let schema = Arc::new(Schema::new(vec![Field::new("v", kind.clone(), true)]));
                let mut partitions = vec![Vec::new(); 8];
                for (index, batch) in batches.iter().enumerate() {
                    let string = batch.column(0);
                    let column = match &kind {
                        DataType::Utf8 => Arc::clone(string),
                        DataType::Dictionary(_, _) => {
                            let values = string.as_any().downcast_ref::<StringArray>().unwrap();
                            let mut builder = StringDictionaryBuilder::<UInt32Type>::new();
                            for value in values.iter() { builder.append_option(value); }
                            Arc::new(builder.finish())
                        }
                        _ => cast(string, &kind)?,
                    };
                    partitions[index % 8].push(RecordBatch::try_new(Arc::clone(&schema), vec![column])?);
                }
                let mut config = SessionConfig::new().with_target_partitions(8);
                config.options_mut().sql_parser.map_string_types_to_utf8view = false;
                let session = SessionContext::new_with_config(config);
                session.register_table("strings", Arc::new(MemTable::try_new(schema, partitions)?))?;
                let mut answers = Vec::new();
                let mut millis = Vec::new();
                for sql in [
                    "SELECT count(DISTINCT v) FROM strings",
                    "SELECT CAST(v AS VARCHAR) AS value, count(*) FROM strings WHERE v <> '' GROUP BY v ORDER BY value",
                    "SELECT count(DISTINCT CAST(v AS VARCHAR)) FROM strings",
                    "SELECT v, count(*) FROM (SELECT CAST(v AS VARCHAR) AS v FROM strings) WHERE v <> '' GROUP BY v ORDER BY v",
                ] {
                    answers.push(answer(&session, sql).await?);
                    let mut samples = Vec::new();
                    for _ in 0..PAIRS {
                        let start = Instant::now();
                        let result = answer(&session, sql).await?;
                        samples.push(elapsed(start));
                        assert_eq!(result, *answers.last().unwrap());
                    }
                    millis.push(median(samples).unwrap());
                }
                if let Some(expected) = &expected { assert_eq!(&answers, expected, "{name} SQL parity"); }
                else { expected = Some(answers); }
                results.push(Representation {
                    corpus: corpus.name, representation: name, distinct_ms: millis[0], group_ms: millis[1],
                    utf8_distinct_ms: millis[2], utf8_group_ms: millis[3],
                });
            }
        }
        Ok(results)
    })
}

#[derive(Deserialize)]
struct Timing {
    corpus: Option<String>,
    engine: String,
    query: String,
    threads: usize,
    cache: String,
    elapsed_ms: f64,
}

type Timings = BTreeMap<(String, String, String, usize, String), Vec<f64>>;

fn read(timings: &mut Timings, path: &Path, default_corpus: &str) -> Result<()> {
    let mut csv = csv::Reader::from_path(path)?;
    for row in csv.deserialize::<Timing>() {
        let row = row?;
        let key = (
            row.corpus.unwrap_or_else(|| default_corpus.to_owned()),
            row.engine,
            row.query,
            row.threads,
            row.cache,
        );
        timings.entry(key).or_default().push(row.elapsed_ms);
    }
    Ok(())
}

fn median(mut values: Vec<f64>) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable_by(f64::total_cmp);
    Some((values[values.len() / 2] + values[(values.len() - 1) / 2]) / 2.0)
}

const PUSHED: &str = "DataFusion-56.0.0-Pushdown";
const FALLBACK: &str = "DataFusion-56.0.0-Fallback";
const ENGINES: [&str; 4] = [
    PUSHED,
    "ASTRSC05-15K",
    "DuckDB-2.0.1-Struct",
    "DuckDB-2.0.1-JSON",
];

fn time(
    timings: &Timings,
    corpus: &str,
    engine: &str,
    query: &str,
    threads: usize,
    cache: &str,
) -> Option<f64> {
    median(
        timings
            .get(&(
                corpus.into(),
                engine.into(),
                query.into(),
                threads,
                cache.into(),
            ))?
            .clone(),
    )
}

pub(super) fn render(
    run: &Path,
    docs: &Path,
    corpora: &[Corpus],
    plans: &BTreeMap<String, String>,
    representations: &[Representation],
) -> Result<String> {
    let mut ablation = BTreeMap::new();
    read(&mut ablation, &run.join(ABLATION_FILE), "")?;
    let mut timings = BTreeMap::new();
    for (root, file, corpus) in [
        (run, SHOWDOWN_FILE, ""),
        (docs, "stage6.12-intra-query.csv", "bluesky"),
        (docs, "stage6.13-multicorpus-intra.csv", ""),
    ] {
        read(&mut timings, &root.join(file), corpus)?;
    }
    let mut output = String::from("# Stage 6.14 DataFusion schemaless SQL\n\n");
    writeln!(
        output,
        "DataFusion 56.0.0 ran all 16 SQL queries over 8,400,396 live documents. Every measured result matched the independent corpus oracle exactly. The raw-document fallback also matched each oracle at 8 threads. SQ8 was checked against an independent tally of the settled Bluesky live model.\n"
    )?;
    for corpus in corpora {
        writeln!(
            output,
            "- **{}** · {} live documents · {} ASTRSC05-15K table",
            corpus.name,
            corpus.documents,
            if corpus.reused {
                "reused the settled"
            } else {
                "built a new"
            }
        )?;
    }
    writeln!(
        output,
        "\n## Pushdown ablation\n\n8 threads. Each value is the median of three warm executions. Timings cover SQL planning, collection, and conversion of the result for comparison.\n\n| Query | Fallback ms | Pushdown ms | Speedup |\n| --- | ---: | ---: | ---: |"
    )?;
    for query in ABLATION {
        let fallback = time(&ablation, "bluesky", FALLBACK, query, 8, "warm").unwrap();
        let pushed = time(&ablation, "bluesky", PUSHED, query, 8, "warm").unwrap();
        writeln!(
            output,
            "| {query} | {fallback:.3} | {pushed:.3} | {:.1}× |",
            fallback / pushed
        )?;
    }
    writeln!(
        output,
        "\n## Multi-core SQL showdown\n\nEach cell shows median cold / warm milliseconds from three pairs. DataFusion cold clears the decoded BlockCache before a pair. Warm repeats the query immediately. The operating-system file cache is shared across runs. Thread counts set DataFusion target partitions, Tokio workers, and the maximum concurrent blocking scan workers. Table opens and independent oracle verification are outside the timed region. The CSV includes exact results, positioned-read bytes, and key-block reads. Historical numbers use each stage's recorded cache protocol and query boundary. SQ8 has no historical baseline.\n"
    )?;
    for corpus in corpora {
        writeln!(
            output,
            "### {}\n\n| Query | Threads | DataFusion 56 | Native ASTRSC05-15K | DuckDB Struct | DuckDB JSON |\n| --- | ---: | ---: | ---: | ---: | ---: |",
            corpus.name
        )?;
        for (query, _) in &corpus.queries {
            for threads in THREADS {
                write!(output, "| {query} | {threads} |")?;
                for engine in ENGINES {
                    let pair = time(&timings, corpus.name, engine, query, threads, "cold")
                        .zip(time(&timings, corpus.name, engine, query, threads, "warm"));
                    if let Some((cold, warm)) = pair {
                        write!(output, " {cold:.3} / {warm:.3} |")?;
                    } else {
                        write!(output, " — |")?;
                    }
                }
                writeln!(output)?;
            }
        }
        writeln!(output)?;
    }
    writeln!(
        output,
        "### COUNT(DISTINCT)\n\n| Query | DataFusion 1T warm ms | DataFusion 8T warm ms | 1T / 8T | Native 8T warm ms | DuckDB Struct 8T warm ms |\n| --- | ---: | ---: | ---: | ---: | ---: |"
    )?;
    for (corpus, query) in [("bluesky", "SQ2"), ("http_logs", "HQ2"), ("bgl", "BQ2")] {
        let one = time(&timings, corpus, PUSHED, query, 1, "warm").unwrap();
        let eight = time(&timings, corpus, PUSHED, query, 8, "warm").unwrap();
        let baseline = |engine| {
            time(&timings, corpus, engine, query, 8, "warm")
                .map_or_else(|| "—".into(), |value| format!("{value:.3}"))
        };
        writeln!(
            output,
            "| {query} | {one:.3} | {eight:.3} | {:.2}× | {} | {} |",
            one / eight,
            baseline(ENGINES[1]),
            baseline(ENGINES[2])
        )?;
    }
    writeln!(
        output,
        "\n## Arrow string representations\n\nEach corpus supplied 240,000 projected rows to eight in-memory partitions. Each cell shows the median of three warm SQL executions in milliseconds. The first two timings operate on the native layout. The last two cast to Utf8 at the input to preserve the declared JSONPath UDF type. All layouts produced identical COUNT(DISTINCT), comparison, and GROUP BY results. Array construction is outside these timings. The scan uses Utf8 so callers see the same Arrow type in both modes. Dense flat pages share their buffers with Arrow. Dictionary-coded pages expand surviving values into Utf8.\n\n| Corpus | Representation | Native DISTINCT | Native filter + GROUP BY | Utf8 DISTINCT | Utf8 filter + GROUP BY |\n| --- | --- | ---: | ---: | ---: | ---: |"
    )?;
    for row in representations {
        writeln!(
            output,
            "| {} | {} | {:.3} | {:.3} | {:.3} | {:.3} |",
            row.corpus,
            row.representation,
            row.distinct_ms,
            row.group_ms,
            row.utf8_distinct_ms,
            row.utf8_group_ms
        )?;
    }
    writeln!(output, "\n## EXPLAIN plans (8 threads)\n")?;
    for query in EXPLAIN {
        let sql = corpora
            .iter()
            .flat_map(|corpus| &corpus.queries)
            .find(|(id, _)| *id == query)
            .unwrap();
        writeln!(
            output,
            "### {query}\n\n```sql\n{}\n```\n\n```text\n{}\n```\n",
            sql.1, plans[query]
        )?;
    }
    writeln!(
        output,
        "## Reproduce\n\n```sh\ncargo clippy --workspace --all-targets -- -D warnings\ncargo test --workspace\ncargo build --release -p lsm-schemaless-bench\ntarget/release/lsm-schemaless-bench stage614 bench-data/jsonbench-run bench-data/stage6-work\n```"
    )?;
    Ok(output)
}
