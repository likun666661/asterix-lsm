//! Stage 8 footprint, settled serving, and live MOW experiments.
mod live;
mod query;
pub(super) mod tantivy;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use datafusion::physical_plan::{ExecutionPlan, collect, execution_plan::reset_plan_states};
use datafusion::prelude::SessionContext;
use lsm_engine::schemaless::{
    Document, JsonValue, PackingOptions, Table, TableOptions, TableWriter,
};
use lsm_logbench::corpus::{Dataset, Fields};
use lsm_table::schemaless_sql::SchemalessScanStats;
use lsm_table::{SchemalessScanExec, SchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::runtime::Runtime;

use self::query::{Aggregate, Query, oracle_tokens, raw_path, steps};
use self::tantivy::TextIndex;
use crate::query::Answer;
use crate::stage612::{disk_bytes, percentiles};
use crate::stage614::{answer_batches, explain, runtime};
use crate::{Result, cache, elapsed};

const FOOTPRINT: &str = "stage8-inverted-footprint.csv";
const LATENCY: &str = "stage8-inverted-sql-latency.csv";
const LIVE: &str = "stage8-inverted-live-htap.csv";
const REPORT: &str = "stage8-inverted-raw-report.md";
const LEAF_ROWS: usize = 15_000;
const BUILD_THREADS: usize = 8;
const SAMPLES: usize = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Corpus {
    Bluesky,
    Http,
    Bgl,
}

impl Corpus {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Bluesky => "bluesky",
            Self::Http => "http_logs",
            Self::Bgl => "bgl",
        }
    }

    fn documents(self) -> usize {
        match self {
            Self::Bluesky => crate::LIVE,
            Self::Http => Dataset::HttpLogs.rows(),
            Self::Bgl => Dataset::Bgl.rows(),
        }
    }

    fn relation(self) -> &'static str {
        if self == Self::Bluesky {
            "events"
        } else {
            "logs"
        }
    }

    pub(super) fn text(self) -> &'static str {
        match self {
            Self::Bluesky => "commit.record.text",
            Self::Http => "request",
            Self::Bgl => "message",
        }
    }

    pub(super) fn options(self, inverted: bool) -> TableOptions {
        TableOptions {
            max_leaf_rows: LEAF_ROWS,
            packing: PackingOptions {
                physical_page_size: 16 << 10,
                empty_page_tolerance: 0.25,
            },
            inverted_paths: if inverted {
                vec![steps(self.text())]
            } else {
                Vec::new()
            },
            ..TableOptions::default()
        }
    }

    pub(super) fn prepare(self, jsonbench: &Path, output: &Path) -> Result<()> {
        let mut output = BufWriter::new(File::create(output)?);
        if self == Self::Bluesky {
            for row in crate::rows(jsonbench, "live-model.csv")? {
                let row = row?;
                // Write single-line JSON even if a CSV cell includes formatting whitespace.
                let doc: Value = serde_json::from_str(&row.raw_json)?;
                serde_json::to_writer(&mut output, &doc)?;
                output.write_all(b"\n")?;
            }
        } else {
            self.visit_logs(jsonbench, |_, doc| {
                serde_json::to_writer(&mut output, &doc)?;
                output.write_all(b"\n")?;
                Ok(())
            })?;
        }
        output.flush()?;
        Ok(())
    }

    pub(super) fn visit_logs(
        self,
        jsonbench: &Path,
        visit: impl FnMut(usize, Value) -> Result<()>,
    ) -> Result<()> {
        self.visit_logs_prefix(jsonbench, usize::MAX, visit)
    }

    pub(super) fn visit_logs_prefix(
        self,
        jsonbench: &Path,
        limit: usize,
        mut visit: impl FnMut(usize, Value) -> Result<()>,
    ) -> Result<()> {
        let dataset = if self == Self::Http {
            Dataset::HttpLogs
        } else {
            Dataset::Bgl
        };
        let logs = jsonbench
            .parent()
            .unwrap_or(Path::new("."))
            .join("logbench");
        dataset.read_with_source(&logs, |id, row, raw| {
            if id >= limit {
                return Ok(());
            }
            let doc = match row.fields {
                Fields::Http { .. } => {
                    let mut doc: Value = serde_json::from_slice(raw)?;
                    // The source calls this @timestamp. Keep it and expose
                    // the timestamp alias used in the Stage 8 SQL matrix.
                    doc["timestamp"] = json!(row.ts);
                    doc
                }
                Fields::Bgl { level, component } => {
                    let label: String = raw
                        .split(|byte| byte.is_ascii_whitespace())
                        .find(|field| !field.is_empty())
                        .unwrap_or_default()
                        .iter()
                        .copied()
                        .map(char::from)
                        .collect();
                    json!({"timestamp": row.ts, "label": label, "node": row.address,
                            "level": level, "component": component, "message": row.text})
                }
            };
            visit(id, doc).map_err(|error| std::io::Error::other(error.to_string()).into())
        })?;
        Ok(())
    }
}

pub(super) fn visit_lines(
    path: &Path,
    mut visit: impl FnMut(u64, &str) -> Result<()>,
) -> Result<usize> {
    let mut reader = BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut line = String::new();
    let mut count = 0;
    while reader.read_line(&mut line)? != 0 {
        visit(count as u64, line.trim_end())?;
        count += 1;
        line.clear();
    }
    Ok(count)
}

fn build_amax(raw: &Path, output: &Path, corpus: Corpus, inverted: bool) -> Result<usize> {
    let mut writer = TableWriter::create_with_options(output, corpus.options(inverted))?;
    let mut docs = Vec::with_capacity(LEAF_ROWS * BUILD_THREADS);
    let count = visit_lines(raw, |id, raw| {
        docs.push(document(id, 0, Some(raw))?);
        if docs.len() == docs.capacity() {
            writer.append_parallel(&docs, BUILD_THREADS)?;
            docs.clear();
        }
        Ok(())
    })?;
    writer.append_parallel(&docs, BUILD_THREADS)?;
    writer.finish()?;
    Ok(count)
}

fn document(id: u64, seq: u64, raw: Option<&str>) -> Result<Document> {
    Ok(Document {
        key: id.to_be_bytes().to_vec(),
        seq,
        value: raw.map(JsonValue::parse).transpose()?,
    })
}

fn build_tantivy(raw: &Path, output: &Path, corpus: Corpus, single: bool) -> Result<usize> {
    let index = TextIndex::create(output, corpus)?;
    let mut writer = index.writer(BUILD_THREADS)?;
    let count = visit_lines(raw, |id, raw| {
        index.add(&writer, id, serde_json::from_str(raw)?)
    })?;
    writer.commit()?;
    if single {
        let segments = index.index.searchable_segment_ids()?;
        if segments.len() > 1 {
            writer.merge(&segments).wait()?;
        }
        writer.garbage_collect_files().wait()?;
    }
    writer.wait_merging_threads()?;
    let searcher = index.reader()?.searcher();
    assert_eq!(searcher.num_docs(), count as u64);
    assert_eq!(searcher.segment_readers().len() == 1, single);
    Ok(count)
}

fn bluesky_terms(raw: &Path) -> Result<[String; 4]> {
    let mut frequencies = HashMap::<String, usize>::new();
    let pairs = [
        ("high", "school"),
        ("social", "media"),
        ("thank", "you"),
        ("feel", "like"),
        ("good", "morning"),
        ("love", "people"),
    ];
    let mut cooccurrences = [0usize; 6];
    visit_lines(raw, |_, raw| {
        let doc: Value = serde_json::from_str(raw)?;
        let tokens = oracle_tokens(
            raw_path(&doc, Corpus::Bluesky.text())
                .as_str()
                .unwrap_or_default(),
        );
        for ((left, right), count) in pairs.iter().zip(&mut cooccurrences) {
            if tokens
                .binary_search_by(|token| token.as_str().cmp(left))
                .is_ok()
                && tokens
                    .binary_search_by(|token| token.as_str().cmp(right))
                    .is_ok()
            {
                *count += 1;
            }
        }
        for token in tokens {
            *frequencies.entry(token).or_default() += 1;
        }
        Ok(())
    })?;
    let rare = frequencies
        .iter()
        .filter(|(_, count)| **count == 2)
        .map(|(term, _)| term)
        .min()
        .ok_or("no Bluesky df=2 term")?;
    let common = frequencies
        .iter()
        .max_by(|(a, ac), (b, bc)| ac.cmp(bc).then_with(|| b.cmp(a)))
        .map(|(term, _)| term)
        .ok_or("no Bluesky common term")?;
    let pair = pairs[cooccurrences
        .iter()
        .enumerate()
        .max_by_key(|&(index, count)| (count, std::cmp::Reverse(index)))
        .unwrap()
        .0];
    Ok([
        rare.clone(),
        pair.0.to_owned(),
        pair.1.to_owned(),
        common.clone(),
    ])
}

fn oracle(raw: &Path, corpus: Corpus, queries: &[Query]) -> Result<Vec<Aggregate>> {
    let mut results = vec![Aggregate::default(); queries.len()];
    let count = visit_lines(raw, |_, raw| {
        let doc: Value = serde_json::from_str(raw)?;
        let tokens = oracle_tokens(raw_path(&doc, corpus.text()).as_str().unwrap_or_default());
        for (query, result) in queries.iter().zip(&mut results) {
            query.raw(&doc, &tokens, 1, result);
        }
        Ok(())
    })?;
    assert_eq!(count, corpus.documents());
    Ok(results)
}

#[derive(Serialize)]
struct Footprint {
    corpus: &'static str,
    engine: &'static str,
    amax_mb: f64,
    inv_mb: f64,
    total_mb: f64,
    build_8t_secs: f64,
    build_8t_docs_per_s: f64,
    inline_terms: u64,
    for_delta_terms: u64,
    roaring_terms: u64,
}

#[derive(Serialize)]
struct Latency {
    corpus: &'static str,
    query: &'static str,
    threads: usize,
    mode: &'static str,
    engine: &'static str,
    median_ms: f64,
    hits: i64,
    leaves_scanned: usize,
    leaves_total: usize,
    inv_bytes_read: u64,
    exact_parity: bool,
}

struct CorpusFiles {
    raw: PathBuf,
    indexed: PathBuf,
    multi: PathBuf,
    single: PathBuf,
}

fn build(
    run: &Path,
    source: &Path,
    corpus: Corpus,
    out: &mut csv::Writer<File>,
) -> Result<CorpusFiles> {
    let root = run.join(corpus.name());
    fs::create_dir(&root)?;
    let raw = root.join("input.ndjson");
    corpus.prepare(source, &raw)?;
    let base = root.join("ASTRSC05-15K");
    let indexed = root.join("ASTRSC05-15K+Inv");
    let multi = root.join("Tantivy-0.27.0-Tokenized-MultiSeg");
    let single = root.join("Tantivy-0.27.0-Tokenized-1Seg");
    for (engine, path, inv, tantivy) in [
        ("ASTRSC05-15K", &base, false, None),
        ("ASTRSC05-15K+Inv", &indexed, true, None),
        (
            "Tantivy-0.27.0-Tokenized-MultiSeg",
            &multi,
            false,
            Some(false),
        ),
        ("Tantivy-0.27.0-Tokenized-1Seg", &single, false, Some(true)),
    ] {
        let start = Instant::now();
        let count = match tantivy {
            Some(single) => build_tantivy(&raw, path, corpus, single)?,
            None => build_amax(&raw, path, corpus, inv)?,
        };
        let build_8t_secs = start.elapsed().as_secs_f64();
        assert_eq!(count, corpus.documents());
        let (inv_mb, inline_terms, for_delta_terms, roaring_terms) = if inv {
            let table = Table::open(path, None)?;
            let index = table.inverted().ok_or("missing newly built sidecar")?;
            let terms = index
                .reader(&steps(corpus.text()))
                .ok_or("missing text path")?
                .stats
                .tiers
                .map(|tier| tier.terms);
            (
                index.file_bytes() as f64 / 1e6,
                terms[0] + terms[1],
                terms[2],
                terms[3],
            )
        } else {
            (0.0, 0, 0, 0)
        };
        let mb = disk_bytes(path)? as f64 / 1e6;
        out.serialize(Footprint {
            corpus: corpus.name(),
            engine,
            amax_mb: if tantivy.is_none() { mb } else { 0.0 },
            inv_mb,
            total_mb: mb + inv_mb,
            build_8t_secs,
            build_8t_docs_per_s: count as f64 / build_8t_secs,
            inline_terms,
            for_delta_terms,
            roaring_terms,
        })?;
        out.flush()?;
        println!(
            "{} {engine}: {count} rows in {build_8t_secs:.2} s",
            corpus.name()
        );
    }
    Ok(CorpusFiles {
        raw,
        indexed,
        multi,
        single,
    })
}

pub(super) fn find_scan(plan: &dyn ExecutionPlan) -> Option<&SchemalessScanExec> {
    plan.downcast_ref::<SchemalessScanExec>().or_else(|| {
        plan.children()
            .into_iter()
            .find_map(|child| find_scan(child.as_ref()))
    })
}

pub(super) async fn execute_sql(
    session: &SessionContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<(Answer, SchemalessScanStats, Option<usize>)> {
    let plan = reset_plan_states(Arc::clone(plan))?;
    let context = session.task_ctx();
    let batches = collect(Arc::clone(&plan), Arc::clone(&context)).await?;
    let scan = find_scan(plan.as_ref()).ok_or("missing SchemalessScanExec")?;
    let stats = scan.scan_stats(&context).ok_or("missing scan statistics")?;
    Ok((
        answer_batches(&batches)?,
        stats,
        scan.snapshot_generation(&context),
    ))
}

pub(super) fn sql_plan(
    rt: &Runtime,
    session: &SessionContext,
    sql: &str,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(rt.block_on(async { session.sql(sql).await?.create_physical_plan().await })?)
}

enum Settled {
    Sql {
        session: SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    },
    Native {
        table: Table,
        threads: usize,
    },
    Tantivy {
        index: TextIndex,
        searcher: ::tantivy::Searcher,
    },
}

#[derive(Clone, Copy)]
enum Engine {
    ColumnSql,
    IndexedSql,
    Native,
    Multi,
    Single,
}

impl Engine {
    const ALL: [Self; 5] = [
        Self::ColumnSql,
        Self::IndexedSql,
        Self::Native,
        Self::Multi,
        Self::Single,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::ColumnSql => "ASTRSC05-ColScan-SQL",
            Self::IndexedSql => "ASTRSC05-Inv-SQL",
            Self::Native => "ASTRSC05-Inv-Native",
            Self::Multi => "Tantivy-MultiSeg",
            Self::Single => "Tantivy-1Seg",
        }
    }

    fn open(
        self,
        files: &CorpusFiles,
        query: &Query,
        threads: usize,
        rt: &Runtime,
    ) -> Result<Settled> {
        Ok(match self {
            Self::ColumnSql | Self::IndexedSql => {
                let table = if matches!(self, Self::ColumnSql) {
                    Table::open_without_inverted(&files.indexed, Some(cache()))?
                } else {
                    Table::open(&files.indexed, Some(cache()))?
                };
                let session = create_schemaless_session(threads, true);
                session.register_table(
                    query.corpus.relation(),
                    Arc::new(SchemalessTableProvider::new(Arc::new(table))),
                )?;
                let plan = sql_plan(rt, &session, &query.sql())?;
                Settled::Sql { session, plan }
            }
            Self::Native => Settled::Native {
                table: Table::open(&files.indexed, Some(cache()))?,
                threads,
            },
            Self::Multi | Self::Single => {
                let path = if matches!(self, Self::Multi) {
                    &files.multi
                } else {
                    &files.single
                };
                let index = TextIndex::open(path, query.corpus, threads)?;
                let searcher = index.reader()?.searcher();
                Settled::Tantivy { index, searcher }
            }
        })
    }
}

impl Settled {
    fn execute(&self, query: &Query, rt: &Runtime) -> Result<(Answer, SchemalessScanStats)> {
        Ok(match self {
            Self::Sql { session, plan } => {
                let (answer, stats, _) = rt.block_on(execute_sql(session, plan))?;
                (answer, stats)
            }
            Self::Native { table, threads } => {
                let (value, leaves_scanned, inv_bytes_read) = query.native(table, *threads)?;
                (
                    query.answer(&value),
                    SchemalessScanStats {
                        leaves_scanned,
                        leaves_total: table.leaves().len(),
                        inv_bytes_read,
                        filter_pruned_leaves: 0,
                    },
                )
            }
            Self::Tantivy { index, searcher } => {
                let result = index.query(searcher, query)?;
                let segments = searcher.segment_readers().len();
                (
                    query.answer(&result),
                    SchemalessScanStats {
                        leaves_scanned: segments,
                        leaves_total: segments,
                        inv_bytes_read: 0,
                        filter_pruned_leaves: 0,
                    },
                )
            }
        })
    }
}

fn measure(
    files: &CorpusFiles,
    queries: &[Query],
    oracle: &[Aggregate],
    out: &mut csv::Writer<File>,
    report: &mut String,
) -> Result<()> {
    for threads in [1, 8] {
        let rt = runtime(threads)?;
        for (query, oracle) in queries.iter().zip(oracle) {
            let expected = query.answer(oracle);
            for engine in Engine::ALL {
                let warm = engine.open(files, query, threads, &rt)?;
                if threads == 8
                    && let Settled::Sql { session, .. } = &warm
                {
                    let plan = rt.block_on(explain(session, &query.sql()))?;
                    let indexed = matches!(engine, Engine::IndexedSql);
                    assert!(
                        plan.contains("SchemalessScanExec")
                            && plan.contains(&format!("inverted_index={indexed}"))
                            && plan.contains("text_predicates=["),
                        "{plan}"
                    );
                    writeln!(
                        report,
                        "\n### {} {}\n\n```text\n{}\n{plan}\n```",
                        query.id,
                        engine.name(),
                        query.sql()
                    )?;
                }
                assert_eq!(
                    warm.execute(query, &rt)?.0,
                    expected,
                    "{} {} warmup",
                    query.id,
                    engine.name()
                );
                for mode in ["cold", "warm"] {
                    let mut samples = Vec::with_capacity(SAMPLES);
                    for _ in 0..SAMPLES {
                        let fresh;
                        let reader = if mode == "cold" {
                            fresh = engine.open(files, query, threads, &rt)?;
                            &fresh
                        } else {
                            &warm
                        };
                        let start = Instant::now();
                        let (actual, stats) = reader.execute(query, &rt)?;
                        samples.push((elapsed(start), stats));
                        assert_eq!(
                            actual,
                            expected,
                            "{} {} {mode} {threads}T",
                            query.id,
                            engine.name()
                        );
                    }
                    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
                    let (median_ms, stats) = samples[SAMPLES / 2];
                    out.serialize(Latency {
                        corpus: query.corpus.name(),
                        query: query.id,
                        threads,
                        mode,
                        engine: engine.name(),
                        median_ms,
                        hits: oracle.hits(),
                        leaves_scanned: stats.leaves_scanned,
                        leaves_total: stats.leaves_total,
                        inv_bytes_read: stats.inv_bytes_read,
                        exact_parity: true,
                    })?;
                }
            }
            out.flush()?;
            println!("{} {}T: all five engines verified", query.id, threads);
        }
    }
    Ok(())
}

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let run = work.join(format!(
        "stage8-{}",
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    fs::create_dir(&run)?;
    println!("Stage 8 artifacts: {}", run.display());
    let [footprint, latency, live] =
        [FOOTPRINT, LATENCY, LIVE].map(|file| csv::Writer::from_path(run.join(file)));
    let (mut footprint, mut latency, mut live) = (footprint?, latency?, live?);
    let mut report = String::from(
        "# Stage 8 inverted index raw report\n\n        The footprint experiment builds with eight ingestion workers. SQL column-scan and indexed SQL open the same AMAX file.         Cold query samples use fresh readers and application caches with the OS page cache left in place. Reader open and SQL planning are outside the timer.         Warm samples use a prepared plan and a warmed reader. Each latency cell reports the median of five samples.         For Tantivy, the leaf columns report segment counts and posting-byte telemetry is unavailable (reported as 0).         Native and SQL index-only counts record zero scanned data leaves.\n\n        The live Tantivy reader starts from MultiSeg and uses its log merge policy during updates.         An independent raw JSON oracle checked every aggregate and group. The live experiment checks each read against its pinned generation.         Bluesky uses the settled 943,687 live rows from the 1M-document source. HTTP retains the source @timestamp and adds the timestamp alias used in the query matrix.\n",
    );
    let mut report_plans = String::new();
    for corpus in [Corpus::Bluesky, Corpus::Http, Corpus::Bgl] {
        let files = build(&run, source, corpus, &mut footprint)?;
        let terms = if corpus == Corpus::Bluesky {
            bluesky_terms(&files.raw)?
        } else {
            Default::default()
        };
        let queries = Query::matrix(corpus, &terms);
        let expected = oracle(&files.raw, corpus, &queries)?;
        writeln!(
            report,
            "\n## {} ({} rows)\n",
            corpus.name(),
            corpus.documents()
        )?;
        for (query, expected) in queries.iter().zip(&expected) {
            writeln!(report, "- {} matched {} rows.", query.id, expected.hits())?;
        }
        measure(&files, &queries, &expected, &mut latency, &mut report_plans)?;
        if corpus != Corpus::Http {
            live::run(&run, &files, &queries, &expected, &mut live, &mut report)?;
        }
    }
    writeln!(report, "\n## Captured EXPLAIN plans\n{report_plans}")?;
    fs::write(run.join(REPORT), report)?;
    for writer in [&mut footprint, &mut latency, &mut live] {
        writer.flush()?;
    }
    fs::create_dir_all("docs")?;
    for file in [FOOTPRINT, LATENCY, LIVE, REPORT] {
        fs::copy(run.join(file), Path::new("docs").join(file))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn all_twelve_queries_match_oracle_on_small_corpora() -> Result<()> {
        let dir = Scratch(
            std::env::temp_dir().join(format!("asterix-stage8-smoke-{}", std::process::id())),
        );
        fs::create_dir(&dir.0)?;
        let rt = runtime(8)?;
        let chosen = ["raretoken", "social", "media", "common"].map(str::to_owned);
        for (corpus, samples) in [
            (
                Corpus::Bluesky,
                [
                    json!({"time_us":1732207132789926_i64,"commit":{"collection":"app.post","record":{"text":"RARETOKEN social MEDIA common 🌈"}}}),
                    json!({"time_us":1732207132789925_i64,"commit":{"collection":"app.post","record":{"text":"raretoken common"}}}),
                    json!({"time_us":1732207132789927_i64,"commit":{"record":{"text":"social media Common café"}}}),
                    json!({"commit":{"record":{"text":25}}}),
                ],
            ),
            (
                Corpus::Http,
                [
                    json!({"timestamp":894221995,"status":404,"size":5,"request":"GET /images/saphoto3.HTML concacaf"}),
                    json!({"timestamp":894221996,"status":200,"size":9,"request":"html saphoto3 CONCACAF"}),
                    json!({"timestamp":894221994,"status":404,"size":15,"request":"images html"}),
                    json!({"timestamp":894222000,"status":404,"request":"images HTML"}),
                ],
            ),
            (
                Corpus::Bgl,
                [
                    json!({"timestamp":1135785605,"level":"FATAL","component":"Kernel","message":"0x0639e2e0 ERROR Machine symbol bit"}),
                    json!({"timestamp":1135785604,"level":"INFO","component":"Kernel","message":"0x0b8580c0 error machine"}),
                    json!({"timestamp":1135785610,"level":"FATAL","component":"Other","message":"0x0639e2e0 0x0b8580c0 machine error café"}),
                    json!({"timestamp":1135785611,"level":"INFO","message":"symbol bits"}),
                ],
            ),
        ] {
            let root = dir.0.join(corpus.name());
            fs::create_dir(&root)?;
            let files = CorpusFiles {
                raw: root.join("input"),
                indexed: root.join("amax"),
                multi: root.join("multi"),
                single: root.join("single"),
            };
            let mut raw = BufWriter::new(File::create(&files.raw)?);
            for doc in &samples {
                writeln!(raw, "{doc}")?;
            }
            raw.flush()?;
            assert_eq!(
                build_amax(&files.raw, &files.indexed, corpus, true)?,
                samples.len()
            );
            assert_eq!(
                build_tantivy(&files.raw, &files.single, corpus, true)?,
                samples.len()
            );
            {
                let index = TextIndex::create(&files.multi, corpus)?;
                let mut writer = index.writer(1)?;
                for (row, doc) in samples.iter().enumerate() {
                    index.add(&writer, row as u64, doc.clone())?;
                    writer.commit()?;
                }
                writer.wait_merging_threads()?;
                assert_eq!(
                    index.reader()?.searcher().segment_readers().len(),
                    samples.len()
                );
            }
            let queries = Query::matrix(corpus, &chosen);
            if corpus == Corpus::Bgl {
                live::check_fixture(&root, &files, &queries, &samples, &rt)?;
            }
            for query in queries {
                let mut expected = Aggregate::default();
                for doc in &samples {
                    let tokens =
                        oracle_tokens(raw_path(doc, corpus.text()).as_str().unwrap_or_default());
                    query.raw(doc, &tokens, 1, &mut expected);
                }
                assert!(expected.hits() > 0, "{} needs a nonempty fixture", query.id);
                let expected = query.answer(&expected);
                for engine in Engine::ALL {
                    let opened = engine.open(&files, &query, 8, &rt)?;
                    let (actual, _) = opened.execute(&query, &rt)?;
                    assert_eq!(actual, expected, "{} {}", query.id, engine.name());
                }
            }
        }
        Ok(())
    }
}
