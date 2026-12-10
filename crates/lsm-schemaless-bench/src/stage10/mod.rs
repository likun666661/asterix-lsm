//! Persistent leaf filter footprint, settled SQL and live MOW measurements.
mod live;

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use datafusion::common::ScalarValue;
use datafusion::physical_plan::{ExecutionPlan, collect, execution_plan::reset_plan_states};
use datafusion::prelude::SessionContext;
use lsm_cloud::{CloudProfile, MeteredBlobStore};
use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    BlobStore, CloudReadOptions, Document, JsonValue, LeafFilterSpec, LocalFsBlobStore, PathStep,
    PersistentFilterKind, Table, TableOptions, TableWriter, VariantTag, extract_meta_bundle,
    filter_sidecar_path, inverted_sidecar_path,
};
use lsm_logbench::corpus::Dataset;
use lsm_table::schemaless_sql::SchemalessScanStats;
use lsm_table::{SchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use tokio::runtime::Runtime;

use crate::stage8::{Corpus, find_scan, sql_plan, visit_lines};
use crate::stage612::percentiles;
use crate::stage614::{explain, runtime};
use crate::{Result, cache, elapsed};

const FOOTPRINT: &str = "stage10-leaf-filter-footprint.csv";
const SQL: &str = "stage10-leaf-filter-sql-e2e.csv";
const LIVE: &str = "stage10-leaf-filter-live-htap.csv";
const REPORT: &str = "stage10-leaf-filters-raw-report.md";
const FILES: [&str; 4] = [FOOTPRINT, SQL, LIVE, REPORT];
const BUILD_THREADS: usize = 8;
const ZONE_SQL: &str = "ZoneMap-Only (SQL)";
const FILTER_SQL: &str = "Persistent .flt (SQL)";
const BGL_CUTOFF: i64 = 1_135_785_605;

#[derive(Clone, Copy)]
struct Settings {
    leaf_rows: usize,
    samples: usize,
    cloud: CloudProfile,
    duration: Duration,
    batch: usize,
}

const HOST: Settings = Settings {
    leaf_rows: 15_000,
    samples: 5,
    cloud: CloudProfile::S3Standard,
    duration: Duration::from_secs(10),
    batch: 1_000,
};

struct Input {
    corpus: Corpus,
    files: Vec<PathBuf>,
    rows: usize,
}

impl Input {
    fn prepare(corpus: Corpus, source: &Path, run: &Path) -> Result<Self> {
        if corpus != Corpus::Bluesky {
            let file = run.join(format!("{}.ndjson", corpus.name()));
            corpus.prepare(source, &file)?;
            let rows = if corpus == Corpus::Http {
                Dataset::HttpLogs
            } else {
                Dataset::Bgl
            }
            .rows();
            return Ok(Self {
                corpus,
                files: vec![file],
                rows,
            });
        }

        // The source is chronological. Stripe across files before assigning
        // physical keys so each AMAX leaf spans a wide time_us interval.
        let files: Vec<_> = (0..64)
            .map(|shard| run.join(format!("bluesky-{shard:02}.ndjson")))
            .collect();
        let mut shards = files
            .iter()
            .map(File::create)
            .map(|file| file.map(BufWriter::new))
            .collect::<std::io::Result<Vec<_>>>()?;
        let mut rows = 0;
        for row in crate::rows(source, "native.csv")? {
            let raw: serde_json::Value = serde_json::from_str(&row?.raw_json)?;
            let shard = rows % shards.len();
            serde_json::to_writer(&mut shards[shard], &raw)?;
            shards[shard].write_all(b"\n")?;
            rows += 1;
        }
        for shard in &mut shards {
            shard.flush()?;
        }
        if rows != crate::NATIVE {
            return Err(format!(
                "Stage 10 expected {} Bluesky events, read {rows}",
                crate::NATIVE
            )
            .into());
        }
        Ok(Self {
            corpus,
            files,
            rows,
        })
    }

    fn build(&self, path: &Path, options: TableOptions) -> Result<()> {
        let limit = options.max_leaf_rows * BUILD_THREADS;
        let mut writer = TableWriter::create_with_options(path, options)?;
        let mut docs = Vec::with_capacity(limit);
        let mut id = 0_u64;
        for file in &self.files {
            visit_lines(file, |_, raw| {
                docs.push(Document {
                    key: id.to_be_bytes().to_vec(),
                    seq: 0,
                    value: Some(JsonValue::parse(raw)?),
                });
                id += 1;
                if docs.len() == limit {
                    writer.append_parallel(&docs, BUILD_THREADS)?;
                    docs.clear();
                }
                Ok(())
            })?;
        }
        if id as usize != self.rows {
            return Err(format!(
                "Stage 10 {} row count changed while building",
                self.corpus.name()
            )
            .into());
        }
        writer.append_parallel(&docs, BUILD_THREADS)?;
        writer.finish()?;
        Ok(())
    }
}

fn point_field(corpus: Corpus) -> &'static str {
    match corpus {
        Corpus::Bluesky => "did",
        Corpus::Http => "clientip",
        Corpus::Bgl => "node",
    }
}

fn time_field(corpus: Corpus) -> &'static str {
    if corpus == Corpus::Bluesky {
        "time_us"
    } else {
        "timestamp"
    }
}

fn options(corpus: Corpus, settings: Settings, filters: bool, inverted: bool) -> TableOptions {
    TableOptions {
        max_leaf_rows: settings.leaf_rows,
        leaf_filters: if filters {
            vec![
                LeafFilterSpec {
                    path: vec![PathStep::field(time_field(corpus))],
                    value_type: VariantTag::Int64,
                    kind: PersistentFilterKind::Snarf,
                    bits_per_key: 14.0,
                },
                LeafFilterSpec {
                    path: vec![PathStep::field(point_field(corpus))],
                    value_type: VariantTag::Str,
                    kind: PersistentFilterKind::BlockedBloom,
                    bits_per_key: 12.0,
                },
            ]
        } else {
            Vec::new()
        },
        ..corpus.options(inverted)
    }
}

#[derive(Serialize)]
struct FootprintRow {
    corpus: &'static str,
    config: &'static str,
    amax_mb: f64,
    flt_mb: f64,
    inv_mb: f64,
    total_mb: f64,
    build_8t_secs: f64,
    open_ms: f64,
}

fn footprint(
    input: &Input,
    run: &Path,
    settings: Settings,
    out: &mut csv::Writer<File>,
) -> Result<PathBuf> {
    let mut path = PathBuf::new();
    for (config, filters, inverted) in [
        ("ASTRSC05-15K", false, false),
        ("ASTRSC05-15K + .flt", true, false),
        ("ASTRSC05-15K + .flt + .inv", true, true),
    ] {
        path = run.join(format!(
            "{}-{}{}.amax",
            input.corpus.name(),
            u8::from(filters),
            u8::from(inverted)
        ));
        let before = Instant::now();
        input.build(&path, options(input.corpus, settings, filters, inverted))?;
        let build_8t_secs = before.elapsed().as_secs_f64();
        let before = Instant::now();
        let table = Table::open(&path, None)?;
        let open_ms = elapsed(before);
        let mb = 1e6;
        let amax_mb = table.file_bytes() as f64 / mb;
        let flt_mb = table.filter_bytes() as f64 / mb;
        let inv_mb = table.inverted().map_or(0, |index| index.file_bytes()) as f64 / mb;
        out.serialize(FootprintRow {
            corpus: input.corpus.name(),
            config,
            amax_mb,
            flt_mb,
            inv_mb,
            total_mb: amax_mb + flt_mb + inv_mb,
            build_8t_secs,
            open_ms,
        })?;
    }
    out.flush()?;
    Ok(path)
}

fn open_local(path: &Path, filters: bool, pages: Arc<BlockCache>) -> Result<Arc<Table>> {
    let table = if filters {
        Table::open(path, Some(pages))?
    } else {
        Table::open_without_filters(path, Some(pages))?
    };
    Ok(Arc::new(table))
}

struct Anchors {
    point: String,
    time: i64,
}

fn anchors(corpus: Corpus, table: &Table, rows: usize) -> Result<Anchors> {
    for probe in 0..64 {
        let id = (rows / 2 + rows / 128 + probe * (rows / 64).max(1)) % rows;
        if let Some(doc) = table.get_document(&(id as u64).to_be_bytes())?
            && let Some(JsonValue::Str(point)) = doc.field(point_field(corpus))
            && let Some(JsonValue::Int64(time)) = doc.field(time_field(corpus))
        {
            return Ok(Anchors {
                point: point.to_string(),
                time: *time,
            });
        }
    }
    Err(format!(
        "Stage 10 {} has no point/range workload anchor",
        corpus.name()
    )
    .into())
}

fn point_where(corpus: Corpus, point: &str) -> String {
    format!(
        "json_get_str(_doc, '$.{}') = '{}'",
        point_field(corpus),
        point.replace('\'', "''")
    )
}

fn window_where(corpus: Corpus, center: i64, width: i64) -> String {
    let low = center.saturating_sub(width / 2);
    let high = low.saturating_add(width - 1);
    format!(
        "json_get_i64(_doc, '$.{}') BETWEEN {low} AND {high}",
        time_field(corpus)
    )
}

fn miss(corpus: Corpus) -> &'static str {
    match corpus {
        Corpus::Bluesky => "did:plc:nonexistentstage10",
        Corpus::Http => "203.0.113.255",
        Corpus::Bgl => "R15-M1-N15-J99-stage10",
    }
}

fn select(projection: &str, predicate: &str) -> String {
    format!("SELECT COUNT(*){projection} FROM events WHERE {predicate}")
}

struct Query {
    id: &'static str,
    statements: Vec<String>,
    remote: bool,
}

fn queries(corpus: Corpus, anchor: &Anchors) -> Vec<Query> {
    let hit = point_where(corpus, &anchor.point);
    let miss = point_where(corpus, miss(corpus));
    let point = |id, agg, remote| Query {
        id,
        remote,
        statements: vec![select(agg, &hit), select(agg, &miss)],
    };
    let one = |id, agg, predicate: &str, remote| Query {
        id,
        remote,
        statements: vec![select(agg, predicate)],
    };
    let avg = ", AVG(LENGTH(json_get_str(_doc, '$.commit.record.text')))";
    match corpus {
        Corpus::Bluesky => vec![
            one(
                "BSKY-LF1",
                "",
                &window_where(corpus, anchor.time, 500),
                true,
            ),
            one(
                "BSKY-LF2",
                avg,
                &window_where(corpus, anchor.time, 5_000),
                false,
            ),
            point("BSKY-LF3", avg, false),
            one("BSKY-LF4", "", &miss, true),
        ],
        Corpus::Http => vec![
            point("HTTP-LF1", ", SUM(json_get_i64(_doc, '$.size'))", false),
            one("HTTP-LF2", "", &miss, false),
        ],
        Corpus::Bgl => vec![
            point(
                "BGL-LF1",
                ", SUM(LENGTH(json_get_str(_doc, '$.message')))",
                true,
            ),
            one(
                "BGL-LF2",
                "",
                &format!(
                    "json_has_token(_doc, '$.message', 'error') AND json_get_i64(_doc, '$.timestamp') >= {BGL_CUTOFF}"
                ),
                false,
            ),
        ],
    }
}

async fn execute(
    session: &SessionContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<(Vec<ScalarValue>, SchemalessScanStats, Option<usize>)> {
    let plan = reset_plan_states(Arc::clone(plan))?;
    let task = session.task_ctx();
    let batches = collect(Arc::clone(&plan), Arc::clone(&task)).await?;
    let scan = find_scan(plan.as_ref()).ok_or("missing SchemalessScanExec")?;
    let stats = scan
        .scan_stats(&task)
        .ok_or("missing Stage 10 scan statistics")?;
    let mut result = None;
    for batch in &batches {
        if batch.num_rows() == 0 {
            continue;
        }
        if batch.num_rows() != 1 || result.is_some() {
            return Err("expected one aggregate row from Stage 10 SQL".into());
        }
        result = Some(
            batch
                .columns()
                .iter()
                .map(|column| ScalarValue::try_from_array(column, 0))
                .collect::<datafusion::common::Result<_>>()?,
        );
    }
    Ok((
        result.ok_or("Stage 10 SQL produced no aggregate row")?,
        stats,
        scan.snapshot_generation(&task),
    ))
}

enum Storage<'a> {
    Local(&'a Path),
    Remote(&'a Arc<MeteredBlobStore>),
}

impl Storage<'_> {
    fn open(&self, filters: bool) -> Result<Arc<Table>> {
        match self {
            Self::Local(path) => open_local(path, filters, cache()),
            Self::Remote(store) => Ok(Arc::new(Table::open_blob(
                Arc::clone(store) as Arc<dyn BlobStore>,
                "run.amax",
                Some(cache()),
                CloudReadOptions {
                    load_leaf_filters: filters,
                    ..Default::default()
                },
            )?)),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Local(_) => "local",
            Self::Remote(store) => store.profile().name(),
        }
    }

    fn reset(&self) {
        if let Self::Remote(store) = self {
            store.reset_stats();
        }
    }

    fn remote_gets(&self) -> u64 {
        match self {
            Self::Local(_) => 0,
            Self::Remote(store) => store.stats().get_calls,
        }
    }
}

struct Prepared {
    session: SessionContext,
    plans: Vec<Arc<dyn ExecutionPlan>>,
}

impl Prepared {
    fn new(
        rt: &Runtime,
        storage: &Storage<'_>,
        filters: bool,
        threads: usize,
        query: &Query,
    ) -> Result<Self> {
        let session = create_schemaless_session(threads, true);
        let table = storage.open(filters)?;
        if table.has_leaf_filters() != filters {
            return Err("Stage 10 SQL ablation did not open the expected .flt state".into());
        }
        session.register_table("events", Arc::new(SchemalessTableProvider::new(table)))?;
        let plans = query
            .statements
            .iter()
            .map(|sql| sql_plan(rt, &session, sql))
            .collect::<Result<_>>()?;
        Ok(Self { session, plans })
    }

    fn run(&self, rt: &Runtime) -> Result<Vec<(Vec<ScalarValue>, SchemalessScanStats)>> {
        rt.block_on(async {
            let mut result = Vec::new();
            for plan in &self.plans {
                let (answer, stats, _) = execute(&self.session, plan).await?;
                result.push((answer, stats));
            }
            Ok(result)
        })
    }
}

#[derive(Serialize)]
struct SqlRow {
    corpus: &'static str,
    query: &'static str,
    threads: usize,
    mode: &'static str,
    storage: &'static str,
    config: &'static str,
    median_ms: f64,
    leaves_total: usize,
    avg_leaves_scanned: f64,
    filter_pruned_leaves: f64,
    remote_gets: u64,
    exact_parity: bool,
}

struct SqlExperiment<'a> {
    corpus: Corpus,
    query: &'a Query,
    samples: usize,
    expected: &'a [Vec<ScalarValue>],
}

impl SqlExperiment<'_> {
    fn measure(
        &self,
        storage: &Storage<'_>,
        rt: &Runtime,
        threads: usize,
        warm: bool,
        filters: bool,
    ) -> Result<SqlRow> {
        let prepare = || Prepared::new(rt, storage, filters, threads, self.query);
        let warmed = warm.then(prepare).transpose()?;
        if let Some(prepared) = &warmed {
            prepared.run(rt)?;
        }
        let (mut scanned, mut pruned, mut total) = (0, 0, 0);
        let mut samples = Vec::new();
        let mut gets = Vec::new();
        for _ in 0..self.samples {
            let cold;
            let prepared = match &warmed {
                Some(prepared) => prepared,
                None => {
                    cold = prepare()?;
                    &cold
                }
            };
            storage.reset();
            let before = Instant::now();
            let actual = prepared.run(rt)?;
            samples.push(elapsed(before));
            gets.push(storage.remote_gets());
            for ((answer, stats), expected) in actual.iter().zip(self.expected) {
                if answer != expected {
                    return Err(format!("Stage 10 SQL parity failed for {} at {} {threads}T, warm={warm}, filters={filters}", self.query.id, storage.name()).into());
                }
                total = stats.leaves_total;
                scanned += stats.leaves_scanned;
                pruned += stats.filter_pruned_leaves;
            }
        }
        gets.sort_unstable();
        let statements = (self.samples * self.expected.len()) as f64;
        Ok(SqlRow {
            corpus: self.corpus.name(),
            query: self.query.id,
            threads,
            mode: if warm { "warm" } else { "cold" },
            storage: storage.name(),
            config: if filters { FILTER_SQL } else { ZONE_SQL },
            median_ms: percentiles(&mut samples)[0],
            leaves_total: total,
            avg_leaves_scanned: scanned as f64 / statements,
            filter_pruned_leaves: pruned as f64 / statements,
            remote_gets: gets[(gets.len() - 1) / 2],
            exact_parity: true,
        })
    }
}

fn settled(
    input: &Input,
    path: &Path,
    run: &Path,
    queries: &[Query],
    settings: Settings,
    out: &mut csv::Writer<File>,
    report: &mut String,
) -> Result<()> {
    let origin = Arc::new(LocalFsBlobStore::new(
        run.join(format!("{}-blob", input.corpus.name())),
    )?);
    origin.put_file("run.amax", path)?;
    origin.put("run.amax.meta", &extract_meta_bundle(path)?)?;
    origin.put_file("run.amax.flt", &filter_sidecar_path(path))?;
    origin.put_file("run.amax.inv", &inverted_sidecar_path(path))?;
    let meter = Arc::new(MeteredBlobStore::new(origin, settings.cloud));
    let local = Storage::Local(path);
    let remote = Storage::Remote(&meter);
    let one = runtime(1)?;
    let eight = runtime(8)?;
    for query in queries {
        let baseline = Prepared::new(&one, &local, false, 1, query)?;
        let expected: Vec<_> = baseline
            .run(&one)?
            .into_iter()
            .map(|(answer, _)| answer)
            .collect();
        if query.statements.len() == 2
            && (!matches!(expected[0][0], ScalarValue::Int64(Some(n)) if n > 0)
                || expected[1][0] != ScalarValue::Int64(Some(0)))
        {
            return Err(format!(
                "Stage 10 {} hit/miss batch did not contain one hit and one miss",
                query.id
            )
            .into());
        }
        for (threads, rt) in [(1, &one), (8, &eight)] {
            for storage in [&local, &remote] {
                if matches!(storage, Storage::Remote(_)) && !query.remote {
                    continue;
                }
                let experiment = SqlExperiment {
                    corpus: input.corpus,
                    query,
                    samples: settings.samples,
                    expected: &expected,
                };
                for warm in [false, true] {
                    for filters in [false, true] {
                        out.serialize(experiment.measure(storage, rt, threads, warm, filters)?)?;
                    }
                }
            }
        }
        let enabled = Prepared::new(&eight, &local, true, 8, query)?;
        // A mixed batch's last statement uses a synthetic identifier.
        let plan = eight.block_on(explain(&enabled.session, query.statements.last().unwrap()))?;
        if !plan.contains("leaf_filters=true") {
            return Err(format!(
                "Stage 10 {} EXPLAIN did not report leaf_filters=true",
                query.id
            )
            .into());
        }
        writeln!(report, "\n### {}\n\n```text\n{plan}\n```", query.id)?;
        out.flush()?;
    }
    Ok(())
}

fn experiments(
    run: &Path,
    inputs: impl IntoIterator<Item = Result<Input>>,
    settings: Settings,
) -> Result<()> {
    let [footprint_csv, sql_csv, live_csv] =
        [FOOTPRINT, SQL, LIVE].map(|name| csv::Writer::from_path(run.join(name)));
    let (mut disk, mut sql, mut live) = (footprint_csv?, sql_csv?, live_csv?);
    let mut summary = String::from(
        "# Stage 10 persistent leaf filters raw report\n\n\
         Footprint builds include NDJSON parsing and eight leaf-encoding workers. Sizes are decimal MB. \
         Bluesky uses all native feed events with unique physical keys, striped across the chronological source to make its time windows orthogonal to leaf order. \
         Log inputs retain archive order and use the Stage 8 JSON projection.\n\n\
         SQL ablations open the same AMAX and inverted sidecar. Cold samples use fresh tables and decoded-page caches with the OS page cache left in place. \
         Warm samples reuse prepared plans and primed caches. Timers exclude table open and SQL planning. \
         Point hit/miss cells time a pair of statements and average leaf counts per statement. \
         Remote GETs are medians per timed sample after table open. Remote S3 Standard models 20 ms per request over local objects. \
         Every aggregate is compared using DataFusion's typed results, including the floating-point bit patterns.\n\n\
         Live readers use prepared 1T SQL plans. Each result is verified against the generation pinned by its scan, using baseline counts and independently applied mutation deltas. \
         The writer flushes every two commits and compacts at two L0 runs.\n",
    );
    let mut plans = String::from("\n## Captured EXPLAIN plans\n");
    for input in inputs {
        let input = input?;
        let path = footprint(&input, run, settings, &mut disk)?;
        let table = Table::open_without_filters(&path, Some(cache()))?;
        let anchor = anchors(input.corpus, &table, input.rows)?;
        drop(table);
        writeln!(
            summary,
            "\n- {} ({} documents) passed all settled SQL parity checks.",
            input.corpus.name(),
            input.rows
        )?;
        settled(
            &input,
            &path,
            run,
            &queries(input.corpus, &anchor),
            settings,
            &mut sql,
            &mut plans,
        )?;
        if input.corpus != Corpus::Http {
            live::measure(
                &input,
                &path,
                run,
                &anchor,
                settings,
                &mut live,
                &mut summary,
            )?;
        }
    }
    for csv in [&mut disk, &mut sql, &mut live] {
        csv.flush()?;
    }
    fs::write(run.join(REPORT), summary + &plans)?;
    Ok(())
}

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let run = work.join(format!(
        "stage10-{}",
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    fs::create_dir(&run)?;
    println!("Stage 10 artifacts: {}", run.display());
    experiments(
        &run,
        [Corpus::Bluesky, Corpus::Http, Corpus::Bgl]
            .into_iter()
            .map(|corpus| Input::prepare(corpus, source, &run)),
        HOST,
    )?;
    fs::create_dir_all("docs")?;
    for name in FILES {
        fs::copy(run.join(name), Path::new("docs").join(name))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_fixture_runs_footprint_sql_remote_and_generation_exact_htap() -> Result<()> {
        struct Scratch(PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let root = Scratch(std::env::temp_dir().join(format!(
            "asterix-stage10-test-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        )));
        fs::create_dir(&root.0)?;
        let rows = 84;
        let inputs = [Corpus::Bluesky, Corpus::Http, Corpus::Bgl].into_iter().map(|corpus| -> Result<Input> {
            let file = root.0.join(format!("{}.ndjson", corpus.name()));
            let mut out = BufWriter::new(File::create(&file)?);
            for i in 0..rows {
                let point = format!("fixture-{}-{i}", corpus.name());
                let doc = match corpus {
                    Corpus::Bluesky => serde_json::json!({
                        "did": point, "time_us": 1_700_000_000_000_000_i64 + (i % 20) as i64 * 80_000,
                        "commit": {"record": {"text": "fixture post"}}
                    }),
                    Corpus::Http => serde_json::json!({
                        "clientip": point, "timestamp": 900_000 + i, "size": i * 12, "request": "GET fixture"
                    }),
                    Corpus::Bgl => serde_json::json!({
                        "node": point, "timestamp": BGL_CUTOFF - 78 + i as i64,
                        "message": if i % 2 == 0 { "disk error" } else { "log info" }
                    }),
                };
                writeln!(out, "{doc}")?;
            }
            out.flush()?;
            Ok(Input { corpus, files: vec![file], rows })
        });
        experiments(
            &root.0,
            inputs,
            Settings {
                leaf_rows: 4,
                samples: 1,
                cloud: CloudProfile::LocalS3,
                duration: Duration::from_secs(1),
                batch: 8,
            },
        )?;
        let read_csv = |name| -> Result<Vec<csv::StringRecord>> {
            Ok(csv::Reader::from_path(root.0.join(name))?
                .records()
                .collect::<csv::Result<_>>()?)
        };
        let footprint = read_csv(FOOTPRINT)?;
        assert_eq!(footprint.len(), 9);
        for layouts in footprint.as_chunks::<3>().0 {
            assert_eq!(layouts[0][2], layouts[2][2]);
            assert_eq!(&layouts[0][3], "0.0");
            assert!(layouts[1][3].parse::<f64>()? > 0.0);
            assert!(layouts[2][4].parse::<f64>()? > 0.0);
        }
        let sql = read_csv(SQL)?;
        assert_eq!(sql.len(), 88);
        assert!(sql.iter().all(|row| &row[11] == "true"));
        assert!(
            sql.iter()
                .any(|row| &row[4] == "LocalS3" && row[10].parse::<u64>().unwrap() > 0)
        );
        let live = read_csv(LIVE)?;
        assert_eq!(live.len(), 4);
        assert!(
            live.iter()
                .all(|row| &row[11] == "true" && row[10].parse::<usize>().unwrap() > 0)
        );
        let report = fs::read_to_string(root.0.join(REPORT))?;
        assert!(report.matches("leaf_filters=true").count() >= 8);
        assert!(!report.contains("fixture-bluesky-"));
        Ok(())
    }
}
