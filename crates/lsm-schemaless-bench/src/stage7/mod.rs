mod multinode;

use std::fs::{self, File};
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use datafusion::prelude::SessionContext;
use lsm_cloud::{CloudProfile, MeteredBlobStore, S3BlobStore, S3Config};
use lsm_engine::schemaless::{
    BlobStore, CloudReadOptions, CoalesceMode, Leaf, NvmeCachePolicy, NvmeColumnCache, Table,
    extract_meta_bundle,
};
use lsm_logbench::corpus::Dataset;
use lsm_table::{SchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use tokio::runtime::Runtime;

use crate::stage610::{Variant, sparse_columns};
use crate::stage617::oracle::{self, Answers};
use crate::{Result, elapsed, stage613, stage614};

const MIB: usize = 1 << 20;
const MB: f64 = 1e6;
const COLD: &str = "stage7-cloud-cold-start.csv";
const COALESCE: &str = "stage7-s3-megapage-coalescing.csv";
const CACHE: &str = "stage7-nvme-selective-cache.csv";
const NODES: &str = "stage7-disaggregated-multinode.csv";
const REPORT: &str = "stage7-cloud-s3-raw-report.md";
const HOT: [&str; 4] = ["SQ1", "SQ3", "SQ6", "SQ8"];
const PROFILES: [CloudProfile; 3] = [
    CloudProfile::LocalS3,
    CloudProfile::S3ExpressOneZone,
    CloudProfile::S3Standard,
];
const COALESCING: [(&str, CoalesceMode); 4] = [
    ("Disabled", CoalesceMode::Disabled),
    ("Megapage (16K)", CoalesceMode::Megapage),
    (
        "CloudGap (64K)",
        CoalesceMode::CloudGap {
            max_gap_bytes: 64 << 10,
            max_span_bytes: MIB,
        },
    ),
    (
        "CloudGap (256K)",
        CoalesceMode::CloudGap {
            max_gap_bytes: 256 << 10,
            max_span_bytes: MIB,
        },
    ),
];

struct Corpus<'a> {
    name: &'static str,
    path: &'a Path,
    key: String,
    query: &'a str,
    expected: &'a crate::query::Answer,
}

fn session(table: Arc<Table>, threads: usize) -> Result<SessionContext> {
    let context = create_schemaless_session(threads, true);
    context.register_table("events", Arc::new(SchemalessTableProvider::new(table)))?;
    Ok(context)
}

fn sql(queries: &[(&str, String)], id: &str) -> Result<String> {
    queries
        .iter()
        .find(|(name, _)| *name == id)
        .map(|(_, sql)| sql.clone())
        .ok_or_else(|| format!("missing Stage 7 query {id}").into())
}

fn verify(
    label: &str,
    result: &crate::query::Answer,
    expected: &crate::query::Answer,
) -> Result<()> {
    if result != expected {
        return Err(format!(
            "Stage 7 parity failure for {label}: expected {expected:?}, got {result:?}"
        )
        .into());
    }
    Ok(())
}

fn upload(store: &dyn BlobStore, key: &str, path: &Path) -> Result<()> {
    store.put_file(key, path)?;
    verify_upload(store, key, path)
}

// Keep verification on the same S3 object and compare actual bounded reads
// with the source file before any workload enters a measurement window.
fn verify_upload(store: &dyn BlobStore, key: &str, path: &Path) -> Result<()> {
    use std::os::unix::fs::FileExt;
    let file = File::open(path)?;
    let len = file.metadata()?.len();
    if store.head_len(key)? != len {
        return Err(format!("uploaded AMAX length mismatch for {key}").into());
    }
    for offset in [0, len.saturating_sub(16)] {
        let len = len.min(16) as usize;
        let mut expected = vec![0; len];
        file.read_exact_at(&mut expected, offset)?;
        if store.get_range(key, offset, len)? != expected {
            return Err(format!("uploaded AMAX range mismatch for {key}").into());
        }
    }
    store.put(&format!("{key}.meta"), &extract_meta_bundle(path)?)?;
    Ok(())
}

fn open(
    store: Arc<dyn BlobStore>,
    key: &str,
    bundle: bool,
    mode: CoalesceMode,
) -> Result<Arc<Table>> {
    let table = Table::open_blob(
        store,
        key,
        Some(crate::cache()),
        CloudReadOptions {
            use_meta_bundle: bundle,
            coalesce: mode,
            load_inverted: false,
            load_leaf_filters: false,
        },
    )?;
    Ok(Arc::new(table))
}

#[derive(Serialize)]
struct ColdRow {
    corpus: &'static str,
    profile: &'static str,
    mode: &'static str,
    open_ms: f64,
    first_sq7_ms: f64,
    total_ready_and_sq7_ms: f64,
    s3_get_calls: u64,
    s3_get_mb: f64,
    s3_cost_per_1m_usd: f64,
}

fn cold_start(
    run: &Path,
    origin: &Arc<dyn BlobStore>,
    corpora: &[Corpus<'_>],
    runtime: &Runtime,
) -> Result<()> {
    let mut output = csv::Writer::from_path(run.join(COLD))?;
    for corpus in corpora {
        for profile in PROFILES {
            for mode in ["FullDownload", "SerialPageZeroWalk", "LazyMetaSingleGet"] {
                let meter = Arc::new(MeteredBlobStore::new(origin.clone(), profile));
                let start = Instant::now();
                let table = if mode == "FullDownload" {
                    let file = run.join("full-download.amax");
                    fs::write(&file, meter.get(&corpus.key)?)?;
                    Arc::new(Table::open(file, Some(crate::cache()))?)
                } else {
                    open(
                        meter.clone(),
                        &corpus.key,
                        mode == "LazyMetaSingleGet",
                        CoalesceMode::Megapage,
                    )?
                };
                if mode == "LazyMetaSingleGet"
                    && (meter.stats().get_calls != 1 || meter.stats().head_calls != 0)
                {
                    return Err("metadata bundle open did not use exactly one origin GET".into());
                }
                let context = session(table, 8)?;
                let open_ms = elapsed(start);
                let first = Instant::now();
                let result = runtime.block_on(stage614::answer(&context, corpus.query))?;
                let first_sq7_ms = elapsed(first);
                let total_ready_and_sq7_ms = elapsed(start);
                verify(corpus.name, &result, corpus.expected)?;
                let stats = meter.stats();
                output.serialize(ColdRow {
                    corpus: corpus.name,
                    profile: profile.name(),
                    mode,
                    open_ms,
                    first_sq7_ms,
                    total_ready_and_sq7_ms,
                    s3_get_calls: stats.get_calls,
                    s3_get_mb: stats.get_bytes as f64 / MB,
                    s3_cost_per_1m_usd: stats.estimated_usd(profile.rates()) * MB,
                })?;
            }
        }
    }
    Ok(output.flush()?)
}

fn scan_leaves(
    leaves: &[Leaf],
    threads: usize,
    visit: impl Fn(&Leaf) -> lsm_engine::Result<usize> + Sync,
) -> Result<usize> {
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                let (next, visit) = (&next, &visit);
                scope.spawn(move || {
                    let mut rows = 0;
                    while let Some(leaf) = leaves.get(next.fetch_add(1, Relaxed)) {
                        rows += visit(leaf)?;
                    }
                    lsm_engine::Result::Ok(rows)
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| Ok(worker.join().unwrap()?))
            .sum()
    })
}

fn assemble_leaf(leaf: &Leaf) -> lsm_engine::Result<usize> {
    let rows: Vec<_> = (0..leaf.zero.row_count).collect();
    Ok(black_box(leaf.assemble(&rows)?)
        .into_iter()
        .flatten()
        .count())
}

fn project_leaf(leaf: &Leaf, columns: &[Variant]) -> lsm_engine::Result<usize> {
    let ids: Vec<_> = columns
        .iter()
        .filter_map(|(path, kind)| {
            leaf.zero
                .schema
                .variants(path)
                .find_map(|(tag, id)| (tag == *kind).then_some(id))
        })
        .collect();
    Ok(black_box(leaf.read_columns(&ids)?)
        .iter()
        .map(|(id, _)| leaf.zero.columns[*id].present_count)
        .sum())
}

#[derive(Serialize)]
struct CoalesceRow {
    threads: usize,
    workload: &'static str,
    mode: &'static str,
    elapsed_ms: f64,
    s3_get_calls: u64,
    s3_get_mb: f64,
    extra_bytes_pct: f64,
    s3_cost_per_1m_usd: f64,
}

fn coalescing(run: &Path, origin: &Arc<dyn BlobStore>, corpus: &Corpus<'_>) -> Result<()> {
    let columns = sparse_columns(&Table::open(corpus.path, None)?);
    let mut output = csv::Writer::from_path(run.join(COALESCE))?;
    let cache_dir = run.join("coalescing-nvme");
    let profile = CloudProfile::S3Standard;
    for threads in [1, 8] {
        for (workload, projection) in [
            ("1-col", Some(1)),
            ("5-col", Some(5)),
            ("10-col", Some(10)),
            ("15-col", Some(15)),
            ("FullAssembly", None),
        ] {
            let mut baseline = None;
            for (mode, coalesce) in COALESCING {
                let meter = Arc::new(MeteredBlobStore::new(origin.clone(), profile));
                let nvme = Arc::new(NvmeColumnCache::new(
                    meter.clone(),
                    &cache_dir,
                    48_000_000,
                    NvmeCachePolicy::All,
                )?);
                let table = open(nvme, &corpus.key, true, coalesce)?;
                meter.reset_stats();
                let start = Instant::now();
                let rows = scan_leaves(table.leaves(), threads, |leaf| match projection {
                    Some(count) => project_leaf(leaf, &columns[..count]),
                    None => assemble_leaf(leaf),
                })?;
                let elapsed_ms = elapsed(start);
                let stats = meter.stats();
                drop(table);
                fs::remove_dir_all(&cache_dir)?;
                let (expected_rows, baseline_bytes) =
                    *baseline.get_or_insert((rows, stats.get_bytes));
                if rows != expected_rows {
                    return Err(
                        format!("{workload} projection cardinality changed in {mode}").into(),
                    );
                }
                output.serialize(CoalesceRow {
                    threads,
                    workload,
                    mode,
                    elapsed_ms,
                    s3_get_calls: stats.get_calls,
                    s3_get_mb: stats.get_bytes as f64 / MB,
                    extra_bytes_pct: (stats.get_bytes as f64 / baseline_bytes as f64 - 1.0) * 100.0,
                    s3_cost_per_1m_usd: stats.estimated_usd(profile.rates()) * MB,
                })?;
            }
        }
    }
    Ok(output.flush()?)
}

#[derive(Serialize)]
struct CacheRow {
    nvme_budget_mb: usize,
    policy: &'static str,
    post_storm_sql_ms: f64,
    s3_get_calls: u64,
    s3_get_mb: f64,
    nvme_hits: u64,
    nvme_misses: u64,
    nvme_hit_rate_pct: f64,
    nvme_evictions: u64,
    nvme_bypassed_mb: f64,
    s3_cost_per_1m_usd: f64,
}

fn hit_rate(hits: u64, misses: u64) -> f64 {
    if hits + misses == 0 {
        0.0
    } else {
        100.0 * hits as f64 / (hits + misses) as f64
    }
}

fn cache_storm(
    run: &Path,
    origin: &Arc<dyn BlobStore>,
    corpus: &Corpus<'_>,
    queries: &[(&str, String)],
    expected: &Answers,
    runtime: &Runtime,
) -> Result<()> {
    let mut output = csv::Writer::from_path(run.join(CACHE))?;
    let profile = CloudProfile::S3Standard;
    for budget in [0, 16, 48, 96, 256] {
        for (policy, name) in [
            (NvmeCachePolicy::All, "All"),
            (
                NvmeCachePolicy::Selective {
                    max_admit_bytes: 256 << 10,
                },
                "Selective",
            ),
        ] {
            let meter = Arc::new(MeteredBlobStore::new(origin.clone(), profile));
            let nvme = Arc::new(NvmeColumnCache::new(
                meter.clone(),
                run.join(format!("nvme-{budget}-{name}")),
                budget * MB as usize,
                policy,
            )?);
            let table = open(nvme.clone(), &corpus.key, true, CoalesceMode::Megapage)?;
            let context = session(table.clone(), 8)?;
            let hot_suite = || -> Result<()> {
                runtime.block_on(async {
                    for id in HOT {
                        let answer = stage614::answer(&context, &sql(queries, id)?).await?;
                        verify(id, &answer, &expected[id])?;
                    }
                    Ok(())
                })
            };
            hot_suite()?;
            nvme.reset_stats();
            let storm = table
                .leaves()
                .get(..16)
                .ok_or("Bluesky input has fewer than 16 leaves")?;
            scan_leaves(storm, 8, assemble_leaf)?;
            let storm_stats = nvme.stats();
            table.clear_cache();
            nvme.reset_stats();
            meter.reset_stats();
            let start = Instant::now();
            hot_suite()?;
            let post_storm_sql_ms = elapsed(start);
            let stats = meter.stats();
            let cache = nvme.stats();
            output.serialize(CacheRow {
                nvme_budget_mb: budget,
                policy: name,
                post_storm_sql_ms,
                s3_get_calls: stats.get_calls,
                s3_get_mb: stats.get_bytes as f64 / MB,
                nvme_hits: cache.nvme_hits,
                nvme_misses: cache.nvme_misses,
                nvme_hit_rate_pct: hit_rate(cache.nvme_hits, cache.nvme_misses),
                nvme_evictions: storm_stats.nvme_evictions + cache.nvme_evictions,
                nvme_bypassed_mb: (storm_stats.nvme_bypassed_bytes + cache.nvme_bypassed_bytes)
                    as f64
                    / MB,
                s3_cost_per_1m_usd: stats.estimated_usd(profile.rates()) * MB / HOT.len() as f64,
            })?;
        }
    }
    Ok(output.flush()?)
}

fn report(run: &Path, config: &S3Config, corpora: &[Corpus<'_>]) -> Result<()> {
    use std::fmt::Write;
    let mut report = format!(
        "# Stage 7 S3 and NVMe raw results\n\n        RustFS S3 endpoint `{}`, bucket `{}`. The adapter uploaded each corpus with path-style SigV4 multipart and verified HEAD lengths and prefix/suffix Range GETs against the settled local files. Every timed bundle open used one GET and zero HEADs. The ignored integration test separately exercises multipart boundary reads and live manifest refresh.\n\n",
        config.endpoint, config.bucket
    );
    for corpus in corpora {
        let table = Table::open(corpus.path, None)?;
        writeln!(
            report,
            "- {}: {} live rows, {} leaves, {:.2} MB of AMAX",
            corpus.name,
            table
                .leaves()
                .iter()
                .map(|leaf| leaf.zero.live_rows)
                .sum::<usize>(),
            table.leaves().len(),
            table.file_bytes() as f64 / MB
        )?;
    }
    report.push_str("\nThe first-query column uses SQ7 for Bluesky and BQ1 (severity counts) for BGL. Bytes and bandwidth use decimal MB. Costs are modeled per million repetitions, using the specified pricing for same-region access (zero transfer USD). The NVMe SQL cost is per million queries, averaged across the four-query suite. Exp 2 measures cold column data reads after the metadata open, with a fresh 48 MB All-policy NVMe cache for each case. Exp 3 reports post-storm SQL and origin traffic, with evictions and bypass bytes over the storm and replay combined. Exp 4 includes manifest reads during live refresh and verifies every response against its writer generation.\n");
    for (section, file) in [
        ("Cold start", COLD),
        ("Coalescing", COALESCE),
        ("Selective NVMe", CACHE),
        ("Disaggregated DataFusion readers", NODES),
    ] {
        writeln!(report, "\n## {section}\n\n[{file}]({file})\n")?;
        let mut csv = csv::Reader::from_path(run.join(file))?;
        let header = csv.headers()?.clone();
        writeln!(
            report,
            "| {} |",
            header.iter().collect::<Vec<_>>().join(" | ")
        )?;
        writeln!(report, "|{}|", vec![" --- "; header.len()].join("|"))?;
        for row in csv.records() {
            writeln!(
                report,
                "| {} |",
                row?.iter().collect::<Vec<_>>().join(" | ")
            )?;
        }
    }
    report.push_str("\n## Reproduce\n\n```sh\ncargo build --offline --locked --release -p lsm-schemaless-bench\ncargo test --offline --locked -p lsm-cloud --test s3_live -- --ignored\ntarget/release/lsm-schemaless-bench stage7 bench-data/jsonbench-run bench-data/stage6-work\n```\n");
    fs::write(run.join(REPORT), report)?;
    Ok(())
}

fn writable_work(source: &Path, work: &Path) -> Result<PathBuf> {
    let source = source.canonicalize()?;
    let logs = source
        .parent()
        .ok_or("source corpus must have a parent directory")?
        .join("logbench");
    let logs = logs.canonicalize().unwrap_or(logs);
    let work = std::path::absolute(work)?;
    let existing = work.ancestors().find(|path| path.exists()).unwrap();
    let mut target = existing.canonicalize()?;
    for part in work.strip_prefix(existing)?.components() {
        match part {
            std::path::Component::ParentDir => {
                target.pop();
            }
            std::path::Component::Normal(name) => target.push(name),
            _ => {}
        }
        if target.exists() {
            target = target.canonicalize()?;
        }
    }
    if target.starts_with(&source)
        || target.starts_with(&logs)
        || target.components().any(|part| {
            let name = part.as_os_str().to_string_lossy();
            name.starts_with("stage612-") || name.starts_with("stage613-")
        })
    {
        return Err("Stage 7 work directory overlaps settled benchmark data".into());
    }
    fs::create_dir_all(&target)?;
    Ok(target)
}

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let work = writable_work(source, work)?;
    let unique = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let prefix = format!("stage7-{}-{unique}", std::process::id());
    let run = work.join(&prefix);
    fs::create_dir(&run)?;

    let config = S3Config::from_env();
    let origin: Arc<dyn BlobStore> = Arc::new(S3BlobStore::new(&config)?);
    let runtime = stage614::runtime(8)?;
    let bluesky_path = stage614::settled_bluesky_table(source, &work, &run)?;
    let bgl_name = Path::new("bgl/ASTRSC05-15K");
    let bgl_path = if let Some(settled) = stage614::settled(&work, "stage613", bgl_name)? {
        settled.join(bgl_name)
    } else {
        let bgl = run.join("bgl.amax");
        let logs = source
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("logbench");
        stage613::build_sql_input(Dataset::Bgl, &logs, &run, &bgl)?;
        bgl
    };

    let (replay, _) = oracle::bluesky(source, 16)?;
    let mut queries = stage614::bluesky_sql();
    queries.push((
        "RQ1",
        crate::stage615::relational::Layout::Amax.queries()[0].clone(),
    ));
    let sq7 = sql(&queries, "SQ7")?;
    let bq1 = sql(&stage614::log_sql(Dataset::Bgl), "BQ1")?;
    let bgl_local = session(Arc::new(Table::open(&bgl_path, Some(crate::cache()))?), 8)?;
    let bgl_expected = runtime.block_on(stage614::answer(&bgl_local, &bq1))?;
    let corpora = [
        Corpus {
            name: "Bluesky 1M",
            path: &bluesky_path,
            key: format!("{prefix}/bluesky.amax"),
            query: &sq7,
            expected: &replay.generations[0]["SQ7"],
        },
        Corpus {
            name: "BGL 4.75M",
            path: &bgl_path,
            key: format!("{prefix}/bgl.amax"),
            query: &bq1,
            expected: &bgl_expected,
        },
    ];
    for corpus in &corpora {
        upload(origin.as_ref(), &corpus.key, corpus.path)?;
    }

    println!("Stage 7 Exp 1 cold start");
    cold_start(&run, &origin, &corpora, &runtime)?;
    println!("Stage 7 Exp 2 coalescing");
    coalescing(&run, &origin, &corpora[0])?;
    println!("Stage 7 Exp 3 selective NVMe");
    cache_storm(
        &run,
        &origin,
        &corpora[0],
        &queries,
        &replay.generations[0],
        &runtime,
    )?;
    println!("Stage 7 Exp 4 disaggregated readers");
    multinode::run(&run, origin, &prefix, &bluesky_path, &queries, &replay)?;
    report(&run, &config, &corpora)?;
    fs::create_dir_all("docs")?;
    for name in [COLD, COALESCE, CACHE, NODES, REPORT] {
        fs::copy(run.join(name), Path::new("docs").join(name))?;
    }
    println!("Stage 7 verified results exported to docs/");
    Ok(())
}
