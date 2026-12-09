use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lsm_engine::schemaless::{SnapshotMode, SnapshotStore, Table, TableOptions};

use crate::stage612::{
    mixed::{FLUSH_AT, QUERIES, Workload},
    oracle,
};
use crate::stage614::{bluesky_sql, explain, runtime, settled_bluesky_table};
use crate::stage615::live::{ReaderMode, Sample, Storm, session, storm};
use crate::{Result, cache};

const LIVE_CSV: &str = "stage6.16-mow-live-htap.csv";
const SWEEP_CSV: &str = "stage6.16-mow-update-sweep.csv";
const REPORT: &str = "stage6.16-mow-htap-raw-report.md";

const MOR: &str = "ASTRSC05-15K-BgCompact-MOR";
const MOR_SQL: &str = "ASTRSC05-15K-BgCompact-MOR-DataFusionSQL";
const MOW: &str = "ASTRSC05-15K-BgCompact-MOW";
const MOW_SQL: &str = "ASTRSC05-15K-BgCompact-MOW-DataFusionSQL";
const MOW_PREPARED: &str = "ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared";

const SWEEP: [(usize, Workload); 4] = [
    (
        0,
        Workload {
            updates: 0,
            inserts: 1000,
            deletes: 0,
        },
    ),
    (
        20,
        Workload {
            updates: 200,
            inserts: 750,
            deletes: 50,
        },
    ),
    (50, Workload::STANDARD),
    (
        100,
        Workload {
            updates: 800,
            inserts: 0,
            deletes: 200,
        },
    ),
];

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let scratch = work.join(format!("stage616-{nonce}"));
    fs::create_dir(&scratch)?;
    let table = settled_bluesky_table(source, work, &scratch)?;
    let oracle = oracle::Corpus::load(source)?;
    let sql = bluesky_sql();
    let queries = QUERIES.map(|index| sql[index].1.as_str());
    let plans = plans(&scratch, &table, queries)?;
    let mut showdown = Vec::new();
    let mut output = csv::Writer::from_path(scratch.join(LIVE_CSV))?;
    for (engine, mode, reader) in [
        (MOR, SnapshotMode::Mor, ReaderMode::Native),
        (MOR_SQL, SnapshotMode::Mor, ReaderMode::Sql),
        (MOW, SnapshotMode::Mow, ReaderMode::Native),
        (MOW_SQL, SnapshotMode::Mow, ReaderMode::Sql),
        (MOW_PREPARED, SnapshotMode::Mow, ReaderMode::Prepared),
    ] {
        let root = scratch.join(engine);
        let sample = storm(
            &root,
            &table,
            queries,
            &oracle,
            Storm {
                engine,
                mode,
                reader,
                compact: true,
                duration: Duration::from_secs(10),
                workload: Workload::STANDARD,
            },
        )?;
        assert_eq!(sample.checked_documents, 192);
        output.serialize(&sample)?;
        output.flush()?;
        summarize(&sample);
        showdown.push(sample);
        fs::remove_dir_all(root)?;
    }

    let mut output = csv::Writer::from_path(scratch.join(SWEEP_CSV))?;
    let mut sweep = Vec::new();
    for (ratio, workload) in SWEEP {
        for (engine, reader) in [
            (MOW, ReaderMode::Native),
            (MOW_PREPARED, ReaderMode::Prepared),
        ] {
            let root = scratch.join(format!("{engine}-{ratio}"));
            let sample = storm(
                &root,
                &table,
                queries,
                &oracle,
                Storm {
                    engine,
                    mode: SnapshotMode::Mow,
                    reader,
                    compact: true,
                    duration: Duration::from_secs(5),
                    workload,
                },
            )?;
            // CSV does not flatten nested Serde structs. Use its own serialized
            // sample records and prefix each with the workload for this suite.
            let mut encoded = csv::Writer::from_writer(Vec::new());
            encoded.serialize(&sample)?;
            let bytes = encoded.into_inner()?;
            let mut records = csv::Reader::from_reader(bytes.as_slice());
            if sweep.is_empty() {
                let mut header = csv::StringRecord::from(vec![
                    "update_ratio_pct",
                    "updates",
                    "inserts",
                    "deletes",
                ]);
                header.extend(records.headers()?.iter());
                output.write_record(&header)?;
            }
            let mut record = csv::StringRecord::from(
                [ratio, workload.updates, workload.inserts, workload.deletes]
                    .map(|n| n.to_string())
                    .to_vec(),
            );
            record.extend(
                records
                    .records()
                    .next()
                    .ok_or("missing sweep sample")??
                    .iter(),
            );
            output.write_record(&record)?;
            output.flush()?;
            summarize(&sample);
            sweep.push((ratio, workload, sample));
            fs::remove_dir_all(root)?;
        }
    }
    fs::write(scratch.join(REPORT), report(&showdown, &sweep, &plans)?)?;
    for name in [LIVE_CSV, SWEEP_CSV, REPORT] {
        fs::rename(scratch.join(name), work.join(name))?;
    }
    fs::remove_dir_all(scratch)?;
    Ok(())
}

fn plans(root: &Path, table: &Path, queries: [&str; 4]) -> Result<[String; 2]> {
    let root = root.join("explain");
    fs::create_dir(&root)?;
    let cache = cache();
    let table = Arc::new(Table::open(table, Some(Arc::clone(&cache)))?);
    let store = SnapshotStore::open_with_mode(
        &root,
        table,
        cache,
        TableOptions::default(),
        FLUSH_AT,
        None,
        SnapshotMode::Mow,
    )?;
    let session = session(store.live())?;
    let rt = runtime(1)?;
    let plans = [
        rt.block_on(explain(&session, queries[0]))?,
        rt.block_on(explain(&session, queries[3]))?,
    ];
    for plan in &plans {
        assert!(
            plan.contains("live (MOW)")
                && plan.contains("materialize_doc=false")
                && plan.contains("Dictionary(UInt32, Utf8)"),
            "{plan}"
        );
    }
    assert!(
        plans[1].contains("page_zero_type_summary=true"),
        "{}",
        plans[1]
    );
    store.finish()?;
    fs::remove_dir_all(root)?;
    Ok(plans)
}

fn summarize(sample: &Sample<'_>) {
    println!(
        "{} ({:.0}s): {:.1} QPS, {:.0} ops/s, {} verified reads, {} compactions, {} reopened docs",
        sample.engine,
        sample.duration_s,
        sample.read_qps,
        sample.write_docs_per_s,
        sample.verified_reads,
        sample.compactions,
        sample.final_docs
    );
}

fn host(command: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(command).args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn report(
    showdown: &[Sample<'_>],
    sweep: &[(usize, Workload, Sample<'_>)],
    plans: &[String; 2],
) -> Result<String> {
    let os = host("uname", &["-sr"]).unwrap_or_else(|| std::env::consts::OS.to_owned());
    let arch = std::env::consts::ARCH;
    let cpus = std::thread::available_parallelism()?.get();
    let rust = host("rustc", &["--version"]).unwrap_or_else(|| "Rust release build".into());
    let cpu = host("sysctl", &["-n", "machdep.cpu.brand_string"])
        .map_or(String::new(), |cpu| format!(", {cpu}"));
    let mut out = format!(
        "# Stage 6.16 merge-on-write live HTAP\n\n{os}, {arch}{cpu}, {cpus} logical CPUs available. Built in release mode with {rust}. Storage uses ASTRSC05 with up to 15,000 rows per leaf and a 256 MiB decoded cache. SQL uses Apache DataFusion 56.0 with one execution partition per query.\n\n"
    );
    out.push_str("Each run starts with the same 943,687 live Bluesky documents. Four readers rotate SQ1, SQ3, SQ6, and SQ7 while one writer durably commits 1,000 mutations per batch. The flush threshold is 8,000 mutations and the background compaction trigger is four L0 runs. SQL readers plan every request or reuse a physical plan per query and reader with execution state reset. Throughput counts completions inside the window. Every completed response, including those that crossed the deadline, was checked against the independent replay ledger at its pinned generation.\n\n");
    out.push_str("## 10-second showdown\n\nEach commit contains 500 updates, 375 inserts, and 125 deletes. Latency percentiles are in milliseconds. The Tantivy reference is historical.\n\n");
    out.push_str("| Engine | Reads | QPS | Read p50 / p95 / p99 | Commits in window / total | Mutations/s | Commit p50 / p95 / p99 |\n|---|---:|---:|---:|---:|---:|---:|\n");
    for s in showdown {
        writeln!(
            out,
            "| {} | {} | {:.1} | {:.2} / {:.2} / {:.2} | {} / {} | {:.0} | {:.2} / {:.2} / {:.2} |",
            s.engine,
            s.read_requests,
            s.read_qps,
            s.read_p50_ms,
            s.read_p95_ms,
            s.read_p99_ms,
            s.commits,
            s.all_commits,
            s.write_docs_per_s,
            s.commit_p50_ms,
            s.commit_p95_ms,
            s.commit_p99_ms
        )?;
    }
    out.push_str(
        "| Tantivy-0.27.0-JSON-MultiSeg (historical) | — | 703.4 | — | — | 2,700 | — |\n\n",
    );
    out.push_str("| Engine | Flushes | Compactions | Disk runs peak / final | Confiscated bytes peak / final | Final documents | Checked documents | Verified reads |\n|---|---:|---:|---:|---:|---:|---:|---:|\n");
    for s in showdown {
        writeln!(
            out,
            "| {} | {} | {} | {} / {} | {} / {} | {} | {} | {} |",
            s.engine,
            s.flushes,
            s.compactions,
            s.peak_disk_runs,
            s.final_disk_runs,
            s.peak_confiscated_bytes,
            s.confiscated_after_bytes,
            s.final_docs,
            s.checked_documents,
            s.verified_reads
        )?;
    }
    out.push_str("\nAll final document counts and four SQL answers matched after reopening. The MOW runs also passed the same checks after checkpoint removal and rebuild. The showdown sampled 192 changed primary keys per engine.\n\n");
    out.push_str("| Engine | SQ1 QPS | SQ3 QPS | SQ6 QPS | SQ7 QPS |\n|---|---:|---:|---:|---:|\n");
    for s in showdown {
        writeln!(
            out,
            "| {} | {:.1} | {:.1} | {:.1} | {:.1} |",
            s.engine, s.sq1_qps, s.sq3_qps, s.sq6_qps, s.sq7_qps
        )?;
    }
    out.push_str("\n## Five-second update-ratio sweep\n\n| Update ratio | Updates / inserts / deletes | Reader | QPS | SQ1 / SQ3 / SQ6 / SQ7 QPS | Mutations/s | Verified reads |\n|---:|---:|---|---:|---:|---:|---:|\n");
    for (ratio, w, s) in sweep {
        writeln!(
            out,
            "| {ratio}% | {} / {} / {} | {} | {:.1} | {:.1} / {:.1} / {:.1} / {:.1} | {:.0} | {} |",
            w.updates,
            w.inserts,
            w.deletes,
            s.reader_mode,
            s.read_qps,
            s.sq1_qps,
            s.sq3_qps,
            s.sq6_qps,
            s.sq7_qps,
            s.write_docs_per_s,
            s.verified_reads
        )?;
    }
    out.push_str("\n## Live MOW EXPLAIN\n");
    for (id, plan) in ["SQ1", "SQ7"].into_iter().zip(plans) {
        writeln!(out, "\n### {id}\n\n```text\n{}\n```", plan.trim_end())?;
    }
    writeln!(
        out,
        "\n## Reproduction\n\n```sh\ncargo build --release -p lsm-schemaless-bench\ntarget/release/lsm-schemaless-bench stage616 bench-data/jsonbench-run bench-data/stage6-work\ncp bench-data/stage6-work/{LIVE_CSV} docs/\ncp bench-data/stage6-work/{SWEEP_CSV} docs/\ncp bench-data/stage6-work/{REPORT} docs/\n```"
    )?;
    Ok(out)
}
