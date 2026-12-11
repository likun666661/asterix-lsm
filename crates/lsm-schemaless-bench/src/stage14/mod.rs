mod cloud;
mod endurance;
mod filters;
mod readers;
mod tantivy_io;
mod tenants;
mod workload;

#[cfg(test)]
mod tests;

use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lsm_engine::schemaless::Table;

use crate::Result;
use crate::stage11::engines;
use crate::stage11::workload::{self as unified, Corpus, Field, Key};
use crate::stage614::runtime;

const CLIENTS: usize = 8;
const TENANTS: usize = 16;
const LEAF_ROWS: usize = 15_000;
const FILES: [&str; 5] = [
    "stage14-htap-endurance.csv",
    "stage14-8c-mixed-qps.csv",
    "stage14-multitenant-tight-ram.csv",
    "stage14-multitenant-cloud-s3.csv",
    "stage14-v13-vs-tantivy-raw-report.md",
];

#[derive(Clone, Copy)]
struct Profile {
    quick: bool,
    commits: usize,
    serving: Duration,
    cloud_queries: usize,
}

impl Profile {
    fn new(quick: bool) -> Self {
        Self {
            quick,
            commits: if quick { 9 } else { 80 },
            serving: if quick {
                Duration::from_millis(350)
            } else {
                Duration::from_secs(5)
            },
            cloud_queries: if quick { 40 } else { 400 },
        }
    }

    fn rows(self, corpus: Corpus) -> usize {
        if self.quick { 8_192 } else { corpus.count() }
    }

    fn leaf_rows(self) -> usize {
        if self.quick { 128 } else { LEAF_ROWS }
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(work: &Path) -> Result<Self> {
        let name = format!(
            "stage14-work-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        );
        let root = work.join(name);
        fs::create_dir(&root)?;
        Ok(Self(root))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("Stage 14 scratch cleanup failed: {error}");
        }
    }
}

struct Outputs {
    endurance: csv::Writer<File>,
    serving: csv::Writer<File>,
    local: csv::Writer<File>,
    cloud: csv::Writer<File>,
}

impl Outputs {
    fn open(root: &Path) -> Result<Self> {
        Ok(Self {
            endurance: csv::Writer::from_path(root.join(FILES[0]))?,
            serving: csv::Writer::from_path(root.join(FILES[1]))?,
            local: csv::Writer::from_path(root.join(FILES[2]))?,
            cloud: csv::Writer::from_path(root.join(FILES[3]))?,
        })
    }

    fn flush(&mut self) -> Result<()> {
        for csv in [
            &mut self.endurance,
            &mut self.serving,
            &mut self.local,
            &mut self.cloud,
        ] {
            csv.flush()?;
        }
        Ok(())
    }
}

fn mb(bytes: u64) -> f64 {
    bytes as f64 / 1_000_000.0
}

fn parse(args: &[OsString]) -> Result<(&Path, &Path, Profile)> {
    let mut quick = false;
    let mut paths = Vec::new();
    for arg in args {
        if arg == "--quick" && !quick {
            quick = true;
        } else if arg.to_string_lossy().starts_with('-') {
            return Err("usage: lsm-schemaless-bench stage14 [--quick] SOURCE WORK".into());
        } else {
            paths.push(Path::new(arg));
        }
    }
    let [source, work] = paths.as_slice() else {
        return Err("usage: lsm-schemaless-bench stage14 [--quick] SOURCE WORK".into());
    };
    Ok((source, work, Profile::new(quick)))
}

pub(super) fn run(args: &[OsString]) -> Result<()> {
    let (source, work, profile) = parse(args)?;
    fs::create_dir_all(work)?;
    let scratch = Scratch::new(work)?;
    let mut csv = Outputs::open(&scratch.0)?;
    let rt = runtime(CLIENTS)?;
    let mut workloads = String::new();
    let start = Instant::now();
    for corpus in Corpus::ALL {
        let root = scratch.0.join(corpus.name());
        fs::create_dir(&root)?;
        let rows = profile.rows(corpus);
        println!("stage14 {}: reading {rows} cached documents", corpus.name());
        corpus.prepare_prefix(source, &root, rows)?;
        let base_path = root.join("base.amax");
        engines::build_amax(&root, &base_path, corpus, rows, profile.leaf_rows())?;
        let base = Table::open(&base_path, None)?;
        let mut anchors = unified::anchors(&root, corpus, rows, &base, profile.quick)?;
        if corpus != Corpus::Bluesky {
            unified::visit(&root, corpus, |index, row| {
                if index == rows / 2
                    && let Key::Int(time) = Field::Time.raw(corpus, &row.doc)
                {
                    anchors.low = time;
                }
                Ok(())
            })?;
        }
        let queries = workload::queries(corpus, &anchors);
        writeln!(
            workloads,
            "### {}\n\n{rows} base documents.\n",
            corpus.name()
        )?;
        if let Some(audit) = &anchors.audit {
            writeln!(
                workloads,
                "Bluesky range pruning audit from the initial AMAX table.\n\n`{}`\n",
                serde_json::to_string(audit)?
            )?;
        }
        for (i, query) in queries.iter().enumerate() {
            writeln!(
                workloads,
                "- Q{} (`{}`, {})",
                i + 1,
                query.id,
                query.archetype
            )?;
            for stmt in &query.statements {
                let sql = stmt
                    .sql(corpus)
                    .replace(&anchors.hit, "<base point anchor>");
                writeln!(workloads, "  - `{sql}`")?;
            }
        }
        writeln!(workloads)?;
        drop(base);
        let replay = workload::prepare(&root, corpus, profile, &anchors, &queries)?;
        endurance::run(&root, corpus, profile, &queries, &replay, &rt, &mut csv)?;
        drop(replay);
        tenants::run(&root, corpus, profile, &queries, &rt, &mut csv)?;
        csv.flush()?;
        fs::remove_dir_all(&root)?;
    }
    let report = include_str!("methodology.md")
        .replace(
            "{{PROFILE}}",
            if profile.quick {
                "Quick smoke"
            } else {
                "Full corpus"
            },
        )
        .replace(
            "{{SECONDS}}",
            &format!("{:.1}", start.elapsed().as_secs_f64()),
        )
        .replace("{{WORKLOADS}}", &workloads);
    fs::write(scratch.0.join(FILES[4]), report)?;
    let out = if profile.quick {
        work.join("stage14-quick-results")
    } else {
        PathBuf::from("docs")
    };
    fs::create_dir_all(&out)?;
    for file in FILES {
        let temporary = out.join(format!(".{file}.{}.tmp", std::process::id()));
        fs::copy(scratch.0.join(file), &temporary)?;
        fs::rename(temporary, out.join(file))?;
    }
    println!(
        "stage14: exact parity, durable reopen parity, and zero confiscated bytes verified. Results in {}",
        out.display()
    );
    Ok(())
}
