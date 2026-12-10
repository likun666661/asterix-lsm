mod live;
pub(super) mod oracle;
mod serving;

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lsm_logbench::corpus::Dataset;
use serde::Serialize;

use crate::{Result, stage614, stage615::relational::Layout};

use self::live::Engine;
use self::oracle::Replay;

const LIVE: &str = "stage6.17-live-htap-scaling.csv";
const RELATIONAL: &str = "stage6.17-relational-concurrent-qps.csv";
const LOGS: &str = "stage6.17-multicorpus-live-htap.csv";
const TANTIVY: &str = "Tantivy-0.27.0-JSON-MultiSeg";
const A1: &[&str] = &["SQ1", "SQ3", "SQ6", "SQ7", "SQ8"];
const A2: &[&str] = &["SQ1", "SQ3", "SQ6", "SQ7", "SQ8", "RQ1"];
const HTTP: &[&str] = &["HQ1", "HQ3", "HQ4"];
const BGL: &[&str] = &["BQ1", "BQ3", "BQ4"];
const CLIENTS: [usize; 3] = [1, 4, 8];

struct Corpus {
    name: &'static str,
    amax: PathBuf,
    tantivy: PathBuf,
    documents: usize,
}

#[derive(Clone, Copy, Serialize)]
struct Case {
    name: &'static str,
    corpus: &'static str,
    readers: usize,
    duration_s: u64,
    queries: &'static [&'static str],
}

impl Case {
    fn duration(self) -> Duration {
        Duration::from_secs(self.duration_s)
    }
}

const CASES: [Case; 5] = [
    Case {
        name: "A1",
        corpus: "bluesky",
        readers: 4,
        duration_s: 10,
        queries: A1,
    },
    Case {
        name: "A1",
        corpus: "bluesky",
        readers: 8,
        duration_s: 10,
        queries: A1,
    },
    Case {
        name: "A2",
        corpus: "bluesky",
        readers: 4,
        duration_s: 10,
        queries: A2,
    },
    Case {
        name: "C",
        corpus: "http_logs",
        readers: 4,
        duration_s: 5,
        queries: HTTP,
    },
    Case {
        name: "C",
        corpus: "bgl",
        readers: 4,
        duration_s: 5,
        queries: BGL,
    },
];

fn statements(corpus: &str) -> Vec<(&'static str, String)> {
    match corpus {
        "bluesky" => {
            let mut sql = stage614::bluesky_sql();
            sql.push(("RQ1", Layout::Amax.queries()[0].clone()));
            sql
        }
        "http_logs" => stage614::log_sql(Dataset::HttpLogs),
        "bgl" => stage614::log_sql(Dataset::Bgl),
        _ => unreachable!(),
    }
}

fn write_json(path: &Path, data: &impl Serialize) -> Result<()> {
    let mut writer = BufWriter::new(File::create(path)?);
    serde_json::to_writer(&mut writer, data)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

fn export_replay(run: &Path, corpus: &Corpus, replay: &Replay) -> Result<()> {
    assert_eq!(replay.base_docs, corpus.documents);
    let mut writer = BufWriter::new(File::create(
        run.join(format!("{}-commits.jsonl", corpus.name)),
    )?);
    for batch in &replay.batches {
        serde_json::to_writer(&mut writer, batch)?;
        writer.write_all(b"\n")?;
    }
    writer.flush()?;
    write_json(
        &run.join(format!("{}-expected.json", corpus.name)),
        &serde_json::json!({
            "base_docs": replay.base_docs,
            "growth": replay.growth,
            "generations": replay.generations,
        }),
    )
}

fn live_csv(path: &Path, first: &str) -> Result<csv::Writer<File>> {
    let mut output = csv::WriterBuilder::new()
        .has_headers(false)
        .from_path(path)?;
    output.write_record(std::iter::once(first).chain([
        "readers",
        "engine",
        "reader_mode",
        "duration_s",
        "read_requests",
        "read_qps",
        "read_p50_ms",
        "read_p95_ms",
        "read_p99_ms",
        "commits",
        "write_docs_per_s",
        "commit_p50_ms",
        "commit_p95_ms",
        "commit_p99_ms",
        "final_docs",
        "verified_reads",
        "confiscated_after_bytes",
    ]))?;
    Ok(output)
}

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let id = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let name = format!("stage617-{id}");
    let run = work.join(&name);
    fs::create_dir(&run)?;
    println!("stage617 results directory: {}", run.display());
    let settled_a = stage614::latest(work, "stage612")?.ok_or("missing stage612-latest")?;
    let settled_c = stage614::latest(work, "stage613")?.ok_or("missing stage613-latest")?;
    let logs = [Dataset::HttpLogs, Dataset::Bgl];
    let [http, bgl] = logs.map(|dataset| {
        let dir = settled_c.join(dataset.name());
        Corpus {
            name: dataset.name(),
            amax: dir.join("ASTRSC05-15K"),
            tantivy: dir.join(TANTIVY),
            documents: dataset.rows(),
        }
    });
    let corpora = [
        Corpus {
            name: "bluesky",
            amax: settled_a.join("ASTRSC05-15K-8t"),
            tantivy: settled_a.join(format!("{TANTIVY}-8t")),
            documents: crate::LIVE,
        },
        http,
        bgl,
    ];
    for corpus in &corpora {
        if !corpus.amax.is_file() || !corpus.tantivy.is_dir() {
            return Err(format!("missing settled inputs for {}", corpus.name).into());
        }
    }
    let mut a = live_csv(&run.join(LIVE), "workload")?;
    let mut c = live_csv(&run.join(LOGS), "corpus")?;
    let mut details = Vec::new();
    for (index, corpus) in corpora.iter().enumerate() {
        let (replay, indexed_subject) = if index == 0 {
            oracle::bluesky(source, oracle::A_BATCHES)?
        } else {
            (
                oracle::logs(
                    logs[index - 1],
                    &settled_c.join(format!("{}.ndjson", corpus.name)),
                )?,
                false,
            )
        };
        export_replay(&run, corpus, &replay)?;
        for case in CASES.into_iter().filter(|case| case.corpus == corpus.name) {
            let engines: &[_] = if case.name == "A2" {
                &[Engine::Prepared]
            } else {
                &[Engine::Native, Engine::Prepared, Engine::Tantivy]
            };
            for &engine in engines {
                let (sample, detail) =
                    live::measure(&run, corpus, case, engine, &replay, indexed_subject).map_err(
                        |error| {
                            format!(
                                "{} {} {} readers {engine:?}: {error}",
                                case.corpus, case.name, case.readers
                            )
                        },
                    )?;
                if case.name == "C" {
                    c.serialize((case.corpus, sample))?;
                    c.flush()?;
                } else {
                    a.serialize((case.name, sample))?;
                    a.flush()?;
                }
                details.push(detail);
            }
        }
    }
    serving::run(&run, &corpora)?;
    write_json(&run.join("cases.json"), &CASES)?;
    write_json(&run.join("rust-live-details.json"), &details)?;
    let pointer = run.join("latest");
    fs::write(&pointer, format!("{name}\n"))?;
    fs::rename(pointer, work.join("stage617-latest"))?;
    println!("stage617 Rust verification complete");
    Ok(())
}
