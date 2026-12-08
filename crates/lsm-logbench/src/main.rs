mod ablation;
mod concurrency;
mod measure;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::BufWriter;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use lsm_logbench::corpus::Dataset;
use lsm_logbench::tokenize;
use lsm_logbench::workload::{Answer, Query, queries};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Corpus {
    rows: usize,
    bulk_rows: usize,
    first_ts: i64,
    last_ts: i64,
    unique_terms: usize,
    postings: u64,
    rare_terms: usize,
    posting_oracle: BTreeMap<String, u64>,
}

#[derive(Serialize)]
struct GroundTruth {
    corpus: Corpus,
    queries: Vec<(Query, Answer)>,
}

fn main() -> Result<()> {
    let argv = std::env::args_os().skip(1).collect::<Vec<_>>();
    match argv.as_slice() {
        [mode, input, work] if mode == "prepare" => prepare(Path::new(input), Path::new(work)),
        [mode, work] if mode == "run" => {
            let work = PathBuf::from(work);
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()?
                .block_on(async { tokio::spawn(async move { measure::run(&work).await }).await? })
        }
        [mode, work] if mode == "concurrency" => {
            concurrency::run(Path::new(work), Path::new("docs"), [true; 3])
        }
        [mode, work, output] if mode == "concurrency" => {
            concurrency::run(Path::new(work), Path::new(output), [true; 3])
        }
        [mode, work, output, flag, suites] if mode == "concurrency" && flag == "--suites" => {
            let mut selected = [false; 3];
            for suite in suites.to_string_lossy().split(',') {
                let index = match suite {
                    "a" => 0,
                    "b" => 1,
                    "c" => 2,
                    _ => bail!("unknown concurrency suite {suite:?}; expected a, b, or c"),
                };
                selected[index] = true;
            }
            concurrency::run(Path::new(work), Path::new(output), selected)
        }
        _ => bail!(
            "usage: lsm-logbench prepare INPUT WORK | lsm-logbench run WORK | lsm-logbench concurrency WORK [OUTPUT [--suites a,b,c]]"
        ),
    }
}

fn prepare(input: &Path, work: &Path) -> Result<()> {
    fs::create_dir(work)?;
    for dataset in Dataset::ALL {
        let catalog = queries(dataset);
        let mut answers = vec![Answer::default(); catalog.len()];
        let interesting = catalog
            .iter()
            .flat_map(|query| query.terms.iter().copied())
            .collect::<HashSet<_>>();
        let mut frequencies: HashMap<String, (u64, usize)> = HashMap::new();
        let mut writer = csv::Writer::from_path(work.join(format!("{}.csv", dataset.name())))?;
        writer.write_record(dataset.columns())?;
        dataset.read(input, |id, row| {
            let mut candidates = Vec::new();
            tokenize(row.text.as_bytes(), &mut |token| {
                if let Some(&term) = interesting.get(token) {
                    candidates.push(term);
                }
                if let Some((df, last_seen)) = frequencies.get_mut(token) {
                    if *last_seen != id {
                        *df += 1;
                        *last_seen = id;
                    }
                } else {
                    frequencies.insert(token.to_owned(), (1, id));
                }
            });
            for (&query, answer) in catalog.iter().zip(&mut answers) {
                query.reference(&row, &candidates, answer);
            }
            row.write_csv(&mut writer)?;
            Ok(())
        })?;
        writer.flush()?;
        let (first_ts, last_ts) = dataset.bounds();
        let corpus = Corpus {
            rows: dataset.rows(),
            bulk_rows: dataset.bulk_rows(),
            first_ts,
            last_ts,
            unique_terms: frequencies.len(),
            postings: frequencies.values().map(|&(df, _)| df).sum(),
            rare_terms: frequencies.values().filter(|&&(df, _)| df <= 2).count(),
            posting_oracle: interesting
                .into_iter()
                .map(|term| {
                    (
                        term.to_owned(),
                        frequencies.get(term).map_or(0, |entry| entry.0),
                    )
                })
                .collect(),
        };
        let spec = match dataset {
            Dataset::Bgl => (427_568, 29_414_997),
            Dataset::HttpLogs => (2_929, 17_939_951),
        };
        if (corpus.unique_terms, corpus.postings) != spec {
            eprintln!(
                "{} corpus dictionary/postings actual {:?}, spec {spec:?}",
                dataset.name(),
                (corpus.unique_terms, corpus.postings)
            );
        }
        for (&query, answer) in catalog.iter().zip(&answers) {
            if answer.total.rows != query.spec_rows {
                eprintln!(
                    "{} actual {}, spec {}",
                    query.id, answer.total.rows, query.spec_rows
                );
            }
        }
        eprintln!(
            "{} parsed {} rows, {} unique terms, {} postings",
            dataset.name(),
            corpus.rows,
            corpus.unique_terms,
            corpus.postings
        );
        let truth = GroundTruth {
            corpus,
            queries: catalog.iter().copied().zip(answers).collect(),
        };
        serde_json::to_writer_pretty(
            BufWriter::new(File::create(
                work.join(format!("{}-truth.json", dataset.name())),
            )?),
            &truth,
        )?;
    }
    Ok(())
}

fn load_truth(work: &Path, dataset: Dataset) -> Result<(Corpus, BTreeMap<String, Answer>)> {
    #[derive(Deserialize)]
    struct Identity {
        id: String,
    }
    #[derive(Deserialize)]
    struct Manifest {
        corpus: Corpus,
        queries: Vec<(Identity, Answer)>,
    }
    let manifest: Manifest = serde_json::from_reader(File::open(
        work.join(format!("{}-truth.json", dataset.name())),
    )?)?;
    let answers: BTreeMap<_, _> = manifest
        .queries
        .into_iter()
        .map(|(identity, answer)| (identity.id, answer))
        .collect();
    ensure!(
        manifest.corpus.rows == dataset.rows(),
        "reference corpus size mismatch"
    );
    for query in queries(dataset) {
        answers
            .get(query.id)
            .with_context(|| format!("missing reference for {}", query.id))?;
    }
    Ok((manifest.corpus, answers))
}
