//! Stage 17: settled, full-corpus comparison. All engines consume one export.
mod compute;
mod engines;
mod workload;

use serde_json::json;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Runtime;

use crate::{
    Result, elapsed,
    stage11::workload::{Corpus, Field},
    stage16::{Options, fixture},
    stage612::{percentiles, workers},
    stage614::runtime,
};
use engines::{Engine, Reader};
use workload::Matrix;

const THREADS: usize = 8;
const CLIENTS: usize = 8;
const FOOTPRINT: &str = "stage17-footprint.csv";
const LATENCY: &str = "stage17-8t-latency.csv";
const QPS: &str = "stage17-8c-qps.csv";
const MANIFEST: &str = "stage17-manifest.json";

impl Matrix {
    fn latency(
        &self,
        reader: &Reader,
        rt: &Runtime,
        engine: Engine,
        mode: &str,
        samples: usize,
        csv: &mut csv::Writer<File>,
    ) -> Result<()> {
        for (i, q) in self.queries.iter().enumerate() {
            let mut times = Vec::with_capacity(samples);
            for round in 0..=samples {
                let start = Instant::now();
                let answer = reader.execute(rt, i)?;
                let ms = elapsed(start);
                q.verify(answer)?;
                if round > 0 {
                    times.push(ms);
                }
            }
            let [_, p95, _] = percentiles(&mut times);
            let median = (times[(samples - 1) / 2] + times[samples / 2]) / 2.;
            csv.serialize((
                self.corpus.name(),
                self.rows,
                q.id,
                q.archetype,
                THREADS,
                mode,
                engine.name(),
                median,
                p95,
                true,
            ))?;
        }
        Ok(())
    }

    fn qps(
        &self,
        reader: &Reader,
        rt: &Runtime,
        engine: Engine,
        seconds: f64,
        csv: &mut csv::Writer<File>,
    ) -> Result<()> {
        for (i, q) in self.queries.iter().enumerate() {
            q.verify(reader.execute(rt, i)?)?;
        }
        let mut times: Vec<_> = workers(
            CLIENTS,
            Duration::from_secs_f64(seconds),
            |client, deadline| {
                let mut i = client % self.queries.len();
                let mut times = vec![];
                loop {
                    let start = Instant::now();
                    if start >= deadline {
                        break;
                    }
                    let answer = reader.execute(rt, i)?;
                    let end = Instant::now();
                    self.queries[i].verify(answer)?;
                    if end <= deadline {
                        times.push((end - start).as_secs_f64() * 1000.);
                    }
                    i = (i + 1) % self.queries.len();
                }
                if times.is_empty() {
                    return Err(format!("client {client} had no completed queries").into());
                }
                Ok(times)
            },
        )?
        .into_iter()
        .flatten()
        .collect();
        let [p50, p95, p99] = percentiles(&mut times);
        csv.serialize((
            self.corpus.name(),
            self.rows,
            CLIENTS,
            seconds,
            engine.name(),
            times.len(),
            times.len() as f64 / seconds,
            p50,
            p95,
            p99,
            true,
        ))?;
        Ok(())
    }
}

pub(super) fn run(args: &[OsString]) -> Result<()> {
    let options = Options::parse(args, "stage17")?;
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let dir = format!("stage17-{stamp}");
    let run = options.work.join(&dir);
    fs::create_dir_all(&run)?;
    let output = |name: &str, header: &str| -> Result<_> {
        let mut csv = csv::Writer::from_path(run.join(name))?;
        csv.write_record(header.split(','))?;
        Ok(csv)
    };
    let mut footprint = output(
        FOOTPRINT,
        "corpus,rows,engine,amax_mb,inv_mb,flt_mb,total_mb,build_8t_s,build_8t_docs_per_s",
    )?;
    let mut latency = output(
        LATENCY,
        "corpus,rows,query,archetype,threads,cache_mode,engine,median_ms,p95_ms,verified",
    )?;
    let mut qps = output(
        QPS,
        "corpus,rows,clients,duration_s,engine,total_queries,qps,p50_ms,p95_ms,p99_ms,verified",
    )?;
    let seconds = if options.fixture { 0.3 } else { 5.0 };
    let leaf_rows = if options.fixture { 18 } else { 15_000 };
    let rt = runtime(THREADS)?;
    let mut corpora = BTreeMap::new();
    for corpus in Corpus::ALL {
        println!("stage17: preparing {}", corpus.name());
        let rows = if options.fixture {
            fixture(&run, corpus, |i, doc| match corpus {
                Corpus::Bluesky => {
                    // Same zone-map prefix, but the hot DID only occurs in
                    // alternating leaves. BlockedBloom must do real pruning.
                    let ids = if (i / leaf_rows) % 2 == 0 {
                        [0, 3, 3, 3, 4, 5]
                    } else {
                        [0, 1, 2, 6, 4, 5]
                    };
                    doc["did"] = json!(format!("did:plc:{}fixture", ids[i % 6]));
                    doc["commit"]["record"] =
                        json!({"text":format!("Café_TOKEN{} token{}!",i/2,i/2)});
                }
                Corpus::Bgl => {
                    let level = if i % 2 == 0 { "INFO" } else { "FATAL" };
                    let event = if i < 2 {
                        "rare".to_owned()
                    } else {
                        (i % 6).to_string()
                    };
                    doc["message"] = json!(format!("{level} event {event}: INFO machine error"));
                }
                Corpus::HttpLogs => (),
            })?
        } else {
            corpus.prepare(&options.source, &run)?;
            corpus.count()
        };
        let matrix = Matrix::prepare(&run, corpus, rows)?;
        for engine in [Engine::Legacy, Engine::Jit, Engine::Tantivy] {
            println!("stage17: {} {} {rows} rows", corpus.name(), engine.name());
            let mut path = run.join(format!("{}-{}", corpus.name(), engine.name()));
            if engine != Engine::Tantivy {
                path.set_extension("amax");
            }
            engine.build(&run, &path, &matrix, leaf_rows, &mut footprint)?;
            for warm in [true, false] {
                if !warm && engine == Engine::Tantivy {
                    continue;
                }
                let reader = engine.open(&path, &matrix, THREADS, warm, &rt)?;
                let mode = if warm { "warm" } else { "cold_decode" };
                matrix.latency(&reader, &rt, engine, mode, options.samples, &mut latency)?;
            }
            // One partition per request; the eight clients share the cache and runtime.
            let reader = engine.open(&path, &matrix, 1, true, &rt)?;
            matrix.qps(&reader, &rt, engine, seconds, &mut qps)?;
        }
        let fields: BTreeMap<_, _> = Field::for_corpus(corpus)
            .iter()
            .map(|f| (f.name(), f.spec(corpus)))
            .collect();
        let mut spec = serde_json::to_value(matrix)?;
        spec["fields"] = json!(fields);
        spec["ndjson"] = json!(format!("{dir}/{}", corpus.ndjson()));
        corpora.insert(corpus.name(), spec);
    }
    for mut csv in [footprint, latency, qps] {
        csv.flush()?;
    }
    let manifest = json!({"version":1, "threads":THREADS, "clients":CLIENTS, "samples":options.samples,
        "fixture":options.fixture, "qps_duration_s":seconds, "exact_parity":true, "corpora":corpora});
    serde_json::to_writer_pretty(File::create(run.join(MANIFEST))?, &manifest)?;
    fs::create_dir_all(&options.out)?;
    for file in [FOOTPRINT, LATENCY, QPS, MANIFEST] {
        fs::copy(run.join(file), options.out.join(file))?;
    }
    fs::copy(run.join(MANIFEST), options.work.join(MANIFEST))?;
    println!(
        "stage17: verified all Rust queries in {}",
        options.out.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stage17_fixture_showdown() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        run(&[
            "--fixture".into(),
            "--samples".into(),
            "2".into(),
            "--work".into(),
            root.into(),
            "--out".into(),
            root.into(),
        ])?;
        let manifest: serde_json::Value =
            serde_json::from_reader(File::open(root.join(MANIFEST))?)?;
        assert_eq!(manifest["samples"], 2);
        for corpus in Corpus::ALL {
            let spec = &manifest["corpora"][corpus.name()];
            assert_eq!(spec["rows"], 162);
            assert!(root.join(spec["ndjson"].as_str().unwrap()).is_file());
            let queries = spec["queries"].as_array().unwrap();
            assert_eq!(queries.len(), 5);
            for q in &queries[..3] {
                let n = q["expected"][0][0].as_u64().unwrap();
                assert!((1..162).contains(&n));
            }
            assert!(queries[3]["expected"].as_array().unwrap().len() > 1);
            assert_eq!(queries[4]["expected"].as_array().unwrap().len(), 1);
        }
        assert_eq!(
            manifest["corpora"]["bgl"]["queries"][2]["expected"],
            json!([[81]])
        );
        for (name, n) in [(FOOTPRINT, 9), (LATENCY, 75), (QPS, 9)] {
            let mut csv = csv::Reader::from_path(root.join(name))?;
            let rows = csv.records().collect::<csv::Result<Vec<_>>>()?;
            assert_eq!(rows.len(), n);
            let mut keys = std::collections::HashSet::new();
            for row in &rows {
                if name != FOOTPRINT {
                    assert_eq!(row.iter().next_back(), Some("true"));
                }
                match name {
                    LATENCY => {
                        assert_eq!(&row[4], "8");
                        assert!(keys.insert((&row[0], &row[2], &row[5], &row[6])));
                    }
                    QPS => {
                        assert_eq!(&row[2], "8");
                        assert!(row[5].parse::<usize>()? >= CLIENTS);
                        assert!(row[6].parse::<f64>()? > 0.);
                    }
                    _ => assert!(row[6].parse::<f64>()? > 0.),
                }
            }
        }
        Ok(())
    }
}
