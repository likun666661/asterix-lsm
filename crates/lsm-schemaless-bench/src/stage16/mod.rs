mod arena;
pub(crate) mod e2e;

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::Result;
use crate::stage11::{
    engines::AmaxBuilder,
    workload::{self, Corpus, Field, InputRow},
};
use lsm_engine::schemaless::{Table, TableOptions, ValueEncoding};
use lsm_table::SchemalessTableProvider;
use serde_json::json;

const ARENA: &str = "stage16-codec-arena.csv";
const E2E: &str = "stage16-e2e-astrsc06.csv";

pub(crate) struct Options {
    pub(crate) source: PathBuf,
    pub(crate) work: PathBuf,
    pub(crate) out: PathBuf,
    pub(crate) fixture: bool,
    pub(crate) samples: usize,
}
impl Options {
    pub(crate) fn parse(args: &[OsString], stage: &str) -> Result<Self> {
        let mut args = args.iter();
        let (mut source, mut work, mut out, mut samples) = (None, None, None, None);
        let mut fixture = false;
        while let Some(arg) = args.next() {
            let mut value = || {
                args.next()
                    .filter(|x| !x.to_string_lossy().starts_with("--"))
                    .ok_or_else(|| format!("missing value for {arg:?}"))
            };
            match arg.to_str() {
                Some("--fixture") if !fixture => fixture = true,
                Some("--source") if source.is_none() => source = Some(PathBuf::from(value()?)),
                Some("--work") if work.is_none() => work = Some(PathBuf::from(value()?)),
                Some("--out") if out.is_none() => out = Some(PathBuf::from(value()?)),
                Some("--samples") if samples.is_none() => {
                    samples = Some(value()?.to_string_lossy().parse::<usize>()?)
                }
                _ => return Err(format!("unknown or repeated {stage} option {arg:?}").into()),
            }
        }
        if samples == Some(0) {
            return Err(format!("{stage} requires a positive sample count").into());
        }
        let mut source = source.unwrap_or_else(|| "bench-data".into());
        if !source.join("live-model.csv").is_file() {
            source.push("jsonbench-run");
        }
        let work =
            work.unwrap_or_else(|| std::env::temp_dir().join(format!("asterix-{stage}-work")));
        let out = out.unwrap_or_else(|| {
            if fixture {
                work.join("fixture/results")
            } else {
                Path::new("docs").join(stage)
            }
        });
        Ok(Self {
            source,
            work,
            out,
            fixture,
            samples: samples.unwrap_or(if fixture { 2 } else { 3 }),
        })
    }
}

pub(crate) fn fixture(
    work: &Path,
    corpus: Corpus,
    adjust: impl Fn(usize, &mut serde_json::Value),
) -> Result<usize> {
    let mut out = BufWriter::new(File::create(work.join(corpus.ndjson()))?);
    let rows = 162;
    for i in 0..rows {
        let n = i as i64;
        let mut doc = match corpus {
            Corpus::Bluesky => json!({
                "time_us": 1_732_207_075_000_000i64 + n * 500_000,
                "did": format!("did:stage16:{:03}", i % 6),
                "commit": {"collection": if i % 3 == 0 { "app.bsky.feed.post" } else { "app.bsky.feed.like" }}
            }),
            Corpus::HttpLogs => json!({
                "timestamp": 894_221_900 + n * 1200,
                "status": (i % 17 != 0).then_some([0, 200, 304, 403, 501][i % 5]),
                "size": (i % 19 != 0).then_some(n * 19 - 100),
                "clientip": format!("{}.0.2.{}", if i % 3 == 0 { 199 } else { 192 }, i % 3),
                "request": format!("GET /unique/{i}/café.html HTTP/1.1")
            }),
            Corpus::Bgl => json!({
                "timestamp": 1_117_838_570 + n * 80_000,
                "node": format!("node-{}", i % 4),
                "component": if i % 3 == 0 { "KERNEL" } else { "APP" },
                "message": format!("{} event {i}: machine error 0x0639e2e0", if i % 2 == 0 { "INFO" } else { "FATAL" })
            }),
        };
        adjust(i, &mut doc);
        let time = Field::Time.path(corpus);
        if i % 17 == 0 {
            doc[time] = serde_json::Value::Null;
        }
        if i % 23 == 0 {
            doc.as_object_mut().unwrap().remove(time);
        }
        workload::line(
            &mut out,
            &InputRow {
                pk: format!("fixture/{i:04}"),
                doc,
            },
        )?;
    }
    out.flush()?;
    Ok(rows)
}

struct Dataset {
    corpus: Corpus,
    rows: usize,
    providers: [Arc<SchemalessTableProvider>; 2],
    sizes: [f64; 2],
    predicates: Vec<(&'static str, String, i64)>,
}
fn prepare(options: &Options, corpus: Corpus, scores: &mut Vec<arena::Score>) -> Result<Dataset> {
    let work = options
        .work
        .join(if options.fixture { "fixture" } else { "full" })
        .join(corpus.name());
    fs::create_dir_all(&work)?;
    let rows = if options.fixture {
        fixture(&work, corpus, |_, _| {})?
    } else {
        let n = if corpus == Corpus::HttpLogs {
            181998
        } else {
            corpus.count()
        };
        corpus.prepare_prefix(&options.source, &work, n)?;
        n
    };
    let fields: &[Field] = match corpus {
        Corpus::Bluesky => &[Field::Group, Field::Point],
        Corpus::HttpLogs => &[Field::Point, Field::Text],
        Corpus::Bgl => &[Field::Group, Field::Point, Field::Text],
    };
    let mut times = Vec::with_capacity(rows);
    let mut columns = vec![Vec::new(); fields.len()];
    let time = Field::Time.path(corpus);
    workload::visit(&work, corpus, |_, row| {
        if let Some(x) = row.doc[time].as_i64() {
            times.push(x);
        }
        for (field, values) in fields.iter().zip(&mut columns) {
            let value = field
                .path(corpus)
                .split('.')
                .fold(&row.doc, |v, key| &v[key]);
            if let Some(s) = value.as_str() {
                values.push(s.to_owned());
            }
        }
        Ok(())
    })?;
    arena::integers(corpus, time, &times, scores)?;
    drop(times);
    let mut predicates = Vec::new();
    for (&field, values) in fields.iter().zip(columns) {
        let path = field.path(corpus);
        let column = path.rsplit('.').next().unwrap();
        let refs: Vec<_> = values.iter().map(|s| s.as_bytes()).collect();
        arena::strings(corpus, column, &refs, scores)?;
        let (name, operator, value) = match column {
            "request" => continue,
            "message" | "clientip" => {
                let prefix = values
                    .iter()
                    .map(|s| s.chars().take(4).collect::<String>())
                    .find(|s| !s.is_empty() && !s.contains(['%', '_', '\\']))
                    .ok_or("no literal prefix")?;
                (
                    if column == "message" {
                        "message-prefix"
                    } else {
                        "clientip-prefix"
                    },
                    "LIKE",
                    format!("{prefix}%"),
                )
            }
            _ => (
                match column {
                    "did" => "did-eq",
                    "collection" => "collection-eq",
                    "component" => "component-eq",
                    _ => "node-eq",
                },
                "=",
                values[values.len() / 2].clone(),
            ),
        };
        let expected = values
            .iter()
            .filter(|s| {
                if operator == "LIKE" {
                    s.starts_with(value.strip_suffix('%').unwrap())
                } else {
                    *s == &value
                }
            })
            .count() as i64;
        predicates.push((
            name,
            format!(
                "SELECT COUNT(*) FROM events WHERE json_get_str(_doc, '$.{path}') {operator} '{}'",
                value.replace('\'', "''")
            ),
            expected,
        ));
    }
    let build = |mode| {
        let path = work.join(format!("{mode:?}.amax"));
        let mut builder = AmaxBuilder::new(
            &path,
            TableOptions {
                max_leaf_rows: if options.fixture { 9 } else { 15000 },
                value_encoding: mode,
                ..Default::default()
            },
        )?;
        if workload::visit(&work, corpus, |_, row| builder.add(row))? != rows {
            return Err("wrong document count".into());
        }
        builder.finish()?;
        let size = fs::metadata(&path)?.len() as f64 / 1e6;
        // Exercise the on-disk codecs on every execution, with warm OS pages.
        let table = Table::open(path, None)?;
        Ok::<_, Box<dyn std::error::Error>>((
            Arc::new(SchemalessTableProvider::new(Arc::new(table))),
            size,
        ))
    };
    let (legacy, v5) = build(ValueEncoding::Legacy)?;
    let (fast, v6) = build(ValueEncoding::FastLanes)?;
    Ok(Dataset {
        corpus,
        rows,
        providers: [legacy, fast],
        sizes: [v5, v6],
        predicates,
    })
}

pub(super) fn run(args: &[OsString]) -> Result<()> {
    let options = Options::parse(args, "stage16")?;
    let mut scores = vec![];
    let mut measurements = vec![];
    for corpus in Corpus::ALL {
        println!("stage16: preparing {}", corpus.name());
        let dataset = prepare(&options, corpus, &mut scores)?;
        for threads in [1, 8] {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(threads)
                .enable_all()
                .build()?;
            measurements.extend(runtime.block_on(e2e::measure(
                &dataset,
                threads,
                options.samples,
            ))?);
        }
    }
    fs::create_dir_all(&options.out)?;
    let mut a = csv::Writer::from_path(options.out.join(ARENA))?;
    for score in scores {
        a.serialize(score)?;
    }
    a.flush()?;
    let mut b = csv::Writer::from_path(options.out.join(E2E))?;
    for row in measurements {
        b.serialize(row)?;
    }
    b.flush()?;
    println!(
        "stage16: verified both matrices in {}",
        options.out.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stage16_multisample_fixture() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        run(&[
            "--fixture".into(),
            "--samples".into(),
            "2".into(),
            "--work".into(),
            dir.into(),
            "--out".into(),
            dir.into(),
        ])?;
        for (file, header, n) in [
            (
                ARENA,
                "corpus,column,kind,rows,distinct_cnt,contender,raw_mb,compressed_mb,ratio,encode_mb_s,decode_gb_s,random_10k_us,filter_eq_ms,filter_prefix_ms,prefix_prune_pct,verified",
                64,
            ),
            (
                E2E,
                "corpus,rows,query,threads,amax_v5_mb,amax_v6_mb,v5_native_ms,v6_native_ms,v6_jit_ms,v5_scan_ms,v6_scan_ms,scan_speedup,e2e_v6jit_vs_v5native,verified",
                22,
            ),
        ] {
            let mut r = csv::Reader::from_path(dir.join(file))?;
            assert!(r.headers()?.iter().eq(header.split(',')));
            let rows = r.records().collect::<csv::Result<Vec<_>>>()?;
            assert_eq!(rows.len(), n);
            let mut keys = std::collections::HashSet::new();
            for r in &rows {
                assert_eq!(r.iter().next_back(), Some("true"));
                let (key, start, end) = if file == ARENA {
                    ((&r[0], &r[1], &r[5]), 6, 14)
                } else {
                    assert!(matches!(&r[3], "1" | "8"));
                    ((&r[0], &r[2], &r[3]), 4, 13)
                };
                assert!(keys.insert(key));
                for i in start..end {
                    let x = r[i].parse::<f64>()?;
                    assert!(x.is_finite() && x > 0.);
                }
            }
        }
        Ok(())
    }
}
