//! Stage 13 workload orchestration and independent source records.
pub(crate) mod cloud;
mod compaction;

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use lsm_engine::schemaless::{
    Document, JsonValue, LeafFilterSpec, PathStep, PersistentFilterKind, TableOptions, TableWriter,
    VariantTag,
};
use lsm_logbench::corpus::{Dataset, Fields};
use serde_json::{Value, json};

use crate::stage8::Corpus;
use crate::{Result, rows};

const COMPACTION: &str = "stage13-schemaless-compaction.csv";
const MONKEY: &str = "stage13-monkey-flt-cloud.csv";
const LEVELS: &str = "stage13-monkey-flt-levels.csv";
const ELASTIC: &str = "stage13-cloud-elastic-multitenant.csv";
const SLICES: &str = "stage13-cloud-elastic-slices.csv";
const REPORT: &str = "stage13-closure-raw-report.md";

#[derive(Clone, Copy)]
struct Scale {
    quick: bool,
    leaf: usize,
    log_rows: usize,
    sky_rows: usize,
    elastic_queries: usize,
}

impl Scale {
    fn new(quick: bool) -> Self {
        if quick {
            Self {
                quick,
                leaf: 128,
                log_rows: 6_400,
                sky_rows: 3_600,
                elastic_queries: 40,
            }
        } else {
            Self {
                quick,
                leaf: 15_000,
                log_rows: 1_600_000,
                sky_rows: 400_000,
                elastic_queries: 400,
            }
        }
    }
}

struct Record {
    raw: String,
    point: Option<String>,
    time: Option<i64>,
}

impl Record {
    fn doc(&self, key: u64, seq: u64) -> Result<Document> {
        Ok(Document {
            key: key.to_be_bytes().to_vec(),
            seq,
            value: Some(JsonValue::parse(&self.raw)?),
        })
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

fn point_filter(corpus: Corpus, bits_per_key: f64) -> LeafFilterSpec {
    LeafFilterSpec {
        kind: PersistentFilterKind::BlockedBloom,
        value_type: VariantTag::Str,
        path: vec![PathStep::field(point_field(corpus))],
        bits_per_key,
    }
}

fn range_filter(corpus: Corpus, bits_per_key: f64) -> LeafFilterSpec {
    LeafFilterSpec {
        kind: PersistentFilterKind::Snarf,
        value_type: VariantTag::Int64,
        path: vec![PathStep::field(time_field(corpus))],
        bits_per_key,
    }
}

fn options(corpus: Corpus, leaf: usize, sidecars: bool) -> TableOptions {
    TableOptions {
        max_leaf_rows: leaf,
        leaf_filters: if sidecars {
            vec![point_filter(corpus, 8.0), range_filter(corpus, 8.0)]
        } else {
            Vec::new()
        },
        ..corpus.options(sidecars)
    }
}

fn read_records(source: &Path, corpus: Corpus, limit: usize) -> Result<Vec<Record>> {
    let records = if corpus == Corpus::Bluesky {
        rows(source, "native.csv")?
            .take(limit)
            .map(|row| {
                let raw = row?.raw_json;
                let doc: Value = serde_json::from_str(&raw)?;
                Ok(Record {
                    point: doc["did"].as_str().map(str::to_owned),
                    time: doc["time_us"].as_i64(),
                    raw,
                })
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        let directory = source.parent().unwrap_or(Path::new(".")).join("logbench");
        let (mut command, dataset) = if corpus == Corpus::Http {
            let mut command = Command::new("bzcat");
            command.arg(directory.join("documents-181998.json.bz2"));
            (command, Dataset::HttpLogs)
        } else {
            let mut command = Command::new("unzip");
            command
                .arg("-p")
                .arg(directory.join("BGL.zip"))
                .arg("BGL.log");
            (command, Dataset::Bgl)
        };
        let mut child = command.stdout(Stdio::piped()).spawn()?;
        let mut input =
            BufReader::with_capacity(1 << 20, child.stdout.take().ok_or("missing archive pipe")?);
        let result = (|| {
            let mut records = Vec::with_capacity(limit);
            let mut line = String::new();
            while records.len() < limit && input.read_line(&mut line)? != 0 {
                let raw = line.trim_end_matches(['\n', '\r']);
                let row = dataset.parse(raw.as_bytes())?;
                let doc = match row.fields {
                    Fields::Http { .. } => {
                        let mut doc: Value = serde_json::from_str(raw)?;
                        doc["timestamp"] = json!(row.ts);
                        doc
                    }
                    Fields::Bgl { level, component } => json!({
                        "timestamp": row.ts,
                        "label": raw.split_ascii_whitespace().next().unwrap_or_default(),
                        "node": row.address, "level": level, "component": component, "message": row.text,
                    }),
                };
                records.push(Record {
                    raw: serde_json::to_string(&doc)?,
                    time: Some(row.ts),
                    point: Some(row.address),
                });
                line.clear();
            }
            Ok::<_, Box<dyn std::error::Error>>(records)
        })();
        // Prefix-only reads may leave the archive process blocked on stdout.
        drop(input);
        let _ = child.kill();
        child.wait()?;
        result?
    };
    if records.len() != limit {
        return Err(format!(
            "{} cache supplied {} of {limit} rows",
            corpus.name(),
            records.len()
        )
        .into());
    }
    Ok(records)
}

fn build_table(
    path: &Path,
    options: TableOptions,
    first: usize,
    rows: impl ExactSizeIterator<Item = usize>,
    records: &[Record],
) -> Result<()> {
    let capacity = options.max_leaf_rows * 8;
    let mut writer = TableWriter::create_with_options(path, options)?;
    let mut docs = Vec::with_capacity(capacity.min(rows.len()));
    for (id, index) in (first..).zip(rows) {
        docs.push(records[index].doc(id as u64, 1)?);
        if docs.len() == capacity {
            writer.append_parallel(&docs, 8)?;
            docs.clear();
        }
    }
    writer.append_parallel(&docs, 8)?;
    writer.finish()?;
    Ok(())
}

pub(crate) fn sql_string(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

pub(crate) fn missing(corpus: Corpus, id: usize) -> String {
    // Misses share the domain prefix and vary within typical Page Zero bounds.
    match corpus {
        Corpus::Bluesky => format!("did:plc:m{id:023x}"),
        Corpus::Bgl => format!(
            "R{mid:02}-M{side}-N{node}-C:J{j:02}-U{d:02}",
            mid = id % 64,
            side = id % 2,
            node = id / 64 % 16,
            j = id / 1024 % 32,
            d = 32 + id / 32768 % 64
        ),
        Corpus::Http => format!(
            "{}.{}.{}.{}",
            10 + id % 220,
            id / 220 % 256,
            id / 56_320 % 256,
            1 + id % 254
        ),
    }
}

pub(crate) fn random(seed: &mut u64) -> u64 {
    *seed = seed.wrapping_add(0x9e3779b97f4a7c15);
    let mut value = *seed;
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}

pub(crate) struct Zipf(Vec<f64>);

impl Zipf {
    pub(crate) fn new(size: usize, exponent: f64) -> Self {
        let mut total = 0.0;
        Self(
            (1..=size)
                .map(|rank| {
                    total += (rank as f64).powf(-exponent);
                    total
                })
                .collect(),
        )
    }

    pub(crate) fn sample(&self, seed: &mut u64) -> usize {
        let unit = (random(seed) >> 11) as f64 / (1_u64 << 53) as f64;
        let rank = unit * self.0.last().unwrap();
        self.0.partition_point(|&weight| weight <= rank)
    }
}

pub(super) fn run(args: &[OsString]) -> Result<()> {
    let mut quick = false;
    let mut out = None;
    let mut paths = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == "--quick" {
            quick = true;
        } else if arg == "--out-dir" {
            out = Some(PathBuf::from(args.next().ok_or("missing --out-dir path")?));
        } else {
            paths.push(PathBuf::from(arg));
        }
    }
    let [source, work] = paths.as_slice() else {
        return Err("usage: stage13 SOURCE WORK [--quick] [--out-dir DIR]".into());
    };
    let out = out.unwrap_or_else(|| {
        if quick {
            work.clone()
        } else {
            PathBuf::from("docs")
        }
    });
    let protected = [
        source.canonicalize()?,
        source
            .parent()
            .unwrap_or(Path::new("."))
            .join("logbench")
            .canonicalize()?,
    ];
    for path in [work, &out] {
        // Resolve existing ancestors before creating any paths so even a
        // symlink into a dataset or a nonexistent child stays read-only.
        let absolute = std::path::absolute(path)?;
        let mut ancestor = absolute.as_path();
        let mut suffix = Vec::new();
        while !ancestor.exists() {
            suffix.push(ancestor.file_name().ok_or("invalid Stage 13 output path")?);
            ancestor = ancestor.parent().ok_or("invalid Stage 13 output path")?;
        }
        let mut resolved = ancestor.canonicalize()?;
        for component in suffix.into_iter().rev() {
            resolved.push(component);
        }
        if protected.iter().any(|root| resolved.starts_with(root)) {
            return Err("Stage 13 output must be outside both cached dataset directories".into());
        }
    }
    fs::create_dir_all(work)?;
    fs::create_dir_all(&out)?;
    let run = work.join(format!(
        "stage13-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    fs::create_dir(&run)?;
    let start = Instant::now();
    let scale = Scale::new(quick);

    let mut compaction_csv = csv::Writer::from_path(run.join(COMPACTION))?;
    let mut monkey_csv = csv::Writer::from_path(run.join(MONKEY))?;
    let mut levels_csv = csv::Writer::from_path(run.join(LEVELS))?;
    let mut elastic_csv = csv::Writer::from_path(run.join(ELASTIC))?;
    let mut slices_csv = csv::Writer::from_path(run.join(SLICES))?;
    for corpus in [Corpus::Bluesky, Corpus::Http, Corpus::Bgl] {
        let limit = if corpus == Corpus::Bluesky {
            scale.sky_rows
        } else {
            scale.log_rows
        };
        println!("Stage 13 {}: reading {limit} cached rows", corpus.name());
        let records = read_records(source, corpus, limit)?;
        let directory = run.join(corpus.name());
        fs::create_dir(&directory)?;
        if corpus != Corpus::Bgl {
            compaction::run(&directory, corpus, &records, scale, &mut compaction_csv)?;
            compaction_csv.flush()?;
        }
        if corpus != Corpus::Http {
            cloud::monkey(
                &directory,
                corpus,
                &records,
                scale,
                &mut monkey_csv,
                &mut levels_csv,
            )?;
            monkey_csv.flush()?;
            levels_csv.flush()?;
        }
        if corpus != Corpus::Bluesky {
            cloud::elastic(
                &directory,
                corpus,
                &records,
                scale,
                &mut elastic_csv,
                &mut slices_csv,
            )?;
            elastic_csv.flush()?;
            slices_csv.flush()?;
        }
    }
    let secs = start.elapsed().as_secs_f64();
    fs::write(run.join(REPORT), report(scale, secs))?;
    for file in [COMPACTION, MONKEY, LEVELS, ELASTIC, SLICES, REPORT] {
        let pending = out.join(format!(
            ".{}-{file}",
            run.file_name().unwrap().to_string_lossy()
        ));
        let mut destination = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&pending)?;
        destination.write_all(&fs::read(run.join(file))?)?;
        drop(destination);
        fs::rename(pending, out.join(file))?;
    }
    println!(
        "Stage 13 finished in {secs:.1}s. Results: {}",
        out.display()
    );
    Ok(())
}

fn report(scale: Scale, secs: f64) -> String {
    let scale_name = if scale.quick { "quick smoke" } else { "full" };
    format!(
        r#"# Stage 13 closure raw report

The **{scale_name}** run took **{secs:.1} s**. DataFusion 56.0 executed all SQL.

- [Live MOW compaction]({COMPACTION})
- [Uniform, Naive PK-Monkey and Leaf-Probe Monkey cloud and local reads]({MONKEY})
- [Per-tier Monkey allocation]({LEVELS})
- [Cloud multi-tenant ElasticBF]({ELASTIC})
- [ElasticBF heat and slice allocation]({SLICES})

Reproduce the full run with `target/release/lsm-schemaless-bench stage13 bench-data/jsonbench-run bench-data/stage6-work`. Add `--quick` for a smaller run on the same cached sources. The plot script accepts the output directory through `--in-dir`.

The input consists of read-only prefixes of cached Bluesky, HTTP Logs and BGL records. Bluesky stores the event timestamp at `$.time_us`, which is the path used by SNARF and the SQL range predicate. The four live readers check query results against the independent model for the exact generation pinned by each scan. The settled and reopened native snapshots are checked against the complete winning-key model. Write amplification counts AMAX, inverted and leaf-filter bytes and uses logical key and JSON bytes as its denominator.

Cloud scans are backed by a real MeteredBlobStore over local files. AMAX Range-GET counts and returned bytes are measured. Query latency adds 20 ms per GET and 1 ms per decimal MB to observed local SQL execution time. One SQL scan partition is used for these measurements, so GETs are modeled serially within the query. The model executes with zero artificial sleep and excludes table opens, filter preparation, planning and ElasticBF warmup. Local and modeled cloud query passes use no decoded block cache. Operating-system filesystem caches may still be warm. GET prices use the repository's S3 Standard same-region profile.

Point and range results are compared as sorted primary keys against source-derived oracles. False-positive leaves are scanned leaves without a matching row.

Exp 2 uses identical AMAX runs for all three point-filter policies. The full stacks contain a 320,000-row Bluesky or 830,000-row BGL Base and an L2 of 60,000 or 150,000 rows. Base and L2 use up to 15,000 rows per leaf. Both corpora use the same SnapshotStore-sized upper flushes, with three 4,000-row L1 runs and eight 1,000-row L0 runs. Each upper run fits in a single leaf. A seeded shuffle distributes each corpus across its stack. Both Monkey policies weight each tier by its share of distinct keys. Naive PK-Monkey counts one probe per run, and Leaf-Probe Monkey counts one potential probe per leaf. Page Zero pruning still applies during the SQL scans. Each policy uses the same seeded set of 900 distinct point misses at 2–8 bits per distinct key. The 12-bit case extends that set to 6,000 misses to measure rare false positives. In the tier CSV, `monkey_bpk` is Naive PK-Monkey and `leaf_monkey_bpk` is Leaf-Probe Monkey. The Bluesky 500 μs range scan runs as a separate SNARF control at a nominal 8 bits per timestamp key.

Exp 3 queries one of 16 tenants per query using a Zipf distribution with exponent 2.0. The independently seeded warmup and measurement streams use 80% misses and 20% hits, with hit keys sampled uniformly from the selected tenant's distinct keys. ElasticBF retains observed probe heat across the ascending budget sweep. All tenants occupy one tier, where Monkey produces the same allocation as Uniform. `miss_s3_gets_per_query` reports measured GETs per point miss. `fp_s3_gets_per_query` spreads those wasted GETs across all queries. Total GETs and mean cloud latency include both hits and misses.

The point-filter budgets sum distinct keys within each leaf across the relevant runs or tenants. A key present in two leaves consumes space in both. Filter RAM measures payload allocation. Static Blooms use whole 64-byte cache lines and reserve one line for each positive target when the budget can cover those lines. Exp 2 matches the byte budgets with up to 63 bytes of reserved alignment space per policy. Exp 3 caps ElasticBF at the nominal byte budget and matches both static policies to the actual active slice bytes. Each nonempty slice targets 2 bits per distinct key before cache-line rounding. The CSVs report nominal and realized budgets.

Every emitted row with a parity field passed its independent check. Compaction runs also passed reopen parity and returned all confiscated cache bytes.
"#
    )
}
