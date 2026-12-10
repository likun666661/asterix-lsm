//! Stage 9 modern filter experiments. Full-sized runs belong on the host.

mod leaves;
mod multirun;
mod static_filters;
mod workload;

use std::fmt::Write as _;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use lsm_engine::schemaless::Table;

use self::workload::{Generator, correlated_keys, uniform_keys};
use crate::Result;

const PARETO: &str = "stage9-filter-pareto.csv";
const TEMPORAL: &str = "stage9-aeris-temporal-skew.csv";
const MULTIRUN: &str = "stage9-grf-lsm-multirun.csv";
const LEAVES: &str = "stage9-astrsc05-leaf-pruning.csv";
const REPORT: &str = "stage9-modern-filters-raw-report.md";

#[derive(Clone, Copy)]
struct Scale {
    keys: usize,
    negatives: usize,
    training: usize,
    stream: usize,
    leaf_queries: usize,
}

const HOST: Scale = Scale {
    keys: 1_000_000,
    negatives: 100_000,
    training: 2_048,
    stream: 500_000,
    leaf_queries: 1_024,
};

fn locate_tables(source: &Path, work: &Path) -> Result<[PathBuf; 2]> {
    let sibling = source
        .parent()
        .unwrap_or(Path::new("."))
        .join("stage6-work");
    for root in [work, source, &sibling] {
        let mut candidates = vec![root.to_owned()];
        if root.is_dir() {
            let mut runs: Vec<_> = fs::read_dir(root)?
                .collect::<std::io::Result<Vec<_>>>()?
                .into_iter()
                .filter(|entry| entry.file_name().to_string_lossy().starts_with("stage8-"))
                .map(|entry| entry.path())
                .collect();
            runs.sort_unstable_by(|a, b| b.cmp(a));
            candidates.extend(runs);
        }
        for run in candidates {
            let tables = ["bluesky", "bgl"].map(|name| run.join(name).join("ASTRSC05-15K"));
            if tables.iter().all(|table| table.is_file()) {
                return Ok(tables);
            }
        }
    }
    Err("settled ASTRSC05-15K tables for bluesky and bgl were not found under WORK or the Stage 8 runs".into())
}

fn open(path: &Path) -> Result<Table> {
    let mut magic = [0; 8];
    fs::File::open(path)?.read_exact(&mut magic)?;
    if &magic != b"ASTRSC05" {
        return Err(format!("expected an ASTRSC05 table at {}", path.display()).into());
    }
    // End-to-end pruning measures column reads with the OS page cache and
    // without a retained in-process page cache.
    Ok(Table::open_without_inverted(path, None)?)
}

pub(super) fn run(source: &Path, work: &Path) -> Result<()> {
    let [bluesky_path, bgl_path] = locate_tables(source, work)?;
    let bluesky = open(&bluesky_path)?;
    let bgl = open(&bgl_path)?;
    let expected_bgl = lsm_logbench::corpus::Dataset::Bgl.rows();
    for (table, path, rows, leaves) in [
        (&bluesky, &bluesky_path, crate::LIVE, 63),
        (&bgl, &bgl_path, expected_bgl, 317),
    ] {
        let actual: usize = table.leaves().iter().map(|leaf| leaf.zero.row_count).sum();
        if actual != rows || table.leaves().len() != leaves {
            return Err(format!(
                "{} has {actual} rows in {} leaves, expected {rows} rows in {leaves} leaves",
                path.display(),
                table.leaves().len()
            )
            .into());
        }
    }
    println!("Stage 9 Bluesky table {}", bluesky_path.display());
    println!("Stage 9 BGL table {}", bgl_path.display());
    let docs = Path::new("docs");
    fs::create_dir_all(docs)?;
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let scratch = docs.join(format!(".stage9-{}-{stamp}", std::process::id()));
    fs::create_dir(&scratch)?;
    let result = experiments(&scratch, &bluesky, &bgl, HOST).and_then(|()| {
        for file in [PARETO, TEMPORAL, MULTIRUN, LEAVES, REPORT] {
            fs::rename(scratch.join(file), docs.join(file))?;
        }
        Ok(())
    });
    fs::remove_dir_all(scratch)?;
    result
}

fn experiments(output: &Path, bluesky: &Table, bgl: &Table, scale: Scale) -> Result<()> {
    let time = leaves::timestamps(bluesky)?;
    let did = leaves::strings(bluesky, "did")?;
    let uniform = uniform_keys(scale.keys, &mut Generator(1122));
    let correlated = correlated_keys(scale.keys);
    let time_keys: Vec<_> = time
        .keys
        .iter()
        .map(|&value| value as u64 ^ (1 << 63))
        .collect();
    let did_keys: Vec<_> = did.keys.iter().map(|key| key.as_bytes().to_vec()).collect();

    println!("Stage 9 experiment 1, filter Pareto sweep");
    let mut pareto = csv::Writer::from_path(output.join(PARETO))?;
    for (dataset, keys, near) in [
        ("uniform_u64", uniform.as_slice(), false),
        ("correlated_u64", correlated.as_slice(), true),
        ("bluesky_time_us", time_keys.as_slice(), false),
    ] {
        static_filters::pareto_numeric(&mut pareto, dataset, keys, near, scale)?;
    }
    static_filters::pareto_strings(&mut pareto, &did_keys, scale)?;
    pareto.flush()?;

    println!("Stage 9 experiment 2, temporal skew");
    let mut temporal = csv::Writer::from_path(output.join(TEMPORAL))?;
    static_filters::temporal(&mut temporal, "uniform_u64", &uniform, scale)?;
    static_filters::temporal(&mut temporal, "bluesky_time_us", &time_keys, scale)?;
    temporal.flush()?;

    println!("Stage 9 experiment 3, global versus per-run filters");
    let mut multirun = csv::Writer::from_path(output.join(MULTIRUN))?;
    multirun::run(&mut multirun, scale)?;
    multirun.flush()?;

    println!("Stage 9 experiment 4, ASTRSC05 leaf pruning");
    let mut pruning = csv::Writer::from_path(output.join(LEAVES))?;
    leaves::numeric(&mut pruning, bluesky, &time, scale.leaf_queries)?;
    leaves::point(
        &mut pruning,
        bluesky,
        "Bluesky-1M",
        "did",
        &did,
        scale.leaf_queries,
    )?;
    let node = leaves::strings(bgl, "node")?;
    leaves::point(
        &mut pruning,
        bgl,
        "BGL-4.75M",
        "node",
        &node,
        scale.leaf_queries,
    )?;
    pruning.flush()?;

    let rows = [PARETO, TEMPORAL, MULTIRUN, LEAVES].map(|file| -> Result<usize> {
        Ok(csv::Reader::from_path(output.join(file))?
            .records()
            .collect::<csv::Result<Vec<_>>>()?
            .len())
    });
    let [pareto_rows, temporal_rows, multirun_rows, leaf_rows] = rows;
    let mut report = format!(
        "# Stage 9 modern filters raw report\n\n\
         | Experiment | CSV | Measurements | Verification |\n\
         | --- | --- | ---: | --- |\n\
         | Filter Pareto sweep | [{PARETO}]({PARETO}) | {} | Zero false negatives |\n\
         | Temporal skew | [{TEMPORAL}]({TEMPORAL}) | {} | Zero false negatives after adaptation |\n\
         | Global and per-run filters | [{MULTIRUN}]({MULTIRUN}) | {} | Zero false negatives in current and pinned GRF snapshots |\n\
         | ASTRSC05 leaf pruning | [{LEAVES}]({LEAVES}) | {} | Exact leaf and row-ordinal parity |\n\n\
         Each synthetic dataset uses {} distinct keys. The settled Bluesky table has {} distinct timestamps and {} distinct DIDs. The BGL table has {} distinct node values.\n\n\
         The Pareto sweep times {} empty probes per series and checks present keys separately. String windows advance in lexical order over the final eight base-32 digits. Proteus trains on a separate sample of {} empty queries.\n\n\
         Temporal-skew series replay {} empty probes from a deterministic query pool. Aeris probe time excludes repairs, and its actual bits per key include the in-memory reverse map and extensions.\n\n\
         The 12-run LSM uses approximate 10× per-run size growth. GRF verification also queries an older shape with an L0 run that has since compacted into L1.\n\n\
         Leaf scans use Page Zero zone maps, real column decoders, and the OS page cache. Each series has {} queries. The timer includes leaf probes, column scans and Aeris repairs.\n",
        pareto_rows?,
        temporal_rows?,
        multirun_rows?,
        leaf_rows?,
        scale.keys,
        time.keys.len(),
        did.keys.len(),
        node.keys.len(),
        scale.negatives,
        scale.training,
        scale.stream,
        scale.leaf_queries,
    );
    observations(output, &mut report)?;
    fs::write(output.join(REPORT), report)?;
    Ok(())
}

fn observations(output: &Path, report: &mut String) -> Result<()> {
    fn sample(
        output: &Path,
        file: &str,
        dimensions: &[(&str, &str)],
        metrics: [&str; 2],
    ) -> Result<[f64; 2]> {
        let mut reader = csv::Reader::from_path(output.join(file))?;
        let headers = reader.headers()?.clone();
        let index = |name: &str| {
            headers
                .iter()
                .position(|field| field == name)
                .ok_or_else(|| format!("{file} is missing {name}"))
        };
        let dimensions = dimensions
            .iter()
            .map(|&(name, value)| Ok((index(name)?, value)))
            .collect::<Result<Vec<_>>>()?;
        let [left, right] = metrics;
        let (left, right) = (index(left)?, index(right)?);
        for row in reader.records() {
            let row = row?;
            if dimensions.iter().all(|&(i, value)| &row[i] == value) {
                return Ok([row[left].parse()?, row[right].parse()?]);
            }
        }
        Err(format!("{file} is missing a selected series for the report").into())
    }

    let [bpk, fpr] = sample(
        output,
        PARETO,
        &[
            ("dataset", "uniform_u64"),
            ("workload", "ShortRange"),
            ("target_bpk", "16"),
            ("filter", "SNARF"),
        ],
        ["actual_bpk", "fpr_pct"],
    )?;
    let [effective_fpr, repairs] = sample(
        output,
        TEMPORAL,
        &[
            ("dataset", "bluesky_time_us"),
            ("workload", "ShortRange"),
            ("skew", "Zipf(1.5)"),
            ("target_bpk", "12"),
            ("filter", "Aeris"),
        ],
        ["effective_fpr_pct", "adaptations"],
    )?;
    let [probes, fp_runs] = sample(
        output,
        MULTIRUN,
        &[
            ("workload", "ShortRange"),
            ("target_bpk", "16"),
            ("engine", "Global-GRF (Shape Encoding)"),
        ],
        ["filter_probes_per_query", "fp_runs_per_query"],
    )?;
    let [scanned, latency] = sample(
        output,
        LEAVES,
        &[
            ("corpus", "Bluesky-1M"),
            ("workload", "time_us_R500"),
            ("skew", "Uniform"),
            ("filter", "SuRF-Real"),
        ],
        ["avg_leaves_scanned", "median_ms"],
    )?;

    writeln!(report, "\n## Selected measurements\n")?;
    writeln!(
        report,
        "- SNARF had {fpr:.4}% FPR at {bpk:.2} actual bits/key on uniform 16-value windows at 16 target bits/key."
    )?;
    writeln!(
        report,
        "- Aeris applied {repairs:.0} repairs and had {effective_fpr:.4}% effective FPR on Bluesky short ranges under Zipf(1.5) at 12 target bits/key."
    )?;
    writeln!(
        report,
        "- GRF averaged {probes:.2} probes and {fp_runs:.4} false-positive runs per short query at 16 target bits/key."
    )?;
    writeln!(
        report,
        "- Adding SuRF-Real to the zone map averaged {scanned:.2} leaf scans with {latency:.4} ms median latency for uniform Bluesky 500 µs windows."
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsm_engine::schemaless::{Document, JsonValue, TableOptions, TableWriter};

    fn fixture(path: &Path, field: &str) -> Result<Table> {
        let options = TableOptions {
            max_leaf_rows: 16,
            ..TableOptions::default()
        };
        let mut writer = TableWriter::create_with_options(path, options)?;
        let rows: Vec<_> = (0..128_u64)
            .map(|i| {
                let timestamp = (i % 16) as i64 * 190_000 + (i / 16) as i64 * 16384 - 2_000_000;
                let json = format!(r#"{{"time_us":{timestamp},"{field}":"id:{i:016x}"}}"#);
                Ok(Document {
                    key: i.to_be_bytes().to_vec(),
                    seq: 1,
                    value: Some(JsonValue::parse(&json)?),
                })
            })
            .collect::<Result<_>>()?;
        writer.append(&rows)?;
        writer.finish()?;
        open(path)
    }

    #[test]
    fn fixture_runs_all_four_experiments() -> Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "asterix-stage9-fixture-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        fs::create_dir(&dir)?;
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());
        let bluesky = fixture(&dir.join("bluesky.amax"), "did")?;
        let bgl = fixture(&dir.join("bgl.amax"), "node")?;
        let scale = Scale {
            keys: 256,
            negatives: 24,
            training: 12,
            stream: 72,
            leaf_queries: 24,
        };
        experiments(&dir, &bluesky, &bgl, scale)?;

        for (file, expected_rows, check, expected) in [
            (PARETO, 480, "false_negatives", "0"),
            (TEMPORAL, 176, "false_negatives", "0"),
            (MULTIRUN, 30, "mvcc_false_negatives", "0"),
            (LEAVES, 32, "exact_parity", "true"),
        ] {
            let mut reader = csv::Reader::from_path(dir.join(file))?;
            let headers = reader.headers()?.clone();
            let index = |name| headers.iter().position(|column| column == name).unwrap();
            let rows: Vec<_> = reader.records().collect::<csv::Result<_>>()?;
            assert_eq!(rows.len(), expected_rows, "{file}");
            assert!(
                rows.iter().all(|row| &row[index(check)] == expected),
                "{file}"
            );
            match file {
                PARETO => {
                    assert!(rows.iter().all(|row| {
                        row[index("fpr_pct")]
                            .parse::<f64>()
                            .is_ok_and(|fpr| (0.0..=100.0).contains(&fpr))
                    }));
                }
                TEMPORAL => {
                    assert!(
                        rows.iter()
                            .filter(|row| &row[index("filter")] == "Aeris")
                            .all(|row| row[index("false_positives")] == row[index("adaptations")])
                    );
                }
                MULTIRUN => {
                    assert!(
                        rows.iter()
                            .filter(|row| row[index("engine")].starts_with("Global-GRF"))
                            .all(|row| &row[index("filter_probes_per_query")] == "1.0")
                    );
                }
                LEAVES => {
                    assert!(
                        rows.iter()
                            .any(|row| &row[index("filter")] != "ZoneMap-Only"
                                && row[index("leaves_pruned_pct")].parse::<f64>().unwrap() > 0.0)
                    );
                }
                _ => unreachable!(),
            }
        }
        assert!(dir.join(REPORT).is_file());
        Ok(())
    }
}
