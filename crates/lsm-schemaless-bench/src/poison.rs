use std::path::Path;
use std::time::Instant;

use lsm_engine::schemaless::{
    Document, JsonValue, PathPolicy, PathStep, Table, TableWriter, VariantTag, compact,
    json_text_operations,
};

use crate::stress::{
    FIELDS, Footprint, ROWS, document, open, scan_pair, typed_rows, uuid, verify_all,
};
use crate::{Result, cache, elapsed};

const CAP: usize = 256;
const HOT: usize = 50;
const POISON: usize = 500;
const TAIL_PER_ROW: usize = 20;
const POISON_RUN_ROWS: usize = 256;
const RUN_ROWS: usize = 16_384;

struct Workload {
    poison: Vec<String>,
    hot: Vec<String>,
    tail: Vec<String>,
    cdf: Vec<f64>,
}

impl Workload {
    fn new() -> Self {
        let mut total = 0.0;
        let cdf = (1..=FIELDS)
            .map(|rank| {
                total += (rank as f64).powf(-1.1);
                total
            })
            .collect();
        Self {
            poison: (FIELDS..FIELDS + POISON).map(uuid).collect(),
            hot: (0..HOT).map(|key| format!("business-{key:02}")).collect(),
            tail: (0..FIELDS).map(uuid).collect(),
            cdf,
        }
    }

    fn document(&self, row: usize) -> Document {
        let mut fields = Vec::with_capacity(if row == 0 { POISON } else { HOT + TAIL_PER_ROW });
        if row == 0 {
            fields.extend(
                self.poison
                    .iter()
                    .enumerate()
                    .map(|(i, name)| (name.clone(), value(row, i))),
            );
        } else {
            fields.extend(
                self.hot
                    .iter()
                    .enumerate()
                    .map(|(i, name)| (name.clone(), value(row, i))),
            );
            for i in self.tail_indices(row) {
                fields.push((self.tail[i].clone(), value(row, i)));
            }
        }
        document(row, fields)
    }

    fn tail_indices(&self, row: usize) -> [usize; TAIL_PER_ROW] {
        let mut state = row as u64;
        let mut indices = [0; TAIL_PER_ROW];
        let mut len = 0;
        while len < TAIL_PER_ROW {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut bits = state;
            bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            bits ^= bits >> 31;
            let uniform = (bits >> 11) as f64 / (1u64 << 53) as f64;
            let quantile = uniform * self.cdf[FIELDS - 1];
            let rank = self
                .cdf
                .partition_point(|&limit| limit <= quantile)
                .min(FIELDS - 1);
            if !indices[..len].contains(&rank) {
                indices[len] = rank;
                len += 1;
            }
        }
        indices
    }

    fn write(&self, path: &Path, rows: std::ops::Range<usize>, policy: PathPolicy) -> Result<()> {
        let mut writer = TableWriter::create_with_policy(path, CAP, policy)?;
        for start in (rows.start..rows.end).step_by(lsm_engine::schemaless::DEFAULT_MAX_LEAF_ROWS) {
            let docs: Vec<_> = (start
                ..(start + lsm_engine::schemaless::DEFAULT_MAX_LEAF_ROWS).min(rows.end))
                .map(|row| self.document(row))
                .collect();
            writer.append(&docs)?;
        }
        writer.finish()?;
        Ok(())
    }

    fn typed_hot(&self, table: &Table) -> usize {
        self.hot
            .iter()
            .filter(|name| {
                table.leaves()[0]
                    .zero
                    .schema
                    .variants(&[PathStep::field(name)])
                    .any(|(kind, _)| kind == VariantTag::Int64)
            })
            .count()
    }
}

fn scalar(row: usize, key: usize) -> i64 {
    ((row * 31 + key * 13) & 255) as i64
}

fn value(row: usize, key: usize) -> JsonValue {
    JsonValue::Int64(scalar(row, key))
}

pub fn run(work: &Path) -> Result<()> {
    let workload = Workload::new();
    let mut results = csv::Writer::from_path(work.join("poison.csv"))?;
    results.write_record([
        "phase",
        "format",
        "policy",
        "max_dynamic_paths",
        "rows",
        "hot_typed_first_leaf",
        "hot_keys",
        "page_zero_bytes",
        "file_bytes",
        "shared_bucket_pages",
        "shared_bucket_bytes",
        "build_or_compact_ms",
        "verify_ms",
        "verified_docs",
        "projected_key",
        "path",
        "cache",
        "wall_ms",
        "engine_page_bytes_read",
        "engine_pages_read",
        "typed_projection_rows",
        "result_count",
        "result_sum",
        "input_runs",
        "merge_page_bytes_read",
        "json_parses",
        "json_serializes",
    ])?;
    let mut tables = Vec::new();
    for policy in [PathPolicy::ArrivalOrder, PathPolicy::FrequencyRanked] {
        let path = work.join(format!("poison-{policy:?}.amax"));
        let start = Instant::now();
        workload.write(&path, 0..ROWS, policy)?;
        let ms = elapsed(start);
        let (table, cache) = open(&path)?;
        assert_eq!(
            workload.typed_hot(&table),
            if policy == PathPolicy::ArrivalOrder {
                0
            } else {
                HOT
            }
        );
        tables.push((policy, table, cache, ms));
    }

    let mid = (FIELDS / 2..FIELDS)
        .find(|&key| {
            let path = [PathStep::field(&workload.tail[key])];
            tables
                .iter()
                .all(|(_, table, _, _)| typed_rows(table, &path) == 0)
        })
        .ok_or("no shared-only mid-tail key")?;
    let hot_expected = (ROWS - 1, (1..ROWS).map(|row| scalar(row, 0)).sum());
    let mid_expected = (1..ROWS)
        .filter(|&row| workload.tail_indices(row).contains(&mid))
        .fold((0, 0), |(count, sum), row| {
            (count + 1, sum + scalar(row, mid))
        });
    assert!(mid_expected.0 > 0);
    for (policy, table, block_cache, build_ms) in tables {
        let footprint = Footprint::of(&table);
        let start = Instant::now();
        let verified = verify_all(&table, |row| workload.document(row))?;
        let verify_ms = elapsed(start);
        assert_eq!(verified, ROWS);
        for (label, name, expected) in [
            ("hot_key", &workload.hot[0], hot_expected),
            ("mid_tail_key", &workload.tail[mid], mid_expected),
            (
                "poison_key",
                &workload.poison[POISON - 1],
                (1, scalar(0, POISON - 1)),
            ),
        ] {
            let key = [PathStep::field(name)];
            let typed = typed_rows(&table, &key);
            if label != "hot_key" {
                assert_eq!(typed, 0);
            }
            for sample in scan_pair(&table, &block_cache, &key, expected)? {
                results.write_record([
                    "flush".into(),
                    "ASTRSC03".into(),
                    format!("{policy:?}"),
                    CAP.to_string(),
                    ROWS.to_string(),
                    workload.typed_hot(&table).to_string(),
                    HOT.to_string(),
                    footprint.page_zero.to_string(),
                    footprint.file.to_string(),
                    footprint.shared_pages.to_string(),
                    footprint.shared_bytes.to_string(),
                    format!("{build_ms:.6}"),
                    format!("{verify_ms:.6}"),
                    verified.to_string(),
                    label.into(),
                    name.clone(),
                    sample.state.into(),
                    format!("{:.6}", sample.ms),
                    sample.bytes.to_string(),
                    sample.reads.to_string(),
                    typed.to_string(),
                    sample.count.to_string(),
                    sample.sum.to_string(),
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                ])?;
                println!(
                    "Poison {policy:?} {label} {}: {:.3} ms, {} page bytes",
                    sample.state, sample.ms, sample.bytes
                );
            }
        }
        results.flush()?;
    }

    let cache = cache();
    let mut inputs = Vec::new();
    let chunks = std::iter::once(0..POISON_RUN_ROWS).chain(
        (POISON_RUN_ROWS..ROWS)
            .step_by(RUN_ROWS)
            .map(|start| start..(start + RUN_ROWS).min(ROWS)),
    );
    for (run, rows) in chunks.enumerate() {
        let path = work.join(format!("poison-run-{run}.amax"));
        let policy = if run == 0 {
            PathPolicy::ArrivalOrder
        } else {
            PathPolicy::FrequencyRanked
        };
        workload.write(&path, rows, policy)?;
        let table = Table::open(path, Some(cache.clone()))?;
        assert_eq!(workload.typed_hot(&table), if run == 0 { 0 } else { HOT });
        inputs.push(table);
    }
    let tables: Vec<_> = inputs.iter().collect();
    let path = work.join("poison-compacted.amax");
    let text = json_text_operations();
    let start = Instant::now();
    compact(&tables, &path, CAP)?;
    let ms = elapsed(start);
    let text_after = json_text_operations();
    assert_eq!(text, text_after);
    let merge = cache.take_tuner_read_window().merge;
    let output = Table::open(path, None)?;
    assert_eq!(workload.typed_hot(&output), HOT);
    let demoted = workload
        .poison
        .iter()
        .filter(|name| {
            let key = [PathStep::field(name)];
            typed_rows(&inputs[0], &key) == 1 && typed_rows(&output, &key) == 0
        })
        .count();
    assert_eq!(demoted, CAP - 1);
    let footprint = Footprint::of(&output);
    let start = Instant::now();
    let verified = verify_all(&output, |row| workload.document(row))?;
    let verify_ms = elapsed(start);
    assert_eq!(verified, ROWS);
    results.write_record([
        "compact".into(),
        "ASTRSC03".into(),
        "FrequencyRanked".into(),
        CAP.to_string(),
        ROWS.to_string(),
        HOT.to_string(),
        HOT.to_string(),
        footprint.page_zero.to_string(),
        footprint.file.to_string(),
        footprint.shared_pages.to_string(),
        footprint.shared_bytes.to_string(),
        format!("{ms:.6}"),
        format!("{verify_ms:.6}"),
        verified.to_string(),
        String::new(),
        String::new(),
        "cold".into(),
        String::new(),
        String::new(),
        String::new(),
        String::new(),
        String::new(),
        String::new(),
        tables.len().to_string(),
        merge.disk_bytes.to_string(),
        (text_after.parses - text.parses).to_string(),
        (text_after.serializes - text.serializes).to_string(),
    ])?;
    results.flush()?;
    println!(
        "Poison compaction: {ms:.3} ms, {HOT} hot columns promoted, {demoted} poison columns demoted, 0 JSON text operations"
    );
    Ok(())
}
