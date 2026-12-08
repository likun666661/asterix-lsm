use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use lsm_engine::BlockCache;
use lsm_engine::schemaless::{Cell, Document, JsonValue, PathStep, Table, TableWriter, VariantTag};

use crate::{Result, cache, elapsed};

pub(crate) const ROWS: usize = 50_000;
pub(crate) const FIELDS: usize = 2_000;
const LEAF_ROWS: usize = 256;

pub(crate) fn uuid(key: usize) -> String {
    format!(
        "{:08x}-3472-43cf-b184-{key:012x}",
        (key as u32).wrapping_mul(0x9e3779b1),
    )
}

pub(crate) fn document(row: usize, fields: Vec<(String, JsonValue)>) -> Document {
    Document {
        key: (row as u32).to_be_bytes().to_vec(),
        seq: row as u64,
        value: Some(JsonValue::Object(fields)),
    }
}

pub(crate) struct Footprint {
    pub page_zero: usize,
    pub file: u64,
    pub shared_pages: usize,
    pub shared_bytes: usize,
}

impl Footprint {
    pub fn of(table: &Table) -> Self {
        let mut size = Self {
            page_zero: 0,
            file: table.file_bytes(),
            shared_pages: 0,
            shared_bytes: 0,
        };
        for leaf in table.leaves() {
            size.page_zero += leaf.zero.wire_size;
            for bucket in &leaf.zero.shared_buckets {
                size.shared_pages += usize::from(bucket.wire_size != 0);
                size.shared_bytes += bucket.wire_size;
            }
        }
        size
    }
}

pub(crate) fn verify_all(table: &Table, expected: impl Fn(usize) -> Document) -> Result<usize> {
    let mut verified = 0;
    for leaf in table.leaves() {
        let rows: Vec<_> = (0..leaf.zero.rows.len()).collect();
        let values = leaf.assemble(&rows)?;
        for (meta, value) in leaf.zero.rows.iter().zip(values) {
            let doc = expected(verified);
            assert_eq!(meta.key, doc.key);
            assert_eq!(meta.seq, doc.seq);
            assert!(
                value.unwrap().semantic_eq(doc.value.as_ref().unwrap()),
                "row {verified}"
            );
            verified += 1;
        }
    }
    Ok(verified)
}

pub(crate) fn open(path: &Path) -> Result<(Table, Arc<BlockCache>)> {
    let cache = cache();
    Ok((Table::open(path, Some(Arc::clone(&cache)))?, cache))
}

pub(crate) fn typed_rows(table: &Table, path: &[PathStep]) -> usize {
    table
        .leaves()
        .iter()
        .filter_map(|leaf| {
            leaf.zero.schema.variants(path).find_map(|(kind, col)| {
                (kind == VariantTag::Int64).then_some(leaf.zero.columns[col].present_count)
            })
        })
        .sum()
}

pub(crate) struct Sample {
    pub state: &'static str,
    pub ms: f64,
    pub bytes: u64,
    pub reads: u64,
    pub count: usize,
    pub sum: i64,
}

pub(crate) fn scan_pair(
    table: &Table,
    cache: &BlockCache,
    key: &[PathStep],
    expected: (usize, i64),
) -> Result<Vec<Sample>> {
    table.clear_cache();
    let mut samples = Vec::with_capacity(2);
    for state in ["cold", "warm"] {
        cache.take_tuner_read_window();
        let start = Instant::now();
        let mut sum = 0;
        let mut count = 0;
        for leaf in table.leaves() {
            let scan = leaf.project_variant(key, VariantTag::Int64)?;
            for ord in 0..leaf.zero.rows.len() {
                for cell in scan.row(ord) {
                    let Cell::Int64(value) = cell else {
                        unreachable!()
                    };
                    sum += value;
                    count += 1;
                }
            }
        }
        let ms = elapsed(start);
        let stats = cache.take_tuner_read_window().query;
        assert_eq!((count, sum), expected);
        if state == "warm" {
            assert_eq!(stats.disk_bytes, 0);
        }
        samples.push(Sample {
            state,
            ms,
            bytes: stats.disk_bytes,
            reads: stats.disk_reads,
            count,
            sum,
        });
    }
    Ok(samples)
}

pub fn run(work: &Path) -> Result<()> {
    let names: Vec<_> = (0..FIELDS).map(uuid).collect();
    let expected = |row| {
        document(
            row,
            names
                .iter()
                .enumerate()
                .map(|(key, name)| (name.clone(), JsonValue::Int64(cell(row, key))))
                .collect(),
        )
    };
    let mut results = csv::Writer::from_path(work.join("stage65-stress.csv"))?;
    results.write_record([
        "format",
        "policy",
        "max_dynamic_paths",
        "rows",
        "fields_per_doc",
        "projected_key",
        "cache",
        "wall_ms",
        "engine_page_bytes_read",
        "engine_pages_read",
        "page_zero_bytes",
        "file_bytes",
        "shared_bucket_pages",
        "shared_bucket_bytes",
        "build_ms",
        "verify_ms",
        "verified_docs",
        "typed_projection_rows",
        "result_count",
        "result_sum",
    ])?;
    let mut legacy_export = csv::Writer::from_path(work.join("stress.csv"))?;
    for cap in [256, 4096] {
        let path = work.join(format!("stress-{cap}.amax"));
        let start = Instant::now();
        let mut writer = TableWriter::create(&path, cap)?;
        for begin in (0..ROWS).step_by(LEAF_ROWS) {
            let docs: Vec<_> = (begin..(begin + LEAF_ROWS).min(ROWS))
                .map(expected)
                .collect();
            writer.append(&docs)?;
        }
        writer.finish()?;
        let build_ms = elapsed(start);
        let (table, cache) = open(&path)?;
        let footprint = Footprint::of(&table);
        assert_eq!(
            footprint.shared_pages,
            if cap == 256 {
                table.leaves().len() * 64
            } else {
                0
            }
        );
        let start = Instant::now();
        let verified = verify_all(&table, expected)?;
        let verify_ms = elapsed(start);
        assert_eq!(verified, ROWS);
        for (position, label) in [(0, "first_key"), (FIELDS - 1, "last_key")] {
            let key = [PathStep::field(&names[position])];
            let sum = (0..ROWS).map(|row| cell(row, position)).sum();
            let typed = typed_rows(&table, &key);
            assert_eq!(
                typed,
                if cap == 256 && position == FIELDS - 1 {
                    0
                } else {
                    ROWS
                }
            );
            for sample in scan_pair(&table, &cache, &key, (ROWS, sum))? {
                if typed == ROWS {
                    assert!(sample.bytes < (ROWS * 4) as u64);
                } else if sample.state == "cold" {
                    assert_eq!(sample.reads as usize, table.leaves().len());
                    assert!(sample.bytes * 20 < footprint.shared_bytes as u64);
                }
                results.write_record([
                    "ASTRSC02".into(),
                    "FrequencyRanked".into(),
                    cap.to_string(),
                    ROWS.to_string(),
                    FIELDS.to_string(),
                    label.into(),
                    sample.state.into(),
                    format!("{:.6}", sample.ms),
                    sample.bytes.to_string(),
                    sample.reads.to_string(),
                    footprint.page_zero.to_string(),
                    footprint.file.to_string(),
                    footprint.shared_pages.to_string(),
                    footprint.shared_bytes.to_string(),
                    format!("{build_ms:.6}"),
                    format!("{verify_ms:.6}"),
                    verified.to_string(),
                    typed.to_string(),
                    sample.count.to_string(),
                    sample.sum.to_string(),
                ])?;
                legacy_export.write_record([
                    cap.to_string(),
                    ROWS.to_string(),
                    FIELDS.to_string(),
                    label.into(),
                    sample.state.into(),
                    format!("{:.6}", sample.ms),
                    sample.bytes.to_string(),
                    footprint.page_zero.to_string(),
                    footprint.file.to_string(),
                    (if cap == 256 { ROWS } else { 0 }).to_string(),
                    format!("{build_ms:.6}"),
                    sample.count.to_string(),
                    sample.sum.to_string(),
                ])?;
                println!(
                    "Stress cap {cap} {label} {}: {:.3} ms, {} page bytes",
                    sample.state, sample.ms, sample.bytes
                );
            }
        }
        results.flush()?;
        legacy_export.flush()?;
    }
    Ok(())
}

fn cell(row: usize, key: usize) -> i64 {
    ((row * 31 + key * 13) & 255) as i64
}
