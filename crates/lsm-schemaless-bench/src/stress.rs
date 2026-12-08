use std::path::Path;
use std::time::Instant;

use lsm_engine::schemaless::{Cell, Document, JsonValue, PathStep, Table, TableWriter, VariantTag};

use crate::{Result, cache, elapsed};

const ROWS: usize = 50_000;
const FIELDS: usize = 2_000;
const LEAF_ROWS: usize = 256;

pub fn run(work: &Path) -> Result<()> {
    let names: Vec<_> = (0..FIELDS)
        .map(|key| {
            format!(
                "{:08x}-3472-43cf-b184-{:012x}",
                (key as u32).wrapping_mul(0x9e3779b1),
                key
            )
        })
        .collect();
    let mut results = csv::Writer::from_path(work.join("stress.csv"))?;
    for cap in [256, 4096] {
        let path = work.join(format!("stress-{cap}.amax"));
        let start = Instant::now();
        let mut writer = TableWriter::create(&path, cap)?;
        for begin in (0..ROWS).step_by(LEAF_ROWS) {
            let docs: Vec<_> = (begin..(begin + LEAF_ROWS).min(ROWS))
                .map(|row| Document {
                    key: (row as u32).to_be_bytes().to_vec(),
                    seq: row as u64,
                    value: Some(doc(&names, row)),
                })
                .collect();
            writer.append(&docs)?;
        }
        writer.finish()?;
        let build_ms = elapsed(start);
        let cache = cache();
        let table = Table::open(&path, Some(cache.clone()))?;
        let meta: usize = table.leaves().iter().map(|leaf| leaf.zero.wire_size).sum();
        let overflow: usize = table
            .leaves()
            .iter()
            .map(|leaf| leaf.zero.columns[leaf.zero.overflow_column()].present_count)
            .sum();
        assert_eq!(overflow, if cap == 256 { ROWS } else { 0 });
        for (index, ordinal) in [(0, 0), (table.leaves().len() - 1, (ROWS - 1) % LEAF_ROWS)] {
            let leaf = &table.leaves()[index];
            let expected = doc(&names, leaf.zero.first_pos as usize + ordinal);
            assert!(
                leaf.assemble(&[ordinal])?[0]
                    .as_ref()
                    .is_some_and(|v| v.semantic_eq(&expected))
            );
        }
        for (position, label) in [(0, "first_key"), (FIELDS - 1, "last_key")] {
            table.clear_cache();
            let key = [PathStep::field(&names[position])];
            let expected: i64 = (0..ROWS).map(|row| cell(row, position)).sum();
            for state in ["cold", "warm"] {
                cache.take_tuner_read_window();
                let start = Instant::now();
                let mut sum = 0;
                let mut count = 0;
                for leaf in table.leaves() {
                    let scan = leaf.project_variant(&key, VariantTag::Int64)?;
                    for ord in 0..leaf.zero.rows.len() {
                        let value = scan.row(ord).next().expect("synthetic key is present");
                        let Cell::Int64(value) = value else {
                            unreachable!()
                        };
                        sum += value;
                        count += 1;
                    }
                }
                let ms = elapsed(start);
                let bytes = cache.take_tuner_read_window().query.disk_bytes;
                assert_eq!((count, sum), (ROWS, expected));
                if position == 0 || cap == 4096 {
                    assert!(
                        bytes < (ROWS * 4) as u64,
                        "retained key fetched extra pages"
                    );
                }
                results.write_record([
                    cap.to_string(),
                    ROWS.to_string(),
                    FIELDS.to_string(),
                    label.into(),
                    state.into(),
                    format!("{ms:.6}"),
                    bytes.to_string(),
                    meta.to_string(),
                    table.file_bytes().to_string(),
                    overflow.to_string(),
                    format!("{build_ms:.6}"),
                    count.to_string(),
                    sum.to_string(),
                ])?;
                results.flush()?;
                println!("Stress cap {cap} {label} {state}: {ms:.3} ms, {bytes} column bytes");
            }
        }
    }
    Ok(())
}

fn doc(names: &[String], row: usize) -> JsonValue {
    JsonValue::Object(
        names
            .iter()
            .enumerate()
            .map(|(key, name)| (name.clone(), JsonValue::Int64(cell(row, key))))
            .collect(),
    )
}

fn cell(row: usize, key: usize) -> i64 {
    ((row * 31 + key * 13) & 255) as i64
}
