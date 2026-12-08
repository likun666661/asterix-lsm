use std::path::Path;

use lsm_engine::schemaless::{Document, JsonValue, PackingOptions, TableOptions, TableWriter};

use super::oracle::Row;
use crate::Result;

pub(super) fn options(leaf_rows: usize) -> TableOptions {
    TableOptions {
        max_leaf_rows: leaf_rows,
        packing: PackingOptions {
            physical_page_size: 16 << 10,
            empty_page_tolerance: 0.25,
        },
        ..TableOptions::default()
    }
}

pub(super) fn build(path: &Path, rows: &[Row], threads: usize, leaf_rows: usize) -> Result<()> {
    let mut writer = TableWriter::create_with_options(path, options(leaf_rows))?;
    for batch in rows.chunks(leaf_rows * threads) {
        let documents = batch
            .iter()
            .map(|row| {
                Ok(Document {
                    key: row.pk.as_bytes().to_vec(),
                    seq: 0,
                    value: Some(JsonValue::parse(&row.raw)?),
                })
            })
            .collect::<lsm_engine::Result<Vec<_>>>()?;
        writer.append_parallel(&documents, threads)?;
    }
    writer.finish()?;
    Ok(())
}
