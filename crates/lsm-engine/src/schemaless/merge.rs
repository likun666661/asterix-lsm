use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::path::Path;
use std::sync::Arc;

use super::assemble::overflow_bytes;
use super::overflow::{OverflowIndex, spill_cell};
use super::schema::StepRef;
use super::shred::Shredded;
use super::{
    Cell, Column, Document, Leaf, MAX_LEAF_ROWS, RowMeta, Table, TableWriter, merge_schemas,
};
use crate::{ReadOrigin, Result, bitmap::is_deleted};

/// Merge sorted immutable runs. Highest sequence wins, with a tombstone
/// winning ties. Deletes are retained for safe merging against older runs.
pub fn compact(
    inputs: &[&Table],
    output: impl AsRef<Path>,
    max_dynamic_paths: usize,
) -> Result<()> {
    merge(inputs, output.as_ref(), max_dynamic_paths, false)
}

/// Compaction ablation and correctness oracle. The same version selection,
/// leaf sizing and writer are used, but documents are reassembled first.
pub fn compact_reassemble(
    inputs: &[&Table],
    output: impl AsRef<Path>,
    max_dynamic_paths: usize,
) -> Result<()> {
    merge(inputs, output.as_ref(), max_dynamic_paths, true)
}

#[derive(Clone, Copy)]
struct Pick {
    source: usize,
    ordinal: usize,
}

fn merge(inputs: &[&Table], output: &Path, limit: usize, reassemble: bool) -> Result<()> {
    let mut writer = TableWriter::create(output, limit)?;
    let masks: Vec<_> = inputs
        .iter()
        .map(|table| table.bitmap().snapshot())
        .collect();
    let mut queue = BinaryHeap::new();
    for (table, input) in inputs.iter().enumerate() {
        if let Some(first) = input.leaves().first() {
            queue.push(Reverse((first.zero.min_key(), table, 0, 0)));
        }
    }
    let mut rows: Vec<RowMeta> = Vec::with_capacity(MAX_LEAF_ROWS);
    let mut picks: Vec<Option<Pick>> = Vec::with_capacity(MAX_LEAF_ROWS);
    let mut sources: Vec<&Leaf> = Vec::new();
    let mut source_ids = HashMap::new();
    let mut winner = (0, false, 0);
    while let Some(Reverse((key, table, leaf, ordinal))) = queue.pop() {
        let input = inputs[table];
        let block = &input.leaves()[leaf];
        let row = &block.zero.rows[ordinal];
        let position = block.zero.first_pos as u32 + ordinal as u32;
        let live = row.live && !is_deleted(&masks[table], position);
        let rank = (row.seq, !live, table);
        if let Some(next) = block.zero.rows.get(ordinal + 1) {
            queue.push(Reverse((&next.key, table, leaf, ordinal + 1)));
        } else if let Some(next) = input.leaves().get(leaf + 1) {
            queue.push(Reverse((next.zero.min_key(), table, leaf + 1, 0)));
        }
        if rows.last().is_none_or(|row| row.key != key) {
            if rows.len() == MAX_LEAF_ROWS {
                emit(&mut writer, &rows, &sources, &picks, limit, reassemble)?;
                rows.clear();
                picks.clear();
                sources.clear();
                source_ids.clear();
            }
            rows.push(RowMeta {
                key: key.to_vec(),
                seq: 0,
                live: false,
            });
            picks.push(None);
        } else if rank <= winner {
            continue;
        }
        winner = rank;
        let destination = rows.last_mut().unwrap();
        destination.seq = row.seq;
        destination.live = live;
        *picks.last_mut().unwrap() = live.then(|| Pick {
            source: *source_ids.entry((table, leaf)).or_insert_with(|| {
                sources.push(block);
                sources.len() - 1
            }),
            ordinal,
        });
    }
    if !rows.is_empty() {
        emit(&mut writer, &rows, &sources, &picks, limit, reassemble)?;
    }
    writer.finish()
}

fn emit(
    writer: &mut TableWriter,
    rows: &[RowMeta],
    sources: &[&Leaf],
    picks: &[Option<Pick>],
    limit: usize,
    reassemble: bool,
) -> Result<()> {
    if reassemble {
        return assemble_then_write(writer, rows, sources, picks);
    }
    let schemas: Vec<_> = sources.iter().map(|leaf| &leaf.zero.schema).collect();
    let (schema, mappings) = merge_schemas(&schemas, limit);
    let mut reverse = vec![Vec::new(); schema.columns.len()];
    let mut overflow_index = OverflowIndex::default();
    let mut spilled: Vec<Vec<u8>> = (0..rows.len()).map(|_| Vec::new()).collect();
    let mut selected = vec![Vec::new(); sources.len()];
    for (row, pick) in picks.iter().enumerate() {
        if let Some(pick) = pick {
            selected[pick.source].push((row, pick.ordinal));
        }
    }
    for (source, (leaf, mapping)) in sources.iter().zip(&mappings).enumerate() {
        if selected[source].is_empty() {
            continue;
        }
        overflow_index.union(&leaf.zero.overflow_index);
        for (col, destination) in mapping.destinations.iter().enumerate() {
            if leaf.zero.columns[col].present_count == 0 {
                continue;
            }
            if let Some(dst) = destination {
                reverse[*dst].push((source, col));
                continue;
            }
            let descriptor = &leaf.zero.schema.columns()[col];
            let path: Vec<_> = descriptor.path.iter().map(StepRef::from).collect();
            overflow_index.insert(&path);
            let column = leaf.read(col, ReadOrigin::Merge)?;
            for &(row, ordinal) in &selected[source] {
                for (coords, cell) in column.row(ordinal) {
                    spill_cell(&mut spilled[row], &path, coords, descriptor.kind, cell);
                }
            }
        }
        let column = leaf.read(leaf.zero.overflow_column(), ReadOrigin::Merge)?;
        for &(row, ordinal) in &selected[source] {
            for (_, cell) in column.row(ordinal) {
                spilled[row].extend_from_slice(overflow_bytes(cell)?);
            }
        }
    }
    // Pin only this output column's source pages. Absent inputs contribute
    // implicit missing runs, with no page or row-value materialization.
    let mut columns = Vec::with_capacity(schema.columns.len());
    let mut pins: Vec<Option<Arc<Column>>> = vec![None; sources.len()];
    for (descriptor, inputs) in schema.columns.iter().zip(reverse) {
        let mut output = Column::new(descriptor.max_rep);
        for (source, col) in inputs {
            pins[source] = Some(sources[source].read(col, ReadOrigin::Merge)?);
        }
        for (row, pick) in picks.iter().enumerate() {
            if let Some(pick) = pick
                && let Some(page) = &pins[pick.source]
            {
                for (coords, cell) in page.row(pick.ordinal) {
                    output.push(row, coords, cell.clone());
                }
            }
        }
        pins.fill(None);
        columns.push(output);
    }
    let mut overflow = Column::new(0);
    for (row, bytes) in spilled.into_iter().enumerate() {
        if !bytes.is_empty() {
            overflow.push(row, &[], Cell::Overflow(bytes.into()));
        }
    }
    writer.append_columns(
        rows,
        Shredded {
            schema,
            columns,
            overflow,
            overflow_index,
        },
    )
}

fn assemble_then_write(
    writer: &mut TableWriter,
    rows: &[RowMeta],
    sources: &[&Leaf],
    picks: &[Option<Pick>],
) -> Result<()> {
    let mut selected = vec![Vec::new(); sources.len()];
    for (row, pick) in picks.iter().enumerate() {
        if let Some(pick) = pick {
            selected[pick.source].push((row, pick.ordinal));
        }
    }
    let mut docs: Vec<_> = rows
        .iter()
        .map(|row| Document {
            key: row.key.clone(),
            seq: row.seq,
            value: None,
        })
        .collect();
    for (leaf, selection) in sources.iter().zip(selected) {
        if selection.is_empty() {
            continue;
        }
        let ordinals: Vec<_> = selection.iter().map(|&(_, ordinal)| ordinal).collect();
        for ((row, _), value) in selection
            .into_iter()
            .zip(leaf.assemble_with(&ordinals, ReadOrigin::Merge)?)
        {
            docs[row].value = value;
        }
    }
    writer.append(&docs)
}
