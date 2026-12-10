use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::path::Path;
use std::sync::Arc;

use super::shared::{SharedBucket, Stream};
use super::shred::{CandidateColumn, PathColumn, Shredded};
use super::typed::TypedColumn;
use super::{
    Column, Document, Leaf, PathPolicy, PathStep, RowMeta, Table, TableOptions, TableWriter,
};
use crate::{ReadOrigin, Result, bitmap::is_deleted};

/// Merge sorted immutable runs. Highest sequence wins, with a tombstone
/// winning ties. Deletes are retained for safe merging against older runs.
pub fn compact(
    inputs: &[&Table],
    output: impl AsRef<Path>,
    max_dynamic_paths: usize,
) -> Result<()> {
    compact_with_policy(inputs, output, max_dynamic_paths, PathPolicy::default())
}

pub fn compact_with_policy(
    inputs: &[&Table],
    output: impl AsRef<Path>,
    max_dynamic_paths: usize,
    policy: PathPolicy,
) -> Result<()> {
    let mut options = TableOptions {
        max_dynamic_paths,
        path_policy: policy,
        ..TableOptions::default()
    };
    let mut first = true;
    for (path, reader) in inputs
        .iter()
        .filter_map(|table| table.inverted())
        .flat_map(|index| index.paths())
    {
        if first {
            options.inverted_layout = reader.layout;
            options.inverted_policy = reader.policy;
            options.inverted_roaring_threshold = reader.roaring_threshold;
            first = false;
        }
        options.inverted_paths.push(path.to_vec());
    }
    let mut filters = BTreeMap::new();
    for spec in inputs
        .iter()
        .filter_map(|table| table.leaf_filters())
        .flat_map(|bundle| bundle.specs())
    {
        filters
            .entry((spec.path.as_slice(), spec.value_type))
            .or_insert_with(|| spec.clone());
    }
    options.leaf_filters = filters.into_values().collect();
    compact_with_options(inputs, output, options)
}

pub fn compact_with_options(
    inputs: &[&Table],
    output: impl AsRef<Path>,
    options: TableOptions,
) -> Result<()> {
    merge(inputs, output.as_ref(), options, false)
}

/// Compaction ablation and correctness oracle. The same version selection,
/// leaf sizing and writer are used, but documents are reassembled first.
pub fn compact_reassemble(
    inputs: &[&Table],
    output: impl AsRef<Path>,
    max_dynamic_paths: usize,
) -> Result<()> {
    merge(
        inputs,
        output.as_ref(),
        TableOptions {
            max_dynamic_paths,
            ..TableOptions::default()
        },
        true,
    )
}

#[derive(Clone, Copy)]
struct Pick {
    source: usize,
    ordinal: usize,
}

struct RunCursor<'a> {
    leaves: &'a [Leaf],
    leaf: usize,
    rows: std::iter::Enumerate<std::vec::IntoIter<RowMeta>>,
}

impl RunCursor<'_> {
    fn next(&mut self) -> Result<Option<(usize, usize, RowMeta)>> {
        if let Some((ordinal, row)) = self.rows.next() {
            return Ok(Some((self.leaf - 1, ordinal, row)));
        }
        let Some(leaf) = self.leaves.get(self.leaf) else {
            return Ok(None);
        };
        self.rows = leaf.rows_with(ReadOrigin::Merge)?.into_iter().enumerate();
        self.leaf += 1;
        Ok(self
            .rows
            .next()
            .map(|(ordinal, row)| (self.leaf - 1, ordinal, row)))
    }
}

fn merge(inputs: &[&Table], output: &Path, options: TableOptions, reassemble: bool) -> Result<()> {
    let limit = options.max_dynamic_paths;
    let max_rows = options.max_leaf_rows;
    let mut writer = TableWriter::create_with_options(output, options)?;
    let masks: Vec<_> = inputs
        .iter()
        .map(|table| table.bitmap().snapshot())
        .collect();
    let mut queue = BinaryHeap::new();
    let mut cursors: Vec<_> = inputs
        .iter()
        .map(|input| RunCursor {
            leaves: input.leaves(),
            leaf: 0,
            rows: Vec::new().into_iter().enumerate(),
        })
        .collect();
    let enqueue = |queue: &mut BinaryHeap<_>, table, cursor: &mut RunCursor<'_>| -> Result<()> {
        if let Some((leaf, ordinal, row)) = cursor.next()? {
            queue.push(Reverse((row.key, table, leaf, ordinal, row.seq, row.live)));
        }
        Ok(())
    };
    for (table, cursor) in cursors.iter_mut().enumerate() {
        enqueue(&mut queue, table, cursor)?;
    }
    let mut rows: Vec<RowMeta> = Vec::with_capacity(max_rows);
    let mut picks: Vec<Option<Pick>> = Vec::with_capacity(max_rows);
    let mut sources: Vec<&Leaf> = Vec::new();
    let mut source_ids = HashMap::new();
    let mut winner = (0, false, 0);
    while let Some(Reverse((key, table, leaf, ordinal, seq, immutable_live))) = queue.pop() {
        let input = inputs[table];
        let block = &input.leaves()[leaf];
        let position = block.zero.first_pos as u32 + ordinal as u32;
        let live = immutable_live && !is_deleted(&masks[table], position);
        let rank = (seq, !live, table);
        enqueue(&mut queue, table, &mut cursors[table])?;
        if rows.last().is_none_or(|row| row.key != key) {
            if rows.len() == max_rows {
                emit(&mut writer, &rows, &sources, &picks, limit, reassemble)?;
                rows.clear();
                picks.clear();
                sources.clear();
                source_ids.clear();
            }
            rows.push(RowMeta {
                key,
                seq: 0,
                live: false,
            });
            picks.push(None);
        } else if rank <= winner {
            continue;
        }
        winner = rank;
        let destination = rows.last_mut().unwrap();
        destination.seq = seq;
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
    let selected = selections(sources.len(), picks);
    let mut paths = BTreeMap::new();
    for (source, leaf) in sources.iter().enumerate() {
        if selected[source].is_empty() {
            continue;
        }
        if leaf.zero.legacy_overflow().is_some() {
            // ASTRSC01 can contain opaque JSON patches. Decode only the legacy
            // source's selected rows to migrate those patches into Shared Data.
            let ordinals: Vec<_> = selected[source].iter().map(|&(_, ord)| ord).collect();
            let docs: Vec<_> = leaf
                .assemble_with(&ordinals, ReadOrigin::Merge)?
                .into_iter()
                .map(|value| Document {
                    key: Vec::new(),
                    seq: 0,
                    value,
                })
                .collect();
            let shredded = Shredded::from_docs(&docs, 0, PathPolicy::ArrivalOrder)?;
            for PathColumn { path, kind, column } in shredded.shared {
                // The migration column uses dense indices into the selection.
                paths
                    .entry((path, kind))
                    .or_insert_with(Vec::new)
                    .push((source, SourceColumn::Legacy(Arc::new(column.into_dense()))));
            }
            continue;
        }
        for (id, descriptor) in leaf.zero.schema.columns().iter().enumerate() {
            if leaf.zero.columns[id].present_count != 0 {
                paths
                    .entry((descriptor.path.clone(), Some(descriptor.kind)))
                    .or_insert_with(Vec::new)
                    .push((source, SourceColumn::Typed(id)));
            }
        }
        for id in 0..leaf.zero.shared_bucket_count() {
            if let Some(bucket) = leaf.read_bucket(id, ReadOrigin::Merge)? {
                for stream in bucket.streams() {
                    let stream = stream?;
                    let path = bucket.path(&stream)?;
                    paths
                        .entry((path, stream.kind))
                        .or_insert_with(Vec::new)
                        .push((source, SourceColumn::Shared(Arc::clone(&bucket), stream)));
                }
            }
        }
    }
    // Materialize one output path at a time using the surviving version map.
    // The same typed stream can become a column or a bucket stream.
    let mut candidates = Vec::with_capacity(paths.len());
    let mut pins = vec![None; sources.len()];
    for ((path, kind), inputs) in paths {
        let mut output = PathColumn::new(path, kind);
        if let [(source, input)] = inputs.as_slice() {
            let page = input.read(sources[*source], &output.path)?;
            for (dense, &(row, ordinal)) in selected[*source].iter().enumerate() {
                let ordinal = if input.is_legacy() { dense } else { ordinal };
                page.copy_row(&mut output.column, row, ordinal);
            }
        } else {
            // Legacy sources store an ordinal translation only for migrated
            // leaves. Native pages retain their original physical ordinals.
            for (source, input) in inputs {
                let ordinals = input.is_legacy().then(|| {
                    let mut dense = vec![0; sources[source].zero.row_count];
                    for (i, &(_, ordinal)) in selected[source].iter().enumerate() {
                        dense[ordinal] = i;
                    }
                    dense
                });
                pins[source] = Some((input.read(sources[source], &output.path)?, ordinals));
            }
            for (row, pick) in picks.iter().enumerate() {
                if let Some(pick) = pick
                    && let Some((page, dense)) = &pins[pick.source]
                {
                    let ordinal = dense
                        .as_ref()
                        .map_or(pick.ordinal, |dense| dense[pick.ordinal]);
                    page.copy_row(&mut output.column, row, ordinal);
                }
            }
            pins.fill(None);
        }
        if !output.column.rows.is_empty() {
            candidates.push(output);
        }
    }
    let policy = writer.policy();
    if policy == PathPolicy::ArrivalOrder {
        // Output order determines the first surviving row. Fields in the same
        // row use a deterministic parent-first order across independent streams.
        candidates.sort_by_key(|column| (column.column.rows[0].0, column.path.len()));
    }
    writer.index_compaction_columns(rows.len(), &candidates)?;
    writer.append_columns(rows, Shredded::admit(candidates, limit, policy))
}

enum SourceColumn {
    Typed(usize),
    Shared(Arc<SharedBucket>, Stream),
    Legacy(Arc<Column>),
}

impl SourceColumn {
    fn read(&self, leaf: &Leaf, path: &[PathStep]) -> Result<MergePage> {
        match self {
            Self::Typed(id) => Ok(MergePage::Typed(leaf.read(*id, ReadOrigin::Merge)?)),
            Self::Shared(bucket, stream) => {
                Ok(MergePage::Typed(Arc::new(bucket.column(stream, path)?)))
            }
            Self::Legacy(column) => Ok(MergePage::Legacy(Arc::clone(column))),
        }
    }

    fn is_legacy(&self) -> bool {
        matches!(self, Self::Legacy(_))
    }
}

#[derive(Clone)]
enum MergePage {
    Typed(Arc<TypedColumn>),
    Legacy(Arc<Column>),
}

impl MergePage {
    fn copy_row(&self, output: &mut CandidateColumn, row: usize, ordinal: usize) {
        match self {
            Self::Typed(input) => {
                for (coords, cell) in input.row(ordinal) {
                    output.push(row, coords, cell.boxed());
                }
            }
            Self::Legacy(input) => {
                for (coords, cell) in input.row(ordinal) {
                    output.push(row, coords, cell.clone());
                }
            }
        }
    }
}

fn selections(source_count: usize, picks: &[Option<Pick>]) -> Vec<Vec<(usize, usize)>> {
    let mut selected = vec![Vec::new(); source_count];
    for (row, pick) in picks.iter().enumerate() {
        if let Some(pick) = pick {
            selected[pick.source].push((row, pick.ordinal));
        }
    }
    selected
}

fn assemble_then_write(
    writer: &mut TableWriter,
    rows: &[RowMeta],
    sources: &[&Leaf],
    picks: &[Option<Pick>],
) -> Result<()> {
    let selected = selections(sources.len(), picks);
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
