use super::*;
use roaring::RoaringBitmap;

use crate::bitmap::is_deleted;
use crate::columnar::{ColumnChunk, ColumnType, pack_bytes, row_schema};
use crate::inverted::{self, IndexBuilder, IndexReader, IndexStats};
use crate::sstable::pax::PaxSelection;
use crate::{
    ColumnarBatch, ColumnarScanOptions, ColumnarScanStats, ColumnarSchema, InvertedIndexConfig,
    InvertedIndexStats, InvertedQuery, PRIMARY_KEY_COLUMN, SEQUENCE_COLUMN,
};

struct Component {
    table: Arc<Table>,
    deleted: Vec<u64>,
}

struct MemoryComponent {
    batch: Arc<MemBatch>,
    deleted: Vec<u64>,
}

/// An unordered, consistent snapshot. Each live key occurs once. Dropping the
/// iterator stops I/O immediately and releases its version and bitmap snapshot.
pub struct ColumnarScan {
    schema: ColumnarSchema,
    projection: Vec<usize>,
    bounds: (Option<i64>, Option<i64>),
    equality: Vec<(usize, Vec<u8>)>,
    cache: Option<Arc<BlockCache>>,
    memory: VecDeque<MemoryComponent>,
    staging: Vec<Entry>,
    components: VecDeque<Component>,
    stripe: usize,
    stats: ColumnarScanStats,
    inverted: Option<TextScan>,
    candidates: Option<RoaringBitmap>,
}

#[derive(Clone)]
struct TextScan {
    config: InvertedIndexConfig,
    query: InvertedQuery,
    stats: InvertedIndexStats,
}

impl TextScan {
    fn matches(&self, value: &[u8]) -> bool {
        self.query.matches(|visit| {
            (self.config.tokenizer)(value, &mut |term| {
                if !term.is_empty() {
                    visit(term);
                }
            });
        })
    }
}

impl DB {
    pub fn scan_columnar(&self, options: ColumnarScanOptions<'_>) -> Result<ColumnarScan> {
        Ok(self.scan_columnar_partitions(options, 1)?.pop().unwrap())
    }

    /// Split one point-in-time scan across disjoint SSTables and memory
    /// batches. Staged rows belong to partition zero. The partitions can be
    /// consumed independently while writes and compactions continue.
    pub fn scan_columnar_partitions(
        &self,
        options: ColumnarScanOptions<'_>,
        partitions: usize,
    ) -> Result<Vec<ColumnarScan>> {
        self.scan_snapshot(options, None, partitions)
    }

    /// Run an inverted query against a consistent live snapshot. With a row
    /// schema, column 0 is the whole value. Bounds are inclusive and use the
    /// configured PAX filter column or the row's explicit filter key.
    pub fn query_inverted(
        &self,
        query: &InvertedQuery,
        filter_bounds: (Option<i64>, Option<i64>),
        projected_columns: &[usize],
    ) -> Result<ColumnarScan> {
        self.query_inverted_with_options(
            query,
            ColumnarScanOptions {
                projected_columns,
                filter_bounds,
                eq_filters: &[],
                fill_cache: false,
            },
        )
    }

    /// Apply columnar equality filters during inverted late materialization.
    pub fn query_inverted_with_options(
        &self,
        query: &InvertedQuery,
        options: ColumnarScanOptions<'_>,
    ) -> Result<ColumnarScan> {
        Ok(self
            .query_inverted_partitions(query, options, 1)?
            .pop()
            .unwrap())
    }

    /// Split an inverted query across disjoint SSTables and memory batches.
    pub fn query_inverted_partitions(
        &self,
        query: &InvertedQuery,
        options: ColumnarScanOptions<'_>,
        partitions: usize,
    ) -> Result<Vec<ColumnarScan>> {
        let config = self
            .inner
            .config
            .inverted_index
            .clone()
            .ok_or(Error::InvalidConfig(
                "inverted query requires an inverted index configuration",
            ))?;
        self.scan_snapshot(
            options,
            Some(TextScan {
                config,
                query: query.clone(),
                stats: InvertedIndexStats::default(),
            }),
            partitions,
        )
    }

    fn scan_snapshot(
        &self,
        options: ColumnarScanOptions<'_>,
        inverted: Option<TextScan>,
        partitions: usize,
    ) -> Result<Vec<ColumnarScan>> {
        let row_schema = row_schema();
        let inner = &self.inner;
        let schema = inner
            .config
            .columnar_schema
            .as_ref()
            .or_else(|| inverted.as_ref().map(|_| &row_schema))
            .ok_or(Error::InvalidConfig(
                "columnar scan requires a columnar schema",
            ))?;
        let bounds = options.filter_bounds;
        if ((bounds.0.is_some() || bounds.1.is_some())
            && schema.filter_column.is_none()
            && (inverted.is_none() || inner.config.columnar_schema.is_some()))
            || options
                .projected_columns
                .iter()
                .any(|&i| schema.column_type(i).is_none())
            || options.eq_filters.iter().any(|&(i, _)| {
                !matches!(
                    schema.column_type(i),
                    Some(ColumnType::Bytes | ColumnType::DictBytes)
                )
            })
        {
            return Err(Error::InvalidConfig(
                "invalid columnar projection or filter",
            ));
        }
        inner.counters.range_scans.fetch_add(1, Relaxed);
        let partitions = partitions.max(1);
        let mut scans = (0..partitions)
            .map(|_| ColumnarScan {
                schema: schema.clone(),
                projection: options.projected_columns.to_vec(),
                bounds,
                equality: options
                    .eq_filters
                    .iter()
                    .map(|(column, value)| (*column, value.to_vec()))
                    .collect(),
                cache: options.fill_cache.then(|| Arc::clone(&inner.cache)),
                memory: VecDeque::new(),
                staging: Vec::new(),
                components: VecDeque::new(),
                stripe: 0,
                stats: ColumnarScanStats {
                    column_bytes_read: vec![0; schema.columns.len()],
                    ..ColumnarScanStats::default()
                },
                inverted: None,
                candidates: None,
            })
            .collect::<Vec<_>>();
        let empty = bounds.0.zip(bounds.1).is_some_and(|(lo, hi)| lo > hi);
        let (memory, staging) = {
            // The state lock orders this capture against whole publications.
            // The iterator owns every mask, so later writes cannot hide rows
            // that were visible when this snapshot was taken.
            let state = inner.state.lock();
            for (slot, table) in state.version.levels.iter().flatten().enumerate() {
                let scan = &mut scans[slot % partitions];
                scan.stats.components_total += 1;
                scan.stats.stripes_total += table.pax_stripe_count() as u64;
                if empty
                    || ((table.pax.is_some() || inverted.is_some())
                        && !table.meta.zone().overlaps(bounds.0, bounds.1))
                {
                    scan.stats.components_pruned += 1;
                    scan.stats.stripes_pruned += table.pax_stripe_count() as u64;
                } else {
                    scan.components.push_back(Component {
                        table: Arc::clone(table),
                        deleted: table.bitmap.get().unwrap().snapshot(),
                    });
                }
            }
            let tables = std::iter::once(&state.active)
                .chain(state.immutable.iter().map(|frozen| &frozen.table));
            let memory = tables
                .flat_map(|table| &table.batches)
                .map(|batch| {
                    (!empty && batch.zone.overlaps(bounds.0, bounds.1)).then(|| MemoryComponent {
                        batch: Arc::clone(batch),
                        deleted: batch.deleted_snapshot(),
                    })
                })
                .collect::<Vec<_>>();
            let staging = &state.active.staging;
            let staging = (!staging.entries.is_empty()).then(|| {
                (!empty && staging.zone.overlaps(bounds.0, bounds.1)).then(|| {
                    staging
                        .entries
                        .iter()
                        .zip(&staging.deleted)
                        .filter(|(entry, deleted)| !**deleted && entry.value.is_some())
                        .map(|(entry, _)| entry.clone())
                        .collect()
                })
            });
            (memory, staging)
        };
        for (slot, component) in memory.into_iter().enumerate() {
            let scan = &mut scans[slot % partitions];
            scan.stats.components_total += 1;
            if let Some(component) = component {
                scan.memory.push_back(component);
            } else {
                scan.stats.components_pruned += 1;
            }
        }
        if let Some(rows) = staging {
            scans[0].stats.components_total += 1;
            if let Some(rows) = rows {
                scans[0].staging = rows;
            } else {
                scans[0].stats.components_pruned += 1;
            }
        }
        for scan in &mut scans[..partitions - 1] {
            scan.inverted = inverted.clone();
        }
        scans[partitions - 1].inverted = inverted;
        Ok(scans)
    }
}

impl DB {
    /// Index existing live SSTables in place. The extractor must match the one
    /// used by future writes. Partially built sidecars are reclaimed on reopen.
    pub fn backfill_inverted_indexes(&mut self) -> Result<Vec<IndexStats>> {
        let inner = &self.inner;
        let config = inner
            .config
            .inverted_index
            .as_ref()
            .ok_or(Error::InvalidConfig(
                "index backfill requires an inverted index configuration",
            ))?;
        self.flush()?;
        self.wait_for_compaction()?;
        let version = Arc::clone(&inner.state.lock().version);
        let mut indexes = Vec::new();
        for table in version
            .levels
            .iter()
            .flatten()
            .filter(|table| table.inverted.get().is_none())
        {
            let mut builder = IndexBuilder::default();
            let deleted = table.bitmap.get().unwrap().snapshot();
            for (pos, entry) in table.full_cursor().enumerate() {
                if let Some(value) = entry?.value
                    && !is_deleted(&deleted, pos as u32)
                {
                    builder.add(pos as u32, |visit| (config.tokenizer)(&value, visit));
                }
            }
            let path = inverted::path(&inner.dir, table.meta.id);
            // A previous attempt in this open may have failed before commit.
            match fs::remove_file(&path) {
                Ok(()) => (),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => return Err(error.into()),
            }
            builder.write_with_io(
                &path,
                table.meta.id,
                table.meta.entries as u32,
                config.layout,
                config.policy,
                config.roaring_threshold,
                inner.bandwidth.as_ref(),
                inner.config.periodic_sync_bytes,
            )?;
            indexes.push((table, IndexReader::open(&path)?));
        }
        if indexes.is_empty() {
            return Ok(Vec::new());
        }
        sync_dir(&inner.dir)?;
        let mut writer = inner.write_lock.lock();
        inner.state.lock().writable()?;
        let metadata = indexes
            .iter()
            .map(|(table, reader)| (table.meta.id, reader.stats.total_inv_bytes))
            .collect::<Vec<_>>();
        writer
            .manifest
            .append_indexes(&metadata)
            .inspect_err(|error| inner.fail(&mut inner.state.lock(), error))?;
        Ok(indexes
            .into_iter()
            .map(|(table, reader)| {
                let stats = reader.stats.clone();
                assert!(table.inverted.set(reader).is_ok());
                stats
            })
            .collect())
    }
}

impl ColumnarScan {
    pub fn inverted_stats(&self) -> Option<&InvertedIndexStats> {
        self.inverted.as_ref().map(|text| &text.stats)
    }

    pub fn stats(&self) -> &ColumnarScanStats {
        &self.stats
    }

    fn next_memory(&mut self, component: MemoryComponent) -> Option<ColumnarBatch> {
        let batch = component.batch;
        let columns = batch.columns.as_ref().unwrap();
        let mut selection = if let Some(text) = &self.inverted {
            batch.inverted.as_ref().unwrap().eval(&text.query)
        } else {
            (0..batch.entries.len() as u32).collect()
        };
        let (min, max) = self.bounds;
        let filter = self.schema.filter_column.map(|i| columns.get(i));
        let mut deleted = 0;
        selection.retain(|&slot| {
            let row = slot as usize;
            let entry = &batch.entries[row];
            if is_deleted(&component.deleted, slot) {
                deleted += 1;
                return false;
            }
            entry.value.is_some()
                && ((min, max) == (None, None)
                    || filter
                        .map_or(entry.filter, |column| Some(column.int64(row)))
                        .is_some_and(|value| {
                            min.is_none_or(|lo| value >= lo) && max.is_none_or(|hi| value <= hi)
                        }))
                && self
                    .equality
                    .iter()
                    .all(|(i, expected)| columns.get(*i).value(row) == expected)
        });
        self.stats.bitmap_entries_skipped += deleted;
        if let Some(text) = &mut self.inverted {
            text.stats.bitmap_rows_filtered += deleted;
        }
        (!selection.is_empty()).then(|| ColumnarBatch {
            selection,
            columns: self
                .projection
                .iter()
                .map(|&i| columns.get(i).clone())
                .collect(),
        })
    }

    fn next_staging(&mut self) -> Result<Option<ColumnarBatch>> {
        let entries = std::mem::take(&mut self.staging);
        let rows = entries
            .iter()
            .filter(|entry| {
                self.inverted
                    .as_ref()
                    .is_none_or(|text| text.matches(entry.value.as_ref().unwrap()))
            })
            .collect::<Vec<_>>();
        entry_batch(
            &self.schema,
            ColumnarScanOptions {
                projected_columns: &self.projection,
                filter_bounds: self.bounds,
                eq_filters: &self
                    .equality
                    .iter()
                    .map(|(i, value)| (*i, value.as_slice()))
                    .collect::<Vec<_>>(),
                fill_cache: false,
            },
            &rows,
        )
    }

    fn next_disk(&mut self) -> Result<Option<ColumnarBatch>> {
        let Some(component) = self.components.front() else {
            return Ok(None);
        };
        let options = ColumnarScanOptions {
            projected_columns: &self.projection,
            filter_bounds: self.bounds,
            eq_filters: &self
                .equality
                .iter()
                .map(|(column, value)| (*column, value.as_slice()))
                .collect::<Vec<_>>(),
            fill_cache: self.cache.is_some(),
        };
        let table = &component.table;
        if self.stripe == 0 {
            self.candidates = None;
            if let (Some(text), Some(index)) = (&mut self.inverted, table.inverted.get()) {
                let mut survivors = index.query(&text.query, &mut text.stats)?;
                let deleted = survivors
                    .iter()
                    .filter(|&doc| is_deleted(&component.deleted, doc))
                    .collect::<RoaringBitmap>();
                let filtered = deleted.len();
                survivors -= deleted;
                text.stats.bitmap_rows_filtered += filtered;
                self.stats.bitmap_entries_skipped += filtered;
                if survivors.is_empty() {
                    self.stats.stripes_pruned += table.pax_stripe_count() as u64;
                    self.components.pop_front();
                    return Ok(None);
                }
                self.candidates = Some(survivors);
            }
        }
        if table.pax.is_some() {
            let slot = self.stripe;
            self.stripe += 1;
            let matches = |value: &[u8]| self.inverted.as_ref().unwrap().matches(value);
            let selection = match (&self.candidates, &self.inverted) {
                (Some(docs), _) => PaxSelection::Ordinals(docs),
                (None, Some(_)) => PaxSelection::TextScan(&component.deleted, &matches),
                (None, None) => PaxSelection::Live(&component.deleted),
            };
            let batch = table.pax_scan_stripe(
                slot,
                options,
                selection,
                self.cache.as_deref(),
                &mut self.stats,
            )?;
            self.stats.stripes_pruned += u64::from(batch.is_none());
            if self.stripe == table.pax_stripe_count() {
                self.components.pop_front();
                self.stripe = 0;
            }
            return Ok(batch);
        }

        // Existing packed row SSTables remain readable during conversion. A
        // row block is the smallest possible I/O unit for these components.
        let slot = self.stripe;
        self.stripe += 1;
        let range = table.ordinal_range(slot);
        if self.stripe == table.block_count() {
            self.stripe = 0;
        }
        let candidates = self.candidates.as_ref();
        if let Some(docs) = candidates {
            let count = docs.range_cardinality(range.clone()) as u32;
            if count == 0
                || (options.projected_columns.is_empty()
                    && self.bounds == (None, None)
                    && options.eq_filters.is_empty())
            {
                if self.stripe == 0 {
                    self.components.pop_front();
                }
                return Ok((count != 0).then(|| ColumnarBatch {
                    selection: (0..count).collect(),
                    columns: Vec::new(),
                }));
            }
        }
        let reads = Cell::new(0);
        let (block, first) = table.row_block_for_scan(slot, self.cache.as_deref(), &reads)?;
        self.stats.primary_block_reads += reads.get();
        let mut rows = Vec::with_capacity(block.entries().len());
        for (i, entry) in block.entries().iter().enumerate() {
            let pos = first + i as u32;
            let deleted = is_deleted(&component.deleted, pos);
            if candidates.is_none() {
                self.stats.bitmap_entries_skipped += u64::from(deleted);
            }
            if reads.get() != 0
                && let Some(value) = &entry.value
            {
                self.schema.split(value, |i, field| {
                    self.stats.column_bytes_read[i] += field.len() as u64
                })?;
            }
            if !deleted
                && entry.value.as_ref().is_some_and(|value| {
                    candidates.map_or_else(
                        || {
                            self.inverted
                                .as_ref()
                                .is_none_or(|query| query.matches(value))
                        },
                        |docs| docs.contains(pos),
                    )
                })
            {
                rows.push(entry);
            }
        }
        let batch = entry_batch(&self.schema, options, &rows)?;
        if self.stripe == 0 {
            self.components.pop_front();
        }
        Ok(batch)
    }
}

impl Iterator for ColumnarScan {
    type Item = Result<ColumnarBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(component) = self.memory.pop_front() {
            if let Some(batch) = self.next_memory(component) {
                return Some(Ok(batch));
            }
        }
        if !self.staging.is_empty() {
            match self.next_staging() {
                Ok(Some(batch)) => return Some(Ok(batch)),
                Ok(None) => (),
                Err(error) => {
                    self.components.clear();
                    return Some(Err(error));
                }
            }
        }
        while !self.components.is_empty() {
            match self.next_disk() {
                Ok(Some(batch)) => return Some(Ok(batch)),
                Ok(None) => (),
                Err(error) => {
                    self.components.clear();
                    return Some(Err(error));
                }
            }
        }
        None
    }
}

fn entry_batch(
    schema: &ColumnarSchema,
    options: ColumnarScanOptions<'_>,
    entries: &[&Entry],
) -> Result<Option<ColumnarBatch>> {
    let (min, max) = options.filter_bounds;
    let mut fields = vec![&[][..]; schema.columns.len()];
    let mut columns = vec![Vec::new(); options.projected_columns.len()];
    let sequence_requested = options.projected_columns.contains(&SEQUENCE_COLUMN);
    let mut seqs = Vec::new();
    let mut rows = 0;
    for entry in entries {
        schema.split(entry.value.as_ref().unwrap(), |i, field| fields[i] = field)?;
        if min.is_some() || max.is_some() {
            let value = schema.filter_column.map_or(entry.filter, |i| {
                Some(i64::from_le_bytes(fields[i].try_into().unwrap()))
            });
            if value.is_none_or(|value| {
                min.is_some_and(|lo| value < lo) || max.is_some_and(|hi| value > hi)
            }) {
                continue;
            }
        }
        let field = |i| {
            if i == PRIMARY_KEY_COLUMN {
                entry.key.as_slice()
            } else {
                fields[i]
            }
        };
        if options
            .eq_filters
            .iter()
            .any(|&(i, expected)| field(i) != expected)
        {
            continue;
        }
        if sequence_requested {
            seqs.push(entry.seq.to_le_bytes());
        }
        for (column, &i) in columns.iter_mut().zip(options.projected_columns) {
            if i != SEQUENCE_COLUMN {
                column.push(field(i));
            }
        }
        rows += 1;
    }
    if rows == 0 {
        return Ok(None);
    }
    let columns = columns
        .into_iter()
        .zip(options.projected_columns)
        .map(|(values, &i)| {
            let (kind, bytes) = match schema.column_type(i).unwrap() {
                ColumnType::Int64 if i == SEQUENCE_COLUMN => {
                    (ColumnType::Int64, seqs.iter().flatten().copied().collect())
                }
                ColumnType::Int64 => (
                    ColumnType::Int64,
                    values.into_iter().flatten().copied().collect(),
                ),
                _ => (ColumnType::Bytes, pack_bytes(values.into_iter())?),
            };
            ColumnChunk::decode(kind, rows, Arc::new(bytes), None)
        })
        .collect::<Result<_>>()?;
    Ok(Some(ColumnarBatch {
        selection: (0..rows as u32).collect(),
        columns,
    }))
}

#[cfg(test)]
mod membatch_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnType, CompactionConfig};
    use std::collections::BTreeMap;
    use std::sync::mpsc;

    pub(super) fn tuple(time: i64, category: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut value = time.to_le_bytes().to_vec();
        crate::format::put_bytes(&mut value, category);
        value.extend_from_slice(payload);
        value
    }

    fn check(db: &DB, model: &BTreeMap<Vec<u8>, Vec<u8>>, seed: u64) {
        let bounds = match seed % 4 {
            0 => (None, None),
            1 => (Some(-10), Some(10)),
            2 => (None, Some(0)),
            _ => (Some(10), None),
        };
        let eq = if seed & 4 != 0 {
            &[(1, &b"post"[..])][..]
        } else {
            &[]
        };
        let projection = if seed & 8 == 0 {
            &[PRIMARY_KEY_COLUMN, 2, 0, 1][..]
        } else {
            &[1, 0, PRIMARY_KEY_COLUMN, 1][..]
        };
        let options = ColumnarScanOptions {
            projected_columns: projection,
            filter_bounds: bounds,
            eq_filters: eq,
            fill_cache: false,
        };
        let schema = db.inner.config.columnar_schema.as_ref().unwrap();
        let mut expected = Vec::new();
        for (key, tuple) in model {
            let mut fields = [&[][..]; 3];
            schema.split(tuple, |i, field| fields[i] = field).unwrap();
            let time = i64::from_le_bytes(fields[0].try_into().unwrap());
            if bounds.0.is_none_or(|lo| time >= lo)
                && bounds.1.is_none_or(|hi| time <= hi)
                && eq.iter().all(|&(i, value)| fields[i] == value)
            {
                expected.push(
                    projection
                        .iter()
                        .map(|&i| {
                            if i == PRIMARY_KEY_COLUMN {
                                key.clone()
                            } else {
                                fields[i].to_vec()
                            }
                        })
                        .collect::<Vec<_>>(),
                );
            }
        }
        expected.sort_unstable();
        let mut scan = db.scan_columnar(options).unwrap();
        let mut actual = collect(&mut scan);
        actual.sort_unstable();
        assert_eq!(actual, expected);
        if !projection.contains(&2) {
            assert_eq!(scan.stats().column_bytes_read[2], 0);
        }
    }

    pub(super) fn collect(scan: &mut ColumnarScan) -> Vec<Vec<Vec<u8>>> {
        let mut actual = Vec::new();
        for batch in scan {
            let batch = batch.unwrap();
            for row in batch.selection {
                actual.push(
                    batch
                        .columns
                        .iter()
                        .map(|c| c.value(row as usize).to_vec())
                        .collect(),
                );
            }
        }
        actual
    }

    #[test]
    fn columnar_merge_free_scan_matches_reference_under_churn_and_compaction() {
        let root = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            max_imm_memtables: 3,
            sync_wal: false,
            bg_io_bandwidth_mb_per_sec: Some(3.0),
            bitmap_concurrency: Some(BitmapConcurrencyMode::SideFile),
            columnar_schema: Some(ColumnarSchema {
                columns: vec![ColumnType::Int64, ColumnType::DictBytes, ColumnType::Bytes],
                stripe_rows: 73, // Intentionally cross unaligned bitmap words.
                filter_column: Some(0),
            }),
            compaction: CompactionConfig {
                l0_compaction_trigger: 2,
                ..CompactionConfig::default()
            },
            ..EngineConfig::default()
        };
        let db = DB::open(root.path(), config.clone()).unwrap();
        let old = tuple(0, b"post", b"old");
        db.put(b"", &old).unwrap();
        db.flush().unwrap();
        let mut model = BTreeMap::from([(Vec::new(), old)]);
        for i in 0..600u16 {
            let key = i.to_be_bytes();
            let value = tuple(i64::from(i % 40) - 20, b"post", &[b'x'; 1400]);
            db.put(&key, &value).unwrap();
            model.insert(key.to_vec(), value);
        }
        db.flush().unwrap();
        let output = crate::sstable::path(root.path(), 3);
        let deadline = Instant::now() + Duration::from_secs(10);
        while output.metadata().map_or(true, |meta| meta.len() == 0) {
            assert!(
                Instant::now() < deadline,
                "compaction did not start writing"
            );
            thread::yield_now();
        }
        let mut original = db
            .scan_columnar(ColumnarScanOptions {
                projected_columns: &[PRIMARY_KEY_COLUMN, 2],
                ..ColumnarScanOptions::default()
            })
            .unwrap();

        // Overwrite an entry already copied by the running compaction. Freeze
        // that write, then overwrite it again in the active memtable.
        let middle = tuple(-100, b"other", &[b'y'; 800_000]);
        db.put(b"", &middle).unwrap();
        db.inner
            .freeze(
                &mut db.inner.write_lock.lock(),
                crate::memory_pool::FlushReason::Explicit,
            )
            .unwrap();
        let newest = tuple(100, b"post", b"new");
        db.put(b"", &newest).unwrap();
        model.insert(Vec::new(), newest);
        assert!(db.inner.state.lock().immutable.front().is_some());
        check(&db, &model, 0);
        let before = collect(&mut original);
        assert_eq!(
            before
                .iter()
                .filter(|row| row[0].is_empty())
                .collect::<Vec<_>>(),
            [&vec![Vec::new(), b"old".to_vec()]]
        );
        db.wait_for_compaction().unwrap();
        assert!(db.bitmap_stats().side_mutations > 0);
        assert!(db.bitmap_stats().side_transfers > 0);

        let read_payload = |filter_bounds| {
            let mut scan = db
                .scan_columnar(ColumnarScanOptions {
                    projected_columns: &[2],
                    filter_bounds,
                    ..ColumnarScanOptions::default()
                })
                .unwrap();
            let rows = scan
                .by_ref()
                .map(|batch| batch.unwrap().selection.len())
                .sum::<usize>();
            (rows, scan.stats().column_bytes_read[2])
        };
        let (all, all_bytes) = read_payload((None, None));
        let (early, early_bytes) = read_payload((Some(-20), Some(-20)));
        assert_eq!(all, model.len());
        assert_eq!(early, 15);
        assert!(early_bytes > 0 && early_bytes < all_bytes / 2);

        // Random writes, deletes and scans with reproducible input. A scan
        // pinned on a second thread also spans all concurrent mutations.
        let pinned_model = model.clone();
        let pinned = db
            .scan_columnar(ColumnarScanOptions {
                projected_columns: &[PRIMARY_KEY_COLUMN, 2],
                ..ColumnarScanOptions::default()
            })
            .unwrap();
        let (resume, paused) = mpsc::channel();
        let reader = thread::spawn(move || {
            paused.recv_timeout(Duration::from_secs(30)).unwrap();
            let mut scan = pinned;
            let mut rows = collect(&mut scan);
            rows.sort_unstable();
            let expected: Vec<_> = pinned_model
                .into_iter()
                .map(|(key, tuple)| {
                    let len = u32::from_le_bytes(tuple[8..12].try_into().unwrap()) as usize;
                    vec![key, tuple[12 + len..].to_vec()]
                })
                .collect();
            assert_eq!(rows, expected);
        });
        let mut rng = 0x21_8c_91_d4_eb_72_56_11u64;
        for i in 0..1200u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let key = ((rng >> 10) as u16 % 720).to_be_bytes();
            if rng.is_multiple_of(5) {
                db.delete(&key).unwrap();
                model.remove(key.as_slice());
            } else {
                let category = if rng & 1 == 0 {
                    &b"post"[..]
                } else {
                    &b"other"[..]
                };
                let value = tuple((rng >> 20) as i64 % 90 - 45, category, &rng.to_le_bytes());
                db.put(&key, &value).unwrap();
                model.insert(key.to_vec(), value);
            }
            if i % 89 == 0 {
                db.flush().unwrap();
            }
            if i % 23 == 0 {
                check(&db, &model, rng);
            }
        }
        resume.send(()).unwrap();
        reader.join().unwrap();
        db.close().unwrap();
        let db = DB::open(root.path(), config).unwrap();
        db.wait_for_compaction().unwrap();
        for seed in 0..16 {
            check(&db, &model, seed);
        }

        let mut pruned = db
            .scan_columnar(ColumnarScanOptions {
                projected_columns: &[2],
                eq_filters: &[(1, b"missing")],
                ..ColumnarScanOptions::default()
            })
            .unwrap();
        assert!(pruned.next().is_none());
        assert_eq!(pruned.stats().stripes_pruned, pruned.stats().stripes_total);
        assert_eq!(pruned.stats().primary_block_reads, 0);

        let mut cached = db
            .scan_columnar(ColumnarScanOptions {
                projected_columns: &[1],
                fill_cache: true,
                ..ColumnarScanOptions::default()
            })
            .unwrap();
        let expected = collect(&mut cached);
        let reads = cached.stats().primary_block_reads;
        assert!(reads > 0);
        let mut cached = db
            .scan_columnar(ColumnarScanOptions {
                projected_columns: &[1],
                fill_cache: true,
                ..ColumnarScanOptions::default()
            })
            .unwrap();
        assert_eq!(collect(&mut cached), expected);
        assert_eq!(cached.stats().primary_block_reads, 0);
        let mut bypass = db
            .scan_columnar(ColumnarScanOptions {
                projected_columns: &[1],
                ..ColumnarScanOptions::default()
            })
            .unwrap();
        assert_eq!(collect(&mut bypass), expected);
        assert_eq!(bypass.stats().primary_block_reads, reads);
    }

    #[test]
    fn partitioned_scans_keep_one_live_snapshot_across_memtable_and_sstables() {
        let root = tempfile::tempdir().unwrap();
        let config = EngineConfig {
            sync_wal: false,
            bitmap_concurrency: Some(BitmapConcurrencyMode::SideFile),
            columnar_schema: Some(ColumnarSchema {
                columns: vec![ColumnType::Int64, ColumnType::DictBytes, ColumnType::Bytes],
                filter_column: Some(0),
                stripe_rows: 2,
            }),
            inverted_index: Some(InvertedIndexConfig::new(Arc::new(|value, emit| {
                let payload = std::str::from_utf8(&value[13..]).unwrap();
                payload.split_ascii_whitespace().for_each(emit);
            }))),
            compaction: CompactionConfig {
                l0_compaction_trigger: 8,
                ..CompactionConfig::default()
            },
            ..EngineConfig::default()
        };
        let db = DB::open(root.path(), config).unwrap();
        for rows in [
            [
                (b"a", 1, &b"match old"[..]),
                (b"b", 2, &b"match delete"[..]),
            ],
            [(b"c", 3, &b"match disk"[..]), (b"d", 4, &b"other"[..])],
            [
                (b"e", 5, &b"match later"[..]),
                (b"f", 0, &b"match pruned"[..]),
            ],
        ] {
            for (key, number, payload) in rows {
                db.put(key, &tuple(number, b"x", payload)).unwrap();
            }
            db.flush().unwrap();
        }
        db.put(b"a", &tuple(7, b"x", b"match new")).unwrap();
        db.delete(b"b").unwrap();
        db.put(b"g", &tuple(8, b"x", b"match memory")).unwrap();
        assert_eq!(db.inner.state.lock().version.levels[0].len(), 3);
        assert!(db.bitmap_stats().mutations > 0 || db.bitmap_stats().side_mutations > 0);

        let options = ColumnarScanOptions {
            projected_columns: &[PRIMARY_KEY_COLUMN, 0, 2],
            filter_bounds: (Some(1), None),
            eq_filters: &[(1, b"x")],
            fill_cache: true,
        };
        let query = InvertedQuery::Term("match".into());
        let snapshots = [0, 1, 2, 4, 8].map(|partitions| {
            let columnar = db.scan_columnar_partitions(options, partitions).unwrap();
            let inverted = db
                .query_inverted_partitions(&query, options, partitions)
                .unwrap();
            assert_eq!(columnar.len(), partitions.max(1));
            assert_eq!(inverted.len(), partitions.max(1));
            (columnar, inverted)
        });

        // Change the live masks and flush before consuming any partition.
        db.delete(b"c").unwrap();
        db.put(b"e", &tuple(21, b"x", b"replacement")).unwrap();
        db.put(b"g", &tuple(22, b"x", b"replacement")).unwrap();
        db.flush().unwrap();

        for (columnar, inverted) in snapshots {
            for (scans, keys, sum) in [(columnar, &b"acdeg"[..], 27), (inverted, &b"aceg"[..], 23)]
            {
                let mut rows = scans
                    .into_iter()
                    .rev()
                    .flat_map(|mut scan| collect(&mut scan))
                    .collect::<Vec<_>>();
                rows.sort_unstable();
                let expected = [
                    (b'a', 7i64, &b"match new"[..]),
                    (b'c', 3, &b"match disk"[..]),
                    (b'd', 4, &b"other"[..]),
                    (b'e', 5, &b"match later"[..]),
                    (b'g', 8, &b"match memory"[..]),
                ]
                .into_iter()
                .filter(|(key, _, _)| keys.contains(key))
                .map(|(key, value, payload)| {
                    vec![vec![key], value.to_le_bytes().to_vec(), payload.to_vec()]
                })
                .collect::<Vec<_>>();
                assert_eq!(rows, expected);
                assert_eq!(
                    rows.iter()
                        .map(|row| i64::from_le_bytes(row[1].as_slice().try_into().unwrap()))
                        .sum::<i64>(),
                    sum
                );
            }
        }
    }

    #[test]
    fn packed_rows_remain_readable_during_pax_conversion() {
        let root = tempfile::tempdir().unwrap();
        let row = EngineConfig {
            sync_wal: false,
            bitmap_concurrency: Some(BitmapConcurrencyMode::SideFile),
            compaction: CompactionConfig {
                l0_compaction_trigger: 2,
                ..CompactionConfig::default()
            },
            ..EngineConfig::default()
        };
        let config = EngineConfig {
            columnar_schema: Some(ColumnarSchema {
                columns: vec![ColumnType::Int64, ColumnType::DictBytes, ColumnType::Bytes],
                filter_column: Some(0),
                stripe_rows: 401,
            }),
            ..row.clone()
        };
        let db = DB::open(root.path(), row).unwrap();
        db.put(b"legacy", &tuple(10, b"post", b"legacy")).unwrap();
        db.close().unwrap();

        let db = DB::open(root.path(), config.clone()).unwrap();
        check(
            &db,
            &BTreeMap::from([(b"legacy".to_vec(), tuple(10, b"post", b"legacy"))]),
            1,
        );
        let mut model = BTreeMap::from([(b"legacy".to_vec(), tuple(20, b"post", b"updated"))]);
        db.put(b"legacy", &model[b"legacy".as_slice()]).unwrap();
        for index in 0..330u16 {
            let key = index.to_be_bytes();
            let category = index.to_le_bytes(); // Forces a u16 dictionary code.
            let value = tuple(5, &category, b"distinct");
            db.put(&key, &value).unwrap();
            model.insert(key.to_vec(), value);
        }
        db.flush().unwrap();
        db.wait_for_compaction().unwrap();
        for seed in 0..16 {
            check(&db, &model, seed);
        }
        assert_eq!(
            db.get(b"legacy").unwrap(),
            Some(model[b"legacy".as_slice()].clone())
        );
        db.close().unwrap();
        let db = DB::open(root.path(), config).unwrap();
        let projected = db
            .multi_get_columnar(&[&329u16.to_be_bytes(), b"legacy"], 500, &[1])
            .unwrap();
        assert_eq!(
            projected.values[0].as_ref().unwrap().fields().next(),
            Some(329u16.to_le_bytes().as_ref())
        );
        assert_eq!(
            projected.values[1].as_ref().unwrap().fields().next(),
            Some(b"post".as_slice())
        );
        assert_eq!(projected.column_stats.column_bytes_read[2], 0);
    }
}
