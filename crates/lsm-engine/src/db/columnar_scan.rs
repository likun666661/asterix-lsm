use super::*;
use crate::columnar::{ColumnChunk, ColumnType, pack_bytes};
use crate::{
    ColumnarBatch, ColumnarScanOptions, ColumnarScanStats, ColumnarSchema, PRIMARY_KEY_COLUMN,
    SEQUENCE_COLUMN,
};

struct Component {
    table: Arc<Table>,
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
    memory: VecDeque<ColumnarBatch>,
    components: VecDeque<Component>,
    stripe: usize,
    stats: ColumnarScanStats,
}

impl DB {
    pub fn scan_columnar(&self, options: ColumnarScanOptions<'_>) -> Result<ColumnarScan> {
        let inner = &self.inner;
        let schema = inner
            .config
            .columnar_schema
            .as_ref()
            .ok_or(Error::InvalidConfig(
                "columnar scan requires a columnar schema",
            ))?;
        let bounds = options.filter_bounds;
        if ((bounds.0.is_some() || bounds.1.is_some()) && schema.filter_column.is_none())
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
        let mut stats = ColumnarScanStats {
            column_bytes_read: vec![0; schema.columns.len()],
            ..ColumnarScanStats::default()
        };
        let empty = bounds.0.zip(bounds.1).is_some_and(|(lo, hi)| lo > hi);
        let (active, immutable, pending, components) = {
            // Snapshot the bitmap words under the same lock that publishes
            // writes and versions. Later bitmap mutations cannot hide rows
            // whose replacements are outside this scan's snapshot.
            let state = inner.state.lock();
            let mut components = VecDeque::new();
            for table in state.version.levels.iter().flatten() {
                stats.components_total += 1;
                stats.stripes_total += table.pax_stripe_count() as u64;
                if empty || (table.pax.is_some() && !table.meta.zone().overlaps(bounds.0, bounds.1))
                {
                    stats.components_pruned += 1;
                    stats.stripes_pruned += table.pax_stripe_count() as u64;
                } else {
                    components.push_back(Component {
                        table: Arc::clone(table),
                        deleted: table.bitmap.get().unwrap().snapshot(),
                    });
                }
            }
            let mem_count = state.immutable.len() as u64 + u64::from(state.active.len() > 0);
            stats.components_total += mem_count;
            if empty {
                stats.components_pruned += mem_count;
                (Vec::new(), VecDeque::new(), BTreeSet::new(), components)
            } else {
                (
                    state
                        .active
                        .latest()
                        .filter(|entry| state.pending.contains(&entry.seq))
                        .cloned()
                        .collect::<Vec<_>>(),
                    state.immutable.clone(),
                    state.pending.clone(),
                    components,
                )
            }
        };
        let mut memory = VecDeque::new();
        let entries = active.iter().chain(immutable.iter().flat_map(|frozen| {
            frozen
                .table
                .latest()
                .filter(|entry| pending.contains(&entry.seq))
        }));
        let mut chunk = Vec::new();
        let mut size = 0;
        for entry in entries {
            if chunk.len() == schema.stripe_rows
                || (!chunk.is_empty() && size + entry.encoded_size() > 8 << 20)
            {
                memory.extend(entry_batch(schema, options, &chunk)?);
                chunk.clear();
                size = 0;
            }
            chunk.push(entry);
            size += entry.encoded_size();
        }
        memory.extend(entry_batch(schema, options, &chunk)?);
        Ok(ColumnarScan {
            schema: schema.clone(),
            projection: options.projected_columns.to_vec(),
            bounds,
            equality: options
                .eq_filters
                .iter()
                .map(|(column, value)| (*column, value.to_vec()))
                .collect(),
            cache: options.fill_cache.then(|| Arc::clone(&inner.cache)),
            memory,
            components,
            stripe: 0,
            stats,
        })
    }
}

impl ColumnarScan {
    pub fn stats(&self) -> &ColumnarScanStats {
        &self.stats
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
        if table.pax.is_some() {
            let slot = self.stripe;
            self.stripe += 1;
            let batch = table.pax_scan_stripe(
                slot,
                options,
                &component.deleted,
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
        let reads = Cell::new(0);
        let (block, first) = table.row_block_for_scan(slot, self.cache.as_deref(), &reads)?;
        self.stats.primary_block_reads += reads.get();
        let mut rows = Vec::with_capacity(block.entries().len());
        for (i, entry) in block.entries().iter().enumerate() {
            let pos = first as usize + i;
            let deleted = component.deleted[pos / 64] & (1 << (pos % 64)) != 0;
            self.stats.bitmap_entries_skipped += u64::from(deleted);
            if reads.get() != 0
                && let Some(value) = &entry.value
            {
                self.schema.split(value, |i, field| {
                    self.stats.column_bytes_read[i] += field.len() as u64
                })?;
            }
            if !deleted && entry.value.is_some() {
                rows.push(entry);
            }
        }
        let batch = entry_batch(&self.schema, options, &rows)?;
        if self.stripe == table.block_count() {
            self.components.pop_front();
            self.stripe = 0;
        }
        Ok(batch)
    }
}

impl Iterator for ColumnarScan {
    type Item = Result<ColumnarBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(batch) = self.memory.pop_front() {
            return Some(Ok(batch));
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
        if let Some(i) = schema.filter_column {
            let value = i64::from_le_bytes(fields[i].try_into().unwrap());
            if min.is_some_and(|lo| value < lo) || max.is_some_and(|hi| value > hi) {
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
mod tests {
    use super::*;
    use crate::{ColumnType, CompactionConfig};
    use std::collections::BTreeMap;
    use std::sync::mpsc;

    fn tuple(time: i64, category: &[u8], payload: &[u8]) -> Vec<u8> {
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

    fn collect(scan: &mut ColumnarScan) -> Vec<Vec<Vec<u8>>> {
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
                &mut db.inner.state.lock(),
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
