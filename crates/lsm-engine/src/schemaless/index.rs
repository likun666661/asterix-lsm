//! Primary-key membership and ordered scalar secondary indexes for an AMAX snapshot.

use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use super::{JsonValue, Leaf, PathStep, Table};
use crate::{BatchWrite, CompactionConfig, DB, EngineConfig, Error, Result, db::MAX_KEY};

pub struct PrimaryKeyIndex {
    store: IndexStore,
}

impl PrimaryKeyIndex {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            store: IndexStore::open(dir.as_ref())?,
        })
    }

    pub fn contains(&self, pk: &[u8]) -> Result<bool> {
        Ok(self.store.db.get(pk)?.is_some())
    }

    pub fn put(&self, pk: &[u8]) -> Result<()> {
        self.store.db.put(pk, b"")
    }

    pub fn put_batch(&self, keys: &[&[u8]]) -> Result<()> {
        self.store.write(keys.iter().map(|&pk| (pk, true)))
    }

    pub fn delete(&self, pk: &[u8]) -> Result<()> {
        self.store.db.delete(pk)
    }

    pub fn flush(&self) -> Result<()> {
        self.store.db.flush()
    }

    pub fn compact(&self) -> Result<()> {
        self.store.compact()
    }

    /// Bytes in the current on-disk SSTables.
    pub fn disk_bytes(&self) -> u64 {
        self.store.db.sstable_bytes()
    }
}

pub struct Int64SecondaryIndex {
    store: IndexStore,
}

impl Int64SecondaryIndex {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            store: IndexStore::open(dir.as_ref())?,
        })
    }

    pub fn insert(&self, value: i64, pk: &[u8]) -> Result<()> {
        self.store.db.put(&encode_key(value, pk), b"")
    }

    pub fn insert_batch(&self, entries: &[(i64, &[u8])]) -> Result<()> {
        let keys: Vec<_> = entries
            .iter()
            .map(|&(value, pk)| encode_key(value, pk))
            .collect();
        self.store
            .write(keys.iter().map(|key| (key.as_slice(), true)))
    }

    pub fn delete(&self, value: i64, pk: &[u8]) -> Result<()> {
        self.store.db.delete(&encode_key(value, pk))
    }

    /// Scan inclusive scalar bounds in secondary-key order, breaking ties by PK.
    pub fn range_scan_pks(&self, lo: i64, hi: i64) -> Result<Vec<Vec<u8>>> {
        let mut pks = Vec::new();
        self.visit_range(lo, hi, |_, pk| pks.push(pk))?;
        Ok(pks)
    }

    pub fn visit_range(&self, lo: i64, hi: i64, mut visit: impl FnMut(i64, Vec<u8>)) -> Result<()> {
        if lo > hi {
            return Ok(());
        }
        let start = encode_i64(lo);
        let end = hi.checked_add(1).map(encode_i64);
        // The all-ones prefix encodes i64::MAX. Appending more bytes than
        // any writable key gives even this final prefix an exclusive bound.
        let terminal;
        let end = if let Some(end) = &end {
            end.as_slice()
        } else {
            terminal = vec![u8::MAX; MAX_KEY + 1];
            &terminal
        };
        self.store
            .db
            .visit_range_versioned(&start, end, |mut key, _, _| {
                let bytes = key
                    .first_chunk::<8>()
                    .ok_or_else(|| crate::error::corrupt("short AMAX secondary index key"))?;
                let value = (u64::from_be_bytes(*bytes) ^ (1 << 63)) as i64;
                // Reuse the scan key allocation for its PK suffix.
                key.copy_within(8.., 0);
                key.truncate(key.len() - 8);
                visit(value, key);
                Ok(())
            })
    }

    pub fn flush(&self) -> Result<()> {
        self.store.db.flush()
    }

    pub fn compact(&self) -> Result<()> {
        self.store.compact()
    }

    /// Bytes in the current on-disk SSTables.
    pub fn disk_bytes(&self) -> u64 {
        self.store.db.sstable_bytes()
    }

    pub fn clear_cache(&self) {
        self.store.db.clear_block_cache();
    }
}

struct IndexStore {
    db: DB,
}

impl IndexStore {
    fn open(dir: &Path) -> Result<Self> {
        let config = EngineConfig {
            bloom_bits_per_key: 10,
            compaction: CompactionConfig {
                l0_compaction_trigger: 1,
                ..CompactionConfig::default()
            },
            ..EngineConfig::default()
        };
        Ok(Self {
            db: DB::open(dir, config)?,
        })
    }

    fn write<'a>(&self, entries: impl Iterator<Item = (&'a [u8], bool)>) -> Result<()> {
        let writes: Vec<_> = entries
            .map(|(key, live)| BatchWrite {
                key,
                value: live.then_some(b"".as_slice()),
                filter_key: None,
                old_filter_key: None,
                previous: None,
            })
            .collect();
        self.db.write_batch(&writes)?;
        Ok(())
    }

    fn compact(&self) -> Result<()> {
        self.db.flush()?;
        self.db.wait_for_compaction()
    }
}

fn encode_i64(value: i64) -> [u8; 8] {
    (value as u64 ^ (1 << 63)).to_be_bytes()
}

fn encode_key(value: i64, pk: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + pk.len());
    key.extend_from_slice(&encode_i64(value));
    key.extend_from_slice(pk);
    key
}

#[derive(Clone, Copy)]
pub enum IndexProjection<'a> {
    NonNull(&'a [&'a [PathStep]]),
    FullDocument,
}

#[derive(Default, Debug)]
pub struct IndexQueryResult {
    pub counts: Vec<usize>,
    /// Documents are identified by their physical row ID in this table.
    pub documents: Vec<(u64, JsonValue)>,
    pub matched_rows: usize,
    pub touched_leaves: usize,
    pub total_leaves: usize,
    pub index_scan_ms: f64,
    pub sort_ms: f64,
    pub primary_ms: f64,
    pub total_ms: f64,
    pub amax_preads: u64,
    pub amax_bytes_read: u64,
    pub amax_key_seq_bytes: u64,
}

/// Scan the index column, then materialize only matching live ordinals.
pub fn query_full_scan(
    table: &Table,
    index_path: &[PathStep],
    lo: i64,
    hi: i64,
    projection: IndexProjection<'_>,
) -> Result<IndexQueryResult> {
    let mut query = Query::new(table, projection);
    let primary = Instant::now();
    for leaf in table.leaves() {
        if !leaf.zero.may_contain_int(index_path, Some(lo), Some(hi)) {
            continue;
        }
        query.result.touched_leaves += 1;
        let rows = leaf.filter_int64(index_path, Some(lo), Some(hi))?;
        let rows: Vec<_> = rows
            .into_iter()
            .filter(|&row| leaf.is_live(row.into()))
            .collect();
        query.evaluate(leaf, &rows)?;
    }
    Ok(query.finish(primary))
}

/// Probe each PK in secondary-key order and evaluate it immediately.
pub fn query_naive_unsorted(
    table: &Table,
    sec_idx: &Int64SecondaryIndex,
    projection: IndexProjection<'_>,
    lo: i64,
    hi: i64,
) -> Result<IndexQueryResult> {
    let mut query = Query::new(table, projection);
    let keys = query.scan(sec_idx, lo, hi)?;
    let primary = Instant::now();
    let mut visited = vec![false; table.leaves().len()];
    for key in keys {
        if let Some((index, hit)) = table.lookup_key(&key)? {
            let leaf = &table.leaves()[index];
            query.result.touched_leaves += usize::from(!visited[index]);
            visited[index] = true;
            if hit.live && leaf.is_live(hit.ordinal) {
                query.evaluate(leaf, &[hit.ordinal as u16])?;
            }
        }
    }
    Ok(query.finish(primary))
}

/// Sort matching PKs, probe each candidate leaf once, then evaluate its batch.
pub fn query_sorted_batched(
    table: &Table,
    sec_idx: &Int64SecondaryIndex,
    projection: IndexProjection<'_>,
    lo: i64,
    hi: i64,
) -> Result<IndexQueryResult> {
    let mut query = Query::new(table, projection);
    let keys = query.scan(sec_idx, lo, hi)?;
    let sort = Instant::now();
    let mut keys: Vec<_> = keys.iter().map(Vec::as_slice).collect();
    keys.sort_unstable();
    query.result.sort_ms = millis(sort);
    let primary = Instant::now();
    table.visit_sorted_keys(&keys, |index, hits| {
        query.result.touched_leaves += 1;
        let rows: Vec<_> = hits
            .into_iter()
            .map(|(_, hit)| hit.ordinal as u16)
            .collect();
        query.evaluate(&table.leaves()[index], &rows)
    })?;
    Ok(query.finish(primary))
}

struct Query<'a> {
    table: &'a Table,
    projection: IndexProjection<'a>,
    start: Instant,
    before: Reads,
    result: IndexQueryResult,
}

impl<'a> Query<'a> {
    fn new(table: &'a Table, projection: IndexProjection<'a>) -> Self {
        Self {
            table,
            projection,
            start: Instant::now(),
            before: Reads::snapshot(table),
            result: IndexQueryResult {
                total_leaves: table.leaves().len(),
                counts: match projection {
                    IndexProjection::NonNull(paths) => vec![0; paths.len()],
                    IndexProjection::FullDocument => Vec::new(),
                },
                ..IndexQueryResult::default()
            },
        }
    }

    fn scan(&mut self, index: &Int64SecondaryIndex, lo: i64, hi: i64) -> Result<Vec<Vec<u8>>> {
        let start = Instant::now();
        let keys = index.range_scan_pks(lo, hi)?;
        self.result.index_scan_ms = millis(start);
        Ok(keys)
    }

    fn evaluate(&mut self, leaf: &Leaf, rows: &[u16]) -> Result<()> {
        self.result.matched_rows += rows.len();
        match self.projection {
            IndexProjection::NonNull(paths) => {
                let counts = leaf.count_non_null_selected(paths, Some(rows))?;
                for (total, count) in self.result.counts.iter_mut().zip(counts) {
                    *total += count;
                }
            }
            IndexProjection::FullDocument => {
                let rows: Vec<_> = rows.iter().copied().map(usize::from).collect();
                for (row, value) in rows.iter().zip(leaf.assemble(&rows)?) {
                    let value =
                        value.ok_or_else(|| crate::error::corrupt("missing AMAX query row"))?;
                    self.result
                        .documents
                        .push((leaf.zero.first_pos + *row as u64, value));
                }
            }
        }
        Ok(())
    }

    fn finish(mut self, primary: Instant) -> IndexQueryResult {
        self.result.primary_ms = millis(primary);
        let reads = self.before.delta(self.table);
        self.result.total_ms = millis(self.start);
        self.result.amax_preads = reads.preads;
        self.result.amax_bytes_read = reads.bytes;
        self.result.amax_key_seq_bytes = reads.key_bytes;
        self.result
    }
}

struct Reads {
    preads: u64,
    bytes: u64,
    key_bytes: u64,
}

impl Reads {
    fn snapshot(table: &Table) -> Self {
        Self {
            preads: table.pread_count(),
            bytes: table.pread_bytes(),
            key_bytes: table.leaves().iter().map(Leaf::key_seq_bytes_read).sum(),
        }
    }

    fn delta(&self, table: &Table) -> Self {
        let after = Self::snapshot(table);
        Self {
            preads: after.preads - self.preads,
            bytes: after.bytes - self.bytes,
            key_bytes: after.key_bytes - self.key_bytes,
        }
    }
}

#[derive(Default, Debug)]
pub struct UpsertMaintenanceStats {
    pub ops: usize,
    pub fresh_inserts: usize,
    pub updates_found: usize,
    pub anti_matter_emitted: usize,
    pub pki_probes: usize,
    pub pki_hits: usize,
    pub amax_key_lookups: usize,
    pub amax_preads: u64,
    pub amax_bytes_read: u64,
    pub amax_key_seq_bytes: u64,
    pub wall_ms: f64,
}

#[derive(Debug)]
pub struct UpsertMaintenanceResult {
    pub stats: UpsertMaintenanceStats,
    pub anti_matter: Vec<(i64, Vec<u8>)>,
}

/// Maintain the indexes for one batch against a compacted AMAX snapshot.
/// The caller serializes writers and supplies the matching AMAX snapshot and
/// membership index for each new batch. Within a batch, subsequent writes to
/// the same PK observe its preceding timestamp.
///
/// Secondary changes commit in one WAL group before membership is published.
/// If membership publication fails, retry the same batch against the same
/// snapshot. Reapplying its secondary mutations yields the same final postings.
pub fn maintain_int64_upserts(
    table: &Table,
    secondary: &Int64SecondaryIndex,
    pki: Option<&PrimaryKeyIndex>,
    index_path: &[PathStep],
    upserts: &[(&[u8], i64)],
) -> Result<UpsertMaintenanceResult> {
    if index_path.contains(&PathStep::Each) {
        return Err(Error::InvalidConfig(
            "AMAX secondary index requires a scalar path",
        ));
    }
    let start = Instant::now();
    let before = Reads::snapshot(table);
    let mut stats = UpsertMaintenanceStats {
        ops: upserts.len(),
        ..Default::default()
    };
    let mut anti_matter = Vec::new();
    let mut pending = HashMap::with_capacity(upserts.len());
    let mut writes = Vec::with_capacity(upserts.len());
    for &(pk, new) in upserts {
        let maybe_present = if let Some(pki) = pki {
            stats.pki_probes += 1;
            let found = pki.contains(pk)?;
            stats.pki_hits += usize::from(found);
            found
        } else {
            true
        };
        let base_hit = if maybe_present {
            stats.amax_key_lookups += 1;
            table.lookup_key(pk)?
        } else {
            None
        };
        let previous = if let Some(old) = pending.insert(pk, new) {
            Some(Some(old))
        } else {
            match base_hit {
                Some((idx, hit)) if hit.live && table.leaves()[idx].is_live(hit.ordinal) => {
                    Some(table.leaves()[idx].read_int64_row(index_path, hit.ordinal)?)
                }
                _ => None,
            }
        };
        if let Some(old) = previous {
            stats.updates_found += 1;
            if let Some(old) = old {
                anti_matter.push((old, pk.to_vec()));
                writes.push((encode_key(old, pk), false));
            }
        } else {
            stats.fresh_inserts += 1;
        }
        writes.push((encode_key(new, pk), true));
    }
    secondary
        .store
        .write(writes.iter().map(|(key, live)| (key.as_slice(), *live)))?;
    if let Some(pki) = pki {
        let keys: Vec<_> = pending.into_keys().collect();
        pki.put_batch(&keys)?;
    }
    let reads = before.delta(table);
    stats.anti_matter_emitted = anti_matter.len();
    stats.amax_preads = reads.preads;
    stats.amax_bytes_read = reads.bytes;
    stats.amax_key_seq_bytes = reads.key_bytes;
    stats.wall_ms = millis(start);
    Ok(UpsertMaintenanceResult { stats, anti_matter })
}

fn millis(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1e3
}
