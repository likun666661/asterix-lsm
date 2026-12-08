use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use lsm_engine::{
    BatchWrite, BitmapConcurrencyMode, BitmapStats, ColumnType, ColumnarScan, ColumnarScanOptions,
    ColumnarSchema, DB, EngineConfig, Error, InvertedIndexConfig, InvertedQuery, MetricsSnapshot,
    PRIMARY_KEY_COLUMN, Result, SEQUENCE_COLUMN,
};

use crate::predicate::DidSpan;
use crate::row::{BlueskyRow, RowRef, corrupt, utf8};

pub(crate) const END: &[u8] = b"\xff";
const BATCH_BYTES: usize = 256 << 10;
const LEGACY: &[u8] = b"bluesky-v1:mutable-bitmap\n";
const DIRTY: &[u8] = b"bluesky-v2:pax:dirty\n";
const CLEAN: &[u8] = b"bluesky-v2:pax:clean\n";

pub(crate) const TIME: usize = 0;
pub(crate) const DID: usize = 1;
pub(crate) const COLLECTION: usize = 2;
pub(crate) const KIND: usize = 3;
pub(crate) const OPERATION: usize = 4;
pub(crate) const RAW_JSON: usize = 5;

pub(crate) const SQL_COLUMNS: [usize; 7] = [
    PRIMARY_KEY_COLUMN,
    DID,
    COLLECTION,
    KIND,
    OPERATION,
    TIME,
    RAW_JSON,
];

/// A single-writer Bluesky table. Primary is authoritative on reopen. The
/// provider shares the dataset after replay, so SQL sees a quiescent live set.
pub struct BlueskyDataset {
    secondary_did: DB,
    pki: DB,
    primary: DB,
    healthy: bool,
    inverted: bool,
    root: PathBuf,
    _lock: File,
}

impl BlueskyDataset {
    pub fn open(root: impl AsRef<Path>, sync_wal: bool) -> Result<Self> {
        Self::open_with_inverted(root, sync_wal, None)
    }

    pub fn open_with_inverted(
        root: impl AsRef<Path>,
        sync_wal: bool,
        inverted_index: Option<InvertedIndexConfig>,
    ) -> Result<Self> {
        let root = root.as_ref();
        fs::create_dir_all(root)?;
        let root = root.canonicalize()?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("LOCK"))?;
        match lock.try_lock() {
            Ok(()) => (),
            Err(TryLockError::WouldBlock) => return Err(Error::Locked(root.to_path_buf())),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        let reconcile = match fs::read(root.join("DATASET")) {
            Ok(bytes) if bytes == CLEAN => false,
            Ok(bytes) if bytes == DIRTY || bytes == LEGACY => true,
            Ok(_) => return Err(Error::InvalidConfig("unrecognized Bluesky dataset format")),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                ["primary", "pki", "secondary_did"]
                    .iter()
                    .any(|tree| root.join(tree).exists())
            }
            Err(error) => return Err(error.into()),
        };
        // Before any tree can accept a write, durably invalidate clean close.
        write_marker(&root, DIRTY)?;
        let index = EngineConfig {
            sync_wal: false,
            max_imm_memtables: 2,
            ..EngineConfig::default()
        };
        let inverted = inverted_index.is_some();
        let primary = EngineConfig {
            inverted_index,
            sync_wal,
            columnar_schema: Some(ColumnarSchema {
                columns: vec![
                    ColumnType::Int64,
                    ColumnType::Bytes,
                    ColumnType::DictBytes,
                    ColumnType::DictBytes,
                    ColumnType::DictBytes,
                    ColumnType::Bytes,
                ],
                filter_column: Some(TIME),
                stripe_rows: 4096,
            }),
            bitmap_concurrency: Some(BitmapConcurrencyMode::SideFile),
            memtable_bytes: 16 << 20,
            block_cache_bytes: 256 << 20,
            ..index.clone()
        };
        let dataset = Self {
            primary: DB::open(root.join("primary"), primary)?,
            pki: DB::open(root.join("pki"), index.clone())?,
            secondary_did: DB::open(root.join("secondary_did"), index)?,
            healthy: true,
            inverted,
            root,
            _lock: lock,
        };
        if reconcile {
            dataset.reconcile_indexes()?;
        }
        Ok(dataset)
    }

    pub fn backfill_inverted_indexes(&mut self) -> Result<Vec<lsm_engine::inverted::IndexStats>> {
        self.check()?;
        self.primary.backfill_inverted_indexes()
    }

    pub(crate) fn has_inverted(&self) -> bool {
        self.inverted
    }

    pub(crate) fn query_inverted(
        &self,
        query: &InvertedQuery,
        options: ColumnarScanOptions<'_>,
    ) -> Result<ColumnarScan> {
        self.check()?;
        self.primary.query_inverted_with_options(query, options)
    }

    /// Apply an event using the AT-URI key already decoded from its envelope.
    pub fn apply(&mut self, row: &BlueskyRow) -> Result<()> {
        self.check()?;
        validate_row(row)?;
        let result = self.mutate(row);
        if result.is_err() {
            self.healthy = false;
        }
        result
    }

    fn mutate(&self, row: &BlueskyRow) -> Result<()> {
        let pk = row.pk.as_bytes();
        let previous = self.pki.get(pk)?.as_deref().map(sequence).transpose()?;
        let value = (row.operation != "delete").then(|| row.encode());
        let stamp = self.primary.write_versioned(
            pk,
            value.as_deref(),
            value.as_ref().map(|_| row.time_us),
            None,
            Some(previous),
        )?;
        self.update_indexes(row, stamp, value.is_some())
    }

    /// Commit a group in one authoritative WAL frame. Apply index writes only
    /// after the frame is durable. Recovery repairs any interrupted updates.
    pub fn apply_batch(&mut self, rows: &[BlueskyRow]) -> Result<()> {
        self.check()?;
        for row in rows {
            validate_row(row)?;
        }
        let result = self.mutate_batch(rows);
        if result.is_err() {
            self.healthy = false;
        }
        result
    }

    fn mutate_batch(&self, rows: &[BlueskyRow]) -> Result<()> {
        let keys: Vec<_> = rows.iter().map(|row| row.pk.as_bytes()).collect();
        let mut order: Vec<_> = (0..rows.len()).collect();
        order.sort_unstable_by_key(|&i| keys[i]);
        let sorted: Vec<_> = order.iter().map(|&i| keys[i]).collect();
        let (versions, _) = self.pki.multi_get_batched(&sorted, BATCH_BYTES, true)?;
        let mut previous = vec![None; rows.len()];
        for (i, stamp) in order.into_iter().zip(versions) {
            previous[i] = stamp.as_deref().map(sequence).transpose()?;
        }
        let values: Vec<_> = rows
            .iter()
            .map(|row| (row.operation != "delete").then(|| row.encode()))
            .collect();
        let writes: Vec<_> = rows
            .iter()
            .zip(&values)
            .zip(previous)
            .map(|((row, value), previous)| BatchWrite {
                key: row.pk.as_bytes(),
                value: value.as_deref(),
                filter_key: value.as_ref().map(|_| row.time_us),
                old_filter_key: None,
                previous: Some(previous),
            })
            .collect();
        let stamps = self.primary.write_batch(&writes)?;
        for ((row, stamp), value) in rows.iter().zip(stamps).zip(values) {
            self.update_indexes(row, stamp, value.is_some())?;
        }
        Ok(())
    }

    fn update_indexes(&self, row: &BlueskyRow, stamp: u64, live: bool) -> Result<()> {
        let pk = row.pk.as_bytes();
        if live {
            let stamp = stamp.to_le_bytes();
            self.pki.put(pk, &stamp)?;
            self.secondary_did
                .put(&secondary_key(&row.did, pk), &stamp)?;
        } else {
            self.pki.delete(pk)?;
            // Stale secondary entries are rejected against the PKI, including
            // after delete/reinsert of the same AT-URI.
        }
        Ok(())
    }

    fn check(&self) -> Result<()> {
        if self.healthy {
            Ok(())
        } else {
            Err(Error::Background(
                "Bluesky write failed; reopen to reconcile indexes".into(),
            ))
        }
    }

    fn reconcile_indexes(&self) -> Result<()> {
        let primary = self.primary.scan_columnar(ColumnarScanOptions {
            projected_columns: &[PRIMARY_KEY_COLUMN, SEQUENCE_COLUMN, DID],
            ..ColumnarScanOptions::default()
        })?;
        let mut pki = std::collections::HashMap::new();
        let mut secondary = std::collections::HashMap::new();
        for (tree, entries) in [(&self.pki, &mut pki), (&self.secondary_did, &mut secondary)] {
            tree.visit_range_versioned(b"", END, |key, _, stamp| {
                entries.insert(key, stamp);
                Ok(())
            })?;
        }
        for batch in primary {
            let batch = batch?;
            for row in batch.selection {
                let row = row as usize;
                let pk = batch.columns[0].value(row);
                let stamp = batch.columns[1].sequence(row).to_le_bytes();
                if pki.remove(pk).as_deref() != Some(&stamp) {
                    self.pki.put(pk, &stamp)?;
                }
                let key = secondary_key(utf8(batch.columns[2].value(row))?, pk);
                if secondary.remove(&key).as_deref() != Some(&stamp) {
                    self.secondary_did.put(&key, &stamp)?;
                }
            }
        }
        for pk in pki.into_keys() {
            self.pki.delete(&pk)?;
        }
        for key in secondary.into_keys() {
            self.secondary_did.delete(&key)?;
        }
        Ok(())
    }

    pub fn checkpoint(&self) -> Result<()> {
        self.check()?;
        for tree in [&self.primary, &self.pki, &self.secondary_did] {
            tree.flush()?;
        }
        for tree in [&self.primary, &self.pki, &self.secondary_did] {
            tree.wait_for_compaction()?;
        }
        Ok(())
    }

    pub fn close(self) -> Result<()> {
        let secondary = self.secondary_did.close();
        let pki = self.pki.close();
        let primary = self.primary.close();
        secondary.and(pki).and(primary)?;
        if !self.healthy {
            return Err(Error::Background(
                "Bluesky write failed; reopen to reconcile indexes".into(),
            ));
        }
        write_marker(&self.root, CLEAN)
    }

    pub fn clear_block_caches(&self) {
        for tree in [&self.primary, &self.pki, &self.secondary_did] {
            tree.clear_block_cache();
        }
    }

    pub fn primary_metrics(&self) -> MetricsSnapshot {
        self.primary.metrics()
    }

    pub fn bitmap_stats(&self) -> BitmapStats {
        self.primary.bitmap_stats()
    }

    pub fn rows(&self) -> Result<impl Iterator<Item = Result<BlueskyRow>>> {
        Ok(self
            .full_scan()?
            .into_iter()
            .map(|(pk, value)| RowRef::decode(&pk, &value).map(RowRef::into_owned)))
    }

    pub fn visit_rows(&self, mut visit: impl FnMut(BlueskyRow) -> Result<()>) -> Result<()> {
        self.check()?;
        self.primary
            .visit_range_versioned(b"", END, |pk, _, value| {
                visit(RowRef::decode(&pk, &value)?.into_owned())
            })
    }

    fn full_scan(&self) -> Result<Vec<lsm_engine::KeyValue>> {
        self.check()?;
        self.primary.scan(b"", END)
    }

    pub(crate) fn columnar_scan(&self, options: ColumnarScanOptions<'_>) -> Result<ColumnarScan> {
        self.check()?;
        self.primary.scan_columnar(options)
    }

    pub(crate) fn secondary_candidates(
        &self,
        spans: &[DidSpan],
    ) -> Result<Vec<SecondaryCandidate>> {
        self.check()?;
        let mut candidates = Vec::new();
        for span in spans {
            self.secondary_did.visit_range_versioned(
                &span.start,
                &span.end,
                |mut key, _, stamp| {
                    let separator = key
                        .iter()
                        .position(|&byte| byte == 0)
                        .ok_or_else(|| corrupt("invalid Bluesky secondary key"))?;
                    let pk = key.split_off(separator + 1);
                    key.pop();
                    candidates.push((pk, key, sequence(&stamp)?));
                    Ok(())
                },
            )?;
        }
        candidates.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let keys: Vec<_> = candidates.iter().map(|(pk, ..)| pk.as_slice()).collect();
        let (versions, _) = self.pki.multi_get_batched(&keys, BATCH_BYTES, true)?;
        let mut live = Vec::with_capacity(candidates.len());
        for ((pk, did, stamp), version) in candidates.into_iter().zip(versions) {
            if version.as_deref().map(sequence).transpose()? == Some(stamp) {
                live.push(SecondaryCandidate { pk, did });
            }
        }
        Ok(live)
    }

    pub(crate) fn primary_values(
        &self,
        candidates: &[SecondaryCandidate],
        projection: &[usize],
    ) -> Result<lsm_engine::ProjectedLookup> {
        let keys: Vec<_> = candidates.iter().map(|entry| entry.pk.as_slice()).collect();
        self.primary
            .multi_get_columnar(&keys, BATCH_BYTES, projection)
    }
}

pub(crate) struct SecondaryCandidate {
    pub(crate) pk: Vec<u8>,
    pub(crate) did: Vec<u8>,
}

fn validate_row(row: &BlueskyRow) -> Result<()> {
    if row.did.is_empty()
        || row.did.contains(['/', '\0'])
        || row.pk.as_bytes().get(..row.did.len()) != Some(row.did.as_bytes())
        || row.pk.as_bytes().get(row.did.len()) != Some(&b'/')
    {
        return Err(Error::InvalidConfig("Bluesky key must start with its DID"));
    }
    Ok(())
}

fn write_marker(root: &Path, state: &[u8]) -> Result<()> {
    let tmp = root.join("DATASET.tmp");
    fs::write(&tmp, state)?;
    File::open(&tmp)?.sync_all()?;
    fs::rename(tmp, root.join("DATASET"))?;
    File::open(root)?.sync_all()?;
    Ok(())
}

fn sequence(bytes: &[u8]) -> Result<u64> {
    let stamp = bytes
        .try_into()
        .map_err(|_| corrupt("invalid Bluesky sequence"))?;
    Ok(u64::from_le_bytes(stamp))
}

fn secondary_key(did: &str, pk: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(did.len() + 1 + pk.len());
    key.extend_from_slice(did.as_bytes());
    key.push(0);
    key.extend_from_slice(pk);
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use std::process::Command;
    use std::sync::Arc;

    const CRASH_ROOT: &str = "ASTERIX_HTAP_CRASH_ROOT";

    fn row(id: &str, operation: &str, time_us: i64) -> BlueskyRow {
        BlueskyRow {
            pk: format!("did:test/{id}"),
            did: "did:test".into(),
            collection: "test".into(),
            kind: "commit".into(),
            operation: operation.into(),
            time_us,
            raw_json: format!(r#"{{"commit":{{"record":{{"text":"{id}"}}}}}}"#),
        }
    }

    #[test]
    #[ignore = "launched by the crash recovery test"]
    fn htap_crash_child() {
        let Some(root) = std::env::var_os(CRASH_ROOT) else {
            return;
        };
        let mut dataset = BlueskyDataset::open(root, true).unwrap();
        dataset.apply(&row("buffered", "create", 17)).unwrap();

        // Simulate loss of power immediately after a durable group and
        // before its first index update. The preceding event left buffered
        // writes and nonempty memtables in both index trees.
        let edit = row("edit", "update", 20);
        let add = row("new", "create", 21);
        let delete = row("delete", "delete", 22);
        let values = [edit.encode(), add.encode()];
        dataset
            .primary
            .write_batch(&[
                BatchWrite {
                    key: edit.pk.as_bytes(),
                    value: Some(&values[0]),
                    filter_key: Some(20),
                    old_filter_key: None,
                    previous: None,
                },
                BatchWrite {
                    key: add.pk.as_bytes(),
                    value: Some(&values[1]),
                    filter_key: Some(21),
                    old_filter_key: None,
                    previous: None,
                },
                BatchWrite {
                    key: delete.pk.as_bytes(),
                    value: None,
                    filter_key: None,
                    old_filter_key: None,
                    previous: None,
                },
            ])
            .unwrap();
        assert_eq!(dataset.pki.metrics().flushes, 0);
        assert_eq!(dataset.secondary_did.metrics().flushes, 0);
        assert!(dataset.pki.get(add.pk.as_bytes()).unwrap().is_none());
        std::process::exit(86);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn htap_crash_recovery_reconciles_unflushed_indexes_and_columnar_bitmaps() {
        let root = tempfile::tempdir().unwrap();
        let mut dataset = BlueskyDataset::open(root.path(), true).unwrap();
        for (id, time) in [("delete", 1), ("edit", 2), ("keep", 3)] {
            dataset.apply(&row(id, "create", time)).unwrap();
        }
        dataset.close().unwrap();
        assert_eq!(fs::read(root.path().join("DATASET")).unwrap(), CLEAN);
        let bitmap = root.path().join("primary/00000000000000000001.bmap");
        let original = fs::read(&bitmap).unwrap();
        let exit = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "dataset::tests::htap_crash_child", "--ignored"])
            .env(CRASH_ROOT, root.path())
            .output()
            .unwrap();
        assert_eq!(exit.status.code(), Some(86), "{exit:?}");
        assert_eq!(fs::read(root.path().join("DATASET")).unwrap(), DIRTY);
        assert_eq!(fs::read(&bitmap).unwrap(), original);

        let dataset = BlueskyDataset::open(root.path(), true).unwrap();
        assert_ne!(fs::read(&bitmap).unwrap(), original);
        let expected = [
            row("buffered", "create", 17),
            row("edit", "update", 20),
            row("keep", "create", 3),
            row("new", "create", 21),
        ];
        assert_eq!(
            dataset.rows().unwrap().collect::<Result<Vec<_>>>().unwrap(),
            expected
        );
        assert_eq!(dataset.pki.scan(b"", END).unwrap().len(), 4);
        assert_eq!(dataset.secondary_did.scan(b"", END).unwrap().len(), 4);
        for event in expected {
            let (seq, value) = dataset
                .primary
                .get_versioned(event.pk.as_bytes())
                .unwrap()
                .unwrap();
            assert_eq!(value, event.encode());
            assert_eq!(
                dataset.pki.get(event.pk.as_bytes()).unwrap().unwrap(),
                seq.to_le_bytes()
            );
            assert_eq!(
                dataset
                    .secondary_did
                    .get(&secondary_key(&event.did, event.pk.as_bytes()))
                    .unwrap()
                    .unwrap(),
                seq.to_le_bytes()
            );
        }
        let scan = dataset
            .columnar_scan(ColumnarScanOptions {
                projected_columns: &[PRIMARY_KEY_COLUMN],
                filter_bounds: (None, Some(2)),
                ..ColumnarScanOptions::default()
            })
            .unwrap();
        assert_eq!(scan.count(), 0);
        let dataset = Arc::new(dataset);
        let context =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        context
            .register_table(
                "bluesky",
                Arc::new(crate::BlueskyTableProvider::new(Arc::clone(&dataset))),
            )
            .unwrap();
        for (sql, expected) in [
            ("select count(pk) from bluesky where did = 'did:test'", 4),
            ("select count(*) from bluesky where time_us <= 2", 0),
            (
                "select count(*) from bluesky where operation = 'update' and time_us = 20",
                1,
            ),
        ] {
            let result = context.sql(sql).await.unwrap().collect().await.unwrap();
            let count = result[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(count, expected);
        }
        drop(context);
        Arc::into_inner(dataset).unwrap().close().unwrap();
        assert_eq!(fs::read(root.path().join("DATASET")).unwrap(), CLEAN);
        let reopened = BlueskyDataset::open(root.path(), false).unwrap();
        assert_eq!(reopened.pki.metrics().writes, 0);
        assert_eq!(reopened.secondary_did.metrics().writes, 0);
        reopened.close().unwrap();
    }
}
