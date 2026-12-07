use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::ErrorKind;
use std::path::Path;

use lsm_engine::{
    BitmapConcurrencyMode, BitmapStats, DB, EngineConfig, Error, FilterScanMode, KeyValue,
    MetricsSnapshot, Result, ScanStats,
};

use crate::predicate::{DidSpan, TimeBounds};
use crate::row::{BlueskyRow, RowRef, corrupt};

pub(crate) const END: &[u8] = b"\xff";
const BATCH_BYTES: usize = 256 << 10;
const FORMAT: &[u8] = b"bluesky-v1:mutable-bitmap\n";

/// A single-writer Bluesky table. Primary is authoritative on reopen. The
/// provider shares the dataset after replay, so SQL sees a quiescent live set.
pub struct BlueskyDataset {
    secondary_did: DB,
    pki: DB,
    primary: DB,
    healthy: bool,
    _lock: File,
}

impl BlueskyDataset {
    pub fn open(root: impl AsRef<Path>, sync_wal: bool) -> Result<Self> {
        let root = root.as_ref();
        fs::create_dir_all(root)?;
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
        let format = root.join("DATASET");
        let existing = match fs::read(&format) {
            Ok(bytes) if bytes == FORMAT => true,
            Ok(_) => return Err(Error::InvalidConfig("unrecognized Bluesky dataset format")),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let tmp = root.join("DATASET.tmp");
                fs::write(&tmp, FORMAT)?;
                File::open(&tmp)?.sync_all()?;
                fs::rename(tmp, format)?;
                File::open(root)?.sync_all()?;
                false
            }
            Err(error) => return Err(error.into()),
        };
        let index = EngineConfig {
            sync_wal,
            max_imm_memtables: 2,
            ..EngineConfig::default()
        };
        let primary = EngineConfig {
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
            _lock: lock,
        };
        if existing {
            dataset.reconcile_indexes()?;
        }
        Ok(dataset)
    }

    /// Apply an event using the AT-URI key already decoded from its envelope.
    pub fn apply(&mut self, row: &BlueskyRow) -> Result<()> {
        self.check()?;
        if row.did.is_empty()
            || row.did.contains(['/', '\0'])
            || row.pk.as_bytes().get(..row.did.len()) != Some(row.did.as_bytes())
            || row.pk.as_bytes().get(row.did.len()) != Some(&b'/')
        {
            return Err(Error::InvalidConfig("Bluesky key must start with its DID"));
        }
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
        if value.is_some() {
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
        let primary = self.primary.scan_versioned(b"", END)?;
        let mut pki: std::collections::HashMap<_, _> =
            self.pki.scan(b"", END)?.into_iter().collect();
        let mut secondary: std::collections::HashMap<_, _> =
            self.secondary_did.scan(b"", END)?.into_iter().collect();
        for (pk, stamp, value) in primary {
            let stamp = stamp.to_le_bytes();
            if pki.remove(&pk).as_deref() != Some(&stamp) {
                self.pki.put(&pk, &stamp)?;
            }
            let row = RowRef::decode(&pk, &value)?;
            let key = secondary_key(row.did, &pk);
            if secondary.remove(&key).as_deref() != Some(&stamp) {
                self.secondary_did.put(&key, &stamp)?;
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
        secondary.and(pki).and(primary)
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

    pub(crate) fn full_scan(&self) -> Result<Vec<KeyValue>> {
        self.check()?;
        self.primary.scan(b"", END)
    }

    pub(crate) fn range_scan(&self, bounds: TimeBounds) -> Result<(Vec<KeyValue>, ScanStats)> {
        self.check()?;
        self.primary
            .scan_filtered(bounds.min, bounds.max, FilterScanMode::PruneWithBitmap)
    }

    pub(crate) fn secondary_scan(
        &self,
        spans: &[DidSpan],
        index_only: bool,
    ) -> Result<Vec<KeyValue>> {
        self.check()?;
        let mut candidates = Vec::new();
        for span in spans {
            for (key, stamp) in self.secondary_did.scan(&span.start, &span.end)? {
                let separator = key
                    .iter()
                    .position(|&byte| byte == 0)
                    .ok_or_else(|| corrupt("invalid Bluesky secondary key"))?;
                let (did, suffix) = key.split_at(separator);
                let pk = &suffix[1..];
                candidates.push((pk.to_vec(), did.to_vec(), sequence(&stamp)?));
            }
        }
        candidates.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        let keys: Vec<_> = candidates.iter().map(|(pk, ..)| pk.as_slice()).collect();
        let (versions, _) = self.pki.multi_get_batched(&keys, BATCH_BYTES, true)?;
        let mut live = Vec::with_capacity(candidates.len());
        for ((pk, did, stamp), version) in candidates.into_iter().zip(versions) {
            if version.as_deref().map(sequence).transpose()? == Some(stamp) {
                live.push((pk, did));
            }
        }
        if index_only {
            return Ok(live);
        }
        let keys: Vec<_> = live.iter().map(|(pk, _)| pk.as_slice()).collect();
        let (primary, _) = self.primary.multi_get_batched(&keys, BATCH_BYTES, true)?;
        live.into_iter()
            .zip(primary)
            .map(|((pk, _), value)| {
                Ok((
                    pk,
                    value.ok_or_else(|| corrupt("PKI entry has no Bluesky primary"))?,
                ))
            })
            .collect()
    }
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
