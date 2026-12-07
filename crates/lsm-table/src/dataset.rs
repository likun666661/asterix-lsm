use std::fs::{self, File, OpenOptions, TryLockError};
use std::hash::{BuildHasher, RandomState};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};
use std::time::Duration;

use lsm_engine::{
    BitmapConcurrencyMode, BitmapStats, CompactionFilter, DB, EngineConfig, Error, MetricsSnapshot,
    Result,
};
use parking_lot::{Mutex, MutexGuard};

use crate::record::{END, IndexStamp, corrupt, decode_key, key, secondary_key, sequence};
use crate::{Bounds, Tweet, repair};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MaintenanceStrategy {
    #[default]
    Eager,
    Validation,
    MutableBitmap,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RepairMode {
    #[default]
    None,
    Merge,
    Standalone,
}

#[derive(Clone, Debug)]
pub struct DatasetConfig {
    pub strategy: MaintenanceStrategy,
    pub bitmap_concurrency: BitmapConcurrencyMode,
    pub repair: RepairMode,
    pub primary: EngineConfig,
    pub pki: EngineConfig,
    pub secondary: EngineConfig,
}

impl Default for DatasetConfig {
    fn default() -> Self {
        Self {
            strategy: MaintenanceStrategy::default(),
            bitmap_concurrency: BitmapConcurrencyMode::default(),
            repair: RepairMode::default(),
            primary: EngineConfig::default(),
            pki: EngineConfig {
                memtable_bytes: 512 << 10,
                block_cache_bytes: 4 << 20,
                ..EngineConfig::default()
            },
            secondary: EngineConfig {
                memtable_bytes: 1 << 20,
                block_cache_bytes: 4 << 20,
                ..EngineConfig::default()
            },
        }
    }
}

#[derive(Debug)]
pub struct DatasetMetrics {
    pub primary: MetricsSnapshot,
    pub pki: MetricsSnapshot,
    pub secondary: MetricsSnapshot,
    pub bitmap: BitmapStats,
    pub repair_time: Duration,
    pub merge_rejected: u64,
}

#[derive(Default)]
pub(crate) struct RepairCounters {
    pub(crate) nanos: AtomicU64,
    pub(crate) merge_rejected: AtomicU64,
}

pub struct Dataset {
    pub(crate) secondary: DB,
    pub(crate) pki: Arc<DB>,
    pub(crate) primary: DB,
    pub(crate) strategy: MaintenanceStrategy,
    pub(crate) repair_mode: RepairMode,
    pub(crate) repair_counters: Arc<RepairCounters>,
    healthy: AtomicBool,
    stripes: [Mutex<()>; 256],
    hash: RandomState,
    _lock: File,
}

impl Dataset {
    pub fn open(root: impl AsRef<Path>, mut config: DatasetConfig) -> Result<Self> {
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
        let strategy = config.strategy;
        let tag: &[u8] = match strategy {
            MaintenanceStrategy::Eager => b"tweets-v1:eager\n",
            MaintenanceStrategy::Validation => b"tweets-v1:validation\n",
            MaintenanceStrategy::MutableBitmap => b"tweets-v1:mutable-bitmap\n",
        };
        let metadata = root.join("DATASET");
        match fs::read(&metadata) {
            Ok(bytes) if bytes == tag => (),
            Ok(_) => {
                return Err(Error::InvalidConfig(
                    "dataset format or maintenance strategy does not match",
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let temp = root.join("DATASET.tmp");
                fs::write(&temp, tag)?;
                File::open(&temp)?.sync_all()?;
                fs::rename(temp, metadata)?;
                File::open(root)?.sync_all()?;
            }
            Err(error) => return Err(error.into()),
        }
        config.primary.bitmap_concurrency =
            (strategy == MaintenanceStrategy::MutableBitmap).then_some(config.bitmap_concurrency);
        config.pki.bitmap_concurrency = None;
        config.secondary.bitmap_concurrency = None;
        let primary = DB::open(root.join("primary"), config.primary)?;
        let pki = Arc::new(DB::open(root.join("pki"), config.pki)?);
        let counters = Arc::new(RepairCounters::default());
        let filter: Option<Arc<CompactionFilter>> = (config.repair == RepairMode::Merge
            && strategy != MaintenanceStrategy::Eager)
            .then(|| repair::merge_filter(Arc::clone(&pki), Arc::clone(&counters)));
        let secondary = DB::open_with_compaction_filter(
            root.join("secondary_user_id"),
            config.secondary,
            filter,
        )?;
        let dataset = Self {
            secondary,
            pki,
            primary,
            strategy,
            repair_mode: config.repair,
            repair_counters: counters,
            healthy: AtomicBool::new(true),
            stripes: std::array::from_fn(|_| Mutex::new(())),
            hash: RandomState::new(),
            _lock: lock,
        };
        dataset.reconcile_indexes()?;
        Ok(dataset)
    }

    pub fn strategy(&self) -> MaintenanceStrategy {
        self.strategy
    }

    pub fn clear_block_caches(&self) {
        for tree in [&self.primary, self.pki.as_ref(), &self.secondary] {
            tree.clear_block_cache();
        }
    }

    pub fn upsert(&self, record: &Tweet) -> Result<()> {
        self.mutate(record.id, Some(record))
    }

    pub fn delete(&self, id: i64) -> Result<()> {
        self.mutate(id, None)
    }

    fn mutate(&self, id: i64, record: Option<&Tweet>) -> Result<()> {
        let stripe = self.hash.hash_one(id) as usize % self.stripes.len();
        let _key = self.stripes[stripe].lock();
        self.check()?;
        let result = self.apply(id, record);
        if result.is_err() {
            self.poison();
        }
        result
    }

    fn apply(&self, id: i64, record: Option<&Tweet>) -> Result<()> {
        let pk = key(id);
        let old = if self.strategy == MaintenanceStrategy::Eager {
            self.primary
                .get(&pk)?
                .map(|value| Tweet::decode(&pk, value))
                .transpose()?
        } else {
            None
        };
        let hint = if self.strategy == MaintenanceStrategy::MutableBitmap {
            Some(self.pki.get(&pk)?.as_deref().map(sequence).transpose()?)
        } else {
            None
        };
        let value = record.map(Tweet::encode);
        let primary = self.primary.write_versioned(
            &pk,
            value.as_deref(),
            record.map(|row| row.created_ts),
            old.as_ref().map(|row| row.created_ts),
            hint,
        )?;
        if let Some(old) = old
            && record.is_none_or(|row| row.user_id != old.user_id)
        {
            self.secondary.delete(&secondary_key(old.user_id, id))?;
        }
        if let Some(row) = record {
            let pki =
                self.pki
                    .write_versioned(&pk, Some(&primary.to_le_bytes()), None, None, None)?;
            self.secondary.put(
                &secondary_key(row.user_id, id),
                &IndexStamp { primary, pki }.encode(),
            )?;
        } else {
            self.pki.delete(&pk)?;
        }
        Ok(())
    }

    fn reconcile_indexes(&self) -> Result<()> {
        let primary = self.primary.scan_versioned(b"", END)?;
        let mut index: std::collections::BTreeMap<_, _> = self
            .pki
            .scan_versioned(b"", END)?
            .into_iter()
            .map(|(key, stamp, value)| (key, (stamp, value)))
            .collect();
        let mut secondary: std::collections::BTreeMap<_, _> =
            self.secondary.scan(b"", END)?.into_iter().collect();
        for (pk, primary, value) in primary {
            let row = Tweet::decode(&pk, value)?;
            let primary_bytes = primary.to_le_bytes();
            let pki = match index.remove(&pk) {
                Some((stamp, value)) if value == primary_bytes => stamp,
                _ => self
                    .pki
                    .write_versioned(&pk, Some(&primary_bytes), None, None, None)?,
            };
            let sk = secondary_key(row.user_id, row.id);
            let stamp = IndexStamp { primary, pki }.encode();
            if !secondary
                .remove(sk.as_slice())
                .is_some_and(|value| value == stamp)
            {
                self.secondary.put(&sk, &stamp)?;
            }
        }
        for pk in index.into_keys() {
            self.pki.delete(&pk)?;
        }
        for sk in secondary.into_keys() {
            self.secondary.delete(&sk)?;
        }
        Ok(())
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.healthy.load(Acquire) {
            Ok(())
        } else {
            Err(Error::Background(
                "dataset write failed; reopen to reconcile indexes".into(),
            ))
        }
    }

    pub(crate) fn poison(&self) {
        self.healthy.store(false, Release);
    }

    // Maintenance takes stripes in order. A mutation holds only one stripe.
    pub(crate) fn lock_all_keys(&self) -> [MutexGuard<'_, ()>; 256] {
        self.stripes.each_ref().map(Mutex::lock)
    }

    pub fn get(&self, id: i64) -> Result<Option<Tweet>> {
        self.check()?;
        let pk = key(id);
        self.primary
            .get(&pk)?
            .map(|value| Tweet::decode(&pk, value))
            .transpose()
    }

    pub fn flush(&self) -> Result<()> {
        let _keys = self.lock_all_keys();
        self.check()?;
        self.primary.flush()?;
        self.pki.flush()?;
        self.secondary.flush()
    }

    pub fn wait_for_compaction(&self) -> Result<()> {
        self.primary.wait_for_compaction()?;
        self.pki.wait_for_compaction()?;
        self.secondary.wait_for_compaction()
    }

    pub fn checkpoint(&self) -> Result<()> {
        self.flush()?;
        self.wait_for_compaction()?;
        if self.repair_mode == RepairMode::Standalone {
            self.repair_secondary()?;
            self.secondary.flush()?;
            self.secondary.wait_for_compaction()?;
        }
        Ok(())
    }

    pub fn metrics(&self) -> DatasetMetrics {
        DatasetMetrics {
            primary: self.primary.metrics(),
            pki: self.pki.metrics(),
            secondary: self.secondary.metrics(),
            bitmap: self.primary.bitmap_stats(),
            repair_time: Duration::from_nanos(self.repair_counters.nanos.load(Relaxed)),
            merge_rejected: self.repair_counters.merge_rejected.load(Relaxed),
        }
    }

    pub(crate) fn index_rows(&self, bounds: Bounds) -> Result<Vec<IndexRow>> {
        if bounds.is_empty() {
            return Ok(Vec::new());
        }
        let lo = key(bounds.min.unwrap_or(i64::MIN));
        let past = bounds.max.and_then(|max| max.checked_add(1)).map(key);
        let hi = past.as_ref().map_or(END, |bytes| bytes.as_slice());
        self.secondary
            .scan(&lo, hi)?
            .into_iter()
            .map(|(key, value)| IndexRow::decode(key, &value))
            .collect()
    }
}

pub(crate) struct IndexRow {
    pub(crate) key: [u8; 16],
    pub(crate) user: i64,
    pub(crate) id: i64,
    pub(crate) stamp: IndexStamp,
}

impl IndexRow {
    pub(crate) fn decode(key: Vec<u8>, value: &[u8]) -> Result<Self> {
        let key: [u8; 16] = key
            .try_into()
            .map_err(|_| corrupt("invalid secondary key length"))?;
        Ok(Self {
            user: decode_key(&key[..8])?,
            id: decode_key(&key[8..])?,
            key,
            stamp: IndexStamp::decode(value)?,
        })
    }
}
