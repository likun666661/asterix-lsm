use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use crate::memory_pool::increment_lsn;
use crate::{Error, Result};

use lru::LruCache;
use parking_lot::{Mutex, RwLock};

use crate::sstable::block::DataBlock;

/// (Runtime tree ID, SSTable ID, file offset).
pub(crate) type BlockKey = (u64, u64, u64);

pub(crate) struct CacheTree {
    pub id: u64,
    pub reads: AtomicU64,
    pub bloom: crate::metrics::BloomCounters,
    pub shared: Option<Arc<BlockCache>>,
}

impl CacheTree {
    pub fn new(shared: Option<Arc<BlockCache>>, pooled: bool) -> Result<Self> {
        static NEXT_TREE: AtomicU64 = AtomicU64::new(0);
        let id = if shared.is_some() || pooled {
            increment_lsn(&NEXT_TREE, 1)?
        } else {
            0
        };
        Ok(Self {
            id,
            reads: AtomicU64::new(0),
            bloom: crate::metrics::BloomCounters::default(),
            shared,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadOrigin {
    #[default]
    Query,
    Merge,
}

#[derive(Clone)]
pub(crate) enum CachedBlock {
    Row(Arc<DataBlock>),
    Column(Arc<Vec<u8>>),
    Schemaless(Arc<crate::schemaless::TypedColumn>),
    SharedData(Arc<crate::schemaless::shared::SharedBucket>),
    KeySeq(Arc<crate::schemaless::key_seq::KeySeqBlock>),
}

impl CachedBlock {
    fn charge(&self) -> usize {
        match self {
            Self::Row(block) => block.memory_size(),
            Self::Column(bytes) => bytes.capacity() + size_of::<Vec<u8>>(),
            Self::Schemaless(column) => column.memory_size(),
            Self::SharedData(bucket) => bucket.memory_size(),
            Self::KeySeq(block) => block.memory_size(),
        }
    }
}

struct Shard {
    blocks: LruCache<BlockKey, (CachedBlock, usize, u32)>,
    used: usize,
    capacity: usize,
}

/// A single LRU of IDs and their on-disk sizes. Simulated bytes represent
/// hypothetical cached data. No decoded blocks or encoded pages are retained.
struct GhostCache {
    pages: LruCache<BlockKey, u32>,
    capacity: usize,
    used: usize,
}

impl GhostCache {
    fn insert(&mut self, key: BlockKey, bytes: u32) {
        let charge = bytes as usize;
        if charge > self.capacity {
            return;
        }
        if let Some(previous) = self.remove(key) {
            debug_assert_eq!(previous, bytes);
        }
        while charge > self.capacity - self.used {
            let (_, evicted) = self.pages.pop_lru().unwrap();
            self.used -= evicted as usize;
        }
        self.used += charge;
        self.pages.put(key, bytes);
    }

    fn remove(&mut self, key: BlockKey) -> Option<u32> {
        let bytes = self.pages.pop(&key)?;
        self.used -= bytes as usize;
        Some(bytes)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadStats {
    pub pins: u64,
    pub disk_reads: u64,
    pub disk_bytes: u64,
    pub ghost_saved_reads: u64,
    pub ghost_saved_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TunerReadWindow {
    pub query: ReadStats,
    pub merge: ReadStats,
}

#[derive(Default)]
struct ReadCounters {
    pins: AtomicU64,
    disk_reads: AtomicU64,
    disk_bytes: AtomicU64,
    ghost_saved_reads: AtomicU64,
    ghost_saved_bytes: AtomicU64,
}

impl ReadCounters {
    fn take(&self) -> ReadStats {
        ReadStats {
            pins: self.pins.swap(0, Relaxed),
            disk_reads: self.disk_reads.swap(0, Relaxed),
            disk_bytes: self.disk_bytes.swap(0, Relaxed),
            ghost_saved_reads: self.ghost_saved_reads.swap(0, Relaxed),
            ghost_saved_bytes: self.ghost_saved_bytes.swap(0, Relaxed),
        }
    }
}

/// A byte-budgeted decoded block cache. A shared instance can serve many DBs.
pub struct BlockCache {
    shards: Vec<Mutex<Shard>>,
    budget: Mutex<Budget>,
    ghost: Option<Mutex<GhostCache>>,
    // Writers take a read guard so draining counters cannot split one event
    // across windows. Cache and ghost locks are never acquired by a drain.
    counters: Option<RwLock<[ReadCounters; 2]>>,
}

struct Budget {
    target: usize,
    confiscated: usize,
    peak: usize,
    evictions: u64,
    count: u64,
}

/// A temporary reservation against the cache's read capacity.
#[must_use = "dropping the lease immediately returns its capacity"]
pub struct ConfiscatedLease<'a> {
    cache: &'a BlockCache,
    bytes: usize,
}

impl ConfiscatedLease<'_> {
    /// Reserve more bytes without releasing the existing reservation on error.
    pub fn grow(&mut self, additional_bytes: usize) -> Result<()> {
        if additional_bytes == 0 {
            return Ok(());
        }
        let mut budget = self.cache.budget.lock();
        let reserved = budget
            .confiscated
            .checked_add(additional_bytes)
            .filter(|&bytes| bytes <= budget.target)
            .ok_or(Error::Exhausted)?;
        budget.evictions += self.cache.set_read_capacity(budget.target - reserved);
        budget.confiscated = reserved;
        budget.peak = budget.peak.max(reserved);
        budget.count += u64::from(self.bytes == 0);
        self.bytes += additional_bytes;
        Ok(())
    }
}

impl Drop for ConfiscatedLease<'_> {
    fn drop(&mut self) {
        if self.bytes != 0 {
            let mut budget = self.cache.budget.lock();
            budget.confiscated -= self.bytes;
            self.cache
                .set_read_capacity(budget.target.saturating_sub(budget.confiscated));
        }
    }
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache")
            .field("capacity_bytes", &self.capacity_bytes())
            .field("ghost_capacity_bytes", &self.ghost_capacity_bytes())
            .field("shards", &self.shards.len())
            .finish()
    }
}

impl BlockCache {
    pub fn new(capacity_bytes: usize, shards: usize) -> Self {
        Self::with_ghost(capacity_bytes, shards, 0)
    }

    pub fn with_ghost(capacity_bytes: usize, shards: usize, ghost_capacity_bytes: usize) -> Self {
        Self::build(capacity_bytes, shards, ghost_capacity_bytes, true)
    }

    pub(crate) fn private(capacity_bytes: usize, shards: usize) -> Self {
        Self::build(capacity_bytes, shards, 0, false)
    }

    fn build(
        capacity_bytes: usize,
        shards: usize,
        ghost_capacity_bytes: usize,
        instrument: bool,
    ) -> Self {
        let shards = NonZeroUsize::new(shards)
            .expect("cache needs at least one shard")
            .get();
        Self {
            shards: (0..shards)
                .map(|i| {
                    Mutex::new(Shard {
                        blocks: LruCache::unbounded(),
                        used: 0,
                        capacity: share(capacity_bytes, shards, i),
                    })
                })
                .collect(),
            budget: Mutex::new(Budget {
                target: capacity_bytes,
                confiscated: 0,
                peak: 0,
                evictions: 0,
                count: 0,
            }),
            ghost: (ghost_capacity_bytes > 0).then(|| {
                Mutex::new(GhostCache {
                    pages: LruCache::unbounded(),
                    capacity: ghost_capacity_bytes,
                    used: 0,
                })
            }),
            counters: instrument.then(RwLock::default),
        }
    }

    pub fn capacity_bytes(&self) -> usize {
        let budget = self.budget.lock();
        budget.target.max(budget.confiscated)
    }

    pub fn used_bytes(&self) -> usize {
        self.budget_usage().0
    }

    /// Read-cache charge, writer reservations and total capacity from the same
    /// budget epoch. Each shard is sampled under its own lock.
    pub fn budget_usage(&self) -> (usize, usize, usize) {
        let budget = self.budget.lock();
        let used = self.shards.iter().map(|shard| shard.lock().used).sum();
        (
            used,
            budget.confiscated,
            budget.target.max(budget.confiscated),
        )
    }

    pub fn confiscate(&self, bytes: usize) -> Result<ConfiscatedLease<'_>> {
        let mut lease = ConfiscatedLease {
            cache: self,
            bytes: 0,
        };
        lease.grow(bytes)?;
        Ok(lease)
    }

    pub fn confiscated_bytes(&self) -> usize {
        self.budget.lock().confiscated
    }

    pub fn peak_confiscated_bytes(&self) -> usize {
        self.budget.lock().peak
    }

    pub fn confiscation_evictions(&self) -> u64 {
        self.budget.lock().evictions
    }

    /// Number of leases that made a nonzero reservation.
    pub fn confiscation_count(&self) -> u64 {
        self.budget.lock().count
    }

    pub fn ghost_capacity_bytes(&self) -> usize {
        self.ghost.as_ref().map_or(0, |ghost| ghost.lock().capacity)
    }

    pub fn take_tuner_read_window(&self) -> TunerReadWindow {
        let Some(counters) = &self.counters else {
            return TunerReadWindow::default();
        };
        let counters = counters.write();
        TunerReadWindow {
            query: counters[0].take(),
            merge: counters[1].take(),
        }
    }

    /// A shrink below active reservations takes full effect as leases drop.
    pub fn resize(&self, new_capacity_bytes: usize) {
        let mut budget = self.budget.lock();
        self.set_read_capacity(new_capacity_bytes.saturating_sub(budget.confiscated));
        budget.target = new_capacity_bytes;
    }

    // The budget lock serializes capacity changes. A reader can only insert
    // under the shard lock and within that shard's effective capacity.
    fn set_read_capacity(&self, bytes: usize) -> u64 {
        self.shards
            .iter()
            .enumerate()
            .map(|(i, shard)| {
                let mut shard = shard.lock();
                shard.capacity = share(bytes, self.shards.len(), i);
                self.trim(&mut shard, 0)
            })
            .sum()
    }

    pub(crate) fn clear_tree(&self, id: u64) {
        for shard in &self.shards {
            let mut shard = shard.lock();
            let keys: Vec<_> = shard
                .blocks
                .iter()
                .map(|(&key, _)| key)
                .filter(|key| key.0 == id)
                .collect();
            for key in keys {
                let (_, charge, _) = shard.blocks.pop(&key).unwrap();
                shard.used -= charge;
            }
        }
        if let Some(ghost) = &self.ghost {
            let mut ghost = ghost.lock();
            let keys: Vec<_> = ghost
                .pages
                .iter()
                .map(|(&key, _)| key)
                .filter(|key| key.0 == id)
                .collect();
            for key in keys {
                ghost.remove(key);
            }
        }
    }

    fn trim(&self, shard: &mut Shard, incoming: usize) -> u64 {
        let mut count = 0;
        while shard.used > shard.capacity - incoming {
            let (key, (_, charge, bytes)) = shard.blocks.pop_lru().unwrap();
            shard.used -= charge;
            count += 1;
            if let Some(ghost) = &self.ghost {
                ghost.lock().insert(key, bytes);
            }
        }
        count
    }

    fn shard(&self, key: BlockKey) -> &Mutex<Shard> {
        let mut bytes = [0; 24];
        bytes[..8].copy_from_slice(&key.0.to_le_bytes());
        bytes[8..16].copy_from_slice(&key.1.to_le_bytes());
        bytes[16..].copy_from_slice(&key.2.to_le_bytes());
        // Preserve the legacy shard mapping for private caches.
        let hash = if key.0 == 0 {
            xxhash_rust::xxh3::xxh3_64(&bytes[8..])
        } else {
            xxhash_rust::xxh3::xxh3_64(&bytes)
        };
        &self.shards[hash as usize % self.shards.len()]
    }

    pub(crate) fn get(&self, key: BlockKey, origin: ReadOrigin) -> Option<CachedBlock> {
        let found = self
            .shard(key)
            .lock()
            .blocks
            .get(&key)
            .map(|(block, _, _)| block.clone());
        if found.is_some()
            && let Some(counters) = &self.counters
        {
            counters.read()[origin as usize].pins.fetch_add(1, Relaxed);
        }
        found
    }

    pub(crate) fn record_read(&self, key: Option<BlockKey>, origin: ReadOrigin, bytes: u64) {
        let Some(counters) = &self.counters else {
            return;
        };
        let saved = key.and_then(|key| self.ghost.as_ref()?.lock().remove(key));
        let counters = counters.read();
        let stats = &counters[origin as usize];
        stats.pins.fetch_add(1, Relaxed);
        stats.disk_reads.fetch_add(1, Relaxed);
        stats.disk_bytes.fetch_add(bytes, Relaxed);
        if let Some(bytes) = saved {
            stats.ghost_saved_reads.fetch_add(1, Relaxed);
            stats.ghost_saved_bytes.fetch_add(u64::from(bytes), Relaxed);
        }
    }

    pub(crate) fn insert(&self, key: BlockKey, block: CachedBlock, bytes: u64) {
        let mut shard = self.shard(key).lock();
        let charge = block.charge();
        if charge > shard.capacity || shard.blocks.get(&key).is_some() {
            return;
        }
        self.trim(&mut shard, charge);
        // Another reader can have evicted this same page while this load was
        // in flight. An ID present in the live cache cannot also be a ghost.
        if let Some(ghost) = &self.ghost {
            ghost.lock().remove(key);
        }
        shard.blocks.put(
            key,
            (block, charge, u32::try_from(bytes).unwrap_or(u32::MAX)),
        );
        shard.used += charge;
    }
}

fn share(total: usize, shards: usize, index: usize) -> usize {
    total / shards + usize::from(index < total % shards)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confiscation_survives_overlapping_leases_resize_and_unwind() {
        let cache = BlockCache::new(103, 16);
        let lease = cache.confiscate(17).unwrap();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut other = cache.confiscate(31).unwrap();
            other.grow(55).unwrap();
            assert_eq!(cache.budget_usage(), (0, 103, 103));
            assert!(matches!(other.grow(1), Err(Error::Exhausted)));
            cache.resize(40);
            assert_eq!(cache.budget_usage(), (0, 103, 103));
            panic!("injected failure while holding a write lease");
        }));
        assert!(panic.is_err());
        assert_eq!(cache.budget_usage(), (0, 17, 40));
        assert_eq!(cache.peak_confiscated_bytes(), 103);
        assert_eq!(cache.confiscation_count(), 2);
        drop(lease);
        assert_eq!(cache.budget_usage(), (0, 0, 40));
        assert_eq!(
            cache
                .shards
                .iter()
                .map(|shard| shard.lock().capacity)
                .sum::<usize>(),
            40
        );
    }

    #[test]
    fn ghost_cache_tracks_query_and_merge_saved_reads_across_resize() {
        let value = Arc::new(vec![0; 128]);
        let block = CachedBlock::Column(Arc::clone(&value));
        let charge = block.charge();
        let cache = BlockCache::with_ghost(2 * charge, 1, 256);
        let q = (1, 1, 0);
        let m = (2, 1, 0);
        cache.insert(q, block.clone(), 128);
        cache.insert(m, block.clone(), 128);
        assert!(cache.get(q, ReadOrigin::Query).is_some());
        cache.resize(charge);
        assert_eq!(cache.used_bytes(), charge);
        assert!(cache.get(m, ReadOrigin::Merge).is_none());
        cache.record_read(Some(m), ReadOrigin::Merge, 128);
        cache.insert(m, block.clone(), 128);
        assert!(cache.get(q, ReadOrigin::Query).is_none());
        cache.record_read(Some(q), ReadOrigin::Query, 128);
        cache.record_read(Some(q), ReadOrigin::Query, 128);
        cache.resize(0);
        assert_eq!(cache.used_bytes(), 0);
        assert_eq!(Arc::strong_count(&value), 2);
        assert_eq!(
            cache.ghost.as_ref().unwrap().lock().pages.peek(&m),
            Some(&128)
        );
        let stats = cache.take_tuner_read_window();
        assert_eq!(
            stats.query,
            ReadStats {
                pins: 3,
                disk_reads: 2,
                disk_bytes: 256,
                ghost_saved_reads: 1,
                ghost_saved_bytes: 128
            }
        );
        assert_eq!(
            stats.merge,
            ReadStats {
                pins: 1,
                disk_reads: 1,
                disk_bytes: 128,
                ghost_saved_reads: 1,
                ghost_saved_bytes: 128
            }
        );
        assert_eq!(cache.take_tuner_read_window(), TunerReadWindow::default());
    }
}
