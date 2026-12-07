use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use lru::LruCache;
use parking_lot::Mutex;

use crate::sstable::block::DataBlock;

type BlockKey = (u64, u64);

#[derive(Clone)]
pub(crate) enum CachedBlock {
    Row(Arc<DataBlock>),
    Column(Arc<Vec<u8>>),
}

impl CachedBlock {
    fn charge(&self) -> usize {
        match self {
            Self::Row(block) => block.memory_size(),
            Self::Column(bytes) => bytes.capacity() + size_of::<Vec<u8>>(),
        }
    }
}

struct Shard {
    blocks: LruCache<BlockKey, (CachedBlock, usize)>,
    used: usize,
    capacity: usize,
}

pub(crate) struct BlockCache {
    shards: Vec<Mutex<Shard>>,
    reads: AtomicU64,
}

impl BlockCache {
    pub(crate) fn new(capacity: usize, shards: usize) -> Self {
        let shards = (0..shards)
            .map(|i| {
                Mutex::new(Shard {
                    blocks: LruCache::unbounded(),
                    used: 0,
                    capacity: capacity / shards + usize::from(i < capacity % shards),
                })
            })
            .collect();
        Self {
            shards,
            reads: AtomicU64::new(0),
        }
    }

    pub(crate) fn record_read(&self) {
        self.reads.fetch_add(1, Relaxed);
    }

    pub(crate) fn reads(&self) -> u64 {
        self.reads.load(Relaxed)
    }

    pub(crate) fn clear(&self) {
        for shard in &self.shards {
            let mut shard = shard.lock();
            shard.blocks.clear();
            shard.used = 0;
        }
    }

    fn shard(&self, key: BlockKey) -> &Mutex<Shard> {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&key.0.to_le_bytes());
        bytes[8..].copy_from_slice(&key.1.to_le_bytes());
        let hash = xxhash_rust::xxh3::xxh3_64(&bytes);
        &self.shards[hash as usize % self.shards.len()]
    }

    pub(crate) fn get(&self, key: BlockKey) -> Option<CachedBlock> {
        self.shard(key)
            .lock()
            .blocks
            .get(&key)
            .map(|(block, _)| block.clone())
    }

    pub(crate) fn insert(&self, key: BlockKey, block: CachedBlock) {
        let mut shard = self.shard(key).lock();
        let charge = block.charge();
        if charge > shard.capacity || shard.blocks.get(&key).is_some() {
            return;
        }
        while charge > shard.capacity - shard.used {
            let (_, (_, evicted)) = shard.blocks.pop_lru().expect("nonempty charged cache");
            shard.used -= evicted;
        }
        shard.blocks.put(key, (block, charge));
        shard.used += charge;
    }
}
