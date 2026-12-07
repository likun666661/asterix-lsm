use std::sync::Arc;

use lru::LruCache;
use parking_lot::Mutex;

use crate::sstable::block::DataBlock;

type BlockKey = (u64, u64);

struct Shard {
    blocks: LruCache<BlockKey, (Arc<DataBlock>, usize)>,
    used: usize,
    capacity: usize,
}

pub(crate) struct BlockCache {
    shards: Vec<Mutex<Shard>>,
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
        Self { shards }
    }

    fn shard(&self, key: BlockKey) -> &Mutex<Shard> {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&key.0.to_le_bytes());
        bytes[8..].copy_from_slice(&key.1.to_le_bytes());
        let hash = xxhash_rust::xxh3::xxh3_64(&bytes);
        &self.shards[hash as usize % self.shards.len()]
    }

    pub(crate) fn get(&self, key: BlockKey) -> Option<Arc<DataBlock>> {
        self.shard(key)
            .lock()
            .blocks
            .get(&key)
            .map(|(block, _)| Arc::clone(block))
    }

    pub(crate) fn insert(&self, key: BlockKey, block: &Arc<DataBlock>) {
        let mut shard = self.shard(key).lock();
        let charge = block.memory_size();
        if charge > shard.capacity || shard.blocks.get(&key).is_some() {
            return;
        }
        while charge > shard.capacity - shard.used {
            let (_, (_, evicted)) = shard.blocks.pop_lru().expect("nonempty charged cache");
            shard.used -= evicted;
        }
        shard.blocks.put(key, (Arc::clone(block), charge));
        shard.used += charge;
    }
}
