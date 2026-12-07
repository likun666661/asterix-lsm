use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lsm_engine::{
    BlockCache, CompactionConfig, DB, EngineConfig, FlushPolicy, Result, TreeMemoryStats,
    TunerReadWindow, WriteMemoryPool,
};
use tempfile::TempDir;

pub const MIB: usize = 1 << 20;
pub const KIB: f64 = 1024.0;
pub const PAGE_BYTES: usize = 4096;
const VALUE_BYTES: usize = 1024;
const LOG_BYTES: usize = 24 * MIB;

fn engine_config() -> EngineConfig {
    EngineConfig {
        memtable_bytes: MIB,
        data_block_bytes: PAGE_BYTES,
        sync_wal: false,
        compaction: CompactionConfig {
            levels: 3,
            l1_base_size: (3 * MIB) as u64,
            level_size_multiplier: 4,
            target_sstable_size: 512 << 10,
            l0_compaction_trigger: 2,
            l0_slowdown_trigger: 5,
            l0_stop_writes_trigger: 8,
            strict_l0_merge_count: true,
            ..CompactionConfig::default()
        },
        ..EngineConfig::default()
    }
}

pub struct Fixture {
    path: TempDir,
    pub keys: usize,
    pub disk_bytes: u64,
}

impl Fixture {
    pub fn new(keys: usize) -> Result<Self> {
        let path = tempfile::tempdir()?;
        let tree = DB::open(path.path(), engine_config())?;
        for i in 0..keys {
            tree.put(&key(i), &[0; VALUE_BYTES])?;
        }
        tree.flush()?;
        tree.wait_for_compaction()?;
        let metrics = tree.metrics();
        assert!(
            metrics.level_files[1..]
                .iter()
                .filter(|&&files| files > 0)
                .count()
                >= 2
        );
        tree.close()?;
        let disk_bytes: u64 = fs::read_dir(path.path())?
            .map(|file| {
                let file = file?;
                if file.path().extension().is_some_and(|ext| ext == "sst") {
                    Ok(file.metadata()?.len())
                } else {
                    Ok(0)
                }
            })
            .sum::<std::io::Result<_>>()?;
        assert!(disk_bytes >= (keys * VALUE_BYTES) as u64);
        Ok(Self {
            path,
            keys,
            disk_bytes,
        })
    }

    fn copy_to(&self, path: &Path) -> Result<()> {
        fs::create_dir(path)?;
        for entry in fs::read_dir(self.path.path())? {
            let entry = entry?;
            if entry.file_name() != "LOCK" {
                fs::copy(entry.path(), path.join(entry.file_name()))?;
            }
        }
        Ok(())
    }
}

pub struct System {
    pub trees: Vec<DB>,
    pub pool: Arc<WriteMemoryPool>,
    pub cache: Arc<BlockCache>,
    _directory: TempDir,
}

impl System {
    pub fn new(
        fixture: &Fixture,
        trees: usize,
        write_bytes: usize,
        cache_bytes: usize,
        ghost_bytes: usize,
        policy: FlushPolicy,
    ) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let pool = Arc::new(WriteMemoryPool::new(write_bytes, LOG_BYTES, policy)?);
        let cache = Arc::new(BlockCache::with_ghost(cache_bytes, 1, ghost_bytes));
        let trees = (0..trees)
            .map(|id| {
                let path = directory.path().join(id.to_string());
                fixture.copy_to(&path)?;
                DB::open(
                    path,
                    EngineConfig {
                        tree_id: Some(id as u64),
                        write_pool: Some(Arc::clone(&pool)),
                        shared_cache: Some(Arc::clone(&cache)),
                        ..engine_config()
                    },
                )
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            trees,
            pool,
            cache,
            _directory: directory,
        })
    }

    pub fn settle(&self, flush: bool) -> Result<()> {
        for tree in &self.trees {
            if flush {
                tree.flush()?;
            }
            tree.wait_for_compaction()?;
        }
        Ok(())
    }

    pub fn counters(&self) -> Counters {
        Counters::from_trees(&self.pool.tree_stats())
    }
}

fn key(index: usize) -> [u8; 8] {
    (index as u64).to_be_bytes()
}

pub struct Workload {
    state: u64,
    value: [u8; VALUE_BYTES],
}

impl Workload {
    pub fn new(seed: u64) -> Self {
        Self {
            state: seed,
            value: [0; VALUE_BYTES],
        }
    }

    fn random(&mut self, bound: usize) -> usize {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        ((self.state >> 32) as usize) % bound
    }

    pub fn mixed(
        &mut self,
        system: &System,
        keys: usize,
        ops: usize,
        write_pct: usize,
    ) -> Result<Duration> {
        let start = Instant::now();
        for op in 0..ops {
            let tree = self.random(system.trees.len());
            let hot = self.random(100) < 80;
            if op * 37 % 100 < write_pct {
                // Two update bands keep updates in a realistic bounded key
                // range. Read popularity is governed by a wider hot region.
                let index = if hot {
                    self.random(1024)
                } else {
                    1024 + self.random(1024)
                };
                self.value[..8].copy_from_slice(&self.state.to_le_bytes());
                system.trees[tree].put(&key(index), &self.value)?;
            } else {
                let index = if hot {
                    2048 + self.random(2304)
                } else {
                    self.random(keys)
                };
                let value = system.trees[tree].get(&key(index))?;
                assert_eq!(value.as_ref().map(Vec::len), Some(VALUE_BYTES));
            }
        }
        system.settle(false)?;
        Ok(start.elapsed())
    }

    pub fn writes(
        &mut self,
        system: &System,
        keys: usize,
        ops: usize,
        hot_pct: usize,
    ) -> Result<FlushRun> {
        let hot_trees = if hot_pct == 50 { 4 } else { 2 };
        let mut hot_bytes = 0_u64;
        let mut total_bytes = 0_u64;
        let start = Instant::now();
        for op in 0..ops {
            let id = if op * 37 % 100 < hot_pct {
                self.random(hot_trees)
            } else {
                hot_trees + self.random(system.trees.len() - hot_trees)
            };
            let index = self.random(keys);
            self.value[..8].copy_from_slice(&self.state.to_le_bytes());
            system.trees[id].put(&key(index), &self.value)?;
            if op % 211 == 0 {
                for tree in system.pool.tree_stats() {
                    let bytes = tree.write_memory_bytes() as u64;
                    total_bytes += bytes;
                    if tree.tree_id < hot_trees as u64 {
                        hot_bytes += bytes;
                    }
                }
            }
        }
        system.settle(true)?;
        Ok(FlushRun {
            elapsed: start.elapsed(),
            hot_share: hot_bytes as f64 / total_bytes as f64,
        })
    }
}

pub struct FlushRun {
    pub elapsed: Duration,
    pub hot_share: f64,
}

#[derive(Clone, Copy, Default)]
pub struct Counters {
    pub flush: u64,
    pub merge: u64,
    pub flush_mem: u64,
    pub flush_log: u64,
}

impl Counters {
    fn from_trees(trees: &[TreeMemoryStats]) -> Self {
        Self {
            flush: trees.iter().map(|tree| tree.flush_write_bytes).sum(),
            merge: trees.iter().map(|tree| tree.merge_write_bytes).sum(),
            flush_mem: trees.iter().map(|tree| tree.flush_mem_count).sum(),
            flush_log: trees.iter().map(|tree| tree.flush_log_count).sum(),
        }
    }

    pub fn bytes_written(self) -> u64 {
        self.flush + self.merge
    }
}

#[derive(Clone, Copy, Default)]
pub struct Cost {
    pub write: f64,
    pub merge_read: f64,
    pub query_read: f64,
}

impl Cost {
    pub fn observed(ops: usize, before: Counters, after: Counters, reads: TunerReadWindow) -> Self {
        let scale = ops as f64 * KIB;
        Self {
            write: (after.bytes_written() - before.bytes_written()) as f64 / scale,
            merge_read: reads.merge.disk_bytes as f64 / scale,
            query_read: reads.query.disk_bytes as f64 / scale,
        }
    }

    pub fn weighted(self, write_weight: f64) -> f64 {
        write_weight * self.write + self.merge_read + self.query_read
    }
}

pub fn write_amplification(bytes: u64, ops: usize) -> f64 {
    bytes as f64 / ((VALUE_BYTES + size_of::<u64>()) * ops) as f64
}
