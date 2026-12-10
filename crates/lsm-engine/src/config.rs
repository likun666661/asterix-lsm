use std::sync::Arc;

use crate::{BlockCache, Error, Result, WriteMemoryPool};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FlowControlPolicy {
    #[default]
    NoLimitHardStall,
    RateLimiterPacing,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CompactionSelection {
    RoundRobin,
    #[default]
    MinOverlap,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum CompactionPolicy {
    /// Partitioned leveling, using the configured SSTable selection strategy.
    #[default]
    Leveling,
    /// Run-based tiering. Zero uses the level size multiplier.
    Tiering { runs_per_level: usize },
    /// Tiered upper levels with a single disjoint bottom run.
    LazyLeveling { runs_per_level: usize },
    /// Tiered upper levels and a separately configurable bottom run limit.
    FluidLsm { k_runs: usize, z_last_runs: usize },
    /// Partitioned tiering using deterministic key-space guards.
    PebblesGuards {
        max_tables_per_guard: usize,
        guard_prob: f64,
    },
    /// Rank-based merging of a bounded stack of disk runs.
    Binomial { max_components: usize },
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum BloomPolicy {
    #[default]
    Uniform,
    Monkey {
        avg_bits_per_key: f64,
    },
    ElasticBf {
        avg_bits_per_key: f64,
        num_slices: u8,
        max_bits_per_key: f64,
    },
}

#[derive(Clone, Debug)]
pub struct CompactionConfig {
    /// Total number of levels, including L0. The last level has no size limit.
    pub levels: usize,
    pub l0_compaction_trigger: usize,
    pub l0_slowdown_trigger: usize,
    pub l0_stop_writes_trigger: usize,
    pub l1_base_size: u64,
    pub level_size_multiplier: u32,
    pub target_sstable_size: usize,
    pub strict_l0_merge_count: bool,
    pub max_compaction_threads: usize,
    pub selection: CompactionSelection,
    pub policy: CompactionPolicy,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            levels: 7,
            l0_compaction_trigger: 4,
            l0_slowdown_trigger: 8,
            l0_stop_writes_trigger: 12,
            l1_base_size: 64 << 20,
            level_size_multiplier: 10,
            target_sstable_size: 8 << 20,
            strict_l0_merge_count: false,
            max_compaction_threads: 1,
            selection: CompactionSelection::MinOverlap,
            policy: CompactionPolicy::Leveling,
        }
    }
}

impl CompactionConfig {
    pub(crate) fn level_limit(&self, level: usize) -> u64 {
        self.l1_base_size
            .saturating_mul(u64::from(self.level_size_multiplier).saturating_pow(level as u32 - 1))
    }
}

#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub memtable_bytes: usize,
    pub max_imm_memtables: usize,
    pub data_block_bytes: usize,
    pub bloom_bits_per_key: u8,
    pub bloom_policy: BloomPolicy,
    /// Decoded data block capacity, measured in bytes across all shards.
    pub block_cache_bytes: usize,
    pub block_cache_shards: usize,
    /// Maximum aggregate flush and compaction output in decimal MB/s.
    pub bg_io_bandwidth_mb_per_sec: Option<f64>,
    /// Bytes between background data syncs. Zero syncs only at file completion.
    pub periodic_sync_bytes: usize,
    /// Sync every WAL append before acknowledging it. With false, a machine
    /// crash can lose unflushed writes; WAL rotation and explicit close sync it.
    pub sync_wal: bool,
    pub flow_control: FlowControlPolicy,
    pub compaction: CompactionConfig,
    /// Enable live-entry maps and mutable delete bitmaps. `None` is the Stage 1 path.
    pub bitmap_concurrency: Option<crate::BitmapConcurrencyMode>,
    /// Opt in to PAX tables. Requires mutable delete bitmaps.
    pub columnar_schema: Option<crate::ColumnarSchema>,
    /// Build per-SSTable text indexes. Requires mutable delete bitmaps.
    pub inverted_index: Option<crate::InvertedIndexConfig>,
    /// Optional stable label within a write pool. Cache namespaces are unique
    /// per open, including when a caller reuses this identifier after closing.
    pub tree_id: Option<u64>,
    pub shared_cache: Option<Arc<BlockCache>>,
    pub write_pool: Option<Arc<WriteMemoryPool>>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            memtable_bytes: 8 << 20,
            max_imm_memtables: 1,
            data_block_bytes: 8 << 10,
            bloom_bits_per_key: 10,
            bloom_policy: BloomPolicy::Uniform,
            block_cache_bytes: 64 << 20,
            block_cache_shards: 16,
            bg_io_bandwidth_mb_per_sec: None,
            periodic_sync_bytes: 16 << 20,
            sync_wal: true,
            flow_control: FlowControlPolicy::default(),
            compaction: CompactionConfig::default(),
            bitmap_concurrency: None,
            columnar_schema: None,
            inverted_index: None,
            tree_id: None,
            shared_cache: None,
            write_pool: None,
        }
    }
}

impl EngineConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        if let Some(schema) = &self.columnar_schema {
            schema.validate()?;
            if self.bitmap_concurrency.is_none() {
                return Err(Error::InvalidConfig(
                    "columnar tables require mutable bitmaps",
                ));
            }
        }
        if let Some(index) = &self.inverted_index
            && (self.bitmap_concurrency.is_none() || index.roaring_threshold < 3)
        {
            return Err(Error::InvalidConfig(
                "inverted indexes require mutable bitmaps and a threshold of at least 3",
            ));
        }
        let c = &self.compaction;
        if self.memtable_bytes == 0
            || self.max_imm_memtables == 0
            || !(64..=16 << 20).contains(&self.data_block_bytes)
            || self.bloom_bits_per_key > 40
            || self.block_cache_shards == 0
            || !(2..=64).contains(&c.levels)
            || c.l0_compaction_trigger == 0
            || c.l0_compaction_trigger > c.l0_stop_writes_trigger
            || c.l0_slowdown_trigger == 0
            || c.l0_slowdown_trigger >= c.l0_stop_writes_trigger
            || c.l1_base_size == 0
            || c.level_size_multiplier < 2
            || c.target_sstable_size == 0
            || c.max_compaction_threads == 0
            || self
                .bg_io_bandwidth_mb_per_sec
                .is_some_and(|rate| !rate.is_finite() || !(0.001..=1e9).contains(&rate))
        {
            return Err(Error::InvalidConfig(
                "invalid size, bandwidth, level, or trigger",
            ));
        }
        let valid_compaction = match c.policy {
            CompactionPolicy::FluidLsm { z_last_runs, .. } => z_last_runs > 0,
            CompactionPolicy::PebblesGuards {
                max_tables_per_guard,
                guard_prob,
            } => max_tables_per_guard > 0 && (0.0..=1.0).contains(&guard_prob),
            CompactionPolicy::Binomial { max_components } => max_components > 0,
            _ => true,
        };
        let valid_bloom = match self.bloom_policy {
            BloomPolicy::Uniform => true,
            BloomPolicy::Monkey { avg_bits_per_key } => (0.0..=32.0).contains(&avg_bits_per_key),
            BloomPolicy::ElasticBf {
                avg_bits_per_key,
                num_slices,
                max_bits_per_key,
            } => {
                num_slices > 0
                    && (0.0..=32.0).contains(&max_bits_per_key)
                    && max_bits_per_key / f64::from(num_slices) > 0.0
                    && (0.0..=max_bits_per_key).contains(&avg_bits_per_key)
            }
        };
        if !valid_compaction || !valid_bloom {
            return Err(Error::InvalidConfig(
                "invalid compaction or Bloom policy parameters",
            ));
        }
        Ok(())
    }
}
