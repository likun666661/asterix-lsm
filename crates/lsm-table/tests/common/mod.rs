use lsm_engine::{CompactionConfig, EngineConfig};
use lsm_table::{DatasetConfig, MaintenanceStrategy, Tweet};

pub fn config(strategy: MaintenanceStrategy) -> DatasetConfig {
    let engine = EngineConfig {
        memtable_bytes: 12 << 10,
        max_imm_memtables: 3,
        data_block_bytes: 1024,
        block_cache_bytes: 32 << 10,
        block_cache_shards: 2,
        sync_wal: false,
        compaction: CompactionConfig {
            levels: 4,
            l0_compaction_trigger: 2,
            l0_slowdown_trigger: 6,
            l0_stop_writes_trigger: 10,
            l1_base_size: 32 << 10,
            level_size_multiplier: 3,
            target_sstable_size: 16 << 10,
            max_compaction_threads: 2,
            ..CompactionConfig::default()
        },
        ..EngineConfig::default()
    };
    DatasetConfig {
        strategy,
        primary: engine.clone(),
        pki: engine.clone(),
        secondary: engine,
        ..DatasetConfig::default()
    }
}

pub fn tweet(id: i64, user_id: i64, created_ts: i64) -> Tweet {
    Tweet {
        id,
        user_id,
        created_ts,
        payload: format!("tweet-{id}-{user_id}-{created_ts}-{}", "é".repeat(225)),
    }
}
