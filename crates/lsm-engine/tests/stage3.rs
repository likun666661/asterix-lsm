use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;

use lsm_engine::{
    BlockCache, CompactionConfig, DB, EngineConfig, FlushPolicy, MemoryTuner, TunerConfig,
    WriteMemoryPool,
};

fn config(
    id: usize,
    pool: Option<&Arc<WriteMemoryPool>>,
    cache: Option<&Arc<BlockCache>>,
) -> EngineConfig {
    EngineConfig {
        tree_id: Some(id as u64),
        write_pool: pool.cloned(),
        shared_cache: cache.cloned(),
        memtable_bytes: 96 << 10,
        block_cache_bytes: 64 << 10,
        data_block_bytes: 4096,
        sync_wal: false,
        compaction: CompactionConfig {
            levels: 3,
            l0_compaction_trigger: 2,
            l0_slowdown_trigger: 4,
            l0_stop_writes_trigger: 8,
            strict_l0_merge_count: true,
            l1_base_size: 192 << 10,
            level_size_multiplier: 3,
            target_sstable_size: 128 << 10,
            ..CompactionConfig::default()
        },
        ..EngineConfig::default()
    }
}

fn open(root: &Path, id: usize, options: EngineConfig) -> DB {
    DB::open(root.join(id.to_string()), options).unwrap()
}

fn key(index: usize) -> [u8; 8] {
    (index as u64).to_be_bytes()
}

#[test]
fn write_memory_pool_min_lsn_and_optimal_favor_hot_trees_over_static() {
    let run = |policy| {
        let root = tempfile::tempdir().unwrap();
        for id in 0..4 {
            let db = open(root.path(), id, config(id, None, None));
            for i in 0..768 {
                db.put(&key(i), &[id as u8; 1024]).unwrap();
            }
            db.flush().unwrap();
            db.wait_for_compaction().unwrap();
        }
        let pool = Arc::new(WriteMemoryPool::new(256 << 10, 8 << 20, policy).unwrap());
        let trees: Vec<_> = (0..4)
            .map(|id| open(root.path(), id, config(id, Some(&pool), None)))
            .collect();
        let step = Barrier::new(4);
        thread::scope(|scope| {
            for (id, tree) in trees.iter().enumerate() {
                let step = &step;
                scope.spawn(move || {
                    for round in 0..48 {
                        // Each wave issues 96 hot-tree and 24 cold-tree writes.
                        let count = if id == 0 { 96 } else { 8 };
                        for i in 0..count {
                            let index = ((round * count + i) * 161 + id * 29) % 768;
                            tree.put(&key(index), &[round as u8; 1024]).unwrap();
                        }
                        step.wait();
                    }
                });
            }
        });
        for tree in &trees {
            tree.flush().unwrap();
            tree.wait_for_compaction().unwrap();
        }
        let stats = pool.tree_stats();
        let hot = &stats[0];
        let total_disk: u64 = stats
            .iter()
            .map(|tree| tree.merge_write_bytes + tree.flush_write_bytes)
            .sum();
        (
            hot.flush_mem_count,
            hot.flush_mem_bytes / hot.flush_mem_count,
            total_disk,
        )
    };
    let static_result = run(FlushPolicy::Static);
    for policy in [FlushPolicy::MinLsn, FlushPolicy::Optimal] {
        let dynamic = run(policy);
        assert!(
            dynamic.0 < static_result.0,
            "{policy:?} {dynamic:?} vs {static_result:?}"
        );
        assert!(
            dynamic.1 > static_result.1,
            "{policy:?} {dynamic:?} vs {static_result:?}"
        );
        assert!(
            dynamic.2 < static_result.2,
            "{policy:?} {dynamic:?} vs {static_result:?}"
        );
    }
}

#[test]
fn write_memory_pool_log_truncation_flushes_oldest_lsn_tree() {
    for policy in [FlushPolicy::MinLsn, FlushPolicy::Optimal] {
        let root = tempfile::tempdir().unwrap();
        let pool = Arc::new(WriteMemoryPool::new(1 << 20, 4 << 10, policy).unwrap());
        let cold = open(root.path(), 0, config(0, Some(&pool), None));
        let hot = open(root.path(), 1, config(1, Some(&pool), None));
        cold.put(b"cold", &[11; 700]).unwrap();
        let oldest = pool.min_unflushed_lsn().unwrap();
        for i in 0..3 {
            hot.put(&[i], &[22; 900]).unwrap();
        }
        assert_eq!(pool.min_unflushed_lsn(), Some(oldest));
        hot.put(b"threshold", &[33; 740]).unwrap();
        assert_eq!(pool.min_unflushed_lsn(), Some(oldest + 1));
        assert_eq!(pool.tree_stats()[0].flush_log_count, 1);
        assert_eq!(pool.tree_stats()[1].flush_log_count, 0);
        assert_eq!(cold.get(b"cold").unwrap(), Some(vec![11; 700]));
        assert!(!root.path().join("0/00000000000000000001.wal").exists());
        drop(cold);
        drop(hot);
        // Unflushed, synced WAL records survive close and seed the next pool.
        let reopened = Arc::new(WriteMemoryPool::new(1 << 20, 4 << 10, policy).unwrap());
        let cold = open(root.path(), 0, config(0, Some(&reopened), None));
        let hot = open(root.path(), 1, config(1, Some(&reopened), None));
        assert_eq!(reopened.min_unflushed_lsn(), Some(oldest + 1));
        assert_eq!(hot.get(b"threshold").unwrap(), Some(vec![33; 740]));
        cold.put(b"new", b"lsn").unwrap();
        assert_eq!(cold.get_versioned(b"new").unwrap().unwrap().0, oldest + 5);
    }
}

#[test]
fn memory_tuner_converges_and_adapts_on_real_multi_lsm_phase_shift() {
    const K: usize = 2;
    const KEYS: usize = 1536;
    const TOTAL: usize = 768 << 10;
    const INITIAL: usize = 96 << 10;
    const WINDOW: usize = 8192;
    let root = tempfile::tempdir().unwrap();
    let mut reference: [BTreeMap<_, _>; K] = std::array::from_fn(|_| BTreeMap::new());
    for (id, rows) in reference.iter_mut().enumerate() {
        let db = open(root.path(), id, config(id, None, None));
        for i in 0..KEYS {
            let value = vec![id as u8; 928];
            db.put(&key(i), &value).unwrap();
            rows.insert(key(i), value);
        }
        db.flush().unwrap();
        db.wait_for_compaction().unwrap();
    }

    let cache = Arc::new(BlockCache::with_ghost(TOTAL - INITIAL, 1, TOTAL / 4));
    let pool = Arc::new(WriteMemoryPool::new(INITIAL, 6 << 20, FlushPolicy::Optimal).unwrap());
    let trees: Vec<_> = (0..K)
        .map(|id| open(root.path(), id, config(id, Some(&pool), Some(&cache))))
        .collect();
    let mut tuner = MemoryTuner::new(
        Arc::clone(&pool),
        Arc::clone(&cache),
        TunerConfig {
            total_memory_bytes: TOTAL,
            min_write_memory_bytes: INITIAL,
            min_cache_bytes: 64 << 10,
            write_weight: 2.0,
            min_step_bytes: 4 << 10,
            ..TunerConfig::default()
        },
    )
    .unwrap();
    let mut random = 0xc728_d16e_8543_1247_u64;
    let mut next = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random >> 32) as usize
    };
    let mut budgets = Vec::new();
    let mut reads = [0; 2];
    for cycle in 0..22 {
        let phase = usize::from(cycle >= 10);
        let write_pct = if phase == 0 { 50 } else { 5 };
        for _ in 0..WINDOW {
            let id = next() % K;
            if next() % 100 < write_pct {
                let index = next() % 96;
                let value = vec![cycle as u8; 928];
                trees[id].put(&key(index), &value).unwrap();
                reference[id].insert(key(index), value);
            } else {
                // The hot read set exceeds the live cache once write memory
                // has expanded. Both phases use the same key distribution.
                let index = if next() % 100 < 80 {
                    128 + next() % 360
                } else {
                    next() % KEYS
                };
                assert_eq!(
                    trees[id].get(&key(index)).unwrap().as_ref(),
                    reference[id].get(&key(index))
                );
            }
        }
        for tree in &trees {
            tree.wait_for_compaction().unwrap();
        }
        let decision = tuner.tune(WINDOW as u64).unwrap();
        assert_eq!(decision.new_write_bytes + decision.new_cache_bytes, TOTAL);
        assert_eq!(decision.new_write_bytes, pool.write_memory_budget());
        assert_eq!(decision.new_cache_bytes, cache.capacity_bytes());
        assert!(decision.reads.query.disk_reads > 0);
        reads[phase] += decision.reads.query.ghost_saved_reads;
        budgets.push(decision.new_write_bytes);
    }
    assert!(reads.into_iter().all(|hits| hits > 0));
    assert!(budgets[9] > INITIAL + (64 << 10), "{budgets:?}");
    assert!(budgets[21] + (32 << 10) < budgets[9], "{budgets:?}");
    let tail = &budgets[18..];
    assert!(
        tail.iter().max().unwrap() - tail.iter().min().unwrap() < TOTAL / 6,
        "{budgets:?}"
    );

    for (db, expected) in trees.into_iter().zip(&reference) {
        db.close().unwrap();
        assert_eq!(expected.len(), KEYS);
    }
    for (id, expected) in reference.iter().enumerate() {
        let db = open(root.path(), id, config(id, None, None));
        let actual = db.scan(&key(0), &key(KEYS)).unwrap();
        assert_eq!(
            actual,
            expected
                .iter()
                .map(|(k, v)| (k.to_vec(), v.clone()))
                .collect::<Vec<_>>()
        );
    }
}
