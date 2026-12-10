use std::collections::BTreeMap;

use lsm_engine::{BloomPolicy, CompactionConfig, CompactionPolicy, DB, EngineConfig};

type Oracle = BTreeMap<Vec<u8>, Vec<u8>>;

fn key(n: u32) -> [u8; 4] {
    n.to_be_bytes()
}

fn config(policy: CompactionPolicy) -> EngineConfig {
    EngineConfig {
        memtable_bytes: 128 << 10,
        data_block_bytes: 512,
        block_cache_bytes: 4 << 10,
        block_cache_shards: 1,
        sync_wal: false,
        compaction: CompactionConfig {
            levels: 4,
            l0_compaction_trigger: 2,
            l0_slowdown_trigger: 4,
            l0_stop_writes_trigger: 6,
            l1_base_size: 8 << 10,
            level_size_multiplier: 3,
            target_sstable_size: 2 << 10,
            max_compaction_threads: 3,
            strict_l0_merge_count: true,
            policy,
            ..CompactionConfig::default()
        },
        ..EngineConfig::default()
    }
}

fn exact(db: &DB, oracle: &Oracle, key_space: u32) {
    for n in 0..key_space {
        assert_eq!(
            db.get(&key(n)).unwrap().as_ref(),
            oracle.get(key(n).as_slice()),
            "key {n}"
        );
    }
    for (start, width) in [
        (0, key_space),
        (1, 9),
        (99, 40),
        (217, 3),
        (400, 175),
        (300, 0),
    ] {
        let found = db.scan(&key(start), &key(start + width)).unwrap();
        assert!(
            oracle
                .range(key(start).to_vec()..key(start + width).to_vec())
                .eq(found.iter().map(|(key, value)| (key, value)))
        );
    }
    let keys: Vec<_> = (0..key_space).map(key).collect();
    let keys: Vec<&[u8]> = keys.iter().map(|key| key.as_slice()).collect();
    let (values, _) = db.multi_get_batched(&keys, 127, true).unwrap();
    assert!(
        values
            .iter()
            .map(Option::as_ref)
            .eq(keys.iter().map(|key| oracle.get(*key)))
    );
}

#[test]
fn every_compaction_policy_has_exact_point_range_and_reopen_parity() {
    use CompactionPolicy::*;
    for policy in [
        Leveling,
        Tiering { runs_per_level: 3 },
        LazyLeveling { runs_per_level: 2 },
        FluidLsm {
            k_runs: 2,
            z_last_runs: 2,
        },
        PebblesGuards {
            max_tables_per_guard: 3,
            guard_prob: 0.015,
        },
        Binomial { max_components: 3 },
    ] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(policy);
        let mut db = DB::open(dir.path(), cfg.clone()).unwrap();
        let mut oracle = Oracle::new();
        for batch in 0..27 {
            for i in 0..139 {
                // First bring up multiple levels with disjoint runs, then
                // update overlapping keys across old run/guard boundaries.
                let n = if batch < 8 {
                    (batch * 139 + i) * 2
                } else {
                    2 * ((i * 71 + batch * 51) % 1_112)
                };
                let k = key(n);
                if batch >= 8 && (i + batch) % 5 == 0 {
                    db.delete(&k).unwrap();
                    oracle.remove(k.as_slice());
                } else {
                    let value = vec![(i ^ batch) as u8; 71];
                    db.put(&k, &value).unwrap();
                    oracle.insert(k.to_vec(), value);
                }
            }
            db.flush().unwrap();
            db.wait_for_compaction().unwrap();
            if batch == 11 {
                exact(&db, &oracle, 2_240);
                db.close().unwrap();
                db = DB::open(dir.path(), cfg.clone()).unwrap();
                exact(&db, &oracle, 2_240);
            }
        }
        assert!(db.metrics().compactions > 6, "{policy:?}");
        exact(&db, &oracle, 2_240);
        let shape: Vec<_> = db
            .bloom_stats_by_level()
            .into_iter()
            .map(|s| (s.runs, s.entries))
            .collect();
        let metrics = db.metrics();
        db.close().unwrap();
        let db = DB::open(dir.path(), cfg).unwrap();
        exact(&db, &oracle, 2_240);
        assert_eq!(db.metrics().sstable_bytes, metrics.sstable_bytes);
        assert_eq!(
            db.metrics().live_entries_in_sstables,
            metrics.live_entries_in_sstables
        );
        assert_eq!(
            db.bloom_stats_by_level()
                .into_iter()
                .map(|s| (s.runs, s.entries))
                .collect::<Vec<_>>(),
            shape
        );
        // Drop with a synced, unflushed overwrite and tombstone so replay
        // must combine the WAL with the previously verified run layout.
        db.put(&key(2_241), b"unflushed").unwrap();
        db.delete(&key(4)).unwrap();
        db.sync_wal().unwrap();
        oracle.insert(key(2_241).to_vec(), b"unflushed".to_vec());
        oracle.remove(key(4).as_slice());
        drop(db);
        let db = DB::open(dir.path(), config(policy)).unwrap();
        exact(&db, &oracle, 2_250);
        db.close().unwrap();
    }
}

#[test]
fn tiering_counts_a_split_run_once() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(CompactionPolicy::Tiering { runs_per_level: 3 });
    let db = DB::open(dir.path(), cfg.clone()).unwrap();
    for run in 1..=3 {
        for batch in 0..2 {
            for index in 0..220 {
                let id = run * 500 + batch * 220 + index;
                db.put(&key(id), &[7; 80]).unwrap();
            }
            db.flush().unwrap();
        }
        db.wait_for_compaction().unwrap();
        let files = db.metrics().level_files;
        let levels = db.bloom_stats_by_level();
        if run < 3 {
            assert!(files[1] > run as usize);
            assert_eq!(levels[1].runs, run as usize);
            assert_eq!(files[2], 0);
        } else {
            assert_eq!(levels[1].runs, 0);
            assert_eq!(levels[2].runs, 1);
            assert!(files[2] > 3);
        }
    }
    db.close().unwrap();
    let db = DB::open(dir.path(), cfg).unwrap();
    assert_eq!(db.bloom_stats_by_level()[2].runs, 1);
    assert_eq!(db.get(&key(500)).unwrap(), Some(vec![7; 80]));
}

#[test]
fn monkey_bypasses_the_bottom_and_counts_only_file_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(CompactionPolicy::Leveling);
    cfg.compaction.l1_base_size = 1 << 20;
    cfg.compaction.target_sstable_size = 1 << 20;
    cfg.bloom_policy = BloomPolicy::Monkey {
        avg_bits_per_key: 0.13,
    };
    let db = DB::open(dir.path(), cfg.clone()).unwrap();
    let mut oracle = Oracle::new();
    for batch in 0..3 {
        let count = if batch == 2 { 80 } else { 2_048 };
        for index in 0..count {
            let k = key((batch * 2_048 + index) * 2);
            db.put(&k, &[9; 32]).unwrap();
            oracle.insert(k.to_vec(), vec![9; 32]);
        }
        db.flush().unwrap();
        db.wait_for_compaction().unwrap();
    }
    db.rebalance_blooms().unwrap();
    let levels = db.bloom_stats_by_level();
    assert_eq!(levels[0].memory_bytes, 64);
    assert_eq!(levels[1].entries, 4_096);
    assert_eq!(levels[1].memory_bytes, 0);
    db.clear_block_cache();
    db.reset_read_metrics();
    for _ in 0..2 {
        assert_eq!(db.get(&key(9)).unwrap(), None);
    }
    let metrics = db.metrics();
    assert_eq!(metrics.block_reads, 1);
    assert_eq!(metrics.bloom_probes, 2);
    assert_eq!(metrics.bloom_false_positives, 2);
    assert_eq!(metrics.bloom_fpr(), 1.0);
    assert_eq!(metrics.bloom_negatives, 0);
    exact(&db, &oracle, 9_000);
    db.close().unwrap();
    let db = DB::open(dir.path(), cfg).unwrap();
    assert_eq!(db.bloom_stats_by_level()[1].memory_bytes, 0);
    exact(&db, &oracle, 9_000);
}

#[test]
fn elastic_respects_the_byte_cap_and_moves_slices_with_heat() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(CompactionPolicy::Leveling);
    cfg.compaction.l1_base_size = 1 << 20;
    cfg.compaction.target_sstable_size = 16 << 10;
    cfg.bloom_policy = BloomPolicy::ElasticBf {
        avg_bits_per_key: 2.0,
        num_slices: 8,
        max_bits_per_key: 16.0,
    };
    let db = DB::open(dir.path(), cfg.clone()).unwrap();
    let mut oracle = Oracle::new();
    let cap = |db: &DB| {
        let metrics = db.metrics();
        assert!(
            metrics.bloom_memory_bytes
                <= (metrics.live_entries_in_sstables as f64 / 4.0).round() as u64
        );
    };
    for batch in 0..8 {
        for index in 0..256 {
            let key = key((batch * 256 + index) * 2);
            db.put(&key, &[8; 96]).unwrap();
            oracle.insert(key.to_vec(), vec![8; 96]);
        }
        db.flush().unwrap();
        db.wait_for_compaction().unwrap();
        cap(&db);
    }
    let mut previous_hot = None;
    for id in [15, 4_003] {
        for _ in 0..1_000 {
            assert_eq!(db.get(&key(id)).unwrap(), None);
            assert_eq!(db.get(&key(id - 1)).unwrap(), Some(vec![8; 96]));
        }
        db.rebalance_elastic_blooms().unwrap();
        cap(&db);
        let heat = db.elastic_slice_histogram();
        let &(hot, slices, accesses) = heat.iter().max_by_key(|entry| entry.2).unwrap();
        assert_eq!(accesses, 2_000);
        assert!(slices > 1);
        assert!(
            heat.iter()
                .any(|&(_, active, seen)| active < slices && seen == 0)
        );
        if let Some(previous) = previous_hot {
            assert_ne!(hot, previous);
            assert!(
                heat.iter()
                    .any(|&(table, active, _)| table == previous && active < slices)
            );
        }
        previous_hot = Some(hot);
    }
    db.close().unwrap();
    let db = DB::open(dir.path(), cfg).unwrap();
    cap(&db);
    exact(&db, &oracle, 4_100);
}

#[test]
fn lazy_leveling_normalizes_an_exposed_overlapping_bottom() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(CompactionPolicy::Tiering { runs_per_level: 10 });
    cfg.compaction.l1_base_size = 1 << 20;
    let db = DB::open(dir.path(), cfg.clone()).unwrap();
    for batch in 0..4 {
        for n in 0..120 {
            db.put(&key(n * 2), &[batch; 32]).unwrap();
        }
        db.flush().unwrap();
        db.wait_for_compaction().unwrap();
    }
    assert_eq!(db.bloom_stats_by_level()[1].runs, 2);
    db.close().unwrap();

    cfg.compaction.policy = CompactionPolicy::LazyLeveling { runs_per_level: 2 };
    let db = DB::open(dir.path(), cfg).unwrap();
    assert_eq!(db.get(&key(80)).unwrap(), Some(vec![3; 32]));
    db.wait_for_compaction().unwrap();
    assert_eq!(db.bloom_stats_by_level()[1].runs, 1);
    assert_eq!(db.scan(&key(0), &key(240)).unwrap().len(), 120);
    db.close().unwrap();
}
