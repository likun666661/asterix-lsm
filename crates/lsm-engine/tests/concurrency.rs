use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use lsm_engine::{CompactionConfig, CompactionSelection, DB, EngineConfig, FlowControlPolicy};

const WRITERS: u32 = 6;
const KEYS: u32 = 150;
const ROUNDS: u32 = 4;

fn key(writer: u32, index: u32) -> [u8; 8] {
    ((u64::from(writer) << 32) | u64::from(index)).to_be_bytes()
}

fn value(writer: u32, index: u32, round: u32) -> Vec<u8> {
    let mut bytes = key(writer, index).to_vec();
    bytes.extend_from_slice(&round.to_be_bytes());
    bytes.extend_from_slice(&[writer as u8; 64]);
    bytes
}

#[test]
fn concurrent_writers_readers_flush_and_parallel_compaction_reopen() {
    for (policy, selection, strict) in [
        (
            FlowControlPolicy::NoLimitHardStall,
            CompactionSelection::MinOverlap,
            false,
        ),
        (
            FlowControlPolicy::RateLimiterPacing,
            CompactionSelection::RoundRobin,
            true,
        ),
    ] {
        run(policy, selection, strict);
    }
}

fn run(policy: FlowControlPolicy, selection: CompactionSelection, strict: bool) {
    let dir = tempfile::tempdir().unwrap();
    let config = EngineConfig {
        memtable_bytes: 8 << 10,
        max_imm_memtables: 3,
        data_block_bytes: 512,
        block_cache_bytes: 32 << 10,
        block_cache_shards: 8,
        sync_wal: false,
        flow_control: policy,
        compaction: CompactionConfig {
            levels: 5,
            l0_compaction_trigger: 2,
            l0_slowdown_trigger: 3,
            l0_stop_writes_trigger: 5,
            l1_base_size: 24 << 10,
            level_size_multiplier: 3,
            target_sstable_size: 4 << 10,
            strict_l0_merge_count: strict,
            max_compaction_threads: 4,
            selection,
            policy: Default::default(),
        },
        ..EngineConfig::default()
    };
    let db = Arc::new(DB::open(dir.path(), config.clone()).unwrap());
    let start = Barrier::new(WRITERS as usize + 4);
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let (db, start) = (&db, &start);
                scope.spawn(move || {
                    start.wait();
                    for round in 0..ROUNDS {
                        for index in 0..KEYS {
                            let key = key(writer, index);
                            if round > 0 && index % 7 == 0 {
                                db.delete(&key).unwrap();
                                assert_eq!(db.get(&key).unwrap(), None);
                            } else {
                                let value = value(writer, index, round);
                                db.put(&key, &value).unwrap();
                                assert_eq!(db.get(&key).unwrap(), Some(value));
                            }
                        }
                        db.put(b"shared", &writer.to_be_bytes()).unwrap();
                    }
                })
            })
            .collect();
        let other: Vec<_> = (0..4u32)
            .map(|task| {
                let (db, start, stop) = (&db, &start, &stop);
                scope.spawn(move || {
                    start.wait();
                    let mut passes = 0;
                    while !stop.load(Ordering::Acquire) {
                        if task == 0 {
                            db.flush().unwrap();
                            thread::yield_now();
                        } else {
                            let writer = (passes + task) % WRITERS;
                            let first = (passes * 13) % (KEYS - 20);
                            let start = key(writer, first);
                            let end = key(writer, first + 20);
                            let range = db.scan(&start, &end).unwrap();
                            assert!(range.windows(2).all(|pair| pair[0].0 < pair[1].0));
                            for (k, v) in range {
                                assert!(
                                    start.as_slice() <= k.as_slice()
                                        && k.as_slice() < end.as_slice()
                                );
                                assert_eq!(v[..8], k);
                                assert!(u32::from_be_bytes(v[8..12].try_into().unwrap()) < ROUNDS);
                            }
                        }
                        passes += 1;
                    }
                    assert!(passes > 0);
                })
            })
            .collect();
        let result = writers
            .into_iter()
            .map(|writer| writer.join())
            .collect::<Vec<_>>();
        stop.store(true, Ordering::Release);
        for writer in result {
            writer.unwrap();
        }
        for task in other {
            task.join().unwrap();
        }
    });
    let db = Arc::into_inner(db).unwrap();
    let shared = db.get(b"shared").unwrap().unwrap();
    db.flush().unwrap();
    db.wait_for_compaction().unwrap();
    let metrics = db.metrics();
    assert!(metrics.flushes > 20 && metrics.l0_compactions > 10);
    assert!(metrics.level_files.iter().skip(2).any(|&files| files > 0));
    if strict {
        assert_eq!(
            metrics.l0_compaction_input_files,
            2 * metrics.l0_compactions
        );
    }
    db.close().unwrap();

    let db = DB::open(dir.path(), config).unwrap();
    assert_eq!(db.get(b"shared").unwrap(), Some(shared));
    let expected = (0..WRITERS)
        .flat_map(|writer| {
            (0..KEYS)
                .filter(|i| i % 7 != 0)
                .map(move |i| (key(writer, i).to_vec(), value(writer, i, ROUNDS - 1)))
        })
        .collect::<Vec<_>>();
    assert_eq!(db.scan(&key(0, 0), &key(WRITERS, 0)).unwrap(), expected);
    for writer in 0..WRITERS {
        for index in 0..KEYS {
            let expected = (index % 7 != 0).then(|| value(writer, index, ROUNDS - 1));
            assert_eq!(db.get(&key(writer, index)).unwrap(), expected);
        }
    }
}
