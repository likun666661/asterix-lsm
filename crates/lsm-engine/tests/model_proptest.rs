use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::Command;

use lsm_engine::{CompactionConfig, CompactionSelection, DB, EngineConfig, FlowControlPolicy};
use proptest::prelude::*;
use proptest::test_runner::{FileFailurePersistence, TestCaseResult, TestRunner};

const CRASH_EXIT: i32 = 86;
const CRASH_DIR: &str = "ASTERIX_TEST_CRASH_DIR";

#[derive(Clone, Debug)]
enum Op {
    Put(u8, Vec<u8>),
    Delete(u8),
    Get(u8),
    Scan(u8, u8),
    Flush,
    Compact,
    Reopen,
    CrashWrite(u8, bool, bool),
}

fn config(strict: bool, round_robin: bool) -> EngineConfig {
    EngineConfig {
        memtable_bytes: 640,
        max_imm_memtables: 2,
        data_block_bytes: 128,
        block_cache_bytes: 4096,
        block_cache_shards: 4,
        sync_wal: false,
        compaction: CompactionConfig {
            levels: 4,
            strict_l0_merge_count: strict,
            selection: if round_robin {
                CompactionSelection::RoundRobin
            } else {
                CompactionSelection::MinOverlap
            },
            l0_compaction_trigger: 2,
            l0_slowdown_trigger: 4,
            l0_stop_writes_trigger: 6,
            l1_base_size: 1200,
            level_size_multiplier: 3,
            target_sstable_size: 512,
            max_compaction_threads: 2,
            policy: Default::default(),
        },
        ..EngineConfig::default()
    }
}

fn key(id: u8) -> Vec<u8> {
    match id {
        0 => vec![],
        1 => vec![0],
        2 => vec![255],
        _ => vec![0, id],
    }
}

fn operations() -> impl Strategy<Value = Vec<Op>> {
    prop::collection::vec(
        prop_oneof![
            18 => (0..48u8, prop::collection::vec(any::<u8>(), 0..96)).prop_map(|(k, v)| Op::Put(k, v)),
            5 => (0..48u8).prop_map(Op::Delete),
            4 => (0..48u8).prop_map(Op::Get),
            4 => (0..48u8, 0..48u8).prop_map(|(a, b)| Op::Scan(a, b)),
            4 => Just(Op::Flush),
            3 => Just(Op::Compact),
            2 => Just(Op::Reopen),
            1 => (0..48u8, any::<bool>(), any::<bool>()).prop_map(|(key, delete, torn)| Op::CrashWrite(key, delete, torn)),
        ],
        35..100,
    )
}

/// This helper is executed in another process. exit skips all DB destructors,
/// including WAL sync and worker joins. Each child acknowledges a sync'd write.
#[test]
#[ignore = "invoked by the crash/reopen state machine"]
fn crash_child() {
    let Ok(path) = std::env::var(CRASH_DIR) else {
        return;
    };
    let id: u8 = std::env::var("ASTERIX_TEST_CRASH_KEY")
        .unwrap()
        .parse()
        .unwrap();
    let delete = std::env::var("ASTERIX_TEST_CRASH_DELETE").unwrap() == "yes";
    let db = DB::open(
        path,
        EngineConfig {
            sync_wal: true,
            ..config(false, false)
        },
    )
    .unwrap();
    if delete {
        db.delete(&key(id)).unwrap();
    } else {
        db.put(&key(id), &[id, 0, 255]).unwrap();
    }
    std::process::exit(CRASH_EXIT);
}

fn crash(executable: &Path, path: &Path, id: u8, delete: bool, torn: bool) {
    let output = Command::new(executable)
        .args(["--exact", "crash_child", "--ignored"])
        .env(CRASH_DIR, path)
        .env("ASTERIX_TEST_CRASH_KEY", id.to_string())
        .env(
            "ASTERIX_TEST_CRASH_DELETE",
            if delete { "yes" } else { "no" },
        )
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(CRASH_EXIT),
        "crash child {}
{}
{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    if torn {
        let newest = fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "wal"))
            .max()
            .unwrap();
        let mut wal = OpenOptions::new().append(true).open(newest).unwrap();
        wal.write_all(&[0x10, 0x00, 0x00, 0x00, 0xef]).unwrap();
        wal.sync_data().unwrap();
    }
}

fn equivalent(db: &DB, model: &BTreeMap<Vec<u8>, Vec<u8>>) -> TestCaseResult {
    let expected = model
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect::<Vec<_>>();
    prop_assert_eq!(db.scan(&[], &[255, 255]).unwrap(), expected);
    for id in 0..48 {
        let k = key(id);
        prop_assert_eq!(db.get(&k).unwrap(), model.get(&k).cloned());
    }
    Ok(())
}

#[test]
fn matches_ordered_map_through_compaction_and_crash() {
    // Keep the child executable independent of Cargo replacing a binary
    // at the original path during a concurrent build.
    let child = tempfile::tempdir().unwrap();
    let executable = child.path().join("crash-child");
    fs::copy(std::env::current_exe().unwrap(), &executable).unwrap();
    let mut config = ProptestConfig::with_cases(256);
    config.failure_persistence = Some(Box::new(FileFailurePersistence::Direct(
        "tests/model_proptest.proptest-regressions",
    )));
    TestRunner::new(config)
        .run(
            &(any::<bool>(), any::<bool>(), operations()),
            |(strict, round_robin, ops)| run_case(&executable, strict, round_robin, ops),
        )
        .unwrap();
}

fn run_case(executable: &Path, strict: bool, round_robin: bool, ops: Vec<Op>) -> TestCaseResult {
    let dir = tempfile::tempdir().unwrap();
    let config = config(strict, round_robin);
    let mut db = DB::open(dir.path(), config.clone()).unwrap();
    let mut model = BTreeMap::new();
    for op in ops {
        match op {
            Op::Put(id, v) => {
                let k = key(id);
                db.put(&k, &v).unwrap();
                model.insert(k, v);
            }
            Op::Delete(id) => {
                let k = key(id);
                db.delete(&k).unwrap();
                model.remove(&k);
            }
            Op::Get(id) => {
                let k = key(id);
                prop_assert_eq!(db.get(&k).unwrap(), model.get(&k).cloned());
            }
            Op::Scan(a, b) => {
                let (start, end) = (key(a), key(b));
                let expected = model
                    .iter()
                    .filter(|&(k, _)| &start <= k && k < &end)
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect::<Vec<_>>();
                prop_assert_eq!(db.scan(&start, &end).unwrap(), expected);
            }
            Op::Flush => {
                db.flush().unwrap();
                equivalent(&db, &model)?;
            }
            Op::Compact => {
                db.flush().unwrap();
                db.wait_for_compaction().unwrap();
                let metrics = db.metrics();
                if strict {
                    prop_assert_eq!(
                        metrics.l0_compaction_input_files,
                        2 * metrics.l0_compactions
                    );
                }
                equivalent(&db, &model)?;
            }
            Op::Reopen => {
                drop(db);
                db = DB::open(dir.path(), config.clone()).unwrap();
                equivalent(&db, &model)?;
            }
            Op::CrashWrite(id, delete, torn) => {
                drop(db);
                crash(executable, dir.path(), id, delete, torn);
                if delete {
                    model.remove(&key(id));
                } else {
                    model.insert(key(id), vec![id, 0, 255]);
                }
                db = DB::open(dir.path(), config.clone()).unwrap();
                equivalent(&db, &model)?;
            }
        }
    }
    db.flush().unwrap();
    db.wait_for_compaction().unwrap();
    equivalent(&db, &model)?;
    db.close().unwrap();
    let db = DB::open(dir.path(), config).unwrap();
    equivalent(&db, &model)?;
    Ok(())
}

#[test]
fn oldest_l0_batch_leaves_overlapping_newer_tombstones_and_values_visible() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = config(true, false);
    limits.compaction.l0_compaction_trigger = 8;
    limits.compaction.l0_stop_writes_trigger = 10;
    let db = DB::open(dir.path(), limits).unwrap();
    db.put(b"a", b"old").unwrap();
    db.put(b"b", b"old").unwrap();
    db.flush().unwrap();
    db.delete(b"a").unwrap();
    db.put(b"only-old", b"survives").unwrap();
    db.flush().unwrap();
    db.put(b"a", b"middle").unwrap();
    db.flush().unwrap();
    db.put(b"b", b"middle").unwrap();
    db.flush().unwrap();
    db.put(b"a", b"new").unwrap();
    db.delete(b"b").unwrap();
    db.flush().unwrap();
    assert_eq!(db.metrics().l0_files, 5);
    db.close().unwrap();

    let config = EngineConfig {
        flow_control: FlowControlPolicy::RateLimiterPacing,
        ..config(true, false)
    };
    let db = DB::open(dir.path(), config.clone()).unwrap();
    db.wait_for_compaction().unwrap();
    let metrics = db.metrics();
    assert_eq!(metrics.l0_files, 1);
    assert_eq!(metrics.l0_compactions, 2);
    assert_eq!(metrics.l0_compaction_input_files, 4);
    db.close().unwrap();
    let db = DB::open(dir.path(), config).unwrap();
    assert_eq!(db.get(b"a").unwrap(), Some(b"new".to_vec()));
    assert_eq!(db.get(b"b").unwrap(), None);
    assert_eq!(
        db.scan(b"", b"z").unwrap(),
        vec![
            (b"a".to_vec(), b"new".to_vec()),
            (b"only-old".to_vec(), b"survives".to_vec()),
        ]
    );
}
