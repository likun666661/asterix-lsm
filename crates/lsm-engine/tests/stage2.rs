use std::fs;
use std::path::Path;
use std::process::Command;

use lsm_engine::{BitmapConcurrencyMode, CompactionConfig, DB, EngineConfig, FilterScanMode};

const CRASH_PATH: &str = "ASTERIX_STAGE2_ENGINE_CRASH";

fn config(bitmap_concurrency: Option<BitmapConcurrencyMode>) -> EngineConfig {
    EngineConfig {
        bitmap_concurrency,
        sync_wal: true,
        block_cache_bytes: 0,
        data_block_bytes: 1024,
        compaction: CompactionConfig {
            l0_compaction_trigger: 6,
            ..CompactionConfig::default()
        },
        ..EngineConfig::default()
    }
}

#[test]
fn batched_preserves_order_duplicates_misses_and_tombstones_without_cache() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(dir.path(), config(None)).unwrap();
    for id in 0..300u16 {
        db.put(&id.to_be_bytes(), &id.to_le_bytes()).unwrap();
    }
    db.flush().unwrap();
    for id in (0..300u16).step_by(17) {
        db.delete(&id.to_be_bytes()).unwrap();
    }
    db.flush().unwrap();
    db.put(&42u16.to_be_bytes(), b"changed").unwrap();
    let keys: Vec<_> = (0..350u16).flat_map(|id| [id.to_be_bytes(); 2]).collect();
    let keys: Vec<_> = keys.iter().map(|key| key.as_slice()).collect();
    let (expected, naive) = db.multi_get_naive(&keys).unwrap();
    for batch in [1, 31, 4096, usize::MAX] {
        for cursor in [false, true] {
            let (actual, stats) = db.multi_get_batched(&keys, batch, cursor).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(stats.keys_found, naive.keys_found);
            assert_eq!(stats.keys_requested, keys.len() as u64);
            if cursor && batch == usize::MAX {
                assert!(stats.blocks_fetched * 10 < naive.blocks_fetched);
            }
        }
    }
    assert!(db.multi_get_batched(&keys, 0, false).is_err());
    assert!(db.multi_get_batched(&[b"x", b"a"], 4096, true).is_err());
}

#[test]
fn dual_zones_and_reconciliation_survive_wal_and_compaction() {
    for eager in [false, true] {
        let mode = if eager {
            FilterScanMode::PruneOverlapOnly
        } else {
            FilterScanMode::ReconcileNewer
        };
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(None);
        config.compaction.l0_compaction_trigger = 2;
        let db = DB::open(dir.path(), config.clone()).unwrap();
        db.put_with_filter(b"a", b"old-a", Some(0)).unwrap();
        db.put_with_filter(b"b", b"old-b", Some(0)).unwrap();
        db.flush().unwrap();
        db.write_versioned(b"a", Some(b"new-a"), Some(50), eager.then_some(0), None)
            .unwrap();
        drop(db);
        let db = DB::open(dir.path(), config).unwrap();
        assert_eq!(
            db.scan_filtered(Some(0), Some(0), mode).unwrap().0,
            vec![(b"b".to_vec(), b"old-b".to_vec())]
        );
        db.flush().unwrap();
        db.wait_for_compaction().unwrap();
        assert_eq!(
            db.scan_filtered(Some(0), Some(0), mode).unwrap().0,
            vec![(b"b".to_vec(), b"old-b".to_vec())]
        );
        assert_eq!(
            db.scan_filtered(Some(50), Some(50), mode).unwrap().0,
            vec![(b"a".to_vec(), b"new-a".to_vec())]
        );
    }
}

#[test]
#[ignore = "invoked by bitmap_recovery_after_abrupt_exit"]
fn bitmap_crash_child() {
    let Ok(path) = std::env::var(CRASH_PATH) else {
        return;
    };
    let db = DB::open(path, config(Some(BitmapConcurrencyMode::SideFile))).unwrap();
    db.put_with_filter(b"a", b"new", Some(100)).unwrap();
    db.delete_with_filter(b"b", None).unwrap();
    std::process::exit(86);
}

fn validate_recovery(path: &Path) {
    let db = DB::open(path, config(Some(BitmapConcurrencyMode::SideFile))).unwrap();
    let mode = FilterScanMode::PruneWithBitmap;
    assert!(db.scan_filtered(None, Some(10), mode).unwrap().0.is_empty());
    let (rows, stats) = db.scan_filtered(Some(100), None, mode).unwrap();
    assert_eq!(rows, vec![(b"a".to_vec(), b"new".to_vec())]);
    assert_eq!(stats.components_pruned, 1);
}

#[test]
fn bitmap_recovery_after_abrupt_exit() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(dir.path(), config(Some(BitmapConcurrencyMode::SideFile))).unwrap();
    db.put_with_filter(b"a", b"old-a", Some(0)).unwrap();
    db.put_with_filter(b"b", b"old-b", Some(0)).unwrap();
    db.close().unwrap();
    let sidecar = dir.path().join("00000000000000000001.bmap");
    let stale = fs::read(&sidecar).unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "bitmap_crash_child", "--ignored"])
        .env(CRASH_PATH, dir.path())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(86), "{output:?}");
    assert_eq!(fs::read(&sidecar).unwrap(), stale);
    validate_recovery(dir.path());
    let repaired = fs::read(&sidecar).unwrap();
    assert_ne!(repaired, stale);
    fs::write(&sidecar, b"torn checkpoint").unwrap();
    validate_recovery(dir.path());
    assert_eq!(fs::read(&sidecar).unwrap(), repaired);
    fs::remove_file(&sidecar).unwrap();
    validate_recovery(dir.path());
    assert_eq!(fs::read(&sidecar).unwrap(), repaired);
}

#[test]
fn scan_filtered_does_not_block_concurrent_writers() {
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let mut config = config(None);
    config.sync_wal = false;
    config.compaction.l0_compaction_trigger = 3;
    config.compaction.target_sstable_size = 64 << 20;

    // Hold the compaction at its first output batch. Its pinned inputs also
    // belong to the scan snapshot, so the final drain exercises both paths.
    let (entered, started) = mpsc::sync_channel(1);
    let (release, gate) = mpsc::channel();
    let filter = {
        let gate = Mutex::new(gate);
        let first = std::sync::atomic::AtomicBool::new(true);
        Arc::new(move |rows: &[(Vec<u8>, Vec<u8>)]| {
            if first.swap(false, std::sync::atomic::Ordering::Relaxed) {
                entered.send(()).unwrap();
                gate.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(30))
                    .unwrap();
            }
            Ok(vec![true; rows.len()])
        })
    };
    let db = DB::open_with_compaction_filter(dir.path(), config, Some(filter)).unwrap();
    const ROWS: u32 = 36_000;
    let original = vec![b'x'; 900];
    for segment in 0..3 {
        for id in segment * (ROWS / 3)..(segment + 1) * (ROWS / 3) {
            db.put_with_filter(&id.to_be_bytes(), &original, Some(0))
                .unwrap();
        }
        db.flush().unwrap();
    }
    started.recv_timeout(Duration::from_secs(5)).unwrap();

    let mode = FilterScanMode::ReconcileNewer;
    let progress = thread::scope(|scope| {
        let mut progress = Vec::new();
        for wave in 0..3u32 {
            let baseline = db.metrics().block_reads;
            let reader = scope.spawn(|| {
                let result = db.scan_filtered(Some(0), Some(1), mode).unwrap();
                (Instant::now(), result)
            });
            let writers: Vec<_> = (0..2u32)
                .map(|writer| {
                    let db = &db;
                    scope.spawn(move || {
                        // In the old implementation metrics can only observe
                        // these reads after the scan relinquishes the state.
                        let timeout = Instant::now() + Duration::from_secs(5);
                        while db.metrics().block_reads < baseline + 256 && Instant::now() < timeout
                        {
                            thread::yield_now();
                        }
                        let mut completed = Vec::new();
                        for offset in 0..16 {
                            let id = 32 * wave + 16 * writer + offset;
                            db.put_with_filter(&id.to_be_bytes(), b"new", Some(1))
                                .unwrap();
                            completed.push(Instant::now());
                        }
                        completed
                    })
                })
                .collect();
            let (finished, (rows, stats)) = reader.join().unwrap();
            let writers: Vec<_> = writers
                .into_iter()
                .map(|writer| writer.join().unwrap())
                .collect();
            progress.push((finished, writers, rows, stats));
        }
        release.send(()).unwrap();
        progress
    });
    for (finished, writers, rows, stats) in progress {
        assert!(writers.iter().all(|writer| {
            writer
                .iter()
                .filter(|&&done| done + Duration::from_millis(1) < finished)
                .count()
                >= 4
        }));
        assert!(rows.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert!(stats.blocks_read > 10_000);
    }

    db.flush().unwrap();
    db.wait_for_compaction().unwrap();
    assert!(db.metrics().compactions > 0);
    let expected: Vec<_> = (0..ROWS)
        .map(|id| {
            let value = if id < 96 {
                b"new".to_vec()
            } else {
                original.clone()
            };
            (id.to_be_bytes().to_vec(), value)
        })
        .collect();
    assert_eq!(
        db.scan_filtered(Some(0), Some(1), mode).unwrap().0,
        expected
    );
}

#[test]
fn side_file_aba_delete_then_reinsert_during_compaction() {
    use std::thread;
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().unwrap();
    let mut config = config(Some(BitmapConcurrencyMode::SideFile));
    config.sync_wal = false;
    config.bg_io_bandwidth_mb_per_sec = Some(1.0);
    config.periodic_sync_bytes = 0;
    config.compaction.l0_compaction_trigger = 2;
    let db = DB::open(dir.path(), config.clone()).unwrap();
    db.put_with_filter(b"k", b"old", Some(0)).unwrap();
    db.flush().unwrap();
    for id in 0..400u32 {
        db.put_with_filter(&id.to_be_bytes(), &[42; 900], Some(0))
            .unwrap();
    }
    db.flush().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.metrics().active_compactions == 0 {
        assert!(Instant::now() < deadline, "compaction never started");
        thread::yield_now();
    }
    let deleted = db.write_versioned(b"k", None, None, None, None).unwrap();
    let inserted = db
        .write_versioned(b"k", Some(b"new"), Some(100), None, None)
        .unwrap();
    assert!(inserted > deleted);
    db.wait_for_compaction().unwrap();
    assert_eq!(db.bitmap_stats().side_mutations, 1);
    assert_eq!(db.bitmap_stats().side_transfers, 1);
    db.close().unwrap();

    let db = DB::open(dir.path(), config).unwrap();
    let mode = FilterScanMode::PruneWithBitmap;
    assert_eq!(
        db.get_versioned(b"k").unwrap(),
        Some((inserted, b"new".to_vec()))
    );
    assert!(
        db.scan_filtered(None, Some(0), mode)
            .unwrap()
            .0
            .iter()
            .all(|(key, _)| key != b"k")
    );
    assert_eq!(
        db.scan_filtered(Some(100), None, mode).unwrap().0,
        vec![(b"k".to_vec(), b"new".to_vec())],
    );
}
