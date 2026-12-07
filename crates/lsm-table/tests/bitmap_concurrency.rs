mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use lsm_engine::BitmapConcurrencyMode;
use lsm_table::{Bounds, Dataset, MaintenanceStrategy};

#[test]
fn side_file_under_compaction() {
    stress(BitmapConcurrencyMode::SideFile);
}

#[test]
fn lock_under_compaction() {
    stress(BitmapConcurrencyMode::Lock);
}

fn stress(mode: BitmapConcurrencyMode) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = common::config(MaintenanceStrategy::MutableBitmap);
    config.bitmap_concurrency = mode;
    config.primary.bg_io_bandwidth_mb_per_sec = Some(20.0);
    config.primary.periodic_sync_bytes = 0;
    let dataset = Arc::new(Dataset::open(dir.path(), config.clone()).unwrap());
    const WRITERS: usize = 4;
    const KEYS: i64 = 96;
    const ROUNDS: i64 = 12;
    let barrier = Arc::new(Barrier::new(WRITERS + 2));
    let remaining = AtomicUsize::new(WRITERS);
    thread::scope(|scope| {
        for writer in 0..WRITERS {
            let (dataset, barrier, remaining) = (&dataset, &barrier, &remaining);
            scope.spawn(move || {
                barrier.wait();
                for round in 0..ROUNDS {
                    for offset in 0..KEYS {
                        let id = writer as i64 * KEYS + (offset * 17 + round) % KEYS;
                        if round % 3 == 2 && id % 3 == 0 {
                            dataset.delete(id).unwrap();
                        } else {
                            dataset.upsert(&common::tweet(id, id % 13, round)).unwrap();
                        }
                    }
                }
                remaining.fetch_sub(1, Ordering::Release);
            });
        }
        scope.spawn(|| {
            barrier.wait();
            while remaining.load(Ordering::Acquire) != 0 {
                let (rows, stats) = dataset.range_scan(Bounds::closed(0, ROUNDS)).unwrap();
                assert!(rows.windows(2).all(|pair| pair[0].id < pair[1].id));
                assert_eq!(
                    stats.components_total,
                    stats.components_scanned + stats.components_pruned
                );
                thread::yield_now();
            }
        });
        barrier.wait();
    });
    dataset.checkpoint().unwrap();
    let metrics = dataset.metrics();
    assert!(metrics.primary.compactions > 0 && metrics.bitmap.mutations > 0);
    match mode {
        BitmapConcurrencyMode::SideFile => assert!(metrics.bitmap.side_mutations > 0),
        BitmapConcurrencyMode::Lock => assert!(metrics.bitmap.lock_waits > 0),
    }
    drop(dataset);
    let dataset = Dataset::open(dir.path(), config).unwrap();
    let expected: Vec<_> = (0..KEYS * WRITERS as i64)
        .filter(|id| id % 3 != 0)
        .map(|id| common::tweet(id, id % 13, ROUNDS - 1))
        .collect();
    assert_eq!(dataset.range_scan(Bounds::ALL).unwrap().0, expected);
    assert!(
        dataset
            .range_scan(Bounds::closed(0, ROUNDS - 2))
            .unwrap()
            .0
            .is_empty()
    );
    assert_eq!(
        dataset.query_users_index_only(Bounds::ALL).unwrap().0,
        expected
            .iter()
            .map(|row| (row.id, row.user_id))
            .collect::<Vec<_>>()
    );
}
