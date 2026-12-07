mod common;

use std::collections::BTreeMap;

use lsm_table::{Bounds, Dataset, MaintenanceStrategy, Navigation, RepairMode, ValidationMode};
use proptest::prelude::*;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn each_strategy_matches_a_map_across_checkpoints_and_reopen(
        operations in prop::collection::vec((0u8..20, -20i64..21, -5i64..6, -60i64..61), 80..180)
    ) {
        for strategy in [MaintenanceStrategy::Eager, MaintenanceStrategy::Validation, MaintenanceStrategy::MutableBitmap] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = common::config(strategy);
            config.repair = if strategy == MaintenanceStrategy::Validation { RepairMode::Merge } else { RepairMode::None };
            let mut dataset = Dataset::open(dir.path(), config.clone()).unwrap();
            let mut model = BTreeMap::new();
            for &(op, id, user, ts) in &operations {
                match op {
                    0 => {
                        drop(dataset);
                        dataset = Dataset::open(dir.path(), config.clone()).unwrap();
                    }
                    1 => dataset.checkpoint().unwrap(),
                    2 => { dataset.repair_secondary().unwrap(); },
                    3..=5 => { dataset.delete(id).unwrap(); model.remove(&id); }
                    _ => {
                        let row = common::tweet(id, user, ts);
                        dataset.upsert(&row).unwrap();
                        model.insert(id, row);
                    }
                }
                assert_eq!(dataset.get(id).unwrap().as_ref(), model.get(&id));
                if op <= 2 || op % 7 == 0 {
                    let bounds = Bounds::closed(user, user + 2);
                    let expected: Vec<_> = model.values().filter(|row| bounds.contains(row.user_id)).cloned().collect();
                    for (navigation, validation) in [
                        (Navigation::NaiveSorted, ValidationMode::Direct),
                        (Navigation::Batched, ValidationMode::Timestamp),
                        (Navigation::BatchedStateful, ValidationMode::Direct),
                    ] {
                        assert_eq!(dataset.query_users(bounds, navigation, validation).unwrap().0, expected);
                    }
                    assert_eq!(dataset.query_users_index_only(bounds).unwrap().0, expected.iter().map(|row| (row.id, row.user_id)).collect::<Vec<_>>());
                    let bounds = Bounds::closed(ts - 20, ts);
                    let (rows, stats) = dataset.range_scan(bounds).unwrap();
                    assert_eq!(rows, model.values().filter(|row| bounds.contains(row.created_ts)).cloned().collect::<Vec<_>>());
                    assert_eq!(stats.components_pruned + stats.components_scanned, stats.components_total);
                }
            }
            dataset.checkpoint().unwrap();
            drop(dataset);
            let dataset = Dataset::open(dir.path(), config).unwrap();
            assert_eq!(dataset.full_scan().unwrap(), model.into_values().collect::<Vec<_>>());
        }
    }
}

#[test]
fn standalone_and_merge_remove_obsolete_secondary_candidates() {
    for mode in [RepairMode::Merge, RepairMode::Standalone] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = common::config(MaintenanceStrategy::Validation);
        config.repair = mode;
        config.secondary.memtable_bytes = 128 << 10;
        let dataset = Dataset::open(dir.path(), config).unwrap();
        for id in 0..150 {
            dataset.upsert(&common::tweet(id, -1, 0)).unwrap();
        }
        dataset.flush().unwrap();
        for id in 0..150 {
            dataset.upsert(&common::tweet(id, 1, 42)).unwrap();
        }
        dataset.checkpoint().unwrap();
        let (obsolete, stats) = dataset
            .query_users_index_only(Bounds::closed(-1, -1))
            .unwrap();
        assert!(obsolete.is_empty());
        assert_eq!(stats.index_candidates, 0);
        assert_eq!(
            dataset
                .query_users_index_only(Bounds::closed(1, 1))
                .unwrap()
                .0
                .len(),
            150
        );
        if mode == RepairMode::Merge {
            assert!(dataset.metrics().merge_rejected > 0);
        }
    }
}

#[test]
fn dataset_reconcile_recovers_partial_multi_tree_crash() {
    for strategy in [
        MaintenanceStrategy::Eager,
        MaintenanceStrategy::Validation,
        MaintenanceStrategy::MutableBitmap,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let config = common::config(strategy);
        let dataset = Dataset::open(dir.path(), config.clone()).unwrap();
        let moved = common::tweet(1, 9, 100);
        let retained = common::tweet(3, 9, 105);
        dataset.upsert(&common::tweet(1, 7, 0)).unwrap();
        dataset.upsert(&common::tweet(2, 7, 1)).unwrap();
        dataset.upsert(&retained).unwrap();
        dataset.checkpoint().unwrap();
        drop(dataset);

        // Obtain exactly the record bytes used by Dataset without relying on
        // its private encoding. Inject the changes into primary alone.
        let encoded = tempfile::tempdir().unwrap();
        let other = Dataset::open(encoded.path(), config.clone()).unwrap();
        other.upsert(&moved).unwrap();
        other.flush().unwrap();
        drop(other);
        let mut primary_config = config.primary.clone();
        primary_config.bitmap_concurrency =
            (strategy == MaintenanceStrategy::MutableBitmap).then_some(config.bitmap_concurrency);
        let source =
            lsm_engine::DB::open(encoded.path().join("primary"), primary_config.clone()).unwrap();
        let id = |id: i64| ((id as u64) ^ (1 << 63)).to_be_bytes();
        let value = source.get(&id(1)).unwrap().unwrap();
        let primary = lsm_engine::DB::open(dir.path().join("primary"), primary_config).unwrap();
        primary
            .write_versioned(&id(1), Some(&value), Some(100), Some(0), None)
            .unwrap();
        primary.delete_with_filter(&id(2), Some(1)).unwrap();
        // Drop with an unflushed WAL, as after an interrupted multi-tree write.
        drop(primary);

        let dataset = Dataset::open(dir.path(), config).unwrap();
        assert_eq!(dataset.get(1).unwrap(), Some(moved.clone()));
        assert_eq!(dataset.get(2).unwrap(), None);
        assert_eq!(dataset.get(3).unwrap(), Some(retained.clone()));
        let obsolete = Bounds::closed(7, 7);
        let live = Bounds::closed(9, 9);
        for validation in [ValidationMode::Direct, ValidationMode::Timestamp] {
            assert!(
                dataset
                    .query_users(obsolete, Navigation::BatchedStateful, validation)
                    .unwrap()
                    .0
                    .is_empty()
            );
            assert_eq!(
                dataset
                    .query_users(live, Navigation::BatchedStateful, validation)
                    .unwrap()
                    .0,
                vec![moved.clone(), retained.clone()]
            );
        }
        assert!(
            dataset
                .query_users_index_only(obsolete)
                .unwrap()
                .0
                .is_empty()
        );
        assert_eq!(
            dataset.query_users_index_only(live).unwrap().0,
            vec![(1, 9), (3, 9)]
        );
        assert!(
            dataset
                .range_scan(Bounds::closed(0, 1))
                .unwrap()
                .0
                .is_empty()
        );
        assert_eq!(
            dataset.range_scan(Bounds::closed(100, 105)).unwrap().0,
            vec![moved, retained]
        );
    }
}
