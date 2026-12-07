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
