mod common;

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::catalog::MemTable;
use datafusion::prelude::SessionContext;
use lsm_table::{AsterixTableProvider, Dataset, MaintenanceStrategy};

#[tokio::test]
async fn sql_matches_memtable_and_plans_show_pushdown() {
    for strategy in [
        MaintenanceStrategy::Eager,
        MaintenanceStrategy::Validation,
        MaintenanceStrategy::MutableBitmap,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let config = common::config(strategy);
        let dataset = Arc::new(Dataset::open(dir.path(), config).unwrap());
        for id in -50..50 {
            dataset.upsert(&common::tweet(id, id % 5, id)).unwrap();
        }
        dataset.flush().unwrap();
        for id in -50..0 {
            dataset
                .upsert(&common::tweet(id, id % 3, id + 100))
                .unwrap();
        }
        dataset.delete(-12).unwrap();
        for id in [i64::MIN, i64::MAX] {
            dataset.upsert(&common::tweet(id, id, id)).unwrap();
        }
        let mut rows: Vec<_> = (-50..50)
            .filter(|id| *id != -12)
            .map(|id| {
                if id < 0 {
                    common::tweet(id, id % 3, id + 100)
                } else {
                    common::tweet(id, id % 5, id)
                }
            })
            .collect();
        rows.extend([i64::MIN, i64::MAX].map(|id| common::tweet(id, id, id)));
        let schema = AsterixTableProvider::tweet_schema();
        let columns = vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.id))) as _,
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|row| row.user_id),
            )) as _,
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|row| row.created_ts),
            )) as _,
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.payload.as_str()),
            )) as _,
        ];
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let context = SessionContext::new();
        context
            .register_table(
                "tweets",
                Arc::new(AsterixTableProvider::new(Arc::clone(&dataset))),
            )
            .unwrap();
        context
            .register_table(
                "reference",
                Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
            )
            .unwrap();
        for (sql, plan, details) in [
            (
                "SELECT COUNT(*) FROM $ WHERE user_id BETWEEN -2 AND 1",
                "AsterixSecondaryIndexExec",
                "index_only=true",
            ),
            (
                "SELECT COUNT(id) AS count FROM $ WHERE user_id BETWEEN -2 AND 1",
                "AsterixSecondaryIndexExec",
                "index_only=true",
            ),
            (
                "SELECT COUNT(*), AVG(LENGTH(payload)) AS avg_length FROM $ WHERE user_id > -2 AND user_id <= 1",
                "AsterixSecondaryIndexExec",
                "index_only=false",
            ),
            (
                "SELECT id, payload FROM $ WHERE 70 > created_ts AND created_ts >= 25 ORDER BY id LIMIT 9",
                "AsterixRangeFilterScanExec",
                "zone_map=true",
            ),
            (
                "SELECT id FROM $ WHERE user_id = 0 AND created_ts BETWEEN 15 AND 75 ORDER BY id",
                "AsterixSecondaryIndexExec",
                "index_only=false",
            ),
            (
                "SELECT id FROM $ WHERE user_id <= -9223372036854775808 OR user_id = 9223372036854775807 ORDER BY id",
                "AsterixFullScanExec",
                "strategy=",
            ),
            (
                "SELECT id FROM $ WHERE user_id >= 9223372036854775807 ORDER BY id",
                "AsterixSecondaryIndexExec",
                "index_only=true",
            ),
            (
                "SELECT id FROM $ WHERE created_ts BETWEEN 77 AND 22 ORDER BY id",
                "EmptyExec",
                "EmptyRelation",
            ),
            (
                "SELECT COUNT(*) FROM $ WHERE LENGTH(payload) > 1",
                "AsterixFullScanExec",
                "strategy=",
            ),
        ] {
            let actual_sql = sql.replace('$', "tweets");
            let expected = run(&context, &sql.replace('$', "reference")).await;
            let actual = run(&context, &actual_sql).await;
            assert_eq!(actual, expected, "{strategy:?} {actual_sql}");
            let explain = run(&context, &format!("EXPLAIN {actual_sql}")).await;
            assert!(
                explain.contains(plan) && explain.contains(details),
                "{strategy:?} {actual_sql}\n{explain}"
            );
        }
    }
}

async fn run(context: &SessionContext, sql: &str) -> String {
    let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}
