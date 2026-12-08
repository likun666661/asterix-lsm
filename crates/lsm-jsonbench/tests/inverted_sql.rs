use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use lsm_engine::DictLayout;
use lsm_jsonbench::{
    BlueskyDataset, BlueskyRow, BlueskyTableProvider, bluesky_inverted_config, register_json_udf,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Fixture {
    duckdb: String,
    flush_after: usize,
    events: Vec<BlueskyRow>,
    queries: Vec<Query>,
}

#[derive(Deserialize)]
struct Query {
    id: String,
    clause: String,
    count: i64,
    length_sum: Option<i64>,
    keys: Vec<String>,
}

async fn execute(
    context: &SessionContext,
    sql: &str,
) -> (Vec<Vec<ScalarValue>>, Arc<dyn ExecutionPlan>) {
    let frame = context.sql(sql).await.unwrap();
    let task = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await.unwrap();
    let batches = collect(Arc::clone(&plan), task).await.unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        for i in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|array| ScalarValue::try_from_array(array, i).unwrap())
                    .collect(),
            );
        }
    }
    (rows, plan)
}

fn metrics(plan: &dyn ExecutionPlan) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
    if plan.name() == "BlueskyInvertedIndexExec" {
        return plan.metrics();
    }
    plan.children()
        .into_iter()
        .find_map(|child| metrics(child.as_ref()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn bluesky_inverted_sql_matches_pax_scan_and_duckdb_with_zero_pst_on_inline() {
    // Regenerate with scripts/run_duckdb_inverted.py --write-fixture using DuckDB 2.0.1.
    let fixture: Fixture =
        serde_json::from_str(include_str!("fixtures/inverted-duckdb-2.0.1.json")).unwrap();
    assert_eq!(fixture.duckdb, "2.0.1");
    let root = tempfile::tempdir().unwrap();
    for layout in [
        None,
        Some(DictLayout::BlockFst),
        Some(DictLayout::DirectFst),
    ] {
        let path = root.path().join(format!("{layout:?}"));
        let index = layout.map(|layout| {
            let mut cfg = bluesky_inverted_config();
            cfg.layout = layout;
            cfg
        });
        let mut dataset = BlueskyDataset::open_with_inverted(&path, false, index).unwrap();
        for (i, event) in fixture.events.iter().enumerate() {
            dataset.apply(event).unwrap();
            if i + 1 == fixture.flush_after {
                dataset.checkpoint().unwrap();
            }
        }

        let context =
            SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        context
            .register_table(
                "bluesky",
                Arc::new(BlueskyTableProvider::new(Arc::new(dataset))),
            )
            .unwrap();
        register_json_udf(&context);

        for query in &fixture.queries {
            let (rows, plan) = execute(
                &context,
                &format!(
                    "SELECT count(*), sum(length(raw_json)) FROM bluesky WHERE {}",
                    query.clause
                ),
            )
            .await;
            assert_eq!(
                rows,
                vec![vec![
                    ScalarValue::Int64(Some(query.count)),
                    ScalarValue::Int64(query.length_sum)
                ]],
                "{layout:?} {}",
                query.id
            );
            assert_eq!(
                metrics(plan.as_ref()).is_some(),
                layout.is_some(),
                "{}",
                query.id
            );
            let (keys, _) = execute(
                &context,
                &format!("SELECT pk FROM bluesky WHERE {} ORDER BY pk", query.clause),
            )
            .await;
            assert_eq!(
                keys,
                query
                    .keys
                    .iter()
                    .map(|key| vec![ScalarValue::Utf8(Some(key.clone()))])
                    .collect::<Vec<_>>(),
                "{layout:?} {}",
                query.id
            );

            if let Some(stats) = metrics(plan.as_ref())
                && query.id == "inline"
            {
                assert_eq!(stats.sum_by_name("inline_hits").unwrap().as_usize(), 1);
                assert_eq!(stats.sum_by_name("pst_bytes_read").unwrap().as_usize(), 0);
                for field in ["*", "pk"] {
                    let (rows, plan) = execute(
                        &context,
                        &format!("SELECT count({field}) FROM bluesky WHERE {}", query.clause),
                    )
                    .await;
                    assert_eq!(rows, vec![vec![ScalarValue::Int64(Some(query.count))]]);
                    let stats = metrics(plan.as_ref()).unwrap();
                    assert_eq!(
                        stats
                            .sum_by_name("primary_column_bytes_read")
                            .unwrap()
                            .as_usize(),
                        0
                    );
                    assert_eq!(
                        stats.sum_by_name("raw_json_bytes_read").unwrap().as_usize(),
                        0
                    );
                }
            }
        }
    }
}
