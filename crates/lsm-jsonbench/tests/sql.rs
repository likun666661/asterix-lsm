use std::sync::Arc;

use datafusion::arrow::array::Int64Array;
use datafusion::prelude::SessionContext;
use lsm_jsonbench::{BlueskyDataset, BlueskyRow, BlueskyTableProvider, register_json_udf};

fn event(did: &str, id: u8, operation: &str, time_us: i64) -> BlueskyRow {
    BlueskyRow {
        pk: format!("{did}/app.bsky.feed.post/{id}"),
        did: did.into(),
        collection: "app.bsky.feed.post".into(),
        kind: "commit".into(),
        operation: operation.into(),
        time_us,
        raw_json: r#"{"commit":{"record":{"text":"é🐦"}}}"#.into(),
    }
}

async fn count(context: &SessionContext, condition: &str) -> i64 {
    let sql = format!("SELECT count(pk) FROM bluesky WHERE {condition}");
    let rows = context.sql(&sql).await.unwrap().collect().await.unwrap();
    rows[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn pushdowns_preserve_sql_results_and_skip_primary_for_covered_queries() {
    let root = tempfile::tempdir().unwrap();
    let mut dataset = BlueskyDataset::open(root.path(), false).unwrap();
    for row in [
        event("did:a", 1, "create", 1),
        event("did:aa", 2, "create", 2),
        event("did:b", 3, "create", 3),
        event("did:z", 4, "create", 4),
    ] {
        dataset.apply(&row).unwrap();
    }
    dataset.checkpoint().unwrap();
    dataset.apply(&event("did:a", 1, "delete", 5)).unwrap();
    dataset.apply(&event("did:aa", 2, "update", 6)).unwrap();
    dataset.checkpoint().unwrap();

    let dataset = Arc::new(dataset);
    let context = SessionContext::new();
    context
        .register_table(
            "bluesky",
            Arc::new(BlueskyTableProvider::new(Arc::clone(&dataset))),
        )
        .unwrap();
    register_json_udf(&context);
    dataset.clear_block_caches();
    let before = dataset.primary_metrics().block_reads;
    assert_eq!(
        count(
            &context,
            "did IN ('did:a', 'did:b', 'did:aa', 'did:aa', 'missing')"
        )
        .await,
        2
    );
    assert_eq!(count(&context, "'did:a' < did AND did <= 'did:b'").await, 2);
    assert_eq!(count(&context, "did = 'did:a' AND did > 'did:b'").await, 0);
    assert_eq!(dataset.primary_metrics().block_reads, before);
    assert_eq!(count(&context, "time_us BETWEEN 1 AND 2").await, 0);
    assert_eq!(count(&context, "time_us BETWEEN 3 AND 6").await, 3);
    assert_eq!(count(&context, "did = 'did:aa' AND time_us < 6").await, 0);
    assert_eq!(count(&context, "did = 'did:b' OR time_us = 4").await, 2);
    assert_eq!(
        count(
            &context,
            "json_get_str(raw_json, '$.commit.record.text') = 'é🐦'"
        )
        .await,
        3
    );
    assert_eq!(
        count(
            &context,
            "json_get_str(raw_json, '$.commit.record.missing') IS NULL"
        )
        .await,
        3
    );

    let plan = context
        .sql("SELECT count(pk) FROM bluesky WHERE did = 'did:aa'")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let plan = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(false)
        .to_string();
    assert!(plan.contains("BlueskySecondaryIndexExec"), "{plan}");
    assert!(plan.contains("index_only=true"), "{plan}");
}
