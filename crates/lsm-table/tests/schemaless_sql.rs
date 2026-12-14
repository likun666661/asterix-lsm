use std::sync::Arc;

use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;
use lsm_engine::schemaless::{
    Document, JsonValue, PathStep, Table, TableOptions, TableWriter, VariantTag,
};
use lsm_table::{SchemalessTableProvider, create_schemaless_session};

fn table(docs: &[Option<&str>], rows_per_leaf: usize, max_paths: usize) -> Arc<Table> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.amax");
    let mut writer = TableWriter::create_with_options(
        &path,
        TableOptions {
            max_leaf_rows: rows_per_leaf,
            max_dynamic_paths: max_paths,
            ..TableOptions::default()
        },
    )
    .unwrap();
    let rows: Vec<_> = docs
        .iter()
        .enumerate()
        .map(|(index, raw)| Document {
            key: [vec![0xff], (index as u32).to_be_bytes().to_vec()].concat(),
            seq: 1,
            value: raw.map(|text| JsonValue::parse(text).unwrap()),
        })
        .collect();
    writer.append(&rows).unwrap();
    writer.finish().unwrap();
    Arc::new(Table::open(&path, None).unwrap())
}

fn session(threads: usize, pushdown: bool, table: &Arc<Table>) -> SessionContext {
    let context = create_schemaless_session(threads, pushdown);
    context
        .register_table(
            "events",
            Arc::new(SchemalessTableProvider::new(Arc::clone(table))),
        )
        .unwrap();
    context
}

async fn collect(context: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    context
        .sql(sql)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
        .collect()
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
}

async fn results(context: &SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    collect(context, sql)
        .await
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, row).unwrap())
                    .collect()
            })
        })
        .collect()
}

async fn explain(context: &SessionContext, sql: &str) -> String {
    collect(context, &format!("EXPLAIN {sql}"))
        .await
        .iter()
        .flat_map(|batch| {
            batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
        })
        .flatten()
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn heterogeneous_sql_matches_fallback() {
    let docs = [
        Some(
            r#"{"x":{"a":1},"n":9,"f":3.5,"b":true,"s":"red","arr":["a","a",3],"nest":[[{"k":"a"},{"k":3}],[{"k":"b"}]],"spill":"visible","dot.key":"quoted"}"#,
        ),
        Some(
            r#"{"x":"text","n":"9","f":4,"b":false,"s":"","arr":["a"],"nest":[[],[{"k":"a"}]],"spill":7}"#,
        ),
        Some(
            r#"{"x":null,"n":1,"f":"3.5","b":2,"s":"blue","arr":[],"nest":[[{"k":null}]],"spill":null}"#,
        ),
        Some(
            r#"{"n":4,"s":"red","arr":null,"nest":[[{"k":"c"}]],"spill":"visible","spill":"duplicate"}"#,
        ),
        None,
        Some(r#"{"x":{"a":4},"n":2,"s":"deleted","arr":["deleted"],"spill":25}"#),
        Some(r#"{"x":[],"n":-1,"s":"blue","arr":["b"],"nest":[[{"k":"a"}]]}"#),
        Some(r#"{"x":2,"n":11,"s":19,"arr":[true],"nest":[[{"k":"a"},{"k":"b"}]]}"#),
        Some(r#"{"x":"other","n":12,"arr":"a","spill":"visible"}"#),
        Some(r#"{"x":true,"n":13,"s":"red","arr":[["a"]]}"#),
    ];
    for max_paths in [2, 512] {
        let table = table(&docs.repeat(3), 3, max_paths);
        assert!(table.leaves().iter().any(|leaf| {
            leaf.zero
                .shared_buckets
                .iter()
                .any(|bucket| bucket.distinct_paths != 0)
        }));
        table.bitmap().mark_deleted(5).unwrap();
        let queries = [
            "SELECT _pk, json_get_str(_doc,'$.s'), json_get_i64(_doc,'$.n'), json_get_f64(_doc,'$.f'), json_get_bool(_doc,'$.b'), json_contains_str(_doc,'$.arr[]','a'), json_get_str_list(_doc,'$.nest[][].k'), json_type(_doc,'$.x') FROM events ORDER BY _pk",
            "SELECT json_type(_doc,'$.x') AS tag, count(*) FROM events GROUP BY tag ORDER BY tag",
            "SELECT json_type(_doc,'$.nest[][].k') AS tag, count(*) FROM events GROUP BY tag ORDER BY tag",
            "SELECT count(DISTINCT json_get_str(_doc,'$.s')) FROM events",
            "SELECT DISTINCT json_get_str(_doc,'$.s') AS s FROM events ORDER BY s NULLS FIRST",
            "SELECT json_get_str(_doc,'$.s') AS s, count(*) AS n FROM events WHERE json_get_str(_doc,'$.s') <> '' GROUP BY s ORDER BY n DESC, s LIMIT 2",
            "SELECT _pk FROM events WHERE json_contains_str(_doc,'$.arr[]','a') = true ORDER BY _pk",
            "SELECT _pk FROM events WHERE 9 >= json_get_i64(_doc,'$.n') AND json_get_i64(_doc,'$.n') BETWEEN -1 AND 10 ORDER BY _pk",
            "SELECT _pk FROM events WHERE json_get_i64(_doc,'$.n') > 9223372036854775807",
            "SELECT _pk FROM events WHERE json_get_i64(_doc,'$.n') < -9223372036854775808",
            "SELECT k, count(*) FROM (SELECT unnest(json_get_str_list(_doc,'$.nest[][].k')) AS k FROM events) GROUP BY k ORDER BY k",
            "SELECT a._pk,b._pk FROM events a JOIN events b ON json_get_str(a._doc,'$.s')=json_get_str(b._doc,'$.s') WHERE json_get_i64(a._doc,'$.n')>=0 AND json_get_str(b._doc,'$.s')='red' ORDER BY a._pk,b._pk",
            "SELECT a._pk,json_contains_str(b._doc,'$.arr[]','a') FROM events a LEFT JOIN events b ON a._pk=b._pk AND json_get_str(b._doc,'$.s')='red' ORDER BY a._pk",
            "SELECT json_get_str(_doc,'$[\"dot.key\"]'), json_get_str(_doc,'$.arr[]'), json_get_str(_doc,'$.spill'), length(_doc) FROM events ORDER BY _pk",
            "SELECT json_get_str(_doc, concat('$.', coalesce(json_get_str(_doc,'$.spill'),'s'))) FROM events ORDER BY _pk",
            "SELECT json_get_str(_doc, '$.s') FROM (SELECT '{\"s\":\"replaced\"}' AS _doc FROM events) ORDER BY 1",
            "SELECT json_type(_doc,'$.x') AS tag FROM events UNION ALL SELECT json_type(_doc,'$.n') FROM events ORDER BY tag",
            "SELECT json_get_i64(_doc,'$.n') FROM (SELECT _doc FROM events) WHERE json_get_str(_doc,'$.s')='red' ORDER BY 1",
        ];
        for threads in [1, 8] {
            let pushed = session(threads, true, &table);
            let fallback = session(threads, false, &table);
            for sql in queries {
                let expected = results(&fallback, sql).await;
                let actual = results(&pushed, sql).await;
                assert_eq!(actual, expected, "{threads}T and {max_paths} paths: {sql}");
            }
            let plan = explain(&pushed, queries[10]).await;
            assert!(
                plan.contains("projected_paths=[(\"json_get_str_list\""),
                "{plan}"
            );
            let plan = explain(&pushed, queries[11]).await;
            assert_eq!(plan.matches("materialize_doc=false").count(), 2, "{plan}");
            let plan = explain(&pushed, queries[17]).await;
            assert!(
                plan.contains("materialize_doc=false") && plan.contains("StrEq"),
                "{plan}"
            );
            let plan = explain(&pushed, queries[13]).await;
            assert!(
                plan.contains("materialize_doc=true") && plan.contains("json_get_str"),
                "{plan}"
            );
        }
    }
}

#[tokio::test]
async fn explain_and_late_materialization() {
    let table = table(
        &[
            Some(r#"{"t":1,"s":"cold"}"#),
            Some(r#"{"t":2,"s":"cold2"}"#),
            Some(r#"{"t":10,"s":"range-start"}"#),
            Some(r#"{"t":20,"s":"range-end"}"#),
            Some(r#"{"t":15,"s":"selected"}"#),
            Some(r#"{"t":16,"s":"also selected"}"#),
        ],
        2,
        512,
    );
    let pushed = session(8, true, &table);
    let fallback = session(8, false, &table);
    let sql = "SELECT json_get_str(_doc,'$.s') FROM events WHERE json_get_i64(_doc,'$.t')=15";
    let plan = explain(&pushed, sql).await;
    assert!(
        plan.contains(
            "leaves=3, partitions=3, projected_paths=[(\"json_get_str\", [Field(\"s\")])]"
        ),
        "{plan}"
    );
    assert!(
        plan.contains("pushed_filters=[Int64Range") && plan.contains("materialize_doc=false"),
        "{plan}"
    );
    for (context, query) in [(&pushed, "SELECT _doc FROM events"), (&fallback, sql)] {
        let plan = explain(context, query).await;
        assert!(plan.contains("materialize_doc=true"), "{plan}");
    }
    assert_eq!(
        results(&pushed, sql).await,
        vec![vec![ScalarValue::Utf8(Some("selected".into()))]]
    );
    let first = &table.leaves()[0];
    let second = &table.leaves()[1];
    let third = &table.leaves()[2];
    let id = |leaf: &lsm_engine::schemaless::Leaf, key, tag| {
        leaf.zero
            .schema
            .variants(&[PathStep::field(key)])
            .find(|&(variant, _)| tag == variant)
            .unwrap()
            .1
    };
    assert!((0..first.zero.columns.len()).all(|col| first.column_bytes_read(col) == 0));
    assert!(second.column_bytes_read(id(second, "t", VariantTag::Int64)) > 0);
    assert_eq!(
        second.column_bytes_read(id(second, "s", VariantTag::Str)),
        0
    );
    assert!(third.column_bytes_read(id(third, "s", VariantTag::Str)) > 0);
    assert!(
        table
            .leaves()
            .iter()
            .all(|leaf| leaf.key_seq_bytes_read() == 0)
    );

    for leaf in table.leaves() {
        leaf.reset_read_stats();
    }
    let sql = "SELECT json_type(_doc,'$.t') AS ty, count(*) FROM events GROUP BY ty";
    let plan = explain(&pushed, sql).await;
    assert!(plan.contains("page_zero_type_summary=true"), "{plan}");
    table.reset_pread_count();
    assert_eq!(
        results(&pushed, sql).await,
        vec![vec![
            ScalarValue::Utf8(Some("int64".into())),
            ScalarValue::Int64(Some(6))
        ]]
    );
    assert_eq!(table.pread_bytes(), 0);
}

#[tokio::test]
async fn legacy_overflow_and_previous_wire_versions_match_fallback() {
    let fixtures = [
        include_bytes!("../../lsm-engine/src/schemaless/fixtures/astrsc01.amax").as_slice(),
        include_bytes!("../../lsm-engine/src/schemaless/fixtures/astrsc01-typed-vectors.amax")
            .as_slice(),
        include_bytes!("../../lsm-engine/src/schemaless/fixtures/astrsc02.amax").as_slice(),
        include_bytes!("../../lsm-engine/src/schemaless/fixtures/astrsc03.amax").as_slice(),
        include_bytes!("../../lsm-engine/src/schemaless/fixtures/astrsc04.amax").as_slice(),
    ];
    let directory = tempfile::tempdir().unwrap();
    for (index, contents) in fixtures.into_iter().enumerate() {
        let file = directory.path().join(format!("{index}.amax"));
        std::fs::write(&file, contents).unwrap();
        let table = Arc::new(Table::open(file, None).unwrap());
        let pushed = session(8, true, &table);
        let fallback = session(8, false, &table);
        for sql in [
            "SELECT _pk, json_get_i64(_doc,'$.spill.x'), json_get_str(_doc,'$.tail.str'), json_get_i64(_doc,'$.tail.n'), json_type(_doc,'$.spill'), json_type(_doc,'$.items[][]'), json_get_str_list(_doc,'$.items[][]'), json_contains_str(_doc,'$.spill.list[]','x') FROM events ORDER BY _pk",
            "SELECT _pk, json_get_str_list(_doc,'$.spill.list[]') FROM events WHERE json_get_i64(_doc,'$.spill.x') > -99 ORDER BY _pk",
            "SELECT json_type(_doc,'$.spill'), count(*) FROM events GROUP BY 1 ORDER BY 1",
            "SELECT json_get_str(_doc,'$.tail.str'), count(*) FROM events GROUP BY 1 ORDER BY 1",
        ] {
            assert_eq!(
                results(&pushed, sql).await,
                results(&fallback, sql).await,
                "fixture {index}: {sql}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn physical_plan_can_be_collected_twice() {
    let docs = [Some(r#"{"s":"a"}"#), Some(r#"{"s":"b"}"#)].repeat(8);
    let table = table(&docs, 2, 512);
    let context = session(8, true, &table);
    let plan = context
        .sql("SELECT json_get_str(_doc,'$.s') FROM events")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let task = context.task_ctx();
    for _ in 0..2 {
        let batches = datafusion::physical_plan::collect(Arc::clone(&plan), Arc::clone(&task))
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            docs.len()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dictionary_group_by_projects_utf8_above_aggregate() {
    let docs: Vec<_> = (0..256)
        .map(|row| match (row / 128, row % 4) {
            (_, 0) => Some(r#"{"n":1}"#),
            (_, 1) => Some(r#"{"s":"a moderately long shared category","n":2}"#),
            (0, _) => Some(r#"{"s":"a longer category used by the first leaf","n":2}"#),
            _ => Some(r#"{"s":"a different category carried on the second leaf","n":2}"#),
        })
        .collect();
    let settled = table(&docs, 128, 512);
    let pushed = session(4, true, &settled);
    let fallback = session(1, false, &settled);
    let sql = "SELECT json_get_str(_doc,'$.s') AS key, count(*) FROM events WHERE json_get_i64(_doc,'$.n') > 0 GROUP BY 1 ORDER BY 1 NULLS FIRST";
    settled.reset_pread_count();
    let plan = explain(&pushed, sql).await;
    assert_eq!(settled.pread_bytes(), 0);
    assert!(plan.contains("Dictionary(UInt32, Utf8)"), "{plan}");
    assert!(plan.contains("materialize_doc=false"), "{plan}");
    let physical = plan.split("ProjectionExec:").nth(1).unwrap();
    assert!(
        physical.contains("CAST(") && physical.contains("AggregateExec"),
        "{plan}"
    );
    let batches = collect(&pushed, sql).await;
    assert_eq!(
        batches[0].schema().field(0).data_type(),
        &datafusion::arrow::datatypes::DataType::Utf8
    );
    assert_eq!(results(&pushed, sql).await, results(&fallback, sql).await);

    let sql = "SELECT json_get_str(_doc,'$.s') AS key, min(length(json_get_str(_doc,'$.s'))) FROM events GROUP BY 1 ORDER BY 1 NULLS FIRST";
    assert!(
        !explain(&pushed, sql)
            .await
            .contains("Dictionary(UInt32, Utf8)")
    );
    assert_eq!(results(&pushed, sql).await, results(&fallback, sql).await);

    let sql = "SELECT json_get_str(_doc,'$.s') AS key, count(*) FROM events WHERE json_get_str(_doc,'$.s') <> '' GROUP BY 1 ORDER BY 1";
    assert!(
        !explain(&pushed, sql)
            .await
            .contains("Dictionary(UInt32, Utf8)")
    );
    assert_eq!(results(&pushed, sql).await, results(&fallback, sql).await);

    let shared = table(&docs, 128, 0);
    let pushed = session(4, true, &shared);
    let fallback = session(1, false, &shared);
    let sql = "SELECT json_get_str(_doc,'$.s') AS key, count(*) FROM events GROUP BY 1 ORDER BY 1 NULLS FIRST";
    assert!(
        !explain(&pushed, sql)
            .await
            .contains("Dictionary(UInt32, Utf8)")
    );
    assert_eq!(results(&pushed, sql).await, results(&fallback, sql).await);

    let unique: Vec<_> = (0..128)
        .map(|index| format!(r#"{{"s":"category-{index}"}}"#))
        .collect();
    let mixed: Vec<_> = docs[..128]
        .iter()
        .copied()
        .chain(unique.iter().map(|doc| Some(doc.as_str())))
        .collect();
    let mixed = table(&mixed, 128, 512);
    let pushed = session(4, true, &mixed);
    let fallback = session(1, false, &mixed);
    assert!(
        !explain(&pushed, sql)
            .await
            .contains("Dictionary(UInt32, Utf8)")
    );
    assert_eq!(results(&pushed, sql).await, results(&fallback, sql).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_sql_reconciles_commits_flushes_and_compaction() {
    use lsm_engine::{BlockCache, schemaless::SnapshotStore};
    use lsm_table::LiveSchemalessTableProvider;

    let base = table(
        &[
            Some(r#"{"s":"old","n":8}"#),
            Some(r#"{"s":"deleted","n":8}"#),
        ],
        32,
        512,
    );
    let dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(BlockCache::new(8 << 20, 4));
    let mut store =
        SnapshotStore::open(dir.path(), base, cache, TableOptions::default(), 3, Some(2)).unwrap();
    let live = store.live();
    let pushed = create_schemaless_session(4, true);
    let fallback = create_schemaless_session(1, false);
    for ctx in [&pushed, &fallback] {
        ctx.register_table(
            "events",
            Arc::new(LiveSchemalessTableProvider::new(Arc::clone(&live))),
        )
        .unwrap();
    }
    let sql = "SELECT json_get_str(_doc,'$.s') AS s, count(*) FROM events WHERE json_get_i64(_doc,'$.n') > 3 AND json_get_str(_doc,'$.s') <> '' GROUP BY 1 ORDER BY 1";
    let plan = explain(&pushed, sql).await;
    assert!(
        plan.contains("LazyBatched")
            && plan.contains("Int64Range")
            && plan.contains("StrNonEmpty")
            && plan.contains("materialize_doc=false"),
        "{plan}"
    );
    let prepared = pushed
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();

    let doc = |key: u32, seq, raw: Option<&str>| Document {
        key: [vec![0xff], key.to_be_bytes().to_vec()].concat(),
        seq,
        value: raw.map(|text| JsonValue::parse(text).unwrap()),
    };
    store
        .commit(vec![
            doc(0, 2, Some(r#"{"s":"updated","n":9}"#)),
            doc(1, 2, None),
        ])
        .unwrap();
    assert_eq!(results(&pushed, sql).await, results(&fallback, sql).await);
    assert_eq!(
        results(&pushed, sql).await,
        vec![vec![
            ScalarValue::Utf8(Some("updated".into())),
            ScalarValue::Int64(Some(1))
        ]]
    );
    store
        .commit(vec![doc(2, 3, Some(r#"{"s":"inserted","n":10}"#))])
        .unwrap();
    assert_eq!(results(&pushed, sql).await, results(&fallback, sql).await);
    store
        .commit(vec![
            doc(0, 4, Some(r#"{"s":"filtered","n":1}"#)),
            doc(2, 4, None),
            doc(3, 4, Some(r#"{"s":"latest","n":10}"#)),
        ])
        .unwrap();
    let stats = store.finish().unwrap();
    assert_eq!(
        (
            stats.flushes,
            stats.compactions,
            stats.final_disk_runs,
            stats.confiscated_after_bytes
        ),
        (2, 1, 2, 0)
    );
    let expected = vec![vec![
        ScalarValue::Utf8(Some("latest".into())),
        ScalarValue::Int64(Some(1)),
    ]];
    assert_eq!(results(&pushed, sql).await, expected);
    assert_eq!(results(&fallback, sql).await, expected);
    let batches = datafusion::physical_plan::collect(prepared, pushed.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        expected[0][0]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_sql_mow_uses_mow_and_dictionary_pushdown_across_compaction() {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::physical_plan::{
        ExecutionPlan, collect as execute, execution_plan::reset_plan_states,
    };
    use lsm_engine::{
        BlockCache,
        schemaless::{SnapshotMode, SnapshotStore},
    };
    use lsm_table::LiveSchemalessTableProvider;

    let first = Some(r#"{"s":"repeated alpha","v":"subject","n":8}"#);
    let second = Some(r#"{"s":"repeated beta","v":{"uri":"ref"},"n":3}"#);
    let missing = Some(r#"{"s":"repeated beta","n":2}"#);
    let float = Some(r#"{"s":"repeated alpha","v":1.5,"n":6}"#);
    let exact = Some(r#"{"s":"repeated beta","v":1.234567890123456789012345,"n":9}"#);
    let docs: Vec<_> = (0..512)
        .map(|row| match row % 8 {
            0 | 1 | 4 => first,
            2 | 5 => second,
            3 => float,
            6 => exact,
            _ => missing,
        })
        .collect();
    let base = table(&docs, 128, 512);
    assert!(
        base.leaves()
            .iter()
            .all(|leaf| leaf.zero.has_string_dictionary(&[PathStep::field("s")]))
    );
    let mow_dir = tempfile::tempdir().unwrap();
    let mor_dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(BlockCache::new(8 << 20, 4));
    let options = TableOptions {
        max_leaf_rows: 128,
        // Force the deltas through SharedData when there is no typed column.
        max_dynamic_paths: 0,
        ..TableOptions::default()
    };
    let open = |dir: &std::path::Path, compact, mode| {
        SnapshotStore::open_with_mode(
            dir,
            Arc::clone(&base),
            Arc::clone(&cache),
            options.clone(),
            3,
            compact,
            mode,
        )
        .unwrap()
    };
    let mut mow = open(mow_dir.path(), Some(2), SnapshotMode::Mow);
    let mut mor = open(mor_dir.path(), None, SnapshotMode::Mor);
    let register = |store: &SnapshotStore, pushdown| {
        let ctx = create_schemaless_session(4, pushdown);
        ctx.register_table(
            "events",
            Arc::new(LiveSchemalessTableProvider::new(store.live())),
        )
        .unwrap();
        ctx
    };
    let ctx = register(&mow, true);
    let reference = register(&mor, false);
    let queries = [
        "SELECT json_get_str(_doc,'$.s') AS tag, count(*) FROM events GROUP BY 1 ORDER BY 1 NULLS FIRST",
        "SELECT json_type(_doc,'$.v') AS tag, count(*) FROM events GROUP BY 1 ORDER BY 1 NULLS FIRST",
        "SELECT count(*) FROM events WHERE json_get_i64(_doc,'$.n') >= 7 AND json_get_str(_doc,'$.s') <> ''",
        "SELECT json_type(_doc,'$.v') AS tag, count(*) FROM events WHERE json_get_i64(_doc,'$.n') > 2 GROUP BY 1 ORDER BY 1 NULLS FIRST",
    ];
    for (index, sql) in queries[..2].iter().enumerate() {
        let plan = explain(&ctx, sql).await;
        assert!(
            plan.contains("live (MOW)")
                && plan.contains("materialize_doc=false")
                && plan.contains("Dictionary(UInt32, Utf8)"),
            "{plan}"
        );
        if index == 1 {
            assert!(plan.contains("page_zero_type_summary=true"), "{plan}");
        }
    }
    let mut prepared: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
    for query in queries {
        prepared.push(
            ctx.sql(query)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap(),
        );
    }
    let check = async |ctx: &SessionContext, plans: &[Arc<dyn ExecutionPlan>]| {
        for ((index, sql), plan) in queries.iter().enumerate().zip(plans) {
            let expected = results(&reference, sql).await;
            assert_eq!(results(ctx, sql).await, expected, "{sql}");
            let batches = execute(reset_plan_states(Arc::clone(plan)).unwrap(), ctx.task_ctx())
                .await
                .unwrap();
            if index != 2 {
                assert_eq!(batches[0].schema().field(0).data_type(), &DataType::Utf8);
            }
            let actual: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(|row| {
                        batch
                            .columns()
                            .iter()
                            .map(|column| ScalarValue::try_from_array(column, row).unwrap())
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            assert_eq!(actual, expected, "prepared {sql}");
        }
    };
    let doc = |key: u32, seq, raw: Option<&str>| Document {
        key: [vec![0xff], key.to_be_bytes().to_vec()].concat(),
        seq,
        value: raw.map(|text| JsonValue::parse(text).unwrap()),
    };
    check(&ctx, &prepared).await;
    for mutations in [
        vec![
            doc(0, 2, None),
            doc(1, 2, Some(r#"{"s":"new delta","v":true,"n":10}"#)),
        ],
        vec![doc(512, 3, Some(r#"{"v":null,"n":8}"#))],
        vec![doc(0, 4, second), doc(512, 4, None), doc(513, 4, first)],
        vec![doc(1, 3, None), doc(514, 5, second)],
    ] {
        mow.commit(mutations.clone()).unwrap();
        mor.commit(mutations).unwrap();
        check(&ctx, &prepared).await;
    }
    let stats = mow.finish().unwrap();
    assert_eq!(
        (stats.flushes, stats.compactions, stats.final_disk_runs),
        (2, 1, 2)
    );
    check(&ctx, &prepared).await;
    let reopened = open(mow_dir.path(), None, SnapshotMode::Mow);
    let reopened_ctx = register(&reopened, true);
    let mut reopened_plans = Vec::new();
    for sql in queries {
        reopened_plans.push(
            reopened_ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap(),
        );
    }
    check(&reopened_ctx, &reopened_plans).await;
}

#[tokio::test]
async fn live_mow_hash_join_and_top_k_keep_exact_prepared_answers() {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::{collect, execution_plan::reset_plan_states};
    use lsm_engine::{
        BlockCache,
        schemaless::{SnapshotMode, SnapshotStore},
    };
    use lsm_table::LiveSchemalessTableProvider;

    let ada = r#"{"collection":"post","time_us":12,"did":"ada"}"#;
    let ben = r#"{"collection":"post","time_us":14,"did":"ben"}"#;
    let follow = r#"{"collection":"follow","time_us":11,"did":"ben"}"#;
    let old = r#"{"collection":"post","time_us":2,"did":"cy"}"#;
    let base = table(&[Some(ada), Some(ben), Some(follow), Some(old)], 2, 32);
    let dir = tempfile::tempdir().unwrap();
    let mut store = SnapshotStore::open_with_mode(
        dir.path(),
        base,
        Arc::new(BlockCache::new(8 << 20, 4)),
        TableOptions {
            max_leaf_rows: 2,
            ..TableOptions::default()
        },
        2,
        Some(2),
        SnapshotMode::Mow,
    )
    .unwrap();
    let ctx = create_schemaless_session(2, true);
    ctx.register_table(
        "events",
        Arc::new(LiveSchemalessTableProvider::new(store.live())),
    )
    .unwrap();
    let dim = Arc::new(Schema::new(vec![
        Field::new("collection", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("weight", DataType::Int64, false),
    ]));
    let values = RecordBatch::try_new(
        Arc::clone(&dim),
        vec![
            Arc::new(StringArray::from(vec!["post", "follow"])),
            Arc::new(StringArray::from(vec!["content", "graph"])),
            Arc::new(Int64Array::from(vec![5, 2])),
        ],
    )
    .unwrap();
    ctx.register_table(
        "collections",
        Arc::new(MemTable::try_new(dim, vec![vec![values]]).unwrap()),
    )
    .unwrap();

    let join = "WITH recent AS (
        SELECT json_get_str(_doc,'$.collection') AS collection FROM events
        WHERE json_get_i64(_doc,'$.time_us') >= 10)
        SELECT category, sum(weight) FROM recent JOIN collections USING (collection)
        GROUP BY category ORDER BY category";
    let top = "SELECT json_get_str(_doc,'$.did') AS did, count(*) AS n FROM events
        WHERE json_get_str(_doc,'$.collection') = 'post' AND json_get_i64(_doc,'$.time_us') >= 10
        GROUP BY did ORDER BY n DESC, did ASC LIMIT 2";
    for (sql, operator) in [(join, "HashJoinExec"), (top, "SortExec")] {
        let plan = explain(&ctx, sql).await;
        assert!(
            plan.contains(operator)
                && plan.contains("live (MOW)")
                && plan.contains("materialize_doc=false"),
            "{plan}"
        );
    }
    let mut plans = Vec::new();
    for sql in [join, top] {
        plans.push(
            ctx.sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap(),
        );
    }
    let check = async |weighted: &[(&str, i64)], posters: &[(&str, i64)]| {
        for (plan, expected) in plans.iter().zip([weighted, posters]) {
            let batches = collect(reset_plan_states(Arc::clone(plan)).unwrap(), ctx.task_ctx())
                .await
                .unwrap();
            let actual: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(|row| {
                        let label = ScalarValue::try_from_array(batch.column(0), row).unwrap();
                        let sum = ScalarValue::try_from_array(batch.column(1), row).unwrap();
                        (label.to_string(), sum.to_string().parse::<i64>().unwrap())
                    })
                })
                .collect();
            assert_eq!(
                actual,
                expected
                    .iter()
                    .map(|(key, n)| ((*key).to_owned(), *n))
                    .collect::<Vec<_>>()
            );
        }
    };
    let doc = |key: u32, seq, raw: Option<&str>| Document {
        key: [vec![0xff], key.to_be_bytes().to_vec()].concat(),
        seq,
        value: raw.map(|value| JsonValue::parse(value).unwrap()),
    };
    check(&[("content", 10), ("graph", 2)], &[("ada", 1), ("ben", 1)]).await;
    store.commit(vec![doc(0, 2, Some(ben))]).unwrap();
    check(&[("content", 10), ("graph", 2)], &[("ben", 2)]).await;
    store.commit(vec![doc(1, 3, None)]).unwrap();
    check(&[("content", 5), ("graph", 2)], &[("ben", 1)]).await;
    store
        .commit(vec![doc(2, 4, Some(ada)), doc(4, 4, Some(ada))])
        .unwrap();
    check(&[("content", 15)], &[("ada", 2), ("ben", 1)]).await;
    let stats = store.finish().unwrap();
    assert_eq!((stats.flushes, stats.compactions), (2, 1));
    check(&[("content", 15)], &[("ada", 2), ("ben", 1)]).await;
}

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stage15_fuses_nullable_schemaless_scan_and_preserves_dictionary_fallback() {
    use datafusion::common::stats::Precision;
    use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext};
    use lsm_table::{JitConfig, SchemalessScanExec, create_schemaless_jit_session};

    fn scan(plan: &dyn ExecutionPlan) -> Option<&SchemalessScanExec> {
        plan.downcast_ref::<SchemalessScanExec>().or_else(|| {
            plan.children()
                .into_iter()
                .find_map(|child| scan(child.as_ref()))
        })
    }

    let docs: Vec<_> = (0..162)
        .map(|i| {
            let ts = if i % 11 == 0 {
                "null".to_owned()
            } else {
                (i * 300 - 7200).to_string()
            };
            let bytes = if i % 7 == 0 {
                "null".to_owned()
            } else {
                (i * 64).to_string()
            };
            // Each leaf has a different dictionary value, even though it can reuse ID 0.
            format!(r#"{{"ts":{ts},"size":{bytes},"label":"leaf-{}"}}"#, i / 9)
        })
        .collect();
    let borrowed = docs
        .iter()
        .map(|doc| Some(doc.as_str()))
        .collect::<Vec<_>>();
    let table = table(&borrowed, 9, 32);
    let grouped = "SELECT json_get_i64(_doc, '$.ts') / 3600 AS hour,
        COUNT(*) AS rows, COUNT(json_get_i64(_doc, '$.size')) AS present,
        SUM(CASE WHEN json_get_i64(_doc, '$.size') > 100
            THEN -CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.25
            ELSE CAST(json_get_i64(_doc, '$.size') AS DOUBLE) * 0.5 END) AS score,
        MIN(-json_get_i64(_doc, '$.ts')) AS min_ts
        FROM events
        WHERE CAST(json_get_i64(_doc, '$.ts') AS DOUBLE) * 0.25 > -1000.0
           OR json_get_i64(_doc, '$.ts') IS NULL
        GROUP BY 1 ORDER BY 1 NULLS FIRST";
    let dictionary = "SELECT json_get_str(_doc, '$.label') AS label, COUNT(*) AS n
        FROM events GROUP BY 1 ORDER BY 1";

    for threads in [1, 8] {
        let native = session(threads, true, &table);
        let (jit, rule) = create_schemaless_jit_session(threads, true, JitConfig::default());
        jit.register_table(
            "events",
            Arc::new(SchemalessTableProvider::new(Arc::clone(&table))),
        )
        .unwrap();
        let plan = explain(&jit, grouped).await;
        assert!(
            plan.contains("SchemalessScanExec") && plan.contains("JitFusedFilterAggExec"),
            "{plan}"
        );
        assert!(plan.contains("materialize_doc=false"), "{plan}");
        assert!(
            !explain(&native, grouped)
                .await
                .contains("JitFusedFilterAggExec")
        );
        let planned = jit
            .sql(grouped)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let source = scan(planned.as_ref()).unwrap();
        assert_eq!(
            source.properties().output_partitioning().partition_count(),
            threads
        );
        assert!(
            source
                .schema()
                .fields()
                .iter()
                .all(|field| field.is_nullable())
        );
        let stats = StatisticsContext::new()
            .compute(source, &StatisticsArgs::new())
            .unwrap();
        assert_eq!(stats.num_rows, Precision::Absent);
        assert!(rule.compilations() > 0);
        let expected = results(&native, grouped).await;
        let actual = results(&jit, grouped).await;
        assert_eq!(expected, actual);
        assert!(expected.iter().any(|row| row[0].is_null()));
        for (expected, actual) in expected.iter().zip(&actual) {
            let (ScalarValue::Float64(expected), ScalarValue::Float64(actual)) =
                (&expected[3], &actual[3])
            else {
                panic!("expected a Float64 score");
            };
            assert_eq!(expected.map(f64::to_bits), actual.map(f64::to_bits));
        }
        let plan = explain(&jit, dictionary).await;
        assert!(plan.contains("Dictionary(UInt32, Utf8)"), "{plan}");
        assert!(!plan.contains("Jit"), "{plan}");
        let expected = results(&native, dictionary).await;
        assert_eq!(expected.len(), 18);
        assert!(
            expected
                .iter()
                .all(|row| row[1] == ScalarValue::Int64(Some(9)))
        );
        assert_eq!(expected, results(&jit, dictionary).await);
    }
}

#[tokio::test]
async fn stage16_sql_corpus_parity_and_pushdown() {
    use lsm_engine::schemaless::ValueEncoding;
    let dir = tempfile::tempdir().unwrap();
    for (time, point, text) in [
        ("time_us", "did", "collection"),
        ("timestamp", "clientip", "request"),
        ("timestamp", "node", "message"),
    ] {
        let docs: Vec<_> = (0..100u32)
            .map(|i| {
                let id = i % 7;
                let doc = format!(
                    r#"{{
                "{time}":{i},
                "{point}":"199.0.2.{id}",
                "{text}":"body-{i:04}-unique-suffix"
            }}"#
                );
                Document {
                    key: i.to_be_bytes().to_vec(),
                    seq: 1,
                    value: match i % 19 {
                        0 => None,
                        1 => Some(JsonValue::parse("{}").unwrap()),
                        _ => Some(JsonValue::parse(&doc).unwrap()),
                    },
                }
            })
            .collect();
        let build = |mode| {
            let file = dir.path().join(format!("{point}-{mode:?}.amax"));
            let mut writer = TableWriter::create_with_options(
                &file,
                TableOptions {
                    max_leaf_rows: 50,
                    value_encoding: mode,
                    ..Default::default()
                },
            )
            .unwrap();
            writer.append(&docs).unwrap();
            writer.finish().unwrap();
            Arc::new(Table::open(file, None).unwrap())
        };
        let old = build(ValueEncoding::Legacy);
        let new = build(ValueEncoding::FastLanes);
        let reference = session(1, false, &old);
        let fast = session(2, true, &new);
        for (field, expr, operator) in [
            (point, "= '199.0.2.2'", "StrEq"),
            (point, "LIKE '199.%'", "StrPrefix"),
            (text, "LIKE 'body-000%'", "StrPrefix"),
            (text, "= 'body-0002-unique-suffix'", "StrEq"),
            (text, "LIKE 'body-00_2%'", ""),
        ] {
            let sql = format!(
                "SELECT COUNT(*), SUM(json_get_i64(_doc, '$.{time}')) FROM events WHERE json_get_str(_doc, '$.{field}') {expr}"
            );
            let plan = explain(&fast, &sql).await;
            if !operator.is_empty() {
                assert!(plan.contains(operator), "{plan}");
            } else {
                assert!(!plan.contains("StrPrefix"), "{plan}");
            }
            assert_eq!(
                results(&reference, &sql).await,
                results(&fast, &sql).await,
                "{sql}"
            );
        }
        let sql = format!(
            "SELECT json_get_str(_doc,'$.{point}') AS addr, count(*) FROM events GROUP BY 1 ORDER BY 1"
        );
        assert_eq!(results(&reference, &sql).await, results(&fast, &sql).await);
    }
}
