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
