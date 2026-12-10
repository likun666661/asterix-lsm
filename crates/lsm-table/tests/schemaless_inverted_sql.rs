use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::array::StringArray;
use datafusion::common::ScalarValue;
use datafusion::physical_plan::{ExecutionPlan, collect, execution_plan::reset_plan_states};
use datafusion::prelude::SessionContext;
use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    Document, JsonValue, PathStep, SnapshotMode, SnapshotStore, Table, TableOptions, TableWriter,
};
use lsm_table::{
    LiveSchemalessTableProvider, SchemalessScanExec, SchemalessTableProvider,
    create_schemaless_session, create_unoptimized_schemaless_session,
};

const FILTER: &str = "json_has_token(_doc, '$.message', 'ERROR')";
const COUNT: &str = "SELECT COUNT(*) FROM logs WHERE json_has_token(_doc, '$.message', 'ERROR')";
const HYBRID: &str = "SELECT json_get_str(_doc, '$.group'), COUNT(*), SUM(json_get_i64(_doc, '$.value')) FROM logs WHERE json_has_all_tokens(_doc, '$.message', 'error disk') AND json_get_i64(_doc, '$.value') >= 3 AND json_get_str(_doc, '$.kind') = 'live' GROUP BY 1 ORDER BY 1";

fn options() -> TableOptions {
    TableOptions {
        inverted_paths: vec![
            vec![PathStep::field("message")],
            vec![
                PathStep::field("items"),
                PathStep::Each,
                PathStep::field("text"),
            ],
        ],
        max_leaf_rows: 2,
        ..TableOptions::default()
    }
}

fn document(key: u64, seq: u64, raw: Option<&str>) -> Document {
    Document {
        key: key.to_be_bytes().to_vec(),
        seq,
        value: raw.map(|text| JsonValue::parse(text).unwrap()),
    }
}

fn build(path: &Path, docs: &[Document]) {
    let mut writer = TableWriter::create_with_options(path, options()).unwrap();
    writer.append_parallel(docs, 8).unwrap();
    writer.finish().unwrap();
}

fn session(table: &Arc<Table>, optimized: bool) -> SessionContext {
    let context = if optimized {
        create_schemaless_session(8, true)
    } else {
        create_unoptimized_schemaless_session(8)
    };
    context
        .register_table(
            "logs",
            Arc::new(SchemalessTableProvider::new(Arc::clone(table))),
        )
        .unwrap();
    context
}

async fn plan(context: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    context
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap()
}

fn scan(plan: &dyn ExecutionPlan) -> Option<&SchemalessScanExec> {
    plan.downcast_ref().or_else(|| {
        plan.children()
            .into_iter()
            .find_map(|child| scan(child.as_ref()))
    })
}

async fn execute(
    context: &SessionContext,
    plan: &Arc<dyn ExecutionPlan>,
) -> (Vec<Vec<ScalarValue>>, Option<usize>) {
    let plan = reset_plan_states(Arc::clone(plan)).unwrap();
    let context = context.task_ctx();
    let batches = collect(Arc::clone(&plan), Arc::clone(&context))
        .await
        .unwrap();
    let generation = scan(plan.as_ref()).unwrap().snapshot_generation(&context);
    let values = batches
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
        .collect();
    (values, generation)
}

async fn explain(context: &SessionContext, sql: &str) -> String {
    let batches = context
        .sql(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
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
async fn text_pushdown_matches_raw_udfs_and_typed_ablation() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("logs.amax");
    let docs = [
        Some(
            r#"{"message":"ERROR disk","items":[{"text":"red"},{"text":"BLUE"}],"group":"one","value":10,"kind":"live","unindexed":"extra token"}"#,
        ),
        Some(
            r#"{"message":"error only","items":[{"text":"red"}],"group":"two","value":2,"kind":"live","unindexed":"other"}"#,
        ),
        Some(
            r#"{"message":"Warning","items":[{"text":"red blue"}],"group":"three","value":20,"kind":"live","unindexed":"extra"}"#,
        ),
        Some(r#"{"message":11,"kind":"live","value":30,"items":[{"text":null}]}"#),
        Some(r#"{"message":"Error disk","group":"pruned","value":1,"kind":"live"}"#),
        None,
        Some(r#"{"message":"error disk","group":"deleted","value":50,"kind":"live"}"#),
        Some(r#"{"message":"no hits","group":"four","value":100,"kind":"live"}"#),
        Some(
            r#"{"message":"ERROR disk","items":[{"text":"blue"}],"group":"one","value":15,"kind":"other"}"#,
        ),
        Some(r#"{"message":"ok","message":"error","items":[{"text":"BLUE red"}],"kind":"other"}"#),
        Some(r#"{"message":"èRRor re_error A-a x2","group":"one","value":4,"kind":"live"}"#),
        Some(r#"{"message":"disk","items":[{}],"group":"one","value":8,"kind":"live"}"#),
    ];
    let docs: Vec<_> = docs
        .into_iter()
        .enumerate()
        .map(|(key, value)| document(key as u64, 1, value))
        .collect();
    build(&file, &docs);
    let indexed = Arc::new(Table::open(&file, None).unwrap());
    let column = Arc::new(Table::open_without_inverted(&file, None).unwrap());
    indexed.bitmap().mark_deleted(6).unwrap();
    column.bitmap().mark_deleted(6).unwrap();
    let optimized = session(&indexed, true);
    let ablated = session(&column, true);
    let raw = session(&column, false);

    indexed.reset_file_reads();
    let (count, _) = execute(&optimized, &plan(&optimized, COUNT).await).await;
    assert_eq!(count, vec![vec![ScalarValue::Int64(Some(5))]]);
    assert_eq!(indexed.file_reads(), (0, 0));
    let both = format!(
        "SELECT COUNT(*) FROM logs WHERE {FILTER} AND json_has_token(_doc,'$.items[].text','blue')"
    );
    let (hits, _) = execute(&optimized, &plan(&optimized, &both).await).await;
    assert_eq!(hits, vec![vec![ScalarValue::Int64(Some(2))]]);
    assert_eq!(indexed.file_reads(), (0, 0));

    indexed.reset_file_reads();
    execute(&optimized, &plan(&optimized, HYBRID).await).await;
    for leaf in &indexed.leaves()[1..4] {
        assert_eq!(leaf.key_seq_bytes_read(), 0);
        for col in 0..leaf.zero.columns.len() {
            assert_eq!(leaf.column_bytes_read(col), 0);
        }
        for bucket in 0..leaf.zero.shared_bucket_count() {
            assert_eq!(leaf.shared_bucket_bytes_read(bucket), 0);
        }
    }

    let queries = [
        COUNT.to_owned(),
        HYBRID.to_owned(),
        both,
        format!("SELECT COUNT(*) FROM logs WHERE {FILTER} AND json_has_token(_doc,'$.unindexed','extra')"),
        format!("SELECT COUNT(*) FROM logs WHERE {FILTER} OR json_has_token(_doc,'$.message','WARNING')"),
        format!("SELECT COUNT(*) FROM logs WHERE {FILTER} OR json_has_token(_doc,'$.items[].text','blue')"),
        "SELECT COUNT(*) FROM logs WHERE json_has_any_tokens(_doc,'$.message','warning ERROR invalid-token')".into(),
        "SELECT COUNT(*) FROM logs WHERE json_has_all_tokens(_doc,'$.items[*].text','red BLUE')".into(),
        "SELECT COUNT(*) FROM logs WHERE json_has_any_tokens(_doc,'$.message','') OR json_has_all_tokens(_doc,'$.message','')".into(),
        "SELECT _pk, json_has_token(_doc,'$.message','error'), json_has_token(_doc,'$.message','error!'), json_has_token(_doc,'$.message','A'), json_has_token(_doc,'$.message',NULL), json_has_token(_doc,'$.absent','no') FROM logs ORDER BY _pk".into(),
        "SELECT _pk FROM logs WHERE NOT json_has_token(_doc,'$.message','ERROR') ORDER BY _pk".into(),
    ];
    for sql in queries {
        let (expected, _) = execute(&raw, &plan(&raw, &sql).await).await;
        for context in [&optimized, &ablated] {
            let (actual, _) = execute(context, &plan(context, &sql).await).await;
            assert_eq!(actual, expected, "{sql}");
        }
    }
    for (context, indexed) in [(&optimized, true), (&ablated, false)] {
        for sql in [COUNT, HYBRID] {
            let plan = explain(context, sql).await;
            assert!(plan.contains("SchemalessScanExec"), "{plan}");
            assert!(
                plan.contains(&format!("inverted_index={indexed}")),
                "{plan}"
            );
            assert!(plan.contains("text_predicates=[("), "{plan}");
            assert!(plan.contains("materialize_doc=false"), "{plan}");
            if std::env::var_os("STAGE8_CAPTURE_EXPLAIN").is_some() {
                println!(
                    "STAGE8 EXPLAIN indexed={indexed} query={sql}\n{plan}\nSTAGE8 EXPLAIN END"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn mow_full_text_is_exact_for_each_generation_during_background_compaction() {
    let root = tempfile::tempdir().unwrap();
    let base_path = root.path().join("base.amax");
    let make = |generation: u64, key: u64| {
        let text = match (generation + key) % 4 {
            0 => "disk error",
            1 => "NOTICE",
            2 => "Disk",
            _ => "Error network",
        };
        let group = if key.is_multiple_of(2) { "even" } else { "odd" };
        format!(
            r#"{{"message":"{text}","value":{},"kind":"live","group":"{group}"}}"#,
            key % 8
        )
    };
    let mut model: BTreeMap<_, _> = (0..24).map(|key| (key, make(0, key))).collect();
    let base: Vec<_> = model
        .iter()
        .map(|(&key, value)| document(key, 0, Some(value)))
        .collect();
    build(&base_path, &base);
    let base = Arc::new(Table::open(&base_path, None).unwrap());
    let cache = Arc::new(BlockCache::new(4 << 20, 8));
    let mut store = SnapshotStore::open_with_mode(
        root.path(),
        base,
        cache,
        options(),
        8,
        Some(2),
        SnapshotMode::Mow,
    )
    .unwrap();

    let expected = |model: &BTreeMap<u64, String>| {
        let mut count = 0i64;
        let mut groups: BTreeMap<String, (i64, i64)> = BTreeMap::new();
        for raw in model.values() {
            let value = JsonValue::parse(raw).unwrap();
            let JsonValue::Str(text) = value.field("message").unwrap() else {
                unreachable!()
            };
            let JsonValue::Int64(number) = value.field("value").unwrap() else {
                unreachable!()
            };
            let words = text.to_ascii_lowercase();
            let words: Vec<_> = words.split_ascii_whitespace().collect();
            if words.contains(&"error") {
                count += 1;
                if words.contains(&"disk") && *number >= 3 {
                    let JsonValue::Str(group) = value.field("group").unwrap() else {
                        unreachable!()
                    };
                    let total = groups.entry(group.clone()).or_default();
                    total.0 += 1;
                    total.1 += number;
                }
            }
        }
        (
            vec![vec![ScalarValue::Int64(Some(count))]],
            groups
                .into_iter()
                .map(|(group, (count, sum))| {
                    vec![
                        ScalarValue::Utf8(Some(group)),
                        ScalarValue::Int64(Some(count)),
                        ScalarValue::Int64(Some(sum)),
                    ]
                })
                .collect::<Vec<_>>(),
        )
    };
    let mut batches = Vec::new();
    let mut generations = vec![expected(&model)];
    for generation in 1..=64 {
        let update = generation % 19;
        let delete = (generation + 2) % 19;
        let insert = 24 + generation;
        let updated = make(generation, update);
        let inserted = make(generation, insert);
        model.insert(update, updated.clone());
        model.remove(&delete);
        model.insert(insert, inserted.clone());
        batches.push(vec![
            document(update, generation, Some(&updated)),
            document(delete, generation, None),
            document(insert, generation, Some(&inserted)),
        ]);
        generations.push(expected(&model));
    }
    let generations = Arc::new(generations);
    let context = Arc::new(create_schemaless_session(4, true));
    let latest = store.live();
    context
        .register_table(
            "logs",
            Arc::new(LiveSchemalessTableProvider::new(Arc::clone(&latest))),
        )
        .unwrap();
    let count = plan(&context, COUNT).await;
    let hybrid = plan(&context, HYBRID).await;
    let start = Arc::new(tokio::sync::Barrier::new(5));
    let done = Arc::new(AtomicUsize::new(0));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let (context, count, hybrid, start, done, generations) = (
            context.clone(),
            count.clone(),
            hybrid.clone(),
            start.clone(),
            done.clone(),
            generations.clone(),
        );
        readers.push(tokio::spawn(async move {
            start.wait().await;
            let mut reads = 0;
            loop {
                for (plan, group) in [(&count, false), (&hybrid, true)] {
                    let (actual, generation) = execute(&context, plan).await;
                    let (count, hybrid) = &generations[generation.unwrap()];
                    assert_eq!(&actual, if group { hybrid } else { count });
                    reads += 1;
                }
                if done.load(Ordering::Acquire) != 0 {
                    return reads;
                }
            }
        }));
    }
    start.wait().await;
    let last = batches.len();
    let done_writer = Arc::clone(&done);
    let (writer_context, writer_count, writer_hybrid, writer_expected) = (
        context.clone(),
        count.clone(),
        hybrid.clone(),
        generations.clone(),
    );
    let runtime = tokio::runtime::Handle::current();
    let stats = tokio::task::spawn_blocking(move || {
        for (index, batch) in batches.into_iter().enumerate() {
            let generation = store.commit(batch).unwrap();
            assert_eq!(generation, index + 1);
            let (expected_count, expected_hybrid) = &writer_expected[generation];
            for (plan, expected) in [
                (&writer_count, expected_count),
                (&writer_hybrid, expected_hybrid),
            ] {
                let (actual, seen) = runtime.block_on(execute(&writer_context, plan));
                assert_eq!(seen, Some(generation));
                assert_eq!(&actual, expected);
            }
        }
        let stats = store.finish().unwrap();
        done_writer.store(1, Ordering::Release);
        stats
    })
    .await
    .unwrap();
    for reader in readers {
        assert!(reader.await.unwrap() >= 2);
    }
    assert!(stats.compactions > 0 && stats.flushes > 0);
    assert_eq!(latest.snapshot().generation, last);
    let snapshot = latest.snapshot();
    for table in &snapshot.tables {
        assert!(table.inverted().is_some());
        table.reset_file_reads();
    }
    assert_eq!(execute(&context, &count).await.0, generations[last].0);
    assert!(
        snapshot
            .tables
            .iter()
            .all(|table| table.file_reads() == (0, 0))
    );
    for entry in std::fs::read_dir(root.path()).unwrap() {
        let path = entry.unwrap().path();
        if let Some(name) = path
            .to_str()
            .and_then(|path| path.strip_suffix(".amax.inv"))
        {
            assert!(Path::new(&format!("{name}.amax")).exists());
        }
    }
}
