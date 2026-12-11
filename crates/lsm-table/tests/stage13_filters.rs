use std::sync::Arc;

use datafusion::arrow::array::{Array, BinaryArray};
use lsm_engine::schemaless::{
    ComponentSnapshot, Document, ElasticFilterBundle, ElasticLeafFilterController, JsonValue,
    LeafFilterInputs, LeafFilterSpec, LiveComponentStack, PathStep, PersistentFilterKind,
    ReconcileMode, Table, TableOptions, TableWriter, VariantTag, build_filter_bundle_for_table,
    monkey_flt_bits_for_leaves, monkey_flt_bits_for_stack,
};
use lsm_table::{LiveSchemalessTableProvider, SchemalessTableProvider, create_schemaless_session};

fn spec(
    field: &str,
    value_type: VariantTag,
    kind: PersistentFilterKind,
    bits: f64,
) -> LeafFilterSpec {
    LeafFilterSpec {
        path: vec![PathStep::field(field)],
        value_type,
        kind,
        bits_per_key: bits,
    }
}

fn table(
    root: &std::path::Path,
    name: &str,
    first: u64,
    rows: u64,
    filters: Vec<LeafFilterSpec>,
) -> Arc<Table> {
    let path = root.join(name);
    let docs: Vec<_> = (first..first + rows)
        .map(|key| Document {
            key: key.to_be_bytes().to_vec(),
            seq: 1,
            value: Some(
                JsonValue::parse(&format!(
                    r#"{{"point":"p{key:06}","time":{},"group":"ok"}}"#,
                    key as i64 * 953 - 1_000_000
                ))
                .unwrap(),
            ),
        })
        .collect();
    let mut writer = TableWriter::create_with_options(
        &path,
        TableOptions {
            max_leaf_rows: 512,
            leaf_filters: filters,
            ..Default::default()
        },
    )
    .unwrap();
    writer.append(&docs).unwrap();
    writer.finish().unwrap();
    Arc::new(Table::open(path, None).unwrap())
}

async fn keys(
    session: &datafusion::prelude::SessionContext,
    relation: &str,
    predicate: &str,
) -> Vec<u64> {
    let batches = session
        .sql(&format!(
            "SELECT _pk FROM {relation} WHERE {predicate} ORDER BY _pk"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            (0..keys.len()).map(|i| u64::from_be_bytes(keys.value(i).try_into().unwrap()))
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn monkey_byte_matched_amax_stack_has_exact_sql_and_native_point_and_range_parity() {
    use PersistentFilterKind::{BlockedBloom, Snarf};
    use VariantTag::{Int64, Str};
    let dir = tempfile::tempdir().unwrap();
    let specs = [
        spec("point", Str, BlockedBloom, 6.0),
        spec("time", Int64, Snarf, 6.0),
    ];
    let tables = [
        table(dir.path(), "base.amax", 0, 2048, Vec::new()),
        table(dir.path(), "middle.amax", 2048, 1024, Vec::new()),
        table(dir.path(), "top.amax", 3072, 512, Vec::new()),
    ];
    let counts = [2048, 1024, 512];
    let monkey = monkey_flt_bits_for_stack(6.0, &counts, &[2, 1, 0]);
    assert!(monkey[0] < monkey[1] && monkey[1] < monkey[2]);
    let weighted: f64 = monkey
        .iter()
        .zip(counts)
        .map(|(bits, rows)| bits * rows as f64)
        .sum();
    assert!((weighted / 3584.0 - 6.0).abs() < 1e-10);
    let rounded = [monkey[0].round() as usize, monkey[1].round() as usize];
    let monkey_lines = [rounded[0], rounded[1], 42 - rounded[0] * 4 - rounded[1] * 2];
    let mut memory = Vec::new();
    for line_budget in [[6; 3], monkey_lines] {
        let mut views = Vec::new();
        for (source, lines) in tables.iter().zip(line_budget) {
            let inputs = LeafFilterInputs::read(source, &specs).unwrap();
            let leaves = source.leaves().len();
            let bundle = inputs
                .build(&[lines as f64, 6.0], &[Some(vec![lines; leaves]), None])
                .unwrap();
            let view = source.with_filter_bundle(Some(bundle)).unwrap();
            assert!(std::ptr::eq(&source.leaves()[0], &view.leaves()[0]));
            views.push(view);
        }
        memory.push(
            views
                .iter()
                .map(|table| table.leaf_filters().unwrap().memory_bytes())
                .sum::<usize>(),
        );
        let snapshot = Arc::new(ComponentSnapshot {
            generation: 1,
            mem: None,
            tables: views,
            mow_bitmaps: None,
        });
        let session = create_schemaless_session(4, true);
        session
            .register_table(
                "stack",
                Arc::new(LiveSchemalessTableProvider::new(Arc::new(
                    LiveComponentStack::new(Arc::clone(&snapshot)),
                ))),
            )
            .unwrap();
        for key in [0, 15, 2047, 3072, 3555] {
            let needle = format!("p{key:06}");
            let sql = format!("json_get_str(_doc, '$.point') = '{needle}'");
            assert_eq!(keys(&session, "stack", &sql).await, [key]);
            let native = snapshot
                .with_stack(|stack| {
                    stack.aggregate_str_counts_filtered(
                        &[PathStep::field("group")],
                        &[PathStep::field("time")],
                        i64::MIN,
                        &[PathStep::field("point")],
                        &needle,
                    )
                })
                .unwrap();
            assert_eq!(native.get(&Some("ok".to_string())), Some(&1));
        }
        for key in [5, 2144, 3155] {
            let low = key * 953 - 1_000_000;
            let high = low + 499;
            let sql = format!("json_get_i64(_doc, '$.time') BETWEEN {low} AND {high}");
            assert_eq!(keys(&session, "stack", &sql).await, [key as u64]);
            for mode in [ReconcileMode::LazyBatched, ReconcileMode::EagerCursor] {
                assert_eq!(
                    snapshot
                        .with_stack(|stack| stack.filter_int64_and_count_nonempty_str(
                            &[PathStep::field("time")],
                            Some(low),
                            Some(high),
                            &[PathStep::field("point")],
                            mode,
                        ))
                        .unwrap()
                        .0,
                    1
                );
            }
        }
        assert!(
            keys(
                &session,
                "stack",
                "json_get_str(_doc, '$.point') = 'p001234-x'"
            )
            .await
            .is_empty()
        );
    }
    assert_eq!(memory[0], memory[1]);

    let omitted = spec("point", Str, BlockedBloom, 0.0);
    let table = table(dir.path(), "zero.amax", 0, 512, vec![omitted.clone()]);
    assert_eq!(table.leaf_filters().unwrap().memory_bytes(), 0);
    assert!(table.may_contain_str_leaf(0, &omitted.path, "p000123-x"));
    let replacement = build_filter_bundle_for_table(&table, &[omitted]).unwrap();
    assert!(tables[0].with_filter_bundle(Some(replacement)).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn elastic_sql_heat_prioritizes_hot_leaves_under_a_strict_cache_line_cap() {
    use PersistentFilterKind::BlockedBloom;
    let dir = tempfile::tempdir().unwrap();
    let specs = [
        spec("point", VariantTag::Str, BlockedBloom, 8.0),
        spec("time", VariantTag::Int64, BlockedBloom, 8.0),
    ];
    let tables: Vec<_> = (0..3)
        .map(|i| {
            let table = table(
                dir.path(),
                &format!("tenant-{i}.amax"),
                i * 512,
                512,
                Vec::new(),
            );
            table
                .with_elastic_filters(ElasticFilterBundle::build(&table, &specs, 16.0).unwrap())
                .unwrap()
        })
        .collect();
    let session = create_schemaless_session(4, true);
    for (i, table) in tables.iter().enumerate() {
        session
            .register_table(
                format!("p{i}"),
                Arc::new(SchemalessTableProvider::new(Arc::clone(table))),
            )
            .unwrap();
    }
    for _ in 0..40 {
        assert!(
            keys(
                &session,
                "p0",
                "json_get_str(_doc, '$.point') = 'p000123-x'"
            )
            .await
            .is_empty()
        );
    }
    assert!(
        keys(
            &session,
            "p1",
            "json_get_str(_doc, '$.point') = 'p000743-x'"
        )
        .await
        .is_empty()
    );
    let mut controller = ElasticLeafFilterController::default();
    controller.rebalance(&tables, 511).unwrap();
    let stats = controller.slice_stats();
    assert!(stats[0].1 > stats[1].1);
    assert_eq!(stats[2].3, 0);
    assert_eq!(controller.active_filter_memory_bytes(), 384);
    assert!(controller.filter_probe_stats().probes >= 41);
    for i in 0..3 {
        let key = i * 512 + 123;
        let query = format!("json_get_str(_doc, '$.point') = 'p{key:06}'");
        assert_eq!(keys(&session, &format!("p{i}"), &query).await, [key]);
        let point = key as i64 * 953 - 1_000_000;
        let query = format!("json_get_i64(_doc, '$.time') = {point}");
        assert_eq!(keys(&session, &format!("p{i}"), &query).await, [key]);
    }
    for _ in 0..40 {
        assert!(
            keys(
                &session,
                "p0",
                "json_get_str(_doc, '$.point') = 'p000123-x'"
            )
            .await
            .is_empty()
        );
    }
    assert!(controller.filter_probe_stats().pruned_leaves > 0);
    controller.rebalance(&tables, 127).unwrap();
    assert_eq!(controller.active_filter_memory_bytes(), 0);
    assert!(controller.slice_stats().iter().all(|stat| stat.1 == 0.0));
    assert_eq!(
        keys(&session, "p0", "json_get_str(_doc, '$.point') = 'p000123'").await,
        [123]
    );
}

#[test]
fn leaf_monkey_minimizes_expected_secondary_filter_probes() {
    let distinct = [30_000, 15_000, 2_000, 1_000, 1_000];
    let leaves = [2, 1, 1, 1, 1];
    let levels = [3, 2, 1, 0, 0];
    for budget in [2.0, 4.0, 6.0, 8.0, 12.0] {
        let uniform = [budget; 5];
        let naive = monkey_flt_bits_for_stack(budget, &distinct, &levels);
        let leaf = monkey_flt_bits_for_leaves(budget, &distinct, &leaves, &levels);
        let cost = |bits: &[f64]| {
            bits.iter()
                .zip(leaves)
                .map(|(bits, probes)| {
                    probes as f64 * (-bits * std::f64::consts::LN_2.powi(2)).exp()
                })
                .sum::<f64>()
        };
        let weighted = leaf
            .iter()
            .zip(distinct)
            .map(|(bits, keys)| bits * keys as f64)
            .sum::<f64>()
            / distinct.iter().sum::<usize>() as f64;
        assert!((weighted - budget).abs() < 1e-10);
        assert!((leaf[0] - leaf[1]).abs() < 1e-10);
        assert!(leaf[1] < leaf[2] && leaf[2] < leaf[3] && leaf[3] == leaf[4]);
        assert!(cost(&leaf) < cost(&uniform) && cost(&leaf) < cost(&naive));
    }
}

#[tokio::test]
async fn elastic_slice_sizes_use_distinct_keys_in_repeated_columns() {
    let dir = tempfile::tempdir().unwrap();
    let spec = spec(
        "group",
        VariantTag::Str,
        PersistentFilterKind::BlockedBloom,
        8.0,
    );
    let table = table(dir.path(), "repeated.amax", 0, 512, Vec::new());
    let bundle = ElasticFilterBundle::build(&table, &[spec], 16.0).unwrap();
    let table = table.with_elastic_filters(bundle).unwrap();
    let session = create_schemaless_session(1, true);
    session
        .register_table(
            "tenant",
            Arc::new(SchemalessTableProvider::new(Arc::clone(&table))),
        )
        .unwrap();
    assert_eq!(
        keys(&session, "tenant", "json_get_str(_doc, '$.group') = 'ok'")
            .await
            .len(),
        512
    );

    let mut controller = ElasticLeafFilterController::default();
    controller.rebalance(&[table], 64).unwrap();
    assert_eq!(controller.active_filter_memory_bytes(), 64);
    assert_eq!(
        keys(&session, "tenant", "json_get_str(_doc, '$.group') = 'ok'")
            .await
            .len(),
        512
    );
}
