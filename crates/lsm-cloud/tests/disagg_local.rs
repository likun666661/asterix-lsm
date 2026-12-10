use std::path::Path;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::prelude::SessionContext;
use lsm_cloud::{CloudProfile, CloudSnapshotPublisher, CloudSnapshotReader, MeteredBlobStore};
use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    BlobStore, CloudReadOptions, Document, JsonValue, LocalFsBlobStore, NvmeCachePolicy,
    SnapshotMode, SnapshotStore, Table, TableOptions, TableWriter,
};
use lsm_table::{LiveSchemalessTableProvider, create_schemaless_session};

fn doc(key: &str, seq: u64, body: Option<&str>) -> Document {
    Document {
        key: key.as_bytes().to_vec(),
        seq,
        value: body.map(|body| JsonValue::parse(body).unwrap()),
    }
}

fn reader(store: Arc<dyn BlobStore>, cache: &Path) -> CloudSnapshotReader {
    CloudSnapshotReader::new(
        store,
        "workload",
        1 << 20,
        cache,
        1 << 20,
        NvmeCachePolicy::Selective {
            max_admit_bytes: 256 << 10,
        },
        CloudReadOptions::default(),
    )
    .unwrap()
}

fn session(reader: &CloudSnapshotReader) -> SessionContext {
    let session = create_schemaless_session(2, true);
    session
        .register_table(
            "events",
            Arc::new(LiveSchemalessTableProvider::new(reader.live())),
        )
        .unwrap();
    session
}

async fn answers(session: &SessionContext) -> Vec<Vec<Vec<String>>> {
    let mut answers = Vec::new();
    for sql in [
        "SELECT json_get_str(_doc, '$.commit.collection') c, count(*) FROM events GROUP BY c ORDER BY c",
        "SELECT count(*) FROM events WHERE json_get_i64(_doc, '$.time_us') >= 2 AND json_get_str(_doc, '$.commit.record.text') <> ''",
        "SELECT tag, count(*) FROM (SELECT unnest(json_get_str_list(_doc,'$.commit.record.facets[].features[].$type')) tag FROM events) GROUP BY tag ORDER BY tag",
        "SELECT tag, n FROM (SELECT json_type(_doc, '$.commit.record.subject') tag, count(*) n FROM events GROUP BY 1) WHERE tag IN ('object', 'str') ORDER BY tag",
    ] {
        let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
        answers.push(
            batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(|row| {
                        batch
                            .columns()
                            .iter()
                            .map(|column| {
                                ScalarValue::try_from_array(column, row)
                                    .unwrap()
                                    .to_string()
                            })
                            .collect()
                    })
                })
                .collect(),
        );
    }
    answers
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disaggregated_writer_and_stateless_reader_match_over_local_blob_store() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("base.amax");
    let origin: Arc<dyn BlobStore> =
        Arc::new(LocalFsBlobStore::new(dir.path().join("origin")).unwrap());
    let reads = Arc::new(MeteredBlobStore::new(origin.clone(), CloudProfile::LocalS3));
    let writer_dir = dir.path().join("writer");
    std::fs::create_dir(&writer_dir).unwrap();
    let a = r#"{"time_us":3,"commit":{"collection":"post","record":{"text":"a","facets":[{"features":[{"$type":"link"}]}],"subject":"old"}}}"#;
    let b =
        r#"{"time_us":1,"commit":{"collection":"like","record":{"text":"","subject":{"a":1}}}}"#;
    let c = r#"{"time_us":4,"commit":{"collection":"post","record":{"text":"c","facets":[{"features":[{"$type":"mention"}]}],"subject":"preserved"}}}"#;
    let a2 =
        r#"{"time_us":5,"commit":{"collection":"profile","record":{"text":"","subject":{"b":2}}}}"#;
    let d = r#"{"time_us":6,"commit":{"collection":"post","record":{"text":"d","facets":[{"features":[{"$type":"link"}]}],"subject":"fresh"}}}"#;
    let mut file = TableWriter::create(&base, 100).unwrap();
    file.append(&[
        doc("a", 1, Some(a)),
        doc("b", 2, Some(b)),
        doc("c", 3, Some(c)),
    ])
    .unwrap();
    file.finish().unwrap();
    let table = Arc::new(Table::open(&base, None).unwrap());
    let cache = Arc::new(BlockCache::new(1 << 20, 2));
    let mut writer = SnapshotStore::open_with_mode(
        &writer_dir,
        table.clone(),
        cache.clone(),
        TableOptions::default(),
        1,
        None,
        SnapshotMode::Mow,
    )
    .unwrap();
    let mut publisher = CloudSnapshotPublisher::new(origin.clone(), "workload");
    assert_eq!(publisher.publish(&base, &writer).unwrap().generation, 0);
    let reader_a = reader(reads.clone(), &dir.path().join("node-a"));
    assert_eq!(reader_a.refresh().unwrap().expected_live_docs, 3);
    // Manifest + base.meta + bitmap, all whole-object GETs.
    assert_eq!(reads.stats().get_calls, 3);
    assert_eq!(reads.stats().head_calls, 0);
    let pinned = reader_a.live().snapshot();
    let session_a = session(&reader_a);
    assert_eq!(
        answers(&session_a).await,
        vec![
            vec![vec!["like", "1"], vec!["post", "2"]],
            vec![vec!["2"]],
            vec![vec!["link", "1"], vec!["mention", "1"]],
            vec![vec!["object", "1"], vec!["str", "2"]],
        ]
    );
    writer
        .commit(vec![doc("a", 4, Some(a2)), doc("b", 5, None)])
        .unwrap();
    assert_eq!(
        publisher
            .publish(&base, &writer)
            .unwrap()
            .expected_live_docs,
        2
    );
    assert_eq!(reader_a.refresh().unwrap().generation, 1);
    assert_eq!(
        reader_a
            .live()
            .snapshot()
            .with_stack(|stack| stack.get_document(b"b"))
            .unwrap(),
        None
    );
    writer.commit(vec![doc("d", 6, Some(d))]).unwrap();
    let before_compaction = publisher.publish(&base, &writer).unwrap();
    assert_eq!(before_compaction.generation, 2);
    assert_eq!(reader_a.refresh().unwrap(), before_compaction);
    assert_eq!(writer.finish().unwrap().flushes, 2);
    let compacting = SnapshotStore::open_with_mode(
        &writer_dir,
        table.clone(),
        cache.clone(),
        TableOptions::default(),
        1,
        Some(2),
        SnapshotMode::Mow,
    )
    .unwrap();
    assert_eq!(compacting.finish().unwrap().compactions, 1);
    let settled = SnapshotStore::open_with_mode(
        &writer_dir,
        table,
        cache,
        TableOptions::default(),
        1,
        None,
        SnapshotMode::Mow,
    )
    .unwrap();
    let final_manifest = publisher.publish(&base, &settled).unwrap();
    assert_eq!(final_manifest.run_keys, ["workload/l1-2.amax"]);
    assert_eq!(final_manifest.generation, before_compaction.generation);
    assert_ne!(final_manifest.mow_bmap_key, before_compaction.mow_bmap_key);
    assert_eq!(final_manifest.expected_live_docs, 3);
    drop(settled);
    std::fs::remove_dir_all(writer_dir).unwrap();
    std::fs::remove_file(base).unwrap();

    reads.reset_stats();
    assert_eq!(reader_a.refresh().unwrap(), final_manifest);
    assert_eq!(reads.stats().get_calls, 3); // Reuses the base table.
    let reader_b = reader(reads.clone(), &dir.path().join("node-b"));
    assert_eq!(reader_b.refresh().unwrap(), final_manifest);
    let expected = vec![
        vec![vec!["post", "2"], vec!["profile", "1"]],
        vec![vec!["2"]],
        vec![vec!["link", "1"], vec!["mention", "1"]],
        vec![vec!["object", "1"], vec!["str", "2"]],
    ];
    assert_eq!(answers(&session_a).await, expected);
    assert_eq!(answers(&session(&reader_b)).await, expected);
    assert!(reader_b.nvme().stats().nvme_used_bytes > 0);
    let pinned_doc = pinned
        .with_stack(|stack| stack.get_document(b"b"))
        .unwrap()
        .unwrap();
    assert!(pinned_doc.semantic_eq(&JsonValue::parse(b).unwrap()));

    // A bad publication leaves the live reader on its last complete snapshot.
    let mut invalid = final_manifest.clone();
    invalid.expected_live_docs += 1;
    origin
        .put(
            "workload/manifest.json",
            &serde_json::to_vec(&invalid).unwrap(),
        )
        .unwrap();
    assert!(reader_a.refresh().is_err());
    assert_eq!(answers(&session_a).await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn published_sidecars_follow_cloud_mow_generations() {
    use lsm_engine::schemaless::{
        LeafFilterSpec, NvmeColumnCache, PathStep, PersistentFilterKind, VariantTag,
    };

    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("base.amax");
    let origin: Arc<dyn BlobStore> =
        Arc::new(LocalFsBlobStore::new(dir.path().join("origin")).unwrap());
    let writer_dir = dir.path().join("writer");
    std::fs::create_dir(&writer_dir).unwrap();
    let options = TableOptions {
        inverted_paths: vec![vec![PathStep::field("message")]],
        leaf_filters: vec![LeafFilterSpec {
            path: vec![PathStep::field("time")],
            value_type: VariantTag::Int64,
            kind: PersistentFilterKind::Snarf,
            bits_per_key: 14.0,
        }],
        ..TableOptions::default()
    };
    let mut file = TableWriter::create_with_options(&base, options.clone()).unwrap();
    file.append(&[
        doc("a", 0, Some(r#"{"message":"disk error","time":-10000}"#)),
        doc("b", 0, Some(r#"{"message":"disk notice","time":10000}"#)),
    ])
    .unwrap();
    file.finish().unwrap();
    let mut writer = SnapshotStore::open_with_mode(
        &writer_dir,
        Arc::new(Table::open(&base, None).unwrap()),
        Arc::new(BlockCache::new(1 << 20, 4)),
        options,
        1,
        None,
        SnapshotMode::Mow,
    )
    .unwrap();
    let mut publisher = CloudSnapshotPublisher::new(origin.clone(), "workload");
    let published = publisher.publish(&base, &writer).unwrap();
    assert_eq!(published.inverted_keys, ["workload/base.amax"]);
    assert_eq!(published.filter_keys, ["workload/base.amax.flt"]);
    let meter = Arc::new(MeteredBlobStore::new(origin.clone(), CloudProfile::LocalS3));
    let nvme = Arc::new(
        NvmeColumnCache::new(
            meter.clone(),
            dir.path().join("direct-nvme"),
            1 << 20,
            NvmeCachePolicy::Selective { max_admit_bytes: 0 },
        )
        .unwrap(),
    );
    for (filters, requests) in [(false, 1), (true, 1), (true, 0)] {
        meter.reset_stats();
        let direct = Table::open_blob(
            nvme.clone(),
            &published.base_key,
            None,
            CloudReadOptions {
                load_inverted: false,
                load_leaf_filters: filters,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(direct.has_leaf_filters(), filters);
        assert_eq!(meter.stats().head_calls, 0);
        assert_eq!(meter.stats().get_calls, requests);
        if filters && requests == 1 {
            assert_eq!(meter.stats().get_bytes, direct.filter_bytes() as u64);
        }
    }
    // A new AMAX open can attach the .flt entirely from the selective disk cache.
    assert_eq!(meter.stats().get_calls, 0);
    let reader = reader(meter.clone(), &dir.path().join("node"));
    reader.refresh().unwrap();
    let context = session(&reader);
    let count = async || {
        let snapshot = reader.live().snapshot();
        for table in &snapshot.tables {
            assert!(table.inverted().is_some());
            assert!(table.has_leaf_filters());
            table.reset_file_reads();
        }
        let result = context
            .sql("SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.message', 'ERROR')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(
            snapshot
                .tables
                .iter()
                .all(|table| table.file_reads() == (0, 0))
        );
        ScalarValue::try_from_array(result[0].column(0), 0).unwrap()
    };
    meter.reset_stats();
    let empty = "SELECT COUNT(*) FROM events WHERE json_has_token(_doc, '$.message', 'ERROR') AND json_get_i64(_doc, '$.time') BETWEEN -10 AND 10";
    let rows = context.sql(empty).await.unwrap().collect().await.unwrap();
    assert_eq!(
        ScalarValue::try_from_array(rows[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(0))
    );
    assert_eq!(meter.stats().get_calls, 0);
    assert_eq!(count().await, ScalarValue::Int64(Some(1)));
    writer
        .commit(vec![
            doc("a", 1, None),
            doc("b", 1, Some(r#"{"message":"new error","time":-10000}"#)),
            doc("c", 1, Some(r#"{"message":"disk error","time":10000}"#)),
        ])
        .unwrap();
    let manifest = publisher.publish(&base, &writer).unwrap();
    assert_eq!(
        manifest.inverted_keys,
        ["workload/base.amax", "workload/l0-1.amax"]
    );
    assert!(origin.exists("workload/l0-1.amax.inv").unwrap());
    assert_eq!(
        manifest.filter_keys,
        ["workload/base.amax.flt", "workload/l0-1.amax.flt"]
    );
    assert!(origin.exists("workload/l0-1.amax.flt").unwrap());
    reader.refresh().unwrap();
    assert_eq!(count().await, ScalarValue::Int64(Some(2)));
    meter.reset_stats();
    let rows = context.sql(empty).await.unwrap().collect().await.unwrap();
    assert_eq!(
        ScalarValue::try_from_array(rows[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(0))
    );
    assert_eq!(meter.stats().get_calls, 0);
    let raw = CloudSnapshotReader::new(
        meter.clone(),
        "workload",
        1 << 20,
        dir.path().join("ablation"),
        1 << 20,
        NvmeCachePolicy::All,
        CloudReadOptions {
            load_leaf_filters: false,
            ..Default::default()
        },
    )
    .unwrap();
    raw.refresh().unwrap();
    let snapshot = raw.live().snapshot();
    assert!(
        snapshot
            .tables
            .iter()
            .all(|table| !table.has_leaf_filters())
    );
    for table in &snapshot.tables {
        table.reset_file_reads();
    }
    meter.reset_stats();
    let rows = session(&raw)
        .sql(empty)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(rows[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(0))
    );
    assert!(meter.stats().get_calls > 0);
    assert!(snapshot.tables.iter().any(|table| table.file_reads().0 > 0));
    writer.finish().unwrap();
}
