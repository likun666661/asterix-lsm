use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use lsm_cloud::{
    CloudProfile, CloudSnapshotPublisher, CloudSnapshotReader, MeteredBlobStore, S3BlobStore,
    S3Config,
};
use lsm_engine::schemaless::{
    BlobStore, CloudReadOptions, Document, JsonValue, NvmeCachePolicy, NvmeColumnCache,
    SnapshotMode, SnapshotStore, Table, TableOptions, TableWriter, extract_meta_bundle,
};
use lsm_engine::{BlockCache, Result};

#[test]
#[ignore = "requires a running RustFS S3 endpoint and bucket"]
fn rustfs_s3_multipart_ranges_meta_nvme_and_manifest_refresh() -> Result<()> {
    let store = Arc::new(S3BlobStore::new(&S3Config::from_env())?);
    let meter = Arc::new(MeteredBlobStore::new(store.clone(), CloudProfile::LocalS3));
    let dir = tempfile::tempdir()?;
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix = format!("stage7-live-test-{}-{nonce}", std::process::id());
    let multipart_key = format!("{prefix}/multipart");
    let part = 8 << 20;
    let payload: Vec<u8> = (0..part + 257).map(|index| (index % 251) as u8).collect();
    let multipart = dir.path().join("multipart");
    std::fs::write(&multipart, &payload)?;
    meter.put_file(&multipart_key, &multipart)?;
    assert_eq!(meter.stats().put_calls, 4);
    assert_eq!(meter.head_len(&multipart_key)?, payload.len() as u64);
    std::thread::scope(|scope| {
        for end in [part, part + 32, part + 64, part + 96] {
            let meter = &meter;
            let key = &multipart_key;
            let payload = &payload;
            scope.spawn(move || {
                let start = end - 128;
                assert_eq!(
                    meter.get_range(key, start as u64, 160).unwrap(),
                    payload[start..end + 32]
                );
            });
        }
    });
    assert_eq!(meter.stats().get_calls, 4);
    store.delete(&multipart_key)?;
    assert!(!store.exists(&multipart_key)?);

    let base = dir.path().join("base.amax");
    let mut writer = TableWriter::create(&base, 32)?;
    let first = JsonValue::parse(r#"{"kind":"base"}"#)?;
    writer.append(&[Document {
        key: b"id".to_vec(),
        seq: 1,
        value: Some(first.clone()),
    }])?;
    writer.finish()?;
    let key = format!("{prefix}/standalone.amax");
    let meta = format!("{key}.meta");
    store.put_file(&key, &base)?;
    store.put(&meta, &extract_meta_bundle(&base)?)?;
    let nvme = Arc::new(NvmeColumnCache::new(
        meter.clone(),
        dir.path().join("nvme"),
        1 << 20,
        NvmeCachePolicy::All,
    )?);
    meter.reset_stats();
    let table = Table::open_blob(
        nvme.clone(),
        &key,
        None,
        CloudReadOptions {
            load_inverted: false,
            load_leaf_filters: false,
            ..CloudReadOptions::default()
        },
    )?;
    assert_eq!(table.file_reads().0, 1);
    assert_eq!(meter.stats().get_calls, 1);
    assert_eq!(meter.stats().head_calls, 0);
    assert_eq!(table.get_document(b"id")?, Some(first));
    let before = meter.stats();
    assert!(table.get_document(b"id")?.is_some());
    assert_eq!(meter.stats(), before);
    assert!(nvme.stats().nvme_hits > 0);

    let mut publisher = CloudSnapshotPublisher::new(store.clone(), &prefix);
    let writer_dir = dir.path().join("writer");
    std::fs::create_dir(&writer_dir)?;
    let mut writer = SnapshotStore::open_with_mode(
        writer_dir,
        Arc::new(Table::open(&base, None)?),
        Arc::new(BlockCache::new(1 << 20, 2)),
        TableOptions::default(),
        1,
        None,
        SnapshotMode::Mow,
    )?;
    let initial = publisher.publish(&base, &writer)?;
    let reader = CloudSnapshotReader::new(
        meter,
        &prefix,
        1 << 20,
        dir.path().join("reader"),
        1 << 20,
        NvmeCachePolicy::All,
        CloudReadOptions::default(),
    )?;
    assert_eq!(reader.refresh()?, initial);
    let latest = JsonValue::parse(r#"{"kind":"updated"}"#)?;
    writer.commit(vec![Document {
        key: b"id".to_vec(),
        seq: 2,
        value: Some(latest.clone()),
    }])?;
    let published = publisher.publish(&base, &writer)?;
    assert_eq!(published.generation, 1);
    assert_eq!(reader.refresh()?, published);
    assert_eq!(
        reader
            .live()
            .snapshot()
            .with_stack(|stack| stack.get_document(b"id"))?,
        Some(latest)
    );

    for key in [&published.base_key].into_iter().chain(&published.run_keys) {
        store.delete(key)?;
        store.delete(&format!("{key}.meta"))?;
    }
    store.delete(initial.mow_bmap_key.as_deref().unwrap())?;
    store.delete(published.mow_bmap_key.as_deref().unwrap())?;
    store.delete(&format!("{prefix}/manifest.json"))?;
    store.delete(&key)?;
    store.delete(&meta)?;
    Ok(())
}
