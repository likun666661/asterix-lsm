use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use lsm_engine::{
    BitmapConcurrencyMode, ColumnType, ColumnarSchema, DB, DictLayout, EngineConfig,
    InvertedIndexConfig, InvertedQuery, PRIMARY_KEY_COLUMN,
};

fn config(pax: bool) -> EngineConfig {
    let mut index = InvertedIndexConfig::new(Arc::new(move |value, emit| {
        let text = std::str::from_utf8(if pax { &value[8..] } else { value }).unwrap();
        for token in text.split_ascii_whitespace() {
            emit(token);
        }
    }));
    index.roaring_threshold = 7;
    index.layout = if pax {
        DictLayout::BlockFst
    } else {
        DictLayout::DirectFst
    };
    EngineConfig {
        bitmap_concurrency: Some(BitmapConcurrencyMode::SideFile),
        columnar_schema: pax.then(|| ColumnarSchema {
            columns: vec![ColumnType::Int64, ColumnType::Bytes],
            filter_column: Some(0),
            stripe_rows: 19,
        }),
        inverted_index: Some(index),
        memtable_bytes: 4 << 10,
        sync_wal: false,
        ..EngineConfig::default()
    }
}

fn put(db: &DB, key: &[u8], time: i64, text: &str, pax: bool) {
    let mut value = Vec::new();
    if pax {
        value.extend_from_slice(&time.to_le_bytes());
    }
    value.extend_from_slice(text.as_bytes());
    db.put_with_filter(key, &value, Some(time)).unwrap();
}

fn check(
    db: &DB,
    model: &BTreeMap<Vec<u8>, (i64, String)>,
    query: &InvertedQuery,
    bounds: (Option<i64>, Option<i64>),
    pax: bool,
) {
    let text_column = usize::from(pax);
    let projection = [PRIMARY_KEY_COLUMN, text_column];
    let mut scan = db.query_inverted(query, bounds, &projection).unwrap();
    let mut actual = BTreeMap::new();
    for batch in &mut scan {
        let batch = batch.unwrap();
        for pos in batch.selection {
            let key = batch.columns[0].value(pos as usize);
            let value = batch.columns[1].value(pos as usize);
            assert!(actual.insert(key.to_vec(), value.to_vec()).is_none());
        }
    }
    let expected = model
        .iter()
        .filter(|(_, (time, text))| {
            bounds.0.is_none_or(|lo| *time >= lo)
                && bounds.1.is_none_or(|hi| *time <= hi)
                && query.matches(|visit| text.split_ascii_whitespace().for_each(visit))
        })
        .map(|(key, (_, text))| (key.clone(), text.as_bytes().to_vec()))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(actual, expected, "{query:?} {bounds:?}");
    let actual_scan = db
        .scan(b"", b"\xff\xff")
        .unwrap()
        .into_iter()
        .map(|(key, value)| {
            let value = if pax { &value[8..] } else { &value[..] };
            (key, value.to_vec())
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        actual_scan,
        model
            .iter()
            .map(|(key, (_, value))| (key.clone(), value.as_bytes().to_vec()))
            .collect()
    );
}

#[test]
fn inverted_index_live_matches_reference_under_updates_deletes_and_compaction() {
    let queries = [
        InvertedQuery::Term("alpha".into()),
        InvertedQuery::All(vec!["alpha".into(), "beta".into()]),
        InvertedQuery::Any(vec!["beta".into(), "gamma".into()]),
        InvertedQuery::Term("gamma".into()),
    ];
    for pax in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = config(pax);
        cfg.compaction.l0_compaction_trigger = 2;
        cfg.compaction.target_sstable_size = 8 << 10;
        let mut db = DB::open(root.path(), cfg.clone()).unwrap();
        let mut model = BTreeMap::new();
        let mut seed = 912_347u64;
        for step in 0..420 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let key = (((seed >> 21) % 100) as u16).to_be_bytes().to_vec();
            let time = (seed >> 32) as i64 % 100;
            match seed >> 60 {
                0..=3 => {
                    db.delete(&key).unwrap();
                    model.remove(&key);
                }
                kind => {
                    let text =
                        ["alpha", "alpha beta", "gamma", "gamma beta", "noise"][kind as usize % 5];
                    put(&db, &key, time, text, pax);
                    model.insert(key, (time, text.to_owned()));
                }
            }
            if step % 17 == 0 {
                for (i, query) in queries.iter().enumerate() {
                    let bounds = if i == 3 {
                        (Some(22), Some(79))
                    } else {
                        (None, None)
                    };
                    check(&db, &model, query, bounds, pax);
                }
            }
            if step % 23 == 0 {
                db.flush().unwrap();
            }
            if step % 99 == 0 {
                db.wait_for_compaction().unwrap();
            }
            if step == 237 {
                // Drop retains active WAL writes. The reopened index must
                // see the same pending rows alongside durable SSTables.
                drop(db);
                fs::write(root.path().join("999999.inv"), b"orphan").unwrap();
                db = DB::open(root.path(), cfg.clone()).unwrap();
                assert!(!root.path().join("999999.inv").exists());
                check(&db, &model, &queries[0], (None, None), pax);
            }
        }
        db.flush().unwrap();
        db.wait_for_compaction().unwrap();
        db.close().unwrap();
        let db = DB::open(root.path(), cfg).unwrap();
        for query in &queries {
            check(&db, &model, query, (None, None), pax);
        }
    }

    let root = tempfile::tempdir().unwrap();
    let mut cfg = config(true);
    cfg.memtable_bytes = 2 << 20;
    cfg.bg_io_bandwidth_mb_per_sec = Some(0.5);
    cfg.compaction.l0_compaction_trigger = 2;
    let db = DB::open(root.path(), cfg.clone()).unwrap();
    put(&db, b"key", 0, "old alpha", true);
    db.flush().unwrap();
    let old = InvertedQuery::Term("old".to_owned());
    let pinned = db.query_inverted(&old, (None, None), &[]).unwrap();
    let payload = format!("bulk {}", "z".repeat(900));
    for key in 0..400u32 {
        put(&db, &key.to_be_bytes(), 0, &payload, true);
    }
    db.flush().unwrap();
    let start = Instant::now();
    while db.metrics().active_compactions == 0 {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "compaction never started"
        );
        thread::yield_now();
    }
    db.delete(b"key").unwrap();
    put(&db, b"key", 101, "new gamma", true);
    let mut replaced = db.query_inverted(&old, (None, None), &[]).unwrap();
    assert!(replaced.next().is_none());
    assert_eq!(replaced.inverted_stats().unwrap().bitmap_rows_filtered, 1);
    assert_eq!(replaced.stats().primary_block_reads, 0);
    db.wait_for_compaction().unwrap();
    assert_eq!(db.bitmap_stats().side_mutations, 1);
    assert_eq!(db.bitmap_stats().side_transfers, 1);
    assert_eq!(pinned.map(|b| b.unwrap().selection.len()).sum::<usize>(), 1);
    db.close().unwrap();
    let db = DB::open(root.path(), cfg).unwrap();
    assert!(
        db.query_inverted(&old, (None, None), &[])
            .unwrap()
            .next()
            .is_none()
    );
    let mut scan = db
        .query_inverted(&InvertedQuery::Term("new".into()), (Some(100), None), &[])
        .unwrap();
    assert_eq!(
        (&mut scan)
            .map(|b| b.unwrap().selection.len())
            .sum::<usize>(),
        1
    );
    assert_eq!(scan.stats().column_bytes_read[1], 0);
}

#[test]
fn legacy_pax_fallback_and_durable_backfill_preserve_ordinals() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(true);
    let mut legacy = cfg.clone();
    legacy.inverted_index = None;
    let db = DB::open(root.path(), legacy).unwrap();
    put(&db, b"a", 1, "original", true);
    put(&db, b"b", 2, "original", true);
    db.flush().unwrap();
    db.delete(b"a").unwrap();
    db.close().unwrap();
    let mut db = DB::open(root.path(), cfg.clone()).unwrap();
    let original = InvertedQuery::Term("original".into());
    let mut before = db
        .query_inverted(&original, (None, None), &[PRIMARY_KEY_COLUMN])
        .unwrap();
    let batch = before.next().unwrap().unwrap();
    assert_eq!(batch.columns[0].value(batch.selection[0] as usize), b"b");
    drop(before);
    assert_eq!(db.backfill_inverted_indexes().unwrap().len(), 2);
    assert!(db.backfill_inverted_indexes().unwrap().is_empty());
    db.close().unwrap();
    let db = DB::open(root.path(), cfg).unwrap();
    let mut after = db.query_inverted(&original, (None, None), &[]).unwrap();
    assert_eq!(
        (&mut after)
            .map(|b| b.unwrap().selection.len())
            .sum::<usize>(),
        1
    );
    assert_eq!(after.stats().primary_block_reads, 0);
    assert_eq!(after.inverted_stats().unwrap().inline_hits, 1);
}
