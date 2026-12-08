use super::*;
use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;

use super::tests::{collect, tuple};

const PROJECTION: &[usize] = &[PRIMARY_KEY_COLUMN, SEQUENCE_COLUMN, 0, 1, 2];

fn config(flush_gate: Option<Arc<Mutex<()>>>, tokenizations: Arc<AtomicU64>) -> EngineConfig {
    EngineConfig {
        bitmap_concurrency: Some(BitmapConcurrencyMode::SideFile),
        columnar_schema: Some(ColumnarSchema {
            columns: vec![ColumnType::Int64, ColumnType::DictBytes, ColumnType::Bytes],
            stripe_rows: 45,
            filter_column: Some(0),
        }),
        inverted_index: Some(InvertedIndexConfig::new(Arc::new(move |tuple, emit| {
            let _gate = flush_gate
                .as_ref()
                .filter(|_| thread::current().name() == Some("lsm-flush"))
                .map(|gate| gate.lock());
            tokenizations.fetch_add(1, Relaxed);
            let category_len = u32::from_le_bytes(tuple[8..12].try_into().unwrap()) as usize;
            for term in std::str::from_utf8(&tuple[12 + category_len..])
                .unwrap()
                .split_whitespace()
            {
                emit(term);
            }
        }))),
        max_imm_memtables: 2,
        memtable_bytes: 64 << 20,
        ..EngineConfig::default()
    }
}

type Row = (Vec<u8>, Option<Vec<u8>>);

fn put_group(db: &DB, rows: &[Row]) -> Vec<u64> {
    let writes = rows
        .iter()
        .map(|(key, value)| BatchWrite {
            key,
            value: value.as_deref(),
            filter_key: None,
            old_filter_key: None,
            previous: None,
        })
        .collect::<Vec<_>>();
    db.write_batch(&writes).unwrap()
}

fn term(term: &str) -> InvertedQuery {
    InvertedQuery::Term(term.into())
}

fn capture(
    db: &DB,
    query: Option<&InvertedQuery>,
    opts: ColumnarScanOptions<'_>,
) -> Vec<ColumnarScan> {
    match query {
        Some(query) => db.query_inverted_partitions(query, opts, 4),
        None => db.scan_columnar_partitions(opts, 4),
    }
    .unwrap()
}

fn rows(mut scans: Vec<ColumnarScan>) -> Vec<Vec<Vec<u8>>> {
    let mut rows = scans.iter_mut().flat_map(collect).collect::<Vec<_>>();
    rows.sort_unstable();
    rows
}

#[test]
fn indexed_batches_match_pax_for_nested_queries_filters_and_system_columns() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let calls = Arc::new(AtomicU64::new(0));
    let db = DB::open(dir.path(), config(Some(gate.clone()), calls.clone())).unwrap();
    let paused = gate.lock();
    for group in 0..2u8 {
        let input = (0..90u8)
            .map(|i| {
                let value = match i % 4 {
                    0 => b"red red blue".as_slice(),
                    1 => b"blue green",
                    2 => b"green",
                    _ => b"red",
                };
                let tag = if i % 3 == 0 {
                    b"target".as_slice()
                } else {
                    b"skip"
                };
                (
                    vec![group, i],
                    Some(tuple(i64::from(i) + i64::from(group) * 100, tag, value)),
                )
            })
            .collect::<Vec<_>>();
        put_group(&db, &input);
        if group == 0 {
            db.inner
                .rotate(&mut db.inner.write_lock.lock(), FlushReason::Explicit)
                .unwrap();
        }
    }
    {
        let state = db.inner.state.lock();
        assert_eq!(
            state.immutable[0].table.batches[0].zone,
            Zone::Bounds(0, 89)
        );
        assert_eq!(state.active.batches[0].zone, Zone::Bounds(100, 189));
    }
    let queries = [
        None,
        Some(term("red")),
        Some(InvertedQuery::All(vec!["blue".into(), "red".into()])),
        Some(InvertedQuery::Any(vec!["red".into(), "blue".into()])),
        Some(InvertedQuery::And(vec![
            InvertedQuery::Or(vec![term("red"), term("missing")]),
            term("blue"),
        ])),
        Some(InvertedQuery::Or(vec![
            InvertedQuery::And(vec![term("red"), term("blue")]),
            term("green"),
        ])),
        Some(InvertedQuery::And(vec![])),
        Some(InvertedQuery::Or(vec![])),
    ];
    let bounds = [
        (None, None),
        (Some(40), Some(120)),
        (Some(100), None),
        (Some(190), None),
        (Some(10), Some(5)),
    ];
    let equality: [&[(usize, &[u8])]; 3] =
        [&[], &[(1, b"target")], &[(PRIMARY_KEY_COLUMN, &[0, 12])]];
    let cases = queries
        .iter()
        .flat_map(|query| {
            bounds.into_iter().flat_map(move |filter_bounds| {
                equality.into_iter().map(move |eq_filters| {
                    (
                        query.as_ref(),
                        ColumnarScanOptions {
                            projected_columns: PROJECTION,
                            filter_bounds,
                            eq_filters,
                            fill_cache: false,
                        },
                    )
                })
            })
        })
        .collect::<Vec<_>>();
    let before = calls.load(Relaxed);
    let expected = cases
        .iter()
        .map(|(query, opts)| rows(capture(&db, *query, *opts)))
        .collect::<Vec<_>>();
    assert_eq!(
        calls.load(Relaxed),
        before,
        "indexed reads re-tokenized entries"
    );
    assert_eq!(expected[0].len(), 180);
    let pruned = capture(
        &db,
        Some(&term("red")),
        ColumnarScanOptions {
            filter_bounds: (Some(100), None),
            ..ColumnarScanOptions::default()
        },
    );
    assert_eq!(
        pruned
            .iter()
            .map(|scan| scan.stats().components_pruned)
            .sum::<u64>(),
        1
    );
    drop(paused);
    db.flush().unwrap();
    for ((query, opts), expected) in cases.into_iter().zip(expected) {
        assert_eq!(
            rows(capture(&db, query, opts)),
            expected,
            "{query:?} {opts:?}"
        );
    }
}

#[test]
fn superseding_marks_batch_and_staging_slots_without_changing_pinned_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let cfg = config(Some(gate.clone()), Arc::default());
    let db = DB::open(dir.path(), cfg.clone()).unwrap();
    let paused = gate.lock();
    let opts = ColumnarScanOptions {
        projected_columns: PROJECTION,
        ..Default::default()
    };
    let old = term("old");
    let initial = (0..130u8)
        .map(|i| (vec![i], Some(tuple(1, b"x", b"old"))))
        .collect::<Vec<_>>();
    put_group(&db, &initial);
    let active = db.inner.state.lock().active.batches[0].clone();
    let pinned_active = capture(&db, Some(&old), opts);
    let expected_active = rows(capture(&db, Some(&old), opts));
    let middle = tuple(9, b"new", b"middle");
    put_group(
        &db,
        &[
            (vec![0], Some(middle.clone())),
            (vec![64], None),
            (vec![1], Some(middle.clone())),
            (vec![1], None),
        ],
    );
    assert!(active.is_deleted(0) && active.is_deleted(1) && active.is_deleted(64));
    assert!(!active.is_deleted(65));
    assert_eq!(rows(pinned_active), expected_active);

    db.put(&[2], &middle).unwrap();
    let pinned_staging = capture(&db, None, opts);
    let expected_staging = rows(capture(&db, None, opts));
    db.inner
        .rotate(&mut db.inner.write_lock.lock(), FlushReason::Explicit)
        .unwrap();
    let pinned_frozen = capture(&db, Some(&old), opts);
    let expected_frozen = rows(capture(&db, Some(&old), opts));
    let (middle_batch, sealed_batch) = {
        let state = db.inner.state.lock();
        let batches = &state.immutable[0].table.batches;
        (batches[1].clone(), batches[2].clone())
    };

    let final_value = tuple(17, b"new", b"final");
    put_group(
        &db,
        &[
            (vec![0], Some(final_value.clone())),
            (vec![2], None),
            (vec![65], None),
        ],
    );
    db.put(&[66], &final_value).unwrap();
    db.delete(&[67]).unwrap();
    db.put(&[68], &middle).unwrap();
    put_group(&db, &[(vec![68], Some(final_value.clone()))]);
    assert!(middle_batch.is_deleted(0) && sealed_batch.is_deleted(0));
    assert!(active.is_deleted(65) && active.is_deleted(66) && active.is_deleted(67));
    assert_eq!(rows(pinned_staging), expected_staging);
    assert_eq!(rows(pinned_frozen), expected_frozen);
    assert_eq!(db.get(&[0]).unwrap(), Some(final_value.clone()));
    assert_eq!(db.get(&[2]).unwrap(), None);

    let mut model = initial
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key, value)))
        .collect::<BTreeMap<_, _>>();
    for key in [1, 2, 64, 65, 67] {
        model.remove(&vec![key]);
    }
    for key in [0, 66, 68] {
        model.insert(vec![key], final_value.clone());
    }
    let check = |db: &DB| {
        assert_eq!(
            db.scan(&[], &[255]).unwrap(),
            model.clone().into_iter().collect::<Vec<_>>()
        );
        let schema = db.inner.config.columnar_schema.as_ref().unwrap();
        let expected = model
            .iter()
            .map(|(key, value)| {
                let mut row = vec![key.clone()];
                schema
                    .split(value, |i, field| {
                        if i == 2 {
                            row.push(field.to_vec());
                        }
                    })
                    .unwrap();
                row
            })
            .collect::<Vec<_>>();
        let payload = ColumnarScanOptions {
            projected_columns: &[PRIMARY_KEY_COLUMN, 2],
            ..Default::default()
        };
        assert_eq!(rows(capture(db, None, payload)), expected);
        for text in ["old", "final", "middle"] {
            assert_eq!(
                rows(capture(db, Some(&term(text)), payload)),
                expected
                    .iter()
                    .filter(|row| row[1] == text.as_bytes())
                    .cloned()
                    .collect::<Vec<_>>()
            );
        }
    };
    check(&db);

    // Copy the exact durable files while the first WAL is still frozen and
    // the second is active, so replay must also supersede across WALs.
    let crash = tempfile::tempdir().unwrap();
    copy_recovery_files(dir.path(), crash.path());
    let recovery = DB::open(crash.path(), config(None, Arc::default())).unwrap();
    check(&recovery);
    recovery.close().unwrap();
    drop(paused);
    db.flush().unwrap();
    check(&db);
}

fn copy_recovery_files(source: &Path, destination: &Path) {
    for file in fs::read_dir(source).unwrap() {
        let file = file.unwrap();
        let name = file.file_name();
        if name == "MANIFEST" || file.path().extension().is_some_and(|ext| ext == "wal") {
            fs::copy(file.path(), destination.join(name)).unwrap();
        }
    }
}

#[test]
fn four_readers_see_complete_durable_batches_during_streaming_and_recovery() {
    const COMMITS: u32 = 100;
    const BATCH: u32 = 67;
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(None, Arc::default());
    let db = DB::open(dir.path(), cfg.clone()).unwrap();
    let start = Barrier::new(5);
    let ready = Barrier::new(5);
    let done = AtomicBool::new(false);
    let query = term("stream");
    let ops = ColumnarScanOptions {
        projected_columns: PROJECTION,
        ..Default::default()
    };
    let validate = |scans| {
        let rows = rows(scans);
        assert_eq!(rows.len() % BATCH as usize, 0);
        for (index, row) in rows.iter().enumerate() {
            let index = index as u32;
            assert_eq!(row[0], index.to_be_bytes());
            assert_eq!(row[1], u64::from(index + 1).to_le_bytes());
            assert_eq!(row[2], i64::from(index / BATCH).to_le_bytes());
            assert_eq!(row[3], b"stream");
            assert_eq!(row[4], b"stream data");
        }
        rows.len()
    };

    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                start.wait();
                let mut last = 0;
                // Capture at least one live batch per reader before the rest of
                // the stream can finish.
                while last == 0 {
                    last = validate(capture(&db, Some(&query), ops));
                    thread::yield_now();
                }
                ready.wait();
                while !done.load(Relaxed) {
                    let next = validate(capture(&db, Some(&query), ops));
                    assert!(next >= last);
                    last = next;
                }
                assert_eq!(
                    validate(capture(&db, Some(&query), ops)),
                    (COMMITS * BATCH) as usize
                );
            });
        }
        scope.spawn(|| {
            start.wait();
            for batch in 0..COMMITS {
                let input = (batch * BATCH..(batch + 1) * BATCH)
                    .map(|key| {
                        (
                            key.to_be_bytes().to_vec(),
                            Some(tuple(i64::from(batch), b"stream", b"stream data")),
                        )
                    })
                    .collect::<Vec<_>>();
                put_group(&db, &input);
                if batch == 0 {
                    ready.wait();
                }
            }
            done.store(true, Relaxed);
        });
    });
    assert_eq!(db.metrics().flushes, 0);

    let crash = tempfile::tempdir().unwrap();
    copy_recovery_files(dir.path(), crash.path());
    let path = wal::path(crash.path(), 1);
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&[0xff; 9])
        .unwrap();
    let recovered = DB::open(crash.path(), cfg).unwrap();
    assert_eq!(
        validate(capture(&recovered, Some(&query), ops)),
        (COMMITS * BATCH) as usize
    );
    assert_eq!(
        recovered.scan(&[], &[255]).unwrap(),
        db.scan(&[], &[255]).unwrap()
    );
}

#[test]
fn single_rows_seal_at_row_and_byte_limits() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(
        dir.path(),
        EngineConfig {
            sync_wal: false,
            ..config(None, Arc::default())
        },
    )
    .unwrap();
    for i in 0..STAGING_ROWS {
        db.put(&i.to_be_bytes(), &tuple(0, b"row", b"entry"))
            .unwrap();
    }
    {
        let state = db.inner.state.lock();
        assert_eq!(state.active.batches[0].entries.len(), STAGING_ROWS);
        assert!(state.active.staging.entries.is_empty());
    }
    let value = tuple(1, b"large", &vec![b'x'; STAGING_BYTES / 2]);
    db.put(b"a", &value).unwrap();
    db.put(b"b", &value).unwrap();
    {
        let state = db.inner.state.lock();
        assert_eq!(state.active.batches[1].entries.len(), 1);
        assert_eq!(state.active.staging.entries.len(), 1);
        assert!(state.active.staging.bytes <= STAGING_BYTES);
    }
    let oversized = tuple(2, b"large", &vec![b'x'; STAGING_BYTES]);
    db.put(b"oversized", &oversized).unwrap();
    {
        let state = db.inner.state.lock();
        assert!(state.active.staging.entries.is_empty());
        assert_eq!(state.active.batches[3].entries.len(), 1);
    }
    assert_eq!(db.get(b"oversized").unwrap(), Some(oversized));
}
