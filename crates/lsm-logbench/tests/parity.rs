use std::fs;
use std::sync::Arc;

use anyhow::{Result, ensure};
use lsm_engine::DictLayout;
use lsm_logbench::corpus::{Dataset, Fields, Row};
use lsm_logbench::search::{LogIndex, LogTokenizer};
use lsm_logbench::workload::{Answer, Mode, queries};
use lsm_logbench::{lsm, sql, tokenize};
use tantivy::tokenizer::{TokenStream, Tokenizer};

#[test]
fn archive_schema_and_token_boundaries() -> Result<()> {
    let bgl = Dataset::Bgl.parse(
        b"\t-\x0b1117838570   2005.06.03 node-name 2005-06-03 node RAS KERNEL INFO\tError \xe9  retry  ",
    )?;
    assert_eq!(
        bgl,
        Row {
            ts: 1_117_838_570,
            fields: Fields::Bgl {
                level: "INFO".into(),
                component: "KERNEL".into(),
            },
            address: "node-name".into(),
            text: "Error é  retry  ".into(),
        }
    );
    let empty = Dataset::Bgl.parse(b"- 1117838570 date node clock node RAS APP INFO  ")?;
    assert!(empty.text.is_empty());
    assert!(Dataset::Bgl.parse(b"- 1117838570 date").is_err());
    let http = Dataset::HttpLogs.parse(
        br#"{"@timestamp":893964617,"clientip":"10.0.0.1","request":"GET /photo\u00e9.HTML","status":404,"size":2147483648}"#,
    )?;
    assert_eq!(
        http,
        Row {
            ts: 893_964_617,
            fields: Fields::Http {
                status: 404,
                size: 2_147_483_648,
            },
            address: "10.0.0.1".into(),
            text: "GET /photoé.HTML".into(),
        }
    );

    let long = "Y".repeat(64);
    let oversized = "Z".repeat(65);
    let stress = format!("a ÄÉERrorİ 9bKERROR x z9 {long}/{oversized} ERRORS");
    for (input, expected) in [
        (bgl.text.as_str(), vec!["error", "retry"]),
        (http.text.as_str(), vec!["get", "photo", "html"]),
        (empty.text.as_str(), vec![]),
        (
            stress.as_str(),
            vec![
                "error",
                "9b",
                "error",
                "z9",
                &long.to_ascii_lowercase(),
                "errors",
            ],
        ),
    ] {
        let mut lsm_tokens = Vec::new();
        tokenize(input.as_bytes(), &mut |token| {
            lsm_tokens.push(token.to_owned())
        });
        let mut analyzer = LogTokenizer::default();
        let mut stream = analyzer.token_stream(input);
        let mut tantivy_tokens = Vec::new();
        while stream.advance() {
            let token = stream.token();
            assert_eq!(
                &token.text,
                &input[token.offset_from..token.offset_to].to_ascii_lowercase()
            );
            tantivy_tokens.push(token.text.clone());
        }
        assert_eq!(lsm_tokens, expected);
        assert_eq!(tantivy_tokens, expected);
    }
    Ok(())
}

fn fixture(dataset: Dataset) -> Result<Vec<(usize, Row)>> {
    let mut rows = Vec::new();
    match dataset {
        Dataset::Bgl => {
            for (ts, severity, message) in [
                (1_135_785_604, "INFO", "0x0639e2e0 0x0b8580c0 errors"),
                (1_135_785_604, "FATAL", "symbol bit machine"),
                (1_135_785_605, "FATAL", "éÉ ERROR machine errors"),
                (1_135_785_605, "INFO", "0x0639e2e0 symbols bits ERRORS"),
                (1_135_785_606, "ERROR", "ERROR symbol bit"),
                (1_135_785_606, "INFO", ""),
                (1_135_785_607, "FATAL", "machine0 error9"),
            ] {
                let line = format!("- {ts} date node clock node RAS KERNEL {severity} {message}");
                rows.push(dataset.parse(line.as_bytes())?);
            }
        }
        Dataset::HttpLogs => {
            for (ts, status, size, request) in [
                (894_221_994, 200, 2_147_483_648i64, "GET /HTML/concacaf"),
                (894_221_994, 404, 12, "GET /images/saphoto3"),
                (894_221_995, 404, 29, "GET /images/élan.HTML"),
                (894_221_995, 200, 2_147_483_649, "GET /html5/concacaf"),
                (894_221_996, 206, 41, "GET /saphoto3.html"),
                (894_221_996, 304, 0, "GET /image"),
                (894_221_997, 404, 3, "GET /imagesx"),
            ] {
                let json = serde_json::json!({
                    "@timestamp": ts, "clientip": "10.0.2.1",
                    "status": status, "size": size, "request": request,
                });
                rows.push(dataset.parse(serde_json::to_string(&json)?.as_bytes())?);
            }
        }
    }
    Ok(rows.into_iter().enumerate().collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn exact_query_parity_after_durable_streaming() -> Result<()> {
    let root = tempfile::tempdir()?;
    for dataset in Dataset::ALL {
        let path = root.path().join(dataset.name());
        fs::create_dir(&path)?;
        let rows = fixture(dataset)?;
        let (bulk, stream) = rows.split_at(4);
        let copies = [
            ("block", DictLayout::BlockFst),
            ("direct", DictLayout::DirectFst),
        ];
        for (label, layout) in copies {
            let dest = path.join(label);
            let db = lsm::open(&dest, dataset, layout, false)?;
            for (id, row) in bulk {
                lsm::append_one(&db, *id, row)?;
            }
            lsm::settle(db)?;
            let db = lsm::open(&dest, dataset, layout, true)?;
            assert_eq!(lsm::count(&db)?, bulk.len() as u64);
            for batch in stream.chunks(2) {
                lsm::append(&db, batch)?;
            }
            lsm::settle(db)?;
        }

        let multi = LogIndex::create(&path.join("multi"), dataset)?;
        let mut writer = multi.writer()?;
        for (_, row) in bulk {
            multi.append(&writer, row)?;
        }
        writer.commit()?;
        assert_eq!(multi.reader()?.searcher().num_docs(), bulk.len() as u64);
        for batch in stream.chunks(2) {
            for (_, row) in batch {
                multi.append(&writer, row)?;
            }
            writer.commit()?;
        }
        writer.wait_merging_threads()?;
        let multi_reader = multi.reader()?;
        ensure!(
            multi_reader.searcher().segment_readers().len() > 1,
            "fixture did not create multiple segments"
        );

        let single = LogIndex::create(&path.join("single"), dataset)?;
        let mut writer = single.writer()?;
        for batch in [bulk, stream] {
            for (_, row) in batch {
                single.append(&writer, row)?;
            }
            writer.commit()?;
        }
        writer.wait_merging_threads()?;
        single.force_merge()?;
        let single_reader = single.reader()?;
        assert_eq!(single_reader.searcher().segment_readers().len(), 1);

        let expected_counts: &[u64] = match dataset {
            Dataset::Bgl => &[2, 1, 3, 2, 2, 2, 5],
            Dataset::HttpLogs => &[2, 2, 3, 2, 2, 7],
        };
        for (label, layout) in copies {
            let db = Arc::new(lsm::open(&path.join(label), dataset, layout, true)?);
            assert_eq!(lsm::count(&db)?, rows.len() as u64);
            let context = sql::context(Arc::clone(&db), dataset)?;
            for (&query, &expected_count) in queries(dataset).iter().zip(expected_counts) {
                let mut model = Answer::default();
                for (_, row) in &rows {
                    let mut terms = Vec::new();
                    tokenize(row.text.as_bytes(), &mut |term| terms.push(term.to_owned()));
                    let terms = terms.iter().map(String::as_str).collect::<Vec<_>>();
                    query.reference(row, &terms, &mut model);
                }
                assert_eq!(model.total.rows, expected_count, "{}", query.id);
                for &mode in query.modes() {
                    let plan = context
                        .sql(&query.sql(dataset, mode))
                        .await?
                        .create_physical_plan()
                        .await?;
                    let plan = datafusion::physical_plan::displayable(plan.as_ref())
                        .indent(false)
                        .to_string();
                    if query.terms.is_empty() {
                        assert!(plan.contains("LogColumnarScan"), "{plan}");
                    } else {
                        assert!(plan.contains("LogInvertedScan"), "{plan}");
                        for term in query.terms {
                            assert!(plan.contains(&format!("{term:?}")), "{plan}");
                        }
                        if mode == Mode::Count && query.status.is_none() {
                            assert!(plan.contains("LogInvertedScan projection=[]"), "{plan}");
                        }
                    }
                    if let Some(min) = query.min_ts {
                        assert!(plan.contains(&format!("min_ts: Some({min})")), "{plan}");
                    }
                    let mut expected = model.clone();
                    if mode == Mode::Count {
                        expected.total.sum = 0;
                    }
                    assert_eq!(
                        lsm::aggregate(&db, dataset, query, mode)?,
                        expected,
                        "direct {}",
                        query.id
                    );
                    assert_eq!(
                        sql::aggregate(&context, dataset, query, mode).await?,
                        expected,
                        "SQL {}",
                        query.id
                    );
                    assert_eq!(
                        multi.aggregate(&multi_reader, query, mode)?,
                        expected,
                        "MultiSeg {}",
                        query.id
                    );
                    assert_eq!(
                        single.aggregate(&single_reader, query, mode)?,
                        expected,
                        "1Seg {}",
                        query.id
                    );
                }
            }
            drop(context);
            Arc::try_unwrap(db)
                .ok()
                .expect("SQL retained database")
                .close()?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_queries_match_source_answers() -> Result<()> {
    use datafusion::physical_plan::ExecutionPlanProperties;

    let root = tempfile::tempdir()?;
    for (dataset, ids) in [
        (Dataset::Bgl, &["BGL3", "BGL4", "BGL6"][..]),
        (Dataset::HttpLogs, &["HTTP6"][..]),
    ] {
        let rows = fixture(dataset)?;
        let db = Arc::new(lsm::open(
            &root.path().join(dataset.name()),
            dataset,
            DictLayout::DirectFst,
            true,
        )?);
        let index = LogIndex::create(
            &root.path().join(format!("{}-search", dataset.name())),
            dataset,
        )?;
        let mut writer = index.writer()?;
        for batch in rows.chunks(2) {
            lsm::append(&db, batch)?;
            db.flush()?;
            for (_, row) in batch {
                index.append(&writer, row)?;
            }
            writer.commit()?;
        }
        writer.wait_merging_threads()?;
        let mut index = index;
        for threads in [1, 2, 4, 8] {
            let context = sql::context_with_partitions(Arc::clone(&db), dataset, threads)?;
            let provider = context.table_provider(dataset.name()).await?;
            let leaf = provider.scan(&context.state(), None, &[], None).await?;
            assert_eq!(leaf.output_partitioning().partition_count(), threads);
            index.set_search_threads(threads)?;
            let reader = index.reader()?;
            assert!(reader.searcher().segment_readers().len() > 1);
            for query in queries(dataset)
                .iter()
                .copied()
                .filter(|query| ids.contains(&query.id))
            {
                let mode = if query.group {
                    Mode::Group
                } else {
                    Mode::Aggregate
                };
                let mut expected = Answer::default();
                for (_, row) in &rows {
                    let terms = query
                        .terms
                        .iter()
                        .copied()
                        .filter(|term| lsm_logbench::workload::has_token(&row.text, term))
                        .collect::<Vec<_>>();
                    query.reference(row, &terms, &mut expected);
                }
                assert_eq!(
                    lsm::aggregate_parallel(&db, dataset, query, mode, threads)?,
                    expected
                );
                assert_eq!(
                    sql::aggregate(&context, dataset, query, mode).await?,
                    expected
                );
                assert_eq!(index.aggregate(&reader, query, mode)?, expected);
            }
        }
    }
    Ok(())
}

#[test]
fn concurrent_readers_observe_atomic_durable_batches() -> Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Barrier, mpsc};
    use std::thread;
    use std::time::Duration;

    const READERS: usize = 4;
    const BATCH: usize = 25;
    const COMMITS: usize = 8;
    let dataset = Dataset::Bgl;
    let root = tempfile::tempdir()?;
    let db = lsm::open(
        &root.path().join("lsm"),
        dataset,
        DictLayout::BlockFst,
        true,
    )?;
    let index = LogIndex::create_with_row_ids(&root.path().join("search"), dataset)?;
    let mut writer = index.writer()?;
    let rows = fixture(dataset)?;
    lsm::append(&db, &rows)?;
    db.flush()?;
    for (id, row) in &rows {
        index.append_at(&writer, *id, row)?;
    }
    writer.commit()?;

    let reader = index.reader()?;
    let queries = ["BGL6", "BGL3"].map(|id| *queries(dataset).iter().find(|q| q.id == id).unwrap());
    let initial =
        queries.map(|query| lsm::aggregate(&db, dataset, query, Mode::Aggregate).unwrap());
    for (query, expected) in queries.into_iter().zip(&initial) {
        assert_eq!(&index.aggregate(&reader, query, Mode::Aggregate)?, expected);
    }

    let text = "é error and ERRORS";
    let payload_len = text.chars().count() as i64;
    let barrier = Barrier::new(READERS + 1);
    let finished = AtomicBool::new(false);
    let (visible, observed) = mpsc::channel();
    thread::scope(|scope| -> Result<()> {
        let clients = (0..READERS)
            .map(|_| {
                let (db, index, reader) = (&db, &index, &reader);
                let (initial, barrier, finished) = (&initial, &barrier, &finished);
                let visible = visible.clone();
                scope.spawn(move || -> Result<()> {
                    barrier.wait();
                    let mut previous = [[0; 2]; 2];
                    let mut reported = false;
                    loop {
                        let done = finished.load(Ordering::Acquire);
                        for (q, query) in queries.into_iter().enumerate() {
                            let answers = [
                                lsm::aggregate(db, dataset, query, Mode::Aggregate)?,
                                index.aggregate(reader, query, Mode::Aggregate)?,
                            ];
                            for (engine, answer) in answers.into_iter().enumerate() {
                                let delta = answer
                                    .total
                                    .rows
                                    .checked_sub(initial[q].total.rows)
                                    .unwrap();
                                assert!(delta.is_multiple_of(BATCH as u64), "partial batch");
                                assert!(delta >= previous[q][engine], "snapshot regressed");
                                assert_eq!(
                                    answer.total.sum,
                                    initial[q].total.sum + delta as i64 * payload_len
                                );
                                previous[q][engine] = delta;
                            }
                        }
                        if !reported && previous.iter().flatten().all(|&rows| rows >= BATCH as u64)
                        {
                            visible.send(())?;
                            reported = true;
                        }
                        if done {
                            assert!(reported);
                            assert_eq!(previous, [[(BATCH * COMMITS) as u64; 2]; 2]);
                            return Ok(());
                        }
                    }
                })
            })
            .collect::<Vec<_>>();
        drop(visible);
        barrier.wait();
        let append = (|| -> Result<()> {
            for batch in 0..COMMITS {
                let records = (0..BATCH)
                    .map(|offset| {
                        let id = rows.len() + batch * BATCH + offset;
                        (
                            id,
                            Row {
                                ts: 1_136_390_405 + id as i64,
                                fields: Fields::Bgl {
                                    level: "ERROR".into(),
                                    component: "KERNEL".into(),
                                },
                                address: "node".into(),
                                text: text.into(),
                            },
                        )
                    })
                    .collect::<Vec<_>>();
                lsm::append(&db, &records)?;
                for (id, row) in &records {
                    index.append_at(&writer, *id, row)?;
                }
                writer.commit()?;
                reader.reload()?;
                if batch == 0 {
                    for _ in 0..READERS {
                        observed.recv_timeout(Duration::from_secs(10))?;
                    }
                } else if batch == COMMITS / 2 {
                    db.flush()?;
                }
            }
            Ok(())
        })();
        finished.store(true, Ordering::Release);
        append?;
        for client in clients {
            client.join().expect("reader panicked")?;
        }
        Ok(())
    })?;
    writer.wait_merging_threads()?;
    drop(db);
    let reopened = lsm::open(
        &root.path().join("lsm"),
        dataset,
        DictLayout::BlockFst,
        true,
    )?;
    let total = (rows.len() + BATCH * COMMITS) as u64;
    assert_eq!(lsm::count(&reopened)?, total);
    assert_eq!(index.reader()?.searcher().num_docs(), total);
    Ok(())
}
