use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use lsm_engine::DictLayout;
use lsm_jsonbench::{BlueskyDataset, BlueskyRow, tokenize_post};
use lsm_tantivy_bench::{
    BlueskyTokenizer, QUERIES, Reference, TantivyIndex, inverted_config, lsm_aggregate,
    lsm_reference, sql_aggregate, sql_context, sql_reference,
};
use serde_json::json;
use tantivy::tokenizer::{TokenStream, Tokenizer};

#[test]
fn tantivy_tokenizer_matches_asterix_lsm_verbatim() {
    let boundary = format!("a Z 0 BB {} {} CC", "X".repeat(64), "Y".repeat(65));
    let cases = [
        json!({"commit": {"record": {"text": "x A.B 4-2 1024 HeLLo_world caféé鳥=AZ-01"}}}).to_string(),
        json!({"commit": {"record": {"text": boundary}}}).to_string(),
        json!({"commit": {"record": {"text": "aaaaah.  LIght shines in a corner of WTF...."}}}).to_string(),
        json!({"commit": {"record": {"text": "okay i take mine back because I hadn’t heard this one yet^^"}}}).to_string(),
        r#"{"commit":{"record":{"text":"AB\u0043\u00E912\nZZ\uD83D\uDC26end"}}}"#.to_owned(),
        r#"{"text":"outside","commit":{"record":{"text":12}}}"#.to_owned(),
        String::new(),
    ];
    let mut tokenizer = BlueskyTokenizer::default();
    for raw in cases {
        let mut expected = Vec::new();
        tokenize_post(&raw, &mut |term| expected.push(term.to_owned()));
        let mut stream = tokenizer.token_stream(&raw);
        let mut actual = Vec::new();
        while let Some(token) = stream.next() {
            assert_eq!(token.position, actual.len());
            actual.push(token.text.clone());
        }
        assert_eq!(actual, expected, "{raw}");
    }
}

#[tokio::test]
async fn tantivy_and_asterix_lsm_match_exact_results_after_updates_and_deletes() -> Result<()> {
    let root = tempfile::tempdir()?;
    let cutoff = QUERIES[5].min_time.unwrap();
    let old = cutoff - 1;
    let creates = [
        post("one", "create", old, "EDIT 00056 000"),
        post("two", "create", cutoff, "EDIT 100"),
        post("three", "create", old, "EDIT 100"),
        post("four", "create", cutoff, "EDIT 100 000"),
        post("five", "create", old, "old text"),
        post("six", "create", cutoff, "000"),
    ];
    let updates = [
        post("three", "update", cutoff, "100 000 café 🐦"),
        post("five", "update", cutoff, "00056 100"),
        post("six", "update", old, "000"),
    ];
    let deletes = [post("four", "delete", cutoff + 1, "")];
    let batches = [creates.as_slice(), &updates, &deletes];
    let live = [
        &creates[0],
        &creates[1],
        &updates[0],
        &updates[1],
        &updates[2],
    ];
    let references = Reference::from_rows(live);
    assert_eq!(
        references
            .iter()
            .map(|row| row.keys.len())
            .collect::<Vec<_>>(),
        [0, 2, 3, 2, 1, 3]
    );
    let index = TantivyIndex::create(&root.path().join("tantivy"))?;
    let mut writer = index.writer()?;
    for batch in batches {
        for row in batch {
            index.apply(&writer, row, false)?;
        }
        writer.commit()?;
    }
    writer.wait_merging_threads()?;
    let model: HashMap<_, _> = live
        .iter()
        .map(|row| (row.pk.as_str(), (row.time_us, row.raw_json.as_str())))
        .collect();
    let verify_tantivy = |segments| -> Result<()> {
        index.verify_live(&model)?;
        let searcher = index.reader()?.searcher();
        assert_eq!(searcher.segment_readers().len(), segments);
        for (query, expected) in QUERIES.into_iter().zip(&references) {
            let query = index.query(query);
            expected.verify(&index.reference(&searcher, query.as_ref())?)?;
            for payload in [false, true] {
                index
                    .aggregate(&searcher, query.as_ref(), payload)?
                    .verify(expected, payload)?;
            }
        }
        Ok(())
    };
    verify_tantivy(2)?;
    index.force_merge()?;
    verify_tantivy(1)?;

    for layout in [DictLayout::BlockFst, DictLayout::DirectFst] {
        let mut dataset = BlueskyDataset::open_with_inverted(
            root.path().join(format!("{layout:?}")),
            true,
            Some(inverted_config(layout)),
        )?;
        for batch in batches {
            dataset.apply_batch(batch)?;
            dataset.checkpoint()?;
        }
        let dataset = Arc::new(dataset);
        let context = sql_context(Arc::clone(&dataset))?;
        for (query, expected) in QUERIES.into_iter().zip(&references) {
            expected.verify(&lsm_reference(&dataset, query)?)?;
            expected.verify(&sql_reference(&context, query).await?)?;
            for (payload, projection) in [
                (false, "COUNT(*)"),
                (true, "COUNT(*), AVG(LENGTH(raw_json))"),
            ] {
                lsm_aggregate(&dataset, query, payload)?.verify(expected, payload)?;
                let (sql, _) = sql_aggregate(&context, &query.sql(projection)).await?;
                sql.verify(expected, payload)?;
            }
        }
        drop(context);
        Arc::try_unwrap(dataset)
            .unwrap_or_else(|_| panic!("SQL retained dataset"))
            .close()?;
    }
    Ok(())
}

fn post(pk: &str, operation: &str, time_us: i64, text: &str) -> BlueskyRow {
    BlueskyRow {
        pk: format!("did:test/{pk}"),
        did: "did:test".into(),
        collection: "app.bsky.feed.post".into(),
        kind: "commit".into(),
        operation: operation.into(),
        time_us,
        raw_json: json!({"commit":{"record":{"text":text}}}).to_string(),
    }
}
