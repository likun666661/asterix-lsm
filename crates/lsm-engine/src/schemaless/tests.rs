use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use proptest::prelude::*;

use super::*;
use crate::BlockCache;

fn json(text: &str) -> JsonValue {
    JsonValue::parse(text).unwrap()
}

fn document(key: u32, seq: u64, text: Option<&str>) -> Document {
    Document {
        key: key.to_be_bytes().to_vec(),
        seq,
        value: text.map(json),
    }
}

fn field(name: &str) -> PathStep {
    PathStep::field(name)
}

fn write(path: &Path, docs: &[Document], max: usize) {
    let mut writer = TableWriter::create(path, max).unwrap();
    writer.append(docs).unwrap();
    writer.finish().unwrap();
}

fn mixed_json() -> impl Strategy<Value = JsonValue> {
    prop_oneof![
        Just(JsonValue::Null),
        any::<bool>().prop_map(JsonValue::Bool),
        any::<i64>().prop_map(JsonValue::Int64),
        any::<f64>()
            .prop_filter("finite float", |f| f.is_finite())
            .prop_map(JsonValue::Float64),
        ".{0,20}".prop_map(JsonValue::Str),
        Just(json("123456789012345678901.1234567890123456789")),
    ]
    .prop_recursive(7, 180, 7, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..5).prop_map(JsonValue::Array),
            proptest::collection::vec(("[a-f./$]{0,5}", inner), 0..5).prop_map(JsonValue::Object),
        ]
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(500))]

    #[test]
    fn ad_heterogeneous_nested_arrays_round_trip(
        values in proptest::collection::vec(mixed_json(), 2..12),
        leaf_rows in 1usize..=8,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ad");
        let docs: Vec<_> = values.into_iter().enumerate().map(|(i, value)| Document {
            key: i.to_be_bytes().to_vec(),
            seq: i as u64,
            value: Some(JsonValue::Array(vec![
                JsonValue::Array(vec![JsonValue::Array(vec![value.clone(), JsonValue::Null])]),
                JsonValue::Object(vec![("v".into(), value)]),
                JsonValue::Str("union".into()),
            ])),
        }).collect();
        let mut writer = TableWriter::create_with_options(&path, TableOptions {
            max_leaf_rows: leaf_rows,
            ..TableOptions::default()
        }).unwrap();
        writer.append(&docs).unwrap();
        writer.finish().unwrap();
        let table = Table::open(path, None).unwrap();
        for leaf in table.leaves() {
            prop_assert!(leaf.zero.columns.iter().any(|col| col.max_rep >= 3 && col.present_count > 0));
            let rows: Vec<_> = (0..leaf.zero.row_count).collect();
            let actual = leaf.assemble(&rows).unwrap();
            prop_assert_eq!(actual.len(), rows.len());
            for (row, value) in rows.into_iter().zip(actual) {
                let expected = docs[leaf.zero.first_pos as usize + row].value.as_ref().unwrap();
                prop_assert!(value.unwrap().semantic_eq(expected));
            }
        }
    }

    #[test]
    fn heterogeneous_json_text_and_amax_round_trip(
        values in proptest::collection::vec(mixed_json(), 1..12),
        limit in 4usize..=16,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("table");
        let mut docs = vec![
            document(0, 1, Some(r#"{"s":{"cid":"a","uri":"b"},"v":42,"n":null,"a":[[],[{},null,[],{"z":[[{"x":0}]]}]]}"#)),
            document(1, 2, Some(r#"{"s":"did","v":"42","a":[],"_overflow":[]}"#)),
            document(2, 3, Some(r#"{"s":[],"v":{},"a":[[{"z":[[{"x":1}]]}]],"duplicate": {"x":5,"x":9}}"#)),
        ];
        for (i, value) in values.into_iter().enumerate() {
            let mut fields = vec![
                ("s".into(), value.clone()),
                ("v".into(), JsonValue::Array(vec![value, JsonValue::Object(Vec::new())])),
                (format!("late-field-{i}"), JsonValue::Bool(true)),
            ];
            fields.extend((0..24).map(|k| (uuid(k), JsonValue::Int64((i + k) as i64))));
            let row = JsonValue::Object(fields);
            docs.push(Document { key: (i as u32 + 3).to_be_bytes().to_vec(), seq: i as u64 + 4, value: Some(row) });
        }
        docs.push(document(99, 50, None));
        for doc in &docs {
            if let Some(value) = &doc.value {
                prop_assert!(value.semantic_eq(&JsonValue::parse(&value.to_json().unwrap()).unwrap()));
            }
        }
        write(&path, &docs, limit);
        let table = Table::open(&path, Some(Arc::new(BlockCache::new(4 << 20, 16)))).unwrap();
        let leaf = &table.leaves()[0];
        prop_assert!(leaf.zero.schema.columns().len() <= limit);
        prop_assert_eq!(leaf.zero.shared_bucket_count(), SHARED_BUCKETS);
        prop_assert!(leaf.zero.shared_buckets.iter().filter(|b| b.wire_size != 0).count() > 5);
        let ordinals = (0..docs.len()).rev().collect::<Vec<_>>();
        let output = leaf.assemble(&ordinals).unwrap();
        for (&row, actual) in ordinals.iter().zip(output) {
            match (&docs[row].value, actual) {
                (Some(expected), Some(actual)) => prop_assert!(actual.semantic_eq(expected), "{actual:?} != {expected:?}"),
                (None, None) => {},
                pair => prop_assert!(false, "{pair:?}"),
            }
        }
        let nested = [field("a"), PathStep::Each, PathStep::Each, field("z"), PathStep::Each, PathStep::Each, field("x")];
        let projected = leaf.project(&nested).unwrap();
        prop_assert_eq!(projected.row(0).collect::<Vec<_>>(), vec![&JsonValue::Int64(0)]);
        prop_assert_eq!(projected.row(1).next(), None);
        prop_assert_eq!(projected.row(2).collect::<Vec<_>>(), vec![&JsonValue::Int64(1)]);
        let projected = leaf.project_variant(&nested, VariantTag::Int64).unwrap();
        prop_assert_eq!(projected.row(0).collect::<Vec<_>>(), vec![&Cell::Int64(0)]);
        prop_assert_eq!(projected.row(1).next(), None);
        prop_assert_eq!(projected.row(2).collect::<Vec<_>>(), vec![&Cell::Int64(1)]);
        let subject = leaf.project(&[field("s")]).unwrap();
        let expected = json(r#"{"cid":"a","uri":"b"}"#);
        prop_assert!(subject.row(0).next().unwrap().semantic_eq(&expected));
        prop_assert_eq!(subject.row(1).next(), Some(&JsonValue::Str("did".into())));
        prop_assert_eq!(subject.row(2).next(), Some(&JsonValue::Array(Vec::new())));
    }
}

#[test]
fn zero_reparse_compaction_matches_oracle_and_keeps_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    let c = dir.path().join("c");
    write(
        &a,
        &[
            document(0, 1, Some(r#"{"subject":"stale","a":[]}"#)),
            document(1, 1, Some(r#"{"subject":"must not resurrect"}"#)),
            document(2, 2, Some(r#"{"subject":43}"#)),
            document(3, 1, Some(r#"{"subject":"kept","old":{}}"#)),
            document(5, 1, Some(r#"{"price":4.5}"#)),
        ],
        20,
    );
    write(
        &b,
        &[
            document(
                0,
                6,
                Some(r#"{"subject":{"cid":"new","uri":"url"},"a":[[],null,[[true],[],false]]}"#),
            ),
            document(1, 7, Some(r#"{"deleted":true}"#)),
            document(2, 1, Some(r#"{"subject":"out of order"}"#)),
            document(
                6,
                8,
                Some(r#"{"subject":{"cid":"kept"},"extra":{"keep":[{},[],34]}}"#),
            ),
        ],
        4,
    );
    write(
        &c,
        &[
            document(2, 2, None),
            document(4, 3, Some(r#"{"subject":["uri",{},[],null],"a":{}}"#)),
            document(5, 2, None),
            document(
                7,
                2,
                Some(r#"{"unknown.[]":[1,2,3],"duplicate": {"k":1,"k":2}}"#),
            ),
        ],
        12,
    );
    let cache = Arc::new(BlockCache::new(2 << 20, 16));
    let (a, b, c) = (
        Table::open(a, Some(Arc::clone(&cache))).unwrap(),
        Table::open(b, Some(Arc::clone(&cache))).unwrap(),
        Table::open(c, Some(cache)).unwrap(),
    );
    assert!(b.bitmap().mark_deleted(1).unwrap());
    assert!(!b.bitmap().mark_deleted(1).unwrap());
    assert!(b.bitmap().mark_deleted(4).is_err());
    let inputs = [&a, &b, &c];
    let subject = [field("subject")];
    let (schema, maps) = merge_schemas(&inputs.map(|table| &table.leaves()[0].zero.schema), 512);
    let Some(SchemaNode::Union { variants }) = schema.node(schema.node_id(&subject).unwrap())
    else {
        panic!()
    };
    assert_eq!(
        variants.keys().copied().collect::<Vec<_>>(),
        vec![
            VariantTag::Int64,
            VariantTag::Str,
            VariantTag::Object,
            VariantTag::Array,
        ]
    );
    assert!(
        maps.iter()
            .flat_map(|mapping| &mapping.destinations)
            .all(Option::is_some)
    );

    for limit in [0, 2, 8, 512] {
        let merged = dir.path().join(format!("merged-{limit}"));
        let oracle = dir.path().join(format!("oracle-{limit}"));
        let repeated = dir.path().join(format!("repeated-{limit}"));
        let before = json_text_operations();
        compact(&inputs, &merged, limit).unwrap();
        assert_eq!(json_text_operations(), before);
        compact_reassemble(&inputs, &oracle, limit).unwrap();
        let merged = Table::open(merged, None).unwrap();
        let oracle = Table::open(oracle, None).unwrap();
        compact(&[&merged], &repeated, 3).unwrap();
        let repeated = Table::open(repeated, None).unwrap();
        let expected = &oracle.leaves()[0];
        for result in [&merged, &repeated] {
            let actual = &result.leaves()[0];
            assert_eq!(actual.rows().unwrap(), expected.rows().unwrap());
            let ordinals = (0..actual.zero.row_count).collect::<Vec<_>>();
            let output = actual.assemble(&ordinals).unwrap();
            for (a, b) in output.iter().zip(expected.assemble(&ordinals).unwrap()) {
                match (a, b) {
                    (Some(a), Some(b)) => assert!(a.semantic_eq(&b), "{a:?} != {b:?}"),
                    (None, None) => {}
                    pair => panic!("{pair:?}"),
                }
            }
            assert_eq!(
                output
                    .iter()
                    .enumerate()
                    .filter_map(|(row, v)| v.is_none().then_some(row))
                    .collect::<Vec<_>>(),
                [1, 2, 5]
            );
            let object = actual
                .project_variant(&subject, VariantTag::Object)
                .unwrap();
            assert!(matches!(object.row(0).next(), Some(Cell::Object)));
            let field_path = [field("subject"), field("cid")];
            let cid = actual
                .project_variant(&field_path, VariantTag::Str)
                .unwrap();
            assert!(
                matches!(cid.row(6).next(), Some(Cell::Str(value)) if value.as_ref() == "kept")
            );
        }
    }
}

#[test]
fn page_zero_prunes_and_projection_fetches_only_its_decoded_pages() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input");
    let output = dir.path().join("table");
    write(
        &input,
        &[
            document(
                0,
                1,
                Some(
                    r#"{"time_us":-100,"sparse":"gone","commit":{"collection":"app.bsky.feed.post","record":{"text":"x","langs":["en","de"]}}}"#,
                ),
            ),
            document(
                9,
                1,
                Some(
                    r#"{"time_us":50,"commit":{"collection":"app.bsky.feed.like","record":{"text":"y","langs":["fr"]}}}"#,
                ),
            ),
            document(
                15,
                1,
                Some(
                    r#"{"time_us":10,"commit":{"collection":"app.bsky.feed.like","record":{"text":"z","langs":["en"]}}}"#,
                ),
            ),
        ],
        512,
    );
    let source = Table::open(input, None).unwrap();
    source.bitmap().mark_deleted(0).unwrap();
    compact(&[&source], &output, 512).unwrap();
    let cache = Arc::new(BlockCache::new(2 << 20, 16));
    let table = Table::open(&output, Some(Arc::clone(&cache))).unwrap();
    let leaf = &table.leaves()[0];
    let time = [field("time_us")];
    let collection = [field("commit"), field("collection")];
    let langs = [
        field("commit"),
        field("record"),
        field("langs"),
        PathStep::Each,
    ];
    assert_eq!(leaf.zero.min_key(), &0u32.to_be_bytes());
    assert_eq!(leaf.zero.max_key(), &15u32.to_be_bytes());
    assert!(!leaf.zero.may_contain_int(&time, Some(51), None));
    assert!(!leaf.zero.may_contain_int(&time, None, Some(9)));
    assert!(leaf.zero.may_contain_int(&time, Some(50), Some(50)));
    assert!(!leaf.zero.may_contain_str(&collection, "zzzzzzzzz"));
    assert!(leaf.zero.may_contain_str(&collection, "app.bsky.feed.like"));
    // Matches the same short prefix, so exact evaluation must follow pruning.
    assert!(leaf.zero.may_contain_str(&collection, "app.bsky.FAKE"));
    assert!(
        leaf.zero
            .schema
            .variants(&[field("sparse")])
            .next()
            .is_none()
    );
    assert_eq!(leaf.zero.shared_bucket_count(), 0);
    assert_eq!(leaf.zero.columns.len(), leaf.zero.schema.columns().len());
    assert_eq!(leaf.count_variant(&collection, VariantTag::Str).unwrap(), 2);
    assert_eq!(cache.take_tuner_read_window().query.disk_reads, 0);
    let result = leaf.project_variant(&langs, VariantTag::Str).unwrap();
    assert!(matches!(result.row(1).next(), Some(Cell::Str(lang)) if lang.as_ref() == "fr"));
    let (_, projected) = leaf.zero.schema.variants(&langs).next().unwrap();
    for (col, meta) in leaf.zero.columns.iter().enumerate() {
        assert_eq!(
            leaf.column_bytes_read(col),
            if col == projected {
                meta.wire_size as u64
            } else {
                0
            }
        );
    }
    let stats = cache.take_tuner_read_window();
    assert_eq!(stats.query.disk_reads, 1);
    leaf.reset_read_stats();
    leaf.project_variant(&langs, VariantTag::Str).unwrap();
    assert_eq!(leaf.column_bytes_read(projected), 0);
    assert_eq!(cache.take_tuner_read_window().query.disk_reads, 0);

    let file = OpenOptions::new().write(true).open(output).unwrap();
    file.write_all_at(&[0xff], leaf.zero.columns[projected].offset)
        .unwrap();
    // A warm read uses the validated, fully decoded page.
    assert!(leaf.read_column(projected).is_ok());
    table.clear_cache();
    assert!(leaf.read_column(projected).is_err());
    file.write_all_at(&[0xff], 24).unwrap();
    assert!(Table::open(dir.path().join("table"), None).is_err());
}

#[test]
fn rfc8259_escapes_numbers_and_rejection() {
    let value = json(
        r#"["\uD83D\uDE80\u0000é\\\/\b\f\r\n\t", -9223372036854775808, 9223372036854775807, 9007199254740993.0, -0.0, 1e999999, 0.1200e+01]"#,
    );
    assert!(value.semantic_eq(&json(&value.to_json().unwrap())));
    let JsonValue::Array(items) = value else {
        panic!()
    };
    assert_eq!(items[1], JsonValue::Int64(i64::MIN));
    assert_eq!(items[2], JsonValue::Int64(i64::MAX));
    assert!(matches!(items[3], JsonValue::Number(_)));
    assert!(matches!(items[4], JsonValue::Float64(v) if v.is_sign_negative()));
    assert!(matches!(items[5], JsonValue::Number(_)));
    assert_eq!(items[6], JsonValue::Float64(1.2));
    for invalid in [
        r#""\uDC00""#,
        r#""\uD800\u0000""#,
        "[]x",
        "[1,]",
        "{\"a\":2,}",
        "01",
        "1.",
        "1e+",
        "NaN",
        "- 0",
        "\u{a0}0",
        "\"\n\"",
    ] {
        assert!(JsonValue::parse(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn failed_or_unfinished_writer_cannot_replace_a_published_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("run");
    let rows = [document(0, 1, Some(r#"{"a":1}"#))];
    let mut writer = TableWriter::create(&path, 512).unwrap();
    writer.append(&rows).unwrap();
    assert!(!path.exists());
    assert!(writer.append(&rows).is_err());
    assert!(writer.finish().is_err());
    assert!(!path.exists());

    write(&path, &rows, 512);
    let mut writer = TableWriter::create(&path, 512).unwrap();
    writer.append(&[document(0, 2, None)]).unwrap();
    assert!(writer.finish().is_err());
    let table = Table::open(&path, None).unwrap();
    assert_eq!(table.leaves()[0].rows().unwrap()[0].seq, 1);
    assert_eq!(
        table.leaves()[0].assemble(&[0]).unwrap(),
        vec![rows[0].value.clone()]
    );
    assert_eq!(dir.path().read_dir().unwrap().count(), 1);
}

fn uuid(key: usize) -> String {
    format!(
        "{:08x}-3472-43cf-b184-{key:012x}",
        (key as u32).wrapping_mul(0x9e3779b1)
    )
}

fn int_document(row: usize, names: &[String]) -> Document {
    Document {
        key: (row as u32).to_be_bytes().to_vec(),
        seq: row as u64,
        value: Some(JsonValue::Object(
            names
                .iter()
                .enumerate()
                .map(|(key, name)| (name.clone(), JsonValue::Int64((row + key) as i64)))
                .collect(),
        )),
    }
}

#[test]
fn spilled_variant_reads_one_of_64_buckets_and_zero_bytes_warm() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wide");
    let mut names: Vec<_> = (0..2000).map(uuid).collect();
    names.sort_unstable();
    let docs: Vec<_> = (0..32).map(|row| int_document(row, &names)).collect();
    write(&path, &docs, 256);
    let cache = Arc::new(BlockCache::new(4 << 20, 16));
    let table = Table::open(&path, Some(Arc::clone(&cache))).unwrap();
    let leaf = &table.leaves()[0];
    assert_eq!(leaf.zero.shared_bucket_count(), 64);
    assert!(leaf.zero.shared_buckets.iter().all(|b| b.wire_size > 0));
    assert_eq!(
        leaf.zero
            .shared_buckets
            .iter()
            .map(|b| b.distinct_paths)
            .sum::<usize>(),
        1745
    );
    let key = [field(&names[1999])];
    assert!(leaf.zero.schema.node_id(&key).is_none());
    let total: usize = leaf.zero.shared_buckets.iter().map(|b| b.wire_size).sum();
    let target = super::shared::bucket_for(&key);
    // A damaged unrelated bucket would make an accidental full scan fail.
    let other = (target + 1) % SHARED_BUCKETS;
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all_at(&[0xff; 4], leaf.zero.shared_buckets[other].offset)
        .unwrap();
    for cold in [true, false] {
        let projection = leaf.project_variant(&key, VariantTag::Int64).unwrap();
        for row in 0..docs.len() {
            assert_eq!(
                projection.row(row).collect::<Vec<_>>(),
                [&Cell::Int64((1999 + row) as i64)]
            );
        }
        for id in 0..SHARED_BUCKETS {
            let expected = if cold && id == target {
                leaf.zero.shared_buckets[id].wire_size as u64
            } else {
                0
            };
            assert_eq!(leaf.shared_bucket_bytes_read(id), expected);
        }
        let stats = cache.take_tuner_read_window().query;
        assert_eq!(stats.disk_reads, u64::from(cold));
        assert!(stats.disk_bytes * 20 < total as u64);
        if !cold {
            assert_eq!(stats.disk_bytes, 0);
        }
        leaf.reset_read_stats();
    }
    assert!(leaf.assemble(&[0]).is_err());
}

#[test]
fn frequency_ranking_admits_all_hot_keys_after_poison_document() {
    let dir = tempfile::tempdir().unwrap();
    let poison: Vec<_> = (0..300).map(uuid).collect();
    let hot: Vec<_> = (0..20).map(|key| format!("business-{key:02}")).collect();
    let mut docs = vec![int_document(0, &poison)];
    let mut with_tail = hot.clone();
    with_tail.extend((0..43).map(|key| format!("tail-{key:02}")));
    docs.extend((1..256).map(|row| int_document(row, if row <= 2 { &with_tail } else { &hot })));
    for (policy, expected_hot) in [
        (PathPolicy::ArrivalOrder, 0),
        (PathPolicy::FrequencyRanked, 20),
    ] {
        let path = dir.path().join(format!("{policy:?}"));
        let mut writer = TableWriter::create_with_policy(&path, 64, policy).unwrap();
        writer.append(&docs).unwrap();
        writer.finish().unwrap();
        let table = Table::open(path, None).unwrap();
        let leaf = &table.leaves()[0];
        let typed = |keys: &[String]| {
            keys.iter()
                .filter(|name| {
                    leaf.zero
                        .schema
                        .variants(&[field(name)])
                        .any(|(kind, _)| kind == VariantTag::Int64)
                })
                .count()
        };
        assert_eq!(typed(&hot), expected_hot);
        // The root and 43 two-occurrence paths consume the rest of the ranked budget.
        let expected_poison = if policy == PathPolicy::ArrivalOrder {
            63
        } else {
            0
        };
        assert_eq!(typed(&poison), expected_poison);
        for name in &hot {
            let projection = leaf
                .project_variant(&[field(name)], VariantTag::Int64)
                .unwrap();
            assert!(projection.row(0).next().is_none());
            assert!((1..256).all(|row| projection.row(row).count() == 1));
        }
    }
}

#[test]
fn cross_run_compaction_promotes_and_demotes_surviving_paths() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    write(
        &a,
        &[
            document(0, 1, Some(r#"{"a_cold":0,"a_noise":0,"hot":1}"#)),
            document(1, 1, Some(r#"{"a_cold":0,"a_noise":1,"hot":2}"#)),
            document(2, 3, Some(r#"{"a_cold":0,"a_noise":2}"#)),
            document(3, 1, Some(r#"{"a_cold":0,"a_noise":3}"#)),
        ],
        3,
    );
    write(
        &b,
        &[
            document(3, 2, None),
            document(4, 2, Some(r#"{"hot":4,"b_noise":4}"#)),
            document(5, 2, Some(r#"{"hot":5,"b_noise":5}"#)),
            document(6, 2, Some(r#"{"hot":6,"b_noise":6}"#)),
            document(7, 2, Some(r#"{"hot":7,"b_noise":7}"#)),
        ],
        3,
    );
    let a = Table::open(a, None).unwrap();
    let b = Table::open(b, None).unwrap();
    let hot = [field("hot")];
    let cold = [field("a_cold")];
    let typed = |leaf: &Leaf, path: &[PathStep]| {
        leaf.zero
            .schema
            .variants(path)
            .any(|(kind, _)| kind == VariantTag::Int64)
    };
    assert!(!typed(&a.leaves()[0], &hot));
    assert!(typed(&b.leaves()[0], &hot));
    assert!(typed(&a.leaves()[0], &cold));
    a.bitmap().mark_deleted(2).unwrap();
    let inputs = [&a, &b];
    let path = dir.path().join("compact");
    let reference = dir.path().join("oracle");
    let before = json_text_operations();
    compact(&inputs, &path, 3).unwrap();
    let fifo = dir.path().join("arrival");
    compact_with_policy(&inputs, &fifo, 3, PathPolicy::ArrivalOrder).unwrap();
    assert_eq!(json_text_operations(), before);
    let fifo = Table::open(fifo, None).unwrap();
    assert!(typed(&fifo.leaves()[0], &cold));
    assert!(!typed(&fifo.leaves()[0], &hot));
    compact_reassemble(&inputs, &reference, 3).unwrap();
    let output = Table::open(path, None).unwrap();
    let output = &output.leaves()[0];
    let reference = Table::open(reference, None).unwrap();
    let reference = &reference.leaves()[0];
    assert!(typed(output, &hot));
    assert!(!typed(output, &cold));
    let hot = output.project_variant(&hot, VariantTag::Int64).unwrap();
    let cold = output.project_variant(&cold, VariantTag::Int64).unwrap();
    assert_eq!(hot.row(0).next(), Some(&Cell::Int64(1)));
    assert_eq!(hot.row(7).next(), Some(&Cell::Int64(7)));
    assert_eq!(cold.row(0).next(), Some(&Cell::Int64(0)));
    assert!(cold.row(2).next().is_none());
    assert_eq!(output.rows().unwrap(), reference.rows().unwrap());
    assert!(!output.zero.is_live(2) && !output.zero.is_live(3));
    let rows: Vec<_> = (0..output.zero.row_count).collect();
    for (actual, expected) in output
        .assemble(&rows)
        .unwrap()
        .into_iter()
        .zip(reference.assemble(&rows).unwrap())
    {
        match (actual, expected) {
            (Some(actual), Some(expected)) => assert!(actual.semantic_eq(&expected)),
            (None, None) => {}
            pair => panic!("{pair:?}"),
        }
    }
}

#[test]
fn five_generations_support_point_reads_vector_queries_and_migration() {
    // V1 comes from ce5244e. V2 was produced by the pre-Stage 6.7 writer
    // compacting the V1 fixture with max_dynamic_paths = 2.
    let dir = tempfile::tempdir().unwrap();
    let expected =
        json(r#"{"kept":5,"spill":{"list":[null,{},[],123456789012345678901.1234],"x":9,"x":11}}"#);
    for (fixture, magic) in [
        (
            include_bytes!("fixtures/astrsc01.amax").as_slice(),
            b"ASTRSC01",
        ),
        (
            include_bytes!("fixtures/astrsc02.amax").as_slice(),
            b"ASTRSC02",
        ),
    ] {
        let name = std::str::from_utf8(magic).unwrap();
        let old = dir.path().join(name);
        let new = dir.path().join(format!("{name}-migrated"));
        assert_eq!(&fixture[..8], magic);
        std::fs::write(&old, fixture).unwrap();
        let old = Table::open(old, None).unwrap();
        assert_eq!(
            old.leaves()[0].zero.shared_bucket_count() != 0,
            magic == b"ASTRSC02"
        );
        compact(&[&old], &new, 2).unwrap();
        assert_eq!(&std::fs::read(&new).unwrap()[..8], b"ASTRSC05");
        let new = Table::open(new, None).unwrap();
        for table in [&old, &new] {
            let leaf = &table.leaves()[0];
            for (ordinal, (key, seq, live)) in
                [(b"a", 1, true), (b"b", 2, false)].into_iter().enumerate()
            {
                let hit = LookupHit { ordinal, seq, live };
                assert_eq!(leaf.lookup_key(key).unwrap(), Some(hit));
                assert_eq!(table.lookup_key(key).unwrap(), Some((0, hit)));
            }
            assert!(
                table
                    .get_document(b"a")
                    .unwrap()
                    .unwrap()
                    .semantic_eq(&expected)
            );
            assert!(table.get_document(b"b").unwrap().is_none());
            assert!(table.lookup_key(b"ab").unwrap().is_none());
            assert!(table.get_document(b"ab").unwrap().is_none());
            assert_eq!(
                leaf.filter_int64(&[field("kept")], Some(5), Some(5))
                    .unwrap(),
                [0]
            );
            let path = [field("spill"), field("x")];
            assert_eq!(leaf.filter_int64(&path, Some(9), Some(9)).unwrap(), [0]);
            assert_eq!(leaf.count_variant(&path, VariantTag::Int64).unwrap(), 1);
            assert_sum_filter_oracle(
                leaf,
                &[field("kept")],
                &path,
                &[field("spill"), field("list"), PathStep::Each],
                &[],
            );
        }
    }

    // Frozen with the Stage 6.7 writer at 464e2cf, before ASTRSC04.
    let fixture = include_bytes!("fixtures/astrsc03.amax");
    assert_eq!(&fixture[..8], b"ASTRSC03");
    let docs = astrsc03_documents();
    let legacy = dir.path().join("legacy-writer");
    let mut writer = TableWriter::create_with_options(
        &legacy,
        TableOptions {
            max_dynamic_paths: 64,
            level_encoding: LevelEncoding::RepCoords,
            ..TableOptions::default()
        },
    )
    .unwrap();
    writer.append(&docs).unwrap();
    writer.finish().unwrap();
    assert_eq!(&std::fs::read(&legacy).unwrap(), fixture);

    // ASTRSC04 was frozen by the original AD writer before the V5 change.
    let ad = include_bytes!("fixtures/astrsc04.amax");
    let legacy_ad = dir.path().join("legacy-ad-writer");
    let mut writer = TableWriter::create_with_options(
        &legacy_ad,
        TableOptions {
            max_dynamic_paths: 64,
            legacy_array_delimiter: true,
            ..TableOptions::default()
        },
    )
    .unwrap();
    writer.append(&docs).unwrap();
    writer.finish().unwrap();
    assert_eq!(&std::fs::read(&legacy_ad).unwrap(), ad);

    for (name, fixture) in [
        ("ASTRSC03", fixture.as_slice()),
        ("ASTRSC04", ad.as_slice()),
    ] {
        assert_eq!(&fixture[..8], name.as_bytes());
        let old = dir.path().join(name);
        std::fs::write(&old, fixture).unwrap();
        let old = Table::open(old, None).unwrap();
        let new = dir.path().join(format!("{name}-migrated"));
        compact(&[&old], &new, 64).unwrap();
        assert_eq!(&std::fs::read(&new).unwrap()[..8], b"ASTRSC05");
        let new = Table::open(new, None).unwrap();
        for table in [&old, &new] {
            let leaf = &table.leaves()[0];
            assert!(leaf.zero.key_seq_block_bytes() > 0);
            leaf.reset_read_stats();
            let a = [PathStep::field("a"), PathStep::Each];
            let b = [PathStep::field("b"), PathStep::Each, PathStep::Each];
            assert_eq!(leaf.count_variant(&a, VariantTag::Object).unwrap(), 4);
            assert_eq!(leaf.count_rows_containing_str(&a, "y", None).unwrap(), 1);
            assert_eq!(leaf.filter_int64(&b, Some(2), Some(3)).unwrap(), [0, 1]);
            assert_eq!(leaf.key_seq_bytes_read(), 0);
            assert_sum_filter_oracle(leaf, &b, &b, &a, &[]);
            for (ordinal, doc) in docs.iter().enumerate() {
                assert_eq!(
                    table.lookup_key(&doc.key).unwrap(),
                    Some((
                        0,
                        LookupHit {
                            ordinal,
                            seq: doc.seq,
                            live: doc.value.is_some()
                        }
                    ))
                );
                match (table.get_document(&doc.key).unwrap(), &doc.value) {
                    (Some(actual), Some(expected)) => assert!(actual.semantic_eq(expected)),
                    (None, None) => {}
                    pair => panic!("{pair:?}"),
                }
            }
        }
    }
}

#[test]
fn vector_primitives_match_projection_and_assembly() {
    let dir = tempfile::tempdir().unwrap();
    let docs: Vec<_> = (0..320)
        .map(|row| {
            let text = if row == 17 {
                "dead-only"
            } else if row % 3 == 0 {
                ""
            } else if row % 3 == 1 {
                "en"
            } else {
                "雪"
            };
            let sparse = match row % 4 {
                0 => r#","sparse":"en""#,
                1 => r#","sparse":null"#,
                2 => r#","sparse":-2"#,
                _ => "",
            };
            let source = format!(
                r#"{{"s":{row},"dict":"{text}","flat":"text {row:04}","a":["{text}","{text}",null,5],"aa":[[],["{text}",{row}],["en","",5]]{sparse}}}"#
            );
            document(row, 1, Some(&source))
        })
        .collect();
    let paths = [
        vec![field("s")],
        vec![field("dict")],
        vec![field("flat")],
        vec![field("sparse")],
        vec![field("a"), PathStep::Each],
        vec![field("aa"), PathStep::Each, PathStep::Each],
        vec![field("absent")],
    ];

    // Retain physical values under two dead bits to exercise every execution
    // path's live mask, including a dictionary entry seen only in a dead row.
    let typed = dir.path().join("typed");
    let mut writer = TableWriter::create(&typed, 128).unwrap();
    let rows: Vec<_> = docs
        .iter()
        .enumerate()
        .map(|(i, doc)| RowMeta {
            key: doc.key.clone(),
            seq: doc.seq,
            live: i != 17 && i != 319,
        })
        .collect();
    let shredded = super::shred::Shredded::from_docs(&docs, 128, PathPolicy::default()).unwrap();
    writer.append_columns(&rows, shredded).unwrap();
    writer.finish().unwrap();
    let table = Table::open(typed, None).unwrap();
    let leaf = &table.leaves()[0];
    for (path, encoding) in [
        (&paths[1], Encoding::Dictionary),
        (&paths[2], Encoding::Strings),
        (&paths[4], Encoding::Dictionary),
        (&paths[5], Encoding::Dictionary),
    ] {
        let id = leaf.zero.typed_variant(path, VariantTag::Str).unwrap();
        assert_eq!(leaf.zero.columns[id].encoding, encoding);
    }
    assert_vector_oracle(leaf, &paths);

    // With only the root admitted, every scalar path and array coordinate
    // comes from a bucket. These rows use ordinary on-disk tombstones.
    let mut docs = docs;
    for row in [17, 319] {
        docs[row].value = None;
    }
    let shared = dir.path().join("shared");
    write(&shared, &docs, 1);
    let table = Table::open(shared, None).unwrap();
    let leaf = &table.leaves()[0];
    assert_eq!(leaf.zero.shared_bucket_count(), SHARED_BUCKETS);
    for path in &paths[..paths.len() - 1] {
        assert!(leaf.zero.overflow_may_affect_value(path));
    }
    assert_vector_oracle(leaf, &paths);

    let legacy_cases: &[(&[u8], &[Vec<PathStep>])] = &[
        (
            include_bytes!("fixtures/astrsc01.amax"),
            &[
                vec![field("kept")],
                vec![field("spill"), field("x")],
                vec![field("spill"), field("list"), PathStep::Each],
            ],
        ),
        (
            // Generated with the Stage 6 writer (ead6f31). The items path has
            // typed tuples and tuples spilled in a root with duplicate items
            // members. tail paths resolve through an opaque spilled object.
            include_bytes!("fixtures/astrsc01-typed-vectors.amax"),
            &[
                vec![field("items"), PathStep::Each, PathStep::Each],
                vec![field("tail"), field("str")],
                vec![field("tail"), field("n")],
            ],
        ),
    ];
    for (i, (bytes, paths)) in legacy_cases.iter().enumerate() {
        let legacy = dir.path().join(format!("legacy-{i}"));
        assert_eq!(&bytes[..8], b"ASTRSC01");
        std::fs::write(&legacy, bytes).unwrap();
        let table = Table::open(legacy, None).unwrap();
        let leaf = &table.leaves()[0];
        assert!(leaf.zero.legacy_overflow().is_some());
        assert_vector_oracle(leaf, paths);
    }
}

fn assert_vector_oracle(leaf: &Leaf, paths: &[Vec<PathStep>]) {
    use std::collections::{BTreeMap, BTreeSet};

    fn visit<'a>(value: &'a JsonValue, path: &[PathStep], output: &mut Vec<&'a JsonValue>) {
        match path.split_first() {
            None => output.push(value),
            Some((PathStep::Field(key), rest)) => {
                if let Some(child) = value.field(key) {
                    visit(child, rest, output);
                }
            }
            Some((PathStep::Each, rest)) => {
                if let JsonValue::Array(items) = value {
                    for child in items {
                        visit(child, rest, output);
                    }
                }
            }
        }
    }

    let rows: Vec<_> = (0..leaf.zero.row_count)
        .filter(|&row| leaf.zero.is_live(row))
        .collect();
    let docs = leaf.assemble(&rows).unwrap();
    let selected: Vec<_> = (0..leaf.zero.row_count as u16)
        .rev()
        .filter(|row| row % 3 != 0)
        .flat_map(|row| [row, row])
        .collect();
    let selections = [None, Some(selected.as_slice()), Some(&[][..])];
    for path in paths {
        assert_sum_filter_oracle(leaf, path, path, path, &[]);
        let int_projection = leaf.project_variant(path, VariantTag::Int64).unwrap();
        let str_projection = leaf.project_variant(path, VariantTag::Str).unwrap();
        let mut ints = Vec::new();
        let mut strings = Vec::new();
        for (&row, doc) in rows.iter().zip(&docs) {
            let mut values = Vec::new();
            visit(doc.as_ref().unwrap(), path, &mut values);
            let i: Vec<_> = values
                .iter()
                .filter_map(|value| match value {
                    JsonValue::Int64(value) => Some(*value),
                    _ => None,
                })
                .collect();
            let s: Vec<_> = values
                .iter()
                .filter_map(|value| match value {
                    JsonValue::Str(value) => Some(value.as_str()),
                    _ => None,
                })
                .collect();
            assert!(
                int_projection.row(row).eq(i
                    .iter()
                    .map(|n| Cell::Int64(*n))
                    .collect::<Vec<_>>()
                    .iter())
            );
            assert!(
                str_projection
                    .row(row)
                    .map(|cell| match cell {
                        Cell::Str(text) => text.as_ref(),
                        _ => unreachable!(),
                    })
                    .eq(s.iter().copied())
            );
            ints.push(i);
            strings.push(s);
        }
        for (lo, hi) in [
            (None, None),
            (Some(0), Some(7)),
            (Some(9), None),
            (None, Some(-1)),
            (Some(3), Some(2)),
            (Some(i64::MIN), Some(i64::MAX)),
        ] {
            let expected: Vec<_> = rows
                .iter()
                .zip(&ints)
                .filter(|(_, values)| {
                    values
                        .iter()
                        .any(|&v| lo.is_none_or(|lo| lo <= v) && hi.is_none_or(|hi| v <= hi))
                })
                .map(|(&row, _)| row as u16)
                .collect();
            assert_eq!(
                leaf.filter_int64(path, lo, hi).unwrap(),
                expected,
                "{path:?}"
            );
        }
        for selection in selections {
            let chosen: Vec<_> = rows
                .iter()
                .zip(&strings)
                .filter(|(row, _)| selection.is_none_or(|s| s.contains(&(**row as u16))))
                .map(|(_, strings)| strings)
                .collect();
            let mut distinct = BTreeSet::new();
            leaf.visit_distinct_str_selected(path, selection, &mut |key| {
                assert!(distinct.insert(key.to_owned()), "emitted {key:?} twice");
            })
            .unwrap();
            assert_eq!(
                distinct,
                chosen
                    .iter()
                    .flat_map(|s| s.iter())
                    .map(|s| s.to_string())
                    .collect()
            );
            assert_eq!(
                leaf.count_variant_selected(path, VariantTag::Str, selection)
                    .unwrap(),
                chosen.iter().map(|s| s.len()).sum::<usize>(),
            );
            let filtered: Vec<_> = rows
                .iter()
                .zip(&ints)
                .filter(|(row, values)| {
                    selection.is_none_or(|s| s.contains(&(**row as u16)))
                        && values.iter().any(|v| (0..=7).contains(v))
                })
                .map(|(&row, _)| row as u16)
                .collect();
            assert_eq!(
                leaf.filter_int64_selected(path, Some(0), Some(7), selection)
                    .unwrap(),
                filtered,
            );
            if let Some(selection) = selection {
                assert_eq!(
                    leaf.count_nonempty_str_selected(path, selection).unwrap(),
                    chosen
                        .iter()
                        .filter(|s| s.iter().any(|s| !s.is_empty()))
                        .count(),
                    "{path:?}"
                );
            }
            for needle in ["en", "", "雪", "a\0雪", "dead-only", "text 0319", "missing"] {
                assert_eq!(
                    leaf.count_rows_containing_str(path, needle, selection)
                        .unwrap(),
                    chosen.iter().filter(|s| s.contains(&needle)).count(),
                    "{path:?} contains {needle:?}"
                );
            }
            for null_group in [false, true] {
                let mut expected = BTreeMap::new();
                for s in &chosen {
                    if s.is_empty() && null_group {
                        *expected.entry(None).or_insert(0) += 1;
                    }
                    for &key in *s {
                        *expected.entry(Some(key.to_owned())).or_insert(0) += 1;
                    }
                }
                let mut groups = BTreeMap::new();
                leaf.aggregate_str_counts(path, null_group, selection, &mut |key, count| {
                    *groups.entry(key.map(str::to_owned)).or_insert(0) += count;
                })
                .unwrap();
                assert_eq!(groups, expected, "{path:?}");
            }
        }
    }
}

fn assert_sum_filter_oracle(
    leaf: &Leaf,
    group_path: &[PathStep],
    sum_path: &[PathStep],
    string_path: &[PathStep],
    bitmap_deletes: &[usize],
) {
    use std::collections::{HashMap, HashSet};

    fn visit(value: &JsonValue, path: &[PathStep], apply: &mut impl FnMut(&JsonValue)) {
        match path.split_first() {
            None => apply(value),
            Some((PathStep::Field(key), rest)) => {
                if let Some(child) = value.field(key) {
                    visit(child, rest, apply);
                }
            }
            Some((PathStep::Each, rest)) => {
                if let JsonValue::Array(items) = value {
                    for child in items {
                        visit(child, rest, apply);
                    }
                }
            }
        }
    }

    let ordinals: Vec<_> = (0..leaf.zero.row_count)
        .filter(|&row| leaf.zero.is_live(row))
        .collect();
    let docs = leaf.assemble(&ordinals).unwrap();
    let selection: Vec<_> = (0..leaf.zero.row_count as u16)
        .rev()
        .filter(|row| row % 3 != 1)
        .flat_map(|row| [row, row])
        .collect();
    for selected in [None, Some(selection.as_slice()), Some(&[][..])] {
        let mut totals = (0, 0);
        let mut groups = HashMap::new();
        let needles = [
            "hit",
            "",
            "en",
            "雪",
            "a\0雪",
            "dead-only",
            "text 0319",
            "missing",
        ];
        let mut matches = needles.map(|_| Vec::new());
        for (&row, doc) in ordinals.iter().zip(&docs) {
            let ordinal = row as u16;
            if bitmap_deletes.contains(&(leaf.zero.first_pos as usize + row))
                || selected.is_some_and(|rows| !rows.contains(&ordinal))
            {
                continue;
            }
            let Some(doc) = doc else { continue };
            let mut ints = Vec::new();
            visit(doc, sum_path, &mut |value| {
                if let JsonValue::Int64(n) = value {
                    ints.push(i128::from(*n));
                }
            });
            let sum = ints.iter().sum::<i128>();
            totals.0 += usize::from(!ints.is_empty());
            totals.1 += sum;
            let mut keys = HashSet::new();
            visit(doc, group_path, &mut |value| {
                if let JsonValue::Int64(n) = value {
                    keys.insert(*n);
                }
            });
            for key in keys {
                let (count, total) = groups.entry(key).or_insert((0, 0));
                *count += 1;
                *total += sum;
            }
            visit(doc, string_path, &mut |value| {
                for (needle, rows) in needles.iter().zip(&mut matches) {
                    if matches!(value, JsonValue::Str(s) if s == needle)
                        && rows.last() != Some(&ordinal)
                    {
                        rows.push(ordinal);
                    }
                }
            });
        }
        assert_eq!(leaf.sum_int64_selected(sum_path, selected).unwrap(), totals);
        assert_eq!(
            leaf.aggregate_int64_sum_by_int64(group_path, sum_path, selected)
                .unwrap(),
            groups,
        );
        for (needle, expected) in needles.iter().zip(matches) {
            assert_eq!(
                leaf.filter_str_eq_selected(string_path, needle, selected)
                    .unwrap(),
                expected
            );
        }
    }
}

#[test]
fn selected_sums_integer_groups_and_string_filters_respect_both_delete_masks() {
    let dir = tempfile::tempdir().unwrap();
    let mut docs: Vec<_> = (0..48)
        .map(|i| {
            document(
                i,
                u64::from(i),
                match i {
                    23 | 37 => None,
                    22 => Some(r#"{"g":2,"n":null,"items":[3,3,2],"text":["hit","hit"]}"#),
                    36 => Some(r#"{"g":1,"text":["",null]}"#),
                    _ => Some(r#"{"g":1,"n":9223372036854775807,"items":[1,1,2],"text":["hit"]}"#),
                },
            )
        })
        .collect();
    docs[47].value = Some(json(r#"{"g":2,"n":-9223372036854775808,"text":["hit"]}"#));
    let group = [field("g")];
    let sum = [field("n")];
    let strings = [field("text"), PathStep::Each];
    let repeated = [field("items"), PathStep::Each];
    for limit in [1, 64] {
        let path = dir.path().join(limit.to_string());
        let mut writer = TableWriter::create_with_options(
            &path,
            TableOptions {
                max_dynamic_paths: limit,
                max_leaf_rows: 12,
                ..TableOptions::default()
            },
        )
        .unwrap();
        writer.append(&docs).unwrap();
        writer.finish().unwrap();
        let table = Table::open(&path, None).unwrap();
        let leaf = &table.leaves()[0];
        assert_eq!(
            leaf.zero.typed_variant(&sum, VariantTag::Int64).is_some(),
            limit == 64
        );
        table.reset_pread_count();
        assert_eq!(leaf.sum_int64_selected(&sum, Some(&[])).unwrap(), (0, 0));
        assert!(
            leaf.aggregate_int64_sum_by_int64(&group, &sum, Some(&[]))
                .unwrap()
                .is_empty()
        );
        assert!(
            leaf.filter_str_eq_selected(&strings, "hit", Some(&[]))
                .unwrap()
                .is_empty()
        );
        assert_eq!(table.pread_count(), 0);
        assert!(leaf.sum_int64_selected(&sum, Some(&[12])).is_err());
        assert!(
            leaf.aggregate_int64_sum_by_int64(&group, &sum, Some(&[12]))
                .is_err()
        );
        assert!(
            leaf.filter_str_eq_selected(&strings, "hit", Some(&[12]))
                .is_err()
        );
        let bitmap_deletes = [0, 12, 22, 47];
        for row in bitmap_deletes {
            table.bitmap().mark_deleted(row).unwrap();
        }
        for threads in [1, 2, 4, 8] {
            let partials = table
                .par_for_each_leaf(threads, |leaf| {
                    assert_sum_filter_oracle(leaf, &group, &sum, &strings, &bitmap_deletes);
                    assert_sum_filter_oracle(leaf, &repeated, &repeated, &strings, &bitmap_deletes);
                    leaf.sum_int64_selected(&sum, None)
                })
                .unwrap();
            assert_eq!(partials.len(), 4);
            assert_eq!(partials.iter().map(|(count, _)| count).sum::<usize>(), 41);
            assert_eq!(
                partials.iter().map(|(_, sum)| sum).sum::<i128>(),
                41 * i128::from(i64::MAX)
            );
        }
    }
}

#[test]
fn late_materialization_reads_zero_text_bytes_on_empty_selection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late");
    let mut writer = TableWriter::create(&path, 32).unwrap();
    writer
        .append(&[
            document(0, 1, Some(r#"{"time_us":1,"text":"skip me"}"#)),
            document(1, 1, Some(r#"{"time_us":2,"text":"skip me too"}"#)),
        ])
        .unwrap();
    writer
        .append(&[
            document(2, 1, Some(r#"{"time_us":10,"text":"read me"}"#)),
            document(3, 1, Some(r#"{"time_us":20,"text":""}"#)),
        ])
        .unwrap();
    writer.finish().unwrap();
    let table = Table::open(path, Some(Arc::new(BlockCache::new(1 << 20, 1)))).unwrap();
    let [leaf0, leaf1] = table.leaves() else {
        panic!("expected two leaves");
    };
    let time = [field("time_us")];
    let text = [field("text")];
    let text0 = leaf0.zero.typed_variant(&text, VariantTag::Str).unwrap();
    let time0 = leaf0.zero.typed_variant(&time, VariantTag::Int64).unwrap();
    let text1 = leaf1.zero.typed_variant(&text, VariantTag::Str).unwrap();
    let time1 = leaf1.zero.typed_variant(&time, VariantTag::Int64).unwrap();

    let selected = leaf0.filter_int64(&time, Some(10), None).unwrap();
    assert!(selected.is_empty());
    assert_eq!(
        leaf0.count_nonempty_str_selected(&text, &selected).unwrap(),
        0
    );
    assert_eq!(leaf0.column_bytes_read(time0), 0);
    assert_eq!(leaf0.column_bytes_read(text0), 0);

    // A second empty selection passes the zone map and requires a page scan.
    let selected = leaf1.filter_int64(&time, Some(15), Some(15)).unwrap();
    assert!(selected.is_empty());
    assert!(leaf1.column_bytes_read(time1) > 0);
    assert_eq!(
        leaf1.count_nonempty_str_selected(&text, &selected).unwrap(),
        0
    );
    assert_eq!(leaf1.column_bytes_read(text1), 0);

    let selected = leaf1.filter_int64(&time, Some(10), None).unwrap();
    assert_eq!(selected, [0, 1]);
    assert_eq!(
        leaf1.count_nonempty_str_selected(&text, &selected).unwrap(),
        1
    );
    assert!(leaf1.column_bytes_read(text1) > 0);
}

#[test]
fn dictionary_pages_stay_compact_in_block_cache() {
    use super::typed::TypedValues;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dictionary");
    let docs: Vec<_> = (0..DEFAULT_MAX_LEAF_ROWS as u32)
        .map(|row| {
            let key = if row % 2 == 0 {
                "repeated first key"
            } else {
                "repeated second key"
            };
            document(row, 1, Some(&format!(r#"{{"key":"{key}"}}"#)))
        })
        .collect();
    write(&path, &docs, 32);
    // Fits one u32 code per row and the dictionary. In the old layout even
    // the per-row Cell headers alone exceed this budget.
    let cache = Arc::new(BlockCache::new(20 << 10, 1));
    let table = Table::open(path, Some(cache)).unwrap();
    let leaf = &table.leaves()[0];
    let id = leaf
        .zero
        .typed_variant(&[field("key")], VariantTag::Str)
        .unwrap();
    let page = leaf.read(id, crate::ReadOrigin::Query).unwrap();
    let TypedValues::DictStrings(dict) = &page.values else {
        panic!("dictionary expanded");
    };
    assert_eq!(dict.len(), 2);
    assert_eq!(dict.codes.len(), DEFAULT_MAX_LEAF_ROWS);
    assert!(page.offsets.is_empty());
    assert_eq!(page.range(101), 101..102);
    assert!(page.memory_size() >= DEFAULT_MAX_LEAF_ROWS * size_of::<u32>() + 37);
    assert!(page.memory_size() < 17 << 10);
    leaf.reset_read_stats();
    let warm = leaf.read(id, crate::ReadOrigin::Query).unwrap();
    assert!(Arc::ptr_eq(&page, &warm));
    assert_eq!(leaf.column_bytes_read(id), 0);
}

#[test]
fn restart_point_lookup_exhausts_rows_and_misses() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restart.amax");
    let max_leaf_rows = 79;
    let docs: Vec<_> = (0..253)
        .map(|i| {
            let key = format!("at://did:plc:test/app.bsky.feed.post/{:05}", i * 2);
            let seq = [0, u64::MAX, 1 << 63, 27, 20, 20][i % 6];
            let live = !matches!(i % max_leaf_rows, 0 | 16 | 63 | 78);
            Document {
                key: key.into_bytes(),
                seq,
                value: live.then_some(JsonValue::Int64(i as i64)),
            }
        })
        .collect();
    let options = TableOptions {
        max_leaf_rows,
        ..TableOptions::default()
    };
    let mut writer = TableWriter::create_with_options(&path, options).unwrap();
    writer.append(&docs).unwrap();
    writer.finish().unwrap();

    let table = Table::open(&path, Some(Arc::new(BlockCache::new(1 << 20, 1)))).unwrap();
    assert_eq!(table.leaves().len(), 4);
    for key in [b"0".as_slice(), b"z"] {
        assert!(table.lookup_key(key).unwrap().is_none());
        assert!(table.get_document(key).unwrap().is_none());
    }
    for leaf in table.leaves() {
        assert!(leaf.lookup_key(b"0").unwrap().is_none());
        assert!(leaf.lookup_key(b"z").unwrap().is_none());
        assert_eq!(leaf.key_seq_bytes_read(), 0);
    }
    for (i, doc) in docs.iter().enumerate() {
        let leaf_index = i / max_leaf_rows;
        let leaf = &table.leaves()[leaf_index];
        let ordinal = i % max_leaf_rows;
        let hit = LookupHit {
            ordinal,
            seq: doc.seq,
            live: doc.value.is_some(),
        };
        assert_eq!(leaf.lookup_key(&doc.key).unwrap(), Some(hit), "row {i}");
        assert_eq!(table.lookup_key(&doc.key).unwrap(), Some((leaf_index, hit)));
        let actual = table.get_document(&doc.key).unwrap();
        match (&doc.value, actual) {
            (Some(expected), Some(actual)) => assert!(actual.semantic_eq(expected), "row {i}"),
            (None, None) => {}
            _ => panic!("liveness mismatch at row {i}"),
        }
        if i + 1 < docs.len() {
            let key = format!("at://did:plc:test/app.bsky.feed.post/{:05}", i * 2 + 1);
            assert!(leaf.lookup_key(key.as_bytes()).unwrap().is_none());
            assert!(table.lookup_key(key.as_bytes()).unwrap().is_none());
            assert!(table.get_document(key.as_bytes()).unwrap().is_none());
        }
    }
    for leaf in table.leaves() {
        assert_eq!(
            leaf.key_seq_bytes_read(),
            leaf.zero.key_seq_block_bytes() as u64
        );
        let begin = leaf.zero.first_pos as usize;
        for (row, doc) in leaf
            .rows()
            .unwrap()
            .iter()
            .zip(&docs[begin..begin + leaf.zero.row_count])
        {
            assert_eq!(row.key, doc.key);
            assert_eq!(row.seq, doc.seq);
            assert_eq!(row.live, doc.value.is_some());
        }
    }
}

#[test]
fn tunable_leaf_granularity_preserves_documents_and_vectors() {
    let dir = tempfile::tempdir().unwrap();
    let sizes = [1, 17, 256, 4096, 15000, 32768, MAX_LEAF_ROWS_LIMIT];
    let docs: Vec<_> = (0..=MAX_LEAF_ROWS_LIMIT as u32)
        .map(|i| {
            let s = if i % 2 == 0 { "even" } else { "odd" };
            let value = format!(r#"{{"n":{i},"s":"{s}"}}"#);
            document(i, u64::from(i), (i % 23 != 0).then_some(value.as_str()))
        })
        .collect();
    let write_run = |path: &Path, docs: &[Document], max_leaf_rows| {
        let options = TableOptions {
            max_leaf_rows,
            ..TableOptions::default()
        };
        let mut writer = TableWriter::create_with_options(path, options).unwrap();
        writer.append(docs).unwrap();
        writer.finish().unwrap();
        Table::open(path, None).unwrap()
    };
    let mid = docs.len() / 2 + 73;
    let first = write_run(&dir.path().join("first"), &docs[..mid], 256);
    let second = write_run(&dir.path().join("second"), &docs[mid..], 4096);
    let verify = |table: &Table, cap: usize, expected: &[Document]| {
        assert_eq!(table.leaves().len(), expected.len().div_ceil(cap));
        let (lo, hi) = (cap.saturating_sub(10) as i64, (cap + 10) as i64);
        let (mut expected_selected, mut selected) = (Vec::new(), Vec::new());
        let (mut expected_counts, mut counts) = (
            std::collections::BTreeMap::new(),
            std::collections::BTreeMap::new(),
        );
        for (index, (leaf, chunk)) in table.leaves().iter().zip(expected.chunks(cap)).enumerate() {
            let start = index * cap;
            assert_eq!(leaf.zero.row_count, chunk.len());
            assert_eq!(leaf.zero.first_pos, start as u64);
            let rows: Vec<_> = (0..chunk.len()).collect();
            for (ordinal, (actual, doc)) in leaf
                .assemble(&rows)
                .unwrap()
                .into_iter()
                .zip(chunk)
                .enumerate()
            {
                assert_eq!(doc.value.is_some(), leaf.zero.is_live(ordinal));
                match (actual, &doc.value) {
                    (Some(actual), Some(expected)) => {
                        assert!(actual.semantic_eq(expected));
                        let i = start + ordinal;
                        let group = if i.is_multiple_of(2) { "even" } else { "odd" };
                        *expected_counts.entry(group.to_owned()).or_insert(0) += 1;
                        if (lo..=hi).contains(&(i as i64)) {
                            expected_selected.push(i);
                        }
                    }
                    (None, None) => {}
                    _ => panic!("document liveness changed"),
                }
            }
            let filter = leaf
                .filter_int64(&[field("n")], Some(lo), Some(hi))
                .unwrap();
            selected.extend(filter.into_iter().map(|row| start + usize::from(row)));
            leaf.aggregate_str_counts(&[field("s")], true, None, &mut |key, count| {
                *counts.entry(key.unwrap().to_owned()).or_insert(0) += count;
            })
            .unwrap();
        }
        assert_eq!(selected, expected_selected);
        assert_eq!(counts, expected_counts);
    };
    for size in sizes {
        let docs = if size == 1 { &docs[..3] } else { &docs };
        let table = write_run(&dir.path().join(format!("flush-{size}")), docs, size);
        verify(&table, size, docs);
        if size != 1 {
            let output = dir.path().join(format!("compact-{size}"));
            let options = TableOptions {
                max_leaf_rows: size,
                ..TableOptions::default()
            };
            compact_with_options(&[&first, &second], &output, options).unwrap();
            verify(&Table::open(output, None).unwrap(), size, docs);
        }
    }
    for max_leaf_rows in [0, MAX_LEAF_ROWS_LIMIT + 1] {
        let path = dir.path().join("invalid-size");
        let options = TableOptions {
            max_leaf_rows,
            ..TableOptions::default()
        };
        assert!(matches!(
            TableWriter::create_with_options(&path, options.clone()),
            Err(crate::Error::InvalidConfig(_))
        ));
        assert!(matches!(
            compact_with_options(&[&first], &path, options),
            Err(crate::Error::InvalidConfig(_))
        ));
        assert!(!path.exists());
    }
}

#[test]
fn analytical_scans_do_not_read_key_seq_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("analytical.amax");
    let docs = [
        document(0, 2, Some(r#"{"n":1,"s":"alpha"}"#)),
        document(1, 1, None),
        document(2, 3, Some(r#"{"n":4,"s":"alpha"}"#)),
    ];
    write(&path, &docs, DEFAULT_MAX_DYNAMIC_PATHS);
    let cache = Arc::new(BlockCache::new(1 << 20, 1));
    let table = Table::open(&path, Some(Arc::clone(&cache))).unwrap();
    let leaf = &table.leaves()[0];
    assert!(leaf.zero.key_seq_block_bytes() > 0);
    assert_eq!(leaf.zero.live_rows, 2);
    assert_eq!(leaf.key_seq_bytes_read(), 0);
    assert_eq!(cache.used_bytes(), 0);
    let check_scan = |leaf: &Leaf| {
        let mut groups = Vec::new();
        leaf.aggregate_str_counts(&[field("s")], true, None, &mut |key, count| {
            groups.push((key.map(str::to_owned), count));
        })
        .unwrap();
        assert_eq!(groups, [(Some("alpha".to_owned()), 2)]);
        assert_eq!(
            leaf.filter_int64(&[field("n")], Some(4), None).unwrap(),
            [2]
        );
        assert_eq!(leaf.key_seq_bytes_read(), 0);
        assert!(
            leaf.zero
                .columns
                .iter()
                .enumerate()
                .any(|(id, _)| leaf.column_bytes_read(id) > 0)
        );
    };
    check_scan(leaf);
    assert!(leaf.lookup_key(&docs[0].key).unwrap().unwrap().live);
    assert_eq!(
        leaf.key_seq_bytes_read(),
        leaf.zero.key_seq_block_bytes() as u64
    );

    // A corrupt key block cannot affect open or a scan, but must fail lookup.
    let (_, header, data) = v5_header(&path);
    let directory = header.last_chunk::<16>().unwrap();
    let key_offset = data + u64::from_le_bytes(directory[..8].try_into().unwrap());
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let mut codec = [0];
    file.read_exact_at(&mut codec, key_offset).unwrap();
    file.write_all_at(&[codec[0] ^ 1], key_offset).unwrap();
    let table = Table::open(&path, None).unwrap();
    check_scan(&table.leaves()[0]);
    assert!(matches!(
        table.lookup_key(&docs[0].key),
        Err(crate::Error::Corruption(_))
    ));
}

fn astrsc03_documents() -> [Document; 4] {
    [
        document(
            1,
            11,
            Some(r#"{"a":["x",{"v":7},"y",{}],"b":[[],[0,1],[],[2]],"kept":5}"#),
        ),
        document(2, 12, Some(r#"{"a":[{},{"v":0}],"b":[[3],[]],"kept":6}"#)),
        document(3, 13, Some(r#"{"a":[],"b":[[]]}"#)),
        document(4, 14, None),
    ]
}

#[test]
fn ad_nested_arrays_empty_rows_sparse_unions_and_all_depths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ad");
    let mut docs = vec![
        document(
            1,
            1,
            Some(r#"{"a":[1,2,3],"b":[[],[7],[],[8,9]],"c":[[[1,2],[]],[],[[3]]]}"#),
        ),
        document(2, 2, Some(r#"{"a":[],"b":[[]],"c":[[],[[]],[]]}"#)),
        document(3, 3, Some(r#"{"a":[null,true,0],"b":[],"c":[]}"#)),
        document(4, 4, None),
        document(5, 5, Some(r#"{"u":["first",{"f":0},null,"last",{"f":1}]}"#)),
    ];
    let mut union = vec![JsonValue::Null; 100_001];
    union[0] = JsonValue::Str("first".into());
    union[50_000] = json(r#"{"f":42}"#);
    union[100_000] = JsonValue::Str("last".into());
    docs.push(Document {
        key: 6u32.to_be_bytes().to_vec(),
        seq: 6,
        value: Some(JsonValue::Object(vec![(
            "u".into(),
            JsonValue::Array(union),
        )])),
    });
    write(&path, &docs, 128);
    assert_eq!(&std::fs::read(&path).unwrap()[..8], b"ASTRSC05");
    let table = Table::open(path, None).unwrap();
    let leaf = &table.leaves()[0];
    let u = [field("u"), PathStep::Each];
    let col = leaf.zero.typed_variant(&u, VariantTag::Str).unwrap();
    let (raw, wire) = leaf.column_structure_bytes(col).unwrap();
    assert!(raw < 64 && wire < 64, "AD raw {raw} B, wire {wire} B");
    let sparse = leaf.read_column(col).unwrap();
    assert_eq!(
        sparse
            .row(5)
            .map(|(coords, _)| coords[0])
            .collect::<Vec<_>>(),
        [0, 100_000]
    );
    let rows: Vec<_> = (0..docs.len()).collect();
    for (doc, actual) in docs.iter().zip(leaf.assemble(&rows).unwrap()) {
        match (&doc.value, actual) {
            (Some(expected), Some(actual)) => assert!(actual.semantic_eq(expected)),
            (None, None) => {}
            pair => panic!("{pair:?}"),
        }
    }

    for depth in 1..=128 {
        let mut column = Column::new(depth);
        let origin = vec![0; usize::from(depth)];
        let mut far = vec![100_000; usize::from(depth)];
        far[usize::from(depth) - 1] = u32::MAX - 1;
        column.push(2, &origin, Cell::Null);
        column.push(2, &far, Cell::Null);
        column.push(7, &origin, Cell::Null);
        let page = codec::encode(
            &column,
            10,
            depth + 1,
            Some(VariantTag::Null),
            LevelEncoding::ArrayDelimiter,
            ValueEncoding::Legacy,
        )
        .unwrap();
        let decoded = codec::decode(
            &page.bytes,
            codec::DecodePage {
                rows: 10,
                max_def: depth + 1,
                max_rep: depth,
                kind: Some(VariantTag::Null),
                encoding: page.encoding,
                count: 3,
                raw_size: page.raw_size,
                levels: LevelEncoding::ArrayDelimiter,
            },
        )
        .unwrap();
        assert_eq!(decoded.offsets, [0, 0, 0, 2, 2, 2, 2, 2, 3, 3, 3]);
        assert_eq!(decoded.boxed().coordinates, column.coordinates);
    }
}

#[test]
fn ad_corrupt_runs_are_rejected() {
    use super::wire::{put_bytes, put_var};
    use crate::Error;

    for (reason, runs) in [
        ("missing row terminator", vec![(3, 1)]),
        ("too few rows", vec![(3, 1), (0, 1)]),
        ("too many rows", vec![(3, 1), (0, u64::MAX)]),
        ("symbols after the last row", vec![(3, 1), (0, 2), (2, 1)]),
        ("invalid symbol", vec![(4, 1), (0, 2)]),
        ("zero-length run", vec![(2, 0), (3, 1), (0, 2)]),
        (
            "oversized coordinate run",
            vec![(2, u64::MAX), (3, 1), (0, 2)],
        ),
        (
            "outer coordinate overflow",
            vec![(1, u64::from(u32::MAX)), (1, 1), (3, 1), (0, 2)],
        ),
        (
            "present coordinate overflow",
            vec![(2, u64::from(u32::MAX)), (3, 1), (0, 2)],
        ),
        ("excess values", vec![(3, u64::from(u32::MAX)), (0, 2)]),
        ("missing value", vec![(0, 2)]),
    ] {
        let mut levels = Vec::new();
        for (sym, length) in runs {
            levels.push(sym);
            put_var(&mut levels, length);
        }
        // Use valid frame lengths, metadata, values and CRC so these failures
        // exercise the AD automaton itself.
        let mut bytes = Vec::new();
        put_var(&mut bytes, levels.len() as u64);
        bytes.push(0);
        put_bytes(&mut bytes, &levels);
        bytes.extend_from_slice(&[0, 0, 0]); // Empty LevelsOnly value frame.
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
        let decoded = codec::decode(
            &bytes,
            codec::DecodePage {
                rows: 2,
                max_def: 3,
                max_rep: 2,
                kind: Some(VariantTag::Null),
                encoding: Encoding::LevelsOnly,
                count: 1,
                raw_size: levels.len(),
                levels: LevelEncoding::ArrayDelimiter,
            },
        );
        assert!(
            matches!(decoded, Err(Error::Corruption(_))),
            "{reason}: {decoded:?}"
        );
    }
}

#[test]
fn reconcile_fully_shadowed_leaf_reads_no_columns_even_when_corrupt() {
    let dir = tempfile::tempdir().unwrap();
    let clean = dir.path().join("clean");
    let corrupt = dir.path().join("corrupt");
    let path = [field("s")];
    let int = [field("n")];
    let docs: Vec<_> = (0..6)
        .map(|key| document(key, 1, Some(r#"{"s":"disk","n":20}"#)))
        .collect();
    let mut writer = TableWriter::create(&clean, 32).unwrap();
    writer.append(&docs[..3]).unwrap();
    writer.append(&docs[3..]).unwrap();
    writer.finish().unwrap();
    let pristine = Table::open(&clean, None).unwrap();
    std::fs::copy(&clean, &corrupt).unwrap();
    let leaf0 = &pristine.leaves()[0];
    let col = leaf0.zero.typed_variant(&path, VariantTag::Str).unwrap();
    let offset = leaf0.zero.columns[col].offset;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&corrupt)
        .unwrap();
    let mut byte = [0];
    file.read_exact_at(&mut byte, offset).unwrap();
    file.write_all_at(&[byte[0] ^ 0xff], offset).unwrap();
    let damaged = Table::open(corrupt, None).unwrap();
    let mem = MemComponent::new(vec![
        document(2, 2, Some(r#"{"s":"disk","n":2}"#)),
        document(1, 2, None),
        document(0, 2, Some(r#"{"s":"updated","n":30}"#)),
    ]);
    let clean_runs = [&pristine];
    let corrupt_runs = [&damaged];
    let eager = ComponentStack::new(Some(&mem), &clean_runs);
    let lazy = ComponentStack::new(Some(&mem), &corrupt_runs);

    macro_rules! check {
        ($op:ident($($arg:expr),+)) => {{
            leaf0.reset_read_stats();
            let (actual, stats) = lazy.$op($($arg,)+ ReconcileMode::LazyBatched).unwrap();
            let (expected, eager_stats) = eager.$op($($arg,)+ ReconcileMode::EagerCursor).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(stats, ReconcileStats {
                total_disk_leaves: 2,
                fully_shadowed_leaves: 1,
                disjoint_fast_leaves: 1,
                surviving_disk_rows: 3,
                skipped_disk_rows: 3,
                surviving_mem_rows: 2,
            });
            assert_eq!(eager_stats.fully_shadowed_leaves, 0);
            let skipped = &damaged.leaves()[0];
            for id in 0..skipped.zero.columns.len() {
                assert_eq!(skipped.column_bytes_read(id), 0, "projected column {id}");
            }
            for id in 0..skipped.zero.shared_bucket_count() {
                assert_eq!(skipped.shared_bucket_bytes_read(id), 0, "bucket {id}");
            }
            assert!(leaf0.column_bytes_read(col) > 0);
        }};
    }
    check!(aggregate_str_counts(&path, true));
    check!(count_distinct_str(&path));
    check!(filter_int64_and_count_nonempty_str(
        &int,
        Some(10),
        None,
        &path
    ));
    check!(count_rows_containing_str(&path, "disk"));
    check!(count_union_variants(
        &path,
        &[VariantTag::Str, VariantTag::Object]
    ));

    assert!(matches!(
        lazy.count_distinct_str(&path, ReconcileMode::EagerCursor),
        Err(crate::Error::Corruption(_))
    ));
}

#[test]
fn reconcile_disjoint_leaves_never_read_key_sequence_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let tables = [0, 200].map(|start| {
        let path = dir.path().join(start.to_string());
        let docs: Vec<_> = (start..start + 100)
            .map(|key| document(key, key as u64, Some(r#"{"s":"live"}"#)))
            .collect();
        write(&path, &docs, 16);
        Table::open(path, None).unwrap()
    });
    let runs = [&tables[0], &tables[1]];
    let stack = ComponentStack::new(None, &runs);
    let path = [field("s")];
    let (counts, stats) = stack
        .count_union_variants(&path, &[VariantTag::Str], ReconcileMode::LazyBatched)
        .unwrap();
    assert_eq!(counts, [200]);
    assert_eq!(stats.total_disk_leaves, 2);
    assert_eq!(stats.disjoint_fast_leaves, 2);
    for table in &tables {
        let leaf = &table.leaves()[0];
        assert!(leaf.zero.key_seq_block_bytes() > 0);
        assert_eq!(leaf.key_seq_bytes_read(), 0);
        assert!((0..leaf.zero.columns.len()).all(|id| leaf.column_bytes_read(id) == 0));
    }

    let (eager, stats) = stack
        .count_union_variants(&path, &[VariantTag::Str], ReconcileMode::EagerCursor)
        .unwrap();
    assert_eq!(eager, counts);
    assert_eq!(stats.disjoint_fast_leaves, 0);
    assert!(
        tables
            .iter()
            .all(|table| table.leaves()[0].key_seq_bytes_read() > 0)
    );

    // A bitmap change after stack construction disables only the affected fast path.
    tables[0].bitmap().mark_deleted(63).unwrap();
    for table in &tables {
        table.leaves()[0].reset_read_stats();
    }
    let (counts, stats) = stack
        .count_union_variants(&path, &[VariantTag::Str], ReconcileMode::LazyBatched)
        .unwrap();
    assert_eq!(counts, [199]);
    assert_eq!(stats.disjoint_fast_leaves, 1);
    assert_eq!(stats.skipped_disk_rows, 1);
    assert!(tables[0].leaves()[0].key_seq_bytes_read() > 0);
    assert_eq!(tables[1].leaves()[0].key_seq_bytes_read(), 0);
}

#[test]
fn reconcile_four_components_match_compaction_for_queries_and_documents() {
    let dir = tempfile::tempdir().unwrap();
    let red = r#"{"subject":{"uri":"abc"},"list":["en","en",null],"matrix":[[3,"hot"],[],[8]],"tag":"red","tag":"duplicate"}"#;
    let blue = r#"{"subject":"did:blue","list":["fr","en"],"matrix":[["",4]],"tag":"blue"}"#;
    let green =
        r#"{"subject":"did:green","list":[],"matrix":[[9,{"deep":true}],["cool"]],"tag":null}"#;
    let white = r#"{"subject":{},"list":["雪"],"matrix":[[],[2,"hot"]],"tag":""}"#;
    let runs = [
        vec![
            document(0, 1, Some(red)),
            document(1, 1, Some(blue)),
            document(2, 6, Some(green)),
            document(3, 3, Some(red)),
            document(4, 4, Some(blue)),
            document(6, 3, Some(white)),
            document(8, 1, Some(red)),
            document(9, 1, Some(red)),
        ],
        vec![
            document(1, 2, Some(green)),
            document(2, 5, Some(white)),
            document(3, 4, Some(blue)),
            document(4, 4, None),
            document(5, 4, Some(white)),
            document(7, 4, Some(red)),
        ],
        vec![
            document(0, 2, Some(blue)),
            document(3, 4, Some(green)),
            document(4, 4, Some(white)),
            document(6, 4, Some(red)),
            document(7, 6, None),
            document(9, 2, Some(white)),
        ],
    ];
    let tables: Vec<_> = runs
        .iter()
        .enumerate()
        .map(|(i, docs)| {
            let path = dir.path().join(format!("run-{i}"));
            // The first run admits its dynamic paths. Other runs spill.
            let mut writer = TableWriter::create(&path, if i == 0 { 32 } else { 2 }).unwrap();
            writer.append(&docs[..4]).unwrap();
            writer.append(&docs[4..]).unwrap();
            writer.finish().unwrap();
            Table::open(path, None).unwrap()
        })
        .collect();
    assert!(
        tables[1].leaves()[0]
            .zero
            .shared_buckets
            .iter()
            .any(|bucket| bucket.wire_size > 0)
    );
    // A bitmap tombstone at seq 4 wins against another live version at seq 4.
    tables[1].bitmap().mark_deleted(2).unwrap();
    // Key 6's higher-sequence disk version invalidates the preceding live row.
    tables[2].bitmap().mark_deleted(3).unwrap();

    let mem_winners = [
        document(0, 8, Some(red)),
        document(5, 4, None),
        document(9, 2, Some(green)),
        document(10, 7, Some(blue)),
    ];
    let mut docs = vec![
        document(5, 4, Some(red)),
        document(9, 2, Some(red)),
        document(0, 7, Some(white)),
    ];
    docs.extend(mem_winners.iter().cloned());
    docs.push(document(5, 4, Some(white)));
    let mem = MemComponent::from(docs.as_slice());
    assert_eq!(mem.len(), 4);
    assert_eq!(mem.min_key(), Some(mem_winners[0].key.as_slice()));
    assert_eq!(mem.max_key(), Some(mem_winners[3].key.as_slice()));
    assert!(!mem.lookup_key(&mem_winners[1].key).unwrap().live);

    let mem_path = dir.path().join("mem-as-disk");
    write(&mem_path, &mem_winners, 2);
    let compact_path = dir.path().join("compacted");
    let disk_mem = Table::open(mem_path, None).unwrap();
    let refs: Vec<_> = tables.iter().collect();
    let stack = ComponentStack::new(Some(&mem), &refs);
    let mut sources = refs.clone();
    sources.push(&disk_mem);
    compact(&sources, &compact_path, 64).unwrap();
    let compacted = Table::open(compact_path, None).unwrap();
    let leaf = &compacted.leaves()[0];

    let tag = [field("tag")];
    let list = [field("list"), PathStep::Each];
    let matrix = [field("matrix"), PathStep::Each, PathStep::Each];
    let subject = [field("subject")];
    let kinds = [VariantTag::Object, VariantTag::Str, VariantTag::Null];
    let mut aggregate = std::collections::BTreeMap::new();
    leaf.aggregate_str_counts(&tag, true, None, &mut |key, count| {
        *aggregate.entry(key.map(str::to_owned)).or_insert(0) += count;
    })
    .unwrap();
    let mut distinct = std::collections::BTreeSet::new();
    leaf.visit_distinct_str(&matrix, &mut |s| {
        distinct.insert(s.to_owned());
    })
    .unwrap();
    let filter = leaf.filter_int64(&matrix, Some(3), Some(8)).unwrap();

    for mode in [ReconcileMode::LazyBatched, ReconcileMode::EagerCursor] {
        assert_eq!(
            stack.aggregate_str_counts(&tag, true, mode).unwrap().0,
            aggregate
        );
        assert_eq!(
            stack.count_distinct_str(&matrix, mode).unwrap().0,
            distinct.len()
        );
        assert_eq!(
            stack
                .filter_int64_and_count_nonempty_str(&matrix, Some(3), Some(8), &matrix, mode)
                .unwrap()
                .0,
            leaf.count_nonempty_str_selected(&matrix, &filter).unwrap(),
        );
        assert_eq!(
            stack
                .count_rows_containing_str(&list, "en", mode)
                .unwrap()
                .0,
            leaf.count_rows_containing_str(&list, "en", None).unwrap(),
        );
        assert_eq!(
            stack
                .count_union_variants(&subject, &kinds, mode)
                .unwrap()
                .0,
            kinds.map(|kind| leaf.count_variant(&subject, kind).unwrap()),
        );
        assert_eq!(
            stack.count_union_variants(&matrix, &kinds, mode).unwrap().0,
            kinds.map(|kind| leaf.count_variant(&matrix, kind).unwrap()),
        );
    }

    fn assert_value(actual: Option<JsonValue>, expected: Option<JsonValue>) {
        match (actual, expected) {
            (Some(actual), Some(expected)) => {
                assert!(actual.semantic_eq(&expected), "{actual:?} != {expected:?}")
            }
            (actual, expected) => assert_eq!(actual, expected),
        }
    }
    for k in 0u32..12 {
        let key = k.to_be_bytes();
        let actual = stack.get_document(&key).unwrap();
        if [3, 4, 5, 6, 7, 11].contains(&k) {
            assert!(actual.is_none(), "key {k} must be absent");
        }
        assert_value(actual, compacted.get_document(&key).unwrap());
    }
    let rows = leaf.rows().unwrap();
    let ordinals: Vec<_> = (0..rows.len()).collect();
    let expected = leaf.assemble(&ordinals).unwrap();
    let actual = stack.assemble_all().unwrap();
    assert_eq!(actual.len(), rows.len());
    for ((actual, row), value) in actual.into_iter().zip(rows).zip(expected) {
        assert_eq!(
            (actual.key, actual.seq, actual.value.is_some()),
            (row.key, row.seq, row.live)
        );
        assert_value(actual.value, value);
    }
}

fn v5_header(path: &Path) -> (Vec<u8>, Vec<u8>, u64) {
    let file = std::fs::read(path).unwrap();
    assert_eq!(&file[..8], b"ASTRSC05");
    let wire = u32::from_le_bytes(file[16..20].try_into().unwrap()) as usize;
    let raw = u32::from_le_bytes(file[20..24].try_into().unwrap()) as usize;
    let end = 24 + wire;
    let header = super::wire::unframe(&file[24..end], raw).unwrap();
    (file, header, end as u64)
}

fn noisy_string(len: usize, mut state: u32) -> String {
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            char::from(32 + (state % 95) as u8)
        })
        .collect()
}

#[test]
fn megapage_tolerance_has_exact_layout_and_rejects_overlapping_slices() {
    const PAGE: usize = 4096;
    let temp = tempfile::tempdir().unwrap();
    for (physical_page_size, empty_page_tolerance) in [
        (2048, 0.25),
        (8193, 0.25),
        (2 << 20, 0.25),
        (PAGE, f64::NAN),
        (PAGE, 1.01),
    ] {
        let invalid = TableOptions {
            packing: PackingOptions {
                physical_page_size,
                empty_page_tolerance,
            },
            ..TableOptions::default()
        };
        assert!(matches!(
            TableWriter::create_with_options(temp.path().join("invalid"), invalid),
            Err(crate::Error::InvalidConfig(_))
        ));
    }
    let docs = [Document {
        key: b"a".to_vec(),
        seq: 7,
        value: Some(JsonValue::Object(
            [900, 4900, 3700, 3700, 2000, 1000, 500, 250, 200, 100]
                .into_iter()
                .enumerate()
                .map(|(i, len)| {
                    (
                        format!("field{i}"),
                        JsonValue::Str(noisy_string(len, 50 + i as u32)),
                    )
                })
                .collect(),
        )),
    }];
    let mut measurements = Vec::new();
    for tolerance in [0.0, 0.25, 1.0] {
        let path = temp.path().join(format!("packing-{tolerance}"));
        let mut writer = TableWriter::create_with_options(
            &path,
            TableOptions {
                packing: PackingOptions {
                    physical_page_size: PAGE,
                    empty_page_tolerance: tolerance,
                },
                max_dynamic_paths: 7,
                ..TableOptions::default()
            },
        )
        .unwrap();
        writer.append(&docs).unwrap();
        writer.finish().unwrap();

        let table = Table::open(&path, None).unwrap();
        let leaf = &table.leaves()[0];
        let (file, raw, data) = v5_header(&path);
        let mut columns: Vec<_> = leaf
            .zero
            .columns
            .iter()
            .enumerate()
            .filter(|(_, col)| col.wire_size > 0)
            .collect();
        columns.sort_unstable_by_key(|&(_, col)| col.offset);
        let mut expected_order = columns.clone();
        expected_order.sort_unstable_by_key(|&(id, col)| (std::cmp::Reverse(col.wire_size), id));
        assert_eq!(
            columns.iter().map(|&(id, _)| id).collect::<Vec<_>>(),
            expected_order.iter().map(|&(id, _)| id).collect::<Vec<_>>()
        );
        assert!(
            columns
                .windows(2)
                .any(|pair| pair[0].1.wire_size == pair[1].1.wire_size)
        );
        assert!(columns[0].1.wire_size > PAGE);
        let mut cursor = data;
        let mut padding = 0;
        for &(id, col) in &columns {
            let available = (PAGE - cursor as usize % PAGE) % PAGE;
            let limit = (PAGE as f64 * tolerance) as usize;
            let aligned = available != 0 && available <= limit && available < col.wire_size;
            let gap = if aligned { available as u64 } else { 0 };
            assert_eq!(
                col.offset,
                cursor + gap,
                "tolerance {tolerance}, column {id}"
            );
            assert!(
                file[cursor as usize..col.offset as usize]
                    .iter()
                    .all(|&b| b == 0)
            );
            padding += gap;
            assert_eq!(
                leaf.column_physical_pages(id),
                (col.offset as usize % PAGE + col.wire_size).div_ceil(PAGE)
            );
            cursor = col.offset + col.wire_size as u64;
        }
        assert_eq!(table.padding_bytes(), padding);
        assert_eq!(table.physical_page_size(), PAGE);
        assert!(
            table
                .get_document(b"a")
                .unwrap()
                .unwrap()
                .semantic_eq(docs[0].value.as_ref().unwrap())
        );
        measurements.push((padding, table.cross_page_split_columns(), file.len()));

        if tolerance == 0.25 {
            use super::wire::{Input, frame_uncompressed};
            let mut input = Input(&raw[20..]);
            input.u64().unwrap(); // first row
            input.u32().unwrap(); // row count
            input.u32().unwrap(); // live rows
            input.bytes().unwrap();
            input.bytes().unwrap();
            let n = input.u32().unwrap();
            for _ in 0..n {
                input.path().unwrap();
                input.byte().unwrap();
            }
            let directory = raw.len() - input.0.len();
            let shared = leaf
                .zero
                .shared_buckets
                .iter()
                .find(|bucket| bucket.wire_size != 0)
                .unwrap();
            let (a, first) = columns[0];
            let (b, _) = columns[1];
            let (small, _) = columns
                .iter()
                .rfind(|(_, col)| col.wire_size as u64 <= file.len() as u64 - shared.offset)
                .unwrap();
            let corrupt = [
                (directory + b * 40, first.offset - data + 1, "overlapping"),
                (directory + small * 40, shared.offset - data, "overlapping"),
                (raw.len() - 16, first.offset - data, "overlapping"),
                (directory + a * 40, u64::MAX, "outside leaf"),
            ];
            for (i, (at, relative, message)) in corrupt.into_iter().enumerate() {
                let mut modified = raw.clone();
                modified[at..at + 8].copy_from_slice(&relative.to_le_bytes());
                let mut invalid_file = file.clone();
                invalid_file[24..data as usize].copy_from_slice(&frame_uncompressed(&modified));
                let bad = temp.path().join(format!("bad-{i}"));
                std::fs::write(&bad, invalid_file).unwrap();
                let error = Table::open(&bad, None)
                    .err()
                    .expect("corrupt header opened");
                assert!(
                    matches!(&error, crate::Error::Corruption(msg) if msg.contains(message)),
                    "corruption {i}: {error}"
                );
            }
        }
    }
    let [
        (p0, splits0, bytes0),
        (p25, _, _),
        (p100, splits100, bytes100),
    ] = measurements[..]
    else {
        unreachable!();
    };
    assert_eq!(p0, 0);
    assert!(p25 > 0 && p100 > p25);
    assert!(splits0 > 0);
    assert_eq!(splits100, 0);
    assert_eq!(bytes100 - bytes0, p100 as usize);
}

#[test]
fn sparse_multicolumn_prefetch_and_assembly_coalesce_exact_spans() {
    use crate::ReadOrigin;

    let temp = tempfile::tempdir().unwrap();
    let docs: Vec<_> = (0..50u32)
        .map(|i| Document {
            key: i.to_be_bytes().to_vec(),
            seq: u64::from(i) + 1,
            value: Some(JsonValue::Object(vec![(
                format!("sparse_{i:02}"),
                JsonValue::Str(noisy_string(55, i + 1)),
            )])),
        })
        .collect();
    let mut calls = Vec::new();
    for size in [0, 16384] {
        let path = temp.path().join(format!("sparse-{size}"));
        let mut writer = TableWriter::create_with_options(
            &path,
            TableOptions {
                packing: PackingOptions {
                    physical_page_size: size,
                    ..PackingOptions::default()
                },
                ..TableOptions::default()
            },
        )
        .unwrap();
        writer.append(&docs).unwrap();
        writer.finish().unwrap();
        let cache = Arc::new(BlockCache::new(1 << 20, 16));
        let table = Table::open(&path, Some(cache)).unwrap();
        let leaf = &table.leaves()[0];
        let cols: Vec<_> = (0..leaf.zero.columns.len()).rev().collect();
        assert_eq!(cols.len(), 51);

        table.reset_pread_count();
        for &id in &cols {
            leaf.read_column(id).unwrap();
        }
        assert_eq!(table.pread_count(), cols.len() as u64);
        table.clear_cache();
        table.reset_pread_count();

        let mut repeated = cols.clone();
        repeated.extend_from_slice(&cols[..3]);
        leaf.prefetch_columns(&repeated, ReadOrigin::Query).unwrap();
        let preads = table.pread_count();
        calls.push(preads);
        if size != 0 {
            let first = leaf
                .zero
                .columns
                .iter()
                .map(|meta| meta.offset)
                .min()
                .unwrap();
            let end = leaf
                .zero
                .columns
                .iter()
                .map(|meta| meta.offset + meta.wire_size as u64)
                .max()
                .unwrap();
            assert_eq!(first / size as u64, (end - 1) / size as u64);
            assert_eq!((preads, table.pread_bytes()), (1, end - first));
        }
        leaf.prefetch_columns(&cols, ReadOrigin::Query).unwrap();
        assert_eq!(table.pread_count(), preads, "all columns are cached");

        // Assembly uses each decoded frame once even without an external cache.
        let cold = Table::open(&path, None).unwrap();
        cold.reset_pread_count();
        let rows: Vec<_> = (0..docs.len()).collect();
        let assembled = cold.leaves()[0].assemble(&rows).unwrap();
        assert_eq!(cold.pread_count(), preads);
        for (actual, expected) in assembled.into_iter().zip(&docs) {
            assert!(
                actual
                    .unwrap()
                    .semantic_eq(expected.value.as_ref().unwrap())
            );
        }
    }
    assert!(calls[0] >= 5 * calls[1], "{calls:?}");
}

#[test]
fn shared_cache_confiscation_bounds_concurrent_reads_and_releases_failed_leaves() {
    use std::sync::Barrier;
    use std::thread;

    use crate::{Error, ReadOrigin, cache::CachedBlock};

    const CAPACITY: usize = 1 << 20;
    let cache = Arc::new(BlockCache::with_ghost(CAPACITY, 16, 64 << 10));
    let block = CachedBlock::Column(Arc::new(vec![0; 4096]));
    for offset in 0..2048 {
        cache.insert((1, 0, offset), block.clone(), 4096);
    }
    assert!(cache.used_bytes() > CAPACITY * 9 / 10);

    let observed = Barrier::new(3);
    let dir = tempfile::tempdir().unwrap();
    let docs: Vec<_> = (0..12u32)
        .map(|row| Document {
            key: row.to_be_bytes().to_vec(),
            seq: u64::from(row) + 1,
            value: Some(JsonValue::Object(vec![(
                "text".into(),
                JsonValue::Str(noisy_string(60_000, row + 1)),
            )])),
        })
        .collect();
    let options = TableOptions {
        write_cache: Some(Arc::clone(&cache)),
        ..TableOptions::default()
    };

    thread::scope(|scope| {
        let mut lease = cache.confiscate(512 << 10).unwrap();
        lease.grow(128 << 10).unwrap();
        for reader in [2, 3] {
            let cache = &cache;
            let observed = &observed;
            let block = block.clone();
            scope.spawn(move || {
                // Observe the active writer lease before allowing it to drop.
                let (used, reserved, capacity) = cache.budget_usage();
                observed.wait();
                assert_eq!((reserved, capacity), (640 << 10, CAPACITY));
                assert!(used + reserved <= capacity);
                for offset in 0..4096 {
                    let key = (reader, 0, offset % 2048);
                    if cache.get(key, ReadOrigin::Query).is_none() {
                        cache.insert(key, block.clone(), 4096);
                    }
                    let (used, reserved, capacity) = cache.budget_usage();
                    assert_eq!(capacity, CAPACITY);
                    assert!(used + reserved <= capacity);
                }
            });
        }
        observed.wait();
        assert!(matches!(lease.grow(512 << 10), Err(Error::Exhausted)));
        assert_eq!(cache.confiscated_bytes(), 640 << 10);
        drop(lease);
        assert_eq!(cache.confiscated_bytes(), 0);

        let path = dir.path().join("written");
        let mut writer = TableWriter::create_with_options(&path, options.clone()).unwrap();
        writer.append(&docs).unwrap();
        assert_eq!(cache.confiscated_bytes(), 0);
        assert!(cache.peak_confiscated_bytes() >= 640 << 10);
        assert!(cache.confiscation_evictions() > 0);
        writer.finish().unwrap();
        assert!(Table::open(path, None).is_ok());

        // The first column has already reserved capacity by the time
        // the second, much larger one runs out of space.
        let oversized = Document {
            key: b"overflow".to_vec(),
            seq: 1,
            value: Some(JsonValue::Object(vec![
                ("a".into(), JsonValue::Str(noisy_string(9000, 37))),
                (
                    "z".into(),
                    JsonValue::Str(noisy_string(CAPACITY + 100_000, 41)),
                ),
            ])),
        };
        let failed = dir.path().join("failed");
        let mut writer = TableWriter::create_with_options(&failed, options).unwrap();
        let before = cache.confiscation_count();
        let abort = writer.append(&[oversized]);
        assert_eq!(cache.confiscation_count(), before + 1);
        assert_eq!(cache.confiscated_bytes(), 0);
        assert!(writer.finish().is_err());
        assert!(!failed.exists());
        assert!(matches!(abort, Err(Error::Exhausted)));
    });
    assert!(matches!(
        cache.confiscate(CAPACITY + 1),
        Err(Error::Exhausted)
    ));
    assert_eq!(cache.confiscated_bytes(), 0);
    assert!(cache.used_bytes() <= CAPACITY);
}

#[test]
fn sorted_key_batch_matches_point_lookups_at_restart_boundaries() {
    use super::key_seq::KeySeqBlock;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys.amax");
    let docs: Vec<_> = (0..1003)
        .map(|i| Document {
            key: format!("prefix/{:04}", 2 * i).into_bytes(),
            seq: [u64::MAX, 0, 1 << 63, 192, 191][i % 5],
            value: Some(JsonValue::Null),
        })
        .collect();
    write(&path, &docs, 8);
    let table = Table::open(path, None).unwrap();
    let leaf = &table.leaves()[0];
    let rows = leaf.rows().unwrap();
    let block = KeySeqBlock::decode(KeySeqBlock::encode(&rows).unwrap(), &leaf.zero).unwrap();
    let all: Vec<_> = (0..2008)
        .map(|i| format!("prefix/{i:04}").into_bytes())
        .collect();
    let key = |i: usize| all[i].as_slice();

    let mut dense = vec![b"".as_slice(), b"before"];
    for k in &all {
        dense.extend([k.as_slice(), k.as_slice(), k.as_slice()]);
    }
    dense.push(b"z");
    let batches = [
        vec![],
        vec![b"".as_slice(), b"0", b"z"],
        vec![
            key(30),
            key(31),
            key(32),
            key(32),
            key(33),
            key(62),
            key(64),
        ],
        vec![
            key(31),
            key(95),
            key(96),
            key(513),
            key(1664),
            key(1984),
            key(2004),
            key(2005),
        ],
        vec![key(2004), key(2004), key(2005), key(2007)],
        dense,
    ];
    for keys in batches {
        let point: Vec<_> = keys
            .iter()
            .enumerate()
            .filter_map(|(input, key)| {
                block
                    .lookup(key, rows.len())
                    .unwrap()
                    .map(|(row, seq)| (input, row, seq))
            })
            .collect();
        assert_eq!(block.lookup_sorted_batch(&keys, rows.len()).unwrap(), point);
        let point: Vec<_> = point
            .into_iter()
            .map(|(i, ordinal, seq)| {
                (
                    i,
                    LookupHit {
                        ordinal,
                        seq,
                        live: true,
                    },
                )
            })
            .collect();
        assert_eq!(leaf.lookup_sorted_keys(&keys).unwrap(), point);
    }
}

fn assembled_non_null(value: &JsonValue, path: &[PathStep]) -> bool {
    match path.split_first() {
        None => value != &JsonValue::Null,
        Some((PathStep::Field(name), tail)) => value
            .field(name)
            .is_some_and(|child| assembled_non_null(child, tail)),
        Some((PathStep::Each, tail)) => match value {
            JsonValue::Array(items) => items.iter().any(|child| assembled_non_null(child, tail)),
            _ => false,
        },
    }
}

fn assert_non_null_oracle(leaf: &Leaf, paths: &[&[PathStep]], bitmap_deletes: &[usize]) {
    let ordinals: Vec<_> = (0..leaf.zero.row_count).collect();
    let docs = leaf.assemble(&ordinals).unwrap();
    let selected = [0, 0, (leaf.zero.row_count - 1) as u16, 0];
    for rows in [None, Some(&selected[..]), Some(&[][..])] {
        let expected: Vec<_> = paths
            .iter()
            .map(|path| {
                docs.iter()
                    .enumerate()
                    .filter(|(row, doc)| {
                        rows.is_none_or(|rows| rows.contains(&(*row as u16)))
                            && !bitmap_deletes.contains(row)
                            && doc
                                .as_ref()
                                .is_some_and(|value| assembled_non_null(value, path))
                    })
                    .count()
            })
            .collect();
        assert_eq!(leaf.count_non_null_selected(paths, rows).unwrap(), expected);
    }
}

#[test]
fn non_null_counts_match_assembly_for_union_arrays_spills_and_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let docs = [
        document(
            0,
            1,
            Some(
                r#"{"flat":"","u":{},"arr":[null,{"n":0}],"grid":[[null,true],[],[{"n":null}]],"spill":{"value":2},"dup":null,"dup":1}"#,
            ),
        ),
        document(
            1,
            2,
            Some(
                r#"{"flat":null,"u":[],"arr":[],"grid":[[null],[]],"spill":{"value":null},"dup":[]}"#,
            ),
        ),
        document(
            2,
            3,
            Some(
                r#"{"flat":false,"u":"text","arr":[false,null],"grid":[[{"n":0}]],"spill":{"value":3}}"#,
            ),
        ),
        document(
            3,
            4,
            Some(
                r#"{"u":null,"arr":[null],"grid":[[null]],"spill":{"value":123456789012345678901.1234}}"#,
            ),
        ),
        document(
            4,
            5,
            Some(r#"{"flat":0,"u":4.5,"arr":[{}],"grid":[null,[[]]],"spill":{"value":-12}}"#),
        ),
        document(5, 6, None),
        document(6, 7, Some("null")),
    ];
    let paths: &[&[PathStep]] = &[
        &[],
        &[field("flat")],
        &[field("u")],
        &[field("arr")],
        &[field("arr"), PathStep::Each],
        &[field("arr"), PathStep::Each, field("n")],
        &[field("grid"), PathStep::Each],
        &[field("grid"), PathStep::Each, PathStep::Each],
        &[field("grid"), PathStep::Each, PathStep::Each, field("n")],
        &[field("spill"), field("value")],
        &[field("dup")],
        &[field("unknown")],
        &[field("u")],
    ];
    for limit in [0, 6, 64] {
        let path = dir.path().join(limit.to_string());
        write(&path, &docs, limit);
        let table = Table::open(path, None).unwrap();
        let leaf = &table.leaves()[0];
        assert_eq!(
            leaf.zero
                .typed_variant(paths[9], VariantTag::Int64)
                .is_some(),
            limit == 64
        );
        table.reset_pread_count();
        assert_eq!(
            leaf.count_non_null_selected(paths, Some(&[])).unwrap(),
            vec![0; paths.len()]
        );
        assert_eq!(table.pread_count(), 0);
        assert!(leaf.count_non_null_selected(paths, Some(&[7])).is_err());
        assert_non_null_oracle(leaf, paths, &[]);
        table.bitmap().mark_deleted(0).unwrap();
        table.bitmap().mark_deleted(4).unwrap();
        assert_non_null_oracle(leaf, paths, &[0, 4]);
        assert_eq!(leaf.read_int64_row(paths[9], 2).unwrap(), Some(3));
        assert_eq!(leaf.read_int64_row(paths[9], 4).unwrap(), None);
        assert_eq!(leaf.read_int64_row(paths[9], 5).unwrap(), None);
        assert_eq!(leaf.read_int64_row(paths[9], 3).unwrap(), None);
        assert!(leaf.read_int64_row(paths[9], 7).is_err());
        assert!(leaf.read_int64_row(paths[4], 2).is_err());
    }
}

#[test]
fn non_null_counts_and_sorted_keys_work_on_legacy_fixtures() {
    let dir = tempfile::tempdir().unwrap();
    for (name, bytes) in [
        ("v1", include_bytes!("fixtures/astrsc01.amax").as_slice()),
        ("v2", include_bytes!("fixtures/astrsc02.amax").as_slice()),
        ("v3", include_bytes!("fixtures/astrsc03.amax").as_slice()),
        ("v4", include_bytes!("fixtures/astrsc04.amax").as_slice()),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        let table = Table::open(path, None).unwrap();
        let leaf = &table.leaves()[0];
        let paths: &[&[PathStep]] = &[
            &[],
            &[field("kept")],
            &[field("spill")],
            &[field("spill"), field("x")],
            &[field("spill"), field("list"), PathStep::Each],
            &[field("absent")],
            &[field("a"), PathStep::Each],
            &[field("b"), PathStep::Each, PathStep::Each],
        ];
        assert_non_null_oracle(leaf, paths, &[]);
        let rows = leaf.rows().unwrap();
        let keys: Vec<_> = [b"".as_slice()]
            .into_iter()
            .chain(rows.iter().flat_map(|row| [row.key.as_slice(); 2]))
            .chain([b"z".as_slice()])
            .collect();
        let expected = |deleted| {
            keys.iter()
                .enumerate()
                .filter_map(|(i, key)| {
                    leaf.lookup_key(key)
                        .unwrap()
                        .filter(|hit| hit.live && Some(hit.ordinal) != deleted)
                        .map(|hit| (i, hit))
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(leaf.lookup_sorted_keys(&keys).unwrap(), expected(None));
        table.bitmap().mark_deleted(0).unwrap();
        assert_eq!(leaf.lookup_sorted_keys(&keys).unwrap(), expected(Some(0)));
        assert_non_null_oracle(leaf, paths, &[0]);
    }
}

#[test]
fn non_null_projection_coalesces_once_without_a_cache_and_reads_only_selected_columns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("packed.amax");
    let docs: Vec<_> = (0..260)
        .map(|n| {
            document(
                n,
                1,
                Some(r#"{"a":1,"b":true,"c":"","irrelevant":[0,1,2]}"#),
            )
        })
        .collect();
    write(&path, &docs, 32);
    let table = Table::open(path, None).unwrap();
    let leaf = &table.leaves()[0];
    table.reset_pread_count();
    let a = [field("a")];
    let b = [field("b")];
    let c = [field("c")];
    assert_eq!(
        leaf.count_non_null_selected(&[&a, &b, &c, &a], Some(&[12, 9, 12]))
            .unwrap(),
        [2, 2, 2, 2]
    );
    assert_eq!(table.pread_count(), 1);
    assert!(leaf.zero.columns.iter().enumerate().all(|(id, _)| {
        let descriptor = &leaf.zero.schema.columns()[id];
        (leaf.column_bytes_read(id) > 0)
            == [&a[..], &b[..], &c[..]].contains(&descriptor.path.as_slice())
    }));
    table.reset_pread_count();
    leaf.reset_read_stats();
    assert_eq!(leaf.read_int64_row(&a, 100).unwrap(), Some(1));
    assert_eq!(table.pread_count(), 1);
    assert_eq!(
        (0..leaf.zero.columns.len())
            .filter(|&id| leaf.column_bytes_read(id) > 0)
            .collect::<Vec<_>>(),
        [leaf.zero.typed_variant(&a, VariantTag::Int64).unwrap()]
    );
}

#[test]
fn secondary_query_strategies_agree_and_sorted_lookup_skips_untouched_leaves() {
    use super::index::*;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("primary.amax");
    let docs = [
        document(0, 1, Some(r#"{"t":3,"x":false,"y":[]}"#)),
        document(2, 2, Some(r#"{"t":0,"x":[],"y":[""]}"#)),
        document(4, 3, Some(r#"{"t":80,"x":null}"#)),
        document(6, 4, Some(r#"{"t":90,"y":[false]}"#)),
        document(8, 5, Some(r#"{"t":-1,"x":{"r":1},"y":[null]}"#)),
        document(10, 6, Some(r#"{"t":2,"x":"bitmap"}"#)),
        document(12, 7, None),
        document(14, 8, Some(r#"{"t":3,"y":[]}"#)),
    ];
    let mut writer = TableWriter::create_with_options(
        &path,
        TableOptions {
            max_leaf_rows: 2,
            max_dynamic_paths: 4,
            ..TableOptions::default()
        },
    )
    .unwrap();
    writer.append(&docs).unwrap();
    writer.finish().unwrap();
    let table = Table::open(path, Some(Arc::new(BlockCache::new(1 << 20, 1)))).unwrap();
    table.bitmap().mark_deleted(5).unwrap();
    let time = [field("t")];
    let index = Int64SecondaryIndex::open(dir.path().join("secondary")).unwrap();
    for (doc, time) in docs.iter().zip([3, 0, 80, 90, -1, 2, 3, 3]) {
        index.insert(time, &doc.key).unwrap();
    }
    index.compact().unwrap();
    let ordered = index.range_scan_pks(-1, 3).unwrap();
    let expected: Vec<_> = [4, 1, 5, 0, 6, 7].map(|i| docs[i].key.clone()).into();
    assert_eq!(ordered, expected);

    let gap = 3u32.to_be_bytes();
    let probes = [
        docs[0].key.as_slice(),
        docs[0].key.as_slice(),
        &gap,
        &docs[4].key,
        &docs[5].key,
    ];
    let hits = table.lookup_sorted_keys(&probes).unwrap();
    assert_eq!(
        hits.iter()
            .map(|(i, hits)| (*i, hits.len()))
            .collect::<Vec<_>>(),
        [(0, 2), (2, 1)]
    );
    assert_eq!(table.leaves()[1].key_seq_bytes_read(), 0);

    let x = [field("x")];
    let y = [field("y")];
    let each = [field("y"), PathStep::Each];
    let selected: &[&[PathStep]] = &[&x, &y, &each];
    for projection in [
        IndexProjection::NonNull(selected),
        IndexProjection::FullDocument,
    ] {
        let scan = query_full_scan(&table, &time, -1, 3, projection).unwrap();
        table.clear_cache();
        let naive = query_naive_unsorted(&table, &index, projection, -1, 3).unwrap();
        if matches!(projection, IndexProjection::FullDocument) {
            assert_eq!(
                naive
                    .documents
                    .iter()
                    .map(|(row, _)| *row)
                    .collect::<Vec<_>>(),
                [4, 1, 0, 7]
            );
        }
        for leaf in table.leaves() {
            leaf.reset_read_stats();
        }
        table.clear_cache();
        let sorted = query_sorted_batched(&table, &index, projection, -1, 3).unwrap();
        assert_eq!(sorted.matched_rows, 4);
        assert_eq!(sorted.matched_rows, scan.matched_rows);
        assert_eq!(sorted.matched_rows, naive.matched_rows);
        assert_eq!(sorted.counts, scan.counts);
        assert_eq!(sorted.counts, naive.counts);
        let mut naive_docs = naive.documents;
        naive_docs.sort_unstable_by_key(|(row, _)| *row);
        assert_eq!(sorted.documents, scan.documents);
        assert_eq!(sorted.documents, naive_docs);
        assert_eq!(sorted.touched_leaves, 3);
        if matches!(projection, IndexProjection::NonNull(_)) {
            assert_eq!(sorted.counts, [3, 4, 1]);
        }
        for (i, leaf) in table.leaves().iter().enumerate() {
            if i == 1 {
                assert_eq!(leaf.key_seq_bytes_read(), 0);
                assert!((0..leaf.zero.columns.len()).all(|id| leaf.column_bytes_read(id) == 0));
                assert!(
                    (0..leaf.zero.shared_bucket_count())
                        .all(|id| leaf.shared_bucket_bytes_read(id) == 0)
                );
            } else {
                assert_eq!(
                    leaf.key_seq_bytes_read(),
                    leaf.zero.key_seq_block_bytes() as u64
                );
            }
        }
    }
    assert_eq!(
        query_sorted_batched(&table, &index, IndexProjection::NonNull(selected), 40, 50)
            .unwrap()
            .amax_preads,
        0
    );
}

#[test]
fn pki_upserts_match_antimatter_and_persist_exact_secondary_postings() {
    use super::index::*;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.amax");
    let docs = [
        document(0, 1, Some(r#"{"t":-9223372036854775808,"other":"wide"}"#)),
        document(2, 2, None),
        document(4, 3, Some(r#"{"t":-4}"#)),
        document(6, 4, Some(r#"{"t":9223372036854775807}"#)),
        document(8, 5, Some(r#"{"t":"not indexed"}"#)),
    ];
    write(&path, &docs, 32);
    let table = Table::open(path, None).unwrap();
    table.bitmap().mark_deleted(2).unwrap();
    let time = [field("t")];
    let pk = |i: usize| docs[i].key.as_slice();
    let fresh = 1u32.to_be_bytes();
    let upserts = [
        (pk(0), 7),
        (&fresh, 0),
        (pk(1), -1),
        (pk(0), 9),
        (pk(2), -2),
        (pk(3), 9),
        (pk(4), 3),
        (&fresh, 2),
    ];
    for with_pki in [false, true] {
        let index_path = dir.path().join(format!("secondary-{with_pki}"));
        let pki_path = dir.path().join(format!("pki-{with_pki}"));
        let index = Int64SecondaryIndex::open(&index_path).unwrap();
        index
            .insert_batch(&[(i64::MIN, pk(0)), (i64::MAX, pk(3)), (i64::MAX, b"")])
            .unwrap();
        assert_eq!(index.range_scan_pks(i64::MIN, i64::MIN).unwrap(), [pk(0)]);
        assert_eq!(
            index.range_scan_pks(i64::MAX, i64::MAX).unwrap(),
            [b"".as_slice(), pk(3)]
        );
        assert!(index.range_scan_pks(1, -1).unwrap().is_empty());
        index.delete(i64::MAX, b"").unwrap();
        index.flush().unwrap();
        let pki = PrimaryKeyIndex::open(&pki_path).unwrap();
        pki.put_batch(&[pk(0), pk(1), pk(2), pk(3), pk(4)]).unwrap();
        pki.put(b"discard").unwrap();
        pki.delete(b"discard").unwrap();
        assert!(!pki.contains(b"discard").unwrap());
        pki.flush().unwrap();
        for retry in [false, true] {
            let result =
                maintain_int64_upserts(&table, &index, with_pki.then_some(&pki), &time, &upserts)
                    .unwrap();
            assert_eq!(
                result.anti_matter,
                [
                    (i64::MIN, pk(0).to_vec()),
                    (7, pk(0).to_vec()),
                    (i64::MAX, pk(3).to_vec()),
                    (0, fresh.to_vec())
                ]
            );
            assert_eq!(result.stats.ops, 8);
            assert_eq!(result.stats.fresh_inserts, 3);
            assert_eq!(result.stats.updates_found, 5);
            assert_eq!(result.stats.anti_matter_emitted, 4);
            assert_eq!(result.stats.pki_probes, if with_pki { 8 } else { 0 });
            assert_eq!(
                result.stats.amax_key_lookups,
                if with_pki && !retry { 6 } else { 8 }
            );
            assert_eq!(
                table.leaves()[0].column_bytes_read(
                    table.leaves()[0]
                        .zero
                        .typed_variant(&[field("other")], VariantTag::Str)
                        .unwrap()
                ),
                0
            );
        }
        index.compact().unwrap();
        pki.compact().unwrap();
        assert!(index.disk_bytes() > 0);
        assert!(pki.disk_bytes() > 0);
        drop(index);
        drop(pki);
        let index = Int64SecondaryIndex::open(index_path).unwrap();
        let pki = PrimaryKeyIndex::open(pki_path).unwrap();
        let mut postings = Vec::new();
        index
            .visit_range(i64::MIN, i64::MAX, |time, pk| postings.push((time, pk)))
            .unwrap();
        assert_eq!(
            postings,
            [
                (-2, pk(2).to_vec()),
                (-1, pk(1).to_vec()),
                (2, fresh.to_vec()),
                (3, pk(4).to_vec()),
                (9, pk(0).to_vec()),
                (9, pk(3).to_vec())
            ]
        );
        assert_eq!(pki.contains(&fresh).unwrap(), with_pki);
    }
}

#[test]
fn parallel_leaf_execution_matches_single_threaded_across_1_2_4_8_threads() {
    let dir = tempfile::tempdir().unwrap();
    let docs: Vec<_> = (0..177)
        .map(|i| {
            let value = format!(r#"{{"n":{i},"items":["a","{}","a"]}}"#, i % 7);
            document(i, i.into(), (i % 9 != 0).then_some(value.as_str()))
        })
        .collect();
    let options = TableOptions {
        max_leaf_rows: 11,
        ..TableOptions::default()
    };
    let path = dir.path().join("serial");
    let mut serial = TableWriter::create_with_options(&path, options.clone()).unwrap();
    serial.append(&docs).unwrap();
    serial.finish().unwrap();
    let expected_bytes = std::fs::read(&path).unwrap();
    let table = Table::open(path, None).unwrap();
    let path = [field("items"), PathStep::Each];
    let kernel = |leaf: &Leaf| {
        let mut groups = std::collections::BTreeMap::new();
        leaf.aggregate_str_counts(&path, true, None, &mut |value, count| {
            *groups.entry(value.map(str::to_owned)).or_insert(0) += count;
        })?;
        Ok(groups)
    };
    let expected: Vec<_> = table
        .leaves()
        .iter()
        .map(kernel)
        .collect::<crate::Result<_>>()
        .unwrap();
    for threads in [0, 1, 2, 4, 8] {
        let path = dir.path().join(format!("parallel-{threads}"));
        let mut parallel = TableWriter::create_with_options(&path, options.clone()).unwrap();
        parallel.append_parallel(&docs, threads).unwrap();
        parallel.finish().unwrap();
        assert_eq!(std::fs::read(path).unwrap(), expected_bytes);
        assert_eq!(table.par_for_each_leaf(threads, kernel).unwrap(), expected);
    }

    let calling_thread = std::thread::current().id();
    let inline = |_: &Leaf| {
        assert_eq!(std::thread::current().id(), calling_thread);
        Ok(())
    };
    table.par_for_each_leaf(1, inline).unwrap();
    for len in [0, 1] {
        let path = dir.path().join(format!("small-{len}"));
        write(&path, &docs[..len], 10);
        let small = Table::open(path, None).unwrap();
        assert_eq!(small.par_for_each_leaf(8, inline).unwrap().len(), len);
    }
    assert!(
        table
            .par_for_each_leaf::<()>(8, |_| Err(crate::Error::Closed))
            .is_err()
    );
}

#[test]
fn concurrent_readers_and_live_writer_preserve_exact_semantics_with_zero_cache_leak() {
    use std::sync::Barrier;
    use std::thread;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("base");
    let original = r#"{"tag":"base","s":"ref","n":4}"#;
    let updated = r#"{"tag":"updated","s":{"uri":"ref"},"n":9}"#;
    let inserted = r#"{"tag":"fresh","s":"ref","n":1}"#;
    let docs: Vec<_> = (0..32).map(|i| document(i, 0, Some(original))).collect();
    write(&path, &docs, 32);
    let cache = Arc::new(BlockCache::new(1 << 20, 16));
    let base = Arc::new(Table::open(&path, Some(Arc::clone(&cache))).unwrap());
    let live = LiveComponentStack::new(Arc::new(ComponentSnapshot {
        mow_bitmaps: None,
        generation: 0,
        mem: None,
        tables: vec![Arc::clone(&base)],
    }));
    let held = live.snapshot();
    let committed = Barrier::new(5);
    let flushed = Barrier::new(5);
    let pending = vec![
        document(10, 1, Some(updated)),
        document(11, 1, None),
        document(32, 1, Some(inserted)),
    ];
    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for gate in [&committed, &flushed] {
                    gate.wait();
                    for _ in 0..32 {
                        let snapshot = live.snapshot();
                        assert_eq!(snapshot.generation, 1);
                        snapshot.with_stack(|stack| {
                            let (groups, _) = stack
                                .aggregate_str_counts(
                                    &[field("tag")],
                                    true,
                                    ReconcileMode::LazyBatched,
                                )
                                .unwrap();
                            assert_eq!(
                                groups,
                                [
                                    (Some("base".to_string()), 30),
                                    (Some("fresh".to_string()), 1),
                                    (Some("updated".to_string()), 1),
                                ]
                                .into()
                            );
                            let (types, _) = stack
                                .count_union_variants(
                                    &[field("s")],
                                    &[VariantTag::Object, VariantTag::Str],
                                    ReconcileMode::LazyBatched,
                                )
                                .unwrap();
                            assert_eq!(types, [1, 31]);
                            assert_eq!(stack.live_row_count().unwrap(), 32);
                            assert!(
                                stack
                                    .get_document(&10u32.to_be_bytes())
                                    .unwrap()
                                    .unwrap()
                                    .semantic_eq(&json(updated))
                            );
                            assert!(stack.get_document(&11u32.to_be_bytes()).unwrap().is_none());
                            assert!(
                                stack
                                    .get_document(&32u32.to_be_bytes())
                                    .unwrap()
                                    .unwrap()
                                    .semantic_eq(&json(inserted))
                            );
                        });
                    }
                }
            });
        }
        live.publish(Arc::new(ComponentSnapshot {
            mow_bitmaps: None,
            generation: 1,
            mem: Some(Arc::new(MemComponent::from(pending.as_slice()))),
            tables: vec![Arc::clone(&base)],
        }));
        committed.wait();
        let path = dir.path().join("flush");
        let mut writer = TableWriter::create_with_options(
            &path,
            TableOptions {
                write_cache: Some(Arc::clone(&cache)),
                scratch_threshold_bytes: 0,
                ..TableOptions::default()
            },
        )
        .unwrap();
        writer.append(&pending).unwrap();
        writer.finish().unwrap();
        let run = Arc::new(Table::open(&path, Some(Arc::clone(&cache))).unwrap());
        live.publish(Arc::new(ComponentSnapshot {
            mow_bitmaps: None,
            generation: 1,
            mem: None,
            tables: vec![Arc::clone(&base), run],
        }));
        flushed.wait();
    });
    held.with_stack(|stack| {
        assert!(
            stack
                .get_document(&10u32.to_be_bytes())
                .unwrap()
                .unwrap()
                .semantic_eq(&json(original))
        );
        assert!(stack.get_document(&32u32.to_be_bytes()).unwrap().is_none());
    });
    let (used, confiscated, capacity) = cache.budget_usage();
    assert!(used <= capacity);
    assert_eq!(confiscated, 0);
    assert!(cache.peak_confiscated_bytes() > 0);
}

#[test]
fn snapshot_store_compacts_during_writes_without_losing_versions_or_cache_leases() {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("base.amax");
    let base_docs: Vec<_> = (0..256)
        .map(|key| document(key, 0, Some(r#"{"v":0}"#)))
        .collect();
    write(&path, &base_docs, 64);
    let cache = Arc::new(BlockCache::new(16 << 20, 4));
    let base = Arc::new(Table::open(path, Some(Arc::clone(&cache))).unwrap());
    let options = TableOptions {
        max_leaf_rows: 64,
        scratch_threshold_bytes: 0,
        ..TableOptions::default()
    };
    let mut store = SnapshotStore::open(
        root.path(),
        Arc::clone(&base),
        Arc::clone(&cache),
        options.clone(),
        16,
        Some(2),
    )
    .unwrap();
    let live = store.live();
    let barrier = Barrier::new(4);
    let done = AtomicBool::new(false);
    let batch = |generation: usize| {
        let value = format!(
            r#"{{"v":{generation},"payload":"repeating document text for write-page confiscation"}}"#
        );
        (0..8)
            .map(|i| document(i, generation as u64, Some(&value)))
            .chain((0..3).map(|i| document(16 + i, generation as u64, None)))
            .chain((0..5).map(|i| {
                document(
                    256 + generation as u32 * 5 + i,
                    generation as u64,
                    Some(&value),
                )
            }))
            .collect::<Vec<_>>()
    };
    let check = |snapshot: &ComponentSnapshot| {
        snapshot.with_stack(|stack| {
            let generation = snapshot.generation;
            let expected = if generation == 0 {
                256
            } else {
                253 + 5 * generation
            };
            assert_eq!(stack.live_row_count().unwrap(), expected);
            let current = stack.get_document(&0u32.to_be_bytes()).unwrap().unwrap();
            assert_eq!(
                current.field("v"),
                Some(&JsonValue::Int64(generation as i64))
            );
            assert_eq!(
                stack.get_document(&16u32.to_be_bytes()).unwrap().is_some(),
                generation == 0
            );
        });
    };
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                barrier.wait();
                let mut previous = 0;
                loop {
                    let snapshot = live.snapshot();
                    assert!(snapshot.generation >= previous);
                    previous = snapshot.generation;
                    check(&snapshot);
                    if done.load(Ordering::Acquire) {
                        break;
                    }
                }
            });
        }
        barrier.wait();
        for generation in 1..=41 {
            assert_eq!(store.commit(batch(generation)).unwrap(), generation);
        }
        done.store(true, Ordering::Release);
    });
    let stats = store.finish().unwrap();
    assert_eq!(stats.flushes, 41);
    assert!(stats.compactions > 0 && stats.final_disk_runs < stats.peak_disk_runs);
    assert!(stats.peak_confiscated_bytes > 0);
    assert_eq!(stats.confiscated_after_bytes, 0);
    let reopened = SnapshotStore::open(root.path(), base, cache, options, 16, None).unwrap();
    let snapshot = reopened.live().snapshot();
    let mut expected: std::collections::BTreeMap<_, _> = base_docs
        .into_iter()
        .map(|doc| (doc.key, (doc.seq, doc.value)))
        .collect();
    for generation in 1..=41 {
        for doc in batch(generation) {
            expected.insert(doc.key, (doc.seq, doc.value));
        }
    }
    let actual: std::collections::BTreeMap<_, _> = snapshot
        .with_stack(|stack| stack.assemble_all())
        .unwrap()
        .into_iter()
        .map(|doc| (doc.key, (doc.seq, doc.value)))
        .collect();
    assert_eq!(actual.len(), expected.len());
    for (key, (seq, value)) in expected {
        let (actual_seq, actual_value) = actual.get(&key).expect("missing committed key");
        assert_eq!(*actual_seq, seq, "key {key:?}");
        assert!(
            match (actual_value, &value) {
                (Some(actual), Some(expected)) => actual.semantic_eq(expected),
                (None, None) => true,
                _ => false,
            },
            "key {key:?}: expected {value:?}, got {actual_value:?}"
        );
    }
    assert_eq!(snapshot.generation, 41);
}

fn write_mow_fixture(path: &Path, docs: &[Document], max_leaf_rows: usize) {
    let mut writer = TableWriter::create_with_options(
        path,
        TableOptions {
            max_leaf_rows,
            ..TableOptions::default()
        },
    )
    .unwrap();
    writer.append(docs).unwrap();
    writer.finish().unwrap();
}

#[test]
fn mow_matches_mor_across_updates_deletes_aba_and_seq_order() {
    let base_dir = tempfile::tempdir().unwrap();
    let path = base_dir.path().join("base.amax");
    let a = r#"{"s":"red","n":7,"v":"subject"}"#;
    let b = r#"{"s":"blue","n":11,"v":{}}"#;
    let c = r#"{"s":"green","n":3,"v":null}"#;
    let docs: Vec<_> = (0..64)
        .map(|key| {
            document(
                key,
                10,
                (key != 6).then_some(if key % 3 == 0 { a } else { b }),
            )
        })
        .collect();
    write_mow_fixture(&path, &docs, 16);
    let mor_root = tempfile::tempdir().unwrap();
    let mow_root = tempfile::tempdir().unwrap();
    let open = |root: &Path, mode| {
        SnapshotStore::open_with_mode(
            root,
            Arc::new(Table::open(&path, None).unwrap()),
            Arc::new(BlockCache::new(1 << 20, 4)),
            TableOptions::default(),
            4,
            None,
            mode,
        )
        .unwrap()
    };
    let mut mor = open(mor_root.path(), SnapshotMode::Mor);
    let mut mow = open(mow_root.path(), SnapshotMode::Mow);
    let pinned = mow.live().snapshot();
    let s = [field("s")];
    let n = [field("n")];
    let v = [field("v")];
    let query = |stack: &ComponentStack<'_>| {
        let lazy = ReconcileMode::LazyBatched;
        (
            stack.live_row_count().unwrap(),
            stack.aggregate_str_counts(&s, true, lazy).unwrap().0,
            stack.count_distinct_str(&s, lazy).unwrap().0,
            stack
                .filter_int64_and_count_nonempty_str(&n, Some(5), Some(9), &s, lazy)
                .unwrap()
                .0,
            stack
                .count_rows_containing_str(&s, "green", lazy)
                .unwrap()
                .0,
            stack
                .count_union_variants(&v, &VariantTag::ALL, lazy)
                .unwrap()
                .0,
        )
    };
    let initial = pinned.with_stack(query);
    for batch in [
        vec![
            document(1, 9, None),
            document(2, 10, Some(c)),
            document(6, 10, Some(a)),
        ],
        vec![
            document(3, 11, None),
            document(4, 12, Some(c)),
            document(66, 11, Some(a)),
        ],
        vec![
            document(3, 11, Some(b)),
            document(4, 11, Some(a)),
            document(66, 12, None),
        ],
        vec![
            document(3, 12, Some(c)),
            document(4, 12, Some(a)),
            document(66, 13, Some(b)),
        ],
        vec![
            document(2, 10, None),
            document(2, 10, Some(b)),
            document(6, 11, Some(c)),
        ],
        vec![
            document(2, 9, Some(b)),
            document(6, 8, None),
            document(66, 14, Some(c)),
        ],
        vec![document(4, 12, None), document(69, 12, Some(a))],
    ] {
        let generation = mor.commit(batch.clone()).unwrap();
        assert_eq!(mow.commit(batch).unwrap(), generation);
        let mor = mor.live().snapshot();
        let mow = mow.live().snapshot();
        for leaf in mow.tables.iter().flat_map(|table| table.leaves()) {
            leaf.reset_read_stats();
        }
        let result = mow.with_stack(|stack| {
            assert!(stack.is_mow());
            query(stack)
        });
        assert_eq!(result, mor.with_stack(query));
        for leaf in mow.tables.iter().flat_map(|table| table.leaves()) {
            assert_eq!(leaf.key_seq_bytes_read(), 0);
        }
        let points = |snapshot: &ComponentSnapshot| {
            snapshot.with_stack(|stack| {
                (0..70u32)
                    .map(|key| stack.get_document(&key.to_be_bytes()).unwrap())
                    .collect::<Vec<_>>()
            })
        };
        for (actual, expected) in points(&mow).iter().zip(points(&mor).iter()) {
            assert!(
                match (actual, expected) {
                    (Some(actual), Some(expected)) => actual.semantic_eq(expected),
                    (None, None) => true,
                    _ => false,
                },
                "expected {expected:?}, found {actual:?}"
            );
        }
    }
    assert_eq!(pinned.with_stack(query), initial);
    assert!(pinned.mow_bitmaps.as_ref().unwrap()[0].leaf(0).is_none());
    assert!(
        mow.live().snapshot().mow_bitmaps.as_ref().unwrap()[0]
            .leaf(0)
            .is_some()
    );
}

#[test]
fn mow_leaf_masks_share_untouched_leaves_and_subtract_sparse_types() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("base.amax");
    let docs: Vec<_> = (0..50)
        .map(|key| {
            let value = match key % 4 {
                0 => Some(r#"{"v":"str"}"#),
                1 => Some(r#"{"v":{}}"#),
                2 => Some(r#"{"absent":true}"#),
                _ => None,
            };
            document(key, 1, value)
        })
        .collect();
    write_mow_fixture(&path, &docs, 16);
    let table = Table::open(path, None).unwrap();
    let leaf = &table.leaves()[0];
    let v = [field("v")];
    let types = [VariantTag::Str, VariantTag::Object];
    let summary = leaf.page_zero_type_summary_with_deleted(&v, &[]).unwrap();
    assert_eq!(summary.live_rows, 12);
    assert_eq!(
        summary
            .counts
            .iter()
            .copied()
            .collect::<std::collections::BTreeMap<_, _>>(),
        [("object", 4), ("str", 4)].into()
    );
    assert!((0..leaf.zero.columns.len()).all(|id| leaf.column_bytes_read(id) == 0));
    let mut bitmap = TableBitmap::new(&table);
    bitmap.mark_leaf_ordinals(&table, 0, &[0, 0, 1, 3, 99]);
    bitmap.mark_leaf_ordinals(&table, 1, &[0]);
    let pinned = bitmap.clone();
    {
        let mask = bitmap.leaf(0).unwrap();
        assert_eq!(mask.deleted_ordinals(), &[0, 1]);
        assert_eq!(mask.live_rows(), 10);
        assert_eq!(
            mask.live_ordinals(leaf),
            &[2, 4, 5, 6, 8, 9, 10, 12, 13, 14]
        );
        assert_eq!(
            leaf.count_union_variants_with_deleted(&v, &types, mask.deleted_ordinals())
                .unwrap(),
            Some(vec![3, 3])
        );
    }
    bitmap.mark_leaf_ordinals(&table, 0, &[2]);
    assert_eq!(bitmap.leaf(0).unwrap().deleted_ordinals(), &[0, 1, 2]);
    assert_eq!(bitmap.leaf(0).unwrap().live_ordinals(leaf).len(), 9);
    assert_eq!(pinned.leaf(0).unwrap().deleted_ordinals(), &[0, 1]);
    assert!(Arc::ptr_eq(
        bitmap.leaf(1).unwrap(),
        pinned.leaf(1).unwrap()
    ));
    assert!(
        leaf.page_zero_type_summary_with_deleted(&v, &[0, 1, 2, 4])
            .is_none()
    );
    assert!(leaf.page_zero_type_summary_with_deleted(&v, &[3]).is_none());
    assert!(
        leaf.page_zero_type_summary_with_deleted(&[field("v"), PathStep::Each], &[])
            .is_none()
    );

    table.bitmap().mark_deleted(0).unwrap();
    assert!(leaf.page_zero_type_summary_with_deleted(&v, &[]).is_none());
    let key = 0u32.to_be_bytes();
    assert!(table.lookup_sorted_keys(&[&key]).unwrap().is_empty());
    assert_eq!(
        table.lookup_sorted_keys_physical(&[&key]).unwrap()[0].2.seq,
        1
    );
    leaf.reset_read_stats();
    let outside = 100u32.to_be_bytes();
    assert!(
        table
            .lookup_sorted_keys_physical(&[&outside])
            .unwrap()
            .is_empty()
    );
    assert_eq!(leaf.key_seq_bytes_read(), 0);
}

#[test]
fn mow_concurrent_readers_writer_and_bg_compaction_are_generation_exact() {
    use std::collections::BTreeMap;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, Ordering};

    let external = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = external.path().join("base.amax");
    let base_docs: Vec<_> = (0..120)
        .map(|key| document(key, 0, Some(r#"{"s":"base","n":0}"#)))
        .collect();
    write_mow_fixture(&path, &base_docs, 20);
    let cache = Arc::new(BlockCache::new(8 << 20, 4));
    let base = Arc::new(Table::open(path, Some(Arc::clone(&cache))).unwrap());
    let options = TableOptions {
        max_leaf_rows: 20,
        scratch_threshold_bytes: 0,
        ..TableOptions::default()
    };
    let mut store = SnapshotStore::open_with_mode(
        root.path(),
        base,
        cache,
        options,
        20,
        Some(2),
        SnapshotMode::Mow,
    )
    .unwrap();
    let live = store.live();
    let start = Barrier::new(5);
    let done = AtomicBool::new(false);
    let mut model: BTreeMap<_, _> = base_docs
        .into_iter()
        .map(|doc| (doc.key, doc.value))
        .collect();
    let mut ledger = vec![model.clone()];
    let mut batches = Vec::new();
    for generation in 1..=240 {
        let value = format!(r#"{{"s":"group{}","n":{generation}}}"#, generation % 7);
        let offset = generation as u32 % 60;
        let batch = vec![
            document(offset, generation, Some(&value)),
            document(offset + 1, generation, None),
            document(60 + offset, generation, Some(&value)),
            document(120 + generation as u32, generation, Some(&value)),
            document(121 + generation as u32, generation, None),
        ];
        for doc in &batch {
            model.insert(doc.key.clone(), doc.value.clone());
        }
        ledger.push(model.clone());
        batches.push(batch);
    }
    let check = |snapshot: &ComponentSnapshot| {
        let model = &ledger[snapshot.generation];
        let mut groups = BTreeMap::new();
        let mut count = 0;
        for doc in model.values().flatten() {
            let Some(JsonValue::Str(tag)) = doc.field("s") else {
                unreachable!()
            };
            *groups.entry(Some(tag.clone())).or_insert(0u64) += 1;
            count += 1;
        }
        snapshot.with_stack(|stack| {
            assert!(stack.is_mow());
            assert_eq!(
                stack.live_row_count().unwrap(),
                count,
                "generation {}",
                snapshot.generation
            );
            assert_eq!(
                stack
                    .aggregate_str_counts(&[field("s")], true, ReconcileMode::LazyBatched)
                    .unwrap()
                    .0,
                groups,
                "generation {}",
                snapshot.generation
            );
            let generation = snapshot.generation as u32;
            for key in [
                generation % 60,
                generation % 60 + 1,
                120 + generation,
                125 + generation,
            ] {
                let key = key.to_be_bytes();
                let expected = model.get(key.as_slice()).and_then(Option::as_ref);
                let actual = stack.get_document(&key).unwrap();
                assert!(
                    match (actual.as_ref(), expected) {
                        (Some(actual), Some(expected)) => actual.semantic_eq(expected),
                        (None, None) => true,
                        _ => false,
                    },
                    "generation {generation}, key {key:?}"
                );
            }
        });
    };
    let stats = std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let pinned = live.snapshot();
                start.wait();
                let mut previous = 0;
                let mut observations = 0;
                loop {
                    let snapshot = live.snapshot();
                    assert!(snapshot.generation >= previous);
                    check(&snapshot);
                    previous = snapshot.generation;
                    observations += 1;
                    if done.load(Ordering::Acquire) {
                        break;
                    }
                }
                assert!(observations > 1);
                check(&pinned);
                check(&live.snapshot());
            });
        }
        start.wait();
        let result = (|| -> crate::Result<_> {
            for (index, batch) in batches.into_iter().enumerate() {
                assert_eq!(store.commit(batch)?, index + 1);
                std::thread::yield_now();
            }
            store.finish()
        })();
        done.store(true, Ordering::Release);
        result.unwrap()
    });
    assert_eq!(stats.flushes, 60);
    assert!(stats.compactions > 0);
    assert_eq!(stats.confiscated_after_bytes, 0);
    assert_eq!(live.snapshot().generation, 240);
}

#[test]
fn mow_reopen_matches_with_and_without_bmap_checkpoint() {
    use std::fs;

    let external = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = external.path().join("base.amax");
    let a = r#"{"s":"base","v":"str"}"#;
    let b = r#"{"s":"edited","v":{}}"#;
    let docs: Vec<_> = (0..64).map(|key| document(key, 1, Some(a))).collect();
    write_mow_fixture(&path, &docs, 16);
    let original = fs::read(&path).unwrap();
    let open = |compact| {
        let cache = Arc::new(BlockCache::new(1 << 20, 4));
        let base = Arc::new(Table::open(&path, Some(Arc::clone(&cache))).unwrap());
        SnapshotStore::open_with_mode(
            root.path(),
            base,
            cache,
            TableOptions::default(),
            3,
            compact,
            SnapshotMode::Mow,
        )
        .unwrap()
    };
    let mut store = open(Some(2));
    for batch in [
        vec![
            document(1, 2, None),
            document(50, 2, Some(b)),
            document(70, 2, Some(b)),
        ],
        vec![
            document(1, 3, Some(b)),
            document(70, 3, None),
            document(72, 3, Some(b)),
        ],
        vec![
            document(50, 4, None),
            document(73, 4, Some(b)),
            document(9, 4, Some(b)),
        ],
        vec![document(72, 5, None), document(1, 5, Some(a))],
    ] {
        store.commit(batch).unwrap();
    }
    let live = store.live();
    assert!(store.finish().unwrap().compactions > 0);
    let expected = live.snapshot();
    let check = |snapshot: &ComponentSnapshot| {
        assert_eq!(snapshot.generation, expected.generation);
        assert_eq!(snapshot.mow_bitmaps, expected.mow_bitmaps);
        let observe = |snapshot: &ComponentSnapshot| {
            snapshot.with_stack(|stack| {
                (
                    stack.live_row_count().unwrap(),
                    stack
                        .aggregate_str_counts(&[field("s")], true, ReconcileMode::LazyBatched)
                        .unwrap()
                        .0,
                    stack
                        .count_union_variants(
                            &[field("v")],
                            &VariantTag::ALL,
                            ReconcileMode::LazyBatched,
                        )
                        .unwrap()
                        .0,
                    stack
                        .assemble_all()
                        .unwrap()
                        .into_iter()
                        .map(|doc| {
                            (
                                doc.key,
                                doc.seq,
                                doc.value.map(|value| value.to_json().unwrap()),
                            )
                        })
                        .collect::<Vec<_>>(),
                )
            })
        };
        assert_eq!(observe(snapshot), observe(&expected));
    };
    let checkpoint = root.path().join("mow-3.bmap");
    let bytes = fs::read(&checkpoint).unwrap();
    assert_eq!(&bytes[..8], b"ASTRMW01");
    let loaded = open(None).live().snapshot();
    assert_eq!(loaded.tables[0].leaves()[3].key_seq_bytes_read(), 0);
    check(&loaded);

    let mut corrupted = bytes;
    corrupted[8] ^= 0x80;
    fs::write(&checkpoint, corrupted).unwrap();
    check(&open(None).live().snapshot());
    fs::remove_file(checkpoint).unwrap();
    let rebuilt = open(None).live().snapshot();
    assert!(rebuilt.tables[0].leaves()[3].key_seq_bytes_read() > 0);
    check(&rebuilt);
    assert_eq!(fs::read(&path).unwrap(), original);
    assert_eq!(fs::read_dir(external.path()).unwrap().count(), 1);
}

#[derive(Default)]
struct BlobReads {
    gets: std::sync::atomic::AtomicU64,
    ranges: std::sync::atomic::AtomicU64,
    heads: std::sync::atomic::AtomicU64,
}

struct CountedBlob {
    inner: LocalFsBlobStore,
    reads: BlobReads,
}

impl CountedBlob {
    fn new(path: &Path) -> Self {
        Self {
            inner: LocalFsBlobStore::new(path).unwrap(),
            reads: BlobReads::default(),
        }
    }

    fn take_reads(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.reads.gets.swap(0, Relaxed),
            self.reads.ranges.swap(0, Relaxed),
            self.reads.heads.swap(0, Relaxed),
        )
    }
}

impl BlobStore for CountedBlob {
    fn put(&self, key: &str, data: &[u8]) -> crate::Result<()> {
        self.inner.put(key, data)
    }
    fn get(&self, key: &str) -> crate::Result<Vec<u8>> {
        self.reads
            .gets
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, offset: u64, len: usize) -> crate::Result<Vec<u8>> {
        self.reads
            .ranges
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.get_range(key, offset, len)
    }
    fn head_len(&self, key: &str) -> crate::Result<u64> {
        self.reads
            .heads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.head_len(key)
    }
    fn delete(&self, key: &str) -> crate::Result<()> {
        self.inner.delete(key)
    }
    fn exists(&self, key: &str) -> crate::Result<bool> {
        self.inner.exists(key)
    }
}

#[test]
fn blob_table_open_with_and_without_meta_bundle_matches_local_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.amax");
    let store = Arc::new(CountedBlob::new(&dir.path().join("objects")));
    let v5 = dir.path().join("v5.amax");
    write_mow_fixture(
        &v5,
        &[
            document(
                1,
                1,
                Some(r#"{"name":"a","list":[1,2],"nested":{"ok":true}}"#),
            ),
            document(2, 2, None),
            document(3, 3, Some(r#"{"name":"b","other":"shared"}"#)),
        ],
        2,
    );
    for bytes in [
        include_bytes!("fixtures/astrsc01.amax").as_slice(),
        include_bytes!("fixtures/astrsc02.amax").as_slice(),
        include_bytes!("fixtures/astrsc03.amax").as_slice(),
        include_bytes!("fixtures/astrsc04.amax").as_slice(),
        std::fs::read(v5).unwrap().as_slice(),
    ] {
        std::fs::write(&path, bytes).unwrap();
        let local = Table::open(&path, None).unwrap();
        let key = "run/table.amax";
        store.put(key, bytes).unwrap();
        let meta = extract_meta_bundle(&path).unwrap();
        assert_eq!(&meta[..8], b"ASTRMT01");
        store.put("run/table.amax.meta", &meta).unwrap();
        for use_meta_bundle in [true, false] {
            store.take_reads();
            let cloud = Table::open_blob(
                store.clone(),
                key,
                None,
                CloudReadOptions {
                    use_meta_bundle,
                    load_inverted: false,
                    load_leaf_filters: false,
                    ..CloudReadOptions::default()
                },
            )
            .unwrap();
            if use_meta_bundle {
                assert_eq!(store.take_reads(), (1, 0, 0));
                assert_eq!(cloud.file_reads(), (1, meta.len() as u64));
            } else {
                assert_eq!(
                    store.take_reads(),
                    (0, 1 + 2 * local.leaves().len() as u64, 1)
                );
            }
            assert_eq!(cloud.file_bytes(), local.file_bytes());
            assert_eq!(cloud.leaves().len(), local.leaves().len());
            for (left, right) in local.leaves().iter().zip(cloud.leaves()) {
                let ordinals: Vec<_> = (0..left.zero.row_count).collect();
                assert_eq!(left.rows().unwrap(), right.rows().unwrap());
                assert_eq!(
                    left.assemble(&ordinals).unwrap(),
                    right.assemble(&ordinals).unwrap()
                );
                for col in left.zero.schema.columns() {
                    let expected = left.project(&col.path).unwrap();
                    let result = right.project(&col.path).unwrap();
                    for row in ordinals.iter().copied() {
                        assert_eq!(
                            expected.row(row).collect::<Vec<_>>(),
                            result.row(row).collect::<Vec<_>>()
                        );
                    }
                }
                for row in left.rows().unwrap() {
                    assert_eq!(
                        local.get_document(&row.key).unwrap(),
                        cloud.get_document(&row.key).unwrap()
                    );
                }
            }
        }
        store.delete("run/table.amax.meta").unwrap();
        store.take_reads();
        Table::open_blob(store.clone(), key, None, CloudReadOptions::default()).unwrap();
        assert_eq!(
            store.take_reads(),
            (2, 1 + 2 * local.leaves().len() as u64, 1)
        );

        let mut corrupt = meta;
        corrupt[8] ^= 1;
        store.put("run/table.amax.meta", &corrupt).unwrap();
        assert!(Table::open_blob(store.clone(), key, None, CloudReadOptions::default()).is_err());
        // The length must also agree with decoded Page Zero frames when its CRC is valid.
        let crc = corrupt.len() - 4;
        let check = crc32fast::hash(&corrupt[..crc]);
        corrupt[crc..].copy_from_slice(&check.to_le_bytes());
        store.put("run/table.amax.meta", &corrupt).unwrap();
        assert!(Table::open_blob(store.clone(), key, None, CloudReadOptions::default()).is_err());
    }
}

#[test]
fn nvme_selective_cache_protects_hot_columns_from_full_scan_thrashing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(CountedBlob::new(&dir.path().join("objects")));
    store.put("run.amax", &[13; 4096]).unwrap();
    store.put("run.amax.meta", &[5; 10]).unwrap();
    for policy in [
        NvmeCachePolicy::All,
        NvmeCachePolicy::Selective {
            max_admit_bytes: 24,
        },
    ] {
        let cache_dir = dir.path().join(format!("{policy:?}"));
        let cache = NvmeColumnCache::new(store.clone(), &cache_dir, 100, policy).unwrap();
        assert_eq!(cache.get("run.amax.meta").unwrap(), vec![5; 10]);
        for offset in [0, 20, 40, 60] {
            cache.get_range("run.amax", offset, 20).unwrap();
        }
        assert_eq!(cache.stats().nvme_used_bytes, 90);
        for i in 0..12 {
            cache.get_range("run.amax", 200 + i * 100, 65).unwrap();
            cache.get_range("run.amax", 250 + i * 100, 15).unwrap();
        }
        let selective = matches!(policy, NvmeCachePolicy::Selective { .. });
        let stats = cache.stats();
        assert_eq!(stats.nvme_misses, 29);
        assert_eq!(stats.nvme_miss_bytes, 1050);
        assert_eq!(stats.nvme_bypassed_calls, if selective { 24 } else { 0 });
        assert_eq!(stats.nvme_bypassed_bytes, if selective { 960 } else { 0 });
        assert_eq!(stats.nvme_evictions, if selective { 0 } else { 26 });
        assert_eq!(stats.nvme_used_bytes, if selective { 90 } else { 95 });
        drop(cache);

        // Restart with no in-memory index. Cache hits use the persisted files.
        let cache = NvmeColumnCache::new(store.clone(), &cache_dir, 100, policy).unwrap();
        cache.get("run.amax.meta").unwrap();
        for offset in [0, 20, 40, 60] {
            cache.get_range("run.amax", offset, 20).unwrap();
        }
        let stats = cache.stats();
        assert_eq!(stats.nvme_hits, if selective { 5 } else { 0 });
        assert_eq!(stats.nvme_hit_bytes, if selective { 90 } else { 0 });
        if selective {
            cache.reset_stats();
            assert_eq!(
                cache.stats(),
                NvmeCacheStats {
                    nvme_used_bytes: 90,
                    ..NvmeCacheStats::default()
                }
            );
            cache.get_range("run.amax", 250, 15).unwrap();
            cache.get_range("run.amax", 250, 15).unwrap();
            cache.get_range("run.amax", 250, 15).unwrap();
            let stats = cache.stats();
            assert_eq!(
                (stats.nvme_misses, stats.nvme_evictions, stats.nvme_hits),
                (2, 1, 1)
            );
            assert_eq!(stats.nvme_bypassed_calls, 1);
            cache.put("run.amax", &[42; 100]).unwrap();
            assert_eq!(cache.stats().nvme_used_bytes, 10);
            assert_eq!(cache.get_range("run.amax", 0, 20).unwrap(), [42; 20]);
            cache.delete("run.amax").unwrap();
            assert!(!cache.exists("run.amax").unwrap());
            assert!(cache.get_range("run.amax", 0, 20).is_err());
        }
    }
}

#[test]
fn local_blob_store_rejects_traversal_and_short_ranges() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalFsBlobStore::new(dir.path().join("objects")).unwrap();
    for key in [
        "",
        "/absolute",
        "../outside",
        "path/../outside",
        "path//key",
        "path/./key",
        "a\\b",
    ] {
        assert!(store.put(key, b"x").is_err(), "{key}");
    }
    std::os::unix::fs::symlink(dir.path(), dir.path().join("objects/link")).unwrap();
    assert!(store.get("link/objects").is_err());
    store.put("a/b", b"0123").unwrap();
    assert_eq!(store.get_range("a/b", 1, 3).unwrap(), b"123");
    assert!(store.get_range("a/b", 1, 4).is_err());
    assert!(store.get_range("a/b", u64::MAX, 2).is_err());
    store.put("a/b", b"abc").unwrap();
    assert_eq!(store.get("a/b").unwrap(), b"abc");
    store.delete("a/b").unwrap();
    store.delete("a/b").unwrap();
    assert!(!store.exists("a/b").unwrap());
}

#[test]
fn cloud_gap_coalescing_reduces_blob_get_range_calls() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local.amax");
    let mut rng = 42u64;
    let mut random_text = |len| -> String {
        (0..len)
            .map(|_| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                char::from(b'a' + (rng % 26) as u8)
            })
            .collect()
    };
    let json = format!(
        r#"{{"a":"{}","gap":"{}","b":"{}","c":"fixed"}}"#,
        random_text(50_000),
        random_text(40_000),
        random_text(30_000)
    );
    write_mow_fixture(&path, &[document(1, 1, Some(&json))], 2);
    let store = Arc::new(CountedBlob::new(&dir.path().join("objects")));
    store.put_file("run.amax", &path).unwrap();
    store
        .put("run.amax.meta", &extract_meta_bundle(&path).unwrap())
        .unwrap();
    let mut expected = None;
    let mut counts = Vec::new();
    for coalesce in [
        CoalesceMode::Disabled,
        CoalesceMode::Megapage,
        CoalesceMode::CloudGap {
            max_gap_bytes: 64 << 10,
            max_span_bytes: 1 << 20,
        },
    ] {
        let table = Table::open_blob(
            store.clone(),
            "run.amax",
            None,
            CloudReadOptions {
                use_meta_bundle: true,
                coalesce,
                load_inverted: false,
                load_leaf_filters: false,
            },
        )
        .unwrap();
        table.reset_file_reads();
        store.take_reads();
        let leaf = &table.leaves()[0];
        let ids: Vec<_> = ["a", "b", "c"]
            .into_iter()
            .map(|name| leaf.zero.schema.variants(&[field(name)]).next().unwrap().1)
            .collect();
        let cells: Vec<_> = leaf
            .read_columns(&ids)
            .unwrap()
            .into_iter()
            .map(|(id, col)| {
                (
                    id,
                    col.row(0)
                        .map(|(coords, cell)| (coords.to_vec(), cell.clone()))
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        assert_eq!(cells, *expected.get_or_insert_with(|| cells.clone()));
        let (_, ranges, _) = store.take_reads();
        assert_eq!(table.file_reads().0, ranges);
        counts.push(ranges);
    }
    assert_eq!(counts, [3, 2, 1]);
}

#[test]
fn stage16_corpus_pages_and_repeated_predicates() {
    let dir = tempfile::tempdir().unwrap();
    for (time, point, text) in [
        ("time_us", "did", "collection"),
        ("timestamp", "clientip", "request"),
        ("timestamp", "node", "message"),
    ] {
        let docs: Vec<_> = (0..2051)
            .map(|i| {
                let id = i % 701;
                let doc = format!(
                    r#"{{
                "{time}":{i},
                "{point}":"addr-{id:04}-long-suffix",
                "{text}":"body-{i:04}-unique-suffix",
                "items":["aa","body-{i:04}-unique-suffix"],
                "big":123456789012345678901234567890
            }}"#
                );
                match i % 31 {
                    0 => document(i, 1, None),
                    1 => document(i, 1, Some("{}")),
                    _ => document(i, 1, Some(&doc)),
                }
            })
            .collect();
        let build = |mode| {
            let file = dir.path().join(format!("{point}-{mode:?}.amax"));
            let mut writer = TableWriter::create_with_options(
                &file,
                TableOptions {
                    value_encoding: mode,
                    ..Default::default()
                },
            )
            .unwrap();
            writer.append(&docs).unwrap();
            writer.finish().unwrap();
            assert_eq!(
                &std::fs::read(&file).unwrap()[..8],
                if mode == ValueEncoding::Legacy {
                    b"ASTRSC05"
                } else {
                    b"ASTRSC06"
                }
            );
            Table::open(file, Some(Arc::new(BlockCache::new(4 << 20, 1)))).unwrap()
        };
        let old = build(ValueEncoding::Legacy);
        let new = build(ValueEncoding::FastLanes);
        let a = &old.leaves()[0];
        let b = &new.leaves()[0];
        for (name, kind, encoding) in [
            (time, VariantTag::Int64, Encoding::FastLanesInt),
            (point, VariantTag::Str, Encoding::DictFsst12),
            (text, VariantTag::Str, Encoding::Fsst12Strings),
        ] {
            let id = b.zero.typed_variant(&[field(name)], kind).unwrap();
            let meta = &b.zero.columns[id];
            assert_eq!(meta.encoding, encoding);
            // Skip the definition levels. A single length-prefixed stream
            // must exhaust the CRC-protected body, with no pack() marker.
            let data = std::fs::read(dir.path().join(format!("{point}-FastLanes.amax"))).unwrap();
            let at = meta.offset as usize;
            let mut input = wire::Input(wire::check_crc(&data[at..at + meta.wire_size]).unwrap());
            let (raw, wire) = b.column_structure_bytes(id).unwrap();
            input.len().unwrap();
            input.take(wire).unwrap();
            assert_eq!(input.bytes().unwrap().len(), meta.raw_size - raw);
            input.finish().unwrap();
        }
        for (path, needle) in [
            (vec![field(point)], "addr-0002-long-suffix"),
            (vec![field(text)], "body-0002-unique-suffix"),
            (
                vec![field("items"), PathStep::Each],
                "body-0002-unique-suffix",
            ),
        ] {
            for selected in [None, Some([705, 2, 0, 1, 2, 3, 704].as_slice())] {
                assert_eq!(
                    a.filter_str_eq_selected(&path, needle, selected).unwrap(),
                    b.filter_str_eq_selected(&path, needle, selected).unwrap()
                );
                for n in [0, 3, 4, 7, needle.len()] {
                    assert_eq!(
                        a.filter_str_prefix_selected(&path, &needle[..n], selected)
                            .unwrap(),
                        b.filter_str_prefix_selected(&path, &needle[..n], selected)
                            .unwrap()
                    );
                }
            }
        }
        // The predicate reads compressed bytes. Projection must still fault
        // the decoded column into the cache on its first access.
        let id = b
            .zero
            .typed_variant(&[field(point)], VariantTag::Str)
            .unwrap();
        assert!(b.column_bytes_read(id) > 0);
        b.reset_read_stats();
        b.read_column(id).unwrap();
        assert_eq!(b.column_bytes_read(id), b.zero.columns[id].wire_size as u64);
        let rows: Vec<_> = (0..docs.len()).collect();
        assert_eq!(a.assemble(&rows).unwrap(), b.assemble(&rows).unwrap());
    }
}
