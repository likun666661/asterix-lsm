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
    fn heterogeneous_json_text_and_amax_round_trip(
        values in proptest::collection::vec(mixed_json(), 1..12),
        limit in prop_oneof![0usize..22, Just(512)],
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("table");
        let mut docs = vec![
            document(0, 1, Some(r#"{"s":{"cid":"a","uri":"b"},"v":42,"n":null,"a":[[],[{},null,[],{"z":[[{"x":0}]]}]]}"#)),
            document(1, 2, Some(r#"{"s":"did","v":"42","a":[],"_overflow":[]}"#)),
            document(2, 3, Some(r#"{"s":[],"v":{},"a":[[{"z":[[{"x":1}]]}]],"duplicate": {"x":5,"x":9}}"#)),
        ];
        for (i, value) in values.into_iter().enumerate() {
            let row = JsonValue::Object(vec![
                ("s".into(), value.clone()),
                ("v".into(), JsonValue::Array(vec![value, JsonValue::Object(Vec::new())])),
                (format!("late-field-{i}"), JsonValue::Bool(true)),
            ]);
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
        let before = super::json::TEXT_OPERATIONS.get();
        compact(&inputs, &merged, limit).unwrap();
        assert_eq!(super::json::TEXT_OPERATIONS.get(), before);
        compact_reassemble(&inputs, &oracle, limit).unwrap();
        let merged = Table::open(merged, None).unwrap();
        let oracle = Table::open(oracle, None).unwrap();
        compact(&[&merged], &repeated, 3).unwrap();
        let repeated = Table::open(repeated, None).unwrap();
        let expected = &oracle.leaves()[0];
        for result in [&merged, &repeated] {
            let actual = &result.leaves()[0];
            assert_eq!(actual.zero.rows, expected.zero.rows);
            let ordinals = (0..actual.zero.rows.len()).collect::<Vec<_>>();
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
    let (_, sparse) = leaf
        .zero
        .schema
        .variants(&[field("sparse")])
        .next()
        .unwrap();
    assert_eq!(leaf.zero.columns[sparse].present_count, 0);
    assert!(leaf.read_column(sparse).unwrap().row(0).next().is_none());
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
    assert_eq!(table.leaves()[0].zero.rows[0].seq, 1);
    assert_eq!(
        table.leaves()[0].assemble(&[0]).unwrap(),
        vec![rows[0].value.clone()]
    );
    assert_eq!(dir.path().read_dir().unwrap().count(), 1);
}

#[test]
fn dense_projection_skips_overflow_even_when_its_path_filter_hits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("overflow");
    let docs = vec![
        document(0, 1, Some(r#"{"kept":1,"other":888}"#)),
        document(1, 1, Some(r#"{"kept":2,"other":999}"#)),
    ];
    // Simulate a conservative overflow-index hit for the admitted path.
    let mut shredded = super::shred::Shredded::from_docs(&docs, 2).unwrap();
    shredded
        .overflow_index
        .insert(&[super::schema::StepRef::Field("kept")]);
    let rows = docs
        .iter()
        .map(|row| RowMeta {
            key: row.key.clone(),
            seq: row.seq,
            live: true,
        })
        .collect::<Vec<_>>();
    let mut writer = TableWriter::create(&path, 2).unwrap();
    writer.append_columns(&rows, shredded).unwrap();
    writer.finish().unwrap();
    let table = Table::open(&path, None).unwrap();
    let leaf = &table.leaves()[0];
    let kept = [field("kept")];
    assert!(leaf.zero.overflow_index.may_affect(&kept, false));
    assert_eq!(
        leaf.project(&kept).unwrap().row(0).next(),
        Some(&JsonValue::Int64(1))
    );
    let variant = leaf.project_variant(&kept, VariantTag::Int64).unwrap();
    assert!(matches!(variant.row(1).next(), Some(Cell::Int64(2))));
    assert_eq!(leaf.column_bytes_read(leaf.zero.overflow_column()), 0);
    let other = leaf
        .project_variant(&[field("other")], VariantTag::Int64)
        .unwrap();
    assert!(matches!(other.row(1).next(), Some(Cell::Int64(999))));
    assert!(leaf.column_bytes_read(leaf.zero.overflow_column()) > 0);
}
