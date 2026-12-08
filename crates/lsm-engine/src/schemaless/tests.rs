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
    assert_eq!(table.leaves()[0].zero.rows[0].seq, 1);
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
    assert_eq!(output.zero.rows, reference.zero.rows);
    assert!(!output.zero.rows[2].live && !output.zero.rows[3].live);
    let rows: Vec<_> = (0..output.zero.rows.len()).collect();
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
fn astrsc01_fixture_remains_readable_and_migrates_to_astrsc02() {
    // Frozen output from the Stage 6 writer (ce5244e, sys format ASTRSC01).
    let dir = tempfile::tempdir().unwrap();
    let old = dir.path().join("old");
    let new = dir.path().join("new");
    let fixture = include_bytes!("fixtures/astrsc01.amax");
    assert_eq!(&fixture[..8], b"ASTRSC01");
    std::fs::write(&old, fixture).unwrap();
    let old = Table::open(old, None).unwrap();
    compact(&[&old], &new, 2).unwrap();
    assert_eq!(&std::fs::read(&new).unwrap()[..8], b"ASTRSC02");
    let new = Table::open(new, None).unwrap();
    let expected =
        json(r#"{"kept":5,"spill":{"list":[null,{},[],123456789012345678901.1234],"x":9,"x":11}}"#);
    for table in [&old, &new] {
        let leaf = &table.leaves()[0];
        assert!(!leaf.zero.rows[1].live);
        let docs = leaf.assemble(&[0, 1]).unwrap();
        assert!(docs[0].as_ref().unwrap().semantic_eq(&expected));
        assert!(docs[1].is_none());
        let x = leaf
            .project_variant(&[field("spill"), field("x")], VariantTag::Int64)
            .unwrap();
        assert_eq!(x.row(0).collect::<Vec<_>>(), [&Cell::Int64(9)]);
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

    let rows: Vec<_> = leaf
        .zero
        .rows
        .iter()
        .enumerate()
        .filter_map(|(i, row)| row.live.then_some(i))
        .collect();
    let docs = leaf.assemble(&rows).unwrap();
    let selected: Vec<_> = (0..leaf.zero.rows.len() as u16)
        .rev()
        .filter(|row| row % 3 != 0)
        .flat_map(|row| [row, row])
        .collect();
    let selections = [None, Some(selected.as_slice()), Some(&[][..])];
    for path in paths {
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
        let mut distinct = BTreeSet::new();
        leaf.visit_distinct_str(path, &mut |key| {
            assert!(distinct.insert(key.to_owned()), "emitted {key:?} twice");
        })
        .unwrap();
        assert_eq!(
            distinct,
            strings.iter().flatten().map(|s| s.to_string()).collect()
        );
        for selection in selections {
            let chosen: Vec<_> = rows
                .iter()
                .zip(&strings)
                .filter(|(row, _)| selection.is_none_or(|s| s.contains(&(**row as u16))))
                .map(|(_, strings)| strings)
                .collect();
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
    let docs: Vec<_> = (0..MAX_LEAF_ROWS as u32)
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
    assert_eq!(dict.codes.len(), MAX_LEAF_ROWS);
    assert!(page.offsets.is_empty());
    assert_eq!(page.range(101), 101..102);
    assert!(page.memory_size() >= MAX_LEAF_ROWS * size_of::<u32>() + 37);
    assert!(page.memory_size() < 17 << 10);
    leaf.reset_read_stats();
    let warm = leaf.read(id, crate::ReadOrigin::Query).unwrap();
    assert!(Arc::ptr_eq(&page, &warm));
    assert_eq!(leaf.column_bytes_read(id), 0);
}
