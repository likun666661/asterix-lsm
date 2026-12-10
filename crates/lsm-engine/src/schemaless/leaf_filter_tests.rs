use std::{fs, path::Path};

use super::{
    Document, JsonValue, LeafFilterSpec, PathPolicy, PathStep, PersistentFilterKind, Table,
    TableOptions, TableWriter, VariantTag, compact_with_options, compact_with_policy,
    filter_sidecar_path, json_text_operations,
};
use crate::Error;

fn options() -> TableOptions {
    use PersistentFilterKind::{BlockedBloom, Snarf};
    TableOptions {
        max_leaf_rows: 3,
        // Exercise the same Shared Data streams that compaction can promote.
        max_dynamic_paths: 0,
        inverted_paths: vec![vec![PathStep::field("name")]],
        leaf_filters: [
            (
                vec![PathStep::field("timestamp")],
                VariantTag::Int64,
                Snarf,
                14.0,
            ),
            (
                vec![PathStep::field("tags"), PathStep::Each],
                VariantTag::Str,
                BlockedBloom,
                12.25,
            ),
            (
                vec![PathStep::field("name")],
                VariantTag::Int64,
                BlockedBloom,
                12.0,
            ),
            (
                vec![PathStep::field("name")],
                VariantTag::Str,
                BlockedBloom,
                12.0,
            ),
        ]
        .into_iter()
        .map(|(path, value_type, kind, bits_per_key)| LeafFilterSpec {
            path,
            value_type,
            kind,
            bits_per_key,
        })
        .collect(),
        ..TableOptions::default()
    }
}

fn doc(key: u8, seq: u64, value: Option<&str>) -> Document {
    Document {
        key: vec![key],
        seq,
        value: value.map(|value| JsonValue::parse(value).unwrap()),
    }
}

fn build(path: &Path, options: TableOptions, docs: &[Document], threads: usize) {
    let mut writer = TableWriter::create_with_options(path, options).unwrap();
    writer.append_parallel(docs, threads).unwrap();
    writer.finish().unwrap();
}

#[test]
fn persistent_filters_cover_signed_values_arrays_shared_columns_and_empty_leaves() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("run.amax");
    let docs = [
        doc(
            1,
            0,
            Some(
                r#"{"timestamp":-9223372036854775808,"tags":["first",null,"last"],"name":"alpha"}"#,
            ),
        ),
        doc(
            2,
            0,
            Some(r#"{"timestamp":9223372036854775807,"tags":["middle"],"name":-35}"#),
        ),
        doc(
            3,
            0,
            Some(r#"{"timestamp":100000,"tags":[],"name":"omega","name":"ignored duplicate"}"#),
        ),
        doc(4, 0, None),
        doc(5, 0, Some("{}")),
        doc(6, 0, Some(r#"{"tags":[1,null,{}],"name":null}"#)),
    ];
    build(&path, options(), &docs, 1);
    let table = Table::open(&path, None).unwrap();
    let ablation = Table::open_without_filters(&path, None).unwrap();
    assert_eq!(table.leaf_filters().unwrap().specs().count(), 4);
    assert!(table.has_leaf_filters() && table.inverted().is_some());
    assert_eq!(
        table.filter_bytes(),
        fs::metadata(filter_sidecar_path(&path)).unwrap().len() as usize
    );
    assert!(!ablation.has_leaf_filters() && ablation.inverted().is_some());
    assert_eq!(ablation.filter_bytes(), 0);

    let time = [PathStep::field("timestamp")];
    let tags = [PathStep::field("tags"), PathStep::Each];
    let name = [PathStep::field("name")];
    table.reset_file_reads();
    for hit in [i64::MIN, i64::MAX, 100_000] {
        assert!(table.may_contain_int_leaf(0, &time, Some(hit), Some(hit)));
    }
    assert!(ablation.may_contain_int_leaf(0, &time, Some(i64::MIN / 2), Some(i64::MIN / 2 + 10)));
    assert!(!table.may_contain_int_leaf(0, &time, Some(i64::MIN / 2), Some(i64::MIN / 2 + 10)));
    assert!(table.may_contain_int_leaf(0, &time, None, Some(10)));
    assert!(!table.may_contain_int_leaf(1, &time, Some(i64::MIN), Some(i64::MAX)));
    assert!(table.may_contain_int_leaf(0, &name, Some(-35), Some(-35)));
    assert!(!table.may_contain_int_leaf(0, &name, Some(25), Some(25)));
    assert!(table.may_contain_int_leaf(0, &name, Some(25), Some(30)));
    for tag in ["first", "middle", "last"] {
        assert!(table.may_contain_str_leaf(0, &tags, tag));
        assert!(!table.may_contain_str_leaf(1, &tags, tag));
    }
    assert!(table.may_contain_str_leaf(0, &name, "omega"));
    assert!(!table.may_contain_str_leaf(0, &name, "ignored duplicate"));
    assert_eq!(table.file_reads(), (0, 0));

    let sidecar = filter_sidecar_path(&path);
    let valid = fs::read(&sidecar).unwrap();
    assert_eq!(&valid[..8], b"ASTRFL01");
    assert_eq!(u32::from_le_bytes(valid[12..16].try_into().unwrap()), 2);
    for offset in [9, 28, valid.len() - 1] {
        let mut corrupted = valid.clone();
        corrupted[offset] ^= 1;
        fs::write(&sidecar, corrupted).unwrap();
        assert!(matches!(
            Table::open(&path, None),
            Err(Error::Corruption(_))
        ));
        assert!(
            Table::open_without_filters(&path, None)
                .unwrap()
                .inverted()
                .is_some()
        );
    }
    // Recompute checksums so shape validation is tested independently.
    let mut wrong_leaf_count = valid.clone();
    wrong_leaf_count[12] = 3;
    let crc = crc32fast::hash(&wrong_leaf_count[..24]).to_le_bytes();
    wrong_leaf_count[24..28].copy_from_slice(&crc);
    fs::write(&sidecar, wrong_leaf_count).unwrap();
    assert!(matches!(
        Table::open(&path, None),
        Err(Error::Corruption(_))
    ));
    let mut bad_path = valid[..valid.len() - 4].to_vec();
    bad_path[29] = 42;
    bad_path.extend_from_slice(&crc32fast::hash(&bad_path[28..]).to_le_bytes());
    fs::write(&sidecar, bad_path).unwrap();
    assert!(matches!(
        Table::open(&path, None),
        Err(Error::Corruption(_))
    ));
}

#[test]
fn parallel_and_columnar_compaction_rebuild_identical_sidecars() {
    let dir = tempfile::tempdir().unwrap();
    let serial = dir.path().join("serial.amax");
    let parallel = dir.path().join("parallel.amax");
    let no_filter = dir.path().join("no-filter.amax");
    let compacted = dir.path().join("compacted.amax");
    let inferred = dir.path().join("inferred.amax");
    let docs: Vec<_> = (0..52)
        .map(|i| {
            let raw = format!(
                r#"{{"timestamp":{},"tags":["tag{i}"],"name":"any"}} "#,
                i as i64 * 1000 - 5000
            );
            doc(i, 0, (i % 7 != 0).then_some(raw.as_str()))
        })
        .collect();
    let opts = options();
    build(&serial, opts.clone(), &docs, 1);
    build(&parallel, opts.clone(), &docs, 8);
    build(
        &no_filter,
        TableOptions {
            leaf_filters: Vec::new(),
            ..opts.clone()
        },
        &docs,
        8,
    );
    assert_eq!(fs::read(&serial).unwrap(), fs::read(&no_filter).unwrap());
    assert_eq!(
        fs::read(super::inverted_sidecar_path(&parallel)).unwrap(),
        fs::read(super::inverted_sidecar_path(&no_filter)).unwrap()
    );
    assert!(!Table::open(&no_filter, None).unwrap().has_leaf_filters());

    let table = Table::open(&parallel, None).unwrap();
    let text = json_text_operations();
    compact_with_options(&[&table], &compacted, opts).unwrap();
    compact_with_policy(&[&table], &inferred, 0, PathPolicy::FrequencyRanked).unwrap();
    assert_eq!(json_text_operations(), text);
    let bytes = fs::read(filter_sidecar_path(&serial)).unwrap();
    for output in [&parallel, &compacted] {
        assert_eq!(fs::read(filter_sidecar_path(output)).unwrap(), bytes);
    }
    assert_eq!(
        Table::open(&inferred, None)
            .unwrap()
            .leaf_filters()
            .unwrap()
            .specs()
            .count(),
        4
    );

    let updates = dir.path().join("updates.amax");
    build(
        &updates,
        options(),
        &[
            doc(1, 1, None),
            doc(2, 1, Some(r#"{"timestamp":10000000,"name":"new value"}"#)),
        ],
        1,
    );
    let updates = Table::open(&updates, None).unwrap();
    let merged = dir.path().join("merged.amax");
    let text = json_text_operations();
    compact_with_options(&[&table, &updates], &merged, options()).unwrap();
    assert_eq!(json_text_operations(), text);
    let merged = Table::open(merged, None).unwrap();
    let time = [PathStep::field("timestamp")];
    assert!(!merged.may_contain_int_leaf(0, &time, Some(-4000), Some(-3000)));
    assert!(merged.may_contain_int_leaf(0, &time, Some(10000000), Some(10000000)));
    assert!(merged.get_document(&[1]).unwrap().is_none());
}

#[test]
fn validates_specs_and_empty_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("run.amax");
    let mut opts = options();
    let mut invalid = opts.clone();
    invalid.leaf_filters[0].bits_per_key = f64::NAN;
    assert!(matches!(
        TableWriter::create_with_options(&path, invalid),
        Err(Error::InvalidConfig(_))
    ));
    let mut invalid = opts.clone();
    invalid.leaf_filters[0].value_type = VariantTag::Str;
    assert!(matches!(
        TableWriter::create_with_options(&path, invalid),
        Err(Error::InvalidConfig(_))
    ));
    let mut invalid = opts.clone();
    invalid.leaf_filters.push(invalid.leaf_filters[0].clone());
    assert!(matches!(
        TableWriter::create_with_options(&path, invalid),
        Err(Error::InvalidConfig(_))
    ));
    opts.inverted_paths.clear();
    build(&path, opts, &[], 8);
    let table = Table::open(&path, None).unwrap();
    assert!(table.has_leaf_filters());
    assert!(table.leaves().is_empty());
}

#[test]
fn competing_writers_keep_the_winning_table_and_filter_together() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("run.amax");
    let gate = std::sync::Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let handles = [-50, 50].map(|value| {
            let (path, gate) = (&path, &gate);
            scope.spawn(move || {
                let mut writer = TableWriter::create_with_options(path, options()).unwrap();
                let raw = format!(r#"{{"timestamp":{value}}}"#);
                writer.append(&[doc(1, 0, Some(&raw))]).unwrap();
                gate.wait();
                (value, writer.finish())
            })
        });
        handles.map(|handle| handle.join().unwrap())
    });
    let winners: Vec<_> = results
        .iter()
        .filter(|(_, result)| result.is_ok())
        .collect();
    assert_eq!(winners.len(), 1);
    let (value, _) = winners[0];
    let table = Table::open(&path, None).unwrap();
    let time = [PathStep::field("timestamp")];
    assert_eq!(
        table
            .get_document(&[1])
            .unwrap()
            .unwrap()
            .field("timestamp"),
        Some(&JsonValue::Int64(*value))
    );
    assert!(table.may_contain_int_leaf(0, &time, Some(*value), Some(*value)));
    assert!(!table.may_contain_int_leaf(0, &time, Some(-value), Some(-value)));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 3);

    let unavailable = dir.path().join("unavailable.amax");
    fs::create_dir(filter_sidecar_path(&unavailable)).unwrap();
    let writer = TableWriter::create_with_options(&unavailable, options()).unwrap();
    assert!(writer.finish().is_err());
    assert!(!unavailable.exists());
    assert!(!super::inverted_sidecar_path(&unavailable).exists());
}
