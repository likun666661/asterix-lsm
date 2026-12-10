use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use crate::BlockCache;
use crate::inverted::{
    DictLayout, IndexBuilder, IndexReader, InvSource, InvertedIndexStats, InvertedQuery,
    PostingPolicy,
};

use super::*;

fn term(text: &str) -> InvertedQuery {
    InvertedQuery::Term(text.to_owned())
}

fn path() -> Vec<PathStep> {
    vec![PathStep::field("message")]
}

fn array_path() -> Vec<PathStep> {
    vec![
        PathStep::field("items"),
        PathStep::Each,
        PathStep::field("text"),
    ]
}

fn document(key: u32, seq: u64, text: Option<&str>) -> Document {
    Document {
        key: key.to_be_bytes().to_vec(),
        seq,
        value: text.map(|text| JsonValue::parse(text).unwrap()),
    }
}

fn options() -> TableOptions {
    TableOptions {
        inverted_paths: vec![path(), array_path()],
        max_leaf_rows: 133,
        max_dynamic_paths: 1,
        ..TableOptions::default()
    }
}

fn write(path: &Path, docs: &[Document], options: TableOptions, threads: usize) {
    let mut writer = TableWriter::create_with_options(path, options).unwrap();
    for batch in docs.chunks(1_027) {
        writer.append_parallel(batch, threads).unwrap();
    }
    writer.finish().unwrap();
}

#[test]
fn embedded_region_is_byte_identical_to_stage4() {
    let dir = tempfile::tempdir().unwrap();
    for layout in [DictLayout::DirectFst, DictLayout::BlockFst] {
        let builder = || {
            let mut builder = IndexBuilder::default();
            for row in 0..300 {
                builder.add(row, |emit| {
                    if row < 2 {
                        emit("two");
                    }
                    if row < 50 {
                        emit("few");
                    }
                    emit("all");
                });
            }
            builder
        };
        let standalone = dir.path().join(format!("{layout:?}"));
        let stats = builder()
            .write(&standalone, 300, layout, PostingPolicy::Hybrid3Tier, 100)
            .unwrap();
        let (region, region_stats) = builder()
            .write_to_vec(300, layout, PostingPolicy::Hybrid3Tier, 100)
            .unwrap();
        assert_eq!(region, fs::read(standalone).unwrap());
        assert_eq!(region_stats, stats);
        let embed = dir.path().join("embed");
        let mut bytes = b"prefix".to_vec();
        builder()
            .write_region(&mut bytes, 300, layout, PostingPolicy::Hybrid3Tier, 100)
            .unwrap();
        bytes.extend_from_slice(b"suffix");
        fs::write(&embed, bytes).unwrap();
        let source = InvSource::File(Arc::new(File::open(&embed).unwrap()));
        let reader = IndexReader::open_region(source.clone(), 6, region.len() as u64).unwrap();
        assert_eq!(
            reader
                .query(&term("few"), &mut InvertedIndexStats::default())
                .unwrap()
                .len(),
            50
        );
        assert!(IndexReader::open_region(source.clone(), 5, region.len() as u64).is_err());
        assert!(IndexReader::open_region(source, u64::MAX, 10).is_err());
    }
}

#[test]
fn multipath_ordinal_tiers_parallel_tombstones_and_crc() {
    let dir = tempfile::tempdir().unwrap();
    let table_path = dir.path().join("rows.amax");
    let parallel = dir.path().join("parallel.amax");
    let ablation = dir.path().join("plain.amax");
    let docs: Vec<_> = (0..2700).map(|row| {
        let mut text = "Always always".to_owned();
        for (limit, token) in [(1, "single"), (2, "pair"), (3, "three"), (2048, "delta"), (2049, "dense")] {
            if row < limit { text.push_str(&format!(" {token}")); }
        }
        let doc = format!(r#"{{"message":"{text}","items":[{{"text":"NESTED"}},{{"text":"word tést"}}],"message":"ignored duplicate"}}"#);
        document(row, 1, (row != 2499).then_some(doc.as_str()))
    }).collect();
    write(&table_path, &docs, options(), 1);
    write(&parallel, &docs, options(), 8);
    write(
        &ablation,
        &docs,
        TableOptions {
            inverted_paths: vec![],
            ..options()
        },
        1,
    );
    assert_eq!(fs::read(&table_path).unwrap(), fs::read(ablation).unwrap());
    let sidecar = inverted_sidecar_path(&table_path);
    let bytes = fs::read(&sidecar).unwrap();
    assert_eq!(bytes, fs::read(inverted_sidecar_path(&parallel)).unwrap());
    let table = Table::open(&table_path, None).unwrap();
    let index = table.inverted().unwrap();
    assert_eq!(index.paths().count(), 2);
    let mut stats = InvertedIndexStats::default();
    assert_eq!(
        index
            .reader(&path())
            .unwrap()
            .stats
            .tiers
            .map(|tier| tier.terms),
        [1, 1, 2, 2]
    );
    for (token, hits) in [
        ("single", 1),
        ("pair", 2),
        ("three", 3),
        ("delta", 2048),
        ("dense", 2049),
        ("always", 2699),
        ("absent", 0),
    ] {
        assert_eq!(
            table
                .count_inverted(&path(), &term(token), None, &mut stats)
                .unwrap(),
            Some(hits)
        );
    }
    assert_eq!(stats.inline_hits, 2);
    assert_eq!(stats.for_delta_hits, 2);
    assert_eq!(stats.roaring_hits, 2);
    let query = InvertedQuery::All(vec!["nested".into(), "word".into()]);
    let hits = table
        .eval_inverted(&array_path(), &query, &mut stats)
        .unwrap()
        .unwrap();
    assert_eq!(hits.iter().map(|(_, rows)| rows.len()).sum::<usize>(), 2699);
    assert!(hits.len() > 1);
    for (leaf, rows) in hits {
        assert!(rows.windows(2).all(|window| window[0] < window[1]));
        assert_eq!(
            table.leaves()[leaf]
                .filter_text_selected(&array_path(), &query, None)
                .unwrap(),
            rows
        );
    }
    table.reset_file_reads();
    table.bitmap().mark_deleted(0).unwrap();
    let mut mow = TableBitmap::new(&table);
    mow.mark_leaf_ordinals(&table, 0, &[1]);
    assert_eq!(
        table
            .count_inverted(&path(), &term("pair"), Some(&mow), &mut stats)
            .unwrap(),
        Some(0)
    );
    assert_eq!(table.file_reads(), (0, 0));
    assert_eq!(
        split_hits_by_leaf(&[0, 3, 6, 10], &[1, 2, 6, 9]),
        vec![(0, vec![1, 2]), (2, vec![0, 3])]
    );
    assert!(
        Table::open_without_inverted(&table_path, None)
            .unwrap()
            .inverted()
            .is_none()
    );

    let footer = bytes.len() - 24;
    let directory = u64::from_le_bytes(bytes[footer..footer + 8].try_into().unwrap()) as usize;
    for offset in [8, footer + 16, directory] {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        fs::write(&sidecar, damaged).unwrap();
        assert!(Table::open(&table_path, None).is_err(), "offset {offset}");
    }
    // The canonical first path is items[].text. Its first posting contains
    // the Roaring list for "nested".
    let mut damaged = bytes.clone();
    damaged[28 + 36] ^= 1;
    fs::write(&sidecar, damaged).unwrap();
    let table = Table::open(&table_path, None).unwrap();
    assert!(
        table
            .count_inverted(&array_path(), &term("nested"), None, &mut stats)
            .is_err()
    );
}

#[test]
fn compact_rebuilds_inverted_paths_from_surviving_typed_and_shared_values() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("base");
    let delta = dir.path().join("delta");
    let out = dir.path().join("out");
    let before = r#"{"message":"OLD token","items":[{"text":"blue"}]}"#;
    let after = r#"{"message":"NEW token","items":[{"text":"green"},{"text":"blue"}]}"#;
    write(
        &base,
        &[
            document(0, 1, Some(before)),
            document(1, 1, Some(before)),
            document(4, 1, Some(before)),
        ],
        options(),
        1,
    );
    write(
        &delta,
        &[
            document(0, 2, None),
            document(1, 2, Some(after)),
            document(2, 2, Some(after)),
        ],
        TableOptions {
            inverted_paths: vec![],
            ..options()
        },
        1,
    );
    let base = Table::open(&base, None).unwrap();
    let delta = Table::open(&delta, None).unwrap();
    let before = json_text_operations();
    compact_with_options(&[&base, &delta], &out, options()).unwrap();
    assert_eq!(json_text_operations(), before);
    let mut stats = InvertedIndexStats::default();
    let check = |out: &Path, stats: &mut InvertedIndexStats| {
        let table = Table::open(out, None).unwrap();
        assert_eq!(
            table
                .count_inverted(&path(), &term("old"), None, stats)
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            table
                .count_inverted(&path(), &term("new"), None, stats)
                .unwrap(),
            Some(2)
        );
        assert_eq!(
            table
                .count_inverted(&array_path(), &term("green"), None, stats)
                .unwrap(),
            Some(2)
        );
        assert_eq!(
            table
                .count_inverted(&array_path(), &term("blue"), None, stats)
                .unwrap(),
            Some(3)
        );
        assert!(table.file_reads().0 > 0);
    };
    check(&out, &mut stats);
    let policy = dir.path().join("out-policy");
    compact_with_policy(&[&base, &delta], &policy, 1, PathPolicy::ArrivalOrder).unwrap();
    check(&policy, &mut stats);
    assert_eq!(json_text_operations(), before);
    let mem = MemComponent::new(vec![document(4, 3, None)]);
    let tables = [&base, &delta];
    let stack = ComponentStack::new(Some(&mem), &tables);
    assert_eq!(
        stack
            .count_inverted(&path(), &term("old"), &mut stats)
            .unwrap(),
        0
    );
    assert_eq!(
        stack
            .count_inverted(&path(), &term("new"), &mut stats)
            .unwrap(),
        2
    );
}

#[test]
fn cloud_count_reads_only_warm_nvme_sidecar_ranges() {
    let dir = tempfile::tempdir().unwrap();
    let path_on_disk = dir.path().join("table.amax");
    let docs: Vec<_> = (0..400)
        .map(|id| document(id, 1, Some(r#"{"message":"hello cloud"}"#)))
        .collect();
    write(&path_on_disk, &docs, options(), 8);
    let objects = LocalFsBlobStore::new(dir.path().join("objects")).unwrap();
    let key = "run/table.amax";
    objects.put_file(key, &path_on_disk).unwrap();
    objects
        .put_file(&format!("{key}.inv"), &inverted_sidecar_path(&path_on_disk))
        .unwrap();
    objects
        .put(
            &format!("{key}.meta"),
            &extract_meta_bundle(&path_on_disk).unwrap(),
        )
        .unwrap();
    let cache = Arc::new(
        NvmeColumnCache::new(
            Arc::new(objects),
            dir.path().join("nvme"),
            1 << 20,
            NvmeCachePolicy::All,
        )
        .unwrap(),
    );
    let opened = || {
        Table::open_blob(
            cache.clone(),
            key,
            None,
            CloudReadOptions {
                load_leaf_filters: false,
                ..CloudReadOptions::default()
            },
        )
        .unwrap()
    };
    let table = opened();
    let query = InvertedQuery::All(vec!["hello".into(), "cloud".into()]);
    assert_eq!(
        table
            .count_inverted(&path(), &query, None, &mut InvertedIndexStats::default())
            .unwrap(),
        Some(400)
    );
    assert!(cache.stats().nvme_misses > 0);
    cache.reset_stats();
    // Reopen verifies that the FST, directory and posting ranges all come
    // from the same persistent cache, even with a fresh Table.
    let table = opened();
    table.reset_file_reads();
    for _ in 0..5 {
        assert_eq!(
            table
                .count_inverted(&path(), &query, None, &mut InvertedIndexStats::default())
                .unwrap(),
            Some(400)
        );
    }
    assert_eq!(table.file_reads(), (0, 0));
    assert!(cache.stats().nvme_hits >= 20);
    assert_eq!(cache.stats().nvme_misses, 0);
    let ablated = Table::open_blob(
        cache,
        key,
        None,
        CloudReadOptions {
            load_inverted: false,
            ..CloudReadOptions::default()
        },
    )
    .unwrap();
    assert!(ablated.inverted().is_none());
}

#[test]
fn mow_run_sidecars_survive_flush_and_recovery_and_retire_with_runs() {
    let root = tempfile::tempdir().unwrap();
    let base_file = root.path().join("base");
    write(
        &base_file,
        &[document(1, 0, Some(r#"{"message":"original text"}"#))],
        options(),
        1,
    );
    let open = || {
        let base = Arc::new(Table::open(&base_file, None).unwrap());
        SnapshotStore::open_with_mode(
            root.path(),
            base,
            Arc::new(BlockCache::new(1 << 20, 4)),
            options(),
            2,
            Some(2),
            SnapshotMode::Mow,
        )
        .unwrap()
    };
    let mut store = open();
    let pinned = store.live().snapshot();
    let mut stats = InvertedIndexStats::default();
    for generation in 1..=12 {
        let text = if generation % 2 == 0 {
            r#"{"message":"new even"}"#
        } else {
            r#"{"message":"new odd"}"#
        };
        store
            .commit(vec![
                document(1, generation, Some(text)),
                document(2, generation, None),
            ])
            .unwrap();
        store.live().snapshot().with_stack(|stack| {
            assert_eq!(
                stack
                    .count_inverted(&path(), &term("original"), &mut stats)
                    .unwrap(),
                0
            );
            assert_eq!(
                stack
                    .count_inverted(&path(), &term("new"), &mut stats)
                    .unwrap(),
                1
            );
        });
    }
    assert!(store.finish().unwrap().compactions > 0);
    assert!(!root.path().join("l0-1.amax.inv").exists());
    assert!(root.path().join("l1-12.amax.inv").exists());
    pinned.with_stack(|stack| {
        assert_eq!(
            stack
                .count_inverted(&path(), &term("original"), &mut stats)
                .unwrap(),
            1
        )
    });
    fs::write(root.path().join("l0-0.amax.inv"), b"orphan").unwrap();
    let store = open();
    assert!(!root.path().join("l0-0.amax.inv").exists());
    let snapshot = store.live().snapshot();
    assert_eq!(snapshot.generation, 12);
    assert!(
        snapshot
            .tables
            .iter()
            .all(|table| table.inverted().is_some())
    );
    snapshot.with_stack(|stack| {
        assert_eq!(
            stack
                .count_inverted(&path(), &term("even"), &mut stats)
                .unwrap(),
            1
        )
    });
    store.finish().unwrap();
}
