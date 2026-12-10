use super::*;
use crate::schemaless::{
    Document, JsonValue, LeafFilterKind, PathStep, Table, TableLeafFilters, TableOptions,
    TableWriter,
};

fn random(value: u64) -> u64 {
    xxhash_rust::xxh3::xxh3_64(&value.to_le_bytes())
}

fn numeric(keys: &[u64]) -> Vec<Box<dyn RangeFilter>> {
    vec![
        Box::new(BlockedBloom::build_u64(keys, 8.0)),
        Box::new(SuRF::build_u64(keys, SuffixMode::None, 20.0)),
        Box::new(SuRF::build_u64(keys, SuffixMode::Hash(16), 24.0)),
        Box::new(SuRF::build_u64(keys, SuffixMode::Real(16), 24.0)),
        Box::new(Proteus::build_for_range(keys, 14.0, 256)),
        Box::new(Snarf::build(keys, 14.0)),
        Box::new(MementoFilter::build(keys, 14.0, 16)),
        Box::new(AerisFilter::build(keys, 14.0, 16)),
    ]
}

#[test]
fn every_numeric_point_and_closed_range_has_zero_false_negatives() {
    let mut datasets = [
        (0..2048).map(random).collect::<Vec<_>>(),
        (0..2048)
            .map(|i| (random(i % 32) & !4095) | (i / 32 * 3))
            .collect(),
        (0..1024).map(|i| i * 3 + i % 7).collect(),
    ];
    for keys in &mut datasets {
        keys.extend([0, 1, 255, 256, u64::MAX - 1, u64::MAX]);
        keys.sort_unstable();
        keys.dedup();
        let filters = numeric(keys);
        let grf = Grf::build(keys, 4, 14.0);
        for &key in keys.iter() {
            for (i, filter) in filters.iter().enumerate() {
                assert!(filter.may_contain_u64(key), "filter {i}, key {key}");
                assert!(filter.may_contain_bytes(&key.to_be_bytes()));
                assert!(!filter.may_contain_range_u64(1, 0));
            }
            assert!(grf.probe_point(key, grf.shape()).contains(&(3, 0)));
            for width in [1_u64, 16, 256, 4096] {
                for offset in [0, width / 2, width - 1] {
                    let lo = key.saturating_sub(offset);
                    let hi = lo.saturating_add(width - 1);
                    for (i, filter) in filters.iter().enumerate() {
                        assert!(
                            filter.may_contain_range_u64(lo, hi),
                            "filter {i}, {lo}..={hi}, key {key}"
                        );
                    }
                    assert!(grf.probe_range(lo, hi, grf.shape()).contains(&(3, 0)));
                }
            }
        }
    }
    for filter in numeric(&[]) {
        assert!(!filter.may_contain_u64(0));
    }
}

#[test]
fn surf_checks_all_prefix_string_intervals_in_dense_and_sparse_tries() {
    let mut universe = vec![Vec::new()];
    for a in [0, b'a', b'b', 255] {
        universe.push(vec![a]);
        for b in [0, b'a', b'b', 255] {
            universe.push(vec![a, b]);
            for c in [0, b'a', b'b', 255] {
                universe.push(vec![a, b, c]);
            }
        }
    }
    universe.extend([
        b"ab".to_vec(),
        b"abc".to_vec(),
        b"abcde".to_vec(),
        b"abcf".to_vec(),
    ]);
    universe.sort_unstable();
    universe.dedup();
    for omit in 0..5 {
        let keys: Vec<_> = universe
            .iter()
            .enumerate()
            .filter_map(|(i, key)| (i % 5 != omit).then_some(key))
            .collect();
        let mut filters: Vec<Box<dyn RangeFilter>> =
            vec![Box::new(BlockedBloom::build(&keys, 8.0))];
        for ratio in [1, 64, usize::MAX] {
            for mode in [
                SuffixMode::None,
                SuffixMode::Hash(11),
                SuffixMode::Real(7),
                SuffixMode::Real(16),
            ] {
                filters.push(Box::new(SuRF::build_with_ratio(&keys, mode, ratio)));
            }
        }
        for low in &universe {
            for high in &universe {
                let present = keys.iter().any(|&key| key >= low && key <= high);
                for filter in &filters {
                    let maybe = filter.may_contain_range_bytes(low, high);
                    assert!(!present || maybe, "{low:?}..={high:?}");
                    assert!(low <= high || !maybe);
                }
            }
        }
    }
    let surf = SuRF::build(&[b"a", b"ab".as_slice(), b"abc"], SuffixMode::Real(16));
    assert!(!surf.may_contain_bytes(b"abcd"));
    assert!(!surf.may_contain_range_bytes(b"abcd", b"abz"));
    let mut dense_keys: Vec<_> = (0_u16..32768).map(|key| key.to_be_bytes()).collect();
    dense_keys.extend((32768_u16..65535).map(u16::to_be_bytes));
    let dense = SuRF::build_with_ratio(&dense_keys, SuffixMode::Real(5), 1);
    for key in &dense_keys {
        assert!(dense.may_contain_bytes(key));
    }
    assert!(!dense.may_contain_bytes(&u16::MAX.to_be_bytes()));
}

#[test]
fn aeris_permanently_repairs_more_than_a_thousand_false_positives() {
    let keys: Vec<_> = (0..4096).map(|i| i * 4096 + 7).collect();
    let mut filter = AerisFilter::build(&keys, 5.0, 16);
    let initial_bytes = filter.memory_bytes();
    let mut misses = Vec::new();
    for i in 0..1_000_000 {
        let key = (random(i) % (4096 * 256)) * 16 + 7;
        let (low, high) = if i % 2 == 0 {
            (key, key)
        } else {
            (key - 3, key + 2)
        };
        if key % 4096 == 7 || !filter.may_contain_range_u64(low, high) {
            continue;
        }
        let adapted = if low == high {
            filter.adapt_point(low)
        } else {
            filter.adapt_range(low, high)
        };
        assert!(adapted);
        assert!(!filter.may_contain_range_u64(low, high));
        misses.push((low, high));
        if misses.len() == 1200 {
            break;
        }
    }
    assert_eq!(filter.adaptations(), 1200);
    for (lo, hi) in misses {
        assert!(!filter.may_contain_range_u64(lo, hi));
    }
    for key in keys {
        assert!(filter.may_contain_u64(key));
        assert!(filter.may_contain_range_u64(key - 1, key));
        assert!(!filter.adapt_point(key));
    }
    assert!(filter.adapt_range(8, 4096));
    assert!(!filter.may_contain_range_u64(8, 4096));
    assert!(filter.avg_ext_bits() > 0.0);
    assert!(filter.memory_bytes() > initial_bytes);
}

type Layout = Vec<Vec<Vec<u64>>>;

fn verify_snapshot(filter: &Grf, shape: &LsmShape, layout: &Layout) {
    assert_eq!(
        shape
            .run_counts()
            .iter()
            .map(|&n| usize::from(n))
            .collect::<Vec<_>>(),
        layout.iter().map(Vec::len).collect::<Vec<_>>()
    );
    for (level, runs) in layout.iter().enumerate() {
        for (run, keys) in runs.iter().enumerate() {
            for &key in keys {
                assert!(filter.probe_point(key, shape).contains(&(level, run)));
                assert!(
                    filter
                        .probe_range(key.saturating_sub(8), key.saturating_add(7), shape)
                        .contains(&(level, run))
                );
            }
        }
    }
}

#[test]
fn grf_thirty_flushes_twelve_compactions_and_pinned_snapshots() {
    let mut base: Vec<_> = (0..8192).map(random).collect();
    base.extend([0, u64::MAX]);
    base.sort_unstable();
    let mut grf = Grf::build(&base, 4, 16.0);
    let mut layout = vec![vec![], vec![], vec![], vec![base]];
    let mut pinned = Vec::new();
    let mut compactions = 0;
    for flush in 1..=30 {
        let mut keys: Vec<_> = (0..31).map(|i| random(10_000 + 31 * flush + i)).collect();
        keys.push(0);
        keys.sort_unstable();
        grf.on_flush(&keys);
        layout[0].push(keys);
        if [1, 5, 12, 20, 30].contains(&flush) {
            pinned.push((grf.shape().clone(), layout.clone()));
        }
        if flush % 2 == 0 && compactions < 12 {
            let target = if compactions % 3 == 2 { 2 } else { 1 };
            let mut compacted = Vec::new();
            for level in &mut layout[..target] {
                compacted.extend(level.drain(..).flatten());
            }
            compacted.sort_unstable();
            compacted.dedup();
            layout[target].push(compacted);
            grf.on_compaction(target - 1, target);
            compactions += 1;
        }
        // Exercise old snapshots while the shape still changes.
        for (shape, layout) in &pinned {
            for (level, runs) in layout.iter().enumerate() {
                for (idx, keys) in runs.iter().enumerate() {
                    assert!(grf.probe_point(keys[0], shape).contains(&(level, idx)));
                }
            }
        }
    }
    assert_eq!(compactions, 12);
    verify_snapshot(&grf, grf.shape(), &layout);
    let positives = (90_000..100_000)
        .filter(|&i| !grf.probe_point(random(i), grf.shape()).is_empty())
        .count();
    assert!(
        positives < 1000,
        "{positives} of 10000 negative queries returned a candidate"
    );
    let mut merged: Vec<_> = layout.into_iter().flatten().flatten().collect();
    merged.sort_unstable();
    merged.dedup();
    grf.on_last_level_compaction(&merged);
    grf.on_flush(&[0, 99999, u64::MAX]);
    for (shape, layout) in &pinned {
        verify_snapshot(&grf, shape, layout);
    }
    for &key in &merged {
        assert!(grf.probe_point(key, grf.shape()).contains(&(3, 0)));
    }
}

#[test]
fn table_filters_on_orthogonal_astrsc05_leaves() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("orthogonal.amax");
    let options = TableOptions {
        max_leaf_rows: 8,
        max_dynamic_paths: 0,
        ..TableOptions::default()
    };
    let mut writer = TableWriter::create_with_options(&file, options).unwrap();
    let rows: Vec<_> = (0..64_u64)
        .map(|i| {
            let time = i as i64 % 8 * 100_000 + i as i64 / 8 * 16 - 400_000;
            let did = format!("did:{i}");
            let json = format!(r#"{{"time_us":{time},"did":"{did}"}}"#);
            Document {
                key: i.to_be_bytes().to_vec(),
                seq: 1,
                value: Some(JsonValue::parse(&json).unwrap()),
            }
        })
        .collect();
    writer.append(&rows).unwrap();
    writer.finish().unwrap();
    assert_eq!(&std::fs::read(&file).unwrap()[..8], b"ASTRSC05");
    let table = Table::open(&file, None).unwrap();
    let time = [PathStep::field("time_us")];
    let did = [PathStep::field("did")];
    for kind in [
        LeafFilterKind::SurfReal,
        LeafFilterKind::Proteus,
        LeafFilterKind::Snarf,
        LeafFilterKind::Memento,
        LeafFilterKind::Aeris,
    ] {
        let filter = TableLeafFilters::build_int64(&table, &time, kind, 14.0, 16).unwrap();
        let mut pruned = 0;
        for low in -16..128 {
            let expected: Vec<_> = table
                .leaves()
                .iter()
                .enumerate()
                .filter_map(|(i, leaf)| {
                    let rows = leaf.filter_int64(&time, Some(low), Some(low + 5)).unwrap();
                    pruned += usize::from(!filter.may_contain_int64_range(i, low, low + 5));
                    (!rows.is_empty()).then_some((i, rows))
                })
                .collect();
            assert_eq!(
                table
                    .filter_int64_with_leaf_filters(&time, low, low + 5, &filter)
                    .unwrap(),
                expected
            );
        }
        assert!(pruned > 0, "{kind:?}");
    }
    for kind in [
        LeafFilterKind::BlockedBloom,
        LeafFilterKind::SurfHash,
        LeafFilterKind::SurfReal,
    ] {
        let filter = TableLeafFilters::build_str(&table, &did, kind, 12.0).unwrap();
        for i in 0..64 {
            let result = table
                .filter_str_with_leaf_filters(&did, &format!("did:{i}"), &filter)
                .unwrap();
            assert_eq!(result, vec![(i / 8, vec![(i % 8) as u16])]);
        }
    }
    let filter =
        TableLeafFilters::build_int64(&table, &time, LeafFilterKind::Aeris, 14.0, 16).unwrap();
    table.bitmap().mark_deleted(0).unwrap();
    assert!(
        table
            .filter_int64_with_leaf_filters(&time, -400_000, -400_000, &filter)
            .unwrap()
            .is_empty()
    );
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(32))]

    #[test]
    fn arbitrary_byte_strings_and_closed_bounds_preserve_surf_hits(
        mut keys in proptest::collection::vec(proptest::collection::vec(proptest::num::u8::ANY, 0..12), 1..128),
        endpoints in proptest::collection::vec(proptest::collection::vec(proptest::num::u8::ANY, 0..12), 2..32),
        width in 0_u8..=16,
    ) {
        keys.sort_unstable();
        keys.dedup();
        let hash = SuRF::build(&keys, SuffixMode::Hash(width));
        let real = SuRF::build_with_ratio(&keys, SuffixMode::Real(width), 1);
        for key in &keys {
            proptest::prop_assert!(hash.may_contain_bytes(key));
            proptest::prop_assert!(real.may_contain_bytes(key));
        }
        for a in &endpoints {
            for b in &endpoints {
                let i = keys.partition_point(|key| key < a);
                if keys.get(i).is_some_and(|key| key <= b) {
                    proptest::prop_assert!(hash.may_contain_range_bytes(a, b));
                    proptest::prop_assert!(real.may_contain_range_bytes(a, b));
                }
            }
        }
    }
}

#[test]
fn persistent_bloom_and_snarf_codecs_validate_payloads() {
    use crate::format::Decoder;

    let keys: Vec<_> = (0..2049).map(|i| (i * i * 37) as u64).collect();
    let bloom = BlockedBloom::build_u64(&keys, 12.0);
    let snarf = Snarf::build(&keys, 14.0);
    let mut bloom_bytes = Vec::new();
    let mut snarf_bytes = Vec::new();
    bloom.encode(&mut bloom_bytes);
    snarf.encode(&mut snarf_bytes);
    let b = BlockedBloom::decode(&mut Decoder::new(&bloom_bytes)).unwrap();
    let s = Snarf::decode(&mut Decoder::new(&snarf_bytes)).unwrap();
    for &key in &keys {
        assert!(b.may_contain_u64(key));
        assert!(s.may_contain_u64(key));
        assert_eq!(
            s.may_contain_range_u64(key + 1, key + 10),
            snarf.may_contain_range_u64(key + 1, key + 10)
        );
    }
    for end in [0, 4, bloom_bytes.len() - 1] {
        assert!(BlockedBloom::decode(&mut Decoder::new(&bloom_bytes[..end])).is_err());
    }
    for end in [0, 4, 16, snarf_bytes.len() / 2, snarf_bytes.len() - 1] {
        assert!(Snarf::decode(&mut Decoder::new(&snarf_bytes[..end])).is_err());
    }
    bloom_bytes[0] = 65;
    assert!(BlockedBloom::decode(&mut Decoder::new(&bloom_bytes)).is_err());
    let knots = u32::from_le_bytes(snarf_bytes[17..21].try_into().unwrap()) as usize;
    let block = 25 + knots * 16;
    for (offset, value) in [
        (0, 2),
        (block + 18, 64),
        (block + 19, 33),
        (block + 20, 0),
        (block + 32, 0),
    ] {
        let mut malformed = snarf_bytes.clone();
        malformed[offset] = value;
        assert!(
            Snarf::decode(&mut Decoder::new(&malformed)).is_err(),
            "offset {offset}"
        );
    }
    snarf_bytes.push(0);
    assert!(Snarf::decode(&mut Decoder::new(&snarf_bytes)).is_err());
    for keys in [&[][..], &[u64::MAX][..]] {
        let mut payload = Vec::new();
        Snarf::build(keys, 32.0).encode(&mut payload);
        let filter = Snarf::decode(&mut Decoder::new(&payload)).unwrap();
        assert_eq!(filter.may_contain_u64(u64::MAX), !keys.is_empty());
    }
}
