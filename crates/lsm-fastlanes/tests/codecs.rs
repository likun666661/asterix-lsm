use lsm_fastlanes::*;
use proptest::prelude::*;

fn ints(u: &[u32], v: &[i64]) {
    let mut buf = Vec::new();
    FastLanesU32::encode_u32_slice(u, &mut buf);
    let mut out = Vec::new();
    FastLanesU32::decode_u32_slice(&buf, u.len(), &mut out).unwrap();
    assert_eq!(out, u);
    for i in (0..u.len()).step_by(31) {
        assert_eq!(FastLanesU32::get_u32(&buf, u.len(), i).unwrap(), u[i]);
    }
    assert!(FastLanesU32::get_u32(&buf, u.len(), u.len()).is_err());
    buf.clear();
    FastLanesI64::encode_i64_slice(v, &mut buf);
    let mut out = Vec::new();
    FastLanesI64::decode_i64_slice(&buf, v.len(), &mut out).unwrap();
    assert_eq!(out, v);
    for i in (0..v.len()).step_by(257) {
        assert_eq!(FastLanesI64::get_i64(&buf, v.len(), i).unwrap(), v[i]);
    }
    assert!(FastLanesI64::get_i64(&buf, v.len(), v.len()).is_err());
}

#[test]
fn widths_tails_and_layout() {
    for n in [0, 1, 1023, 1024, 1025, 4096, 15000] {
        ints(&vec![17; n], &vec![i64::MIN; n]);
        ints(
            &[0, u32::MAX].repeat(n / 2),
            &[i64::MIN, i64::MAX].repeat(n / 2),
        );
        let ts: Vec<_> = (0..n as i64).map(|x| x * 13 - 100000).collect();
        ints(&[], &ts);
        let mut b = vec![];
        FastLanesI64::encode_i64_slice(&ts, &mut b);
        if n >= 1024 {
            assert_ne!(b[0] & 128, 0);
        }
    }
    for w in 0..=64 {
        let mask = ((1u128 << w) - 1) as u64;
        let mut v: Vec<_> = (0..1024u64)
            .map(|x| (x.wrapping_mul(0x9e3779b97f4a7c15) & mask) as i64)
            .collect();
        v[1] = if w == 64 { i64::MAX } else { mask as i64 };
        if w == 64 {
            v[16] = i64::MIN;
        }
        v[17] = if w == 64 { i64::MIN } else { 0 };
        let u: Vec<_> = v.iter().map(|&x| x as u32).collect();
        ints(&u, &v);
        let mut buf = vec![];
        FastLanesI64::encode_i64_slice(&v, &mut buf);
        assert_eq!(buf[0], w);
    }
    let mut bits = vec![0; 1024];
    for i in [0, 128, 64, 32, 96] {
        bits[i] = 1;
    }
    let mut buf = vec![];
    FastLanesU32::encode_u32_slice(&bits, &mut buf);
    assert_eq!(buf.len(), 133);
    assert_eq!(&buf[5..9], &[3, 1, 1, 1]);
}

#[test]
fn wire_and_rejection() {
    let e = Fsst12Encoder::train(&[]);
    let mut buf = vec![];
    e.encode(&[0xff, 0xab, 0xcd], &mut buf);
    assert_eq!(buf, [0xff, 0xb0, 0x0a, 0xcd, 0]);
    let d = e.decoder();
    for bytes in [&[1][..], &[1, 16], &[0xff, 15], &[255, 255, 255]] {
        assert!(d.decode_one(bytes, &mut vec![]).is_err());
    }
    let e = Fsst8Encoder::train(&[]);
    buf.clear();
    e.encode(&[255, 0], &mut buf);
    assert_eq!(buf, [255, 255, 255, 0]);
    assert!(e.decoder().decode_one(&[255], &mut vec![]).is_err());
    let long = b"long strings must use the arena".as_slice();
    let mut bytes = Fsst12PrefixColumn::encode(&[long]);
    bytes.pop();
    assert!(
        Fsst12PrefixColumn::open(&bytes)
            .unwrap()
            .get_row(0, &mut vec![])
            .is_err()
    );
    let bytes = DictFsst12Column::encode(&[long, long]);
    for i in 0..bytes.len() {
        if let Ok(col) = DictFsst12Column::open(&bytes[..i]) {
            assert!(col.decode_to_dict().is_err());
        }
    }
}

#[test]
fn stats_inline_candidates_and_arrow() {
    let rows: &[&[u8]] = &[
        b"",
        b"abcd",
        b"abcd12345678",
        b"abcd123456789",
        b"abcd123456780",
        b"abcd123456789",
        b"other",
    ];
    let c = GermanStringColumn::lazy_fsst12(rows);
    assert_eq!(
        c.filter_eq(rows[3]),
        (
            vec![3, 5],
            FilterStats {
                prefix_rejected: 4,
                fsst_decoded: 3,
                ..Default::default()
            }
        )
    );
    assert_eq!(
        c.filter_prefix(b"abcd"),
        (
            vec![1, 2, 3, 4, 5],
            FilterStats {
                prefix_rejected: 2,
                inline_resolved: 5,
                ..Default::default()
            }
        )
    );
    assert_eq!(c.filter_eq(rows[2]).1.inline_resolved, 1);
    assert_eq!(c.filter_prefix(b"abcd1").1.fsst_decoded, 3);
    let bytes = DictFsst12Column::encode(rows);
    let d = DictFsst12Column::open(&bytes).unwrap();
    assert_eq!(
        d.filter_eq(rows[3]).unwrap(),
        (
            vec![3, 5],
            FilterStats {
                prefix_rejected: 4,
                fsst_decoded: 2,
                ..Default::default()
            }
        )
    );
    assert_eq!(d.filter_prefix(b"abcd").unwrap().1.fsst_decoded, 0);
    #[cfg(feature = "arrow")]
    for col in [c, GermanStringColumn::raw(rows)] {
        let arrow = col.to_string_view().unwrap();
        for (i, &s) in rows.iter().enumerate() {
            assert_eq!(arrow.value(i).as_bytes(), s);
        }
    }
}

#[test]
fn large_dictionary() {
    let keys: Vec<_> = (0..65537u32).map(u32::to_le_bytes).collect();
    let refs: Vec<_> = keys.iter().map(|k| k.as_slice()).collect();
    assert!(DictFsst12Column::try_encode(&refs, 65536).is_none());
    let bytes = DictFsst12Column::encode(&refs);
    let dict = DictFsst12Column::open(&bytes).unwrap();
    assert_eq!(dict.dict_len(), 65537);
    assert_eq!(dict.filter_eq(refs[65536]).unwrap().0, [65536]);
    assert_eq!(dict.get_row(65535, &mut vec![]).unwrap(), refs[65535]);
}

fn strings(rows: &[&[u8]], needle: &[u8]) {
    let e8 = Fsst8Encoder::train(rows);
    let e12 = Fsst12Encoder::train(rows);
    let (d8, d12) = (e8.decoder(), e12.decoder());
    let bytes = Fsst12PrefixColumn::encode(rows);
    let p = Fsst12PrefixColumn::open(&bytes).unwrap();
    let bytes = DictFsst12Column::encode(rows);
    let d = DictFsst12Column::open(&bytes).unwrap();
    let g = GermanStringColumn::lazy_fsst12(rows);
    let r = GermanStringColumn::raw(rows);
    let (flat, off, ids) = d.decode_to_dict().unwrap();
    let mut out = Vec::new();
    for (i, &s) in rows.iter().enumerate() {
        let mut v = vec![];
        e8.encode(s, &mut v);
        d8.decode_one(&v, &mut out).unwrap();
        assert_eq!(out, s);
        v.clear();
        e12.encode(s, &mut v);
        assert_ne!(v.len() % 3, 1);
        d12.decode_one(&v, &mut out).unwrap();
        assert_eq!(out, s);
        assert_eq!(p.get_row(i, &mut out).unwrap(), s);
        assert_eq!(g.get_into(i, &mut out), s);
        assert_eq!(d.get_row(i, &mut out).unwrap(), s);
        let id = ids[i] as usize;
        assert_eq!(&flat[off[id] as usize..off[id + 1] as usize], s);
    }
    assert_eq!(p.to_flat_bytes().unwrap(), r.to_flat_bytes());
    assert_eq!(g.to_flat_bytes(), r.to_flat_bytes());
    for q in [
        needle,
        &needle[..needle.len().min(4)],
        &needle[..needle.len() / 2],
        b"",
    ] {
        let matches = |prefix: bool| {
            rows.iter()
                .enumerate()
                .filter_map(|(i, &s)| {
                    (if prefix { s.starts_with(q) } else { s == q }).then_some(i as u32)
                })
                .collect::<Vec<_>>()
        };
        let eq = matches(false);
        let pre = matches(true);
        assert_eq!(g.filter_eq(q).0, eq);
        assert_eq!(g.filter_prefix(q).0, pre);
        assert_eq!(p.filter_eq(q).unwrap(), g.filter_eq(q));
        assert_eq!(p.filter_prefix(q).unwrap(), g.filter_prefix(q));
        assert_eq!(d.filter_eq(q).unwrap().0, eq);
        assert_eq!(d.filter_prefix(q).unwrap().0, pre);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn random_integers(u in prop::collection::vec(any::<u32>(),0..4097),v in prop::collection::vec(any::<i64>(),0..4097)){
        ints(&u,&v);
    }
    #[test]
    fn arbitrary_bytes(a in prop::collection::vec(any::<u8>(),0..501),b in prop::collection::vec(any::<u8>(),0..13),text in ".{0,100}"){
        strings(&[&a,&b,&a,text.as_bytes(),b"",b"repeat repeat repeat repeat"],&a);
        #[cfg(feature = "arrow")]
        {
            let col = GermanStringColumn::lazy_fsst12(&[text.as_bytes()]);
            prop_assert_eq!(col.to_string_view().unwrap().value(0).to_owned(),text);
        }
    }
}

#[test]
fn prefix_filter_never_reads_the_arena_for_short_needles() {
    let value = b"long literal requiring a handle".as_slice();
    let mut encoded = Fsst12PrefixColumn::encode(&[value]);
    encoded.pop();
    let col = Fsst12PrefixColumn::open(&encoded).unwrap();
    assert_eq!(col.filter_prefix(b"long").unwrap().0, [0]);
    assert_eq!(col.filter_eq(b"different").unwrap().1.prefix_rejected, 1);
    assert!(col.filter_eq(value).is_err());
    assert!(col.to_flat_bytes().is_err());
}

#[test]
fn all_symbol_slots_and_odd_tail() {
    let mut table = 3840u16.to_le_bytes().to_vec();
    for i in 0..3840u16 {
        table.push(2);
        table.extend(i.to_le_bytes());
    }
    let d = Fsst12Decoder::deserialize(&mut table.as_slice()).unwrap();
    let mut out = vec![];
    d.decode_one(&[0x00, 0xf1, 0xff, 0xff, 0x0f], &mut out)
        .unwrap();
    assert_eq!(out, [0, 0, 255, 14, 255, 14]);
    let rows = [b"abcdefghi".repeat(40)];
    let s = rows[0].as_slice();
    let mut buf = vec![];
    Fsst12Encoder::train(&[s]).encode(s, &mut buf);
    assert!(buf.len() < s.len());
    buf.clear();
    Fsst8Encoder::train(&[s]).encode(s, &mut buf);
    assert!(buf.len() < s.len());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn filtered_id_blocks(ids in prop::collection::vec(0u32..192,0..4097), bits in any::<[u64;3]>()){
        let mut wire=vec![];
        FastLanesU32::encode_u32_slice(&ids,&mut wire);
        let mut matches=vec![];
        FastLanesU32::filter_u32_in_bitmap(&wire,ids.len(),&bits,&mut matches).unwrap();
        let expected:Vec<_>=ids.iter().enumerate()
            .filter(|(_,id)|bits[(**id>>6) as usize] & (1 << (**id%64))!=0)
            .map(|(i,_)|i as u32).collect();
        prop_assert_eq!(matches,expected);
        if !wire.is_empty(){
            wire.pop();
            prop_assert!(FastLanesU32::decode_u32_slice(&wire,ids.len(),&mut vec![]).is_err());
        }
    }
}
