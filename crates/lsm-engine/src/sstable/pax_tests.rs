use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::Path;

use super::super::{Builder, FOOTER_LEN, PAX_MAGIC_V1, PAX_MAGIC_V2, path};
use super::*;
use crate::cache::{CacheTree, ReadStats};
use crate::{EngineConfig, Error, lookup};

const ROWS: usize = 96;
const INLINE: usize = 2;
const PAGED: usize = 3;

fn schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![
            ColumnType::Int64,
            ColumnType::DictBytes,
            ColumnType::Bytes,
            ColumnType::Bytes,
        ],
        filter_column: Some(0),
        stripe_rows: ROWS,
    }
}

fn entries(mut payloads: impl FnMut(usize) -> (Vec<u8>, Vec<u8>)) -> Vec<Entry> {
    (0..ROWS)
        .map(|row| {
            let time = (ROWS - row) as i64;
            let (inline, paged) = payloads(row);
            Entry {
                key: format!("key-{row:03}").into_bytes(),
                seq: row as u64 + 1,
                value: Some(
                    schema().join([&time.to_le_bytes()[..], b"en", &inline, &paged].into_iter()),
                ),
                filter: Some(time),
            }
        })
        .collect()
}

fn repetitive_entries() -> Vec<Entry> {
    entries(|row| {
        let json = format!(r#"{{"row":{row:03},"text":"{}"}}"#, "hello ".repeat(20));
        (json.as_bytes().to_vec(), json.repeat(6).into_bytes())
    })
}

fn builder(dir: &Path) -> Builder<'static> {
    let config = EngineConfig {
        columnar_schema: Some(schema()),
        ..EngineConfig::default()
    };
    Builder::new(dir, 1, &config, None).unwrap()
}

fn build(dir: &Path, entries: &[Entry]) -> Table {
    let mut builder = builder(dir);
    for entry in entries {
        builder.push(entry).unwrap();
    }
    open(dir, &builder.finish().unwrap())
}

fn open(dir: &Path, meta: &super::super::TableMeta) -> Table {
    Table::open_with_schema(
        dir,
        meta,
        Some(&schema()),
        Arc::new(CacheTree::new(None, false).unwrap()),
    )
    .unwrap()
}

fn stripe(table: &Table) -> &Stripe {
    let stripes = &table.pax.as_ref().unwrap().stripes;
    assert_eq!(stripes.len(), 1);
    &stripes[0]
}

fn paged_handle(table: &Table, row: usize) -> Handle {
    stripe(table).pages[PAGED]
        .as_ref()
        .unwrap()
        .handle_for_row(row)
}

fn fields(entry: &Entry) -> [&[u8]; 4] {
    let mut fields = [&[][..]; 4];
    schema()
        .split(entry.value.as_deref().unwrap(), |i, field| {
            fields[i] = field
        })
        .unwrap();
    fields
}

fn assert_values(
    entries: &[Entry],
    batch: &ColumnarBatch,
    expected_rows: impl IntoIterator<Item = u32>,
) {
    assert_eq!(
        batch.selection,
        expected_rows.into_iter().collect::<Vec<_>>()
    );
    for &row in &batch.selection {
        let row = row as usize;
        let fields = fields(&entries[row]);
        for (chunk, field) in batch.columns.iter().zip(&fields[INLINE..]) {
            assert_eq!(chunk.value(row), *field);
        }
    }
}

#[test]
fn lz4_compresses_inline_and_paged_bytes_and_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let entries = repetitive_entries();
    let table = build(dir.path(), &entries);
    let stripe = stripe(&table);
    assert!(stripe.pages[INLINE].is_none());
    assert_ne!(
        paged_handle(&table, 0).offset,
        paged_handle(&table, ROWS - 1).offset
    );
    let uncompressed_bytes: usize = entries
        .iter()
        .map(|entry| entry.value.as_ref().unwrap().len())
        .sum();
    assert!(table.meta.size * 2 < uncompressed_bytes as u64);

    let mut magic = [0; 8];
    table
        .file
        .read_exact_at(&mut magic, table.meta.size - 12)
        .unwrap();
    assert_eq!(&magic, PAX_MAGIC_V2);
    for handle in [
        stripe.handles[Stripe::slot(INLINE)],
        paged_handle(&table, 0),
    ] {
        let wire = read_span(&table.file, handle).unwrap();
        assert_eq!(wire[0], LZ4_CODEC);
        let len = u32::from_le_bytes(wire[1..5].try_into().unwrap()) as usize;
        assert!(wire.len() - 4 <= len * 7 / 8);
    }
    for (column, len) in [(0, ROWS * 8), (1, ROWS), (SEQUENCE_COLUMN, ROWS * 8)] {
        assert_eq!(stripe.handles[Stripe::slot(column)].size, len as u64 + 4);
    }
    assert_eq!(
        read_block(
            &table.file,
            stripe.handles[Stripe::slot(PRIMARY_KEY_COLUMN)]
        )
        .unwrap(),
        pack_bytes(entries.iter().map(|entry| entry.key.as_slice())).unwrap()
    );

    assert_eq!(
        table.full_cursor().collect::<Result<Vec<_>>>().unwrap(),
        entries
    );
    let options = ColumnarScanOptions {
        projected_columns: &[INLINE, PAGED],
        ..ColumnarScanOptions::default()
    };
    let deleted = [0; ROWS.div_ceil(64)];
    let mut stats = ColumnarScanStats {
        column_bytes_read: vec![0; schema().columns.len()],
        ..ColumnarScanStats::default()
    };
    let filtered = table
        .pax_scan_stripe(
            0,
            ColumnarScanOptions {
                filter_bounds: (Some(20), Some(23)),
                ..options
            },
            PaxSelection::Live(&deleted),
            None,
            &mut stats,
        )
        .unwrap()
        .unwrap();
    assert_values(&entries, &filtered, (ROWS as u32 - 23)..=(ROWS as u32 - 20));

    let ordinals = [0, 37, ROWS as u32 - 1];
    let selected = table
        .pax_scan_stripe(
            0,
            options,
            PaxSelection::Ordinals(&ordinals.into_iter().collect()),
            None,
            &mut stats,
        )
        .unwrap()
        .unwrap();
    assert_values(&entries, &selected, ordinals);

    let cache = BlockCache::new(1 << 20, 1);
    let mut cursor = lookup::Cursor::new();
    for entry in &entries {
        let found = table
            .lookup(
                &entry.key,
                &cache,
                &mut LookupStats::default(),
                Some(&mut cursor),
                None,
            )
            .unwrap();
        assert_eq!(found.as_ref(), Some(entry));
    }
}

#[test]
fn incompressible_bytes_use_raw_codec() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = 0xbffa_574c_422e_1d27u64;
    let mut noise = |words: usize| {
        (0..words)
            .flat_map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()
            })
            .collect()
    };
    let entries = entries(|_| (noise(8), noise(96)));
    let table = build(dir.path(), &entries);
    let inline = stripe(&table).handles[Stripe::slot(INLINE)];
    for handle in [inline, paged_handle(&table, 0)] {
        assert_eq!(read_span(&table.file, handle).unwrap()[0], RAW_CODEC);
    }
    assert_eq!(
        table.full_cursor().collect::<Result<Vec<_>>>().unwrap(),
        entries
    );
}

#[test]
fn detects_checksum_and_lz4_length_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let entries = repetitive_entries();
    let table = build(dir.path(), &entries);
    let handle = paged_handle(&table, 0);
    let original = read_span(&table.file, handle).unwrap();
    assert_eq!(original[0], LZ4_CODEC);
    let file = OpenOptions::new()
        .write(true)
        .open(path(dir.path(), 1))
        .unwrap();
    let read = || table.get(&entries[0].key, &BlockCache::new(0, 1));
    for byte in [1, LZ4_HEADER_BYTES, original.len() - 1] {
        file.write_all_at(&[original[byte] ^ 1], handle.offset + byte as u64)
            .unwrap();
        assert!(
            matches!(read(), Err(Error::Corruption(message)) if message.contains("checksum mismatch"))
        );
        file.write_all_at(&original[byte..=byte], handle.offset + byte as u64)
            .unwrap();
    }
    let raw_len = u32::from_le_bytes(original[1..5].try_into().unwrap());
    for len in [raw_len - 1, raw_len + 1, u32::MAX] {
        let mut wire = original.clone();
        let checksum = wire.len() - 4;
        wire[1..5].copy_from_slice(&len.to_le_bytes());
        let crc = crc32fast::hash(&wire[..checksum]);
        wire[checksum..].copy_from_slice(&crc.to_le_bytes());
        file.write_all_at(&wire, handle.offset).unwrap();
        assert!(matches!(read(), Err(Error::Corruption(message)) if message.contains("LZ4")));
    }
    file.write_all_at(&original, handle.offset).unwrap();
    assert_eq!(read().unwrap().as_ref(), Some(&entries[0]));
}

fn scan_ordinals(table: &Table, cache: Option<&BlockCache>, ordinals: &[u32]) -> ColumnarScanStats {
    let mut stats = ColumnarScanStats {
        column_bytes_read: vec![0; schema().columns.len()],
        ..ColumnarScanStats::default()
    };
    let options = ColumnarScanOptions {
        projected_columns: &[PAGED],
        fill_cache: cache.is_some(),
        ..ColumnarScanOptions::default()
    };
    assert!(
        table
            .pax_scan_stripe(
                0,
                options,
                PaxSelection::Ordinals(&ordinals.iter().copied().collect()),
                cache,
                &mut stats,
            )
            .unwrap()
            .is_some()
    );
    stats
}

#[test]
fn page_cache_charges_decoded_capacity_and_reads_only_missing_pages() {
    let dir = tempfile::tempdir().unwrap();
    let table = build(dir.path(), &repetitive_entries());
    let cache = BlockCache::with_ghost(1 << 20, 1, 1 << 20);
    let first = paged_handle(&table, 0);
    let last = paged_handle(&table, ROWS - 1);
    assert_ne!(first.offset, last.offset);
    let stripe_disk_bytes = stripe(&table).handles[Stripe::slot(PAGED)].size;

    let cold = scan_ordinals(&table, Some(&cache), &[0]);
    assert_eq!(cold.primary_block_reads, 1);
    assert_eq!(cold.column_bytes_read[PAGED], first.size);
    assert!(first.size < stripe_disk_bytes);
    assert_eq!(
        table
            .cache_tree
            .reads
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert_eq!(
        cache.take_tuner_read_window().query,
        ReadStats {
            pins: 1,
            disk_reads: 1,
            disk_bytes: first.size,
            ..ReadStats::default()
        }
    );
    let key = table.cache_key(first.offset);
    let Some(CachedBlock::Column(decoded)) = cache.get(key, ReadOrigin::Query) else {
        panic!("page missing from cache");
    };
    let packed = decode_bytes_block(
        &read_span(&table.file, first).unwrap(),
        first.offset,
        PaxVersion::V2,
    )
    .unwrap();
    assert_eq!(decoded.as_slice(), packed);
    assert_eq!(
        cache.used_bytes(),
        decoded.capacity() + size_of::<Vec<u8>>()
    );
    cache.take_tuner_read_window();

    let warm = scan_ordinals(&table, Some(&cache), &[0]);
    assert_eq!(warm.primary_block_reads, 0);
    assert_eq!(warm.column_bytes_read[PAGED], 0);
    assert_eq!(
        cache.take_tuner_read_window().query,
        ReadStats {
            pins: 1,
            ..ReadStats::default()
        }
    );

    let other_row = ROWS as u32 - 1;
    let mixed = scan_ordinals(&table, Some(&cache), &[0, other_row]);
    assert_eq!(mixed.primary_block_reads, 1);
    assert_eq!(mixed.column_bytes_read[PAGED], last.size);

    cache.resize(0);
    assert_eq!(cache.used_bytes(), 0);
    cache.take_tuner_read_window();
    cache.resize(1 << 20);
    let uncached = scan_ordinals(&table, None, &[0, other_row]);
    assert_eq!(uncached.primary_block_reads, 2);
    assert_eq!(uncached.column_bytes_read[PAGED], first.size + last.size);
    assert_eq!(cache.used_bytes(), 0);
    scan_ordinals(&table, Some(&cache), &[0]);
    let ghost = cache.take_tuner_read_window().query;
    assert_eq!(ghost.ghost_saved_reads, 1);
    assert_eq!(ghost.ghost_saved_bytes, first.size);
}

#[test]
fn projected_point_cursor_reads_one_page_per_requested_row() {
    let dir = tempfile::tempdir().unwrap();
    let entries = repetitive_entries();
    let table = build(dir.path(), &entries);
    let schema = schema();
    let lookup = LookupProjection {
        schema: &schema,
        columns: &[PAGED],
        stats: ColumnarScanStats {
            column_bytes_read: vec![0; schema.columns.len()],
            ..ColumnarScanStats::default()
        }
        .into(),
    };
    let cache = BlockCache::new(1 << 20, 1);
    let mut cursor = lookup::Cursor::new();
    let mut point = |row| {
        let entry: &Entry = &entries[row];
        let mut stats = LookupStats::default();
        let found = table
            .lookup(
                &entry.key,
                &cache,
                &mut stats,
                Some(&mut cursor),
                Some(&lookup),
            )
            .unwrap()
            .unwrap();
        let mut expected = lookup.encode_row(entry.clone()).unwrap();
        expected.filter = None;
        assert_eq!(found, expected);
        let bytes = std::mem::take(&mut lookup.stats.borrow_mut().column_bytes_read[PAGED]);
        (stats.blocks_fetched, bytes)
    };
    let first = paged_handle(&table, 0);
    let last = paged_handle(&table, ROWS - 1);
    assert_eq!(point(0), (3, first.size)); // Key, sequence, and one payload page.
    assert_eq!(point(0), (0, 0));
    assert_eq!(point(ROWS - 1), (1, last.size));
}

#[test]
fn v2_page_can_be_smaller_than_the_uncompressed_offset_table() {
    let dir = tempfile::tempdir().unwrap();
    let entries = entries(|row| {
        (
            Vec::new(),
            if row == 0 {
                vec![b'x'; 40 << 10]
            } else {
                Vec::new()
            },
        )
    });
    let table = build(dir.path(), &entries);
    let empty_page = paged_handle(&table, 1);
    assert!(empty_page.size < ((ROWS - 1 + 2) * 4) as u64);
    assert_eq!(read_span(&table.file, empty_page).unwrap()[0], LZ4_CODEC);
    assert_eq!(
        table.full_cursor().collect::<Result<Vec<_>>>().unwrap(),
        entries
    );
}

#[test]
fn legacy_pax_reads_unframed_inline_and_paged_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let entries = repetitive_entries();
    let mut builder = builder(dir.path());
    for entry in &entries {
        builder.push(entry).unwrap();
    }

    // Assemble a V1 stripe with raw payloads and 32 KiB-era page sizes.
    let writer = &mut builder.writer;
    let keys = pack_bytes(entries.iter().map(|entry| entry.key.as_slice())).unwrap();
    let seqs: Vec<_> = entries
        .iter()
        .flat_map(|entry| entry.seq.to_le_bytes())
        .collect();
    let timestamps: Vec<_> = entries
        .iter()
        .flat_map(|entry| entry.filter.unwrap().to_le_bytes())
        .collect();
    let fields: Vec<_> = entries.iter().map(fields).collect();
    let inline = pack_bytes(fields.iter().map(|fields| fields[INLINE])).unwrap();
    let mut handles: Vec<_> = [&keys[..], &seqs, &timestamps, &[0; ROWS], &inline]
        .into_iter()
        .map(|bytes| write_block(writer, bytes).unwrap())
        .collect();

    const PAGE_ROWS: usize = 32;
    let offset = writer.offset;
    let mut page_index = Vec::new();
    page_index.extend_from_slice(&((ROWS / PAGE_ROWS) as u32).to_le_bytes());
    for page in fields.rchunks_exact(PAGE_ROWS) {
        let payload = pack_bytes(page.iter().rev().map(|fields| fields[PAGED])).unwrap();
        assert!(payload.len() < 32 << 10);
        let handle = write_block(writer, &payload).unwrap();
        page_index.extend_from_slice(&(PAGE_ROWS as u32).to_le_bytes());
        page_index.extend_from_slice(&handle.size.to_le_bytes());
    }
    for position in (0..ROWS).rev() {
        let ordinal = ((position / PAGE_ROWS) as u32) << 16 | (position % PAGE_ROWS) as u32;
        page_index.extend_from_slice(&ordinal.to_le_bytes());
    }
    let pages_handle = Handle {
        offset,
        size: writer.offset - offset,
    };
    handles.push(pages_handle);

    let pax = builder.pax.as_mut().unwrap();
    pax.entries.clear();
    pax.stripes.push(Stripe {
        min_key: entries[0].key.clone(),
        max_key: entries[ROWS - 1].key.clone(),
        first_pos: 0,
        rows: ROWS,
        handles,
        zones: vec![
            Zone::Bounds(1, ROWS as i64),
            Zone::Empty,
            Zone::Empty,
            Zone::Empty,
        ],
        dictionaries: vec![None, Some(vec![b"en".to_vec()].into()), None, None],
        pages: vec![
            None,
            None,
            None,
            Some(
                Pages::decode(
                    &mut Decoder::new(&page_index),
                    ROWS,
                    pages_handle,
                    PaxVersion::V1,
                )
                .unwrap(),
            ),
        ],
        live: vec![u64::MAX, u32::MAX as u64],
        external_filters: None,
    });
    let meta = builder.finish().unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path(dir.path(), 1))
        .unwrap();
    let footer_offset = meta.size - FOOTER_LEN as u64;
    let mut footer = [0; FOOTER_LEN];
    file.read_exact_at(&mut footer, footer_offset).unwrap();
    footer[FOOTER_LEN - 12..FOOTER_LEN - 4].copy_from_slice(PAX_MAGIC_V1);
    let (body, checksum) = footer.split_last_chunk_mut::<4>().unwrap();
    *checksum = crc32fast::hash(body).to_le_bytes();
    file.write_all_at(&footer, footer_offset).unwrap();

    let table = open(dir.path(), &meta);
    assert_eq!(
        table.full_cursor().collect::<Result<Vec<_>>>().unwrap(),
        entries
    );
    let cache = BlockCache::new(1 << 20, 1);
    let row = 27;
    assert_eq!(
        table.get(&entries[row].key, &cache).unwrap().as_ref(),
        Some(&entries[row])
    );
    assert_eq!(
        scan_ordinals(&table, Some(&cache), &[row as u32]).primary_block_reads,
        0
    );
}
