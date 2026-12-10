use std::collections::HashMap;
use std::sync::Arc;

use roaring::RoaringBitmap;

use super::{
    Handle, Table, checked_payload, pax_pages::Pages, read_block, read_span, write_block,
    write_block_parts,
};
use crate::cache::{BlockCache, CachedBlock, ReadOrigin};
use crate::columnar::{
    ColumnChunk, ColumnType, ColumnarSchema, LookupProjection, PRIMARY_KEY_COLUMN, SEQUENCE_COLUMN,
    pack_bytes,
};
use crate::error::corrupt;
use crate::filter::Zone;
use crate::format::{Decoder, MAX_RECORD, put_bytes};
use crate::io::BackgroundWriter;
use crate::memtable::Entry;
use crate::{ColumnarBatch, ColumnarScanOptions, ColumnarScanStats, LookupStats, Result};

pub(super) const STRIPE_TARGET_BYTES: usize = 8 << 20;
// Leave room for lz4_flex 0.11's run-length arithmetic even on 32-bit targets.
const MAX_LZ4_WIRE_BYTES: usize = 15 << 20;
const RAW_CODEC: u8 = 0;
const LZ4_CODEC: u8 = 1;
const LZ4_HEADER_BYTES: usize = 5;

#[derive(Clone, Copy)]
pub(super) enum PaxVersion {
    V1,
    V2,
}

pub(super) fn write_bytes_block(writer: &mut BackgroundWriter<'_>, raw: &[u8]) -> Result<Handle> {
    let savings_limit = if raw.len() <= MAX_RECORD {
        raw.len() * 7 / 8
    } else {
        0
    };
    if savings_limit > LZ4_HEADER_BYTES {
        let compressed = lz4_flex::block::compress(raw);
        if compressed.len() <= MAX_LZ4_WIRE_BYTES
            && LZ4_HEADER_BYTES + compressed.len() <= savings_limit
        {
            let mut header = [0; LZ4_HEADER_BYTES];
            header[0] = LZ4_CODEC;
            header[1..].copy_from_slice(&(raw.len() as u32).to_le_bytes());
            return write_block_parts(writer, &[&header, &compressed]);
        }
    }
    write_block_parts(writer, &[&[RAW_CODEC], raw])
}

pub(super) fn decode_bytes_block(wire: &[u8], offset: u64, version: PaxVersion) -> Result<Vec<u8>> {
    let payload = checked_payload(wire, offset)?;
    if matches!(version, PaxVersion::V1) {
        return Ok(payload.to_vec());
    }
    match payload.split_first() {
        Some((&RAW_CODEC, raw)) => Ok(raw.to_vec()),
        Some((&LZ4_CODEC, block)) => {
            let (len, compressed) = block
                .split_first_chunk::<4>()
                .ok_or_else(|| corrupt("short PAX LZ4 header"))?;
            let raw_len = u32::from_le_bytes(*len) as usize;
            if !(4..=MAX_RECORD).contains(&raw_len) {
                return Err(corrupt("invalid PAX LZ4 decoded length"));
            }
            if compressed.len() > MAX_LZ4_WIRE_BYTES {
                return Err(corrupt("PAX LZ4 block exceeds the encoded size limit"));
            }
            let mut decoded = vec![0; raw_len];
            let written =
                lz4_flex::block::decompress_into(compressed, &mut decoded).map_err(|error| {
                    corrupt(format!("invalid PAX LZ4 block at byte {offset}: {error}"))
                })?;
            if written != raw_len {
                return Err(corrupt("PAX LZ4 decoded length mismatch"));
            }
            Ok(decoded)
        }
        _ => Err(corrupt("invalid PAX Bytes codec")),
    }
}

pub(crate) enum PaxSelection<'a> {
    Live(&'a [u64]),
    TextScan(&'a [u64], &'a dyn Fn(&[u8]) -> bool),
    Ordinals(&'a RoaringBitmap),
}

pub(crate) struct PaxTable {
    pub(super) schema: ColumnarSchema,
    pub(super) stripes: Vec<Stripe>,
    pub(super) version: PaxVersion,
}

pub(super) struct Stripe {
    pub(super) min_key: Vec<u8>,
    pub(super) max_key: Vec<u8>,
    pub(super) first_pos: u32,
    pub(super) rows: usize,
    pub(super) handles: Vec<Handle>,
    pub(super) zones: Vec<Zone>,
    dictionaries: Vec<Option<Arc<[Vec<u8>]>>>,
    pages: Vec<Option<Pages>>,
    live: Vec<u64>,
    external_filters: Option<Vec<Option<i64>>>,
}

impl Stripe {
    pub(super) fn write(
        writer: &mut BackgroundWriter<'_>,
        schema: &ColumnarSchema,
        entries: &[Entry],
        first_pos: u32,
    ) -> Result<Self> {
        let rows = entries.len();
        let mut fields = vec![Vec::with_capacity(rows); schema.columns.len()];
        let zero = [0; 8];
        let mut live = vec![0; rows.div_ceil(64)];
        let mut seqs = Vec::with_capacity(rows * 8);
        for (row, entry) in entries.iter().enumerate() {
            seqs.extend_from_slice(&entry.seq.to_le_bytes());
            if let Some(value) = &entry.value {
                live[row / 64] |= 1 << (row % 64);
                schema.split(value, |i, field| fields[i].push(field))?;
            } else {
                for (kind, column) in schema.columns.iter().zip(&mut fields) {
                    column.push(if *kind == ColumnType::Int64 {
                        &zero[..]
                    } else {
                        &[]
                    });
                }
            }
        }
        let keys = pack_bytes(entries.iter().map(|entry| entry.key.as_slice()))?;
        let mut handles = vec![write_block(writer, &keys)?, write_block(writer, &seqs)?];
        let mut zones = vec![Zone::Empty; fields.len()];
        let mut dictionaries = vec![None; fields.len()];
        let mut pages = (0..fields.len()).map(|_| None).collect::<Vec<_>>();
        let order =
            schema
                .filter_column
                .filter(|_| {
                    schema.columns.iter().zip(&fields).any(|(kind, fields)| {
                        *kind == ColumnType::Bytes && Pages::worthwhile(fields)
                    })
                })
                .map(|filter| {
                    let mut order: Vec<_> = (0..rows).collect();
                    order.sort_unstable_by_key(|&i| {
                        (i64::from_le_bytes(fields[filter][i].try_into().unwrap()), i)
                    });
                    order
                });
        for (i, (kind, column)) in schema.columns.iter().zip(fields).enumerate() {
            let bytes = match kind {
                ColumnType::Int64 => {
                    let mut bytes = Vec::with_capacity(rows * 8);
                    for (row, field) in column.into_iter().enumerate() {
                        if live[row / 64] & (1 << (row % 64)) != 0 {
                            zones[i].add(i64::from_le_bytes(field.try_into().unwrap()));
                        }
                        bytes.extend_from_slice(field);
                    }
                    bytes
                }
                ColumnType::Bytes => {
                    if let Some(order) = order.as_deref()
                        && Pages::worthwhile(&column)
                    {
                        let (handle, index) = Pages::write(writer, &column, order)?;
                        handles.push(handle);
                        pages[i] = Some(index);
                        continue;
                    }
                    pack_bytes(column.into_iter())?
                }
                ColumnType::DictBytes => {
                    let mut codes = HashMap::new();
                    let mut dictionary = Vec::new();
                    let mut encoded = Vec::with_capacity(rows);
                    for (row, field) in column.into_iter().enumerate() {
                        let code = if live[row / 64] & (1 << (row % 64)) == 0 {
                            0
                        } else {
                            *codes.entry(field).or_insert_with(|| {
                                let code = dictionary.len() as u16;
                                dictionary.push(field.to_vec());
                                code
                            })
                        };
                        encoded.push(code);
                    }
                    let bytes = if dictionary.len() <= 256 {
                        encoded.into_iter().map(|code| code as u8).collect()
                    } else {
                        encoded.into_iter().flat_map(u16::to_le_bytes).collect()
                    };
                    dictionaries[i] = Some(dictionary.into());
                    bytes
                }
            };
            handles.push(if *kind == ColumnType::Bytes {
                write_bytes_block(writer, &bytes)?
            } else {
                write_block(writer, &bytes)?
            });
        }
        Ok(Self {
            min_key: entries.first().unwrap().key.clone(),
            max_key: entries.last().unwrap().key.clone(),
            first_pos,
            rows,
            handles,
            zones,
            dictionaries,
            pages,
            live,
            external_filters: schema
                .filter_column
                .is_none()
                .then(|| entries.iter().map(|entry| entry.filter).collect()),
        })
    }

    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        put_bytes(out, &self.min_key);
        put_bytes(out, &self.max_key);
        out.extend_from_slice(&(self.rows as u32).to_le_bytes());
        for handle in &self.handles {
            handle.encode(out);
        }
        for word in &self.live {
            out.extend_from_slice(&word.to_le_bytes());
        }
        if let Some(filters) = &self.external_filters {
            for filter in filters {
                out.push(u8::from(filter.is_some()));
                if let Some(filter) = filter {
                    out.extend_from_slice(&filter.to_le_bytes());
                }
            }
        }
        for ((zone, dictionary), pages) in
            self.zones.iter().zip(&self.dictionaries).zip(&self.pages)
        {
            if let Some(dictionary) = dictionary {
                out.extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
                for value in dictionary.iter() {
                    put_bytes(out, value);
                }
            } else if let Some(pages) = pages {
                out.push(2);
                pages.encode(out);
            } else if let Some((min, max)) = zone.bounds() {
                out.push(1);
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&max.to_le_bytes());
            } else {
                out.push(0);
            }
        }
    }

    pub(super) fn decode(
        input: &mut Decoder<'_>,
        schema: &ColumnarSchema,
        version: PaxVersion,
        first_pos: u32,
        offset: &mut u64,
        end: u64,
    ) -> Result<Self> {
        let min_key = input.bytes()?.to_vec();
        let max_key = input.bytes()?.to_vec();
        let rows = input.u32()? as usize;
        if min_key > max_key || !(1..=65536).contains(&rows) {
            return Err(corrupt("invalid PAX stripe range"));
        }
        let mut handles = Vec::with_capacity(schema.columns.len() + 2);
        for _ in 0..schema.columns.len() + 2 {
            let handle = Handle::decode(input)?;
            if handle.offset != *offset {
                return Err(corrupt("noncontiguous PAX stripe chunks"));
            }
            *offset = handle.end()?;
            if *offset > end {
                return Err(corrupt("PAX stripe exceeds its data section"));
            }
            handles.push(handle);
        }
        let live = (0..rows.div_ceil(64))
            .map(|_| input.u64())
            .collect::<Result<Vec<_>>>()?;
        if !rows.is_multiple_of(64) && live.last().unwrap() >> (rows % 64) != 0 {
            return Err(corrupt("invalid PAX live mask"));
        }
        let external_filters = if schema.filter_column.is_none() {
            let mut filters = Vec::with_capacity(rows);
            for _ in 0..rows {
                filters.push(match input.u8()? {
                    0 => None,
                    1 => Some(input.u64()? as i64),
                    _ => return Err(corrupt("invalid external PAX filter tag")),
                });
            }
            Some(filters)
        } else {
            None
        };
        let mut zones = vec![Zone::Empty; schema.columns.len()];
        let mut dictionaries = vec![None; schema.columns.len()];
        let mut pages = (0..schema.columns.len()).map(|_| None).collect::<Vec<_>>();
        for (i, kind) in schema.columns.iter().enumerate() {
            if *kind == ColumnType::DictBytes {
                let len = input.u32()? as usize;
                if len > rows {
                    return Err(corrupt("PAX dictionary exceeds stripe row count"));
                }
                dictionaries[i] = Some(
                    (0..len)
                        .map(|_| input.bytes().map(<[u8]>::to_vec))
                        .collect::<Result<Vec<_>>>()?
                        .into(),
                );
            } else {
                match input.u8()? {
                    0 => (),
                    1 if *kind == ColumnType::Int64 => {
                        let lo = input.u64()? as i64;
                        let hi = input.u64()? as i64;
                        if lo > hi {
                            return Err(corrupt("inverted stripe Zone Map"));
                        }
                        zones[i] = Zone::Bounds(lo, hi);
                    }
                    2 if *kind == ColumnType::Bytes => {
                        pages[i] = Some(Pages::decode(input, rows, handles[i + 2], version)?);
                    }
                    _ => return Err(corrupt("invalid PAX column encoding tag")),
                }
            }
        }
        Ok(Self {
            min_key,
            max_key,
            first_pos,
            rows,
            handles,
            zones,
            dictionaries,
            pages,
            live,
            external_filters,
        })
    }

    fn is_live(&self, row: usize) -> bool {
        self.live[row / 64] & (1 << (row % 64)) != 0
    }

    fn slot(column: usize) -> usize {
        match column {
            PRIMARY_KEY_COLUMN => 0,
            SEQUENCE_COLUMN => 1,
            _ => column + 2,
        }
    }
}

/// Point/range reads use the same physical stripe index and preserve the
/// byte-oriented DB interface. The stateful point cursor reconstructs only
/// rows actually requested and reuses loaded chunks across sorted keys.
pub(crate) struct PointStripe {
    keys: ColumnChunk,
    seqs: Option<ColumnChunk>,
    values: Vec<Option<ColumnChunk>>,
}

impl Table {
    fn pax_chunk(
        &self,
        stripe: &Stripe,
        column: usize,
        cache: Option<(&BlockCache, ReadOrigin)>,
        fetched: impl FnMut(u64),
    ) -> Result<ColumnChunk> {
        self.read_pax_column(stripe, column, cache, None, fetched)
    }

    fn read_pax_column(
        &self,
        stripe: &Stripe,
        column: usize,
        cache: Option<(&BlockCache, ReadOrigin)>,
        selection: Option<&[u32]>,
        mut fetched: impl FnMut(u64),
    ) -> Result<ColumnChunk> {
        let pax = self.pax.as_ref().unwrap();
        let kind = pax.schema.column_type(column).unwrap();
        let handle = stripe.handles[Stripe::slot(column)];
        if let Some(Some(pages)) = stripe.pages.get(column) {
            return pages.read(self, pax.version, cache, selection, fetched);
        }
        let key = self.cache_key(handle.offset);
        let dictionary = stripe.dictionaries.get(column).cloned().flatten();
        if let Some(CachedBlock::Column(bytes)) =
            cache.and_then(|(cache, origin)| cache.get(key, origin))
        {
            fetched(0);
            return ColumnChunk::decode(kind, stripe.rows, bytes, dictionary);
        }
        let bytes = if column != PRIMARY_KEY_COLUMN
            && kind == ColumnType::Bytes
            && matches!(pax.version, PaxVersion::V2)
        {
            let wire = read_span(&self.file, handle)?;
            decode_bytes_block(&wire, handle.offset, pax.version)?
        } else {
            read_block(&self.file, handle)?
        };
        let bytes = Arc::new(bytes);
        let chunk = ColumnChunk::decode(kind, stripe.rows, Arc::clone(&bytes), dictionary)?;
        fetched(handle.size);
        if let Some((cache, origin)) = cache {
            self.record_page_read(Some(cache), key, origin, handle.size, false);
            cache.insert(key, CachedBlock::Column(bytes), handle.size);
        }
        Ok(chunk)
    }

    fn pax_keys(
        &self,
        stripe: &Stripe,
        cache: Option<(&BlockCache, ReadOrigin)>,
        fetched: impl FnMut(u64),
    ) -> Result<ColumnChunk> {
        let keys = self.pax_chunk(stripe, PRIMARY_KEY_COLUMN, cache, fetched)?;
        if keys.value(0) != stripe.min_key
            || keys.value(stripe.rows - 1) != stripe.max_key
            || (1..stripe.rows).any(|index| keys.value(index - 1) >= keys.value(index))
        {
            return Err(corrupt("PAX primary keys disagree with stripe index"));
        }
        Ok(keys)
    }

    pub(super) fn pax_block(
        &self,
        slot: usize,
        cache: Option<(&BlockCache, ReadOrigin)>,
        mut fetched: impl FnMut(u64),
    ) -> Result<Vec<Entry>> {
        let pax = self.pax.as_ref().unwrap();
        let stripe = &pax.stripes[slot];
        let keys = self.pax_keys(stripe, cache, &mut fetched)?;
        let seqs = self.pax_chunk(stripe, SEQUENCE_COLUMN, cache, &mut fetched)?;
        let columns = (0..pax.schema.columns.len())
            .map(|column| self.pax_chunk(stripe, column, cache, &mut fetched))
            .collect::<Result<Vec<_>>>()?;
        (0..stripe.rows)
            .map(|row| {
                self.pax_entry(
                    stripe,
                    row,
                    &keys,
                    &seqs,
                    columns.iter().map(|chunk| chunk.value(row)),
                )
            })
            .collect()
    }

    fn pax_entry<'a>(
        &self,
        stripe: &Stripe,
        row: usize,
        keys: &ColumnChunk,
        seqs: &ColumnChunk,
        fields: impl Iterator<Item = &'a [u8]>,
    ) -> Result<Entry> {
        let schema = &self.pax.as_ref().unwrap().schema;
        let mut filter = stripe
            .external_filters
            .as_ref()
            .and_then(|filters| filters[row]);
        let value = stripe.is_live(row).then(|| {
            schema.join(fields.enumerate().map(|(i, field)| {
                if schema.filter_column == Some(i) {
                    filter = Some(i64::from_le_bytes(field.try_into().unwrap()));
                }
                field
            }))
        });
        let seq = seqs.sequence(row);
        if !(self.meta.min_seq..=self.meta.max_seq).contains(&seq) {
            return Err(corrupt("PAX sequence outside table range"));
        }
        Ok(Entry {
            key: keys.value(row).to_vec(),
            seq,
            value,
            filter,
        })
    }

    pub(super) fn pax_point(
        &self,
        slot: usize,
        key: &[u8],
        cache: &BlockCache,
        stats: &mut LookupStats,
        state: &mut Option<PointStripe>,
        projection: Option<&LookupProjection<'_>>,
    ) -> Result<Option<Entry>> {
        let pax = self.pax.as_ref().unwrap();
        let stripe = &pax.stripes[slot];
        let mut fetched = |column, bytes| {
            if bytes == 0 {
                stats.cache_hits += 1;
            } else {
                stats.blocks_fetched += 1;
                stats.cache_misses += 1;
                if let Some(projection) = projection {
                    projection.record(column, bytes);
                }
            }
        };
        if key < stripe.min_key.as_slice() {
            return Ok(None);
        }
        if state.is_none() {
            *state = Some(PointStripe {
                keys: self.pax_keys(stripe, Some((cache, ReadOrigin::Query)), |bytes| {
                    fetched(PRIMARY_KEY_COLUMN, bytes)
                })?,
                seqs: None,
                values: vec![None; pax.schema.columns.len()],
            });
        }
        let state = state.as_mut().unwrap();
        let row = lower_bound(stripe.rows, |row| state.keys.value(row) < key);
        if row == stripe.rows || state.keys.value(row) != key {
            return Ok(None);
        }
        if state.seqs.is_none() {
            state.seqs = Some(self.pax_chunk(
                stripe,
                SEQUENCE_COLUMN,
                Some((cache, ReadOrigin::Query)),
                |bytes| fetched(SEQUENCE_COLUMN, bytes),
            )?);
        }
        let seqs = state.seqs.as_ref().unwrap();
        let mut read_value = |column: usize, saved: &mut Option<ColumnChunk>| {
            let cache = Some((cache, ReadOrigin::Query));
            if stripe.pages[column].is_some() {
                return self.read_pax_column(stripe, column, cache, Some(&[row as u32]), |bytes| {
                    fetched(column, bytes)
                });
            }
            if let Some(chunk) = saved {
                return Ok(chunk.clone());
            }
            let chunk = self.pax_chunk(stripe, column, cache, |bytes| fetched(column, bytes))?;
            *saved = Some(chunk.clone());
            Ok(chunk)
        };
        if let Some(projection) = projection {
            let mut value = Vec::new();
            let seq = seqs.sequence(row);
            if !(self.meta.min_seq..=self.meta.max_seq).contains(&seq) {
                return Err(corrupt("PAX sequence outside table range"));
            }
            let live = stripe.is_live(row);
            if live {
                for &column in projection.columns {
                    match column {
                        PRIMARY_KEY_COLUMN => put_bytes(&mut value, key),
                        SEQUENCE_COLUMN => put_bytes(&mut value, &seq.to_le_bytes()),
                        column => {
                            let chunk = read_value(column, &mut state.values[column])?;
                            put_bytes(&mut value, chunk.value(row));
                        }
                    }
                }
            }
            return Ok(Some(Entry {
                key: key.to_vec(),
                seq,
                value: live.then_some(value),
                filter: None,
            }));
        }
        let values = if stripe.is_live(row) {
            state
                .values
                .iter_mut()
                .enumerate()
                .map(|(column, saved)| read_value(column, saved))
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        self.pax_entry(
            stripe,
            row,
            &state.keys,
            seqs,
            values.iter().map(|chunk| chunk.value(row)),
        )
        .map(Some)
    }

    pub(crate) fn visit_pax_versions(
        &self,
        mut visit: impl FnMut(&[u8], u64, bool, u32),
    ) -> Result<()> {
        let pax = self.pax.as_ref().unwrap();
        for stripe in &pax.stripes {
            let keys = self.pax_keys(stripe, None, |_| ())?;
            let seqs = self.pax_chunk(stripe, SEQUENCE_COLUMN, None, |_| ())?;
            for row in 0..stripe.rows {
                let seq = seqs.sequence(row);
                if !(self.meta.min_seq..=self.meta.max_seq).contains(&seq) {
                    return Err(corrupt("PAX sequence outside table range"));
                }
                visit(
                    keys.value(row),
                    seq,
                    stripe.is_live(row),
                    stripe.first_pos + row as u32,
                );
            }
        }
        Ok(())
    }

    pub(crate) fn pax_scan_stripe(
        &self,
        slot: usize,
        options: ColumnarScanOptions<'_>,
        rows: PaxSelection<'_>,
        cache: Option<&BlockCache>,
        stats: &mut ColumnarScanStats,
    ) -> Result<Option<ColumnarBatch>> {
        let pax = self.pax.as_ref().unwrap();
        let stripe = &pax.stripes[slot];
        let (min, max) = options.filter_bounds;
        let filter = pax
            .schema
            .filter_column
            .filter(|_| min.is_some() || max.is_some());
        if filter.is_some_and(|i| !stripe.zones[i].overlaps(min, max)) {
            return Ok(None);
        }
        let codes = options
            .eq_filters
            .iter()
            .map(|(i, value)| {
                stripe
                    .dictionaries
                    .get(*i)
                    .and_then(Option::as_ref)
                    .map_or(Some(None), |dict| {
                        dict.iter()
                            .position(|candidate| candidate == value)
                            .map(Some)
                    })
            })
            .collect::<Option<Vec<_>>>();
        let Some(codes) = codes else { return Ok(None) };

        let mut selection = match rows {
            PaxSelection::Ordinals(docs) => docs
                .range(stripe.first_pos..stripe.first_pos + stripe.rows as u32)
                .map(|ord| ord - stripe.first_pos)
                .collect(),
            PaxSelection::Live(deleted) | PaxSelection::TextScan(deleted, _) => {
                let mut selection = Vec::with_capacity(stripe.rows);
                // Enumerate only live rows. Untouched groups of 64 need no per-row
                // bitmap checks. A stripe can start at an unaligned table ordinal.
                for (i, &live) in stripe.live.iter().enumerate() {
                    let start = stripe.first_pos as usize + i * 64;
                    let shift = start % 64;
                    let lo = deleted[start / 64] >> shift;
                    let hi = if shift == 0 {
                        0
                    } else {
                        deleted.get(start / 64 + 1).copied().unwrap_or(0) << (64 - shift)
                    };
                    let masked = live & (lo | hi);
                    stats.bitmap_entries_skipped += u64::from(masked.count_ones());
                    let mut kept = live & !masked;
                    if kept == u64::MAX {
                        selection.extend(i as u32 * 64..(i as u32 + 1) * 64);
                    } else {
                        while kept != 0 {
                            selection.push(i as u32 * 64 + kept.trailing_zeros());
                            kept &= kept - 1;
                        }
                    }
                }
                selection
            }
        };
        if selection.is_empty() {
            return Ok(None);
        }

        let mut chunks = vec![None; stripe.handles.len()];
        let mut fetched = false;
        let mut read = |column, selected: &[u32]| {
            self.read_pax_column(
                stripe,
                column,
                cache.map(|cache| (cache, ReadOrigin::Query)),
                Some(selected),
                |bytes| {
                    if cache.is_none() && bytes != 0 {
                        self.cache_tree
                            .reads
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if let Some(shared) = &self.cache_tree.shared {
                            shared.record_read(None, ReadOrigin::Query, bytes);
                        }
                    }
                    fetched |= bytes != 0;
                    stats.primary_block_reads += u64::from(bytes != 0);
                    match column {
                        PRIMARY_KEY_COLUMN => stats.primary_key_bytes_read += bytes,
                        SEQUENCE_COLUMN => stats.sequence_bytes_read += bytes,
                        i => stats.column_bytes_read[i] += bytes,
                    }
                },
            )
        };

        if let Some(column) = filter {
            let zone_enclosed = stripe.zones[column].bounds().is_some_and(|(lo, hi)| {
                min.is_none_or(|min| min <= lo) && max.is_none_or(|max| hi <= max)
            });
            if !zone_enclosed {
                let chunk = read(column, &selection)?;
                selection.retain(|&row| {
                    let value = chunk.int64(row as usize);
                    min.is_none_or(|min| min <= value) && max.is_none_or(|max| value <= max)
                });
                chunks[Stripe::slot(column)] = Some(chunk);
            }
        }
        for (&(column, value), code) in options.eq_filters.iter().zip(codes) {
            if selection.is_empty() {
                break;
            }
            let slot = &mut chunks[Stripe::slot(column)];
            if code.is_some() && stripe.dictionaries[column].as_ref().unwrap().len() == 1 {
                continue;
            }
            if slot.is_none() {
                *slot = Some(read(column, &selection)?);
            }
            let chunk = slot.as_ref().unwrap();
            selection.retain(|&row| match code {
                Some(code) => chunk.code(row as usize) == code,
                None => chunk.value(row as usize) == value,
            });
        }
        if let PaxSelection::TextScan(_, matches) = rows
            && !selection.is_empty()
        {
            for column in 0..pax.schema.columns.len() {
                let slot = &mut chunks[Stripe::slot(column)];
                if slot.is_none() {
                    *slot = Some(read(column, &selection)?);
                }
            }
            selection.retain(|&row| {
                let row = row as usize;
                let ints = pax
                    .schema
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(column, kind)| {
                        (*kind == ColumnType::Int64).then(|| {
                            chunks[Stripe::slot(column)]
                                .as_ref()
                                .unwrap()
                                .int64(row)
                                .to_le_bytes()
                        })
                    })
                    .collect::<Vec<_>>();
                let tuple = pax
                    .schema
                    .join(ints.iter().enumerate().map(|(column, value)| {
                        value.as_ref().map_or_else(
                            || chunks[Stripe::slot(column)].as_ref().unwrap().value(row),
                            |bytes| bytes.as_slice(),
                        )
                    }));
                matches(&tuple)
            });
        }
        let batch = if selection.is_empty() {
            None
        } else {
            let columns = options
                .projected_columns
                .iter()
                .map(|&column| {
                    let slot = &mut chunks[Stripe::slot(column)];
                    if slot.is_none() {
                        *slot = Some(read(column, &selection)?);
                    }
                    Ok(slot.as_ref().unwrap().clone())
                })
                .collect::<Result<_>>()?;
            Some(ColumnarBatch { selection, columns })
        };
        stats.stripes_read += u64::from(fetched);
        Ok(batch)
    }
}

fn lower_bound(rows: usize, mut before: impl FnMut(usize) -> bool) -> usize {
    let mut lo = 0;
    let mut hi = rows;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if before(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

#[cfg(test)]
#[path = "pax_tests.rs"]
mod tests;
