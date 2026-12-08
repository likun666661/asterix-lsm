//! Time-clustered pages inside a wide Bytes chunk. The stripe remains in key
//! order. Its ordinal map locates each value in the contiguous column slab.

use std::sync::Arc;

use super::{
    Handle, Table,
    pax::{PaxVersion, decode_bytes_block, write_bytes_block},
    read_span,
};
use crate::cache::{BlockCache, CachedBlock, ReadOrigin};
use crate::columnar::{ColumnChunk, pack_bytes};
use crate::error::corrupt;
use crate::format::Decoder;
use crate::io::BackgroundWriter;
use crate::{ColumnType, Result};

const PAGE_BYTES: usize = 16 << 10;

#[derive(Clone, Copy)]
struct Page {
    handle: Handle,
    rows: usize,
}

pub(super) struct Pages {
    positions: Arc<[u32]>,
    pages: Vec<Page>,
}

impl Pages {
    pub(super) fn worthwhile(fields: &[&[u8]]) -> bool {
        fields.iter().map(|field| field.len()).sum::<usize>()
            >= (PAGE_BYTES * 2).max(fields.len() * 64)
    }

    pub(super) fn write(
        writer: &mut BackgroundWriter<'_>,
        fields: &[&[u8]],
        order: &[usize],
    ) -> Result<(Handle, Self)> {
        let offset = writer.offset;
        let mut positions = vec![0; order.len()];
        let mut pages = Vec::new();
        let mut start = 0;
        while start < order.len() {
            let mut end = start;
            let mut size = 8;
            while let Some(&row) = order.get(end) {
                size += fields[row].len() + 4;
                if size > PAGE_BYTES && end != start {
                    break;
                }
                positions[row] = (pages.len() as u32) << 16 | (end - start) as u32;
                end += 1;
            }
            let bytes = pack_bytes(order[start..end].iter().map(|&row| fields[row]))?;
            pages.push(Page {
                handle: write_bytes_block(writer, &bytes)?,
                rows: end - start,
            });
            start = end;
        }
        Ok((
            Handle {
                offset,
                size: writer.offset - offset,
            },
            Self {
                positions: positions.into(),
                pages,
            },
        ))
    }

    pub(super) fn encode(&self, output: &mut Vec<u8>) {
        output.extend_from_slice(&(self.pages.len() as u32).to_le_bytes());
        for page in &self.pages {
            output.extend_from_slice(&(page.rows as u32).to_le_bytes());
            output.extend_from_slice(&page.handle.size.to_le_bytes());
        }
        for &position in self.positions.iter() {
            output.extend_from_slice(&position.to_le_bytes());
        }
    }

    pub(super) fn decode(
        input: &mut Decoder<'_>,
        rows: usize,
        chunk: Handle,
        version: PaxVersion,
    ) -> Result<Self> {
        let count = input.u32()? as usize;
        if !(1..=rows).contains(&count) {
            return Err(corrupt("invalid PAX page count"));
        }
        let mut offset = chunk.offset;
        let mut total = 0;
        let mut pages = Vec::with_capacity(count);
        let mut starts = Vec::with_capacity(count);
        for _ in 0..count {
            let page_rows = input.u32()? as usize;
            let handle = Handle {
                offset,
                size: input.u64()?,
            };
            let min_size = match version {
                PaxVersion::V1 => (page_rows as u64 + 2) * 4,
                PaxVersion::V2 => 5,
            };
            if !(1..=rows - total).contains(&page_rows) || handle.size < min_size {
                return Err(corrupt("invalid PAX page handle"));
            }
            offset = handle.end()?;
            starts.push(total);
            total += page_rows;
            pages.push(Page {
                handle,
                rows: page_rows,
            });
        }
        if total != rows || offset != chunk.end()? {
            return Err(corrupt("PAX page totals disagree with column chunk"));
        }
        let mut positions = Vec::with_capacity(rows);
        let mut seen = vec![false; rows];
        for _ in 0..rows {
            let position = input.u32()?;
            let (page, slot) = locate(position);
            if pages.get(page).is_none_or(|page| slot >= page.rows)
                || std::mem::replace(&mut seen[starts[page] + slot], true)
            {
                return Err(corrupt("invalid PAX page ordinal"));
            }
            positions.push(position);
        }
        Ok(Self {
            positions: positions.into(),
            pages,
        })
    }

    pub(super) fn read(
        &self,
        table: &Table,
        version: PaxVersion,
        cache: Option<(&BlockCache, ReadOrigin)>,
        selection: Option<&[u32]>,
        mut fetched: impl FnMut(u64),
    ) -> Result<ColumnChunk> {
        let mut missing = vec![selection.is_none(); self.pages.len()];
        if let Some(selection) = selection {
            for &row in selection {
                missing[locate(self.positions[row as usize]).0] = true;
            }
        }
        let mut chunks = vec![None; self.pages.len()];
        if let Some((cache, origin)) = cache {
            for ((page, missing), chunk) in self.pages.iter().zip(&mut missing).zip(&mut chunks) {
                if !*missing {
                    continue;
                }
                let key = table.cache_key(page.handle.offset);
                let Some(CachedBlock::Column(bytes)) = cache.get(key, origin) else {
                    continue;
                };
                *chunk = Some(ColumnChunk::decode(
                    ColumnType::Bytes,
                    page.rows,
                    bytes,
                    None,
                )?);
                *missing = false;
                fetched(0);
            }
        }
        let mut start = 0;
        while let Some(first) = missing[start..].iter().position(|&miss| miss) {
            start += first;
            let end = missing[start..]
                .iter()
                .position(|&miss| !miss)
                .map_or(missing.len(), |last| start + last);
            let bytes = read_span(&table.file, self.span(start, end)?)?;
            let mut wire = bytes.as_slice();
            for (page, chunk) in self.pages[start..end].iter().zip(&mut chunks[start..end]) {
                let (block, rest) = wire.split_at(page.handle.size as usize);
                wire = rest;
                let decoded = Arc::new(decode_bytes_block(block, page.handle.offset, version)?);
                *chunk = Some(ColumnChunk::decode(
                    ColumnType::Bytes,
                    page.rows,
                    Arc::clone(&decoded),
                    None,
                )?);
                fetched(page.handle.size);
                if let Some((cache, origin)) = cache {
                    let key = table.cache_key(page.handle.offset);
                    table.record_page_read(Some(cache), key, origin, page.handle.size, false);
                    cache.insert(key, CachedBlock::Column(decoded), page.handle.size);
                }
            }
            start = end;
        }
        Ok(ColumnChunk::paged(Arc::clone(&self.positions), chunks))
    }

    #[cfg(test)]
    pub(super) fn handle_for_row(&self, row: usize) -> Handle {
        self.pages[locate(self.positions[row]).0].handle
    }

    fn span(&self, start: usize, end: usize) -> Result<Handle> {
        let offset = self.pages[start].handle.offset;
        Ok(Handle {
            offset,
            size: self.pages[end - 1].handle.end()? - offset,
        })
    }
}

#[inline]
pub(crate) fn locate(position: u32) -> (usize, usize) {
    ((position >> 16) as usize, (position as u16) as usize)
}
