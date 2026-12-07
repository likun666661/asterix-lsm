//! Time-clustered pages inside a wide Bytes chunk. The stripe remains in key
//! order. Its ordinal map locates each value in the contiguous column slab.

use std::fs::File;
use std::sync::Arc;

use super::{Handle, checked_payload, read_span, write_block};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use crate::cache::{BlockCache, BlockKey, CachedBlock, ReadOrigin};
use crate::columnar::{ColumnChunk, pack_bytes};
use crate::error::corrupt;
use crate::format::Decoder;
use crate::io::BackgroundWriter;
use crate::{ColumnType, Result};

const PAGE_BYTES: usize = 32 << 10;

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
                handle: write_block(writer, &bytes)?,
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

    pub(super) fn decode(input: &mut Decoder<'_>, rows: usize, chunk: Handle) -> Result<Self> {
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
            if !(1..=rows).contains(&page_rows) || handle.size < (page_rows as u64 + 2) * 4 {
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
        file: &File,
        cache: Option<(&BlockCache, BlockKey, ReadOrigin, &AtomicU64)>,
        selection: Option<&[u32]>,
        mut fetched: impl FnMut(u64),
    ) -> Result<ColumnChunk> {
        let mut chunks = vec![None; self.pages.len()];
        // A cache entry holds the full contiguous chunk. Uncached scans pin
        // only the runs of adjacent pages containing selected rows.
        if let Some((cache, key, origin, reads)) = cache {
            let span = self.span(0, self.pages.len())?;
            let bytes = if let Some(CachedBlock::Column(bytes)) = cache.get(key, origin) {
                fetched(0);
                bytes
            } else {
                let bytes = Arc::new(read_span(file, span)?);
                fetched(span.size);
                cache.record_read(Some(key), origin, span.size);
                if origin == ReadOrigin::Query {
                    reads.fetch_add(1, Relaxed);
                }
                cache.insert(key, CachedBlock::Column(Arc::clone(&bytes)), span.size);
                bytes
            };
            self.decode_run(&mut chunks, 0, self.pages.len(), bytes)?;
        } else {
            let mut needed = vec![selection.is_none(); chunks.len()];
            if let Some(selection) = selection {
                for &row in selection {
                    needed[locate(self.positions[row as usize]).0] = true;
                }
            }
            let mut start = 0;
            while let Some(first) = needed[start..].iter().position(|&needed| needed) {
                start += first;
                let end = needed[start..]
                    .iter()
                    .position(|&needed| !needed)
                    .map_or(needed.len(), |last| start + last);
                let span = self.span(start, end)?;
                let bytes = Arc::new(read_span(file, span)?);
                fetched(span.size);
                self.decode_run(&mut chunks, start, end, bytes)?;
                start = end;
            }
        }
        Ok(ColumnChunk::paged(Arc::clone(&self.positions), chunks))
    }

    fn span(&self, start: usize, end: usize) -> Result<Handle> {
        let offset = self.pages[start].handle.offset;
        Ok(Handle {
            offset,
            size: self.pages[end - 1].handle.end()? - offset,
        })
    }

    fn decode_run(
        &self,
        chunks: &mut [Option<ColumnChunk>],
        start: usize,
        end: usize,
        bytes: Arc<Vec<u8>>,
    ) -> Result<()> {
        let offset = self.pages[start].handle.offset;
        for (chunk, page) in chunks[start..end].iter_mut().zip(&self.pages[start..end]) {
            let start = (page.handle.offset - offset) as usize;
            let end = start + page.handle.size as usize;
            checked_payload(&bytes[start..end], page.handle.offset)?;
            *chunk = Some(ColumnChunk::decode_slice(
                ColumnType::Bytes,
                page.rows,
                Arc::clone(&bytes),
                start..end - 4,
                None,
            )?);
        }
        Ok(())
    }
}

#[inline]
pub(crate) fn locate(position: u32) -> (usize, usize) {
    ((position >> 16) as usize, (position as u16) as usize)
}
