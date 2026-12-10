use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use super::{Leaf, Table, wire::check_crc};
use crate::Result;
use crate::error::corrupt;
use crate::format::{Decoder, sync_dir};

const MAGIC: &[u8; 8] = b"ASTRMW01";

/// The invalidated physical live rows of one leaf in an immutable snapshot.
#[derive(Debug)]
pub struct LeafMask {
    row_count: usize,
    base_live_rows: usize,
    words: Vec<u64>,
    deleted_live: usize,
    live_ordinals: OnceLock<Vec<u16>>,
    deleted_ordinals: OnceLock<Vec<u16>>,
}

impl Clone for LeafMask {
    fn clone(&self) -> Self {
        Self {
            row_count: self.row_count,
            base_live_rows: self.base_live_rows,
            words: self.words.clone(),
            deleted_live: self.deleted_live,
            live_ordinals: OnceLock::new(),
            deleted_ordinals: OnceLock::new(),
        }
    }
}

impl PartialEq for LeafMask {
    fn eq(&self, other: &Self) -> bool {
        self.row_count == other.row_count
            && self.base_live_rows == other.base_live_rows
            && self.words == other.words
    }
}

impl Eq for LeafMask {}

impl LeafMask {
    fn new(leaf: &Leaf) -> Self {
        Self {
            row_count: leaf.zero.row_count,
            base_live_rows: leaf.zero.live_rows,
            words: vec![0; leaf.zero.row_count.div_ceil(64)],
            deleted_live: 0,
            live_ordinals: OnceLock::new(),
            deleted_ordinals: OnceLock::new(),
        }
    }

    pub fn live_rows(&self) -> usize {
        self.base_live_rows - self.deleted_live
    }

    pub fn is_deleted(&self, ordinal: usize) -> bool {
        ordinal < self.row_count && self.words[ordinal / 64] & (1 << (ordinal % 64)) != 0
    }

    // TableBitmap checks Page Zero before calling this.
    fn mark_deleted(&mut self, ordinal: usize) -> bool {
        let word = &mut self.words[ordinal / 64];
        let bit = 1 << (ordinal % 64);
        if *word & bit != 0 {
            return false;
        }
        *word |= bit;
        self.deleted_live += 1;
        self.live_ordinals.take();
        self.deleted_ordinals.take();
        true
    }

    pub fn live_ordinals(&self, leaf: &Leaf) -> &[u16] {
        self.live_ordinals.get_or_init(|| {
            (0..self.row_count)
                .filter(|&row| leaf.zero.is_live(row) && !self.is_deleted(row))
                .map(|row| row as u16)
                .collect()
        })
    }

    pub fn deleted_ordinals(&self) -> &[u16] {
        self.deleted_ordinals.get_or_init(|| {
            let mut ordinals = Vec::with_capacity(self.deleted_live);
            for (index, &word) in self.words.iter().enumerate() {
                let mut word = word;
                while word != 0 {
                    ordinals.push((index * 64 + word.trailing_zeros() as usize) as u16);
                    word &= word - 1;
                }
            }
            ordinals
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableBitmap {
    leaves: Vec<Option<Arc<LeafMask>>>,
}

impl TableBitmap {
    pub fn new(table: &Table) -> Self {
        Self {
            leaves: vec![None; table.leaves().len()],
        }
    }

    pub fn leaf(&self, index: usize) -> Option<&Arc<LeafMask>> {
        self.leaves[index].as_ref()
    }

    pub fn live_rows(&self, table: &Table) -> usize {
        table
            .leaves()
            .iter()
            .enumerate()
            .map(|(index, leaf)| {
                self.leaf(index)
                    .map_or(leaf.zero.live_rows, |mask| mask.live_rows())
            })
            .sum()
    }

    pub fn mark_leaf_ordinals(&mut self, table: &Table, leaf_idx: usize, ordinals: &[usize]) {
        let leaf = &table.leaves()[leaf_idx];
        let entry = &mut self.leaves[leaf_idx];
        let mut rows = ordinals
            .iter()
            .copied()
            .filter(|&row| leaf.zero.is_live(row));
        if let Some(first) =
            rows.find(|&row| entry.as_ref().is_none_or(|mask| !mask.is_deleted(row)))
        {
            let mask = Arc::make_mut(entry.get_or_insert_with(|| Arc::new(LeafMask::new(leaf))));
            mask.mark_deleted(first);
            for row in rows {
                mask.mark_deleted(row);
            }
        }
    }

    pub fn is_deleted(&self, leaf_idx: usize, ordinal: usize) -> bool {
        self.leaf(leaf_idx)
            .is_some_and(|mask| mask.is_deleted(ordinal))
    }

    fn encode(&self, table: &Table, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.leaves.len() as u64).to_le_bytes());
        for (leaf, mask) in table.leaves().iter().zip(&self.leaves) {
            out.extend_from_slice(&(leaf.zero.row_count as u32).to_le_bytes());
            out.push(u8::from(mask.is_some()));
            if let Some(mask) = mask {
                for word in &mask.words {
                    out.extend_from_slice(&word.to_le_bytes());
                }
            }
        }
    }

    fn decode(table: &Table, input: &mut Decoder<'_>) -> Result<Self> {
        if input.u64()? != table.leaves().len() as u64 {
            return Err(corrupt("MOW checkpoint leaf count"));
        }
        let mut bitmap = Self::new(table);
        for (entry, leaf) in bitmap.leaves.iter_mut().zip(table.leaves()) {
            if input.u32()? as usize != leaf.zero.row_count {
                return Err(corrupt("MOW checkpoint row count"));
            }
            match input.u8()? {
                0 => continue,
                1 => {}
                _ => return Err(corrupt("MOW checkpoint leaf marker")),
            }
            let mut mask = LeafMask::new(leaf);
            for (index, word) in mask.words.iter_mut().enumerate() {
                *word = input.u64()?;
                let mut bits = *word;
                while bits != 0 {
                    if !leaf
                        .zero
                        .is_live(index * 64 + bits.trailing_zeros() as usize)
                    {
                        return Err(corrupt("MOW checkpoint invalid ordinal"));
                    }
                    mask.deleted_live += 1;
                    bits &= bits - 1;
                }
            }
            if mask.deleted_live == 0 {
                return Err(corrupt("MOW checkpoint empty mask"));
            }
            *entry = Some(Arc::new(mask));
        }
        Ok(bitmap)
    }
}

/// Bind masks to the exact run layout: compaction can replace a checkpoint
/// at the same flushed generation and leave both layouts on disk after a crash.
pub type MowRunLayout<'a> = (usize, u8, &'a Table);

pub(super) fn load_checkpoint(
    root: &Path,
    generation: usize,
    layout: &[MowRunLayout<'_>],
) -> Result<Vec<Arc<TableBitmap>>> {
    let bytes = fs::read(root.join(format!("mow-{generation}.bmap")))?;
    load_mow_bitmaps_from_bytes(&bytes, generation, layout)
}

/// Decode the durable MOW checkpoint for an exact, ordered run layout.
pub fn load_mow_bitmaps_from_bytes(
    bytes: &[u8],
    generation: usize,
    layout: &[MowRunLayout<'_>],
) -> Result<Vec<Arc<TableBitmap>>> {
    let mut input = Decoder::new(check_crc(bytes)?);
    if input.take(MAGIC.len())? != MAGIC
        || input.u64()? != generation as u64
        || input.u64()? != layout.len() as u64
    {
        return Err(corrupt("MOW checkpoint header"));
    }
    let mut bitmaps = Vec::with_capacity(layout.len());
    for &(run_generation, level, table) in layout {
        if input.u64()? != run_generation as u64
            || input.u8()? != level
            || input.u64()? != table.file_bytes()
        {
            return Err(corrupt("MOW checkpoint run layout"));
        }
        bitmaps.push(Arc::new(TableBitmap::decode(table, &mut input)?));
    }
    if !input.remaining().is_empty() {
        return Err(corrupt("MOW checkpoint trailing bytes"));
    }
    Ok(bitmaps)
}

/// Serialize the same CRC-protected checkpoint used by the local store.
pub fn serialize_mow_bitmaps(
    generation: usize,
    layout: &[MowRunLayout<'_>],
    bitmaps: &[Arc<TableBitmap>],
) -> Result<Vec<u8>> {
    if layout.len() != bitmaps.len() {
        return Err(corrupt("MOW checkpoint bitmap count"));
    }
    let mut bytes = MAGIC.to_vec();
    bytes.extend_from_slice(&(generation as u64).to_le_bytes());
    bytes.extend_from_slice(&(layout.len() as u64).to_le_bytes());
    for (&(run_generation, level, table), bitmap) in layout.iter().zip(bitmaps) {
        bytes.extend_from_slice(&(run_generation as u64).to_le_bytes());
        bytes.push(level);
        bytes.extend_from_slice(&table.file_bytes().to_le_bytes());
        bitmap.encode(table, &mut bytes);
    }
    bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    Ok(bytes)
}

pub(super) fn save_checkpoint(
    root: &Path,
    generation: usize,
    layout: &[MowRunLayout<'_>],
    bitmaps: &[Arc<TableBitmap>],
) -> Result<()> {
    let bytes = serialize_mow_bitmaps(generation, layout, bitmaps)?;
    let path = root.join(format!("mow-{generation}.bmap"));
    let temp = path.with_extension("bmap.tmp");
    let mut file = File::create(&temp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    fs::rename(temp, &path)?;
    sync_dir(root)?;

    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry.path() != path
            && entry.file_name().to_str().is_some_and(|name| {
                name.strip_prefix("mow-")
                    .and_then(|name| name.strip_suffix(".bmap"))
                    .is_some_and(|id| id.parse::<usize>().is_ok())
            })
        {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}
