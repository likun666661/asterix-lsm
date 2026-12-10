//! ASTRSI01 directories of immutable, independently readable ASTRINV1 regions.
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use roaring::RoaringBitmap;

use super::schema::StepRef;
use super::shred::PathColumn;
use super::wire::{Input, check_crc, put_path};
use super::{
    Cell, CellRef, Document, JsonValue, Leaf, PathStep, Table, TableBitmap, TableOptions,
    VariantTag,
};
use crate::error::corrupt;
use crate::inverted::{
    IndexBuilder, IndexReader, IndexStats, InvSource, InvertedIndexStats, InvertedQuery,
};
use crate::{Error, Result};

const MAGIC: &[u8; 8] = b"ASTRSI01";
const HEADER: u64 = 28;
const FOOTER: u64 = 24;

pub fn inverted_sidecar_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".inv");
    name.into()
}

/// Split on non-ASCII-alphanumeric bytes and emit lowercase runs of 2 to 64 bytes.
pub fn tokenize_ascii_alnum(text: &str, emit: &mut dyn FnMut(&str)) {
    let mut lowercase = [0; 64];
    for word in text.as_bytes().split(|byte| !byte.is_ascii_alphanumeric()) {
        if (2..=64).contains(&word.len()) {
            let term = &mut lowercase[..word.len()];
            term.copy_from_slice(word);
            term.make_ascii_lowercase();
            emit(std::str::from_utf8(term).expect("ASCII token"));
        }
    }
}

/// Visit string values at an exact JSON path. Object fields use the first
/// occurrence, matching JSON extraction and the persisted typed columns.
pub fn tokenize_json_path(doc: &JsonValue, path: &[PathStep], emit: &mut dyn FnMut(&str)) {
    match (path.split_first(), doc) {
        (None, JsonValue::Str(text)) => tokenize_ascii_alnum(text, emit),
        (Some((PathStep::Field(name), rest)), doc) => {
            if let Some(value) = doc.field(name) {
                tokenize_json_path(value, rest, emit);
            }
        }
        (Some((PathStep::Each, rest)), JsonValue::Array(items)) => {
            for item in items {
                tokenize_json_path(item, rest, emit);
            }
        }
        _ => {}
    }
}

pub type LeafHits = Vec<(usize, Vec<u16>)>;

/// Split sorted physical ordinals using the cumulative leaf boundaries.
pub fn split_hits_by_leaf(leaf_starts: &[u32], hits: &[u32]) -> LeafHits {
    split_hits(leaf_starts, hits.iter().copied())
}

fn split_hits(starts: &[u32], hits: impl Iterator<Item = u32>) -> LeafHits {
    let mut groups: LeafHits = Vec::new();
    for hit in hits {
        if starts.last().is_none_or(|&end| hit >= end) {
            break;
        }
        if let Some((leaf, ordinals)) = groups.last_mut()
            && hit < starts[*leaf + 1]
        {
            ordinals.push((hit - starts[*leaf]) as u16);
        } else {
            let leaf = starts.partition_point(|&start| start <= hit) - 1;
            groups.push((leaf, vec![(hit - starts[leaf]) as u16]));
        }
    }
    groups
}

pub struct SchemalessInvertedIndex {
    paths: BTreeMap<Vec<PathStep>, IndexReader>,
    leaf_starts: Vec<u32>,
    bytes: u64,
}

impl SchemalessInvertedIndex {
    pub(super) fn open(source: InvSource, bytes: u64, leaves: &[Leaf]) -> Result<Self> {
        let mut leaf_starts = Vec::with_capacity(leaves.len() + 1);
        let mut total = 0u32;
        leaf_starts.push(total);
        for leaf in leaves {
            total = total
                .checked_add(leaf.zero.row_count as u32)
                .ok_or(Error::Exhausted)?;
            leaf_starts.push(total);
        }
        let footer_at = bytes
            .checked_sub(FOOTER)
            .filter(|&at| at >= HEADER)
            .ok_or_else(|| corrupt("short schemaless inverted sidecar"))?;
        let header = source.read_range(0, HEADER)?;
        let mut header = Input(check_crc(&header)?);
        if &header.fixed::<8>()? != MAGIC || header.fixed::<2>()? != [1, 0] {
            return Err(corrupt(
                "invalid schemaless inverted magic, version or flags",
            ));
        }
        let count = u16::from_le_bytes(header.fixed()?) as usize;
        if count == 0
            || header.u32()? != total as usize
            || header.u32()? != leaves.len()
            || header.fixed::<4>()? != [0; 4]
        {
            return Err(corrupt("invalid schemaless inverted sidecar header"));
        }
        let footer = source.read_range(footer_at, FOOTER)?;
        let mut footer = Input(check_crc(&footer)?);
        let directory_at = footer.u64()?;
        let directory_len = footer.u64()?;
        let directory_crc = footer.fixed::<4>()?;
        if directory_at < HEADER || directory_at.checked_add(directory_len) != Some(footer_at) {
            return Err(corrupt("invalid schemaless inverted directory bounds"));
        }
        let directory = source.read_range(directory_at, directory_len)?;
        if crc32fast::hash(&directory).to_le_bytes() != directory_crc {
            return Err(corrupt("schemaless inverted directory CRC"));
        }
        let mut directory = Input(&directory);
        let mut paths = BTreeMap::new();
        let mut next = HEADER;
        for _ in 0..count {
            let path = directory.path()?;
            let offset = directory.u64()?;
            let len = directory.u64()?;
            if offset != next || offset.checked_add(len).is_none_or(|end| end > directory_at) {
                return Err(corrupt("invalid schemaless inverted path bounds"));
            }
            next = offset + len;
            let reader = IndexReader::open_region(source.clone(), offset, len)?;
            if reader.docs != total || directory.take(STATS_BYTES)? != stats_bytes(&reader.stats) {
                return Err(corrupt("schemaless inverted directory statistics disagree"));
            }
            if paths.insert(path, reader).is_some() {
                return Err(corrupt("duplicate schemaless inverted path"));
            }
        }
        directory.finish()?;
        if next != directory_at {
            return Err(corrupt(
                "schemaless inverted sections do not cover their region",
            ));
        }
        Ok(Self {
            paths,
            leaf_starts,
            bytes,
        })
    }

    pub fn reader(&self, path: &[PathStep]) -> Option<&IndexReader> {
        self.paths.get(path)
    }

    pub fn paths(&self) -> impl Iterator<Item = (&[PathStep], &IndexReader)> {
        self.paths
            .iter()
            .map(|(path, reader)| (path.as_slice(), reader))
    }

    pub fn file_bytes(&self) -> u64 {
        self.bytes
    }
}

const STATS_BYTES: usize = (4 + 4 * 3) * 8;

fn stats_bytes(stats: &IndexStats) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(STATS_BYTES);
    for value in [
        stats.pst_bytes,
        stats.dct_bytes,
        stats.fst_bytes,
        stats.total_inv_bytes,
    ] {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    for tier in stats.tiers {
        for value in [tier.terms, tier.postings, tier.bytes] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
    }
    bytes
}

pub(super) type Builders = Vec<IndexBuilder>;

pub(super) fn new_builders(paths: &[Vec<PathStep>]) -> Builders {
    paths.iter().map(|_| IndexBuilder::default()).collect()
}

pub(super) fn index_documents(
    paths: &[Vec<PathStep>],
    builders: &mut Builders,
    base: u32,
    docs: &[Document],
) {
    for (path, builder) in paths.iter().zip(builders) {
        for (row, doc) in docs.iter().enumerate() {
            if let Some(value) = &doc.value {
                builder.add(base + row as u32, |emit| {
                    tokenize_json_path(value, path, emit)
                });
            }
        }
    }
}

pub(super) fn index_columns(
    paths: &[Vec<PathStep>],
    builders: &mut Builders,
    base: u32,
    columns: &[PathColumn],
) {
    for (path, builder) in paths.iter().zip(builders) {
        let Some(column) = columns
            .iter()
            .find(|col| col.kind == Some(VariantTag::Str) && col.path == *path)
        else {
            continue;
        };
        let column = &column.column;
        for (i, &(row, start)) in column.rows.iter().enumerate() {
            let end = column
                .rows
                .get(i + 1)
                .map_or(column.values.len(), |&(_, offset)| offset);
            builder.add(base + row as u32, |emit| {
                for cell in &column.values[start..end] {
                    if let Cell::Str(text) = cell {
                        tokenize_ascii_alnum(text, emit);
                    }
                }
            });
        }
    }
}

pub(super) fn write_sidecar(
    temp: &Path,
    docs: u32,
    leaves: u32,
    options: &TableOptions,
    builders: Builders,
) -> Result<()> {
    let mut file = BufWriter::new(OpenOptions::new().create_new(true).write(true).open(temp)?);
    let mut header = MAGIC.to_vec();
    header.extend_from_slice(&[1, 0]);
    header.extend_from_slice(&(builders.len() as u16).to_le_bytes());
    header.extend_from_slice(&docs.to_le_bytes());
    header.extend_from_slice(&leaves.to_le_bytes());
    header.extend_from_slice(&[0; 4]);
    header.extend_from_slice(&crc32fast::hash(&header).to_le_bytes());
    file.write_all(&header)?;
    let mut offset = HEADER;
    let mut directory = Vec::new();
    for (path, builder) in options.inverted_paths.iter().zip(builders) {
        let stats = builder.write_region(
            &mut file,
            docs,
            options.inverted_layout,
            options.inverted_policy,
            options.inverted_roaring_threshold,
        )?;
        put_path(&mut directory, path.len(), path.iter().map(StepRef::from));
        directory.extend_from_slice(&offset.to_le_bytes());
        directory.extend_from_slice(&stats.total_inv_bytes.to_le_bytes());
        directory.extend_from_slice(&stats_bytes(&stats));
        offset += stats.total_inv_bytes;
    }
    file.write_all(&directory)?;
    let mut footer = Vec::with_capacity(FOOTER as usize);
    footer.extend_from_slice(&offset.to_le_bytes());
    footer.extend_from_slice(&(directory.len() as u64).to_le_bytes());
    footer.extend_from_slice(&crc32fast::hash(&directory).to_le_bytes());
    footer.extend_from_slice(&crc32fast::hash(&footer).to_le_bytes());
    file.write_all(&footer)?;
    file.flush()?;
    Ok(file.get_ref().sync_all()?)
}

pub(super) fn open_local(path: &Path, leaves: &[Leaf]) -> Result<Option<SchemalessInvertedIndex>> {
    let file = match File::open(inverted_sidecar_path(path)) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let len = file.metadata()?.len();
    SchemalessInvertedIndex::open(InvSource::File(Arc::new(file)), len, leaves).map(Some)
}

pub(super) fn remove_sidecar(path: &Path) -> Result<()> {
    match fs::remove_file(inverted_sidecar_path(path)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => Ok(result?),
    }
}

impl Table {
    /// Evaluate and intersect indexed predicates on physical ordinals. Return
    /// the coverage of each predicate so callers can scan unindexed paths.
    pub fn intersect_inverted(
        &self,
        predicates: &[(&[PathStep], &InvertedQuery)],
        bitmap: Option<&TableBitmap>,
        stats: &mut InvertedIndexStats,
    ) -> Result<(Option<LeafHits>, Vec<bool>)> {
        let mut covered = vec![false; predicates.len()];
        let Some(index) = self.inverted() else {
            return Ok((None, covered));
        };
        let mut intersection: Option<RoaringBitmap> = None;
        for ((path, query), covered) in predicates.iter().zip(&mut covered) {
            if let Some(reader) = index.reader(path) {
                *covered = true;
                if !intersection.as_ref().is_some_and(RoaringBitmap::is_empty) {
                    let hits = reader.query(query, stats)?;
                    match &mut intersection {
                        Some(common) => *common &= hits,
                        None => intersection = Some(hits),
                    }
                }
            }
        }
        let hits = intersection.map(|hits| {
            let mut groups = split_hits(&index.leaf_starts, hits.into_iter());
            for (leaf, rows) in &mut groups {
                rows.retain(|&row| {
                    let row = usize::from(row);
                    let live = self.leaves()[*leaf].is_live(row)
                        && !bitmap.is_some_and(|bitmap| bitmap.is_deleted(*leaf, row));
                    stats.bitmap_rows_filtered += u64::from(!live);
                    live
                });
            }
            groups.retain(|(_, rows)| !rows.is_empty());
            groups
        });
        Ok((hits, covered))
    }

    pub fn eval_inverted(
        &self,
        path: &[PathStep],
        query: &InvertedQuery,
        stats: &mut InvertedIndexStats,
    ) -> Result<Option<LeafHits>> {
        Ok(self.intersect_inverted(&[(path, query)], None, stats)?.0)
    }

    pub fn count_inverted(
        &self,
        path: &[PathStep],
        query: &InvertedQuery,
        bitmap: Option<&TableBitmap>,
        stats: &mut InvertedIndexStats,
    ) -> Result<Option<usize>> {
        let Some(index) = self.inverted() else {
            return Ok(None);
        };
        let Some(reader) = index.reader(path) else {
            return Ok(None);
        };
        let hits = reader.query(query, stats)?;
        let mut leaf = 0;
        let mut end = index.leaf_starts.get(1).copied().unwrap_or(0);
        let mut count = 0;
        for hit in hits {
            if hit >= end {
                leaf = index.leaf_starts.partition_point(|&start| start <= hit) - 1;
                end = index.leaf_starts[leaf + 1];
            }
            let row = (hit - index.leaf_starts[leaf]) as usize;
            if self.leaves()[leaf].is_live(row)
                && !bitmap.is_some_and(|bitmap| bitmap.is_deleted(leaf, row))
            {
                count += 1;
            } else {
                stats.bitmap_rows_filtered += 1;
            }
        }
        Ok(Some(count))
    }
}

impl Leaf {
    /// Match text directly from dictionary or flat string values, including
    /// shared paths and strings below array wildcards.
    pub fn filter_text_selected(
        &self,
        path: &[PathStep],
        query: &InvertedQuery,
        selected: Option<&[u16]>,
    ) -> Result<Vec<u16>> {
        let mut rows = self.live_selection(selected)?;
        if rows.is_empty() {
            return Ok(rows);
        }
        let mut typed = self.typed_projection(Vec::new())?;
        let column = typed.variant(path, VariantTag::Str)?;
        let mut result = Ok(());
        rows.retain(|&row| {
            query.matches(|emit| {
                if result.is_ok() {
                    result = column.visit_row(usize::from(row), |_, cell| {
                        if let CellRef::Str(text) = cell {
                            tokenize_ascii_alnum(text, emit);
                        }
                    });
                }
            })
        });
        result?;
        Ok(rows)
    }
}
