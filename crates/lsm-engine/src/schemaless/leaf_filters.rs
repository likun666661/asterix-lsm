//! Persistent and in-memory filters for immutable AMAX column values.

use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use crate::filters::{
    AerisFilter, BlockedBloom, MementoFilter, PointFilter, Proteus, RangeFilter, Snarf, SuRF,
    SuffixMode,
};
use crate::{Error, Result, error::corrupt, format::Decoder};

use super::schema::StepRef;
use super::shred::Shredded;
use super::wire::{Input, check_crc, put_path, put_u32};
use super::{Cell, CellRef, Leaf, MutableBitmap, PathStep, Table, VariantTag};

const MAGIC: &[u8; 8] = b"ASTRFL01";
const HEADER: usize = 28;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PersistentFilterKind {
    BlockedBloom = 1,
    Snarf = 2,
}

#[derive(Clone, Debug, PartialEq)]
pub struct LeafFilterSpec {
    pub path: Vec<PathStep>,
    pub value_type: VariantTag,
    pub kind: PersistentFilterKind,
    pub bits_per_key: f64,
}

impl LeafFilterSpec {
    fn valid(&self) -> bool {
        self.path.len() <= super::json::MAX_DEPTH
            && (4.0..=32.0).contains(&self.bits_per_key)
            && match self.kind {
                PersistentFilterKind::BlockedBloom => {
                    matches!(self.value_type, VariantTag::Int64 | VariantTag::Str)
                }
                PersistentFilterKind::Snarf => self.value_type == VariantTag::Int64,
            }
    }

    fn key(&self) -> (&[PathStep], VariantTag) {
        (&self.path, self.value_type)
    }
}

pub fn filter_sidecar_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".flt");
    name.into()
}

pub(super) fn remove_sidecar(path: &Path) -> Result<()> {
    match fs::remove_file(filter_sidecar_path(path)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

enum PersistentFilter {
    Bloom(BlockedBloom),
    Snarf(Snarf),
}

struct FilterColumn {
    spec: LeafFilterSpec,
    leaves: Vec<Option<PersistentFilter>>,
}

/// Filters for the physical ordinals of an immutable AMAX run.
pub struct TableFilterBundle {
    columns: Vec<FilterColumn>,
    bytes: usize,
}

impl TableFilterBundle {
    pub fn specs(&self) -> impl Iterator<Item = &LeafFilterSpec> {
        self.columns.iter().map(|column| &column.spec)
    }

    pub fn file_bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn open_local(path: &Path, leaves: usize) -> Result<Option<Self>> {
        match fs::read(filter_sidecar_path(path)) {
            Ok(bytes) => Self::decode(&bytes, leaves).map(Some),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub(super) fn decode(bytes: &[u8], leaves: usize) -> Result<Self> {
        let (header, body) = bytes
            .split_at_checked(HEADER)
            .ok_or_else(|| corrupt("short leaf filter header"))?;
        let mut header = Input(check_crc(header)?);
        if &header.fixed::<8>()? != MAGIC || header.fixed::<2>()? != [1, 0] {
            return Err(corrupt("invalid leaf filter magic, version or flags"));
        }
        let count = u16::from_le_bytes(header.fixed()?) as usize;
        if count == 0 || header.u32()? != leaves || header.fixed::<8>()? != [0; 8] {
            return Err(corrupt("invalid leaf filter header"));
        }
        let mut body = Input(check_crc(body)?);
        // Every column has at least five bytes and a length per leaf.
        if 5_u64 + 4 * leaves as u64 > (body.0.len() / count) as u64 {
            return Err(corrupt("invalid leaf filter column count"));
        }
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            let path = body.path()?;
            let value_type = VariantTag::decode(body.byte()?)?;
            let kind = match body.byte()? {
                1 => PersistentFilterKind::BlockedBloom,
                2 => PersistentFilterKind::Snarf,
                _ => return Err(corrupt("invalid persistent leaf filter kind")),
            };
            let bits_per_key = f64::from(u16::from_le_bytes(body.fixed()?)) / 100.0;
            let spec = LeafFilterSpec {
                path,
                value_type,
                kind,
                bits_per_key,
            };
            if !spec.valid() || leaves > body.0.len() / 4 {
                return Err(corrupt("invalid leaf filter column"));
            }
            let filters = (0..leaves)
                .map(|_| {
                    let len = body.u32()?;
                    let mut section = Decoder::new(body.take(len)?);
                    let filter = match (len, kind) {
                        (0, _) => return Ok(None),
                        (_, PersistentFilterKind::BlockedBloom) => {
                            PersistentFilter::Bloom(BlockedBloom::decode(&mut section)?)
                        }
                        (_, PersistentFilterKind::Snarf) => {
                            PersistentFilter::Snarf(Snarf::decode(&mut section)?)
                        }
                    };
                    Ok(Some(filter))
                })
                .collect::<Result<Vec<_>>>()?;
            columns.push(FilterColumn {
                spec,
                leaves: filters,
            });
        }
        body.finish()?;
        columns.sort_unstable_by(|a, b| a.spec.key().cmp(&b.spec.key()));
        if columns
            .windows(2)
            .any(|w| w[0].spec.key() == w[1].spec.key())
        {
            return Err(corrupt("duplicate leaf filter column"));
        }
        Ok(Self {
            columns,
            bytes: bytes.len(),
        })
    }

    fn may_contain(
        &self,
        leaf: usize,
        path: &[PathStep],
        tag: VariantTag,
        probe: impl FnOnce(&PersistentFilter) -> bool,
    ) -> bool {
        self.columns
            .binary_search_by(|column| column.spec.key().cmp(&(path, tag)))
            .ok()
            .is_none_or(|column| {
                self.columns[column].leaves[leaf]
                    .as_ref()
                    .is_some_and(probe)
            })
    }

    pub(super) fn may_contain_int(
        &self,
        leaf: usize,
        path: &[PathStep],
        low: i64,
        high: i64,
    ) -> bool {
        self.may_contain(leaf, path, VariantTag::Int64, |filter| match filter {
            PersistentFilter::Bloom(filter) => low != high || filter.may_contain_u64(ordered(low)),
            PersistentFilter::Snarf(filter) => {
                filter.may_contain_range_u64(ordered(low), ordered(high))
            }
        })
    }

    pub(super) fn may_contain_str(&self, leaf: usize, path: &[PathStep], value: &str) -> bool {
        self.may_contain(leaf, path, VariantTag::Str, |filter| match filter {
            PersistentFilter::Bloom(filter) => filter.may_contain_bytes(value.as_bytes()),
            PersistentFilter::Snarf(_) => unreachable!("validated filter type"),
        })
    }
}

/// Per-column streams of length-prefixed filters, accumulated in leaf order.
pub(super) struct FilterBuilder {
    columns: Vec<Vec<u8>>,
}

impl FilterBuilder {
    pub(super) fn new(specs: &mut [LeafFilterSpec]) -> Result<Self> {
        specs.sort_unstable_by(|a, b| a.key().cmp(&b.key()));
        if specs.len() > u16::MAX as usize
            || !specs.iter().all(LeafFilterSpec::valid)
            || specs.windows(2).any(|w| w[0].key() == w[1].key())
        {
            return Err(Error::InvalidConfig(
                "invalid persistent leaf filter options",
            ));
        }
        // Build from the same precision that will be retained for compaction.
        for spec in specs.iter_mut() {
            spec.bits_per_key = (spec.bits_per_key * 100.0).round() / 100.0;
        }
        Ok(Self {
            columns: vec![Vec::new(); specs.len()],
        })
    }

    pub(super) fn build_leaf(
        specs: &[LeafFilterSpec],
        shredded: &Shredded,
    ) -> Result<Vec<Vec<u8>>> {
        specs
            .iter()
            .map(|spec| {
                let values = shredded
                    .schema
                    .node_id(&spec.path)
                    .and_then(|node| shredded.schema.column(node, spec.value_type))
                    .map(|id| shredded.columns[id].values.as_slice())
                    .or_else(|| {
                        shredded
                            .shared
                            .iter()
                            .find(|column| {
                                column.kind == Some(spec.value_type) && column.path == spec.path
                            })
                            .map(|column| column.column.values.as_slice())
                    });
                let mut bytes = vec![0; 4];
                if let Some(values) = values {
                    match spec.value_type {
                        VariantTag::Int64 => {
                            let mut keys: Vec<_> = values
                                .iter()
                                .filter_map(|cell| match cell {
                                    Cell::Int64(value) => Some(ordered(*value)),
                                    _ => None,
                                })
                                .collect();
                            keys.sort_unstable();
                            keys.dedup();
                            match spec.kind {
                                PersistentFilterKind::BlockedBloom => {
                                    BlockedBloom::build_u64(&keys, spec.bits_per_key)
                                        .encode(&mut bytes)
                                }
                                PersistentFilterKind::Snarf => {
                                    Snarf::build(&keys, spec.bits_per_key).encode(&mut bytes)
                                }
                            }
                        }
                        VariantTag::Str => {
                            let mut keys: Vec<_> = values
                                .iter()
                                .filter_map(|cell| match cell {
                                    Cell::Str(value) => Some(value.as_bytes()),
                                    _ => None,
                                })
                                .collect();
                            keys.sort_unstable();
                            keys.dedup();
                            BlockedBloom::build(&keys, spec.bits_per_key).encode(&mut bytes);
                        }
                        _ => unreachable!("validated filter type"),
                    }
                }
                let len = u32::try_from(bytes.len() - 4).map_err(|_| Error::Exhausted)?;
                bytes[..4].copy_from_slice(&len.to_le_bytes());
                Ok(bytes)
            })
            .collect()
    }

    pub(super) fn append(&mut self, leaf: Vec<Vec<u8>>) {
        for (column, payload) in self.columns.iter_mut().zip(leaf) {
            column.extend(payload);
        }
    }

    pub(super) fn write(&self, temp: &Path, specs: &[LeafFilterSpec], leaves: u32) -> Result<()> {
        let mut header = MAGIC.to_vec();
        header.extend_from_slice(&[1, 0]);
        header.extend_from_slice(&(specs.len() as u16).to_le_bytes());
        put_u32(&mut header, leaves as usize)?;
        header.extend_from_slice(&[0; 8]);
        header.extend_from_slice(&crc32fast::hash(&header).to_le_bytes());
        let mut file = File::create(filter_sidecar_path(temp))?;
        file.write_all(&header)?;
        let mut crc = crc32fast::Hasher::new();
        let mut descriptor = Vec::new();
        for (spec, stream) in specs.iter().zip(&self.columns) {
            descriptor.clear();
            put_path(
                &mut descriptor,
                spec.path.len(),
                spec.path.iter().map(StepRef::from),
            );
            descriptor.extend_from_slice(&[spec.value_type as u8, spec.kind as u8]);
            descriptor
                .extend_from_slice(&((spec.bits_per_key * 100.0).round() as u16).to_le_bytes());
            for bytes in [descriptor.as_slice(), stream.as_slice()] {
                crc.update(bytes);
                file.write_all(bytes)?;
            }
        }
        file.write_all(&crc.finalize().to_le_bytes())?;
        file.sync_all()?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeafFilterKind {
    None,
    BlockedBloom,
    SurfHash,
    SurfReal,
    Proteus,
    Snarf,
    Memento,
    Aeris,
}

impl LeafFilterKind {
    fn suffix(self) -> SuffixMode {
        match self {
            Self::SurfHash => SuffixMode::Hash(16),
            _ => SuffixMode::Real(16),
        }
    }
}

enum LeafFilter {
    Static(Box<dyn RangeFilter>),
    Aeris(Box<AerisFilter>),
}

impl LeafFilter {
    fn filter(&self) -> &dyn RangeFilter {
        match self {
            Self::Static(filter) => &**filter,
            Self::Aeris(filter) => &**filter,
        }
    }
}

/// Companion index for one path, one type and one opened table. The mutable
/// bitmap only removes values, so pruning stays conservative after deletes.
pub struct TableLeafFilters {
    leaves: Vec<LeafFilter>,
    kind: VariantTag,
    path: Vec<PathStep>,
    table: std::sync::Weak<MutableBitmap>,
}

fn ordered(value: i64) -> u64 {
    (value as u64) ^ (1 << 63)
}

impl TableLeafFilters {
    pub fn build_int64(
        table: &Table,
        path: &[PathStep],
        kind: LeafFilterKind,
        bits_per_key: f64,
        max_range: u64,
    ) -> Result<Self> {
        let mut index = Self::new(table, path, VariantTag::Int64);
        if kind == LeafFilterKind::None {
            return Ok(index);
        }
        for leaf in table.leaves() {
            let mut keys = Vec::new();
            visit_values(leaf, path, VariantTag::Int64, |cell| {
                if let CellRef::Int64(value) = cell {
                    keys.push(ordered(value));
                }
            })?;
            keys.sort_unstable();
            keys.dedup();
            let filter: Box<dyn RangeFilter> = match kind {
                LeafFilterKind::BlockedBloom => {
                    Box::new(BlockedBloom::build_u64(&keys, bits_per_key))
                }
                LeafFilterKind::SurfHash | LeafFilterKind::SurfReal => {
                    Box::new(SuRF::build_u64(&keys, kind.suffix(), bits_per_key))
                }
                LeafFilterKind::Proteus => {
                    Box::new(Proteus::build_for_range(&keys, bits_per_key, max_range))
                }
                LeafFilterKind::Snarf => Box::new(Snarf::build(&keys, bits_per_key)),
                LeafFilterKind::Memento => {
                    Box::new(MementoFilter::build(&keys, bits_per_key, max_range))
                }
                LeafFilterKind::Aeris => {
                    index
                        .leaves
                        .push(LeafFilter::Aeris(Box::new(AerisFilter::build(
                            &keys,
                            bits_per_key,
                            max_range,
                        ))));
                    continue;
                }
                LeafFilterKind::None => unreachable!(),
            };
            index.leaves.push(LeafFilter::Static(filter));
        }
        Ok(index)
    }

    pub fn build_str(
        table: &Table,
        path: &[PathStep],
        kind: LeafFilterKind,
        bits_per_key: f64,
    ) -> Result<Self> {
        let mut index = Self::new(table, path, VariantTag::Str);
        match kind {
            LeafFilterKind::None => return Ok(index),
            LeafFilterKind::BlockedBloom | LeafFilterKind::SurfHash | LeafFilterKind::SurfReal => {}
            _ => {
                return Err(Error::InvalidConfig(
                    "string column filters require BlockedBloom or SuRF",
                ));
            }
        }
        for leaf in table.leaves() {
            let mut keys = Vec::new();
            visit_values(leaf, path, VariantTag::Str, |cell| {
                if let CellRef::Str(value) = cell {
                    keys.push(value.as_bytes().to_vec());
                }
            })?;
            keys.sort_unstable();
            keys.dedup();
            let filter: Box<dyn RangeFilter> = if kind == LeafFilterKind::BlockedBloom {
                Box::new(BlockedBloom::build(&keys, bits_per_key))
            } else {
                Box::new(SuRF::build_for_budget(&keys, kind.suffix(), bits_per_key))
            };
            index.leaves.push(LeafFilter::Static(filter));
        }
        Ok(index)
    }

    fn new(table: &Table, path: &[PathStep], kind: VariantTag) -> Self {
        Self {
            leaves: Vec::new(),
            kind,
            path: path.to_vec(),
            table: std::sync::Arc::downgrade(&table.bitmap),
        }
    }

    pub fn may_contain_int64_range(&self, leaf_idx: usize, low: i64, high: i64) -> bool {
        low <= high
            && (self.kind != VariantTag::Int64
                || self.leaves.get(leaf_idx).is_none_or(|filter| {
                    filter
                        .filter()
                        .may_contain_range_u64(ordered(low), ordered(high))
                }))
    }

    pub fn may_contain_str(&self, leaf_idx: usize, value: &str) -> bool {
        self.kind != VariantTag::Str
            || self
                .leaves
                .get(leaf_idx)
                .is_none_or(|filter| filter.filter().may_contain_bytes(value.as_bytes()))
    }

    pub fn adapt_int64_range(&mut self, leaf_idx: usize, low: i64, high: i64) -> bool {
        match self.leaves.get_mut(leaf_idx) {
            Some(LeafFilter::Aeris(filter)) => filter.adapt_range(ordered(low), ordered(high)),
            _ => false,
        }
    }

    pub fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.leaves.capacity() * size_of::<LeafFilter>()
            + self.path.capacity() * size_of::<PathStep>()
            + self
                .path
                .iter()
                .map(|step| match step {
                    PathStep::Field(name) => name.len(),
                    PathStep::Each => 0,
                })
                .sum::<usize>()
            + self
                .leaves
                .iter()
                .map(LeafFilter::filter)
                .map(PointFilter::memory_bytes)
                .sum::<usize>()
    }
}

/// Visit physical values so an independent live-row view cannot invalidate a
/// filter. Typed projections include SharedData and legacy overflow paths.
pub(crate) fn visit_values(
    leaf: &Leaf,
    path: &[PathStep],
    kind: VariantTag,
    mut visit: impl FnMut(CellRef<'_>),
) -> Result<()> {
    let mut projection = leaf.typed_projection(Vec::new())?;
    let values = projection.variant(path, kind)?;
    for row in 0..leaf.zero.row_count {
        values.visit_row(row, |_, cell| visit(cell))?;
    }
    Ok(())
}

impl Table {
    /// Exact live row ordinals, applying the companion filter before reading
    /// column pages. An index for a different table, path or type is ignored.
    pub fn filter_int64_with_leaf_filters(
        &self,
        path: &[PathStep],
        low: i64,
        high: i64,
        filters: &TableLeafFilters,
    ) -> Result<Vec<(usize, Vec<u16>)>> {
        self.filter_leaves(
            path,
            VariantTag::Int64,
            filters,
            |i| filters.may_contain_int64_range(i, low, high),
            |leaf| leaf.filter_int64(path, Some(low), Some(high)),
        )
    }

    pub fn filter_str_with_leaf_filters(
        &self,
        path: &[PathStep],
        value: &str,
        filters: &TableLeafFilters,
    ) -> Result<Vec<(usize, Vec<u16>)>> {
        self.filter_leaves(
            path,
            VariantTag::Str,
            filters,
            |i| filters.may_contain_str(i, value),
            |leaf| leaf.filter_str_eq_selected(path, value, None),
        )
    }

    fn filter_leaves(
        &self,
        path: &[PathStep],
        kind: VariantTag,
        filters: &TableLeafFilters,
        mut probe: impl FnMut(usize) -> bool,
        mut scan: impl FnMut(&Leaf) -> Result<Vec<u16>>,
    ) -> Result<Vec<(usize, Vec<u16>)>> {
        let use_filters = filters.kind == kind
            && filters.path == path
            && filters.table.as_ptr() == std::sync::Arc::as_ptr(&self.bitmap);
        let mut matches = Vec::new();
        for (i, leaf) in self.leaves().iter().enumerate() {
            if !use_filters || probe(i) {
                let mut rows = scan(leaf)?;
                rows.retain(|&row| leaf.is_live(usize::from(row)));
                if !rows.is_empty() {
                    matches.push((i, rows));
                }
            }
        }
        Ok(matches)
    }
}
