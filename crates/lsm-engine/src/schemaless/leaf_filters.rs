//! Persistent and in-memory filters for immutable AMAX column values.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, RwLock};

use xxhash_rust::xxh3::xxh3_64;

use crate::bloom::{Bloom, FPR_EXPONENT, LINE_BYTES, MAX_BPK, slice_hash};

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
            && (0.0..=MAX_BPK).contains(&self.bits_per_key)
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
    bypass_empty: bool,
}

/// Filters for the physical ordinals of an immutable AMAX run.
pub struct TableFilterBundle {
    columns: Vec<FilterColumn>,
    bytes: usize,
    memory_bytes: usize,
    source: Option<std::sync::Weak<MutableBitmap>>,
}

impl TableFilterBundle {
    pub fn specs(&self) -> impl Iterator<Item = &LeafFilterSpec> {
        self.columns.iter().map(|column| &column.spec)
    }

    pub fn file_bytes(&self) -> usize {
        self.bytes
    }

    /// Heap bytes owned by filter payloads, excluding descriptors and counters.
    pub fn memory_bytes(&self) -> usize {
        self.memory_bytes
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
                    if len != 0 && effective_bits(&spec) == 0.0 {
                        return Err(corrupt("omitted leaf filter contains a payload"));
                    }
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
                bypass_empty: effective_bits(&spec) == 0.0,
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
        Ok(Self::new(columns, bytes.len()))
    }

    fn new(columns: Vec<FilterColumn>, bytes: usize) -> Self {
        let memory_bytes = columns
            .iter()
            .flat_map(|column| column.leaves.iter().flatten())
            .map(|filter| match filter {
                PersistentFilter::Bloom(filter) => {
                    filter.memory_bytes() - size_of::<BlockedBloom>()
                }
                PersistentFilter::Snarf(filter) => filter.memory_bytes() - size_of::<Snarf>(),
            })
            .sum();
        Self {
            columns,
            bytes,
            memory_bytes,
            source: None,
        }
    }

    pub(super) fn fits(&self, leaves: usize) -> bool {
        self.columns
            .iter()
            .all(|column| column.leaves.len() == leaves)
    }

    pub(super) fn matches_table(&self, table: &Table) -> bool {
        self.fits(table.leaves().len())
            && self
                .source
                .as_ref()
                .is_none_or(|source| source.as_ptr() == Arc::as_ptr(&table.bitmap))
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
                let column = &self.columns[column];
                column.leaves[leaf]
                    .as_ref()
                    .map_or(column.bypass_empty, probe)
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
                let mut keys = FilterKeys::default();
                if effective_bits(spec) > 0.0 {
                    for cell in values.into_iter().flatten() {
                        match cell {
                            Cell::Int64(value) => keys.push_int(spec.kind, *value),
                            Cell::Str(value) => keys.0.push(xxh3_64(value.as_bytes())),
                            _ => {}
                        }
                    }
                }
                keys.dedup();
                let filter = keys.build(spec, None);
                let mut bytes = vec![0; 4];
                match filter {
                    Some(PersistentFilter::Bloom(filter)) => filter.encode(&mut bytes),
                    Some(PersistentFilter::Snarf(filter)) => filter.encode(&mut bytes),
                    None => {}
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

fn effective_bits(spec: &LeafFilterSpec) -> f64 {
    match spec.kind {
        PersistentFilterKind::Snarf if spec.bits_per_key < 4.0 => 0.0,
        _ => spec.bits_per_key,
    }
}

#[derive(Default)]
struct FilterKeys(Vec<u64>);

impl FilterKeys {
    fn push_int(&mut self, kind: PersistentFilterKind, value: i64) {
        let key = ordered(value);
        self.0.push(match kind {
            PersistentFilterKind::BlockedBloom => xxh3_64(&key.to_be_bytes()),
            PersistentFilterKind::Snarf => key,
        });
    }

    fn read(leaf: &Leaf, spec: &LeafFilterSpec) -> Result<Self> {
        let mut keys = Self::default();
        visit_values(leaf, &spec.path, spec.value_type, |value| match value {
            CellRef::Int64(value) => keys.push_int(spec.kind, value),
            CellRef::Str(value) => keys.0.push(xxh3_64(value.as_bytes())),
            _ => {}
        })?;
        keys.dedup();
        Ok(keys)
    }

    fn dedup(&mut self) {
        self.0.sort_unstable();
        self.0.dedup();
    }

    fn build(
        &self,
        spec: &LeafFilterSpec,
        bloom_blocks: Option<usize>,
    ) -> Option<PersistentFilter> {
        let bits = effective_bits(spec);
        if bits == 0.0 && bloom_blocks.is_none() || self.0.is_empty() {
            return None;
        }
        match spec.kind {
            PersistentFilterKind::BlockedBloom => {
                let blocks = bloom_blocks.unwrap_or_else(|| Bloom::line_count(self.0.len(), bits));
                let density = blocks as f64 * (LINE_BYTES * 8) as f64 / self.0.len() as f64;
                (blocks != 0).then(|| {
                    PersistentFilter::Bloom(BlockedBloom::with_blocks(
                        self.0.iter().copied(),
                        blocks,
                        if bloom_blocks.is_some() {
                            density.min(MAX_BPK)
                        } else {
                            bits
                        },
                    ))
                })
            }
            PersistentFilterKind::Snarf => {
                Some(PersistentFilter::Snarf(Snarf::build(&self.0, bits)))
            }
        }
    }
}

/// Monkey's weighted budget with one filter probe per nonempty table.
pub fn monkey_flt_bits_for_stack(
    avg_bpk: f64,
    table_entries: &[usize],
    table_levels: &[u8],
) -> Vec<f64> {
    let probes: Vec<_> = table_entries
        .iter()
        .map(|&entries| usize::from(entries != 0))
        .collect();
    monkey_flt_bits_for_leaves(avg_bpk, table_entries, &probes, table_levels)
}

/// Allocate secondary-column Bloom bits per distinct key across physical tiers.
/// Cardinalities sum the distinct keys in each leaf, since separate leaf filters
/// store their own copies. The allocation is returned in table order.
pub fn monkey_flt_bits_for_leaves(
    avg_bpk: f64,
    table_distinct_keys: &[usize],
    table_leaves: &[usize],
    table_levels: &[u8],
) -> Vec<f64> {
    assert_eq!(table_distinct_keys.len(), table_leaves.len());
    assert_eq!(table_distinct_keys.len(), table_levels.len());
    let mut tiers = BTreeMap::<u8, (f64, f64)>::new();
    let mut total = 0.0;
    for ((&keys, &leaves), &level) in table_distinct_keys
        .iter()
        .zip(table_leaves)
        .zip(table_levels)
    {
        let (entries, probes) = tiers.entry(level).or_default();
        *entries += keys as f64;
        *probes += leaves as f64;
        total += keys as f64;
    }
    let (weights, probes): (Vec<_>, Vec<_>) = tiers
        .values()
        .map(|&(keys, probes)| {
            if keys == 0.0 {
                (0.0, 0.0)
            } else {
                (keys / total, probes)
            }
        })
        .unzip();
    let bits = crate::monkey_bits_per_level(avg_bpk, &weights, &probes, MAX_BPK);
    let allocation: BTreeMap<_, _> = tiers.into_keys().zip(bits).collect();
    table_distinct_keys
        .iter()
        .zip(table_levels)
        .map(|(&keys, level)| if keys == 0 { 0.0 } else { allocation[level] })
        .collect()
}

/// Read immutable physical values once and reuse them for alternative budgets.
/// The source identity prevents attaching a bundle to a different run.
pub struct LeafFilterInputs {
    source: std::sync::Weak<MutableBitmap>,
    specs: Vec<LeafFilterSpec>,
    columns: Vec<Vec<FilterKeys>>,
}

impl LeafFilterInputs {
    pub fn read(table: &Table, specs: &[LeafFilterSpec]) -> Result<Self> {
        let mut specs = specs.to_vec();
        FilterBuilder::new(&mut specs)?;
        let columns = specs
            .iter()
            .map(|spec| {
                table
                    .leaves()
                    .iter()
                    .map(|leaf| FilterKeys::read(leaf, spec))
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            source: Arc::downgrade(&table.bitmap),
            specs,
            columns,
        })
    }

    pub fn unique_values(
        &self,
        path: &[PathStep],
        kind: VariantTag,
    ) -> Option<impl Iterator<Item = usize> + '_> {
        let index = self
            .specs
            .binary_search_by(|spec| spec.key().cmp(&(path, kind)))
            .ok()?;
        Some(self.columns[index].iter().map(|keys| keys.0.len()))
    }

    pub fn build(
        &self,
        bits: &[f64],
        bloom_blocks: &[Option<Vec<usize>>],
    ) -> Result<TableFilterBundle> {
        if bits.len() != self.specs.len() || bloom_blocks.len() != self.specs.len() {
            return Err(Error::InvalidConfig(
                "incorrect leaf filter allocation shape",
            ));
        }
        let columns = self
            .specs
            .iter()
            .zip(&self.columns)
            .zip(bits.iter().zip(bloom_blocks))
            .map(|((spec, keys), (&bits, blocks))| {
                let spec = LeafFilterSpec {
                    bits_per_key: bits,
                    ..spec.clone()
                };
                if !spec.valid()
                    || blocks.as_ref().is_some_and(|blocks| {
                        spec.kind != PersistentFilterKind::BlockedBloom
                            || blocks.len() != keys.len()
                    })
                {
                    return Err(Error::InvalidConfig("invalid leaf filter allocation"));
                }
                let leaves = keys
                    .iter()
                    .enumerate()
                    .map(|(leaf, keys)| {
                        keys.build(&spec, blocks.as_ref().map(|blocks| blocks[leaf]))
                    })
                    .collect();
                Ok(FilterColumn {
                    spec,
                    leaves,
                    bypass_empty: true,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let mut bundle = TableFilterBundle::new(columns, 0);
        bundle.source = Some(self.source.clone());
        Ok(bundle)
    }

    pub fn specs(&self) -> &[LeafFilterSpec] {
        &self.specs
    }
}

pub fn build_filter_bundle_for_table(
    table: &Table,
    specs: &[LeafFilterSpec],
) -> Result<TableFilterBundle> {
    let inputs = LeafFilterInputs::read(table, specs)?;
    let bits: Vec<_> = inputs.specs.iter().map(|spec| spec.bits_per_key).collect();
    inputs.build(&bits, &vec![None; bits.len()])
}

const ELASTIC_SLICES: u8 = 8;

/// Independently salted cache-line slices. Only active slices own bitmaps.
pub struct SlicedLeafBloom {
    slices: RwLock<Vec<Bloom>>,
    active: AtomicU8,
    probes: AtomicU64,
    pruned: AtomicU64,
    entries: usize,
    lines: usize,
}

impl SlicedLeafBloom {
    fn new(entries: usize, slice_bpk: f64) -> Self {
        let lines = if entries == 0 {
            0
        } else {
            Bloom::line_count(entries, slice_bpk)
        };
        Self {
            slices: RwLock::new(Vec::new()),
            active: AtomicU8::new(0),
            probes: AtomicU64::new(0),
            pruned: AtomicU64::new(0),
            entries,
            lines,
        }
    }

    fn probe(&self, hash: u64) -> bool {
        self.probes.fetch_add(1, Relaxed);
        let passed = self.active_slices() == 0
            || self
                .slices
                .read()
                .unwrap()
                .iter()
                .enumerate()
                .all(|(index, slice)| slice.contains_hash(slice_hash(hash, index)));
        if !passed {
            self.pruned.fetch_add(1, Relaxed);
        }
        passed
    }

    pub fn active_slices(&self) -> u8 {
        self.active.load(Relaxed)
    }

    fn slice_bytes(&self) -> usize {
        self.lines * LINE_BYTES
    }

    fn slice_bits_per_key(&self) -> f64 {
        self.slice_bytes() as f64 * 8.0 / self.entries as f64
    }
}

struct ElasticColumn {
    spec: LeafFilterSpec,
    leaves: Vec<SlicedLeafBloom>,
}

/// A point-filter overlay for the physical leaves of one immutable table.
pub struct ElasticFilterBundle {
    source: std::sync::Weak<MutableBitmap>,
    columns: Vec<ElasticColumn>,
}

impl ElasticFilterBundle {
    pub fn build(table: &Table, specs: &[LeafFilterSpec], max_bits_per_key: f64) -> Result<Self> {
        if !(0.0..=MAX_BPK).contains(&max_bits_per_key)
            || specs
                .iter()
                .any(|spec| spec.kind != PersistentFilterKind::BlockedBloom)
        {
            return Err(Error::InvalidConfig("invalid elastic leaf filter options"));
        }
        let inputs = LeafFilterInputs::read(table, specs)?;
        let slice_bpk = max_bits_per_key / f64::from(ELASTIC_SLICES);
        let columns = inputs
            .specs
            .into_iter()
            .zip(inputs.columns)
            .map(|(spec, keys)| {
                let leaves = keys
                    .iter()
                    .map(|keys| SlicedLeafBloom::new(keys.0.len(), slice_bpk))
                    .collect();
                ElasticColumn { spec, leaves }
            })
            .collect();
        Ok(Self {
            source: inputs.source,
            columns,
        })
    }

    pub(super) fn matches_table(&self, table: &Table) -> bool {
        self.source.as_ptr() == Arc::as_ptr(&table.bitmap)
    }

    pub(super) fn probe(
        &self,
        leaf: usize,
        path: &[PathStep],
        kind: VariantTag,
        key: &[u8],
    ) -> Option<bool> {
        self.columns
            .binary_search_by(|column| column.spec.key().cmp(&(path, kind)))
            .ok()
            .map(|column| self.columns[column].leaves[leaf].probe(xxh3_64(key)))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LeafFilterProbeStats {
    pub probes: u64,
    pub pruned_leaves: u64,
    pub passed_leaves: u64,
}

#[derive(Default)]
pub struct ElasticLeafFilterController {
    tables: Vec<(usize, Arc<Table>)>,
}

#[derive(Clone, Copy, PartialEq)]
struct SliceCandidate {
    benefit: f64,
    fpr: f64,
    table: usize,
    column: usize,
    leaf: usize,
    count: u8,
}

impl Eq for SliceCandidate {}

impl Ord for SliceCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.benefit.total_cmp(&other.benefit).then_with(|| {
            (other.table, other.column, other.leaf, other.count).cmp(&(
                self.table,
                self.column,
                self.leaf,
                self.count,
            ))
        })
    }
}

impl PartialOrd for SliceCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl ElasticLeafFilterController {
    /// Reclaim cold slices before building new ones. The byte cap covers
    /// allocated Bloom cache lines, including line rounding, across all tables.
    pub fn rebalance(&mut self, tables: &[Arc<Table>], budget_bytes: usize) -> Result<()> {
        let mut heap = BinaryHeap::new();
        let mut allocation = BTreeMap::<(usize, usize, usize), u8>::new();
        for (table, run) in tables.iter().enumerate() {
            let Some(bundle) = run.elastic_filters() else {
                continue;
            };
            if tables[..table].iter().any(|other| {
                other
                    .elastic_filters()
                    .is_some_and(|other| std::ptr::eq(other, bundle))
            }) {
                return Err(Error::InvalidConfig("duplicate elastic table"));
            }
            for (column, filters) in bundle.columns.iter().enumerate() {
                for (leaf, filter) in filters.leaves.iter().enumerate() {
                    let bytes = filter.slice_bytes();
                    let heat = filter.probes.load(Relaxed);
                    if bytes != 0 && heat != 0 {
                        let fpr = (-filter.slice_bits_per_key() * FPR_EXPONENT).exp();
                        heap.push(SliceCandidate {
                            benefit: heat as f64 * (1.0 - fpr) / bytes as f64,
                            fpr,
                            table,
                            column,
                            leaf,
                            count: 1,
                        });
                    }
                }
            }
        }
        let mut remaining = budget_bytes;
        while let Some(mut candidate) = heap.pop() {
            let key = (candidate.table, candidate.column, candidate.leaf);
            let filter = &tables[key.0].elastic_filters().unwrap().columns[key.1].leaves[key.2];
            let bytes = filter.slice_bytes();
            if bytes > remaining {
                continue;
            }
            remaining -= bytes;
            allocation.insert(key, candidate.count);
            if candidate.count < ELASTIC_SLICES {
                candidate.count += 1;
                candidate.benefit *= candidate.fpr;
                heap.push(candidate);
            }
        }
        for (_, table) in &self.tables {
            let bundle = table.elastic_filters().unwrap();
            if !tables.iter().any(|table| {
                table
                    .elastic_filters()
                    .is_some_and(|other| std::ptr::eq(other, bundle))
            }) {
                for filter in bundle.columns.iter().flat_map(|column| &column.leaves) {
                    Self::shrink(filter, 0);
                }
            }
        }
        self.tables = tables
            .iter()
            .enumerate()
            .filter(|(_, table)| table.elastic_filters().is_some())
            .map(|(index, table)| (index, Arc::clone(table)))
            .collect();
        for (table, run) in tables.iter().enumerate() {
            let Some(bundle) = run.elastic_filters() else {
                continue;
            };
            for (column, filters) in bundle.columns.iter().enumerate() {
                for (leaf, filter) in filters.leaves.iter().enumerate() {
                    Self::shrink(
                        filter,
                        allocation.get(&(table, column, leaf)).copied().unwrap_or(0),
                    );
                }
            }
        }
        for ((table, column, leaf), target) in allocation {
            let run = &tables[table];
            let column = &run.elastic_filters().unwrap().columns[column];
            let filter = &column.leaves[leaf];
            if target <= filter.active_slices() {
                continue;
            }
            let keys = FilterKeys::read(&run.leaves()[leaf], &column.spec)?;
            let mut slices = filter.slices.write().unwrap();
            while slices.len() < usize::from(target) {
                let index = slices.len();
                let mut slice = Bloom::with_lines(filter.lines, filter.slice_bits_per_key());
                for &hash in &keys.0 {
                    slice.insert_hash(slice_hash(hash, index));
                }
                slices.push(slice);
            }
            filter.active.store(target, Relaxed);
        }
        Ok(())
    }

    fn shrink(filter: &SlicedLeafBloom, target: u8) {
        if filter.active_slices() > target {
            let mut slices = filter.slices.write().unwrap();
            slices.truncate(usize::from(target));
            filter.active.store(target, Relaxed);
        }
    }

    pub fn active_filter_memory_bytes(&self) -> usize {
        self.slice_stats()
            .into_iter()
            .map(|(_, _, _, bytes)| bytes)
            .sum()
    }

    /// In input order: table index, mean active slices per leaf, probes, and active bytes.
    pub fn slice_stats(&self) -> Vec<(usize, f64, u64, usize)> {
        self.tables
            .iter()
            .map(|&(index, ref table)| {
                let bundle = table.elastic_filters().unwrap();
                let (leaves, slices, probes, bytes) = bundle
                    .columns
                    .iter()
                    .flat_map(|column| &column.leaves)
                    .fold(
                        (0, 0, 0_u64, 0),
                        |(leaves, slices, probes, bytes), filter| {
                            let active = usize::from(filter.active_slices());
                            (
                                leaves + 1,
                                slices + active,
                                probes + filter.probes.load(Relaxed),
                                bytes + active * filter.slice_bytes(),
                            )
                        },
                    );
                (index, slices as f64 / leaves.max(1) as f64, probes, bytes)
            })
            .collect()
    }

    pub fn filter_probe_stats(&self) -> LeafFilterProbeStats {
        let mut stats = LeafFilterProbeStats::default();
        for filter in self
            .tables
            .iter()
            .filter_map(|(_, table)| table.elastic_filters())
            .flat_map(|bundle| &bundle.columns)
            .flat_map(|column| &column.leaves)
        {
            let pruned = filter.pruned.load(Relaxed);
            stats.pruned_leaves += pruned;
            stats.probes += filter.probes.load(Relaxed).max(pruned);
        }
        stats.passed_leaves = stats.probes - stats.pruned_leaves;
        stats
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

pub(super) fn ordered(value: i64) -> u64 {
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
