use std::fs::{self, File, OpenOptions, TryLockError};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use super::{
    ComponentStack, Document, JsonValue, LookupHit, MemComponent, Table, TableBitmap, TableOptions,
    TableWriter, compact_with_options,
};
use crate::error::corrupt;
use crate::format::{Decoder, Tail, put_bytes, replay, sync_dir, write_frame};
use crate::{BlockCache, Error, Result};

use super::mow::{load_checkpoint, save_checkpoint};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SnapshotMode {
    #[default]
    Mor,
    Mow,
}

/// Owned sources for a reconciled query, pinned independently of publication.
pub struct ComponentSnapshot {
    /// Caller-assigned version of this immutable view.
    pub generation: usize,
    pub mem: Option<Arc<MemComponent>>,
    /// Sources in stable physical order, from the base through the newest run.
    pub tables: Vec<Arc<Table>>,
    pub mow_bitmaps: Option<Vec<Arc<TableBitmap>>>,
}

impl ComponentSnapshot {
    /// Iterate in precedence order, ending with the immutable base.
    pub fn tables_newest_first(&self) -> impl Iterator<Item = &Arc<Table>> {
        self.tables.iter().rev()
    }

    pub fn with_stack<T>(&self, query: impl FnOnce(&ComponentStack<'_>) -> T) -> T {
        let tables: Vec<_> = self.tables.iter().map(Arc::as_ref).collect();
        let mem = self.mem.as_deref();
        let stack = match &self.mow_bitmaps {
            Some(bitmaps) => ComponentStack::new_mow(mem, &tables, bitmaps),
            None => ComponentStack::new(mem, &tables),
        };
        query(&stack)
    }
}

/// Atomic snapshot publication. Readers hold an Arc through execution. The
/// writer retains superseded snapshots while a reader is acquiring its Arc.
pub struct LiveComponentStack {
    current: AtomicPtr<ComponentSnapshot>,
    acquiring: AtomicUsize,
    retired: Mutex<Vec<Arc<ComponentSnapshot>>>,
}

impl LiveComponentStack {
    pub fn new(snapshot: Arc<ComponentSnapshot>) -> Self {
        Self {
            current: AtomicPtr::new(Arc::into_raw(snapshot).cast_mut()),
            acquiring: AtomicUsize::new(0),
            retired: Mutex::new(Vec::new()),
        }
    }

    pub fn snapshot(&self) -> Arc<ComponentSnapshot> {
        self.acquiring.fetch_add(1, SeqCst);
        let ptr = self.current.load(SeqCst);
        // SAFETY: The publisher keeps a strong reference for every replaced
        // pointer until there are no acquisitions in progress. In the SeqCst
        // order, a reader that can see an old pointer incremented acquiring
        // before the swap, and keeps it incremented until it owns its Arc.
        let snapshot = unsafe {
            Arc::increment_strong_count(ptr);
            Arc::from_raw(ptr)
        };
        self.acquiring.fetch_sub(1, SeqCst);
        snapshot
    }

    pub fn publish(&self, snapshot: Arc<ComponentSnapshot>) {
        let mut retired = self.retired.lock().unwrap();
        let old = self
            .current
            .swap(Arc::into_raw(snapshot).cast_mut(), SeqCst);
        // SAFETY: swap transfers ownership of the strong reference installed
        // by new or the previous publish.
        retired.push(unsafe { Arc::from_raw(old) });
        if self.acquiring.load(SeqCst) == 0 {
            retired.clear();
        }
    }
}

impl Drop for LiveComponentStack {
    fn drop(&mut self) {
        // SAFETY: Exclusive access precludes acquisitions and publication.
        // current still owns one reference created by Arc::into_raw.
        drop(unsafe { Arc::from_raw(*self.current.get_mut()) });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemalessCompactionPolicy {
    /// Merge L0 into one L1 run.
    Leveling { l0_trigger: usize },
    /// Tier upper levels and maintain one leveled run at the bottom.
    LazyLeveling {
        runs_per_level: usize,
        max_levels: u8,
    },
    /// Bound mutable runs using adjacent, rank-ordered merges.
    Binomial { max_components: usize },
}

impl Default for SchemalessCompactionPolicy {
    fn default() -> Self {
        Self::Leveling { l0_trigger: 4 }
    }
}

struct CompactionPlan {
    inputs: Range<usize>,
    level: u8,
    rank: u32,
}

impl SchemalessCompactionPolicy {
    fn valid(self) -> bool {
        match self {
            Self::Leveling { l0_trigger } => l0_trigger >= 2,
            Self::LazyLeveling {
                runs_per_level,
                max_levels,
            } => runs_per_level >= 2 && max_levels > 0,
            Self::Binomial { max_components } => max_components > 0,
        }
    }

    fn plan(self, runs: &[Run], mow: bool) -> Option<CompactionPlan> {
        let (inputs, level, rank) = match self {
            Self::Leveling { l0_trigger } => {
                let l1 = runs.partition_point(|run| run.id.level > 0);
                if runs.len() - l1 < l0_trigger {
                    return None;
                }
                (0..if mow { runs.len() } else { l1 + l0_trigger }, 1, 0)
            }
            Self::LazyLeveling {
                runs_per_level,
                max_levels,
            } => {
                // Drain deepest eligible groups first. The oldest runs in a
                // tier must move first to preserve chronological adjacency.
                let mut offset = 0;
                let mut plan = None;
                for group in runs.chunk_by(|a, b| a.id.level == b.id.level) {
                    let level = group[0].id.level;
                    if level >= max_levels && group.len() > 1 {
                        plan = Some((offset..offset + group.len(), max_levels, 0));
                        break;
                    }
                    if level < max_levels && group.len() >= runs_per_level {
                        let destination = level + 1;
                        let start = if destination == max_levels { 0 } else { offset };
                        plan = Some((start..offset + runs_per_level, destination, 0));
                        break;
                    }
                    offset += group.len();
                }
                plan?
            }
            Self::Binomial { max_components } => {
                if runs.len() <= max_components {
                    return None;
                }
                // Pick the lowest-rank adjacent pair, breaking ties by the
                // exact input bytes. Carry into preceding ranks no greater
                // than the result, as in the key-value Binomial merge stack.
                let (mut start, pair) =
                    runs.windows(2).enumerate().min_by_key(|(index, pair)| {
                        (
                            pair[0].id.rank.max(pair[1].id.rank),
                            pair[0].bytes.saturating_add(pair[1].bytes),
                            std::cmp::Reverse(*index),
                        )
                    })?;
                let end = start + 2;
                let mut rank = pair[0].id.rank.max(pair[1].id.rank).saturating_add(1);
                while start > 0 && runs[start - 1].id.rank <= rank {
                    start -= 1;
                    rank = rank.max(runs[start].id.rank.saturating_add(1));
                }
                (start..end, 1, rank)
            }
        };
        Some(CompactionPlan {
            inputs,
            level,
            rank,
        })
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SnapshotStoreStats {
    pub flushes: usize,
    pub compactions: usize,
    pub peak_disk_runs: usize,
    pub final_disk_runs: usize,
    pub peak_confiscated_bytes: usize,
    pub confiscated_after_bytes: usize,
    pub flushed_bytes: u64,
    pub compacted_bytes: u64,
    pub logical_commit_bytes: u64,
}

impl SnapshotStoreStats {
    pub fn write_amplification(&self) -> f64 {
        if self.logical_commit_bytes == 0 {
            return 0.0;
        }
        (self.flushed_bytes as f64 + self.compacted_bytes as f64) / self.logical_commit_bytes as f64
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct RunId {
    first: usize,
    last: usize,
    level: u8,
    rank: u32,
    legacy: bool,
}

impl RunId {
    fn parse(name: &str) -> Option<Self> {
        let mut fields = name.strip_suffix(".amax")?.split('-');
        let level = fields.next()?.strip_prefix('l')?.parse().ok()?;
        let generation = fields.next()?.parse().ok()?;
        if let Some(last) = fields.next() {
            let last = last.parse().ok()?;
            let rank = fields.next()?.parse().ok()?;
            return (generation > 0 && generation <= last && fields.next().is_none()).then_some(
                Self {
                    first: generation,
                    last,
                    level,
                    rank,
                    legacy: false,
                },
            );
        }
        if level > 1 {
            return None;
        }
        Some(Self {
            first: if level == 0 { generation } else { 1 },
            last: generation,
            level,
            rank: 0,
            legacy: true,
        })
    }

    fn path(self, root: &Path) -> PathBuf {
        let Self {
            first,
            last,
            level,
            rank,
            legacy,
        } = self;
        if legacy {
            root.join(format!("l{level}-{last}.amax"))
        } else {
            root.join(format!("l{level}-{first}-{last}-{rank}.amax"))
        }
    }
}

struct Run {
    id: RunId,
    bytes: u64,
    table: Arc<Table>,
    bitmap: Option<Arc<TableBitmap>>,
}

fn run_bytes(table: &Table) -> u64 {
    table.file_bytes()
        + table.inverted().map_or(0, |index| index.file_bytes())
        + table.filter_bytes() as u64
}

type SideLog = Vec<(Vec<u8>, u64)>;

struct StoreState {
    runs: Vec<Run>,
    base_bitmap: Option<Arc<TableBitmap>>,
    compacting: Option<SideLog>,
    compaction_epoch: usize,
    staged_flush: bool,
    background_error: Option<String>,
    stats: SnapshotStoreStats,
}

struct StoreShared {
    root: PathBuf,
    base: Arc<Table>,
    live: Arc<LiveComponentStack>,
    cache: Arc<BlockCache>,
    options: TableOptions,
    state: Mutex<StoreState>,
    checkpoint: Mutex<()>,
    verify_base_on_compaction: bool,
    policy: Option<SchemalessCompactionPolicy>,
    progress: Condvar,
}

impl StoreShared {
    fn publish(&self, state: &StoreState, generation: usize, mem: Option<Arc<MemComponent>>) {
        self.live
            .publish(Arc::new(view(&self.base, state, generation, mem)));
    }

    fn checkpoint(&self) -> Result<()> {
        // Both writers use a single checkpoint lane. Capture the latest layout
        // after entering it so an older flush cannot overwrite a compacted layout.
        let _checkpoint = self.checkpoint.lock().unwrap();
        let (runs, generation, bitmaps) = {
            let state = self.state.lock().unwrap();
            let Some(bitmaps) = state.bitmaps() else {
                return Ok(());
            };
            let runs: Vec<_> = state
                .runs
                .iter()
                .map(|run| (run.id.last, run.id.level, Arc::clone(&run.table)))
                .collect();
            let generation = runs.last().map_or(0, |run| run.0);
            (runs, generation, bitmaps)
        };
        let layout: Vec<_> = std::iter::once((0, 0, self.base.as_ref()))
            .chain(
                runs.iter()
                    .map(|(generation, level, table)| (*generation, *level, table.as_ref())),
            )
            .collect();
        // Any pending masks are also safe to checkpoint: their WAL frames
        // are already durable, and replaying the same invalidations is idempotent.
        save_checkpoint(&self.root, generation, &layout, &bitmaps)
    }

    fn compact(&self) -> Result<bool> {
        let (plan, inputs, newer, older, mow, initial_mem) = {
            let mut state = self.state.lock().unwrap();
            let mow = state.base_bitmap.is_some();
            let Some(plan) = self.policy.and_then(|policy| policy.plan(&state.runs, mow)) else {
                return Ok(false);
            };
            let inputs = state.runs[plan.inputs.clone()]
                .iter()
                .map(|run| (run.id, Arc::clone(&run.table)))
                .collect::<Vec<_>>();
            let external = |range: Range<usize>| {
                state.runs[range]
                    .iter()
                    .map(|run| Arc::clone(&run.table))
                    .collect::<Vec<_>>()
            };
            let newer = if mow {
                external(plan.inputs.end..state.runs.len())
            } else {
                Vec::new()
            };
            let older = if mow {
                external(0..plan.inputs.start)
            } else {
                Vec::new()
            };
            let initial_mem = if mow {
                state.compacting = Some(Vec::new());
                if state.staged_flush {
                    None
                } else {
                    self.live.snapshot().mem.clone()
                }
            } else {
                None
            };
            (plan, inputs, newer, older, mow, initial_mem)
        };
        let first = inputs.first().unwrap().0.first;
        let last = inputs.last().unwrap().0.last;
        let id = RunId {
            first,
            last,
            level: plan.level,
            rank: plan.rank,
            legacy: first == 1
                && inputs.iter().all(|(id, _)| id.legacy)
                && matches!(
                    self.policy,
                    Some(SchemalessCompactionPolicy::Leveling { .. })
                ),
        };
        let path = id.path(&self.root);
        let tables: Vec<_> = inputs.iter().map(|(_, table)| table.as_ref()).collect();
        compact_with_options(&tables, &path, self.options.clone())?;
        let table = Arc::new(Table::open(path, Some(Arc::clone(&self.cache)))?);
        let bytes = run_bytes(&table);
        let mut bitmap = mow.then(|| TableBitmap::new(&table));
        if let Some(bitmap) = &mut bitmap {
            for other in &newer {
                suppress_external_winners(other, &table, bitmap, true)?;
            }
            for other in &older {
                suppress_external_winners(other, &table, bitmap, false)?;
            }
            if self.verify_base_on_compaction {
                // Reopened layouts may include runs originally written in MOR.
                suppress_external_winners(&self.base, &table, bitmap, false)?;
            }
            let phase1 = std::mem::take(self.state.lock().unwrap().compacting.as_mut().unwrap());
            let keys = initial_mem
                .iter()
                .flat_map(|mem| {
                    mem.documents()
                        .iter()
                        .map(|doc| (doc.key.as_slice(), doc.seq))
                })
                .chain(side_keys(&phase1));
            invalidate_replacement(&table, bitmap, keys)?;
        }
        let staged_flush = {
            let mut state = self.state.lock().unwrap();
            if let Some(bitmap) = &mut bitmap {
                let tail = state.compacting.take().unwrap();
                invalidate_replacement(&table, bitmap, side_keys(&tail))?;
                state.compaction_epoch += 1;
            }
            state.runs.splice(
                plan.inputs,
                [Run {
                    id,
                    bytes,
                    table,
                    bitmap: bitmap.map(Arc::new),
                }],
            );
            state.stats.compactions += 1;
            state.stats.compacted_bytes += bytes;
            state.stats.peak_disk_runs = state.stats.peak_disk_runs.max(1 + state.runs.len());
            let live = self.live.snapshot();
            let staged = state.staged_flush;
            self.publish(
                &state,
                live.generation,
                if staged { None } else { live.mem.clone() },
            );
            staged
        };
        if mow {
            self.checkpoint()?;
        }
        // Pinned readers still own the old open file handles.
        for (id, _) in inputs {
            remove_run(&id.path(&self.root))?;
        }
        if staged_flush {
            self.state.lock().unwrap().staged_flush = false;
            self.progress.notify_all();
        }
        Ok(true)
    }

    fn publish_mow(&self, generation: usize, batch: MemComponent) -> Result<Arc<MemComponent>> {
        let previous = self.live.snapshot();
        let docs = batch.documents();
        let keys: Vec<_> = docs.iter().map(|doc| doc.key.as_slice()).collect();
        let versions: Vec<_> = docs
            .iter()
            .map(|doc| (doc.seq, doc.value.is_none()))
            .collect();
        let (mut epoch, mut tables) = {
            let state = self.state.lock().unwrap();
            (
                state.compaction_epoch,
                state
                    .runs
                    .iter()
                    .map(|run| Arc::clone(&run.table))
                    .collect::<Vec<_>>(),
            )
        };
        let base = probe(&self.base, &keys, &versions)?;
        let mut probes = Vec::<(Arc<Table>, Probe)>::new();
        loop {
            probes.retain(|(table, _)| tables.iter().any(|run| Arc::ptr_eq(run, table)));
            for table in &tables {
                if !probes.iter().any(|(old, _)| Arc::ptr_eq(old, table)) {
                    probes.push((Arc::clone(table), probe(table, &keys, &versions)?));
                }
            }
            let mut state = self.state.lock().unwrap();
            if state.compaction_epoch != epoch {
                epoch = state.compaction_epoch;
                tables = state
                    .runs
                    .iter()
                    .map(|run| Arc::clone(&run.table))
                    .collect();
                continue;
            }
            let mut dominated = vec![false; docs.len()];
            base.apply(
                &self.base,
                state.base_bitmap.as_mut().unwrap(),
                &mut dominated,
            );
            for run in &mut state.runs {
                let (_, hit) = probes
                    .iter()
                    .find(|(table, _)| Arc::ptr_eq(table, &run.table))
                    .unwrap();
                hit.apply(&run.table, run.bitmap.as_mut().unwrap(), &mut dominated);
            }
            if let Some(side_log) = &mut state.compacting {
                side_log.extend(docs.iter().map(|doc| (doc.key.clone(), doc.seq)));
            }
            let mem = Arc::new(MemComponent::merge_visible(
                previous.mem.as_deref(),
                batch,
                &dominated,
            ));
            self.publish(&state, generation, Some(Arc::clone(&mem)));
            return Ok(mem);
        }
    }
}

impl StoreState {
    fn bitmaps(&self) -> Option<Vec<Arc<TableBitmap>>> {
        self.base_bitmap.as_ref().map(|base| {
            std::iter::once(Arc::clone(base))
                .chain(
                    self.runs
                        .iter()
                        .map(|run| Arc::clone(run.bitmap.as_ref().unwrap())),
                )
                .collect()
        })
    }
}

fn view(
    base: &Arc<Table>,
    state: &StoreState,
    generation: usize,
    mem: Option<Arc<MemComponent>>,
) -> ComponentSnapshot {
    ComponentSnapshot {
        generation,
        mem,
        tables: std::iter::once(Arc::clone(base))
            .chain(state.runs.iter().map(|run| Arc::clone(&run.table)))
            .collect(),
        mow_bitmaps: state.bitmaps(),
    }
}

#[derive(Default)]
struct Probe {
    deletes: Vec<(usize, usize)>,
    dominated: Vec<usize>,
}

impl Probe {
    fn apply(&self, table: &Table, bitmap: &mut Arc<TableBitmap>, dominated: &mut [bool]) {
        for &index in &self.dominated {
            dominated[index] = true;
        }
        if !self.deletes.is_empty() {
            apply_deletes(table, Arc::make_mut(bitmap), &self.deletes);
        }
    }
}

fn probe(table: &Table, keys: &[&[u8]], versions: &[(u64, bool)]) -> Result<Probe> {
    let mut result = Probe::default();
    for (index, leaf, hit) in table.lookup_sorted_versions(keys)? {
        if versions[index] < (hit.seq, !hit.live) {
            result.dominated.push(index);
        } else if hit.live {
            result.deletes.push((leaf, hit.ordinal));
        }
    }
    Ok(result)
}

fn apply_deletes(table: &Table, bitmap: &mut TableBitmap, deletes: &[(usize, usize)]) {
    let mut ordinals = Vec::new();
    for group in deletes.chunk_by(|a, b| a.0 == b.0) {
        ordinals.extend(group.iter().map(|&(_, row)| row));
        bitmap.mark_leaf_ordinals(table, group[0].0, &ordinals);
        ordinals.clear();
    }
}

fn side_keys(log: &SideLog) -> impl Iterator<Item = (&[u8], u64)> {
    log.iter().map(|(key, seq)| (key.as_slice(), *seq))
}

fn invalidate_replacement<'a>(
    table: &Table,
    bitmap: &mut TableBitmap,
    keys: impl Iterator<Item = (&'a [u8], u64)>,
) -> Result<()> {
    let mut keys: Vec<_> = keys.collect();
    keys.sort_unstable_by(|a, b| a.0.cmp(b.0).then_with(|| b.1.cmp(&a.1)));
    keys.dedup_by_key(|entry| entry.0);
    let probes: Vec<_> = keys.iter().map(|&(key, _)| key).collect();
    let deletes: Vec<_> = table
        .lookup_sorted_keys_physical(&probes)?
        .into_iter()
        .filter_map(|(index, leaf, LookupHit { ordinal, seq, .. })| {
            (keys[index].1 >= seq).then_some((leaf, ordinal))
        })
        .collect();
    apply_deletes(table, bitmap, &deletes);
    Ok(())
}

fn suppress_external_winners(
    other: &Table,
    table: &Table,
    bitmap: &mut TableBitmap,
    newer: bool,
) -> Result<()> {
    let Some((first, last)) = other.leaves().first().zip(other.leaves().last()) else {
        return Ok(());
    };
    for (index, leaf) in table.leaves().iter().enumerate() {
        if leaf.zero.min_key() > last.zero.max_key() || leaf.zero.max_key() < first.zero.min_key() {
            continue;
        }
        let rows = leaf.rows()?;
        let keys: Vec<_> = rows.iter().map(|row| row.key.as_slice()).collect();
        let rejects: Vec<_> = other
            .lookup_sorted_versions(&keys)?
            .into_iter()
            .filter_map(|(row, _, hit)| {
                ((rows[row].seq, !rows[row].live, false) < (hit.seq, !hit.live, newer))
                    .then_some(row)
            })
            .collect();
        bitmap.mark_leaf_ordinals(table, index, &rejects);
    }
    Ok(())
}

fn rebuild_bitmaps(tables: &[&Table]) -> Result<Vec<Arc<TableBitmap>>> {
    let mut bitmaps: Vec<_> = tables
        .iter()
        .map(|table| Arc::new(TableBitmap::new(table)))
        .collect();
    for (index, &table) in tables.iter().enumerate().skip(1) {
        let (older, current) = bitmaps.split_at_mut(index);
        for (leaf_idx, leaf) in table.leaves().iter().enumerate() {
            let rows = leaf.rows()?;
            let keys: Vec<_> = rows.iter().map(|row| row.key.as_slice()).collect();
            let versions: Vec<_> = rows.iter().map(|row| (row.seq, !row.live)).collect();
            let mut dominated = vec![false; rows.len()];
            for (&older_table, bitmap) in tables.iter().zip(older.iter_mut()) {
                probe(older_table, &keys, &versions)?.apply(older_table, bitmap, &mut dominated);
            }
            // A store first written in MOR can contain physically live
            // versions dominated by an older component.
            let rejected: Vec<_> = dominated
                .into_iter()
                .enumerate()
                .filter_map(|(row, rejected)| rejected.then_some(row))
                .collect();
            if !rejected.is_empty() {
                Arc::make_mut(&mut current[0]).mark_leaf_ordinals(table, leaf_idx, &rejected);
            }
        }
    }
    Ok(bitmaps)
}

/// One durable writer and, optionally, one asynchronous compactor. The base
/// table is immutable and must be supplied again when opening an existing
/// store. Commit visibility is atomic after WAL fsync.
pub struct SnapshotStore {
    shared: Arc<StoreShared>,
    wal: File,
    generation: usize,
    pending: Vec<Document>,
    pending_count: usize,
    flushed: usize,
    mode: SnapshotMode,
    flush_at: usize,
    failed: bool,
    signal: Option<SyncSender<()>>,
    worker: Option<JoinHandle<Result<()>>>,
}

impl SnapshotStore {
    /// Open a store in an existing directory. The supplied base and cache
    /// should be the same ones used by its readers; reopen with the same base.
    pub fn open(
        root: impl AsRef<Path>,
        base: Arc<Table>,
        cache: Arc<BlockCache>,
        options: TableOptions,
        flush_at: usize,
        l0_compaction_trigger: Option<usize>,
    ) -> Result<Self> {
        Self::open_with_mode(
            root,
            base,
            cache,
            options,
            flush_at,
            l0_compaction_trigger,
            SnapshotMode::Mor,
        )
    }

    pub fn open_with_mode(
        root: impl AsRef<Path>,
        base: Arc<Table>,
        cache: Arc<BlockCache>,
        options: TableOptions,
        flush_at: usize,
        l0_compaction_trigger: Option<usize>,
        mode: SnapshotMode,
    ) -> Result<Self> {
        Self::open_with_policy(
            root,
            base,
            cache,
            options,
            flush_at,
            l0_compaction_trigger
                .map(|l0_trigger| SchemalessCompactionPolicy::Leveling { l0_trigger }),
            mode,
        )
    }

    /// Open with a selected background policy. None disables compaction.
    pub fn open_with_policy(
        root: impl AsRef<Path>,
        base: Arc<Table>,
        cache: Arc<BlockCache>,
        mut options: TableOptions,
        flush_at: usize,
        policy: impl Into<Option<SchemalessCompactionPolicy>>,
        mode: SnapshotMode,
    ) -> Result<Self> {
        let policy = policy.into();
        if flush_at == 0 || policy.is_some_and(|policy| !policy.valid()) {
            return Err(Error::InvalidConfig(
                "invalid schemaless flush or compaction threshold",
            ));
        }
        let root = root.as_ref();
        let mut wal = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("commits.wal"))?;
        match wal.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(Error::Locked(root.to_owned())),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        sync_dir(root)?;

        let mut files = Vec::new();
        let mut sidecars = Vec::new();
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.starts_with(".amax-")
                && [".tmp", ".tmp.inv", ".tmp.flt"]
                    .iter()
                    .any(|suffix| name.ends_with(suffix))
            {
                fs::remove_file(entry.path())?;
                continue;
            }
            let (name, sidecar) = name
                .strip_suffix(".inv")
                .or_else(|| name.strip_suffix(".flt"))
                .map_or((name, false), |name| (name, true));
            if let Some(id) = RunId::parse(name) {
                if sidecar {
                    sidecars.push((id, entry.path()));
                } else {
                    files.push(id);
                }
            }
        }
        // A completed output covers exactly its contiguous WAL interval.
        // If a crash leaves its inputs behind, the enclosing interval wins.
        files.sort_unstable_by_key(|id| {
            (
                id.first,
                std::cmp::Reverse(id.last),
                std::cmp::Reverse(id.level),
            )
        });
        let mut retained = Vec::<RunId>::new();
        let mut obsolete = Vec::new();
        for id in files {
            if let Some(previous) = retained.last()
                && id.first <= previous.last
            {
                if id.last > previous.last {
                    return Err(corrupt("overlapping schemaless run intervals"));
                }
                obsolete.push(id);
            } else {
                retained.push(id);
            }
        }
        for (id, path) in sidecars {
            if !retained.contains(&id) {
                fs::remove_file(path)?;
            }
        }
        let mut previous = 0;
        let mut runs = retained
            .into_iter()
            .map(|mut id| {
                if id.legacy {
                    id.first = previous + 1;
                }
                if id.first != previous + 1 {
                    return Err(corrupt("gap in schemaless run intervals"));
                }
                previous = id.last;
                let table = Arc::new(Table::open(id.path(root), Some(Arc::clone(&cache)))?);
                Ok(Run {
                    id,
                    bytes: run_bytes(&table),
                    table,
                    bitmap: None,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let flushed = runs.last().map_or(0, |run| run.id.last);
        let mut generation = 0;
        let mut pending = Vec::new();
        replay(&mut wal, Tail::Wal, |payload| {
            generation += 1;
            if generation > flushed {
                decode_commit(payload, &mut pending)?;
            }
            Ok(())
        })?;
        if generation < flushed {
            return Err(corrupt(
                "schemaless checkpoint exceeds durable WAL generation",
            ));
        }
        for id in obsolete {
            remove_run(&id.path(root))?;
        }
        let pending_count = pending.len();
        let mut mem = (!pending.is_empty()).then(|| MemComponent::from(pending.as_slice()));
        let mut base_bitmap = None;
        if mode == SnapshotMode::Mow {
            pending.clear();
            let layout: Vec<_> = std::iter::once((0, 0, base.as_ref()))
                .chain(
                    runs.iter()
                        .map(|run| (run.id.last, run.id.level, run.table.as_ref())),
                )
                .collect();
            let tables: Vec<_> = layout.iter().map(|entry| entry.2).collect();
            let mut bitmaps = match load_checkpoint(root, flushed, &layout) {
                Ok(bitmaps) => bitmaps,
                Err(_) => rebuild_bitmaps(&tables)?,
            };
            if let Some(batch) = mem.take() {
                let docs = batch.documents();
                let keys: Vec<_> = docs.iter().map(|doc| doc.key.as_slice()).collect();
                let versions: Vec<_> = docs
                    .iter()
                    .map(|doc| (doc.seq, doc.value.is_none()))
                    .collect();
                let mut dominated = vec![false; docs.len()];
                for (&table, bitmap) in tables.iter().zip(&mut bitmaps) {
                    probe(table, &keys, &versions)?.apply(table, bitmap, &mut dominated);
                }
                mem = Some(MemComponent::merge_visible(None, batch, &dominated));
            }
            let mut bitmaps = bitmaps.into_iter();
            base_bitmap = bitmaps.next();
            for (run, bitmap) in runs.iter_mut().zip(bitmaps) {
                run.bitmap = Some(bitmap);
            }
        }
        options.write_cache = Some(Arc::clone(&cache));
        let state = StoreState {
            stats: SnapshotStoreStats {
                peak_disk_runs: 1 + runs.len(),
                ..SnapshotStoreStats::default()
            },
            runs,
            base_bitmap,
            compacting: None,
            compaction_epoch: 0,
            staged_flush: false,
            background_error: None,
        };
        let verify_base_on_compaction = mode == SnapshotMode::Mow && !state.runs.is_empty();
        let live = Arc::new(LiveComponentStack::new(Arc::new(view(
            &base,
            &state,
            generation,
            mem.map(Arc::new),
        ))));
        let shared = Arc::new(StoreShared {
            root: root.to_owned(),
            base,
            live,
            cache,
            options,
            state: Mutex::new(state),
            checkpoint: Mutex::new(()),
            verify_base_on_compaction,
            policy,
            progress: Condvar::new(),
        });
        // A crash can leave the staged, durable flush alongside its inputs.
        if matches!(policy, Some(SchemalessCompactionPolicy::Binomial { .. })) {
            while shared.compact()? {}
        }
        let (signal, worker) = if policy.is_some() {
            let (signal, receiver) = mpsc::sync_channel(1);
            let shared = Arc::clone(&shared);
            let worker = thread::Builder::new()
                .name("schemaless-compaction".into())
                .spawn(move || compact_background(&shared, receiver))?;
            let _ = signal.try_send(());
            (Some(signal), Some(worker))
        } else {
            (None, None)
        };
        Ok(Self {
            shared,
            wal,
            generation,
            pending,
            pending_count,
            flushed,
            mode,
            flush_at,
            failed: false,
            signal,
            worker,
        })
    }

    pub fn live(&self) -> Arc<LiveComponentStack> {
        Arc::clone(&self.shared.live)
    }

    /// Visit the current on-disk snapshot and its ordered run paths while
    /// compaction publication and removal of these runs are excluded.
    /// The visitor must not call back into this store.
    pub fn with_settled_snapshot<T>(
        &self,
        visit: impl FnOnce(&ComponentSnapshot, &[PathBuf]) -> Result<T>,
    ) -> Result<T> {
        if self.failed || self.pending_count != 0 {
            return Err(Error::InvalidConfig(
                "schemaless snapshot has unsettled commits",
            ));
        }
        let state = self.shared.state.lock().unwrap();
        let paths: Vec<_> = state
            .runs
            .iter()
            .map(|run| run.id.path(&self.shared.root))
            .collect();
        visit(&self.shared.live.snapshot(), &paths)
    }

    pub fn commit(&mut self, documents: Vec<Document>) -> Result<usize> {
        if self.failed {
            return Err(Error::Background(
                "schemaless writer requires recovery".into(),
            ));
        }
        if documents.is_empty() {
            return Err(Error::InvalidConfig("empty schemaless commit"));
        }
        let (frame, logical_bytes) = encode_commit(&documents)?;
        let generation = self.generation.checked_add(1).ok_or(Error::Exhausted)?;
        if let Err(error) = write_frame(&mut self.wal, &frame)
            .and_then(|()| self.wal.sync_all().map_err(Into::into))
        {
            self.failed = true;
            return Err(error);
        }
        self.generation = generation;
        self.shared.state.lock().unwrap().stats.logical_commit_bytes += logical_bytes;
        self.pending_count += documents.len();
        let mem = if self.mode == SnapshotMode::Mow {
            match self
                .shared
                .publish_mow(generation, MemComponent::new(documents))
            {
                Ok(mem) => mem,
                Err(error) => {
                    self.failed = true;
                    return Err(Error::Background(format!(
                        "commit {generation} is durable; MOW publication failed: {error}"
                    )));
                }
            }
        } else {
            self.pending.extend(documents);
            let mem = Arc::new(MemComponent::from(self.pending.as_slice()));
            let state = self.shared.state.lock().unwrap();
            self.shared
                .publish(&state, generation, Some(Arc::clone(&mem)));
            mem
        };
        if self.pending_count >= self.flush_at
            && let Err(error) = self.flush(&mem)
        {
            // The commit is already durable and visible. Stop accepting new
            // writes until recovery instead of inviting a retry of this commit.
            self.failed = true;
            return Err(Error::Background(format!(
                "commit {generation} is durable; flush failed: {error}"
            )));
        }
        Ok(generation)
    }

    fn flush(&mut self, mem: &MemComponent) -> Result<()> {
        let generation = self.generation;
        let id = RunId {
            first: self.flushed + 1,
            last: generation,
            level: 0,
            rank: 0,
            legacy: matches!(
                self.shared.policy,
                None | Some(SchemalessCompactionPolicy::Leveling { .. })
            ),
        };
        let path = id.path(&self.shared.root);
        let mut writer = TableWriter::create_with_options(&path, self.shared.options.clone())?;
        writer.append(mem.documents())?;
        writer.finish()?;
        let table = Arc::new(Table::open(path, Some(Arc::clone(&self.shared.cache)))?);
        let bytes = run_bytes(&table);
        self.pending.clear();
        self.pending_count = 0;
        self.flushed = generation;
        let staged = {
            let mut state = self.shared.state.lock().unwrap();
            let bitmap =
                (self.mode == SnapshotMode::Mow).then(|| Arc::new(TableBitmap::new(&table)));
            state.runs.push(Run {
                id,
                bytes,
                table,
                bitmap,
            });
            state.stats.flushes += 1;
            state.stats.flushed_bytes += bytes;
            state.staged_flush = matches!(self.shared.policy,
                Some(SchemalessCompactionPolicy::Binomial { max_components }) if state.runs.len() > max_components);
            if !state.staged_flush {
                state.stats.peak_disk_runs = state.stats.peak_disk_runs.max(1 + state.runs.len());
                self.shared.publish(&state, generation, None);
            }
            state.staged_flush
        };
        if self.mode == SnapshotMode::Mow && !staged {
            self.shared.checkpoint()?;
        }
        if let Some(signal) = &self.signal {
            let _ = signal.try_send(());
        }
        if staged {
            // Keep the committed mem view visible while the worker folds the
            // staged run in. No reader sees more than the configured cap.
            let state = self
                .shared
                .progress
                .wait_while(self.shared.state.lock().unwrap(), |state| {
                    state.staged_flush && state.background_error.is_none()
                })
                .unwrap();
            if let Some(error) = &state.background_error {
                return Err(Error::Background(error.clone()));
            }
        }
        Ok(())
    }

    /// Drain eligible L0 runs and join the compactor before reporting cache
    /// usage. Further commits are disallowed after finishing.
    pub fn finish(mut self) -> Result<SnapshotStoreStats> {
        self.join_worker()?;
        let state = self.shared.state.lock().unwrap();
        Ok(SnapshotStoreStats {
            final_disk_runs: state.runs.len() + 1,
            peak_confiscated_bytes: self.shared.cache.peak_confiscated_bytes(),
            confiscated_after_bytes: self.shared.cache.confiscated_bytes(),
            ..state.stats
        })
    }

    fn join_worker(&mut self) -> Result<()> {
        self.signal.take();
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| Error::Background("schemaless compactor panicked".into()))??;
        }
        Ok(())
    }
}

impl Drop for SnapshotStore {
    fn drop(&mut self) {
        let _ = self.join_worker();
    }
}

fn remove_run(path: &Path) -> Result<()> {
    fs::remove_file(path)?;
    super::inverted::remove_sidecar(path)?;
    super::leaf_filters::remove_sidecar(path)?;
    Ok(())
}

fn compact_background(shared: &StoreShared, receiver: Receiver<()>) -> Result<()> {
    while receiver.recv().is_ok() {
        loop {
            match shared.compact() {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    shared.state.lock().unwrap().background_error = Some(error.to_string());
                    shared.progress.notify_all();
                    return Err(error);
                }
            }
        }
    }
    Ok(())
}

fn encode_commit(documents: &[Document]) -> Result<(Vec<u8>, u64)> {
    let mut frame = Vec::new();
    let mut logical_bytes = 0;
    for doc in documents {
        logical_bytes += doc.key.len() as u64;
        frame.extend_from_slice(&doc.seq.to_le_bytes());
        put_bytes(&mut frame, &doc.key);
        frame.push(u8::from(doc.value.is_some()));
        if let Some(value) = &doc.value {
            let json = value.to_json()?;
            logical_bytes += json.len() as u64;
            put_bytes(&mut frame, json.as_bytes());
        }
        if frame.len() > crate::format::MAX_RECORD {
            return Err(Error::RecordTooLarge(crate::format::MAX_RECORD));
        }
    }
    Ok((frame, logical_bytes))
}

fn decode_commit(frame: &[u8], documents: &mut Vec<Document>) -> Result<()> {
    let mut input = Decoder::new(frame);
    let mut remaining = input.remaining();
    while !remaining.is_empty() {
        let mut input = Decoder::new(remaining);
        let seq = input.u64()?;
        let key = input.bytes()?.to_vec();
        let value = match input.u8()? {
            0 => None,
            1 => Some(JsonValue::parse(
                std::str::from_utf8(input.bytes()?)
                    .map_err(|_| corrupt("invalid schemaless WAL UTF-8"))?,
            )?),
            _ => return Err(corrupt("invalid schemaless WAL record")),
        };
        documents.push(Document { key, seq, value });
        remaining = input.remaining();
    }
    Ok(())
}

#[cfg(test)]
mod stage13_tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::schemaless::{LeafFilterSpec, PathStep, PersistentFilterKind, VariantTag};

    fn doc(key: u8, seq: u64, live: bool) -> Document {
        Document {
            key: vec![key],
            seq,
            value: live.then(|| {
                JsonValue::parse(&format!(r#"{{"name":"row {seq}","seq":{seq}}}"#)).unwrap()
            }),
        }
    }

    fn options() -> TableOptions {
        TableOptions {
            max_leaf_rows: 8,
            inverted_paths: vec![vec![PathStep::field("name")]],
            leaf_filters: vec![LeafFilterSpec {
                path: vec![PathStep::field("name")],
                value_type: VariantTag::Str,
                kind: PersistentFilterKind::BlockedBloom,
                bits_per_key: 2.0,
            }],
            ..TableOptions::default()
        }
    }

    fn base(root: &Path, docs: &[Document]) -> Arc<Table> {
        let path = root.join("base.amax");
        let mut writer = TableWriter::create_with_options(&path, options()).unwrap();
        writer.append(docs).unwrap();
        writer.finish().unwrap();
        Arc::new(Table::open(path, None).unwrap())
    }

    fn assert_snapshot(snapshot: &ComponentSnapshot, expected: &BTreeMap<Vec<u8>, Document>) {
        let actual = snapshot.with_stack(|stack| stack.assemble_all()).unwrap();
        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(expected.values()) {
            assert_eq!(
                (&actual.key, actual.seq, &actual.value),
                (&expected.key, expected.seq, &expected.value)
            );
        }
        assert_eq!(
            snapshot.with_stack(|stack| stack.live_row_count()).unwrap(),
            expected.values().filter(|doc| doc.value.is_some()).count()
        );
    }

    #[test]
    fn older_tier_replacement_cannot_resurrect_a_newer_run_or_pending_winner() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let original = doc(9, 1, true);
        let base = base(root, std::slice::from_ref(&original));
        let cache = Arc::new(BlockCache::new(2 << 20, 2));
        let mut store = SnapshotStore::open_with_policy(
            root,
            Arc::clone(&base),
            Arc::clone(&cache),
            options(),
            2,
            None,
            SnapshotMode::Mow,
        )
        .unwrap();
        let mut model = BTreeMap::from([(original.key.clone(), original)]);
        for (generation, row) in [
            doc(9, 2, true),
            doc(9, 3, true),
            doc(9, 4, true),
            doc(9, 4, true),
        ]
        .into_iter()
        .enumerate()
        {
            let other = doc(generation as u8, 10, true);
            for doc in [&row, &other] {
                model.insert(doc.key.clone(), doc.clone());
            }
            store.commit(vec![row, other]).unwrap();
        }
        Arc::get_mut(&mut store.shared).unwrap().policy =
            Some(SchemalessCompactionPolicy::LazyLeveling {
                runs_per_level: 2,
                max_levels: 2,
            });
        assert!(store.shared.compact().unwrap());
        assert!(store.shared.compact().unwrap());
        let newer = [doc(9, 4, true), doc(20, 9, true)];
        for row in &newer {
            model.insert(row.key.clone(), row.clone());
        }
        store.commit(newer.into()).unwrap();
        let tombstone = doc(1, 11, false);
        model.insert(tombstone.key.clone(), tombstone.clone());
        store.commit(vec![tombstone]).unwrap();
        assert!(store.shared.compact().unwrap());
        let levels: Vec<_> = store
            .shared
            .state
            .lock()
            .unwrap()
            .runs
            .iter()
            .map(|run| run.id.level)
            .collect();
        assert_eq!(levels, [2, 0]);
        // Restore a superseded input's on-disk interval to simulate a crash
        // after a successful replacement but before input-file cleanup.
        let shadow = RunId {
            first: 1,
            last: 1,
            level: 0,
            rank: 0,
            legacy: false,
        }
        .path(root);
        let mut writer = TableWriter::create_with_options(shadow, options()).unwrap();
        writer.append(&[doc(9, 2, true)]).unwrap();
        writer.finish().unwrap();
        assert_snapshot(&store.live().snapshot(), &model);
        store.finish().unwrap();
        fs::remove_file(root.join("mow-5.bmap")).unwrap();
        let reopened = SnapshotStore::open_with_policy(
            root,
            base,
            cache,
            options(),
            2,
            None,
            SnapshotMode::Mow,
        )
        .unwrap();
        assert_snapshot(&reopened.live().snapshot(), &model);
    }

    #[test]
    fn tiered_and_binomial_mow_concurrent_readers_writers_and_reopen() {
        for policy in [
            SchemalessCompactionPolicy::LazyLeveling {
                runs_per_level: 2,
                max_levels: 3,
            },
            SchemalessCompactionPolicy::Binomial { max_components: 4 },
            SchemalessCompactionPolicy::Binomial { max_components: 1 },
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path();
            let initial: Vec<_> = (0..48).map(|key| doc(key, 1, true)).collect();
            let base = base(root, &initial);
            let cache = Arc::new(BlockCache::new(4 << 20, 4));
            let store = SnapshotStore::open_with_policy(
                root,
                Arc::clone(&base),
                Arc::clone(&cache),
                options(),
                7,
                Some(policy),
                SnapshotMode::Mow,
            )
            .unwrap();
            let live = store.live();
            let initial_model: BTreeMap<_, _> = initial
                .into_iter()
                .map(|doc| (doc.key.clone(), doc))
                .collect();
            let models = Mutex::new(vec![initial_model]);
            let writer = Mutex::new(store);
            let done = AtomicBool::new(false);
            thread::scope(|scope| {
                let readers: Vec<_> = (0..3)
                    .map(|_| {
                        scope.spawn(|| {
                            let mut previous = 0;
                            loop {
                                let snapshot = live.snapshot();
                                assert!(snapshot.generation >= previous);
                                if let SchemalessCompactionPolicy::Binomial { max_components } =
                                    policy
                                {
                                    assert!(snapshot.tables.len() <= max_components + 1);
                                }
                                let expected = models.lock().unwrap()[snapshot.generation].clone();
                                assert_snapshot(&snapshot, &expected);
                                previous = snapshot.generation;
                                if done.load(Ordering::Acquire) {
                                    break;
                                }
                                thread::yield_now();
                            }
                        })
                    })
                    .collect();
                let writers: Vec<_> = (0..2)
                    .map(|offset| {
                        let (writer, models) = (&writer, &models);
                        scope.spawn(move || {
                            for round in 0..36 {
                                let mut writer = writer.lock().unwrap();
                                let mut history = models.lock().unwrap();
                                let generation = history.len();
                                let mut expected = history.last().unwrap().clone();
                                let mut batch = Vec::new();
                                for i in 0..6 {
                                    let key = (round * 7 + offset * 11 + i * 3) % 61;
                                    // Deliberately include out-of-order and equal sequences.
                                    let seq = if i % 3 == 0 {
                                        18
                                    } else {
                                        (generation * 8 + i) as u64
                                    };
                                    let row = doc(key as u8, seq, (round + i + offset) % 5 != 0);
                                    if expected.get(&row.key).is_none_or(|prior| {
                                        (row.seq, row.value.is_none())
                                            >= (prior.seq, prior.value.is_none())
                                    }) {
                                        expected.insert(row.key.clone(), row.clone());
                                    }
                                    batch.push(row);
                                }
                                history.push(expected);
                                drop(history);
                                assert_eq!(writer.commit(batch).unwrap(), generation);
                            }
                        })
                    })
                    .collect();
                let results: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
                done.store(true, Ordering::Release);
                for result in results {
                    result.unwrap();
                }
                for reader in readers {
                    reader.join().unwrap();
                }
            });
            let expected = models.into_inner().unwrap().pop().unwrap();
            let stats = writer.into_inner().unwrap().finish().unwrap();
            assert!(stats.compactions > 0 && stats.flushed_bytes > 0 && stats.compacted_bytes > 0);
            assert!(stats.write_amplification().is_finite() && stats.write_amplification() > 0.0);
            assert_eq!(stats.confiscated_after_bytes, 0);
            if let SchemalessCompactionPolicy::LazyLeveling { .. } = policy {
                assert!(fs::read_dir(root).unwrap().any(|entry| {
                    entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with("l3-")
                }));
            }
            let before = live.snapshot();
            assert_snapshot(&before, &expected);
            let reopened = SnapshotStore::open_with_policy(
                root,
                base,
                cache,
                options(),
                7,
                Some(policy),
                SnapshotMode::Mow,
            )
            .unwrap();
            let after = reopened.live().snapshot();
            assert_snapshot(&after, &expected);
            assert_eq!(before.generation, after.generation);
            assert_eq!(before.tables.len(), after.tables.len());
            assert_eq!(
                before
                    .tables
                    .iter()
                    .map(|table| table.file_bytes())
                    .collect::<Vec<_>>(),
                after
                    .tables
                    .iter()
                    .map(|table| table.file_bytes())
                    .collect::<Vec<_>>()
            );
        }
    }
}
