use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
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
    pub tables: Vec<Arc<Table>>,
    pub mow_bitmaps: Option<Vec<Arc<TableBitmap>>>,
}

impl ComponentSnapshot {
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

#[derive(Debug, Clone, Copy, Default)]
pub struct SnapshotStoreStats {
    pub flushes: usize,
    pub compactions: usize,
    pub peak_disk_runs: usize,
    pub final_disk_runs: usize,
    pub peak_confiscated_bytes: usize,
    pub confiscated_after_bytes: usize,
}

struct Run {
    generation: usize,
    level: u8,
    table: Arc<Table>,
    bitmap: Option<Arc<TableBitmap>>,
}

impl Run {
    fn path(root: &Path, level: u8, generation: usize) -> PathBuf {
        root.join(format!("l{level}-{generation}.amax"))
    }
}

type SideLog = Vec<(Vec<u8>, u64)>;

struct StoreState {
    runs: Vec<Run>,
    base_bitmap: Option<Arc<TableBitmap>>,
    compacting: Option<SideLog>,
    compaction_epoch: usize,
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
                .map(|run| (run.generation, run.level, Arc::clone(&run.table)))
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

    fn compact(&self, trigger: usize) -> Result<bool> {
        let (inputs, mow, initial_mem) = {
            let mut state = self.state.lock().unwrap();
            let l1 = usize::from(state.runs.first().is_some_and(|run| run.level == 1));
            if state.runs.len() - l1 < trigger {
                return Ok(false);
            }
            let mow = state.base_bitmap.is_some();
            let count = if mow { state.runs.len() } else { l1 + trigger };
            let inputs = state.runs[..count]
                .iter()
                .map(|run| (run.generation, run.level, Arc::clone(&run.table)))
                .collect::<Vec<_>>();
            let initial_mem = if mow {
                state.compacting = Some(Vec::new());
                self.live.snapshot().mem.clone()
            } else {
                None
            };
            (inputs, mow, initial_mem)
        };
        let generation = inputs.last().unwrap().0;
        let path = Run::path(&self.root, 1, generation);
        let tables: Vec<_> = inputs.iter().map(|(_, _, table)| table.as_ref()).collect();
        compact_with_options(&tables, &path, self.options.clone())?;
        let table = Arc::new(Table::open(path, Some(Arc::clone(&self.cache)))?);
        let mut bitmap = mow.then(|| TableBitmap::new(&table));
        if let Some(bitmap) = &mut bitmap {
            if self.verify_base_on_compaction {
                // A recovered store may contain runs originally written in
                // MOR, including live rows outranked by the external base.
                suppress_base_winners(&self.base, &table, bitmap)?;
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
        {
            let mut state = self.state.lock().unwrap();
            if let Some(bitmap) = &mut bitmap {
                let tail = state.compacting.take().unwrap();
                invalidate_replacement(&table, bitmap, side_keys(&tail))?;
                state.compaction_epoch += 1;
            }
            state.runs.splice(
                ..inputs.len(),
                [Run {
                    generation,
                    level: 1,
                    table,
                    bitmap: bitmap.map(Arc::new),
                }],
            );
            state.stats.compactions += 1;
            let live = self.live.snapshot();
            self.publish(&state, live.generation, live.mem.clone());
        }
        if mow {
            self.checkpoint()?;
        }
        // Readers that pinned the old snapshot still own open file handles.
        for (generation, level, _) in inputs {
            let path = Run::path(&self.root, level, generation);
            fs::remove_file(&path)?;
            super::inverted::remove_sidecar(&path)?;
            super::leaf_filters::remove_sidecar(&path)?;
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

fn suppress_base_winners(base: &Table, table: &Table, bitmap: &mut TableBitmap) -> Result<()> {
    let Some((first, last)) = base.leaves().first().zip(base.leaves().last()) else {
        return Ok(());
    };
    for (index, leaf) in table.leaves().iter().enumerate() {
        if leaf.zero.min_key() > last.zero.max_key() || leaf.zero.max_key() < first.zero.min_key() {
            continue;
        }
        let rows = leaf.rows()?;
        let keys: Vec<_> = rows.iter().map(|row| row.key.as_slice()).collect();
        let mut rejects: Vec<_> = base
            .lookup_sorted_versions(&keys)?
            .into_iter()
            .filter_map(|(row, _, hit)| {
                ((rows[row].seq, !rows[row].live) < (hit.seq, !hit.live)).then_some(row)
            })
            .collect();
        rejects.sort_unstable();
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
        mut options: TableOptions,
        flush_at: usize,
        l0_compaction_trigger: Option<usize>,
        mode: SnapshotMode,
    ) -> Result<Self> {
        if flush_at == 0 || l0_compaction_trigger.is_some_and(|trigger| trigger < 2) {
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

        // Immutable run names serve as recovery checkpoints. An L1 contains
        // the entire flushed prefix ending at its generation. Any older
        // files left behind by a crash are redundant.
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
            let parsed = name.strip_suffix(".amax").and_then(|name| {
                let (level, generation) = name.split_once('-')?;
                let level = match level {
                    "l0" => 0,
                    "l1" => 1,
                    _ => return None,
                };
                Some((generation.parse::<usize>().ok()?, level))
            });
            if let Some((generation, level)) = parsed {
                if sidecar {
                    sidecars.push((generation, level, entry.path()));
                } else {
                    files.push((generation, level, entry.path()));
                }
            }
        }
        files.sort_unstable();
        let l1 = files.iter().rposition(|(_, level, _)| *level == 1);
        let retained = &files[l1.unwrap_or(0)..];
        for (generation, level, path) in sidecars {
            if retained
                .binary_search_by_key(&(generation, level), |&(generation, level, _)| {
                    (generation, level)
                })
                .is_err()
            {
                fs::remove_file(path)?;
            }
        }
        let mut runs = retained
            .iter()
            .map(|(generation, level, path)| {
                Ok(Run {
                    generation: *generation,
                    level: *level,
                    table: Arc::new(Table::open(path, Some(Arc::clone(&cache)))?),
                    bitmap: None,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let flushed = runs.last().map_or(0, |run| run.generation);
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
        for (_, _, path) in &files[..l1.unwrap_or(0)] {
            fs::remove_file(path)?;
        }
        let pending_count = pending.len();
        let mut mem = (!pending.is_empty()).then(|| MemComponent::from(pending.as_slice()));
        let mut base_bitmap = None;
        if mode == SnapshotMode::Mow {
            pending.clear();
            let layout: Vec<_> = std::iter::once((0, 0, base.as_ref()))
                .chain(
                    runs.iter()
                        .map(|run| (run.generation, run.level, run.table.as_ref())),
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
        });
        let (signal, worker) = if let Some(trigger) = l0_compaction_trigger {
            let (signal, receiver) = mpsc::sync_channel(1);
            let shared = Arc::clone(&shared);
            let worker = thread::Builder::new()
                .name("schemaless-compaction".into())
                .spawn(move || compact_background(&shared, trigger, receiver))?;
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
            .map(|run| Run::path(&self.shared.root, run.level, run.generation))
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
        let frame = encode_commit(&documents)?;
        let generation = self.generation.checked_add(1).ok_or(Error::Exhausted)?;
        if let Err(error) = write_frame(&mut self.wal, &frame)
            .and_then(|()| self.wal.sync_all().map_err(Into::into))
        {
            self.failed = true;
            return Err(error);
        }
        self.generation = generation;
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
        let path = Run::path(&self.shared.root, 0, generation);
        let mut writer = TableWriter::create_with_options(&path, self.shared.options.clone())?;
        writer.append(mem.documents())?;
        writer.finish()?;
        let table = Arc::new(Table::open(path, Some(Arc::clone(&self.shared.cache)))?);
        self.pending.clear();
        self.pending_count = 0;
        {
            let mut state = self.shared.state.lock().unwrap();
            let bitmap =
                (self.mode == SnapshotMode::Mow).then(|| Arc::new(TableBitmap::new(&table)));
            state.runs.push(Run {
                generation,
                level: 0,
                table,
                bitmap,
            });
            state.stats.flushes += 1;
            state.stats.peak_disk_runs = state.stats.peak_disk_runs.max(1 + state.runs.len());
            self.shared.publish(&state, generation, None);
        }
        if self.mode == SnapshotMode::Mow {
            self.shared.checkpoint()?;
        }
        if let Some(signal) = &self.signal {
            let _ = signal.try_send(());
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

fn compact_background(shared: &StoreShared, trigger: usize, receiver: Receiver<()>) -> Result<()> {
    while receiver.recv().is_ok() {
        while shared.compact(trigger)? {}
    }
    Ok(())
}

fn encode_commit(documents: &[Document]) -> Result<Vec<u8>> {
    let mut frame = Vec::new();
    for doc in documents {
        frame.extend_from_slice(&doc.seq.to_le_bytes());
        put_bytes(&mut frame, &doc.key);
        frame.push(u8::from(doc.value.is_some()));
        if let Some(value) = &doc.value {
            put_bytes(&mut frame, value.to_json()?.as_bytes());
        }
        if frame.len() > crate::format::MAX_RECORD {
            return Err(Error::RecordTooLarge(crate::format::MAX_RECORD));
        }
    }
    Ok(frame)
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
