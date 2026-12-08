mod columnar_scan;
pub use columnar_scan::ColumnarScan;

use std::cell::Cell;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::bitmap::{Location, Mutation};
use crate::cache::{BlockCache, CacheTree};
use crate::columnar::{LookupProjection, ProjectedValue};
use crate::compaction::{self, Merge, Plan, Version};
use crate::error::corrupt;
use crate::filter::{FilterScanMode, ScanStats, Zone};
use crate::flow_control::{Pacer, hard_stop};
use crate::format::{MAX_RECORD, sync_dir};
use crate::io::Bandwidth;
use crate::manifest::{DataFiles, Manifest, VersionEdit, Watermark};
use crate::memory_pool::{FlushReason, TreeMemoryStats};
use crate::memtable::{Entry, MemTable};
use crate::metrics::{Counters, Stalls};
use crate::sstable::{Builder, Table};
use crate::wal::{self, Wal};
use crate::{
    BitmapConcurrencyMode, BitmapStats, EngineConfig, Error, LookupStats, MetricsSnapshot, Result,
};
use crate::{ColumnarScanStats, ProjectedLookup};

pub type KeyValue = (Vec<u8>, Vec<u8>);
pub type VersionedRow = (Vec<u8>, u64, Vec<u8>);
pub type LookupResult = (Vec<Option<Vec<u8>>>, LookupStats);
/// A write in an atomic group. Sequence hints have the same contract as
/// `DB::write_versioned`. Earlier writes to the same key in this group win
/// over a supplied hint.
pub struct BatchWrite<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
    pub filter_key: Option<i64>,
    pub old_filter_key: Option<i64>,
    pub previous: Option<Option<u64>>,
}

pub type CompactionFilter = dyn Fn(&[(Vec<u8>, Vec<u8>)]) -> Result<Vec<bool>> + Send + Sync;

const MAX_KEY: usize = 64 << 10;

struct Frozen {
    wal_id: u64,
    wal_bytes: usize,
    reason: FlushReason,
    table: MemTable,
}

struct State {
    active: MemTable,
    wal: Wal,
    immutable: VecDeque<Arc<Frozen>>,
    manifest: Manifest,
    watermark: Watermark,
    last_seq: u64,
    version: Arc<Version>,
    compactions: Vec<Arc<Plan>>,
    round_robin: Vec<Option<Vec<u8>>>,
    pacer: Pacer,
    stalls: Stalls,
    failure: Option<String>,
    closing: bool,
    locations: HashMap<u64, Location>,
    pending: BTreeSet<u64>,
    bitmap_stats: BitmapStats,
    pool_stats: TreeMemoryStats,
}

impl State {
    fn writable(&self) -> Result<()> {
        if let Some(error) = &self.failure {
            return Err(Error::Background(error.clone()));
        }
        if self.closing {
            return Err(Error::Closed);
        }
        Ok(())
    }

    fn depth(&self) -> usize {
        self.version.levels[0].len()
    }
}

pub(crate) struct Inner {
    dir: PathBuf,
    config: EngineConfig,
    _lock: fs::File,
    state: Mutex<State>,
    changed: Condvar,
    cache: Arc<BlockCache>,
    cache_tree: Arc<CacheTree>,
    bandwidth: Option<Bandwidth>,
    next_file: AtomicU64,
    compaction_filter: Option<Arc<CompactionFilter>>,
    counters: Counters,
}

impl Inner {
    fn fail(&self, state: &mut State, error: &Error) {
        if state.failure.is_none() {
            state.failure = Some(error.to_string());
        }
        state.stalls.end();
        self.changed.notify_all();
    }

    fn changed(&self, state: &mut State) {
        let l0 = state.depth() >= self.config.compaction.l0_stop_writes_trigger;
        state.stalls.update(
            hard_stop(&self.config, state.depth(), state.immutable.len()),
            l0,
        );
        self.changed.notify_all();
    }

    fn freeze(&self, state: &mut State, reason: FlushReason) -> Result<()> {
        state.wal.sync()?;
        let id = state.wal.id.checked_add(1).ok_or(Error::Exhausted)?;
        let wal = Wal::create(&self.dir, id)?;
        state.immutable.push_back(Arc::new(Frozen {
            wal_id: state.wal.id,
            wal_bytes: state.wal.bytes,
            reason,
            table: std::mem::take(&mut state.active),
        }));
        state.wal = wal;
        self.publish_pool(state, 0);
        self.changed.notify_all();
        Ok(())
    }

    fn pool_stats(&self, state: &State) -> TreeMemoryStats {
        let mut stats = state.pool_stats.clone();
        stats.active_mem_bytes = state.active.bytes;
        stats.imm_mem_bytes = state
            .immutable
            .iter()
            .map(|frozen| frozen.table.bytes)
            .sum();
        stats.min_unflushed_lsn = state
            .immutable
            .front()
            .map(|frozen| frozen.table.min_seq)
            .or_else(|| (state.active.min_seq != 0).then_some(state.active.min_seq));
        stats.unflushed_log_bytes = state.wal.bytes
            + state
                .immutable
                .iter()
                .map(|frozen| frozen.wal_bytes)
                .sum::<usize>();
        let first_level = state.version.first_level();
        stats.last_level_bytes = state.version.last_level_bytes();
        stats.l1_target_bytes = state
            .version
            .level_limit(first_level, &self.config.compaction);
        stats.disk_levels = state.version.levels.len() - first_level;
        stats
    }

    fn publish_pool(&self, state: &State, written: usize) {
        if let Some(pool) = &self.config.write_pool {
            pool.publish(self.pool_stats(state), written);
        }
    }

    fn adjust_targets(&self, state: &mut State) {
        if let Some(pool) = &self.config.write_pool {
            let effective = pool.effective_write_memory(state.pool_stats.tree_id);
            Arc::make_mut(&mut state.version).adjust_targets(effective, &self.config.compaction);
        }
    }

    pub(crate) fn refresh_pool_targets(&self) {
        let mut state = self.state.lock();
        if !state.closing {
            self.adjust_targets(&mut state);
            self.publish_pool(&state, 0);
            self.changed.notify_all();
        }
    }

    pub(crate) fn flush_for_pool(&self, reason: FlushReason, oldest: Option<u64>) -> Result<()> {
        let mut state = self.state.lock();
        state.writable()?;
        let current = state
            .immutable
            .front()
            .map(|frozen| frozen.table.min_seq)
            .or_else(|| (state.active.min_seq != 0).then_some(state.active.min_seq));
        if current != oldest {
            // The selected generation was flushed after the pool snapshot.
            return Ok(());
        }
        let id = if let Some(frozen) = state.immutable.front() {
            frozen.wal_id
        } else if state.active.len() > 0 {
            self.adjust_targets(&mut state);
            if let Err(error) = self.freeze(&mut state, reason) {
                self.fail(&mut state, &error);
                return Err(error);
            }
            state.wal.id - 1
        } else {
            return Ok(());
        };
        while state.watermark.flushed_wal < id {
            state.writable()?;
            self.changed.wait(&mut state);
        }
        Ok(())
    }

    fn builder(&self) -> Result<Builder<'_>> {
        let mut id = self.next_file.load(Relaxed);
        loop {
            let next = id.checked_add(1).ok_or(Error::Exhausted)?;
            match self
                .next_file
                .compare_exchange_weak(id, next, Relaxed, Relaxed)
            {
                Ok(_) => return Builder::new(&self.dir, id, &self.config, self.bandwidth.as_ref()),
                Err(current) => id = current,
            }
        }
    }

    fn flush_table(&self, frozen: &Frozen) -> Result<()> {
        let started = Instant::now();
        let mut builder = self.builder()?;
        builder.zone(frozen.table.zone);
        for entry in frozen.table.latest() {
            builder.push(entry)?;
        }
        let meta = builder.finish()?;
        let table = Arc::new(Table::open_with_schema(
            &self.dir,
            &meta,
            self.config.columnar_schema.as_ref(),
            Arc::clone(&self.cache_tree),
        )?);
        sync_dir(&self.dir)?;

        let mut state = self.state.lock();
        if let Some(error) = &state.failure {
            return Err(Error::Background(error.clone()));
        }
        let watermark = Watermark {
            next_file_id: self.next_file.load(Relaxed),
            flushed_wal: frozen.wal_id,
            flushed_seq: frozen.table.max_seq,
        };
        let mut levels = state.version.levels.clone();
        if self.config.bitmap_concurrency.is_some() {
            table.enable_bitmap()?;
            for (pos, entry) in frozen.table.latest().enumerate() {
                if entry.value.is_some() {
                    if state.pending.remove(&entry.seq) {
                        state.locations.insert(
                            entry.seq,
                            Location {
                                table: meta.id,
                                pos: pos as u32,
                            },
                        );
                    } else {
                        table.bitmap.get().unwrap().mark(pos as u32);
                    }
                }
            }
            table.save_bitmap()?;
            sync_dir(&self.dir)?;
        }
        levels[0].push(table);
        let bytes = meta.size + meta.inv_size;
        self.commit(
            &mut state,
            &VersionEdit {
                added: vec![(0, meta)],
                removed: vec![],
                watermark,
            },
        )?;
        state.version = Arc::new(state.version.replace_levels(levels));
        state.watermark = watermark;
        state.immutable.pop_front();
        // This WAL is obsolete even if unlink fails. Its durable watermark
        // makes recovery safe and enables another cleanup attempt at open.
        let _ = fs::remove_file(wal::path(&self.dir, frozen.wal_id));
        self.counters.flushed_bytes.fetch_add(bytes, Relaxed);
        self.counters.flushes.fetch_add(1, Relaxed);
        if self.config.write_pool.is_some() {
            state.pool_stats.flush_write_bytes += bytes;
            match frozen.reason {
                FlushReason::Explicit => {}
                FlushReason::Memory => {
                    state.pool_stats.flush_mem_bytes += bytes;
                    state.pool_stats.flush_mem_count += 1;
                }
                FlushReason::Log => {
                    state.pool_stats.flush_log_bytes += bytes;
                    state.pool_stats.flush_log_count += 1;
                }
            }
            self.publish_pool(&state, 0);
        }
        self.observe_output(&mut state, bytes, started);
        self.changed(&mut state);
        Ok(())
    }

    fn compact(&self, plan: &Arc<Plan>) -> Result<()> {
        let started = Instant::now();
        let bitmap = self.config.bitmap_concurrency.is_some();
        let cache = self.config.shared_cache.as_deref();
        let mut sources: Vec<Box<dyn Iterator<Item = Result<Entry>>>> = plan
            .source
            .iter()
            .map(|table| {
                Box::new(table.compaction_cursor(cache)) as Box<dyn Iterator<Item = Result<Entry>>>
            })
            .collect();
        // Destination files are non-overlapping and in key order. One stream
        // can traverse them without decoding the first block of each upfront.
        sources.push(Box::new(
            plan.target
                .iter()
                .flat_map(|table| table.compaction_cursor(cache)),
        ));
        let mut merge = Merge::new(sources)?;
        let mut builder: Option<Builder<'_>> = None;
        let mut size = 0usize;
        let mut outputs = Vec::new();
        let mut zone = Zone::Empty;
        let mut input_zone = Zone::Empty;
        for (_, table) in plan.inputs() {
            input_zone.union(table.meta.zone());
        }
        let mut output_entries = Vec::new();
        let mut pos = 0u32;
        loop {
            let mut batch = Vec::with_capacity(256);
            while batch.len() < 256 {
                let Some(entry) = merge.next()? else { break };
                batch.push(entry);
            }
            if batch.is_empty() {
                break;
            }
            if let Some(filter) = &self.compaction_filter {
                let candidates: Vec<_> = batch
                    .iter()
                    .filter_map(|entry| {
                        entry
                            .value
                            .as_ref()
                            .map(|value| (entry.key.clone(), value.clone()))
                    })
                    .collect();
                let keep = filter(&candidates)?;
                if keep.len() != candidates.len() {
                    return Err(corrupt(
                        "compaction filter returned the wrong number of decisions",
                    ));
                }
                for (entry, keep) in batch
                    .iter_mut()
                    .filter(|entry| entry.value.is_some())
                    .zip(keep)
                {
                    if !keep {
                        entry.value = None;
                    }
                }
            }
            for entry in batch {
                let estimate = entry.encoded_size() + 8;
                if size > 0
                    && size.saturating_add(estimate) > self.config.compaction.target_sstable_size
                {
                    let mut full = builder.take().unwrap();
                    full.zone(if bitmap { zone } else { input_zone });
                    outputs.push(full.finish()?);
                    size = 0;
                    pos = 0;
                    zone = Zone::Empty;
                }
                if builder.is_none() {
                    builder = Some(self.builder()?);
                }
                if bitmap && entry.value.is_some() {
                    output_entries.push((entry.key.clone(), entry.seq, outputs.len(), pos));
                    if let Some(filter) = entry.filter {
                        zone.add(filter);
                    } else {
                        zone = Zone::Unknown;
                    }
                }
                builder.as_mut().unwrap().push(&entry)?;
                size += estimate;
                pos += 1;
            }
        }
        if let Some(mut builder) = builder {
            builder.zone(if bitmap { zone } else { input_zone });
            outputs.push(builder.finish()?);
        }
        let tables = outputs
            .iter()
            .map(|meta| {
                Table::open_with_schema(
                    &self.dir,
                    meta,
                    self.config.columnar_schema.as_ref(),
                    Arc::clone(&self.cache_tree),
                )
                .map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        sync_dir(&self.dir)?;

        let mut state = self.state.lock();
        if let Some(error) = &state.failure {
            return Err(Error::Background(error.clone()));
        }
        let removed = plan
            .inputs()
            .map(|(level, table)| (level, table.meta.id))
            .collect::<Vec<_>>();
        let ids: HashSet<_> = removed.iter().map(|&(_, id)| id).collect();
        if bitmap {
            state.wal.sync()?;
            for table in &tables {
                table.enable_bitmap()?;
            }
            for mutation in plan.side.lock().drain(..) {
                if let Ok(index) =
                    output_entries.binary_search_by(|(key, ..)| key.cmp(&mutation.key))
                {
                    let (_, entry_seq, slot, pos) = output_entries[index];
                    if mutation.invalidates(entry_seq)
                        && tables[slot].bitmap.get().unwrap().mark(pos)
                    {
                        state.bitmap_stats.side_transfers += 1;
                    }
                }
            }
            for (_, seq, slot, pos) in output_entries {
                let table = &tables[slot];
                if !table.bitmap.get().unwrap().contains(pos) {
                    state.locations.insert(
                        seq,
                        Location {
                            table: table.meta.id,
                            pos,
                        },
                    );
                }
            }
            for table in &tables {
                table.save_bitmap()?;
            }
            sync_dir(&self.dir)?;
        }
        let mut levels = state.version.levels.clone();
        let target = plan.destination;
        levels[plan.level].retain(|table| !ids.contains(&table.meta.id));
        levels[target].retain(|table| !ids.contains(&table.meta.id));
        levels[target].extend(tables);
        sort_level(&mut levels[target])?;

        let watermark = Watermark {
            next_file_id: self.next_file.load(Relaxed),
            ..state.watermark
        };
        let bytes: u64 = outputs.iter().map(|meta| meta.size + meta.inv_size).sum();
        let pages: u64 = outputs
            .iter()
            .map(|meta| meta.size.div_ceil(self.config.data_block_bytes as u64))
            .sum();
        let added = outputs.into_iter().map(|meta| (target, meta)).collect();
        self.commit(
            &mut state,
            &VersionEdit {
                added,
                removed,
                watermark,
            },
        )?;
        for (_, table) in plan.inputs() {
            table.retire();
        }
        state.version = Arc::new(state.version.replace_levels(levels));
        state.watermark = watermark;
        state
            .compactions
            .retain(|active| !Arc::ptr_eq(active, plan));
        self.counters.compacted_bytes.fetch_add(bytes, Relaxed);
        if self.config.write_pool.is_some() {
            state.pool_stats.merge_write_bytes += bytes;
            state.pool_stats.merge_write_pages += pages;
            self.publish_pool(&state, 0);
        }
        self.counters.compactions.fetch_add(1, Relaxed);
        self.counters
            .compaction_nanos
            .fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        if plan.level == 0 {
            self.counters.l0_compactions.fetch_add(1, Relaxed);
            self.counters
                .l0_compaction_input_files
                .fetch_add(plan.source.len() as u64, Relaxed);
        }
        self.observe_output(&mut state, bytes, started);
        self.changed(&mut state);
        Ok(())
    }

    fn commit(&self, state: &mut State, edit: &VersionEdit) -> Result<()> {
        if let Err(error) = state.manifest.append(edit) {
            // No other worker may append after an edit with an uncertain outcome.
            self.fail(state, &error);
            return Err(error);
        }
        Ok(())
    }

    fn observe_output(&self, state: &mut State, bytes: u64, started: Instant) {
        let flushed = self.counters.flushed_bytes.load(Relaxed);
        let total = flushed + self.counters.compacted_bytes.load(Relaxed);
        let logical = self.counters.logical_write_bytes.load(Relaxed);
        let amp = (flushed > 0 && logical > 0).then(|| total as f64 / logical as f64);
        state.pacer.observe_output(bytes, started.elapsed(), amp);
    }

    fn flush_worker(&self) {
        loop {
            let frozen = {
                let mut state = self.state.lock();
                loop {
                    if state.writable().is_err() {
                        return;
                    }
                    if state.depth() < self.config.compaction.l0_stop_writes_trigger
                        && let Some(table) = state.immutable.front()
                    {
                        break Arc::clone(table);
                    }
                    self.changed.wait(&mut state);
                }
            };
            if let Err(error) = self.flush_table(&frozen) {
                self.fail(&mut self.state.lock(), &error);
                return;
            }
        }
    }

    fn compaction_worker(&self) {
        loop {
            let plan = {
                let mut state = self.state.lock();
                loop {
                    if state.writable().is_err() {
                        return;
                    }
                    let State {
                        version,
                        compactions,
                        round_robin,
                        ..
                    } = &mut *state;
                    if let Some(plan) =
                        compaction::pick(version, &self.config.compaction, compactions, round_robin)
                    {
                        let plan = Arc::new(plan);
                        compactions.push(Arc::clone(&plan));
                        break plan;
                    }
                    self.changed.wait(&mut state);
                }
            };
            if let Err(error) = self.compact(&plan) {
                self.fail(&mut self.state.lock(), &error);
                return;
            }
        }
    }
}

pub struct DB {
    inner: Arc<Inner>,
    workers: Vec<JoinHandle<()>>,
    pool_attached: bool,
}

impl DB {
    pub fn open(path: impl AsRef<Path>, config: EngineConfig) -> Result<Self> {
        Self::open_with_compaction_filter(path, config, None)
    }

    /// Replace rejected values with tombstones as they pass through a compaction.
    /// The callback must not write to this DB or another DB in its write pool,
    /// or wait for its workers.
    pub fn open_with_compaction_filter(
        path: impl AsRef<Path>,
        config: EngineConfig,
        compaction_filter: Option<Arc<CompactionFilter>>,
    ) -> Result<Self> {
        config.validate()?;
        if config.bitmap_concurrency.is_some() && compaction_filter.is_some() {
            return Err(Error::InvalidConfig(
                "bitmap and compaction filter are mutually exclusive",
            ));
        }
        let dir = create_directory(path.as_ref())?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(Error::Locked(dir)),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        let files = DataFiles::list(&dir)?;
        let (manifest, catalog) =
            Manifest::open(&dir, !files.tables.is_empty() || !files.wals.is_empty())?;
        let watermark = catalog.watermark;
        let shared = config.shared_cache.clone();
        let cache_tree = Arc::new(CacheTree::new(shared.clone(), config.write_pool.is_some())?);
        let tree_id = config.tree_id.unwrap_or(cache_tree.id);
        let mut levels = vec![Vec::new(); config.compaction.levels];
        for (level, meta) in catalog.tables.values() {
            let tables = levels.get_mut(*level).ok_or(Error::InvalidConfig(
                "existing table lies beyond configured levels",
            ))?;
            tables.push(Arc::new(Table::open_with_schema(
                &dir,
                meta,
                config.columnar_schema.as_ref(),
                Arc::clone(&cache_tree),
            )?));
        }
        // File IDs are reserved concurrently, but L0 itself is always ordered
        // by flushed sequence. This remains true when the manifest is replayed.
        levels[0].sort_unstable_by_key(|table| table.meta.min_seq);
        if levels[0]
            .windows(2)
            .any(|pair| pair[0].meta.max_seq >= pair[1].meta.min_seq)
        {
            return Err(corrupt("overlapping L0 sequence ranges"));
        }
        for level in &mut levels[1..] {
            sort_level(level)?;
        }
        let version = Arc::new(Version::new(levels));
        let mut wals = files
            .wals
            .iter()
            .copied()
            .filter(|id| *id > watermark.flushed_wal)
            .peekable();
        let mut last_seq = watermark.flushed_seq;
        let mut previous = watermark.flushed_wal;
        let mut immutable = VecDeque::new();
        let (wal, active) = loop {
            let next = previous.checked_add(1).ok_or(Error::Exhausted)?;
            let Some(id) = wals.next() else {
                break (Wal::create(&dir, next)?, MemTable::default());
            };
            if id != next {
                return Err(corrupt("gap in live WAL IDs"));
            }
            let newest = wals.peek().is_none();
            let (wal, table) = Wal::recover(
                &dir,
                id,
                &mut last_seq,
                newest,
                config.bitmap_concurrency.is_some(),
            )?;
            if newest {
                break (wal, table);
            }
            if table.len() == 0 {
                return Err(corrupt("empty rotated WAL"));
            }
            previous = id;
            immutable.push_back(Arc::new(Frozen {
                wal_id: id,
                wal_bytes: wal.bytes,
                reason: FlushReason::Explicit,
                table,
            }));
        };
        files.cleanup(&dir, &catalog)?;
        let (locations, pending) = if config.bitmap_concurrency.is_some() {
            recover_bitmaps(&version, &immutable, &active, &dir)?
        } else {
            (HashMap::new(), BTreeSet::new())
        };

        let inner = Arc::new(Inner {
            cache: shared.unwrap_or_else(|| {
                Arc::new(BlockCache::private(
                    config.block_cache_bytes,
                    config.block_cache_shards,
                ))
            }),
            cache_tree: Arc::clone(&cache_tree),
            bandwidth: config.bg_io_bandwidth_mb_per_sec.map(Bandwidth::new),
            state: Mutex::new(State {
                active,
                wal,
                immutable,
                manifest,
                watermark,
                last_seq,
                version,
                compactions: Vec::new(),
                round_robin: vec![None; config.compaction.levels],
                pacer: Pacer::default(),
                stalls: Stalls::default(),
                failure: None,
                closing: false,
                locations,
                pending,
                bitmap_stats: BitmapStats::default(),
                pool_stats: TreeMemoryStats {
                    tree_id,
                    instance_id: cache_tree.id,
                    ..TreeMemoryStats::default()
                },
            }),
            next_file: AtomicU64::new(watermark.next_file_id),
            changed: Condvar::new(),
            counters: Counters::default(),
            compaction_filter,
            _lock: lock,
            dir,
            config,
        });
        let mut db = Self {
            inner,
            workers: Vec::new(),
            pool_attached: false,
        };
        if let Some(pool) = &db.inner.config.write_pool {
            let state = db.inner.state.lock();
            pool.attach(
                Arc::downgrade(&db.inner),
                db.inner.pool_stats(&state),
                state.last_seq,
            )?;
            db.pool_attached = true;
        }
        let inner = Arc::clone(&db.inner);
        db.workers.push(
            thread::Builder::new()
                .name("lsm-flush".into())
                .spawn(move || inner.flush_worker())?,
        );
        for index in 0..db.inner.config.compaction.max_compaction_threads {
            let inner = Arc::clone(&db.inner);
            db.workers.push(
                thread::Builder::new()
                    .name(format!("lsm-compact-{index}"))
                    .spawn(move || inner.compaction_worker())?,
            );
        }
        if let Some(pool) = &db.inner.config.write_pool {
            pool.refresh_targets();
            pool.enforce()?;
        }
        Ok(db)
    }

    /// Insert or replace a value. Empty keys and values are valid. Keys are
    /// limited to 64 KiB, and each framed payload is limited to 64 MiB.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_with_filter(key, value, None)
    }

    /// Write a tombstone, including when the key is currently absent.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.delete_with_filter(key, None)
    }

    pub fn put_with_filter(&self, key: &[u8], value: &[u8], filter_key: Option<i64>) -> Result<()> {
        self.write(key, Some(value), filter_key, None, None)
            .map(|_| ())
    }

    pub fn delete_with_filter(&self, key: &[u8], filter_key: Option<i64>) -> Result<()> {
        self.write(key, None, filter_key, None, None).map(|_| ())
    }

    /// Atomically append a logical write and invalidate its previous live version.
    /// A serialized caller may supply the previous primary sequence from its PKI
    /// (`Some(None)` means absent); `None` resolves the old version in this DB.
    /// The caller must supply an exact hint for this key. `old_filter_key` is
    /// included in the durable component zone for overlap-only reconciliation.
    pub fn write_versioned(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
        filter_key: Option<i64>,
        old_filter_key: Option<i64>,
        previous: Option<Option<u64>>,
    ) -> Result<u64> {
        self.write(key, value, filter_key, old_filter_key, previous)
    }

    fn write(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
        filter: Option<i64>,
        old_filter: Option<i64>,
        hint: Option<Option<u64>>,
    ) -> Result<u64> {
        let (filter, size, overhead) = self.validate_write(key, value, filter, old_filter)?;
        let inner = &self.inner;
        let mut state = inner.state.lock();
        let mut pacing_wait = None;
        let mut paced_for = Duration::ZERO;
        let bitmap = inner.config.bitmap_concurrency;
        let previous = loop {
            if let Some(started) = pacing_wait.take() {
                paced_for += Instant::now() - started;
            }
            state.writable()?;
            if hard_stop(&inner.config, state.depth(), state.immutable.len()) {
                let l0 = state.depth() >= inner.config.compaction.l0_stop_writes_trigger;
                state.stalls.begin(Instant::now(), l0);
                inner.changed.wait(&mut state);
                continue;
            }
            if let Some(pool) = &inner.config.write_pool
                && pool.static_cap_reached(state.pool_stats.tree_id)
            {
                drop(state);
                pool.enforce()?;
                state = inner.state.lock();
                continue;
            }
            if inner.config.write_pool.is_none()
                && state.active.bytes >= inner.config.memtable_bytes
            {
                // Recovery or a configuration change can leave a full active WAL.
                if let Err(error) = inner.freeze(&mut state, FlushReason::Explicit) {
                    inner.fail(&mut state, &error);
                    return Err(error);
                }
                continue;
            }
            let State { version, pacer, .. } = &mut *state;
            let now = Instant::now();
            let delay = pacer.delay(&inner.config, version, size + overhead, now);
            if delay.is_zero() {
                let previous = if bitmap.is_none() {
                    None
                } else if let Some(hint) = hint {
                    hint
                } else {
                    point_in_state(&state, key, &inner.cache, &mut LookupStats::default())?
                        .filter(|entry| entry.value.is_some())
                        .map(|entry| entry.seq)
                };
                if bitmap == Some(BitmapConcurrencyMode::Lock)
                    && previous
                        .and_then(|seq| state.locations.get(&seq))
                        .is_some_and(|loc| {
                            state
                                .compactions
                                .iter()
                                .any(|plan| plan.contains_table(loc.table))
                        })
                {
                    state.bitmap_stats.lock_waits += 1;
                    inner.changed.wait(&mut state);
                    continue;
                }
                break previous;
            }
            pacing_wait = Some(now);
            inner.changed.wait_for(&mut state, delay);
        };

        let seq = match &inner.config.write_pool {
            Some(pool) => pool.next_lsn()?,
            None => state.last_seq.checked_add(1).ok_or(Error::Exhausted)?,
        };
        let log_before = state.wal.bytes;
        let entry = Entry {
            key: key.to_vec(),
            seq,
            value: value.map(<[u8]>::to_vec),
            filter,
        };
        if let Err(error) = state.wal.append(&entry, old_filter, inner.config.sync_wal) {
            inner.fail(&mut state, &error);
            return Err(error);
        }
        if let Err(error) = Self::publish_write(inner, &mut state, entry, old_filter, previous) {
            inner.fail(&mut state, &error);
            return Err(error);
        }
        if !paced_for.is_zero() {
            inner.counters.paced_writes.fetch_add(1, Relaxed);
            inner
                .counters
                .pacing_wait_nanos
                .fetch_add(paced_for.as_nanos() as u64, Relaxed);
        }
        if inner.config.write_pool.is_none()
            && state.active.bytes >= inner.config.memtable_bytes
            && let Err(error) = inner.freeze(&mut state, FlushReason::Explicit)
        {
            inner.fail(&mut state, &error);
            return Err(error);
        }
        if inner.config.write_pool.is_some() {
            inner.publish_pool(&state, state.wal.bytes - log_before);
        }
        drop(state);
        if let Some(pool) = &inner.config.write_pool {
            pool.enforce()?;
        }
        Ok(seq)
    }

    fn validate_write(
        &self,
        key: &[u8],
        value: Option<&[u8]>,
        filter: Option<i64>,
        old_filter: Option<i64>,
    ) -> Result<(Option<i64>, usize, usize)> {
        let filter = match (self.inner.config.columnar_schema.as_ref(), value) {
            (Some(schema), Some(value)) => schema.filter(value, filter)?,
            _ => filter,
        };
        let size = key.len().saturating_add(value.map_or(0, <[u8]>::len));
        let overhead = 17 + 8 * (usize::from(filter.is_some()) + usize::from(old_filter.is_some()));
        if key.len() > MAX_KEY {
            return Err(Error::RecordTooLarge(MAX_KEY));
        }
        if size > MAX_RECORD - overhead {
            return Err(Error::RecordTooLarge(MAX_RECORD - overhead));
        }
        Ok((filter, size, overhead))
    }

    fn publish_write(
        inner: &Inner,
        state: &mut State,
        entry: Entry,
        old_filter: Option<i64>,
        previous: Option<u64>,
    ) -> Result<()> {
        let seq = entry.seq;
        let key = &entry.key;
        let live = entry.value.is_some();
        let size = key.len() + entry.value.as_ref().map_or(0, Vec::len);
        let bitmap = inner.config.bitmap_concurrency;
        state.last_seq = seq;
        if bitmap.is_some() {
            if let Some(previous) = previous {
                state.pending.remove(&previous);
                if let Some(loc) = state.locations.remove(&previous) {
                    let table = state
                        .version
                        .point_tables(key)
                        .find(|table| table.meta.id == loc.table)
                        .ok_or_else(|| corrupt("bitmap location does not match key range"))?;
                    if table.bitmap.get().unwrap().mark(loc.pos) {
                        state.bitmap_stats.mutations += 1;
                    }
                    if let Some(plan) = state
                        .compactions
                        .iter()
                        .find(|plan| plan.contains_table(loc.table))
                    {
                        plan.side.lock().push(Mutation {
                            key: key.clone(),
                            seq,
                        });
                        state.bitmap_stats.side_mutations += 1;
                    }
                }
            }
            if live {
                state.pending.insert(seq);
            }
        }
        state.active.insert(entry, old_filter, bitmap.is_some());
        inner.counters.writes.fetch_add(1, Relaxed);
        inner
            .counters
            .logical_write_bytes
            .fetch_add(size as u64, Relaxed);
        Ok(())
    }

    /// Atomically append and sync one group, then publish every write under
    /// the same state lock. The framed group is bounded by the WAL record limit.
    pub fn write_batch(&self, writes: &[BatchWrite<'_>]) -> Result<Vec<u64>> {
        if writes.is_empty() {
            return Ok(Vec::new());
        }
        let inner = &self.inner;
        let mut group_bytes = 12usize;
        let mut prepared = Vec::with_capacity(writes.len());
        for write in writes {
            let (filter, size, overhead) = self.validate_write(
                write.key,
                write.value,
                write.filter_key,
                write.old_filter_key,
            )?;
            group_bytes = group_bytes.saturating_add(size + overhead + 4);
            if group_bytes > MAX_RECORD {
                return Err(Error::RecordTooLarge(MAX_RECORD));
            }
            prepared.push(filter);
        }
        let bitmap = inner.config.bitmap_concurrency;
        let mut state = inner.state.lock();
        let mut group = Vec::with_capacity(writes.len());
        loop {
            state.writable()?;
            if hard_stop(&inner.config, state.depth(), state.immutable.len()) {
                let l0 = state.depth() >= inner.config.compaction.l0_stop_writes_trigger;
                state.stalls.begin(Instant::now(), l0);
                inner.changed.wait(&mut state);
                continue;
            }
            if let Some(pool) = &inner.config.write_pool
                && pool.static_cap_reached(state.pool_stats.tree_id)
            {
                drop(state);
                pool.enforce()?;
                state = inner.state.lock();
                continue;
            }
            if inner.config.write_pool.is_none()
                && state.active.bytes >= inner.config.memtable_bytes
            {
                if let Err(error) = inner.freeze(&mut state, FlushReason::Explicit) {
                    inner.fail(&mut state, &error);
                    return Err(error);
                }
                continue;
            }
            let State { version, pacer, .. } = &mut *state;
            let delay = pacer.delay(&inner.config, version, group_bytes, Instant::now());
            if !delay.is_zero() {
                inner.changed.wait_for(&mut state, delay);
                continue;
            }
            let mut seen = HashMap::with_capacity(writes.len());
            let mut locked = false;
            for (i, (write, &filter)) in writes.iter().zip(&prepared).enumerate() {
                let seq = state
                    .last_seq
                    .checked_add(i as u64 + 1)
                    .ok_or(Error::Exhausted)?;
                let previous = if bitmap.is_none() {
                    None
                } else if let Some(previous) = seen.get(write.key) {
                    *previous
                } else if let Some(previous) = write.previous {
                    previous
                } else {
                    point_in_state(&state, write.key, &inner.cache, &mut LookupStats::default())?
                        .filter(|entry| entry.value.is_some())
                        .map(|entry| entry.seq)
                };
                if bitmap == Some(BitmapConcurrencyMode::Lock)
                    && previous
                        .and_then(|seq| state.locations.get(&seq))
                        .is_some_and(|loc| {
                            state
                                .compactions
                                .iter()
                                .any(|plan| plan.contains_table(loc.table))
                        })
                {
                    locked = true;
                    break;
                }
                group.push((
                    Entry {
                        key: write.key.to_vec(),
                        seq,
                        value: write.value.map(<[u8]>::to_vec),
                        filter,
                    },
                    write.old_filter_key,
                    previous,
                ));
                seen.insert(write.key, write.value.map(|_| seq));
            }
            if !locked {
                break;
            }
            state.bitmap_stats.lock_waits += 1;
            group.clear();
            inner.changed.wait(&mut state);
        }
        if let Some(pool) = &inner.config.write_pool {
            let first = pool.reserve_lsns(group.len() as u64)?;
            let base = state.last_seq;
            for (index, (entry, _, previous)) in group.iter_mut().enumerate() {
                entry.seq = first + index as u64;
                if let Some(seq) = previous.as_mut().filter(|seq| **seq > base) {
                    *seq = first + (*seq - base - 1);
                }
            }
        }
        let log_before = state.wal.bytes;
        if let Err(error) = state.wal.append_batch(&group) {
            inner.fail(&mut state, &error);
            return Err(error);
        }
        let mut sequences = Vec::with_capacity(group.len());
        for (entry, old_filter, previous) in group {
            sequences.push(entry.seq);
            if let Err(error) = Self::publish_write(inner, &mut state, entry, old_filter, previous)
            {
                inner.fail(&mut state, &error);
                return Err(error);
            }
        }
        if inner.config.write_pool.is_none()
            && state.active.bytes >= inner.config.memtable_bytes
            && let Err(error) = inner.freeze(&mut state, FlushReason::Explicit)
        {
            inner.fail(&mut state, &error);
            return Err(error);
        }
        if inner.config.write_pool.is_some() {
            inner.publish_pool(&state, state.wal.bytes - log_before);
        }
        drop(state);
        if let Some(pool) = &inner.config.write_pool {
            pool.enforce()?;
        }
        Ok(sequences)
    }

    /// Sync active WAL records. Rotation has already synced all earlier WALs.
    pub fn sync_wal(&self) -> Result<()> {
        let mut state = self.inner.state.lock();
        state.writable()?;
        if let Err(error) = state.wal.sync() {
            self.inner.fail(&mut state, &error);
            return Err(error);
        }
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_versioned(key)
            .map(|value| value.map(|(_, value)| value))
    }

    pub fn get_versioned(&self, key: &[u8]) -> Result<Option<(u64, Vec<u8>)>> {
        self.get_entry(key, &mut LookupStats::default())
            .map(|entry| entry.and_then(|entry| entry.value.map(|value| (entry.seq, value))))
    }

    fn get_entry(&self, key: &[u8], stats: &mut LookupStats) -> Result<Option<Entry>> {
        let inner = &self.inner;
        inner.counters.point_lookups.fetch_add(1, Relaxed);
        let version = {
            let state = inner.state.lock();
            if let Some(entry) = state.active.get(key) {
                return Ok(Some(entry.clone()));
            }
            for frozen in state.immutable.iter().rev() {
                if let Some(entry) = frozen.table.get(key) {
                    return Ok(Some(entry.clone()));
                }
            }
            Arc::clone(&state.version)
        };
        point_in_version(&version, key, &inner.cache, stats)
    }

    pub fn multi_get_naive(&self, sorted_keys: &[&[u8]]) -> Result<LookupResult> {
        let mut stats = LookupStats {
            keys_requested: sorted_keys.len() as u64,
            ..LookupStats::default()
        };
        let mut values = Vec::with_capacity(sorted_keys.len());
        for key in sorted_keys {
            let value = self
                .get_entry(key, &mut stats)?
                .and_then(|entry| entry.value);
            stats.keys_found += u64::from(value.is_some());
            values.push(value);
        }
        Ok((values, stats))
    }

    /// Resolve sorted keys in one snapshot. Each key, including duplicates and
    /// misses, keeps its input position. A single oversized key forms its own batch.
    pub fn multi_get_batched(
        &self,
        sorted_keys: &[&[u8]],
        batch_bytes: usize,
        use_stateful_cursor: bool,
    ) -> Result<LookupResult> {
        self.batched_lookup(sorted_keys, batch_bytes, use_stateful_cursor, None)
    }

    /// Fetch only the requested columns of matching keys. The input and
    /// output position rules are identical to `multi_get_batched`.
    pub fn multi_get_columnar(
        &self,
        sorted_keys: &[&[u8]],
        batch_bytes: usize,
        projected_columns: &[usize],
    ) -> Result<ProjectedLookup> {
        let schema = self
            .inner
            .config
            .columnar_schema
            .as_ref()
            .ok_or(Error::InvalidConfig(
                "projected lookup requires a columnar schema",
            ))?;
        if projected_columns
            .iter()
            .any(|&i| schema.column_type(i).is_none())
        {
            return Err(Error::InvalidConfig("invalid point lookup projection"));
        }
        let projection = LookupProjection {
            schema,
            columns: projected_columns,
            stats: ColumnarScanStats {
                column_bytes_read: vec![0; schema.columns.len()],
                ..ColumnarScanStats::default()
            }
            .into(),
        };
        let (values, lookup_stats) =
            self.batched_lookup(sorted_keys, batch_bytes, true, Some(&projection))?;
        let mut column_stats = projection.stats.into_inner();
        column_stats.primary_block_reads = lookup_stats.blocks_fetched;
        Ok(ProjectedLookup {
            values: values
                .into_iter()
                .map(|value| value.map(ProjectedValue))
                .collect(),
            lookup_stats,
            column_stats,
        })
    }

    fn batched_lookup(
        &self,
        sorted_keys: &[&[u8]],
        batch_bytes: usize,
        use_stateful_cursor: bool,
        projection: Option<&LookupProjection<'_>>,
    ) -> Result<LookupResult> {
        if batch_bytes == 0 || sorted_keys.windows(2).any(|pair| pair[0] > pair[1]) {
            return Err(Error::InvalidConfig(
                "batched lookup needs sorted keys and a nonzero byte budget",
            ));
        }
        let inner = &self.inner;
        inner
            .counters
            .point_lookups
            .fetch_add(sorted_keys.len() as u64, Relaxed);
        let (memory, version) = {
            let state = inner.state.lock();
            let memory: Vec<_> = sorted_keys
                .iter()
                .map(|key| mem_entry(&state, key).cloned())
                .collect();
            (memory, Arc::clone(&state.version))
        };
        let mut stats = LookupStats {
            keys_requested: sorted_keys.len() as u64,
            ..LookupStats::default()
        };
        let mut values = Vec::with_capacity(sorted_keys.len());
        let mut start = 0;
        while start < sorted_keys.len() {
            let mut end = start;
            let mut size = 0usize;
            while let Some(key) = sorted_keys.get(end) {
                size = size.saturating_add(key.len() + size_of::<usize>());
                if size > batch_bytes && end > start {
                    break;
                }
                end += 1;
            }
            let keys = &sorted_keys[start..end];
            let mut best = memory[start..end].to_vec();
            if let Some(projection) = projection {
                for entry in &mut best {
                    if let Some(row) = entry.take() {
                        *entry = Some(projection.encode_row(row)?);
                    }
                }
            }
            let mut unresolved: Vec<_> =
                (0..keys.len()).filter(|&pos| best[pos].is_none()).collect();
            let level_max: Vec<_> = version
                .levels
                .iter()
                .map(|level| {
                    level
                        .iter()
                        .map(|table| table.meta.max_seq)
                        .max()
                        .unwrap_or(0)
                })
                .collect();
            let mut lower_max = vec![0; level_max.len()];
            for level in (1..level_max.len()).rev() {
                lower_max[level - 1] = lower_max[level].max(level_max[level]);
            }
            for (level, tables) in version.levels.iter().enumerate() {
                if unresolved.is_empty() {
                    break;
                }
                if level == 0 {
                    for (slot, table) in tables.iter().enumerate().rev() {
                        let mut cursor = crate::lookup::Cursor::new();
                        for &pos in &unresolved {
                            lookup_candidate(
                                table,
                                keys[pos],
                                &inner.cache,
                                &mut stats,
                                use_stateful_cursor.then_some(&mut cursor),
                                &mut best[pos],
                                projection,
                            )?;
                        }
                        let remaining = lower_max[0]
                            .max(tables[..slot].last().map_or(0, |table| table.meta.max_seq));
                        unresolved.retain(|&pos| {
                            best[pos].as_ref().is_none_or(|entry| entry.seq < remaining)
                        });
                        if unresolved.is_empty() {
                            break;
                        }
                    }
                } else {
                    let mut slot = 0;
                    let mut cursor = crate::lookup::Cursor::new();
                    for &pos in &unresolved {
                        let key = keys[pos];
                        let initial = slot;
                        while tables
                            .get(slot)
                            .is_some_and(|table| table.meta.max_key.as_slice() < key)
                        {
                            slot += 1;
                        }
                        if slot != initial {
                            cursor = crate::lookup::Cursor::new();
                        }
                        let Some(table) = tables.get(slot) else { break };
                        lookup_candidate(
                            table,
                            key,
                            &inner.cache,
                            &mut stats,
                            use_stateful_cursor.then_some(&mut cursor),
                            &mut best[pos],
                            projection,
                        )?;
                    }
                    unresolved.retain(|&pos| {
                        best[pos]
                            .as_ref()
                            .is_none_or(|entry| entry.seq < lower_max[level])
                    });
                }
            }
            for entry in best {
                let value = entry.and_then(|entry| entry.value);
                stats.keys_found += u64::from(value.is_some());
                values.push(value);
            }
            start = end;
        }
        Ok((values, stats))
    }

    /// Return a consistent snapshot of the half-open user-key range.
    pub fn scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<KeyValue>> {
        self.scan_versioned(start, end).map(|rows| {
            rows.into_iter()
                .map(|(key, _, value)| (key, value))
                .collect()
        })
    }

    pub fn scan_versioned(&self, start: &[u8], end: &[u8]) -> Result<Vec<VersionedRow>> {
        let mut result = Vec::new();
        self.visit_range_versioned(start, end, |key, seq, value| {
            result.push((key, seq, value));
            Ok(())
        })?;
        Ok(result)
    }

    /// Visit an ordered snapshot without retaining materialized rows.
    pub fn visit_range_versioned(
        &self,
        start: &[u8],
        end: &[u8],
        mut visit: impl FnMut(Vec<u8>, u64, Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let inner = &self.inner;
        inner.counters.range_scans.fetch_add(1, Relaxed);
        if start >= end {
            return Ok(());
        }
        let (active, immutable, version) = {
            let state = inner.state.lock();
            (
                state.active.range(start, end).cloned().collect::<Vec<_>>(),
                state.immutable.clone(),
                Arc::clone(&state.version),
            )
        };
        let mut sources: Vec<Box<dyn Iterator<Item = Result<Entry>>>> =
            vec![Box::new(active.into_iter().map(Ok))];
        for frozen in &immutable {
            sources.push(Box::new(frozen.table.range(start, end).cloned().map(Ok)));
        }
        for table in version.range_tables(start, end) {
            sources.push(Box::new(table.cursor(
                Some(start),
                Some(end),
                Some(&inner.cache),
            )?));
        }
        let mut merge = Merge::new(sources)?;
        while let Some(entry) = merge.next()? {
            if let Some(value) = entry.value {
                visit(entry.key, entry.seq, value)?;
            }
        }
        Ok(())
    }

    /// Scan components with inclusive filter bounds. Returned entries with an
    /// attached filter key are checked exactly; untagged values are conservative
    /// candidates and must be checked by the caller if applicable.
    ///
    /// The engine snapshots the memtables and SSTable version before reading
    /// blocks. In `PruneWithBitmap` mode it reads atomic, monotonic delete
    /// bitmaps without blocking writers. A concurrent write can hide a
    /// superseded disk entry from this scan even though its replacement is
    /// newer than the scan's snapshot.
    pub fn scan_filtered(
        &self,
        min: Option<i64>,
        max: Option<i64>,
        mode: FilterScanMode,
    ) -> Result<(Vec<KeyValue>, ScanStats)> {
        if mode == FilterScanMode::PruneWithBitmap && self.inner.config.bitmap_concurrency.is_none()
        {
            return Err(Error::InvalidConfig(
                "bitmap scan requires bitmap-enabled database",
            ));
        }
        self.inner.counters.range_scans.fetch_add(1, Relaxed);
        let (active, immutable, version, pending, threshold, total) = {
            let state = self.inner.state.lock();
            let memtables = std::iter::once(&state.active)
                .chain(state.immutable.iter().map(|frozen| &frozen.table))
                .filter(|table| table.len() != 0);
            let tables = state.version.levels.iter().flatten();
            let total = (memtables.clone().count() + tables.clone().count()) as u64;
            if min.zip(max).is_some_and(|(lo, hi)| lo > hi) {
                return Ok((
                    Vec::new(),
                    ScanStats {
                        components_total: total,
                        components_pruned: total,
                        ..ScanStats::default()
                    },
                ));
            }
            let threshold = if mode == FilterScanMode::ReconcileNewer {
                memtables
                    .map(|table| (table.zone, table.min_seq))
                    .chain(tables.map(|table| (table.meta.zone(), table.meta.min_seq)))
                    .filter(|(zone, _)| zone.overlaps(min, max))
                    .map(|(_, seq)| seq)
                    .min()
            } else {
                None
            };
            let active = if state.active.zone.overlaps(min, max)
                || threshold.is_some_and(|seq| state.active.max_seq >= seq)
            {
                state.active.latest().cloned().collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let pending = (mode == FilterScanMode::PruneWithBitmap).then(|| state.pending.clone());
            (
                active,
                state.immutable.clone(),
                Arc::clone(&state.version),
                pending,
                threshold,
                total,
            )
        };
        let mut stats = ScanStats {
            components_total: total,
            ..ScanStats::default()
        };
        let selected = |zone: Zone, max_seq| {
            zone.overlaps(min, max) || threshold.is_some_and(|seq| max_seq >= seq)
        };
        let memory = std::iter::once(active.iter())
            .filter(|entries| entries.len() != 0)
            .map(|entries| Box::new(entries) as Box<dyn Iterator<Item = &Entry>>)
            .chain(
                immutable
                    .iter()
                    .map(|frozen| &frozen.table)
                    .filter(|table| table.len() != 0 && selected(table.zone, table.max_seq))
                    .map(|table| Box::new(table.latest()) as Box<dyn Iterator<Item = &Entry>>),
            );
        let tables = version
            .levels
            .iter()
            .flatten()
            .filter(|table| selected(table.meta.zone(), table.meta.max_seq));
        let matches = |entry: &Entry| {
            entry
                .filter
                .is_none_or(|ts| min.is_none_or(|min| ts >= min) && max.is_none_or(|max| ts <= max))
        };
        let reads = Cell::new(0);
        let visited = Cell::new(0);
        let mut rows = Vec::new();
        if let Some(pending) = pending {
            for entries in memory {
                stats.components_scanned += 1;
                for entry in entries {
                    stats.entries_scanned += 1;
                    if pending.contains(&entry.seq)
                        && matches(entry)
                        && let Some(value) = &entry.value
                    {
                        rows.push((entry.key.clone(), value.clone()));
                    }
                }
            }
            for table in tables {
                stats.components_scanned += 1;
                let bitmap = table.bitmap.get().unwrap();
                let mut cursor = table.scan_cursor(&self.inner.cache, &reads);
                while let Some(entry) = cursor.next() {
                    let entry = entry?;
                    stats.entries_scanned += 1;
                    if bitmap.contains(cursor.ordinal) {
                        stats.entries_bitmap_skipped += 1;
                    } else if matches(&entry)
                        && let Some(value) = entry.value
                    {
                        rows.push((entry.key, value));
                    }
                }
            }
            rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        } else {
            let count = |_: &Result<Entry>| visited.set(visited.get() + 1);
            let mut sources: Vec<Box<dyn Iterator<Item = Result<Entry>>>> = Vec::new();
            for entries in memory {
                stats.components_scanned += 1;
                sources.push(Box::new(entries.cloned().map(Ok).inspect(count)));
            }
            for table in tables {
                stats.components_scanned += 1;
                sources.push(Box::new(
                    table.scan_cursor(&self.inner.cache, &reads).inspect(count),
                ));
            }
            let mut merge = Merge::new(sources)?;
            while let Some(entry) = merge.next()? {
                if matches(&entry)
                    && let Some(value) = entry.value
                {
                    rows.push((entry.key, value));
                }
            }
            stats.entries_scanned = visited.get();
        }
        stats.components_pruned = total - stats.components_scanned;
        stats.blocks_read = reads.get();
        Ok((rows, stats))
    }

    pub fn bitmap_stats(&self) -> BitmapStats {
        self.inner.state.lock().bitmap_stats
    }

    pub fn clear_block_cache(&self) {
        self.inner.cache.clear_tree(self.inner.cache_tree.id);
    }

    /// No component overlapping this key has writes committed after `sequence`.
    pub fn may_have_newer(&self, key: &[u8], sequence: u64) -> bool {
        let state = self.inner.state.lock();
        mem_entry(&state, key).is_some_and(|entry| entry.seq > sequence)
            || state
                .version
                .point_tables(key)
                .any(|table| table.meta.max_seq > sequence)
    }

    /// Flush writes visible when this call starts and wait for their manifest edit.
    pub fn flush(&self) -> Result<()> {
        let inner = &self.inner;
        let mut state = inner.state.lock();
        state.writable()?;
        let id = if state.active.len() == 0 {
            state.wal.id - 1
        } else {
            state.wal.id
        };
        while state.watermark.flushed_wal < id {
            state.writable()?;
            if state.wal.id == id && state.immutable.len() < inner.config.max_imm_memtables {
                if let Err(error) = inner.freeze(&mut state, FlushReason::Explicit) {
                    inner.fail(&mut state, &error);
                    return Err(error);
                }
            } else {
                inner.changed.wait(&mut state);
            }
        }
        if inner.config.bitmap_concurrency.is_some() {
            for table in state.version.levels.iter().flatten() {
                table.save_bitmap()?;
            }
            sync_dir(&inner.dir)?;
        }
        Ok(())
    }

    /// Wait for currently eligible compactions to finish. Callers should stop
    /// writing and flush first when they need a quiescent on-disk version.
    pub fn wait_for_compaction(&self) -> Result<()> {
        let inner = &self.inner;
        let mut state = inner.state.lock();
        loop {
            state.writable()?;
            if state.compactions.is_empty()
                && !state.version.needs_compaction(&inner.config.compaction)
            {
                return Ok(());
            }
            inner.changed.wait(&mut state);
        }
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        let inner = &self.inner;
        let state = inner.state.lock();
        let mut metrics = inner.counters.snapshot(
            &state.version,
            &inner.config.compaction,
            state.immutable.len(),
            state.compactions.len(),
            &state.stalls,
        );
        metrics.block_reads = inner.cache_tree.reads.load(Relaxed);
        metrics
    }

    /// Flush the current writes and join the background workers.
    pub fn close(mut self) -> Result<()> {
        let flushed = self.flush();
        let stopped = self.shutdown();
        flushed.and(stopped)
    }

    fn shutdown(&mut self) -> Result<()> {
        if self.pool_attached {
            let mut state = self.inner.state.lock();
            state.closing = true;
            self.inner
                .config
                .write_pool
                .as_ref()
                .unwrap()
                .detach(state.pool_stats.tree_id);
            self.pool_attached = false;
        }
        if self.workers.is_empty() {
            return Ok(());
        }
        let sync = {
            let mut state = self.inner.state.lock();
            state.closing = true;
            state.stalls.end();
            self.inner.changed.notify_all();
            state.wal.sync()
        };
        let mut panicked = false;
        for worker in self.workers.drain(..) {
            panicked |= worker.join().is_err();
        }
        sync?;
        if panicked {
            return Err(Error::Background("worker panicked".into()));
        }
        if let Some(error) = &self.inner.state.lock().failure {
            return Err(Error::Background(error.clone()));
        }
        if self.inner.config.bitmap_concurrency.is_some() {
            for table in self.inner.state.lock().version.levels.iter().flatten() {
                table.save_bitmap()?;
            }
            sync_dir(&self.inner.dir)?;
        }
        Ok(())
    }
}

impl Drop for DB {
    /// Leave outstanding data in its WAL and join any in-flight jobs.
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn mem_entry<'a>(state: &'a State, key: &[u8]) -> Option<&'a Entry> {
    state.active.get(key).or_else(|| {
        state
            .immutable
            .iter()
            .rev()
            .find_map(|frozen| frozen.table.get(key))
    })
}

fn lookup_candidate(
    table: &Table,
    key: &[u8],
    cache: &BlockCache,
    stats: &mut LookupStats,
    cursor: Option<&mut crate::lookup::Cursor>,
    best: &mut Option<Entry>,
    projection: Option<&LookupProjection<'_>>,
) -> Result<()> {
    if best
        .as_ref()
        .is_none_or(|entry| entry.seq < table.meta.max_seq)
        && let Some(entry) = table.lookup(key, cache, stats, cursor, projection)?
        && best
            .as_ref()
            .is_none_or(|previous| previous.seq < entry.seq)
    {
        *best = Some(entry);
    }
    Ok(())
}

fn point_in_version(
    version: &Version,
    key: &[u8],
    cache: &BlockCache,
    stats: &mut LookupStats,
) -> Result<Option<Entry>> {
    let mut best = None;
    for table in version.point_tables(key) {
        lookup_candidate(table, key, cache, stats, None, &mut best, None)?;
    }
    Ok(best)
}

fn point_in_state(
    state: &State,
    key: &[u8],
    cache: &BlockCache,
    stats: &mut LookupStats,
) -> Result<Option<Entry>> {
    if let Some(entry) = mem_entry(state, key) {
        return Ok(Some(entry.clone()));
    }
    point_in_version(&state.version, key, cache, stats)
}

type LiveLocations = HashMap<u64, Location>;

fn recover_bitmaps(
    version: &Version,
    immutable: &VecDeque<Arc<Frozen>>,
    active: &MemTable,
    dir: &Path,
) -> Result<(LiveLocations, BTreeSet<u64>)> {
    let mut latest = HashMap::<Vec<u8>, (u64, Option<Location>)>::new();
    let mut tables = HashMap::new();
    let mut pending = BTreeSet::new();
    for table in version.levels.iter().flatten() {
        table.enable_bitmap()?;
        let bitmap = table.bitmap.get().unwrap();
        tables.insert(table.meta.id, bitmap);
        let mut visit = |key: &[u8], seq: u64, live: bool, pos| {
            let slot = if let Some(slot) = latest.get_mut(key) {
                slot
            } else {
                latest.entry(key.to_vec()).or_insert((0, None))
            };
            if seq > slot.0 {
                if let Some(previous) = slot.1 {
                    tables[&previous.table].mark(previous.pos);
                }
                *slot = (
                    seq,
                    live.then_some(Location {
                        table: table.meta.id,
                        pos,
                    }),
                );
            } else if live {
                bitmap.mark(pos);
            }
        };
        if table.pax.is_some() {
            table.visit_pax_versions(visit)?;
        } else {
            let mut cursor = table.full_cursor();
            while let Some(entry) = cursor.next() {
                let entry = entry?;
                visit(&entry.key, entry.seq, entry.value.is_some(), cursor.ordinal);
            }
        }
    }
    for table in immutable
        .iter()
        .map(|frozen| &frozen.table)
        .chain(std::iter::once(active))
    {
        for entry in table.latest() {
            let slot = latest.entry(entry.key.clone()).or_insert((0, None));
            if let Some(previous) = slot.1.take() {
                tables[&previous.table].mark(previous.pos);
            }
            pending.remove(&slot.0);
            slot.0 = entry.seq;
            if entry.value.is_some() {
                pending.insert(entry.seq);
            }
        }
    }
    for table in version.levels.iter().flatten() {
        table.validate_bitmap()?;
        table.save_bitmap()?;
    }
    sync_dir(dir)?;
    Ok((
        latest
            .into_values()
            .filter_map(|(seq, loc)| loc.map(|loc| (seq, loc)))
            .collect(),
        pending,
    ))
}

fn create_directory(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut missing = Vec::new();
    for ancestor in absolute.ancestors() {
        if ancestor.try_exists()? {
            break;
        }
        missing.push(ancestor);
    }
    fs::create_dir_all(&absolute)?;
    for dir in missing {
        if let Some(parent) = dir.parent() {
            sync_dir(parent)?;
        }
    }
    Ok(absolute.canonicalize()?)
}

fn sort_level(tables: &mut [Arc<Table>]) -> Result<()> {
    tables.sort_unstable_by(|a, b| a.meta.min_key.cmp(&b.meta.min_key));
    if tables
        .windows(2)
        .any(|pair| pair[0].meta.max_key >= pair[1].meta.min_key)
    {
        return Err(corrupt("overlapping tables in a partitioned level"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_cleans_orphans_and_obsolete_wals_and_locks_directory() {
        let dir = tempfile::tempdir().unwrap();
        let config = EngineConfig::default();
        let db = DB::open(dir.path(), config.clone()).unwrap();
        assert!(matches!(
            DB::open(dir.path(), config.clone()),
            Err(Error::Locked(_))
        ));
        db.put(b"durable", b"value").unwrap();
        db.close().unwrap();

        let orphan = crate::sstable::path(dir.path(), 2);
        let obsolete = wal::path(dir.path(), 1);
        fs::write(&orphan, b"incomplete output").unwrap();
        fs::write(&obsolete, b"obsolete even when corrupt").unwrap();
        let db = DB::open(dir.path(), config).unwrap();
        assert!(!orphan.exists());
        assert!(!obsolete.exists());
        assert_eq!(db.get(b"durable").unwrap(), Some(b"value".to_vec()));
        db.delete(b"durable").unwrap();
        drop(db);
        let db = DB::open(dir.path(), EngineConfig::default()).unwrap();
        assert_eq!(db.get(b"durable").unwrap(), None);
    }
}
