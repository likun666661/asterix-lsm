mod bloom_control;
mod columnar_scan;
pub use bloom_control::{LevelBloomStat, TableBloomStat};
pub use columnar_scan::ColumnarScan;

use std::cell::Cell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, MutexGuard};

use crate::bitmap::{Location, Mutation};
use crate::bloom::SlicedBloom;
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
use crate::memtable::{
    DraftBatch, Entry, MemBatch, MemLocation, MemTable, STAGING_BYTES, STAGING_ROWS, Staging,
    entry_zone,
};
use crate::metrics::{Counters, Stalls};
use crate::sstable::{Builder, Table, TableBloom};
use crate::wal::{self, Wal};
use crate::{
    BitmapConcurrencyMode, BitmapStats, BloomPolicy, EngineConfig, Error, LookupStats,
    MetricsSnapshot, Result,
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

pub(crate) const MAX_KEY: usize = 64 << 10;

struct Frozen {
    wal_id: u64,
    wal_bytes: usize,
    reason: FlushReason,
    table: MemTable,
}

enum LiveLocation {
    Disk(Location),
    Batch(Weak<MemBatch>, u32),
    Staging(usize),
}

struct Writer {
    wal: Wal,
    manifest: Manifest,
}

type WriteHint<'a> = (&'a [u8], Option<Option<u64>>);

struct WritePermit<'a> {
    writer: MutexGuard<'a, Writer>,
    last_seq: u64,
    previous: Vec<Option<u64>>,
    paced_for: Duration,
}

struct State {
    active: MemTable,
    wal_id: u64,
    wal_bytes: usize,
    immutable: VecDeque<Arc<Frozen>>,
    watermark: Watermark,
    last_seq: u64,
    version: Arc<Version>,
    compactions: Vec<Arc<Plan>>,
    round_robin: Vec<Option<Vec<u8>>>,
    pacer: Pacer,
    stalls: Stalls,
    failure: Option<String>,
    closing: bool,
    locations: HashMap<u64, LiveLocation>,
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
    // Always acquire the writer before state if both are needed. Readers
    // only take state, and WAL and manifest I/O only take the writer.
    write_lock: Mutex<Writer>,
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

    fn freeze(&self, writer: &mut Writer, reason: FlushReason) -> Result<()> {
        self.seal_staging()?;
        writer.wal.sync()?;
        let id = writer.wal.id.checked_add(1).ok_or(Error::Exhausted)?;
        let wal = Wal::create(&self.dir, id)?;
        let mut state = self.state.lock();
        let frozen = Arc::new(Frozen {
            wal_id: writer.wal.id,
            wal_bytes: writer.wal.bytes,
            reason,
            table: std::mem::take(&mut state.active),
        });
        state.immutable.push_back(frozen);
        state.wal_id = id;
        state.wal_bytes = 0;
        self.publish_pool(&state, 0);
        self.changed.notify_all();
        drop(state);
        writer.wal = wal;
        Ok(())
    }

    // The writer guard keeps staging stable while the draft is built.
    fn seal_staging(&self) -> Result<()> {
        let (entries, zone) = {
            let state = self.state.lock();
            (
                state.active.staging.entries.clone(),
                state.active.staging.zone,
            )
        };
        if !entries.is_empty() {
            let batch = DraftBatch::new(entries, zone, &self.config)?.finish();
            let old = self.publish_seal(&mut self.state.lock(), batch);
            drop(old);
        }
        Ok(())
    }

    fn publish_seal(&self, state: &mut State, batch: Arc<MemBatch>) -> Staging {
        let old = state.active.seal(Arc::clone(&batch));
        if self.config.bitmap_concurrency.is_some() {
            let weak = Arc::downgrade(&batch);
            for (slot, entry) in batch.entries.iter().enumerate() {
                if entry.value.is_some() && !batch.is_deleted(slot as u32) {
                    state
                        .locations
                        .insert(entry.seq, LiveLocation::Batch(weak.clone(), slot as u32));
                }
            }
        }
        old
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
        stats.unflushed_log_bytes = state.wal_bytes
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
        let mut writer = self.write_lock.lock();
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
            drop(state);
            self.rotate(&mut writer, reason)?;
            state = self.state.lock();
            state.wal_id - 1
        } else {
            return Ok(());
        };
        drop(writer);
        while state.watermark.flushed_wal < id {
            state.writable()?;
            self.changed.wait(&mut state);
        }
        Ok(())
    }

    fn rotate(&self, writer: &mut Writer, reason: FlushReason) -> Result<()> {
        self.freeze(writer, reason)
            .inspect_err(|error| self.fail(&mut self.state.lock(), error))
    }

    fn begin_write(&self, bytes: usize, hints: &[WriteHint<'_>]) -> Result<WritePermit<'_>> {
        let mut paced_for = Duration::ZERO;
        loop {
            let bitmap = self.config.bitmap_concurrency;
            let mut previous = hints
                .iter()
                .map(
                    |(_, hint)| {
                        if bitmap.is_some() { *hint } else { Some(None) }
                    },
                )
                .collect::<Vec<_>>();
            let mut writer = self.write_lock.lock();
            let mut state = self.state.lock();
            state.writable()?;
            if hard_stop(&self.config, state.depth(), state.immutable.len()) {
                let l0 = state.depth() >= self.config.compaction.l0_stop_writes_trigger;
                state.stalls.begin(Instant::now(), l0);
                drop(writer);
                self.changed.wait(&mut state);
                continue;
            }
            if let Some(pool) = &self.config.write_pool
                && pool.static_cap_reached(state.pool_stats.tree_id)
            {
                drop(state);
                drop(writer);
                pool.enforce()?;
                continue;
            }
            if self.config.write_pool.is_none() && state.active.bytes >= self.config.memtable_bytes
            {
                // Recovery or configuration changes can leave a full active WAL.
                drop(state);
                self.rotate(&mut writer, FlushReason::Explicit)?;
                continue;
            }
            let State { version, pacer, .. } = &mut *state;
            let now = Instant::now();
            let delay = pacer.delay(&self.config, version, bytes, now);
            if !delay.is_zero() {
                drop(writer);
                self.changed.wait_for(&mut state, delay);
                paced_for += now.elapsed();
                continue;
            }
            let last_seq = state.last_seq;
            for ((key, _), previous) in hints.iter().zip(&mut previous) {
                if previous.is_none() {
                    *previous =
                        mem_entry(&state, key).map(|entry| entry.value.as_ref().map(|_| entry.seq));
                }
            }
            let version = previous
                .iter()
                .any(Option::is_none)
                .then(|| Arc::clone(&state.version));
            drop(state);
            let previous = hints
                .iter()
                .zip(previous)
                .map(|((key, _), previous)| match previous {
                    Some(previous) => Ok(previous),
                    None => point_in_version(
                        version.as_ref().unwrap(),
                        key,
                        &self.cache,
                        &mut LookupStats::default(),
                    )
                    .map(|entry| entry.and_then(|entry| entry.value.map(|_| entry.seq))),
                })
                .collect::<Result<Vec<_>>>()?;
            if bitmap == Some(BitmapConcurrencyMode::Lock) {
                let mut state = self.state.lock();
                if previous.iter().flatten().any(|seq| {
                    matches!(state.locations.get(seq), Some(LiveLocation::Disk(loc))
                        if state.compactions.iter().any(|plan| plan.contains_table(loc.table)))
                }) {
                    state.bitmap_stats.lock_waits += 1;
                    drop(writer);
                    self.changed.wait(&mut state);
                    continue;
                }
            }
            return Ok(WritePermit {
                writer,
                last_seq,
                previous,
                paced_for,
            });
        }
    }

    fn invalidate(
        &self,
        state: &mut State,
        key: &[u8],
        seq: u64,
        previous: Option<u64>,
    ) -> Result<()> {
        match previous.and_then(|previous| state.locations.remove(&previous)) {
            Some(LiveLocation::Disk(loc)) => {
                let Some(table) = state
                    .version
                    .point_tables(key)
                    .find(|table| table.meta.id == loc.table)
                else {
                    let error = corrupt("bitmap location does not match key range");
                    self.fail(state, &error);
                    return Err(error);
                };
                if table.bitmap.get().unwrap().mark(loc.pos) {
                    state.bitmap_stats.mutations += 1;
                }
                if let Some(plan) = state
                    .compactions
                    .iter()
                    .find(|plan| plan.contains_table(loc.table))
                {
                    plan.side.lock().push(Mutation {
                        key: key.to_vec(),
                        seq,
                    });
                    state.bitmap_stats.side_mutations += 1;
                }
            }
            Some(LiveLocation::Batch(batch, slot)) => {
                batch
                    .upgrade()
                    .expect("live batch belongs to a memtable")
                    .mark_deleted(slot);
            }
            Some(LiveLocation::Staging(slot)) => state.active.staging.deleted[slot] = true,
            None => (),
        }
        Ok(())
    }

    fn publish_write_stats(
        &self,
        state: &mut State,
        wal_bytes: usize,
        seq: u64,
        count: u64,
        bytes: usize,
        paced_for: Duration,
    ) {
        let written = wal_bytes - state.wal_bytes;
        state.last_seq = seq;
        state.wal_bytes = wal_bytes;
        self.counters.writes.fetch_add(count, Relaxed);
        self.counters
            .logical_write_bytes
            .fetch_add(bytes as u64, Relaxed);
        if !paced_for.is_zero() {
            self.counters.paced_writes.fetch_add(1, Relaxed);
            self.counters
                .pacing_wait_nanos
                .fetch_add(paced_for.as_nanos() as u64, Relaxed);
        }
        self.publish_pool(state, written);
    }

    fn finish_write(&self, mut writer: MutexGuard<'_, Writer>) -> Result<()> {
        if self.config.write_pool.is_none()
            && self.state.lock().active.bytes >= self.config.memtable_bytes
        {
            self.rotate(&mut writer, FlushReason::Explicit)?;
        }
        drop(writer);
        if let Some(pool) = &self.config.write_pool {
            pool.enforce()?;
        }
        Ok(())
    }

    fn builder(&self, bits_per_key: f64) -> Result<Builder<'_>> {
        let mut id = self.next_file.load(Relaxed);
        loop {
            let next = id.checked_add(1).ok_or(Error::Exhausted)?;
            match self
                .next_file
                .compare_exchange_weak(id, next, Relaxed, Relaxed)
            {
                Ok(_) => {
                    return Builder::new_with_bloom_bits(
                        &self.dir,
                        id,
                        &self.config,
                        self.bandwidth.as_ref(),
                        bits_per_key,
                    );
                }
                Err(current) => id = current,
            }
        }
    }

    fn flush_table(&self, frozen: &Frozen) -> Result<()> {
        let started = Instant::now();
        let bits_per_key = self.bloom_bits_for_level(0);
        let mut builder = self.builder(bits_per_key)?;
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

        let bitmap = self.config.bitmap_concurrency.is_some();
        if bitmap {
            table.enable_bitmap()?;
        }
        let mut writer = self.write_lock.lock();
        let (version, mut watermark) = {
            let state = self.state.lock();
            if let Some(error) = &state.failure {
                return Err(Error::Background(error.clone()));
            }
            (Arc::clone(&state.version), state.watermark)
        };
        watermark.next_file_id = self.next_file.load(Relaxed);
        watermark.flushed_wal = frozen.wal_id;
        watermark.flushed_seq = frozen.table.max_seq;
        let mut live = Vec::new();
        if bitmap {
            for (pos, (entry, loc)) in frozen.table.latest_locations().enumerate() {
                if entry.value.is_some() {
                    if frozen.table.is_deleted(loc) {
                        table.bitmap.get().unwrap().mark(pos as u32);
                    } else {
                        live.push((entry.seq, pos as u32));
                    }
                }
            }
            table.save_bitmap()?;
            sync_dir(&self.dir)?;
        }
        let table_id = meta.id;
        let mut levels = version.levels.clone();
        let new_blooms = self.prepare_elastic(std::slice::from_ref(&table))?;
        levels[0].push(table);
        let mut next_version = version.replace_levels(levels, version.guards.clone())?;
        let bytes = meta.size + meta.inv_size;
        self.commit(
            &mut writer,
            &VersionEdit {
                added: vec![(0, meta)],
                removed: vec![],
                watermark,
                guards: vec![],
            },
        )?;
        // Recovery uses the durable watermark if unlink fails.
        let _ = fs::remove_file(wal::path(&self.dir, frozen.wal_id));
        let mut state = self.state.lock();
        for (seq, pos) in live {
            state.locations.insert(
                seq,
                LiveLocation::Disk(Location {
                    table: table_id,
                    pos,
                }),
            );
        }
        self.install_elastic(&next_version, std::iter::empty(), new_blooms);
        next_version.inherit_targets(&state.version);
        state.version = Arc::new(next_version);
        state.watermark = watermark;
        state.immutable.pop_front();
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
        let current_version = Arc::clone(&self.state.lock().version);
        let target = plan.destination;
        let guards = &current_version.guards[target];
        let bits_per_key = self.bloom_bits_for_level(target);
        let mut new_guards = Vec::new();
        let mut previous_guard = 0;
        let mut run_id = plan.run_id;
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
                let guard = guards.partition_point(|guard| guard <= &entry.key);
                let install_guard = (guard == 0 || guards[guard - 1] != entry.key)
                    && current_version.can_install_guard(
                        &self.config.compaction,
                        target,
                        &entry.key,
                    );
                if size > 0
                    && (install_guard
                        || guard != previous_guard
                        || size.saturating_add(estimate)
                            > self.config.compaction.target_sstable_size)
                {
                    let mut full = builder.take().unwrap();
                    full.zone(if bitmap { zone } else { input_zone });
                    outputs.push(full.finish()?);
                    size = 0;
                    pos = 0;
                    zone = Zone::Empty;
                }
                if install_guard {
                    new_guards.push((target, entry.key.clone()));
                }
                previous_guard = guard;
                if builder.is_none() {
                    let mut next = self.builder(bits_per_key)?;
                    next.run(&mut run_id, plan.rank);
                    builder = Some(next);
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

        if bitmap {
            for table in &tables {
                table.enable_bitmap()?;
            }
        }
        let mut writer = self.write_lock.lock();
        let (version, watermark) = {
            let state = self.state.lock();
            if let Some(error) = &state.failure {
                return Err(Error::Background(error.clone()));
            }
            (Arc::clone(&state.version), state.watermark)
        };
        let removed = plan
            .inputs()
            .map(|(level, table)| (level, table.meta.id))
            .collect::<Vec<_>>();
        let ids: HashSet<_> = removed.iter().map(|&(_, id)| id).collect();
        let mut transfers = 0;
        let mut live = Vec::new();
        if bitmap {
            // Persist every WAL write whose side mutation may enter the output.
            writer.wal.sync()?;
            for mutation in plan.side.lock().drain(..) {
                if let Ok(index) =
                    output_entries.binary_search_by(|(key, ..)| key.cmp(&mutation.key))
                {
                    let (_, entry_seq, slot, pos) = output_entries[index];
                    if mutation.invalidates(entry_seq)
                        && tables[slot].bitmap.get().unwrap().mark(pos)
                    {
                        transfers += 1;
                    }
                }
            }
            for (_, seq, slot, pos) in output_entries {
                let table = &tables[slot];
                if !table.bitmap.get().unwrap().contains(pos) {
                    live.push((
                        seq,
                        Location {
                            table: table.meta.id,
                            pos,
                        },
                    ));
                }
            }
            for table in &tables {
                table.save_bitmap()?;
            }
            sync_dir(&self.dir)?;
        }
        let new_blooms = self.prepare_elastic(&tables)?;
        let mut levels = version.levels.clone();
        levels[plan.level].retain(|table| !ids.contains(&table.meta.id));
        levels[target].retain(|table| !ids.contains(&table.meta.id));
        levels[target].extend(tables);
        let mut guards = version.guards.clone();
        if !new_guards.is_empty() {
            for boundaries in &mut guards[target..] {
                boundaries.extend(new_guards.iter().map(|(_, key)| key.clone()));
                boundaries.sort_unstable();
                boundaries.dedup();
            }
        }
        let mut next_version = version.replace_levels(levels, guards)?;

        let watermark = Watermark {
            next_file_id: self.next_file.load(Relaxed),
            ..watermark
        };
        let bytes: u64 = outputs.iter().map(|meta| meta.size + meta.inv_size).sum();
        let pages: u64 = outputs
            .iter()
            .map(|meta| meta.size.div_ceil(self.config.data_block_bytes as u64))
            .sum();
        let added = outputs.into_iter().map(|meta| (target, meta)).collect();
        self.commit(
            &mut writer,
            &VersionEdit {
                added,
                removed,
                watermark,
                guards: new_guards,
            },
        )?;
        let mut state = self.state.lock();
        state.bitmap_stats.side_transfers += transfers;
        for (seq, loc) in live {
            state.locations.insert(seq, LiveLocation::Disk(loc));
        }
        for (_, table) in plan.inputs() {
            table.retire();
        }
        self.install_elastic(
            &next_version,
            plan.inputs().map(|(_, table)| table),
            new_blooms,
        );
        next_version.inherit_targets(&state.version);
        state.version = Arc::new(next_version);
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

    fn checkpoint_bitmaps(&self) -> Result<()> {
        if self.config.bitmap_concurrency.is_some() {
            let _writer = self.write_lock.lock();
            let version = Arc::clone(&self.state.lock().version);
            for table in version.levels.iter().flatten() {
                table.save_bitmap()?;
            }
            sync_dir(&self.dir)?;
        }
        Ok(())
    }

    fn commit(&self, writer: &mut Writer, edit: &VersionEdit) -> Result<()> {
        writer.manifest.append(edit).inspect_err(|error| {
            // No other worker may append after an edit with an uncertain outcome.
            self.fail(&mut self.state.lock(), error);
        })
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
            let plan = loop {
                // Lock mode must not pick a new plan between a writer's
                // predecessor check and publish. Side-file mode can pick at
                // any time because publish will attach the invalidation.
                let writer = (self.config.bitmap_concurrency == Some(BitmapConcurrencyMode::Lock))
                    .then(|| self.write_lock.lock());
                let mut state = self.state.lock();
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
                drop(writer);
                self.changed.wait(&mut state);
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
            let table = Table::open_with_schema(
                &dir,
                meta,
                config.columnar_schema.as_ref(),
                Arc::clone(&cache_tree),
            )?;
            if matches!(config.bloom_policy, BloomPolicy::ElasticBf { .. }) {
                *table.bloom.write() = TableBloom::Sliced(SlicedBloom::default());
            }
            tables.push(Arc::new(table));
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
        let mut guards = vec![Vec::new(); levels.len()];
        for (key, &level) in &catalog.guard_levels {
            if level >= levels.len() {
                return Err(Error::InvalidConfig(
                    "existing guard lies beyond configured levels",
                ));
            }
            for boundaries in &mut guards[level..] {
                boundaries.push(key.clone());
            }
        }
        let version = Arc::new(Version::new(levels, config.compaction.policy, guards)?);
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
            let (wal, table) = Wal::recover(&dir, id, &mut last_seq, newest, &config)?;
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
        let locations = if config.bitmap_concurrency.is_some() {
            recover_bitmaps(&version, &immutable, &active, &dir)?
        } else {
            HashMap::new()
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
                wal_id: wal.id,
                wal_bytes: wal.bytes,
                immutable,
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
                bitmap_stats: BitmapStats::default(),
                pool_stats: TreeMemoryStats {
                    tree_id,
                    instance_id: cache_tree.id,
                    ..TreeMemoryStats::default()
                },
            }),
            write_lock: Mutex::new(Writer { wal, manifest }),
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
        match db.inner.config.bloom_policy {
            BloomPolicy::Uniform => {}
            BloomPolicy::Monkey { .. } => db.rebalance_blooms()?,
            BloomPolicy::ElasticBf { .. } => db.rebalance_elastic_blooms()?,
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
        let WritePermit {
            mut writer,
            last_seq,
            previous,
            paced_for,
        } = inner.begin_write(size + overhead, &[(key, hint)])?;
        let seq = match &inner.config.write_pool {
            Some(pool) => pool.next_lsn()?,
            None => last_seq.checked_add(1).ok_or(Error::Exhausted)?,
        };
        let entry = Entry {
            key: key.to_vec(),
            seq,
            value: value.map(<[u8]>::to_vec),
            filter,
        };
        let zone = entry_zone(
            &entry,
            old_filter,
            inner.config.bitmap_concurrency.is_some(),
        );
        let bytes = entry.memory_size();
        if inner.state.lock().active.staging.bytes + bytes > STAGING_BYTES {
            inner.seal_staging()?;
        }

        // Seal when the new entry fills staging. A large row goes directly
        // into a batch so staging never holds more than its byte limit.
        let seal = {
            let state = inner.state.lock();
            let staging = &state.active.staging;
            (staging.entries.len() + 1 == STAGING_ROWS || staging.bytes + bytes >= STAGING_BYTES)
                .then(|| (staging.entries.clone(), staging.zone))
        };
        let retired_staging;
        if let Some((mut entries, mut batch_zone)) = seal {
            entries.push(entry);
            batch_zone.union(zone);
            let batch = DraftBatch::new(entries, batch_zone, &inner.config)?.finish();
            let entry = batch.entries.last().unwrap();
            writer
                .wal
                .append(entry, old_filter, inner.config.sync_wal)
                .inspect_err(|error| inner.fail(&mut inner.state.lock(), error))?;
            let mut state = inner.state.lock();
            inner.invalidate(&mut state, entry.key.as_slice(), seq, previous[0])?;
            retired_staging = Some(inner.publish_seal(&mut state, batch));
            inner.publish_write_stats(&mut state, writer.wal.bytes, seq, 1, size, paced_for);
        } else {
            writer
                .wal
                .append(&entry, old_filter, inner.config.sync_wal)
                .inspect_err(|error| inner.fail(&mut inner.state.lock(), error))?;
            let mut state = inner.state.lock();
            inner.invalidate(&mut state, entry.key.as_slice(), seq, previous[0])?;
            if inner.config.bitmap_concurrency.is_some() && entry.value.is_some() {
                let slot = state.active.staging.entries.len();
                state.locations.insert(seq, LiveLocation::Staging(slot));
            }
            state.active.stage(entry, zone);
            inner.publish_write_stats(&mut state, writer.wal.bytes, seq, 1, size, paced_for);
            retired_staging = None;
        }
        drop(retired_staging);
        inner.finish_write(writer)?;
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

    /// Atomically append and sync one group, then publish every write under
    /// the same state lock. The framed group is bounded by the WAL record limit.
    pub fn write_batch(&self, writes: &[BatchWrite<'_>]) -> Result<Vec<u64>> {
        if writes.is_empty() {
            return Ok(Vec::new());
        }
        let inner = &self.inner;
        let bitmap = inner.config.bitmap_concurrency.is_some();
        let mut group_bytes = 12usize;
        let mut logical_bytes = 0;
        let mut entries = Vec::with_capacity(writes.len());
        let mut zone = Zone::Empty;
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
            logical_bytes += size;
            let entry = Entry {
                key: write.key.to_vec(),
                seq: 0,
                value: write.value.map(<[u8]>::to_vec),
                filter,
            };
            zone.union(entry_zone(&entry, write.old_filter_key, bitmap));
            entries.push(entry);
        }
        let mut draft = DraftBatch::new(entries, zone, &inner.config)?;
        let mut seen = HashSet::with_capacity(if bitmap { writes.len() } else { 0 });
        let hints = writes
            .iter()
            .map(|write| {
                let hint = if bitmap && seen.insert(write.key) {
                    write.previous
                } else {
                    Some(None)
                };
                (write.key, hint)
            })
            .collect::<Vec<_>>();
        let WritePermit {
            mut writer,
            last_seq,
            previous,
            paced_for,
        } = inner.begin_write(group_bytes, &hints)?;
        let count = draft.entries.len() as u64;
        let first = if let Some(pool) = &inner.config.write_pool {
            pool.reserve_lsns(count)?
        } else {
            last_seq.checked_add(count).ok_or(Error::Exhausted)? - count + 1
        };
        let sequences: Vec<_> = (first..=first + (count - 1)).collect();
        for (entry, &seq) in draft.entries.iter_mut().zip(&sequences) {
            entry.seq = seq;
        }
        let batch = draft.finish();
        writer
            .wal
            .append_batch(
                &batch.entries,
                writes.iter().map(|write| write.old_filter_key),
            )
            .inspect_err(|error| inner.fail(&mut inner.state.lock(), error))?;

        let mut state = inner.state.lock();
        for (entry, previous) in batch.entries.iter().zip(previous) {
            inner.invalidate(&mut state, &entry.key, entry.seq, previous)?;
        }
        state.active.add_batch(Arc::clone(&batch));
        if bitmap {
            let weak = Arc::downgrade(&batch);
            for (slot, entry) in batch.entries.iter().enumerate() {
                if entry.value.is_some() && !batch.is_deleted(slot as u32) {
                    state
                        .locations
                        .insert(entry.seq, LiveLocation::Batch(weak.clone(), slot as u32));
                }
            }
        }
        inner.publish_write_stats(
            &mut state,
            writer.wal.bytes,
            *sequences.last().unwrap(),
            count,
            logical_bytes,
            paced_for,
        );
        drop(state);
        inner.finish_write(writer)?;
        Ok(sequences)
    }

    /// Sync active WAL records. Rotation has already synced all earlier WALs.
    pub fn sync_wal(&self) -> Result<()> {
        let inner = &self.inner;
        let mut writer = inner.write_lock.lock();
        inner.state.lock().writable()?;
        writer
            .wal
            .sync()
            .inspect_err(|error| inner.fail(&mut inner.state.lock(), error))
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
                    if !version.is_disjoint(level) {
                        for &pos in &unresolved {
                            for table in version.level_point_tables(level, keys[pos]) {
                                lookup_candidate(
                                    table,
                                    keys[pos],
                                    &inner.cache,
                                    &mut stats,
                                    None,
                                    &mut best[pos],
                                    projection,
                                )?;
                            }
                        }
                        unresolved.retain(|&pos| {
                            best[pos]
                                .as_ref()
                                .is_none_or(|entry| entry.seq < lower_max[level])
                        });
                        continue;
                    }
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
        let (active, immutable, version, threshold, total) = {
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
            let immutable = state
                .immutable
                .iter()
                .map(|frozen| {
                    let deleted = (mode == FilterScanMode::PruneWithBitmap
                        && frozen.table.zone.overlaps(min, max))
                    .then(|| {
                        frozen
                            .table
                            .batches
                            .iter()
                            .map(|batch| batch.deleted_snapshot())
                            .collect::<Vec<_>>()
                    });
                    (Arc::clone(frozen), deleted)
                })
                .collect::<Vec<_>>();
            (
                active,
                immutable,
                Arc::clone(&state.version),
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
            .map(|entries| {
                Box::new(entries.map(|entry| (entry, false)))
                    as Box<dyn Iterator<Item = (&Entry, bool)>>
            })
            .chain(
                immutable
                    .iter()
                    .map(|(frozen, deleted)| (&frozen.table, deleted.as_ref()))
                    .filter(|(table, _)| table.len() != 0 && selected(table.zone, table.max_seq))
                    .map(|(table, deleted)| {
                        Box::new(table.latest_locations().map(move |(entry, loc)| {
                            let superseded = match (deleted, loc) {
                                (Some(deleted), MemLocation::Batch(batch, slot)) => {
                                    crate::bitmap::is_deleted(&deleted[batch], slot)
                                }
                                _ => false,
                            };
                            (entry, superseded)
                        })) as Box<dyn Iterator<Item = (&Entry, bool)>>
                    }),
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
        if mode == FilterScanMode::PruneWithBitmap {
            for entries in memory {
                stats.components_scanned += 1;
                for (entry, deleted) in entries {
                    stats.entries_scanned += 1;
                    if !deleted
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
                sources.push(Box::new(
                    entries.map(|(entry, _)| Ok(entry.clone())).inspect(count),
                ));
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

    pub(crate) fn sstable_bytes(&self) -> u64 {
        self.inner
            .state
            .lock()
            .version
            .levels
            .iter()
            .flatten()
            .map(|table| table.meta.size)
            .sum()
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
        let mut writer = inner.write_lock.lock();
        let mut state = inner.state.lock();
        state.writable()?;
        let id = if state.active.len() == 0 {
            state.wal_id - 1
        } else {
            state.wal_id
        };
        while state.wal_id == id && state.watermark.flushed_wal < id {
            state.writable()?;
            if state.immutable.len() < inner.config.max_imm_memtables {
                drop(state);
                inner.rotate(&mut writer, FlushReason::Explicit)?;
                state = inner.state.lock();
            } else {
                drop(writer);
                inner.changed.wait(&mut state);
                drop(state);
                writer = inner.write_lock.lock();
                state = inner.state.lock();
            }
        }
        drop(writer);
        while state.watermark.flushed_wal < id {
            state.writable()?;
            inner.changed.wait(&mut state);
        }
        drop(state);
        inner.checkpoint_bitmaps()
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
        metrics.bloom_probes = inner.cache_tree.bloom.probes.load(Relaxed);
        metrics.bloom_negatives = inner.cache_tree.bloom.negatives.load(Relaxed);
        metrics.bloom_false_positives = inner.cache_tree.bloom.false_positives.load(Relaxed);
        metrics
    }

    /// Reset query counters at a measurement boundary. In-flight queries can
    /// contribute to the next window.
    pub fn reset_read_metrics(&self) {
        self.inner.counters.point_lookups.store(0, Relaxed);
        self.inner.counters.range_scans.store(0, Relaxed);
        self.inner.cache_tree.reads.store(0, Relaxed);
        self.inner.cache_tree.bloom.reset();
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
            let mut writer = self.inner.write_lock.lock();
            let mut state = self.inner.state.lock();
            state.closing = true;
            state.stalls.end();
            self.inner.changed.notify_all();
            drop(state);
            writer.wal.sync()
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
        self.inner.checkpoint_bitmaps()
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

fn recover_bitmaps(
    version: &Version,
    immutable: &VecDeque<Arc<Frozen>>,
    active: &MemTable,
    dir: &Path,
) -> Result<HashMap<u64, LiveLocation>> {
    let mut latest = HashMap::<Vec<u8>, (u64, Option<LiveLocation>)>::new();
    let mut tables = HashMap::new();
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
                if let Some(LiveLocation::Disk(previous)) = &slot.1 {
                    tables[&previous.table].mark(previous.pos);
                }
                *slot = (
                    seq,
                    live.then_some(LiveLocation::Disk(Location {
                        table: table.meta.id,
                        pos,
                    })),
                );
            } else if live {
                bitmap.mark(pos);
            }
        };
        if table.pax.is_some() {
            table.visit_pax_versions(visit)?;
        } else {
            let mut cursor = table.maintenance_cursor();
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
        for (entry, location) in table.latest_locations() {
            let slot = latest.entry(entry.key.clone()).or_insert((0, None));
            match slot.1.take() {
                Some(LiveLocation::Disk(previous)) => {
                    tables[&previous.table].mark(previous.pos);
                }
                Some(LiveLocation::Batch(batch, pos)) => {
                    batch.upgrade().unwrap().mark_deleted(pos);
                }
                Some(LiveLocation::Staging(_)) => unreachable!("recovery seals staging"),
                None => (),
            }
            let MemLocation::Batch(batch, pos) = location else {
                unreachable!("recovery seals staging");
            };
            *slot = (
                entry.seq,
                entry
                    .value
                    .as_ref()
                    .map(|_| LiveLocation::Batch(Arc::downgrade(&table.batches[batch]), pos)),
            );
        }
    }
    for table in version.levels.iter().flatten() {
        table.validate_bitmap()?;
        table.save_bitmap()?;
    }
    sync_dir(dir)?;
    Ok(latest
        .into_values()
        .filter_map(|(seq, loc)| loc.map(|loc| (seq, loc)))
        .collect())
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
