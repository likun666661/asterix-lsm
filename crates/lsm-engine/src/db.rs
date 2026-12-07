use std::collections::{HashSet, VecDeque};
use std::fs::{self, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::cache::BlockCache;
use crate::compaction::{self, Merge, Plan, Version};
use crate::error::corrupt;
use crate::flow_control::{Pacer, hard_stop};
use crate::format::{MAX_RECORD, sync_dir};
use crate::io::Bandwidth;
use crate::manifest::{DataFiles, Manifest, VersionEdit, Watermark};
use crate::memtable::{Entry, MemTable};
use crate::metrics::{Counters, Stalls};
use crate::sstable::{Builder, Table};
use crate::wal::{self, Wal};
use crate::{EngineConfig, Error, MetricsSnapshot, Result};

pub type KeyValue = (Vec<u8>, Vec<u8>);

const MAX_KEY: usize = 64 << 10;

struct Frozen {
    wal_id: u64,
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

struct Inner {
    dir: PathBuf,
    config: EngineConfig,
    _lock: fs::File,
    state: Mutex<State>,
    changed: Condvar,
    cache: BlockCache,
    bandwidth: Option<Bandwidth>,
    next_file: AtomicU64,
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

    fn freeze(&self, state: &mut State) -> Result<()> {
        state.wal.sync()?;
        let id = state.wal.id.checked_add(1).ok_or(Error::Exhausted)?;
        let wal = Wal::create(&self.dir, id)?;
        state.immutable.push_back(Arc::new(Frozen {
            wal_id: state.wal.id,
            table: std::mem::take(&mut state.active),
        }));
        state.wal = wal;
        self.changed.notify_all();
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
        for entry in frozen.table.latest() {
            builder.push(entry)?;
        }
        let meta = builder.finish()?;
        let table = Arc::new(Table::open(&self.dir, &meta)?);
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
        levels[0].push(table);
        let bytes = meta.size;
        self.commit(
            &mut state,
            &VersionEdit {
                added: vec![(0, meta)],
                removed: vec![],
                watermark,
            },
        )?;
        state.version = Arc::new(Version::new(levels));
        state.watermark = watermark;
        state.immutable.pop_front();
        self.counters.flushed_bytes.fetch_add(bytes, Relaxed);
        self.counters.flushes.fetch_add(1, Relaxed);
        self.observe_output(&mut state, bytes, started);
        self.changed(&mut state);
        drop(state);
        // This WAL is obsolete even if unlink fails. Its durable watermark
        // makes recovery safe and enables another cleanup attempt at open.
        let _ = fs::remove_file(wal::path(&self.dir, frozen.wal_id));
        Ok(())
    }

    fn compact(&self, plan: &Arc<Plan>) -> Result<()> {
        let started = Instant::now();
        let mut sources: Vec<Box<dyn Iterator<Item = Result<Entry>>>> = plan
            .source
            .iter()
            .map(|table| Box::new(table.full_cursor()) as Box<dyn Iterator<Item = Result<Entry>>>)
            .collect();
        // Destination files are non-overlapping and in key order. One stream
        // can traverse them without decoding the first block of each upfront.
        sources.push(Box::new(
            plan.target.iter().flat_map(|table| table.full_cursor()),
        ));
        let mut merge = Merge::new(sources)?;
        let mut builder = self.builder()?;
        let mut size = 0usize;
        let mut outputs = Vec::new();
        while let Some(entry) = merge.next()? {
            let estimate = entry.encoded_size() + 8;
            if size > 0
                && size.saturating_add(estimate) > self.config.compaction.target_sstable_size
            {
                outputs.push(builder.finish()?);
                builder = self.builder()?;
                size = 0;
            }
            builder.push(&entry)?;
            size += estimate;
        }
        outputs.push(builder.finish()?);
        let tables = outputs
            .iter()
            .map(|meta| Table::open(&self.dir, meta).map(Arc::new))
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
        let mut levels = state.version.levels.clone();
        let target = plan.level + 1;
        levels[plan.level].retain(|table| !ids.contains(&table.meta.id));
        levels[target].retain(|table| !ids.contains(&table.meta.id));
        levels[target].extend(tables);
        sort_level(&mut levels[target])?;

        let watermark = Watermark {
            next_file_id: self.next_file.load(Relaxed),
            ..state.watermark
        };
        let bytes = outputs.iter().map(|meta| meta.size).sum();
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
        state.version = Arc::new(Version::new(levels));
        state.watermark = watermark;
        state
            .compactions
            .retain(|active| !Arc::ptr_eq(active, plan));
        self.counters.compacted_bytes.fetch_add(bytes, Relaxed);
        self.counters.compactions.fetch_add(1, Relaxed);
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
}

impl DB {
    pub fn open(path: impl AsRef<Path>, config: EngineConfig) -> Result<Self> {
        config.validate()?;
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
        let mut levels = vec![Vec::new(); config.compaction.levels];
        for (level, meta) in catalog.tables.values() {
            let tables = levels.get_mut(*level).ok_or(Error::InvalidConfig(
                "existing table lies beyond configured levels",
            ))?;
            tables.push(Arc::new(Table::open(&dir, meta)?));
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
            let (wal, table) = Wal::recover(&dir, id, &mut last_seq, newest)?;
            if newest {
                break (wal, table);
            }
            if table.len() == 0 {
                return Err(corrupt("empty rotated WAL"));
            }
            previous = id;
            immutable.push_back(Arc::new(Frozen { wal_id: id, table }));
        };
        files.cleanup(&dir, &catalog)?;

        let inner = Arc::new(Inner {
            cache: BlockCache::new(config.block_cache_bytes, config.block_cache_shards),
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
            }),
            next_file: AtomicU64::new(watermark.next_file_id),
            changed: Condvar::new(),
            counters: Counters::default(),
            _lock: lock,
            dir,
            config,
        });
        let mut db = Self {
            inner,
            workers: Vec::new(),
        };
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
        Ok(db)
    }

    /// Insert or replace a value. Empty keys and values are valid. Keys are
    /// limited to 64 KiB, and each framed payload is limited to 64 MiB.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.write(key, Some(value))
    }

    /// Write a tombstone, including when the key is currently absent.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.write(key, None)
    }

    fn write(&self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let size = key.len().saturating_add(value.map_or(0, <[u8]>::len));
        if key.len() > MAX_KEY {
            return Err(Error::RecordTooLarge(MAX_KEY));
        }
        if size > MAX_RECORD - 17 {
            return Err(Error::RecordTooLarge(MAX_RECORD - 17));
        }
        let inner = &self.inner;
        let mut state = inner.state.lock();
        let mut pacing_wait = None;
        let mut paced_for = Duration::ZERO;
        loop {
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
            if state.active.bytes >= inner.config.memtable_bytes {
                // Recovery or a configuration change can leave a full active WAL.
                if let Err(error) = inner.freeze(&mut state) {
                    inner.fail(&mut state, &error);
                    return Err(error);
                }
                continue;
            }
            let State { version, pacer, .. } = &mut *state;
            let now = Instant::now();
            let delay = pacer.delay(&inner.config, version, size + 17, now);
            if delay.is_zero() {
                break;
            }
            pacing_wait = Some(now);
            inner.changed.wait_for(&mut state, delay);
        }

        let seq = state.last_seq.checked_add(1).ok_or(Error::Exhausted)?;
        let entry = Entry {
            key: key.to_vec(),
            seq,
            value: value.map(<[u8]>::to_vec),
        };
        if let Err(error) = state.wal.append(&entry, inner.config.sync_wal) {
            inner.fail(&mut state, &error);
            return Err(error);
        }
        state.last_seq = seq;
        state.active.insert(entry);
        inner.counters.writes.fetch_add(1, Relaxed);
        inner
            .counters
            .logical_write_bytes
            .fetch_add(size as u64, Relaxed);
        if !paced_for.is_zero() {
            inner.counters.paced_writes.fetch_add(1, Relaxed);
            inner
                .counters
                .pacing_wait_nanos
                .fetch_add(paced_for.as_nanos() as u64, Relaxed);
        }
        if state.active.bytes >= inner.config.memtable_bytes
            && let Err(error) = inner.freeze(&mut state)
        {
            inner.fail(&mut state, &error);
            return Err(error);
        }
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let inner = &self.inner;
        inner.counters.point_lookups.fetch_add(1, Relaxed);
        let version = {
            let state = inner.state.lock();
            if let Some(entry) = state.active.get(key) {
                return Ok(entry.value.clone());
            }
            for frozen in state.immutable.iter().rev() {
                if let Some(entry) = frozen.table.get(key) {
                    return Ok(entry.value.clone());
                }
            }
            Arc::clone(&state.version)
        };
        let mut best: Option<Entry> = None;
        for table in version.point_tables(key) {
            if best
                .as_ref()
                .is_some_and(|entry| entry.seq >= table.meta.max_seq)
            {
                continue;
            }
            if let Some(entry) = table.get(key, &inner.cache)?
                && best.as_ref().is_none_or(|current| entry.seq > current.seq)
            {
                best = Some(entry);
            }
        }
        Ok(best.and_then(|entry| entry.value))
    }

    /// Return a consistent snapshot of the half-open user-key range.
    pub fn scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<KeyValue>> {
        let inner = &self.inner;
        inner.counters.range_scans.fetch_add(1, Relaxed);
        if start >= end {
            return Ok(Vec::new());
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
        let mut result = Vec::new();
        while let Some(entry) = merge.next()? {
            if let Some(value) = entry.value {
                result.push((entry.key, value));
            }
        }
        Ok(result)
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
                if let Err(error) = inner.freeze(&mut state) {
                    inner.fail(&mut state, &error);
                    return Err(error);
                }
            } else {
                inner.changed.wait(&mut state);
            }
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
        inner.counters.snapshot(
            &state.version,
            &inner.config.compaction,
            state.immutable.len(),
            state.compactions.len(),
            &state.stalls,
        )
    }

    /// Flush the current writes and join the background workers.
    pub fn close(mut self) -> Result<()> {
        let flushed = self.flush();
        let stopped = self.shutdown();
        flushed.and(stopped)
    }

    fn shutdown(&mut self) -> Result<()> {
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
        Ok(())
    }
}

impl Drop for DB {
    /// Leave outstanding data in its WAL and join any in-flight jobs.
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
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
