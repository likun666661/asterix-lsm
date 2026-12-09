use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use super::{
    ComponentStack, Document, JsonValue, MemComponent, Table, TableOptions, TableWriter,
    compact_with_options,
};
use crate::error::corrupt;
use crate::format::{Decoder, Tail, put_bytes, replay, sync_dir, write_frame};
use crate::{BlockCache, Error, Result};

/// Owned sources for a reconciled query, pinned independently of publication.
pub struct ComponentSnapshot {
    /// Caller-assigned version of this immutable view.
    pub generation: usize,
    pub mem: Option<Arc<MemComponent>>,
    pub tables: Vec<Arc<Table>>,
}

impl ComponentSnapshot {
    pub fn with_stack<T>(&self, query: impl FnOnce(&ComponentStack<'_>) -> T) -> T {
        let tables: Vec<_> = self.tables.iter().map(Arc::as_ref).collect();
        query(&ComponentStack::new(self.mem.as_deref(), &tables))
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
}

impl Run {
    fn path(root: &Path, level: u8, generation: usize) -> PathBuf {
        root.join(format!("l{level}-{generation}.amax"))
    }
}

struct StoreState {
    runs: Vec<Run>,
    stats: SnapshotStoreStats,
}

struct StoreShared {
    root: PathBuf,
    base: Arc<Table>,
    live: Arc<LiveComponentStack>,
    cache: Arc<BlockCache>,
    options: TableOptions,
    state: Mutex<StoreState>,
}

impl StoreShared {
    fn publish(&self, state: &StoreState, generation: usize, mem: Option<Arc<MemComponent>>) {
        self.live.publish(Arc::new(ComponentSnapshot {
            generation,
            mem,
            tables: std::iter::once(Arc::clone(&self.base))
                .chain(state.runs.iter().map(|run| Arc::clone(&run.table)))
                .collect(),
        }));
    }

    fn compact(&self, trigger: usize) -> Result<bool> {
        let inputs = {
            let state = self.state.lock().unwrap();
            let l1 = usize::from(state.runs.first().is_some_and(|run| run.level == 1));
            if state.runs.len() - l1 < trigger {
                return Ok(false);
            }
            state.runs[..l1 + trigger]
                .iter()
                .map(|run| (run.generation, run.level, Arc::clone(&run.table)))
                .collect::<Vec<_>>()
        };
        // Only this worker replaces a run prefix. Flushes can append while
        // the merge reads, encodes, fsyncs, and opens the replacement.
        let generation = inputs.last().unwrap().0;
        let path = Run::path(&self.root, 1, generation);
        let tables: Vec<_> = inputs.iter().map(|(_, _, table)| table.as_ref()).collect();
        compact_with_options(&tables, &path, self.options.clone())?;
        let table = Arc::new(Table::open(path, Some(Arc::clone(&self.cache)))?);
        {
            let mut state = self.state.lock().unwrap();
            state.runs.splice(
                ..inputs.len(),
                [Run {
                    generation,
                    level: 1,
                    table,
                }],
            );
            state.stats.compactions += 1;
            let live = self.live.snapshot();
            self.publish(&state, live.generation, live.mem.clone());
        }
        // Readers that pinned the old snapshot still own open file handles.
        for (generation, level, _) in inputs {
            fs::remove_file(Run::path(&self.root, level, generation))?;
        }
        Ok(true)
    }
}

/// One durable writer and, optionally, one asynchronous compactor. The base
/// table is immutable and must be supplied again when opening an existing
/// store. Commit visibility is atomic after WAL fsync.
pub struct SnapshotStore {
    shared: Arc<StoreShared>,
    wal: File,
    generation: usize,
    pending: Vec<Document>,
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
        mut options: TableOptions,
        flush_at: usize,
        l0_compaction_trigger: Option<usize>,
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
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let parsed = name.to_str().and_then(|name| {
                let (level, generation) = name.strip_suffix(".amax")?.split_once('-')?;
                let level = match level {
                    "l0" => 0,
                    "l1" => 1,
                    _ => return None,
                };
                Some((generation.parse::<usize>().ok()?, level))
            });
            if let Some((generation, level)) = parsed {
                files.push((generation, level, entry.path()));
            }
        }
        files.sort_unstable();
        let l1 = files.iter().rposition(|(_, level, _)| *level == 1);
        let runs = files
            .into_iter()
            .skip(l1.unwrap_or(0))
            .map(|(generation, level, path)| {
                Ok(Run {
                    generation,
                    level,
                    table: Arc::new(Table::open(path, Some(Arc::clone(&cache)))?),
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
        let live = Arc::new(LiveComponentStack::new(Arc::new(ComponentSnapshot {
            generation,
            mem: (!pending.is_empty()).then(|| Arc::new(MemComponent::from(pending.as_slice()))),
            tables: std::iter::once(Arc::clone(&base))
                .chain(runs.iter().map(|run| Arc::clone(&run.table)))
                .collect(),
        })));
        options.write_cache = Some(Arc::clone(&cache));
        let peak_disk_runs = 1 + runs.len();
        let shared = Arc::new(StoreShared {
            root: root.to_owned(),
            base,
            live,
            cache,
            options,
            state: Mutex::new(StoreState {
                runs,
                stats: SnapshotStoreStats {
                    peak_disk_runs,
                    ..SnapshotStoreStats::default()
                },
            }),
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
            flush_at,
            failed: false,
            signal,
            worker,
        })
    }

    pub fn live(&self) -> Arc<LiveComponentStack> {
        Arc::clone(&self.shared.live)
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
        self.pending.extend(documents);
        let mem = Arc::new(MemComponent::from(self.pending.as_slice()));
        {
            let state = self.shared.state.lock().unwrap();
            self.shared
                .publish(&state, generation, Some(Arc::clone(&mem)));
        }
        if self.pending.len() >= self.flush_at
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
        let mut state = self.shared.state.lock().unwrap();
        state.runs.push(Run {
            generation,
            level: 0,
            table,
        });
        state.stats.flushes += 1;
        state.stats.peak_disk_runs = state.stats.peak_disk_runs.max(1 + state.runs.len());
        self.shared.publish(&state, generation, None);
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
