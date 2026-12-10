//! Positioned object reads and a bounded disk cache for immutable AMAX objects.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use lru::LruCache;
use parking_lot::{Mutex, RwLock};
use xxhash_rust::xxh3::xxh3_128;

use crate::{Error, Result};

pub trait BlobStore: Send + Sync {
    fn put(&self, key: &str, data: &[u8]) -> Result<()>;

    fn put_file(&self, key: &str, path: &Path) -> Result<()> {
        self.put(key, &fs::read(path)?)
    }

    /// Write-class requests required for a successful file upload.
    fn put_file_request_count(&self, _bytes: u64) -> u64 {
        1
    }

    fn get(&self, key: &str) -> Result<Vec<u8>>;
    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>>;
    fn head_len(&self, key: &str) -> Result<u64>;
    fn delete(&self, key: &str) -> Result<()>;
    fn exists(&self, key: &str) -> Result<bool>;
}

const TEMP_PREFIX: &str = ".blob-tmp-";

pub struct LocalFsBlobStore {
    root: PathBuf,
}

impl LocalFsBlobStore {
    pub fn new(root: impl AsRef<Path>) -> Result<Self> {
        fs::create_dir_all(root.as_ref())?;
        Ok(Self {
            root: root.as_ref().canonicalize()?,
        })
    }

    fn path(&self, key: &str) -> Result<PathBuf> {
        let mut path = self.root.clone();
        for part in key.split('/') {
            if part.is_empty()
                || matches!(part, "." | "..")
                || part.starts_with(TEMP_PREFIX)
                || part.contains(['\\', '\0'])
            {
                return Err(Error::InvalidConfig("invalid relative blob key"));
            }
            path.push(part);
        }
        // Refuse pre-existing symlinks at any depth within the object root.
        let mut part_path = self.root.clone();
        for part in key.split('/') {
            part_path.push(part);
            match fs::symlink_metadata(&part_path) {
                Ok(meta) if meta.is_symlink() => {
                    return Err(Error::InvalidConfig("symlink in local blob key"));
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(path)
    }
}

impl BlobStore for LocalFsBlobStore {
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        let path = self.path(key)?;
        fs::create_dir_all(path.parent().unwrap())?;
        atomic_write(&path, data, true)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        Ok(fs::read(self.path(key)?)?)
    }

    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let file = File::open(self.path(key)?)?;
        let end = offset.checked_add(len as u64).ok_or(Error::Exhausted)?;
        if end > file.metadata()?.len() {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
        let mut bytes = vec![0; len];
        file.read_exact_at(&mut bytes, offset)?;
        Ok(bytes)
    }

    fn head_len(&self, key: &str) -> Result<u64> {
        Ok(File::open(self.path(key)?)?.metadata()?.len())
    }

    fn delete(&self, key: &str) -> Result<()> {
        remove_if_present(&self.path(key)?)
    }

    fn exists(&self, key: &str) -> Result<bool> {
        match fs::metadata(self.path(key)?) {
            Ok(meta) => Ok(meta.is_file()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}

fn atomic_write(path: &Path, data: &[u8], durable: bool) -> Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let (temp, mut file) = loop {
        let id = NEXT.fetch_add(1, Relaxed);
        let temp = path.with_file_name(format!("{TEMP_PREFIX}{}-{id}", std::process::id()));
        match OpenOptions::new().write(true).create_new(true).open(&temp) {
            Ok(file) => break (temp, file),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
    };
    let result = (|| {
        file.write_all(data)?;
        if durable {
            file.sync_all()?;
        }
        fs::rename(&temp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    Ok(result?)
}

fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => Ok(result?),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NvmeCachePolicy {
    All,
    Selective { max_admit_bytes: usize },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NvmeCacheStats {
    pub nvme_hits: u64,
    pub nvme_misses: u64,
    pub nvme_hit_bytes: u64,
    pub nvme_miss_bytes: u64,
    pub nvme_evictions: u64,
    pub nvme_used_bytes: u64,
    pub nvme_bypassed_calls: u64,
    pub nvme_bypassed_bytes: u64,
}

#[derive(Default)]
struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
    hit_bytes: AtomicU64,
    miss_bytes: AtomicU64,
    evictions: AtomicU64,
    used_bytes: AtomicU64,
    bypassed_calls: AtomicU64,
    bypassed_bytes: AtomicU64,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct CacheKey {
    object: u128,
    range: Option<(u64, usize)>,
    metadata: bool,
}

impl CacheKey {
    fn name(self) -> String {
        let kind = if self.metadata { 'm' } else { 'd' };
        let mut name = format!("{kind}-{:032x}", self.object);
        if let Some((offset, len)) = self.range {
            name.push_str(&format!("-{offset}-{len}"));
        }
        name
    }

    fn parse(name: &str) -> Option<Self> {
        let mut parts = name.split('-');
        let metadata = match parts.next()? {
            "m" => true,
            "d" => false,
            _ => return None,
        };
        let object = u128::from_str_radix(parts.next()?, 16).ok()?;
        let range = match parts.next() {
            Some(offset) => Some((offset.parse().ok()?, parts.next()?.parse().ok()?)),
            None => None,
        };
        let key = Self {
            object,
            range,
            metadata,
        };
        (key.name() == name).then_some(key)
    }
}

struct CacheState {
    data: LruCache<CacheKey, u64>,
    pinned: LruCache<CacheKey, u64>,
    ghosts: LruCache<CacheKey, ()>,
    used: u64,
}

impl CacheState {
    fn entries(&mut self, key: CacheKey, policy: NvmeCachePolicy) -> &mut LruCache<CacheKey, u64> {
        if key.metadata && matches!(policy, NvmeCachePolicy::Selective { .. }) {
            &mut self.pinned
        } else {
            &mut self.data
        }
    }
}

/// Disk-backed cache for one backing-store namespace. A directory may be reused
/// after closing the cache. Its owner must use a fresh directory when switching
/// backing stores. Mutable objects shared across nodes should be read from the
/// backing store so that their bytes are never served from a stale local copy.
///
/// An oversized or one-touch rejection counts as both a miss and a bypass.
/// Byte counters count successful reads. Evictions count budget pressure,
/// while explicit writes/deletes just invalidate the affected entries.
pub struct NvmeColumnCache {
    inner: Arc<dyn BlobStore>,
    dir: PathBuf,
    _directory_lock: File,
    max_bytes: u64,
    policy: NvmeCachePolicy,
    state: Mutex<CacheState>,
    mutations: [RwLock<()>; 64],
    counts: Counters,
}

impl NvmeColumnCache {
    pub fn new(
        inner: Arc<dyn BlobStore>,
        cache_dir: impl AsRef<Path>,
        max_bytes: usize,
        policy: NvmeCachePolicy,
    ) -> Result<Self> {
        let dir = cache_dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let directory_lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(".cache-lock"))?;
        match directory_lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(Error::Locked(dir)),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        let cache = Self {
            inner,
            dir,
            _directory_lock: directory_lock,
            max_bytes: max_bytes as u64,
            policy,
            state: Mutex::new(CacheState {
                data: LruCache::unbounded(),
                pinned: LruCache::unbounded(),
                ghosts: LruCache::new(std::num::NonZeroUsize::new(8192).unwrap()),
                used: 0,
            }),
            mutations: std::array::from_fn(|_| RwLock::new(())),
            counts: Counters::default(),
        };
        cache.restore()?;
        Ok(cache)
    }

    pub fn stats(&self) -> NvmeCacheStats {
        let c = &self.counts;
        NvmeCacheStats {
            nvme_hits: c.hits.load(Relaxed),
            nvme_misses: c.misses.load(Relaxed),
            nvme_hit_bytes: c.hit_bytes.load(Relaxed),
            nvme_miss_bytes: c.miss_bytes.load(Relaxed),
            nvme_evictions: c.evictions.load(Relaxed),
            nvme_used_bytes: c.used_bytes.load(Relaxed),
            nvme_bypassed_calls: c.bypassed_calls.load(Relaxed),
            nvme_bypassed_bytes: c.bypassed_bytes.load(Relaxed),
        }
    }

    /// Reset cumulative counters between measurement windows.
    pub fn reset_stats(&self) {
        let c = &self.counts;
        for counter in [
            &c.hits,
            &c.misses,
            &c.hit_bytes,
            &c.miss_bytes,
            &c.evictions,
            &c.bypassed_calls,
            &c.bypassed_bytes,
        ] {
            counter.store(0, Relaxed);
        }
    }

    fn restore(&self) -> Result<()> {
        let mut files = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.starts_with(TEMP_PREFIX) {
                remove_if_present(&entry.path())?;
            } else if let Some(key) = CacheKey::parse(name) {
                let meta = entry.metadata()?;
                files.push((meta.modified()?, key, meta.len()));
            }
        }
        // At startup, use the age of the persisted files to seed recency.
        files.sort_by_key(|entry| entry.0);
        let mut state = self.state.lock();
        for (_, key, bytes) in files {
            if key.range.is_some_and(|(_, len)| len as u64 != bytes) || !self.fits(key, bytes) {
                remove_if_present(&self.dir.join(key.name()))?;
                continue;
            }
            state.entries(key, self.policy).put(key, bytes);
            state.used += bytes;
        }
        self.make_room(&mut state, 0, true)?;
        self.counts.used_bytes.store(state.used, Relaxed);
        self.reset_stats();
        Ok(())
    }

    fn fits(&self, key: CacheKey, bytes: u64) -> bool {
        bytes != 0
            && bytes <= self.max_bytes
            && (key.metadata
                || match self.policy {
                    NvmeCachePolicy::All => true,
                    NvmeCachePolicy::Selective { max_admit_bytes } => {
                        bytes <= max_admit_bytes as u64
                    }
                })
    }

    fn make_room(&self, state: &mut CacheState, bytes: u64, pin: bool) -> Result<bool> {
        if !pin && state.used > self.max_bytes - bytes {
            let pinned_bytes = state.pinned.iter().map(|(_, &size)| size).sum::<u64>();
            if pinned_bytes > self.max_bytes - bytes {
                return Ok(false);
            }
        }
        while state.used > self.max_bytes - bytes {
            let pinned = state.data.is_empty();
            let entries = if pinned {
                &mut state.pinned
            } else {
                &mut state.data
            };
            let (&key, &size) = entries.peek_lru().unwrap();
            remove_if_present(&self.dir.join(key.name()))?;
            entries.pop_lru();
            state.used -= size;
            self.counts.used_bytes.store(state.used, Relaxed);
            self.counts.evictions.fetch_add(1, Relaxed);
        }
        Ok(true)
    }

    fn read(&self, key: &str, range: Option<(u64, usize)>) -> Result<Vec<u8>> {
        let id = CacheKey {
            object: xxh3_128(key.as_bytes()),
            range,
            metadata: [".meta", ".bmap", ".json", ".flt"]
                .iter()
                .any(|ext| key.ends_with(ext)),
        };
        let _read = self.mutations[id.object as usize % self.mutations.len()].read();
        let path = self.dir.join(id.name());
        // Opening the file while it is indexed pins the inode through any
        // concurrent eviction. Disk reads and backing requests run unlocked.
        let cached = {
            let mut state = self.state.lock();
            let entries = state.entries(id, self.policy);
            if let Some(&size) = entries.get(&id) {
                match File::open(&path) {
                    Ok(file) => Some((file, size)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        entries.pop(&id);
                        state.used -= size;
                        self.counts.used_bytes.store(state.used, Relaxed);
                        None
                    }
                    Err(e) => return Err(e.into()),
                }
            } else {
                None
            }
        };
        if let Some((mut file, size)) = cached {
            let mut data = Vec::with_capacity(size as usize);
            file.read_to_end(&mut data)?;
            if data.len() as u64 != size {
                return Err(crate::error::corrupt("NVMe cached range length"));
            }
            self.counts.hits.fetch_add(1, Relaxed);
            self.counts.hit_bytes.fetch_add(size, Relaxed);
            return Ok(data);
        }

        self.counts.misses.fetch_add(1, Relaxed);
        let data = match range {
            Some((offset, len)) => {
                let data = self.inner.get_range(key, offset, len)?;
                if data.len() != len {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                }
                data
            }
            None => self.inner.get(key)?,
        };
        let size = data.len() as u64;
        self.counts.miss_bytes.fetch_add(size, Relaxed);
        if !self.admit(id, &path, &data)? {
            self.counts.bypassed_calls.fetch_add(1, Relaxed);
            self.counts.bypassed_bytes.fetch_add(size, Relaxed);
        }
        Ok(data)
    }

    fn admit(&self, key: CacheKey, path: &Path, data: &[u8]) -> Result<bool> {
        let bytes = data.len() as u64;
        if !self.fits(key, bytes) {
            return Ok(false);
        }
        let mut state = self.state.lock();
        if state.entries(key, self.policy).get(&key).is_some() {
            return Ok(true);
        }
        let selective = matches!(self.policy, NvmeCachePolicy::Selective { .. });
        let pinned = selective && key.metadata;
        if selective && !pinned {
            let seen = state.ghosts.pop(&key).is_some();
            let threshold = self.max_bytes - self.max_bytes.div_ceil(5);
            if !seen && (state.used > threshold || state.used > self.max_bytes - bytes) {
                state.ghosts.put(key, ());
                return Ok(false);
            }
        }
        if !self.make_room(&mut state, bytes, pinned)? {
            return Ok(false);
        }
        atomic_write(path, data, false)?;
        state.entries(key, self.policy).put(key, bytes);
        state.used += bytes;
        self.counts.used_bytes.store(state.used, Relaxed);
        Ok(true)
    }

    fn mutate(&self, key: &str, write: impl FnOnce() -> Result<()>) -> Result<()> {
        let object = xxh3_128(key.as_bytes());
        let _write = self.mutations[object as usize % self.mutations.len()].write();
        {
            let mut state = self.state.lock();
            let keys: Vec<_> = state
                .data
                .iter()
                .chain(state.pinned.iter())
                .map(|(&key, _)| key)
                .chain(state.ghosts.iter().map(|(&key, _)| key))
                .filter(|key| key.object == object)
                .collect();
            for key in keys {
                state.ghosts.pop(&key);
                if let Some(&bytes) = state.entries(key, self.policy).peek(&key) {
                    remove_if_present(&self.dir.join(key.name()))?;
                    state.entries(key, self.policy).pop(&key);
                    state.used -= bytes;
                    self.counts.used_bytes.store(state.used, Relaxed);
                }
            }
        }
        write()
    }
}

impl BlobStore for NvmeColumnCache {
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.mutate(key, || self.inner.put(key, data))
    }

    fn put_file(&self, key: &str, path: &Path) -> Result<()> {
        self.mutate(key, || self.inner.put_file(key, path))
    }

    fn put_file_request_count(&self, bytes: u64) -> u64 {
        self.inner.put_file_request_count(bytes)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.read(key, None)
    }

    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.read(key, Some((offset, len)))
    }

    fn head_len(&self, key: &str) -> Result<u64> {
        self.inner.head_len(key)
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.mutate(key, || self.inner.delete(key))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        self.inner.exists(key)
    }
}
