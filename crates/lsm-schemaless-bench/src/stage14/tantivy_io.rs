use std::collections::HashMap;
use std::fs;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::Deserialize;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    AntiCallToken, Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, TerminatingWrite,
    WatchCallback, WatchHandle, WritePtr,
};

use crate::Result;

#[derive(Clone, Debug)]
pub(super) struct MeasuredDirectory {
    inner: MmapDirectory,
    writes: Arc<Mutex<Writes>>,
}

#[derive(Debug, Default)]
struct Writes {
    new_file_bytes: u64,
    atomic_bytes: u64,
    last_commit_opstamp: u64,
    commits: usize,
    merges: usize,
    files: HashMap<PathBuf, u64>,
}

#[derive(Debug)]
pub(super) struct WriteTotals {
    pub bytes: u64,
    pub commits: usize,
    pub merges: usize,
}

#[derive(Deserialize)]
struct Meta {
    opstamp: u64,
}

impl MeasuredDirectory {
    pub fn open(path: &Path) -> Result<Self> {
        let inner = MmapDirectory::open(path)?;
        let meta: Meta = serde_json::from_slice(&inner.atomic_read(Path::new("meta.json"))?)?;
        Ok(Self {
            inner,
            writes: Arc::new(Mutex::new(Writes {
                last_commit_opstamp: meta.opstamp,
                ..Writes::default()
            })),
        })
    }

    pub fn totals(&self) -> WriteTotals {
        let writes = self.writes.lock().unwrap();
        WriteTotals {
            bytes: writes.new_file_bytes + writes.atomic_bytes,
            commits: writes.commits,
            merges: writes.merges,
        }
    }

    // Cross-check surviving output files against logical file lengths. The
    // counters also retain files already deleted by a racing background merge.
    pub fn audit_files(&self, path: &Path) -> Result<()> {
        let writes = self.writes.lock().unwrap();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            if let Some(bytes) = writes.files.get(Path::new(&entry.file_name()))
                && entry.metadata()?.len() != *bytes
            {
                return Err("Tantivy metered output disagrees with settled file size".into());
            }
        }
        Ok(())
    }
}

struct MeteredWriter {
    inner: WritePtr,
    path: PathBuf,
    writes: Arc<Mutex<Writes>>,
    bytes: u64,
}

impl Write for MeteredWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl TerminatingWrite for MeteredWriter {
    fn terminate_ref(&mut self, token: AntiCallToken) -> io::Result<()> {
        self.inner.terminate_ref(token)?;
        let mut writes = self.writes.lock().unwrap();
        writes.new_file_bytes += self.bytes;
        writes.files.insert(self.path.clone(), self.bytes);
        Ok(())
    }
}

impl Directory for MeasuredDirectory {
    fn get_file_handle(
        &self,
        path: &Path,
    ) -> std::result::Result<Arc<dyn FileHandle>, OpenReadError> {
        self.inner.get_file_handle(path)
    }

    fn exists(&self, path: &Path) -> std::result::Result<bool, OpenReadError> {
        self.inner.exists(path)
    }

    fn delete(&self, path: &Path) -> std::result::Result<(), DeleteError> {
        self.inner.delete(path)
    }

    fn open_write(&self, path: &Path) -> std::result::Result<WritePtr, OpenWriteError> {
        Ok(BufWriter::with_capacity(
            0,
            Box::new(MeteredWriter {
                inner: self.inner.open_write(path)?,
                writes: Arc::clone(&self.writes),
                path: path.to_owned(),
                bytes: 0,
            }),
        ))
    }

    fn atomic_read(&self, path: &Path) -> std::result::Result<Vec<u8>, OpenReadError> {
        self.inner.atomic_read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let meta = (path == Path::new("meta.json"))
            .then(|| serde_json::from_slice::<Meta>(data))
            .transpose()?;
        self.inner.atomic_write(path, data)?;
        let mut writes = self.writes.lock().unwrap();
        writes.atomic_bytes += data.len() as u64;
        if let Some(meta) = meta {
            // Tantivy publishes committed merges with the previous commit's
            // opstamp. User commits always advance the opstamp.
            if meta.opstamp == writes.last_commit_opstamp {
                writes.merges += 1;
            } else {
                writes.commits += 1;
                writes.last_commit_opstamp = meta.opstamp;
            }
        }
        Ok(())
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.inner.sync_directory()
    }

    fn acquire_lock(&self, lock: &Lock) -> std::result::Result<DirectoryLock, LockError> {
        self.inner.acquire_lock(lock)
    }

    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(callback)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stage14::Scratch;

    #[test]
    fn directory_counts_deleted_outputs_and_full_atomic_rewrites() -> Result<()> {
        let root = Scratch::new(&std::env::temp_dir())?;
        let meta = Path::new("meta.json");
        fs::write(root.0.join(meta), br#"{"opstamp":3}"#)?;
        let directory = MeasuredDirectory::open(&root.0)?;
        let part = Path::new("segment.idx");
        let mut writer = directory.open_write(part)?;
        writer.write_all(&[42; 100_000])?;
        writer.terminate()?;
        directory.clone().delete(part)?;
        directory.atomic_write(meta, br#"{"opstamp":4}"#)?;
        directory.atomic_write(meta, br#"{"opstamp":4}"#)?;
        let totals = directory.totals();
        assert_eq!(
            (totals.bytes, totals.commits, totals.merges),
            (100_026, 1, 1)
        );
        directory.audit_files(&root.0)
    }
}
