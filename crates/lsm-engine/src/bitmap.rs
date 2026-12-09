use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::{Error, Result};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum BitmapConcurrencyMode {
    Lock,
    #[default]
    SideFile,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BitmapStats {
    pub mutations: u64,
    pub lock_waits: u64,
    pub side_mutations: u64,
    pub side_transfers: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct Location {
    pub(crate) table: u64,
    pub(crate) pos: u32,
}

pub(crate) struct Mutation {
    pub(crate) key: Vec<u8>,
    pub(crate) seq: u64,
}

impl Mutation {
    pub(crate) fn invalidates(&self, entry_seq: u64) -> bool {
        self.seq > entry_seq
    }
}

pub(crate) struct DeleteBitmap {
    words: Vec<AtomicU64>,
    dirty: AtomicBool,
}

impl DeleteBitmap {
    pub(crate) fn new(entries: u64) -> Result<Self> {
        let entries = u32::try_from(entries).map_err(|_| Error::Exhausted)?;
        Ok(Self {
            words: (0..entries.div_ceil(64))
                .map(|_| AtomicU64::new(0))
                .collect(),
            dirty: AtomicBool::new(true),
        })
    }

    pub(crate) fn snapshot(&self) -> Vec<u64> {
        self.words
            .iter()
            .map(|word| word.load(Ordering::Acquire))
            .collect()
    }

    pub(crate) fn word(&self, index: usize) -> u64 {
        self.words
            .get(index)
            .map_or(0, |word| word.load(Ordering::Acquire))
    }

    pub(crate) fn contains(&self, pos: u32) -> bool {
        self.words[pos as usize / 64].load(Ordering::Acquire) & (1 << (pos % 64)) != 0
    }

    pub(crate) fn mark(&self, pos: u32) -> bool {
        let mask = 1 << (pos % 64);
        let changed = self.words[pos as usize / 64].fetch_or(mask, Ordering::Release) & mask == 0;
        if changed {
            self.dirty.store(true, Ordering::Relaxed);
        }
        changed
    }

    pub(crate) fn save(&self, sst: &Path, entries: u64) -> Result<()> {
        if !self.dirty.load(Ordering::Relaxed) {
            return Ok(());
        }
        let mut bytes = b"ASTRBM01".to_vec();
        bytes.extend_from_slice(&entries.to_le_bytes());
        for word in &self.words {
            bytes.extend_from_slice(&word.load(Ordering::Acquire).to_le_bytes());
        }
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
        let temp = sst.with_extension("bmap.tmp");
        let mut file = File::create(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(temp, sst.with_extension("bmap"))?;
        self.dirty.store(false, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn validate_checkpoint(&self, sst: &Path, entries: u64) -> Result<()> {
        let bytes = match fs::read(sst.with_extension("bmap")) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        if bytes.len() != 20 + 8 * self.words.len()
            || &bytes[..8] != b"ASTRBM01"
            || bytes[8..16] != entries.to_le_bytes()
            || bytes[bytes.len() - 4..] != crc32fast::hash(&bytes[..bytes.len() - 4]).to_le_bytes()
        {
            return Ok(());
        }
        let matches = self
            .words
            .iter()
            .zip(bytes[16..bytes.len() - 4].as_chunks::<8>().0)
            .all(|(word, raw)| word.load(Ordering::Acquire).to_le_bytes() == *raw);
        if matches {
            self.dirty.store(false, Ordering::Relaxed);
        }
        Ok(())
    }
}

pub(crate) fn is_deleted(words: &[u64], pos: u32) -> bool {
    words[pos as usize / 64] & (1 << (pos % 64)) != 0
}

pub(crate) fn sidecar(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.bmap"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_never_erases_an_equal_or_newer_version() {
        let mutation = Mutation {
            key: b"key".to_vec(),
            seq: 91,
        };
        assert!(mutation.invalidates(90));
        assert!(!mutation.invalidates(91));
        assert!(!mutation.invalidates(92));
    }

    #[test]
    fn concurrent_sets_are_monotonic_across_word_boundaries() {
        let bitmap = DeleteBitmap::new(131).unwrap();
        std::thread::scope(|scope| {
            for offset in 0..4 {
                let bitmap = &bitmap;
                scope.spawn(move || {
                    for pos in (offset..131).step_by(4) {
                        if pos % 3 == 0 {
                            assert!(bitmap.mark(pos));
                            assert!(!bitmap.mark(pos));
                        }
                    }
                });
            }
        });
        for pos in 0..131 {
            assert_eq!(bitmap.contains(pos), pos % 3 == 0);
        }
    }
}
