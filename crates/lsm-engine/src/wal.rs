use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::Result;
use crate::error::corrupt;
use crate::format::{Decoder, Tail, put_bytes, replay, sync_dir, write_frame};
use crate::memtable::{Entry, MemTable};

pub(crate) struct Wal {
    pub(crate) id: u64,
    file: File,
    record: Vec<u8>,
}

pub(crate) fn path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.wal"))
}

impl Wal {
    pub(crate) fn create(dir: &Path, id: u64) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path(dir, id))?;
        file.sync_all()?;
        sync_dir(dir)?;
        Ok(Self {
            id,
            file,
            record: Vec::new(),
        })
    }

    pub(crate) fn recover(
        dir: &Path,
        id: u64,
        last_seq: &mut u64,
        newest: bool,
        bitmap: bool,
    ) -> Result<(Self, MemTable)> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path(dir, id))?;
        let mut table = MemTable::default();
        let tail = if newest { Tail::Wal } else { Tail::Strict };
        replay(&mut file, tail, |payload| {
            let mut input = Decoder::new(payload);
            let seq = input.u64()?;
            if seq <= *last_seq {
                return Err(corrupt("WAL sequence is not increasing"));
            }
            let kind = input.u8()?;
            let key = input.bytes()?.to_vec();
            let value = match kind & 1 {
                0 => None,
                1 => Some(input.bytes()?.to_vec()),
                _ => unreachable!(),
            };
            if kind & !7 != 0 {
                return Err(corrupt("unknown WAL operation"));
            }
            let mut optional_filter = |flag| {
                (kind & flag != 0)
                    .then(|| input.u64().map(|raw| raw as i64))
                    .transpose()
            };
            let filter = optional_filter(2)?;
            let old_filter = optional_filter(4)?;
            input.finish()?;
            table.insert(
                Entry {
                    key,
                    seq,
                    value,
                    filter,
                },
                old_filter,
                bitmap,
            );
            *last_seq = seq;
            Ok(())
        })?;
        Ok((
            Self {
                id,
                file,
                record: Vec::new(),
            },
            table,
        ))
    }

    pub(crate) fn append(
        &mut self,
        entry: &Entry,
        old_filter: Option<i64>,
        sync: bool,
    ) -> Result<()> {
        self.record.clear();
        self.record.extend_from_slice(&entry.seq.to_le_bytes());
        self.record.push(
            u8::from(entry.value.is_some())
                | (u8::from(entry.filter.is_some()) << 1)
                | (u8::from(old_filter.is_some()) << 2),
        );
        put_bytes(&mut self.record, &entry.key);
        if let Some(value) = &entry.value {
            put_bytes(&mut self.record, value);
        }
        for filter in [entry.filter, old_filter].into_iter().flatten() {
            self.record.extend_from_slice(&filter.to_le_bytes());
        }
        write_frame(&mut self.file, &self.record)?;
        if sync {
            self.sync()?;
        }
        Ok(())
    }

    pub(crate) fn sync(&mut self) -> Result<()> {
        self.file.flush()?;
        self.file.sync_data()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, SeekFrom};

    #[test]
    fn recover_every_truncation_then_append() {
        for cut in 0..31 {
            let dir = tempfile::tempdir().unwrap();
            let mut wal = Wal::create(dir.path(), 1).unwrap();
            let first = Entry {
                seq: 1,
                key: b"a".to_vec(),
                value: None,
                filter: None,
            };
            let second = Entry {
                seq: 2,
                key: b"b".to_vec(),
                value: Some(b"x".to_vec()),
                filter: None,
            };
            wal.append(&first, None, true).unwrap();
            let boundary = wal.file.stream_position().unwrap();
            wal.append(&second, None, true).unwrap();
            assert_eq!(wal.file.stream_position().unwrap() - boundary, 31);
            wal.file.set_len(boundary + cut).unwrap();
            drop(wal);
            let (mut wal, table) = Wal::recover(dir.path(), 1, &mut 0, true, false).unwrap();
            assert_eq!(table.get(b"a"), Some(&first));
            assert_eq!(table.get(b"b"), None);
            wal.append(&second, None, true).unwrap();
            let (_, table) = Wal::recover(dir.path(), 1, &mut 0, true, false).unwrap();
            assert_eq!(table.get(b"b"), Some(&second));
        }
    }

    #[test]
    fn rejects_corrupt_interior_but_recovers_corrupt_tail() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 1).unwrap();
        for seq in [1, 2] {
            wal.append(
                &Entry {
                    key: vec![seq as u8],
                    seq,
                    value: None,
                    filter: None,
                },
                None,
                true,
            )
            .unwrap();
        }
        let end = wal.file.stream_position().unwrap();
        wal.file.seek(SeekFrom::End(-1)).unwrap();
        wal.file.write_all(&[99]).unwrap();
        drop(wal);
        assert!(Wal::recover(dir.path(), 1, &mut 0, false, false).is_err());
        let (mut wal, _) = Wal::recover(dir.path(), 1, &mut 0, true, false).unwrap();
        assert_eq!(wal.file.stream_position().unwrap(), end / 2);
        wal.append(
            &Entry {
                key: vec![2],
                seq: 2,
                value: None,
                filter: None,
            },
            None,
            true,
        )
        .unwrap();
        wal.file.seek(SeekFrom::Start(end / 2 - 1)).unwrap();
        wal.file.write_all(&[88]).unwrap();
        assert!(Wal::recover(dir.path(), 1, &mut 0, true, false).is_err());
    }
}
