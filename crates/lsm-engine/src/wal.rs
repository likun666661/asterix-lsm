use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::error::corrupt;
use crate::filter::Zone;
use crate::format::{Decoder, HEADER, Tail, put_bytes, replay, sync_dir, write_frame};
use crate::memtable::{DraftBatch, Entry, MemTable, STAGING_BYTES, STAGING_ROWS, entry_zone};
use crate::{EngineConfig, Error, Result};

pub(crate) struct Wal {
    pub(crate) id: u64,
    pub(crate) bytes: usize,
    file: File,
    record: Vec<u8>,
    dirty: bool,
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
            bytes: 0,
            file,
            record: Vec::new(),
            dirty: false,
        })
    }

    pub(crate) fn recover(
        dir: &Path,
        id: u64,
        last_seq: &mut u64,
        newest: bool,
        config: &EngineConfig,
    ) -> Result<(Self, MemTable)> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path(dir, id))?;
        let mut table = MemTable::default();
        let bitmap = config.bitmap_concurrency.is_some();
        let seal = |table: &mut MemTable| -> Result<()> {
            if !table.staging.entries.is_empty() {
                let draft =
                    DraftBatch::new(table.staging.entries.clone(), table.staging.zone, config)?;
                table.seal(draft.finish());
            }
            Ok(())
        };
        let tail = if newest { Tail::Wal } else { Tail::Strict };
        let mut dirty = false;
        replay(&mut file, tail, |payload| {
            dirty = true;
            if let Some(batch) = payload.strip_prefix(&0u64.to_le_bytes()) {
                let mut input = Decoder::new(batch);
                let count = input.u32()?;
                if count == 0 {
                    return Err(corrupt("empty WAL batch"));
                }
                let mut entries = Vec::new();
                let mut zone = Zone::Empty;
                for _ in 0..count {
                    let (entry, old_filter) = replay_entry(input.bytes()?, last_seq)?;
                    zone.union(entry_zone(&entry, old_filter, bitmap));
                    entries.push(entry);
                }
                input.finish()?;
                table.add_batch(DraftBatch::new(entries, zone, config)?.finish());
            } else {
                let (entry, old_filter) = replay_entry(payload, last_seq)?;
                let zone = entry_zone(&entry, old_filter, bitmap);
                let bytes = entry.memory_size();
                if table.staging.bytes + bytes > STAGING_BYTES {
                    seal(&mut table)?;
                }
                if bytes >= STAGING_BYTES {
                    table.add_batch(DraftBatch::new(vec![entry], zone, config)?.finish());
                } else {
                    table.stage(entry, zone);
                    if table.staging.entries.len() == STAGING_ROWS
                        || table.staging.bytes == STAGING_BYTES
                    {
                        seal(&mut table)?;
                    }
                }
            }
            Ok(())
        })?;
        seal(&mut table)?;
        Ok((
            Self {
                id,
                bytes: file.metadata()?.len() as usize,
                file,
                record: Vec::new(),
                dirty,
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
        encode_entry(&mut self.record, entry, old_filter);
        self.dirty = true;
        write_frame(&mut self.file, &self.record)?;
        self.bytes += HEADER + self.record.len();
        if sync {
            self.sync()?;
        }
        Ok(())
    }

    /// One CRC-protected frame is the commit unit. A torn frame can never
    /// replay a prefix of this group.
    pub(crate) fn append_batch(
        &mut self,
        entries: &[Entry],
        old_filters: impl IntoIterator<Item = Option<i64>>,
    ) -> Result<()> {
        self.record.clear();
        self.record.extend_from_slice(&0u64.to_le_bytes());
        self.record.extend_from_slice(
            &u32::try_from(entries.len())
                .map_err(|_| Error::Exhausted)?
                .to_le_bytes(),
        );
        for (entry, old_filter) in entries.iter().zip(old_filters) {
            let offset = self.record.len();
            self.record.extend_from_slice(&[0; 4]);
            encode_entry(&mut self.record, entry, old_filter);
            let length = (self.record.len() - offset - 4) as u32;
            self.record[offset..offset + 4].copy_from_slice(&length.to_le_bytes());
        }
        self.dirty = true;
        write_frame(&mut self.file, &self.record)?;
        self.bytes += HEADER + self.record.len();
        self.sync()
    }

    pub(crate) fn sync(&mut self) -> Result<()> {
        if self.dirty {
            self.file.flush()?;
            self.file.sync_data()?;
            self.dirty = false;
        }
        Ok(())
    }
}

fn encode_entry(out: &mut Vec<u8>, entry: &Entry, old_filter: Option<i64>) {
    out.extend_from_slice(&entry.seq.to_le_bytes());
    out.push(
        u8::from(entry.value.is_some())
            | (u8::from(entry.filter.is_some()) << 1)
            | (u8::from(old_filter.is_some()) << 2),
    );
    put_bytes(out, &entry.key);
    if let Some(value) = &entry.value {
        put_bytes(out, value);
    }
    for filter in [entry.filter, old_filter].into_iter().flatten() {
        out.extend_from_slice(&filter.to_le_bytes());
    }
}

fn replay_entry(payload: &[u8], last_seq: &mut u64) -> Result<(Entry, Option<i64>)> {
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
    *last_seq = seq;
    Ok((
        Entry {
            key,
            seq,
            value,
            filter,
        },
        old_filter,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, SeekFrom};

    #[test]
    fn torn_batch_recovers_all_or_none() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 1).unwrap();
        let entry = |seq| Entry {
            key: vec![seq as u8],
            seq,
            value: Some(vec![seq as u8]),
            filter: None,
        };
        wal.append(&entry(1), None, true).unwrap();
        let prefix = wal.file.stream_position().unwrap() as usize;
        let batch = [entry(2), entry(3)];
        wal.append_batch(&batch, [None; 2]).unwrap();
        drop(wal);
        let file = path(dir.path(), 1);
        let bytes = std::fs::read(&file).unwrap();
        for end in prefix..=bytes.len() {
            std::fs::write(&file, &bytes[..end]).unwrap();
            let mut seq = 0;
            let (mut wal, table) =
                Wal::recover(dir.path(), 1, &mut seq, true, &EngineConfig::default()).unwrap();
            if end == bytes.len() {
                assert_eq!(seq, 3);
                assert_eq!(table.get(&[2]), Some(&entry(2)));
                assert_eq!(table.get(&[3]), Some(&entry(3)));
            } else {
                assert_eq!(seq, 1);
                assert!(table.get(&[2]).is_none());
                wal.append_batch(&batch, [None; 2]).unwrap();
                assert_eq!(std::fs::read(&file).unwrap(), bytes);
            }
        }
    }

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
            let (mut wal, table) =
                Wal::recover(dir.path(), 1, &mut 0, true, &EngineConfig::default()).unwrap();
            assert_eq!(table.get(b"a"), Some(&first));
            assert_eq!(table.get(b"b"), None);
            wal.append(&second, None, true).unwrap();
            let (_, table) =
                Wal::recover(dir.path(), 1, &mut 0, true, &EngineConfig::default()).unwrap();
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
        assert!(Wal::recover(dir.path(), 1, &mut 0, false, &EngineConfig::default()).is_err());
        let (mut wal, _) =
            Wal::recover(dir.path(), 1, &mut 0, true, &EngineConfig::default()).unwrap();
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
        assert!(Wal::recover(dir.path(), 1, &mut 0, true, &EngineConfig::default()).is_err());
    }
}
