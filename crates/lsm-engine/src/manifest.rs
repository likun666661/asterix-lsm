use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::path::Path;

use crate::Result;
use crate::error::corrupt;
use crate::format::{Decoder, Tail, replay, sync_dir, write_frame};
use crate::sstable::TableMeta;

const NAME: &str = "MANIFEST";
const EDIT_VERSION: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Watermark {
    pub(crate) next_file_id: u64,
    pub(crate) flushed_wal: u64,
    pub(crate) flushed_seq: u64,
}

impl Default for Watermark {
    fn default() -> Self {
        Self {
            next_file_id: 1,
            flushed_wal: 0,
            flushed_seq: 0,
        }
    }
}

pub(crate) struct VersionEdit {
    pub(crate) added: Vec<(usize, TableMeta)>,
    pub(crate) removed: Vec<(usize, u64)>,
    pub(crate) watermark: Watermark,
}

impl VersionEdit {
    fn encode(&self) -> Vec<u8> {
        let mut out = vec![EDIT_VERSION];
        out.extend_from_slice(&self.watermark.next_file_id.to_le_bytes());
        out.extend_from_slice(&self.watermark.flushed_wal.to_le_bytes());
        out.extend_from_slice(&self.watermark.flushed_seq.to_le_bytes());
        out.extend_from_slice(&(self.removed.len() as u32).to_le_bytes());
        for (level, id) in &self.removed {
            out.push(*level as u8);
            out.extend_from_slice(&id.to_le_bytes());
        }
        out.extend_from_slice(&(self.added.len() as u32).to_le_bytes());
        for (level, meta) in &self.added {
            out.push(*level as u8);
            meta.encode(&mut out);
        }
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Decoder::new(bytes);
        let version = input.u8()?;
        if !matches!(version, 1 | EDIT_VERSION) {
            return Err(corrupt("unsupported manifest edit version"));
        }
        let watermark = Watermark {
            next_file_id: input.u64()?,
            flushed_wal: input.u64()?,
            flushed_seq: input.u64()?,
        };
        let mut removed = Vec::new();
        for _ in 0..input.u32()? {
            removed.push((input.u8()? as usize, input.u64()?));
        }
        let mut added = Vec::new();
        for _ in 0..input.u32()? {
            added.push((
                input.u8()? as usize,
                TableMeta::decode(&mut input, version >= 2)?,
            ));
        }
        input.finish()?;
        Ok(Self {
            added,
            removed,
            watermark,
        })
    }
}

#[derive(Default)]
pub(crate) struct Catalog {
    pub(crate) tables: BTreeMap<u64, (usize, TableMeta)>,
    pub(crate) watermark: Watermark,
}

impl Catalog {
    fn apply(&mut self, edit: VersionEdit) -> Result<()> {
        let old = self.watermark;
        let new = edit.watermark;
        let flush = new.flushed_wal != old.flushed_wal;
        if new.next_file_id < old.next_file_id
            || (flush
                && (old.flushed_wal.checked_add(1) != Some(new.flushed_wal)
                    || new.flushed_seq <= old.flushed_seq
                    || edit.added.len() != 1
                    || edit.added[0].0 != 0
                    || edit.added[0].1.min_seq <= old.flushed_seq
                    || edit.added[0].1.max_seq != new.flushed_seq
                    || !edit.removed.is_empty()))
            || (!flush
                && (new.flushed_seq != old.flushed_seq
                    || edit.removed.is_empty()
                    || edit.added.iter().any(|(level, _)| *level == 0)))
        {
            return Err(corrupt("invalid manifest watermark or edit"));
        }
        for (level, id) in edit.removed {
            if self
                .tables
                .remove(&id)
                .is_none_or(|(actual, _)| actual != level)
            {
                return Err(corrupt("manifest removes an unknown table"));
            }
        }
        for (level, meta) in edit.added {
            if meta.id >= new.next_file_id
                || meta.max_seq > new.flushed_seq
                || self.tables.insert(meta.id, (level, meta)).is_some()
            {
                return Err(corrupt("invalid or duplicate manifest table"));
            }
        }
        self.watermark = new;
        Ok(())
    }
}

pub(crate) struct Manifest(File);

impl Manifest {
    pub(crate) fn open(dir: &Path, has_data: bool) -> Result<(Self, Catalog)> {
        let path = dir.join(NAME);
        let mut file = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && !has_data => {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(&path)?;
                file.sync_all()?;
                sync_dir(dir)?;
                file
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(corrupt(
                    "manifest is missing from a database with data files",
                ));
            }
            Err(error) => return Err(error.into()),
        };
        let mut catalog = Catalog::default();
        replay(&mut file, Tail::Manifest, |bytes| {
            catalog.apply(VersionEdit::decode(bytes)?)
        })?;
        Ok((Self(file), catalog))
    }

    pub(crate) fn append(&mut self, edit: &VersionEdit) -> Result<()> {
        write_frame(&mut self.0, &edit.encode())?;
        self.0.sync_data()?;
        Ok(())
    }
}

pub(crate) struct DataFiles {
    pub(crate) tables: BTreeSet<u64>,
    pub(crate) wals: BTreeSet<u64>,
    sidecars: BTreeSet<u64>,
    temps: BTreeSet<u64>,
}

impl DataFiles {
    pub(crate) fn list(dir: &Path) -> Result<Self> {
        let mut files = Self {
            tables: BTreeSet::new(),
            wals: BTreeSet::new(),
            sidecars: BTreeSet::new(),
            temps: BTreeSet::new(),
        };
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some((id, extension)) = name.to_str().and_then(|name| name.split_once('.')) else {
                continue;
            };
            if id.len() != 20 || !id.bytes().all(|byte| byte.is_ascii_digit()) {
                continue;
            }
            let Ok(id) = id.parse() else { continue };
            match extension {
                "sst" => files.tables.insert(id),
                "wal" => files.wals.insert(id),
                "bmap" => files.sidecars.insert(id),
                "bmap.tmp" => files.temps.insert(id),
                _ => continue,
            };
        }
        Ok(files)
    }

    pub(crate) fn cleanup(&self, dir: &Path, catalog: &Catalog) -> Result<()> {
        let mut removed = false;
        for &id in &self.tables {
            if !catalog.tables.contains_key(&id) {
                fs::remove_file(crate::sstable::path(dir, id))?;
                removed = true;
            }
        }
        for &id in self.wals.range(..=catalog.watermark.flushed_wal) {
            fs::remove_file(crate::wal::path(dir, id))?;
            removed = true;
        }
        for &id in &self.sidecars {
            if !catalog.tables.contains_key(&id) {
                fs::remove_file(crate::bitmap::sidecar(dir, id))?;
                removed = true;
            }
        }
        for &id in &self.temps {
            fs::remove_file(crate::bitmap::sidecar(dir, id).with_extension("bmap.tmp"))?;
            removed = true;
        }
        if removed {
            sync_dir(dir)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, SeekFrom, Write};

    fn meta(id: u64) -> TableMeta {
        TableMeta {
            id,
            size: 4096,
            min_key: vec![1],
            max_key: vec![9],
            entries: 2,
            min_seq: 1,
            max_seq: 2,
            filter_min: None,
            filter_max: None,
        }
    }

    #[test]
    fn replay_flush_compaction_and_truncate_partial_edit() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manifest, _) = Manifest::open(dir.path(), false).unwrap();
        let mut watermark = Watermark {
            next_file_id: 2,
            flushed_wal: 1,
            flushed_seq: 2,
        };
        manifest
            .append(&VersionEdit {
                added: vec![(0, meta(1))],
                removed: vec![],
                watermark,
            })
            .unwrap();
        watermark.next_file_id = 3;
        manifest
            .append(&VersionEdit {
                added: vec![(1, meta(2))],
                removed: vec![(0, 1)],
                watermark,
            })
            .unwrap();
        let valid_len = manifest.0.stream_position().unwrap();
        manifest.0.write_all(&[7, 0, 0]).unwrap();
        drop(manifest);
        let (mut manifest, catalog) = Manifest::open(dir.path(), true).unwrap();
        assert_eq!(catalog.watermark, watermark);
        assert_eq!(
            catalog.tables.into_values().collect::<Vec<_>>(),
            vec![(1, meta(2))]
        );
        assert_eq!(manifest.0.metadata().unwrap().len(), valid_len);
        // A complete but corrupted edit must never fall back to obsolete inputs.
        manifest.0.seek(SeekFrom::End(-1)).unwrap();
        manifest.0.write_all(&[0xff]).unwrap();
        assert!(Manifest::open(dir.path(), true).is_err());
    }
}
