use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::path::Path;

use crate::Result;
use crate::error::corrupt;
use crate::format::{Decoder, Tail, replay, sync_dir, write_frame};
use crate::sstable::TableMeta;

const NAME: &str = "MANIFEST";
const INDEX_EDIT: u8 = 4;
const RUN_EDIT: u8 = 5;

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
    pub(crate) guards: Vec<(usize, Vec<u8>)>,
}

impl VersionEdit {
    fn encode(&self) -> Vec<u8> {
        let version = if !self.guards.is_empty()
            || self
                .added
                .iter()
                .any(|(_, meta)| meta.run_id != meta.id || meta.rank != 0)
        {
            RUN_EDIT
        } else if self.added.iter().any(|(_, meta)| meta.inv_size != 0) {
            3
        } else {
            2
        };
        let mut out = vec![version];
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
            meta.encode(&mut out, version);
        }
        if version == RUN_EDIT {
            out.extend_from_slice(&(self.guards.len() as u32).to_le_bytes());
            for (level, key) in &self.guards {
                out.push(*level as u8);
                crate::format::put_bytes(&mut out, key);
            }
        }
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Decoder::new(bytes);
        let version = input.u8()?;
        if !matches!(version, 1..=3 | RUN_EDIT) {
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
                TableMeta::decode(&mut input, version)?,
            ));
        }
        let mut guards = Vec::new();
        if version == RUN_EDIT {
            for _ in 0..input.u32()? {
                guards.push((input.u8()? as usize, input.bytes()?.to_vec()));
            }
        }
        input.finish()?;
        Ok(Self {
            added,
            removed,
            watermark,
            guards,
        })
    }
}

#[derive(Default)]
pub(crate) struct Catalog {
    pub(crate) tables: BTreeMap<u64, (usize, TableMeta)>,
    pub(crate) guard_levels: BTreeMap<Vec<u8>, usize>,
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
        for (level, key) in edit.guards {
            if level == 0 || level >= 64 || flush {
                return Err(corrupt("invalid manifest guard level"));
            }
            self.guard_levels
                .entry(key)
                .and_modify(|first| *first = level.min(*first))
                .or_insert(level);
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
            if bytes.first() == Some(&INDEX_EDIT) {
                let mut input = Decoder::new(&bytes[1..]);
                for _ in 0..input.u32()? {
                    let id = input.u64()?;
                    let size = input.u64()?;
                    let (_, meta) = catalog.tables.get_mut(&id).ok_or_else(|| {
                        corrupt("inverted index edit references an unknown table")
                    })?;
                    if size == 0 || meta.inv_size != 0 {
                        return Err(corrupt("duplicate or empty manifest inverted index"));
                    }
                    meta.inv_size = size;
                }
                input.finish()
            } else {
                catalog.apply(VersionEdit::decode(bytes)?)
            }
        })?;
        Ok((Self(file), catalog))
    }

    pub(crate) fn append_indexes(&mut self, indexes: &[(u64, u64)]) -> Result<()> {
        let count = u32::try_from(indexes.len()).map_err(|_| crate::Error::Exhausted)?;
        let mut out = vec![INDEX_EDIT];
        out.extend_from_slice(&count.to_le_bytes());
        for &(id, size) in indexes {
            out.extend_from_slice(&id.to_le_bytes());
            out.extend_from_slice(&size.to_le_bytes());
        }
        self.write(&out)
    }

    pub(crate) fn append(&mut self, edit: &VersionEdit) -> Result<()> {
        self.write(&edit.encode())
    }

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        write_frame(&mut self.0, bytes)?;
        self.0.sync_data()?;
        Ok(())
    }
}

pub(crate) struct DataFiles {
    pub(crate) tables: BTreeSet<u64>,
    pub(crate) wals: BTreeSet<u64>,
    sidecars: BTreeSet<u64>,
    temps: BTreeSet<u64>,
    inverted: BTreeSet<u64>,
}

impl DataFiles {
    pub(crate) fn list(dir: &Path) -> Result<Self> {
        let mut files = Self {
            tables: BTreeSet::new(),
            wals: BTreeSet::new(),
            sidecars: BTreeSet::new(),
            temps: BTreeSet::new(),
            inverted: BTreeSet::new(),
        };
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some((id, extension)) = name.to_str().and_then(|name| name.split_once('.')) else {
                continue;
            };
            if !id.bytes().all(|byte| byte.is_ascii_digit()) {
                continue;
            }
            let width = id.len();
            let Ok(id) = id.parse() else { continue };
            if extension == "inv" && name.to_str() == Some(&format!("{id:06}.inv")) {
                files.inverted.insert(id);
                continue;
            }
            if width != 20 {
                continue;
            }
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
        for &id in &self.inverted {
            if !catalog
                .tables
                .get(&id)
                .is_some_and(|(_, meta)| meta.inv_size != 0)
            {
                fs::remove_file(crate::inverted::path(dir, id))?;
                removed = true;
            }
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
            run_id: id,
            rank: 0,
            size: 4096,
            min_key: vec![1],
            max_key: vec![9],
            entries: 2,
            min_seq: 1,
            max_seq: 2,
            filter_min: None,
            filter_max: None,
            inv_size: 0,
        }
    }

    #[test]
    fn replay_preserves_multi_table_run_rank_and_guard_refinements() {
        let dir = tempfile::tempdir().unwrap();
        let (mut manifest, _) = Manifest::open(dir.path(), false).unwrap();
        let watermark = Watermark {
            next_file_id: 2,
            flushed_wal: 1,
            flushed_seq: 2,
        };
        manifest
            .append(&VersionEdit {
                added: vec![(0, meta(1))],
                removed: vec![],
                watermark,
                guards: vec![],
            })
            .unwrap();
        let first = TableMeta {
            max_key: vec![4],
            rank: 2,
            ..meta(2)
        };
        let second = TableMeta {
            min_key: vec![5],
            run_id: 2,
            rank: 2,
            ..meta(3)
        };
        manifest
            .append(&VersionEdit {
                added: vec![(2, first.clone()), (2, second.clone())],
                removed: vec![(0, 1)],
                watermark: Watermark {
                    next_file_id: 4,
                    ..watermark
                },
                guards: vec![(2, vec![5])],
            })
            .unwrap();
        drop(manifest);
        let (_, catalog) = Manifest::open(dir.path(), true).unwrap();
        assert_eq!(
            catalog.tables.into_values().collect::<Vec<_>>(),
            [(2, first), (2, second)]
        );
        assert_eq!(catalog.guard_levels, BTreeMap::from([(vec![5], 2)]));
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
                guards: vec![],
            })
            .unwrap();
        watermark.next_file_id = 3;
        manifest
            .append(&VersionEdit {
                added: vec![(1, meta(2))],
                removed: vec![(0, 1)],
                watermark,
                guards: vec![],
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
