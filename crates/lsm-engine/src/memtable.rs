use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};
use std::sync::Arc;

mod batch;
pub(crate) use batch::{DraftBatch, MemBatch};

use crate::filter::Zone;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Entry {
    // Field order puts the user key first, then ascending sequence in merge heaps.
    pub(crate) key: Vec<u8>,
    pub(crate) seq: u64,
    pub(crate) value: Option<Vec<u8>>,
    pub(crate) filter: Option<i64>,
}

impl Entry {
    pub(crate) fn encoded_size(&self) -> usize {
        17 + self.key.len()
            + self.value.as_ref().map_or(0, Vec::len)
            + usize::from(self.filter.is_some()) * 8
    }

    pub(crate) fn memory_size(&self) -> usize {
        size_of::<Self>() + self.key.capacity() + self.value.as_ref().map_or(0, Vec::capacity)
    }
}

pub(crate) const STAGING_ROWS: usize = 1024;
pub(crate) const STAGING_BYTES: usize = 256 << 10;

pub(crate) fn entry_zone(entry: &Entry, old_filter: Option<i64>, bitmap: bool) -> Zone {
    match (entry.filter, old_filter) {
        (None, None) if entry.value.is_some() || !bitmap => Zone::Unknown,
        (filter, old_filter) => {
            let mut zone = Zone::Empty;
            for value in [filter, old_filter].into_iter().flatten() {
                zone.add(value);
            }
            zone
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum MemLocation {
    Batch(usize, u32),
    Staging(usize),
}

#[derive(Default)]
pub(crate) struct Staging {
    pub(crate) entries: Vec<Entry>,
    pub(crate) deleted: Vec<bool>,
    pub(crate) zone: Zone,
    pub(crate) bytes: usize,
}

impl Staging {
    fn memory_size(&self) -> usize {
        self.bytes
            + (self.entries.capacity() - self.entries.len()) * size_of::<Entry>()
            + self.deleted.capacity() * size_of::<bool>()
    }
}

#[derive(Default)]
pub(crate) struct MemTable {
    pub(crate) batches: Vec<Arc<MemBatch>>,
    pub(crate) staging: Staging,
    // Only the latest location is needed for point reads and flush. Older
    // versions stay in their batch, so a captured scan can still see them.
    index: BTreeMap<Vec<u8>, MemLocation>,
    pub(crate) bytes: usize,
    pub(crate) max_seq: u64,
    pub(crate) min_seq: u64,
    pub(crate) zone: Zone,
}

impl MemTable {
    pub(crate) fn stage(&mut self, entry: Entry, zone: Zone) {
        let loc = MemLocation::Staging(self.staging.entries.len());
        self.index_entry(&entry, loc);
        self.zone.union(zone);
        self.staging.zone.union(zone);
        let before = self.staging.memory_size();
        self.staging.bytes += entry.memory_size();
        self.staging.entries.push(entry);
        self.staging.deleted.push(false);
        self.bytes += self.staging.memory_size() - before;
    }

    pub(crate) fn add_batch(&mut self, batch: Arc<MemBatch>) {
        let index = self.batches.len();
        self.push_batch(Arc::clone(&batch));
        for (slot, entry) in batch.entries.iter().enumerate() {
            self.index_entry(entry, MemLocation::Batch(index, slot as u32));
        }
    }

    pub(crate) fn seal(&mut self, batch: Arc<MemBatch>) -> Staging {
        let old = std::mem::take(&mut self.staging);
        self.bytes -= old.memory_size();
        let index = self.batches.len();
        for (slot, (entry, &deleted)) in old.entries.iter().zip(&old.deleted).enumerate() {
            if deleted {
                batch.mark_deleted(slot as u32);
            }
            let loc = self.index.get_mut(&entry.key).unwrap();
            if matches!(*loc, MemLocation::Staging(current) if current == slot) {
                *loc = MemLocation::Batch(index, slot as u32);
            }
        }
        self.push_batch(Arc::clone(&batch));
        for (slot, entry) in batch.entries.iter().enumerate().skip(old.entries.len()) {
            self.index_entry(entry, MemLocation::Batch(index, slot as u32));
        }
        old
    }

    fn push_batch(&mut self, batch: Arc<MemBatch>) {
        self.zone.union(batch.zone);
        let capacity = self.batches.capacity();
        self.bytes += batch.memory_size;
        self.batches.push(batch);
        self.bytes += (self.batches.capacity() - capacity) * size_of::<Arc<MemBatch>>();
    }

    fn index_entry(&mut self, entry: &Entry, loc: MemLocation) {
        if self.min_seq == 0 {
            self.min_seq = entry.seq;
        }
        self.max_seq = entry.seq;
        if let Some(previous) = self.index.get_mut(entry.key.as_slice()) {
            let previous = std::mem::replace(previous, loc);
            match previous {
                MemLocation::Batch(batch, slot) => self.batches[batch].mark_deleted(slot),
                MemLocation::Staging(slot) => self.staging.deleted[slot] = true,
            }
        } else {
            self.bytes += entry.key.len() + size_of::<(Vec<u8>, MemLocation)>();
            self.index.insert(entry.key.clone(), loc);
        }
    }

    fn entry(&self, loc: MemLocation) -> &Entry {
        match loc {
            MemLocation::Batch(batch, slot) => &self.batches[batch].entries[slot as usize],
            MemLocation::Staging(slot) => &self.staging.entries[slot],
        }
    }

    pub(crate) fn is_deleted(&self, loc: MemLocation) -> bool {
        match loc {
            MemLocation::Batch(batch, slot) => self.batches[batch].is_deleted(slot),
            MemLocation::Staging(slot) => self.staging.deleted[slot],
        }
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<&Entry> {
        self.index.get(key).map(|&loc| self.entry(loc))
    }

    pub(crate) fn range(&self, start: &[u8], end: &[u8]) -> impl Iterator<Item = &Entry> {
        self.index
            .range::<[u8], _>((Included(start), Excluded(end)))
            .map(|(_, &loc)| self.entry(loc))
    }

    pub(crate) fn latest_locations(&self) -> impl Iterator<Item = (&Entry, MemLocation)> {
        self.index.values().map(|&loc| (self.entry(loc), loc))
    }

    pub(crate) fn latest(&self) -> impl Iterator<Item = &Entry> {
        self.latest_locations().map(|(entry, _)| entry)
    }

    pub(crate) fn len(&self) -> usize {
        self.index.len()
    }
}
