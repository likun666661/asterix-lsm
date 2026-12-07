use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};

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

#[derive(Default)]
pub(crate) struct MemTable {
    // The outer map indexes user keys; each inner list is ordered by sequence.
    entries: BTreeMap<Vec<u8>, Vec<Entry>>,
    pub(crate) bytes: usize,
    pub(crate) max_seq: u64,
    pub(crate) min_seq: u64,
    pub(crate) zone: Zone,
}

impl MemTable {
    pub(crate) fn insert(&mut self, entry: Entry, old_filter: Option<i64>, bitmap: bool) {
        if let Some(filter) = entry.filter.or(old_filter) {
            self.zone.add(filter);
            if let Some(old) = old_filter {
                self.zone.add(old);
            }
        } else if entry.value.is_some() || !bitmap {
            self.zone = Zone::Unknown;
        }
        self.bytes += entry.memory_size();
        if self.min_seq == 0 {
            self.min_seq = entry.seq;
        }
        self.max_seq = entry.seq;
        self.entries
            .entry(entry.key.clone())
            .or_default()
            .push(entry);
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<&Entry> {
        self.entries.get(key)?.last()
    }

    pub(crate) fn range(&self, start: &[u8], end: &[u8]) -> impl Iterator<Item = &Entry> {
        self.entries
            .range::<[u8], _>((Included(start), Excluded(end)))
            .filter_map(|(_, versions)| versions.last())
    }

    pub(crate) fn latest(&self) -> impl Iterator<Item = &Entry> {
        self.entries.values().filter_map(|versions| versions.last())
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }
}
