use crate::Result;
use crate::error::corrupt;
use crate::format::Decoder;
use crate::memtable::Entry;

const RESTART_INTERVAL: usize = 16;
const TOMBSTONE: u32 = u32::MAX;
const FILTERED: u32 = 1 << 31;

#[derive(Default)]
pub(super) struct BlockBuilder {
    data: Vec<u8>,
    restarts: Vec<u32>,
    last: Vec<u8>,
    entries: usize,
}

impl BlockBuilder {
    pub(super) fn len(&self) -> usize {
        self.entries
    }

    pub(super) fn size(&self) -> usize {
        self.data.len() + self.restarts.len() * 4 + 4
    }

    pub(super) fn last_key(&self) -> &[u8] {
        &self.last
    }

    pub(super) fn push(&mut self, entry: &Entry) {
        let shared = if self.entries.is_multiple_of(RESTART_INTERVAL) {
            self.restarts.push(self.data.len() as u32);
            0
        } else {
            self.last
                .iter()
                .zip(&entry.key)
                .take_while(|(a, b)| a == b)
                .count()
        };
        let prefix = shared as u32 | if entry.filter.is_some() { FILTERED } else { 0 };
        self.data.extend_from_slice(&prefix.to_le_bytes());
        self.data
            .extend_from_slice(&((entry.key.len() - shared) as u32).to_le_bytes());
        let value_len = entry.value.as_ref().map_or(TOMBSTONE, |v| v.len() as u32);
        self.data.extend_from_slice(&value_len.to_le_bytes());
        self.data.extend_from_slice(&entry.seq.to_le_bytes());
        self.data.extend_from_slice(&entry.key[shared..]);
        if let Some(value) = &entry.value {
            self.data.extend_from_slice(value);
        }
        if let Some(filter) = entry.filter {
            self.data.extend_from_slice(&filter.to_le_bytes());
        }
        self.last.clone_from(&entry.key);
        self.entries += 1;
    }

    pub(super) fn finish(mut self) -> Vec<u8> {
        for offset in &self.restarts {
            self.data.extend_from_slice(&offset.to_le_bytes());
        }
        self.data
            .extend_from_slice(&(self.restarts.len() as u32).to_le_bytes());
        self.data
    }
}

pub(crate) struct DataBlock {
    pub(super) entries: Vec<Entry>,
    restarts: Vec<usize>,
}

impl DataBlock {
    pub(super) fn from_sorted_entries(entries: Vec<Entry>) -> Self {
        let restarts = (0..entries.len()).step_by(RESTART_INTERVAL).collect();
        Self { entries, restarts }
    }

    pub(crate) fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub(super) fn decode(block: &[u8]) -> Result<Self> {
        let (count_at, count_bytes) = block
            .split_at_checked(block.len().saturating_sub(4))
            .ok_or_else(|| corrupt("missing restart count"))?;
        let count = Decoder::new(count_bytes).u32()? as usize;
        let restart_bytes = count
            .checked_mul(4)
            .filter(|size| *size <= count_at.len())
            .ok_or_else(|| corrupt("invalid restart count"))?;
        let (data, index) = count_at.split_at(count_at.len() - restart_bytes);
        let mut index = Decoder::new(index);
        let mut input = Decoder::new(data);
        let mut entries: Vec<Entry> = Vec::new();
        let mut restarts = Vec::new();
        let mut position = 0;
        while position < data.len() {
            let prefix_header = input.u32()?;
            let shared = (prefix_header & !FILTERED) as usize;
            let suffix = input.u32()? as usize;
            let value_len = input.u32()?;
            let seq = input.u64()?;
            if entries.len().is_multiple_of(RESTART_INTERVAL) {
                if shared != 0 || index.u32()? as usize != position {
                    return Err(corrupt("invalid data block restart"));
                }
                restarts.push(entries.len());
            }
            let previous = entries.last().map_or(&[][..], |entry| entry.key.as_slice());
            let prefix = previous
                .get(..shared)
                .ok_or_else(|| corrupt("invalid shared prefix"))?;
            let suffix = input.take(suffix)?;
            let key = [prefix, suffix].concat();
            if seq == 0 || (!entries.is_empty() && previous >= key.as_slice()) {
                return Err(corrupt("unordered block entry or invalid sequence"));
            }
            let value = if value_len == TOMBSTONE {
                None
            } else {
                Some(input.take(value_len as usize)?.to_vec())
            };
            let filter = (prefix_header & FILTERED != 0)
                .then(|| input.u64().map(|raw| raw as i64))
                .transpose()?;
            entries.push(Entry {
                key,
                seq,
                value,
                filter,
            });
            position += 20
                + suffix.len()
                + usize::from(filter.is_some()) * 8
                + if value_len == TOMBSTONE {
                    0
                } else {
                    value_len as usize
                };
        }
        index.finish()?;
        if entries.is_empty() {
            return Err(corrupt("empty data block"));
        }
        Ok(Self { entries, restarts })
    }

    pub(super) fn lower_bound(&self, key: &[u8]) -> usize {
        let restart = self
            .restarts
            .partition_point(|&i| self.entries[i].key.as_slice() <= key);
        let start = self.restarts[restart.saturating_sub(1)];
        let end = self
            .restarts
            .get(restart.max(1))
            .copied()
            .unwrap_or(self.entries.len());
        start + self.entries[start..end].partition_point(|entry| entry.key.as_slice() < key)
    }

    pub(crate) fn memory_size(&self) -> usize {
        size_of::<Self>()
            + self.entries.capacity() * size_of::<Entry>()
            + self.restarts.capacity() * size_of::<usize>()
            + self
                .entries
                .iter()
                .map(|entry| entry.memory_size() - size_of::<Entry>())
                .sum::<usize>()
    }
}
