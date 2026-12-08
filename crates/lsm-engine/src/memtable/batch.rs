use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::columnar::{ColumnChunk, ColumnType, pack_bytes};
use crate::filter::Zone;
use crate::{EngineConfig, Error, InvertedQuery, PRIMARY_KEY_COLUMN, Result, SEQUENCE_COLUMN};

use super::Entry;

pub(crate) struct MemBatch {
    pub(crate) entries: Vec<Entry>,
    pub(crate) zone: Zone,
    pub(crate) inverted: Option<MemInverted>,
    pub(crate) columns: Option<MemColumns>,
    pub(crate) memory_size: usize,
    deleted: Box<[AtomicU64]>,
}

impl MemBatch {
    pub(crate) fn mark_deleted(&self, slot: u32) {
        self.deleted[slot as usize / 64].fetch_or(1 << (slot % 64), Ordering::Release);
    }

    pub(crate) fn deleted_snapshot(&self) -> Vec<u64> {
        self.deleted
            .iter()
            .map(|word| word.load(Ordering::Acquire))
            .collect()
    }

    pub(crate) fn is_deleted(&self, slot: u32) -> bool {
        self.deleted[slot as usize / 64].load(Ordering::Acquire) & (1 << (slot % 64)) != 0
    }
}

pub(crate) struct DraftBatch {
    pub(crate) entries: Vec<Entry>,
    zone: Zone,
    inverted: Option<MemInverted>,
    columns: Option<MemColumns>,
}

impl DraftBatch {
    pub(crate) fn new(entries: Vec<Entry>, zone: Zone, config: &EngineConfig) -> Result<Self> {
        u32::try_from(entries.len()).map_err(|_| Error::Exhausted)?;
        let columns = if let Some(schema) = &config.columnar_schema {
            Some(MemColumns::new(&entries, schema)?)
        } else if config.inverted_index.is_some() {
            Some(MemColumns::new(&entries, &crate::columnar::row_schema())?)
        } else {
            None
        };
        let inverted = config.inverted_index.as_ref().map(|config| {
            let mut index = MemInverted::default();
            for (slot, entry) in entries.iter().enumerate() {
                if let Some(value) = &entry.value {
                    (config.tokenizer)(value, &mut |term| index.add(term, slot as u32));
                }
            }
            index
        });
        Ok(Self {
            entries,
            zone,
            inverted,
            columns,
        })
    }

    // Sequences are assigned by the serialized writer after index construction.
    pub(crate) fn finish(mut self) -> Arc<MemBatch> {
        if let Some(columns) = &mut self.columns {
            let rows = self.entries.len();
            let bytes = self
                .entries
                .iter()
                .flat_map(|entry| entry.seq.to_le_bytes())
                .collect();
            columns.sequence =
                Some(ColumnChunk::decode(ColumnType::Int64, rows, Arc::new(bytes), None).unwrap());
        }
        let deleted: Box<[_]> = (0..self.entries.len().div_ceil(64))
            .map(|_| AtomicU64::new(0))
            .collect();
        let memory_size = size_of::<MemBatch>()
            + 2 * size_of::<usize>() // Arc counters
            + deleted.len() * size_of::<AtomicU64>()
            + (self.entries.capacity() - self.entries.len()) * size_of::<Entry>()
            + self.entries.iter().map(Entry::memory_size).sum::<usize>()
            + self.inverted.as_ref().map_or(0, MemInverted::memory_size)
            + self.columns.as_ref().map_or(0, MemColumns::memory_size);
        Arc::new(MemBatch {
            entries: self.entries,
            zone: self.zone,
            deleted,
            inverted: self.inverted,
            columns: self.columns,
            memory_size,
        })
    }
}

#[derive(Default)]
pub(crate) struct MemInverted {
    postings: HashMap<Box<str>, Vec<u32>>,
}

impl MemInverted {
    fn add(&mut self, term: &str, slot: u32) {
        if term.is_empty() {
            return;
        }
        let slots = if let Some(slots) = self.postings.get_mut(term) {
            slots
        } else {
            self.postings.entry(term.into()).or_default()
        };
        if slots.last() != Some(&slot) {
            slots.push(slot);
        }
    }

    fn memory_size(&self) -> usize {
        // Charge hash buckets and control bytes as well as owned term/posting data.
        let capacity = self.postings.capacity();
        let buckets = (capacity + capacity.div_ceil(7)).next_power_of_two();
        usize::from(capacity != 0) * (buckets * (size_of::<(Box<str>, Vec<u32>)>() + 1) + 16)
            + self
                .postings
                .iter()
                .map(|(term, slots)| term.len() + slots.capacity() * size_of::<u32>())
                .sum::<usize>()
    }

    pub(crate) fn eval(&self, query: &InvertedQuery) -> Vec<u32> {
        self.evaluate(query).into_owned()
    }

    fn evaluate<'a>(&'a self, query: &InvertedQuery) -> Cow<'a, [u32]> {
        match query {
            InvertedQuery::Term(term) => self.term(term),
            InvertedQuery::All(terms) => combine(terms.iter().map(|term| self.term(term)), true),
            InvertedQuery::Any(terms) => combine(terms.iter().map(|term| self.term(term)), false),
            InvertedQuery::And(queries) => {
                combine(queries.iter().map(|query| self.evaluate(query)), true)
            }
            InvertedQuery::Or(queries) => {
                combine(queries.iter().map(|query| self.evaluate(query)), false)
            }
        }
    }

    fn term(&self, term: &str) -> Cow<'_, [u32]> {
        Cow::Borrowed(self.postings.get(term).map_or(&[], Vec::as_slice))
    }
}

fn combine<'a>(
    mut lists: impl Iterator<Item = Cow<'a, [u32]>>,
    intersection: bool,
) -> Cow<'a, [u32]> {
    let mut result = lists.next().unwrap_or(Cow::Borrowed(&[]));
    for list in lists {
        match (result.is_empty(), list.is_empty(), intersection) {
            (true, _, true) | (_, true, true) => return Cow::Borrowed(&[]),
            (true, _, false) => result = list,
            (_, true, false) => (),
            _ => {
                let mut merged = if intersection {
                    Vec::new()
                } else {
                    Vec::with_capacity(result.len() + list.len())
                };
                let (mut i, mut j) = (0, 0);
                while let (Some(&a), Some(&b)) = (result.get(i), list.get(j)) {
                    match a.cmp(&b) {
                        std::cmp::Ordering::Equal => {
                            merged.push(a);
                            i += 1;
                            j += 1;
                        }
                        std::cmp::Ordering::Less => {
                            if !intersection {
                                merged.push(a);
                            }
                            i += 1;
                        }
                        std::cmp::Ordering::Greater => {
                            if !intersection {
                                merged.push(b);
                            }
                            j += 1;
                        }
                    }
                }
                if !intersection {
                    merged.extend_from_slice(&result[i..]);
                    merged.extend_from_slice(&list[j..]);
                }
                result = Cow::Owned(merged);
            }
        }
    }
    result
}

pub(crate) struct MemColumns {
    key: ColumnChunk,
    sequence: Option<ColumnChunk>,
    payload: Vec<ColumnChunk>,
}

impl MemColumns {
    fn new(entries: &[Entry], schema: &crate::ColumnarSchema) -> Result<Self> {
        let rows = entries.len();
        let mut fields: Vec<_> = schema
            .columns
            .iter()
            .map(|_| Vec::with_capacity(rows))
            .collect();
        for entry in entries {
            if let Some(value) = &entry.value {
                schema.split(value, |i, field| fields[i].push(field))?;
            } else {
                for (column, kind) in fields.iter_mut().zip(&schema.columns) {
                    column.push(match kind {
                        ColumnType::Int64 => &b"\0\0\0\0\0\0\0\0"[..],
                        _ => &b""[..],
                    });
                }
            }
        }
        let payload = fields
            .into_iter()
            .zip(&schema.columns)
            .map(|(fields, kind)| match kind {
                ColumnType::Int64 => ColumnChunk::decode(
                    *kind,
                    rows,
                    Arc::new(fields.into_iter().flatten().copied().collect()),
                    None,
                ),
                ColumnType::DictBytes => dictionary_chunk(fields),
                ColumnType::Bytes => ColumnChunk::decode(
                    *kind,
                    rows,
                    Arc::new(pack_bytes(fields.into_iter())?),
                    None,
                ),
            })
            .collect::<Result<_>>()?;
        let keys = pack_bytes(entries.iter().map(|entry| entry.key.as_slice()))?;
        Ok(Self {
            key: ColumnChunk::decode(ColumnType::Bytes, rows, Arc::new(keys), None)?,
            sequence: None,
            payload,
        })
    }

    pub(crate) fn get(&self, column: usize) -> &ColumnChunk {
        match column {
            PRIMARY_KEY_COLUMN => &self.key,
            SEQUENCE_COLUMN => self.sequence.as_ref().unwrap(),
            i => &self.payload[i],
        }
    }

    fn memory_size(&self) -> usize {
        self.payload.capacity() * size_of::<ColumnChunk>()
            + self
                .payload
                .iter()
                .chain([&self.key, self.get(SEQUENCE_COLUMN)])
                .map(ColumnChunk::memory_size)
                .sum::<usize>()
    }
}

fn dictionary_chunk(fields: Vec<&[u8]>) -> Result<ColumnChunk> {
    let rows = fields.len();
    let mut codes = HashMap::new();
    let mut dictionary = Vec::new();
    let mut encoded = Vec::with_capacity(rows);
    for &field in &fields {
        let next = dictionary.len();
        let code = *codes.entry(field).or_insert(next);
        if code == next {
            if next > u16::MAX as usize {
                // A WAL batch can contain more distinct values than one PAX stripe.
                return ColumnChunk::decode(
                    ColumnType::Bytes,
                    rows,
                    Arc::new(pack_bytes(fields.into_iter())?),
                    None,
                );
            }
            dictionary.push(field.to_vec());
        }
        encoded.push(code as u16);
    }
    let bytes = if dictionary.len() <= 256 {
        encoded.into_iter().map(|code| code as u8).collect()
    } else {
        encoded.into_iter().flat_map(u16::to_le_bytes).collect()
    };
    ColumnChunk::decode(
        ColumnType::DictBytes,
        rows,
        Arc::new(bytes),
        Some(dictionary.into()),
    )
}
