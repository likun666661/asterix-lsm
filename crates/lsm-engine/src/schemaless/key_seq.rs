//! ASTRSC03 keeps two independent streams and a fixed-width restart directory.
//! Sequence checkpoints give a hit the same bounded decode as its key group.

use std::cmp::Ordering;
use std::ops::Range;

use super::wire::{Input, put_bytes, put_u32, put_var};
use super::{PageZero, RowMeta};
use crate::{Result, error::corrupt};

pub const RESTART_INTERVAL: usize = 16;
const RESTART_BYTES: usize = 16;

pub(crate) struct KeySeqBlock {
    raw: Vec<u8>,
    keys: Range<usize>,
    seqs: Range<usize>,
}

#[derive(Clone, Copy)]
struct Restart {
    key_offset: usize,
    // Points just past the sequence at the first ordinal of this group.
    seq_offset: usize,
    seq: u64,
}

impl KeySeqBlock {
    pub(crate) fn encode(rows: &[RowMeta]) -> Result<Vec<u8>> {
        let mut keys = Vec::new();
        let mut seqs = Vec::new();
        let mut restarts =
            Vec::with_capacity(rows.len().div_ceil(RESTART_INTERVAL) * RESTART_BYTES);
        let mut previous_key: &[u8] = &[];
        let mut previous_seq = 0;
        for (i, row) in rows.iter().enumerate() {
            let delta = row.seq.wrapping_sub(previous_seq) as i64;
            put_var(
                &mut seqs,
                if i == 0 {
                    row.seq
                } else {
                    ((delta as u64) << 1) ^ ((delta >> 63) as u64)
                },
            );
            let shared = if i % RESTART_INTERVAL == 0 {
                put_u32(&mut restarts, keys.len())?;
                put_u32(&mut restarts, seqs.len())?;
                restarts.extend_from_slice(&row.seq.to_le_bytes());
                0
            } else {
                previous_key
                    .iter()
                    .zip(&row.key)
                    .take_while(|(a, b)| a == b)
                    .count()
            };
            put_var(&mut keys, shared as u64);
            put_bytes(&mut keys, &row.key[shared..]);
            previous_key = &row.key;
            previous_seq = row.seq;
        }
        let mut raw = Vec::with_capacity(8 + keys.len() + seqs.len() + restarts.len());
        put_u32(&mut raw, keys.len())?;
        put_u32(&mut raw, seqs.len())?;
        raw.extend(keys);
        raw.extend(seqs);
        raw.extend(restarts);
        Ok(raw)
    }

    pub(crate) fn decode(raw: Vec<u8>, zero: &PageZero) -> Result<Self> {
        let mut input = Input(&raw);
        let key_len = input.u32()?;
        let seq_len = input.u32()?;
        let key_start = raw.len() - input.0.len();
        input.take(key_len)?;
        let seq_start = raw.len() - input.0.len();
        input.take(seq_len)?;
        let dir_start = raw.len() - input.0.len();
        let groups = zero.row_count.div_ceil(RESTART_INTERVAL);
        input.take(groups * RESTART_BYTES)?;
        input.finish()?;
        let block = Self {
            raw,
            keys: key_start..seq_start,
            seqs: seq_start..dir_start,
        };
        let mut prev = block.restart(0);
        if prev.key_offset != 0 || prev.seq_offset == 0 {
            return Err(corrupt("AMAX first restart offset"));
        }
        for group in 1..groups {
            let next = block.restart(group);
            let preceding_rows = RESTART_INTERVAL;
            if next.key_offset.saturating_sub(prev.key_offset) < preceding_rows * 2
                || next.seq_offset.saturating_sub(prev.seq_offset) < preceding_rows
            {
                return Err(corrupt("unordered AMAX restart offsets"));
            }
            prev = next;
        }
        let last_rows = zero.row_count - (groups - 1) * RESTART_INTERVAL;
        if key_len.saturating_sub(prev.key_offset) < last_rows * 2
            || prev.seq_offset > seq_len
            || seq_len - prev.seq_offset < last_rows - 1
        {
            return Err(corrupt("AMAX restart offset outside stream"));
        }
        if block.restart_key(0)? != zero.min_key() {
            return Err(corrupt("AMAX minimum key mismatch"));
        }
        Ok(block)
    }

    pub(crate) fn memory_size(&self) -> usize {
        size_of::<Self>() + self.raw.capacity()
    }

    fn restart_count(&self) -> usize {
        (self.raw.len() - self.seqs.end) / RESTART_BYTES
    }

    fn restart(&self, group: usize) -> Restart {
        let start = self.seqs.end + group * RESTART_BYTES;
        let bytes = &self.raw[start..start + RESTART_BYTES];
        Restart {
            key_offset: u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize,
            seq_offset: u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize,
            seq: u64::from_le_bytes(bytes[8..].try_into().unwrap()),
        }
    }

    fn restart_key(&self, group: usize) -> Result<&[u8]> {
        let mut input = self.group_keys(group);
        if input.var()? != 0 {
            return Err(corrupt("AMAX restart key prefix"));
        }
        input.bytes()
    }

    fn group_keys(&self, group: usize) -> Input<'_> {
        let keys = &self.raw[self.keys.clone()];
        let start = self.restart(group).key_offset;
        let end = if group + 1 < self.restart_count() {
            self.restart(group + 1).key_offset
        } else {
            keys.len()
        };
        Input(&keys[start..end])
    }

    pub(crate) fn lookup(&self, key: &[u8], count: usize) -> Result<Option<(usize, u64)>> {
        let (mut lo, mut hi) = (0, self.restart_count());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.restart_key(mid)? <= key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let Some(group) = lo.checked_sub(1) else {
            return Ok(None);
        };
        let start = group * RESTART_INTERVAL;
        let mut keys = self.group_keys(group);
        let mut decoded = Vec::new();
        for ordinal in start..count.min(start + RESTART_INTERVAL) {
            decode_key(&mut keys, &mut decoded, ordinal == start)?;
            match decoded.as_slice().cmp(key) {
                Ordering::Less => {}
                Ordering::Greater => return Ok(None),
                Ordering::Equal => {
                    let restart = self.restart(group);
                    let end = if group + 1 < self.restart_count() {
                        self.restart(group + 1).seq_offset
                    } else {
                        self.seqs.len()
                    };
                    let mut seqs = Input(
                        &self.raw[self.seqs.start + restart.seq_offset..self.seqs.start + end],
                    );
                    let mut seq = restart.seq;
                    for _ in start..ordinal {
                        seq = decode_delta(&mut seqs, seq)?;
                    }
                    return Ok(Some((ordinal, seq)));
                }
            }
        }
        keys.finish()?;
        Ok(None)
    }

    /// Merge ascending probes with the key and sequence streams inside each
    /// selected group. Duplicate probes reuse the current decoded row.
    pub(crate) fn lookup_sorted_batch(
        &self,
        keys: &[&[u8]],
        count: usize,
    ) -> Result<Vec<(usize, usize, u64)>> {
        let mut probes = keys.iter().copied().enumerate().peekable();
        let mut next_group = 0;
        let mut hits = Vec::new();
        let mut decoded = Vec::new();
        while let Some(&(_, key)) = probes.peek() {
            next_group = self.restart_upper_bound(next_group, key)?;
            let Some(group) = next_group.checked_sub(1) else {
                probes.next();
                continue;
            };
            let start = group * RESTART_INTERVAL;
            let end = count.min(start + RESTART_INTERVAL);
            let restart = self.restart(group);
            let next_restart =
                (next_group < self.restart_count()).then(|| self.restart(next_group));
            let next_key = next_restart
                .map(|_| self.restart_key(next_group))
                .transpose()?;
            let seq_end = next_restart.map_or(self.seqs.len(), |next| next.seq_offset);
            let mut seqs =
                Input(&self.raw[self.seqs.start + restart.seq_offset..self.seqs.start + seq_end]);
            let mut stream = self.group_keys(group);
            let mut seq = restart.seq;
            let mut rows = start..end;
            let mut current = None;
            while let Some(&(input, key)) = probes.peek() {
                if next_key.is_some_and(|bound| key >= bound) {
                    break;
                }
                if current.is_none() || decoded.as_slice() < key {
                    current = None;
                    for ordinal in rows.by_ref() {
                        decode_key(&mut stream, &mut decoded, ordinal == start)?;
                        if ordinal != start {
                            seq = decode_delta(&mut seqs, seq)?;
                        }
                        if decoded.as_slice() >= key {
                            current = Some(ordinal);
                            break;
                        }
                    }
                }
                if let Some(ordinal) = current
                    && decoded == key
                {
                    hits.push((input, ordinal, seq));
                }
                probes.next();
            }
        }
        Ok(hits)
    }

    /// Gallop through later restart keys, then bisect the bounded window.
    fn restart_upper_bound(&self, start: usize, key: &[u8]) -> Result<usize> {
        let count = self.restart_count();
        let mut lo = start;
        let mut step = 1;
        while lo < count && self.restart_key(lo)? <= key {
            let end = (lo + step).min(count);
            lo += 1;
            if end == count || self.restart_key(end)? > key {
                let mut hi = end;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    if self.restart_key(mid)? <= key {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                break;
            }
            lo = end;
            step *= 2;
        }
        Ok(lo)
    }

    pub(crate) fn rows(&self, zero: &PageZero) -> Result<Vec<RowMeta>> {
        let mut rows = Vec::with_capacity(zero.row_count);
        let mut seqs = Input(&self.raw[self.seqs.clone()]);
        let mut seq = 0;
        let mut key = Vec::new();
        for group in 0..self.restart_count() {
            let mut keys = self.group_keys(group);
            let start = group * RESTART_INTERVAL;
            for ordinal in start..zero.row_count.min(start + RESTART_INTERVAL) {
                decode_key(&mut keys, &mut key, ordinal == start)?;
                seq = if ordinal == 0 {
                    seqs.var()?
                } else {
                    decode_delta(&mut seqs, seq)?
                };
                if ordinal == start {
                    let restart = self.restart(group);
                    if seq != restart.seq || self.seqs.len() - seqs.0.len() != restart.seq_offset {
                        return Err(corrupt("AMAX sequence checkpoint"));
                    }
                }
                if rows.last().is_some_and(|row: &RowMeta| row.key >= key) {
                    return Err(corrupt("unordered AMAX keys"));
                }
                rows.push(RowMeta {
                    key: key.clone(),
                    seq,
                    live: zero.is_live(ordinal),
                });
            }
            keys.finish()?;
        }
        seqs.finish()?;
        if key != zero.max_key() {
            return Err(corrupt("AMAX maximum key mismatch"));
        }
        Ok(rows)
    }
}

fn decode_key(input: &mut Input<'_>, key: &mut Vec<u8>, restart: bool) -> Result<()> {
    let shared = input.len()?;
    if (restart && shared != 0) || shared > key.len() {
        return Err(corrupt("AMAX key prefix"));
    }
    key.truncate(shared);
    key.extend_from_slice(input.bytes()?);
    Ok(())
}

fn decode_delta(input: &mut Input<'_>, previous: u64) -> Result<u64> {
    let n = input.var()?;
    let delta = ((n >> 1) as i64) ^ -((n & 1) as i64);
    // Modular subtraction and addition preserve even u64 sequences whose
    // mathematical difference is outside the i64 range.
    Ok(previous.wrapping_add_signed(delta))
}
