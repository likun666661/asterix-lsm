use crate::{InvalidData, Result};
use std::collections::HashMap;

#[derive(Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Symbol {
    pub bytes: [u8; 8],
    pub len: u8,
}
impl Symbol {
    pub fn new(s: &[u8]) -> Self {
        let mut bytes = [0; 8];
        bytes[..s.len()].copy_from_slice(s);
        Self {
            bytes,
            len: s.len() as u8,
        }
    }
    pub fn slice(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }
}
const MISS: u16 = u16::MAX;

pub(crate) struct Lookup {
    pub symbols: Vec<Symbol>,
    single: [u16; 256],
    pair: Vec<u16>,
    heads: Vec<u16>,
    next: Vec<u16>,
}
fn pair(s: &[u8]) -> usize {
    u16::from_le_bytes([s[0], s[1]]) as usize
}
fn hash(s: &[u8]) -> usize {
    ((pair(s) as u32 | (u32::from(s[2]) << 16)).wrapping_mul(0x9e3779b1) >> 16) as usize
}
impl Lookup {
    fn new(symbols: Vec<Symbol>) -> Self {
        let mut lookup = Self {
            single: [MISS; 256],
            pair: vec![MISS; 65536],
            heads: vec![MISS; 65536],
            next: vec![MISS; symbols.len()],
            symbols,
        };
        let mut ids: Vec<_> = (0..lookup.symbols.len()).collect();
        ids.sort_unstable_by_key(|&i| lookup.symbols[i].len);
        for i in ids {
            let s = lookup.symbols[i].slice();
            match s.len() {
                1 => lookup.single[s[0] as usize] = i as u16,
                2 => lookup.pair[pair(s)] = i as u16,
                _ => {
                    let slot = &mut lookup.heads[hash(s)];
                    lookup.next[i] = *slot;
                    *slot = i as u16;
                }
            }
        }
        lookup
    }
    #[inline]
    pub fn find(&self, s: &[u8]) -> (u16, usize) {
        if s.len() >= 3 {
            let mut code = self.heads[hash(s)];
            while code != MISS {
                let sym = self.symbols[code as usize].slice();
                if s.starts_with(sym) {
                    return (code, sym.len());
                }
                code = self.next[code as usize];
            }
        }
        if s.len() >= 2 {
            let code = self.pair[pair(s)];
            if code != MISS {
                return (code, 2);
            }
        }
        (self.single[s[0] as usize], 1)
    }

    pub fn train(strings: &[&[u8]], twelve: bool) -> Self {
        let budget = if twelve { 256 << 10 } else { 128 << 10 };
        let capacity = if twelve { 3840 } else { 255 };
        let literals = || (0..=255).map(|b| Symbol::new(&[b]));
        // Spread bounded samples across the column. Never merge across rows.
        let mut sample = Vec::new();
        let mut left = budget;
        let step = (strings.iter().map(|s| s.len()).sum::<usize>() / budget).max(1);
        for &s in strings.iter().step_by(step) {
            let n = s.len().min(left);
            if n != 0 {
                sample.push(&s[..n]);
                left -= n;
            }
            if left == 0 {
                break;
            }
        }
        let mut table = Self::new(literals().collect());
        if sample.is_empty() {
            return if twelve { table } else { Self::new(Vec::new()) };
        }
        for round in 1..=5 {
            let mut counts = HashMap::<Symbol, u32>::new();
            let mut remaining = (budget - left) * round / 5;
            for &s in &sample {
                let mut pos = 0;
                let mut last = 0;
                while pos < s.len() && remaining != 0 {
                    let (_, n) = table.find(&s[pos..]);
                    if n > 1 || !twelve {
                        *counts.entry(Symbol::new(&s[pos..pos + n])).or_default() += 1;
                    }
                    if last != 0 && n + last <= 8 {
                        *counts
                            .entry(Symbol::new(&s[pos - last..pos + n]))
                            .or_default() += 1;
                    }
                    remaining = remaining.saturating_sub(n);
                    pos += n;
                    last = n;
                }
                if remaining == 0 {
                    break;
                }
            }
            let mut ranked: Vec<_> = counts
                .into_iter()
                .filter(|(s, count)| s.len == 1 || *count >= 2)
                .map(|(s, count)| (count * (u32::from(s.len) - u32::from(twelve)), s))
                .collect();
            if ranked.len() > capacity {
                ranked.select_nth_unstable_by(capacity, |a, b| b.cmp(a));
                ranked.truncate(capacity);
            }
            ranked.sort_unstable_by(|a, b| b.cmp(a));
            let mut symbols = Vec::new();
            if twelve {
                symbols.extend(literals());
            }
            symbols.extend(ranked.into_iter().map(|(_, s)| s));
            table = Self::new(symbols);
        }
        table
    }
}

// Unused slots have zero length. A sticky error bit keeps invalid-code
// checks out of the control flow of the store loop.
pub(crate) struct Table<const N: usize> {
    words: Box<[u64; N]>,
    lens: Box<[u8; N]>,
    count: usize,
}
impl<const N: usize> Table<N> {
    pub fn new(symbols: &[Symbol]) -> Self {
        let mut words = Box::new([0; N]);
        let mut lens = Box::new([0; N]);
        for (i, s) in symbols.iter().enumerate() {
            assert!((1..=8).contains(&s.len));
            words[i] = u64::from_ne_bytes(s.bytes);
            lens[i] = s.len;
        }
        Self {
            words,
            lens,
            count: symbols.len(),
        }
    }
    pub fn add_literals(&mut self, offset: usize) {
        for byte in 0..=255u8 {
            self.lens[offset + byte as usize] = 1;
            self.words[offset + byte as usize] = u64::from(byte).to_le();
        }
    }
    pub fn serialize(&self, start: usize, out: &mut Vec<u8>) {
        out.extend(((self.count - start) as u16).to_le_bytes());
        for i in start..self.count {
            out.push(self.lens[i]);
            out.extend_from_slice(&self.words[i].to_ne_bytes()[..self.lens[i] as usize]);
        }
    }
    pub fn writer<'a>(&'a self, out: &'a mut Vec<u8>, codes: usize) -> Result<Writer<'a, N>> {
        out.clear();
        let bytes = codes
            .checked_mul(8)
            .and_then(|n| n.checked_add(8))
            .ok_or(InvalidData)?;
        out.try_reserve(bytes).map_err(|_| InvalidData)?;
        Ok(Writer {
            table: self,
            out,
            len: 0,
            bad: false,
            remaining: codes,
        })
    }
}
pub(crate) struct Writer<'a, const N: usize> {
    table: &'a Table<N>,
    out: &'a mut Vec<u8>,
    len: usize,
    bad: bool,
    remaining: usize,
}
impl<const N: usize> Writer<'_, N> {
    #[inline(always)]
    pub fn emit(&mut self, code: usize) {
        let n = self.table.lens[code];
        self.bad |= n == 0;
        let word = self.table.words[code];
        assert!(self.remaining > 0);
        self.remaining -= 1;
        // SAFETY: at most 'codes' writes, table construction caps n at 8, and
        // writer reserved 8*codes + 8 bytes. No reference into out survives.
        unsafe {
            self.out
                .as_mut_ptr()
                .add(self.len)
                .cast::<u64>()
                .write_unaligned(word);
        }
        self.len += n as usize;
    }
    pub fn finish(self) -> Result<()> {
        if self.bad {
            return Err(InvalidData);
        }
        // SAFETY: writes overlap only in their unused suffix, so every
        // byte through len is initialized and within the reserved allocation.
        unsafe {
            self.out.set_len(self.len);
        }
        Ok(())
    }
}
