//! Borrow the wire headers, arena and ID stream. Opening a column expands
//! only the bounded symbol table, independent of the number of rows.
use crate::{
    FastLanesU32, FilterStats, Fsst12Decoder, GermanString, GermanStringColumn, InvalidData,
    Result, german, read32, take,
};
use std::collections::HashMap;

pub struct Fsst12PrefixColumn<'a> {
    decoder: Fsst12Decoder,
    headers: &'a [[u8; 16]],
    arena: &'a [u8],
}

impl<'a> Fsst12PrefixColumn<'a> {
    pub fn encode(strings: &[&[u8]]) -> Vec<u8> {
        let mut out = u32::try_from(strings.len()).unwrap().to_le_bytes().to_vec();
        GermanStringColumn::lazy_fsst12(strings).serialize(&mut out);
        out
    }
    pub fn open(mut src: &'a [u8]) -> Result<Self> {
        let n = read32(&mut src)?;
        Self::parse(src, n)
    }
    fn parse(mut src: &'a [u8], n: usize) -> Result<Self> {
        let decoder = Fsst12Decoder::deserialize(&mut src)?;
        let headers = take(&mut src, n.checked_mul(16).ok_or(InvalidData)?)?
            .as_chunks()
            .0;
        Ok(Self {
            decoder,
            headers,
            arena: src,
        })
    }
    pub fn row_count(&self) -> usize {
        self.headers.len()
    }
    pub fn get_row<'b>(&'b self, row: usize, scratch: &'b mut Vec<u8>) -> Result<&'b [u8]> {
        let bytes = self.headers.get(row).ok_or(InvalidData)?;
        let h = GermanString::from_bytes(bytes);
        if h.len <= 12 {
            return Ok(&bytes[4..4 + h.len as usize]);
        }
        h.resolve(Some(&self.decoder), self.arena, scratch)?;
        Ok(scratch)
    }
    fn filter(&self, needle: &[u8], prefix: bool) -> Result<(Vec<u32>, FilterStats)> {
        german::filter(
            self.headers.iter().map(GermanString::from_bytes),
            Some(&self.decoder),
            self.arena,
            needle,
            prefix,
        )
    }
    pub fn filter_eq(&self, needle: &[u8]) -> Result<(Vec<u32>, FilterStats)> {
        self.filter(needle, false)
    }
    pub fn filter_prefix(&self, needle: &[u8]) -> Result<(Vec<u32>, FilterStats)> {
        self.filter(needle, true)
    }
    pub fn to_flat_bytes(&self) -> Result<(Vec<u8>, Vec<u32>)> {
        let mut bytes = Vec::new();
        let mut offsets = Vec::with_capacity(self.row_count() + 1);
        offsets.push(0);
        let mut scratch = Vec::new();
        // Full decoding can validate arena coverage without making open()
        // or point lookups scan unrelated rows.
        let mut next = 0usize;
        for header in self.headers {
            let h = GermanString::from_bytes(header);
            if h.len > 12 {
                let mut payload = h.payload.as_slice();
                if read32(&mut payload)? != next {
                    return Err(InvalidData);
                }
                next = next.checked_add(read32(&mut payload)?).ok_or(InvalidData)?;
            }
            bytes.extend_from_slice(h.resolve(Some(&self.decoder), self.arena, &mut scratch)?);
            offsets.push(bytes.len().try_into().map_err(|_| InvalidData)?);
        }
        if next != self.arena.len() {
            return Err(InvalidData);
        }
        Ok((bytes, offsets))
    }
}

pub struct DictFsst12Column<'a> {
    dict: Fsst12PrefixColumn<'a>,
    count: usize,
    ids: &'a [u8],
}

impl<'a> DictFsst12Column<'a> {
    pub fn encode(strings: &[&[u8]]) -> Vec<u8> {
        Self::try_encode(strings, u32::MAX as usize).expect("dictionary exceeds u32 IDs")
    }
    pub fn try_encode(strings: &[&[u8]], limit: usize) -> Option<Vec<u8>> {
        let mut map = HashMap::new();
        let mut dict = Vec::new();
        let mut ids = Vec::with_capacity(strings.len());
        for &s in strings {
            let id = map.entry(s).or_insert_with(|| {
                dict.push(s);
                (dict.len() - 1) as u32
            });
            if dict.len() > limit {
                return None;
            }
            ids.push(*id);
        }
        let mut out = Vec::new();
        out.extend((dict.len() as u32).to_le_bytes());
        out.extend(u32::try_from(strings.len()).unwrap().to_le_bytes());
        GermanStringColumn::lazy_fsst12(&dict).serialize(&mut out);
        let at = out.len();
        FastLanesU32::encode_u32_slice(&ids, &mut out);
        // Size trailer delimits variable-width IDs without scanning headers.
        out.extend(u32::try_from(out.len() - at).unwrap().to_le_bytes());
        Some(out)
    }
    pub fn open(mut src: &'a [u8]) -> Result<Self> {
        let len = read32(&mut src)?;
        let count = read32(&mut src)?;
        if len > count || (len == 0) != (count == 0) {
            return Err(InvalidData);
        }
        let (bytes, footer) = src.split_last_chunk::<4>().ok_or(InvalidData)?;
        let n = u32::from_le_bytes(*footer) as usize;
        let (data, ids) = bytes.split_at(bytes.len().checked_sub(n).ok_or(InvalidData)?);
        Ok(Self {
            dict: Fsst12PrefixColumn::parse(data, len)?,
            count,
            ids,
        })
    }
    pub fn row_count(&self) -> usize {
        self.count
    }
    pub fn dict_len(&self) -> usize {
        self.dict.row_count()
    }
    pub fn get_row<'b>(&'b self, row: usize, scratch: &'b mut Vec<u8>) -> Result<&'b [u8]> {
        let id = FastLanesU32::get_u32(self.ids, self.count, row)?;
        self.dict.get_row(id as usize, scratch)
    }
    fn filter(&self, needle: &[u8], prefix: bool) -> Result<(Vec<u32>, FilterStats)> {
        let (found, stats) = self.dict.filter(needle, prefix)?;
        let mut rows = Vec::new();
        if !found.is_empty() {
            let mut bits = vec![0; self.dict_len().div_ceil(64)];
            for id in found {
                bits[(id >> 6) as usize] |= 1 << (id & 63);
            }
            FastLanesU32::filter_u32_in_bitmap(self.ids, self.count, &bits, &mut rows)?;
        }
        Ok((rows, stats))
    }
    pub fn filter_eq(&self, needle: &[u8]) -> Result<(Vec<u32>, FilterStats)> {
        self.filter(needle, false)
    }
    pub fn filter_prefix(&self, needle: &[u8]) -> Result<(Vec<u32>, FilterStats)> {
        self.filter(needle, true)
    }
    pub fn decode_to_dict(&self) -> Result<(Vec<u8>, Vec<u32>, Vec<u32>)> {
        let (data, offsets) = self.dict.to_flat_bytes()?;
        let mut ids = Vec::new();
        FastLanesU32::decode_u32_slice(self.ids, self.count, &mut ids)?;
        if ids.iter().any(|&id| id as usize >= self.dict_len()) {
            return Err(InvalidData);
        }
        Ok((data, offsets, ids))
    }
}
