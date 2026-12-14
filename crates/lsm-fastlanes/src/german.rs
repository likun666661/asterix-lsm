use crate::{Fsst12Decoder, Fsst12Encoder, InvalidData, Result};
#[cfg(feature = "arrow")]
use arrow_array::StringViewArray;
#[cfg(feature = "arrow")]
use arrow_buffer::Buffer;

#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct GermanString {
    pub len: u32,
    pub prefix: [u8; 4],
    pub payload: [u8; 8],
}
const _: () = assert!(size_of::<GermanString>() == 16);

impl GermanString {
    fn new(s: &[u8]) -> Self {
        let mut h = Self {
            len: s.len().try_into().expect("string exceeds 4 GiB"),
            ..Self::default()
        };
        let n = s.len().min(4);
        h.prefix[..n].copy_from_slice(&s[..n]);
        if (5..=12).contains(&s.len()) {
            h.payload[..s.len() - 4].copy_from_slice(&s[4..]);
        }
        h
    }
    pub fn len_and_prefix(&self) -> u64 {
        u64::from(self.len) | (u64::from(u32::from_le_bytes(self.prefix)) << 32)
    }
    fn inline(&self) -> &[u8] {
        // SAFETY: repr(C) places the two byte arrays contiguously, at
        // offsets 4 and 8. Borrow from the entire header, not a subfield.
        assert!(self.len <= 12);
        unsafe {
            std::slice::from_raw_parts(
                std::ptr::from_ref(self).cast::<u8>().add(4),
                self.len as usize,
            )
        }
    }
    pub(crate) fn from_bytes(b: &[u8; 16]) -> Self {
        Self {
            len: u32::from_le_bytes(b[..4].try_into().unwrap()),
            prefix: b[4..8].try_into().unwrap(),
            payload: b[8..].try_into().unwrap(),
        }
    }
    pub(crate) fn resolve<'a>(
        &'a self,
        decoder: Option<&Fsst12Decoder>,
        arena: &'a [u8],
        scratch: &'a mut Vec<u8>,
    ) -> Result<&'a [u8]> {
        if self.len <= 12 {
            return Ok(self.inline());
        }
        let at = u32::from_le_bytes(self.payload[..4].try_into().unwrap()) as usize;
        let rest = arena.get(at..).ok_or(InvalidData)?;
        let n = self.len as usize;
        if let Some(d) = decoder {
            let size = u32::from_le_bytes(self.payload[4..].try_into().unwrap()) as usize;
            d.decode_one(rest.get(..size).ok_or(InvalidData)?, scratch)?;
            if scratch.len() != n || !scratch.starts_with(&self.prefix) {
                return Err(InvalidData);
            }
            Ok(scratch)
        } else {
            rest.get(..n).ok_or(InvalidData)
        }
    }
}

/// Counts headers, i.e. unique entries for a dictionary. Resolved includes
/// long strings decided from the four prefix bytes alone.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterStats {
    pub prefix_rejected: usize,
    pub inline_resolved: usize,
    pub fsst_decoded: usize,
    pub raw_compared: usize,
}
pub(crate) fn filter(
    headers: impl Iterator<Item = GermanString>,
    decoder: Option<&Fsst12Decoder>,
    arena: &[u8],
    needle: &[u8],
    prefix: bool,
) -> Result<(Vec<u32>, FilterStats)> {
    let key = GermanString::new(needle);
    let lp = key.len_and_prefix();
    let mask = u32::MAX
        .checked_shr((4 - needle.len().min(4)) as u32 * 8)
        .unwrap_or(0);
    let mut stats = FilterStats::default();
    let mut rows = Vec::new();
    let mut scratch = Vec::new();
    for (i, h) in headers.enumerate() {
        let reject = if prefix {
            h.len < key.len
                || (u32::from_le_bytes(h.prefix) ^ u32::from_le_bytes(key.prefix)) & mask != 0
        } else {
            h.len_and_prefix() != lp
        };
        if reject {
            stats.prefix_rejected += 1;
            continue;
        }
        let matched = if needle.len() <= 4 {
            stats.inline_resolved += 1;
            true
        } else if h.len <= 12 {
            stats.inline_resolved += 1;
            if prefix {
                h.inline().starts_with(needle)
            } else {
                h.payload == key.payload
            }
        } else {
            if decoder.is_some() {
                stats.fsst_decoded += 1;
            } else {
                stats.raw_compared += 1;
            }
            h.resolve(decoder, arena, &mut scratch)?.starts_with(needle)
        };
        if matched {
            rows.push(i as u32);
        }
    }
    Ok((rows, stats))
}

pub enum Backing {
    Raw(Vec<u8>),
    Fsst12 {
        decoder: Fsst12Decoder,
        arena: Vec<u8>,
    },
}
pub struct GermanStringColumn {
    headers: Vec<GermanString>,
    backing: Backing,
}
impl GermanStringColumn {
    pub fn raw(strings: &[&[u8]]) -> Self {
        Self::build(strings, None)
    }
    pub fn lazy_fsst12(strings: &[&[u8]]) -> Self {
        let long: Vec<_> = strings.iter().copied().filter(|s| s.len() > 12).collect();
        Self::build(strings, Some(Fsst12Encoder::train(&long)))
    }
    fn build(strings: &[&[u8]], encoder: Option<Fsst12Encoder>) -> Self {
        let mut arena = Vec::new();
        let mut headers = Vec::with_capacity(strings.len());
        for &s in strings {
            let mut h = GermanString::new(s);
            if s.len() > 12 {
                let at = arena.len();
                if let Some(e) = &encoder {
                    e.encode(s, &mut arena);
                    h.payload[4..].copy_from_slice(&((arena.len() - at) as u32).to_le_bytes());
                } else {
                    arena.extend_from_slice(s);
                }
                assert!(u32::try_from(arena.len()).is_ok());
                h.payload[..4].copy_from_slice(&(at as u32).to_le_bytes());
            }
            headers.push(h);
        }
        let backing = match encoder {
            Some(e) => Backing::Fsst12 {
                decoder: e.decoder(),
                arena,
            },
            None => Backing::Raw(arena),
        };
        Self { headers, backing }
    }
    fn parts(&self) -> (Option<&Fsst12Decoder>, &[u8]) {
        match &self.backing {
            Backing::Raw(b) => (None, b),
            Backing::Fsst12 { decoder, arena } => (Some(decoder), arena),
        }
    }
    pub fn headers(&self) -> &[GermanString] {
        &self.headers
    }
    pub fn get_into<'a>(&'a self, row: usize, scratch: &'a mut Vec<u8>) -> &'a [u8] {
        let (d, b) = self.parts();
        self.headers[row].resolve(d, b, scratch).unwrap()
    }
    pub fn filter_eq(&self, needle: &[u8]) -> (Vec<u32>, FilterStats) {
        let (d, b) = self.parts();
        filter(self.headers.iter().copied(), d, b, needle, false).unwrap()
    }
    pub fn filter_prefix(&self, needle: &[u8]) -> (Vec<u32>, FilterStats) {
        let (d, b) = self.parts();
        filter(self.headers.iter().copied(), d, b, needle, true).unwrap()
    }
    pub fn to_flat_bytes(&self) -> (Vec<u8>, Vec<u32>) {
        let mut offsets = vec![0];
        let mut bytes = Vec::new();
        let mut scratch = Vec::new();
        for row in 0..self.headers.len() {
            bytes.extend_from_slice(self.get_into(row, &mut scratch));
            offsets.push(bytes.len().try_into().expect("column exceeds 4 GiB"));
        }
        (bytes, offsets)
    }
    #[cfg(feature = "arrow")]
    pub fn to_string_view(&self) -> Result<StringViewArray> {
        let mut views = Vec::with_capacity(self.headers.len());
        let mut data = Vec::new();
        let mut scratch = Vec::new();
        for (i, h) in self.headers.iter().enumerate() {
            let payload = if h.len <= 12 {
                u64::from_le_bytes(h.payload)
            } else {
                let offset = u32::try_from(data.len()).map_err(|_| InvalidData)?;
                data.extend_from_slice(self.get_into(i, &mut scratch));
                u64::from(offset) << 32 // Arrow stores buffer index before offset
            };
            views.push(u128::from(h.len_and_prefix()) | (u128::from(payload) << 64));
        }
        StringViewArray::try_new(views.into(), vec![Buffer::from(data)], None)
            .map_err(|_| InvalidData)
    }
    pub(crate) fn serialize(&self, out: &mut Vec<u8>) {
        let (decoder, b) = self.parts();
        decoder.unwrap().serialize(out);
        for h in &self.headers {
            out.extend(h.len_and_prefix().to_le_bytes());
            out.extend(h.payload);
        }
        out.extend_from_slice(b);
    }
}
