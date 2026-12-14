use crate::{
    InvalidData, Result,
    symbols::{Lookup, Symbol, Table},
    take,
};

pub struct Fsst12Encoder(Lookup);
pub struct Fsst12Decoder(Table<4096>);
impl Fsst12Encoder {
    pub fn train(strings: &[&[u8]]) -> Self {
        Self(Lookup::train(strings, true))
    }
    pub fn decoder(&self) -> Fsst12Decoder {
        Fsst12Decoder(Table::new(&self.0.symbols))
    }
    pub fn encode(&self, mut s: &[u8], out: &mut Vec<u8>) {
        while !s.is_empty() {
            let (a, n) = self.0.find(s);
            s = &s[n..];
            if s.is_empty() {
                out.extend(a.to_le_bytes());
                break;
            }
            let (b, n) = self.0.find(s);
            s = &s[n..];
            out.extend([a as u8, ((a >> 8) | (b << 4)) as u8, (b >> 4) as u8]);
        }
    }
}
impl Fsst12Decoder {
    /// The literal prefix and unused slots are implicit on disk.
    pub fn serialize(&self, out: &mut Vec<u8>) {
        self.0.serialize(256, out)
    }
    pub fn deserialize(src: &mut &[u8]) -> Result<Self> {
        let n = u16::from_le_bytes(take(src, 2)?.try_into().unwrap()) as usize;
        if n > 3840 {
            return Err(InvalidData);
        }
        let mut syms: Vec<_> = (0..=255).map(|b| Symbol::new(&[b])).collect();
        for _ in 0..n {
            let len = take(src, 1)?[0] as usize;
            if !(2..=8).contains(&len) {
                return Err(InvalidData);
            }
            syms.push(Symbol::new(take(src, len)?));
        }
        Ok(Self(Table::new(&syms)))
    }
    pub fn decode_one(&self, compressed: &[u8], out: &mut Vec<u8>) -> Result<()> {
        let (pairs, rest) = compressed.as_chunks::<3>();
        let mut writer = self.0.writer(out, pairs.len() * 2 + 1)?;
        for &[a, b, c] in pairs {
            writer.emit(a as usize | ((b as usize & 15) << 8));
            writer.emit((b as usize >> 4) | ((c as usize) << 4));
        }
        match rest {
            [] => {}
            &[a, b] if b < 16 => writer.emit(a as usize | ((b as usize) << 8)),
            _ => return Err(InvalidData),
        }
        writer.finish()
    }
}
