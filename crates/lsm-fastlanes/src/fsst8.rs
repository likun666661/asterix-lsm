use crate::{
    InvalidData, Result,
    symbols::{Lookup, Table},
};

pub struct Fsst8Encoder(Lookup);
pub struct Fsst8Decoder(Table<512>);
impl Fsst8Encoder {
    pub fn train(strings: &[&[u8]]) -> Self {
        Self(Lookup::train(strings, false))
    }
    pub fn decoder(&self) -> Fsst8Decoder {
        let mut table = Table::new(&self.0.symbols);
        table.add_literals(256);
        Fsst8Decoder(table)
    }
    pub fn encode(&self, mut s: &[u8], out: &mut Vec<u8>) {
        while !s.is_empty() {
            let (code, n) = self.0.find(s);
            out.push(code as u8);
            if code == u16::MAX {
                out.push(s[0]);
            }
            s = &s[n..];
        }
    }
}
impl Fsst8Decoder {
    pub fn serialize(&self, out: &mut Vec<u8>) {
        self.0.serialize(0, out)
    }
    pub fn decode_one(&self, compressed: &[u8], out: &mut Vec<u8>) -> Result<()> {
        let mut writer = self.0.writer(out, compressed.len())?;
        // A lookahead byte selects a literal from the upper table half
        // on escape. Peel the final byte to keep lookahead in bounds.
        let mut i = 0;
        while i + 1 < compressed.len() {
            let code = compressed[i];
            let literal = 256 + compressed[i + 1] as usize;
            let escape = code == 255;
            writer.emit(if escape { literal } else { code as usize });
            i += 1 + usize::from(escape);
        }
        if let Some(&last) = compressed.get(i) {
            if last == 255 {
                return Err(InvalidData);
            }
            writer.emit(last as usize);
        }
        writer.finish()
    }
}
