use super::{PathStep, schema::StepRef};
use crate::{Error, Result, error::corrupt};

pub(crate) fn put_var(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_var(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

pub(crate) fn put_u32(out: &mut Vec<u8>, n: usize) -> Result<()> {
    let n = u32::try_from(n).map_err(|_| Error::Exhausted)?;
    out.extend_from_slice(&n.to_le_bytes());
    Ok(())
}

pub(crate) fn put_path<'a>(out: &mut Vec<u8>, len: usize, path: impl Iterator<Item = StepRef<'a>>) {
    put_var(out, len as u64);
    for step in path {
        match step {
            StepRef::Field(name) => {
                out.push(0);
                put_bytes(out, name.as_bytes());
            }
            StepRef::Each => out.push(1),
        }
    }
}

pub(crate) struct Input<'a>(pub &'a [u8]);

impl<'a> Input<'a> {
    pub fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| corrupt("truncated AMAX data"))?;
        self.0 = rest;
        Ok(bytes)
    }

    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u32(&mut self) -> Result<usize> {
        Ok(u32::from_le_bytes(self.fixed()?) as usize)
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.fixed()?))
    }
    pub fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().unwrap())
    }

    pub fn var(&mut self) -> Result<u64> {
        let mut n = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            if shift == 63 && byte > 1 {
                break;
            }
            n |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Ok(n);
            }
        }
        Err(corrupt("invalid AMAX varint"))
    }

    pub fn len(&mut self) -> Result<usize> {
        usize::try_from(self.var()?).map_err(|_| corrupt("AMAX length"))
    }

    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.len()?;
        self.take(len)
    }

    pub fn string(&mut self) -> Result<&'a str> {
        std::str::from_utf8(self.bytes()?).map_err(|_| corrupt("AMAX UTF-8"))
    }

    pub fn path(&mut self) -> Result<Vec<PathStep>> {
        let len = self.len()?;
        if len > super::json::MAX_DEPTH {
            return Err(corrupt("AMAX path length"));
        }
        (0..len)
            .map(|_| match self.byte()? {
                0 => Ok(PathStep::field(self.string()?)),
                1 => Ok(PathStep::Each),
                _ => Err(corrupt("AMAX path step")),
            })
            .collect()
    }

    pub fn finish(self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(corrupt("trailing AMAX data"))
        }
    }
}
