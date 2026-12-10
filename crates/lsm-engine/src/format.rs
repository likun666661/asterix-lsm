use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::error::corrupt;
use crate::{Error, Result};

pub(crate) const MAX_RECORD: usize = 64 << 20;
pub(crate) const HEADER: usize = 12;

pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

pub(crate) fn write_frame(file: &mut File, payload: &[u8]) -> Result<()> {
    if payload.len() > MAX_RECORD {
        return Err(Error::RecordTooLarge(MAX_RECORD));
    }
    let len = payload.len() as u32;
    let mut header = [0; HEADER];
    header[..4].copy_from_slice(&len.to_le_bytes());
    header[4..8].copy_from_slice(&(!len).to_le_bytes());
    header[8..].copy_from_slice(&crc32fast::hash(payload).to_le_bytes());
    file.write_all(&header)?;
    file.write_all(payload)?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) enum Tail {
    /// A WAL append may be torn, including its final complete-length payload.
    Wal,
    /// Complete manifest checksum failures are fatal. Later deletes may have
    /// relied on a successfully committed edit.
    Manifest,
    /// Rotation syncs older WALs before the next WAL can receive writes.
    Strict,
}

/// Replay the valid prefix and make subsequent appends overwrite any torn tail.
pub(crate) fn replay(
    file: &mut File,
    tail: Tail,
    mut apply: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let end = file.metadata()?.len();
    let mut pos = file.stream_position()?;
    let mut header = [0; HEADER];
    let mut payload = Vec::new();
    while end - pos >= HEADER as u64 {
        file.read_exact(&mut header)?;
        let len = u32::from_le_bytes(header[..4].try_into().unwrap());
        let check = u32::from_le_bytes(header[4..8].try_into().unwrap());
        if check != !len || len as usize > MAX_RECORD {
            if matches!(tail, Tail::Wal) && end - pos == HEADER as u64 {
                break;
            }
            return Err(corrupt(format!("invalid frame length at byte {pos}")));
        }
        let next = pos + HEADER as u64 + u64::from(len);
        if next > end {
            break;
        }
        payload.resize(len as usize, 0);
        file.read_exact(&mut payload)?;
        let crc = u32::from_le_bytes(header[8..].try_into().unwrap());
        if crc32fast::hash(&payload) != crc {
            if next == end && matches!(tail, Tail::Wal) {
                break;
            }
            return Err(corrupt(format!("frame checksum mismatch at byte {pos}")));
        }
        apply(&payload)?;
        pos = next;
    }
    if pos != end {
        if matches!(tail, Tail::Strict) {
            return Err(corrupt(format!("truncated frame at byte {pos}")));
        }
        file.set_len(pos)?;
        file.sync_all()?;
    }
    file.seek(SeekFrom::Start(pos))?;
    Ok(())
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

pub(crate) struct Decoder<'a>(&'a [u8]);

impl<'a> Decoder<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (part, rest) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| corrupt("short block or record"))?;
        self.0 = rest;
        Ok(part)
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub(crate) fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }

    pub(crate) fn remaining(&mut self) -> &'a [u8] {
        std::mem::take(&mut self.0)
    }

    pub(crate) fn remaining_len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(corrupt("unexpected trailing bytes"))
        }
    }
}
