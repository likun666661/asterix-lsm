use std::fs::File;
use std::io::{BufWriter, Write};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::Result;

/// A shared token bucket represented by virtual finish time. Reserving a
/// slice under the lock gives each writer a place in line; sleeping is unlocked.
pub(crate) struct Bandwidth {
    bytes_per_sec: f64,
    finish: Mutex<Instant>,
}

impl Bandwidth {
    pub(crate) fn new(mb_per_sec: f64) -> Self {
        Self {
            bytes_per_sec: mb_per_sec * 1_000_000.0,
            finish: Mutex::new(Instant::now()),
        }
    }

    fn charge(&self, bytes: usize) {
        const BURST: Duration = Duration::from_millis(10);
        let wait_until = {
            let mut finish = self.finish.lock();
            let now = Instant::now();
            *finish = (*finish).max(now - BURST)
                + Duration::from_secs_f64(bytes as f64 / self.bytes_per_sec);
            *finish
        };
        thread::sleep(wait_until.saturating_duration_since(Instant::now()));
    }

    fn chunk_bytes(&self) -> usize {
        ((self.bytes_per_sec * 0.005) as usize).clamp(1, 64 << 10)
    }
}

pub(crate) struct BackgroundWriter<'a> {
    file: BufWriter<File>,
    limiter: Option<&'a Bandwidth>,
    sync_every: usize,
    dirty: usize,
    pub(crate) offset: u64,
}

impl<'a> BackgroundWriter<'a> {
    pub(crate) fn new(file: File, limiter: Option<&'a Bandwidth>, sync_every: usize) -> Self {
        Self {
            file: BufWriter::with_capacity(128 << 10, file),
            limiter,
            sync_every,
            dirty: 0,
            offset: 0,
        }
    }

    pub(crate) fn write(&mut self, mut data: &[u8]) -> Result<()> {
        while !data.is_empty() {
            let mut len = self
                .limiter
                .map_or(data.len(), |limiter| limiter.chunk_bytes().min(data.len()));
            if self.sync_every != 0 {
                len = len.min(self.sync_every - self.dirty);
            }
            if let Some(limiter) = self.limiter {
                limiter.charge(len);
            }
            self.file.write_all(&data[..len])?;
            self.offset += len as u64;
            self.dirty += len;
            data = &data[len..];
            if self.sync_every != 0 && self.dirty == self.sync_every {
                self.file.flush()?;
                self.file.get_ref().sync_data()?;
                self.dirty = 0;
            }
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<u64> {
        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        Ok(self.offset)
    }
}
