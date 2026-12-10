use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use lsm_engine::{Result, schemaless::BlobStore};
use parking_lot::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloudProfile {
    LocalS3,
    S3ExpressOneZone,
    S3Standard,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct S3CostRates {
    pub get_per_1k_usd: f64,
    pub put_per_1k_usd: f64,
    pub download_per_gb_usd: f64,
    pub upload_per_gb_usd: f64,
}

impl CloudProfile {
    pub fn name(self) -> &'static str {
        match self {
            Self::LocalS3 => "LocalS3",
            Self::S3ExpressOneZone => "S3Express",
            Self::S3Standard => "S3Standard",
        }
    }

    pub fn ttfb_ms(self) -> u64 {
        match self {
            Self::LocalS3 => 0,
            Self::S3ExpressOneZone => 2,
            Self::S3Standard => 20,
        }
    }

    pub fn bandwidth_mb_per_s(self) -> f64 {
        match self {
            Self::LocalS3 => f64::INFINITY,
            Self::S3ExpressOneZone => 2000.0,
            Self::S3Standard => 1000.0,
        }
    }

    pub fn rates(self) -> S3CostRates {
        let (get, put) = match self {
            Self::S3ExpressOneZone => (0.00003, 0.00113),
            Self::LocalS3 | Self::S3Standard => (0.0004, 0.005),
        };
        // Same-region access. Callers can supply transfer rates for other
        // routes when pricing a recorded window.
        S3CostRates {
            get_per_1k_usd: get,
            put_per_1k_usd: put,
            download_per_gb_usd: 0.0,
            upload_per_gb_usd: 0.0,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CloudStats {
    pub get_calls: u64,
    pub get_bytes: u64,
    pub put_calls: u64,
    pub put_bytes: u64,
    pub head_calls: u64,
    pub delete_calls: u64,
}

impl CloudStats {
    /// HEAD is billed at the GET rate. DELETE is free. GB is decimal.
    pub fn estimated_usd(self, rates: S3CostRates) -> f64 {
        (self.get_calls as f64 + self.head_calls as f64) * rates.get_per_1k_usd / 1000.0
            + self.put_calls as f64 * rates.put_per_1k_usd / 1000.0
            + self.get_bytes as f64 * rates.download_per_gb_usd / 1e9
            + self.put_bytes as f64 * rates.upload_per_gb_usd / 1e9
    }
}

/// One shared transfer lane and independent request latency. Call counters
/// include attempted operations and the modeled part/init/complete requests of
/// successful multipart uploads. Transport retries are internal to the adapter.
pub struct MeteredBlobStore {
    inner: Arc<dyn BlobStore>,
    profile: CloudProfile,
    transfer_ready: Mutex<Instant>,
    get_calls: AtomicU64,
    get_bytes: AtomicU64,
    put_calls: AtomicU64,
    put_bytes: AtomicU64,
    head_calls: AtomicU64,
    delete_calls: AtomicU64,
}

impl MeteredBlobStore {
    pub fn new(inner: Arc<dyn BlobStore>, profile: CloudProfile) -> Self {
        Self {
            inner,
            profile,
            transfer_ready: Mutex::new(Instant::now()),
            get_calls: AtomicU64::new(0),
            get_bytes: AtomicU64::new(0),
            put_calls: AtomicU64::new(0),
            put_bytes: AtomicU64::new(0),
            head_calls: AtomicU64::new(0),
            delete_calls: AtomicU64::new(0),
        }
    }

    pub fn profile(&self) -> CloudProfile {
        self.profile
    }

    pub fn stats(&self) -> CloudStats {
        CloudStats {
            get_calls: self.get_calls.load(Relaxed),
            get_bytes: self.get_bytes.load(Relaxed),
            put_calls: self.put_calls.load(Relaxed),
            put_bytes: self.put_bytes.load(Relaxed),
            head_calls: self.head_calls.load(Relaxed),
            delete_calls: self.delete_calls.load(Relaxed),
        }
    }

    pub fn reset_stats(&self) {
        for counter in [
            &self.get_calls,
            &self.get_bytes,
            &self.put_calls,
            &self.put_bytes,
            &self.head_calls,
            &self.delete_calls,
        ] {
            counter.store(0, Relaxed);
        }
    }

    fn ttfb(&self) {
        let ms = self.profile.ttfb_ms();
        if ms != 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }

    fn pace(&self, bytes: u64) {
        let seconds = bytes as f64 / (self.profile.bandwidth_mb_per_s() * 1e6);
        if seconds > 0.0 {
            let deadline = {
                let mut ready = self.transfer_ready.lock();
                *ready = (*ready).max(Instant::now()) + Duration::from_secs_f64(seconds);
                *ready
            };
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
        }
    }

    fn download(&self, read: impl FnOnce() -> Result<Vec<u8>>) -> Result<Vec<u8>> {
        self.get_calls.fetch_add(1, Relaxed);
        self.ttfb();
        let data = read()?;
        self.pace(data.len() as u64);
        self.get_bytes.fetch_add(data.len() as u64, Relaxed);
        Ok(data)
    }

    fn upload(&self, bytes: u64, calls: u64, write: impl FnOnce() -> Result<()>) -> Result<()> {
        self.put_calls.fetch_add(1, Relaxed);
        self.ttfb();
        self.pace(bytes);
        write()?;
        self.put_calls.fetch_add(calls - 1, Relaxed);
        self.put_bytes.fetch_add(bytes, Relaxed);
        Ok(())
    }
}

impl BlobStore for MeteredBlobStore {
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        self.upload(data.len() as u64, 1, || self.inner.put(key, data))
    }

    fn put_file(&self, key: &str, path: &Path) -> Result<()> {
        let bytes = path.metadata()?.len();
        self.upload(bytes, self.put_file_request_count(bytes), || {
            self.inner.put_file(key, path)
        })
    }

    fn put_file_request_count(&self, bytes: u64) -> u64 {
        self.inner.put_file_request_count(bytes)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.download(|| self.inner.get(key))
    }

    fn get_range(&self, key: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        if len == 0 {
            if self.head_len(key)? < offset {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
            return Ok(Vec::new());
        }
        self.download(|| self.inner.get_range(key, offset, len))
    }

    fn head_len(&self, key: &str) -> Result<u64> {
        self.head_calls.fetch_add(1, Relaxed);
        self.ttfb();
        self.inner.head_len(key)
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.delete_calls.fetch_add(1, Relaxed);
        self.ttfb();
        self.inner.delete(key)
    }

    fn exists(&self, key: &str) -> Result<bool> {
        self.head_calls.fetch_add(1, Relaxed);
        self.ttfb();
        self.inner.exists(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsm_engine::schemaless::LocalFsBlobStore;

    #[test]
    fn request_and_transfer_metering_is_exact_and_resettable() {
        let dir = tempfile::tempdir().unwrap();
        let inner = Arc::new(LocalFsBlobStore::new(dir.path().join("store")).unwrap());
        let meter = MeteredBlobStore::new(inner, CloudProfile::LocalS3);
        meter.put("key", b"abcdef").unwrap();
        let file = dir.path().join("upload");
        std::fs::write(&file, b"new").unwrap();
        meter.put_file("key2", &file).unwrap();
        assert_eq!(meter.get("key").unwrap(), b"abcdef");
        assert_eq!(meter.get_range("key", 2, 3).unwrap(), b"cde");
        assert!(meter.get_range("key", 5, 2).is_err());
        assert!(meter.exists("key").unwrap());
        assert!(!meter.exists("missing").unwrap());
        assert_eq!(meter.head_len("key").unwrap(), 6);
        meter.delete("key").unwrap();
        let stats = meter.stats();
        assert_eq!(
            stats,
            CloudStats {
                get_calls: 3,
                get_bytes: 9,
                put_calls: 2,
                put_bytes: 9,
                head_calls: 3,
                delete_calls: 1,
            }
        );
        let expected = 6.0 * 0.0004 / 1000.0 + 2.0 * 0.005 / 1000.0;
        assert_eq!(stats.estimated_usd(meter.profile().rates()), expected);
        let rates = S3CostRates {
            download_per_gb_usd: 0.09,
            upload_per_gb_usd: 0.01,
            ..meter.profile().rates()
        };
        assert_eq!(
            stats.estimated_usd(rates),
            expected + 9.0 * 0.09 / 1e9 + 9.0 * 0.01 / 1e9
        );
        assert_eq!(
            CloudProfile::S3ExpressOneZone.rates().get_per_1k_usd,
            0.00003
        );
        assert_eq!(
            CloudProfile::S3ExpressOneZone.rates().put_per_1k_usd,
            0.00113
        );
        meter.reset_stats();
        assert_eq!(meter.stats(), CloudStats::default());
    }

    #[test]
    fn parallel_reads_are_paced_and_counted() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(LocalFsBlobStore::new(dir.path()).unwrap());
        let bytes = 2_000_000;
        store.put("key", &vec![1; bytes * 4]).unwrap();
        let meter = MeteredBlobStore::new(store, CloudProfile::S3Standard);
        let start = Instant::now();
        std::thread::scope(|scope| {
            for i in 0..4 {
                let meter = &meter;
                scope.spawn(move || {
                    assert_eq!(
                        meter
                            .get_range("key", (i * bytes) as u64, bytes)
                            .unwrap()
                            .len(),
                        bytes
                    )
                });
            }
        });
        assert!(start.elapsed() >= Duration::from_millis(28));
        assert_eq!(meter.stats().get_calls, 4);
        assert_eq!(meter.stats().get_bytes, 8_000_000);
    }
}
