//! In-memory point and range filters. Numeric byte keys use big-endian order.

mod aeris;
mod bits;
mod bloom_adapter;
mod grf;
mod proteus;
mod snarf;
mod surf;

pub use aeris::{AerisFilter, MementoFilter};
pub use bloom_adapter::{BlockedBloom, BlockedBloomAdapter};
pub use grf::{Grf, LsmShape, SmallRunSet};
pub use proteus::Proteus;
pub use snarf::{BLOCK_KEYS, Snarf};
pub use surf::{SuRF, SuffixMode};

pub trait PointFilter: Send + Sync {
    fn may_contain_bytes(&self, key: &[u8]) -> bool;

    fn may_contain_u64(&self, key: u64) -> bool {
        self.may_contain_bytes(&key.to_be_bytes())
    }

    fn memory_bytes(&self) -> usize;

    fn bits_per_key(&self, num_keys: usize) -> f64 {
        if num_keys == 0 {
            0.0
        } else {
            self.memory_bytes() as f64 * 8.0 / num_keys as f64
        }
    }
}

pub trait RangeFilter: PointFilter {
    /// Inclusive closed range. True if any inserted key lies in the range.
    fn may_contain_range_bytes(&self, low: &[u8], high: &[u8]) -> bool;

    fn may_contain_range_u64(&self, low: u64, high: u64) -> bool {
        low <= high && self.may_contain_range_bytes(&low.to_be_bytes(), &high.to_be_bytes())
    }
}

/// Convert lexical byte endpoints into the inclusive domain of 8-byte keys.
fn numeric_range(low: &[u8], high: &[u8]) -> Option<(u64, u64)> {
    fn padded(bytes: &[u8]) -> u64 {
        let len = bytes.len().min(8);
        let mut key = [0; 8];
        key[..len].copy_from_slice(&bytes[..len]);
        u64::from_be_bytes(key)
    }
    let start = padded(low);
    let end = padded(high);
    let start = if low.len() > 8 {
        start.checked_add(1)?
    } else {
        start
    };
    let end = if high.len() < 8 {
        end.checked_sub(1)?
    } else {
        end
    };
    (start <= end).then_some((start, end))
}

#[cfg(test)]
mod tests;
