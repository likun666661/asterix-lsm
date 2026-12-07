use crate::sstable::block::DataBlock;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LookupStats {
    pub keys_requested: u64,
    pub keys_found: u64,
    pub bloom_checks: u64,
    pub bloom_positives: u64,
    pub blocks_fetched: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

pub(crate) struct Cursor {
    pub(crate) slot: usize,
    pub(crate) block: Option<Arc<DataBlock>>,
    pub(crate) entry: usize,
    pub(crate) pax: Option<crate::sstable::pax::PointStripe>,
}

impl Cursor {
    pub(crate) fn new() -> Self {
        Self {
            slot: 0,
            block: None,
            entry: 0,
            pax: None,
        }
    }
}

pub(crate) fn gallop<T>(items: &[T], start: usize, before: impl Fn(&T) -> bool) -> usize {
    let tail = &items[start..];
    if tail.first().is_none_or(|item| !before(item)) {
        return start;
    }
    let mut lower = 1;
    let mut upper = 2;
    while upper < tail.len() && before(&tail[upper - 1]) {
        lower = upper;
        upper = upper.saturating_mul(2);
    }
    start + lower + tail[lower..upper.min(tail.len())].partition_point(before)
}
