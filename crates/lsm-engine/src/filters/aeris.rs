use xxhash_rust::xxh3::xxh3_128;

use super::bits::{Bits, Ranked};
use super::{PointFilter, RangeFilter, numeric_range};

const MAX_PARTITIONS_PER_QUERY: u64 = 128;

fn fingerprint(partition: u64) -> u128 {
    xxh3_128(&partition.to_be_bytes())
}

fn top(hash: u128, width: usize) -> u64 {
    hash.checked_shr((128 - width) as u32).unwrap_or(0) as u64
}

fn extension(hash: u128, initial: usize, width: usize) -> u64 {
    top(hash << initial, width)
}

struct Keepsakes {
    memento_bits: usize,
    quotient_bits: usize,
    remainder_bits: usize,
    bounds: Option<(u64, u64)>,
    slots: Ranked,
    boxes: Ranked,
    remainders: Bits,
    mementos: Bits,
    len: usize,
}

impl Keepsakes {
    fn build(keys: &[u64], bits_per_key: f64, max_range: u64, reverse: bool) -> (Self, Vec<u64>) {
        assert!(
            keys.windows(2).all(|w| w[0] < w[1]),
            "Memento requires sorted unique keys"
        );
        let m = (u64::BITS - max_range.max(1).saturating_sub(1).leading_zeros()).min(63) as usize;
        let partitions = usize::from(!keys.is_empty())
            + keys.windows(2).filter(|w| w[0] >> m != w[1] >> m).count();
        let q = (usize::BITS - partitions.max(1).saturating_sub(1).leading_zeros()) as usize;
        let budget = (keys.len() as f64 * bits_per_key) as usize;
        let fixed_bits = keys.len() * (m + 1) + (1 << q) * 2;
        let r = (budget.saturating_sub(fixed_bits) / partitions.max(1))
            .clamp(1, 32)
            .min(64 - q);
        let mask = (1 << m) - 1;
        let mut entries: Vec<_> = keys
            .iter()
            .map(|&key| (top(fingerprint(key >> m), q + r), key))
            .collect();
        entries.sort_unstable();
        let mut slots = Bits::default();
        let mut boxes = Bits::default();
        let mut remainders = Bits::default();
        let mut mementos = Bits::default();
        let mut backing = Vec::with_capacity(if reverse { keys.len() } else { 0 });
        let mut current_slot = 0;
        let mut len = 0;
        let mut values = Vec::new();
        for group in entries.chunk_by(|a, b| a.0 == b.0) {
            let fp = group[0].0;
            let slot = (fp >> r) as usize;
            // Unary slot directory: each one ends a slot, each zero is a box.
            for _ in current_slot..slot {
                slots.push(1, 1);
            }
            current_slot = slot;
            slots.zeros(1);
            len += 1;
            remainders.push(fp & ((1 << r) - 1), r);
            if reverse {
                backing.extend(group.iter().map(|entry| entry.1));
            }
            values.clear();
            values.extend(group.iter().map(|entry| entry.1 & mask));
            values.sort_unstable();
            for (i, &value) in values.iter().enumerate() {
                boxes.push(u64::from(i == 0), 1);
                mementos.push(value, m);
            }
        }
        for _ in current_slot..(1 << q) {
            slots.push(1, 1);
        }
        remainders.shrink();
        mementos.shrink();
        let bounds = keys.first().zip(keys.last()).map(|(&lo, &hi)| (lo, hi));
        let filter = Self {
            memento_bits: m,
            quotient_bits: q,
            remainder_bits: r,
            bounds,
            slots: Ranked::build(slots, true),
            boxes: Ranked::build(boxes, true),
            remainders,
            mementos,
            len,
        };
        (filter, backing)
    }

    fn initial_bits(&self) -> usize {
        self.quotient_bits + self.remainder_bits
    }

    fn box_id(&self, hash: u128) -> Option<usize> {
        let prefix = top(hash, self.initial_bits());
        let slot = (prefix >> self.remainder_bits) as usize;
        let remainder = prefix & ((1 << self.remainder_bits) - 1);
        let start = if slot == 0 {
            0
        } else {
            self.slots.select1(slot - 1) + 1 - slot
        };
        let end = self.slots.select1(slot) - slot;
        (start..end).find(|&i| {
            self.remainders
                .get(i * self.remainder_bits, self.remainder_bits)
                == remainder
        })
    }

    fn box_range(&self, index: usize) -> std::ops::Range<usize> {
        self.boxes.select1(index)..if index + 1 == self.len {
            self.boxes.len()
        } else {
            self.boxes.select1(index + 1)
        }
    }

    fn mask(&self) -> u64 {
        (1 << self.memento_bits) - 1
    }

    fn contains(&self, data: &Bits, range: std::ops::Range<usize>, lo: u64, hi: u64) -> bool {
        let (mut left, mut right) = (range.start, range.end);
        while left < right {
            let mid = left + (right - left) / 2;
            if data.get(mid * self.memento_bits, self.memento_bits) < lo {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        left < range.end && data.get(left * self.memento_bits, self.memento_bits) <= hi
    }

    fn limits(&self, low: u64, high: u64) -> Option<(u64, u64, u64, u64)> {
        let (min, max) = self.bounds?;
        let (lo, hi) = (low.max(min), high.min(max));
        (lo <= hi).then_some((lo, hi, lo >> self.memento_bits, hi >> self.memento_bits))
    }

    fn memento_range(&self, partition: u64, begin: u64, end: u64, lo: u64, hi: u64) -> (u64, u64) {
        let low = if partition == begin {
            lo & self.mask()
        } else {
            0
        };
        let high = if partition == end {
            hi & self.mask()
        } else {
            self.mask()
        };
        (low, high)
    }

    fn heap_bytes(&self) -> usize {
        self.slots.memory_bytes()
            + self.boxes.memory_bytes()
            + self.remainders.memory_bytes()
            + self.mementos.memory_bytes()
    }
}

pub struct MementoFilter(Keepsakes);

impl MementoFilter {
    pub fn build(keys: &[u64], bits_per_key: f64, max_range: u64) -> Self {
        Self(Keepsakes::build(keys, bits_per_key, max_range, false).0)
    }

    fn probe(&self, low: u64, high: u64) -> bool {
        let filter = &self.0;
        let Some((lo, hi, begin, end)) = filter.limits(low, high) else {
            return false;
        };
        end - begin >= MAX_PARTITIONS_PER_QUERY
            || (begin..=end).any(|partition| {
                let (a, b) = filter.memento_range(partition, begin, end, lo, hi);
                filter
                    .box_id(fingerprint(partition))
                    .is_some_and(|id| filter.contains(&filter.mementos, filter.box_range(id), a, b))
            })
    }

    fn space(&self) -> usize {
        size_of::<Self>() + self.0.heap_bytes()
    }
}

struct ExtendedBox {
    extension_width: usize,
    extension_offset: usize,
    mementos: std::ops::Range<usize>,
}

struct SplitBox {
    boxes: Vec<ExtendedBox>,
    extensions: Bits,
    mementos: Bits,
}

/// Adaptation only refines positives. Ordinary probes read packed keepsakes
/// and extensions, while false-positive repair accesses the backing partition
/// IDs through an in-memory reverse map.
pub struct AerisFilter {
    base: Keepsakes,
    reverse: Vec<u64>,
    splits: Vec<(usize, SplitBox)>,
    // Verified empty intervals for queries beyond the bounded-partition API
    // and the rare case where the full extension collides.
    empty: Vec<(u64, u64)>,
    adaptations: usize,
}

impl AerisFilter {
    pub fn build(keys: &[u64], bits_per_key: f64, max_range: u64) -> Self {
        let (base, reverse) = Keepsakes::build(keys, bits_per_key, max_range, true);
        Self {
            base,
            reverse,
            splits: Vec::new(),
            empty: Vec::new(),
            adaptations: 0,
        }
    }

    pub fn adaptations(&self) -> usize {
        self.adaptations
    }

    pub fn avg_ext_bits(&self) -> f64 {
        let (sum, count) = self
            .splits
            .iter()
            .flat_map(|(_, split)| &split.boxes)
            .fold((0, 0), |(sum, n), bx| (sum + bx.extension_width, n + 1));
        sum as f64 / count.max(1) as f64
    }

    pub fn reverse_map_bytes(&self) -> usize {
        self.reverse.capacity() * size_of::<u64>()
    }

    pub fn adapt_point(&mut self, key: u64) -> bool {
        self.adapt_range(key, key)
    }

    /// Call after confirming an empty result against the backing store.
    /// Returns true when the filter learned to reject this range.
    pub fn adapt_range(&mut self, low: u64, high: u64) -> bool {
        if !self.probe(low, high) {
            return false;
        }
        let Some((lo, hi, begin, end)) = self.base.limits(low, high) else {
            return false;
        };
        if end - begin >= MAX_PARTITIONS_PER_QUERY {
            if self.reverse.iter().any(|&key| (lo..=hi).contains(&key)) {
                return false;
            }
            self.record_empty(lo, hi);
        } else {
            // Validate before mutating any boxes. A caller can have filtered
            // out a stored value through an independent visibility predicate.
            for partition in begin..=end {
                if let Some(id) = self.base.box_id(fingerprint(partition))
                    && self.reverse[self.base.box_range(id)]
                        .iter()
                        .any(|&key| (lo..=hi).contains(&key))
                {
                    return false;
                }
            }
            for partition in begin..=end {
                let hash = fingerprint(partition);
                let (a, b) = self.base.memento_range(partition, begin, end, lo, hi);
                if let Some(id) = self.base.box_id(hash)
                    && self.probe_box(id, hash, a, b)
                {
                    self.refine(id, hash, a, b);
                }
            }
            if self.probe(lo, hi) {
                self.record_empty(lo, hi);
            }
        }
        self.adaptations += 1;
        true
    }

    fn record_empty(&mut self, mut low: u64, mut high: u64) {
        let start = self
            .empty
            .partition_point(|&(_, end)| end.saturating_add(1) < low);
        let end = start
            + self.empty[start..].partition_point(|&(start, _)| start <= high.saturating_add(1));
        if start != end {
            low = low.min(self.empty[start].0);
            high = high.max(self.empty[end - 1].1);
        }
        self.empty.splice(start..end, [(low, high)]);
    }

    fn refine(&mut self, id: usize, query: u128, lo: u64, hi: u64) {
        let index = self.splits.binary_search_by_key(&id, |entry| entry.0);
        let prior = index.ok().map(|i| &self.splits[i].1);
        let mut split = SplitBox {
            boxes: Vec::new(),
            extensions: Bits::default(),
            mementos: Bits::default(),
        };
        let initial = self.base.initial_bits();
        let mut start = 0;
        for (i, group) in self.reverse[self.base.box_range(id)]
            .chunk_by(|a, b| a >> self.base.memento_bits == b >> self.base.memento_bits)
            .enumerate()
        {
            let hash = fingerprint(group[0] >> self.base.memento_bits);
            let previous = prior.map_or(0, |split| split.boxes[i].extension_width);
            let matches_memento = group
                .iter()
                .any(|&key| (lo..=hi).contains(&(key & self.base.mask())));
            let common = (hash ^ query).leading_zeros() as usize - initial;
            let width = if matches_memento && common >= previous {
                (common + 1).min(64)
            } else {
                previous
            };
            let extension_offset = split.extensions.len();
            split
                .extensions
                .push(extension(hash, initial, width), width);
            for &key in group {
                split
                    .mementos
                    .push(key & self.base.mask(), self.base.memento_bits);
            }
            let end = start + group.len();
            split.boxes.push(ExtendedBox {
                extension_width: width,
                extension_offset,
                mementos: start..end,
            });
            start = end;
        }
        split.boxes.shrink_to_fit();
        split.extensions.shrink();
        split.mementos.shrink();
        match index {
            Ok(i) => self.splits[i].1 = split,
            Err(i) => self.splits.insert(i, (id, split)),
        }
    }

    fn probe_box(&self, id: usize, hash: u128, lo: u64, hi: u64) -> bool {
        if let Ok(i) = self.splits.binary_search_by_key(&id, |entry| entry.0) {
            let split = &self.splits[i].1;
            split.boxes.iter().any(|bx| {
                extension(hash, self.base.initial_bits(), bx.extension_width)
                    == split
                        .extensions
                        .get(bx.extension_offset, bx.extension_width)
                    && self
                        .base
                        .contains(&split.mementos, bx.mementos.clone(), lo, hi)
            })
        } else {
            self.base
                .contains(&self.base.mementos, self.base.box_range(id), lo, hi)
        }
    }

    fn probe(&self, low: u64, high: u64) -> bool {
        let Some((lo, hi, begin, end)) = self.base.limits(low, high) else {
            return false;
        };
        let i = self.empty.partition_point(|&(start, _)| start <= lo);
        if i > 0 && hi <= self.empty[i - 1].1 {
            return false;
        }
        end - begin >= MAX_PARTITIONS_PER_QUERY
            || (begin..=end).any(|partition| {
                let (a, b) = self.base.memento_range(partition, begin, end, lo, hi);
                let hash = fingerprint(partition);
                self.base
                    .box_id(hash)
                    .is_some_and(|id| self.probe_box(id, hash, a, b))
            })
    }

    fn space(&self) -> usize {
        size_of::<Self>()
            + self.base.heap_bytes()
            + self.reverse_map_bytes()
            + self.empty.capacity() * size_of::<(u64, u64)>()
            + self.splits.capacity() * size_of::<(usize, SplitBox)>()
            + self
                .splits
                .iter()
                .map(|(_, split)| {
                    split.boxes.capacity() * size_of::<ExtendedBox>()
                        + split.extensions.memory_bytes()
                        + split.mementos.memory_bytes()
                })
                .sum::<usize>()
    }
}

macro_rules! numeric_filter {
    ($filter:ty) => {
        impl PointFilter for $filter {
            fn may_contain_bytes(&self, key: &[u8]) -> bool {
                <[u8; 8]>::try_from(key)
                    .is_ok_and(|key| self.may_contain_u64(u64::from_be_bytes(key)))
            }

            fn may_contain_u64(&self, key: u64) -> bool {
                self.probe(key, key)
            }

            fn memory_bytes(&self) -> usize {
                self.space()
            }
        }

        impl RangeFilter for $filter {
            fn may_contain_range_bytes(&self, low: &[u8], high: &[u8]) -> bool {
                numeric_range(low, high).is_some_and(|(lo, hi)| self.probe(lo, hi))
            }

            fn may_contain_range_u64(&self, low: u64, high: u64) -> bool {
                self.probe(low, high)
            }
        }
    };
}

numeric_filter!(MementoFilter);
numeric_filter!(AerisFilter);
