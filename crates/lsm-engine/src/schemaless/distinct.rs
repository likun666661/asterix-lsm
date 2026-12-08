use std::collections::{HashMap, hash_map::Entry};
use std::ops::Range;

use xxhash_rust::xxh3::xxh3_64;

/// An exact string set for accumulating results across leaves. Keys share a
/// byte arena. Hash collisions are resolved by comparing the original bytes.
#[derive(Default)]
pub struct ExactStringSet {
    heads: HashMap<u64, usize>,
    entries: Vec<(Range<usize>, Option<usize>)>,
    arena: Vec<u8>,
}

impl ExactStringSet {
    pub fn insert(&mut self, value: &str) -> bool {
        let bytes = value.as_bytes();
        self.insert_hashed(bytes, xxh3_64(bytes))
    }

    fn insert_hashed(&mut self, bytes: &[u8], hash: u64) -> bool {
        let new_index = self.entries.len();
        let previous = match self.heads.entry(hash) {
            Entry::Vacant(entry) => {
                entry.insert(new_index);
                None
            }
            Entry::Occupied(mut entry) => {
                let mut next = Some(*entry.get());
                while let Some(index) = next {
                    let (range, previous) = &self.entries[index];
                    if self.arena[range.clone()] == *bytes {
                        return false;
                    }
                    next = *previous;
                }
                Some(entry.insert(new_index))
            }
        };
        let start = self.arena.len();
        self.arena.extend_from_slice(bytes);
        self.entries.push((start..self.arena.len(), previous));
        true
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::ExactStringSet;

    #[test]
    fn resolves_hash_collisions_by_exact_bytes() {
        let mut seen = ExactStringSet::default();
        assert!(seen.insert_hashed(b"", 0));
        assert!(seen.insert_hashed(b"a", 0));
        assert!(seen.insert_hashed(b"a\0", 0));
        assert!(!seen.insert_hashed(b"", 0));
        assert!(!seen.insert_hashed(b"a", 0));
        assert!(!seen.insert_hashed(b"a\0", 0));
        assert_eq!(seen.len(), 3);
    }
}
