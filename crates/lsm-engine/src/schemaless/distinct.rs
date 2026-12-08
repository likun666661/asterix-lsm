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

    /// Union a partial set without rehashing the strings it contains.
    pub fn union_with(&mut self, other: &Self) {
        for (&hash, &head) in &other.heads {
            let mut next = Some(head);
            while let Some(index) = next {
                let (range, previous) = &other.entries[index];
                self.insert_hashed(&other.arena[range.clone()], hash);
                next = *previous;
            }
        }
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
        let mut partial = ExactStringSet::default();
        assert!(partial.insert_hashed(b"a", 0));
        assert!(partial.insert_hashed(b"b", 0));
        seen.union_with(&partial);
        assert_eq!(seen.len(), 4);
        assert!(!seen.insert_hashed(b"b", 0));
    }
}
