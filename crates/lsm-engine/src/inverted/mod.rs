//! SSTable-local inverted indexes. Document IDs are physical entry ordinals.
pub mod for_delta;
mod format;

use std::fmt;
use std::sync::Arc;

pub(crate) use format::path;
pub use format::{IndexBuilder, IndexReader, IndexStats, InvSource, TierStats};

type Tokenizer = dyn Fn(&[u8], &mut dyn FnMut(&str)) + Send + Sync;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum DictLayout {
    DirectFst = 0,
    #[default]
    BlockFst = 1,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum PostingPolicy {
    #[default]
    Hybrid3Tier = 0,
    InlineRoaring = 1,
    PureRoaring = 2,
}

#[derive(Clone)]
pub struct InvertedIndexConfig {
    pub layout: DictLayout,
    pub policy: PostingPolicy,
    pub roaring_threshold: u32,
    /// Extract terms from the original value passed to DB::put. Keep extraction
    /// stable across opens of the same database. Duplicate terms are allowed.
    pub tokenizer: Arc<Tokenizer>,
}

impl InvertedIndexConfig {
    pub fn new(tokenizer: Arc<Tokenizer>) -> Self {
        Self {
            layout: DictLayout::default(),
            policy: PostingPolicy::default(),
            roaring_threshold: 2048,
            tokenizer,
        }
    }
}

impl fmt::Debug for InvertedIndexConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InvertedIndexConfig")
            .field("layout", &self.layout)
            .field("policy", &self.policy)
            .field("roaring_threshold", &self.roaring_threshold)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum InvertedQuery {
    Term(String),
    /// All of the listed terms. Empty queries match no documents.
    All(Vec<String>),
    /// Any of the listed terms. Empty queries match no documents.
    Any(Vec<String>),
    And(Vec<Self>),
    Or(Vec<Self>),
}

impl InvertedQuery {
    pub fn matches(&self, tokenize: impl FnOnce(&mut dyn FnMut(&str))) -> bool {
        if let Self::Term(term) = self {
            let mut found = false;
            tokenize(&mut |token| found |= token == term);
            return found;
        }
        // Assign one slot per leaf. This tokenizes the value only once, even
        // for nested predicates.
        let mut leaves = Vec::new();
        self.collect_terms(&mut leaves);
        let mut found = vec![false; leaves.len()];
        tokenize(&mut |token| {
            for (term, found) in leaves.iter().zip(&mut found) {
                *found |= *term == token;
            }
        });
        self.evaluate(&mut found.into_iter())
    }

    fn collect_terms<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Self::Term(term) => out.push(term),
            Self::All(terms) | Self::Any(terms) => out.extend(terms.iter().map(String::as_str)),
            Self::And(queries) | Self::Or(queries) => {
                for query in queries {
                    query.collect_terms(out);
                }
            }
        }
    }

    fn evaluate(&self, found: &mut impl Iterator<Item = bool>) -> bool {
        match self {
            Self::Term(_) => found.next().unwrap(),
            Self::All(terms) => {
                let mut all = !terms.is_empty();
                for _ in terms {
                    all &= found.next().unwrap();
                }
                all
            }
            Self::Any(terms) => {
                let mut any = false;
                for _ in terms {
                    any |= found.next().unwrap();
                }
                any
            }
            Self::And(queries) => {
                let mut all = !queries.is_empty();
                for query in queries {
                    all &= query.evaluate(found);
                }
                all
            }
            Self::Or(queries) => {
                let mut any = false;
                for query in queries {
                    any |= query.evaluate(found);
                }
                any
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct InvertedIndexStats {
    pub inline_hits: u64,
    pub for_delta_hits: u64,
    pub roaring_hits: u64,
    /// Bytes read from checksummed posting frames, including their headers.
    pub pst_bytes_read: u64,
    /// On-demand dictionary block bytes. The sparse or direct FST is resident.
    pub dict_bytes_read: u64,
    pub bitmap_rows_filtered: u64,
}
