use std::cmp::Ordering;
use std::ops::Range;

use xxhash_rust::xxh3::xxh3_64;

use super::bits::{Bits, Ranked};
use super::{PointFilter, RangeFilter};

#[derive(Clone, Copy, Debug)]
pub enum SuffixMode {
    None,
    Hash(u8),
    Real(u8),
}

impl SuffixMode {
    fn width(self) -> usize {
        match self {
            Self::None => 0,
            Self::Hash(n) | Self::Real(n) => usize::from(n.min(16)),
        }
    }

    fn with_width(self, n: usize) -> Self {
        match self {
            Self::None => Self::None,
            Self::Hash(_) => Self::Hash(n as u8),
            Self::Real(_) => Self::Real(n as u8),
        }
    }

    fn suffix(self, key: &[u8], depth: usize) -> u64 {
        let width = self.width();
        if width == 0 {
            return 0;
        }
        match self {
            Self::None => 0,
            Self::Hash(_) => xxh3_64(key) & ((1 << width) - 1),
            Self::Real(_) => {
                let rest = &key[depth..];
                let next = u16::from_be_bytes([
                    rest.first().copied().unwrap_or(0),
                    rest.get(1).copied().unwrap_or(0),
                ]);
                u64::from(next >> (16 - width))
            }
        }
    }
}

#[derive(Default)]
struct Dense {
    labels: Ranked,
    children: Ranked,
}

#[derive(Default)]
struct Sparse {
    labels: Vec<u8>,
    children: Ranked,
    louds: Ranked,
}

/// Fast Succinct Trie over shortest distinguishing byte prefixes. Prefix keys
/// are explicit terminal nodes, so all 256 byte labels are available as edges.
pub struct SuRF {
    dense: Dense,
    sparse: Sparse,
    terminals: Bits,
    exact_leaves: Bits,
    suffixes: Bits,
    mode: SuffixMode,
    dense_nodes: usize,
    first_sparse_child: usize,
    dense_leaves: usize,
}

struct BuildNode {
    edges: Range<usize>,
    terminal: bool,
}

struct BuildEdge {
    label: u8,
    child: bool,
    key: usize,
    depth: usize,
}

impl SuRF {
    pub const DENSE_SPARSE_RATIO: usize = 64;

    /// Keys must be in lexicographic order. Consecutive duplicates are ignored.
    pub fn build(sorted_keys: &[impl AsRef<[u8]>], suffix: SuffixMode) -> Self {
        Self::build_impl(sorted_keys, suffix, None, Self::DENSE_SPARSE_RATIO)
    }

    pub fn build_with_ratio(
        sorted_keys: &[impl AsRef<[u8]>],
        suffix: SuffixMode,
        dense_sparse_ratio: usize,
    ) -> Self {
        Self::build_impl(sorted_keys, suffix, None, dense_sparse_ratio)
    }

    /// Uses the largest requested suffix up to 16 bits that fits the budget.
    /// The base trie can itself exceed the target on some key distributions.
    pub fn build_for_budget(
        sorted_keys: &[impl AsRef<[u8]>],
        suffix: SuffixMode,
        target_bits_per_key: f64,
    ) -> Self {
        Self::build_impl(
            sorted_keys,
            suffix,
            Some(target_bits_per_key),
            Self::DENSE_SPARSE_RATIO,
        )
    }

    pub fn build_u64(keys: &[u64], suffix: SuffixMode, bits_per_key: f64) -> Self {
        let bytes: Vec<_> = keys.iter().map(|key| key.to_be_bytes()).collect();
        Self::build_for_budget(&bytes, suffix, bits_per_key)
    }

    pub fn suffix_mode(&self) -> SuffixMode {
        self.mode
    }

    fn build_impl(
        sorted: &[impl AsRef<[u8]>],
        mode: SuffixMode,
        budget: Option<f64>,
        ratio: usize,
    ) -> Self {
        let mut keys: Vec<_> = sorted.iter().map(AsRef::as_ref).collect();
        assert!(keys.is_sorted(), "SuRF keys must be sorted");
        keys.dedup();
        let lengths: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, key)| {
                let lcp = |other: &[u8]| key.iter().zip(other).take_while(|(a, b)| a == b).count();
                let prev = i.checked_sub(1).map_or(0, |i| lcp(keys[i]));
                let next = keys.get(i + 1).map_or(0, |other| lcp(other));
                key.len().min(1 + prev.max(next))
            })
            .collect();

        let mut pending: Vec<_> = std::iter::once(0..keys.len()).collect();
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        let mut levels = Vec::new();
        let mut depth = 0;
        while !pending.is_empty() {
            let mut next = Vec::new();
            for mut range in pending {
                let terminal = !range.is_empty() && lengths[range.start] == depth;
                range.start += usize::from(terminal);
                let start = edges.len();
                while range.start < range.end {
                    let first = range.start;
                    let label = keys[first][depth];
                    range.start += 1;
                    while range.start < range.end && keys[range.start][depth] == label {
                        range.start += 1;
                    }
                    let child = first + 1 < range.start;
                    if child {
                        next.push(first..range.start);
                    }
                    edges.push(BuildEdge {
                        label,
                        child,
                        key: first,
                        depth: depth + 1,
                    });
                }
                nodes.push(BuildNode {
                    edges: start..edges.len(),
                    terminal,
                });
            }
            levels.push(nodes.len());
            pending = next;
            depth += 1;
        }
        let dense_nodes = levels
            .into_iter()
            .take_while(|&n| {
                let sparse_edges = edges.len() - nodes[n - 1].edges.end;
                let sparse_bits = sparse_edges * 10 + nodes.len() - n;
                n * 513 <= sparse_bits / ratio.max(1)
            })
            .last()
            .unwrap_or(0);

        let mut dense_labels = Bits::default();
        let mut dense_children = Bits::default();
        let mut sparse_labels = Vec::new();
        let mut sparse_children = Bits::default();
        let mut sparse_louds = Bits::default();
        let mut terminals = Bits::default();
        let mut exact_leaves = Bits::default();
        let mut leaf_edges = Vec::new();
        let mut dense_child_count = 0;
        let mut dense_leaves = 0;
        for (id, node) in nodes.iter().enumerate() {
            terminals.push(u64::from(node.terminal), 1);
            let dense = id < dense_nodes;
            let mut label_pos = 0;
            for edge in &edges[node.edges.clone()] {
                if dense {
                    let label = usize::from(edge.label);
                    dense_labels.zeros(label - label_pos);
                    dense_children.zeros(label - label_pos);
                    dense_labels.push(1, 1);
                    dense_children.push(u64::from(edge.child), 1);
                    label_pos = label + 1;
                    dense_child_count += usize::from(edge.child);
                    dense_leaves += usize::from(!edge.child);
                } else {
                    sparse_louds.push(u64::from(label_pos == 0), 1);
                    sparse_labels.push(edge.label);
                    sparse_children.push(u64::from(edge.child), 1);
                    label_pos += 1;
                }
                if !edge.child {
                    exact_leaves.push(u64::from(keys[edge.key].len() == edge.depth), 1);
                    leaf_edges.push(edge);
                }
            }
            if dense {
                dense_labels.zeros(256 - label_pos);
                dense_children.zeros(256 - label_pos);
            }
        }
        sparse_labels.shrink_to_fit();
        terminals.shrink();
        exact_leaves.shrink();
        let mut result = Self {
            dense: Dense {
                labels: Ranked::build(dense_labels, true),
                children: Ranked::build(dense_children, false),
            },
            sparse: Sparse {
                labels: sparse_labels,
                children: Ranked::build(sparse_children, false),
                louds: Ranked::build(sparse_louds, true),
            },
            terminals,
            exact_leaves,
            suffixes: Bits::default(),
            mode,
            dense_nodes,
            first_sparse_child: 1 + dense_child_count,
            dense_leaves,
        };
        let width = budget.map_or(mode.width(), |bpk| {
            let available = (bpk * keys.len() as f64) as usize;
            let remaining = available.saturating_sub(result.memory_bytes() * 8) / 64 * 64;
            (remaining / leaf_edges.len().max(1)).min(mode.width())
        });
        result.mode = mode.with_width(width);
        for edge in leaf_edges {
            result
                .suffixes
                .push(result.mode.suffix(keys[edge.key], edge.depth), width);
        }
        result.suffixes.shrink();
        result
    }

    fn edge_bounds(&self, node: usize, low: u8) -> Range<usize> {
        if node < self.dense_nodes {
            self.dense.labels.rank1(node * 256 + usize::from(low))
                ..self.dense.labels.rank1((node + 1) * 256)
        } else if self.sparse.labels.is_empty() {
            0..0
        } else {
            let ordinal = node - self.dense_nodes;
            let start = self.sparse.louds.select1(ordinal);
            let end = if node + 1 == self.terminals.len() {
                self.sparse.louds.len()
            } else {
                self.sparse.louds.select1(ordinal + 1)
            };
            let skip = self.sparse.labels[start..end].partition_point(|&label| label < low);
            start + skip..end
        }
    }

    fn edge(&self, node: usize, ordinal: usize) -> (u8, EdgeTarget) {
        if node < self.dense_nodes {
            let pos = self.dense.labels.select1(ordinal);
            let preceding_children = self.dense.children.rank1(pos);
            let target = if self.dense.children.bit(pos) {
                EdgeTarget::Node(1 + preceding_children)
            } else {
                EdgeTarget::Leaf(ordinal - preceding_children)
            };
            (pos as u8, target)
        } else {
            let preceding_children = self.sparse.children.rank1(ordinal);
            let target = if self.sparse.children.bit(ordinal) {
                EdgeTarget::Node(self.first_sparse_child + preceding_children)
            } else {
                EdgeTarget::Leaf(self.dense_leaves + ordinal - preceding_children)
            };
            (self.sparse.labels[ordinal], target)
        }
    }

    fn point_leaf(&self, leaf: usize, key: &[u8], depth: usize) -> bool {
        if self.exact_leaves.bit(leaf) {
            return key.len() == depth;
        }
        self.suffixes
            .get(leaf * self.mode.width(), self.mode.width())
            == self.mode.suffix(key, depth)
    }

    fn frame<'a>(&self, node: usize, depth: usize, low: Bound<'a>, high: Bound<'a>) -> Frame<'a> {
        let first = if low.order == Ordering::Equal {
            low.key.get(depth).copied().unwrap_or(0)
        } else {
            0
        };
        Frame {
            node,
            depth,
            edges: self.edge_bounds(node, first),
            low,
            high,
        }
    }

    fn range_leaf(&self, leaf: usize, depth: usize, low: Bound<'_>, high: Bound<'_>) -> bool {
        if self.exact_leaves.bit(leaf) {
            return low.allows_prefix(depth, Ordering::Less)
                && high.allows_prefix(depth, Ordering::Greater);
        }
        if !matches!(self.mode, SuffixMode::Real(_)) {
            return true;
        }
        let width = self.mode.width();
        let suffix = self.suffixes.get(leaf * width, width);
        (low.order != Ordering::Equal || self.mode.suffix(low.key, depth) <= suffix)
            && (high.order != Ordering::Equal || self.mode.suffix(high.key, depth) >= suffix)
    }
}

enum EdgeTarget {
    Node(usize),
    Leaf(usize),
}

// A comparison of the traversed prefix with a query endpoint. Equal means
// the endpoint still shares this prefix; the endpoint can end at this depth.
#[derive(Clone, Copy)]
struct Bound<'a> {
    key: &'a [u8],
    order: Ordering,
}

impl Bound<'_> {
    fn step(self, depth: usize, label: u8) -> Self {
        let order = self.order.then_with(|| {
            self.key
                .get(depth)
                .map_or(Ordering::Greater, |&byte| label.cmp(&byte))
        });
        Self { order, ..self }
    }

    fn allows_prefix(self, depth: usize, excluded: Ordering) -> bool {
        self.order.then_with(|| depth.cmp(&self.key.len())) != excluded
    }
}

struct Frame<'a> {
    node: usize,
    depth: usize,
    edges: Range<usize>,
    low: Bound<'a>,
    high: Bound<'a>,
}

impl PointFilter for SuRF {
    fn may_contain_bytes(&self, key: &[u8]) -> bool {
        let mut node = 0;
        for (depth, &byte) in key.iter().enumerate() {
            let Some(ordinal) = self.edge_bounds(node, byte).next() else {
                return false;
            };
            let (label, target) = self.edge(node, ordinal);
            if label != byte {
                return false;
            }
            match target {
                EdgeTarget::Node(child) => node = child,
                EdgeTarget::Leaf(leaf) => return self.point_leaf(leaf, key, depth + 1),
            }
        }
        self.terminals.bit(node)
    }

    fn memory_bytes(&self) -> usize {
        size_of::<Self>()
            + self.dense.labels.memory_bytes()
            + self.dense.children.memory_bytes()
            + self.sparse.labels.capacity()
            + self.sparse.children.memory_bytes()
            + self.sparse.louds.memory_bytes()
            + self.terminals.memory_bytes()
            + self.exact_leaves.memory_bytes()
            + self.suffixes.memory_bytes()
    }
}

impl RangeFilter for SuRF {
    fn may_contain_range_bytes(&self, low: &[u8], high: &[u8]) -> bool {
        match low.cmp(high) {
            Ordering::Greater => return false,
            Ordering::Equal => return self.may_contain_bytes(low),
            Ordering::Less => {}
        }
        let low = Bound {
            key: low,
            order: Ordering::Equal,
        };
        let high = Bound {
            key: high,
            order: Ordering::Equal,
        };
        if self.terminals.bit(0) && low.key.is_empty() {
            return true;
        }
        let mut stack = vec![self.frame(0, 0, low, high)];
        while let Some(parent) = stack.last_mut() {
            let Some(ordinal) = parent.edges.next() else {
                stack.pop();
                continue;
            };
            let (label, target) = self.edge(parent.node, ordinal);
            let low = parent.low.step(parent.depth, label);
            let high = parent.high.step(parent.depth, label);
            if high.order == Ordering::Greater {
                stack.pop();
                continue;
            }
            let depth = parent.depth + 1;
            match target {
                EdgeTarget::Node(node) => {
                    if (low.order == Ordering::Greater && high.order == Ordering::Less)
                        || (self.terminals.bit(node) && low.allows_prefix(depth, Ordering::Less))
                    {
                        return true;
                    }
                    stack.push(self.frame(node, depth, low, high));
                }
                EdgeTarget::Leaf(leaf) if self.range_leaf(leaf, depth, low, high) => return true,
                EdgeTarget::Leaf(_) => {}
            }
        }
        false
    }
}
