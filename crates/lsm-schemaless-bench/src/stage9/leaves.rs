use std::collections::BTreeMap;
use std::fs::File;
use std::time::Instant;

use lsm_engine::schemaless::{
    CellRef, Leaf, LeafFilterKind, PathStep, Table, TableLeafFilters, VariantTag,
};
use serde::Serialize;

use super::workload::{Generator, Skew};
use crate::Result;

type Hits = Vec<(usize, Vec<u16>)>;

pub(super) struct Oracle<T> {
    leaves: Vec<BTreeMap<T, Vec<u16>>>,
    pub keys: Vec<T>,
}

impl<T: Clone + Ord> Oracle<T> {
    fn read(
        table: &Table,
        path: &[PathStep],
        variant: VariantTag,
        mut value: impl FnMut(CellRef<'_>) -> Option<T>,
    ) -> Result<Self> {
        let mut leaves = Vec::new();
        for leaf in table.leaves() {
            let mut projection = leaf.typed_projection(Vec::new())?;
            let values = projection.variant(path, variant)?;
            let mut map = BTreeMap::<T, Vec<u16>>::new();
            for row in leaf.live_selection(None)? {
                values.visit_row(usize::from(row), |_, cell| {
                    if let Some(value) = value(cell) {
                        let rows = map.entry(value).or_default();
                        if rows.last() != Some(&row) {
                            rows.push(row);
                        }
                    }
                })?;
            }
            leaves.push(map);
        }
        let mut keys: Vec<_> = leaves
            .iter()
            .flat_map(|leaf| leaf.keys().cloned())
            .collect();
        keys.sort_unstable();
        keys.dedup();
        if keys.is_empty() {
            return Err(format!("no {variant:?} values at {path:?}").into());
        }
        Ok(Self { leaves, keys })
    }

    fn range(&self, lo: &T, hi: &T) -> Hits {
        self.leaves
            .iter()
            .enumerate()
            .filter_map(|(i, map)| {
                let mut rows: Vec<_> = map
                    .range(lo..=hi)
                    .flat_map(|(_, rows)| rows.iter().copied())
                    .collect();
                rows.sort_unstable();
                rows.dedup();
                (!rows.is_empty()).then_some((i, rows))
            })
            .collect()
    }
}

pub(super) fn timestamps(table: &Table) -> Result<Oracle<i64>> {
    Oracle::read(
        table,
        &[PathStep::field("time_us")],
        VariantTag::Int64,
        |cell| {
            if let CellRef::Int64(value) = cell {
                Some(value)
            } else {
                None
            }
        },
    )
}

pub(super) fn strings(table: &Table, field: &str) -> Result<Oracle<String>> {
    Oracle::read(table, &[PathStep::field(field)], VariantTag::Str, |cell| {
        if let CellRef::Str(value) = cell {
            Some(value.to_owned())
        } else {
            None
        }
    })
}

struct IndexKind(&'static str, LeafFilterKind);

const ZONE_MAP: IndexKind = IndexKind("ZoneMap-Only", LeafFilterKind::None);
const SURF_REAL: IndexKind = IndexKind("SuRF-Real", LeafFilterKind::SurfReal);

#[derive(Serialize)]
struct LeafRow<'a> {
    corpus: &'a str,
    workload: &'a str,
    skew: &'a str,
    filter: &'a str,
    filter_mb: f64,
    leaves_total: usize,
    avg_leaves_scanned: f64,
    leaves_pruned_pct: f64,
    median_ms: f64,
    exact_parity: bool,
    avg_false_positive_leaves_read: f64,
}

trait Predicate {
    fn zone(&self, leaf: &Leaf, path: &[PathStep]) -> bool;
    fn probe(&self, index: &TableLeafFilters, leaf: usize) -> bool;
    fn scan(&self, leaf: &Leaf, path: &[PathStep]) -> lsm_engine::Result<Vec<u16>>;
    fn repair(&self, _index: &mut TableLeafFilters, _leaf: usize) {}
}

impl Predicate for (i64, i64) {
    fn zone(&self, leaf: &Leaf, path: &[PathStep]) -> bool {
        leaf.zero.may_contain_int(path, Some(self.0), Some(self.1))
    }

    fn probe(&self, index: &TableLeafFilters, leaf: usize) -> bool {
        index.may_contain_int64_range(leaf, self.0, self.1)
    }

    fn scan(&self, leaf: &Leaf, path: &[PathStep]) -> lsm_engine::Result<Vec<u16>> {
        leaf.filter_int64(path, Some(self.0), Some(self.1))
    }

    fn repair(&self, index: &mut TableLeafFilters, leaf: usize) {
        index.adapt_int64_range(leaf, self.0, self.1);
    }
}

impl Predicate for String {
    fn zone(&self, leaf: &Leaf, path: &[PathStep]) -> bool {
        leaf.zero.may_contain_str(path, self)
    }

    fn probe(&self, index: &TableLeafFilters, leaf: usize) -> bool {
        index.may_contain_str(leaf, self)
    }

    fn scan(&self, leaf: &Leaf, path: &[PathStep]) -> lsm_engine::Result<Vec<u16>> {
        leaf.filter_str_eq_selected(path, self, None)
    }
}

struct Measurement<'a> {
    table: &'a Table,
    path: &'a [PathStep],
    corpus: &'a str,
    workload: &'a str,
    skew: &'a str,
}

impl Measurement<'_> {
    fn measure<P: Predicate>(
        &self,
        out: &mut csv::Writer<File>,
        name: IndexKind,
        mut index: TableLeafFilters,
        queries: &[(&P, &Hits)],
    ) -> Result<()> {
        let mut scanned = 0;
        let mut empty_leaves = 0;
        let mut latency = Vec::with_capacity(queries.len());
        for &(predicate, expected) in queries {
            let start = Instant::now();
            let mut rows = Vec::new();
            for (i, leaf) in self.table.leaves().iter().enumerate() {
                if !predicate.zone(leaf, self.path) || !predicate.probe(&index, i) {
                    continue;
                }
                scanned += 1;
                let matches = predicate.scan(leaf, self.path)?;
                if matches.is_empty() {
                    empty_leaves += 1;
                    if name.1 == LeafFilterKind::Aeris {
                        predicate.repair(&mut index, i);
                    }
                } else {
                    rows.push((i, matches));
                }
            }
            latency.push(start.elapsed().as_secs_f64() * 1000.0);
            if rows != *expected {
                return Err(format!(
                    "exact row parity failed for {} {}, {}",
                    self.corpus, self.workload, name.0
                )
                .into());
            }
        }
        latency.sort_by(f64::total_cmp);
        let n = latency.len();
        let total = self.table.leaves().len();
        let avg = scanned as f64 / n as f64;
        out.serialize(LeafRow {
            corpus: self.corpus,
            workload: self.workload,
            skew: self.skew,
            filter: name.0,
            filter_mb: if name.1 == LeafFilterKind::None {
                0.0
            } else {
                index.memory_bytes() as f64 / 1e6
            },
            leaves_total: total,
            avg_leaves_scanned: avg,
            leaves_pruned_pct: 100.0 * (1.0 - avg / total as f64),
            median_ms: (latency[(n - 1) / 2] + latency[n / 2]) / 2.0,
            exact_parity: true,
            avg_false_positive_leaves_read: empty_leaves as f64 / n as f64,
        })?;
        Ok(())
    }
}

pub(super) fn numeric(
    out: &mut csv::Writer<File>,
    table: &Table,
    oracle: &Oracle<i64>,
    count: usize,
) -> Result<()> {
    let path = [PathStep::field("time_us")];
    let min = oracle.keys[0] as u64 ^ (1 << 63);
    let max = *oracle.keys.last().unwrap() as u64 ^ (1 << 63);
    for width in [500, 5000] {
        let workload = format!("time_us_R{width}");
        let mut rng = Generator(455);
        let pool: Vec<_> = (0..count)
            .map(|i| {
                let lo = if i % 8 == 0 {
                    oracle.keys[rng.index(oracle.keys.len())].saturating_sub(width / 2)
                } else {
                    (rng.in_range(min, max) ^ (1 << 63)) as i64
                };
                let hi = lo.saturating_add(width - 1);
                ((lo, hi), oracle.range(&lo, &hi))
            })
            .collect();
        for skew in [Skew::Uniform, Skew::Zipf(1.2)] {
            let stream: Vec<_> = skew
                .stream(pool.len(), count, 995)
                .into_iter()
                .map(|i| (&pool[i].0, &pool[i].1))
                .collect();
            let measurement = Measurement {
                table,
                path: &path,
                corpus: "Bluesky-1M",
                workload: &workload,
                skew: skew.name(),
            };
            for kind in [
                ZONE_MAP,
                SURF_REAL,
                IndexKind("Proteus", LeafFilterKind::Proteus),
                IndexKind("SNARF", LeafFilterKind::Snarf),
                IndexKind("Memento", LeafFilterKind::Memento),
                IndexKind("Aeris", LeafFilterKind::Aeris),
            ] {
                let index =
                    TableLeafFilters::build_int64(table, &path, kind.1, 14.0, width as u64)?;
                measurement.measure(out, kind, index, &stream)?;
            }
        }
    }
    Ok(())
}

pub(super) fn point(
    out: &mut csv::Writer<File>,
    table: &Table,
    corpus: &str,
    field: &str,
    oracle: &Oracle<String>,
    count: usize,
) -> Result<()> {
    let path = [PathStep::field(field)];
    let mut rng = Generator(555);
    let pool: Vec<_> = (0..count)
        .map(|i| {
            let key = &oracle.keys[rng.index(oracle.keys.len())];
            let mut query = key.clone();
            if i % 4 != 0 {
                // Alter an interior ASCII alphanumeric character so misses stay
                // in the DID/node namespace and usually inside min/max bounds.
                if let Some((offset, byte)) = query
                    .char_indices()
                    .rev()
                    .find(|&(_, c)| c.is_ascii_alphanumeric())
                {
                    let digit = char::from(b'a' + rng.index(26) as u8);
                    query.replace_range(offset..offset + byte.len_utf8(), &digit.to_string());
                }
                while oracle.keys.binary_search(&query).is_ok() {
                    query.push('a');
                }
            }
            let expected = oracle.range(&query, &query);
            (query, expected)
        })
        .collect();
    let stream: Vec<_> = pool
        .iter()
        .map(|(query, expected)| (query, expected))
        .collect();
    let workload = format!("{field}_Point");
    let measurement = Measurement {
        table,
        path: &path,
        corpus,
        workload: &workload,
        skew: "Mixed",
    };
    for kind in [
        ZONE_MAP,
        IndexKind("BlockedBloom", LeafFilterKind::BlockedBloom),
        IndexKind("SuRF-Hash", LeafFilterKind::SurfHash),
        SURF_REAL,
    ] {
        let index = TableLeafFilters::build_str(table, &path, kind.1, 12.0)?;
        measurement.measure(out, kind, index, &stream)?;
    }
    Ok(())
}
