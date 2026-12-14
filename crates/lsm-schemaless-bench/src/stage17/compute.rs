//! Scalar equivalents of the six Stage 15 expressions. The raw NDJSON oracle
//! and Tantivy use the same arithmetic, with independent inputs and reductions.
use std::collections::BTreeMap;

use serde_json::json;
use tantivy::{
    DocId, Score, SegmentReader,
    collector::{Collector, SegmentCollector},
    columnar::Column,
};

use crate::{
    query::Answer,
    stage11::workload::{Corpus, Field},
};

#[derive(Default)]
struct Group {
    count: i64,
    min: Option<i64>,
    max: Option<i64>,
    bytes: i64,
    sum: f64,
    extra: Option<f64>,
}

impl Group {
    fn bounds(&mut self, min: i64, max: i64) {
        self.min = Some(self.min.map_or(min, |x| x.min(min)));
        self.max = Some(self.max.map_or(max, |x| x.max(max)));
    }

    fn add_extra(&mut self, value: f64) {
        *self.extra.get_or_insert(0.) += value;
    }

    fn merge(&mut self, other: Self) {
        self.count += other.count;
        self.bytes += other.bytes;
        self.sum += other.sum;
        if let (Some(min), Some(max)) = (other.min, other.max) {
            self.bounds(min, max);
        }
        if let Some(value) = other.extra {
            self.add_extra(value);
        }
    }
}

#[derive(Default)]
pub(super) struct Totals {
    groups: BTreeMap<Option<i64>, Group>,
    score: Group,
}

#[derive(Clone, Copy)]
pub(super) struct Compute {
    pub corpus: Corpus,
    pub rollup: bool,
}

impl Compute {
    pub fn fields(self) -> (Field, Option<Field>) {
        if self.corpus == Corpus::HttpLogs {
            (Field::Size, Some(Field::Status))
        } else {
            (Field::Time, None)
        }
    }

    pub fn add(self, totals: &mut Totals, value: Option<i64>, status: Option<i64>) {
        if self.rollup {
            let key = match self.corpus {
                Corpus::Bluesky => value.map(|t| t / 1_000_000),
                Corpus::Bgl => value.map(|t| t / 3600),
                Corpus::HttpLogs => {
                    let Some(code) = status else { return };
                    if !(code >= 500 || (code != 304 && value.is_some_and(|n| n > 256))) {
                        return;
                    }
                    status
                }
            };
            // GROUP BY creates a group even if all aggregate inputs are NULL.
            let group = totals.groups.entry(key).or_default();
            let Some(n) = value else { return };
            group.count += 1;
            group.bounds(n, n);
            match self.corpus {
                Corpus::Bluesky => group.sum += (n - 1_732_200_000_000_000) as f64 * 0.000001,
                Corpus::Bgl => group.sum += (n - 1_117_838_570) as f64 * 0.001,
                Corpus::HttpLogs => {
                    group.bytes += n;
                    group.sum += n as f64 * 0.0009765625;
                    group.add_extra(n as f64 * (1. + (status.unwrap() - 200) as f64 * 0.001));
                }
            }
        } else if let Some(n) = value {
            let score = &mut totals.score;
            score.count += 1;
            score.sum += match self.corpus {
                Corpus::Bluesky => {
                    let x = (n - 1_732_200_000_000_000) as f64 * 0.000001;
                    ((x * 0.015 + 1.25) * (x * 0.002 - 0.5) + x * 0.75) * 0.5
                }
                Corpus::Bgl => {
                    let x = (n - 1_117_838_570) as f64 * 0.0001;
                    ((x * 0.25 + 1.5) * (x * 0.05 - 0.75) + x * 0.33) * 0.5
                }
                Corpus::HttpLogs => {
                    if let Some(code) = status.filter(|&code| code != 0) {
                        score.add_extra(n as f64 / code as f64);
                    }
                    match status {
                        Some(500..) => n as f64 * 2.5 + 100.,
                        Some(400..) => n as f64 * 1.25 + 10.,
                        _ => n as f64 * 0.1 + 0.5,
                    }
                }
            };
        }
    }

    pub fn answer(self, totals: Totals) -> Answer {
        if !self.rollup {
            let g = totals.score;
            let mut row = vec![json!((g.count > 0).then_some(g.sum))];
            if self.corpus == Corpus::HttpLogs {
                row.push(json!(g.extra));
            }
            row.push(json!(g.count));
            return vec![row];
        }
        totals
            .groups
            .into_iter()
            .map(|(key, g)| {
                let sum = json!((g.count > 0).then_some(g.sum));
                if self.corpus == Corpus::HttpLogs {
                    vec![
                        json!(key),
                        json!((g.count > 0).then_some(g.bytes)),
                        sum,
                        json!(g.extra),
                        json!(g.min),
                        json!(g.max),
                        json!(g.count),
                    ]
                } else {
                    vec![json!(key), json!(g.count), json!(g.min), json!(g.max), sum]
                }
            })
            .collect()
    }
}

pub(super) struct Segment {
    query: Compute,
    value: Option<Column<i64>>,
    status: Option<Column<i64>>,
    totals: Totals,
}

impl Collector for Compute {
    type Fruit = Totals;
    type Child = Segment;

    fn for_segment(&self, _: u32, segment: &SegmentReader) -> tantivy::Result<Segment> {
        let (value, status) = self.fields();
        let column = |field: Field| segment.fast_fields().column_opt(field.name());
        Ok(Segment {
            query: *self,
            value: column(value)?,
            status: status.map(column).transpose()?.flatten(),
            totals: Totals::default(),
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, fruits: Vec<Totals>) -> tantivy::Result<Totals> {
        let mut result = Totals::default();
        for fruit in fruits {
            result.score.merge(fruit.score);
            for (key, group) in fruit.groups {
                result.groups.entry(key).or_default().merge(group);
            }
        }
        Ok(result)
    }
}

impl SegmentCollector for Segment {
    type Fruit = Totals;

    fn collect(&mut self, doc: DocId, _: Score) {
        let read = |c: &Option<Column<i64>>| c.as_ref().and_then(|c| c.first(doc));
        self.query
            .add(&mut self.totals, read(&self.value), read(&self.status));
    }

    fn harvest(self) -> Totals {
        self.totals
    }
}
