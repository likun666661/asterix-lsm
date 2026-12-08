use std::collections::BTreeMap;

use serde::Serialize;

use crate::corpus::{Dataset, Fields, Row};
use crate::tokenize;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct Metric {
    pub rows: u64,
    pub sum: i64,
}

impl Metric {
    pub fn add(&mut self, sum: i64) {
        self.rows += 1;
        self.sum += sum;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct Answer {
    pub total: Metric,
    pub groups: BTreeMap<String, Metric>,
}

impl Answer {
    pub fn add(&mut self, group: Option<String>, sum: i64) {
        self.total.add(sum);
        if let Some(group) = group {
            self.groups.entry(group).or_default().add(sum);
        }
    }

    pub fn merge(&mut self, other: Self) {
        self.total.rows += other.total.rows;
        self.total.sum += other.total.sum;
        for (key, metric) in other.groups {
            let group = self.groups.entry(key).or_default();
            group.rows += metric.rows;
            group.sum += metric.sum;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Count,
    Aggregate,
    Group,
}

impl Mode {
    pub const fn name(self, dataset: Dataset) -> &'static str {
        match (self, dataset) {
            (Self::Count, _) => "count-only",
            (Self::Aggregate, Dataset::Bgl) => "payload-agg",
            (Self::Aggregate, Dataset::HttpLogs) => "metric-agg",
            (Self::Group, _) => "group-by",
        }
    }

    pub const fn sum(self, dataset: Dataset) -> bool {
        matches!(self, Self::Aggregate)
            || matches!((self, dataset), (Self::Group, Dataset::HttpLogs))
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Query {
    pub id: &'static str,
    pub terms: &'static [&'static str],
    pub level: Option<&'static str>,
    pub status: Option<i64>,
    pub min_ts: Option<i64>,
    pub group: bool,
    pub spec_rows: u64,
}

impl Query {
    pub fn modes(self) -> &'static [Mode] {
        if self.group {
            &[Mode::Group]
        } else {
            &[Mode::Count, Mode::Aggregate]
        }
    }

    pub fn reference(self, row: &Row, terms: &[&str], answer: &mut Answer) {
        if self.min_ts.is_some_and(|min| row.ts < min)
            || !self.terms.iter().all(|&term| terms.contains(&term))
        {
            return;
        }
        match &row.fields {
            Fields::Bgl { level, .. } => {
                if self.level.is_none_or(|expected| level == expected) {
                    let value = if self.group {
                        0
                    } else {
                        row.text.chars().count() as i64
                    };
                    answer.add(self.group.then(|| level.clone()), value);
                }
            }
            Fields::Http { status, size } => {
                if self.status.is_none_or(|expected| *status == expected) {
                    answer.add(self.group.then(|| status.to_string()), *size);
                }
            }
        }
    }

    pub fn sql(self, dataset: Dataset, mode: Mode) -> String {
        let [ts, group, size, _, text] = dataset.columns();
        let sum = match dataset {
            Dataset::Bgl => format!("length({text})"),
            Dataset::HttpLogs => size.to_owned(),
        };
        let mut statement = String::from("SELECT ");
        if self.group {
            statement.push_str(&format!("{group}, "));
        }
        statement.push_str("count(*)");
        if mode.sum(dataset) {
            statement.push_str(&format!(", sum({sum})"));
        }
        statement.push_str(&format!(" FROM {}", dataset.name()));
        let mut predicates = self
            .terms
            .iter()
            .map(|term| format!("has_token({text}, '{term}')"))
            .collect::<Vec<_>>();
        if let Some(level) = self.level {
            predicates.push(format!("level = '{level}'"));
        }
        if let Some(status) = self.status {
            predicates.push(format!("status = {status}"));
        }
        if let Some(min) = self.min_ts {
            predicates.push(format!("{ts} >= {min}"));
        }
        if !predicates.is_empty() {
            statement.push_str(" WHERE ");
            statement.push_str(&predicates.join(" AND "));
        }
        if self.group {
            statement.push_str(&format!(" GROUP BY {group}"));
        }
        statement
    }
}

const fn query(id: &'static str, terms: &'static [&'static str], spec_rows: u64) -> Query {
    Query {
        id,
        terms,
        level: None,
        status: None,
        min_ts: None,
        group: false,
        spec_rows,
    }
}

const BGL_WINDOW: Option<i64> = Some(1_135_785_605);
const HTTP_WINDOW: Option<i64> = Some(894_221_995);

pub const fn queries(dataset: Dataset) -> &'static [Query] {
    const BGL: &[Query] = &[
        query("BGL1", &["0x0639e2e0"], 2),
        query("BGL2", &["0x0b8580c0"], 220),
        query("BGL3", &["errors"], 34_214),
        query("BGL4", &["symbol", "bit"], 35_745),
        Query {
            level: Some("FATAL"),
            ..query("BGL5", &["machine"], 28_522)
        },
        Query {
            min_ts: BGL_WINDOW,
            ..query("BGL6", &["error"], 2_977)
        },
        Query {
            min_ts: BGL_WINDOW,
            group: true,
            ..query("BGL7", &[], 4_832)
        },
    ];
    const HTTP: &[Query] = &[
        query("HTTP1", &["saphoto3"], 2),
        query("HTTP2", &["concacaf"], 498),
        query("HTTP3", &["html"], 149_354),
        Query {
            status: Some(404),
            ..query("HTTP4", &["images"], 762)
        },
        Query {
            min_ts: HTTP_WINDOW,
            ..query("HTTP5", &["html"], 1_741)
        },
        Query {
            group: true,
            ..query("HTTP6", &[], 2_708_746)
        },
    ];
    match dataset {
        Dataset::Bgl => BGL,
        Dataset::HttpLogs => HTTP,
    }
}

pub fn has_token(text: &str, term: &str) -> bool {
    let mut found = false;
    tokenize(text.as_bytes(), &mut |token| {
        found |= token.eq_ignore_ascii_case(term)
    });
    found
}
