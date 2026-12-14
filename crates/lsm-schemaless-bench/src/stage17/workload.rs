use std::collections::HashMap;
use std::path::Path;

use serde::Serialize;
use serde_json::{Value, json};
use tantivy::query::Query as Search;

use super::compute::{Compute, Totals};
use crate::{
    Result,
    query::Answer,
    stage11::{
        tantivy::TextIndex,
        workload::{self, Corpus, Field, Filter, Key, Statement, quote, tokens},
    },
    stage15::queries::{Query as Metric, queries},
};

#[derive(Serialize)]
pub(super) struct Query {
    pub id: &'static str,
    pub archetype: &'static str,
    pub sql: String,
    pub expected: Answer,
    metric: Option<&'static str>,
}

impl Query {
    pub fn verify(&self, mut actual: Answer) -> Result<()> {
        if self.archetype == "analytical-rollup" {
            actual.sort_unstable_by_key(|row| row.first().and_then(Value::as_i64));
        }
        if actual.len() != self.expected.len() {
            return Err(format!(
                "{}: expected {} rows, got {}",
                self.id,
                self.expected.len(),
                actual.len()
            )
            .into());
        }
        for (row, (a, b)) in self.expected.iter().zip(actual).enumerate() {
            if a.len() != b.len() || !a.iter().zip(&b).all(|(x, y)| equal(x, y)) {
                return Err(format!("{} row {row}: expected {a:?}, got {b:?}", self.id).into());
            }
        }
        Ok(())
    }
}

fn equal(a: &Value, b: &Value) -> bool {
    if a.is_f64() && b.is_f64() {
        let (x, y) = (a.as_f64().unwrap(), b.as_f64().unwrap());
        (x - y).abs() <= 1e-9 * x.abs().max(y.abs())
    } else {
        a == b
    }
}

fn prefix_field(corpus: Corpus) -> Field {
    if corpus == Corpus::Bgl {
        Field::Text
    } else {
        Field::Point
    }
}

#[derive(Serialize)]
pub(super) struct Matrix {
    pub corpus: Corpus,
    pub rows: usize,
    pub point: String,
    pub rare_token: String,
    pub prefix: String,
    pub prefix_field: Field,
    pub queries: [Query; 5],
}

impl Matrix {
    fn statements(point: &str, rare: &str) -> [Statement; 2] {
        [
            Statement {
                filter: Some(Filter::Eq {
                    field: Field::Point,
                    value: point.into(),
                }),
                ..Default::default()
            },
            Statement {
                terms: vec![rare.into()],
                ..Default::default()
            },
        ]
    }

    pub fn searches(&self, index: &TextIndex) -> [Box<dyn Search>; 3] {
        let [eq, text] = Self::statements(&self.point, &self.rare_token).map(|s| index.prepare(&s));
        [eq, text, index.prefix(self.prefix_field, &self.prefix)]
    }

    pub fn prepare(run: &Path, corpus: Corpus, rows: usize) -> Result<Self> {
        let mut points = HashMap::<String, usize>::new();
        let mut words = HashMap::<String, usize>::new();
        let mut prefix = None;
        let mut matches = 0;
        let prefix_field = prefix_field(corpus);
        let rollup = Compute {
            corpus,
            rollup: true,
        };
        let heavy = Compute {
            corpus,
            rollup: false,
        };
        let (value, status) = rollup.fields();
        let mut totals = Totals::default();
        let mut score = Totals::default();
        let count = workload::visit(run, corpus, |id, row| {
            let int = |f: Field| row.doc[f.path(corpus)].as_i64();
            let n = int(value);
            let code = status.and_then(int);
            rollup.add(&mut totals, n, code);
            heavy.add(&mut score, n, code);

            let point = Field::Point.raw(corpus, &row.doc);
            let text = Field::Text.raw(corpus, &row.doc);
            if let Key::Str(s) = if prefix_field == Field::Text {
                &text
            } else {
                &point
            } {
                let len = if corpus == Corpus::Bluesky { 9 } else { 4 };
                if prefix.is_none()
                    && let Some(p) = s.get(..len)
                    && p.bytes().all(|b| b.is_ascii_graphic() || b == b' ')
                    && !p.contains(['%', '_', '\\'])
                {
                    prefix = Some(p.to_owned());
                }
                if prefix.as_ref().is_some_and(|p| s.starts_with(p)) {
                    matches += 1;
                }
            }
            if let Key::Str(s) = point
                && !s.is_empty()
            {
                *points.entry(s).or_default() += 1;
            }
            if let Key::Str(s) = text {
                // Bound the candidate vocabulary, but count document frequency
                // over the entire corpus, including repeated/case-folded terms.
                let mut terms: Vec<_> = tokens(&s).map(str::to_ascii_lowercase).collect();
                terms.sort_unstable();
                terms.dedup();
                for word in terms {
                    if id < 8192 {
                        *words.entry(word).or_default() += 1;
                    } else if let Some(df) = words.get_mut(&word) {
                        *df += 1;
                    }
                }
            }
            Ok(())
        })?;
        if count != rows {
            return Err("Stage 17 oracle row count mismatch".into());
        }
        // Hottest DID, selective IP/node and a two-document token where
        // available. Break every frequency tie lexicographically.
        let (point, hits) = points
            .into_iter()
            .min_by(|(a, x), (b, y)| {
                let rank = |n: usize| {
                    if corpus == Corpus::Bluesky {
                        rows - n
                    } else {
                        n.abs_diff(10)
                    }
                };
                rank(*x).cmp(&rank(*y)).then(a.cmp(b))
            })
            .ok_or("no point target")?;
        let (rare_token, df) = words
            .into_iter()
            .min_by(|(a, x), (b, y)| x.abs_diff(2).cmp(&y.abs_diff(2)).then(a.cmp(b)))
            .ok_or("no rare token")?;
        let prefix = prefix.ok_or("no literal prefix")?;
        let [eq, text] = Self::statements(&point, &rare_token);
        let count_query = |id, archetype, sql, count: usize| Query {
            id,
            archetype,
            sql,
            expected: vec![vec![json!(count)]],
            metric: None,
        };
        let compute = |id, archetype, q: &Metric, expected| Query {
            id,
            archetype,
            sql: q.sql.into(),
            expected,
            metric: Some(q.name),
        };
        let metrics = queries(corpus);
        let group = &metrics[if corpus == Corpus::HttpLogs { 1 } else { 2 }];
        let queries = [
            count_query("Q1-PointEq", "point-eq", eq.sql(corpus), hits),
            count_query("Q2-RareText", "rare-text", text.sql(corpus), df),
            count_query(
                "Q3-PrefixScan",
                "prefix-scan",
                format!(
                    "SELECT COUNT(*) FROM events WHERE {} LIKE {}",
                    prefix_field.sql(corpus),
                    quote(&format!("{prefix}%"))
                ),
                matches,
            ),
            compute(
                "Q4-AnalyticalRollup",
                "analytical-rollup",
                group,
                rollup.answer(totals),
            ),
            compute(
                "Q5-HeavyCompute",
                "heavy-compute",
                &metrics[0],
                heavy.answer(score),
            ),
        ];
        Ok(Self {
            corpus,
            rows,
            point,
            rare_token,
            prefix,
            prefix_field,
            queries,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parity_is_tolerant_only_for_floats() {
        assert!(equal(&json!(1.0), &json!(1.0000000009)));
        assert!(!equal(&json!(1.0), &json!(1.000000002)));
        assert!(!equal(&json!(0.0), &json!(1e-16)));
        assert!(!equal(
            &json!(1_732_207_075_000_000_i64),
            &json!(1_732_207_075_000_001_i64)
        ));
        assert!(!equal(&json!(0), &Value::Null));
        assert!(!equal(&json!("A"), &json!("a")));
    }
}
