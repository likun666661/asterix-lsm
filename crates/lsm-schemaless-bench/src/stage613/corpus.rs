use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use lsm_logbench::corpus::{Dataset, Fields};
use serde::Serialize;
use serde_json::json;

use super::{BGL_WINDOW, HTTP_WINDOW, Query};
use crate::{Result, query::Answer};

pub(super) struct Corpus {
    pub dataset: Dataset,
    ndjson: String,
    offsets: Vec<usize>,
    pub oracle: Oracle,
}

#[derive(Serialize)]
pub(super) struct Oracle {
    documents: usize,
    timestamp_bounds: (i64, i64),
    ndjson: String,
    pub answers: BTreeMap<&'static str, Answer>,
}

impl Corpus {
    pub fn load(dataset: Dataset, source: &Path, run: &Path) -> Result<Self> {
        let mut ndjson = String::new();
        let mut offsets = Vec::with_capacity(dataset.rows() + 1);
        let mut distinct = HashSet::new();
        let mut status_counts = BTreeMap::<i64, (usize, i128)>::new();
        let mut http_window = (0, 0i128);
        let mut levels = BTreeMap::<String, usize>::new();
        let mut recent_levels = BTreeMap::<String, usize>::new();
        let mut fatal_components = BTreeMap::<String, usize>::new();
        dataset.read_with_source(source, |row_id, row, line| {
            offsets.push(ndjson.len());
            write!(ndjson, "{{\"pk\":\"{:012}:{row_id:08}\",\"doc\":", row.ts)?;
            distinct.insert(row.address.clone());
            match row.fields {
                Fields::Http { status, size } => {
                    let (count, sum) = status_counts.entry(status).or_default();
                    *count += 1;
                    *sum += i128::from(size);
                    if row.ts >= HTTP_WINDOW {
                        http_window.0 += 1;
                        http_window.1 += i128::from(size);
                    }
                    ndjson.push_str(std::str::from_utf8(line)?);
                }
                Fields::Bgl { level, component } => {
                    if row.ts >= BGL_WINDOW {
                        *recent_levels.entry(level.clone()).or_default() += 1;
                    }
                    if level == "FATAL" {
                        *fatal_components.entry(component.clone()).or_default() += 1;
                    }
                    // Stage 5's first header token is the label. Its projected
                    // columns omit it, so preserve it from the original line.
                    let label: String = line
                        .split(|byte| matches!(byte, b' ' | b'\t'..=b'\r'))
                        .find(|token| !token.is_empty())
                        .unwrap()
                        .iter()
                        .copied()
                        .map(char::from)
                        .collect();
                    let doc = json!({
                        "timestamp": row.ts, "label": label, "node": row.address,
                        "component": component, "level": level, "message": row.text,
                    });
                    write!(ndjson, "{doc}")?;
                    *levels.entry(level).or_default() += 1;
                }
            }
            ndjson.push_str("}\n");
            Ok(())
        })?;
        offsets.push(ndjson.len());

        let cardinality = vec![vec![json!(distinct.len())]];
        let answers = match dataset {
            Dataset::HttpLogs => {
                let not_found = status_counts[&404];
                assert_eq!(not_found, (3428, 928431));
                [
                    status_counts
                        .into_iter()
                        .map(|(key, (count, sum))| vec![json!(key), json!(count), json!(sum)])
                        .collect(),
                    cardinality,
                    vec![vec![json!(http_window.0), json!(http_window.1)]],
                    vec![vec![json!(not_found.0), json!(not_found.1)]],
                ]
            }
            Dataset::Bgl => {
                assert_eq!(recent_levels.values().sum::<usize>(), 4832);
                let groups = |map: BTreeMap<String, usize>| {
                    map.into_iter()
                        .map(|(key, n)| vec![json!(key), json!(n)])
                        .collect()
                };
                [
                    groups(levels),
                    cardinality,
                    groups(recent_levels),
                    groups(fatal_components),
                ]
            }
        };
        let filename = format!("{}.ndjson", dataset.name());
        fs::write(run.join(&filename), &ndjson)?;
        Ok(Self {
            dataset,
            ndjson,
            offsets,
            oracle: Oracle {
                documents: dataset.rows(),
                timestamp_bounds: dataset.bounds(),
                ndjson: filename,
                answers: Query::analytical(dataset)
                    .map(Query::name)
                    .into_iter()
                    .zip(answers)
                    .collect(),
            },
        })
    }

    pub fn row(&self, index: usize) -> (&str, &str) {
        let line = &self.ndjson[self.offsets[index]..self.offsets[index + 1]];
        let (pk, doc) = line
            .strip_prefix("{\"pk\":\"")
            .unwrap()
            .split_once("\",\"doc\":")
            .unwrap();
        (pk, doc.strip_suffix("}\n").unwrap())
    }
}
