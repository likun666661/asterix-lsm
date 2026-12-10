use std::collections::BTreeMap;
use std::thread;

use lsm_engine::inverted::{InvertedIndexStats, InvertedQuery};
use lsm_engine::schemaless::{
    CellRef, ComponentSnapshot, JsonValue, Leaf, LiveLeafRows, PathStep, Table, VariantTag,
};
use serde_json::{Value, json};

use super::Corpus;
use crate::{Result, query::Answer};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Field {
    Time,
    Status,
    Size,
    Level,
    Group,
    Length,
}

impl Field {
    pub fn name(self) -> &'static str {
        match self {
            Self::Time => "time",
            Self::Status => "status",
            Self::Size => "size",
            Self::Level => "level",
            Self::Group => "group",
            Self::Length => "text_length",
        }
    }

    pub fn is_str(self) -> bool {
        matches!(self, Self::Level | Self::Group)
    }

    pub fn path(self, corpus: Corpus) -> &'static str {
        match self {
            Self::Time => {
                if corpus == Corpus::Bluesky {
                    "time_us"
                } else {
                    "timestamp"
                }
            }
            Self::Status => "status",
            Self::Size => "size",
            Self::Level => "level",
            Self::Group => {
                if corpus == Corpus::Bluesky {
                    "commit.collection"
                } else {
                    "component"
                }
            }
            Self::Length => corpus.text(),
        }
    }

    fn sql(self, corpus: Corpus) -> String {
        let path = self.path(corpus);
        if self == Self::Length {
            format!("LENGTH(json_get_str(_doc, '$.{path}'))")
        } else if self.is_str() {
            format!("json_get_str(_doc, '$.{path}')")
        } else {
            format!("json_get_i64(_doc, '$.{path}')")
        }
    }

    pub fn raw(self, corpus: Corpus, doc: &Value) -> Key {
        let value = raw_path(doc, self.path(corpus));
        if self == Self::Length {
            value
                .as_str()
                .map(|text| Key::Int(text.chars().count() as i64))
        } else if self.is_str() {
            value.as_str().map(|text| Key::Str(text.to_owned()))
        } else {
            value.as_i64().map(Key::Int)
        }
        .unwrap_or(Key::Null)
    }

    fn mem(self, corpus: Corpus, doc: &JsonValue) -> Key {
        let value = self
            .path(corpus)
            .split('.')
            .try_fold(doc, |value, field| value.field(field));
        match value {
            Some(JsonValue::Str(text)) if self == Self::Length => {
                Key::Int(text.chars().count() as i64)
            }
            Some(JsonValue::Str(text)) if self.is_str() => Key::Str(text.clone()),
            Some(JsonValue::Int64(value)) if !self.is_str() && self != Self::Length => {
                Key::Int(*value)
            }
            _ => Key::Null,
        }
    }
}

pub(super) fn raw_path<'a>(doc: &'a Value, path: &str) -> &'a Value {
    path.split('.').fold(doc, |value, field| &value[field])
}

pub(super) fn steps(path: &str) -> Vec<PathStep> {
    path.split('.').map(PathStep::field).collect()
}

#[derive(Clone, Copy)]
pub(super) enum Filter {
    AtLeast(Field, i64),
    IntEq(Field, i64),
    StrEq(Field, &'static str),
}

impl Filter {
    fn matches(self, lookup: impl FnOnce(Field) -> Key) -> bool {
        match self {
            Self::AtLeast(field, min) => matches!(lookup(field), Key::Int(value) if value >= min),
            Self::IntEq(field, expected) => lookup(field) == Key::Int(expected),
            Self::StrEq(field, value) => matches!(lookup(field), Key::Str(found) if found == value),
        }
    }
}

#[derive(Clone)]
pub(super) struct Query {
    pub corpus: Corpus,
    pub id: &'static str,
    pub text: InvertedQuery,
    pub filter: Option<Filter>,
    pub group: Option<Field>,
    pub sum: Option<Field>,
}

impl Query {
    pub fn matrix(corpus: Corpus, chosen: &[String; 4]) -> Vec<Self> {
        use Field::*;
        use Filter::*;
        let term = |t: &str| InvertedQuery::Term(t.into());
        let all = |a: &str, b: &str| InvertedQuery::All(vec![a.into(), b.into()]);
        let entry = |id, text, filter, group, sum| Self {
            corpus,
            id,
            text,
            filter,
            group,
            sum,
        };
        match corpus {
            Corpus::Bgl => vec![
                entry("BGL-FT1", term("0x0639e2e0"), None, None, None),
                entry("BGL-FT2", term("0x0b8580c0"), None, None, Some(Length)),
                entry("BGL-FT3", all("symbol", "bit"), None, None, None),
                entry(
                    "BGL-FT4",
                    term("machine"),
                    Some(StrEq(Level, "FATAL")),
                    Some(Group),
                    None,
                ),
                entry(
                    "BGL-FT5",
                    term("error"),
                    Some(AtLeast(Time, 1135785605)),
                    None,
                    Some(Length),
                ),
            ],
            Corpus::Http => vec![
                entry("HTTP-FT1", term("saphoto3"), None, None, None),
                entry("HTTP-FT2", term("concacaf"), None, None, Some(Size)),
                entry(
                    "HTTP-FT3",
                    term("images"),
                    Some(IntEq(Status, 404)),
                    None,
                    Some(Size),
                ),
                entry(
                    "HTTP-FT4",
                    term("html"),
                    Some(AtLeast(Time, 894221995)),
                    Some(Status),
                    Some(Size),
                ),
            ],
            Corpus::Bluesky => vec![
                entry("BSKY-FT1", term(&chosen[0]), None, None, None),
                entry(
                    "BSKY-FT2",
                    all(&chosen[1], &chosen[2]),
                    None,
                    Some(Group),
                    None,
                ),
                entry(
                    "BSKY-FT3",
                    term(&chosen[3]),
                    Some(AtLeast(Time, 1732207132789926)),
                    None,
                    Some(Length),
                ),
            ],
        }
    }

    pub fn sql(&self) -> String {
        let (udf, terms) = match &self.text {
            InvertedQuery::Term(term) => ("json_has_token", term.clone()),
            InvertedQuery::All(terms) => ("json_has_all_tokens", terms.join(" ")),
            InvertedQuery::Any(terms) => ("json_has_any_tokens", terms.join(" ")),
            _ => unreachable!("benchmark expression"),
        };
        let corpus = self.corpus;
        let mut projection = Vec::new();
        if let Some(group) = self.group {
            projection.push(group.sql(corpus));
        }
        projection.push("COUNT(*)".into());
        if let Some(sum) = self.sum {
            projection.push(format!("SUM({})", sum.sql(corpus)));
        }
        let mut sql = format!(
            "SELECT {} FROM {} WHERE {udf}(_doc, '$.{}', '{terms}')",
            projection.join(", "),
            corpus.relation(),
            corpus.text()
        );
        if let Some(filter) = self.filter {
            let predicate = match filter {
                Filter::AtLeast(field, value) => format!("{} >= {value}", field.sql(corpus)),
                Filter::IntEq(field, value) => format!("{} = {value}", field.sql(corpus)),
                Filter::StrEq(field, value) => format!("{} = '{value}'", field.sql(corpus)),
            };
            sql.push_str(&format!(" AND {predicate}"));
        }
        if self.group.is_some() {
            sql.push_str(" GROUP BY 1 ORDER BY 1 NULLS FIRST");
        }
        sql
    }

    pub fn raw(&self, doc: &Value, tokens: &[String], sign: i64, result: &mut Aggregate) {
        let matches = match &self.text {
            InvertedQuery::Term(term) => tokens.binary_search(term).is_ok(),
            InvertedQuery::All(terms) => {
                !terms.is_empty() && terms.iter().all(|term| tokens.binary_search(term).is_ok())
            }
            InvertedQuery::Any(terms) => {
                terms.iter().any(|term| tokens.binary_search(term).is_ok())
            }
            _ => unreachable!("benchmark expression"),
        };
        let lookup = |field: Field| field.raw(self.corpus, doc);
        if matches && self.filter.is_none_or(|filter| filter.matches(lookup)) {
            self.accumulate(result, lookup, sign);
        }
    }

    pub fn accumulate(
        &self,
        result: &mut Aggregate,
        mut lookup: impl FnMut(Field) -> Key,
        sign: i64,
    ) {
        let key = self.group.map_or(Key::Null, &mut lookup);
        let metrics = result.0.entry(key).or_default();
        metrics.count += sign;
        if let Some(Key::Int(value)) = self.sum.map(lookup) {
            metrics.sum += i128::from(sign) * i128::from(value);
            metrics.present += sign;
        }
    }

    pub fn answer(&self, result: &Aggregate) -> Answer {
        let row = |key: &Key, stats: &Metrics| {
            let mut row = Vec::new();
            if self.group.is_some() {
                row.push(key.value());
            }
            row.push(json!(stats.count));
            if self.sum.is_some() {
                row.push(if stats.present == 0 {
                    Value::Null
                } else {
                    json!(stats.sum)
                });
            }
            row
        };
        if self.group.is_none() {
            vec![row(
                &Key::Null,
                result.0.get(&Key::Null).unwrap_or(&Metrics::default()),
            )]
        } else {
            result
                .0
                .iter()
                .filter(|(_, stats)| stats.count != 0)
                .map(|(key, stats)| row(key, stats))
                .collect()
        }
    }

    fn may_match(&self, leaf: &Leaf) -> bool {
        match self.filter {
            Some(Filter::AtLeast(field, min)) => {
                leaf.zero
                    .may_contain_int(&steps(field.path(self.corpus)), Some(min), None)
            }
            Some(Filter::IntEq(field, value)) => {
                leaf.zero
                    .may_contain_int(&steps(field.path(self.corpus)), Some(value), Some(value))
            }
            Some(Filter::StrEq(field, value)) => leaf
                .zero
                .may_contain_str(&steps(field.path(self.corpus)), value),
            None => true,
        }
    }

    fn scan_leaf(&self, leaf: &Leaf, rows: &[u16], result: &mut Aggregate) -> Result<()> {
        let path = |field: Field| steps(field.path(self.corpus));
        let selected = match self.filter {
            Some(Filter::AtLeast(field, min)) => {
                Some(leaf.filter_int64_selected(&path(field), Some(min), None, Some(rows))?)
            }
            Some(Filter::IntEq(field, value)) => Some(leaf.filter_int64_selected(
                &path(field),
                Some(value),
                Some(value),
                Some(rows),
            )?),
            Some(Filter::StrEq(field, value)) => {
                Some(leaf.filter_str_eq_selected(&path(field), value, Some(rows))?)
            }
            None => None,
        };
        let rows = selected.as_deref().unwrap_or(rows);
        if rows.is_empty() {
            return Ok(());
        }
        if self.group.is_none() && self.sum.is_none() {
            result.add_count(rows.len());
            return Ok(());
        }
        let group_path = self.group.map(path);
        let sum_path = self.sum.map(path);
        let paths: Vec<_> = group_path
            .iter()
            .chain(&sum_path)
            .map(Vec::as_slice)
            .collect();
        let mut typed = leaf.typed_projection(leaf.column_ids_for_paths(&paths))?;
        let group = self
            .group
            .zip(group_path.as_deref())
            .map(|(field, path)| {
                typed.variant(
                    path,
                    if field.is_str() {
                        VariantTag::Str
                    } else {
                        VariantTag::Int64
                    },
                )
            })
            .transpose()?;
        let sum = self
            .sum
            .zip(sum_path.as_deref())
            .map(|(field, path)| {
                typed.variant(
                    path,
                    if field == Field::Length {
                        VariantTag::Str
                    } else {
                        VariantTag::Int64
                    },
                )
            })
            .transpose()?;
        for &row in rows {
            let mut key = Key::Null;
            let mut payload = Key::Null;
            if let Some(group) = &group {
                group.visit_row(row.into(), |_, cell| {
                    key = match cell {
                        CellRef::Str(text) => Key::Str(text.to_owned()),
                        CellRef::Int64(value) => Key::Int(value),
                        _ => Key::Null,
                    };
                })?;
            }
            if let Some(sum) = &sum {
                sum.visit_row(row.into(), |_, cell| {
                    payload = match cell {
                        CellRef::Str(text) => Key::Int(text.chars().count() as i64),
                        CellRef::Int64(value) => Key::Int(value),
                        _ => Key::Null,
                    };
                })?;
            }
            self.accumulate(
                result,
                |field| {
                    if Some(field) == self.group {
                        key.clone()
                    } else {
                        payload.clone()
                    }
                },
                1,
            );
        }
        Ok(())
    }

    pub fn native(&self, table: &Table, threads: usize) -> Result<(Aggregate, usize, u64)> {
        let path = steps(self.corpus.text());
        let mut stats = InvertedIndexStats::default();
        let mut total = Aggregate::default();
        let mut scanned = 0;
        if self.filter.is_none() && self.sum.is_none() && self.group.is_none() {
            total.add_count(
                table
                    .count_inverted(&path, &self.text, None, &mut stats)?
                    .ok_or("missing native count index")?,
            );
        } else {
            let hits = table
                .eval_inverted(&path, &self.text, &mut stats)?
                .ok_or("missing native index")?;
            let hits: Vec<_> = hits
                .iter()
                .filter(|(index, _)| self.may_match(&table.leaves()[*index]))
                .collect();
            scanned = hits.len();
            if threads == 1 || hits.len() <= 1 {
                for (index, rows) in hits {
                    self.scan_leaf(&table.leaves()[*index], rows, &mut total)?;
                }
            } else {
                let aggregates = thread::scope(|scope| {
                    let jobs: Vec<_> = hits
                        .chunks(hits.len().div_ceil(threads))
                        .map(|chunk| {
                            scope.spawn(move || {
                                let mut aggregate = Aggregate::default();
                                for (index, rows) in chunk {
                                    self.scan_leaf(&table.leaves()[*index], rows, &mut aggregate)
                                        .map_err(|error| error.to_string())?;
                                }
                                Ok::<_, String>(aggregate)
                            })
                        })
                        .collect();
                    jobs.into_iter()
                        .map(|job| job.join().unwrap())
                        .collect::<std::result::Result<Vec<_>, _>>()
                })?;
                for aggregate in aggregates {
                    total.merge(aggregate);
                }
            }
        }
        Ok((total, scanned, stats.pst_bytes_read + stats.dict_bytes_read))
    }

    pub fn native_live(&self, snapshot: &ComponentSnapshot) -> Result<Aggregate> {
        let path = steps(self.corpus.text());
        let mut stats = InvertedIndexStats::default();
        let mut total = Aggregate::default();
        if self.filter.is_none() && self.sum.is_none() && self.group.is_none() {
            total.add_count(
                snapshot.with_stack(|stack| stack.count_inverted(&path, &self.text, &mut stats))?,
            );
            return Ok(total);
        }
        let hits =
            snapshot.with_stack(|stack| stack.eval_inverted(&path, &self.text, &mut stats))?;
        if let Some(mem) = &snapshot.mem {
            for row in hits.mem {
                let doc = mem.documents()[row].value.as_ref().unwrap();
                let lookup = |field: Field| field.mem(self.corpus, doc);
                if self.filter.is_none_or(|filter| filter.matches(lookup)) {
                    self.accumulate(&mut total, lookup, 1);
                }
            }
        }
        for (table, leaves) in snapshot.tables.iter().zip(hits.disk) {
            for (leaf, hits) in table.leaves().iter().zip(leaves) {
                if let LiveLeafRows::Selected(rows) = hits
                    && self.may_match(leaf)
                {
                    self.scan_leaf(leaf, &rows, &mut total)?;
                }
            }
        }
        Ok(total)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Key {
    Null,
    Int(i64),
    Str(String),
}

impl Key {
    fn value(&self) -> Value {
        match self {
            Self::Null => Value::Null,
            Self::Int(value) => json!(value),
            Self::Str(value) => json!(value),
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct Aggregate(BTreeMap<Key, Metrics>);

#[derive(Clone, Default)]
struct Metrics {
    count: i64,
    sum: i128,
    present: i64,
}

impl Aggregate {
    pub fn hits(&self) -> i64 {
        self.0.values().map(|metrics| metrics.count).sum()
    }

    pub fn add_count(&mut self, count: usize) {
        self.0.entry(Key::Null).or_default().count += count as i64;
    }

    pub fn merge(&mut self, other: Self) {
        for (key, stats) in other.0 {
            let total = self.0.entry(key).or_default();
            total.count += stats.count;
            total.sum += stats.sum;
            total.present += stats.present;
        }
    }
}

/// Oracle tokenizer uses character boundaries independently of both indexes.
pub(super) fn oracle_tokens(text: &str) -> Vec<String> {
    let mut tokens: Vec<_> = text
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|part| (2..=64).contains(&part.len()))
        .map(str::to_ascii_lowercase)
        .collect();
    tokens.sort_unstable();
    tokens.dedup();
    tokens
}
