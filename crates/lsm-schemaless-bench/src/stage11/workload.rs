use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use lsm_engine::schemaless::{JsonValue, PathStep, Table};
use lsm_logbench::corpus::Dataset;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{Result, query::Answer, stage8};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Corpus {
    Bluesky,
    HttpLogs,
    Bgl,
}

impl Corpus {
    pub const ALL: [Self; 3] = [Self::Bluesky, Self::HttpLogs, Self::Bgl];

    pub fn name(self) -> &'static str {
        match self {
            Self::Bluesky => "bluesky",
            Self::HttpLogs => "http_logs",
            Self::Bgl => "bgl",
        }
    }

    pub fn count(self) -> usize {
        match self {
            Self::Bluesky => crate::LIVE,
            Self::HttpLogs => Dataset::HttpLogs.rows(),
            Self::Bgl => Dataset::Bgl.rows(),
        }
    }

    pub fn stage8(self) -> stage8::Corpus {
        match self {
            Self::Bluesky => stage8::Corpus::Bluesky,
            Self::HttpLogs => stage8::Corpus::Http,
            Self::Bgl => stage8::Corpus::Bgl,
        }
    }

    pub fn ndjson(self) -> String {
        format!("{}.ndjson", self.name())
    }

    pub fn ops(self) -> String {
        format!("ops-{}.ndjson", self.name())
    }

    pub fn prepare(self, source: &Path, run: &Path) -> Result<()> {
        self.prepare_prefix(source, run, self.count())
    }

    pub(crate) fn prepare_prefix(self, source: &Path, run: &Path, rows: usize) -> Result<()> {
        let mut output = BufWriter::new(File::create(run.join(self.ndjson()))?);
        let mut count = 0;
        let mut previous = String::new();
        let mut emit = |pk: String, doc: Value| -> Result<()> {
            if pk <= previous || pk.starts_with("~stage11/") {
                return Err(
                    format!("{} input is not strictly primary-key ordered", self.name()).into(),
                );
            }
            line(
                &mut output,
                &InputRow {
                    pk: pk.clone(),
                    doc,
                },
            )?;
            previous = pk;
            count += 1;
            Ok(())
        };
        if self == Self::Bluesky {
            let limit = if rows == self.count() {
                usize::MAX
            } else {
                rows
            };
            for row in crate::rows(source, "live-model.csv")?.take(limit) {
                let row = row?;
                emit(row.pk, serde_json::from_str(&row.raw_json)?)?;
            }
        } else {
            self.stage8()
                .visit_logs_prefix(source, rows, |id, doc| emit(format!("{id:016x}"), doc))?;
        }
        output.flush()?;
        if count != rows {
            return Err(format!(
                "{}: expected {} settled rows, got {count}",
                self.name(),
                rows
            )
            .into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Field {
    Point,
    Time,
    Text,
    Group,
    Size,
    Status,
    Level,
    Length,
}

#[derive(Serialize)]
pub(crate) struct FieldSpec {
    path: &'static str,
    kind: &'static str,
}

impl Field {
    pub fn for_corpus(corpus: Corpus) -> &'static [Self] {
        use Field::*;
        match corpus {
            Corpus::Bluesky => &[Point, Time, Text, Group, Length],
            Corpus::HttpLogs => &[Point, Time, Text, Size, Status],
            Corpus::Bgl => &[Point, Time, Text, Group, Level, Length],
        }
    }

    pub fn spec(self, corpus: Corpus) -> FieldSpec {
        FieldSpec {
            path: self.path(corpus),
            kind: if self == Self::Length {
                "length"
            } else if self.is_str() {
                "string"
            } else {
                "integer"
            },
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Point => "point",
            Self::Time => "time",
            Self::Text => "text",
            Self::Group => "group",
            Self::Size => "size",
            Self::Status => "status",
            Self::Level => "level",
            Self::Length => "length",
        }
    }

    pub fn path(self, corpus: Corpus) -> &'static str {
        match self {
            Self::Point => match corpus {
                Corpus::Bluesky => "did",
                Corpus::HttpLogs => "clientip",
                Corpus::Bgl => "node",
            },
            Self::Time if corpus == Corpus::Bluesky => "time_us",
            Self::Time => "timestamp",
            Self::Text | Self::Length => corpus.stage8().text(),
            Self::Group if corpus == Corpus::Bluesky => "commit.collection",
            Self::Group => "component",
            Self::Size => "size",
            Self::Status => "status",
            Self::Level => "level",
        }
    }

    pub fn steps(self, corpus: Corpus) -> Vec<PathStep> {
        self.path(corpus).split('.').map(PathStep::field).collect()
    }

    pub fn is_str(self) -> bool {
        matches!(self, Self::Point | Self::Text | Self::Group | Self::Level)
    }

    pub fn raw(self, corpus: Corpus, doc: &Value) -> Key {
        let value = self
            .path(corpus)
            .split('.')
            .fold(doc, |doc, name| &doc[name]);
        match self {
            Self::Length => value
                .as_str()
                .map(|text| Key::Int(text.chars().count() as i64)),
            field if field.is_str() => value.as_str().map(|text| Key::Str(text.into())),
            _ => value.as_i64().map(Key::Int),
        }
        .unwrap_or(Key::Null)
    }

    pub fn mem(self, corpus: Corpus, doc: &JsonValue) -> Key {
        let value = self
            .path(corpus)
            .split('.')
            .try_fold(doc, |doc, name| doc.field(name));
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

    pub fn sql(self, corpus: Corpus) -> String {
        let path = self.path(corpus);
        if self == Self::Length {
            format!("LENGTH(json_get_str(_doc, '$.{path}'))")
        } else {
            let udf = if self.is_str() { "str" } else { "i64" };
            format!("json_get_{udf}(_doc, '$.{path}')")
        }
    }

    fn set(self, corpus: Corpus, doc: &mut Value, value: Value) {
        let target = self
            .path(corpus)
            .split('.')
            .fold(doc, |doc, name| &mut doc[name]);
        *target = value;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(untagged)]
pub(crate) enum Key {
    #[default]
    Null,
    Int(i64),
    Str(String),
}

#[derive(Clone, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum Filter {
    Eq {
        field: Field,
        value: String,
    },
    Range {
        field: Field,
        lo: i64,
        hi: Option<i64>,
    },
}

impl Filter {
    pub fn matches(&self, lookup: impl FnOnce(Field) -> Key) -> bool {
        match self {
            Self::Eq { field, value } => {
                matches!(lookup(*field), Key::Str(found) if &found == value)
            }
            Self::Range { field, lo, hi } => {
                matches!(lookup(*field), Key::Int(found) if found >= *lo && hi.is_none_or(|hi| found <= hi))
            }
        }
    }
}

#[derive(Clone, Default, Serialize)]
pub(crate) struct Statement {
    pub terms: Vec<String>,
    pub filter: Option<Filter>,
    pub group: Option<Field>,
    pub sum: Option<Field>,
    pub limit: Option<usize>,
}

pub(crate) fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

impl Statement {
    pub fn sql(&self, corpus: Corpus) -> String {
        let mut columns = Vec::new();
        if let Some(field) = self.group {
            columns.push(field.sql(corpus));
        }
        columns.push("COUNT(*)".into());
        if let Some(field) = self.sum {
            columns.push(format!("SUM({})", field.sql(corpus)));
        }
        let mut sql = format!("SELECT {} FROM events", columns.join(", "));
        let mut predicates = Vec::new();
        if !self.terms.is_empty() {
            let udf = if self.terms.len() == 1 {
                "json_has_token"
            } else {
                "json_has_all_tokens"
            };
            predicates.push(format!(
                "{udf}(_doc, '$.{}', {})",
                Field::Text.path(corpus),
                quote(&self.terms.join(" "))
            ));
        }
        if let Some(filter) = &self.filter {
            predicates.push(match filter {
                Filter::Eq { field, value } => format!("{} = {}", field.sql(corpus), quote(value)),
                Filter::Range {
                    field,
                    lo,
                    hi: Some(hi),
                } => format!("{} BETWEEN {lo} AND {hi}", field.sql(corpus)),
                Filter::Range {
                    field,
                    lo,
                    hi: None,
                } => format!("{} >= {lo}", field.sql(corpus)),
            });
        }
        if !predicates.is_empty() {
            sql += &format!(" WHERE {}", predicates.join(" AND "));
        }
        if self.group.is_some() {
            sql += " GROUP BY 1 ORDER BY ";
            if let Some(limit) = self.limit {
                sql += &format!("2 DESC, 1 ASC NULLS FIRST LIMIT {limit}");
            } else {
                sql += "1 ASC NULLS FIRST";
            }
        }
        sql
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct Query {
    pub id: &'static str,
    pub archetype: &'static str,
    pub statements: Vec<Statement>,
}

pub(crate) fn matrix(corpus: Corpus, hit: &str, rare: &str, low: i64) -> Vec<Query> {
    use Field::*;
    let stmt = |terms: &[&str], filter, group, sum, limit| Statement {
        terms: terms.iter().map(|term| (*term).into()).collect(),
        filter,
        group,
        sum,
        limit,
    };
    let eq = |field, value: &str| {
        Some(Filter::Eq {
            field,
            value: value.into(),
        })
    };
    let range = |lo, hi| {
        Some(Filter::Range {
            field: Time,
            lo,
            hi,
        })
    };
    let single = |id, archetype, statement| Query {
        id,
        archetype,
        statements: vec![statement],
    };
    let (id, sum) = match corpus {
        Corpus::Bluesky => ("B1", Length),
        Corpus::HttpLogs => ("H1", Size),
        Corpus::Bgl => ("L1", Length),
    };
    let point = Query {
        id,
        archetype: "point-hit-miss",
        statements: [hit, "~stage11-miss~"]
            .map(|needle| stmt(&[], eq(Point, needle), None, Some(sum), None))
            .into(),
    };
    match corpus {
        Corpus::Bluesky => vec![
            point,
            single(
                "B2",
                "orthogonal-range",
                stmt(&[], range(low, Some(low + 499)), None, None, None),
            ),
            single("B3", "rare-text", stmt(&[rare], None, None, None, None)),
            single(
                "B4",
                "hybrid-group",
                stmt(&["thank", "you"], None, Some(Group), None, None),
            ),
            single(
                "B5",
                "analytical-group",
                stmt(&[], None, Some(Group), None, Some(10)),
            ),
        ],
        Corpus::HttpLogs => vec![
            point,
            single(
                "H2",
                "rare-text",
                stmt(&["saphoto3"], None, None, None, None),
            ),
            single(
                "H3",
                "medium-text-metric",
                stmt(&["concacaf"], None, None, Some(Size), None),
            ),
            single(
                "H4",
                "hybrid-group",
                stmt(
                    &["html"],
                    range(894_221_995, None),
                    Some(Status),
                    Some(Size),
                    None,
                ),
            ),
            single(
                "H5",
                "analytical-group",
                stmt(&[], None, Some(Status), Some(Size), None),
            ),
        ],
        Corpus::Bgl => vec![
            point,
            single(
                "L2",
                "rare-text",
                stmt(&["0x0639e2e0"], None, None, None, None),
            ),
            single(
                "L3",
                "hybrid-group",
                stmt(&["machine"], eq(Level, "FATAL"), Some(Group), None, None),
            ),
            single(
                "L4",
                "hybrid-range",
                stmt(&["error"], range(1_135_785_605, None), None, None, None),
            ),
            single(
                "L5",
                "analytical-group",
                stmt(&[], None, Some(Level), None, None),
            ),
        ],
    }
}

#[derive(Default)]
pub(crate) struct Aggregate(BTreeMap<Key, (i64, i128, i64)>);

impl Aggregate {
    pub fn add(&mut self, key: Key, count: i64, sum: i128, present: i64) {
        let metrics = self.0.entry(key).or_default();
        metrics.0 += count;
        metrics.1 += sum;
        metrics.2 += present;
    }

    pub fn count(&mut self, count: usize) {
        self.add(Key::Null, count as i64, 0, 0);
    }

    pub fn row(&mut self, stmt: &Statement, mut lookup: impl FnMut(Field) -> Key, sign: i64) {
        let group = stmt.group.map_or(Key::Null, &mut lookup);
        let (sum, present) = match stmt.sum.map(lookup) {
            Some(Key::Int(sum)) => (i128::from(sum) * i128::from(sign), sign),
            _ => (0, 0),
        };
        self.add(group, sign, sum, present);
    }

    pub fn merge(&mut self, other: Self) {
        for (key, (count, sum, present)) in other.0 {
            self.add(key, count, sum, present);
        }
    }

    pub fn answer(&self, stmt: &Statement) -> Answer {
        let row = |key: &Key, &(count, sum, present): &(i64, i128, i64)| {
            let mut result = Vec::new();
            if stmt.group.is_some() {
                result.push(json!(key));
            }
            result.push(json!(count));
            if stmt.sum.is_some() {
                result.push(if present == 0 {
                    Value::Null
                } else {
                    json!(sum)
                });
            }
            result
        };
        if stmt.group.is_none() {
            return vec![row(
                &Key::Null,
                self.0.get(&Key::Null).unwrap_or(&(0, 0, 0)),
            )];
        }
        let mut groups: Vec<_> = self
            .0
            .iter()
            .filter(|(_, metrics)| metrics.0 != 0)
            .collect();
        if let Some(limit) = stmt.limit {
            groups.sort_by_key(|(key, metrics)| (std::cmp::Reverse(metrics.0), *key));
            groups.truncate(limit);
        }
        groups
            .into_iter()
            .map(|(key, metrics)| row(key, metrics))
            .collect()
    }
}

#[derive(Deserialize, Serialize)]
pub(crate) struct InputRow {
    pub pk: String,
    pub doc: Value,
}

pub(crate) fn visit(
    run: &Path,
    corpus: Corpus,
    mut apply: impl FnMut(usize, InputRow) -> Result<()>,
) -> Result<usize> {
    stage8::visit_lines(&run.join(corpus.ndjson()), |id, raw| {
        apply(id as usize, serde_json::from_str(raw)?)
    })
}

pub(crate) fn line(mut out: impl Write, row: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut out, row)?;
    out.write_all(b"\n")?;
    Ok(())
}

pub(crate) fn tokens(text: &str) -> impl Iterator<Item = &str> {
    text.split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|word| (2..=64).contains(&word.len()))
}

#[derive(Serialize)]
pub(crate) struct RangeAudit {
    low: i64,
    high: i64,
    leaves: usize,
    zonemap_pruned: usize,
    snarf_extra_pruned: usize,
}

pub(crate) struct Anchors {
    pub hit: String,
    pub rare: String,
    pub low: i64,
    pub audit: Option<RangeAudit>,
}

pub(crate) fn anchors(
    run: &Path,
    corpus: Corpus,
    count: usize,
    base: &Table,
    fixture: bool,
) -> Result<Anchors> {
    let mut hit = None;
    let mut frequencies = HashMap::<String, u8>::new();
    let mut times = Vec::new();
    let stride = (count / 1024).max(1);
    let seen = visit(run, corpus, |id, row| {
        if let Key::Str(point) = Field::Point.raw(corpus, &row.doc) {
            if point == "~stage11-miss~" {
                return Err("reserved point miss exists in corpus".into());
            }
            if id >= count / 2 && hit.is_none() {
                hit = Some(point);
            }
        }
        if corpus == Corpus::Bluesky {
            if id.is_multiple_of(stride)
                && let Some(time) = row.doc["time_us"].as_i64()
            {
                times.push(time);
            }
            if let Some(text) = row.doc["commit"]["record"]["text"].as_str() {
                let mut words: Vec<_> = tokens(text).map(str::to_ascii_lowercase).collect();
                words.sort_unstable();
                words.dedup();
                for word in words {
                    let df = frequencies.entry(word).or_default();
                    *df = (*df + 1).min(3);
                }
            }
        }
        Ok(())
    })?;
    if seen != count {
        return Err("settled input row count mismatch".into());
    }
    let hit = hit.ok_or("no point anchor")?;
    if corpus != Corpus::Bluesky {
        return Ok(Anchors {
            hit,
            rare: String::new(),
            low: 0,
            audit: None,
        });
    }
    let rare = frequencies
        .into_iter()
        .filter(|(_, df)| *df == 2)
        .map(|(word, _)| word)
        .min()
        .ok_or("no Bluesky df=2 token")?;
    let path = Field::Time.steps(corpus);
    let leaves = base.leaves().len();
    let audit = times
        .into_iter()
        .map(|time| {
            let low = time - 250;
            let high = low + 499;
            let zone = base
                .leaves()
                .iter()
                .filter(|leaf| leaf.zero.may_contain_int(&path, Some(low), Some(high)))
                .count();
            let flt = (0..leaves)
                .filter(|&index| base.may_contain_int_leaf(index, &path, Some(low), Some(high)))
                .count();
            RangeAudit {
                low,
                high,
                leaves,
                zonemap_pruned: leaves - zone,
                snarf_extra_pruned: zone - flt,
            }
        })
        .min_by_key(|audit| {
            (
                audit.zonemap_pruned,
                (audit.leaves - audit.zonemap_pruned - audit.snarf_extra_pruned).abs_diff(2),
                audit.low.abs_diff(1_732_206_744_992_401),
            )
        })
        .ok_or("no Bluesky time anchor")?;
    if !fixture && (audit.zonemap_pruned != 0 || audit.snarf_extra_pruned * 100 < 95 * leaves) {
        return Err(format!("B2 is not orthogonal/selective: {} leaves, {} ZoneMap rejects, {} additional SNARF rejects", leaves, audit.zonemap_pruned, audit.snarf_extra_pruned).into());
    }
    Ok(Anchors {
        hit,
        rare,
        low: audit.low,
        audit: Some(audit),
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Update,
    Insert,
    Delete,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Op {
    pub op: Kind,
    pub pk: String,
    pub doc: Option<Value>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Batch {
    pub generation: usize,
    pub ops: Vec<Op>,
}

pub(crate) type Answers = Vec<Vec<Answer>>;

pub(crate) struct Replay {
    pub generations: Vec<Answers>,
    pub batch_count: usize,
    pub batch_size: usize,
    pub final_rows: usize,
}

pub(crate) struct Oracle<'a> {
    corpus: Corpus,
    queries: &'a [Query],
    totals: Vec<Aggregate>,
}

impl<'a> Oracle<'a> {
    pub(crate) fn new(corpus: Corpus, queries: &'a [Query]) -> Self {
        Self {
            corpus,
            queries,
            totals: queries
                .iter()
                .flat_map(|query| &query.statements)
                .map(|_| Aggregate::default())
                .collect(),
        }
    }

    pub(crate) fn apply(&mut self, doc: &Value, sign: i64) {
        let corpus = self.corpus;
        let text = Field::Text.raw(corpus, doc);
        let mut present = Vec::new();
        if let Key::Str(ref text) = text {
            present.extend(tokens(text));
        }
        for (stmt, agg) in self
            .queries
            .iter()
            .flat_map(|query| &query.statements)
            .zip(&mut self.totals)
        {
            if stmt
                .filter
                .as_ref()
                .is_none_or(|filter| filter.matches(|field| field.raw(corpus, doc)))
                && stmt
                    .terms
                    .iter()
                    .all(|term| present.iter().any(|word| word.eq_ignore_ascii_case(term)))
            {
                agg.row(stmt, |field| field.raw(corpus, doc), sign);
            }
        }
    }

    pub(crate) fn answers(&self) -> Answers {
        let mut totals = self.totals.iter();
        self.queries
            .iter()
            .map(|query| {
                query
                    .statements
                    .iter()
                    .map(|stmt| totals.next().unwrap().answer(stmt))
                    .collect()
            })
            .collect()
    }
}

pub(crate) fn replay(
    run: &Path,
    corpus: Corpus,
    rows: usize,
    queries: &[Query],
    anchors: &Anchors,
    batches: usize,
    mix: [usize; 3],
) -> Result<Replay> {
    let [updates, inserts, deletes] = mix;
    let needed = batches * (updates + deletes);
    if needed > rows || updates == 0 {
        return Err("not enough disjoint replay keys".into());
    }
    let mut pool = Vec::with_capacity(needed);
    let mut oracle = Oracle::new(corpus, queries);
    visit(run, corpus, |id, row| {
        oracle.apply(&row.doc, 1);
        if pool.len() < needed && id == pool.len() * rows / needed {
            pool.push(row);
        }
        Ok(())
    })?;
    let mut generations = vec![oracle.answers()];
    let mut out = BufWriter::new(File::create(run.join(corpus.ops()))?);
    let mut pool = pool.into_iter();
    for generation in 1..=batches {
        let old: Vec<_> = pool.by_ref().take(updates).collect();
        let mut ops = Vec::with_capacity(updates + inserts + deletes);
        for (index, row) in old.iter().enumerate() {
            oracle.apply(&row.doc, -1);
            let doc = mutate(corpus, &row.doc, anchors, index);
            oracle.apply(&doc, 1);
            ops.push(Op {
                op: Kind::Update,
                pk: row.pk.clone(),
                doc: Some(doc),
            });
        }
        for index in 0..inserts {
            let doc = mutate(
                corpus,
                &old[index % old.len()].doc,
                anchors,
                index + updates,
            );
            oracle.apply(&doc, 1);
            ops.push(Op {
                op: Kind::Insert,
                pk: format!("~stage11/{generation:04}/{index:04}"),
                doc: Some(doc),
            });
        }
        for row in pool.by_ref().take(deletes) {
            oracle.apply(&row.doc, -1);
            ops.push(Op {
                op: Kind::Delete,
                pk: row.pk,
                doc: None,
            });
        }
        line(&mut out, &Batch { generation, ops })?;
        generations.push(oracle.answers());
    }
    out.flush()?;
    Ok(Replay {
        generations,
        batch_count: batches,
        batch_size: updates + inserts + deletes,
        final_rows: rows + batches * inserts - batches * deletes,
    })
}

pub(crate) fn mutate(corpus: Corpus, original: &Value, anchors: &Anchors, index: usize) -> Value {
    let mut doc = original.clone();
    if index.is_multiple_of(16) {
        Field::Point.set(corpus, &mut doc, json!(anchors.hit));
    }
    match corpus {
        Corpus::Bluesky => {
            Field::Time.set(corpus, &mut doc, json!(anchors.low + (index % 700) as i64));
            Field::Text.set(
                corpus,
                &mut doc,
                json!(format!("Thank YOU! {} édition", anchors.rare)),
            );
        }
        Corpus::HttpLogs => {
            Field::Time.set(corpus, &mut doc, json!(894_221_900 + index as i64));
            Field::Size.set(corpus, &mut doc, json!(index * 13));
            Field::Status.set(
                corpus,
                &mut doc,
                json!(if index.is_multiple_of(2) { 200 } else { 503 }),
            );
            Field::Text.set(
                corpus,
                &mut doc,
                json!("GET /saphoto3/concacaf.html HTTP/1.1"),
            );
        }
        Corpus::Bgl => {
            Field::Time.set(corpus, &mut doc, json!(1_135_785_595 + index as i64));
            Field::Level.set(
                corpus,
                &mut doc,
                json!(if index.is_multiple_of(2) {
                    "FATAL"
                } else {
                    "INFO"
                }),
            );
            Field::Text.set(corpus, &mut doc, json!("Machine error: 0x0639e2e0 é"));
        }
    }
    doc
}
