use std::collections::{BTreeMap, HashMap};

use lsm_engine::schemaless::{ExactStringSet, JsonValue, Leaf, PathStep, Table};
use lsm_logbench::corpus::Dataset;
use serde_json::json;
use tantivy::columnar::Column;
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocSet, Searcher, SegmentReader, TERMINATED, Term};

use crate::stage612::tantivy_json::{JsonIndex, distinct};
use crate::{Result, query::Answer};

pub(crate) const HTTP_WINDOW: i64 = 894_221_995;
pub(crate) const BGL_WINDOW: i64 = 1_135_785_605;
type Metric = (usize, i128);

#[derive(Clone, Copy)]
pub(crate) enum Query {
    Hq1,
    Hq2,
    Hq3,
    Hq4,
    Bq1,
    Bq2,
    Bq3,
    Bq4,
    HttpPoint,
    BglPoint,
}

impl Query {
    pub fn analytical(dataset: Dataset) -> [Self; 4] {
        match dataset {
            Dataset::HttpLogs => [Self::Hq1, Self::Hq2, Self::Hq3, Self::Hq4],
            Dataset::Bgl => [Self::Bq1, Self::Bq2, Self::Bq3, Self::Bq4],
        }
    }

    pub fn serving(dataset: Dataset) -> [Self; 4] {
        match dataset {
            Dataset::HttpLogs => [Self::Hq1, Self::Hq3, Self::Hq4, Self::HttpPoint],
            Dataset::Bgl => [Self::Bq1, Self::Bq3, Self::Bq4, Self::BglPoint],
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Hq1 => "HQ1",
            Self::Hq2 => "HQ2",
            Self::Hq3 => "HQ3",
            Self::Hq4 => "HQ4",
            Self::Bq1 => "BQ1",
            Self::Bq2 => "BQ2",
            Self::Bq3 => "BQ3",
            Self::Bq4 => "BQ4",
            Self::HttpPoint => "HTTP-PointLookup",
            Self::BglPoint => "BGL-PointLookup",
        }
    }

    pub fn is_point(self) -> bool {
        matches!(self, Self::HttpPoint | Self::BglPoint)
    }

    pub fn amax_method(self) -> &'static str {
        match self {
            Self::Hq1 => "typed-integer-group-and-sum",
            Self::Hq2 | Self::Bq2 => "typed-string-distinct",
            Self::Hq3 => "zone-map-and-selected-integer-sum",
            Self::Hq4 => "integer-equality-and-selected-integer-sum",
            Self::Bq1 => "dictionary-ordinal-counts",
            Self::Bq3 => "zone-map-and-selected-dictionary-counts",
            Self::Bq4 => "dictionary-equality-and-selected-dictionary-counts",
            Self::HttpPoint | Self::BglPoint => "key-sequence-and-assemble",
        }
    }

    pub fn tantivy_method(self) -> &'static str {
        match self {
            Self::Hq1 => "numeric-fast-field-group-and-sum",
            Self::Hq2 | Self::Bq2 => "fast-field-dictionary-union",
            Self::Hq3 | Self::Hq4 => "numeric-fast-field-range-and-selected-sum",
            Self::Bq1 => "fast-field-dictionary-and-postings-frequencies",
            Self::Bq3 => "numeric-fast-field-range-and-selected-ordinal-counts",
            Self::Bq4 => "raw-json-postings-and-selected-ordinal-counts",
            Self::HttpPoint | Self::BglPoint => "pk-postings-and-stored-json",
        }
    }

    pub fn amax(self, table: &Table, threads: usize) -> Result<Answer> {
        let paths = Paths::new();
        Ok(self.combine(table.par_for_each_leaf(threads, |leaf| self.leaf(leaf, &paths, None))?))
    }

    pub(crate) fn live_amax(
        self,
        snapshot: &lsm_engine::schemaless::ComponentSnapshot,
    ) -> Result<Answer> {
        let paths = Paths::new();
        let bitmaps = snapshot
            .mow_bitmaps
            .as_ref()
            .ok_or("expected live MOW bitmaps")?;
        let mut parts = Vec::new();
        for (table, bitmap) in snapshot.tables.iter().zip(bitmaps) {
            for (index, leaf) in table.leaves().iter().enumerate() {
                let selected = bitmap.leaf(index).map(|mask| mask.live_ordinals(leaf));
                if !selected.is_some_and(<[u16]>::is_empty) {
                    parts.push(self.leaf(leaf, &paths, selected)?);
                }
            }
        }
        let mut metrics = HashMap::new();
        let mut groups = BTreeMap::new();
        let mut total = (0, 0);
        for doc in snapshot
            .mem
            .iter()
            .flat_map(|mem| mem.documents())
            .filter_map(|row| row.value.as_ref())
        {
            let int = |field| match doc.field(field) {
                Some(JsonValue::Int64(n)) => *n,
                _ => unreachable!("log integer {field}"),
            };
            let string = |field| match doc.field(field) {
                Some(JsonValue::Str(s)) => s.as_str(),
                _ => unreachable!("log string {field}"),
            };
            match self {
                Self::Hq1 => add_metric(
                    metrics.entry(int("status")).or_default(),
                    (1, i128::from(int("size"))),
                ),
                Self::Hq3 if int("@timestamp") >= HTTP_WINDOW => {
                    add_metric(&mut total, (1, i128::from(int("size"))))
                }
                Self::Hq4 if int("status") == 404 => {
                    add_metric(&mut total, (1, i128::from(int("size"))))
                }
                Self::Bq1 => *groups.entry(string("level").to_owned()).or_default() += 1,
                Self::Bq3 if int("timestamp") >= BGL_WINDOW => {
                    *groups.entry(string("level").to_owned()).or_default() += 1
                }
                Self::Bq4 if string("level") == "FATAL" => {
                    *groups.entry(string("component").to_owned()).or_default() += 1
                }
                Self::Hq3 | Self::Hq4 | Self::Bq3 | Self::Bq4 => (),
                _ => unreachable!(),
            }
        }
        parts.push(match self {
            Self::Hq1 => Partial::IntGroups(metrics),
            Self::Hq3 | Self::Hq4 => Partial::CountSum(total),
            Self::Bq1 | Self::Bq3 | Self::Bq4 => Partial::StringGroups(groups),
            _ => unreachable!(),
        });
        Ok(self.combine(parts))
    }

    fn leaf(self, leaf: &Leaf, paths: &Paths, live: Option<&[u16]>) -> lsm_engine::Result<Partial> {
        Ok(match self {
            Self::Hq1 => Partial::IntGroups(leaf.aggregate_int64_sum_by_int64(
                &paths.status,
                &paths.size,
                live,
            )?),
            Self::Hq2 | Self::Bq2 => {
                let mut set = ExactStringSet::default();
                let path = if matches!(self, Self::Hq2) {
                    &paths.clientip
                } else {
                    &paths.node
                };
                leaf.visit_distinct_str(path, &mut |key| {
                    set.insert(key);
                })?;
                Partial::Distinct(set)
            }
            Self::Hq3 | Self::Hq4 => {
                let selected = if matches!(self, Self::Hq3) {
                    leaf.filter_int64_selected(&paths.http_time, Some(HTTP_WINDOW), None, live)?
                } else {
                    leaf.filter_int64_selected(&paths.status, Some(404), Some(404), live)?
                };
                Partial::CountSum(leaf.sum_int64_selected(&paths.size, Some(&selected))?)
            }
            Self::Bq1 | Self::Bq3 | Self::Bq4 => {
                let selected = match self {
                    Self::Bq3 => Some(leaf.filter_int64_selected(
                        &paths.bgl_time,
                        Some(BGL_WINDOW),
                        None,
                        live,
                    )?),
                    Self::Bq4 => Some(leaf.filter_str_eq_selected(&paths.level, "FATAL", live)?),
                    _ => live.map(<[u16]>::to_vec),
                };
                let path = if matches!(self, Self::Bq4) {
                    &paths.component
                } else {
                    &paths.level
                };
                let mut groups = BTreeMap::new();
                leaf.aggregate_str_counts(path, false, selected.as_deref(), &mut |key, count| {
                    *groups.entry(key.unwrap().to_owned()).or_default() += count;
                })?;
                Partial::StringGroups(groups)
            }
            Self::HttpPoint | Self::BglPoint => unreachable!(),
        })
    }

    pub fn tantivy(self, index: &JsonIndex, searcher: &Searcher) -> Result<Answer> {
        let segments = searcher.segment_readers();
        if matches!(self, Self::Hq2 | Self::Bq2)
            && let [segment] = segments
        {
            let terms = segment
                .fast_fields()
                .str(self.distinct_field())?
                .map_or(0, |col| col.num_terms());
            return Ok(vec![vec![json!(terms)]]);
        }
        let results = index
            .index
            .search_executor()
            .map(|segment| self.segment(segment, index.doc), segments.iter())?;
        Ok(self.combine(results))
    }

    fn distinct_field(self) -> &'static str {
        match self {
            Self::Hq2 => "doc.clientip",
            Self::Bq2 => "doc.node",
            _ => unreachable!(),
        }
    }

    fn segment(self, segment: &SegmentReader, field: Field) -> tantivy::Result<Partial> {
        // The log fields have exactly one value per document.
        let fast = segment.fast_fields();
        Ok(match self {
            Self::Hq1 => {
                let status = fast.i64("doc.status")?;
                let size = fast.i64("doc.size")?;
                let mut groups = HashMap::new();
                if segment.num_deleted_docs() == 0 {
                    for (status, size) in status.values.iter().zip(size.values.iter()) {
                        add_metric(groups.entry(status).or_default(), (1, i128::from(size)));
                    }
                } else {
                    for id in segment.doc_ids_alive() {
                        add_metric(
                            groups.entry(status.first(id).unwrap()).or_default(),
                            (1, i128::from(size.first(id).unwrap())),
                        );
                    }
                }
                Partial::IntGroups(groups)
            }
            Self::Hq2 | Self::Bq2 => {
                let mut set = ExactStringSet::default();
                for key in distinct(segment, self.distinct_field())? {
                    set.insert(&key);
                }
                Partial::Distinct(set)
            }
            Self::Hq3 | Self::Hq4 => {
                let (column, min, max) = if matches!(self, Self::Hq3) {
                    ("doc.@timestamp", HTTP_WINDOW, i64::MAX)
                } else {
                    ("doc.status", 404, 404)
                };
                let mut ids = range_ids(&fast.i64(column)?, min, max, segment.max_doc());
                ids.retain(|&id| !segment.is_deleted(id));
                let sum = if ids.is_empty() {
                    0
                } else {
                    let size = fast.i64("doc.size")?;
                    ids.iter()
                        .map(|&id| i128::from(size.first(id).unwrap()))
                        .sum()
                };
                Partial::CountSum((ids.len(), sum))
            }
            Self::Bq1 if segment.num_deleted_docs() != 0 => Partial::StringGroups(selected_counts(
                segment,
                "doc.level",
                segment.doc_ids_alive(),
            )?),
            Self::Bq1 => {
                let level = fast.str("doc.level")?.expect("BGL level field");
                let inverted = segment.inverted_index(field)?;
                let mut groups = BTreeMap::new();
                let mut terms = level.dictionary().stream()?;
                while terms.advance() {
                    let key = std::str::from_utf8(terms.key()).expect("UTF-8 level");
                    let term = level_term(field, key);
                    groups.insert(key.to_owned(), u64::from(inverted.doc_freq(&term)?));
                }
                Partial::StringGroups(groups)
            }
            Self::Bq3 => {
                let mut ids = range_ids(
                    &fast.i64("doc.timestamp")?,
                    BGL_WINDOW,
                    i64::MAX,
                    segment.max_doc(),
                );
                ids.retain(|&id| !segment.is_deleted(id));
                Partial::StringGroups(selected_counts(segment, "doc.level", ids)?)
            }
            Self::Bq4 => {
                let inverted = segment.inverted_index(field)?;
                let mut postings = inverted
                    .read_postings(&level_term(field, "FATAL"), IndexRecordOption::Basic)?;
                let ids = std::iter::from_fn(|| {
                    let posting = postings.as_mut()?;
                    let id = posting.doc();
                    if id == TERMINATED {
                        return None;
                    }
                    posting.advance();
                    Some(id)
                });
                Partial::StringGroups(selected_counts(
                    segment,
                    "doc.component",
                    ids.filter(|&id| !segment.is_deleted(id)),
                )?)
            }
            Self::HttpPoint | Self::BglPoint => unreachable!(),
        })
    }

    fn combine(self, parts: Vec<Partial>) -> Answer {
        let mut combined = match self {
            Self::Hq1 => Partial::IntGroups(HashMap::new()),
            Self::Hq2 | Self::Bq2 => Partial::Distinct(ExactStringSet::default()),
            Self::Hq3 | Self::Hq4 => Partial::CountSum((0, 0)),
            Self::Bq1 | Self::Bq3 | Self::Bq4 => Partial::StringGroups(BTreeMap::new()),
            Self::HttpPoint | Self::BglPoint => unreachable!(),
        };
        for part in parts {
            match (&mut combined, part) {
                (Partial::IntGroups(total), Partial::IntGroups(groups)) => {
                    for (key, metric) in groups {
                        add_metric(total.entry(key).or_default(), metric);
                    }
                }
                (Partial::Distinct(total), Partial::Distinct(set)) => total.union_with(&set),
                (Partial::CountSum(total), Partial::CountSum(metric)) => add_metric(total, metric),
                (Partial::StringGroups(total), Partial::StringGroups(groups)) => {
                    for (key, count) in groups {
                        *total.entry(key).or_default() += count;
                    }
                }
                _ => unreachable!(),
            }
        }
        match combined {
            Partial::IntGroups(groups) => {
                let sorted: BTreeMap<_, _> = groups.into_iter().collect();
                sorted
                    .into_iter()
                    .map(|(key, (count, sum))| vec![json!(key), json!(count), json!(sum)])
                    .collect()
            }
            Partial::Distinct(set) => vec![vec![json!(set.len())]],
            Partial::CountSum((count, sum)) => vec![vec![json!(count), json!(sum)]],
            Partial::StringGroups(groups) => groups
                .into_iter()
                .map(|(key, count)| vec![json!(key), json!(count)])
                .collect(),
        }
    }
}

enum Partial {
    IntGroups(HashMap<i64, Metric>),
    StringGroups(BTreeMap<String, u64>),
    Distinct(ExactStringSet),
    CountSum(Metric),
}

fn add_metric(total: &mut Metric, (count, sum): Metric) {
    total.0 += count;
    total.1 += sum;
}

fn level_term(field: Field, level: &str) -> Term {
    let mut term = Term::from_field_json_path(field, "level", false);
    term.append_type_and_str(level);
    term
}

fn range_ids(column: &Column<i64>, min: i64, max: i64, rows: u32) -> Vec<u32> {
    let mut ids = Vec::new();
    if column.max_value() >= min && column.min_value() <= max {
        column.get_docids_for_value_range(min..=max, 0..rows, &mut ids);
    }
    ids
}

fn selected_counts(
    segment: &SegmentReader,
    path: &str,
    ids: impl IntoIterator<Item = u32>,
) -> tantivy::Result<BTreeMap<String, u64>> {
    let mut ids = ids.into_iter().peekable();
    let mut groups = BTreeMap::new();
    if ids.peek().is_none() {
        return Ok(groups);
    }
    let column = segment
        .fast_fields()
        .str(path)?
        .expect("BGL grouping field");
    let mut counts = vec![0; column.num_terms()];
    for id in ids {
        for ord in column.term_ords(id) {
            counts[ord as usize] += 1;
        }
    }
    let mut text = String::new();
    for (ord, count) in counts
        .into_iter()
        .enumerate()
        .filter(|&(_, count)| count != 0)
    {
        column.ord_to_str(ord as u64, &mut text)?;
        groups.insert(text.clone(), count);
    }
    Ok(groups)
}

struct Paths {
    status: [PathStep; 1],
    size: [PathStep; 1],
    clientip: [PathStep; 1],
    http_time: [PathStep; 1],
    bgl_time: [PathStep; 1],
    level: [PathStep; 1],
    node: [PathStep; 1],
    component: [PathStep; 1],
}

impl Paths {
    fn new() -> Self {
        let field = |name| [PathStep::field(name)];
        Self {
            status: field("status"),
            size: field("size"),
            clientip: field("clientip"),
            http_time: field("@timestamp"),
            bgl_time: field("timestamp"),
            level: field("level"),
            node: field("node"),
            component: field("component"),
        }
    }
}
