use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::Path;
use std::time::Instant;

use lsm_engine::ColumnarScanOptions;
use lsm_engine::schemaless::{
    ComponentStack, ExactStringSet, Leaf, PathStep, ReconcileMode, ReconcileStats, Table,
    VariantTag,
};
use lsm_jsonbench::{BlueskyDataset, RAW_JSON};
use serde_json::{Value, json};

use crate::{LIVE, Result, cache, elapsed, raw_path};

pub(crate) const THRESHOLD: i64 = 1732207132789926;
const QUERIES: usize = 7;
const PAX_DID: usize = 1;
const PAX_COLLECTION: usize = 2;

pub fn paths() -> [Vec<PathStep>; QUERIES] {
    let field = PathStep::field;
    let record = || vec![field("commit"), field("record")];
    let nested = |tail: &[PathStep]| [record(), tail.to_vec()].concat();
    [
        vec![field("commit"), field("collection")],
        vec![field("did")],
        nested(&[field("text")]),
        nested(&[field("langs"), PathStep::Each]),
        nested(&[field("embed"), field("$type")]),
        nested(&[
            field("facets"),
            PathStep::Each,
            field("features"),
            PathStep::Each,
            field("$type"),
        ]),
        nested(&[field("subject")]),
    ]
}

pub(crate) type Answer = Vec<Vec<Value>>;

#[derive(Default)]
struct Aggregate {
    groups: BTreeMap<String, u64>,
    null_group: u64,
    distinct: HashSet<String>,
    count: u64,
}

impl Aggregate {
    fn group(&mut self, key: Option<&str>) {
        if let Some(key) = key {
            self.add_group(key, 1);
        } else {
            self.null_group += 1;
        }
    }

    fn add_group(&mut self, key: &str, count: u64) {
        if count != 0 {
            if let Some(total) = self.groups.get_mut(key) {
                *total += count;
            } else {
                self.groups.insert(key.to_owned(), count);
            }
        }
    }

    fn did(&mut self, did: &str) {
        if !self.distinct.contains(did) {
            self.distinct.insert(did.to_owned());
        }
    }

    fn answer(self, query: usize) -> Answer {
        match query {
            0 | 4 | 5 | 6 => (self.null_group != 0)
                .then(|| vec![Value::Null, json!(self.null_group)])
                .into_iter()
                .chain(
                    self.groups
                        .into_iter()
                        .map(|(key, count)| vec![json!(key), json!(count)]),
                )
                .collect(),
            1 => vec![vec![json!(self.distinct.len())]],
            2 | 3 => vec![vec![json!(self.count)]],
            _ => unreachable!(),
        }
    }
}

#[derive(Default)]
pub(crate) struct LeafSkips {
    pub(crate) zone_map: u64,
    pub(crate) empty_selection: u64,
}

pub(crate) fn amax(
    table: &Table,
    query: usize,
    path: &[PathStep],
) -> lsm_engine::Result<(Answer, LeafSkips)> {
    amax_leaves(table.leaves(), query, path)
}

pub(crate) fn amax_leaves<'a>(
    leaves: impl IntoIterator<Item = &'a Leaf>,
    query: usize,
    path: &[PathStep],
) -> lsm_engine::Result<(Answer, LeafSkips)> {
    let (aggregate, distinct, skipped) = scan_leaves(leaves, query, path)?;
    Ok((leaf_answer(aggregate, distinct, query), skipped))
}

pub(crate) fn amax_parallel(
    table: &Table,
    threads: usize,
    query: usize,
    path: &[PathStep],
) -> lsm_engine::Result<Answer> {
    if threads <= 1 || table.leaves().len() <= 1 {
        return Ok(amax(table, query, path)?.0);
    }
    let partials = table.par_for_each_leaf(threads, |leaf| scan_leaves([leaf], query, path))?;
    let mut result = Aggregate::default();
    let mut distinct = ExactStringSet::default();
    for (part, seen, _) in partials {
        for (key, count) in part.groups {
            result.add_group(&key, count);
        }
        result.null_group += part.null_group;
        result.count += part.count;
        distinct.union_with(&seen);
    }
    Ok(leaf_answer(result, distinct, query))
}

fn leaf_answer(aggregate: Aggregate, distinct: ExactStringSet, query: usize) -> Answer {
    if query == 1 {
        vec![vec![json!(distinct.len())]]
    } else {
        aggregate.answer(query)
    }
}

fn scan_leaves<'a>(
    leaves: impl IntoIterator<Item = &'a Leaf>,
    query: usize,
    path: &[PathStep],
) -> lsm_engine::Result<(Aggregate, ExactStringSet, LeafSkips)> {
    let mut result = Aggregate::default();
    let mut distinct = ExactStringSet::default();
    let time = [PathStep::field("time_us")];
    let mut skipped = LeafSkips::default();
    for leaf in leaves {
        match query {
            0 | 4 | 5 => {
                leaf.aggregate_str_counts(path, query == 0, None, &mut |key, count| {
                    if let Some(key) = key {
                        result.add_group(key, count);
                    } else {
                        result.null_group += count;
                    }
                })?;
            }
            1 => {
                leaf.visit_distinct_str(path, &mut |text| {
                    distinct.insert(text);
                })?;
            }
            2 => {
                if !leaf.zero.may_contain_int(&time, Some(THRESHOLD), None) {
                    skipped.zone_map += 1;
                    continue;
                }
                let selected = leaf.filter_int64(&time, Some(THRESHOLD), None)?;
                skipped.empty_selection += u64::from(selected.is_empty());
                result.count += leaf.count_nonempty_str_selected(path, &selected)? as u64;
            }
            3 => {
                if !leaf.zero.may_contain_str(path, "en") {
                    skipped.zone_map += 1;
                    continue;
                }
                result.count += leaf.count_rows_containing_str(path, "en", None)? as u64;
            }
            6 => {
                result.add_group("str", leaf.count_variant(path, VariantTag::Str)? as u64);
                result.add_group(
                    "object",
                    leaf.count_variant(path, VariantTag::Object)? as u64,
                );
            }
            _ => unreachable!(),
        }
    }
    Ok((result, distinct, skipped))
}

pub(crate) fn stack(
    stack: &ComponentStack<'_>,
    query: usize,
    path: &[PathStep],
    mode: ReconcileMode,
) -> Result<(Answer, ReconcileStats)> {
    let mut result = Aggregate::default();
    let stats = match query {
        0 | 4 | 5 => {
            let (groups, stats) = stack.aggregate_str_counts(path, query == 0, mode)?;
            for (key, count) in groups {
                if let Some(key) = key {
                    result.groups.insert(key, count);
                } else {
                    result.null_group = count;
                }
            }
            stats
        }
        1 => {
            let (count, stats) = stack.count_distinct_str(path, mode)?;
            return Ok((vec![vec![json!(count)]], stats));
        }
        2 | 3 => {
            let (count, stats) = if query == 2 {
                let time = [PathStep::field("time_us")];
                stack.filter_int64_and_count_nonempty_str(
                    &time,
                    Some(THRESHOLD),
                    None,
                    path,
                    mode,
                )?
            } else {
                stack.count_rows_containing_str(path, "en", mode)?
            };
            result.count = count as u64;
            stats
        }
        6 => {
            let (counts, stats) =
                stack.count_union_variants(path, &[VariantTag::Str, VariantTag::Object], mode)?;
            result.add_group("str", counts[0] as u64);
            result.add_group("object", counts[1] as u64);
            stats
        }
        _ => unreachable!(),
    };
    Ok((result.answer(query), stats))
}

fn pax(db: &BlueskyDataset, query: usize, path: &[PathStep]) -> Result<(Answer, u64, u64)> {
    let column = match query {
        0 => PAX_COLLECTION,
        1 => PAX_DID,
        _ => RAW_JSON,
    };
    let mut scan = db.columnar_scan(ColumnarScanOptions {
        projected_columns: &[column],
        filter_bounds: ((query == 2).then_some(THRESHOLD), None),
        fill_cache: true,
        ..Default::default()
    })?;
    let mut result = Aggregate::default();
    for batch in &mut scan {
        let batch = batch?;
        for row in batch.selection {
            let cell = batch.columns[0].value(row as usize);
            match query {
                0 => {
                    result.group(
                        (!cell.is_empty())
                            .then(|| std::str::from_utf8(cell))
                            .transpose()?,
                    );
                }
                1 => result.did(std::str::from_utf8(cell)?),
                _ => {
                    let mut matched = false;
                    raw_path::visit(cell, path, &mut |value| {
                        use raw_path::Match::{Object, Str};
                        match (query, value) {
                            (2, Str(text)) => matched |= !text.is_empty(),
                            (3, Str("en")) => matched = true,
                            (4 | 5, Str(text)) => result.group(Some(text)),
                            (6, Str(_)) => result.group(Some("str")),
                            (6, Object) => result.group(Some("object")),
                            _ => {}
                        }
                    })?;
                    result.count += u64::from(matched);
                }
            }
        }
    }
    let stats = scan.stats();
    let bytes = stats.column_bytes_read.iter().sum::<u64>()
        + stats.primary_key_bytes_read
        + stats.sequence_bytes_read;
    Ok((result.answer(query), bytes, stats.stripes_pruned))
}

pub fn measure(work: &Path, with_pax: bool) -> Result<()> {
    let mut samples = csv::Writer::from_path(work.join("rust-queries.csv"))?;
    let mut late = csv::Writer::from_path(work.join("rust-sq3-late-materialization.csv"))?;
    late.write_record([
        "pair",
        "cache",
        "empty_selection_leaves",
        "text_page_bytes_read",
    ])?;
    let am_cache = cache();
    let table = Table::open(work.join("live.amax"), Some(am_cache.clone()))?;
    let db = with_pax
        .then(|| BlueskyDataset::open(work.join("pax"), false))
        .transpose()?;
    let paths = paths();
    let mut answers: [Vec<Answer>; 2] = Default::default();
    for (engine, name) in ["asterix-lsm-Schemaless", "asterix-lsm-FixedPAX"]
        .into_iter()
        .take(1 + usize::from(with_pax))
        .enumerate()
    {
        for (query, path) in paths.iter().enumerate() {
            let id = format!("SQ{}", query + 1);
            let mut baseline = None;
            for pair in 1..=3 {
                table.clear_cache();
                if let Some(db) = &db {
                    db.clear_block_caches();
                }
                for state in ["cold", "warm"] {
                    if engine == 0 && query == 2 {
                        for leaf in table.leaves() {
                            leaf.reset_read_stats();
                        }
                    }
                    am_cache.take_tuner_read_window();
                    let start = Instant::now();
                    let (answer, bytes, pruned, empty_selection) = if engine == 0 {
                        let (answer, skipped) = amax(&table, query, path)?;
                        let bytes = am_cache.take_tuner_read_window().query.disk_bytes;
                        (answer, bytes, skipped.zone_map, skipped.empty_selection)
                    } else {
                        let (answer, bytes, pruned) = pax(db.as_ref().unwrap(), query, path)?;
                        (answer, bytes, pruned, 0)
                    };
                    let ms = elapsed(start);
                    if engine == 0 && query == 2 {
                        let text_bytes = table
                            .leaves()
                            .iter()
                            .map(|leaf| {
                                leaf.zero
                                    .schema
                                    .variants(path)
                                    .filter(|&(kind, _)| kind == VariantTag::Str)
                                    .map(|(_, column)| leaf.column_bytes_read(column))
                                    .sum::<u64>()
                            })
                            .sum::<u64>();
                        late.write_record([
                            &pair.to_string(),
                            state,
                            &empty_selection.to_string(),
                            &text_bytes.to_string(),
                        ])?;
                    }
                    let total: u64 = answer
                        .iter()
                        .map(|row| row.last().unwrap().as_u64().unwrap())
                        .sum();
                    if baseline.as_ref().is_some_and(|base| base != &answer)
                        || engine == 1 && answers[0][query] != answer
                        || query == 0 && total != LIVE as u64
                    {
                        return Err(format!("{name} {id} parity failure: {answer:?}").into());
                    }
                    samples.write_record([
                        name,
                        &id,
                        &pair.to_string(),
                        state,
                        &format!("{ms:.6}"),
                        &bytes.to_string(),
                        &pruned.to_string(),
                        &total.to_string(),
                    ])?;
                    baseline = Some(answer);
                }
            }
            samples.flush()?;
            let result = baseline.unwrap();
            println!("{name} {id}: {}", serde_json::to_string(&result)?);
            answers[engine].push(result);
        }
    }
    late.flush()?;
    if let Some(db) = db {
        db.close()?;
    }
    let summary = serde_json::json!({
        "asterix-lsm-Schemaless": answers[0],
        "asterix-lsm-FixedPAX": answers[1],
    });
    serde_json::to_writer_pretty(File::create(work.join("rust-results.json"))?, &summary)?;
    Ok(())
}
