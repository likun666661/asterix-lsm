use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::Path;
use std::time::Instant;

use lsm_engine::ColumnarScanOptions;
use lsm_engine::schemaless::{Cell, PathStep, Table, VariantTag};
use lsm_jsonbench::{BlueskyDataset, RAW_JSON};
use serde_json::{Value, json};

use crate::{LIVE, Result, cache, elapsed, raw_path};

const THRESHOLD: i64 = 1732207132789926;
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

type Answer = Vec<Vec<Value>>;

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

fn amax(table: &Table, query: usize, path: &[PathStep]) -> Result<(Answer, usize)> {
    let mut result = Aggregate::default();
    let time = [PathStep::field("time_us")];
    let mut pruned = 0;
    for leaf in table.leaves() {
        if (query == 2 && !leaf.zero.may_contain_int(&time, Some(THRESHOLD), None))
            || (query == 3 && !leaf.zero.may_contain_str(path, "en"))
        {
            pruned += 1;
            continue;
        }
        if query == 6 {
            result.add_group("str", leaf.count_variant(path, VariantTag::Str)? as u64);
            result.add_group(
                "object",
                leaf.count_variant(path, VariantTag::Object)? as u64,
            );
            continue;
        }
        let strings = leaf.project_variant(path, VariantTag::Str)?;
        let time = (query == 2)
            .then(|| leaf.project_variant(&time, VariantTag::Int64))
            .transpose()?;
        for (row, meta) in leaf.zero.rows.iter().enumerate() {
            if !meta.live {
                continue;
            }
            let mut strings = strings.row(row).map(|cell| {
                let Cell::Str(value) = cell else {
                    unreachable!()
                };
                value.as_ref()
            });
            match query {
                0 => result.group(strings.next()),
                1 => {
                    if let Some(value) = strings.next() {
                        result.did(value);
                    }
                }
                2 => {
                    let time = time.as_ref().unwrap().row(row).next();
                    if matches!(time, Some(Cell::Int64(value)) if *value >= THRESHOLD)
                        && strings.next().is_some_and(|text| !text.is_empty())
                    {
                        result.count += 1;
                    }
                }
                3 => result.count += u64::from(strings.any(|lang| lang == "en")),
                4 | 5 => {
                    for value in strings {
                        result.group(Some(value));
                    }
                }
                _ => unreachable!(),
            }
        }
    }
    Ok((result.answer(query), pruned))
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
                    am_cache.take_tuner_read_window();
                    let start = Instant::now();
                    let (answer, bytes, pruned) = if engine == 0 {
                        let (answer, pruned) = amax(&table, query, path)?;
                        let bytes = am_cache.take_tuner_read_window().query.disk_bytes;
                        (answer, bytes, pruned as u64)
                    } else {
                        pax(db.as_ref().unwrap(), query, path)?
                    };
                    let ms = elapsed(start);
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
