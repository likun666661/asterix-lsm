use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    Document, JsonValue, LevelEncoding, PathStep, Table, TableOptions, TableWriter,
    compact_with_options, json_text_operations,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{DELETES, LIVE, Result, cache, elapsed, flush_with_levels, query, rows};

const NESTED_ROWS: usize = 50_000;
const FORMATS: [(&str, LevelEncoding); 2] = [
    ("ASTRSC03", LevelEncoding::RepCoords),
    ("ASTRSC04", LevelEncoding::ArrayDelimiter),
];
const BASELINE: &str = include_str!("../../../docs/stage6.6-typed-vectors-queries.csv");

pub fn run(source: &Path, work: &Path) -> Result<()> {
    bluesky(source, work)?;
    nested(work)
}

fn bluesky(source: &Path, work: &Path) -> Result<()> {
    // Both writers compact the same flushed history with the same delete masks.
    flush_with_levels(source, work, LevelEncoding::RepCoords)?;
    let paths = fs::read_dir(work.join("runs"))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<BTreeSet<_>>>()?;
    let shared_cache = cache();
    let inputs = paths
        .iter()
        .map(|path| Table::open(path, Some(Arc::clone(&shared_cache))))
        .collect::<lsm_engine::Result<Vec<_>>>()?;
    let deletes = rows(source, "churn.csv")?
        .filter_map(|row| match row {
            Ok(row) if row.operation == "delete" => Some(Ok(row.pk)),
            Ok(_) => None,
            Err(err) => Some(Err(err)),
        })
        .collect::<csv::Result<Vec<_>>>()?;
    assert_eq!(deletes.len(), DELETES);
    let mut marked = 0;
    for table in &inputs {
        for pk in &deletes {
            if let Some((leaf, hit)) = table.lookup_key(pk.as_bytes())?.filter(|(_, hit)| hit.live)
            {
                let pos = table.leaves()[leaf].zero.first_pos as usize + hit.ordinal;
                marked += usize::from(table.bitmap().mark_deleted(pos)?);
            }
        }
    }
    assert!(marked >= DELETES);

    let refs: Vec<_> = inputs.iter().collect();
    let expected = bluesky_answers()?;
    let mut out = csv::Writer::from_path(work.join("stage6.8-ad-bluesky.csv"))?;
    for size in [4096, 15000] {
        let mut trials = Vec::new();
        // Reverse build order on the second leaf size.
        for index in if size == 4096 { [0, 1] } else { [1, 0] } {
            let trial = Trial::build(work, "bluesky", index, size, |path, options| {
                for table in &inputs {
                    table.clear_cache();
                }
                let text = json_text_operations();
                let start = Instant::now();
                compact_with_options(&refs, path, options)?;
                let ms = elapsed(start);
                assert_eq!(json_text_operations(), text);
                Ok(ms)
            })?;
            trial.record_footprint(
                &mut out,
                &[
                    ("langs[]", &query::paths()[3]),
                    ("facets[].features[].$type", &query::paths()[5]),
                ],
            )?;
            let start = Instant::now();
            verify_bluesky(source, &trial.table)?;
            trial.record_verification(&mut out, LIVE, elapsed(start))?;
            trials.push(trial);
        }
        trials.sort_by_key(|trial| trial.format);
        for (q, path) in query::paths().iter().enumerate() {
            let id = format!("SQ{}", q + 1);
            measure(&trials, &mut out, &id, &expected[q], |table| {
                Ok(query::amax(table, q, path)?.0)
            })?;
        }
    }
    Ok(())
}

pub(crate) fn verify_bluesky(source: &Path, table: &Table) -> Result<()> {
    let mut model = rows(source, "live-model.csv")?;
    let mut live = 0;
    let mut physical = 0;
    for leaf in table.leaves() {
        let metadata = leaf.rows()?;
        let ordinals: Vec<_> = (0..metadata.len()).collect();
        let actual = leaf.assemble(&ordinals)?;
        assert_eq!(actual.len(), metadata.len());
        for (meta, actual) in metadata.iter().zip(actual) {
            physical += 1;
            if let Some(value) = actual {
                let row = model.next().transpose()?.ok_or("extra live row")?;
                assert!(
                    meta.live
                        && meta.key == row.pk.as_bytes()
                        && value.semantic_eq(&JsonValue::parse(&row.raw_json)?),
                    "semantic mismatch at live row {live}: {}",
                    row.pk
                );
                live += 1;
            } else {
                assert!(!meta.live);
            }
        }
    }
    assert_eq!((live, physical), (LIVE, 989_399));
    assert!(model.next().is_none());
    Ok(())
}

#[derive(Deserialize)]
struct RecordedAnswer {
    engine: String,
    query: String,
    sample: String,
    cache: String,
    exact_result_json: String,
}

pub(crate) fn bluesky_answers() -> Result<[query::Answer; 7]> {
    let mut answers: [Option<query::Answer>; 7] = Default::default();
    for row in csv::Reader::from_reader(BASELINE.as_bytes()).deserialize::<RecordedAnswer>() {
        let row = row?;
        if row.engine == "DuckDB-2.0.1-Struct" && row.sample == "median" && row.cache == "warm" {
            let q: usize = row.query[2..].parse()?;
            assert!(
                answers[q - 1]
                    .replace(serde_json::from_str(&row.exact_result_json)?)
                    .is_none()
            );
        }
    }
    Ok(answers.map(Option::unwrap))
}

const CONSOLES: [&str; 6] = ["Switch", "PS4", "Xbox One", "PC", "PS5", "Steam Deck"];
const TITLES: [&str; 5] = ["Skyline", "River Run", "Orbit", "Iron Valley", "Starlight"];

fn nested_doc(row: usize) -> Document {
    use JsonValue::{Array, Int64, Object, Str};
    let readings = Array(
        (0..32)
            .map(|i| Int64((row % 1024 + i * 3) as i64))
            .collect(),
    );
    let games = Array(
        (0..4)
            .map(|game| {
                let consoles = Array(
                    (0..3)
                        .map(|i| Str(CONSOLES[(row + game + i) % CONSOLES.len()].into()))
                        .collect(),
                );
                let mut fields = vec![("consoles".into(), consoles)];
                if !(row + game).is_multiple_of(4) {
                    fields.push((
                        "title".into(),
                        Str(TITLES[(row + 2 * game) % TITLES.len()].into()),
                    ));
                }
                Object(fields)
            })
            .collect(),
    );
    let matrix = Array(
        (0..2)
            .map(|i| {
                Array(
                    (0..2)
                        .map(|j| {
                            Array(
                                (0..4)
                                    .map(|k| Int64(((row % 257) * 4 + i * 16 + j * 7 + k) as i64))
                                    .collect(),
                            )
                        })
                        .collect(),
                )
            })
            .collect(),
    );
    Document {
        key: (row as u32).to_be_bytes().to_vec(),
        seq: row as u64 + 1,
        value: Some(Object(vec![
            ("readings".into(), readings),
            ("games".into(), games),
            ("matrix".into(), matrix),
        ])),
    }
}

fn nested(work: &Path) -> Result<()> {
    use PathStep::Each;
    let field = PathStep::field;
    let size = 4096;
    let docs: Vec<_> = (0..NESTED_ROWS).map(nested_doc).collect();
    let paths: [(&str, &[PathStep]); 4] = [
        ("readings[]", &[field("readings"), Each]),
        (
            "games[].consoles[]",
            &[field("games"), Each, field("consoles"), Each],
        ),
        ("games[].title", &[field("games"), Each, field("title")]),
        ("matrix[][][]", &[field("matrix"), Each, Each, Each]),
    ];
    let mut out = csv::Writer::from_path(work.join("stage6.8-ad-nested-arrays.csv"))?;
    let mut trials = Vec::new();
    for index in 0..FORMATS.len() {
        let trial = Trial::build(work, "nested", index, size, |path, options| {
            let start = Instant::now();
            let mut writer = TableWriter::create_with_options(path, options)?;
            writer.append(&docs)?;
            writer.finish()?;
            Ok(elapsed(start))
        })?;
        trial.record_footprint(&mut out, &paths)?;
        let start = Instant::now();
        let mut verified = 0;
        for leaf in trial.table.leaves() {
            let ordinals: Vec<_> = (0..leaf.zero.row_count).collect();
            let metadata = leaf.rows()?;
            let values = leaf.assemble(&ordinals)?;
            assert_eq!(values.len(), metadata.len());
            for (meta, actual) in metadata.iter().zip(values) {
                let expected = &docs[verified];
                assert!(meta.live && meta.key == expected.key && meta.seq == expected.seq);
                assert!(
                    actual
                        .unwrap()
                        .semantic_eq(expected.value.as_ref().unwrap())
                );
                verified += 1;
            }
        }
        assert_eq!(verified, NESTED_ROWS);
        trial.record_verification(&mut out, verified, elapsed(start))?;
        trials.push(trial);
    }
    let mut consoles = BTreeMap::new();
    let mut titles = BTreeMap::new();
    for row in 0..NESTED_ROWS {
        for game in 0..4 {
            for i in 0..3 {
                *consoles
                    .entry(CONSOLES[(row + game + i) % CONSOLES.len()])
                    .or_insert(0) += 1;
            }
            if !(row + game).is_multiple_of(4) {
                *titles
                    .entry(TITLES[(row + 2 * game) % TITLES.len()])
                    .or_insert(0) += 1;
            }
        }
    }
    let expected = [
        vec![vec![json!(
            (0..NESTED_ROWS)
                .filter(|row| row % 1024 + 31 * 3 >= 600)
                .count()
        )]],
        groups(consoles),
        groups(titles),
        vec![vec![json!(
            (0..NESTED_ROWS)
                .filter(|row| (row % 257) * 4 + 16 + 7 + 3 >= 600)
                .count()
        )]],
    ];
    for (q, (subject, path)) in paths.iter().enumerate() {
        measure(&trials, &mut out, subject, &expected[q], |table| {
            if q == 0 || q == 3 {
                let mut matched = 0;
                for leaf in table.leaves() {
                    matched += leaf.filter_int64(path, Some(600), None)?.len();
                }
                Ok(vec![vec![json!(matched)]])
            } else {
                let mut counts = BTreeMap::new();
                for leaf in table.leaves() {
                    leaf.aggregate_str_counts(path, false, None, &mut |key, count| {
                        *counts.entry(key.unwrap().to_owned()).or_insert(0) += count;
                    })?;
                }
                Ok(groups(counts))
            }
        })?;
    }
    Ok(())
}

fn groups(counts: BTreeMap<impl AsRef<str> + Ord, u64>) -> query::Answer {
    counts
        .into_iter()
        .map(|(key, count)| vec![json!(key.as_ref()), json!(count)])
        .collect()
}

#[derive(Default, Serialize)]
struct Sample<'a> {
    format: &'a str,
    max_leaf_rows: usize,
    metric: &'a str,
    subject: &'a str,
    unit: &'a str,
    value: f64,
    cache: Option<&'a str>,
    sample: Option<&'a str>,
    engine_page_bytes_read: Option<u64>,
    exact_result_json: Option<&'a str>,
}

struct Trial {
    format: &'static str,
    size: usize,
    table: Table,
    cache: Arc<BlockCache>,
    build_ms: f64,
}

impl Trial {
    fn build(
        work: &Path,
        workload: &str,
        index: usize,
        size: usize,
        build: impl FnOnce(&Path, TableOptions) -> Result<f64>,
    ) -> Result<Self> {
        let (format, level_encoding) = FORMATS[index];
        let path = work.join(format!("{workload}-{size}-{format}.amax"));
        let build_ms = build(
            &path,
            TableOptions {
                level_encoding,
                legacy_array_delimiter: true,
                max_leaf_rows: size,
                ..TableOptions::default()
            },
        )?;
        let cache = cache();
        let table = Table::open(path, Some(Arc::clone(&cache)))?;
        Ok(Self {
            format,
            size,
            table,
            cache,
            build_ms,
        })
    }

    fn sample(&self) -> Sample<'static> {
        Sample {
            format: self.format,
            max_leaf_rows: self.size,
            ..Sample::default()
        }
    }

    fn record_footprint(
        &self,
        out: &mut csv::Writer<File>,
        paths: &[(&str, &[PathStep])],
    ) -> Result<()> {
        for (metric, unit, value) in [
            ("file", "bytes", self.table.file_bytes() as f64),
            ("build", "ms", self.build_ms),
            ("leaves", "count", self.table.leaves().len() as f64),
        ] {
            out.serialize(Sample {
                metric,
                subject: "table",
                unit,
                value,
                ..self.sample()
            })?;
        }

        // Four byte totals per scope: whole page wire/raw, structural frame wire/raw.
        let mut totals = vec![[0; 4]; paths.len() + 1];
        for leaf in self.table.leaves() {
            for (id, (meta, desc)) in leaf
                .zero
                .columns
                .iter()
                .zip(leaf.zero.schema.columns())
                .enumerate()
            {
                if meta.max_rep == 0 {
                    continue;
                }
                let (raw, wire) = leaf.column_structure_bytes(id)?;
                let metrics = [meta.wire_size, meta.raw_size, wire, raw];
                for (index, sum) in totals.iter_mut().enumerate() {
                    if index == 0 || desc.path == paths[index - 1].1 {
                        for (total, value) in sum.iter_mut().zip(metrics) {
                            *total += value;
                        }
                    }
                }
            }
        }
        for (index, bytes) in totals.into_iter().enumerate() {
            let subject = if index == 0 {
                "all_repeated"
            } else {
                paths[index - 1].0
            };
            assert!(bytes.iter().all(|&n| n > 0), "missing pages for {subject}");
            for (metric, value) in [
                "column_wire",
                "column_raw",
                "structure_wire",
                "structure_raw",
            ]
            .into_iter()
            .zip(bytes)
            {
                out.serialize(Sample {
                    metric,
                    subject,
                    unit: "bytes",
                    value: value as f64,
                    ..self.sample()
                })?;
            }
        }
        Ok(())
    }

    fn record_verification(&self, out: &mut csv::Writer<File>, docs: usize, ms: f64) -> Result<()> {
        for (unit, value) in [("documents", docs as f64), ("ms", ms)] {
            out.serialize(Sample {
                metric: "semantic_eq",
                subject: "table",
                unit,
                value,
                ..self.sample()
            })?;
        }
        out.flush()?;
        println!(
            "{} leaf_rows={} build {:.3} ms, verified {docs} documents in {ms:.3} ms",
            self.format, self.size, self.build_ms
        );
        Ok(())
    }
}

fn measure(
    trials: &[Trial],
    out: &mut csv::Writer<File>,
    subject: &str,
    expected: &query::Answer,
    query: impl Fn(&Table) -> Result<query::Answer>,
) -> Result<()> {
    let answer_json = serde_json::to_string(expected)?;
    let mut samples = [[[(0.0, 0); 3]; 2]; 2];
    for (pair, sample) in ["1", "2", "3"].into_iter().enumerate() {
        for index in if pair == 1 { [1, 0] } else { [0, 1] } {
            let trial = &trials[index];
            trial.table.clear_cache();
            for (state, cache) in ["cold", "warm"].into_iter().enumerate() {
                trial.cache.take_tuner_read_window();
                let start = Instant::now();
                let actual = query(&trial.table)?;
                let ms = elapsed(start);
                let bytes = trial.cache.take_tuner_read_window().query.disk_bytes;
                assert_eq!(
                    &actual, expected,
                    "{} {} {subject} {cache} pair {sample}",
                    trial.format, trial.size
                );
                if cache == "warm" {
                    assert_eq!(bytes, 0, "{subject}: warm read {bytes} bytes");
                }
                samples[index][state][pair] = (ms, bytes);
                out.serialize(Sample {
                    metric: "query",
                    subject,
                    unit: "ms",
                    value: ms,
                    cache: Some(cache),
                    sample: Some(sample),
                    engine_page_bytes_read: Some(bytes),
                    exact_result_json: Some(&answer_json),
                    ..trial.sample()
                })?;
            }
        }
    }
    for (trial, states) in trials.iter().zip(samples) {
        for (cache, mut values) in ["cold", "warm"].into_iter().zip(states) {
            values.sort_by(|a, b| a.0.total_cmp(&b.0));
            let (ms, bytes) = values[1];
            out.serialize(Sample {
                metric: "query",
                subject,
                unit: "ms",
                value: ms,
                cache: Some(cache),
                sample: Some("median"),
                engine_page_bytes_read: Some(bytes),
                exact_result_json: Some(&answer_json),
                ..trial.sample()
            })?;
        }
    }
    out.flush()?;
    Ok(())
}
