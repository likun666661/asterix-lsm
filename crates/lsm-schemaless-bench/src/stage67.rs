use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    JsonValue, LevelEncoding, LookupHit, Table, TableOptions, compact_with_options,
};
use serde::{Deserialize, Serialize};

use crate::{DELETES, LIVE, NATIVE, Result, cache, elapsed, flush_with_levels, query, rows};

const LEAF_SIZES: [usize; 3] = [4096, 15000, 32768];
const PHYSICAL_ROWS: usize = 989_399;
const POINTS: usize = 1000;
const BASELINE_QUERIES: &str = include_str!("../../../docs/stage6.6-typed-vectors-queries.csv");
const ASTRSC02: &str = "ASTRSC02-Vectorized";
const DUCKDB: &str = "DuckDB-2.0.1-Struct";

pub fn run(source: &Path, work: &Path) -> Result<()> {
    let mut footprint =
        csv::Writer::from_path(work.join("stage6.7-leaf-granularity-footprint.csv"))?;
    let mut queries = csv::Writer::from_path(work.join("stage6.7-leaf-granularity-queries.csv"))?;
    let mut lookup =
        csv::Writer::from_path(work.join("stage6.7-leaf-granularity-point-lookups.csv"))?;
    let answers = recorded_queries(&mut queries)?;
    footprint.serialize(Footprint {
        engine: DUCKDB,
        source: "recorded_stage6",
        live_rows: LIVE,
        total_file_bytes: 197_406_720,
        ..Footprint::default()
    })?;

    let legacy = work.join("legacy");
    if legacy.join("live.amax").is_file() {
        let block_cache = cache();
        let (table, open_ms) = open(&legacy.join("live.amax"), &block_cache)?;
        let (verify_ms, _) = verify(source, &table, false)?;
        let compact = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_path(legacy.join("compaction.csv"))?
            .into_records()
            .next()
            .transpose()?
            .ok_or("missing ASTRSC02 compaction result")?;
        assert_eq!(&compact[0], "columnar");
        assert_eq!(table.file_bytes(), 193_893_801);
        footprint.serialize(Footprint::measure(
            ASTRSC02,
            "legacy_control",
            LEAF_SIZES[0],
            &table,
            compact[1].parse()?,
            open_ms,
            verify_ms,
        ))?;
    }
    footprint.flush()?;

    flush_with_levels(source, work, LevelEncoding::RepCoords)?;
    let paths = fs::read_dir(work.join("runs"))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<BTreeSet<_>>>()?;
    let deletes = rows(source, "churn.csv")?
        .filter_map(|row| match row {
            Ok(row) if row.operation == "delete" => Some(Ok(row.pk)),
            Ok(_) => None,
            Err(err) => Some(Err(err)),
        })
        .collect::<csv::Result<Vec<_>>>()?;
    assert_eq!(deletes.len(), DELETES);

    let mut points = Vec::new();
    for max_leaf_rows in LEAF_SIZES {
        let block_cache = cache();
        let inputs: Vec<_> = paths
            .iter()
            .map(|path| Table::open(path, Some(Arc::clone(&block_cache))))
            .collect::<lsm_engine::Result<_>>()?;
        let mut marked = 0;
        for table in &inputs {
            for pk in &deletes {
                if let Some((leaf, hit)) =
                    table.lookup_key(pk.as_bytes())?.filter(|(_, hit)| hit.live)
                {
                    let pos = table.leaves()[leaf].zero.first_pos as usize + hit.ordinal;
                    marked += usize::from(table.bitmap().mark_deleted(pos)?);
                }
            }
            table.clear_cache();
        }
        assert!(marked >= DELETES);
        let tables: Vec<_> = inputs.iter().collect();
        let output = work.join(format!("live-{max_leaf_rows}.amax"));
        let options = TableOptions {
            max_leaf_rows,
            level_encoding: LevelEncoding::RepCoords,
            ..TableOptions::default()
        };
        let text = lsm_engine::schemaless::json_text_operations();
        let start = Instant::now();
        compact_with_options(&tables, &output, options)?;
        let compact_ms = elapsed(start);
        assert_eq!(lsm_engine::schemaless::json_text_operations(), text);
        drop(inputs);

        let (table, open_ms) = open(&output, &block_cache)?;
        let (verify_ms, sampled) = verify(source, &table, points.is_empty())?;
        if points.is_empty() {
            points = sampled;
            replay_sequences(source, &mut points)?;
        }
        assert_eq!(table.leaves().len(), PHYSICAL_ROWS.div_ceil(max_leaf_rows));
        footprint.serialize(Footprint::measure(
            "ASTRSC03",
            "fresh",
            max_leaf_rows,
            &table,
            compact_ms,
            open_ms,
            verify_ms,
        ))?;
        footprint.flush()?;
        measure_queries(&table, &block_cache, max_leaf_rows, &answers, &mut queries)?;
        measure_points(&table, &block_cache, max_leaf_rows, &points, &mut lookup)?;
        println!(
            "ASTRSC03 {max_leaf_rows}: compact {compact_ms:.3} ms, open {open_ms:.3} ms, verified {LIVE} documents in {verify_ms:.3} ms"
        );
    }
    Ok(())
}

fn open(path: &Path, cache: &Arc<BlockCache>) -> Result<(Table, f64)> {
    let start = Instant::now();
    let table = Table::open(path, Some(Arc::clone(cache)))?;
    let ms = elapsed(start);
    assert!(
        table
            .leaves()
            .iter()
            .all(|leaf| leaf.key_seq_bytes_read() == 0)
    );
    assert_eq!(cache.used_bytes(), 0);
    Ok((table, ms))
}

#[derive(Default, Serialize)]
struct Footprint {
    engine: &'static str,
    source: &'static str,
    max_leaf_rows: Option<usize>,
    leaf_count: Option<usize>,
    physical_rows: Option<usize>,
    live_rows: usize,
    meta_header_bytes: Option<usize>,
    key_seq_block_bytes: Option<usize>,
    total_page_zero_bytes: Option<usize>,
    column_data_bytes: Option<usize>,
    total_file_bytes: u64,
    resident_metadata_bytes_estimate: Option<usize>,
    compact_ms: Option<f64>,
    open_ms: Option<f64>,
    full_943687_verify_ms: Option<f64>,
}

impl Footprint {
    fn measure(
        engine: &'static str,
        source: &'static str,
        leaf_rows: usize,
        table: &Table,
        compact_ms: f64,
        open_ms: f64,
        verify_ms: f64,
    ) -> Self {
        let mut meta = 0;
        let mut key = 0;
        let mut zero = 0;
        let mut data = 0;
        for leaf in table.leaves() {
            meta += leaf.zero.meta_header_bytes();
            key += leaf.zero.key_seq_block_bytes();
            zero += leaf.zero.wire_size;
            data += leaf
                .zero
                .columns
                .iter()
                .map(|col| col.wire_size)
                .sum::<usize>()
                + leaf
                    .zero
                    .shared_buckets
                    .iter()
                    .map(|bucket| bucket.wire_size)
                    .sum::<usize>();
        }
        assert_eq!(meta + key, zero);
        assert_eq!(16 + (zero + data) as u64, table.file_bytes());
        Self {
            engine,
            source,
            max_leaf_rows: Some(leaf_rows),
            leaf_count: Some(table.leaves().len()),
            physical_rows: Some(PHYSICAL_ROWS),
            live_rows: LIVE,
            meta_header_bytes: (key != 0).then_some(meta),
            key_seq_block_bytes: (key != 0).then_some(key),
            total_page_zero_bytes: Some(zero),
            column_data_bytes: Some(data),
            total_file_bytes: table.file_bytes(),
            resident_metadata_bytes_estimate: Some(table.metadata_bytes_estimate()),
            compact_ms: Some(compact_ms),
            open_ms: Some(open_ms),
            full_943687_verify_ms: Some(verify_ms),
        }
    }
}

struct Point {
    live: String,
    missing: String,
    expected: JsonValue,
    position: usize,
    seq: u64,
}

fn verify(source: &Path, table: &Table, sample: bool) -> Result<(f64, Vec<Point>)> {
    let start = Instant::now();
    let mut points = Vec::new();
    let mut model = rows(source, "live-model.csv")?;
    let mut live = 0;
    let mut physical = 0usize;
    for leaf in table.leaves() {
        let metadata = leaf.rows()?;
        // Assemble every physical row, including tombstones, in key order.
        let ordinals: Vec<_> = (0..metadata.len()).collect();
        for (ordinal, (meta, actual)) in metadata.iter().zip(leaf.assemble(&ordinals)?).enumerate()
        {
            physical += 1;
            let Some(actual) = actual else {
                assert!(!meta.live);
                continue;
            };
            let row = model.next().transpose()?.ok_or("extra live row")?;
            let expected = JsonValue::parse(&row.raw_json)?;
            assert!(
                meta.live && row.pk.as_bytes() == meta.key && actual.semantic_eq(&expected),
                "replay mismatch at live row {live}: {}",
                row.pk
            );
            if sample
                && points.len() < POINTS
                && live >= (points.len() * LIVE + LIVE / 2) / POINTS
                && row.kind == "commit"
                && row.pk.starts_with("did:")
                && LEAF_SIZES
                    .iter()
                    .all(|&size| !physical.is_multiple_of(size))
            {
                // Workload keys omit the at:// prefix. Appending a valid rkey
                // suffix gives a missing AT-URI that is still inside all leaves.
                let missing = format!("{}-stage67-missing", row.pk);
                if metadata
                    .get(ordinal + 1)
                    .is_some_and(|next| missing.as_bytes() < next.key.as_slice())
                {
                    points.push(Point {
                        live: row.pk,
                        missing,
                        expected,
                        position: physical - 1,
                        seq: 0,
                    });
                }
            }
            live += 1;
        }
    }
    assert_eq!((live, physical), (LIVE, PHYSICAL_ROWS));
    assert!(model.next().is_none());
    assert_eq!(points.len(), if sample { POINTS } else { 0 });
    Ok((elapsed(start), points))
}

fn replay_sequences(source: &Path, points: &mut [Point]) -> Result<()> {
    let mut expected: HashMap<_, _> = points
        .iter()
        .flat_map(|point| [(point.live.as_str(), None), (point.missing.as_str(), None)])
        .collect();
    assert_eq!(expected.len(), POINTS * 2);
    let mut seq = 0;
    for name in ["native.csv", "churn.csv"] {
        for row in rows(source, name)? {
            seq += 1;
            let row = row?;
            if let Some(version) = expected.get_mut(row.pk.as_str()) {
                *version = Some((seq, row.operation));
            }
        }
    }
    assert_eq!(seq, (NATIVE + crate::EDITS + DELETES) as u64);
    let sequences = points
        .iter()
        .map(|point| {
            assert!(
                expected[point.missing.as_str()].is_none(),
                "missing sample exists in replay"
            );
            let (seq, operation) = expected[point.live.as_str()]
                .as_ref()
                .expect("live sample absent from replay");
            assert_ne!(operation, "delete");
            *seq
        })
        .collect::<Vec<_>>();
    for (point, seq) in points.iter_mut().zip(sequences) {
        point.seq = seq;
    }
    Ok(())
}

#[derive(Deserialize)]
struct RecordedQuery {
    engine: String,
    query: String,
    sample: String,
    cache: String,
    wall_ms: f64,
    engine_page_bytes_read: Option<u64>,
    units_pruned: Option<u64>,
    empty_selection_leaves: Option<u64>,
    exact_result_json: String,
}

#[derive(Serialize)]
struct QuerySample<'a> {
    engine: &'a str,
    source: &'a str,
    max_leaf_rows: Option<usize>,
    query: &'a str,
    pair: usize,
    cache: &'a str,
    wall_ms: f64,
    engine_page_bytes_read: Option<u64>,
    key_seq_bytes_read: Option<u64>,
    zone_map_leaves_pruned: Option<u64>,
    empty_selection_leaves: Option<u64>,
    result_total: u64,
    exact_result_json: &'a str,
}

fn result_total(answer: &query::Answer) -> u64 {
    answer
        .iter()
        .map(|row| row.last().unwrap().as_u64().unwrap())
        .sum()
}

fn recorded_queries(out: &mut csv::Writer<File>) -> Result<[query::Answer; 7]> {
    let mut answers: [Option<query::Answer>; 7] = Default::default();
    let mut count = 0;
    for row in csv::Reader::from_reader(BASELINE_QUERIES.as_bytes()).deserialize::<RecordedQuery>()
    {
        let row = row?;
        if !matches!(row.engine.as_str(), ASTRSC02 | DUCKDB) || row.sample == "median" {
            continue;
        }
        let query: usize = row.query[2..].parse()?;
        let answer: query::Answer = serde_json::from_str(&row.exact_result_json)?;
        let total = result_total(&answer);
        assert_eq!(answers[query - 1].get_or_insert(answer.clone()), &answer);
        let amax = row.engine == ASTRSC02;
        out.serialize(QuerySample {
            engine: &row.engine,
            source: if amax {
                "recorded_stage6.6"
            } else {
                "recorded_stage6"
            },
            max_leaf_rows: amax.then_some(LEAF_SIZES[0]),
            query: &row.query,
            pair: row.sample.parse()?,
            cache: &row.cache,
            wall_ms: row.wall_ms,
            engine_page_bytes_read: row.engine_page_bytes_read,
            key_seq_bytes_read: None,
            zone_map_leaves_pruned: amax.then_some(row.units_pruned).flatten(),
            empty_selection_leaves: row.empty_selection_leaves,
            result_total: total,
            exact_result_json: &row.exact_result_json,
        })?;
        count += 1;
    }
    assert_eq!(count, 84);
    assert_eq!(result_total(answers[0].as_ref().unwrap()), LIVE as u64);
    Ok(answers.map(Option::unwrap))
}

fn measure_queries(
    table: &Table,
    blocks: &BlockCache,
    size: usize,
    answers: &[query::Answer; 7],
    out: &mut csv::Writer<File>,
) -> Result<()> {
    for (q, path) in query::paths().iter().enumerate() {
        let id = format!("SQ{}", q + 1);
        for pair in 1..=3 {
            table.clear_cache();
            for state in ["cold", "warm"] {
                for leaf in table.leaves() {
                    leaf.reset_read_stats();
                }
                blocks.take_tuner_read_window();
                let start = Instant::now();
                let (answer, skipped) = query::amax(table, q, path)?;
                let ms = elapsed(start);
                let bytes = blocks.take_tuner_read_window().query.disk_bytes;
                let key_bytes = table
                    .leaves()
                    .iter()
                    .map(|leaf| leaf.key_seq_bytes_read())
                    .sum();
                assert_eq!(key_bytes, 0, "key block read during {id}");
                assert_eq!(
                    answer, answers[q],
                    "{id} parity at {size} {state} sample {pair}"
                );
                out.serialize(QuerySample {
                    engine: "ASTRSC03",
                    source: "fresh",
                    max_leaf_rows: Some(size),
                    query: &id,
                    pair,
                    cache: state,
                    wall_ms: ms,
                    engine_page_bytes_read: Some(bytes),
                    key_seq_bytes_read: Some(key_bytes),
                    zone_map_leaves_pruned: Some(skipped.zone_map),
                    empty_selection_leaves: Some(skipped.empty_selection),
                    result_total: result_total(&answer),
                    exact_result_json: &serde_json::to_string(&answer)?,
                })?;
            }
        }
    }
    out.flush()?;
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct Observation {
    ns: u64,
    bytes: u64,
}

#[derive(Serialize)]
struct LookupSummary {
    max_leaf_rows: usize,
    operation: &'static str,
    cache: &'static str,
    population: &'static str,
    operations: usize,
    median_us: f64,
    p99_us: f64,
    engine_page_bytes_read: u64,
    bytes_per_op: f64,
    verified_documents: Option<usize>,
}

fn summary(
    size: usize,
    operation: &'static str,
    cache: &'static str,
    population: &'static str,
    observations: impl Iterator<Item = Observation>,
) -> LookupSummary {
    let mut times = Vec::new();
    let mut bytes = 0;
    for observation in observations {
        times.push(observation.ns);
        bytes += observation.bytes;
    }
    times.sort_unstable();
    let n = times.len();
    let median = (times[(n - 1) / 2] as f64 + times[n / 2] as f64) / 2.0;
    LookupSummary {
        max_leaf_rows: size,
        operation,
        cache,
        population,
        operations: n,
        median_us: median / 1000.0,
        p99_us: times[(99 * n).div_ceil(100) - 1] as f64 / 1000.0,
        engine_page_bytes_read: bytes,
        bytes_per_op: bytes as f64 / n as f64,
        verified_documents: (operation == "get_document").then_some(if population == "miss" {
            0
        } else {
            POINTS
        }),
    }
}

fn timed<T>(
    blocks: &BlockCache,
    operation: impl FnOnce() -> lsm_engine::Result<T>,
) -> Result<(T, Observation)> {
    blocks.take_tuner_read_window();
    let start = Instant::now();
    let result = operation()?;
    let ns = start.elapsed().as_nanos() as u64;
    let bytes = blocks.take_tuner_read_window().query.disk_bytes;
    Ok((result, Observation { ns, bytes }))
}

fn measure_points(
    table: &Table,
    blocks: &BlockCache,
    size: usize,
    points: &[Point],
    out: &mut csv::Writer<File>,
) -> Result<()> {
    let mut key_samples = [Vec::new(), Vec::new()];
    let mut doc_samples = [Vec::new(), Vec::new()];
    for point in points {
        let leaf_index = point.position / size;
        let ordinal = point.position % size;
        let leaf = &table.leaves()[leaf_index];
        assert!(
            leaf.zero.min_key() <= point.live.as_bytes()
                && point.missing.as_bytes() < leaf.zero.max_key()
        );
        for (key, expected) in [
            (point.live.as_bytes(), Some(&point.expected)),
            (point.missing.as_bytes(), None),
        ] {
            table.clear_cache();
            for samples in &mut key_samples {
                let (hit, observation) = timed(blocks, || table.lookup_key(key))?;
                assert_eq!(
                    hit,
                    expected.map(|_| (
                        leaf_index,
                        LookupHit {
                            ordinal,
                            seq: point.seq,
                            live: true
                        }
                    ))
                );
                samples.push(observation);
            }
            table.clear_cache();
            for samples in &mut doc_samples {
                let (actual, observation) = timed(blocks, || table.get_document(key))?;
                assert!(
                    match (actual, expected) {
                        (Some(actual), Some(expected)) => actual.semantic_eq(expected),
                        (None, None) => true,
                        _ => false,
                    },
                    "point reassembly mismatch at {}",
                    String::from_utf8_lossy(key)
                );
                samples.push(observation);
            }
        }
    }
    for (op, samples) in [("lookup_key", key_samples), ("get_document", doc_samples)] {
        for (state, samples) in ["cold", "warm"].into_iter().zip(samples) {
            if op == "lookup_key" {
                assert!(
                    samples
                        .iter()
                        .all(|sample| (sample.bytes == 0) == (state == "warm"))
                );
            }
            out.serialize(summary(size, op, state, "mixed", samples.iter().copied()))?;
            out.serialize(summary(
                size,
                op,
                state,
                "hit",
                samples.iter().step_by(2).copied(),
            ))?;
            out.serialize(summary(
                size,
                op,
                state,
                "miss",
                samples.iter().skip(1).step_by(2).copied(),
            ))?;
        }
    }
    out.flush()?;
    Ok(())
}
