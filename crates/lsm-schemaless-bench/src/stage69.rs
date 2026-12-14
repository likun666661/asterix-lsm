use std::fs::{self, File};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    ComponentStack, Document, JsonValue, LevelEncoding, MemComponent, PackingOptions,
    ReconcileMode, ReconcileStats, Table, TableOptions, TableWriter, compact_with_options,
};
use serde::Serialize;

use crate::{
    DELETES, EDITS, LIVE, NATIVE, Result, cache, elapsed, flush_run, query, rows, stage68,
};

const LEAF_ROWS: usize = 4096;
const OPTIONS: TableOptions = TableOptions {
    value_encoding: lsm_engine::schemaless::ValueEncoding::Legacy,
    max_leaf_rows: LEAF_ROWS,
    max_dynamic_paths: lsm_engine::schemaless::DEFAULT_MAX_DYNAMIC_PATHS,
    path_policy: lsm_engine::schemaless::PathPolicy::FrequencyRanked,
    level_encoding: LevelEncoding::ArrayDelimiter,
    packing: PackingOptions {
        physical_page_size: 0,
        empty_page_tolerance: 0.0,
    },
    write_cache: None,
    scratch_threshold_bytes: 4096,
    legacy_array_delimiter: true,
    inverted_paths: Vec::new(),
    inverted_layout: lsm_engine::inverted::DictLayout::BlockFst,
    inverted_policy: lsm_engine::inverted::PostingPolicy::Hybrid3Tier,
    inverted_roaring_threshold: 2048,
    leaf_filters: Vec::new(),
};
const SWEEP_ROWS: usize = 50_000;
const SWEEP_LEAVES: usize = SWEEP_ROWS.div_ceil(LEAF_ROWS);

pub fn run(source: &Path, work: &Path) -> Result<()> {
    bluesky(source, work)?;
    sweep(source, work)
}

fn open(path: &Path, cache: &Arc<BlockCache>) -> Result<Table> {
    let mut magic = [0; 8];
    File::open(path)?.read_exact(&mut magic)?;
    assert_eq!(&magic, b"ASTRSC04");
    Ok(Table::open(path, Some(Arc::clone(cache)))?)
}

fn write(path: &Path, docs: &[Document]) -> Result<()> {
    let mut writer = TableWriter::create_with_options(path, OPTIONS)?;
    writer.append(docs)?;
    writer.finish()?;
    Ok(())
}

fn bluesky(source: &Path, work: &Path) -> Result<()> {
    let start = Instant::now();
    let root = work.join("native");
    fs::create_dir(&root)?;
    let cache = cache();
    let mut chunk = Vec::new();
    let mut tables = Vec::new();
    let mut seq = 0;
    for row in rows(source, "native.csv")? {
        let row = row?;
        seq += 1;
        let value = JsonValue::parse(&row.raw_json)?;
        chunk.push(Document {
            key: row.pk.into_bytes(),
            seq,
            value: (row.operation != "delete").then_some(value),
        });
        if chunk.len() == 65_536 || seq == NATIVE as u64 {
            flush_run(&root, &mut chunk, seq, OPTIONS)?;
            tables.push(open(&root.join(format!("{seq:010}.amax")), &cache)?);
        }
    }
    assert_eq!((seq, tables.len(), chunk.len()), (NATIVE as u64, 16, 0));
    let mut churn = Vec::new();
    for row in rows(source, "churn.csv")? {
        let row = row?;
        seq += 1;
        let value = JsonValue::parse(&row.raw_json)?;
        churn.push(Document {
            key: row.pk.into_bytes(),
            seq,
            value: (row.operation != "delete").then_some(value),
        });
    }
    assert_eq!(churn.len(), EDITS + DELETES);
    assert_eq!(
        churn.iter().filter(|doc| doc.value.is_none()).count(),
        DELETES
    );
    churn.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    assert!(churn.windows(2).all(|pair| pair[0].key < pair[1].key));
    let churn_path = work.join("historical.amax");
    write(&churn_path, &churn)?;
    let mem = MemComponent::new(churn);
    let inputs: Vec<_> = tables.iter().collect();
    let historical = open(&churn_path, &cache)?;
    let mut compact_inputs = inputs.clone();
    compact_inputs.push(&historical);
    let compact_path = work.join("compacted.amax");
    compact_with_options(&compact_inputs, &compact_path, OPTIONS)?;
    let compacted = open(&compact_path, &cache)?;
    let build_ms = elapsed(start);
    let start = Instant::now();
    stage68::verify_bluesky(source, &compacted)?;
    let expected = stage68::bluesky_answers()?;
    println!(
        "A: {} native leaves, {} native physical rows, {} compacted leaves, {LIVE} verified live docs, build {build_ms:.3} ms, validation {:.3} ms",
        tables
            .iter()
            .map(|table| table.leaves().len())
            .sum::<usize>(),
        tables
            .iter()
            .flat_map(|table| table.leaves())
            .map(|leaf| leaf.zero.row_count)
            .sum::<usize>(),
        compacted.leaves().len(),
        elapsed(start),
    );

    let mut out = csv::Writer::from_path(work.join("stage6.9-reconcile-bluesky.csv"))?;
    let trials = [
        Trial::stack(
            "EagerCursor",
            ReconcileMode::EagerCursor,
            Some(&mem),
            &inputs,
        ),
        Trial::stack(
            "LazyBatched",
            ReconcileMode::LazyBatched,
            Some(&mem),
            &inputs,
        ),
        Trial {
            label: "CompactedSingleRun",
            tables: &[&compacted],
            mem: None,
            mode: None,
        },
    ];
    let scenario = Scenario {
        name: "bluesky_1m",
        upper: "memory",
        target_percent: None,
        base_leaves_shadowed: None,
        override_rows: mem.len(),
        override_tombstones: DELETES,
        live_rows: LIVE,
    };
    for (q, path) in query::paths().iter().enumerate() {
        measure(&mut out, &cache, &trials, &scenario, q, path, &expected[q])?;
    }
    out.flush()?;
    Ok(())
}

fn sweep(source: &Path, work: &Path) -> Result<()> {
    let cache = cache();
    let docs: Vec<_> = rows(source, "live-model.csv")?
        .take(SWEEP_ROWS)
        .enumerate()
        .map(|(i, row)| -> Result<Document> {
            let row = row?;
            Ok(Document {
                key: row.pk.into_bytes(),
                seq: (i + 1) as u64,
                value: Some(JsonValue::parse(&row.raw_json)?),
            })
        })
        .collect::<Result<_>>()?;
    assert_eq!(docs.len(), SWEEP_ROWS);
    let base_path = work.join("sweep-base.amax");
    write(&base_path, &docs)?;
    let base = open(&base_path, &cache)?;
    assert_eq!(base.leaves().len(), SWEEP_LEAVES);
    let mut out = csv::Writer::from_path(work.join("stage6.9-shadowing-sweep.csv"))?;
    let paths = query::paths();
    for (name, percent, leaves) in [
        ("contiguous", 0, Some(0)),
        ("contiguous", 25, Some(3)),
        ("contiguous", 50, Some(7)),
        ("contiguous", 75, Some(10)),
        ("contiguous", 100, Some(13)),
        ("scattered", 50, None),
    ] {
        let overrides: Vec<_> = docs
            .iter()
            .enumerate()
            .filter(|(i, _)| match leaves {
                Some(n) => *i < n * OPTIONS.max_leaf_rows,
                None => i % 2 == 0,
            })
            .map(|(i, doc)| Document {
                key: doc.key.clone(),
                seq: (SWEEP_ROWS + i + 1) as u64,
                value: (leaves.is_none() || i % 4 != 0).then(|| {
                    let mut updated = doc.value.clone().unwrap();
                    let JsonValue::Object(fields) = &mut updated else {
                        panic!("expected a Bluesky JSON object");
                    };
                    let (_, time) = fields
                        .iter_mut()
                        .find(|(name, _)| name == "time_us")
                        .unwrap();
                    *time = JsonValue::Int64(query::THRESHOLD + i as i64);
                    updated
                }),
            })
            .collect();
        let tombstones = overrides.iter().filter(|doc| doc.value.is_none()).count();
        let stem = format!("sweep-{name}-{percent}");
        let upper_path = work.join(format!("{stem}-upper.amax"));
        write(&upper_path, &overrides)?;
        let upper = open(&upper_path, &cache)?;
        let disk_runs = [&base, &upper];
        let model_path = work.join(format!("{stem}-compacted.amax"));
        compact_with_options(&disk_runs, &model_path, OPTIONS)?;
        let model = open(&model_path, &cache)?;
        let live_rows = SWEEP_ROWS - tombstones;
        assert_eq!(
            model
                .leaves()
                .iter()
                .map(|leaf| leaf.zero.live_rows)
                .sum::<usize>(),
            live_rows
        );
        let mem = MemComponent::new(overrides);
        let override_rows = mem.len();
        let base_only = [&base];
        let excluded = leaves.unwrap_or(0);
        println!(
            "B: {name} {percent}%: {} overrides, {tombstones} tombstones, {excluded} fully shadowed base leaves",
            mem.len()
        );
        for q in [0, 2, 5] {
            let path = &paths[q];
            let (expected, _) = query::amax(&model, q, path)?;
            for (upper, mem, tables) in [
                ("memory", Some(&mem), base_only.as_slice()),
                ("disk", None, disk_runs.as_slice()),
            ] {
                let scenario = Scenario {
                    name,
                    upper,
                    target_percent: Some(percent),
                    base_leaves_shadowed: Some(excluded),
                    override_rows,
                    override_tombstones: tombstones,
                    live_rows,
                };
                let trials = [
                    Trial::stack("EagerCursor", ReconcileMode::EagerCursor, mem, tables),
                    Trial::stack("LazyBatched", ReconcileMode::LazyBatched, mem, tables),
                ];
                measure(&mut out, &cache, &trials, &scenario, q, path, &expected)?;
            }
        }
    }
    out.flush()?;
    Ok(())
}

struct Trial<'a> {
    label: &'static str,
    tables: &'a [&'a Table],
    mem: Option<&'a MemComponent>,
    mode: Option<ReconcileMode>,
}

impl<'a> Trial<'a> {
    fn stack(
        label: &'static str,
        mode: ReconcileMode,
        mem: Option<&'a MemComponent>,
        tables: &'a [&'a Table],
    ) -> Self {
        Self {
            label,
            tables,
            mem,
            mode: Some(mode),
        }
    }

    fn query(
        &self,
        q: usize,
        path: &[lsm_engine::schemaless::PathStep],
    ) -> Result<(query::Answer, Option<ReconcileStats>)> {
        if let Some(mode) = self.mode {
            let stack = ComponentStack::new(self.mem, self.tables);
            let (answer, stats) = query::stack(&stack, q, path, mode)?;
            Ok((answer, Some(stats)))
        } else {
            Ok((query::amax(self.tables[0], q, path)?.0, None))
        }
    }
}

struct Scenario {
    name: &'static str,
    upper: &'static str,
    target_percent: Option<usize>,
    base_leaves_shadowed: Option<usize>,
    override_rows: usize,
    override_tombstones: usize,
    live_rows: usize,
}

#[derive(Serialize)]
struct Sample<'a> {
    scenario: &'a str,
    upper: &'a str,
    target_shadow_percent: Option<usize>,
    base_leaves_shadowed: Option<usize>,
    override_rows: usize,
    override_tombstones: usize,
    live_rows: usize,
    engine: &'a str,
    query: usize,
    pair: usize,
    order_in_pair: usize,
    cache: &'a str,
    wall_ms: String,
    engine_page_bytes_read: u64,
    column_bytes_read: u64,
    key_seq_bytes_read: u64,
    total_disk_leaves: usize,
    fully_shadowed_leaves: Option<usize>,
    disjoint_fast_leaves: Option<usize>,
    surviving_disk_rows: Option<usize>,
    skipped_disk_rows: Option<usize>,
    surviving_mem_rows: Option<usize>,
    exact_parity: bool,
    exact_result_json: &'a str,
}

fn measure(
    out: &mut csv::Writer<File>,
    cache: &BlockCache,
    trials: &[Trial<'_>],
    scenario: &Scenario,
    q: usize,
    path: &[lsm_engine::schemaless::PathStep],
    expected: &query::Answer,
) -> Result<()> {
    let exact = serde_json::to_string(expected)?;
    for pair in 0..3 {
        for order in 0..trials.len() {
            let trial = &trials[(pair + order) % trials.len()];
            for table in trial.tables {
                table.clear_cache();
            }
            for state in ["cold", "warm"] {
                let leaves = || trial.tables.iter().flat_map(|t| t.leaves());
                for leaf in leaves() {
                    leaf.reset_read_stats();
                }
                cache.take_tuner_read_window();
                let start = Instant::now();
                let (answer, stats) = trial.query(q, path)?;
                let ms = elapsed(start);
                let bytes = cache.take_tuner_read_window().query.disk_bytes;
                let mut key_bytes = 0;
                let mut col_bytes = 0;
                for leaf in leaves() {
                    key_bytes += leaf.key_seq_bytes_read();
                    col_bytes += (0..leaf.zero.columns.len())
                        .map(|id| leaf.column_bytes_read(id))
                        .sum::<u64>();
                    col_bytes += (0..leaf.zero.shared_bucket_count())
                        .map(|id| leaf.shared_bucket_bytes_read(id))
                        .sum::<u64>();
                }
                let id = format!("SQ{}", q + 1);
                assert_eq!(
                    &answer, expected,
                    "{} {} {id} {state}",
                    scenario.name, trial.label
                );
                assert_eq!(bytes, key_bytes + col_bytes);
                if state == "warm" {
                    assert_eq!(bytes, 0);
                }
                if let Some(stats) = stats {
                    assert_eq!(stats.total_disk_leaves, leaves().count());
                    assert_eq!(
                        stats.surviving_disk_rows + stats.surviving_mem_rows,
                        scenario.live_rows
                    );
                    if trial.mode == Some(ReconcileMode::LazyBatched)
                        && let Some(shadowed) = scenario.base_leaves_shadowed
                    {
                        assert_eq!(stats.fully_shadowed_leaves, shadowed);
                        for leaf in &trial.tables[0].leaves()[..shadowed] {
                            assert!(
                                (0..leaf.zero.columns.len())
                                    .all(|id| leaf.column_bytes_read(id) == 0)
                            );
                            assert!(
                                (0..leaf.zero.shared_bucket_count())
                                    .all(|id| leaf.shared_bucket_bytes_read(id) == 0)
                            );
                        }
                    }
                }
                out.serialize(Sample {
                    scenario: scenario.name,
                    upper: scenario.upper,
                    target_shadow_percent: scenario.target_percent,
                    base_leaves_shadowed: scenario.base_leaves_shadowed,
                    override_rows: scenario.override_rows,
                    override_tombstones: scenario.override_tombstones,
                    live_rows: scenario.live_rows,
                    engine: trial.label,
                    query: q + 1,
                    pair: pair + 1,
                    order_in_pair: order + 1,
                    cache: state,
                    wall_ms: format!("{ms:.6}"),
                    engine_page_bytes_read: bytes,
                    column_bytes_read: col_bytes,
                    key_seq_bytes_read: key_bytes,
                    total_disk_leaves: leaves().count(),
                    fully_shadowed_leaves: stats.map(|s| s.fully_shadowed_leaves),
                    disjoint_fast_leaves: stats.map(|s| s.disjoint_fast_leaves),
                    surviving_disk_rows: stats.map(|s| s.surviving_disk_rows),
                    skipped_disk_rows: stats.map(|s| s.skipped_disk_rows),
                    surviving_mem_rows: stats.map(|s| s.surviving_mem_rows),
                    exact_parity: true,
                    exact_result_json: &exact,
                })?;
            }
        }
    }
    Ok(())
}
