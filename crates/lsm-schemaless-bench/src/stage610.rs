use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    Document, JsonValue, LevelEncoding, PackingOptions, PathStep, Table, TableOptions, TableWriter,
    VariantTag, compact_with_options,
};
use serde::Serialize;

use crate::{DELETES, LIVE, Result, cache, elapsed, flush_with_levels, query, rows, stage68};

const SMALL_LEAF: usize = 4096;
const LARGE_LEAF: usize = 15000;
const POINTS: usize = 1000;
const SAMPLES: usize = 3;
const PHYSICAL_ROWS: usize = 989_399;
const CONTROL: PackingOptions = PackingOptions {
    physical_page_size: 0,
    empty_page_tolerance: 0.0,
};

pub fn run(source: &Path, work: &Path) -> Result<()> {
    let input = work.join("reference.amax");
    build_reference(source, work, &input)?;
    let reference = Table::open(&input, Some(cache()))?;
    let selections = sparse_columns(&reference);
    let expected_values = [5, 10, 15]
        .map(|n| project(&reference, &selections[..n]))
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    let keys = point_keys(source)?;
    let answers = stage68::bluesky_answers()?;

    let mut tolerance = csv::Writer::from_path(work.join("stage6.10-megapage-tolerance.csv"))?;
    let mut iops = csv::Writer::from_path(work.join("stage6.10-multicol-iops.csv"))?;
    let mut sq_baselines = BTreeMap::new();

    for max_rows in [SMALL_LEAF, LARGE_LEAF] {
        let start = Instant::now();
        let mut layouts = vec![CONTROL];
        for physical_page_size in [16384, 32768] {
            for empty_page_tolerance in [0.0, 0.10, 0.25, 0.50, 1.0] {
                if max_rows == SMALL_LEAF
                    || (physical_page_size == 16384 && empty_page_tolerance == 0.25)
                {
                    layouts.push(PackingOptions {
                        physical_page_size,
                        empty_page_tolerance,
                    });
                }
            }
        }
        for packing in layouts {
            let page_size = packing.physical_page_size;
            let tol = packing.empty_page_tolerance;
            let layout = if page_size == 0 { "unpacked" } else { "packed" };
            let path = work.join(format!("layout-{max_rows}-{page_size}-{tol:.2}.amax"));
            reference.clear_cache();
            let start = Instant::now();
            compact_with_options(
                &[&reference],
                &path,
                TableOptions {
                    max_leaf_rows: max_rows,
                    packing,
                    ..TableOptions::default()
                },
            )?;
            let build_ms = elapsed(start);
            let block_cache = cache();
            let table = Table::open(&path, Some(Arc::clone(&block_cache)))?;
            let cold = Table::open(&path, None)?;
            assert_eq!(table.leaves().len(), PHYSICAL_ROWS.div_ceil(max_rows));
            assert_eq!(table.physical_page_size(), page_size);
            let verify_start = Instant::now();
            stage68::verify_bluesky(source, &table)?;
            let verify_ms = elapsed(verify_start);
            let fields = Layout {
                layout,
                max_rows,
                page_size,
                tolerance: tol,
                ..Layout::default()
            };
            for grid in [16384, 32768] {
                if page_size == 0 || grid == page_size {
                    let pages: usize = table
                        .leaves()
                        .iter()
                        .map(|leaf| {
                            (0..leaf.zero.columns.len())
                                .map(|id| leaf.column_pages_at(id, grid))
                                .sum::<usize>()
                        })
                        .sum();
                    let splits = table
                        .leaves()
                        .iter()
                        .map(|leaf| leaf.cross_page_split_columns_at(grid))
                        .sum();
                    tolerance.serialize(Layout {
                        workload: "layout",
                        grid,
                        wall_ms: build_ms,
                        verification_ms: Some(verify_ms),
                        rows: LIVE,
                        file_bytes: Some(table.file_bytes()),
                        file_mb: Some(table.file_bytes() as f64 / 1e6),
                        padding_bytes: Some(table.padding_bytes()),
                        padding_mb: Some(table.padding_bytes() as f64 / 1e6),
                        padding_pct: Some(
                            table.padding_bytes() as f64 / table.file_bytes() as f64 * 100.0,
                        ),
                        column_pages: Some(pages),
                        cross_page_splits: Some(splits),
                        ..fields
                    })?;
                }
            }
            for (q, path) in query::paths().iter().enumerate() {
                let id = format!("SQ{}", q + 1);
                for sample in 1..=SAMPLES {
                    table.clear_cache();
                    for temperature in ["cold", "warm"] {
                        let (answer, io) = measure(&table, || Ok(query::amax(&table, q, path)?.0))?;
                        assert_eq!(answer, answers[q], "{id} at {page_size}/{tol}");
                        let signature = (io.preads, io.bytes);
                        let baseline = sq_baselines
                            .entry((max_rows, q, temperature))
                            .or_insert(signature);
                        assert_eq!(
                            signature, *baseline,
                            "{id} {temperature} changed its read footprint"
                        );
                        tolerance.serialize(Layout {
                            workload: &id,
                            temperature,
                            sample,
                            rows: LIVE,
                            wall_ms: io.ms,
                            preads: Some(io.preads),
                            bytes_read: Some(io.bytes),
                            ..fields
                        })?;
                    }
                }
            }
            for sample in 1..=SAMPLES {
                let (found, io) = measure(&cold, || {
                    let mut found = 0;
                    for key in &keys {
                        found += usize::from(black_box(cold.get_document(key)?).is_some());
                    }
                    Ok(found)
                })?;
                assert_eq!(found, POINTS);
                tolerance.serialize(Layout {
                    workload: "get_document_1000",
                    temperature: "cold",
                    sample,
                    rows: found,
                    wall_ms: io.ms,
                    preads: Some(io.preads),
                    bytes_read: Some(io.bytes),
                    ..fields
                })?;
                let (values, io) = measure(&cold, || project(&cold, &selections[..10]))?;
                assert_eq!(values, expected_values[1]);
                tolerance.serialize(Layout {
                    workload: "project_10",
                    temperature: "cold",
                    sample,
                    rows: LIVE,
                    wall_ms: io.ms,
                    preads: Some(io.preads),
                    bytes_read: Some(io.bytes),
                    ..fields
                })?;
            }
            tolerance.flush()?;
            if page_size == 0 || (page_size == 16384 && tol == 0.25) {
                measure_iops(
                    &cold,
                    layout,
                    max_rows,
                    &selections,
                    &expected_values,
                    &mut iops,
                )?;
            }
            println!(
                "Stage 6.10 {max_rows} rows/leaf, page {page_size}, tolerance {tol:.2}: {} bytes, verified {LIVE}",
                table.file_bytes()
            );
            if max_rows != SMALL_LEAF || page_size != 16384 || tol != 0.25 {
                fs::remove_file(path)?;
            }
        }
        println!("Stage 6.10 {max_rows}-row sweep: {:.1} ms", elapsed(start));
    }
    drop(reference);
    // Keep the timed compaction's input out of the decoded cache so the
    // experiment has exactly one measured read budget and one write budget.
    let reference = Table::open(input, None)?;
    measure_confiscation(source, work, &reference)
}

fn build_reference(source: &Path, work: &Path, output: &Path) -> Result<()> {
    flush_with_levels(source, work, LevelEncoding::RepCoords)?;
    let paths = fs::read_dir(work.join("runs"))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<BTreeSet<_>>>()?;
    let cache = cache();
    let runs = paths
        .iter()
        .map(|path| Table::open(path, Some(Arc::clone(&cache))))
        .collect::<lsm_engine::Result<Vec<_>>>()?;
    let deletes: HashSet<_> = rows(source, "churn.csv")?
        .filter_map(|row| match row {
            Ok(row) if row.operation == "delete" => Some(Ok(row.pk.into_bytes())),
            Ok(_) => None,
            Err(err) => Some(Err(err)),
        })
        .collect::<csv::Result<_>>()?;
    assert_eq!(deletes.len(), DELETES);
    let mut marked = 0;
    for table in &runs {
        for leaf in table.leaves() {
            for (row, meta) in leaf.rows()?.iter().enumerate() {
                if meta.live && deletes.contains(&meta.key) {
                    marked += usize::from(
                        table
                            .bitmap()
                            .mark_deleted(leaf.zero.first_pos as usize + row)?,
                    );
                }
            }
        }
    }
    assert!(marked >= DELETES);
    let inputs: Vec<_> = runs.iter().collect();
    compact_with_options(
        &inputs,
        output,
        TableOptions {
            packing: CONTROL,
            ..TableOptions::default()
        },
    )?;
    println!("Stage 6.10 reference: {marked} bitmap invalidations");
    Ok(())
}

fn point_keys(source: &Path) -> Result<Vec<Vec<u8>>> {
    let mut keys = Vec::with_capacity(POINTS);
    for (i, row) in rows(source, "live-model.csv")?.enumerate() {
        let row = row?;
        if keys.len() < POINTS && i == keys.len() * LIVE / POINTS {
            keys.push(row.pk.into_bytes());
        }
    }
    assert_eq!(keys.len(), POINTS);
    Ok(keys)
}

pub(super) type Variant = (Vec<PathStep>, VariantTag);

pub(super) fn sparse_columns(table: &Table) -> Vec<Variant> {
    let mut counts = BTreeMap::new();
    for leaf in table.leaves() {
        for (desc, meta) in leaf.zero.schema.columns().iter().zip(&leaf.zero.columns) {
            if desc.kind == VariantTag::Str {
                *counts.entry((desc.path.clone(), desc.kind)).or_insert(0) += meta.present_count;
            }
        }
    }
    let mut sparse: Vec<_> = counts
        .into_iter()
        .filter(|(_, n)| (LIVE / 1000..=LIVE / 10).contains(n))
        .collect();
    sparse.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
    sparse.truncate(15);
    assert_eq!(sparse.len(), 15);
    for ((path, kind), n) in &sparse {
        println!("Projection candidate {path:?} {kind:?}: {n} values");
    }
    sparse.into_iter().map(|(variant, _)| variant).collect()
}

fn project(table: &Table, variants: &[Variant]) -> Result<usize> {
    let mut values = 0;
    for leaf in table.leaves() {
        let ids: Vec<_> = variants
            .iter()
            .filter_map(|(path, kind)| {
                leaf.zero
                    .schema
                    .variants(path)
                    .find_map(|(tag, id)| (tag == *kind).then_some(id))
            })
            .collect();
        for (_, column) in leaf.read_columns(&ids)? {
            for row in 0..leaf.zero.row_count {
                values += column.row(row).len();
            }
            black_box(column);
        }
    }
    Ok(values)
}

#[derive(Default, Serialize, Clone, Copy)]
struct Layout<'a> {
    layout: &'a str,
    max_rows: usize,
    page_size: usize,
    tolerance: f64,
    grid: usize,
    workload: &'a str,
    temperature: &'a str,
    sample: usize,
    rows: usize,
    wall_ms: f64,
    verification_ms: Option<f64>,
    file_bytes: Option<u64>,
    file_mb: Option<f64>,
    padding_bytes: Option<u64>,
    padding_mb: Option<f64>,
    padding_pct: Option<f64>,
    column_pages: Option<usize>,
    cross_page_splits: Option<usize>,
    preads: Option<u64>,
    bytes_read: Option<u64>,
}

struct Io {
    ms: f64,
    preads: u64,
    bytes: u64,
}

fn measure<T>(table: &Table, work: impl FnOnce() -> Result<T>) -> Result<(T, Io)> {
    table.reset_pread_count();
    let start = Instant::now();
    let value = work()?;
    let ms = elapsed(start);
    Ok((
        value,
        Io {
            ms,
            preads: table.pread_count(),
            bytes: table.pread_bytes(),
        },
    ))
}

#[derive(Serialize)]
struct Iops<'a> {
    layout: &'a str,
    max_rows: usize,
    workload: &'a str,
    sample: usize,
    live_docs: usize,
    values_or_docs: usize,
    wall_ms: f64,
    preads: u64,
    bytes_read: u64,
}

fn measure_iops(
    table: &Table,
    layout: &str,
    max_rows: usize,
    variants: &[Variant],
    expected_values: &[usize],
    out: &mut csv::Writer<fs::File>,
) -> Result<()> {
    for sample in 1..=SAMPLES {
        for (n, workload) in [(5, "project_5"), (15, "project_15"), (0, "assemble_all")] {
            let (count, io) = if n != 0 {
                measure(table, || project(table, &variants[..n]))?
            } else {
                measure(table, || {
                    let mut count = 0;
                    for leaf in table.leaves() {
                        let rows: Vec<_> = (0..leaf.zero.row_count).collect();
                        let assembled = leaf.assemble(&rows)?;
                        count += black_box(assembled)
                            .iter()
                            .filter(|doc| doc.is_some())
                            .count();
                    }
                    assert_eq!(count, LIVE);
                    Ok(count)
                })?
            };
            assert_eq!(
                count,
                match n {
                    5 => expected_values[0],
                    15 => expected_values[2],
                    _ => LIVE,
                }
            );
            out.serialize(Iops {
                layout,
                max_rows,
                workload,
                sample,
                live_docs: LIVE,
                values_or_docs: count,
                wall_ms: io.ms,
                preads: io.preads,
                bytes_read: io.bytes,
            })?;
        }
    }
    out.flush()?;
    Ok(())
}

#[derive(Serialize)]
struct Confiscation<'a> {
    total_budget_bytes: usize,
    policy: &'a str,
    operation: &'a str,
    read_capacity_bytes: usize,
    write_leases: u64,
    peak_staged_bytes: usize,
    peak_confiscated_read_bytes: usize,
    read_evictions_during_write: u64,
    confiscated_after_bytes: usize,
    staged_after_bytes: usize,
    used_before_bytes: usize,
    used_after_bytes: usize,
    flush_or_compact_ms: f64,
    end_to_end_ms: f64,
    working_set_leaves: usize,
    steady_pins: u64,
    steady_misses: u64,
    steady_hit_pct: f64,
    post_write_pins: u64,
    post_write_misses: u64,
    post_write_hit_pct: f64,
    output_file_bytes: u64,
}

fn measure_confiscation(source: &Path, work: &Path, reference: &Table) -> Result<()> {
    const WORKING_SET: usize = 16;
    let path = work.join("layout-4096-16384-0.25.amax");
    let mut out = csv::Writer::from_path(work.join("stage6.10-page-confiscation.csv"))?;
    let mut expected = None;
    for operation in ["flush", "compact"] {
        // A table's runtime ID affects its shard mapping. Reuse it across
        // all capacities and both policies, clearing the cached entries.
        let reads = Arc::new(BlockCache::new(0, 16));
        let table = Table::open(&path, Some(Arc::clone(&reads)))?;
        let working_set: Vec<_> = (0..WORKING_SET)
            .map(|i| &table.leaves()[i * table.leaves().len() / WORKING_SET])
            .collect();
        let mut queries = || -> Result<()> {
            let answers = query::paths()
                .iter()
                .take(6)
                .enumerate()
                .map(|(id, path)| Ok(query::amax_leaves(working_set.iter().copied(), id, path)?.0))
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(&answers, expected.get_or_insert_with(|| answers.clone()));
            Ok(())
        };
        let mut file_bytes = None;
        let mut staging_peak = None;
        for total in [4 << 20, 8 << 20, 16 << 20] {
            for shared in [false, true] {
                let policy = if shared { "shared" } else { "dedicated" };
                let read_budget = if shared { total } else { total / 2 };
                table.clear_cache();
                reads.resize(read_budget);
                let writes = if shared {
                    Arc::clone(&reads)
                } else {
                    Arc::new(BlockCache::new(total / 2, 16))
                };
                queries()?;
                reads.take_tuner_read_window();
                for _ in 0..SAMPLES {
                    queries()?;
                }
                let steady = reads.take_tuner_read_window().query;
                let used_before = reads.used_bytes();
                let evictions_before = reads.confiscation_evictions();
                let leases_before = writes.confiscation_count();
                let output = work.join(format!("budget-{total}-{operation}-{policy}.amax"));
                let options = TableOptions {
                    write_cache: Some(Arc::clone(&writes)),
                    ..TableOptions::default()
                };
                let start = Instant::now();
                let write_ms = if operation == "flush" {
                    flush_model(source, &output, options)?
                } else {
                    let start = Instant::now();
                    compact_with_options(&[reference], &output, options)?;
                    elapsed(start)
                };
                let full_ms = elapsed(start);
                let (used_after, confiscated_after, read_capacity) = reads.budget_usage();
                assert_eq!(confiscated_after, 0);
                assert_eq!(writes.confiscated_bytes(), 0);
                assert_eq!(read_capacity, read_budget);
                let peak = writes.peak_confiscated_bytes();
                assert!(peak > 0);
                // Every trial for this operation stages the same leaf sizes.
                assert_eq!(peak, *staging_peak.get_or_insert(peak));
                let evictions = reads.confiscation_evictions() - evictions_before;
                queries()?;
                let post = reads.take_tuner_read_window().query;
                let output_table = Table::open(&output, None)?;
                let bytes = output_table.file_bytes();
                assert_eq!(bytes, *file_bytes.get_or_insert(bytes));
                assert_eq!(
                    output_table
                        .leaves()
                        .iter()
                        .map(|leaf| leaf.zero.live_rows)
                        .sum::<usize>(),
                    LIVE
                );
                let hit = |pins, misses| (pins - misses) as f64 * 100.0 / pins as f64;
                out.serialize(Confiscation {
                    total_budget_bytes: total,
                    policy,
                    operation,
                    read_capacity_bytes: read_capacity,
                    write_leases: writes.confiscation_count() - leases_before,
                    peak_staged_bytes: peak,
                    peak_confiscated_read_bytes: if shared { peak } else { 0 },
                    read_evictions_during_write: evictions,
                    confiscated_after_bytes: confiscated_after,
                    staged_after_bytes: writes.confiscated_bytes(),
                    used_before_bytes: used_before,
                    used_after_bytes: used_after,
                    flush_or_compact_ms: write_ms,
                    end_to_end_ms: full_ms,
                    working_set_leaves: WORKING_SET,
                    steady_pins: steady.pins,
                    steady_misses: steady.disk_reads,
                    steady_hit_pct: hit(steady.pins, steady.disk_reads),
                    post_write_pins: post.pins,
                    post_write_misses: post.disk_reads,
                    post_write_hit_pct: hit(post.pins, post.disk_reads),
                    output_file_bytes: bytes,
                })?;
                out.flush()?;
                fs::remove_file(output)?;
                println!(
                    "Stage 6.10 {total} bytes {policy} {operation}: {write_ms:.1} ms, {evictions} read evictions"
                );
            }
        }
    }
    Ok(())
}

fn flush_model(source: &Path, path: &Path, options: TableOptions) -> Result<f64> {
    let start = Instant::now();
    let max_rows = options.max_leaf_rows;
    let mut writer = TableWriter::create_with_options(path, options)?;
    let mut write_ms = elapsed(start);
    let mut docs = Vec::with_capacity(max_rows);
    let mut count = 0;
    for row in rows(source, "live-model.csv")? {
        let row = row?;
        count += 1;
        docs.push(Document {
            key: row.pk.into_bytes(),
            seq: count as u64,
            value: Some(JsonValue::parse(&row.raw_json)?),
        });
        if docs.len() == max_rows {
            let start = Instant::now();
            writer.append(&docs)?;
            write_ms += elapsed(start);
            docs.clear();
        }
    }
    assert_eq!(count, LIVE);
    let start = Instant::now();
    writer.append(&docs)?;
    writer.finish()?;
    Ok(write_ms + elapsed(start))
}
