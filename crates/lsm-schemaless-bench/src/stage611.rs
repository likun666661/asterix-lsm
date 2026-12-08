use std::collections::HashMap;
use std::fs::{self, File};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use lsm_engine::BlockCache;
use lsm_engine::schemaless::index::{
    IndexProjection, IndexQueryResult, Int64SecondaryIndex, PrimaryKeyIndex,
    maintain_int64_upserts, query_full_scan, query_naive_unsorted, query_sorted_batched,
};
use lsm_engine::schemaless::{Document, JsonValue, PathStep, Table, TableOptions, TableWriter};
use serde::Serialize;

use crate::{LIVE, Result, elapsed, rows};

const LEAF_SIZES: [usize; 2] = [4096, 15_000];
const SAMPLES: usize = 3;
const UPSERTS: usize = 50_000;
const AMAX_CACHE_BYTES: usize = 2 << 30;
const TABLE3: &str = "stage6.11-table3-secondary-index.csv";
const MAINTENANCE: &str = "stage6.11-pki-upsert.csv";
const PROJECTIONS: [&str; 10] = [
    "commit.collection",
    "did",
    "commit.record.text",
    "commit.record.langs[]",
    "commit.record.embed.$type",
    "commit.record.facets[].features[].$type",
    "commit.record.subject",
    "commit.record.createdAt",
    "commit.rkey",
    "commit.record.reply.parent.uri",
];

pub fn run(source: &Path, work: &Path) -> Result<()> {
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let scratch = work.join(format!("stage611-{stamp}"));
    fs::create_dir(&scratch)?;
    let mut table3 = csv::Writer::from_path(scratch.join(TABLE3))?;
    let mut maintenance = csv::Writer::from_path(scratch.join(MAINTENANCE))?;
    let start = Instant::now();

    for size in LEAF_SIZES {
        let layout = scratch.join(size.to_string());
        fs::create_dir(&layout)?;
        let amx = layout.join("live.amax");
        let entries = build_table(source, &amx, size)?;
        let table = Table::open(&amx, Some(Arc::new(BlockCache::new(AMAX_CACHE_BYTES, 16))))?;
        assert_eq!(table.leaves().len(), LIVE.div_ceil(size));
        assert_eq!(table.physical_page_size(), 16 << 10);
        assert_eq!(
            table
                .leaves()
                .iter()
                .map(|leaf| leaf.zero.live_rows)
                .sum::<usize>(),
            LIVE
        );
        println!(
            "Stage 6.11 layout {size}: {} leaves, {} bytes, {LIVE} live rows",
            table.leaves().len(),
            table.file_bytes()
        );
        let index_path = [PathStep::field("time_us")];
        let base = layout.join("base");
        fs::create_dir(&base)?;
        build_indexes(&base, &entries)?;
        let secondary = Int64SecondaryIndex::open(base.join("secondary"))?;
        let workload = Layout {
            size,
            table: &table,
            index_path: &index_path,
            entries: &entries,
        };
        workload.queries(&secondary, &mut table3)?;
        drop(secondary);
        workload.maintenance(&base, &layout, &mut maintenance)?;
    }
    table3.flush()?;
    maintenance.flush()?;
    fs::copy(scratch.join(TABLE3), work.join(TABLE3))?;
    fs::copy(scratch.join(MAINTENANCE), work.join(MAINTENANCE))?;
    println!("Stage 6.11 completed in {:.3} ms", elapsed(start));
    Ok(())
}

struct Entry {
    pk: Vec<u8>,
    time: i64,
}

fn build_table(source: &Path, amx: &Path, size: usize) -> Result<Vec<Entry>> {
    // live-model.csv is the independently reconciled, PK-sorted snapshot of
    // native plus churn events. Only one leaf of parsed JSON is buffered.
    let mut writer = TableWriter::create_with_options(
        amx,
        TableOptions {
            max_leaf_rows: size,
            ..TableOptions::default()
        },
    )?;
    let mut docs = Vec::with_capacity(size);
    let mut entries = Vec::with_capacity(LIVE);
    for (ordinal, row) in rows(source, "live-model.csv")?.enumerate() {
        let row = row?;
        let doc = JsonValue::parse(&row.raw_json)?;
        assert_eq!(doc.field("time_us"), Some(&JsonValue::Int64(row.time_us)));
        let pk = row.pk.into_bytes();
        docs.push(Document {
            key: pk.clone(),
            seq: ordinal as u64 + 1,
            value: Some(doc),
        });
        entries.push(Entry {
            pk,
            time: row.time_us,
        });
        if docs.len() == size {
            writer.append(&docs)?;
            docs.clear();
        }
    }
    if !docs.is_empty() {
        writer.append(&docs)?;
    }
    writer.finish()?;
    assert_eq!(entries.len(), LIVE);
    let mut magic = [0; 8];
    File::open(amx)?.read_exact(&mut magic)?;
    assert_eq!(&magic, b"ASTRSC05");
    Ok(entries)
}

fn build_indexes(base: &Path, entries: &[Entry]) -> Result<()> {
    let pki = PrimaryKeyIndex::open(base.join("pki"))?;
    let sec = Int64SecondaryIndex::open(base.join("secondary"))?;
    for chunk in entries.chunks(4096) {
        let keys: Vec<_> = chunk.iter().map(|entry| entry.pk.as_slice()).collect();
        pki.put_batch(&keys)?;
    }
    let mut ordered: Vec<_> = entries
        .iter()
        .map(|entry| (entry.time, entry.pk.as_slice()))
        .collect();
    ordered.sort_unstable();
    for chunk in ordered.chunks(4096) {
        sec.insert_batch(chunk)?;
    }
    pki.compact()?;
    sec.compact()?;
    Ok(())
}

fn projection(path: &str) -> Vec<PathStep> {
    let mut steps = Vec::new();
    for field in path.split('.') {
        if let Some(field) = field.strip_suffix("[]") {
            steps.push(PathStep::field(field));
            steps.push(PathStep::Each);
        } else {
            steps.push(PathStep::field(field));
        }
    }
    steps
}

struct Layout<'a> {
    size: usize,
    table: &'a Table,
    index_path: &'a [PathStep],
    entries: &'a [Entry],
}

#[derive(Clone, Copy)]
enum Strategy {
    FullColumnarScan,
    NaiveUnsortedPointLookup,
    SortedBatchedSinglePass,
}

#[derive(Serialize)]
struct QuerySample<'a> {
    max_leaf_rows: usize,
    width: &'a str,
    selectivity_pct: &'a str,
    actual_selectivity_pct: f64,
    lo_time_us: i64,
    hi_time_us: i64,
    strategy: &'a str,
    temperature: &'a str,
    sample: usize,
    matched_rows: usize,
    counts: String,
    document_hash: String,
    touched_leaves: usize,
    total_leaves: usize,
    index_scan_ms: f64,
    sort_ms: f64,
    primary_ms: f64,
    total_ms: f64,
    amax_preads: u64,
    amax_bytes_read: u64,
    amax_key_seq_bytes: u64,
    zero_touch_verified: bool,
}

impl Layout<'_> {
    fn queries(
        &self,
        secondary: &Int64SecondaryIndex,
        writer: &mut csv::Writer<File>,
    ) -> Result<()> {
        let paths = PROJECTIONS.map(projection);
        let paths = paths.each_ref().map(Vec::as_slice);
        let widths = [
            ("1", IndexProjection::NonNull(&paths[..1])),
            ("5", IndexProjection::NonNull(&paths[..5])),
            ("10", IndexProjection::NonNull(&paths)),
            ("full_doc", IndexProjection::FullDocument),
        ];
        let mut ordered: Vec<_> = self.entries.iter().map(|entry| entry.time).collect();
        ordered.sort_unstable();
        for (label, divisor) in [
            ("0.001", 100_000),
            ("0.01", 10_000),
            ("0.1", 1000),
            ("1.0", 100),
            ("10.0", 10),
        ] {
            let target = (LIVE + divisor / 2) / divisor;
            let middle = (LIVE - target) / 2;
            let lo = ordered[middle];
            let hi = ordered[middle + target - 1];
            let matches =
                ordered.partition_point(|&t| t <= hi) - ordered.partition_point(|&t| t < lo);
            let mut touched = vec![false; self.table.leaves().len()];
            for (ordinal, entry) in self.entries.iter().enumerate() {
                if (lo..=hi).contains(&entry.time) {
                    touched[ordinal / self.size] = true;
                }
            }
            for (width, projection) in widths {
                let strategies = [
                    Strategy::FullColumnarScan,
                    Strategy::NaiveUnsortedPointLookup,
                    Strategy::SortedBatchedSinglePass,
                ];
                let mut expected: Option<IndexQueryResult> = None;
                let mut expected_hash = String::new();
                for sample in 1..=SAMPLES {
                    for strategy in strategies {
                        if divisor == 10 && matches!(strategy, Strategy::NaiveUnsortedPointLookup) {
                            continue;
                        }
                        self.table.clear_cache();
                        secondary.clear_cache();
                        for temperature in ["cold", "warm"] {
                            for leaf in self.table.leaves() {
                                leaf.reset_read_stats();
                            }
                            let (name, mut result) = match strategy {
                                Strategy::FullColumnarScan => (
                                    "FullColumnarScan",
                                    query_full_scan(
                                        self.table,
                                        self.index_path,
                                        lo,
                                        hi,
                                        projection,
                                    )?,
                                ),
                                Strategy::NaiveUnsortedPointLookup => (
                                    "NaiveUnsortedPointLookup",
                                    query_naive_unsorted(
                                        self.table, secondary, projection, lo, hi,
                                    )?,
                                ),
                                Strategy::SortedBatchedSinglePass => (
                                    "SortedBatchedSinglePass",
                                    query_sorted_batched(
                                        self.table, secondary, projection, lo, hi,
                                    )?,
                                ),
                            };
                            assert_eq!(result.matched_rows, matches);
                            let sorted = matches!(strategy, Strategy::SortedBatchedSinglePass);
                            if sorted {
                                assert_eq!(
                                    result.touched_leaves,
                                    touched.iter().filter(|&&hit| hit).count()
                                );
                                for (leaf, &hit) in self.table.leaves().iter().zip(&touched) {
                                    let key_bytes = if hit && temperature == "cold" {
                                        leaf.zero.key_seq_block_bytes() as u64
                                    } else {
                                        0
                                    };
                                    assert_eq!(leaf.key_seq_bytes_read(), key_bytes);
                                    if !hit {
                                        assert!(
                                            (0..leaf.zero.columns.len())
                                                .all(|i| leaf.column_bytes_read(i) == 0)
                                        );
                                        assert!(
                                            (0..leaf.zero.shared_bucket_count())
                                                .all(|i| leaf.shared_bucket_bytes_read(i) == 0)
                                        );
                                    }
                                }
                            }
                            result.documents.sort_unstable_by_key(|(row, _)| *row);
                            let hash = document_hash(&result.documents)?;
                            if let Some(expected) = &expected {
                                assert_eq!(result.counts, expected.counts);
                                let same_documents =
                                    result.documents.iter().zip(&expected.documents).all(
                                        |((a, left), (b, right))| a == b && left.semantic_eq(right),
                                    );
                                assert_eq!(result.documents.len(), expected.documents.len());
                                assert_eq!(hash, expected_hash);
                                assert!(
                                    same_documents,
                                    "{name} {label}% {temperature} sample {sample}"
                                );
                            } else {
                                expected_hash.clone_from(&hash);
                            }
                            writer.serialize(QuerySample {
                                max_leaf_rows: self.size,
                                width,
                                selectivity_pct: label,
                                actual_selectivity_pct: matches as f64 * 100.0 / LIVE as f64,
                                lo_time_us: lo,
                                hi_time_us: hi,
                                strategy: name,
                                temperature,
                                sample,
                                matched_rows: result.matched_rows,
                                counts: serde_json::to_string(&result.counts)?,
                                document_hash: hash,
                                touched_leaves: result.touched_leaves,
                                total_leaves: result.total_leaves,
                                index_scan_ms: result.index_scan_ms,
                                sort_ms: result.sort_ms,
                                primary_ms: result.primary_ms,
                                total_ms: result.total_ms,
                                amax_preads: result.amax_preads,
                                amax_bytes_read: result.amax_bytes_read,
                                amax_key_seq_bytes: result.amax_key_seq_bytes,
                                zero_touch_verified: sorted,
                            })?;
                            expected.get_or_insert(result);
                        }
                    }
                }
                writer.flush()?;
                println!(
                    "Stage 6.11 queries {} rows/leaf, {label}%, {width}: {matches} matched",
                    self.size
                );
            }
        }
        Ok(())
    }

    fn maintenance(
        &self,
        base: &Path,
        layout: &Path,
        writer: &mut csv::Writer<File>,
    ) -> Result<()> {
        let max_time = self.entries.iter().map(|entry| entry.time).max().unwrap();
        for pct in [0, 20, 100] {
            let keys: Vec<_> = (0..UPSERTS)
                .map(|i| {
                    let pk = &self.entries[(i * 8191) % LIVE].pk;
                    if i % 5 < pct / 20 {
                        pk.clone()
                    } else {
                        let mut pk = pk.clone();
                        pk.extend_from_slice(b"\0stage611-fresh");
                        pk
                    }
                })
                .collect();
            let upserts: Vec<_> = keys
                .iter()
                .enumerate()
                .map(|(i, key)| (key.as_slice(), max_time + 1 + i as i64))
                .collect();
            let mut expected: HashMap<_, _> = self
                .entries
                .iter()
                .map(|entry| (entry.pk.as_slice(), entry.time))
                .collect();
            let mut expected_anti: Vec<_> = upserts
                .iter()
                .filter_map(|&(key, new)| expected.insert(key, new).map(|old| (old, key.to_vec())))
                .collect();
            expected_anti.sort_unstable();
            assert_eq!(expected_anti.len(), UPSERTS * pct / 100);

            for with_pki in [false, true] {
                let mode = if with_pki { "With-PKI" } else { "No-PKI" };
                let root = layout.join(format!("{pct}-{mode}"));
                fs::create_dir(&root)?;
                copy_index(&base.join("secondary"), &root.join("secondary"))?;
                let secondary = Int64SecondaryIndex::open(root.join("secondary"))?;
                let pki = if with_pki {
                    copy_index(&base.join("pki"), &root.join("pki"))?;
                    Some(PrimaryKeyIndex::open(root.join("pki"))?)
                } else {
                    None
                };
                let pki_bytes_before = pki.as_ref().map_or(0, PrimaryKeyIndex::disk_bytes);
                let secondary_bytes_before = secondary.disk_bytes();
                self.table.clear_cache();
                let mut result = maintain_int64_upserts(
                    self.table,
                    &secondary,
                    pki.as_ref(),
                    self.index_path,
                    &upserts,
                )?;
                let stats = result.stats;
                result.anti_matter.sort_unstable();
                assert_eq!(result.anti_matter, expected_anti);
                assert_eq!(stats.updates_found, expected_anti.len());
                assert_eq!(stats.fresh_inserts + stats.updates_found, UPSERTS);
                assert_eq!(
                    stats.amax_key_lookups,
                    if with_pki {
                        expected_anti.len()
                    } else {
                        UPSERTS
                    }
                );
                secondary.compact()?;
                let mut postings = 0;
                secondary.visit_range(i64::MIN, i64::MAX, |time, pk| {
                    assert_eq!(expected.get(pk.as_slice()), Some(&time));
                    postings += 1;
                })?;
                assert_eq!(postings, expected.len());
                let pki_disk_bytes = if let Some(pki) = pki {
                    pki.compact()?;
                    for &(pk, _) in &upserts {
                        assert!(pki.contains(pk)?);
                    }
                    pki.disk_bytes()
                } else {
                    0
                };
                writer.serialize(UpsertSample {
                    max_leaf_rows: self.size,
                    update_pct: pct,
                    mode,
                    ops: stats.ops,
                    fresh_inserts: stats.fresh_inserts,
                    updates_found: stats.updates_found,
                    anti_matter_emitted: stats.anti_matter_emitted,
                    pki_probes: stats.pki_probes,
                    pki_hits: stats.pki_hits,
                    amax_key_lookups: stats.amax_key_lookups,
                    amax_preads: stats.amax_preads,
                    amax_bytes_read: stats.amax_bytes_read,
                    amax_key_seq_bytes: stats.amax_key_seq_bytes,
                    wall_ms: stats.wall_ms,
                    ops_per_second: stats.ops as f64 * 1000.0 / stats.wall_ms,
                    pki_bytes_before,
                    secondary_bytes_before,
                    pki_disk_bytes,
                    secondary_disk_bytes: secondary.disk_bytes(),
                    final_postings: postings,
                })?;
                writer.flush()?;
                println!(
                    "Stage 6.11 upserts {} rows/leaf, {pct}% {mode}: {:.3} ms, {} anti-matter entries",
                    self.size, stats.wall_ms, stats.anti_matter_emitted
                );
            }
        }
        Ok(())
    }
}

fn document_hash(documents: &[(u64, JsonValue)]) -> Result<String> {
    if documents.is_empty() {
        return Ok(String::new());
    }
    let mut hasher = DefaultHasher::new();
    for (row, doc) in documents {
        row.hash(&mut hasher);
        doc.to_json()?.hash(&mut hasher);
    }
    Ok(format!("{:016x}", hasher.finish()))
}

fn copy_index(source: &Path, dest: &Path) -> Result<()> {
    fs::create_dir(dest)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        fs::copy(entry.path(), dest.join(entry.file_name()))?;
    }
    Ok(())
}

#[derive(Serialize)]
struct UpsertSample<'a> {
    max_leaf_rows: usize,
    update_pct: usize,
    mode: &'a str,
    ops: usize,
    fresh_inserts: usize,
    updates_found: usize,
    anti_matter_emitted: usize,
    pki_probes: usize,
    pki_hits: usize,
    amax_key_lookups: usize,
    amax_preads: u64,
    amax_bytes_read: u64,
    amax_key_seq_bytes: u64,
    wall_ms: f64,
    ops_per_second: f64,
    pki_bytes_before: u64,
    secondary_bytes_before: u64,
    pki_disk_bytes: u64,
    secondary_disk_bytes: u64,
    final_postings: usize,
}
