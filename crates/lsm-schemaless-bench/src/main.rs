mod poison;
mod query;
mod raw_path;
mod stage10;
mod stage11;
mod stage13;
mod stage14;
mod stage15;
mod stage16;
mod stage17;
mod stage610;
mod stage611;
mod stage612;
mod stage613;
mod stage614;
mod stage615;
mod stage616;
mod stage617;
mod stage67;
mod stage68;
mod stage69;
mod stage7;
mod stage8;
mod stage9;
mod stress;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use lsm_engine::BlockCache;
use lsm_engine::schemaless::{
    DEFAULT_MAX_DYNAMIC_PATHS, Document, Encoding, JsonValue, LevelEncoding, SchemaNode, Table,
    TableOptions, TableWriter, VariantTag, compact, compact_reassemble, json_text_operations,
};
use lsm_jsonbench::{BlueskyDataset, BlueskyRow};
use serde_json::Value;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const NATIVE: usize = 1_000_000;
const LIVE: usize = 943_687;
const EDITS: usize = 37_500;
const DELETES: usize = 12_500;
const CACHE: usize = 256 << 20;

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.first().is_some_and(|phase| phase == "stage13") {
        return stage13::run(&args[1..]);
    }
    if args.first().is_some_and(|phase| phase == "stage14") {
        return stage14::run(&args[1..]);
    }
    if args.first().is_some_and(|phase| phase == "stage15") {
        return stage15::run(&args[1..]);
    }
    if args.first().is_some_and(|phase| phase == "stage17") {
        return stage17::run(&args[1..]);
    }
    if args.first().is_some_and(|phase| phase == "stage16") {
        return stage16::run(&args[1..]);
    }
    let [phase, source, work] = args.as_slice() else {
        return Err(
            "usage: lsm-schemaless-bench {flush|compact|verify|pax|query|query-amax|stress|poison|stage67|stage68|stage69|stage610|stage611|stage612|stage613|stage614|stage615|stage616|stage617|stage7|stage8|stage9|stage10|stage11|stage13|stage14} SOURCE WORK\n       lsm-schemaless-bench stage15 [--fixture] [--source PATH] [--work PATH] [--out PATH]\n       lsm-schemaless-bench {stage16|stage17} [--fixture] [--source PATH] [--work PATH] [--out PATH] [--samples N]"
                .into(),
        );
    };
    let (source, work) = (Path::new(source), Path::new(work));
    if phase == "stage7" {
        return stage7::run(source, work);
    }
    fs::create_dir_all(work)?;
    match phase.to_str() {
        Some("flush") => flush(source, work),
        Some("compact") => compaction(source, work),
        Some("verify") => verify(source, work),
        Some("pax") => build_pax(source, work),
        Some("query") => query::measure(work, true),
        Some("query-amax") => query::measure(work, false),
        Some("stress") => stress::run(work),
        Some("poison") => poison::run(work),
        Some("stage67") => stage67::run(source, work),
        Some("stage68") => stage68::run(source, work),
        Some("stage69") => stage69::run(source, work),
        Some("stage610") => stage610::run(source, work),
        Some("stage611") => stage611::run(source, work),
        Some("stage612") => stage612::run(source, work),
        Some("stage613") => stage613::run(source, work),
        Some("stage614") => stage614::run(source, work),
        Some("stage615") => stage615::run(source, work),
        Some("stage616") => stage616::run(source, work),
        Some("stage617") => stage617::run(source, work),
        Some("stage8") => stage8::run(source, work),
        Some("stage9") => stage9::run(source, work),
        Some("stage10") => stage10::run(source, work),
        Some("stage11") => stage11::run(source, work),
        _ => Err("unknown benchmark phase".into()),
    }
}

fn cache() -> Arc<BlockCache> {
    Arc::new(BlockCache::new(CACHE, 16))
}

fn elapsed(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

fn rows(source: &Path, name: &str) -> Result<csv::DeserializeRecordsIntoIter<File, BlueskyRow>> {
    Ok(csv::Reader::from_path(source.join(name))?.into_deserialize())
}

fn flush(source: &Path, work: &Path) -> Result<()> {
    flush_with_levels(source, work, LevelEncoding::default())
}

fn flush_with_levels(source: &Path, work: &Path, level_encoding: LevelEncoding) -> Result<()> {
    let root = work.join("runs");
    fs::create_dir(&root)?;
    let start = Instant::now();
    let mut seq = 0;
    let mut chunk = Vec::new();
    let mut edits = 0;
    let mut deletes = 0;
    for (name, historical) in [("native.csv", false), ("churn.csv", true)] {
        for row in rows(source, name)? {
            let row = row?;
            seq += 1;
            // Validate every source JSON cell, including delete envelopes.
            let value = JsonValue::parse(&row.raw_json)?;
            let live = row.operation != "delete";
            if historical {
                if live {
                    edits += 1;
                } else {
                    deletes += 1;
                }
            }
            chunk.push(Document {
                key: row.pk.into_bytes(),
                seq,
                value: live.then_some(value),
            });
            if chunk.len() == 65_536 {
                flush_run(
                    &root,
                    &mut chunk,
                    seq,
                    TableOptions {
                        level_encoding,
                        ..TableOptions::default()
                    },
                )?;
            }
        }
        if !chunk.is_empty() {
            flush_run(
                &root,
                &mut chunk,
                seq,
                TableOptions {
                    level_encoding,
                    ..TableOptions::default()
                },
            )?;
        }
        if !historical && seq != NATIVE as u64 {
            return Err(format!("expected {NATIVE} native records, read {seq}").into());
        }
    }
    if (edits, deletes, seq) != (EDITS, DELETES, (NATIVE + EDITS + DELETES) as u64) {
        return Err(format!(
            "unexpected mutation workload: {edits} edits, {deletes} deletes, final sequence {seq}"
        )
        .into());
    }
    let ms = elapsed(start);
    fs::write(work.join("flush-ms.txt"), format!("{ms:.6}\n"))?;
    println!("AMAX parsed and flushed {seq} events in {ms:.3} ms");
    Ok(())
}

fn flush_run(
    root: &Path,
    chunk: &mut Vec<Document>,
    seq: u64,
    options: TableOptions,
) -> Result<()> {
    chunk.sort_unstable_by(|a, b| a.key.cmp(&b.key).then(b.seq.cmp(&a.seq)));
    chunk.dedup_by(|a, b| a.key == b.key);
    let mut writer =
        TableWriter::create_with_options(root.join(format!("{seq:010}.amax")), options)?;
    writer.append(chunk)?;
    writer.finish()?;
    chunk.clear();
    Ok(())
}

fn compaction(source: &Path, work: &Path) -> Result<()> {
    let paths: Vec<_> = fs::read_dir(work.join("runs"))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<BTreeSet<_>>>()?
        .into_iter()
        .collect();
    let deleted: HashSet<_> = rows(source, "churn.csv")?
        .filter_map(|row| match row {
            Ok(row) if row.operation == "delete" => Some(Ok(row.pk.into_bytes())),
            Ok(_) => None,
            Err(err) => Some(Err(err)),
        })
        .collect::<csv::Result<_>>()?;
    assert_eq!(deleted.len(), DELETES);
    let mut data = csv::Writer::from_path(work.join("compaction.csv"))?;
    for (method, file) in [
        ("columnar", "live.amax"),
        ("reassemble_reshred", "oracle.amax"),
    ] {
        let cache = cache();
        let inputs: Vec<_> = paths
            .iter()
            .map(|path| Table::open(path, Some(Arc::clone(&cache))))
            .collect::<lsm_engine::Result<_>>()?;
        let mut marked = 0;
        for table in &inputs {
            for leaf in table.leaves() {
                assert_eq!(leaf.zero.shared_bucket_count(), 0);
                for (row, meta) in leaf.rows()?.iter().enumerate() {
                    if meta.live && deleted.contains(&meta.key) {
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
        let tables: Vec<_> = inputs.iter().collect();
        let output = work.join(file);
        let text = json_text_operations();
        let start = Instant::now();
        if method == "columnar" {
            compact(&tables, &output, DEFAULT_MAX_DYNAMIC_PATHS)?;
            assert_eq!(json_text_operations(), text);
        } else {
            compact_reassemble(&tables, &output, DEFAULT_MAX_DYNAMIC_PATHS)?;
        }
        let ms = elapsed(start);
        let stats = cache.take_tuner_read_window().merge;
        let inputs_bytes: u64 = tables.iter().map(|table| table.file_bytes()).sum();
        let bytes = fs::metadata(output)?.len();
        data.write_record([
            method.to_owned(),
            format!("{ms:.6}"),
            inputs_bytes.to_string(),
            bytes.to_string(),
            stats.disk_bytes.to_string(),
            marked.to_string(),
            tables.len().to_string(),
        ])?;
        data.flush()?;
        println!("Compaction {method}: {ms:.3} ms, {bytes} bytes, {marked} bitmap invalidations");
    }
    Ok(())
}

fn verify(source: &Path, work: &Path) -> Result<()> {
    let table = Table::open(work.join("live.amax"), None)?;
    let oracle = Table::open(work.join("oracle.amax"), None)?;
    assert_eq!(table.leaves().len(), oracle.leaves().len());
    let start = Instant::now();
    let mut model = rows(source, "live-model.csv")?;
    let mut count = 0;
    for (leaf, oracle) in table.leaves().iter().zip(oracle.leaves()) {
        let metadata = leaf.rows()?;
        assert_eq!(metadata, oracle.rows()?);
        let ordinals: Vec<_> = (0..leaf.zero.row_count)
            .filter(|&ord| leaf.zero.is_live(ord))
            .collect();
        let values = leaf.assemble(&ordinals)?;
        let ablated = oracle.assemble(&ordinals)?;
        for ((ord, value), ablated) in ordinals.into_iter().zip(values).zip(ablated) {
            let row = model
                .next()
                .transpose()?
                .ok_or("AMAX has extra live rows")?;
            if metadata[ord].key != row.pk.as_bytes() {
                return Err(
                    format!("out-of-order or wrong key at live row {count}: {}", row.pk).into(),
                );
            }
            let expected = JsonValue::parse(&row.raw_json)?;
            if !value
                .as_ref()
                .is_some_and(|value| value.semantic_eq(&expected))
                || !ablated
                    .as_ref()
                    .is_some_and(|value| value.semantic_eq(&expected))
            {
                return Err(format!(
                    "lossless reconstruction mismatch at {} after {count} rows",
                    row.pk
                )
                .into());
            }
            count += 1;
        }
    }
    if count != LIVE || model.next().is_some() {
        return Err(format!("expected {LIVE} live rows, verified {count}").into());
    }
    let ms = elapsed(start);
    let mut schema_csv = csv::Writer::from_path(work.join("schema.csv"))?;
    schema_csv.write_record([
        "leaf",
        "rows",
        "live_rows",
        "scalar_columns",
        "structural_columns",
        "union_paths",
        "dictionary_columns",
        "sparse_columns",
        "shared_bucket_count",
        "subject_variants",
        "page_zero_bytes",
    ])?;
    let subject = query::paths()[6].clone();
    let mut subject_unions = 0;
    let mut logical = HashSet::new();
    let mut unions = BTreeMap::new();
    let mut page_zero = 0;
    for (i, leaf) in table.leaves().iter().enumerate() {
        let zero = &leaf.zero;
        assert_eq!(zero.shared_bucket_count(), 0);
        let columns = &zero.columns;
        let n = zero.schema.columns().len();
        let markers = zero
            .schema
            .columns()
            .iter()
            .filter(|col| matches!(col.kind, VariantTag::Object | VariantTag::Array))
            .count();
        let dictionary = columns
            .iter()
            .filter(|column| column.encoding == Encoding::Dictionary)
            .count();
        let sparse = columns[..n]
            .iter()
            .filter(|column| column.present_count == 0)
            .count();
        let variants: Vec<_> = zero
            .schema
            .variants(&subject)
            .map(|(kind, _)| kind)
            .collect();
        let nonempty: BTreeSet<_> = zero
            .schema
            .variants(&subject)
            .filter_map(|(kind, col)| (columns[col].present_count != 0).then_some(kind))
            .collect();
        if nonempty.contains(&VariantTag::Object) && nonempty.contains(&VariantTag::Str) {
            subject_unions += 1;
        }
        let paths = zero
            .schema
            .columns()
            .iter()
            .map(|col| &col.path)
            .collect::<HashSet<_>>();
        let union_paths = paths
            .into_iter()
            .filter(|path| {
                let node = zero
                    .schema
                    .node_id(path)
                    .and_then(|id| zero.schema.node(id));
                if let Some(SchemaNode::Union { variants }) = node {
                    *unions
                        .entry(format!(
                            "{path:?} {:?}",
                            variants.keys().collect::<Vec<_>>()
                        ))
                        .or_insert(0) += 1;
                    true
                } else {
                    false
                }
            })
            .count();
        logical.extend(zero.schema.columns().iter().cloned());
        page_zero += zero.wire_size;
        schema_csv.write_record([
            i.to_string(),
            zero.row_count.to_string(),
            zero.live_rows.to_string(),
            (n - markers).to_string(),
            markers.to_string(),
            union_paths.to_string(),
            dictionary.to_string(),
            sparse.to_string(),
            zero.shared_bucket_count().to_string(),
            variants
                .iter()
                .map(|tag| format!("{tag:?}"))
                .collect::<Vec<_>>()
                .join("|"),
            zero.wire_size.to_string(),
        ])?;
    }
    if subject_unions == 0 {
        return Err("real Bluesky subject did not produce Union(Object, Str)".into());
    }
    let manifest: Value = serde_json::from_reader(File::open(source.join("manifest.json"))?)?;
    let raw_bytes = manifest["raw_bytes"]
        .as_u64()
        .ok_or("manifest missing raw_bytes")?;
    let mut footprint = csv::Writer::from_path(work.join("rust-footprint.csv"))?;
    footprint.write_record([
        "Raw-NDJSON",
        &NATIVE.to_string(),
        &raw_bytes.to_string(),
        "",
        "",
    ])?;
    footprint.write_record([
        "asterix-lsm-Schemaless",
        &count.to_string(),
        &table.file_bytes().to_string(),
        &page_zero.to_string(),
        fs::read_to_string(work.join("flush-ms.txt"))?.trim(),
    ])?;
    let physical_rows: usize = table.leaves().iter().map(|leaf| leaf.zero.row_count).sum();
    let scalar_paths = logical
        .iter()
        .filter(|col| !matches!(col.kind, VariantTag::Object | VariantTag::Array))
        .count();
    let summary = serde_json::json!({
        "verified": count, "physical_rows": physical_rows, "verify_ms": ms, "shared_bucket_count": 0,
        "subject_union_leaves": subject_unions, "leaf_count": table.leaves().len(),
        "distinct_scalar_columns": scalar_paths, "distinct_structural_columns": logical.len() - scalar_paths,
        "unions": unions,
    });
    fs::write(
        work.join("schema-summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    println!(
        "Verified {count} live rows against both merge outputs in {ms:.3} ms; {subject_unions} subject union leaves"
    );
    Ok(())
}

fn build_pax(source: &Path, work: &Path) -> Result<()> {
    let root = work.join("pax");
    fs::create_dir(&root)?;
    let mut db = BlueskyDataset::open(&root, false)?;
    let mut batch = Vec::with_capacity(1000);
    let mut count = 0;
    let start = Instant::now();
    let mut edits = 0;
    let mut deletes = 0;
    for (name, historical) in [("native.csv", false), ("churn.csv", true)] {
        for row in rows(source, name)? {
            let row = row?;
            if historical {
                if row.operation == "delete" {
                    deletes += 1;
                } else {
                    edits += 1;
                }
            }
            batch.push(row);
            if batch.len() == 1000 {
                db.apply_batch(&batch)?;
                count += batch.len();
                batch.clear();
            }
        }
        if !batch.is_empty() {
            db.apply_batch(&batch)?;
            count += batch.len();
            batch.clear();
        }
        db.checkpoint()?;
    }
    db.close()?;
    assert_eq!(
        (count, edits, deletes),
        (NATIVE + EDITS + DELETES, EDITS, DELETES)
    );
    let ms = elapsed(start);
    let paths = fs::read_dir(root.join("primary"))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<Vec<PathBuf>>>()?;
    let mut sst = 0;
    let mut bytes = 0;
    for path in paths {
        if path.extension().is_some_and(|ext| ext == "sst") {
            let mut file = File::open(&path)?;
            let mut magic = [0; 8];
            // ASTRPX02 is the eight bytes immediately before the footer CRC.
            file.seek(SeekFrom::End(-12))?;
            file.read_exact(&mut magic)?;
            if &magic != b"ASTRPX02" {
                return Err(format!("not FixedPAX v2: {}", path.display()).into());
            }
            sst += 1;
        }
        bytes += path.metadata()?.len();
    }
    assert!(sst > 0);
    let mut footprint = csv::Writer::from_path(work.join("pax-footprint.csv"))?;
    footprint.write_record([
        "asterix-lsm-FixedPAX",
        &LIVE.to_string(),
        &bytes.to_string(),
        "",
        &format!("{ms:.6}"),
    ])?;
    fs::write(
        work.join("pax-total-bytes.txt"),
        format!("{}\n", directory_size(&root)?),
    )?;
    println!("FixedPAX replayed {count} events in {ms:.3} ms; {sst} ASTRPX02 SSTables");
    Ok(())
}

fn directory_size(path: &Path) -> std::io::Result<u64> {
    let mut bytes = 0;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        bytes += if meta.is_dir() {
            directory_size(&entry.path())?
        } else {
            meta.len()
        };
    }
    Ok(bytes)
}
