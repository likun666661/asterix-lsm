use std::fs::{self, DirEntry};
use std::path::Path;
use std::time::Instant;

use anyhow::{Result, ensure};
use lsm_engine::inverted::IndexReader;
use lsm_engine::{DictLayout, PostingPolicy};
use lsm_tantivy_bench::TantivyIndex;
use serde::Serialize;

use crate::ingest::{build_lsm_direct, copy_database, ms};
use crate::{BLOCK, DIRECT, MULTI, Manifest, SINGLE};

pub(crate) fn run(input: &Path, work: &Path, output: &Path, manifest: &Manifest) -> Result<()> {
    let direct = work.join(DIRECT);
    let multi = work.join(MULTI);
    let single = work.join(SINGLE);

    let multi_size = tantivy(&multi, MULTI)?;
    ensure!(
        multi_size.components > 1,
        "default Tantivy merge policy yielded only one segment"
    );
    copy_database(&multi, &single)?;
    let started = Instant::now();
    TantivyIndex::open(&single)?.force_merge()?;
    let force_merge_ms = ms(started.elapsed());
    let mut single_size = tantivy(&single, SINGLE)?;
    single_size.force_merge_ms = Some(force_merge_ms);

    build_lsm_direct(input, &direct, manifest)?;

    let mut csv = csv::Writer::from_path(output.join("stage4-tantivy-footprint.csv"))?;
    for row in [
        lsm(&work.join(BLOCK), BLOCK, DictLayout::BlockFst)?,
        lsm(&direct, DIRECT, DictLayout::DirectFst)?,
        multi_size,
        single_size,
    ] {
        if let Some(live) = row.live_docs {
            ensure!(
                live == manifest.live as u64,
                "{} retained {live} live documents",
                row.engine
            );
        }
        eprintln!(
            "{}: {} components, {} bytes",
            row.engine, row.components, row.total_bytes
        );
        csv.serialize(row)?;
    }
    csv.flush()?;
    Ok(())
}

#[derive(Default, Serialize)]
pub(crate) struct Footprint {
    engine: &'static str,
    pub(crate) components: usize,
    live_docs: Option<u64>,
    deleted_docs: Option<u64>,
    pub(crate) total_bytes: u64,
    pub(crate) inverted_only_bytes: u64,
    inv_file_bytes: u64,
    fst_bytes: u64,
    dct_bytes: u64,
    pst_bytes: u64,
    inv_overhead_bytes: u64,
    term_bytes: u64,
    idx_bytes: u64,
    pos_bytes: u64,
    pub(crate) sst_bytes: u64,
    pub(crate) bitmap_bytes: u64,
    pki_bytes: u64,
    secondary_did_bytes: u64,
    pub(crate) store_bytes: u64,
    fast_bytes: u64,
    pub(crate) del_bytes: u64,
    fieldnorm_bytes: u64,
    other_bytes: u64,
    force_merge_ms: Option<f64>,
}

pub(crate) fn lsm(path: &Path, engine: &'static str, layout: DictLayout) -> Result<Footprint> {
    let mut result = Footprint {
        engine,
        ..Default::default()
    };
    let mut indexes = 0;
    visit_files(path, &mut |file| {
        let file_path = file.path();
        let relative = file_path.strip_prefix(path)?;
        let size = file.metadata()?.len();
        result.total_bytes += size;
        let mut parts = relative.iter();
        match parts
            .next()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
        {
            "pki" => result.pki_bytes += size,
            "secondary_did" => result.secondary_did_bytes += size,
            "primary" => match extension(&file_path) {
                "sst" => {
                    result.sst_bytes += size;
                    result.components += 1;
                }
                "bmap" => result.bitmap_bytes += size,
                "inv" => {
                    let index = IndexReader::open(&file_path)?;
                    ensure!(
                        index.layout == layout
                            && index.policy == PostingPolicy::Hybrid3Tier
                            && index.roaring_threshold == 2048,
                        "wrong layout or policy in {}",
                        file_path.display()
                    );
                    ensure!(
                        index.stats.total_inv_bytes == size,
                        "inverted byte count mismatch"
                    );
                    indexes += 1;
                    result.inv_file_bytes += size;
                    result.fst_bytes += index.stats.fst_bytes;
                    result.dct_bytes += index.stats.dct_bytes;
                    result.pst_bytes += index.stats.pst_bytes;
                }
                _ => result.other_bytes += size,
            },
            _ => result.other_bytes += size,
        }
        Ok(())
    })?;
    ensure!(
        indexes == result.components && indexes > 0,
        "every PAX SSTable must have a matching .inv"
    );
    result.inverted_only_bytes = result.fst_bytes + result.dct_bytes + result.pst_bytes;
    result.inv_overhead_bytes = result.inv_file_bytes - result.inverted_only_bytes;
    ensure!(
        result.total_bytes
            == result.inv_file_bytes
                + result.sst_bytes
                + result.bitmap_bytes
                + result.pki_bytes
                + result.secondary_did_bytes
                + result.other_bytes,
        "LSM footprint does not sum to the directory size"
    );
    Ok(result)
}

pub(crate) fn tantivy(path: &Path, engine: &'static str) -> Result<Footprint> {
    let index = TantivyIndex::open(path)?;
    let searcher = index.reader()?.searcher();
    let segments = searcher.segment_readers();
    let mut result = Footprint {
        engine,
        components: segments.len(),
        live_docs: Some(searcher.num_docs()),
        deleted_docs: Some(
            segments
                .iter()
                .map(|segment| u64::from(segment.num_deleted_docs()))
                .sum(),
        ),
        ..Default::default()
    };
    visit_files(path, &mut |file| {
        let size = file.metadata()?.len();
        result.total_bytes += size;
        *match extension(&file.path()) {
            "term" => &mut result.term_bytes,
            "idx" => &mut result.idx_bytes,
            "pos" => &mut result.pos_bytes,
            "store" => &mut result.store_bytes,
            "fast" => &mut result.fast_bytes,
            "del" => &mut result.del_bytes,
            "fieldnorm" => &mut result.fieldnorm_bytes,
            _ => &mut result.other_bytes,
        } += size;
        Ok(())
    })?;
    result.inverted_only_bytes = result.term_bytes + result.idx_bytes + result.pos_bytes;
    ensure!(
        result.total_bytes
            == result.inverted_only_bytes
                + result.store_bytes
                + result.fast_bytes
                + result.del_bytes
                + result.fieldnorm_bytes
                + result.other_bytes,
        "Tantivy footprint does not sum to the directory size"
    );
    Ok(result)
}

fn visit_files(path: &Path, visit: &mut impl FnMut(DirEntry) -> Result<()>) -> Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            visit_files(&entry.path(), visit)?;
        } else {
            visit(entry)?;
        }
    }
    Ok(())
}

fn extension(path: &Path) -> &str {
    path.extension()
        .and_then(|ext| ext.to_str())
        .unwrap_or_default()
}
