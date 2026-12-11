use std::path::PathBuf;
use std::sync::Arc;

use lsm_engine::schemaless::{
    ComponentSnapshot, LeafFilterInputs, LeafFilterSpec, LiveComponentStack, Table,
    monkey_flt_bits_for_leaves,
};

use super::{Corpus, LEAF_ROWS};
use crate::Result;
use crate::stage11::engines::{self, Source};
use crate::stage11::workload::Field;
use crate::stage13::cloud::allocate_lines;

pub(super) const LINE_BYTES: usize = 64;

pub(super) fn point_spec(corpus: Corpus) -> LeafFilterSpec {
    engines::options(corpus, LEAF_ROWS)
        .leaf_filters
        .swap_remove(1)
}

pub(super) fn leaf_keys(inputs: &LeafFilterInputs, spec: &LeafFilterSpec) -> Result<Vec<usize>> {
    Ok(inputs
        .unique_values(&spec.path, spec.value_type)
        .ok_or("Stage 14 point filter inputs missing")?
        .collect())
}

pub(super) fn bloom_lines(keys: &[Vec<usize>], bpk: &[f64], budget: usize) -> Vec<usize> {
    let weights: Vec<_> = keys
        .iter()
        .zip(bpk)
        .flat_map(|(keys, &bpk)| keys.iter().map(move |&keys| keys as f64 * bpk / 512.0))
        .collect();
    let caps: Vec<_> = keys
        .iter()
        .flatten()
        .map(|&keys| (keys * 32).div_ceil(LINE_BYTES * 8))
        .collect();
    allocate_lines(&weights, &caps, budget / LINE_BYTES)
}

pub(super) fn monkey(
    snapshot: &ComponentSnapshot,
    paths: &[PathBuf],
    corpus: Corpus,
    base_level: u8,
) -> Result<(Source, usize, usize)> {
    let specs = engines::options(corpus, LEAF_ROWS).leaf_filters;
    let point = point_spec(corpus);
    let tiers = std::iter::once(Ok(base_level))
        .chain(paths.iter().map(|path| {
            let name = path
                .file_name()
                .and_then(|part| part.to_str())
                .ok_or("missing run name")?;
            name.strip_prefix('l')
                .and_then(|name| name.split_once('-'))
                .and_then(|(level, _)| level.parse().ok())
                .ok_or("invalid Stage 14 run level")
        }))
        .collect::<std::result::Result<Vec<u8>, _>>()?;
    if snapshot.mem.is_some() || snapshot.tables.len() != tiers.len() {
        return Err("expected a settled Stage 14 ASTRSC05 stack".into());
    }
    let inputs = snapshot
        .tables
        .iter()
        .map(|table| LeafFilterInputs::read(table, &specs))
        .collect::<lsm_engine::Result<Vec<_>>>()?;
    let keys = inputs
        .iter()
        .map(|input| leaf_keys(input, &point))
        .collect::<Result<Vec<_>>>()?;
    let per_table: Vec<_> = keys.iter().map(|keys| keys.iter().sum::<usize>()).collect();
    let leaves: Vec<_> = keys.iter().map(Vec::len).collect();
    let bpk = monkey_flt_bits_for_leaves(10.0, &per_table, &leaves, &tiers);
    let distinct: usize = per_table.iter().sum();
    let budget = distinct * 10 / (8 * LINE_BYTES) * LINE_BYTES;
    let lines = bloom_lines(&keys, &bpk, budget);
    if lines.iter().sum::<usize>() * LINE_BYTES != budget {
        return Err("Stage 14 Monkey allocation could not fill its whole-line budget".into());
    }
    let mut offset = 0;
    let mut tables: Vec<Arc<Table>> = Vec::with_capacity(tiers.len());
    for (i, (table, input)) in snapshot.tables.iter().zip(inputs).enumerate() {
        let end = offset + leaves[i];
        let is_time = |spec: &LeafFilterSpec| spec.path == Field::Time.steps(corpus);
        let bits: Vec<_> = input
            .specs()
            .iter()
            .map(|spec| {
                if is_time(spec) {
                    spec.bits_per_key
                } else {
                    bpk[i]
                }
            })
            .collect();
        let blocks: Vec<_> = input
            .specs()
            .iter()
            .map(|spec| (!is_time(spec)).then(|| lines[offset..end].to_vec()))
            .collect();
        tables.push(table.with_filter_bundle(Some(input.build(&bits, &blocks)?))?);
        offset = end;
    }
    Ok((
        Source::Mow(Arc::new(LiveComponentStack::new(Arc::new(
            ComponentSnapshot {
                generation: snapshot.generation,
                mem: None,
                tables,
                mow_bitmaps: snapshot.mow_bitmaps.clone(),
            },
        )))),
        budget,
        distinct,
    ))
}
