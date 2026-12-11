use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use super::{Corpus, Profile};
use crate::Result;
use crate::stage11::workload::{
    self, Anchors, Answers, Batch, Field, Filter, InputRow, Key, Kind, Op, Oracle, Query,
};
use crate::stage13::{Zipf, random};

pub(super) struct Replay {
    pub batches: Vec<Batch>,
    pub generations: Vec<Answers>,
    pub logical_bytes: usize,
    pub final_rows: usize,
}

pub(super) fn queries(corpus: Corpus, anchors: &Anchors) -> Vec<Query> {
    let mut queries = workload::matrix(corpus, &anchors.hit, &anchors.rare, anchors.low);
    if corpus == Corpus::Bluesky {
        return queries;
    }
    let mut range = queries[1].clone();
    range.id = if corpus == Corpus::Bgl { "L2" } else { "H2" };
    range.archetype = "standalone-time-range";
    range.statements[0].terms.clear();
    range.statements[0].filter = Some(Filter::Range {
        field: Field::Time,
        lo: anchors.low,
        hi: Some(anchors.low + 59),
    });
    queries[1].id = if corpus == Corpus::Bgl { "L3" } else { "H3" };
    if corpus == Corpus::Bgl {
        queries[2].id = "L4";
        queries[3] = queries[2].clone();
    }
    queries[2] = std::mem::replace(&mut queries[1], range);
    queries
}

pub(super) fn mix(corpus: Corpus, quick: bool) -> [usize; 3] {
    match (corpus, quick) {
        (Corpus::Bluesky, false) => [600, 300, 100],
        (_, false) => [300, 1600, 100],
        (Corpus::Bluesky, true) => [12, 6, 2],
        (_, true) => [6, 32, 2],
    }
}

pub(super) fn prepare(
    root: &Path,
    corpus: Corpus,
    profile: Profile,
    anchors: &Anchors,
    queries: &[Query],
) -> Result<Replay> {
    let [updates, inserts, deletes] = mix(corpus, profile.quick);
    let rows = profile.rows(corpus);
    let sky = corpus == Corpus::Bluesky;
    let update_pool = if sky {
        (rows - deletes * profile.commits).min(32_768)
    } else {
        updates * profile.commits
    };
    let pool_size = update_pool + deletes * profile.commits;
    if pool_size > rows || update_pool < updates {
        return Err("Stage 14 replay pool exceeds base rows".into());
    }
    let mut pool = Vec::with_capacity(pool_size);
    let mut oracle = Oracle::new(corpus, queries);
    let count = workload::visit(root, corpus, |id, row| {
        if row.pk.starts_with("~stage14/") {
            return Err("Stage 14 mutation namespace exists in the base corpus".into());
        }
        oracle.apply(&row.doc, 1);
        if pool.len() < pool_size && id == pool.len() * rows / pool_size {
            pool.push(row);
        }
        Ok(())
    })?;
    if count != rows || pool.len() != pool_size {
        return Err("Stage 14 replay input or pool count mismatch".into());
    }

    // Shuffle rank assignment independently of primary-key order.
    let mut seed = 14;
    for end in (1..pool.len()).rev() {
        pool.swap(end, random(&mut seed) as usize % (end + 1));
    }
    let (hot, removed) = pool.split_at(update_pool);
    let zipf = Zipf::new(update_pool, 1.2);
    let mut versions = HashMap::new();
    let mut generations = vec![oracle.answers()];
    let mut batches = Vec::new();
    let mut logical_bytes = 0;
    for generation in 1..=profile.commits {
        let mut used = HashSet::new();
        let mut ranks = Vec::with_capacity(updates);
        while ranks.len() < updates {
            let rank = if sky {
                zipf.sample(&mut seed)
            } else {
                (generation - 1) * updates + ranks.len()
            };
            if used.insert(rank) {
                ranks.push(rank);
            }
        }
        let mut ops = Vec::with_capacity(updates + inserts + deletes);
        for (i, &rank) in ranks.iter().enumerate() {
            let row = &hot[rank];
            oracle.apply(versions.get(&rank).unwrap_or(&row.doc), -1);
            let doc = workload::mutate(corpus, &row.doc, anchors, generation * 7 + i);
            oracle.apply(&doc, 1);
            versions.insert(rank, doc.clone());
            ops.push(Op {
                op: Kind::Update,
                pk: row.pk.clone(),
                doc: Some(doc),
            });
        }
        for i in 0..inserts {
            let source = &hot[ranks[i % updates]].doc;
            let doc = workload::mutate(corpus, source, anchors, generation * 7 + updates + i);
            oracle.apply(&doc, 1);
            ops.push(Op {
                op: Kind::Insert,
                pk: format!("~stage14/{generation:04}/{i:04}"),
                doc: Some(doc),
            });
        }
        for row in &removed[(generation - 1) * deletes..generation * deletes] {
            oracle.apply(&row.doc, -1);
            ops.push(Op {
                op: Kind::Delete,
                pk: row.pk.clone(),
                doc: None,
            });
        }
        for op in &ops {
            logical_bytes += op.pk.len() + op.doc.as_ref().map_or(0, |doc| doc.to_string().len());
        }
        batches.push(Batch { generation, ops });
        generations.push(oracle.answers());
    }
    Ok(Replay {
        batches,
        generations,
        logical_bytes,
        final_rows: rows + profile.commits * (inserts - deletes),
    })
}

pub(super) fn partition(root: &Path, tenant_root: &Path, corpus: Corpus) -> Result<usize> {
    let mut outputs = (0..super::TENANTS)
        .map(|tenant| {
            File::create(tenant_root.join(format!("tenant-{tenant}.ndjson"))).map(BufWriter::new)
        })
        .collect::<std::io::Result<Vec<_>>>()?;
    let rows = workload::visit(root, corpus, |i, row| {
        workload::line(&mut outputs[i % super::TENANTS], &row)
    })?;
    for writer in &mut outputs {
        writer.flush()?;
    }
    Ok(rows)
}

pub(super) fn visit_tenant(
    root: &Path,
    tenant: usize,
    mut visit: impl FnMut(InputRow) -> Result<()>,
) -> Result<usize> {
    crate::stage8::visit_lines(&root.join(format!("tenant-{tenant}.ndjson")), |_, line| {
        visit(serde_json::from_str(line)?)
    })
}

pub(super) fn point(corpus: Corpus, row: &InputRow) -> Option<String> {
    match Field::Point.raw(corpus, &row.doc) {
        Key::Str(value) => Some(value),
        _ => None,
    }
}
