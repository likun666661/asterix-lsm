use std::collections::BTreeMap;
use std::fs;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Result, ensure};
use lsm_engine::inverted::{IndexBuilder, IndexReader, IndexStats, TierStats};
use lsm_engine::{DictLayout, InvertedIndexStats, InvertedQuery, PostingPolicy};
use serde::Serialize;

use crate::Corpus;
use crate::measure::ms;

const PROBES_PER_TIER: usize = 16;
const REPEATS: usize = 5;

fn sidecars(path: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(path)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "inv") {
            files.push(path);
        }
    }
    files.sort();
    ensure!(!files.is_empty(), "missing .inv sidecars");
    Ok(files)
}

pub fn verify(path: &Path, corpus: &Corpus, layout: DictLayout) -> Result<()> {
    let mut docs = 0;
    let mut postings = 0;
    let mut frequencies = BTreeMap::new();
    for file in sidecars(path)? {
        let reader = IndexReader::open(&file)?;
        ensure!(
            reader.layout == layout && reader.policy == PostingPolicy::Hybrid3Tier,
            "unexpected sidecar variant"
        );
        docs += reader.docs as usize;
        postings += reader
            .stats
            .tiers
            .iter()
            .map(|tier| tier.postings)
            .sum::<u64>();
        for term in corpus.posting_oracle.keys() {
            let query = InvertedQuery::Term(term.clone());
            let df = reader
                .query(&query, &mut InvertedIndexStats::default())?
                .len();
            *frequencies.entry(term.clone()).or_default() += df;
        }
    }
    ensure!(
        (docs, postings) == (corpus.rows, corpus.postings),
        ".inv coverage mismatch: {docs} docs, {postings} postings"
    );
    ensure!(
        frequencies == corpus.posting_oracle,
        ".inv workload term frequency mismatch"
    );
    Ok(())
}

struct Layout {
    dictionary: DictLayout,
    policy: PostingPolicy,
    stats: IndexStats,
    build_ms: f64,
    probes: [ProbeStats; 4],
}

#[derive(Default)]
struct ProbeStats {
    ns: f64,
    samples: usize,
}

#[derive(Serialize)]
struct Sample {
    dataset: &'static str,
    layout: String,
    policy: String,
    sstables: usize,
    corpus_rows: usize,
    corpus_unique_terms: usize,
    corpus_postings: u64,
    fst_bytes: u64,
    dct_bytes: u64,
    pst_bytes: u64,
    total_inv_bytes: u64,
    bits_per_posting: f64,
    encode_ms: f64,
    tag: String,
    tier_terms: u64,
    tier_term_share: f64,
    tier_postings: u64,
    tier_posting_share: f64,
    tier_bytes: u64,
    warm_samples: usize,
    mean_warm_lookup_ns: Option<f64>,
}

pub fn run(
    source: &Path,
    work: &Path,
    corpus: &Corpus,
    output: &mut csv::Writer<fs::File>,
) -> Result<()> {
    fs::create_dir(work)?;
    let sidecars = sidecars(source)?;
    let mut layouts = Vec::new();
    for dictionary in [DictLayout::DirectFst, DictLayout::BlockFst] {
        for policy in [
            PostingPolicy::PureRoaring,
            PostingPolicy::InlineRoaring,
            PostingPolicy::Hybrid3Tier,
        ] {
            layouts.push(Layout {
                dictionary,
                policy,
                stats: IndexStats::default(),
                build_ms: 0.0,
                probes: Default::default(),
            });
        }
    }
    let path = work.join("variant.inv");
    let mut component_terms = 0;
    for file in &sidecars {
        let source = IndexReader::open(file)?;
        let mut terms = Vec::new();
        source.visit_terms(|term, _| terms.push(term.to_owned()))?;
        component_terms += terms.len() as u64;
        // Decode once outside the timers. Each variant gets the exact same
        // SSTable-local term/ordinal pairs and uses the engine's own encoder.
        let postings = terms
            .into_iter()
            .map(|term| {
                let query = InvertedQuery::Term(term.clone());
                Ok((
                    term,
                    source.query(&query, &mut InvertedIndexStats::default())?,
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        for layout in &mut layouts {
            let started = Instant::now();
            let mut builder = IndexBuilder::default();
            for (term, ids) in &postings {
                for id in ids {
                    // IDs increase within each term's posting list.
                    builder.add(id, |emit| emit(term));
                }
            }
            let stats = builder.write(
                &path,
                source.docs,
                layout.dictionary,
                layout.policy,
                source.roaring_threshold,
            )?;
            layout.build_ms += ms(started.elapsed());
            if (layout.dictionary, layout.policy) == (source.layout, source.policy) {
                ensure!(
                    stats == source.stats,
                    "ablation did not reproduce source index stats"
                );
            }
            layout.stats.fst_bytes += stats.fst_bytes;
            layout.stats.dct_bytes += stats.dct_bytes;
            layout.stats.pst_bytes += stats.pst_bytes;
            layout.stats.total_inv_bytes += stats.total_inv_bytes;
            for (
                total,
                TierStats {
                    terms,
                    postings,
                    bytes,
                },
            ) in layout.stats.tiers.iter_mut().zip(stats.tiers)
            {
                total.terms += terms;
                total.postings += postings;
                total.bytes += bytes;
            }
            let reader = IndexReader::open(&path)?;
            measure(&reader, &mut layout.probes, &postings)?;
            drop(reader);
            fs::remove_file(&path)?;
        }
    }
    for layout in layouts {
        let stats = layout.stats;
        ensure!(
            stats.tiers.iter().map(|tier| tier.terms).sum::<u64>() == component_terms,
            "ablation term count mismatch"
        );
        ensure!(
            stats.tiers.iter().map(|tier| tier.postings).sum::<u64>() == corpus.postings,
            "ablation posting count mismatch"
        );
        for (tag, (tier, probe)) in stats.tiers.into_iter().zip(layout.probes).enumerate() {
            ensure!(
                (tier.terms == 0) == (probe.samples == 0),
                "ablation lookup tier coverage"
            );
            output.serialize(Sample {
                dataset: "bgl",
                layout: format!("{:?}", layout.dictionary),
                policy: format!("{:?}", layout.policy),
                sstables: sidecars.len(),
                corpus_rows: corpus.rows,
                corpus_unique_terms: corpus.unique_terms,
                corpus_postings: corpus.postings,
                fst_bytes: stats.fst_bytes,
                dct_bytes: stats.dct_bytes,
                pst_bytes: stats.pst_bytes,
                total_inv_bytes: stats.total_inv_bytes,
                bits_per_posting: 8.0 * stats.total_inv_bytes as f64 / corpus.postings as f64,
                encode_ms: layout.build_ms,
                tag: format!("0b{tag:02b}"),
                tier_terms: tier.terms,
                tier_term_share: tier.terms as f64 / component_terms as f64,
                tier_postings: tier.postings,
                tier_posting_share: tier.postings as f64 / corpus.postings as f64,
                tier_bytes: tier.bytes,
                warm_samples: probe.samples,
                mean_warm_lookup_ns: (probe.samples != 0).then(|| probe.ns / probe.samples as f64),
            })?;
        }
    }
    output.flush()?;
    eprintln!(
        "BGL ablation: six variants on {} settled SSTables, {} postings each",
        sidecars.len(),
        corpus.postings
    );
    Ok(())
}

fn measure(
    reader: &IndexReader,
    totals: &mut [ProbeStats; 4],
    expected: &BTreeMap<String, roaring::RoaringBitmap>,
) -> Result<()> {
    let mut probes: [Vec<(u64, String)>; 4] = Default::default();
    reader.visit_terms(|term, descriptor| {
        let rank = term.bytes().fold(0xcbf29ce484222325u64, |rank, byte| {
            (rank ^ u64::from(byte)).wrapping_mul(0x100000001b3)
        });
        let tier = &mut probes[(descriptor & 3) as usize];
        let slot = tier
            .partition_point(|(other_rank, other)| (*other_rank, other.as_str()) < (rank, term));
        if slot < PROBES_PER_TIER {
            tier.insert(slot, (rank, term.to_owned()));
            tier.truncate(PROBES_PER_TIER);
        }
    })?;
    for (terms, total) in probes.into_iter().zip(totals) {
        for (_, term) in terms {
            let reference = &expected[&term];
            let query = InvertedQuery::Term(term);
            let lookup = || reader.query(&query, &mut InvertedIndexStats::default());
            let first = lookup()?;
            ensure!(
                reference == &first,
                "ablation posting content mismatch: {query:?}"
            );
            for _ in 0..REPEATS {
                let started = Instant::now();
                let actual = black_box(lookup()?);
                total.ns += started.elapsed().as_secs_f64() * 1e9;
                total.samples += 1;
                ensure!(actual == first, "ablation unstable result: {query:?}");
            }
        }
    }
    Ok(())
}
