//! Stage 4 measurements on independent copies of the same settled version.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use datafusion::prelude::{SessionConfig, SessionContext};
use lsm_engine::inverted::IndexReader;
use lsm_engine::{DictLayout, InvertedIndexStats, InvertedQuery, PostingPolicy};
use lsm_jsonbench::{
    BlueskyDataset, BlueskyRow, BlueskyTableProvider, bluesky_inverted_config, register_json_udf,
    tokenize_post,
};
use serde::Serialize;
use serde_json::{Value, json};

use crate::workload::Manifest;
use crate::{
    REPEATS, Result, ScanMetrics, copy_database, ms, query_rows, read_json, verify_live,
    write_result,
};

const CONFIGS: [(DictLayout, PostingPolicy); 6] = [
    (DictLayout::BlockFst, PostingPolicy::Hybrid3Tier),
    (DictLayout::DirectFst, PostingPolicy::Hybrid3Tier),
    (DictLayout::DirectFst, PostingPolicy::PureRoaring),
    (DictLayout::DirectFst, PostingPolicy::InlineRoaring),
    (DictLayout::BlockFst, PostingPolicy::PureRoaring),
    (DictLayout::BlockFst, PostingPolicy::InlineRoaring),
];
const THRESHOLD: u32 = 2048;
const LOOKUPS_PER_TIER: usize = 8;

#[derive(Default)]
struct Frequency {
    df: u32,
    last_row: u32,
    recent: bool,
}

#[derive(Default, Serialize)]
struct Corpus {
    live_rows: u32,
    tokenized_rows: u32,
    unique_terms: usize,
    postings: u64,
    terms_by_df: [u64; 4],
    postings_by_df: [u64; 4],
}

#[derive(Default, Serialize)]
struct Lookup {
    samples: usize,
    cold_ns: f64,
    warm_ns: f64,
}

#[derive(Default, Serialize)]
struct Ablation {
    components: usize,
    fst_bytes: u64,
    dct_bytes: u64,
    pst_bytes: u64,
    total_inv_bytes: u64,
    terms_by_tag: [u64; 4],
    postings_by_tag: [u64; 4],
    bytes_by_tag: [u64; 4],
    build_ms: f64,
    bits_per_posting: f64,
    lookup_by_df: [Lookup; 4],
}

struct Probe {
    term: String,
    df: u64,
    rank: u64,
}

#[derive(Default)]
struct Reference {
    probes: BTreeMap<PathBuf, [Vec<Probe>; 4]>,
    all_medium: BTreeSet<String>,
    dense: Option<String>,
    medium_with_dense: BTreeSet<String>,
}

#[derive(Serialize)]
struct Query {
    id: &'static str,
    terms: Vec<String>,
    document_frequencies: Vec<u32>,
    any: bool,
    min_time: Option<i64>,
    count_only: bool,
    sql: String,
    exact_sql: String,
    rows: usize,
    length_sum: i64,
    #[serde(skip)]
    keys: Vec<String>,
}

#[derive(Serialize)]
struct Sample {
    elapsed_ms: f64,
    rows: usize,
    length_sum: i64,
    average: Option<f64>,
    metrics: ScanMetrics,
}

pub(crate) async fn run(root: &Path, output: &Path) -> Result<()> {
    let manifest: Manifest = read_json(&root.join("manifest.json"))?;
    if (
        manifest.events,
        manifest.historical_edits,
        manifest.historical_deletes,
        manifest.live,
    ) != (1_000_000, 37_500, 12_500, 943_687)
    {
        return Err("unexpected Bluesky 1M input manifest".into());
    }
    fs::create_dir(output)?;
    let src = root.join("lsm-htap-single");
    let base = output.join("pax");
    copy_database(&src, &base)?;
    let baseline = BlueskyDataset::open(&base, false)?;
    verify_live(root, &baseline, manifest.live)?;
    baseline.close()?;
    let min_time = manifest.native_max_us - 30_000_000;
    let (corpus, frequencies) = frequencies(root, min_time)?;
    if corpus.live_rows as usize != manifest.live {
        return Err("live-model row count mismatch".into());
    }
    let mut reference = Reference::default();
    let mut table = Vec::new();
    let mut hybrids = Vec::new();
    for (layout, policy) in CONFIGS {
        let label = format!("{layout:?}-{policy:?}");
        let path = output.join(&label);
        copy_database(&base, &path)?;
        let mut config = bluesky_inverted_config();
        config.layout = layout;
        config.policy = policy;
        config.roaring_threshold = THRESHOLD;
        let mut dataset = BlueskyDataset::open_with_inverted(&path, false, Some(config.clone()))?;
        let started = Instant::now();
        let indexes = dataset.backfill_inverted_indexes()?;
        let build_ms = ms(started.elapsed());
        dataset.close()?;
        let files = sidecars(&path)?;
        if files.len() != indexes.len() || files.is_empty() {
            return Err("ablation must index every settled component".into());
        }
        if reference.probes.is_empty() {
            reference = select_probes(&path, &files, &frequencies)?;
        }
        if files.iter().ne(reference.probes.keys()) {
            return Err("ablation components differ across layouts".into());
        }
        let mut row = Ablation {
            build_ms,
            components: indexes.len(),
            ..Ablation::default()
        };
        for index in indexes {
            row.fst_bytes += index.fst_bytes;
            row.dct_bytes += index.dct_bytes;
            row.pst_bytes += index.pst_bytes;
            row.total_inv_bytes += index.total_inv_bytes;
            for (i, tier) in index.tiers.iter().enumerate() {
                row.terms_by_tag[i] += tier.terms;
                row.postings_by_tag[i] += tier.postings;
                row.bytes_by_tag[i] += tier.bytes;
            }
        }
        let postings = row.postings_by_tag.iter().sum::<u64>();
        if postings != corpus.postings {
            return Err(format!(
                "{label}: {postings} indexed postings vs {} in live model",
                corpus.postings
            )
            .into());
        }
        row.bits_per_posting = 8.0 * row.total_inv_bytes as f64 / postings as f64;
        measure_probes(&path, &reference, &mut row.lookup_by_df)?;
        eprintln!(
            "Stage 4 {label}: {} bytes, {:.1} ms build",
            row.total_inv_bytes, row.build_ms
        );
        table.push(
            json!({ "layout": layout_name(layout), "policy": policy_name(policy), "metrics": row }),
        );
        if policy == PostingPolicy::Hybrid3Tier {
            hybrids.push((label, path, config));
        }
    }

    let mut queries = select_queries(&frequencies, &reference, min_time)?;
    drop(frequencies);
    load_expected(root, &mut queries)?;
    write_result(
        &output.join("expected-keys.json"),
        &queries
            .iter()
            .map(|q| (q.id, &q.keys))
            .collect::<BTreeMap<_, _>>(),
    )?;
    let mut sql = Vec::new();
    for (engine, path, config) in hybrids {
        sql.extend(measure_sql(&engine, path, Some(config), &queries).await?);
    }
    sql.extend(measure_sql("PAX-no-inv", base, None, &queries).await?);
    write_result(
        &output.join("rust.json"),
        &json!({
            "corpus": corpus, "events": manifest.events, "edits": manifest.historical_edits,
            "deletes": manifest.historical_deletes, "t1": manifest.native_max_us,
            "ablation": table, "queries": queries, "sql": sql,
            "datafusion_target_partitions": 1, "datafusion_worker_threads": 1,
        }),
    )
}

fn layout_name(layout: DictLayout) -> &'static str {
    match layout {
        DictLayout::DirectFst => "DirectFst",
        DictLayout::BlockFst => "BlockFst",
    }
}

fn policy_name(policy: PostingPolicy) -> &'static str {
    match policy {
        PostingPolicy::Hybrid3Tier => "Hybrid3Tier",
        PostingPolicy::InlineRoaring => "InlineRoaring",
        PostingPolicy::PureRoaring => "PureRoaring",
    }
}

fn frequencies(root: &Path, min_time: i64) -> Result<(Corpus, HashMap<String, Frequency>)> {
    let mut reads = csv::Reader::from_path(root.join("live-model.csv"))?;
    let mut corpus = Corpus::default();
    let mut terms: HashMap<String, Frequency> = HashMap::new();
    for row in reads.deserialize::<BlueskyRow>() {
        let row = row?;
        corpus.live_rows += 1;
        let mut has_token = false;
        tokenize_post(&row.raw_json, &mut |token| {
            has_token = true;
            let frequency = if let Some(value) = terms.get_mut(token) {
                value
            } else {
                terms.entry(token.to_owned()).or_default()
            };
            if frequency.last_row != corpus.live_rows {
                frequency.last_row = corpus.live_rows;
                frequency.df += 1;
                frequency.recent |= row.time_us >= min_time;
            }
        });
        corpus.tokenized_rows += u32::from(has_token);
    }
    corpus.unique_terms = terms.len();
    for freq in terms.values() {
        let tier = match freq.df {
            1 => 0,
            2 => 1,
            3..=THRESHOLD => 2,
            _ => 3,
        };
        corpus.terms_by_df[tier] += 1;
        corpus.postings_by_df[tier] += u64::from(freq.df);
        corpus.postings += u64::from(freq.df);
    }
    Ok((corpus, terms))
}

fn sidecars(path: &Path) -> Result<BTreeSet<PathBuf>> {
    let mut result = BTreeSet::new();
    for entry in fs::read_dir(path.join("primary"))? {
        let name = PathBuf::from(entry?.file_name());
        if name.extension().is_some_and(|ext| ext == "inv") {
            result.insert(name);
        }
    }
    Ok(result)
}

fn select_probes(
    path: &Path,
    files: &BTreeSet<PathBuf>,
    terms: &HashMap<String, Frequency>,
) -> Result<Reference> {
    let mut reference = Reference::default();
    let mut dense: Option<(u32, String)> = None;
    for name in files {
        let reader = IndexReader::open(&path.join("primary").join(name))?;
        let mut candidates: [Vec<Probe>; 4] = Default::default();
        reader.visit_terms(|term, descriptor| {
            let tier = (descriptor & 3) as usize;
            if tier == 2 {
                reference.all_medium.insert(term.to_owned());
            }
            if tier == 3
                && let Some(freq) = terms.get(term)
                && freq.df > 5_000
                && dense.as_ref().is_none_or(|(df, best)| {
                    freq.df > *df || (freq.df == *df && term < best.as_str())
                })
            {
                dense = Some((freq.df, term.to_owned()));
            }
            // Stable FNV-1a ranks distribute the probes across each dictionary.
            let rank = term.bytes().fold(0xcbf29ce484222325u64, |rank, byte| {
                (rank ^ u64::from(byte)).wrapping_mul(0x100000001b3)
            });
            let bucket = &mut candidates[tier];
            let slot =
                bucket.partition_point(|probe| (probe.rank, probe.term.as_str()) < (rank, term));
            if slot < LOOKUPS_PER_TIER {
                bucket.insert(
                    slot,
                    Probe {
                        term: term.to_owned(),
                        rank,
                        df: 0,
                    },
                );
                bucket.truncate(LOOKUPS_PER_TIER);
            }
        })?;
        for probe in candidates.iter_mut().flatten() {
            let query = InvertedQuery::Term(probe.term.clone());
            probe.df = reader
                .query(&query, &mut InvertedIndexStats::default())?
                .len();
        }
        reference.probes.insert(name.clone(), candidates);
    }

    let (_, dense) = dense.ok_or("no dense token with a Roaring component")?;
    let dense_query = InvertedQuery::Term(dense.clone());
    for name in files {
        let reader = IndexReader::open(&path.join("primary").join(name))?;
        if reader
            .descriptor(&dense, &mut InvertedIndexStats::default())?
            .is_none_or(|descriptor| descriptor & 3 != 3)
        {
            continue;
        }
        let docs = reader.query(&dense_query, &mut InvertedIndexStats::default())?;
        let mut possible = Vec::new();
        reader.visit_terms(|term, descriptor| {
            if descriptor & 3 == 2 && medium(terms.get(term)) {
                possible.push(term.to_owned());
            }
        })?;
        for term in possible {
            let posting = reader.query(
                &InvertedQuery::Term(term.clone()),
                &mut InvertedIndexStats::default(),
            )?;
            if !docs.is_disjoint(&posting) {
                reference.medium_with_dense.insert(term);
            }
        }
    }
    reference.dense = Some(dense);
    Ok(reference)
}

fn medium(frequency: Option<&Frequency>) -> bool {
    frequency.is_some_and(|f| (100..=500).contains(&f.df) && f.recent)
}

fn measure_probes(path: &Path, reference: &Reference, totals: &mut [Lookup; 4]) -> Result<()> {
    for (name, probes) in &reference.probes {
        let reader = IndexReader::open(&path.join("primary").join(name))?;
        for (total, probes) in totals.iter_mut().zip(probes) {
            for probe in probes {
                let query = InvertedQuery::Term(probe.term.clone());
                let mut stats = InvertedIndexStats::default();
                let started = Instant::now();
                let cold = black_box(reader.query(&query, &mut stats)?);
                total.cold_ns += started.elapsed().as_secs_f64() * 1e9;
                let started = Instant::now();
                let warm = black_box(reader.query(&query, &mut stats)?);
                total.warm_ns += started.elapsed().as_secs_f64() * 1e9;
                if cold != warm || cold.len() != probe.df {
                    return Err(format!("posting probe mismatch for {}", probe.term).into());
                }
                total.samples += 1;
            }
        }
    }
    for totals in totals {
        if totals.samples == 0 {
            return Err("ablation has an unmeasured posting tier".into());
        }
        totals.cold_ns /= totals.samples as f64;
        totals.warm_ns /= totals.samples as f64;
    }
    Ok(())
}

fn select_queries(
    frequencies: &HashMap<String, Frequency>,
    reference: &Reference,
    min_time: i64,
) -> Result<Vec<Query>> {
    let rare = frequencies
        .iter()
        .filter(|(_, freq)| freq.df == 2)
        .map(|(term, _)| term)
        .min()
        .ok_or("no corpus pair token")?;
    let med = reference
        .all_medium
        .iter()
        .find(|term| medium(frequencies.get(*term)))
        .ok_or("no medium token with a FOR-Delta component and recent match")?;
    let med2 = reference
        .medium_with_dense
        .iter()
        .find(|term| *term != med)
        .ok_or("no second medium token with a same-component Roaring intersection")?;
    let dense = reference.dense.as_ref().unwrap();
    Ok([
        ("FTQ1", vec![rare.clone()], false, None, false),
        ("FTQ2", vec![med.clone()], false, None, false),
        ("FTQ3", vec![dense.clone()], false, None, true),
        (
            "FTQ4",
            vec![dense.clone(), med2.clone()],
            false,
            None,
            false,
        ),
        (
            "FTQ5",
            vec![med.clone(), med2.clone()],
            true,
            Some(min_time),
            false,
        ),
    ]
    .into_iter()
    .map(|(id, terms, any, min_time, count_only)| {
        let predicate = predicate(&terms, any, min_time);
        Query {
            id,
            document_frequencies: terms.iter().map(|term| frequencies[term].df).collect(),
            terms,
            any,
            min_time,
            count_only,
            sql: format!(
                "SELECT COUNT(*){} FROM bluesky WHERE {predicate}",
                if count_only {
                    ""
                } else {
                    ", AVG(LENGTH(raw_json))"
                }
            ),
            exact_sql: format!(
                "SELECT COUNT(*), SUM(LENGTH(raw_json)) FROM bluesky WHERE {predicate}"
            ),
            rows: 0,
            length_sum: 0,
            keys: Vec::new(),
        }
    })
    .collect())
}

fn predicate(terms: &[String], any: bool, min_time: Option<i64>) -> String {
    let text = terms
        .iter()
        .map(|term| format!("has_token(raw_json, '{term}')"))
        .collect::<Vec<_>>()
        .join(if any { " OR " } else { " AND " });
    min_time.map_or_else(
        || text.clone(),
        |min| format!("({text}) AND time_us >= {min}"),
    )
}

fn load_expected(root: &Path, queries: &mut [Query]) -> Result<()> {
    for row in csv::Reader::from_path(root.join("live-model.csv"))?.deserialize::<BlueskyRow>() {
        let row = row?;
        let mut found = [0u8; 5];
        tokenize_post(&row.raw_json, &mut |token| {
            for (index, query) in queries.iter().enumerate() {
                for (term, expected) in query.terms.iter().enumerate() {
                    if expected == token {
                        found[index] |= 1 << term;
                    }
                }
            }
        });
        for (query, found) in queries.iter_mut().zip(found) {
            if query.min_time.is_none_or(|min| row.time_us >= min)
                && if query.any {
                    found != 0
                } else {
                    found == (1 << query.terms.len()) - 1
                }
            {
                query.rows += 1;
                query.length_sum += row.raw_json.chars().count() as i64;
                query.keys.push(row.pk.clone());
            }
        }
    }
    for query in queries {
        query.keys.sort_unstable();
        if query.keys.is_empty() {
            return Err(format!("{} empty workload", query.id).into());
        }
    }
    Ok(())
}

async fn measure_sql(
    engine: &str,
    path: PathBuf,
    index: Option<lsm_engine::InvertedIndexConfig>,
    queries: &[Query],
) -> Result<Vec<Value>> {
    let dataset = Arc::new(BlueskyDataset::open_with_inverted(
        path,
        false,
        index.clone(),
    )?);
    let context = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    context.register_table(
        "bluesky",
        Arc::new(BlueskyTableProvider::new(Arc::clone(&dataset))),
    )?;
    register_json_udf(&context);
    let mut results = Vec::new();
    for query in queries {
        let mut samples = Vec::new();
        for _ in 0..REPEATS {
            dataset.clear_block_caches();
            let cold = query_rows(&context, &query.sql).await?;
            let warm = query_rows(&context, &query.sql).await?;
            for (phase, (rows, elapsed_ms, metrics)) in [("cold", cold), ("warm", warm)] {
                let (exact, _, _) = query_rows(&context, &query.exact_sql).await?;
                let expected = vec![vec![json!(query.rows), json!(query.length_sum)]];
                if exact != expected || rows[0][0] != expected[0][0] {
                    return Err(format!(
                        "{engine} {} {phase}: expected {expected:?}, got {rows:?} / {exact:?}",
                        query.id
                    )
                    .into());
                }
                let average = rows[0].get(1).and_then(Value::as_f64);
                if let Some(average) = average
                    && (average - query.length_sum as f64 / query.rows as f64).abs() > 1e-9
                {
                    return Err(format!("{engine} {} AVG mismatch", query.id).into());
                }
                if index.is_some() {
                    check_metrics(query.id, &metrics)?;
                }
                let sample = Sample {
                    elapsed_ms,
                    rows: query.rows,
                    length_sum: query.length_sum,
                    average,
                    metrics,
                };
                samples.push(json!({ "phase": phase, "sample": sample }));
            }
        }
        let clause = predicate(&query.terms, query.any, query.min_time);
        let (keys, _, _) = query_rows(
            &context,
            &format!("SELECT pk FROM bluesky WHERE {clause} ORDER BY pk"),
        )
        .await?;
        if !keys
            .iter()
            .map(|row| row[0].as_str())
            .eq(query.keys.iter().map(|s| Some(s.as_str())))
        {
            return Err(format!("{engine} {} row identities mismatch", query.id).into());
        }
        let (plan, _, _) = query_rows(&context, &format!("EXPLAIN ANALYZE {}", query.sql)).await?;
        let plan = plan
            .iter()
            .filter_map(|row| row.last().and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
        let expected_exec = if index.is_some() {
            "BlueskyInvertedIndexExec"
        } else {
            "BlueskyColumnarScanExec"
        };
        if !plan.contains(expected_exec) {
            return Err(format!("{engine} {} missing {expected_exec} in {plan}", query.id).into());
        }
        eprintln!(
            "Stage 4 {engine} {}: {} rows, sum {}",
            query.id, query.rows, query.length_sum
        );
        results.push(json!({ "engine": engine, "id": query.id, "samples": samples, "plan": plan }));
    }
    drop(context);
    Arc::try_unwrap(dataset)
        .map_err(|_| "SQL context retained the dataset")?
        .close()?;
    Ok(results)
}

fn check_metrics(id: &str, metrics: &ScanMetrics) -> Result<()> {
    let get = |name| metrics.get(name).copied().unwrap_or(0);
    let valid = match id {
        "FTQ1" => get("inline_hits") > 0 && metrics.get("pst_bytes_read") == Some(&0),
        "FTQ2" => get("for_delta_hits") > 0,
        "FTQ3" => {
            get("roaring_hits") > 0
                && metrics.get("raw_json_bytes_read") == Some(&0)
                && metrics.get("primary_column_bytes_read") == Some(&0)
        }
        "FTQ4" => get("roaring_hits") > 0 && get("for_delta_hits") > 0,
        "FTQ5" => get("components_pruned") > 0,
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(format!("{id} unexpected scan metrics: {metrics:?}").into())
    }
}
