use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use lsm_logbench::corpus::Dataset;
use serde::Serialize;
use serde_json::{Value, json};

use crate::{
    LIVE, Result,
    query::{Answer, THRESHOLD},
    stage612::{
        mixed::{BATCH, Commit, Ledger, Mutation},
        oracle::Corpus,
        random_index,
    },
    stage613::{BGL_WINDOW, HTTP_WINDOW},
    stage615::relational::COLLECTIONS,
};

pub(crate) type Answers = BTreeMap<&'static str, Answer>;

pub(super) const A_BATCHES: usize = 64;
pub(super) const C_BATCHES: usize = 40;
pub(super) const POST: &str = "app.bsky.feed.post";

#[derive(Serialize)]
pub(crate) struct Replay {
    pub batches: Vec<Commit>,
    pub generations: Vec<Answers>,
    pub base_docs: usize,
    pub growth: usize,
}

impl Replay {
    pub fn docs(&self, generation: usize) -> usize {
        self.base_docs + self.growth * generation
    }
}

pub(super) fn top_k<T: Ord + Default + Copy + Serialize>(
    counts: &BTreeMap<Option<String>, T>,
) -> Answer {
    let compare = |(a, a_count): &(&Option<String>, &T), (b, b_count): &(&Option<String>, &T)| {
        b_count
            .cmp(a_count)
            .then(a.is_none().cmp(&b.is_none()))
            .then(a.cmp(b))
    };
    let mut entries: Vec<_> = counts.iter().filter(|&(_, n)| *n != T::default()).collect();
    if entries.len() > 10 {
        entries.select_nth_unstable_by(10, compare);
        entries.truncate(10);
    }
    entries.sort_unstable_by(compare);
    entries
        .into_iter()
        .map(|(did, n)| vec![json!(did), json!(n)])
        .collect()
}

#[derive(Default)]
struct BlueskyExtra {
    posters: BTreeMap<Option<String>, i64>,
    categories: BTreeMap<&'static str, (i64, i64)>,
}

impl BlueskyExtra {
    fn apply(&mut self, doc: &Value, sign: i64) {
        if !doc["time_us"]
            .as_i64()
            .is_some_and(|time| time >= THRESHOLD)
        {
            return;
        }
        let collection = doc["commit"]["collection"].as_str();
        if collection == Some(POST) {
            let did = doc["did"].as_str().map(str::to_owned);
            *self.posters.entry(did).or_default() += sign;
        }
        if let Some((_, category, weight)) = COLLECTIONS
            .iter()
            .find(|(key, _, _)| Some(*key) == collection)
        {
            let (count, sum) = self.categories.entry(category).or_default();
            *count += sign;
            *sum += sign * weight;
        }
    }

    fn answers(&self, common: &[Answer; 4]) -> Answers {
        let mut weighted: Vec<_> = self
            .categories
            .iter()
            .filter(|(_, (n, _))| *n != 0)
            .collect();
        weighted.sort_unstable_by_key(|(category, (_, sum))| (std::cmp::Reverse(*sum), *category));
        let join = weighted
            .into_iter()
            .map(|(category, (count, sum))| vec![json!(category), json!(count), json!(sum)])
            .collect();
        let mut answers = Answers::from([("SQ8", top_k(&self.posters)), ("RQ1", join)]);
        answers.extend(
            ["SQ1", "SQ3", "SQ6", "SQ7"]
                .into_iter()
                .zip(common.iter().cloned()),
        );
        answers
    }
}

pub(crate) fn bluesky(source: &Path, batch_count: usize) -> Result<(Replay, bool)> {
    let corpus = Corpus::load(source)?;
    let mut ledger = Ledger::new(&corpus);
    let mut extra = BlueskyExtra::default();
    for row in &corpus.live {
        extra.apply(&serde_json::from_str(&row.raw)?, 1);
    }
    let mut generations = vec![extra.answers(&ledger.expected[0])];
    let mut batches = Vec::new();
    for _ in 0..batch_count {
        let batch = ledger.next()?;
        for op in &batch.ops {
            let old = ledger
                .changed
                .get(&op.pk)
                .map(Option::as_deref)
                .unwrap_or_else(|| {
                    corpus
                        .live
                        .binary_search_by(|row| row.pk.cmp(&op.pk))
                        .ok()
                        .map(|index| corpus.live[index].raw.as_str())
                });
            if let Some(raw) = old {
                extra.apply(&serde_json::from_str(raw)?, -1);
            }
            if let Some(raw) = &op.raw {
                extra.apply(&serde_json::from_str(raw)?, 1);
            }
        }
        // Stage 6.12's independent document ledger covers the common mix.
        ledger.record(batch.clone())?;
        generations.push(extra.answers(ledger.expected.last().unwrap()));
        batches.push(batch);
    }
    Ok((
        Replay {
            batches,
            generations,
            base_docs: LIVE,
            growth: 250,
        },
        corpus.indexed_subject,
    ))
}

#[derive(Default)]
struct Logs {
    status: BTreeMap<i64, (i64, i64)>,
    recent_bytes: (i64, i64),
    levels: BTreeMap<String, i64>,
    recent_levels: BTreeMap<String, i64>,
    fatal_components: BTreeMap<String, i64>,
}

impl Logs {
    fn apply(&mut self, dataset: Dataset, doc: &Value, sign: i64) {
        match dataset {
            Dataset::HttpLogs => {
                let status = doc["status"].as_i64().unwrap();
                let size = doc["size"].as_i64().unwrap();
                let apply = |(n, sum): &mut (i64, i64)| {
                    *n += sign;
                    *sum += size * sign;
                };
                apply(self.status.entry(status).or_default());
                if doc["@timestamp"].as_i64().unwrap() >= HTTP_WINDOW {
                    apply(&mut self.recent_bytes);
                }
            }
            Dataset::Bgl => {
                let level = doc["level"].as_str().unwrap();
                *self.levels.entry(level.to_owned()).or_default() += sign;
                if doc["timestamp"].as_i64().unwrap() >= BGL_WINDOW {
                    *self.recent_levels.entry(level.to_owned()).or_default() += sign;
                }
                if level == "FATAL" {
                    let component = doc["component"].as_str().unwrap();
                    *self
                        .fatal_components
                        .entry(component.to_owned())
                        .or_default() += sign;
                }
            }
        }
    }

    fn answers(&self, dataset: Dataset) -> Answers {
        let metric = |(n, sum): (i64, i64)| vec![vec![json!(n), json!(sum)]];
        let groups = |map: &BTreeMap<String, i64>| {
            map.iter()
                .filter(|&(_, n)| *n != 0)
                .map(|(key, n)| vec![json!(key), json!(n)])
                .collect()
        };
        match dataset {
            Dataset::HttpLogs => Answers::from([
                (
                    "HQ1",
                    self.status
                        .iter()
                        .filter(|(_, (n, _))| *n != 0)
                        .map(|(status, (n, sum))| vec![json!(status), json!(n), json!(sum)])
                        .collect(),
                ),
                ("HQ3", metric(self.recent_bytes)),
                ("HQ4", metric(self.status[&404])),
            ]),
            Dataset::Bgl => Answers::from([
                ("BQ1", groups(&self.levels)),
                ("BQ3", groups(&self.recent_levels)),
                ("BQ4", groups(&self.fatal_components)),
            ]),
        }
    }
}

pub(super) fn logs(dataset: Dataset, input: &Path) -> Result<Replay> {
    // Reserve disjoint source rows for updates, append templates and redactions.
    let (updates, inserts, deletes) = (150, 800, 50);
    assert_eq!(updates + inserts + deletes, BATCH);
    let mut random = 0x18e3_c75a_64b1_5da3;
    let mut positions = HashMap::new();
    while positions.len() < C_BATCHES * BATCH {
        let row = random_index(&mut random, dataset.rows());
        let next = positions.len();
        positions.entry(row).or_insert(next);
    }
    let mut sampled = vec![None; positions.len()];
    let mut oracle = Logs::default();
    let mut count = 0;
    let timestamp = match dataset {
        Dataset::HttpLogs => "@timestamp",
        Dataset::Bgl => "timestamp",
    };
    let mut previous = dataset.bounds().0;
    for line in BufReader::new(File::open(input)?).lines() {
        let row: Value = serde_json::from_str(&line?)?;
        let ts = row["doc"][timestamp].as_i64().unwrap();
        assert!(ts >= previous);
        previous = ts;
        oracle.apply(dataset, &row["doc"], 1);
        if let Some(&pos) = positions.get(&count) {
            sampled[pos] = Some(row);
        }
        count += 1;
    }
    assert_eq!((count, previous), (dataset.rows(), dataset.bounds().1));
    let mut batches = Vec::new();
    let mut generations = vec![oracle.answers(dataset)];
    for (batch, chunk) in sampled.chunks_mut(BATCH).enumerate() {
        let mut ops = Vec::with_capacity(BATCH);
        for (offset, row) in chunk.iter_mut().enumerate() {
            let row = row.take().expect("missing sampled log");
            let mut pk = row["pk"].as_str().unwrap().to_owned();
            let mut doc = row["doc"].clone();
            let raw = match offset {
                n if n < updates => {
                    oracle.apply(dataset, &doc, -1);
                    match dataset {
                        Dataset::HttpLogs => {
                            doc["size"] = json!(doc["size"].as_i64().unwrap() + 64);
                            if n % 10 == 0 {
                                doc["status"] = json!(404);
                            }
                        }
                        Dataset::Bgl => {
                            doc["message"] =
                                json!(format!("enriched: {}", doc["message"].as_str().unwrap()));
                            if n % 10 == 0 {
                                doc["level"] = json!("FATAL");
                            }
                        }
                    }
                    oracle.apply(dataset, &doc, 1);
                    Some(serde_json::to_string(&doc)?)
                }
                n if n < updates + inserts => {
                    let ordinal = batch * inserts + n - updates;
                    let ts = dataset.bounds().1 + ordinal as i64 + 1;
                    doc[timestamp] = json!(ts);
                    pk = format!("{ts:012}:{:08}", dataset.rows() + ordinal);
                    oracle.apply(dataset, &doc, 1);
                    Some(serde_json::to_string(&doc)?)
                }
                _ => {
                    oracle.apply(dataset, &doc, -1);
                    None
                }
            };
            ops.push(Mutation { pk, raw });
        }
        batches.push(Commit {
            generation: batch + 1,
            ops,
        });
        generations.push(oracle.answers(dataset));
    }
    Ok(Replay {
        batches,
        generations,
        base_docs: count,
        growth: inserts - deletes,
    })
}
