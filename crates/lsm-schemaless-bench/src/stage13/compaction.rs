use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

use lsm_engine::schemaless::{
    ComponentSnapshot, Document, JsonValue, SchemalessCompactionPolicy, SnapshotMode,
    SnapshotStore, Table,
};
use lsm_table::{LiveSchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use serde_json::{Value, json};

use super::{
    Record, Scale, Zipf, build_table, options, point_field, random, sql_string, time_field,
};
use crate::query::Answer;
use crate::stage8::{Corpus, execute_sql, sql_plan};
use crate::stage612::percentiles;
use crate::stage614::runtime;
use crate::{Result, cache, elapsed};

const READERS: usize = 4;

struct Shape {
    name: &'static str,
    update: usize,
    insert: usize,
    skew: bool,
}

#[derive(Clone, Copy)]
struct Version {
    seq: u64,
    source: Option<usize>,
}

struct Mutation {
    key: u64,
    version: Version,
}

struct Features {
    group: Option<String>,
    recent_nonempty: bool,
    has_token: bool,
    point: bool,
}

impl Features {
    fn new(record: &Record, corpus: Corpus, lower: i64, needle: &str, token: &str) -> Result<Self> {
        let doc: Value = serde_json::from_str(&record.raw)?;
        let (group, text) = if corpus == Corpus::Bluesky {
            (
                doc.pointer("/commit/collection").and_then(Value::as_str),
                doc.pointer("/commit/record/text").and_then(Value::as_str),
            )
        } else {
            (doc["clientip"].as_str(), doc["request"].as_str())
        };
        let text = text.unwrap_or_default();
        Ok(Self {
            group: group.map(str::to_owned),
            recent_nonempty: record.time.is_some_and(|time| time >= lower) && !text.is_empty(),
            has_token: text
                .split(|ch: char| !ch.is_ascii_alphanumeric())
                .any(|word| word.eq_ignore_ascii_case(token)),
            point: record.point.as_deref() == Some(needle),
        })
    }
}

#[derive(Default)]
struct Oracle {
    groups: BTreeMap<Option<String>, i64>,
    counts: [i64; 3],
}

impl Oracle {
    fn apply(&mut self, features: &Features, delta: i64) {
        *self.groups.entry(features.group.clone()).or_default() += delta;
        for (counter, flag) in self.counts.iter_mut().zip([
            features.recent_nonempty,
            features.has_token,
            features.point,
        ]) {
            *counter += i64::from(flag) * delta;
        }
    }

    fn answers(&self) -> Vec<Answer> {
        std::iter::once(
            self.groups
                .iter()
                .filter(|&(_, count)| *count != 0)
                .map(|(group, count)| vec![json!(group), json!(count)])
                .collect(),
        )
        .chain(self.counts.iter().map(|count| vec![vec![json!(count)]]))
        .collect()
    }
}

struct Workload {
    statements: [String; 4],
    batches: Vec<Vec<Mutation>>,
    answers: Vec<Vec<Answer>>,
    model: Vec<Version>,
    batch_size: usize,
}

impl Workload {
    fn prepare(
        corpus: Corpus,
        records: &[Record],
        base: usize,
        batch_size: usize,
        commits: usize,
        shape: &Shape,
    ) -> Result<Self> {
        let lower = records[base / 2..base]
            .iter()
            .find_map(|doc| doc.time)
            .ok_or("missing Stage 13 timestamp")?;
        let needle = records[base / 4..base]
            .iter()
            .find_map(|doc| doc.point.as_deref())
            .ok_or("missing Stage 13 point value")?;
        let (group, text, token) = if corpus == Corpus::Bluesky {
            ("commit.collection", "commit.record.text", "the")
        } else {
            ("clientip", "request", "get")
        };
        let statements = [
            format!(
                "SELECT json_get_str(_doc, '$.{group}') AS g, count(*) FROM events GROUP BY 1 ORDER BY 1 NULLS FIRST"
            ),
            format!(
                "SELECT count(*) FROM events WHERE json_get_i64(_doc, '$.{}') >= {lower} AND json_get_str(_doc, '$.{text}') <> ''",
                time_field(corpus)
            ),
            format!(
                "SELECT count(*) FROM events WHERE json_has_token(_doc, '$.{text}', '{}')",
                token
            ),
            format!(
                "SELECT count(*) FROM events WHERE json_get_str(_doc, '$.{}') = {}",
                point_field(corpus),
                sql_string(needle)
            ),
        ];
        let features = records[..base + commits * batch_size]
            .iter()
            .map(|record| Features::new(record, corpus, lower, needle, token))
            .collect::<Result<Vec<_>>>()?;
        let mut oracle = Oracle::default();
        let mut model: Vec<_> = (0..base)
            .map(|source| {
                oracle.apply(&features[source], 1);
                Version {
                    seq: 1,
                    source: Some(source),
                }
            })
            .collect();
        let mut answers = vec![oracle.answers()];
        let mut batches = Vec::new();
        let mut seed = 17;
        let zipf = Zipf::new(base, 1.15);
        let mut seq = 1;
        for commit in 0..commits {
            let updates = batch_size * shape.update / 1000;
            let inserts = batch_size * shape.insert / 1000;
            let mut operations: Vec<_> = (0..batch_size)
                .map(|i| {
                    if i < updates {
                        0
                    } else if i < updates + inserts {
                        1
                    } else {
                        2
                    }
                })
                .collect();
            for end in (1..operations.len()).rev() {
                operations.swap(end, random(&mut seed) as usize % (end + 1));
            }
            let mut batch = Vec::with_capacity(batch_size);
            for (i, op) in operations.into_iter().enumerate() {
                seq += 1;
                let source = (op != 2).then_some(base + commit * batch_size + i);
                let key = if op == 1 {
                    model.len()
                } else {
                    loop {
                        let key = if shape.skew {
                            zipf.sample(&mut seed)
                        } else {
                            random(&mut seed) as usize % base
                        };
                        if model[key].source.is_some() {
                            break key;
                        }
                    }
                };
                let version = Version { seq, source };
                if let Some(old) = model.get_mut(key) {
                    if let Some(source) = old.source {
                        oracle.apply(&features[source], -1);
                    }
                    *old = version;
                } else {
                    model.push(version);
                }
                if let Some(source) = source {
                    oracle.apply(&features[source], 1);
                }
                batch.push(Mutation {
                    key: key as u64,
                    version,
                });
            }
            answers.push(oracle.answers());
            batches.push(batch);
        }
        Ok(Self {
            statements,
            batches,
            batch_size,
            answers,
            model,
        })
    }

    fn verify(&self, snapshot: &ComponentSnapshot, records: &[Record]) -> Result<()> {
        let docs = snapshot.with_stack(|stack| stack.assemble_all())?;
        if docs.len() != self.model.len() {
            return Err(format!(
                "snapshot generation {} has {} winners, expected {}",
                snapshot.generation,
                docs.len(),
                self.model.len()
            )
            .into());
        }
        for (index, (actual, expected)) in docs.iter().zip(&self.model).enumerate() {
            if actual.key != (index as u64).to_be_bytes() || actual.seq != expected.seq {
                return Err(format!("incorrect snapshot version for key {index}").into());
            }
            match (&actual.value, expected.source) {
                (None, None) => {}
                (Some(actual), Some(source)) => {
                    let expected = JsonValue::parse(&records[source].raw)?;
                    if *actual != expected
                        && serde_json::from_str::<Value>(&actual.to_json()?)?
                            != serde_json::from_str::<Value>(&records[source].raw)?
                    {
                        return Err(format!("incorrect snapshot document for key {index}").into());
                    }
                }
                _ => return Err(format!("incorrect snapshot liveness for key {index}").into()),
            }
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct CompactionRow {
    workload: &'static str,
    policy: &'static str,
    commits: usize,
    mutations: usize,
    logical_commit_bytes: u64,
    flushed_bytes: u64,
    compacted_bytes: u64,
    write_amp: f64,
    compactions: usize,
    peak_disk_runs: usize,
    final_disk_runs: usize,
    write_ops_per_sec: f64,
    commit_p50_ms: f64,
    commit_p95_ms: f64,
    sql_read_qps: f64,
    sql_read_p50_ms: f64,
    sql_read_p95_ms: f64,
    confiscated_after_bytes: usize,
    reopen_parity: bool,
    exact_parity: bool,
}

fn measure(
    root: &Path,
    base: Arc<Table>,
    options: lsm_engine::schemaless::TableOptions,
    policy: SchemalessCompactionPolicy,
    workload: &Workload,
    records: &[Record],
    names: (&'static str, &'static str),
) -> Result<CompactionRow> {
    fs::create_dir(root)?;
    let block_cache = cache();
    let mut store = SnapshotStore::open_with_policy(
        root,
        Arc::clone(&base),
        Arc::clone(&block_cache),
        options.clone(),
        workload.batch_size,
        Some(policy),
        SnapshotMode::Mow,
    )?;
    let live = store.live();
    let rt = runtime(8)?;
    let sessions = (0..READERS)
        .map(|_| {
            let session = create_schemaless_session(1, true);
            session.register_table(
                "events",
                Arc::new(LiveSchemalessTableProvider::new(Arc::clone(&live))),
            )?;
            let plans = workload
                .statements
                .iter()
                .map(|sql| sql_plan(&rt, &session, sql))
                .collect::<Result<Vec<_>>>()?;
            Ok((session, plans))
        })
        .collect::<Result<Vec<_>>>()?;
    let done = AtomicBool::new(false);
    let barrier = Barrier::new(READERS + 1);
    let mut write_latencies = Vec::new();
    let (write_seconds, read_seconds, mut read_latencies) = thread::scope(|scope| -> Result<_> {
        let readers: Vec<_> = sessions.into_iter().enumerate().map(|(reader, (session, plans))| {
            let (rt, done, barrier) = (&rt, &done, &barrier);
            scope.spawn(move || -> std::result::Result<_, String> {
                barrier.wait();
                let start = Instant::now();
                let mut elapsed_ms = Vec::new();
                while !done.load(Ordering::Acquire) || elapsed_ms.len() < plans.len() {
                    let index = (reader + elapsed_ms.len()) % plans.len();
                    let now = Instant::now();
                    let (actual, _, generation) = rt.block_on(execute_sql(&session, &plans[index])).map_err(|err| err.to_string())?;
                    elapsed_ms.push(elapsed(now));
                    let generation = generation.ok_or("missing live snapshot generation")?;
                    if actual != workload.answers[generation][index] {
                        return Err(format!("{} generation {generation} SQL parity failure in query {} ({} rows versus {})",
                            names.0, index, actual.len(), workload.answers[generation][index].len()));
                    }
                }
                Ok((elapsed_ms, start.elapsed().as_secs_f64()))
            })
        }).collect();
        barrier.wait();
        let start = Instant::now();
        let result = (|| -> Result<()> {
            for batch in &workload.batches {
                let documents = batch
                    .iter()
                    .map(|mutation| match mutation.version.source {
                        Some(source) => records[source].doc(mutation.key, mutation.version.seq),
                        None => Ok(Document {
                            key: mutation.key.to_be_bytes().to_vec(),
                            seq: mutation.version.seq,
                            value: None,
                        }),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let now = Instant::now();
                store.commit(documents)?;
                write_latencies.push(elapsed(now));
            }
            Ok(())
        })();
        let write_seconds = start.elapsed().as_secs_f64();
        done.store(true, Ordering::Release);
        let mut reads = Vec::new();
        let mut read_seconds: f64 = 0.0;
        for reader in readers {
            let (samples, seconds) = reader.join().map_err(|_| "Stage 13 reader panicked")??;
            reads.extend(samples);
            read_seconds = read_seconds.max(seconds);
        }
        result?;
        Ok((write_seconds, read_seconds, reads))
    })?;
    let stats = store.finish()?;
    workload.verify(&live.snapshot(), records)?;
    let reopened = SnapshotStore::open_with_policy(
        root,
        base,
        block_cache,
        options,
        workload.batch_size,
        Some(policy),
        SnapshotMode::Mow,
    )?;
    workload.verify(&reopened.live().snapshot(), records)?;
    if reopened.finish()?.confiscated_after_bytes != 0 || stats.confiscated_after_bytes != 0 {
        return Err("Stage 13 compaction left confiscated cache bytes".into());
    }
    let [commit_p50_ms, commit_p95_ms, _] = percentiles(&mut write_latencies);
    let [sql_read_p50_ms, sql_read_p95_ms, _] = percentiles(&mut read_latencies);
    let commits = workload.batches.len();
    let mutations = commits * workload.batch_size;
    Ok(CompactionRow {
        workload: names.0,
        policy: names.1,
        commits,
        mutations,
        logical_commit_bytes: stats.logical_commit_bytes,
        flushed_bytes: stats.flushed_bytes,
        compacted_bytes: stats.compacted_bytes,
        write_amp: stats.write_amplification(),
        compactions: stats.compactions,
        peak_disk_runs: stats.peak_disk_runs,
        final_disk_runs: stats.final_disk_runs,
        write_ops_per_sec: mutations as f64 / write_seconds,
        commit_p50_ms,
        commit_p95_ms,
        sql_read_qps: read_latencies.len() as f64 / read_seconds,
        sql_read_p50_ms,
        sql_read_p95_ms,
        confiscated_after_bytes: stats.confiscated_after_bytes,
        reopen_parity: true,
        exact_parity: true,
    })
}

pub(super) fn run(
    root: &Path,
    corpus: Corpus,
    records: &[Record],
    scale: Scale,
    csv: &mut csv::Writer<File>,
) -> Result<()> {
    let (base, batch, commits) = if scale.quick {
        (800, 40, 30)
    } else if corpus == Corpus::Bluesky {
        (200_000, 1_000, 48)
    } else {
        (400_000, 2_000, 48)
    };
    let shapes: &[Shape] = if corpus == Corpus::Bluesky {
        &[
            Shape {
                name: "bluesky_zipf_htap",
                update: 600,
                insert: 300,
                skew: true,
            },
            Shape {
                name: "bluesky_uniform_htap",
                update: 500,
                insert: 375,
                skew: false,
            },
        ]
    } else {
        &[Shape {
            name: "httplogs_append_htap",
            update: 80,
            insert: 900,
            skew: false,
        }]
    };
    let options = options(corpus, scale.leaf, true);
    let path = root.join("base.amax");
    build_table(&path, options.clone(), 0, 0..base, records)?;
    for shape in shapes {
        let workload = Workload::prepare(corpus, records, base, batch, commits, shape)?;
        for (name, policy) in [
            (
                "leveling",
                SchemalessCompactionPolicy::Leveling { l0_trigger: 4 },
            ),
            (
                "dostoevsky_lazy",
                SchemalessCompactionPolicy::LazyLeveling {
                    runs_per_level: 3,
                    max_levels: 3,
                },
            ),
            (
                "binomial_k6",
                SchemalessCompactionPolicy::Binomial { max_components: 6 },
            ),
        ] {
            let table = Arc::new(Table::open(&path, Some(cache()))?);
            let directory = root.join(format!("{}-{name}", shape.name));
            let row = measure(
                &directory,
                table,
                options.clone(),
                policy,
                &workload,
                records,
                (shape.name, name),
            )?;
            println!(
                "{} {name}: {} compactions, WA {:.2}",
                shape.name, row.compactions, row.write_amp
            );
            csv.serialize(row)?;
        }
    }
    Ok(())
}
