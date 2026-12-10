use std::fmt::Write as _;
use std::fs::{self, File};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use datafusion::common::ScalarValue;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use lsm_engine::schemaless::{
    Document, JsonValue, SnapshotMode, SnapshotStore, SnapshotStoreStats, Table,
};
use lsm_table::{LiveSchemalessTableProvider, create_schemaless_session};
use serde::Serialize;
use tokio::runtime::Runtime;

use super::{
    Anchors, BGL_CUTOFF, Corpus, Input, Prepared, Query, Settings, Storage, execute, miss,
    open_local, options, point_field, point_where, select, sql_plan, time_field, window_where,
};
use crate::stage612::{percentiles, workers};
use crate::stage614::runtime;
use crate::{Result, cache};

const READERS: usize = 4;
const QUERIES: usize = 4;

#[derive(Clone, Copy)]
enum Predicate<'a> {
    Point(&'a str),
    Range(i64, i64),
    RecentError,
}

impl Predicate<'_> {
    fn sql(self, corpus: Corpus) -> String {
        let expr = match self {
            Self::Point(point) => point_where(corpus, point),
            Self::Range(center, width) => window_where(corpus, center, width),
            Self::RecentError => format!(
                "json_has_token(_doc, '$.message', 'error') AND json_get_i64(_doc, '$.timestamp') >= {BGL_CUTOFF}"
            ),
        };
        select("", &expr)
    }

    fn matches(self, corpus: Corpus, doc: &JsonValue) -> bool {
        let time = || match doc.field(time_field(corpus)) {
            Some(JsonValue::Int64(value)) => Some(*value),
            _ => None,
        };
        match self {
            Self::Point(point) => {
                matches!(doc.field(point_field(corpus)), Some(JsonValue::Str(value)) if value == point)
            }
            Self::Range(center, width) => {
                let start = center.saturating_sub(width / 2);
                time()
                    .is_some_and(|value| (start..=start.saturating_add(width - 1)).contains(&value))
            }
            Self::RecentError => {
                time().is_some_and(|value| value >= BGL_CUTOFF)
                    && matches!(doc.field("message"), Some(JsonValue::Str(text)) if text.split(|ch: char| !ch.is_ascii_alphanumeric()).any(|token| token.eq_ignore_ascii_case("error")))
            }
        }
    }
}

struct Workload<'a> {
    input: &'a Input,
    anchor: &'a Anchors,
    predicates: [Predicate<'a>; QUERIES],
    settings: Settings,
    initial: [i64; QUERIES],
    keys: Vec<u64>,
    previous: Vec<Option<JsonValue>>,
}

impl Workload<'_> {
    fn changes(
        &self,
        generation: usize,
        prior: &mut [Option<JsonValue>],
        counts: &mut [i64; QUERIES],
    ) -> Vec<Document> {
        let corpus = self.input.corpus;
        let batch = self.settings.batch;
        let mut changes = Vec::with_capacity(batch);
        for (index, previous) in prior.iter_mut().enumerate() {
            let insert = index % 3 == 2;
            let key = if insert {
                (self.input.rows + (generation - 1) * batch + index) as u64
            } else {
                self.keys[index]
            };
            let value = (!(index % 3 == 1 && generation.is_multiple_of(2))).then(|| {
                let phase = (generation + index) % 5;
                let point = if phase <= 1 {
                    self.anchor.point.as_str()
                } else {
                    "stage10-live-mutation"
                };
                let center = if corpus == Corpus::Bgl && phase == 0 {
                    BGL_CUTOFF
                } else {
                    self.anchor.time
                };
                let time = center.saturating_add(phase as i64 * 200);
                let mut fields = vec![
                    (
                        point_field(corpus).to_owned(),
                        JsonValue::Str(point.to_owned()),
                    ),
                    (time_field(corpus).to_owned(), JsonValue::Int64(time)),
                ];
                let text = if phase.is_multiple_of(2) {
                    "disk error example"
                } else {
                    "normal update"
                };
                if corpus == Corpus::Bgl {
                    fields.push(("message".to_owned(), JsonValue::Str(text.to_owned())));
                } else {
                    fields.push((
                        "commit".to_owned(),
                        JsonValue::Object(vec![(
                            "record".to_owned(),
                            JsonValue::Object(vec![(
                                "text".to_owned(),
                                JsonValue::Str(text.to_owned()),
                            )]),
                        )]),
                    ));
                }
                JsonValue::Object(fields)
            });
            for (count, predicate) in counts.iter_mut().zip(self.predicates) {
                let matches = |doc: &JsonValue| predicate.matches(corpus, doc);
                let old = !insert && previous.as_ref().is_some_and(matches);
                let new = value.as_ref().is_some_and(matches);
                *count += i64::from(new) - i64::from(old);
            }
            if !insert {
                *previous = value.clone();
            }
            changes.push(Document {
                key: key.to_be_bytes().to_vec(),
                seq: generation as u64,
                value,
            });
        }
        changes
    }
}

struct Observation {
    generation: usize,
    query: usize,
    count: i64,
    measured_ms: Option<f64>,
}

struct Writes {
    generations: Vec<[i64; QUERIES]>,
    commits: Vec<f64>,
    stats: SnapshotStoreStats,
}

enum Worker {
    Reader(Vec<Observation>),
    Writer(Writes),
}

#[derive(Serialize)]
struct LiveRow {
    corpus: &'static str,
    engine: &'static str,
    readers: usize,
    writers: usize,
    seconds: f64,
    read_qps: f64,
    read_p50_ms: f64,
    read_p95_ms: f64,
    write_ops_per_s: f64,
    commit_p50_ms: f64,
    verified_reads: usize,
    exact_parity: bool,
}

fn count(result: &[ScalarValue]) -> Result<i64> {
    match result {
        [ScalarValue::Int64(Some(count))] => Ok(*count),
        _ => Err("Stage 10 live count had an unexpected result type".into()),
    }
}

type LivePlans = (SessionContext, Vec<Arc<dyn ExecutionPlan>>);

fn write(
    store: &Mutex<Option<SnapshotStore>>,
    work: &Workload<'_>,
    deadline: Instant,
) -> Result<Worker> {
    let mut store = store.lock().unwrap().take().unwrap();
    let mut generations = vec![work.initial];
    let mut counts = work.initial;
    let mut previous = work.previous.clone();
    let mut commits = Vec::new();
    while Instant::now() < deadline {
        let generation = generations.len();
        let changes = work.changes(generation, &mut previous, &mut counts);
        let before = Instant::now();
        if store.commit(changes)? != generation {
            return Err("Stage 10 live writer generation diverged from oracle".into());
        }
        let end = Instant::now();
        generations.push(counts);
        if end <= deadline {
            commits.push((end - before).as_secs_f64() * 1000.0);
        }
    }
    let stats = store.finish()?;
    Ok(Worker::Writer(Writes {
        generations,
        commits,
        stats,
    }))
}

fn read(
    rt: &Runtime,
    (session, plans): &LivePlans,
    client: usize,
    deadline: Instant,
) -> Result<Worker> {
    let mut observations = Vec::new();
    let mut query = client;
    while Instant::now() < deadline {
        let before = Instant::now();
        let (result, _, generation) = rt.block_on(execute(session, &plans[query]))?;
        let end = Instant::now();
        observations.push(Observation {
            generation: generation.ok_or("Stage 10 live reader did not pin a generation")?,
            query,
            count: count(&result)?,
            measured_ms: (end <= deadline).then(|| (end - before).as_secs_f64() * 1000.0),
        });
        query = (query + 1) % QUERIES;
    }
    Ok(Worker::Reader(observations))
}

fn verify(
    records: Vec<Worker>,
    work: &Workload<'_>,
    engine: &'static str,
) -> Result<(LiveRow, Writes)> {
    let mut writer = None;
    let mut observed = Vec::new();
    for record in records {
        match record {
            Worker::Reader(reads) => observed.extend(reads),
            Worker::Writer(writes) => writer = Some(writes),
        }
    }
    let mut writer = writer.ok_or("missing Stage 10 live writer")?;
    if writer.stats.compactions == 0
        || writer.commits.is_empty()
        || !observed.iter().any(|record| record.generation > 0)
    {
        return Err(format!(
            "Stage 10 {engine} did not exercise live writes and background compaction"
        )
        .into());
    }
    let mut latencies = Vec::new();
    for read in &observed {
        if writer
            .generations
            .get(read.generation)
            .map(|counts| counts[read.query])
            != Some(read.count)
        {
            return Err(format!(
                "Stage 10 {engine} live parity failed at generation {} for query {}",
                read.generation, read.query
            )
            .into());
        }
        latencies.extend(read.measured_ms);
    }
    if latencies.is_empty() {
        return Err(format!(
            "Stage 10 {engine} did not complete a read inside the measurement window"
        )
        .into());
    }
    let seconds = work.settings.duration.as_secs_f64();
    let [read_p50_ms, read_p95_ms, _] = percentiles(&mut latencies);
    let [commit_p50_ms, ..] = percentiles(&mut writer.commits);
    let row = LiveRow {
        corpus: work.input.corpus.name(),
        engine,
        readers: READERS,
        writers: 1,
        seconds,
        read_qps: latencies.len() as f64 / seconds,
        read_p50_ms,
        read_p95_ms,
        write_ops_per_s: (writer.commits.len() * work.settings.batch) as f64 / seconds,
        commit_p50_ms,
        verified_reads: observed.len(),
        exact_parity: true,
    };
    Ok((row, writer))
}

fn storm(
    path: &Path,
    run: &Path,
    work: &Workload<'_>,
    sql: &[String],
    filters: bool,
) -> Result<(LiveRow, Writes)> {
    let engine = if filters {
        "ASTRSC05-MOW-LeafFilter-SQL"
    } else {
        "ASTRSC05-MOW-ZoneMap-SQL"
    };
    let root = run.join(format!(
        "{}-live-{}",
        work.input.corpus.name(),
        u8::from(filters)
    ));
    fs::create_dir(&root)?;
    let pages = cache();
    let base = open_local(path, filters, Arc::clone(&pages))?;
    let store = SnapshotStore::open_with_mode(
        root,
        base,
        pages,
        options(work.input.corpus, work.settings, filters, true),
        work.settings.batch * 2,
        Some(2),
        SnapshotMode::Mow,
    )?;
    let rt = runtime(READERS)?;
    let latest = store.live();
    let readers = (0..READERS)
        .map(|_| {
            let session = create_schemaless_session(1, true);
            session.register_table(
                "events",
                Arc::new(LiveSchemalessTableProvider::new(latest.clone())),
            )?;
            let plans = sql
                .iter()
                .map(|sql| sql_plan(&rt, &session, sql))
                .collect::<Result<_>>()?;
            Ok((session, plans))
        })
        .collect::<Result<Vec<LivePlans>>>()?;
    let store = Mutex::new(Some(store));
    let records = workers(READERS + 1, work.settings.duration, |index, deadline| {
        if let Some(reader) = readers.get(index) {
            read(&rt, reader, index, deadline)
        } else {
            write(&store, work, deadline)
        }
    })?;
    verify(records, work, engine)
}

pub(super) fn measure(
    input: &Input,
    path: &Path,
    run: &Path,
    anchor: &Anchors,
    settings: Settings,
    out: &mut csv::Writer<File>,
    report: &mut String,
) -> Result<()> {
    let predicates = [
        Predicate::Point(&anchor.point),
        Predicate::Range(anchor.time, 500),
        Predicate::Point(miss(input.corpus)),
        if input.corpus == Corpus::Bgl {
            Predicate::RecentError
        } else {
            Predicate::Range(anchor.time, 5_000)
        },
    ];
    let statements: Vec<_> = predicates
        .iter()
        .map(|predicate| predicate.sql(input.corpus))
        .collect();
    let query = Query {
        id: "live-oracle-base",
        statements,
        remote: false,
    };
    let rt = runtime(1)?;
    let baseline = Prepared::new(&rt, &Storage::Local(path), false, 1, &query)?;
    let mut initial = [0; QUERIES];
    for (slot, (result, _)) in initial.iter_mut().zip(baseline.run(&rt)?) {
        *slot = count(&result)?;
    }
    let table = Table::open_without_filters(path, Some(cache()))?;
    let keys: Vec<_> = (0..settings.batch)
        .map(|i| (i * input.rows / settings.batch) as u64)
        .collect();
    let previous = keys
        .iter()
        .map(|key| table.get_document(&key.to_be_bytes()))
        .collect::<lsm_engine::Result<_>>()?;
    drop((table, baseline, rt));
    let work = Workload {
        input,
        anchor,
        predicates,
        settings,
        initial,
        keys,
        previous,
    };
    for filters in [false, true] {
        let (row, writes) = storm(path, run, &work, &query.statements, filters)?;
        if writes.stats.flushes == 0 {
            return Err("Stage 10 live experiment produced no flushes".into());
        }
        writeln!(
            report,
            "- {} {} verified {} reads across {} committed generations, with {} flushes and {} background compactions.",
            input.corpus.name(),
            row.engine,
            row.verified_reads,
            writes.generations.len() - 1,
            writes.stats.flushes,
            writes.stats.compactions
        )?;
        out.serialize(row)?;
        out.flush()?;
    }
    Ok(())
}
