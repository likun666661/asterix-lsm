use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use ::tantivy::{IndexReader, IndexWriter, Searcher, query::Query as Search};
use datafusion::{physical_plan::ExecutionPlan, prelude::SessionContext};
use lsm_engine::schemaless::{
    ComponentSnapshot, Document, JsonValue, LeafFilterSpec, LiveComponentStack,
    PersistentFilterKind, SnapshotMode, SnapshotStore, Table, TableBitmap, TableOptions,
    TableWriter, VariantTag,
};
use lsm_table::{LiveSchemalessTableProvider, SchemalessTableProvider, create_schemaless_session};
use tokio::runtime::Runtime;

use super::workload::{self, Batch, Corpus, Field, Kind, Query};
use super::{
    THREADS, native,
    tantivy::{self, TextIndex},
};
use crate::{
    Result, cache,
    query::Answer,
    stage8::{execute_sql, sql_plan},
};

#[derive(Clone, Copy)]
pub(crate) enum Engine {
    Sql,
    Native,
    Multi,
    Single,
}

impl Engine {
    pub const ALL: [Self; 4] = [Self::Sql, Self::Native, Self::Multi, Self::Single];
    pub const LIVE: [Self; 3] = [Self::Sql, Self::Native, Self::Multi];

    pub fn name(self, live: bool) -> &'static str {
        match (self, live) {
            (Self::Sql, false) => "ASTRSC05-Unified-SQL",
            (Self::Native, false) => "ASTRSC05-Unified-Native",
            (Self::Sql, true) => "ASTRSC05-Unified-MOW-SQL",
            (Self::Native, true) => "ASTRSC05-Unified-MOW-Native",
            (Self::Multi, _) => "Tantivy-0.27.0-Tokenized-MultiSeg",
            (Self::Single, _) => "Tantivy-0.27.0-Tokenized-1Seg",
        }
    }

    pub fn path(self, run: &Path, corpus: Corpus) -> PathBuf {
        run.join(corpus.name()).join(match self {
            Self::Sql | Self::Native => "unified.amax",
            Self::Multi => "tantivy-multi",
            Self::Single => "tantivy-single",
        })
    }
}

pub(crate) fn options(corpus: Corpus, leaf_rows: usize) -> TableOptions {
    TableOptions {
        max_leaf_rows: leaf_rows,
        leaf_filters: vec![
            LeafFilterSpec {
                path: Field::Time.steps(corpus),
                value_type: VariantTag::Int64,
                kind: PersistentFilterKind::Snarf,
                bits_per_key: 14.0,
            },
            LeafFilterSpec {
                path: Field::Point.steps(corpus),
                value_type: VariantTag::Str,
                kind: PersistentFilterKind::BlockedBloom,
                bits_per_key: 12.0,
            },
        ],
        ..corpus.stage8().options(true)
    }
}

pub(crate) fn document(pk: &str, seq: usize, doc: Option<&serde_json::Value>) -> Result<Document> {
    Ok(Document {
        key: pk.as_bytes().to_vec(),
        seq: seq as u64,
        value: doc
            .map(|doc| JsonValue::parse(&doc.to_string()))
            .transpose()?,
    })
}

pub(crate) fn build_amax(
    run: &Path,
    path: &Path,
    corpus: Corpus,
    rows: usize,
    leaf_rows: usize,
) -> Result<()> {
    build_amax_with_options(run, path, corpus, rows, options(corpus, leaf_rows))
}

pub(crate) fn build_amax_with_options(
    run: &Path,
    path: &Path,
    corpus: Corpus,
    rows: usize,
    options: TableOptions,
) -> Result<()> {
    let mut builder = AmaxBuilder::new(path, options)?;
    let count = workload::visit(run, corpus, |_, row| builder.add(row))?;
    if rows != count {
        return Err("wrong AMAX document count".into());
    }
    builder.finish()
}

pub(crate) struct AmaxBuilder {
    writer: TableWriter,
    docs: Vec<Document>,
    limit: usize,
}

impl AmaxBuilder {
    pub(crate) fn new(path: &Path, options: TableOptions) -> Result<Self> {
        let limit = options.max_leaf_rows * THREADS;
        Ok(Self {
            writer: TableWriter::create_with_options(path, options)?,
            docs: Vec::with_capacity(limit),
            limit,
        })
    }

    pub(crate) fn add(&mut self, row: workload::InputRow) -> Result<()> {
        self.docs.push(document(&row.pk, 0, Some(&row.doc))?);
        if self.docs.len() == self.limit {
            self.writer.append_parallel(&self.docs, THREADS)?;
            self.docs.clear();
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<()> {
        self.writer.append_parallel(&self.docs, THREADS)?;
        self.writer.finish()?;
        Ok(())
    }
}

type Plans = Vec<Vec<Arc<dyn ExecutionPlan>>>;
struct SqlReader {
    session: SessionContext,
    plans: Plans,
    pin: Option<Arc<LiveComponentStack>>,
}

impl SqlReader {
    fn open(
        source: &Source,
        corpus: Corpus,
        queries: &[Query],
        threads: usize,
        rt: &Runtime,
    ) -> Result<Self> {
        let session = create_schemaless_session(threads, true);
        let pin = match source {
            Source::Settled(table) => {
                session.register_table(
                    "events",
                    Arc::new(SchemalessTableProvider::new(Arc::clone(table))),
                )?;
                None
            }
            Source::Mow(live) => {
                let pin = Arc::new(LiveComponentStack::new(live.snapshot()));
                session.register_table(
                    "events",
                    Arc::new(LiveSchemalessTableProvider::new(Arc::clone(&pin))),
                )?;
                Some(pin)
            }
            Source::Text(..) => unreachable!("SQL source"),
        };
        let plans = queries
            .iter()
            .map(|query| {
                query
                    .statements
                    .iter()
                    .map(|stmt| sql_plan(rt, &session, &stmt.sql(corpus)))
                    .collect()
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            session,
            plans,
            pin,
        })
    }
}

#[derive(Clone)]
pub(crate) enum Source {
    Settled(Arc<Table>),
    Mow(Arc<LiveComponentStack>),
    Text(Arc<TextIndex>, Arc<RwLock<(usize, Searcher)>>),
}

impl Source {
    pub fn settled(engine: Engine, run: &Path, corpus: Corpus, threads: usize) -> Result<Self> {
        let path = engine.path(run, corpus);
        Ok(match engine {
            Engine::Sql | Engine::Native => {
                Self::Settled(Arc::new(Table::open(&path, Some(cache()))?))
            }
            Engine::Multi | Engine::Single => {
                let index = Arc::new(TextIndex::open(&path, corpus, threads)?);
                let searcher = index.reader()?.searcher();
                Self::Text(index, Arc::new(RwLock::new((0, searcher))))
            }
        })
    }

    pub fn live(
        engine: Engine,
        run: &Path,
        root: &Path,
        corpus: Corpus,
        leaf_rows: usize,
    ) -> Result<(Self, Writer)> {
        let base = engine.path(run, corpus);
        if matches!(engine, Engine::Multi) {
            tantivy::copy_for_live(&base, root)?;
            Self::text_writer(TextIndex::open(root, corpus, 1)?, 1)
        } else {
            fs::create_dir(root)?;
            let cache = cache();
            let base = Arc::new(Table::open(base, Some(Arc::clone(&cache)))?);
            let store = SnapshotStore::open_with_mode(
                root,
                base,
                cache,
                options(corpus, leaf_rows),
                leaf_rows,
                Some(4),
                SnapshotMode::Mow,
            )?;
            Ok((Self::Mow(store.live()), Writer::Mow(Box::new(store))))
        }
    }

    pub(crate) fn text(index: TextIndex, generation: usize) -> Result<Self> {
        let searcher = index.reader()?.searcher();
        Ok(Self::Text(
            Arc::new(index),
            Arc::new(RwLock::new((generation, searcher))),
        ))
    }

    pub(crate) fn text_writer(index: TextIndex, threads: usize) -> Result<(Self, Writer)> {
        let index = Arc::new(index);
        let writer = index.writer(threads, true)?;
        let reader = index.reader()?;
        let latest = Arc::new(RwLock::new((0, reader.searcher())));
        Ok((
            Self::Text(Arc::clone(&index), Arc::clone(&latest)),
            Writer::Text {
                index,
                writer: Box::new(writer),
                reader,
                latest,
            },
        ))
    }

    pub fn generation_and_rows(&self) -> Result<(usize, usize)> {
        match self {
            Self::Mow(live) => {
                let snapshot = live.snapshot();
                Ok((
                    snapshot.generation,
                    snapshot.with_stack(|stack| stack.live_row_count())?,
                ))
            }
            Self::Text(_, latest) => {
                let pinned = latest.read().unwrap();
                Ok((pinned.0, pinned.1.num_docs() as usize))
            }
            Self::Settled(_) => unreachable!("not a live source"),
        }
    }
}

pub(crate) struct Reader(ReaderKind);

enum ReaderKind {
    Sql(Source, Box<SqlReader>),
    Native(
        Source,
        Option<Box<ComponentSnapshot>>,
        Vec<Vec<native::Plan>>,
        usize,
    ),
    Text(Source, Vec<Vec<Box<dyn Search>>>),
}

impl Reader {
    pub fn prepare(
        engine: Engine,
        source: Source,
        corpus: Corpus,
        queries: &[Query],
        threads: usize,
        rt: &Runtime,
    ) -> Result<Self> {
        Ok(Self(match engine {
            Engine::Sql => {
                let sql = SqlReader::open(&source, corpus, queries, threads, rt)?;
                ReaderKind::Sql(source, Box::new(sql))
            }
            Engine::Native => {
                let static_snapshot = match &source {
                    Source::Settled(table) => Some(Box::new(ComponentSnapshot {
                        generation: 0,
                        mem: None,
                        tables: vec![Arc::clone(table)],
                        mow_bitmaps: Some(vec![Arc::new(TableBitmap::new(table))]),
                    })),
                    _ => None,
                };
                let plans = queries
                    .iter()
                    .map(|query| {
                        query
                            .statements
                            .iter()
                            .map(|stmt| native::Plan::new(corpus, stmt))
                            .collect()
                    })
                    .collect();
                ReaderKind::Native(source, static_snapshot, plans, threads)
            }
            Engine::Multi | Engine::Single => {
                let Source::Text(index, _) = &source else {
                    unreachable!("Tantivy source")
                };
                let plans = queries
                    .iter()
                    .map(|query| {
                        query
                            .statements
                            .iter()
                            .map(|stmt| index.prepare(stmt))
                            .collect()
                    })
                    .collect();
                ReaderKind::Text(source, plans)
            }
        }))
    }

    pub fn execute(
        &self,
        query_index: usize,
        query: &Query,
        rt: &Runtime,
    ) -> Result<(usize, Vec<Answer>)> {
        match &self.0 {
            ReaderKind::Sql(source, sql) => {
                let generation = match source {
                    Source::Mow(live) => {
                        let snapshot = live.snapshot();
                        let generation = snapshot.generation;
                        sql.pin.as_ref().unwrap().publish(snapshot);
                        Some(generation)
                    }
                    _ => None,
                };
                let answers = sql.plans[query_index]
                    .iter()
                    .map(|plan| {
                        let (answer, _, found) = rt.block_on(execute_sql(&sql.session, plan))?;
                        if found != generation {
                            return Err(format!(
                                "SQL scan generation {found:?}, pinned {generation:?}"
                            )
                            .into());
                        }
                        Ok(answer)
                    })
                    .collect::<Result<_>>()?;
                Ok((generation.unwrap_or(0), answers))
            }
            ReaderKind::Native(source, settled, plans, threads) => {
                let pinned;
                let snapshot = match source {
                    Source::Mow(live) => {
                        pinned = live.snapshot();
                        &pinned
                    }
                    _ => settled.as_deref().unwrap(),
                };
                Ok((
                    snapshot.generation,
                    plans[query_index]
                        .iter()
                        .map(|plan| native::execute(snapshot, plan, *threads))
                        .collect::<Result<_>>()?,
                ))
            }
            ReaderKind::Text(source, plans) => {
                let Source::Text(_, latest) = source else {
                    unreachable!("Tantivy source")
                };
                let (generation, searcher) = latest.read().unwrap().clone();
                Ok((
                    generation,
                    query
                        .statements
                        .iter()
                        .zip(&plans[query_index])
                        .map(|(stmt, plan)| tantivy::execute(&searcher, plan.as_ref(), stmt))
                        .collect::<Result<_>>()?,
                ))
            }
        }
    }
}

pub(crate) enum Writer {
    Mow(Box<SnapshotStore>),
    Text {
        index: Arc<TextIndex>,
        writer: Box<IndexWriter>,
        reader: IndexReader,
        latest: Arc<RwLock<(usize, Searcher)>>,
    },
}

impl Writer {
    pub fn commit(&mut self, batch: &Batch) -> Result<()> {
        match self {
            Self::Mow(store) => {
                let docs = batch
                    .ops
                    .iter()
                    .map(|op| document(&op.pk, batch.generation, op.doc.as_ref()))
                    .collect::<Result<_>>()?;
                if store.commit(docs)? != batch.generation {
                    return Err("MOW commit generation mismatch".into());
                }
            }
            Self::Text {
                index,
                writer,
                reader,
                latest,
            } => {
                for op in &batch.ops {
                    if op.op != Kind::Insert {
                        index.delete(writer, &op.pk);
                    }
                    if let Some(doc) = &op.doc {
                        index.add(writer, &op.pk, doc.clone())?;
                    }
                }
                writer.commit()?;
                reader.reload()?;
                *latest.write().unwrap() = (batch.generation, reader.searcher());
            }
        }
        Ok(())
    }

    pub fn finish(self) -> Result<()> {
        match self {
            Self::Mow(store) => {
                store.finish()?;
            }
            Self::Text {
                writer,
                reader,
                latest,
                ..
            } => {
                drop((reader, latest));
                writer.wait_merging_threads()?;
            }
        }
        Ok(())
    }
}
