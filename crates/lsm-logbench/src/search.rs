use std::collections::HashMap;
use std::fs;
use std::ops::Bound;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use tantivy::collector::Count;
use tantivy::query::{
    AllQuery, BooleanQuery, FastFieldRangeQuery, Query as SearchQuery, TermQuery,
};
use tantivy::schema::{
    FAST, Field, IndexRecordOption, STORED, TextFieldIndexing, TextOptions, Value,
};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};
use tantivy::{
    Executor, Index, IndexReader, IndexWriter, ReloadPolicy, Searcher, SegmentReader,
    TantivyDocument, Term, doc,
};

use crate::corpus::{Dataset, Fields, Row};
use crate::token_runs;
use crate::workload::{Answer, Metric, Mode, Query};

const ROW_ID: &str = "row_id";
const TOKENIZER: &str = "ascii-alphanumeric";
const WRITER_BYTES: usize = 64 << 20;

#[derive(Clone, Default)]
pub struct LogTokenizer(Token);

pub struct LogTokenStream<'a, I> {
    runs: I,
    token: &'a mut Token,
}

impl Tokenizer for LogTokenizer {
    type TokenStream<'a> = LogTokenStream<'a, Box<dyn Iterator<Item = (usize, &'a [u8])> + 'a>>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.0.reset();
        LogTokenStream {
            runs: Box::new(token_runs(text.as_bytes())),
            token: &mut self.0,
        }
    }
}

impl<'a, I: Iterator<Item = (usize, &'a [u8])>> TokenStream for LogTokenStream<'_, I> {
    fn advance(&mut self) -> bool {
        let Some((start, run)) = self.runs.next() else {
            return false;
        };
        self.token.offset_from = start;
        self.token.offset_to = start + run.len();
        self.token.position = self.token.position.wrapping_add(1);
        self.token.text.clear();
        self.token
            .text
            .push_str(std::str::from_utf8(run).expect("ASCII token"));
        self.token.text.make_ascii_lowercase();
        true
    }

    fn token(&self) -> &Token {
        self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        self.token
    }
}

pub struct LogIndex {
    index: Index,
    dataset: Dataset,
    fields: [Field; 5],
    row_id: Option<Field>,
}

impl LogIndex {
    pub fn create(path: &Path, dataset: Dataset) -> Result<Self> {
        Self::create_index(path, dataset, false)
    }

    pub fn create_with_row_ids(path: &Path, dataset: Dataset) -> Result<Self> {
        Self::create_index(path, dataset, true)
    }

    fn create_index(path: &Path, dataset: Dataset, row_ids: bool) -> Result<Self> {
        fs::create_dir(path)?;
        let mut schema = tantivy::schema::Schema::builder();
        let [ts, kind, detail, address, text] = dataset.columns();
        schema.add_i64_field(ts, FAST);
        match dataset {
            Dataset::Bgl => {
                schema.add_text_field(kind, TextOptions::default().set_fast("raw"));
                schema.add_text_field(detail, TextOptions::default().set_fast("raw"));
            }
            Dataset::HttpLogs => {
                schema.add_i64_field(kind, FAST);
                schema.add_i64_field(detail, FAST);
            }
        }
        schema.add_text_field(address, STORED);
        schema.add_text_field(
            text,
            TextOptions::default().set_stored().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer(TOKENIZER)
                    .set_index_option(IndexRecordOption::Basic)
                    .set_fieldnorms(false),
            ),
        );
        if row_ids {
            schema.add_u64_field(ROW_ID, FAST);
        }
        let settings = tantivy::IndexSettings {
            docstore_compress_dedicated_thread: false,
            ..Default::default()
        };
        Self::from_index(
            Index::builder()
                .schema(schema.build())
                .settings(settings)
                .create_in_dir(path)?,
            dataset,
        )
    }

    pub fn open(path: &Path, dataset: Dataset) -> Result<Self> {
        Self::from_index(Index::open_in_dir(path)?, dataset)
    }

    fn from_index(mut index: Index, dataset: Dataset) -> Result<Self> {
        index.set_executor(Executor::single_thread());
        index
            .tokenizers()
            .register(TOKENIZER, LogTokenizer::default());
        let schema = index.schema();
        let mut fields = [Field::from_field_id(0); 5];
        for (field, name) in fields.iter_mut().zip(dataset.columns()) {
            *field = schema.get_field(name)?;
        }
        Ok(Self {
            index,
            dataset,
            fields,
            row_id: schema.get_field(ROW_ID).ok(),
        })
    }

    pub fn set_search_threads(&mut self, threads: usize) -> Result<()> {
        if threads <= 1 {
            self.index.set_executor(Executor::single_thread());
        } else {
            self.index.set_multithread_executor(threads)?;
        }
        Ok(())
    }

    pub fn writer(&self) -> Result<IndexWriter> {
        Ok(self.index.writer_with_num_threads(1, WRITER_BYTES)?)
    }

    pub fn append(&self, writer: &IndexWriter, row: &Row) -> Result<()> {
        self.append_document(writer, row, None)
    }

    pub fn append_at(&self, writer: &IndexWriter, id: usize, row: &Row) -> Result<()> {
        let field = self.row_id.context("index has no row_id field")?;
        self.append_document(writer, row, Some((field, id as u64)))
    }

    fn append_document(
        &self,
        writer: &IndexWriter,
        row: &Row,
        id: Option<(Field, u64)>,
    ) -> Result<()> {
        let [ts, group, detail, address, text] = self.fields;
        let mut document =
            doc!(ts => row.ts, address => row.address.as_str(), text => row.text.as_str());
        match &row.fields {
            Fields::Bgl { level, component } => {
                document.add_text(group, level);
                document.add_text(detail, component);
            }
            Fields::Http { status, size } => {
                document.add_i64(group, *status);
                document.add_i64(detail, *size);
            }
        }
        if let Some((field, id)) = id {
            document.add_u64(field, id);
        }
        writer.add_document(document)?;
        Ok(())
    }

    pub fn reader(&self) -> Result<IndexReader> {
        Ok(self
            .index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .doc_store_cache_num_blocks(100)
            .try_into()?)
    }

    pub fn force_merge(&self) -> Result<()> {
        let mut writer = self.writer()?;
        let segments = self.index.searchable_segment_ids()?;
        ensure!(!segments.is_empty(), "cannot merge an empty index");
        if segments.len() > 1 {
            writer.merge(&segments).wait()?;
        }
        writer.garbage_collect_files().wait()?;
        writer.wait_merging_threads()?;
        ensure!(
            self.reader()?.searcher().segment_readers().len() == 1,
            "Tantivy did not settle to one segment"
        );
        Ok(())
    }

    fn query(&self, query: Query) -> Box<dyn SearchQuery> {
        let mut clauses: Vec<Box<dyn SearchQuery>> = query
            .terms
            .iter()
            .map(|term| {
                Box::new(TermQuery::new(
                    Term::from_field_text(self.fields[4], term),
                    IndexRecordOption::Basic,
                )) as Box<dyn SearchQuery>
            })
            .collect();
        if let Some(min_ts) = query.min_ts {
            clauses.push(Box::new(FastFieldRangeQuery::new(
                Bound::Included(Term::from_field_i64(self.fields[0], min_ts)),
                Bound::Unbounded,
            )));
        }
        if let Some(status) = query.status {
            let term = Term::from_field_i64(self.fields[1], status);
            clauses.push(Box::new(FastFieldRangeQuery::new(
                Bound::Included(term.clone()),
                Bound::Included(term),
            )));
        }
        match clauses.len() {
            0 => Box::new(AllQuery),
            1 => clauses.pop().expect("one clause"),
            _ => Box::new(BooleanQuery::intersection(clauses)),
        }
    }

    pub fn aggregate(&self, reader: &IndexReader, query: Query, mode: Mode) -> Result<Answer> {
        self.aggregate_searcher(&reader.searcher(), query, mode)
    }

    pub fn aggregate_searcher(
        &self,
        searcher: &Searcher,
        query: Query,
        mode: Mode,
    ) -> Result<Answer> {
        let text_query = self.query(query);
        if mode == Mode::Count && query.level.is_none() {
            return Ok(Answer {
                total: Metric {
                    rows: searcher.search(text_query.as_ref(), &Count)? as u64,
                    sum: 0,
                },
                ..Answer::default()
            });
        }
        let weight = text_query.weight(tantivy::query::EnableScoring::disabled_from_searcher(
            searcher,
        ))?;
        let parts =
            self.index.search_executor().map(
                |(ordinal, segment)| {
                    Ok(self.aggregate_segment(
                        searcher,
                        weight.as_ref(),
                        query,
                        mode,
                        ordinal,
                        segment,
                    ))
                },
                searcher.segment_readers().iter().enumerate(),
            )?;
        let mut answer = Answer::default();
        for part in parts {
            answer.merge(part?);
        }
        Ok(answer)
    }

    fn aggregate_segment(
        &self,
        searcher: &Searcher,
        weight: &dyn tantivy::query::Weight,
        query: Query,
        mode: Mode,
        ordinal: usize,
        segment: &SegmentReader,
    ) -> Result<Answer> {
        let mut answer = Answer::default();
        let fast = segment.fast_fields();
        let levels = (self.dataset == Dataset::Bgl && (query.level.is_some() || query.group))
            .then(|| fast.str("level"))
            .transpose()?
            .flatten();
        let level_filter = if let Some(expected) = query.level {
            let column = levels.as_ref().context("missing level fast field")?;
            let Some(ord) = column.dictionary().term_ord(expected.as_bytes())? else {
                return Ok(answer);
            };
            Some(ord)
        } else {
            None
        };
        let sizes = (self.dataset == Dataset::HttpLogs && mode.sum(self.dataset))
            .then(|| fast.i64("size"))
            .transpose()?;
        let statuses = (self.dataset == Dataset::HttpLogs && query.group)
            .then(|| fast.i64("status"))
            .transpose()?;
        let mut scorer = weight.scorer(segment, 1.0)?;
        let mut groups: HashMap<u64, Metric> = HashMap::new();
        while scorer.doc() != tantivy::TERMINATED {
            let id = scorer.doc();
            scorer.advance();
            let level_ord = levels.as_ref().and_then(|column| column.ords().first(id));
            if level_filter.is_some() && level_ord != level_filter {
                continue;
            }
            let sum = if let Some(sizes) = &sizes {
                sizes.first(id).context("missing response size")?
            } else if mode == Mode::Aggregate {
                let document: TantivyDocument =
                    searcher.doc(tantivy::DocAddress::new(ordinal as u32, id))?;
                document
                    .get_first(self.fields[4])
                    .and_then(|value| value.as_str())
                    .context("missing message")?
                    .chars()
                    .count() as i64
            } else {
                0
            };
            answer.total.add(sum);
            if query.group {
                let key = if let Some(statuses) = &statuses {
                    statuses.first(id).context("missing response status")? as u64
                } else {
                    level_ord.context("missing level ordinal")?
                };
                groups.entry(key).or_default().add(sum);
            }
        }
        for (key, metric) in groups {
            let label = if let Some(levels) = &levels {
                let mut label = String::new();
                ensure!(levels.ord_to_str(key, &mut label)?, "unknown level ordinal");
                label
            } else {
                (key as i64).to_string()
            };
            let group = answer.groups.entry(label).or_default();
            group.rows += metric.rows;
            group.sum += metric.sum;
        }
        Ok(answer)
    }
}
