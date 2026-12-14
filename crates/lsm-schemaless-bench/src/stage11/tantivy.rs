use std::collections::BTreeMap;
use std::fs;
use std::ops::Bound;
use std::path::Path;

use tantivy::collector::{Collector, Count, SegmentCollector};
use tantivy::columnar::{Column, StrColumn};
use tantivy::indexer::{LogMergePolicy, NoMergePolicy};
use tantivy::query::{AllQuery, BooleanQuery, Query as Search, RangeQuery, TermQuery};
use tantivy::schema::{
    FAST, Field as ColumnField, INDEXED, IndexRecordOption, JsonObjectOptions, OwnedValue, STORED,
    STRING, Schema, TextFieldIndexing,
};
use tantivy::{
    DocId, Executor, Index, IndexReader, IndexWriter, ReloadPolicy, Score, Searcher, SegmentReader,
    TantivyDocument, Term,
};

use super::workload::{self, Aggregate, Corpus, Field, Filter, Key, Statement};
use crate::{Result, query::Answer, stage8::tantivy::AsciiAlnum};

const TOKENIZER: &str = "ascii-alnum-2-64";

pub(crate) struct TextIndex {
    index: Index,
    corpus: Corpus,
    pk: ColumnField,
    doc: ColumnField,
    text: ColumnField,
    columns: BTreeMap<Field, ColumnField>,
}

impl TextIndex {
    pub(crate) fn create(path: &Path, corpus: Corpus) -> Result<Self> {
        Self::create_with_raw_text(path, corpus, false)
    }

    pub(crate) fn create_with_raw_text(
        path: &Path,
        corpus: Corpus,
        raw_text: bool,
    ) -> Result<Self> {
        fs::create_dir(path)?;
        let mut builder = Schema::builder();
        builder.add_text_field("pk", STRING | STORED);
        builder.add_json_field("doc", JsonObjectOptions::default().set_stored());
        builder.add_json_field(
            "text",
            JsonObjectOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer(TOKENIZER)
                    .set_index_option(IndexRecordOption::Basic)
                    .set_fieldnorms(false),
            ),
        );
        // A case-sensitive message prefix needs the original string, not a token.
        if raw_text {
            builder.add_text_field("raw_text", STRING);
        }
        for &field in Field::for_corpus(corpus) {
            if field == Field::Text {
                continue;
            }
            if field.is_str() {
                if matches!(field, Field::Point | Field::Level) {
                    builder.add_text_field(field.name(), FAST | STRING);
                } else {
                    builder.add_text_field(field.name(), FAST);
                }
            } else if field == Field::Time {
                builder.add_i64_field(field.name(), FAST | INDEXED);
            } else {
                builder.add_i64_field(field.name(), FAST);
            }
        }
        Self::configure(Index::create_in_dir(path, builder.build())?, corpus, 1)
    }

    pub fn open(path: &Path, corpus: Corpus, threads: usize) -> Result<Self> {
        Self::configure(Index::open_in_dir(path)?, corpus, threads)
    }

    pub(crate) fn configure(mut index: Index, corpus: Corpus, threads: usize) -> Result<Self> {
        index
            .tokenizers()
            .register(TOKENIZER, AsciiAlnum::default());
        index.set_executor(if threads == 1 {
            Executor::SingleThread
        } else {
            Executor::multi_thread(threads, "stage11-search-")?
        });
        let schema = index.schema();
        Ok(Self {
            index,
            corpus,
            pk: schema.get_field("pk")?,
            doc: schema.get_field("doc")?,
            text: schema.get_field("text")?,
            columns: Field::for_corpus(corpus)
                .iter()
                .copied()
                .filter(|&field| field != Field::Text)
                .map(|field| Ok((field, schema.get_field(field.name())?)))
                .chain(
                    schema
                        .get_field("raw_text")
                        .ok()
                        .map(|f| Ok((Field::Text, f))),
                )
                .collect::<tantivy::Result<_>>()?,
        })
    }

    pub(crate) fn segment_count(&self) -> Result<usize> {
        Ok(self.index.searchable_segment_ids()?.len())
    }

    pub(crate) fn force_merge(&self, writer: &mut IndexWriter) -> Result<()> {
        let segments = self.index.searchable_segment_ids()?;
        if segments.len() > 1 {
            writer.merge(&segments).wait()?;
        }
        writer.garbage_collect_files().wait()?;
        Ok(())
    }

    pub fn reader(&self) -> Result<IndexReader> {
        Ok(self
            .index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?)
    }

    pub fn writer(&self, threads: usize, live: bool) -> Result<IndexWriter> {
        let writer = self
            .index
            .writer_with_num_threads(threads, (48 << 20) * threads)?;
        if live {
            writer.set_merge_policy(Box::new(LogMergePolicy::default()));
        } else {
            writer.set_merge_policy(Box::new(NoMergePolicy));
        }
        Ok(writer)
    }

    pub fn delete(&self, writer: &IndexWriter, key: &str) {
        writer.delete_term(Term::from_field_text(self.pk, key));
    }

    pub fn add(&self, writer: &IndexWriter, key: &str, raw: serde_json::Value) -> Result<()> {
        let mut doc = TantivyDocument::default();
        doc.add_text(self.pk, key);
        if let Key::Str(text) = Field::Text.raw(self.corpus, &raw) {
            let value = Field::Text
                .path(self.corpus)
                .rsplit('.')
                .fold(OwnedValue::Str(text), |value, step| {
                    OwnedValue::Object(vec![(step.into(), value)])
                });
            let OwnedValue::Object(fields) = value else {
                unreachable!("nonempty text path")
            };
            doc.add_object(self.text, BTreeMap::from_iter(fields));
        }
        for (&field, &column) in &self.columns {
            match field.raw(self.corpus, &raw) {
                Key::Str(text) => doc.add_text(column, text),
                Key::Int(number) => doc.add_i64(column, number),
                Key::Null => {}
            }
        }
        doc.add_object(
            self.doc,
            serde_json::from_value::<BTreeMap<String, OwnedValue>>(raw)?,
        );
        writer.add_document(doc)?;
        Ok(())
    }

    pub(crate) fn prefix(&self, field: Field, prefix: &str) -> Box<dyn Search> {
        // For a printable ASCII prefix, [prefix, successor) is exactly
        // the contiguous range of matching FST keys, including prefix itself.
        let mut upper = prefix.to_owned();
        let last = upper.pop().unwrap();
        assert!(last.is_ascii_graphic() || last == ' ');
        upper.push(char::from(last as u8 + 1));
        let term = |s| Term::from_field_text(self.columns[&field], s);
        Box::new(tantivy::query::InvertedIndexRangeQuery::new(
            Bound::Included(term(prefix)),
            Bound::Excluded(term(&upper)),
        ))
    }

    pub fn prepare(&self, stmt: &Statement) -> Box<dyn Search> {
        let mut filters: Vec<Box<dyn Search>> = stmt
            .terms
            .iter()
            .map(|word| {
                let mut term =
                    Term::from_field_json_path(self.text, Field::Text.path(self.corpus), false);
                term.append_type_and_str(word);
                Box::new(TermQuery::new(term, IndexRecordOption::Basic)) as Box<dyn Search>
            })
            .collect();
        if let Some(filter) = &stmt.filter {
            filters.push(match filter {
                Filter::Eq { field, value } => Box::new(TermQuery::new(
                    Term::from_field_text(self.columns[field], value),
                    IndexRecordOption::Basic,
                )),
                Filter::Range { field, lo, hi } => {
                    let column = self.columns[field];
                    Box::new(RangeQuery::new(
                        Bound::Included(Term::from_field_i64(column, *lo)),
                        hi.map_or(Bound::Unbounded, |hi| {
                            Bound::Included(Term::from_field_i64(column, hi))
                        }),
                    ))
                }
            });
        }
        match filters.len() {
            0 => Box::new(AllQuery),
            1 => filters.pop().unwrap(),
            _ => Box::new(BooleanQuery::intersection(filters)),
        }
    }
}

pub(crate) fn build(
    run: &Path,
    path: &Path,
    corpus: Corpus,
    rows: usize,
    single: bool,
) -> Result<usize> {
    build_index(run, TextIndex::create(path, corpus)?, rows, single)
}

pub(crate) fn build_index(
    run: &Path,
    index: TextIndex,
    rows: usize,
    single: bool,
) -> Result<usize> {
    let corpus = index.corpus;
    let mut writer = index.writer(super::THREADS, false)?;
    let count = workload::visit(run, corpus, |_, row| index.add(&writer, &row.pk, row.doc))?;
    writer.commit()?;
    if single {
        index.force_merge(&mut writer)?;
    }
    writer.wait_merging_threads()?;
    let searcher = index.reader()?.searcher();
    let segments = searcher.segment_readers().len();
    if count != rows || searcher.num_docs() != rows as u64 || (single && segments != 1) {
        return Err("wrong Tantivy document or segment count".into());
    }
    Ok(segments)
}

pub(crate) fn copy_for_live(from: &Path, to: &Path) -> Result<()> {
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if !entry.file_type()?.is_file()
            || (name_str.starts_with('.') && name_str != ".managed.json")
        {
            continue;
        }
        if name_str.ends_with(".json") {
            fs::copy(entry.path(), to.join(&name))?;
        } else {
            fs::hard_link(entry.path(), to.join(&name))?;
        }
    }
    Ok(())
}

pub(crate) fn execute(searcher: &Searcher, query: &dyn Search, stmt: &Statement) -> Result<Answer> {
    let aggregate = if stmt.group.is_none() && stmt.sum.is_none() {
        let mut aggregate = Aggregate::default();
        aggregate.count(searcher.search(query, &Count)?);
        aggregate
    } else {
        searcher.search(query, &Grouping(stmt))?
    };
    Ok(aggregate.answer(stmt))
}

struct Grouping<'a>(&'a Statement);

impl Collector for Grouping<'_> {
    type Fruit = Aggregate;
    type Child = Segment;

    fn for_segment(&self, _: u32, segment: &SegmentReader) -> tantivy::Result<Self::Child> {
        let fast = segment.fast_fields();
        let (group_text, group_int) = match self.0.group {
            Some(group) if group.is_str() => (fast.str(group.name())?, None),
            Some(group) => (None, fast.column_opt(group.name())?),
            None => (None, None),
        };
        Ok(Segment {
            group_text,
            group_int,
            sum: self
                .0
                .sum
                .map(|field| fast.column_opt(field.name()))
                .transpose()?
                .flatten(),
            totals: Aggregate::default(),
            buffer: String::new(),
            error: None,
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, fruits: Vec<tantivy::Result<Aggregate>>) -> tantivy::Result<Aggregate> {
        let mut result = Aggregate::default();
        for fruit in fruits {
            result.merge(fruit?);
        }
        Ok(result)
    }
}

struct Segment {
    group_text: Option<StrColumn>,
    group_int: Option<Column<i64>>,
    sum: Option<Column<i64>>,
    totals: Aggregate,
    buffer: String,
    error: Option<std::io::Error>,
}

impl SegmentCollector for Segment {
    type Fruit = tantivy::Result<Aggregate>;

    fn collect(&mut self, doc: DocId, _: Score) {
        let mut key = self
            .group_int
            .as_ref()
            .and_then(|column| column.first(doc))
            .map_or(Key::Null, Key::Int);
        if let Some(column) = &self.group_text
            && let Some(ord) = column.term_ords(doc).next()
        {
            match column.ord_to_str(ord, &mut self.buffer) {
                Ok(true) => key = Key::Str(self.buffer.clone()),
                Ok(false) => self.error = Some(std::io::Error::other("missing string ordinal")),
                Err(error) => self.error = Some(error),
            }
        }
        let sum = self.sum.as_ref().and_then(|column| column.first(doc));
        self.totals.add(
            key,
            1,
            i128::from(sum.unwrap_or_default()),
            i64::from(sum.is_some()),
        );
    }

    fn harvest(self) -> Self::Fruit {
        match self.error {
            Some(error) => Err(error.into()),
            None => Ok(self.totals),
        }
    }
}
