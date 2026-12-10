use std::collections::BTreeMap;
use std::fs;
use std::ops::Bound;
use std::path::Path;

use serde_json::Value;
use tantivy::collector::{Collector, Count, SegmentCollector};
use tantivy::columnar::{Column, StrColumn};
use tantivy::indexer::NoMergePolicy;
use tantivy::query::{BooleanQuery, EmptyQuery, Query as TantivyQuery, RangeQuery, TermQuery};
use tantivy::schema::{
    FAST, Field, INDEXED, IndexRecordOption, JsonObjectOptions, OwnedValue, STORED, STRING, Schema,
    TextFieldIndexing,
};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};
use tantivy::{
    DocId, Executor, Index, IndexReader, IndexWriter, ReloadPolicy, Score, Searcher, SegmentReader,
    TantivyDocument, Term,
};

use super::Corpus;
use super::query::{Aggregate, Field as ColumnField, Filter, Key, Query, raw_path};
use crate::Result;
use lsm_engine::inverted::InvertedQuery;

const TOKENIZER: &str = "ascii-alnum-2-64";
const FIELDS: [ColumnField; 6] = [
    ColumnField::Time,
    ColumnField::Status,
    ColumnField::Size,
    ColumnField::Level,
    ColumnField::Group,
    ColumnField::Length,
];

/// Byte offsets refer to the original UTF-8 input. Every emitted token is
/// ASCII, so its byte boundaries are valid string boundaries.
#[derive(Clone, Default)]
pub(crate) struct AsciiAlnum {
    token: Token,
}

pub(crate) struct AsciiStream<'a> {
    text: &'a str,
    cursor: usize,
    token: &'a mut Token,
}

impl Tokenizer for AsciiAlnum {
    type TokenStream<'a> = AsciiStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.token.reset();
        AsciiStream {
            text,
            cursor: 0,
            token: &mut self.token,
        }
    }
}

impl TokenStream for AsciiStream<'_> {
    fn advance(&mut self) -> bool {
        let bytes = self.text.as_bytes();
        while let Some(skip) = bytes[self.cursor..]
            .iter()
            .position(u8::is_ascii_alphanumeric)
        {
            let start = self.cursor + skip;
            let end = bytes[start..]
                .iter()
                .position(|byte| !byte.is_ascii_alphanumeric())
                .map_or(bytes.len(), |len| start + len);
            self.cursor = end;
            if (2..=64).contains(&(end - start)) {
                self.token.offset_from = start;
                self.token.offset_to = end;
                self.token.position = self.token.position.wrapping_add(1);
                self.token.text.clear();
                self.token.text.push_str(&self.text[start..end]);
                self.token.text.make_ascii_lowercase();
                return true;
            }
        }
        false
    }

    fn token(&self) -> &Token {
        self.token
    }
    fn token_mut(&mut self) -> &mut Token {
        self.token
    }
}

pub(super) struct TextIndex {
    pub index: Index,
    pk: Field,
    doc: Field,
    text: Field,
    fields: [Field; 6],
    corpus: Corpus,
}

impl TextIndex {
    pub fn create(path: &Path, corpus: Corpus) -> Result<Self> {
        fs::create_dir(path)?;
        let mut schema = Schema::builder();
        schema.add_u64_field("pk", INDEXED | STORED);
        schema.add_json_field("doc", JsonObjectOptions::default().set_stored());
        schema.add_json_field(
            "text",
            JsonObjectOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer(TOKENIZER)
                    .set_index_option(IndexRecordOption::Basic)
                    .set_fieldnorms(false),
            ),
        );
        for field in FIELDS {
            if field.is_str() {
                schema.add_text_field(field.name(), STRING | FAST);
            } else {
                schema.add_i64_field(field.name(), INDEXED | FAST);
            }
        }
        Self::from_index(Index::create_in_dir(path, schema.build())?, corpus, 1)
    }

    pub fn open(path: &Path, corpus: Corpus, threads: usize) -> Result<Self> {
        Self::from_index(Index::open_in_dir(path)?, corpus, threads)
    }

    fn from_index(mut index: Index, corpus: Corpus, threads: usize) -> Result<Self> {
        index
            .tokenizers()
            .register(TOKENIZER, AsciiAlnum::default());
        index.set_executor(if threads == 1 {
            Executor::SingleThread
        } else {
            Executor::multi_thread(threads, "stage8-search-")?
        });
        let schema = index.schema();
        Ok(Self {
            index,
            corpus,
            pk: schema.get_field("pk")?,
            doc: schema.get_field("doc")?,
            text: schema.get_field("text")?,
            fields: FIELDS.map(|field| schema.get_field(field.name()).expect("known field")),
        })
    }

    pub fn writer(&self, threads: usize) -> Result<IndexWriter> {
        let writer = self
            .index
            .writer_with_num_threads(threads, (48 << 20) * threads)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        Ok(writer)
    }

    pub fn reader(&self) -> Result<IndexReader> {
        Ok(self
            .index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?)
    }

    pub fn delete(&self, writer: &IndexWriter, id: u64) {
        writer.delete_term(Term::from_field_u64(self.pk, id));
    }

    pub fn add(&self, writer: &IndexWriter, id: u64, raw: Value) -> Result<()> {
        let mut doc = TantivyDocument::default();
        doc.add_u64(self.pk, id);
        if let Some(text) = raw_path(&raw, self.corpus.text()).as_str() {
            let mut value = OwnedValue::Str(text.to_owned());
            for step in self.corpus.text().rsplit('.') {
                value = OwnedValue::Object(vec![(step.to_owned(), value)]);
            }
            let OwnedValue::Object(fields) = value else {
                unreachable!("nonempty text path")
            };
            doc.add_object(self.text, BTreeMap::from_iter(fields));
        }
        for (field, id) in FIELDS.into_iter().zip(self.fields) {
            match field.raw(self.corpus, &raw) {
                Key::Null => {}
                Key::Int(value) => doc.add_i64(id, value),
                Key::Str(value) => doc.add_text(id, &value),
            }
        }
        doc.add_object(
            self.doc,
            serde_json::from_value::<BTreeMap<String, OwnedValue>>(raw)?,
        );
        writer.add_document(doc)?;
        Ok(())
    }

    pub fn query(&self, searcher: &Searcher, spec: &Query) -> Result<Aggregate> {
        let term = |word: &str| -> Box<dyn TantivyQuery> {
            let mut term = Term::from_field_json_path(self.text, self.corpus.text(), false);
            term.append_type_and_str(word);
            Box::new(TermQuery::new(term, IndexRecordOption::Basic))
        };
        let mut query: Box<dyn TantivyQuery> = match &spec.text {
            InvertedQuery::Term(word) => term(word),
            InvertedQuery::All(words) if !words.is_empty() => Box::new(BooleanQuery::intersection(
                words.iter().map(|word| term(word)).collect(),
            )),
            InvertedQuery::Any(words) if !words.is_empty() => Box::new(BooleanQuery::union(
                words.iter().map(|word| term(word)).collect(),
            )),
            _ => Box::new(EmptyQuery),
        };
        if let Some(filter) = spec.filter {
            let extra: Box<dyn TantivyQuery> = match filter {
                Filter::AtLeast(field, min) => Box::new(RangeQuery::new(
                    Bound::Included(Term::from_field_i64(self.fields[field as usize], min)),
                    Bound::Unbounded,
                )),
                Filter::IntEq(field, value) => Box::new(TermQuery::new(
                    Term::from_field_i64(self.fields[field as usize], value),
                    IndexRecordOption::Basic,
                )),
                Filter::StrEq(field, value) => Box::new(TermQuery::new(
                    Term::from_field_text(self.fields[field as usize], value),
                    IndexRecordOption::Basic,
                )),
            };
            query = Box::new(BooleanQuery::intersection(vec![query, extra]));
        }
        if spec.group.is_none() && spec.sum.is_none() {
            let mut result = Aggregate::default();
            result.add_count(searcher.search(&*query, &Count)?);
            return Ok(result);
        }
        Ok(searcher.search(&*query, &AggregateCollector(spec.clone()))?)
    }
}

struct AggregateCollector(Query);

impl Collector for AggregateCollector {
    type Fruit = Aggregate;
    type Child = SegmentAggregate;

    fn for_segment(&self, _: u32, segment: &SegmentReader) -> tantivy::Result<Self::Child> {
        let (group_text, group_int) = match self.0.group {
            Some(field) if field.is_str() => (segment.fast_fields().str(field.name())?, None),
            Some(field) => (None, segment.fast_fields().column_opt(field.name())?),
            None => (None, None),
        };
        Ok(SegmentAggregate {
            query: self.0.clone(),
            group_text,
            group_int,
            sum: self
                .0
                .sum
                .map(|field| segment.fast_fields().column_opt(field.name()))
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
        let mut total = Aggregate::default();
        for fruit in fruits {
            total.merge(fruit?);
        }
        Ok(total)
    }
}

struct SegmentAggregate {
    query: Query,
    group_text: Option<StrColumn>,
    group_int: Option<Column<i64>>,
    sum: Option<Column<i64>>,
    totals: Aggregate,
    buffer: String,
    error: Option<std::io::Error>,
}

impl SegmentCollector for SegmentAggregate {
    type Fruit = tantivy::Result<Aggregate>;

    fn collect(&mut self, doc: DocId, _: Score) {
        self.query.accumulate(
            &mut self.totals,
            |field| {
                if Some(field) == self.query.group {
                    if let Some(column) = &self.group_text
                        && let Some(ord) = column.term_ords(doc).next()
                    {
                        match column.ord_to_str(ord, &mut self.buffer) {
                            Ok(true) => return Key::Str(self.buffer.clone()),
                            Ok(false) => {}
                            Err(error) => self.error = Some(error),
                        }
                    }
                    self.group_int
                        .as_ref()
                        .and_then(|column| column.first(doc))
                        .map_or(Key::Null, Key::Int)
                } else {
                    self.sum
                        .as_ref()
                        .and_then(|column| column.first(doc))
                        .map_or(Key::Null, Key::Int)
                }
            },
            1,
        );
    }

    fn harvest(self) -> Self::Fruit {
        if let Some(error) = self.error {
            Err(error.into())
        } else {
            Ok(self.totals)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenizer_matches_engine_at_boundaries_and_unicode_separators() {
        let input = format!(
            "A ab Zz_élo WÖRD 1234 BÉC foo中文BAR {} {} aA",
            "Q".repeat(64),
            "R".repeat(65)
        );
        let mut tokenizer = AsciiAlnum::default();
        let mut stream = tokenizer.token_stream(&input);
        let mut actual = Vec::new();
        while stream.advance() {
            let token = stream.token();
            assert_eq!(
                input[token.offset_from..token.offset_to].to_ascii_lowercase(),
                token.text
            );
            actual.push(token.text.clone());
        }
        let mut expected = Vec::new();
        lsm_engine::schemaless::tokenize_ascii_alnum(&input, &mut |token| {
            expected.push(token.to_owned())
        });
        assert_eq!(actual, expected);
    }
}
