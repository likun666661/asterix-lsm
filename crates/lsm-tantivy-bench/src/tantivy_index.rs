use std::collections::HashMap;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use lsm_jsonbench::{BlueskyRow, tokenize_post};
use tantivy::collector::{Collector, Count, SegmentCollector};
use tantivy::query::Query as TantivyQuery;
use tantivy::schema::{
    FAST, Field, INDEXED, IndexRecordOption, STORED, STRING, Schema, TextFieldIndexing,
    TextOptions, Value,
};
use tantivy::tokenizer::{Token, TokenStream, Tokenizer};
use tantivy::{
    DocAddress, DocId, Executor, Index, IndexReader, IndexWriter, ReloadPolicy, Score, Searcher,
    SegmentOrdinal, SegmentReader, TantivyDocument, doc,
};

use crate::{Aggregate, Query, Reference};

const TOKENIZER: &str = "bluesky-ascii";
const WRITER_BYTES: usize = 64 << 20;

#[derive(Clone, Default)]
pub struct BlueskyTokenizer {
    normalized: String,
    token: Token,
}

impl Tokenizer for BlueskyTokenizer {
    type TokenStream<'a> = BlueskyTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, raw_json: &'a str) -> Self::TokenStream<'a> {
        self.normalized.clear();
        tokenize_post(raw_json, &mut |term| {
            self.normalized.push_str(term);
            self.normalized.push(' ');
        });
        self.token.reset();
        // Basic postings discard offsets. Each token refers to the JSON field
        // as a whole, since its decoded characters can come from JSON escapes.
        self.token.offset_to = raw_json.len();
        BlueskyTokenStream {
            terms: self.normalized.split_ascii_whitespace(),
            token: &mut self.token,
            position: 0,
        }
    }
}

pub struct BlueskyTokenStream<'a> {
    terms: std::str::SplitAsciiWhitespace<'a>,
    token: &'a mut Token,
    position: usize,
}

impl TokenStream for BlueskyTokenStream<'_> {
    fn advance(&mut self) -> bool {
        let Some(term) = self.terms.next() else {
            return false;
        };
        self.token.position = self.position;
        self.position += 1;
        self.token.text.clear();
        self.token.text.push_str(term);
        true
    }

    fn token(&self) -> &Token {
        self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        self.token
    }
}

pub struct TantivyIndex {
    index: Index,
    pk: Field,
    time: Field,
    text: Field,
    raw_json: Field,
}

impl TantivyIndex {
    pub fn create(path: &Path) -> Result<Self> {
        fs::create_dir(path)?;
        let mut schema = Schema::builder();
        schema.add_text_field("pk", STRING | STORED);
        schema.add_i64_field("time_us", INDEXED | FAST);
        schema.add_text_field(
            "text",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer(TOKENIZER)
                    .set_index_option(IndexRecordOption::Basic)
                    .set_fieldnorms(false),
            ),
        );
        schema.add_text_field("raw_json", STORED);
        Self::from_index(Index::create_in_dir(path, schema.build())?)
    }

    pub fn open(path: &Path) -> Result<Self> {
        Self::from_index(Index::open_in_dir(path)?)
    }

    fn from_index(mut index: Index) -> Result<Self> {
        index.set_executor(Executor::single_thread());
        index
            .tokenizers()
            .register(TOKENIZER, BlueskyTokenizer::default());
        let schema = index.schema();
        Ok(Self {
            pk: schema.get_field("pk")?,
            time: schema.get_field("time_us")?,
            text: schema.get_field("text")?,
            raw_json: schema.get_field("raw_json")?,
            index,
        })
    }

    pub fn writer(&self) -> Result<IndexWriter> {
        Ok(self.index.writer_with_num_threads(1, WRITER_BYTES)?)
    }

    pub fn apply(&self, writer: &IndexWriter, row: &BlueskyRow, replaces_live: bool) -> Result<()> {
        if replaces_live || matches!(row.operation.as_str(), "update" | "delete") {
            writer.delete_term(tantivy::Term::from_field_text(self.pk, &row.pk));
        }
        if row.operation != "delete" {
            writer.add_document(doc!(
                self.pk => row.pk.as_str(),
                self.time => row.time_us,
                self.text => row.raw_json.as_str(),
                self.raw_json => row.raw_json.as_str(),
            ))?;
        }
        Ok(())
    }

    pub fn reader(&self) -> Result<IndexReader> {
        Ok(self
            .index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?)
    }

    pub fn force_merge(&self) -> Result<()> {
        let mut writer = self.writer()?;
        let segments = self.index.searchable_segment_ids()?;
        ensure!(!segments.is_empty(), "cannot merge an empty Tantivy index");
        writer.merge(&segments).wait()?;
        writer.garbage_collect_files().wait()?;
        writer.wait_merging_threads()?;
        let searcher = self.reader()?.searcher();
        ensure!(
            searcher.segment_readers().len() == 1,
            "Tantivy force-merge did not yield one segment"
        );
        ensure!(
            searcher.segment_readers()[0].num_deleted_docs() == 0,
            "merged segment retained deletes"
        );
        Ok(())
    }

    pub fn query(&self, query: Query) -> Box<dyn TantivyQuery> {
        query.tantivy(self.text, self.time)
    }

    pub fn aggregate(
        &self,
        searcher: &Searcher,
        query: &dyn TantivyQuery,
        payload: bool,
    ) -> Result<Aggregate> {
        if !payload {
            return Ok(Aggregate::count(searcher.search(query, &Count)?));
        }
        let addresses = searcher.search(query, &Addresses)?;
        let mut length_sum = 0;
        for &addr in &addresses {
            let doc = searcher.doc(addr)?;
            length_sum += stored(&doc, self.raw_json)?.chars().count() as u64;
        }
        Ok(Aggregate::payload(addresses.len(), length_sum))
    }

    pub fn reference(&self, searcher: &Searcher, query: &dyn TantivyQuery) -> Result<Reference> {
        let mut result = Reference::default();
        for addr in searcher.search(query, &Addresses)? {
            let doc = searcher.doc(addr)?;
            result.keys.push(stored(&doc, self.pk)?.to_owned());
            result.length_sum += stored(&doc, self.raw_json)?.chars().count() as u64;
        }
        result.keys.sort_unstable();
        Ok(result)
    }

    pub fn verify_live(&self, model: &HashMap<&str, (i64, &str)>) -> Result<()> {
        let searcher = self.reader()?.searcher();
        let mut seen = std::collections::HashSet::with_capacity(model.len());
        for (segment_ord, segment) in searcher.segment_readers().iter().enumerate() {
            let time = segment.fast_fields().i64("time_us")?;
            for doc_id in segment.doc_ids_alive() {
                let doc = searcher.doc(DocAddress::new(segment_ord as u32, doc_id))?;
                let pk = stored(&doc, self.pk)?;
                let (&expected_pk, &(expected_time, expected_json)) = model
                    .get_key_value(pk)
                    .with_context(|| format!("unexpected Tantivy pk {pk}"))?;
                ensure!(
                    time.first(doc_id) == Some(expected_time),
                    "Tantivy time_us mismatch for {pk}"
                );
                ensure!(
                    stored(&doc, self.raw_json)? == expected_json,
                    "Tantivy raw_json mismatch for {pk}"
                );
                // Use the model's key so the set can borrow it after dropping the document.
                ensure!(seen.insert(expected_pk), "duplicate Tantivy pk {pk}");
            }
        }
        ensure!(
            seen.len() == model.len(),
            "verified {} of {} Tantivy live rows",
            seen.len(),
            model.len()
        );
        Ok(())
    }
}

/// Collect unscored hits in segment/doc-ID order for sequential DocStore reads.
struct Addresses;

struct SegmentAddresses {
    segment: SegmentOrdinal,
    docs: Vec<DocAddress>,
}

impl Collector for Addresses {
    type Fruit = Vec<DocAddress>;
    type Child = SegmentAddresses;

    fn for_segment(
        &self,
        segment: SegmentOrdinal,
        _: &SegmentReader,
    ) -> tantivy::Result<Self::Child> {
        Ok(SegmentAddresses {
            segment,
            docs: Vec::new(),
        })
    }

    fn requires_scoring(&self) -> bool {
        false
    }

    fn merge_fruits(&self, segments: Vec<Self::Fruit>) -> tantivy::Result<Self::Fruit> {
        Ok(segments.into_iter().flatten().collect())
    }
}

impl SegmentCollector for SegmentAddresses {
    type Fruit = Vec<DocAddress>;

    fn collect(&mut self, doc: DocId, _: Score) {
        self.docs.push(DocAddress::new(self.segment, doc));
    }

    fn harvest(self) -> Self::Fruit {
        self.docs
    }
}

fn stored(doc: &TantivyDocument, field: Field) -> Result<&str> {
    doc.get_first(field)
        .and_then(|value| value.as_str())
        .context("missing Tantivy stored string")
}
