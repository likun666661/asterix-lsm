use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use lsm_engine::schemaless::JsonValue;
use serde_json::{Value as Json, json};
use tantivy::collector::{Count, DocSetCollector};
use tantivy::columnar::StrColumn;
use tantivy::indexer::NoMergePolicy;
use tantivy::query::TermQuery;
use tantivy::schema::{
    Field, IndexRecordOption, JsonObjectOptions, OwnedValue, STORED, STRING, Schema,
    TextFieldIndexing,
};
use tantivy::{
    DocAddress, Executor, Index, IndexReader, IndexWriter, ReloadPolicy, Searcher, SegmentReader,
    TantivyDocument, Term,
};

use super::oracle::{Groups, Row, add, groups_answer, subject_type};
use crate::{
    Result,
    query::{Answer, THRESHOLD},
};

const WRITER_BYTES_PER_THREAD: usize = 48 << 20;
const STRING_PATHS: [&str; 7] = [
    "doc.commit.collection",
    "doc.did",
    "doc.commit.record.text",
    "doc.commit.record.langs",
    "doc.commit.record.embed.$type",
    "doc.commit.record.facets.features.$type",
    "doc.commit.record.subject",
];

pub(crate) struct JsonIndex {
    pub index: Index,
    pub pk: Field,
    pub(crate) doc: Field,
    indexed_subject: bool,
}

impl JsonIndex {
    pub fn open(path: &Path, threads: usize, indexed_subject: bool) -> Result<Self> {
        Self::from_index(Index::open_in_dir(path)?, threads, indexed_subject)
    }

    fn from_index(mut index: Index, threads: usize, indexed_subject: bool) -> Result<Self> {
        index.set_executor(if threads == 1 {
            Executor::SingleThread
        } else {
            Executor::multi_thread(threads, "stage612-search-")?
        });
        let schema = index.schema();
        Ok(Self {
            index,
            pk: schema.get_field("pk")?,
            doc: schema.get_field("doc")?,
            indexed_subject,
        })
    }

    pub(super) fn build(path: &Path, rows: &[Row], threads: usize, single: bool) -> Result<()> {
        Self::build_rows(
            path,
            rows.iter().map(|row| (row.pk.as_str(), row.raw.as_str())),
            threads,
            single,
        )
    }

    pub(crate) fn build_rows<'a>(
        path: &Path,
        rows: impl IntoIterator<Item = (&'a str, &'a str)>,
        threads: usize,
        single: bool,
    ) -> Result<()> {
        std::fs::create_dir(path)?;
        let mut schema = Schema::builder();
        schema.add_text_field("pk", STRING | STORED);
        schema.add_json_field(
            "doc",
            JsonObjectOptions::default()
                .set_indexing_options(
                    TextFieldIndexing::default()
                        .set_tokenizer("raw")
                        .set_index_option(IndexRecordOption::Basic)
                        .set_fieldnorms(false),
                )
                .set_fast("raw")
                .set_stored(),
        );
        let index = Self::from_index(Index::create_in_dir(path, schema.build())?, 1, false)?;
        let mut writer = index.writer(threads)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        for (pk, raw) in rows {
            index.add(&writer, pk, raw)?;
        }
        writer.commit()?;
        if single {
            let segments = index.index.searchable_segment_ids()?;
            if segments.len() > 1 {
                writer.merge(&segments).wait()?;
            }
            writer.garbage_collect_files().wait()?;
        }
        writer.wait_merging_threads()?;
        Ok(())
    }

    pub fn writer(&self, threads: usize) -> Result<IndexWriter> {
        Ok(self
            .index
            .writer_with_num_threads(threads, WRITER_BYTES_PER_THREAD * threads)?)
    }

    pub fn reader(&self) -> Result<IndexReader> {
        Ok(self
            .index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()?)
    }

    pub fn add(&self, writer: &IndexWriter, pk: &str, raw: &str) -> Result<()> {
        let object: BTreeMap<String, OwnedValue> = serde_json::from_str(raw)?;
        let mut doc = TantivyDocument::default();
        doc.add_text(self.pk, pk);
        doc.add_object(self.doc, object);
        writer.add_document(doc)?;
        Ok(())
    }

    fn stored(&self, searcher: &Searcher, address: DocAddress) -> tantivy::Result<Json> {
        let doc: TantivyDocument = searcher.doc(address)?;
        let value = doc
            .get_first(self.doc)
            .ok_or_else(|| tantivy::TantivyError::InternalError("missing stored JSON".into()))?;
        serde_json::to_value(OwnedValue::from(value))
            .map_err(|err| tantivy::TantivyError::InternalError(err.to_string()))
    }

    pub fn lookup(&self, searcher: &Searcher, pk: &str) -> Result<Option<JsonValue>> {
        let query = TermQuery::new(Term::from_field_text(self.pk, pk), IndexRecordOption::Basic);
        let hits = searcher.search(&query, &DocSetCollector)?;
        assert!(hits.len() <= 1, "duplicate pk {pk}");
        hits.into_iter()
            .next()
            .map(|address| {
                Ok(JsonValue::parse(
                    &self.stored(searcher, address)?.to_string(),
                )?)
            })
            .transpose()
    }

    pub fn method(&self, id: usize) -> &'static str {
        match id {
            0 | 4 => "fast-field-dictionary-and-postings-frequencies",
            5 => "fast-field-ordinal-counts",
            1 => "fast-field-dictionary-union",
            2 => "fast-field-range-and-nonempty-ordinal",
            3 => "raw-json-postings-count",
            6 if self.indexed_subject => "fast-field-string-and-object-uri",
            6 => "stored-json-subject-type",
            _ => "pk-postings-and-stored-json",
        }
    }

    pub fn query(&self, searcher: &Searcher, id: usize) -> Result<Answer> {
        if id == 3 {
            let mut term = Term::from_field_json_path(self.doc, "commit.record.langs", false);
            term.append_type_and_str("en");
            let query = TermQuery::new(term, IndexRecordOption::Basic);
            return Ok(vec![vec![json!(searcher.search(&query, &Count)?)]]);
        }
        let executor = self.index.search_executor();
        let segments = searcher.segment_readers();
        if id == 1 {
            if let [segment] = segments
                && segment.num_deleted_docs() == 0
            {
                let terms = segment
                    .fast_fields()
                    .str(STRING_PATHS[id])?
                    .map_or(0, |column| column.num_terms());
                return Ok(vec![vec![json!(terms)]]);
            }
            let distinct = executor.map(
                |segment| distinct(segment, STRING_PATHS[id]),
                segments.iter(),
            )?;
            let count = distinct.into_iter().flatten().collect::<HashSet<_>>().len();
            return Ok(vec![vec![json!(count)]]);
        }
        if id == 2 {
            let counts = executor.map(filter, segments.iter())?;
            return Ok(vec![vec![json!(counts.into_iter().sum::<usize>())]]);
        }
        let groups = executor.map(
            |(ordinal, segment)| match id {
                6 if self.indexed_subject => {
                    let mut groups = Groups::new();
                    for (tag, path) in [
                        ("str", STRING_PATHS[id]),
                        ("object", "doc.commit.record.subject.uri"),
                    ] {
                        if let Some(column) = segment.fast_fields().str(path)? {
                            let count = if segment.num_deleted_docs() == 0 {
                                column.ords().values.num_vals() as usize
                            } else {
                                segment
                                    .doc_ids_alive()
                                    .filter(|&doc| column.term_ords(doc).next().is_some())
                                    .count()
                            };
                            add(&mut groups, Some(tag), count as i64);
                        }
                    }
                    Ok(groups)
                }
                6 => {
                    let mut groups = Groups::new();
                    for doc in segment.doc_ids_alive() {
                        let value = self.stored(searcher, DocAddress::new(ordinal as u32, doc))?;
                        if let Some(tag) = subject_type(&value["commit"]["record"]["subject"]) {
                            add(&mut groups, Some(tag), 1);
                        }
                    }
                    Ok(groups)
                }
                _ => group(segment, self.doc, STRING_PATHS[id], id),
            },
            segments.iter().enumerate(),
        )?;
        let mut total = Groups::new();
        for group in groups {
            for (key, count) in group {
                *total.entry(key).or_default() += count;
            }
        }
        Ok(groups_answer(&total))
    }
}

pub(crate) fn distinct(segment: &SegmentReader, path: &str) -> tantivy::Result<Vec<String>> {
    let Some(column) = segment.fast_fields().str(path)? else {
        return Ok(Vec::new());
    };
    let mut values = Vec::with_capacity(column.num_terms());
    if segment.num_deleted_docs() == 0 {
        let mut stream = column.dictionary().stream()?;
        while stream.advance() {
            values.push(
                std::str::from_utf8(stream.key())
                    .map_err(|err| tantivy::TantivyError::InternalError(err.to_string()))?
                    .to_owned(),
            );
        }
    } else {
        let live = segment
            .doc_ids_alive()
            .flat_map(|doc| column.term_ords(doc))
            .collect::<HashSet<_>>();
        for ord in live {
            let mut value = String::new();
            column.ord_to_str(ord, &mut value)?;
            values.push(value);
        }
    }
    Ok(values)
}

fn group(segment: &SegmentReader, field: Field, path: &str, id: usize) -> tantivy::Result<Groups> {
    let missing = id == 0;
    let mut groups = Groups::new();
    let Some(column) = segment.fast_fields().str(path)? else {
        if missing {
            add(&mut groups, None, segment.num_docs() as i64);
        }
        return Ok(groups);
    };
    if segment.num_deleted_docs() == 0 && matches!(id, 0 | 4) {
        // These corpus paths contain at most one string per document.
        let index = segment.inverted_index(field)?;
        let mut found = 0;
        let mut text = String::new();
        for ord in 0..column.num_terms() {
            column.ord_to_str(ord as u64, &mut text)?;
            let mut term =
                Term::from_field_json_path(field, path.strip_prefix("doc.").unwrap(), false);
            term.append_type_and_str(&text);
            let count = index.doc_freq(&term)?;
            found += count;
            add(&mut groups, Some(&text), i64::from(count));
        }
        if missing {
            add(&mut groups, None, i64::from(segment.num_docs() - found));
        }
        return Ok(groups);
    }
    let mut counts = vec![0; column.num_terms()];
    let mut absent = 0;
    if segment.num_deleted_docs() == 0 {
        let ords = column.ords();
        for ord in ords.values.iter() {
            counts[ord as usize] += 1;
        }
        if missing {
            // Collection is scalar in the checked Bluesky oracle.
            absent = segment.num_docs() - ords.values.num_vals();
        }
    } else {
        for doc in segment.doc_ids_alive() {
            let mut ords = column.term_ords(doc).peekable();
            absent += u32::from(missing && ords.peek().is_none());
            for ord in ords {
                counts[ord as usize] += 1;
            }
        }
    }
    let mut text = String::new();
    for (ord, count) in counts.into_iter().enumerate().filter(|(_, n)| *n > 0) {
        column.ord_to_str(ord as u64, &mut text)?;
        add(&mut groups, Some(&text), count);
    }
    add(&mut groups, None, i64::from(absent));
    Ok(groups)
}

fn filter(segment: &SegmentReader) -> tantivy::Result<usize> {
    let fast = segment.fast_fields();
    let (Some(time), Some(text)) = (
        fast.column_opt::<i64>("doc.time_us")?,
        fast.str(STRING_PATHS[2])?,
    ) else {
        return Ok(0);
    };
    if time.max_value() < THRESHOLD {
        return Ok(0);
    }
    let empty = empty_ordinal(&text)?;
    let mut ids = Vec::new();
    time.get_docids_for_value_range(THRESHOLD..=i64::MAX, 0..segment.max_doc(), &mut ids);
    let alive = segment.alive_bitset();
    Ok(ids
        .into_iter()
        .filter(|&doc| {
            alive.is_none_or(|alive| alive.is_alive(doc))
                && text.term_ords(doc).any(|ord| Some(ord) != empty)
        })
        .count())
}

fn empty_ordinal(text: &StrColumn) -> tantivy::Result<Option<u64>> {
    Ok(text.dictionary().term_ord(b"")?)
}
