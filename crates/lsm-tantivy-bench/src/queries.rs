use std::ops::Bound;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{Array, Float64Array, Int64Array, StringArray};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use lsm_engine::{ColumnarScanOptions, InvertedQuery, PRIMARY_KEY_COLUMN};
use lsm_jsonbench::{
    BlueskyDataset, BlueskyRow, BlueskyTableProvider, RAW_JSON, register_json_udf,
};
use tantivy::Term;
use tantivy::query::{BooleanQuery, Occur, Query as TantivyQuery, RangeQuery, TermQuery};
use tantivy::schema::{Field, IndexRecordOption};

const RECENT: i64 = 1_732_207_132_789_926;

#[derive(Clone, Copy)]
pub struct Query {
    pub id: &'static str,
    terms: &'static [&'static str],
    any: bool,
    pub min_time: Option<i64>,
    pub expected: (usize, u64),
}

pub const QUERIES: [Query; 6] = [
    Query::term("FTQ0", &["zznotfound99999"], (0, 0)),
    Query::term("FTQ1", &["00056"], (2, 1_949)),
    Query::term("FTQ2", &["000"], (164, 146_593)),
    Query::term("FTQ3", &["edit"], (35_195, 28_508_143)),
    Query::term("FTQ4", &["edit", "100"], (134, 115_722)),
    Query {
        id: "FTQ5",
        terms: &["000", "100"],
        any: true,
        min_time: Some(RECENT),
        expected: (209, 180_834),
    },
];

impl Query {
    const fn term(
        id: &'static str,
        terms: &'static [&'static str],
        expected: (usize, u64),
    ) -> Self {
        Self {
            id,
            terms,
            any: false,
            min_time: None,
            expected,
        }
    }

    fn lsm(self) -> InvertedQuery {
        if let [term] = self.terms {
            return InvertedQuery::Term((*term).into());
        }
        let terms = self.terms.iter().map(|term| (*term).into()).collect();
        if self.any {
            InvertedQuery::Any(terms)
        } else {
            InvertedQuery::All(terms)
        }
    }

    pub(crate) fn tantivy(self, text: Field, time: Field) -> Box<dyn TantivyQuery> {
        let term = |word| -> Box<dyn TantivyQuery> {
            Box::new(TermQuery::new(
                Term::from_field_text(text, word),
                IndexRecordOption::Basic,
            ))
        };
        let text = if let [word] = self.terms {
            term(word)
        } else {
            let occur = if self.any { Occur::Should } else { Occur::Must };
            Box::new(BooleanQuery::new(
                self.terms.iter().map(|word| (occur, term(word))).collect(),
            ))
        };
        match self.min_time {
            Some(min) => Box::new(BooleanQuery::intersection(vec![
                text,
                Box::new(RangeQuery::new(
                    Bound::Included(Term::from_field_i64(time, min)),
                    Bound::Unbounded,
                )),
            ])),
            None => text,
        }
    }

    pub fn sql(self, columns: &str) -> String {
        let separator = if self.any { " OR " } else { " AND " };
        let text = self
            .terms
            .iter()
            .map(|term| format!("has_token(raw_json, '{term}')"))
            .collect::<Vec<_>>()
            .join(separator);
        let mut sql = format!("SELECT {columns} FROM bluesky WHERE ({text})");
        if let Some(min) = self.min_time {
            sql.push_str(&format!(" AND time_us >= {min}"));
        }
        sql
    }
}

#[derive(Debug, PartialEq)]
pub struct Aggregate {
    pub count: usize,
    pub length_sum: Option<u64>,
    pub average: Option<f64>,
}

impl Aggregate {
    pub fn count(count: usize) -> Self {
        Self {
            count,
            length_sum: None,
            average: None,
        }
    }

    pub fn payload(count: usize, length_sum: u64) -> Self {
        Self {
            count,
            length_sum: Some(length_sum),
            average: (count != 0).then(|| length_sum as f64 / count as f64),
        }
    }

    pub fn verify(&self, expected: &Reference, payload: bool) -> Result<()> {
        ensure!(
            self.count == expected.keys.len(),
            "count {} != {}",
            self.count,
            expected.keys.len()
        );
        if let Some(length_sum) = self.length_sum {
            ensure!(
                length_sum == expected.length_sum,
                "length sum {length_sum} != {}",
                expected.length_sum
            );
        }
        let expected_avg =
            (payload && self.count != 0).then(|| expected.length_sum as f64 / self.count as f64);
        match (self.average, expected_avg) {
            (Some(actual), Some(expected)) => ensure!(
                (actual - expected).abs() < 1e-9,
                "average {actual} != {expected}"
            ),
            (None, None) => (),
            _ => anyhow::bail!("average {:?} != {expected_avg:?}", self.average),
        }
        Ok(())
    }
}

#[derive(Debug, Default, PartialEq)]
pub struct Reference {
    pub keys: Vec<String>,
    pub length_sum: u64,
}

impl Reference {
    pub fn from_rows<'a>(rows: impl IntoIterator<Item = &'a BlueskyRow>) -> [Self; QUERIES.len()] {
        let mut references = std::array::from_fn(|_| Self::default());
        for row in rows {
            let mut masks = [0u8; QUERIES.len()];
            lsm_jsonbench::tokenize_post(&row.raw_json, &mut |token| {
                for (query, mask) in QUERIES.iter().zip(&mut masks) {
                    for (i, term) in query.terms.iter().enumerate() {
                        if *term == token {
                            *mask |= 1 << i;
                        }
                    }
                }
            });
            for ((query, reference), mask) in QUERIES.iter().zip(&mut references).zip(masks) {
                let text_matches = if query.any {
                    mask != 0
                } else {
                    mask == (1 << query.terms.len()) - 1
                };
                if text_matches && query.min_time.is_none_or(|min| row.time_us >= min) {
                    reference.keys.push(row.pk.clone());
                    reference.length_sum += row.raw_json.chars().count() as u64;
                }
            }
        }
        for reference in &mut references {
            reference.keys.sort_unstable();
        }
        references
    }

    pub fn verify(&self, actual: &Self) -> Result<()> {
        ensure!(
            self.length_sum == actual.length_sum,
            "length sum {} != {}",
            actual.length_sum,
            self.length_sum
        );
        ensure!(
            self.keys.len() == actual.keys.len(),
            "key count {} != {}",
            actual.keys.len(),
            self.keys.len()
        );
        if let Some((actual, expected)) = actual.keys.iter().zip(&self.keys).find(|(a, b)| a != b) {
            anyhow::bail!("key mismatch: {actual} != {expected}");
        }
        Ok(())
    }
}

pub fn lsm_aggregate(dataset: &BlueskyDataset, query: Query, payload: bool) -> Result<Aggregate> {
    let projection: &[_] = if payload { &[RAW_JSON] } else { &[] };
    let mut scan = dataset.query_inverted(
        &query.lsm(),
        ColumnarScanOptions {
            projected_columns: projection,
            filter_bounds: (query.min_time, None),
            fill_cache: true,
            ..Default::default()
        },
    )?;
    let mut count = 0;
    let mut length_sum = 0;
    for batch in &mut scan {
        let batch = batch?;
        count += batch.selection.len();
        if payload {
            let raw = &batch.columns[0];
            for doc in batch.selection {
                length_sum += std::str::from_utf8(raw.value(doc as usize))?
                    .chars()
                    .count() as u64;
            }
        }
    }
    if payload {
        Ok(Aggregate::payload(count, length_sum))
    } else {
        ensure!(
            scan.stats().column_bytes_read[RAW_JSON] == 0,
            "count-only read raw_json"
        );
        Ok(Aggregate::count(count))
    }
}

pub fn lsm_reference(dataset: &BlueskyDataset, query: Query) -> Result<Reference> {
    let scan = dataset.query_inverted(
        &query.lsm(),
        ColumnarScanOptions {
            projected_columns: &[PRIMARY_KEY_COLUMN, RAW_JSON],
            filter_bounds: (query.min_time, None),
            ..Default::default()
        },
    )?;
    let mut result = Reference::default();
    for batch in scan {
        let batch = batch?;
        for doc in batch.selection {
            let doc = doc as usize;
            result
                .keys
                .push(std::str::from_utf8(batch.columns[0].value(doc))?.into());
            result.length_sum += std::str::from_utf8(batch.columns[1].value(doc))?
                .chars()
                .count() as u64;
        }
    }
    result.keys.sort_unstable();
    Ok(result)
}

pub fn sql_context(dataset: Arc<BlueskyDataset>) -> Result<SessionContext> {
    let context = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    context.register_table(
        "bluesky",
        Arc::new(BlueskyTableProvider::new(dataset).with_inverted_cache()),
    )?;
    register_json_udf(&context);
    Ok(context)
}

pub async fn sql_aggregate(
    context: &SessionContext,
    sql: &str,
) -> Result<(Aggregate, Arc<dyn ExecutionPlan>)> {
    let plan = context.sql(sql).await?.create_physical_plan().await?;
    let batches = collect(Arc::clone(&plan), context.task_ctx()).await?;
    ensure!(
        batches.len() == 1 && batches[0].num_rows() == 1,
        "expected a single SQL aggregate row"
    );
    let batch = &batches[0];
    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("SQL COUNT type")?;
    ensure!(!count.is_null(0), "SQL COUNT is NULL");
    let mut aggregate = Aggregate::count(usize::try_from(count.value(0))?);
    if batch.num_columns() == 2 {
        let average = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("SQL AVG type")?;
        aggregate.average = (!average.is_null(0)).then(|| average.value(0));
    }
    Ok((aggregate, plan))
}

pub async fn sql_reference(context: &SessionContext, query: Query) -> Result<Reference> {
    let (count, length_sum) =
        sql_count_sum(context, &query.sql("COUNT(*), SUM(LENGTH(raw_json))")).await?;
    let mut result = Reference {
        keys: Vec::new(),
        length_sum,
    };
    let ordered = format!("{} ORDER BY pk", query.sql("pk"));
    for batch in context.sql(&ordered).await?.collect().await? {
        let pk = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("SQL pk type")?;
        for key in pk {
            result.keys.push(key.context("NULL SQL pk")?.to_owned());
        }
    }
    ensure!(count == result.keys.len(), "SQL count and key count differ");
    Ok(result)
}

async fn sql_count_sum(context: &SessionContext, sql: &str) -> Result<(usize, u64)> {
    let batches = context.sql(sql).await?.collect().await?;
    ensure!(
        batches.len() == 1 && batches[0].num_rows() == 1,
        "expected a single SQL sum row"
    );
    let batch = &batches[0];
    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("SQL count type")?;
    ensure!(!count.is_null(0), "SQL COUNT is NULL");
    let sum = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("SQL sum type")?;
    let count = usize::try_from(count.value(0))?;
    ensure!(
        sum.is_null(0) == (count == 0),
        "SQL SUM nullability mismatch"
    );
    let sum = if sum.is_null(0) {
        0
    } else {
        u64::try_from(sum.value(0))?
    };
    Ok((count, sum))
}
