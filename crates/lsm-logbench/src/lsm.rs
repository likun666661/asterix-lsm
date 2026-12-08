use std::path::Path;
use std::sync::Arc;
use std::thread;

use anyhow::{Context, Result, ensure};
use lsm_engine::{
    BatchWrite, BitmapConcurrencyMode, ColumnarScan, ColumnarScanOptions, ColumnarSchema, DB,
    DictLayout, EngineConfig, InvertedIndexConfig, InvertedQuery, PostingPolicy,
};

use crate::corpus::{Dataset, Fields, Row};
use crate::tokenize;
use crate::workload::{Answer, Mode, Query};

pub const ROARING_THRESHOLD: u32 = 2048;

pub fn open(path: &Path, dataset: Dataset, layout: DictLayout, durable: bool) -> Result<DB> {
    let mut index = InvertedIndexConfig::new(Arc::new(move |value, emit| {
        tokenize(tuple_text(dataset, value), emit)
    }));
    index.layout = layout;
    index.policy = PostingPolicy::Hybrid3Tier;
    index.roaring_threshold = ROARING_THRESHOLD;
    Ok(DB::open(
        path,
        EngineConfig {
            sync_wal: durable,
            // This engine requires the bitmap structure for PAX and inverted scans.
            // The writer supplies a known-absent predecessor and never mutates it.
            bitmap_concurrency: Some(BitmapConcurrencyMode::SideFile),
            memtable_bytes: 64 << 20,
            block_cache_bytes: 256 << 20,
            columnar_schema: Some(ColumnarSchema {
                columns: dataset.types().to_vec(),
                filter_column: Some(0),
                stripe_rows: 4096,
            }),
            inverted_index: Some(index),
            ..EngineConfig::default()
        },
    )?)
}

fn put_prefixed(tuple: &mut Vec<u8>, value: &str) {
    tuple.extend_from_slice(
        &u32::try_from(value.len())
            .expect("tuple field size")
            .to_le_bytes(),
    );
    tuple.extend_from_slice(value.as_bytes());
}

fn tuple(row: &Row) -> Vec<u8> {
    let mut value = Vec::with_capacity(row.address.len() + row.text.len() + 40);
    value.extend_from_slice(&row.ts.to_le_bytes());
    match &row.fields {
        Fields::Bgl { level, component } => {
            put_prefixed(&mut value, level);
            put_prefixed(&mut value, component);
        }
        Fields::Http { status, size } => {
            value.extend_from_slice(&status.to_le_bytes());
            value.extend_from_slice(&size.to_le_bytes());
        }
    }
    put_prefixed(&mut value, &row.address);
    value.extend_from_slice(row.text.as_bytes());
    value
}

fn tuple_text(dataset: Dataset, value: &[u8]) -> &[u8] {
    let skip = |bytes: &[u8]| {
        let length = u32::from_le_bytes(bytes[..4].try_into().expect("tuple length"));
        4 + length as usize
    };
    let mut offset = 8;
    match dataset {
        Dataset::Bgl => {
            offset += skip(&value[offset..]);
            offset += skip(&value[offset..]);
        }
        Dataset::HttpLogs => offset += 16,
    }
    offset += skip(&value[offset..]);
    &value[offset..]
}

pub fn append_one(db: &DB, id: usize, row: &Row) -> Result<()> {
    // write_batch always syncs its WAL frame. Single writes honor sync_wal.
    db.write_versioned(
        &(id as u64).to_be_bytes(),
        Some(&tuple(row)),
        None,
        None,
        Some(None),
    )?;
    Ok(())
}

pub fn append(db: &DB, rows: &[(usize, Row)]) -> Result<()> {
    let encoded = rows
        .iter()
        .map(|(id, row)| ((*id as u64).to_be_bytes(), tuple(row)))
        .collect::<Vec<_>>();
    let writes = encoded
        .iter()
        .map(|(key, value)| BatchWrite {
            key,
            value: Some(value),
            filter_key: None,
            old_filter_key: None,
            previous: Some(None),
        })
        .collect::<Vec<_>>();
    db.write_batch(&writes)?;
    Ok(())
}

pub fn settle(db: DB) -> Result<()> {
    db.flush()?;
    db.wait_for_compaction()?;
    ensure!(
        db.bitmap_stats().mutations == 0 && db.bitmap_stats().side_mutations == 0,
        "append-only database mutated a delete bitmap"
    );
    db.close()?;
    Ok(())
}

#[derive(Default, Clone, Debug)]
pub(crate) struct Filters {
    pub terms: Vec<String>,
    pub levels: Vec<String>,
    pub min_ts: Option<i64>,
}

pub(crate) fn scan_partitions(
    db: &DB,
    filters: &Filters,
    projection: &[usize],
    partitions: usize,
) -> Result<Vec<ColumnarScan>> {
    let options = ColumnarScanOptions {
        projected_columns: projection,
        filter_bounds: (filters.min_ts, None),
        eq_filters: &filters
            .levels
            .iter()
            .map(|level| (1, level.as_bytes()))
            .collect::<Vec<_>>(),
        fill_cache: true,
    };
    if filters.terms.is_empty() {
        Ok(db.scan_columnar_partitions(options, partitions)?)
    } else {
        let inverted = match filters.terms.as_slice() {
            [term] => InvertedQuery::Term(term.clone()),
            terms => InvertedQuery::All(terms.to_vec()),
        };
        Ok(db.query_inverted_partitions(&inverted, options, partitions)?)
    }
}

pub fn count(db: &DB) -> Result<u64> {
    scan_partitions(db, &Filters::default(), &[], 1)?
        .pop()
        .unwrap()
        .try_fold(0, |count, batch| Ok(count + batch?.selection.len() as u64))
}

pub fn aggregate(db: &DB, dataset: Dataset, query: Query, mode: Mode) -> Result<Answer> {
    aggregate_parallel(db, dataset, query, mode, 1)
}

pub fn aggregate_parallel(
    db: &DB,
    dataset: Dataset,
    query: Query,
    mode: Mode,
    partitions: usize,
) -> Result<Answer> {
    let filters = Filters {
        terms: query.terms.iter().map(ToString::to_string).collect(),
        levels: query.level.map(str::to_owned).into_iter().collect(),
        min_ts: query.min_ts,
    };
    let group_column = mode == Mode::Group || query.status.is_some();
    let sum_column = mode.sum(dataset).then_some(match dataset {
        Dataset::Bgl => 4,
        Dataset::HttpLogs => 2,
    });
    let projection = group_column
        .then_some(1)
        .into_iter()
        .chain(sum_column)
        .collect::<Vec<_>>();
    let mut scans = scan_partitions(db, &filters, &projection, partitions)?;
    let aggregate = |scan| {
        aggregate_partition(
            scan,
            dataset,
            query,
            mode,
            group_column,
            sum_column.is_some(),
        )
    };
    if scans.len() == 1 {
        return aggregate(scans.pop().unwrap());
    }
    thread::scope(|scope| {
        let readers = scans
            .into_iter()
            .map(|scan| scope.spawn(move || aggregate(scan)))
            .collect::<Vec<_>>();
        let mut answer = Answer::default();
        for reader in readers {
            answer.merge(reader.join().ok().context("scan worker panicked")??);
        }
        Ok(answer)
    })
}

fn aggregate_partition(
    scan: ColumnarScan,
    dataset: Dataset,
    query: Query,
    mode: Mode,
    group_column: bool,
    sum_column: bool,
) -> Result<Answer> {
    let mut answer = Answer::default();
    for batch in scan {
        let batch = batch?;
        if !group_column && !sum_column {
            answer.total.rows += batch.selection.len() as u64;
            continue;
        }
        for row in batch.selection.into_iter().map(|row| row as usize) {
            if query
                .status
                .is_some_and(|status| batch.columns[0].int64(row) != status)
            {
                continue;
            }
            let group = (mode == Mode::Group).then(|| match dataset {
                Dataset::Bgl => std::str::from_utf8(batch.columns[0].value(row))
                    .expect("UTF-8 level")
                    .to_owned(),
                Dataset::HttpLogs => batch.columns[0].int64(row).to_string(),
            });
            let sum = if sum_column {
                let chunk = &batch.columns[usize::from(group_column)];
                match dataset {
                    Dataset::Bgl => std::str::from_utf8(chunk.value(row))?.chars().count() as i64,
                    Dataset::HttpLogs => chunk.int64(row),
                }
            } else {
                0
            };
            answer.add(group, sum);
        }
    }
    Ok(answer)
}
