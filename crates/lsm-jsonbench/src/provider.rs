use std::fmt::{self, Debug, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int64Builder, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{
    ColumnarValue, Expr, TableProviderFilterPushDown, TableType, Volatility, create_udf,
};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use datafusion::prelude::SessionContext;
use lsm_engine::{
    ColumnarBatch, ColumnarScan, ColumnarScanOptions, ColumnarScanStats, InvertedIndexStats,
    InvertedQuery, PRIMARY_KEY_COLUMN,
};

use crate::BlueskyDataset;
use crate::dataset::{COLLECTION, DID, RAW_JSON, SQL_COLUMNS, SecondaryCandidate, TIME};
use crate::json_path;
use crate::predicate::{DidSpan, Predicates, TimeBounds};
use crate::row::{corrupt, utf8};

pub struct BlueskyTableProvider {
    dataset: Arc<BlueskyDataset>,
    schema: SchemaRef,
    inverted_fill_cache: bool,
}

impl BlueskyTableProvider {
    pub fn new(dataset: Arc<BlueskyDataset>) -> Self {
        Self {
            dataset,
            inverted_fill_cache: false,
            schema: Arc::new(Schema::new(vec![
                Field::new("pk", DataType::Utf8, false),
                Field::new("did", DataType::Utf8, false),
                Field::new("collection", DataType::Utf8, false),
                Field::new("kind", DataType::Utf8, false),
                Field::new("operation", DataType::Utf8, false),
                Field::new("time_us", DataType::Int64, false),
                Field::new("raw_json", DataType::Utf8, false),
            ])),
        }
    }

    pub fn with_inverted_cache(mut self) -> Self {
        self.inverted_fill_cache = true;
        self
    }
}

impl Debug for BlueskyTableProvider {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BlueskyTableProvider")
            .finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl TableProvider for BlueskyTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|expr| {
                if Predicates::parse(expr)
                    .is_some_and(|parts| parts.text.is_none() || self.dataset.has_inverted())
                {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut predicates = Predicates::default();
        for filter in filters {
            let supported = Predicates::parse(filter).ok_or_else(|| {
                DataFusionError::Internal(format!("unsupported Bluesky pushdown: {filter}"))
            })?;
            predicates.intersect(supported);
        }
        let projection = projection.map_or_else(
            || (0..self.schema.fields.len()).collect(),
            <[usize]>::to_vec,
        );
        let schema = Arc::new(self.schema.project(&projection)?);
        let projection: Vec<_> = projection
            .into_iter()
            .map(|column| SQL_COLUMNS[column])
            .collect();
        let mode = if let Some(query) = predicates.text {
            ScanMode::Inverted {
                query,
                did: predicates.did,
            }
        } else if let Some(spans) = predicates.did {
            ScanMode::Secondary {
                spans,
                index_only: predicates.time.is_none()
                    && predicates.equality.is_empty()
                    && projection
                        .iter()
                        .all(|&column| matches!(column, PRIMARY_KEY_COLUMN | DID)),
            }
        } else {
            ScanMode::Columnar
        };
        Ok(Arc::new(BlueskyScanExec {
            mode,
            inverted_fill_cache: self.inverted_fill_cache,
            time: predicates.time,
            equality: predicates.equality,
            dataset: Arc::clone(&self.dataset),
            projection,
            schema: Arc::clone(&schema),
            limit,
            metrics: ExecutionPlanMetricsSet::new(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        }))
    }
}

#[derive(Clone, Debug)]
enum ScanMode {
    Inverted {
        query: InvertedQuery,
        did: Option<Vec<DidSpan>>,
    },
    Secondary {
        spans: Vec<DidSpan>,
        index_only: bool,
    },
    Columnar,
}

struct BlueskyScanExec {
    mode: ScanMode,
    inverted_fill_cache: bool,
    time: Option<TimeBounds>,
    equality: Vec<(usize, String)>,
    dataset: Arc<BlueskyDataset>,
    projection: Vec<usize>,
    schema: SchemaRef,
    limit: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
    properties: Arc<PlanProperties>,
}

impl Debug for BlueskyScanExec {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, formatter)
    }
}

impl DisplayAs for BlueskyScanExec {
    fn fmt_as(&self, _: DisplayFormatType, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.name())?;
        write!(
            formatter,
            ": time_us={:?}, equality={:?}",
            self.time, self.equality
        )?;
        match &self.mode {
            ScanMode::Inverted { query, .. } => write!(
                formatter,
                ", query={query:?}, projection={:?}",
                self.projection
            ),
            ScanMode::Columnar => {
                write!(formatter, ", zone_map=true, bitmap=true, fill_cache=false")
            }
            ScanMode::Secondary { spans, index_only } => write!(
                formatter,
                ", did_spans={}, batched=true, stateful=true, index_only={index_only}",
                spans.len()
            ),
        }
    }
}

impl ExecutionPlan for BlueskyScanExec {
    fn name(&self) -> &str {
        match self.mode {
            ScanMode::Inverted { .. } => "BlueskyInvertedIndexExec",
            ScanMode::Columnar => "BlueskyColumnarScanExec",
            ScanMode::Secondary { .. } => "BlueskySecondaryIndexExec",
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal("Bluesky scan is a leaf".into()))
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "Bluesky has no partition {partition}"
            )));
        }
        let schema = Arc::clone(&self.schema);
        let projection = self.projection.clone();
        let limit = self.limit.unwrap_or(usize::MAX);
        let batch_size = context.session_config().batch_size().max(1);
        let source = match &self.mode {
            ScanMode::Columnar | ScanMode::Inverted { .. } => {
                let time = self.time.unwrap_or_default();
                let eq_filters = self
                    .equality
                    .iter()
                    .map(|(i, value)| (*i, value.as_bytes()))
                    .collect::<Vec<_>>();
                let mut read_projection = projection.clone();
                let did_filter = if let ScanMode::Inverted {
                    did: Some(spans), ..
                } = &self.mode
                {
                    let did_slot = read_projection
                        .iter()
                        .position(|&i| i == DID)
                        .unwrap_or_else(|| {
                            read_projection.push(DID);
                            read_projection.len() - 1
                        });
                    Some((did_slot, spans.clone()))
                } else {
                    None
                };
                let options = ColumnarScanOptions {
                    projected_columns: &read_projection,
                    filter_bounds: (time.min, time.max),
                    eq_filters: &eq_filters,
                    fill_cache: self.inverted_fill_cache
                        && matches!(self.mode, ScanMode::Inverted { .. }),
                };
                let scan = match &self.mode {
                    ScanMode::Inverted { query, .. } => self.dataset.query_inverted(query, options),
                    _ => self.dataset.columnar_scan(options),
                }
                .map_err(external)?;
                Source::Columnar {
                    scan: Box::new(scan),
                    pending: None,
                    did_filter,
                }
            }
            ScanMode::Secondary { spans, index_only } => Source::Secondary {
                dataset: Arc::clone(&self.dataset),
                candidates: self
                    .dataset
                    .secondary_candidates(spans)
                    .map_err(external)?
                    .into_iter(),
                time: self.time,
                equality: self.equality.clone(),
                index_only: *index_only,
            },
        };
        let mut primary_projection = projection.clone();
        primary_projection.extend(self.equality.iter().map(|(column, _)| *column));
        if self.time.is_some() {
            primary_projection.push(TIME);
        }
        primary_projection.retain(|column| !matches!(*column, PRIMARY_KEY_COLUMN | DID));
        primary_projection.sort_unstable();
        primary_projection.dedup();
        let stream = ScanStream {
            source,
            schema: Arc::clone(&schema),
            projection,
            primary_projection,
            limit,
            batch_size,
            metrics: ScanMetrics::new(
                &self.metrics,
                partition,
                matches!(self.mode, ScanMode::Inverted { .. }),
            ),
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(stream),
        )))
    }
}

enum Source {
    Columnar {
        scan: Box<ColumnarScan>,
        pending: Option<(ColumnarBatch, usize)>,
        did_filter: Option<(usize, Vec<DidSpan>)>,
    },
    Secondary {
        dataset: Arc<BlueskyDataset>,
        candidates: std::vec::IntoIter<SecondaryCandidate>,
        time: Option<TimeBounds>,
        equality: Vec<(usize, String)>,
        index_only: bool,
    },
}

struct ScanStream {
    source: Source,
    schema: SchemaRef,
    projection: Vec<usize>,
    primary_projection: Vec<usize>,
    limit: usize,
    batch_size: usize,
    metrics: ScanMetrics,
}

impl Iterator for ScanStream {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.limit == 0 {
            return None;
        }
        let result = self.next_batch();
        match &result {
            Some(Ok(batch)) => self.limit -= batch.num_rows(),
            Some(Err(_)) => self.limit = 0,
            None => (),
        }
        result
    }
}

impl ScanStream {
    fn next_batch(&mut self) -> Option<Result<RecordBatch>> {
        let capacity = self.batch_size.min(self.limit);
        match &mut self.source {
            Source::Columnar {
                scan,
                pending,
                did_filter,
            } => {
                while pending.is_none() {
                    let next = scan.next();
                    self.metrics.add(scan.stats(), true);
                    if let Some(stats) = scan.inverted_stats() {
                        self.metrics.add_inverted(stats, scan.stats());
                    }
                    let mut batch = match next? {
                        Ok(batch) => batch,
                        Err(error) => return Some(Err(external(error))),
                    };
                    if let Some((slot, spans)) = did_filter {
                        let did = &batch.columns[*slot];
                        let mut key = Vec::new();
                        batch.selection.retain(|&row| {
                            key.clear();
                            key.extend_from_slice(did.value(row as usize));
                            key.push(0);
                            let i = spans.partition_point(|span| span.end <= key);
                            spans.get(i).is_some_and(|span| span.start <= key)
                        });
                    }
                    if !batch.selection.is_empty() {
                        *pending = Some((batch, 0));
                    }
                }
                let (batch, start) = pending.as_mut().unwrap();
                let end = batch.selection.len().min(*start + capacity);
                let result =
                    columnar_batch(&self.schema, &batch.columns, &batch.selection[*start..end]);
                *start = end;
                if end == batch.selection.len() {
                    *pending = None;
                }
                Some(result)
            }
            Source::Secondary {
                dataset,
                candidates,
                time,
                equality,
                index_only,
            } => {
                while !candidates.as_slice().is_empty() {
                    let selected = candidates.by_ref().take(capacity).collect::<Vec<_>>();
                    let mut builders = builders(&self.projection, selected.len());
                    let mut rows = 0;
                    if *index_only {
                        for entry in &selected {
                            if let Err(error) =
                                append_covered(&mut builders, &self.projection, entry)
                            {
                                return Some(Err(external(error)));
                            }
                            rows += 1;
                        }
                    } else {
                        let lookup =
                            match dataset.primary_values(&selected, &self.primary_projection) {
                                Ok(result) => result,
                                Err(error) => return Some(Err(external(error))),
                            };
                        self.metrics.add(&lookup.column_stats, false);
                        for (entry, value) in selected.iter().zip(lookup.values) {
                            let result = value
                                .as_ref()
                                .ok_or_else(|| corrupt("PKI entry has no Bluesky primary"))
                                .and_then(|value| {
                                    append_secondary(
                                        &mut builders,
                                        &self.projection,
                                        entry,
                                        ProjectedFields {
                                            columns: &self.primary_projection,
                                            value,
                                        },
                                        *time,
                                        equality,
                                    )
                                });
                            match result {
                                Ok(added) => rows += usize::from(added),
                                Err(error) => return Some(Err(external(error))),
                            }
                        }
                    }
                    if rows != 0 {
                        return Some(finish_batch(
                            &self.schema,
                            builders.into_iter().map(Builder::finish).collect(),
                            rows,
                        ));
                    }
                }
                None
            }
        }
    }
}

const PAYLOAD_METRICS: [&str; 6] = [
    "time_us_bytes_read",
    "did_bytes_read",
    "collection_bytes_read",
    "kind_bytes_read",
    "operation_bytes_read",
    "raw_json_bytes_read",
];

struct ScanMetrics {
    counters: Vec<(&'static str, datafusion::physical_plan::metrics::Count)>,
    previous: Vec<u64>,
    inverted: Vec<(datafusion::physical_plan::metrics::Count, u64)>,
}

impl ScanMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize, inverted: bool) -> Self {
        let counters: Vec<_> = [
            "primary_block_reads",
            "components_total",
            "components_pruned",
            "stripes_total",
            "stripes_pruned",
            "stripes_read",
            "bitmap_entries_skipped",
            "primary_key_bytes_read",
            "sequence_bytes_read",
            "column_bytes_read",
        ]
        .into_iter()
        .chain(PAYLOAD_METRICS)
        .map(|name| (name, MetricBuilder::new(metrics).counter(name, partition)))
        .collect();
        Self {
            inverted: [
                "inline_hits",
                "for_delta_hits",
                "roaring_hits",
                "pst_bytes_read",
                "dict_bytes_read",
                "bitmap_rows_filtered",
                "primary_column_bytes_read",
            ]
            .into_iter()
            .filter(|_| inverted)
            .map(|name| (MetricBuilder::new(metrics).counter(name, partition), 0))
            .collect(),
            previous: vec![0; counters.len()],
            counters,
        }
    }

    fn add_inverted(&mut self, stats: &InvertedIndexStats, columns: &ColumnarScanStats) {
        for ((metric, previous), count) in self.inverted.iter_mut().zip([
            stats.inline_hits,
            stats.for_delta_hits,
            stats.roaring_hits,
            stats.pst_bytes_read,
            stats.dict_bytes_read,
            stats.bitmap_rows_filtered,
            columns.primary_key_bytes_read
                + columns.sequence_bytes_read
                + columns.column_bytes_read.iter().sum::<u64>(),
        ]) {
            metric.add((count - *previous) as usize);
            *previous = count;
        }
    }

    fn add(&mut self, stats: &ColumnarScanStats, cumulative: bool) {
        let added = [
            stats.primary_block_reads,
            stats.components_total,
            stats.components_pruned,
            stats.stripes_total,
            stats.stripes_pruned,
            stats.stripes_read,
            stats.bitmap_entries_skipped,
            stats.primary_key_bytes_read,
            stats.sequence_bytes_read,
            stats.column_bytes_read.iter().sum(),
        ]
        .into_iter()
        .chain(stats.column_bytes_read.iter().copied());
        for ((_, metric), (before, count)) in self
            .counters
            .iter()
            .zip(self.previous.iter_mut().zip(added))
        {
            if cumulative {
                metric.add((count - *before) as usize);
                *before = count;
            } else {
                metric.add(count as usize);
            }
        }
    }
}

enum Builder {
    String(StringBuilder),
    Int64(Int64Builder),
}

impl Builder {
    fn finish(self) -> ArrayRef {
        match self {
            Self::String(mut builder) => Arc::new(builder.finish()),
            Self::Int64(mut builder) => Arc::new(builder.finish()),
        }
    }
}

fn builders(projection: &[usize], rows: usize) -> Vec<Builder> {
    projection
        .iter()
        .map(|&column| {
            if column == TIME {
                Builder::Int64(Int64Builder::with_capacity(rows))
            } else {
                Builder::String(StringBuilder::with_capacity(
                    rows,
                    rows * string_capacity(column),
                ))
            }
        })
        .collect()
}

fn string_capacity(column: usize) -> usize {
    match column {
        PRIMARY_KEY_COLUMN => 80,
        DID => 32,
        RAW_JSON => 512,
        _ => 24,
    }
}

fn columnar_batch(
    schema: &SchemaRef,
    columns: &[lsm_engine::ColumnChunk],
    selection: &[u32],
) -> Result<RecordBatch> {
    let mut arrays = Vec::with_capacity(columns.len());
    for (column, chunk) in schema.fields().iter().zip(columns) {
        let array: ArrayRef = if column.data_type() == &DataType::Int64 {
            let values = selection.iter().map(|&i| chunk.int64(i as usize));
            Arc::new(datafusion::arrow::array::Int64Array::from_iter_values(
                values,
            ))
        } else {
            let mut builder = StringBuilder::with_capacity(
                selection.len(),
                selection.len()
                    * string_capacity(match column.name().as_str() {
                        "pk" => PRIMARY_KEY_COLUMN,
                        "did" => DID,
                        "raw_json" => RAW_JSON,
                        _ => COLLECTION,
                    }),
            );
            if let Some(dictionary) = chunk.dictionary() {
                let dictionary = dictionary
                    .iter()
                    .map(|value| utf8(value))
                    .collect::<lsm_engine::Result<Vec<_>>>()
                    .map_err(external)?;
                for &row in selection {
                    builder.append_value(dictionary[chunk.code(row as usize)]);
                }
            } else {
                for &row in selection {
                    builder.append_value(utf8(chunk.value(row as usize)).map_err(external)?);
                }
            }
            Arc::new(builder.finish())
        };
        arrays.push(array);
    }
    finish_batch(schema, arrays, selection.len())
}

fn finish_batch(schema: &SchemaRef, arrays: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )?)
}

fn append_covered(
    builders: &mut [Builder],
    projection: &[usize],
    entry: &SecondaryCandidate,
) -> lsm_engine::Result<()> {
    for (builder, &column) in builders.iter_mut().zip(projection) {
        let Builder::String(builder) = builder else {
            unreachable!("covered column type")
        };
        builder.append_value(utf8(if column == PRIMARY_KEY_COLUMN {
            &entry.pk
        } else {
            &entry.did
        })?);
    }
    Ok(())
}

struct ProjectedFields<'a> {
    columns: &'a [usize],
    value: &'a lsm_engine::ProjectedValue,
}

impl ProjectedFields<'_> {
    fn get(&self, column: usize) -> &[u8] {
        let index = self
            .columns
            .binary_search(&column)
            .expect("projected column");
        self.value.fields().nth(index).expect("projected field")
    }
}

fn append_secondary(
    builders: &mut [Builder],
    projection: &[usize],
    entry: &SecondaryCandidate,
    fields: ProjectedFields<'_>,
    time: Option<TimeBounds>,
    equality: &[(usize, String)],
) -> lsm_engine::Result<bool> {
    let read_time = || i64::from_le_bytes(fields.get(TIME).try_into().expect("time column"));
    if time.is_some_and(|time| !time.contains(read_time()))
        || equality
            .iter()
            .any(|(column, expected)| fields.get(*column) != expected.as_bytes())
    {
        return Ok(false);
    }
    for (builder, &column) in builders.iter_mut().zip(projection) {
        match builder {
            Builder::String(builder) => {
                let bytes = match column {
                    PRIMARY_KEY_COLUMN => &entry.pk,
                    DID => &entry.did,
                    i => fields.get(i),
                };
                builder.append_value(utf8(bytes)?);
            }
            Builder::Int64(builder) => builder.append_value(read_time()),
        }
    }
    Ok(true)
}

/// Extract a string at a dot-separated JSON object path, such as
/// `$.commit.record.text`. Missing keys and non-string values yield SQL NULL.
pub fn register_json_udf(context: &SessionContext) {
    crate::text::register(context);
    context.register_udf(create_udf(
        "json_get_str",
        vec![DataType::Utf8, DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let json = datafusion::arrow::array::cast::as_string_array(&arrays[0]);
            let paths = datafusion::arrow::array::cast::as_string_array(&arrays[1]);
            let mut values = StringBuilder::with_capacity(json.len(), json.len() * 32);
            for (raw, path) in json.iter().zip(paths.iter()) {
                if let Some(value) = raw
                    .zip(path)
                    .and_then(|(raw, path)| json_path::extract(raw, path))
                {
                    value.write_to(&mut values).map_err(external)?;
                    values.append_value("");
                } else {
                    values.append_null();
                }
            }
            Ok(ColumnarValue::Array(Arc::new(values.finish())))
        }),
    ));
}

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}
