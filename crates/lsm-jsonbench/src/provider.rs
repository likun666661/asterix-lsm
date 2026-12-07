use std::fmt::{self, Debug, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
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
use futures::TryStreamExt;
use lsm_engine::{KeyValue, ScanStats};

use crate::BlueskyDataset;
use crate::predicate::{DidSpan, Predicates, TimeBounds};
use crate::row::{RowRef, utf8};

pub struct BlueskyTableProvider {
    dataset: Arc<BlueskyDataset>,
    schema: SchemaRef,
}

impl BlueskyTableProvider {
    pub fn new(dataset: Arc<BlueskyDataset>) -> Self {
        Self {
            dataset,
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
                if Predicates::parse(expr).is_some() {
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
        let mode = if let Some(spans) = predicates.did {
            ScanMode::Secondary {
                spans,
                time: predicates.time,
                index_only: predicates.time.is_none()
                    && projection.iter().all(|&column| column < 2),
            }
        } else if let Some(time) = predicates.time {
            ScanMode::Range(time)
        } else {
            ScanMode::Full
        };
        Ok(Arc::new(BlueskyScanExec {
            mode,
            dataset: Arc::clone(&self.dataset),
            projection,
            schema: Arc::clone(&schema),
            limit,
            metrics: ExecutionPlanMetricsSet::new(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        }))
    }
}

#[derive(Clone, Debug)]
enum ScanMode {
    Secondary {
        spans: Vec<DidSpan>,
        time: Option<TimeBounds>,
        index_only: bool,
    },
    Range(TimeBounds),
    Full,
}

impl ScanMode {
    fn read(
        &self,
        dataset: &BlueskyDataset,
    ) -> lsm_engine::Result<(Vec<KeyValue>, Option<ScanStats>)> {
        match self {
            Self::Full => Ok((dataset.full_scan()?, None)),
            Self::Range(time) => {
                let (rows, stats) = dataset.range_scan(*time)?;
                Ok((rows, Some(stats)))
            }
            Self::Secondary {
                spans,
                time,
                index_only,
            } => {
                let mut rows = dataset.secondary_scan(spans, *index_only)?;
                if let Some(time) = time {
                    let mut error = Ok(());
                    rows.retain(|(pk, value)| match RowRef::decode(pk, value) {
                        Ok(row) => time.contains(row.time_us),
                        Err(err) => {
                            error = Err(err);
                            false
                        }
                    });
                    error?;
                }
                Ok((rows, None))
            }
        }
    }
}

struct BlueskyScanExec {
    mode: ScanMode,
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
        match &self.mode {
            ScanMode::Full => Ok(()),
            ScanMode::Range(bounds) => write!(
                formatter,
                ": time_us={bounds:?}, zone_map=true, bitmap=true"
            ),
            ScanMode::Secondary {
                spans,
                time,
                index_only,
            } => write!(
                formatter,
                ": did_spans={}, time_us={time:?}, batched=true, stateful=true, index_only={index_only}",
                spans.len()
            ),
        }
    }
}

impl ExecutionPlan for BlueskyScanExec {
    fn name(&self) -> &str {
        match self.mode {
            ScanMode::Full => "BlueskyFullScanExec",
            ScanMode::Range(_) => "BlueskyRangeFilterScanExec",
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
        let dataset = Arc::clone(&self.dataset);
        let mode = self.mode.clone();
        let metrics = self.metrics.clone();
        let limit = self.limit.unwrap_or(usize::MAX);
        let batch_size = context.session_config().batch_size().max(1);
        let read = futures::stream::once(async move {
            let index_only = matches!(
                mode,
                ScanMode::Secondary {
                    index_only: true,
                    ..
                }
            );
            let mut rows = tokio::task::spawn_blocking(move || {
                let before = dataset.primary_metrics().block_reads;
                let (rows, stats) = mode.read(&dataset)?;
                let block_reads = dataset.primary_metrics().block_reads - before;
                MetricBuilder::new(&metrics)
                    .counter("primary_block_reads", partition)
                    .add(block_reads as usize);
                if let Some(stats) = stats {
                    for (name, count) in [
                        ("components_total", stats.components_total),
                        ("components_pruned", stats.components_pruned),
                        ("bitmap_entries_skipped", stats.entries_bitmap_skipped),
                    ] {
                        MetricBuilder::new(&metrics)
                            .counter(name, partition)
                            .add(count as usize);
                    }
                }
                Ok::<_, lsm_engine::Error>(rows)
            })
            .await
            .map_err(external)?
            .map_err(external)?
            .into_iter()
            .take(limit);
            let batches = std::iter::from_fn(move || {
                let rows: Vec<_> = rows.by_ref().take(batch_size).collect();
                (!rows.is_empty()).then(|| make_batch(&schema, &projection, &rows, index_only))
            });
            Ok::<_, DataFusionError>(futures::stream::iter(batches))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            read,
        )))
    }
}

fn make_batch(
    schema: &SchemaRef,
    projection: &[usize],
    rows: &[KeyValue],
    index_only: bool,
) -> Result<RecordBatch> {
    let decoded = if index_only || projection.is_empty() {
        Vec::new()
    } else {
        rows.iter()
            .map(|(pk, value)| RowRef::decode(pk, value))
            .collect::<lsm_engine::Result<Vec<_>>>()
            .map_err(external)?
    };
    let columns = projection
        .iter()
        .map(|&column| -> Result<ArrayRef> {
            if index_only {
                let values = rows
                    .iter()
                    .map(|(pk, did)| utf8(if column == 0 { pk } else { did }))
                    .collect::<lsm_engine::Result<Vec<_>>>()
                    .map_err(external)?;
                Ok(Arc::new(StringArray::from_iter_values(values)))
            } else if column == 5 {
                Ok(Arc::new(Int64Array::from_iter_values(
                    decoded.iter().map(|row| row.time_us),
                )))
            } else {
                Ok(Arc::new(StringArray::from_iter_values(decoded.iter().map(
                    |row| match column {
                        0 => row.pk,
                        1 => row.did,
                        2 => row.collection,
                        3 => row.kind,
                        4 => row.operation,
                        6 => row.raw_json,
                        _ => unreachable!("schema column"),
                    },
                ))))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )?)
}

/// Extract a string at a dot-separated JSON object path, such as
/// `$.commit.record.text`. Missing keys and non-string values yield SQL NULL.
pub fn register_json_udf(context: &SessionContext) {
    context.register_udf(create_udf(
        "json_get_str",
        vec![DataType::Utf8, DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let json = datafusion::arrow::array::cast::as_string_array(&arrays[0]);
            let paths = datafusion::arrow::array::cast::as_string_array(&arrays[1]);
            let values: StringArray = json
                .iter()
                .zip(paths.iter())
                .map(|(raw, path)| {
                    let path = path?.strip_prefix("$.")?;
                    let json: serde_json::Value = serde_json::from_str(raw?).ok()?;
                    let value = path
                        .split('.')
                        .try_fold(&json, |value, field| value.get(field))?;
                    value.as_str().map(str::to_owned)
                })
                .collect();
            Ok(ColumnarValue::Array(Arc::new(values)))
        }),
    ));
}

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}
