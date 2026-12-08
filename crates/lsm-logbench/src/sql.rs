use std::fmt::{self, Debug, Formatter};
use std::sync::{Arc, Mutex, Weak};

use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanBuilder, Int64Array, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{
    ColumnarValue, Expr, Operator, TableProviderFilterPushDown, TableType, Volatility, create_udf,
};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use lsm_engine::{ColumnType, ColumnarBatch, ColumnarScan, DB};

use crate::corpus::Dataset;
use crate::lsm::{self, Filters};
use crate::workload::{Answer, Metric, Mode, Query, has_token};

type DfResult<T> = datafusion::common::Result<T>;

pub fn context(db: Arc<DB>, dataset: Dataset) -> Result<SessionContext> {
    context_with_partitions(db, dataset, 1)
}

pub fn context_with_partitions(
    db: Arc<DB>,
    dataset: Dataset,
    target_partitions: usize,
) -> Result<SessionContext> {
    let context = SessionContext::new_with_config(
        SessionConfig::new().with_target_partitions(target_partitions.max(1)),
    );
    context.register_udf(create_udf(
        "has_token",
        vec![DataType::Utf8, DataType::Utf8],
        DataType::Boolean,
        Volatility::Immutable,
        Arc::new(|args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let [text, terms] = arrays.as_slice() else {
                return Err(DataFusionError::Internal(
                    "has_token requires two arguments".into(),
                ));
            };
            let text = datafusion::arrow::array::cast::as_string_array(text);
            let terms = datafusion::arrow::array::cast::as_string_array(terms);
            let mut result = BooleanBuilder::with_capacity(text.len());
            for (text, term) in text.iter().zip(terms.iter()) {
                result.append_option(text.zip(term).map(|(text, term)| has_token(text, term)));
            }
            Ok(ColumnarValue::Array(Arc::new(result.finish())))
        }),
    ));
    let fields = dataset
        .columns()
        .into_iter()
        .zip(dataset.types())
        .map(|(name, kind)| {
            Field::new(
                name,
                if kind == ColumnType::Int64 {
                    DataType::Int64
                } else {
                    DataType::Utf8
                },
                false,
            )
        })
        .collect::<Vec<_>>();
    context.register_table(
        dataset.name(),
        Arc::new(LogTable {
            db,
            dataset,
            schema: Arc::new(Schema::new(fields)),
        }),
    )?;
    Ok(context)
}

pub async fn aggregate(
    context: &SessionContext,
    dataset: Dataset,
    query: Query,
    mode: Mode,
) -> Result<Answer> {
    let batches = context
        .sql(&query.sql(dataset, mode))
        .await?
        .collect()
        .await?;
    let mut answer = Answer::default();
    for batch in batches {
        let offset = usize::from(query.group);
        let counts = integers(&batch, offset)?;
        let sums = mode
            .sum(dataset)
            .then(|| integers(&batch, offset + 1))
            .transpose()?;
        for row in 0..batch.num_rows() {
            let metric = Metric {
                rows: counts.value(row).try_into()?,
                sum: sums
                    .filter(|array| array.is_valid(row))
                    .map_or(0, |array| array.value(row)),
            };
            answer.total.rows += metric.rows;
            answer.total.sum += metric.sum;
            if query.group {
                let key = match dataset {
                    Dataset::Bgl => batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .context("level column")?
                        .value(row)
                        .to_owned(),
                    Dataset::HttpLogs => integers(&batch, 0)?.value(row).to_string(),
                };
                ensure!(
                    answer.groups.insert(key, metric).is_none(),
                    "duplicate SQL group"
                );
            }
        }
    }
    Ok(answer)
}

fn integers(batch: &RecordBatch, index: usize) -> Result<&Int64Array> {
    batch
        .column(index)
        .as_any()
        .downcast_ref()
        .context("expected Int64 SQL result")
}

struct LogTable {
    db: Arc<DB>,
    dataset: Dataset,
    schema: SchemaRef,
}

impl Debug for LogTable {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LogTable")
            .field("dataset", &self.dataset)
            .finish()
    }
}

enum Pushdown<'a> {
    Token(&'a str),
    Level(&'a str),
    MinTime(i64),
}

fn string(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(value)) | ScalarValue::Utf8View(Some(value)), _) => {
            Some(value)
        }
        _ => None,
    }
}

fn pushdown(dataset: Dataset, expr: &Expr) -> Option<Pushdown<'_>> {
    match expr {
        Expr::ScalarFunction(function) if function.name() == "has_token" => {
            let [Expr::Column(column), literal] = function.args.as_slice() else {
                return None;
            };
            let term = string(literal)?;
            (column.name == dataset.columns()[4]
                && (2..=64).contains(&term.len())
                && term.bytes().all(|byte| byte.is_ascii_alphanumeric()))
            .then_some(Pushdown::Token(term))
        }
        Expr::BinaryExpr(binary) => {
            match (binary.left.as_ref(), binary.op, binary.right.as_ref()) {
                (Expr::Column(column), Operator::Eq, literal)
                    if column.name == "level" && dataset == Dataset::Bgl =>
                {
                    Some(Pushdown::Level(string(literal)?))
                }
                (
                    Expr::Column(column),
                    Operator::GtEq,
                    Expr::Literal(ScalarValue::Int64(Some(min)), _),
                ) if column.name == "ts" => Some(Pushdown::MinTime(*min)),
                _ => None,
            }
        }
        _ => None,
    }
}

#[async_trait::async_trait]
impl TableProvider for LogTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|expr| {
                if pushdown(self.dataset, expr).is_some() {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let mut scan = Filters::default();
        for expr in filters {
            match pushdown(self.dataset, expr)
                .ok_or_else(|| DataFusionError::Internal(format!("unexpected pushdown {expr}")))?
            {
                Pushdown::Token(term) => scan.terms.push(term.to_ascii_lowercase()),
                Pushdown::Level(level) => scan.levels.push(level.to_owned()),
                Pushdown::MinTime(min) => scan.min_ts = scan.min_ts.into_iter().chain([min]).max(),
            }
        }
        let projection = projection.map_or_else(|| (0..5).collect(), <[usize]>::to_vec);
        let schema = Arc::new(self.schema.project(&projection)?);
        let target_partitions = state.config().target_partitions();
        Ok(Arc::new(LogScan {
            db: Arc::clone(&self.db),
            scan,
            projection,
            schema: Arc::clone(&schema),
            pending: Mutex::new(Vec::new()),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(target_partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        }))
    }
}

struct LogScan {
    db: Arc<DB>,
    scan: Filters,
    projection: Vec<usize>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    pending: Mutex<Vec<PendingScan>>,
}

struct PendingScan {
    task: Weak<TaskContext>,
    partitions: Vec<Option<ColumnarScan>>,
}

impl LogScan {
    fn open_partitions(&self, partitions: usize) -> DfResult<Vec<ColumnarScan>> {
        lsm::scan_partitions(&self.db, &self.scan, &self.projection, partitions)
            .map_err(|error| DataFusionError::External(error.into()))
    }

    fn open_partition(
        &self,
        partition: usize,
        context: &Arc<TaskContext>,
    ) -> DfResult<ColumnarScan> {
        let count = self.properties.output_partitioning().partition_count();
        if partition >= count {
            return Err(DataFusionError::Internal(format!(
                "invalid log partition {partition}"
            )));
        }
        if count == 1 {
            return Ok(self.open_partitions(1)?.pop().unwrap());
        }

        // DataFusion shares one TaskContext across the partitions of a query.
        // Hand out the scans from a single snapshot even if execution starts
        // out of order. Weak task references allow abandoned runs to expire.
        let task = Arc::downgrade(context);
        let mut pending = self
            .pending
            .lock()
            .map_err(|_| DataFusionError::Internal("log scan snapshot lock poisoned".into()))?;
        pending.retain(|scan| scan.task.strong_count() != 0);
        let index = if let Some(index) = pending.iter().position(|scan| scan.task.ptr_eq(&task)) {
            index
        } else {
            pending.push(PendingScan {
                task,
                partitions: self.open_partitions(count)?.into_iter().map(Some).collect(),
            });
            pending.len() - 1
        };
        let source = pending[index].partitions[partition].take().ok_or_else(|| {
            DataFusionError::Internal(format!("log partition {partition} already executed"))
        })?;
        if pending[index].partitions.iter().all(Option::is_none) {
            pending.swap_remove(index);
        }
        Ok(source)
    }
}

impl Debug for LogScan {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, formatter)
    }
}

impl DisplayAs for LogScan {
    fn fmt_as(&self, _: DisplayFormatType, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} projection={:?} filters={:?}",
            self.name(),
            self.projection,
            self.scan
        )
    }
}

impl ExecutionPlan for LogScan {
    fn name(&self) -> &str {
        if self.scan.terms.is_empty() {
            "LogColumnarScan"
        } else {
            "LogInvertedScan"
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal("LogScan is a leaf".into()))
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let source = self.open_partition(partition, &context)?;
        let schema = Arc::clone(&self.schema);
        let rows = source.map(move |batch| {
            let batch = batch.map_err(|error| DataFusionError::External(Box::new(error)))?;
            record_batch(&batch, Arc::clone(&schema))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::iter(rows),
        )))
    }
}

fn record_batch(batch: &ColumnarBatch, schema: SchemaRef) -> DfResult<RecordBatch> {
    let mut columns = Vec::with_capacity(batch.columns.len());
    for (column, field) in batch.columns.iter().zip(schema.fields()) {
        let rows = batch.selection.iter().map(|&row| row as usize);
        let array: ArrayRef = if field.data_type() == &DataType::Int64 {
            Arc::new(Int64Array::from_iter_values(
                rows.map(|row| column.int64(row)),
            ))
        } else {
            let mut strings = StringBuilder::new();
            for row in rows {
                strings.append_value(
                    std::str::from_utf8(column.value(row))
                        .map_err(|error| DataFusionError::External(Box::new(error)))?,
                );
            }
            Arc::new(strings.finish())
        };
        columns.push(array);
    }
    let options = RecordBatchOptions::default().with_row_count(Some(batch.selection.len()));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}
