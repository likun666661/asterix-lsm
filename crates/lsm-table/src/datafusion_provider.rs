use std::fmt::{self, Debug, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::{StreamExt, TryStreamExt};

use crate::{Bounds, Dataset, MaintenanceStrategy, Navigation, Tweet, ValidationMode};

#[derive(Default)]
struct Predicates {
    user: Option<Bounds>,
    time: Option<Bounds>,
}

impl Predicates {
    fn add(&mut self, column: Column, bounds: Bounds) {
        let slot = match column {
            Column::User => &mut self.user,
            Column::Time => &mut self.time,
        };
        slot.get_or_insert(Bounds::ALL).intersect(bounds);
    }
}

#[derive(Clone, Copy)]
enum Column {
    User,
    Time,
}

fn column(expr: &Expr) -> Option<Column> {
    let Expr::Column(column) = expr else {
        return None;
    };
    match column.name.as_str() {
        "user_id" => Some(Column::User),
        "created_ts" => Some(Column::Time),
        _ => None,
    }
}

fn integer(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(ScalarValue::Int64(value), _) => *value,
        Expr::Literal(ScalarValue::Int32(value), _) => value.map(i64::from),
        Expr::Literal(ScalarValue::Int16(value), _) => value.map(i64::from),
        Expr::Literal(ScalarValue::Int8(value), _) => value.map(i64::from),
        _ => None,
    }
}

fn push(expr: &Expr, result: &mut Predicates) -> Option<()> {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            push(&binary.left, result)?;
            push(&binary.right, result)
        }
        Expr::Between(between) if !between.negated => {
            let column = column(&between.expr)?;
            result.add(
                column,
                Bounds::closed(integer(&between.low)?, integer(&between.high)?),
            );
            Some(())
        }
        Expr::BinaryExpr(binary) => {
            let (column, value, op) = if let Some(column) = column(&binary.left) {
                (column, integer(&binary.right)?, binary.op)
            } else {
                (
                    column(&binary.right)?,
                    integer(&binary.left)?,
                    match binary.op {
                        Operator::Gt => Operator::Lt,
                        Operator::GtEq => Operator::LtEq,
                        Operator::Lt => Operator::Gt,
                        Operator::LtEq => Operator::GtEq,
                        other => other,
                    },
                )
            };
            let bounds = match op {
                Operator::Eq => Bounds::closed(value, value),
                Operator::LtEq => Bounds {
                    min: None,
                    max: Some(value),
                },
                Operator::GtEq => Bounds {
                    min: Some(value),
                    max: None,
                },
                Operator::Lt => value.checked_sub(1).map_or(Bounds::EMPTY, |max| Bounds {
                    min: None,
                    max: Some(max),
                }),
                Operator::Gt => value.checked_add(1).map_or(Bounds::EMPTY, |min| Bounds {
                    min: Some(min),
                    max: None,
                }),
                _ => return None,
            };
            result.add(column, bounds);
            Some(())
        }
        _ => None,
    }
}

pub struct AsterixTableProvider {
    dataset: Arc<Dataset>,
    schema: SchemaRef,
    force_full_scan: bool,
}

impl AsterixTableProvider {
    pub fn new(dataset: Arc<Dataset>) -> Self {
        Self {
            dataset,
            schema: Self::tweet_schema(),
            force_full_scan: false,
        }
    }

    pub fn with_full_scan(mut self) -> Self {
        self.force_full_scan = true;
        self
    }

    pub fn tweet_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("user_id", DataType::Int64, false),
            Field::new("created_ts", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]))
    }
}

impl Debug for AsterixTableProvider {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AsterixTableProvider")
            .field("strategy", &self.dataset.strategy())
            .field("force_full_scan", &self.force_full_scan)
            .finish()
    }
}

#[async_trait::async_trait]
impl TableProvider for AsterixTableProvider {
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
            .map(|filter| {
                if !self.force_full_scan && push(filter, &mut Predicates::default()).is_some() {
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
        if !self.force_full_scan {
            for filter in filters {
                if push(filter, &mut predicates).is_none() {
                    return Err(DataFusionError::Internal(
                        "Asterix received an unsupported pushed predicate".into(),
                    ));
                }
            }
        }
        let projection = projection.map_or_else(|| (0..4).collect(), <[usize]>::to_vec);
        let schema = Arc::new(self.schema.project(&projection)?);
        let plan = ScanPlan {
            dataset: Arc::clone(&self.dataset),
            projection,
            schema: Arc::clone(&schema),
            limit,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Final,
                Boundedness::Bounded,
            )),
        };
        if let Some(user) = predicates.user {
            let index_only =
                predicates.time.is_none() && plan.projection.iter().all(|&column| column < 2);
            Ok(Arc::new(AsterixSecondaryIndexExec {
                plan,
                user,
                time: predicates.time,
                index_only,
            }))
        } else if let Some(time) = predicates.time {
            Ok(Arc::new(AsterixRangeFilterScanExec { plan, time }))
        } else {
            Ok(Arc::new(AsterixFullScanExec { plan }))
        }
    }
}

#[derive(Clone)]
struct ScanPlan {
    dataset: Arc<Dataset>,
    projection: Vec<usize>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    limit: Option<usize>,
}

impl ScanPlan {
    fn execute(
        &self,
        partition: usize,
        context: &TaskContext,
        read: impl FnOnce(&Dataset) -> lsm_engine::Result<Rows> + Send + 'static,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "Asterix has no partition {partition}"
            )));
        }
        let plan = self.clone();
        let batch_size = context.session_config().batch_size().max(1);
        let read = futures::stream::once(async move {
            let mut rows = tokio::task::spawn_blocking(move || read(&plan.dataset))
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))?
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            rows.truncate(plan.limit.unwrap_or(usize::MAX));
            let schema = plan.schema;
            let projection = plan.projection;
            Ok::<_, DataFusionError>(match rows {
                Rows::Full(rows) => {
                    futures::stream::iter(batches(rows.into_iter(), batch_size, move |rows| {
                        full_batch(rows, &projection, &schema)
                    }))
                    .boxed()
                }
                Rows::Covered(rows) => {
                    futures::stream::iter(batches(rows.into_iter(), batch_size, move |rows| {
                        index_batch(rows, &projection, &schema)
                    }))
                    .boxed()
                }
            })
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            read,
        )))
    }
}

enum Rows {
    Full(Vec<Tweet>),
    Covered(Vec<(i64, i64)>),
}

fn batches<T>(
    mut rows: impl Iterator<Item = T>,
    size: usize,
    build: impl Fn(&[T]) -> Result<RecordBatch>,
) -> impl Iterator<Item = Result<RecordBatch>> {
    std::iter::from_fn(move || {
        let next: Vec<_> = rows.by_ref().take(size).collect();
        (!next.is_empty()).then(|| build(&next))
    })
}

impl Rows {
    fn truncate(&mut self, limit: usize) {
        match self {
            Self::Full(rows) => rows.truncate(limit),
            Self::Covered(rows) => rows.truncate(limit),
        }
    }
}

fn batch(schema: &SchemaRef, columns: Vec<ArrayRef>, len: usize) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(len)),
    )?)
}

fn full_batch(rows: &[Tweet], projection: &[usize], schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = projection
        .iter()
        .map(|&column| -> ArrayRef {
            match column {
                0 => Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.id))),
                1 => Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|row| row.user_id),
                )),
                2 => Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|row| row.created_ts),
                )),
                3 => Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|row| row.payload.as_str()),
                )),
                _ => unreachable!(),
            }
        })
        .collect();
    batch(schema, columns, rows.len())
}

fn index_batch(
    rows: &[(i64, i64)],
    projection: &[usize],
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let columns = projection
        .iter()
        .map(|&column| -> ArrayRef {
            Arc::new(Int64Array::from_iter_values(
                rows.iter()
                    .map(|&(id, user)| if column == 0 { id } else { user }),
            ))
        })
        .collect();
    batch(schema, columns, rows.len())
}

pub struct AsterixSecondaryIndexExec {
    plan: ScanPlan,
    user: Bounds,
    time: Option<Bounds>,
    index_only: bool,
}
pub struct AsterixRangeFilterScanExec {
    plan: ScanPlan,
    time: Bounds,
}
pub struct AsterixFullScanExec {
    plan: ScanPlan,
}

macro_rules! leaf {
    ($name:ident, $details:expr, $read:expr) => {
        impl Debug for $name {
            fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
                self.fmt_as(DisplayFormatType::Default, formatter)
            }
        }

        impl DisplayAs for $name {
            fn fmt_as(
                &self,
                _format: DisplayFormatType,
                formatter: &mut Formatter<'_>,
            ) -> fmt::Result {
                write!(
                    formatter,
                    "{}: strategy={:?}",
                    self.name(),
                    self.plan.dataset.strategy()
                )?;
                ($details)(self, formatter)
            }
        }

        impl ExecutionPlan for $name {
            fn name(&self) -> &str {
                stringify!($name)
            }
            fn properties(&self) -> &Arc<PlanProperties> {
                &self.plan.properties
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
                    Err(DataFusionError::Internal("Asterix scan is a leaf".into()))
                }
            }
            fn execute(
                &self,
                partition: usize,
                context: Arc<TaskContext>,
            ) -> Result<SendableRecordBatchStream> {
                self.plan.execute(partition, &context, ($read)(self))
            }
        }
    };
}

leaf!(
    AsterixFullScanExec,
    |_: &AsterixFullScanExec, _: &mut Formatter<'_>| Ok(()),
    |_: &AsterixFullScanExec| |dataset: &Dataset| dataset.full_scan().map(Rows::Full)
);

leaf!(
    AsterixRangeFilterScanExec,
    |exec: &AsterixRangeFilterScanExec, formatter: &mut Formatter<'_>| write!(
        formatter,
        ", created_ts={:?}, zone_map=true, bitmap={}",
        exec.time,
        exec.plan.dataset.strategy() == MaintenanceStrategy::MutableBitmap
    ),
    |exec: &AsterixRangeFilterScanExec| {
        let time = exec.time;
        move |dataset: &Dataset| dataset.range_scan(time).map(|(rows, _)| Rows::Full(rows))
    }
);

leaf!(
    AsterixSecondaryIndexExec,
    |exec: &AsterixSecondaryIndexExec, formatter: &mut Formatter<'_>| write!(
        formatter,
        ", user_id={:?}, created_ts={:?}, batched=true, stateful=true, index_only={}",
        exec.user, exec.time, exec.index_only
    ),
    |exec: &AsterixSecondaryIndexExec| {
        let AsterixSecondaryIndexExec {
            user,
            time,
            index_only,
            ..
        } = *exec;
        move |dataset: &Dataset| {
            if index_only {
                return dataset
                    .query_users_index_only(user)
                    .map(|(rows, _)| Rows::Covered(rows));
            }
            let (mut rows, _) = dataset.query_users(
                user,
                Navigation::BatchedStateful,
                ValidationMode::Timestamp,
            )?;
            if let Some(time) = time {
                rows.retain(|row| time.contains(row.created_ts));
            }
            Ok(Rows::Full(rows))
        }
    }
);
