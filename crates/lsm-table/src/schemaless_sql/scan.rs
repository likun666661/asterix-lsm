use std::borrow::Cow;
use std::fmt::{self, Formatter};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use datafusion::arrow::array::{
    ArrayRef, BinaryBuilder, BooleanArray, DictionaryArray, Float64Array, Int64Array, ListArray,
    StringArray, StringBuilder, StringDictionaryBuilder, UInt32Array, new_null_array,
};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt32Type};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use futures::stream;
use lsm_engine::inverted::{InvertedIndexStats, InvertedQuery};
use lsm_engine::schemaless::{
    CellRef, ComponentSnapshot, FlatBytes, JsonValue, Leaf, LeafMask, LiveLeafRows,
    MAX_LEAF_ROWS_LIMIT, MemComponent, PathStep, Table, TypedColumn, TypedPath, TypedProjection,
    TypedValues, VariantTag, retain_ordinals, tokenize_ascii_alnum, tokenize_json_path,
};
use parking_lot::Mutex;

use super::{
    JsonArrayBuilder, JsonExtractKind, JsonPath, ScanInput, SchemalessProjection, dictionary_type,
    external, visit_json,
};

#[derive(Debug, Clone)]
pub(super) enum PushedPredicate {
    Int64Range {
        path: Vec<PathStep>,
        low: i64,
        high: i64,
    },
    StrEq {
        path: Vec<PathStep>,
        value: String,
    },
    StrPrefix {
        path: Vec<PathStep>,
        value: String,
    },
    StrNonEmpty {
        path: Vec<PathStep>,
    },
    StrContains {
        path: Vec<PathStep>,
        value: String,
    },
    TextMatch {
        path: Vec<PathStep>,
        query: InvertedQuery,
    },
}

impl PushedPredicate {
    pub fn from_expr<'a>(
        expr: &Expr,
        lookup: &impl Fn(&str) -> Option<&'a JsonPath>,
    ) -> Option<Self> {
        let virtual_path = |expr: &Expr| match expr {
            Expr::Column(column) => lookup(&column.name),
            _ => None,
        };
        let boolean = |json: &JsonPath| {
            if let Some(query) = &json.query {
                Some(Self::TextMatch {
                    path: json.path.clone(),
                    query: query.clone(),
                })
            } else {
                Some(Self::StrContains {
                    path: json.path.clone(),
                    value: json.needle.clone()?,
                })
            }
        };
        match expr {
            Expr::Column(_) => boolean(virtual_path(expr)?),
            Expr::IsTrue(expr) => boolean(virtual_path(expr)?),
            Expr::Like(like)
                if !like.negated && !like.case_insensitive && like.escape_char.is_none() =>
            {
                let json = virtual_path(&like.expr)?;
                let value = string_literal(&like.pattern)?.strip_suffix('%')?;
                if json.kind != JsonExtractKind::Str
                    || json.path.contains(&PathStep::Each)
                    || value.contains(['%', '_', '\\'])
                {
                    return None;
                }
                Some(Self::StrPrefix {
                    path: json.path.clone(),
                    value: value.to_owned(),
                })
            }
            Expr::Between(expr) if !expr.negated => {
                let json = virtual_path(&expr.expr)?;
                (json.kind == JsonExtractKind::Int && !json.path.contains(&PathStep::Each))
                    .then_some(())?;
                Some(Self::Int64Range {
                    path: json.path.clone(),
                    low: integer(&expr.low)?,
                    high: integer(&expr.high)?,
                })
            }
            Expr::BinaryExpr(expr) if matches!(expr.op, Operator::And | Operator::Or) => {
                let Self::TextMatch { path, query: left } = Self::from_expr(&expr.left, lookup)?
                else {
                    return None;
                };
                let Self::TextMatch {
                    path: right_path,
                    query: right,
                } = Self::from_expr(&expr.right, lookup)?
                else {
                    return None;
                };
                if path != right_path {
                    return None;
                }
                let terms = vec![left, right];
                let query = if expr.op == Operator::And {
                    InvertedQuery::And(terms)
                } else {
                    InvertedQuery::Or(terms)
                };
                Some(Self::TextMatch { path, query })
            }
            Expr::BinaryExpr(expr) => {
                let (json, value, op) = if let Some(json) = virtual_path(&expr.left) {
                    (json, expr.right.as_ref(), expr.op)
                } else {
                    (
                        virtual_path(&expr.right)?,
                        expr.left.as_ref(),
                        expr.op.swap()?,
                    )
                };
                let path = || json.path.clone();
                if json.kind.scalar() && json.path.contains(&PathStep::Each) {
                    return None;
                }
                match (json.kind, op, value) {
                    (kind, Operator::Eq, Expr::Literal(ScalarValue::Boolean(Some(true)), _))
                        if kind.has_needle() =>
                    {
                        boolean(json)
                    }
                    (JsonExtractKind::Str, Operator::Eq, value) => Some(Self::StrEq {
                        path: path(),
                        value: string_literal(value)?.into(),
                    }),
                    (JsonExtractKind::Str, Operator::NotEq, value)
                        if string_literal(value)?.is_empty() =>
                    {
                        Some(Self::StrNonEmpty { path: path() })
                    }
                    (JsonExtractKind::Int, op, value) => {
                        let value = integer(value)?;
                        let (low, high) = match op {
                            Operator::Eq => (value, value),
                            Operator::GtEq => (value, i64::MAX),
                            Operator::LtEq => (i64::MIN, value),
                            Operator::Gt => {
                                value.checked_add(1).map_or((1, 0), |lo| (lo, i64::MAX))
                            }
                            Operator::Lt => {
                                value.checked_sub(1).map_or((1, 0), |hi| (i64::MIN, hi))
                            }
                            _ => return None,
                        };
                        Some(Self::Int64Range {
                            path: path(),
                            low,
                            high,
                        })
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    fn matches_mem(&self, doc: &JsonValue) -> bool {
        let path = match self {
            Self::Int64Range { path, .. }
            | Self::StrEq { path, .. }
            | Self::StrPrefix { path, .. }
            | Self::StrNonEmpty { path }
            | Self::StrContains { path, .. } => path,
            Self::TextMatch { path, query } => {
                return query.matches(|emit| tokenize_json_path(doc, path, emit));
            }
        };
        let mut matches = false;
        visit_json(doc, path, &mut |item| {
            matches |= match (self, item) {
                (Self::Int64Range { low, high, .. }, JsonValue::Int64(value)) => {
                    low <= value && value <= high
                }
                (
                    Self::StrEq { value, .. } | Self::StrContains { value, .. },
                    JsonValue::Str(item),
                ) => item == value,
                (Self::StrPrefix { value, .. }, JsonValue::Str(item)) => item.starts_with(value),
                (Self::StrNonEmpty { .. }, JsonValue::Str(item)) => !item.is_empty(),
                _ => false,
            };
        });
        matches
    }

    fn may_match(&self, leaf: &Leaf) -> bool {
        match self {
            Self::Int64Range { path, low, high } => {
                leaf.zero.may_contain_int(path, Some(*low), Some(*high))
            }
            Self::StrEq { path, value } | Self::StrContains { path, value } => {
                leaf.zero.may_contain_str(path, value)
            }
            Self::StrPrefix { .. } | Self::StrNonEmpty { .. } | Self::TextMatch { .. } => true,
        }
    }

    fn may_match_in_table(&self, table: &Table, leaf: usize) -> bool {
        match self {
            Self::Int64Range { path, low, high } => {
                table.may_contain_int_leaf(leaf, path, Some(*low), Some(*high))
            }
            Self::StrEq { path, value } | Self::StrContains { path, value } => {
                table.may_contain_str_leaf(leaf, path, value)
            }
            Self::StrPrefix { .. } | Self::StrNonEmpty { .. } | Self::TextMatch { .. } => true,
        }
    }

    fn prunes_leaves(&self) -> bool {
        matches!(
            self,
            Self::Int64Range { .. } | Self::StrEq { .. } | Self::StrContains { .. }
        )
    }

    fn select(&self, leaf: &Leaf, selected: Option<&[u16]>) -> lsm_engine::Result<Vec<u16>> {
        match self {
            Self::Int64Range { path, low, high } => {
                leaf.filter_int64_selected(path, Some(*low), Some(*high), selected)
            }
            Self::StrEq { path, value } | Self::StrContains { path, value } => {
                leaf.filter_str_eq_selected(path, value, selected)
            }
            Self::StrPrefix { path, value } => {
                leaf.filter_str_prefix_selected(path, value, selected)
            }
            Self::StrNonEmpty { path } => leaf.filter_str_nonempty_selected(path, selected),
            Self::TextMatch { path, query } => leaf.filter_text_selected(path, query, selected),
        }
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

pub(super) fn string_literal(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(
            ScalarValue::Utf8(value) | ScalarValue::LargeUtf8(value) | ScalarValue::Utf8View(value),
            _,
        ) => value.as_deref(),
        _ => None,
    }
}

pub struct SchemalessScanExec {
    source: Arc<ScanSource>,
    properties: Arc<PlanProperties>,
    runs: Mutex<Vec<ScanRun>>,
}

struct ScanRun {
    context: Weak<TaskContext>,
    started: Vec<bool>,
    execution: Arc<ScanExecution>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SchemalessScanStats {
    pub leaves_scanned: usize,
    pub leaves_total: usize,
    pub inv_bytes_read: u64,
    pub filter_pruned_leaves: usize,
}

#[derive(Default)]
struct ScanExecution {
    cursor: AtomicUsize,
    leaves_scanned: AtomicUsize,
    work: OnceLock<std::result::Result<ScanWork, Arc<DataFusionError>>>,
}

struct ScanWork {
    snapshot: Option<Arc<ComponentSnapshot>>,
    mem_rows: Option<Vec<usize>>,
    leaves: Vec<LeafWork>,
    covered: Vec<Vec<bool>>,
    leaves_total: usize,
    inv_bytes_read: u64,
    filter_pruned_leaves: usize,
}

struct LeafWork {
    run: usize,
    index: usize,
    rows: WorkRows,
}

enum WorkRows {
    Whole,
    Mow,
    Selected(Vec<u16>),
    Indexed(Vec<u16>),
    Count(usize),
}

struct ScanSource {
    input: ScanInput,
    projection: Vec<SchemalessProjection>,
    filters: Vec<PushedPredicate>,
    schema: SchemaRef,
    type_summary: bool,
}

impl SchemalessScanExec {
    pub(super) fn new(
        input: ScanInput,
        projection: Vec<SchemalessProjection>,
        mut filters: Vec<PushedPredicate>,
        target_partitions: usize,
        type_summary: bool,
    ) -> Self {
        let partitions = match &input {
            ScanInput::Settled(table) => target_partitions.clamp(1, table.leaves().len().max(1)),
            ScanInput::Live(_) => target_partitions.max(1),
        };
        let schema = Arc::new(Schema::new(
            projection
                .iter()
                .map(SchemalessProjection::field)
                .collect::<Vec<_>>(),
        ));
        // Evaluate fixed-width comparisons before touching text payloads.
        filters.sort_by_key(|filter| !matches!(filter, PushedPredicate::Int64Range { .. }));
        // DataFusion can split BETWEEN into two comparisons. Probe the
        // intersection so SNARF can rule out windows inside a zone map.
        let mut ranges = std::collections::HashMap::new();
        filters.retain(|filter| {
            if let PushedPredicate::Int64Range { path, low, high } = filter {
                use std::collections::hash_map::Entry;
                match ranges.entry(path.clone()) {
                    Entry::Vacant(entry) => {
                        entry.insert((*low, *high));
                    }
                    Entry::Occupied(mut entry) => {
                        let range = entry.get_mut();
                        range.0 = range.0.max(*low);
                        range.1 = range.1.min(*high);
                        return false;
                    }
                }
            }
            true
        });
        for filter in &mut filters {
            if let PushedPredicate::Int64Range { path, low, high } = filter {
                (*low, *high) = ranges[path];
            }
        }
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            source: Arc::new(ScanSource {
                input,
                projection,
                filters,
                schema,
                type_summary,
            }),
            properties,
            runs: Mutex::default(),
        }
    }

    /// Generation used by a completed live scan for this execution context.
    pub fn snapshot_generation(&self, context: &Arc<TaskContext>) -> Option<usize> {
        let context = Arc::downgrade(context);
        self.runs
            .lock()
            .iter()
            .find(|run| run.context.ptr_eq(&context))?
            .execution
            .work
            .get()?
            .as_ref()
            .ok()?
            .snapshot
            .as_ref()
            .map(|snapshot| snapshot.generation)
    }

    /// Diagnostics for one execution, including posting and dictionary traffic.
    pub fn scan_stats(&self, context: &Arc<TaskContext>) -> Option<SchemalessScanStats> {
        let context = Arc::downgrade(context);
        let runs = self.runs.lock();
        let execution = &runs
            .iter()
            .find(|run| run.context.ptr_eq(&context))?
            .execution;
        let work = execution.work.get()?.as_ref().ok()?;
        Some(SchemalessScanStats {
            leaves_scanned: execution.leaves_scanned.load(Ordering::Relaxed),
            leaves_total: work.leaves_total,
            inv_bytes_read: work.inv_bytes_read,
            filter_pruned_leaves: work.filter_pruned_leaves,
        })
    }

    fn execution(&self, context: &Arc<TaskContext>, partition: usize) -> Arc<ScanExecution> {
        let context = Arc::downgrade(context);
        let mut runs = self.runs.lock();
        runs.retain(|run| run.context.strong_count() != 0);
        if let Some(run) = runs.iter_mut().find(|run| run.context.ptr_eq(&context)) {
            // DataFusion starts each partition once per execution. If a caller
            // collects the same physical plan again, start a fresh cursor.
            if run.started[partition] {
                run.started.fill(false);
                run.execution = Arc::default();
            }
            run.started[partition] = true;
            return Arc::clone(&run.execution);
        }
        let mut started = vec![false; self.properties.partitioning.partition_count()];
        started[partition] = true;
        let execution = Arc::default();
        runs.push(ScanRun {
            context,
            started,
            execution: Arc::clone(&execution),
        });
        execution
    }
}

impl fmt::Debug for SchemalessScanExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Default, f)
    }
}

impl DisplayAs for SchemalessScanExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        let paths: Vec<_> = self
            .source
            .projection
            .iter()
            .filter_map(|projection| match projection {
                SchemalessProjection::VirtualJsonPath { json, .. } => {
                    Some((json.kind.name(), &json.path))
                }
                _ => None,
            })
            .collect();
        let dictionaries: Vec<_> = self
            .source
            .projection
            .iter()
            .filter_map(|column| match column {
                SchemalessProjection::VirtualJsonPath {
                    json,
                    dictionary: true,
                    ..
                } => Some((&json.path, dictionary_type())),
                _ => None,
            })
            .collect();
        let materialize_doc = self
            .source
            .projection
            .iter()
            .any(|column| matches!(column, SchemalessProjection::RawDoc));
        let snapshot = match &self.source.input {
            ScanInput::Settled(_) => None,
            ScanInput::Live(live) => Some(live.snapshot()),
        };
        let (leaves, tables) = match &self.source.input {
            ScanInput::Settled(table) => (
                table.leaves().len().to_string(),
                std::slice::from_ref(table),
            ),
            ScanInput::Live(_) => {
                let snapshot = snapshot.as_ref().unwrap();
                let mode = if snapshot.mow_bitmaps.is_some() {
                    "live (MOW)"
                } else {
                    "live (LazyBatched)"
                };
                (mode.into(), snapshot.tables.as_slice())
            }
        };
        let text = self.source.text_filters();
        let indexed = |table: &Arc<Table>| {
            table.inverted().is_some_and(|index| {
                text.iter()
                    .any(|(_, (path, _))| index.reader(path).is_some())
            })
        };
        let inverted_index = tables.iter().any(indexed);
        let leaf_filters = tables.iter().any(|table| table.has_leaf_filters());
        let text_predicates: Vec<_> = text.into_iter().map(|(_, predicate)| predicate).collect();
        write!(
            f,
            "SchemalessScanExec: leaves={leaves}, partitions={}, projected_paths={paths:?}, pushed_filters={:?}, materialize_doc={materialize_doc}, page_zero_type_summary={}, dictionary_paths={dictionaries:?}, inverted_index={inverted_index}, leaf_filters={leaf_filters}, text_predicates={text_predicates:?}",
            self.properties.partitioning.partition_count(),
            self.source.filters,
            self.source.type_summary
        )
    }
}

impl ExecutionPlan for SchemalessScanExec {
    fn name(&self) -> &str {
        "SchemalessScanExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "SchemalessScanExec is a leaf".into(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            source: Arc::clone(&self.source),
            properties: Arc::clone(&self.properties),
            runs: Mutex::default(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition >= self.properties.partitioning.partition_count() {
            return Err(DataFusionError::Internal(format!(
                "Invalid schemaless scan partition {partition}"
            )));
        }
        let execution = self.execution(&context, partition);
        let state = (Arc::clone(&self.source), execution, context);
        let batches = stream::try_unfold(state, |(source, execution, context)| async move {
            let worker = Arc::clone(&source);
            let work = Arc::clone(&execution);
            let batch = tokio::task::spawn_blocking(move || worker.next_batch(&work))
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))??;
            Ok(batch.map(|batch| (batch, (source, execution, context))))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.source.schema),
            batches,
        )))
    }
}

#[derive(Clone, Copy)]
enum LeafRows<'a> {
    Whole,
    Selected(&'a [u16]),
    Indexed(&'a [u16]),
    Mow(Option<&'a LeafMask>),
}

impl ScanSource {
    fn text_filters(&self) -> Vec<(usize, (&[PathStep], &InvertedQuery))> {
        self.filters
            .iter()
            .enumerate()
            .filter_map(|(index, filter)| match filter {
                PushedPredicate::TextMatch { path, query } => {
                    Some((index, (path.as_slice(), query)))
                }
                _ => None,
            })
            .collect()
    }

    fn plan_work(&self) -> Result<ScanWork> {
        let snapshot = match &self.input {
            ScanInput::Settled(_) => None,
            ScanInput::Live(store) => Some(store.snapshot()),
        };
        let tables = match &self.input {
            ScanInput::Settled(table) => std::slice::from_ref(table),
            ScanInput::Live(_) => &snapshot.as_ref().unwrap().tables,
        };
        let bitmaps = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.mow_bitmaps.as_ref());
        let mor = snapshot
            .as_ref()
            .filter(|_| bitmaps.is_none())
            .map(|snapshot| {
                snapshot
                    .with_stack(|stack| stack.lazy_selections())
                    .map_err(external)
            })
            .transpose()?;
        let text = self.text_filters();
        let predicates: Vec<_> = text.iter().map(|&(_, predicate)| predicate).collect();
        let hybrid =
            !predicates.is_empty() && self.filters.iter().any(PushedPredicate::prunes_leaves);
        let mut stats = InvertedIndexStats::default();
        let mut leaves = Vec::new();
        let mut coverage = Vec::with_capacity(tables.len());
        let mut filter_pruned_leaves = 0;
        for (run, table) in tables.iter().enumerate() {
            let bitmap = bitmaps.map(|bitmaps| bitmaps[run].as_ref());
            let mut covered = vec![false; self.filters.len()];
            let mut check_leaf = |index: usize| {
                let survives = self
                    .filters
                    .iter()
                    .all(|filter| filter.may_match_in_table(table, index));
                if !survives
                    && table.has_leaf_filters()
                    && self
                        .filters
                        .iter()
                        .all(|filter| filter.may_match(&table.leaves()[index]))
                {
                    filter_pruned_leaves += 1;
                }
                survives
            };
            let survivors = hybrid.then(|| {
                (0..table.leaves().len())
                    .map(&mut check_leaf)
                    .collect::<Vec<_>>()
            });
            let bypass_inverted = survivors.as_ref().is_some_and(|survivors| {
                let count = survivors.iter().filter(|&&keep| keep).take(3).count();
                count == 0 || (count <= 2 && table.leaves().len() >= 16)
            });
            let hits = if predicates.is_empty() || bypass_inverted {
                None
            } else {
                let (hits, coverage) = table
                    .intersect_inverted(&predicates, bitmap, &mut stats)
                    .map_err(external)?;
                for ((index, _), hit) in text.iter().zip(coverage) {
                    covered[*index] = hit;
                }
                hits
            };
            let count_only = self.projection.is_empty() && covered.iter().all(|&covered| covered);
            coverage.push(covered);
            let mut may_match = |index: usize| {
                survivors
                    .as_ref()
                    .map_or_else(|| check_leaf(index), |keep| keep[index])
            };
            if let Some(hits) = hits {
                let mut count = 0;
                for (index, mut rows) in hits {
                    if !may_match(index) {
                        continue;
                    }
                    if let Some(mor) = &mor {
                        match &mor.disk[run][index] {
                            LiveLeafRows::Shadowed => continue,
                            LiveLeafRows::Selected(live) => retain_ordinals(&mut rows, live),
                            LiveLeafRows::Whole => {}
                        }
                    }
                    if count_only {
                        count += rows.len();
                    } else if !rows.is_empty() {
                        leaves.push(LeafWork {
                            run,
                            index,
                            rows: WorkRows::Indexed(rows),
                        });
                    }
                }
                if count != 0 {
                    leaves.push(LeafWork {
                        run,
                        index: 0,
                        rows: WorkRows::Count(count),
                    });
                }
            } else {
                for (index, leaf) in table.leaves().iter().enumerate() {
                    if !may_match(index) {
                        continue;
                    }
                    let rows = if let Some(mor) = &mor {
                        match &mor.disk[run][index] {
                            LiveLeafRows::Shadowed => continue,
                            LiveLeafRows::Whole => WorkRows::Whole,
                            LiveLeafRows::Selected(rows) => WorkRows::Selected(rows.clone()),
                        }
                    } else if let Some(bitmap) = bitmap {
                        if bitmap
                            .leaf(index)
                            .map_or(leaf.zero.live_rows, |mask| mask.live_rows())
                            == 0
                        {
                            continue;
                        }
                        WorkRows::Mow
                    } else {
                        WorkRows::Whole
                    };
                    leaves.push(LeafWork { run, index, rows });
                }
            }
        }
        let leaves_total = tables.iter().map(|table| table.leaves().len()).sum();
        Ok(ScanWork {
            snapshot,
            mem_rows: mor.map(|mor| mor.mem),
            leaves,
            covered: coverage,
            leaves_total,
            inv_bytes_read: stats.pst_bytes_read + stats.dict_bytes_read,
            filter_pruned_leaves,
        })
    }

    fn next_batch(&self, execution: &ScanExecution) -> Result<Option<RecordBatch>> {
        let work = execution
            .work
            .get_or_init(|| self.plan_work().map_err(Arc::new))
            .as_ref()
            .map_err(|error| DataFusionError::Shared(Arc::clone(error)))?;
        loop {
            let index = execution.cursor.fetch_add(1, Ordering::Relaxed);
            let result = if let Some(leaf) = work.leaves.get(index) {
                let table = match &self.input {
                    ScanInput::Settled(table) => table,
                    ScanInput::Live(_) => &work.snapshot.as_ref().unwrap().tables[leaf.run],
                };
                let covered = &work.covered[leaf.run];
                let rows = match &leaf.rows {
                    WorkRows::Count(count) => return self.batch(Vec::new(), *count).map(Some),
                    WorkRows::Whole => LeafRows::Whole,
                    WorkRows::Selected(rows) => LeafRows::Selected(rows),
                    WorkRows::Indexed(rows) => LeafRows::Indexed(rows),
                    WorkRows::Mow => {
                        let bitmaps = work
                            .snapshot
                            .as_ref()
                            .unwrap()
                            .mow_bitmaps
                            .as_ref()
                            .unwrap();
                        LeafRows::Mow(bitmaps[leaf.run].leaf(leaf.index).map(Arc::as_ref))
                    }
                };
                execution.leaves_scanned.fetch_add(1, Ordering::Relaxed);
                self.read(&table.leaves()[leaf.index], rows, covered)?
            } else if index == work.leaves.len()
                && let Some(mem) = work
                    .snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.mem.as_ref())
            {
                self.read_mem(mem, work.mem_rows.as_deref())?
            } else {
                return Ok(None);
            };
            if result.is_some() {
                return Ok(result);
            }
        }
    }

    fn read_mem(&self, mem: &MemComponent, rows: Option<&[usize]>) -> Result<Option<RecordBatch>> {
        let all = mem
            .documents()
            .iter()
            .take(if rows.is_none() { mem.len() } else { 0 });
        let selected = rows
            .into_iter()
            .flatten()
            .map(|&index| &mem.documents()[index]);
        let docs = all.chain(selected).filter(|doc| {
            doc.value
                .as_ref()
                .is_some_and(|value| self.filters.iter().all(|filter| filter.matches_mem(value)))
        });
        if self.projection.is_empty() {
            let count = docs.count();
            return if count == 0 {
                Ok(None)
            } else {
                self.batch(Vec::new(), count).map(Some)
            };
        }
        let docs: Vec<_> = docs.collect();
        if docs.is_empty() {
            return Ok(None);
        }
        let columns = self
            .projection
            .iter()
            .map(|column| -> Result<ArrayRef> {
                Ok(match column {
                    SchemalessProjection::RawPk => {
                        let mut builder = BinaryBuilder::new();
                        for doc in &docs {
                            builder.append_value(&doc.key);
                        }
                        Arc::new(builder.finish())
                    }
                    SchemalessProjection::RawDoc => {
                        let mut builder = StringBuilder::new();
                        for doc in &docs {
                            builder.append_value(
                                doc.value.as_ref().unwrap().to_json().map_err(external)?,
                            );
                        }
                        Arc::new(builder.finish())
                    }
                    SchemalessProjection::VirtualJsonPath {
                        json,
                        dictionary: true,
                        ..
                    } => {
                        let mut builder = StringDictionaryBuilder::<UInt32Type>::new();
                        for doc in &docs {
                            let doc = doc.value.as_ref().unwrap();
                            let mut value = None;
                            visit_json(doc, &json.path, &mut |cell| {
                                value = match (json.kind, cell) {
                                    (JsonExtractKind::Type, cell) => {
                                        Some(VariantTag::of(cell).json_type())
                                    }
                                    (JsonExtractKind::Str, JsonValue::Str(text)) => {
                                        Some(text.as_str())
                                    }
                                    _ => None,
                                };
                            });
                            builder.append_option(value);
                        }
                        Arc::new(builder.finish())
                    }
                    SchemalessProjection::VirtualJsonPath { json, .. } => {
                        let mut builder = JsonArrayBuilder::new(json.kind, docs.len());
                        for doc in &docs {
                            let doc = doc.value.as_ref().unwrap();
                            if let Some(query) = &json.query {
                                builder.append_text(doc, &json.path, query);
                            } else {
                                builder.append_json(
                                    json.kind,
                                    doc,
                                    &json.path,
                                    json.needle.as_deref(),
                                );
                            }
                        }
                        builder.finish()
                    }
                })
            })
            .collect::<Result<_>>()?;
        self.batch(columns, docs.len()).map(Some)
    }

    fn read(
        &self,
        leaf: &Leaf,
        selection: LeafRows<'_>,
        covered: &[bool],
    ) -> Result<Option<RecordBatch>> {
        if self.type_summary
            && self.filters.is_empty()
            && let [
                SchemalessProjection::VirtualJsonPath {
                    json, dictionary, ..
                },
            ] = self.projection.as_slice()
            && json.kind == JsonExtractKind::Type
            && let Some(summary) = match selection {
                LeafRows::Mow(Some(mask)) => {
                    leaf.page_zero_type_summary_with_deleted(&json.path, mask.deleted_ordinals())
                }
                LeafRows::Whole | LeafRows::Mow(None) => leaf.page_zero_type_summary(&json.path),
                LeafRows::Selected(_) | LeafRows::Indexed(_) => None,
            }
        {
            let present: usize = summary.counts.iter().map(|&(_, count)| count).sum();
            let counts = summary.counts;
            let missing = summary.live_rows - present;
            let array: ArrayRef = if *dictionary {
                let values = Arc::new(StringArray::from_iter_values(
                    counts.iter().map(|&(name, _)| name),
                ));
                let keys = UInt32Array::from_iter(
                    counts
                        .iter()
                        .enumerate()
                        .flat_map(|(key, &(_, count))| std::iter::repeat_n(Some(key as u32), count))
                        .chain(std::iter::repeat_n(None, missing)),
                );
                Arc::new(DictionaryArray::<UInt32Type>::try_new(keys, values)?)
            } else {
                let types = counts
                    .into_iter()
                    .flat_map(|(name, count)| std::iter::repeat_n(Some(name), count))
                    .chain(std::iter::repeat_n(None, missing));
                Arc::new(StringArray::from_iter(types))
            };
            return self.batch(vec![array], summary.live_rows).map(Some);
        }

        let survivors = match selection {
            LeafRows::Mow(Some(mask)) => Some(mask.live_ordinals(leaf)),
            LeafRows::Selected(rows) | LeafRows::Indexed(rows) => Some(rows),
            LeafRows::Whole | LeafRows::Mow(None) => None,
        };
        let mut selected = None;
        for (filter, &indexed) in self.filters.iter().zip(covered) {
            if indexed {
                continue;
            }
            let rows = filter
                .select(leaf, selected.as_deref().or(survivors))
                .map_err(external)?;
            if rows.is_empty() {
                return Ok(None);
            }
            selected = Some(rows);
        }
        let rows = if matches!(selection, LeafRows::Mow(_) | LeafRows::Indexed(_)) {
            if let Some(rows) = selected {
                Cow::Owned(rows)
            } else if let Some(rows) = survivors {
                Cow::Borrowed(rows)
            } else if leaf.zero.all_live() {
                static DENSE: OnceLock<Vec<u16>> = OnceLock::new();
                Cow::Borrowed(
                    &DENSE.get_or_init(|| (0..MAX_LEAF_ROWS_LIMIT).map(|row| row as u16).collect())
                        [..leaf.zero.row_count],
                )
            } else {
                Cow::Owned(leaf.live_selection(None).map_err(external)?)
            }
        } else {
            Cow::Owned(
                leaf.live_selection(selected.as_deref().or(survivors))
                    .map_err(external)?,
            )
        };
        if rows.is_empty() {
            return Ok(None);
        }

        if self.projection.is_empty() {
            return self.batch(Vec::new(), rows.len()).map(Some);
        }
        let paths: Vec<_> = self
            .projection
            .iter()
            .filter_map(|column| match column {
                SchemalessProjection::VirtualJsonPath { json, .. } => Some(json.path.as_slice()),
                _ => None,
            })
            .collect();
        let mut typed = leaf
            .typed_projection(leaf.column_ids_for_paths(&paths))
            .map_err(external)?;
        let mut columns = Vec::with_capacity(self.projection.len());
        for column in &self.projection {
            let array = match column {
                SchemalessProjection::RawPk => {
                    let keys = leaf.rows().map_err(external)?;
                    let mut builder = BinaryBuilder::new();
                    for &row in rows.iter() {
                        builder.append_value(&keys[usize::from(row)].key);
                    }
                    Arc::new(builder.finish()) as ArrayRef
                }
                SchemalessProjection::RawDoc => {
                    let ordinals: Vec<_> = rows.iter().copied().map(usize::from).collect();
                    let docs = leaf.assemble(&ordinals).map_err(external)?;
                    let mut builder = StringBuilder::new();
                    for doc in docs {
                        let doc = doc.ok_or_else(|| {
                            DataFusionError::Internal("Missing live schemaless document".into())
                        })?;
                        builder.append_value(doc.to_json().map_err(external)?);
                    }
                    Arc::new(builder.finish())
                }
                SchemalessProjection::VirtualJsonPath {
                    json,
                    dictionary: true,
                    ..
                } => extract_dictionary(&mut typed, json, &rows)?,
                SchemalessProjection::VirtualJsonPath { json, .. } => {
                    extract(&mut typed, json, &rows)?
                }
            };
            columns.push(array);
        }
        self.batch(columns, rows.len()).map(Some)
    }

    fn batch(&self, arrays: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }
}

fn extract_dictionary(
    typed: &mut TypedProjection<'_>,
    json: &JsonPath,
    rows: &[u16],
) -> Result<ArrayRef> {
    if json.kind == JsonExtractKind::Type {
        let mut builder = StringDictionaryBuilder::<UInt32Type>::new();
        visit_types(typed, json, rows, |name| builder.append_option(name))?;
        return Ok(Arc::new(builder.finish()));
    }
    let path = typed
        .variant(&json.path, VariantTag::Str)
        .map_err(external)?;
    let Some((column, bytes)) = path.column().and_then(|column| match column.values() {
        TypedValues::DictStrings(bytes) => Some((column, bytes)),
        _ => None,
    }) else {
        if path.is_empty() {
            return Ok(new_null_array(&dictionary_type(), rows.len()));
        }
        let mut builder = StringDictionaryBuilder::<UInt32Type>::new();
        for &row in rows {
            let mut present = false;
            path.visit_row(row.into(), |_, cell| {
                if let CellRef::Str(text) = cell {
                    present = true;
                    builder.append_value(text);
                }
            })
            .map_err(external)?;
            if !present {
                builder.append_null();
            }
        }
        return Ok(Arc::new(builder.finish()));
    };
    let dictionary = bytes.dictionary();
    let values = Arc::new(flat_strings(
        column,
        dictionary,
        0,
        dictionary.offsets().len() - 1,
    )?);
    let keys = if let Some(start) = dense_start(column, rows) {
        UInt32Array::new(
            ScalarBuffer::new(share(column, bytes.codes()), start, rows.len()),
            None,
        )
    } else if column.row_offsets().is_empty() {
        UInt32Array::from_iter_values(rows.iter().map(|&row| bytes.codes()[usize::from(row)]))
    } else {
        UInt32Array::from_iter(rows.iter().map(|&row| {
            let range = column.range(usize::from(row));
            (!range.is_empty()).then(|| bytes.codes()[range.start])
        }))
    };
    Ok(Arc::new(DictionaryArray::<UInt32Type>::try_new(
        keys, values,
    )?))
}

fn visit_types(
    typed: &mut TypedProjection<'_>,
    json: &JsonPath,
    rows: &[u16],
    mut visit: impl FnMut(Option<&'static str>),
) -> Result<()> {
    let variants = VariantTag::ALL
        .into_iter()
        .map(|tag| {
            Ok((
                tag.json_type(),
                typed.variant(&json.path, tag).map_err(external)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let variants: Vec<_> = variants
        .iter()
        .filter(|(_, path)| !path.is_empty())
        .collect();
    let mut coords = Vec::new();
    for &row in rows {
        let mut name = None;
        for (tag, path) in &variants {
            path.visit_row(row.into(), |at, _| {
                if name.is_none() || at < coords.as_slice() {
                    coords.clear();
                    coords.extend_from_slice(at);
                    name = Some(*tag);
                }
            })
            .map_err(external)?;
        }
        visit(name);
    }
    Ok(())
}

fn extract(typed: &mut TypedProjection<'_>, json: &JsonPath, rows: &[u16]) -> Result<ArrayRef> {
    if json.kind.scalar() && json.path.contains(&PathStep::Each) {
        return Ok(new_null_array(&json.kind.data_type(), rows.len()));
    }
    let variant =
        |typed: &mut TypedProjection<'_>, tag| typed.variant(&json.path, tag).map_err(external);
    let mut output = JsonArrayBuilder::new(json.kind, rows.len());
    match (&mut output, json.kind) {
        (JsonArrayBuilder::Str(builder), JsonExtractKind::Type) => {
            visit_types(typed, json, rows, |name| builder.append_option(name))?;
        }
        (JsonArrayBuilder::Str(builder), JsonExtractKind::Str) => {
            let path = variant(typed, VariantTag::Str)?;
            if let Some(column) = path.column()
                && let Some(start) = dense_start(column, rows)
                && let TypedValues::FlatStrings(bytes) = column.values()
            {
                return Ok(Arc::new(flat_strings(column, bytes, start, rows.len())?));
            }
            for &row in rows {
                let mut seen = false;
                path.visit_row(row.into(), |_, cell| {
                    if let CellRef::Str(value) = cell {
                        builder.append_value(value);
                        seen = true;
                    }
                })
                .map_err(external)?;
                if !seen {
                    builder.append_null();
                }
            }
        }
        (JsonArrayBuilder::Int(values), _) => {
            let path = variant(typed, VariantTag::Int64)?;
            if let Some(column) = path.column()
                && let Some(start) = dense_start(column, rows)
                && let TypedValues::Int64(values) = column.values()
            {
                let buffer = share(column, values);
                return Ok(Arc::new(Int64Array::new(
                    ScalarBuffer::new(buffer, start, rows.len()),
                    None,
                )));
            }
            scalars(&path, rows, values, |cell| match cell {
                CellRef::Int64(value) => Some(value),
                _ => None,
            })?;
        }
        (JsonArrayBuilder::Float(values), _) => {
            let floats = variant(typed, VariantTag::Float64)?;
            let ints = variant(typed, VariantTag::Int64)?;
            if let Some(column) = floats.column()
                && let Some(start) = dense_start(column, rows)
                && let TypedValues::Float64(values) = column.values()
            {
                let buffer = share(column, values);
                return Ok(Arc::new(Float64Array::new(
                    ScalarBuffer::new(buffer, start, rows.len()),
                    None,
                )));
            }
            scalars(&floats, rows, values, |cell| match cell {
                CellRef::Float64(value) => Some(value),
                _ => None,
            })?;
            if !ints.is_empty() {
                for (&row, value) in rows.iter().zip(values) {
                    if value.is_none() {
                        ints.visit_row(row.into(), |_, cell| {
                            if let CellRef::Int64(int) = cell {
                                *value = Some(int as f64);
                            }
                        })
                        .map_err(external)?;
                    }
                }
            }
        }
        (JsonArrayBuilder::Bool(values), JsonExtractKind::Bool) => {
            let path = variant(typed, VariantTag::Bool)?;
            if let Some(column) = path.column()
                && let Some(start) = dense_start(column, rows)
                && let TypedValues::Bool(bits) = column.values()
            {
                return Ok(Arc::new(BooleanArray::new(
                    BooleanBuffer::new(share(column, bits), start, rows.len()),
                    None,
                )));
            }
            scalars(&path, rows, values, |cell| match cell {
                CellRef::Bool(value) => Some(value),
                _ => None,
            })?;
        }
        (JsonArrayBuilder::Bool(values), JsonExtractKind::Contains) => {
            let path = variant(typed, VariantTag::Str)?;
            let needle = json.needle.as_deref().expect("contains requires a needle");
            let dict = path.column().and_then(|column| match column.values() {
                TypedValues::DictStrings(dict) => {
                    Some((column, dict, dict.find(needle.as_bytes())))
                }
                _ => None,
            });
            for &row in rows {
                let row = usize::from(row);
                let mut found = false;
                if let Some((column, dict, code)) = dict {
                    found =
                        code.is_some_and(|code| dict.codes()[column.range(row)].contains(&code));
                } else {
                    path.visit_row(row, |_, cell| {
                        found |= matches!(cell, CellRef::Str(value) if value == needle);
                    })
                    .map_err(external)?;
                }
                values.push(Some(found));
            }
        }
        (JsonArrayBuilder::Bool(values), _) if let Some(query) = &json.query => {
            let column = variant(typed, VariantTag::Str)?;
            for &row in rows {
                let mut result = Ok(());
                let matched = query.matches(|emit| {
                    result = column.visit_row(usize::from(row), |_, cell| {
                        if let CellRef::Str(text) = cell {
                            tokenize_ascii_alnum(text, emit);
                        }
                    });
                });
                result.map_err(external)?;
                values.push(Some(matched));
            }
        }
        (JsonArrayBuilder::List(builder), _) => {
            let path = variant(typed, VariantTag::Str)?;
            if let Some(column) = path.column()
                && let Some(start) = contiguous_start(rows)
                && !column.row_offsets().is_empty()
                && let TypedValues::FlatStrings(bytes) = column.values()
            {
                let offsets = share(column, column.row_offsets());
                let offsets = OffsetBuffer::new(ScalarBuffer::new(offsets, start, rows.len() + 1));
                let values = flat_strings(column, bytes, 0, bytes.offsets().len() - 1)?;
                return Ok(Arc::new(ListArray::try_new(
                    Arc::new(Field::new_list_field(DataType::Utf8, true)),
                    offsets,
                    Arc::new(values),
                    None,
                )?));
            }
            for &row in rows {
                path.visit_row(row.into(), |_, cell| {
                    if let CellRef::Str(value) = cell {
                        builder.values().append_value(value);
                    }
                })
                .map_err(external)?;
                builder.append(true);
            }
        }
        _ => unreachable!("builder corresponds to extraction kind"),
    }
    Ok(output.finish())
}

fn scalars<T: Copy>(
    path: &TypedPath<'_>,
    rows: &[u16],
    output: &mut Vec<Option<T>>,
    value: impl Fn(CellRef<'_>) -> Option<T>,
) -> Result<()> {
    for &row in rows {
        let mut item = None;
        path.visit_row(row.into(), |_, cell| item = value(cell))
            .map_err(external)?;
        output.push(item);
    }
    Ok(())
}

fn contiguous_start(rows: &[u16]) -> Option<usize> {
    let start = usize::from(*rows.first()?);
    (usize::from(*rows.last()?) + 1 == start + rows.len()).then_some(start)
}

fn dense_start(column: &TypedColumn, rows: &[u16]) -> Option<usize> {
    if column.row_offsets().is_empty() {
        contiguous_start(rows)
    } else {
        None
    }
}

fn flat_strings(
    owner: &Arc<TypedColumn>,
    bytes: &FlatBytes,
    start: usize,
    len: usize,
) -> Result<StringArray> {
    let offsets = share(owner, bytes.offsets());
    // Page decoding bounds offsets to the page size, which is below i32::MAX.
    let offsets = OffsetBuffer::new(ScalarBuffer::new(offsets, start, len + 1));
    Ok(StringArray::try_new(
        offsets,
        share(owner, bytes.data()),
        None,
    )?)
}

fn share<T>(owner: &Arc<TypedColumn>, values: &[T]) -> Buffer {
    if values.is_empty() {
        return Buffer::from(Vec::<u8>::new());
    }
    // SAFETY: Callers only pass a slice of the immutable page held by owner.
    // The Arrow buffer retains that allocation even after cache eviction.
    unsafe {
        Buffer::from_custom_allocation(
            NonNull::from(&values[0]).cast(),
            std::mem::size_of_val(values),
            Arc::clone(owner) as _,
        )
    }
}
