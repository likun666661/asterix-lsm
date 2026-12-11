//! DataFusion SQL access to a settled schemaless table.

mod optimizer;
mod scan;

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, ListBuilder, StringArray,
    StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TableProviderFilterPushDown, TableType, Volatility,
};
use datafusion::optimizer::Optimizer;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
pub use datafusion_tpde_jit::{CodegenMode, JitConfig, JitFusionRule};
use lsm_engine::inverted::InvertedQuery;
use lsm_engine::schemaless::{
    JsonValue, LiveComponentStack, PathStep, Table, VariantTag, tokenize_json_path,
};

pub use optimizer::JsonPathPushdownRule;
use scan::PushedPredicate;
pub use scan::{SchemalessScanExec, SchemalessScanStats};

const PK: &str = "_pk";
const DOC: &str = "_doc";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum JsonExtractKind {
    Str,
    Int,
    Float,
    Bool,
    Contains,
    HasToken,
    HasAllTokens,
    HasAnyTokens,
    List,
    Type,
}

impl JsonExtractKind {
    const ALL: [Self; 10] = [
        Self::Str,
        Self::Int,
        Self::Float,
        Self::Bool,
        Self::Contains,
        Self::HasToken,
        Self::HasAllTokens,
        Self::HasAnyTokens,
        Self::List,
        Self::Type,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Str => "json_get_str",
            Self::Int => "json_get_i64",
            Self::Float => "json_get_f64",
            Self::Bool => "json_get_bool",
            Self::Contains => "json_contains_str",
            Self::HasToken => "json_has_token",
            Self::HasAllTokens => "json_has_all_tokens",
            Self::HasAnyTokens => "json_has_any_tokens",
            Self::List => "json_get_str_list",
            Self::Type => "json_type",
        }
    }

    fn data_type(self) -> DataType {
        match self {
            Self::Str | Self::Type => DataType::Utf8,
            Self::Int => DataType::Int64,
            Self::Float => DataType::Float64,
            Self::Bool
            | Self::Contains
            | Self::HasToken
            | Self::HasAllTokens
            | Self::HasAnyTokens => DataType::Boolean,
            Self::List => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
        }
    }

    fn text(self) -> bool {
        matches!(
            self,
            Self::HasToken | Self::HasAllTokens | Self::HasAnyTokens
        )
    }

    fn has_needle(self) -> bool {
        self == Self::Contains || self.text()
    }

    fn text_query(self, input: &str) -> InvertedQuery {
        // A query term must be one complete tokenizer token. Invalid terms
        // cannot match, including within a mixed valid/invalid ANY list.
        let term = |word: &str| {
            if (2..=64).contains(&word.len()) && word.bytes().all(|b| b.is_ascii_alphanumeric()) {
                word.to_ascii_lowercase()
            } else {
                String::new()
            }
        };
        match self {
            Self::HasToken => InvertedQuery::Term(term(input)),
            Self::HasAllTokens => InvertedQuery::All(input.split_whitespace().map(term).collect()),
            Self::HasAnyTokens => InvertedQuery::Any(input.split_whitespace().map(term).collect()),
            _ => unreachable!("text extraction kind"),
        }
    }

    fn scalar(self) -> bool {
        matches!(self, Self::Str | Self::Int | Self::Float | Self::Bool)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct JsonPath {
    kind: JsonExtractKind,
    path: Vec<PathStep>,
    needle: Option<String>,
    query: Option<InvertedQuery>,
}

#[derive(Debug, Clone)]
enum SchemalessProjection {
    RawPk,
    RawDoc,
    VirtualJsonPath {
        name: String,
        json: JsonPath,
        dictionary: bool,
    },
}

impl SchemalessProjection {
    fn field(&self) -> Field {
        match self {
            Self::RawPk => Field::new(PK, DataType::Binary, false),
            Self::RawDoc => Field::new(DOC, DataType::Utf8, false),
            Self::VirtualJsonPath {
                name,
                json,
                dictionary,
            } => Field::new(
                name,
                if *dictionary {
                    dictionary_type()
                } else {
                    json.kind.data_type()
                },
                true,
            ),
        }
    }
}

fn dictionary_type() -> DataType {
    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8))
}

#[derive(Clone)]
enum ScanInput {
    Settled(Arc<Table>),
    Live(Arc<LiveComponentStack>),
}

/// A registered table starts with two logical columns, binary keys and JSON
/// text. The optimizer creates query-local providers with virtual columns.
#[derive(Clone)]
pub struct SchemalessTableProvider {
    input: ScanInput,
    projection: Vec<SchemalessProjection>,
    schema: SchemaRef,
    type_summary: bool,
}

impl std::fmt::Debug for SchemalessTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemalessTableProvider")
            .field("live", &matches!(self.input, ScanInput::Live(_)))
            .field("projection", &self.projection)
            .finish()
    }
}

impl SchemalessTableProvider {
    pub fn new(table: Arc<Table>) -> Self {
        Self::with_projection(
            ScanInput::Settled(table),
            vec![SchemalessProjection::RawPk, SchemalessProjection::RawDoc],
        )
    }

    fn with_projection(input: ScanInput, projection: Vec<SchemalessProjection>) -> Self {
        let schema = Arc::new(Schema::new(
            projection
                .iter()
                .map(SchemalessProjection::field)
                .collect::<Vec<_>>(),
        ));
        Self {
            input,
            projection,
            schema,
            type_summary: false,
        }
    }

    fn predicate(&self, expr: &Expr) -> Option<PushedPredicate> {
        PushedPredicate::from_expr(expr, &|name| {
            let index = self.schema.index_of(name).ok()?;
            match &self.projection[index] {
                SchemalessProjection::VirtualJsonPath { json, .. } => Some(json),
                _ => None,
            }
        })
    }
}

#[async_trait]
impl TableProvider for SchemalessTableProvider {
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
                if self.predicate(filter).is_some() {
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
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let projection = match projection {
            Some(indices) => indices
                .iter()
                .map(|&index| self.projection[index].clone())
                .collect(),
            None => self.projection.clone(),
        };
        let filters = filters
            .iter()
            .map(|expr| {
                self.predicate(expr).ok_or_else(|| {
                    DataFusionError::Internal(format!("Unexpected schemaless scan filter: {expr}"))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(SchemalessScanExec::new(
            self.input.clone(),
            projection,
            filters,
            state.config().target_partitions(),
            self.type_summary,
        )))
    }
}

/// DataFusion access to current, committed schemaless versions. Reused
/// physical plans acquire a fresh immutable snapshot at execution.
#[derive(Debug)]
pub struct LiveSchemalessTableProvider(SchemalessTableProvider);

impl LiveSchemalessTableProvider {
    pub fn new(live: Arc<LiveComponentStack>) -> Self {
        Self(SchemalessTableProvider::with_projection(
            ScanInput::Live(live),
            vec![SchemalessProjection::RawPk, SchemalessProjection::RawDoc],
        ))
    }
}

#[async_trait]
impl TableProvider for LiveSchemalessTableProvider {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn table_type(&self) -> TableType {
        self.0.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.scan(state, projection, filters, limit).await
    }
}

pub fn register_schemaless_udfs(context: &SessionContext) {
    for kind in JsonExtractKind::ALL {
        let nargs = if kind.has_needle() { 3 } else { 2 };
        context.register_udf(ScalarUDF::from(JsonUdf {
            kind,
            signature: Signature::exact(vec![DataType::Utf8; nargs], Volatility::Immutable),
        }));
    }
}

pub fn create_schemaless_session(
    target_partitions: usize,
    enable_pushdown: bool,
) -> SessionContext {
    create_schemaless_session_with_dictionary(target_partitions, enable_pushdown, true)
}

/// Register JSON UDFs while keeping raw-document evaluation enabled.
pub fn create_unoptimized_schemaless_session(target_partitions: usize) -> SessionContext {
    create_schemaless_session_with_dictionary(target_partitions, false, false)
}

/// Dictionary ablation with the ordinary JSONPath optimizations intact.
pub fn create_schemaless_session_with_dictionary(
    target_partitions: usize,
    enable_pushdown: bool,
    enable_dictionary: bool,
) -> SessionContext {
    build_schemaless_session(schemaless_session_builder(
        target_partitions,
        enable_pushdown,
        enable_dictionary,
    ))
}

/// Enable TPDE fusion after DataFusion's standard physical optimization.
pub fn create_schemaless_jit_session(
    target_partitions: usize,
    enable_pushdown: bool,
    jit: JitConfig,
) -> (SessionContext, Arc<JitFusionRule>) {
    let rule = Arc::new(JitFusionRule::new(jit));
    let builder = schemaless_session_builder(target_partitions, enable_pushdown, true)
        .with_physical_optimizer_rule(rule.clone());
    (build_schemaless_session(builder), rule)
}

fn schemaless_session_builder(
    target_partitions: usize,
    enable_pushdown: bool,
    enable_dictionary: bool,
) -> SessionStateBuilder {
    let mut builder = SessionStateBuilder::new()
        .with_default_features()
        .with_config(SessionConfig::new().with_target_partitions(target_partitions.max(1)));
    if enable_pushdown {
        // Run before the standard filter and projection rules, which can then
        // safely relocate predicates through joins and prune the raw document.
        let mut rules = Optimizer::new().rules;
        let rule: Arc<dyn datafusion::optimizer::OptimizerRule + Send + Sync> = if enable_dictionary
        {
            Arc::new(JsonPathPushdownRule)
        } else {
            Arc::new(optimizer::Utf8JsonPathPushdownRule)
        };
        rules.insert(0, rule);
        builder = builder.with_optimizer_rules(rules);
    }
    builder
}

fn build_schemaless_session(builder: SessionStateBuilder) -> SessionContext {
    let context = SessionContext::new_with_state(builder.build());
    register_schemaless_udfs(&context);
    context
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonUdf {
    kind: JsonExtractKind,
    signature: Signature,
}

impl ScalarUDFImpl for JsonUdf {
    fn name(&self) -> &str {
        self.kind.name()
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(self.kind.data_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let strings = arrays
            .iter()
            .map(|array| {
                array.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    DataFusionError::Internal(format!("{} expected Utf8 arguments", self.name()))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let constant_path = literal_arg(&args.args[1]).map(parse_path).transpose()?;
        let constant_query = if self.kind.text() {
            literal_arg(&args.args[2]).map(|needle| self.kind.text_query(needle))
        } else {
            None
        };
        let mut output = JsonArrayBuilder::new(self.kind, strings[0].len());
        for row in 0..strings[0].len() {
            if strings.iter().any(|arg| arg.is_null(row)) {
                output.null();
                continue;
            }
            let owned;
            let path = if let Some(path) = &constant_path {
                path
            } else {
                owned = parse_path(strings[1].value(row))?;
                &owned
            };
            let doc = JsonValue::parse(strings[0].value(row)).map_err(external)?;
            let needle = strings.get(2).map(|arg| arg.value(row));
            if self.kind.text() {
                let owned;
                let query = if let Some(query) = &constant_query {
                    query
                } else {
                    owned = self.kind.text_query(needle.unwrap());
                    &owned
                };
                output.append_text(&doc, path, query);
            } else {
                output.append_json(self.kind, &doc, path, needle);
            }
        }
        let array = output.finish();
        if args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }
}

fn literal_arg(value: &ColumnarValue) -> Option<&str> {
    match value {
        ColumnarValue::Scalar(ScalarValue::Utf8(value)) => value.as_deref(),
        _ => None,
    }
}

fn parse_path(path: &str) -> Result<Vec<PathStep>> {
    let invalid = || DataFusionError::Execution(format!("Invalid JSONPath {path:?}"));
    let mut tail = path.strip_prefix('$').ok_or_else(invalid)?;
    let mut steps = Vec::new();
    while !tail.is_empty() {
        if let Some(rest) = tail.strip_prefix("[]").or_else(|| tail.strip_prefix("[*]")) {
            steps.push(PathStep::Each);
            tail = rest;
        } else if let Some(rest) = tail.strip_prefix('.') {
            let end = rest.find(['.', '[', ']']).unwrap_or(rest.len());
            if end == 0 {
                return Err(invalid());
            }
            steps.push(PathStep::field(&rest[..end]));
            tail = &rest[end..];
        } else if let Some(rest) = tail.strip_prefix("[\"") {
            let mut escaped = false;
            let end = rest
                .bytes()
                .position(|b| {
                    if escaped {
                        escaped = false;
                        false
                    } else {
                        escaped = b == b'\\';
                        b == b'"'
                    }
                })
                .ok_or_else(invalid)?;
            let JsonValue::Str(field) = JsonValue::parse(&tail[1..end + 3]).map_err(external)?
            else {
                return Err(invalid());
            };
            tail = rest[end + 1..].strip_prefix(']').ok_or_else(invalid)?;
            steps.push(PathStep::Field(field.into()));
        } else {
            return Err(invalid());
        }
    }
    Ok(steps)
}

fn visit_json<'a>(value: &'a JsonValue, path: &[PathStep], visit: &mut impl FnMut(&'a JsonValue)) {
    match path.split_first() {
        None => visit(value),
        Some((PathStep::Field(name), rest)) => {
            if let Some(field) = value.field(name) {
                visit_json(field, rest, visit);
            }
        }
        Some((PathStep::Each, rest)) => {
            if let JsonValue::Array(array) = value {
                for item in array {
                    visit_json(item, rest, visit);
                }
            }
        }
    }
}

enum JsonArrayBuilder {
    Str(StringBuilder),
    Int(Vec<Option<i64>>),
    Float(Vec<Option<f64>>),
    Bool(Vec<Option<bool>>),
    List(ListBuilder<StringBuilder>),
}

impl JsonArrayBuilder {
    fn new(kind: JsonExtractKind, rows: usize) -> Self {
        match kind {
            JsonExtractKind::Str | JsonExtractKind::Type => {
                Self::Str(StringBuilder::with_capacity(rows, rows * 8))
            }
            JsonExtractKind::Int => Self::Int(Vec::with_capacity(rows)),
            JsonExtractKind::Float => Self::Float(Vec::with_capacity(rows)),
            JsonExtractKind::Bool
            | JsonExtractKind::Contains
            | JsonExtractKind::HasToken
            | JsonExtractKind::HasAllTokens
            | JsonExtractKind::HasAnyTokens => Self::Bool(Vec::with_capacity(rows)),
            JsonExtractKind::List => {
                Self::List(ListBuilder::with_capacity(StringBuilder::new(), rows))
            }
        }
    }

    fn null(&mut self) {
        match self {
            Self::Str(builder) => builder.append_null(),
            Self::Int(values) => values.push(None),
            Self::Float(values) => values.push(None),
            Self::Bool(values) => values.push(None),
            Self::List(builder) => builder.append(false),
        }
    }

    fn append_text(&mut self, doc: &JsonValue, path: &[PathStep], query: &InvertedQuery) {
        let Self::Bool(values) = self else {
            unreachable!("text extraction uses boolean output");
        };
        values.push(Some(
            query.matches(|emit| tokenize_json_path(doc, path, emit)),
        ));
    }

    fn append_json(
        &mut self,
        kind: JsonExtractKind,
        doc: &JsonValue,
        path: &[PathStep],
        needle: Option<&str>,
    ) {
        match self {
            Self::List(builder) => {
                visit_json(doc, path, &mut |value| {
                    if let JsonValue::Str(value) = value {
                        builder.values().append_value(value);
                    }
                });
                builder.append(true);
            }
            Self::Bool(values) if needle.is_some() => {
                let mut found = false;
                visit_json(doc, path, &mut |value| {
                    found |=
                        matches!(value, JsonValue::Str(value) if Some(value.as_str()) == needle);
                });
                values.push(Some(found));
            }
            _ => {
                // Scalar accessors operate on a scalar path. json_type can
                // also identify the first present element of a repeated path.
                let mut value = None;
                if !kind.scalar() || !path.contains(&PathStep::Each) {
                    visit_json(doc, path, &mut |item| {
                        value.get_or_insert(item);
                    });
                }
                match (self, value) {
                    (Self::Str(builder), Some(value)) if kind == JsonExtractKind::Type => {
                        builder.append_value(VariantTag::of(value).json_type());
                    }
                    (Self::Str(builder), Some(value)) => {
                        if let JsonValue::Str(value) = value {
                            builder.append_value(value);
                        } else {
                            builder.append_null();
                        }
                    }
                    (Self::Int(values), Some(JsonValue::Int64(value))) => values.push(Some(*value)),
                    (Self::Float(values), Some(JsonValue::Int64(value))) => {
                        values.push(Some(*value as f64))
                    }
                    (Self::Float(values), Some(JsonValue::Float64(value))) => {
                        values.push(Some(*value))
                    }
                    (Self::Bool(values), Some(JsonValue::Bool(value))) => values.push(Some(*value)),
                    (builder, _) => builder.null(),
                }
            }
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Str(mut builder) => Arc::new(builder.finish()),
            Self::Int(values) => Arc::new(Int64Array::from(values)),
            Self::Float(values) => Arc::new(Float64Array::from(values)),
            Self::Bool(values) => Arc::new(BooleanArray::from(values)),
            Self::List(mut builder) => Arc::new(builder.finish()),
        }
    }
}

fn external(error: lsm_engine::Error) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}
