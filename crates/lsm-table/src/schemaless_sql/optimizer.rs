use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::functions_aggregate::count::Count;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    Aggregate, Cast, Expr, LogicalPlan, Projection, TableScan, TableScanBuilder,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

use super::scan::string_literal;
use super::{
    DOC, JsonExtractKind, JsonPath, JsonUdf, LiveSchemalessTableProvider, ScanInput,
    SchemalessProjection, SchemalessTableProvider, parse_path,
};

/// Substitute constant JSONPath calls on schemaless documents with ordinary
/// columns. Standard DataFusion rules handle relational predicate movement.
#[derive(Debug)]
pub struct JsonPathPushdownRule;

#[derive(Debug)]
pub(super) struct Utf8JsonPathPushdownRule;

impl OptimizerRule for JsonPathPushdownRule {
    fn name(&self) -> &str {
        "json_path_pushdown"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        rewrite_paths(plan, true)
    }
}

impl OptimizerRule for Utf8JsonPathPushdownRule {
    fn name(&self) -> &str {
        "json_path_pushdown"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        rewrite_paths(plan, false)
    }
}

fn rewrite_paths(plan: LogicalPlan, dictionary: bool) -> Result<Transformed<LogicalPlan>> {
    let mut requests = Vec::new();
    let mut names = HashSet::new();
    let mut grouped = HashSet::new();
    plan.apply(|node| {
        if dictionary && let LogicalPlan::Aggregate(agg) = node {
            for expr in &agg.group_expr {
                if let Some((_, json)) = extraction(&expr.clone().unalias_nested().data)
                    && matches!(json.kind, JsonExtractKind::Str | JsonExtractKind::Type)
                    && !json.path.contains(&lsm_engine::schemaless::PathStep::Each)
                {
                    grouped.insert(json);
                }
            }
        }
        names.extend(
            node.schema()
                .fields()
                .iter()
                .map(|field| field.name().clone()),
        );
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                if let Some((_, json)) = extraction(expr)
                    && !requests.contains(&json)
                {
                    requests.push(json);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    if requests.is_empty() {
        return Ok(Transformed::no(plan));
    }

    let mut suffix = 0;
    let mut name = || loop {
        let name = format!("__lsm_json_path_{suffix}");
        suffix += 1;
        if names.insert(name.clone()) {
            break name;
        }
    };
    let columns = requests
        .into_iter()
        .map(|json| PathColumn {
            utf8: name(),
            dictionary: grouped.contains(&json).then(&mut name),
            json,
        })
        .collect();
    let mut rewrite = Rewrite {
        columns,
        replaced: false,
    };
    let result = rewrite.node(plan.clone())?;
    if rewrite.replaced {
        Ok(Transformed::yes(restore_schema(result, plan.schema())?))
    } else {
        Ok(Transformed::no(plan))
    }
}

fn extraction(expr: &Expr) -> Option<(&Column, JsonPath)> {
    let Expr::ScalarFunction(call) = expr else {
        return None;
    };
    let udf = call.func.inner().downcast_ref::<JsonUdf>()?;
    let Expr::Column(doc) = call.args.first()? else {
        return None;
    };
    if doc.name != DOC {
        return None;
    }
    let path = parse_path(string_literal(call.args.get(1)?)?).ok()?;
    let argument = if udf.kind.has_needle() {
        Some(string_literal(call.args.get(2)?)?)
    } else {
        None
    };
    let query = argument
        .filter(|_| udf.kind.text())
        .map(|term| udf.kind.text_query(term));
    let needle = argument
        .filter(|_| udf.kind == JsonExtractKind::Contains)
        .map(str::to_owned);
    Some((
        doc,
        JsonPath {
            kind: udf.kind,
            path,
            needle,
            query,
        },
    ))
}

struct PathColumn {
    json: JsonPath,
    utf8: String,
    dictionary: Option<String>,
}

struct Rewrite {
    columns: Vec<PathColumn>,
    replaced: bool,
}

impl Rewrite {
    fn node(&mut self, node: LogicalPlan) -> Result<LogicalPlan> {
        if let LogicalPlan::TableScan(scan) = &node {
            if let Some(provider) = schemaless(scan)
                && provider.projection.len() == 2
                && scan.projected_schema.has_column_with_unqualified_name(DOC)
                && scan.filters.is_empty()
            {
                let mut projection = provider.projection.clone();
                for column in &self.columns {
                    projection.push(SchemalessProjection::VirtualJsonPath {
                        name: column.utf8.clone(),
                        json: column.json.clone(),
                        dictionary: false,
                    });
                    if let Some(name) = &column.dictionary
                        && supports_dictionary(&provider.input, &column.json)
                    {
                        projection.push(SchemalessProjection::VirtualJsonPath {
                            name: name.clone(),
                            json: column.json.clone(),
                            dictionary: true,
                        });
                    }
                }
                let indices = scan
                    .projection
                    .as_ref()
                    .map(|indices| indices.iter().copied().chain(2..projection.len()).collect());
                let source = provider_as_source(Arc::new(
                    SchemalessTableProvider::with_projection(provider.input.clone(), projection),
                ));
                return Ok(LogicalPlan::TableScan(
                    TableScanBuilder::new(scan.table_name.clone(), source)
                        .with_fetch(scan.fetch)
                        .with_skip(scan.skip)
                        .with_projection(indices)
                        .build()?,
                ));
            }
            return Ok(node);
        }

        let summary = match &node {
            LogicalPlan::Aggregate(aggregate)
                if aggregate.group_expr.len() == 1
                    && aggregate.aggr_expr.iter().all(is_count_rows)
                    && matches!(aggregate.input.as_ref(), LogicalPlan::TableScan(_)) =>
            {
                extraction(&aggregate.group_expr[0].clone().unalias_nested().data)
                    .is_some_and(|(_, path)| path.kind == JsonExtractKind::Type)
            }
            _ => false,
        };

        // These operators can pass virtual columns through to their parents.
        // For other operators keep the original input widths unless their
        // expressions are explicitly handled below.
        let transparent = matches!(
            node,
            LogicalPlan::SubqueryAlias(_)
                | LogicalPlan::Filter(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Join(_)
                | LogicalPlan::Repartition(_)
        );
        let reads_expressions = transparent
            || matches!(
                node,
                LogicalPlan::Projection(_)
                    | LogicalPlan::Aggregate(_)
                    | LogicalPlan::Window(_)
                    | LogicalPlan::Distinct(datafusion::logical_expr::Distinct::On(_))
            );
        let node = node
            .map_children(|child| {
                let schema = Arc::clone(child.schema());
                let child = self.node(child)?;
                let child = if reads_expressions {
                    child
                } else {
                    restore_schema(child, &schema)?
                };
                Ok(Transformed::yes(child))
            })?
            .data;

        let input_schemas: Vec<_> = node
            .inputs()
            .iter()
            .map(|input| Arc::clone(input.schema()))
            .collect();
        let preserver = NamePreserver::new(&node);
        let mut node = if reads_expressions {
            node.map_expressions(|expr| {
                let name = preserver.save(&expr);
                let rewrite = expr.transform_up(|expr| {
                    if let Some((doc, json)) = extraction(&expr)
                        && let Some(path) = self.columns.iter().find(|path| path.json == json)
                        && let Some(column) = virtual_column(&input_schemas, doc, &path.utf8)
                    {
                        self.replaced = true;
                        return Ok(Transformed::yes(Expr::Column(column)));
                    }
                    Ok(Transformed::no(expr))
                })?;
                Ok(rewrite.update_data(|expr| name.restore(expr)))
            })?
            .data
        } else {
            node
        };
        // A subquery that passes through an original _doc column can pass
        // its virtual columns as well. An expression that replaces _doc
        // (including a cast or a literal) gets no virtual columns.
        if let LogicalPlan::Projection(projection) = &mut node {
            let mut hidden = Vec::new();
            for expr in &projection.expr {
                if let Expr::Column(doc) = expr
                    && doc.name == DOC
                {
                    hidden.extend(
                        self.columns
                            .iter()
                            .flat_map(|path| {
                                std::iter::once(&path.utf8).chain(path.dictionary.iter())
                            })
                            .filter_map(|name| {
                                virtual_column(&input_schemas, doc, name).map(Expr::Column)
                            }),
                    );
                }
            }
            projection.expr.extend(hidden);
        }
        let node = node.recompute_schema()?;
        let node = if summary {
            enable_type_summary(node)
        } else {
            node
        };
        if let LogicalPlan::Aggregate(aggregate) = node {
            self.dictionary_aggregate(aggregate)
        } else {
            Ok(node)
        }
    }

    fn dictionary_aggregate(&self, aggregate: Aggregate) -> Result<LogicalPlan> {
        let mut groups = aggregate.group_expr.clone();
        let mut converted = HashSet::new();
        for (index, group) in groups.iter_mut().enumerate() {
            let Expr::Column(column) = group.clone().unalias_nested().data else {
                continue;
            };
            let Some(name) = self
                .columns
                .iter()
                .find(|path| path.utf8 == column.name)
                .and_then(|path| path.dictionary.as_ref())
            else {
                continue;
            };
            let dictionary = Column::new(column.relation.clone(), name);
            if aggregate
                .input
                .schema()
                .qualified_field_from_column(&dictionary)
                .is_err()
            {
                continue;
            }
            // Keep the Utf8 path when any expression consumes its value
            // before aggregation, including filters and aggregate arguments.
            let uses = |expr: &Expr| expr.column_refs().contains(&column);
            if aggregate.aggr_expr.iter().any(uses)
                || aggregate
                    .group_expr
                    .iter()
                    .enumerate()
                    .any(|(other, expr)| other != index && uses(expr))
            {
                continue;
            }
            let mut used = false;
            aggregate.input.apply(|node| {
                node.apply_expressions(|expr| {
                    // A projection may carry the hidden column through.
                    used |= !matches!(expr, Expr::Column(_)) && uses(expr);
                    Ok(TreeNodeRecursion::Continue)
                })?;
                Ok(if used {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            if used {
                continue;
            }
            *group = Expr::Column(dictionary);
            converted.insert(index);
        }
        if converted.is_empty() {
            return Ok(LogicalPlan::Aggregate(aggregate));
        }
        let original = aggregate.schema;
        let grouped = Aggregate::try_new(aggregate.input, groups, aggregate.aggr_expr)?;
        let exprs = grouped
            .schema
            .iter()
            .zip(original.iter())
            .enumerate()
            .map(
                |(index, ((qualifier, field), (original_qualifier, original_field)))| {
                    let col = Expr::Column(Column::new(qualifier.cloned(), field.name()));
                    if converted.contains(&index) {
                        Expr::Cast(Cast::new(Box::new(col), DataType::Utf8))
                            .alias_qualified(original_qualifier.cloned(), original_field.name())
                    } else {
                        col
                    }
                },
            )
            .collect();
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::new(LogicalPlan::Aggregate(grouped)),
        )?))
    }
}

fn virtual_column(schemas: &[Arc<DFSchema>], doc: &Column, name: &str) -> Option<Column> {
    let mut matching = schemas.iter().filter_map(|schema| {
        let (qualifier, _) = schema.qualified_field_from_column(doc).ok()?;
        Some((schema, qualifier))
    });
    let (schema, qualifier) = matching.next()?;
    if matching.next().is_some() {
        return None;
    }
    let column = Column::new(qualifier.cloned(), name);
    schema.qualified_field_from_column(&column).ok()?;
    Some(column)
}

fn restore_schema(plan: LogicalPlan, original: &DFSchema) -> Result<LogicalPlan> {
    if plan.schema().fields().len() == original.fields().len() {
        return Ok(plan);
    }
    let exprs = original
        .iter()
        .map(|(qualifier, field)| Expr::Column(Column::new(qualifier.cloned(), field.name())))
        .collect();
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(plan),
    )?))
}

fn schemaless(scan: &TableScan) -> Option<SchemalessTableProvider> {
    let provider = source_as_provider(&scan.source).ok()?;
    provider
        .downcast_ref::<SchemalessTableProvider>()
        .cloned()
        .or_else(|| {
            provider
                .downcast_ref::<LiveSchemalessTableProvider>()
                .map(|live| live.0.clone())
        })
}

fn is_count_rows(expr: &Expr) -> bool {
    let Expr::AggregateFunction(func) = expr.clone().unalias_nested().data else {
        return false;
    };
    func.func.inner().downcast_ref::<Count>().is_some()
        && !func.params.distinct
        && func.params.filter.is_none()
        && func.params.order_by.is_empty()
        && matches!(func.params.args.as_slice(), [Expr::Literal(value, _)] if !value.is_null())
}

fn supports_dictionary(input: &ScanInput, json: &JsonPath) -> bool {
    let has_dictionary = |table: &lsm_engine::schemaless::Table| {
        !table.leaves().is_empty()
            && table
                .leaves()
                .iter()
                .all(|leaf| leaf.zero.has_string_dictionary(&json.path))
    };
    match input {
        ScanInput::Settled(table) => json.kind == JsonExtractKind::Str && has_dictionary(table),
        ScanInput::Live(live) => {
            json.kind == JsonExtractKind::Type
                || live
                    .snapshot()
                    .tables
                    .first()
                    .is_some_and(|table| has_dictionary(table))
        }
    }
}

fn enable_type_summary(node: LogicalPlan) -> LogicalPlan {
    let LogicalPlan::Aggregate(mut aggregate) = node else {
        return node;
    };
    if let LogicalPlan::TableScan(scan) = aggregate.input.as_ref()
        && let Some(mut provider) = schemaless(scan)
        && scan.filters.is_empty()
        && scan.fetch.is_none()
    {
        provider.type_summary = true;
        let mut scan = scan.clone();
        scan.source = provider_as_source(Arc::new(provider));
        aggregate.input = Arc::new(LogicalPlan::TableScan(scan));
    }
    LogicalPlan::Aggregate(aggregate)
}
