use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::functions_aggregate::count::Count;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, TableScan, TableScanBuilder};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

use super::scan::string_literal;
use super::{
    DOC, JsonExtractKind, JsonPath, JsonUdf, SchemalessProjection, SchemalessTableProvider,
    parse_path,
};

/// Substitute constant JSONPath calls on schemaless documents with ordinary
/// columns. Standard DataFusion rules handle relational predicate movement.
#[derive(Debug)]
pub struct JsonPathPushdownRule;

impl OptimizerRule for JsonPathPushdownRule {
    fn name(&self) -> &str {
        "json_path_pushdown"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let mut requests = Vec::new();
        let mut names = HashSet::new();
        plan.apply(|node| {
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
        let columns = requests
            .into_iter()
            .map(|json| {
                let name = loop {
                    let name = format!("__lsm_json_path_{suffix}");
                    suffix += 1;
                    if names.insert(name.clone()) {
                        break name;
                    }
                };
                (json, name)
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
    let needle = if udf.kind == JsonExtractKind::Contains {
        Some(string_literal(call.args.get(2)?)?.to_owned())
    } else {
        None
    };
    Some((
        doc,
        JsonPath {
            kind: udf.kind,
            path,
            needle,
        },
    ))
}

struct Rewrite {
    columns: Vec<(JsonPath, String)>,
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
                projection.extend(self.columns.iter().map(|(json, name)| {
                    SchemalessProjection::VirtualJsonPath {
                        name: name.clone(),
                        json: json.clone(),
                    }
                }));
                let indices = scan
                    .projection
                    .as_ref()
                    .map(|indices| indices.iter().copied().chain(2..projection.len()).collect());
                let source =
                    provider_as_source(Arc::new(SchemalessTableProvider::with_projection(
                        Arc::clone(&provider.table),
                        projection,
                    )));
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
                        && let Some((_, name)) = self.columns.iter().find(|(key, _)| key == &json)
                        && let Some(column) = virtual_column(&input_schemas, doc, name)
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
                    hidden.extend(self.columns.iter().filter_map(|(_, name)| {
                        virtual_column(&input_schemas, doc, name).map(Expr::Column)
                    }));
                }
            }
            projection.expr.extend(hidden);
        }
        let node = node.recompute_schema()?;
        Ok(if summary {
            enable_type_summary(node)
        } else {
            node
        })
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
    source_as_provider(&scan.source)
        .ok()?
        .downcast_ref::<SchemalessTableProvider>()
        .cloned()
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
