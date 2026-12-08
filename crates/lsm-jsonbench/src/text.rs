use std::fmt::{self, Write};
use std::sync::Arc;

use datafusion::arrow::array::{Array, BooleanBuilder, cast::as_string_array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::functions_aggregate::count::Count;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator, Volatility, create_udf,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use lsm_engine::{InvertedIndexConfig, InvertedQuery};

use crate::{json_path, row::RowRef};

const TEXT_PATH: &str = "$.commit.record.text";
const MAX_TOKEN_LEN: usize = 64;

/// Split decoded JSON text on non-ASCII-alphanumeric bytes. Lowercase ASCII
/// A–Z and emit only whole runs of length 2–64. Escaped codepoints and ordinary
/// text pass through the same state machine.
pub fn tokenize_post(raw: &str, emit: &mut dyn FnMut(&str)) {
    if let Some(text) = json_path::extract(raw, TEXT_PATH) {
        let mut tokens = Tokens {
            emit,
            bytes: [0; MAX_TOKEN_LEN],
            len: 0,
        };
        text.write_to(&mut tokens).expect("infallible token sink");
        tokens.flush();
    }
}

pub fn bluesky_inverted_config() -> InvertedIndexConfig {
    InvertedIndexConfig::new(Arc::new(|value, emit| {
        if let Ok(row) = RowRef::decode(b"", value) {
            tokenize_post(row.raw_json, emit);
        }
    }))
}

struct Tokens<'a> {
    emit: &'a mut dyn FnMut(&str),
    bytes: [u8; MAX_TOKEN_LEN],
    len: usize,
}

impl Tokens<'_> {
    fn flush(&mut self) {
        if (2..=MAX_TOKEN_LEN).contains(&self.len) {
            (self.emit)(std::str::from_utf8(&self.bytes[..self.len]).unwrap());
        }
        self.len = 0;
    }
}

impl Write for Tokens<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        for byte in text.bytes() {
            if !byte.is_ascii_alphanumeric() {
                self.flush();
            } else if self.len <= MAX_TOKEN_LEN {
                if self.len < MAX_TOKEN_LEN {
                    self.bytes[self.len] = byte.to_ascii_lowercase();
                }
                self.len += 1;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum TokenFunction {
    One,
    All,
    Any,
}

impl TokenFunction {
    fn named(name: &str) -> Option<Self> {
        Some(match name {
            "has_token" => Self::One,
            "has_all_tokens" => Self::All,
            "has_any_tokens" => Self::Any,
            _ => return None,
        })
    }

    fn query(self, terms: &str) -> InvertedQuery {
        let token = |term: &str| term.to_ascii_lowercase();
        match self {
            Self::One => InvertedQuery::Term(token(terms)),
            Self::All => InvertedQuery::All(terms.split_ascii_whitespace().map(token).collect()),
            Self::Any => InvertedQuery::Any(terms.split_ascii_whitespace().map(token).collect()),
        }
    }
}

pub(crate) fn register(context: &SessionContext) {
    context.add_analyzer_rule(Arc::new(CountMatchingKeys));
    for (name, function) in [
        ("has_token", TokenFunction::One),
        ("has_all_tokens", TokenFunction::All),
        ("has_any_tokens", TokenFunction::Any),
    ] {
        context.register_udf(create_udf(
            name,
            vec![DataType::Utf8, DataType::Utf8],
            DataType::Boolean,
            Volatility::Immutable,
            Arc::new(move |args| {
                let arrays = ColumnarValue::values_to_arrays(args)?;
                let json = as_string_array(&arrays[0]);
                let terms = as_string_array(&arrays[1]);
                let mut values = BooleanBuilder::with_capacity(json.len());
                for (raw, terms) in json.iter().zip(terms.iter()) {
                    values.append_option(raw.zip(terms).map(|(raw, terms)| {
                        match function {
                            TokenFunction::One => {
                                let mut found = false;
                                tokenize_post(raw, &mut |token| {
                                    found |= terms.eq_ignore_ascii_case(token)
                                });
                                found
                            }
                            _ => function
                                .query(terms)
                                .matches(|emit| tokenize_post(raw, emit)),
                        }
                    }));
                }
                Ok(ColumnarValue::Array(Arc::new(values.finish())))
            }),
        ));
    }
}

pub(crate) fn parse(expr: &Expr) -> Option<InvertedQuery> {
    match expr {
        Expr::ScalarFunction(function) if function.args.len() == 2 => {
            let kind = TokenFunction::named(function.name())?;
            if !matches!(&function.args[0], Expr::Column(column) if column.name == "raw_json") {
                return None;
            }
            Some(kind.query(crate::predicate::string(&function.args[1])?))
        }
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            Some(combine(
                parse(&binary.left)?,
                parse(&binary.right)?,
                binary.op == Operator::And,
            ))
        }
        _ => None,
    }
}

pub(crate) fn combine(left: InvertedQuery, right: InvertedQuery, all: bool) -> InvertedQuery {
    use InvertedQuery::{All, And, Any, Or, Term};

    match (left, right, all) {
        (Term(left), Term(right), true) => All(vec![left, right]),
        (Term(left), Term(right), false) => Any(vec![left, right]),
        (All(mut terms), Term(term), true) | (Term(term), All(mut terms), true) => {
            terms.push(term);
            All(terms)
        }
        (Any(mut terms), Term(term), false) | (Term(term), Any(mut terms), false) => {
            terms.push(term);
            Any(terms)
        }
        (All(mut left), All(right), true) => {
            left.extend(right);
            All(left)
        }
        (Any(mut left), Any(right), false) => {
            left.extend(right);
            Any(left)
        }
        (left, right, true) => And(vec![left, right]),
        (left, right, false) => Or(vec![left, right]),
    }
}

/// COUNT(pk) is COUNT(*) when pk is non-nullable. Rewrite before projection
/// pushdown so text-only counts can run without reading primary-key pages.
#[derive(Debug)]
struct CountMatchingKeys;

impl AnalyzerRule for CountMatchingKeys {
    fn name(&self) -> &str {
        "count_matching_keys"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(plan
            .transform_up(|plan| {
                let LogicalPlan::Aggregate(aggregate) = &plan else {
                    return Ok(Transformed::no(plan));
                };
                let mut has_text = false;
                aggregate.input.apply(|node| {
                    if let LogicalPlan::Filter(filter) = node {
                        filter.predicate.apply(|expr| {
                            has_text |= matches!(expr, Expr::ScalarFunction(function)
                            if TokenFunction::named(function.name()).is_some());
                            Ok(if has_text {
                                TreeNodeRecursion::Stop
                            } else {
                                TreeNodeRecursion::Continue
                            })
                        })?;
                    }
                    Ok(if has_text {
                        TreeNodeRecursion::Stop
                    } else {
                        TreeNodeRecursion::Continue
                    })
                })?;
                if !has_text {
                    return Ok(Transformed::no(plan));
                }
                let schema = Arc::clone(aggregate.input.schema());
                let names = NamePreserver::new(&plan);
                plan.map_expressions(|expr| {
                    let name = names.save(&expr);
                    Ok(expr
                        .transform_up(|expr| {
                            let Expr::AggregateFunction(mut aggregate) = expr else {
                                return Ok(Transformed::no(expr));
                            };
                            if aggregate.func.inner().downcast_ref::<Count>().is_some()
                                && !aggregate.params.distinct
                                && let [column @ Expr::Column(key)] =
                                    aggregate.params.args.as_slice()
                                && key.name == "pk"
                                && !column.nullable(schema.as_ref())?
                            {
                                aggregate.params.args = vec![datafusion::prelude::lit(1i64)];
                                return Ok(Transformed::yes(Expr::AggregateFunction(aggregate)));
                            }
                            Ok(Transformed::no(Expr::AggregateFunction(aggregate)))
                        })?
                        .update_data(|expr| name.restore(expr)))
                })
            })?
            .data)
    }
}
