use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, Operator};

use crate::dataset::{COLLECTION, END, KIND, OPERATION};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DidSpan {
    pub(crate) start: Vec<u8>,
    pub(crate) end: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TimeBounds {
    pub(crate) min: Option<i64>,
    pub(crate) max: Option<i64>,
}

impl TimeBounds {
    const EMPTY: Self = Self {
        min: Some(1),
        max: Some(0),
    };

    pub(crate) fn contains(self, value: i64) -> bool {
        self.min.is_none_or(|min| value >= min) && self.max.is_none_or(|max| value <= max)
    }

    fn intersect(self, other: Self) -> Self {
        Self {
            min: self.min.into_iter().chain(other.min).max(),
            max: self.max.into_iter().chain(other.max).min(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Predicates {
    pub(crate) did: Option<Vec<DidSpan>>,
    pub(crate) time: Option<TimeBounds>,
    pub(crate) equality: Vec<(usize, String)>,
    pub(crate) text: Option<lsm_engine::InvertedQuery>,
}

impl Predicates {
    pub(crate) fn parse(expr: &Expr) -> Option<Self> {
        if let Some(text) = crate::text::parse(expr) {
            return Some(Self {
                text: Some(text),
                ..Self::default()
            });
        }
        match expr {
            Expr::BinaryExpr(binary) if binary.op == Operator::And => {
                let mut left = Self::parse(&binary.left)?;
                left.intersect(Self::parse(&binary.right)?);
                Some(left)
            }
            Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
                let mut did = did_only(&binary.left)?;
                did.extend(did_only(&binary.right)?);
                Some(Self::with_did(union(did)))
            }
            Expr::BinaryExpr(binary) => {
                let (name, literal, op) = if let Expr::Column(column) = binary.left.as_ref() {
                    (column.name.as_str(), binary.right.as_ref(), binary.op)
                } else if let Expr::Column(column) = binary.right.as_ref() {
                    (
                        column.name.as_str(),
                        binary.left.as_ref(),
                        binary.op.swap()?,
                    )
                } else {
                    return None;
                };
                match name {
                    "did" => Some(Self::with_did(vec![did_span(did_string(literal)?, op)?])),
                    "collection" | "kind" | "operation" if op == Operator::Eq => {
                        let column = match name {
                            "collection" => COLLECTION,
                            "kind" => KIND,
                            _ => OPERATION,
                        };
                        Some(Self {
                            equality: vec![(column, string(literal)?.to_owned())],
                            ..Self::default()
                        })
                    }
                    "time_us" => Some(Self::with_time(time_comparison(integer(literal)?, op)?)),
                    _ => None,
                }
            }
            Expr::InList(list) if !list.negated && is_column(&list.expr, "did") => {
                let spans = list
                    .list
                    .iter()
                    .map(|value| did_span(did_string(value)?, Operator::Eq))
                    .collect::<Option<_>>()?;
                Some(Self::with_did(union(spans)))
            }
            Expr::Between(between) if !between.negated && is_column(&between.expr, "time_us") => {
                Some(Self::with_time(TimeBounds {
                    min: Some(integer(&between.low)?),
                    max: Some(integer(&between.high)?),
                }))
            }
            _ => None,
        }
    }

    pub(crate) fn intersect(&mut self, other: Self) {
        self.equality.extend(other.equality);
        if let Some(right) = other.text {
            self.text = Some(match self.text.take() {
                Some(left) => crate::text::combine(left, right, true),
                None => right,
            });
        }
        if let Some(right) = other.time {
            self.time = Some(self.time.map_or(right, |left| left.intersect(right)));
        }
        if let Some(right) = other.did {
            self.did = Some(match self.did.take() {
                Some(left) => intersect_spans(&left, &right),
                None => right,
            });
        }
    }

    fn with_did(spans: Vec<DidSpan>) -> Self {
        Self {
            did: Some(spans),
            ..Self::default()
        }
    }

    fn with_time(time: TimeBounds) -> Self {
        Self {
            time: Some(time),
            ..Self::default()
        }
    }
}

fn did_only(expr: &Expr) -> Option<Vec<DidSpan>> {
    let predicates = Predicates::parse(expr)?;
    (predicates.time.is_none() && predicates.equality.is_empty() && predicates.text.is_none())
        .then_some(predicates.did)
        .flatten()
}

fn is_column(expr: &Expr, name: &str) -> bool {
    matches!(expr, Expr::Column(column) if column.name == name)
}

pub(crate) fn string(expr: &Expr) -> Option<&str> {
    let Expr::Literal(
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)),
        _,
    ) = expr
    else {
        return None;
    };
    Some(value)
}

fn did_string(expr: &Expr) -> Option<&str> {
    let value = string(expr)?;
    // NUL delimits DIDs on disk, so arbitrary SQL strings containing it
    // require DataFusion's normal comparison.
    (!value.contains('\0')).then_some(value)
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

fn did_span(value: &str, op: Operator) -> Option<DidSpan> {
    let mut start = value.as_bytes().to_vec();
    start.push(0);
    let mut after = value.as_bytes().to_vec();
    after.push(1);
    let (start, end) = match op {
        Operator::Eq => (start, after),
        Operator::Lt => (Vec::new(), start),
        Operator::LtEq => (Vec::new(), after),
        Operator::Gt => (after, END.to_vec()),
        Operator::GtEq => (start, END.to_vec()),
        _ => return None,
    };
    Some(DidSpan { start, end })
}

fn time_comparison(value: i64, op: Operator) -> Option<TimeBounds> {
    Some(match op {
        Operator::Eq => TimeBounds {
            min: Some(value),
            max: Some(value),
        },
        Operator::LtEq => TimeBounds {
            min: None,
            max: Some(value),
        },
        Operator::GtEq => TimeBounds {
            min: Some(value),
            max: None,
        },
        Operator::Lt => value
            .checked_sub(1)
            .map_or(TimeBounds::EMPTY, |max| TimeBounds {
                min: None,
                max: Some(max),
            }),
        Operator::Gt => value
            .checked_add(1)
            .map_or(TimeBounds::EMPTY, |min| TimeBounds {
                min: Some(min),
                max: None,
            }),
        _ => return None,
    })
}

fn union(mut spans: Vec<DidSpan>) -> Vec<DidSpan> {
    spans.sort_unstable_by(|left, right| left.start.cmp(&right.start));
    let mut result: Vec<DidSpan> = Vec::with_capacity(spans.len());
    for span in spans {
        if let Some(last) = result.last_mut()
            && span.start <= last.end
        {
            last.end = std::mem::take(&mut last.end).max(span.end);
        } else {
            result.push(span);
        }
    }
    result
}

fn intersect_spans(mut left: &[DidSpan], mut right: &[DidSpan]) -> Vec<DidSpan> {
    let mut result = Vec::new();
    while let (Some(a), Some(b)) = (left.first(), right.first()) {
        let start = (&a.start).max(&b.start);
        let end = (&a.end).min(&b.end);
        if start < end {
            result.push(DidSpan {
                start: start.clone(),
                end: end.clone(),
            });
        }
        if a.end <= b.end {
            left = &left[1..];
        } else {
            right = &right[1..];
        }
    }
    result
}
