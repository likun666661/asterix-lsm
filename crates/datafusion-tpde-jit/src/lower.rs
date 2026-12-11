use arrow::datatypes::{DataType, Schema};
use datafusion::common::ScalarValue;
use datafusion::functions::core::nullif::NullIfFunc;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NegativeExpr,
    NotExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use std::sync::Arc;
use tpde_aarch64::ir::{Binary, Builder, Op, Program, Sink, Type, Value};

pub fn lower_projection(expressions: &[Arc<dyn PhysicalExpr>], schema: &Schema) -> Option<Program> {
    let mut builder = Builder::default();
    let columns = input_columns(&mut builder, schema);
    let outputs = expressions
        .iter()
        .map(|expr| lower(&mut builder, &columns, expr, schema))
        .collect::<Option<Vec<_>>>()?;
    Some(builder.finish(None, Sink::Project(outputs)))
}

pub(crate) fn input_columns(builder: &mut Builder, schema: &Schema) -> Vec<Option<Value>> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| physical_type(field.data_type()).map(|ty| builder.input(index, ty)))
        .collect()
}

pub(crate) fn physical_type(dt: &DataType) -> Option<Type> {
    match dt {
        DataType::Int64 => Some(Type::I64),
        DataType::Float64 => Some(Type::F64),
        DataType::Boolean => Some(Type::Bool),
        DataType::Dictionary(_, dt) if dt.as_ref() == &DataType::Int64 => Some(Type::I64),
        _ => None,
    }
}

pub(crate) fn lower(
    builder: &mut Builder,
    columns: &[Option<Value>],
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Option<Value> {
    if let Some(col) = expr.downcast_ref::<Column>() {
        return *columns.get(col.index())?;
    }
    if let Some(lit) = expr.downcast_ref::<Literal>() {
        return lower_literal(builder, lit.value());
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        let source = cast.expr().data_type(schema).ok()?;
        let target = cast.cast_type();
        if &source == target {
            return lower(builder, columns, cast.expr(), schema);
        }
        if source == DataType::Int64 && target == &DataType::Float64 {
            let value = lower(builder, columns, cast.expr(), schema)?;
            return Some(builder.i64_to_f64(value));
        }
        if let Some(lit) = cast.expr().downcast_ref::<Literal>()
            && matches!(
                (&source, target),
                (
                    DataType::Int8 | DataType::Int32 | DataType::UInt32,
                    DataType::Int64 | DataType::Float64
                ) | (DataType::Float32, DataType::Float64)
            )
        {
            return lower_literal(builder, &lit.value().cast_to(target).ok()?);
        }
        return None;
    }
    if let Some(neg) = expr.downcast_ref::<NegativeExpr>() {
        let ty = neg.arg().data_type(schema).ok()?;
        if !matches!(ty, DataType::Int64 | DataType::Float64) {
            return None;
        }
        let value = lower(builder, columns, neg.arg(), schema)?;
        // DataFusion wraps array negation but checks scalar negation for overflow.
        if ty == DataType::Int64 && builder.node(value).op == Op::Constant(Some(i64::MIN as u64)) {
            return None;
        }
        return Some(builder.neg(value));
    }
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        let a = lower(builder, columns, binary.left(), schema)?;
        let b = lower(builder, columns, binary.right(), schema)?;
        let ty = builder.ty(a);
        if ty != builder.ty(b) {
            return None;
        }
        let op = comparison(*binary.op()).or_else(|| match binary.op() {
            Operator::And => Some(Binary::And),
            Operator::Or => Some(Binary::Or),
            Operator::Plus => Some(Binary::Add),
            Operator::Minus => Some(Binary::Sub),
            Operator::Multiply => Some(Binary::Mul),
            Operator::Divide if ty == Type::F64 => Some(Binary::Div),
            Operator::Divide if ty == Type::I64 && integer_division_cannot_error(builder, a, b) => {
                Some(Binary::Div)
            }
            _ => None,
        })?;
        if ty == Type::I64
            && matches!(op, Binary::Add | Binary::Sub | Binary::Mul)
            && binary.clone().with_fail_on_overflow(false) != *binary
        {
            return None;
        }
        let logic = matches!(op, Binary::And | Binary::Or);
        if (logic && ty != Type::Bool)
            || (matches!(op, Binary::Add | Binary::Sub | Binary::Mul | Binary::Div)
                && ty == Type::Bool)
        {
            return None;
        }
        return Some(builder.binary(op, a, b));
    }
    if let Some(not) = expr.downcast_ref::<NotExpr>() {
        let a = lower(builder, columns, not.arg(), schema)?;
        return (builder.ty(a) == Type::Bool).then(|| builder.not(a));
    }
    if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
        let a = lower(builder, columns, is_null.arg(), schema)?;
        return Some(builder.is_null(a));
    }
    if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
        let a = lower(builder, columns, is_not_null.arg(), schema)?;
        let test = builder.is_null(a);
        return Some(builder.not(test));
    }
    if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>()
        && function.fun().inner().is::<NullIfFunc>()
        && let [a, b] = function.args()
    {
        let a = lower(builder, columns, a, schema)?;
        let b = lower(builder, columns, b, schema)?;
        return (builder.ty(a) == builder.ty(b)).then(|| builder.null_if(a, b));
    }
    if let Some(case) = expr.downcast_ref::<CaseExpr>() {
        let base = case
            .expr()
            .map(|e| lower(builder, columns, e, schema))
            .transpose_option()?;
        let clauses = case.when_then_expr();
        let (_, first) = clauses.first()?;
        let first = lower(builder, columns, first, schema)?;
        let ty = builder.ty(first);
        let mut result = match case.else_expr() {
            Some(expr) => lower(builder, columns, expr, schema)?,
            None => builder.constant(ty, None),
        };
        for (i, (condition, then)) in clauses.iter().enumerate().rev() {
            let mut cond = lower(builder, columns, condition, schema)?;
            if let Some(base) = base {
                if builder.ty(base) != builder.ty(cond) {
                    return None;
                }
                cond = builder.binary(Binary::BitEq, base, cond);
            }
            let yes = if i == 0 {
                first
            } else {
                lower(builder, columns, then, schema)?
            };
            if builder.ty(cond) != Type::Bool || builder.ty(yes) != builder.ty(result) {
                return None;
            }
            result = builder.select(cond, yes, result);
        }
        return Some(result);
    }
    None
}

fn lower_literal(builder: &mut Builder, value: &ScalarValue) -> Option<Value> {
    Some(match value {
        ScalarValue::Boolean(value) => builder.constant(Type::Bool, value.map(u64::from)),
        ScalarValue::Int64(value) => builder.constant(Type::I64, value.map(|v| v as u64)),
        ScalarValue::Float64(value) => builder.constant(Type::F64, value.map(f64::to_bits)),
        _ => return None,
    })
}

fn comparison(op: Operator) -> Option<Binary> {
    Some(match op {
        Operator::Eq => Binary::Eq,
        Operator::NotEq => Binary::Ne,
        Operator::Lt => Binary::Lt,
        Operator::LtEq => Binary::Le,
        Operator::Gt => Binary::Gt,
        Operator::GtEq => Binary::Ge,
        _ => return None,
    })
}

// Arrow reports integer divide errors. Only lower divisions whose eagerly evaluated
// RHS cannot be zero and whose operands cannot form MIN / -1.
fn integer_division_cannot_error(builder: &Builder, a: Value, b: Value) -> bool {
    let numerator_safe =
        matches!(builder.node(a).op, Op::Constant(bits) if bits != Some(i64::MIN as u64));
    match builder.node(b).op {
        Op::Constant(None) => true,
        Op::Constant(Some(n)) => n != 0 && (n != u64::MAX || numerator_safe),
        Op::NullIf(_, zero) => numerator_safe && builder.node(zero).op == Op::Constant(Some(0)),
        _ => false,
    }
}

trait TransposeOption<T> {
    fn transpose_option(self) -> Option<Option<T>>;
}

impl<T> TransposeOption<T> for Option<Option<T>> {
    fn transpose_option(self) -> Option<Option<T>> {
        match self {
            Some(value) => value.map(Some),
            None => Some(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Field;
    use tpde_aarch64::ir::Node;

    #[test]
    fn casts_preserve_supported_input_types_and_widen_narrow_literals() {
        let schema = Schema::new(vec![Field::new("value", DataType::Int64, true)]);
        let unchanged = Arc::new(CastExpr::new(
            Arc::new(Column::new("value", 0)),
            DataType::Int64,
            None,
        )) as Arc<dyn PhysicalExpr>;
        let program = lower_projection(&[unchanged], &schema).unwrap();
        assert_eq!(
            program.nodes(),
            &[Node {
                ty: Type::I64,
                op: Op::Input(0)
            }]
        );

        for (literal, target, ty, bits) in [
            (
                ScalarValue::Int8(Some(-9)),
                DataType::Int64,
                Type::I64,
                Some(-9_i64 as u64),
            ),
            (ScalarValue::Int32(None), DataType::Int64, Type::I64, None),
            (
                ScalarValue::UInt32(Some(u32::MAX)),
                DataType::Int64,
                Type::I64,
                Some(u64::from(u32::MAX)),
            ),
            (
                ScalarValue::Float32(Some(-0.0)),
                DataType::Float64,
                Type::F64,
                Some((-0.0_f64).to_bits()),
            ),
        ] {
            let cast = Arc::new(CastExpr::new(Arc::new(Literal::new(literal)), target, None))
                as Arc<dyn PhysicalExpr>;
            let program = lower_projection(&[cast], &schema).unwrap();
            assert_eq!(
                program.nodes(),
                &[Node {
                    ty,
                    op: Op::Constant(bits)
                }]
            );
        }
    }
}
