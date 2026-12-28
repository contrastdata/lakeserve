//! Expressions that cannot fail, which a rewrite may evaluate on rows that the query as written
//! does not evaluate them on.

use datafusion::arrow::datatypes::DataType;
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{Expr, ExprSchemable, Operator};

use crate::scalar::math::spark_decimal_divide::{SparkDecimalDivide, spark_decimal_divide_type};

/// Whether evaluating `expr` cannot fail on any row: columns, literals, casts that widen a number,
/// sums, differences and products of decimals whose exact results fit 38 digits, or of floats,
/// decimal quotients that cannot overflow, and comparisons and conditions of these.
pub fn cannot_fail(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::Column(_) | Expr::Literal(..) => true,
        // A literal's cast too: the rows the expression would not see otherwise may be all rows.
        Expr::Cast(cast) => {
            cannot_fail(&cast.expr, schema)
                && cast
                    .expr
                    .get_type(schema)
                    .is_ok_and(|from| widens(&from, cast.field.data_type()))
        }
        Expr::Not(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsNotUnknown(expr) => cannot_fail(expr, schema),
        Expr::Between(between) => [&between.expr, &between.low, &between.high]
            .into_iter()
            .all(|expr| cannot_fail(expr, schema)),
        Expr::InList(list) => {
            cannot_fail(&list.expr, schema)
                && list.list.iter().all(|expr| cannot_fail(expr, schema))
        }
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
                    | Operator::And
                    | Operator::Or
            ) =>
        {
            cannot_fail(&binary.left, schema) && cannot_fail(&binary.right, schema)
        }
        Expr::BinaryExpr(binary) => {
            if !matches!(
                binary.op,
                Operator::Plus | Operator::Minus | Operator::Multiply
            ) {
                return false;
            }
            if !cannot_fail(&binary.left, schema) || !cannot_fail(&binary.right, schema) {
                return false;
            }
            let (Ok(left), Ok(right)) =
                (binary.left.get_type(schema), binary.right.get_type(schema))
            else {
                return false;
            };
            match (left, right) {
                (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) => {
                    let (p1, s1, p2, s2) = (p1 as i32, s1 as i32, p2 as i32, s2 as i32);
                    let digits = match binary.op {
                        Operator::Multiply => p1 + p2 + 1,
                        _ => s1.max(s2) + (p1 - s1).max(p2 - s2) + 1,
                    };
                    digits <= 38
                }
                (l, r) => l.is_floating() && r.is_floating(),
            }
        }
        Expr::ScalarFunction(function) => {
            let Some(divide) = function.func.inner().downcast_ref::<SparkDecimalDivide>() else {
                return false;
            };
            let [dividend, divisor] = function.args.as_slice() else {
                return false;
            };
            cannot_fail(dividend, schema)
                && cannot_fail(divisor, schema)
                && (!divide.fail_on_overflow() || quotient_fits(divide, divisor))
        }
        _ => false,
    }
}

/// Whether every quotient of `divide` by the constant `divisor` fits its result type: a divisor
/// of at least 1 in magnitude gives a quotient no larger than the dividend, which a result type
/// with as many integer digits and no smaller scale holds after rounding.
fn quotient_fits(divide: &SparkDecimalDivide, divisor: &Expr) -> bool {
    let Expr::Literal(ScalarValue::Decimal128(Some(value), _, scale), _) = divisor else {
        return false;
    };
    let at_least_one = 10u128
        .checked_pow(u32::from((*scale).max(0).unsigned_abs()))
        .is_some_and(|one| value.unsigned_abs() >= one);
    let ((p1, s1), (p2, s2)) = divide.operands();
    let (p, s) = spark_decimal_divide_type(p1, s1, p2, s2);
    at_least_one && s >= s1 && i32::from(p) - i32::from(s) >= i32::from(p1) - i32::from(s1)
}

/// Whether every value of `from` is a value of `to`.
fn widens(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Decimal128(p, s), DataType::Decimal128(p2, s2)) => {
            s2 >= s && (*p2 as i32 - *s2 as i32) >= (*p as i32 - *s as i32)
        }
        (DataType::Int32, DataType::Decimal128(p, s)) => (*p as i32 - *s as i32) >= 10,
        (DataType::Int64, DataType::Decimal128(p, s)) => (*p as i32 - *s as i32) >= 19,
        (DataType::Int32, DataType::Int64) => true,
        (from, to) => from == to || (from.is_numeric() && to.is_floating()),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion_expr::{cast, col, lit};

    use super::*;

    fn schema() -> DFSchema {
        DFSchema::try_from(Schema::new(vec![
            Field::new("price", DataType::Decimal128(15, 2), false),
            Field::new("discount", DataType::Decimal128(15, 2), false),
            Field::new("quantity", DataType::Int64, false),
            Field::new("ratio", DataType::Float64, false),
        ]))
        .unwrap()
    }

    #[test]
    fn only_expressions_that_cannot_fail_are_pushed_below_joins() {
        let schema = schema();
        // A discounted revenue as optimized: decimal(15, 2) * decimal(16, 2) fits 32 digits.
        let one = lit(ScalarValue::Decimal128(Some(1), 1, 0));
        let revenue = cast(col("price"), DataType::Decimal128(15, 2))
            * cast(
                one - cast(col("discount"), DataType::Decimal128(15, 2)),
                DataType::Decimal128(16, 2),
            );
        assert!(cannot_fail(&revenue, &schema));
        // A literal's cast may fail, on rows the dimensions would have dropped.
        let parsed = cast(lit("abc"), DataType::Decimal128(10, 2));
        assert!(!cannot_fail(&(col("price") * parsed), &schema));
        assert!(cannot_fail(&(col("ratio") * col("ratio")), &schema));
        // Integers overflow, quotients divide by zero, narrowing casts overflow.
        assert!(!cannot_fail(&(col("quantity") * col("quantity")), &schema));
        assert!(!cannot_fail(&(col("price") / col("discount")), &schema));
        assert!(!cannot_fail(
            &cast(col("price"), DataType::Decimal128(5, 2)),
            &schema
        ));
        // A condition fails where its operands do.
        let small = col("price").lt(lit(ScalarValue::Decimal128(Some(1), 15, 2)));
        assert!(cannot_fail(
            &small.clone().or(col("quantity").is_null()),
            &schema
        ));
        let overflows = (col("quantity") * col("quantity")).gt(lit(5i64));
        assert!(!cannot_fail(&small.or(overflows), &schema));
        assert!(cannot_fail(
            &cast(col("quantity"), DataType::Decimal128(21, 2)),
            &schema
        ));
        assert!(!cannot_fail(
            &cast(col("quantity"), DataType::Decimal128(20, 2)),
            &schema
        ));
    }

    #[test]
    fn decimal_quotients_by_constants_of_at_least_one_cannot_fail() {
        let schema = schema();
        let quotient_cannot_fail = |dividend: (u8, i8), divisor: Expr, ansi: bool| {
            let dividend_type = DataType::Decimal128(dividend.0, dividend.1);
            let quotient = SparkDecimalDivide::new(dividend, (1, 0), ansi)
                .into_udf()
                .call(vec![cast(col("price"), dividend_type), divisor]);
            cannot_fail(&quotient, &schema)
        };
        let constant = |value, scale| lit(ScalarValue::Decimal128(Some(value), 1, scale));
        // decimal(15, 2) / 2 is decimal(19, 6): the quotient keeps the integer digits.
        assert!(quotient_cannot_fail((15, 2), constant(2, 0), true));
        assert!(quotient_cannot_fail((15, 2), constant(-2, 0), true));
        // Dividing by 0.5 doubles the dividend; by a column, the divisor may be anything.
        assert!(!quotient_cannot_fail((15, 2), constant(5, 1), true));
        assert!(!quotient_cannot_fail((15, 2), col("discount"), true));
        // decimal(38, 0) / 2 is decimal(38, 6), with fewer integer digits.
        assert!(!quotient_cannot_fail((38, 0), constant(2, 0), true));
        // Without ANSI mode an overflow is NULL.
        assert!(quotient_cannot_fail((15, 2), constant(5, 1), false));
    }

    #[test]
    fn decimal_products_must_fit_38_digits() {
        let schema = DFSchema::try_from(Schema::new(vec![
            Field::new("a", DataType::Decimal128(20, 2), false),
            Field::new("b", DataType::Decimal128(18, 2), false),
        ]))
        .unwrap();
        assert!(!cannot_fail(&(col("a") * col("b")), &schema));
        assert!(cannot_fail(&(col("a") + col("b")), &schema));
    }
}
