//! Expressions that cannot fail, which a rewrite may evaluate on rows that the query as written
//! does not evaluate them on.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{Expr, ExprSchemable, Operator};
use datafusion_functions::string::btrim::BTrimFunc;
use datafusion_functions::string::lower::LowerFunc;
use datafusion_functions::string::ltrim::LtrimFunc;
use datafusion_functions::string::replace::ReplaceFunc;
use datafusion_functions::string::rtrim::RtrimFunc;
use datafusion_functions::string::upper::UpperFunc;
use datafusion_functions::unicode::left::LeftFunc;
use datafusion_functions::unicode::right::RightFunc;
use datafusion_functions::unicode::substr::SubstrFunc;

use crate::scalar::math::spark_decimal_divide::{SparkDecimalDivide, spark_decimal_divide_type};
use crate::scalar::string::java_regex;
use crate::scalar::string::spark_regex::{SparkRegex, SparkRegexKind};
use crate::scalar::string::spark_regexp_extract_all::SparkRegexpExtract;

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

/// Whether `expr` computes something of the strings of a row of `schema` that takes time for each
/// character, such as a part of one or a match in it, and cannot fail on any row: only functions
/// known not to, with constants for all their arguments but the string.
pub fn is_infallible_string_function(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    if let Some(input) = string_cast_input(expr, schema) {
        return is_infallible_string_function(input, schema);
    }
    let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>() else {
        return false;
    };
    let Some((string, rest)) = function.args().split_first() else {
        return false;
    };
    let Some(constants) = rest
        .iter()
        .map(|arg| arg.downcast_ref::<Literal>().map(Literal::value))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    function_cannot_fail(function, &constants) && is_infallible_string(string, schema)
}

/// Whether `expr` is a string column of `schema`, or an infallible function of one.
fn is_infallible_string(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    if let Some(input) = string_cast_input(expr, schema) {
        return is_infallible_string(input, schema);
    }
    if expr.is::<Column>() {
        return expr.data_type(schema).is_ok_and(|from| is_string(&from));
    }
    is_infallible_string_function(expr, schema)
}

/// The string that `expr` casts to another layout of strings, if it does. `LargeUtf8` is none of
/// them: casts of it may exceed the offsets of `Utf8`.
fn string_cast_input<'a>(
    expr: &'a Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> Option<&'a Arc<dyn PhysicalExpr>> {
    let cast = expr.downcast_ref::<CastExpr>()?;
    let from = cast.expr().data_type(schema).ok()?;
    (is_string(&from) && is_string(cast.cast_type())).then(|| cast.expr())
}

fn is_string(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::Utf8View)
}

/// Whether `function` cannot fail for any string with `constants` for its other arguments.
fn function_cannot_fail(function: &ScalarFunctionExpr, constants: &[&ScalarValue]) -> bool {
    let udf = function.fun().inner();
    // A constant NULL makes the result NULL, which the optimizer folds before.
    let int = |value: &ScalarValue| match value {
        ScalarValue::Int64(value) => *value,
        ScalarValue::Int32(value) => value.map(i64::from),
        _ => None,
    };
    let text = |value: &ScalarValue| value.try_as_str().flatten().map(str::to_owned);
    if udf.is::<SubstrFunc>() {
        // A negative length fails, and so does a start that has no position before it.
        return match constants {
            [start] => int(start).is_some_and(|start| start > i64::MIN),
            [start, length] => {
                int(start).is_some_and(|start| start > i64::MIN)
                    && int(length).is_some_and(|length| length >= 0)
            }
            _ => false,
        };
    }
    if udf.is::<LeftFunc>() || udf.is::<RightFunc>() {
        return matches!(constants, [length] if int(length).is_some());
    }
    if udf.is::<LowerFunc>() || udf.is::<UpperFunc>() {
        return constants.is_empty();
    }
    if udf.is::<BTrimFunc>() || udf.is::<LtrimFunc>() || udf.is::<RtrimFunc>() {
        return matches!(constants, [] | [_])
            && constants.iter().all(|value| text(value).is_some());
    }
    if udf.is::<ReplaceFunc>() {
        return matches!(constants, [_, _]) && constants.iter().all(|value| text(value).is_some());
    }
    if let Some(regex) = udf.downcast_ref::<SparkRegex>() {
        let Some(pattern) = constants.first().and_then(|value| text(value)) else {
            return false;
        };
        return java_regex::never_backtracks(&pattern)
            && match (regex.kind(), &constants[1..]) {
                (SparkRegexKind::Replace, [replacement]) => {
                    // A group that the pattern does not have fails at the first match.
                    text(replacement).is_some_and(|text| !text.contains(['$', '\\']))
                }
                (SparkRegexKind::Replace, _) => false,
                (_, rest) => rest.is_empty(),
            };
    }
    if udf.is::<SparkRegexpExtract>() {
        let Some(pattern) = constants.first().and_then(|value| text(value)) else {
            return false;
        };
        let group = match &constants[1..] {
            [] => Some(1),
            [group] => int(group),
            _ => None,
        };
        // The group must be one of the pattern's, or the first match fails.
        return java_regex::never_backtracks(&pattern)
            && java_regex::compile(&pattern).is_ok_and(|regex| {
                group
                    .and_then(|group| usize::try_from(group).ok())
                    .is_some_and(|group| group < regex.captures_len())
            });
    }
    false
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

    #[test]
    fn string_functions_cannot_fail_with_valid_constants() {
        use datafusion_common::config::ConfigOptions;

        let schema = Schema::new(vec![
            Field::new("name", DataType::Utf8View, true),
            Field::new("length", DataType::Int64, true),
        ]);
        let column = |name: &str| -> Arc<dyn PhysicalExpr> {
            Arc::new(Column::new(name, schema.index_of(name).unwrap()))
        };
        let int = |value: i64| -> Arc<dyn PhysicalExpr> {
            Arc::new(Literal::new(ScalarValue::Int64(Some(value))))
        };
        let text = |value: &str| -> Arc<dyn PhysicalExpr> {
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(value.to_owned()))))
        };
        let call = |udf: datafusion_expr::ScalarUDF,
                    string: Arc<dyn PhysicalExpr>,
                    rest: Vec<Arc<dyn PhysicalExpr>>|
         -> Arc<dyn PhysicalExpr> {
            let args = std::iter::once(string).chain(rest).collect();
            let options = Arc::new(ConfigOptions::new());
            Arc::new(ScalarFunctionExpr::try_new(Arc::new(udf), args, &schema, options).unwrap())
        };
        let substr = |rest| call(SubstrFunc::new().into(), column("name"), rest);
        let regex = |kind, rest| call(SparkRegex::new(kind).into(), column("name"), rest);
        let extract = |rest| call(SparkRegexpExtract::new().into(), column("name"), rest);
        let replace = SparkRegexKind::Replace;
        let as_utf8 =
            |expr| -> Arc<dyn PhysicalExpr> { Arc::new(CastExpr::new(expr, DataType::Utf8, None)) };

        for infallible in [
            substr(vec![int(1), int(30)]),
            substr(vec![int(-3)]),
            as_utf8(substr(vec![int(1), int(0)])),
            call(
                UpperFunc::new().into(),
                as_utf8(substr(vec![int(2)])),
                vec![],
            ),
            call(BTrimFunc::new().into(), column("name"), vec![text("x")]),
            call(LeftFunc::new().into(), column("name"), vec![int(-2)]),
            regex(SparkRegexKind::Like, vec![text("^a.*b")]),
            regex(replace, vec![text("[^a-z]+"), text("-")]),
            extract(vec![text("([a-z]+)([0-9]+)"), int(2)]),
            extract(vec![text("([a-z]+)")]),
        ] {
            assert!(
                is_infallible_string_function(&infallible, &schema),
                "{infallible}"
            );
        }
        for other in [
            // Nothing is computed.
            column("name"),
            as_utf8(column("name")),
            text("constant"),
            // Lengths that are negative or may be.
            substr(vec![int(1), int(-1)]),
            substr(vec![int(1), column("length")]),
            substr(vec![int(i64::MIN)]),
            // Invalid patterns, groups the pattern does not have, and patterns that backtrack.
            regex(SparkRegexKind::Like, vec![text("(a")]),
            regex(SparkRegexKind::Like, vec![text("(a)\\1")]),
            regex(SparkRegexKind::Like, vec![text("(?=a)a")]),
            regex(SparkRegexKind::Like, vec![text("a++b")]),
            regex(replace, vec![text("a"), text("$1")]),
            regex(replace, vec![text("a"), text("\\")]),
            extract(vec![text("[a-z]+")]),
            extract(vec![text("([a-z]+)"), int(2)]),
            extract(vec![text("([a-z]+)"), int(-1)]),
            // An argument that can fail.
            call(
                UpperFunc::new().into(),
                substr(vec![int(1), int(-1)]),
                vec![],
            ),
        ] {
            assert!(!is_infallible_string_function(&other, &schema), "{other}");
        }
    }
}
