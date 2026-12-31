use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::{ExprSchemable, Operator, ScalarUDF, expr, lit, not};
use lakeserve_common_datafusion::utils::items::ItemTaker;
use lakeserve_function::scalar::math::spark_isnan::SparkIsNan;
use lakeserve_function::scalar::predicate::rewrite_like_pattern::RewriteLikePatternFunc;
use lakeserve_function::scalar::string::spark_regex::{SparkRegex, SparkRegexKind};

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

fn extract_escape_char(escape_expr: expr::Expr) -> PlanResult<Option<char>> {
    match escape_expr {
        expr::Expr::Literal(ScalarValue::Utf8(Some(ref s)), _)
        | expr::Expr::Literal(ScalarValue::Utf8View(Some(ref s)), _)
        | expr::Expr::Literal(ScalarValue::LargeUtf8(Some(ref s)), _) => {
            let mut chars = s.chars();
            match (chars.next(), chars.next()) {
                (Some(c), None) => Ok(Some(c)),
                _ => Err(PlanError::invalid(
                    "escape character must be a single character",
                )),
            }
        }
        _ => Err(PlanError::invalid(
            "escape character must be a string literal",
        )),
    }
}

/// Spark's check of a constant LIKE pattern: the escape character escapes only `_`, `%` and
/// itself, and does not end the pattern. ILIKE checks the pattern in lower case.
fn check_like_pattern(
    pattern: &expr::Expr,
    escape: char,
    case_insensitive: bool,
) -> PlanResult<()> {
    let expr::Expr::Literal(
        ScalarValue::Utf8(Some(pattern))
        | ScalarValue::LargeUtf8(Some(pattern))
        | ScalarValue::Utf8View(Some(pattern)),
        _,
    ) = pattern
    else {
        return Ok(());
    };
    let pattern = if case_insensitive {
        pattern.to_lowercase()
    } else {
        pattern.clone()
    };
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if c != escape {
            continue;
        }
        match chars.next() {
            Some(next) if next == '_' || next == '%' || next == escape => {}
            Some(next) => {
                return Err(PlanError::invalid(format!(
                    "[INVALID_FORMAT.ESC_IN_THE_MIDDLE] The format is invalid: '{pattern}'. The escape character is not allowed to precede '{next}'."
                )));
            }
            None => {
                return Err(PlanError::invalid(format!(
                    "[INVALID_FORMAT.ESC_AT_THE_END] The format is invalid: '{pattern}'."
                )));
            }
        }
    }
    Ok(())
}

fn build_like_expr(input: ScalarFunctionInput, case_insensitive: bool) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let n = arguments.len();
    match n {
        2 => {
            let (value, pattern) = arguments.two()?;
            check_like_pattern(&pattern, '\\', case_insensitive)?;
            Ok(expr::Expr::Like(expr::Like {
                negated: false,
                expr: Box::new(value),
                pattern: Box::new(pattern),
                case_insensitive,
                escape_char: None,
            }))
        }
        3 => {
            let (value, pattern, escape) = arguments.three()?;
            let escape_char = extract_escape_char(escape)?;
            check_like_pattern(&pattern, escape_char.unwrap_or('\\'), case_insensitive)?;
            // Arrow's LIKE kernel only supports `\` as the escape character.
            // For any other escape, wrap the pattern in a UDF that rewrites
            // it so Arrow sees `\` as the effective escape; then build an
            // `Expr::Like` with `escape_char: Some('\\')` to be explicit
            // about the escape that the rewritten pattern uses.
            let (pattern, escape_char) = match escape_char {
                Some(c) if c != '\\' => {
                    let rewritten = expr::Expr::ScalarFunction(expr::ScalarFunction {
                        func: Arc::new(ScalarUDF::from(RewriteLikePatternFunc::new())),
                        args: vec![pattern, lit(c.to_string())],
                    });
                    (rewritten, Some('\\'))
                }
                _ => (pattern, escape_char),
            };
            Ok(expr::Expr::Like(expr::Like {
                negated: false,
                expr: Box::new(value),
                pattern: Box::new(pattern),
                case_insensitive,
                escape_char,
            }))
        }
        _ => Err(PlanError::invalid(format!(
            "like/ilike expects 2 or 3 arguments, got {n}"
        ))),
    }
}

fn is_in_list(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let ScalarFunctionInput { arguments, .. } = input;
    let (value, list) = arguments.at_least_one()?;
    Ok(expr::Expr::InList(expr::InList {
        expr: Box::new(value),
        list,
        negated: false,
    }))
}

fn spark_isnan(input: ScalarFunctionInput) -> PlanResult<expr::Expr> {
    let arg = input.arguments.one()?;
    let arg = match arg.get_type(input.function_context.schema)? {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            super::math::string_to_double(arg, input.function_context.plan_config.ansi_mode)?
        }
        _ => arg,
    };
    Ok(ScalarUDF::from(SparkIsNan::default()).call(vec![arg]))
}

pub(super) fn list_built_in_predicate_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    vec![
        ("!", F::unary(not)),
        ("!=", F::binary_op(Operator::NotEq)),
        ("<", F::binary_op(Operator::Lt)),
        ("<=", F::binary_op(Operator::LtEq)),
        ("<=>", F::binary_op(Operator::IsNotDistinctFrom)),
        ("=", F::binary_op(Operator::Eq)),
        ("==", F::binary_op(Operator::Eq)),
        (">", F::binary_op(Operator::Gt)),
        (">=", F::binary_op(Operator::GtEq)),
        ("and", F::binary_op(Operator::And)),
        ("ilike", F::custom(|input| build_like_expr(input, true))),
        ("in", F::custom(is_in_list)), // Spark passes isin as in
        ("isnan", F::custom(spark_isnan)),
        (
            "isnotnull",
            F::unary(|x| expr::Expr::IsNotNull(Box::new(x))),
        ),
        ("isnull", F::unary(|x| expr::Expr::IsNull(Box::new(x)))),
        ("like", F::custom(|input| build_like_expr(input, false))),
        ("not", F::unary(not)),
        ("or", F::binary_op(Operator::Or)),
        ("regexp", F::udf(SparkRegex::new(SparkRegexKind::Like))),
        ("regexp_like", F::udf(SparkRegex::new(SparkRegexKind::Like))),
        ("rlike", F::udf(SparkRegex::new(SparkRegexKind::Like))),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{execute_sql, execute_sql_error};

    #[tokio::test]
    async fn isnan_coerces_strings_with_the_session_ansi_mode() -> PlanResult<()> {
        for ansi in [false, true] {
            let sql =
                "SELECT isnan('NaN'), isnan('-Infinity'), isnan(CAST(NULL AS STRING)), isnan(NULL)";
            let expected = [true, false, false, false].map(|b| ScalarValue::Boolean(Some(b)));
            assert_eq!(execute_sql(sql, ansi).await?, vec![expected.to_vec()]);
        }
        let invalid = "SELECT isnan('not a number')";
        assert_eq!(
            execute_sql(invalid, false).await?,
            vec![vec![ScalarValue::Boolean(Some(false))]]
        );
        execute_sql_error(invalid, true).await?;
        Ok(())
    }
}
