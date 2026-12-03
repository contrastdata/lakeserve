use lakeserve_common::spec;
use lakeserve_sql_parser::ast::expression::BooleanLiteral;
use lakeserve_sql_parser::ast::identifier::Ident;
use lakeserve_sql_parser::ast::literal::{NumberLiteral, NumberSuffix, StringLiteral};
use lakeserve_sql_parser::string::StringValue;

use crate::error::{SqlError, SqlResult};
use crate::literal::binary::BinaryValue;
use crate::literal::numeric::{
    parse_decimal_128_string, parse_decimal_256_string, parse_f32_string, parse_f64_string,
    parse_i8_string, parse_i16_string, parse_i32_string, parse_i64_string,
};

pub(crate) fn from_ast_number_literal(value: NumberLiteral) -> SqlResult<spec::Expr> {
    let NumberLiteral {
        span: _,
        value,
        suffix,
    } = value;
    let literal = match suffix {
        Some(NumberSuffix::Y) => parse_i8_string(&value)?,
        Some(NumberSuffix::S) => parse_i16_string(&value)?,
        Some(NumberSuffix::L) => parse_i64_string(&value)?,
        Some(NumberSuffix::F) => parse_f32_string(&value)?,
        Some(NumberSuffix::D) => parse_f64_string(&value)?,
        // Spark's decimals hold 38 digits.
        Some(NumberSuffix::Bd) => match parse_decimal_128_string(&value) {
            Ok(literal) => literal,
            Err(error) => match parse_decimal_256_string(&value) {
                Ok(spec::Literal::Decimal256 { precision, .. }) => {
                    return Err(SqlError::invalid(format!(
                        "[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision {precision} exceeds max precision 38."
                    )));
                }
                _ => return Err(error),
            },
        },
        None => {
            if value.contains('e') || value.contains('E') {
                parse_f64_string(&value)
                    .or_else(|_| parse_decimal_128_string(&value))
                    .or_else(|_| parse_decimal_256_string(&value))?
            } else {
                parse_i32_string(&value)
                    .or_else(|_| parse_i64_string(&value))
                    .or_else(|_| parse_decimal_128_string(&value))
                    .or_else(|_| parse_decimal_256_string(&value))?
            }
        }
    };
    Ok(spec::Expr::Literal(literal))
}

/// Adjacent string literals are concatenated into one string literal.
pub(crate) fn from_ast_string_literal(
    head: StringLiteral,
    tail: Vec<StringLiteral>,
) -> SqlResult<spec::Expr> {
    let mut text = from_ast_string(head)?;
    for value in tail {
        text.push_str(&from_ast_string(value)?);
    }
    Ok(spec::Expr::Literal(spec::Literal::Utf8 {
        value: Some(text),
    }))
}

/// A name followed by a string that is not one of the keyword literals (`DATE '...'` and the
/// like). As in Spark, an unquoted `X` makes a binary literal from hex digits and any other name,
/// `` `x` `` included, is rejected.
pub(crate) fn from_ast_typed_literal(
    type_name: Ident,
    value: StringLiteral,
) -> SqlResult<spec::Expr> {
    if !type_name.raw.eq_ignore_ascii_case("x") {
        return Err(SqlError::invalid(format!(
            "[UNSUPPORTED_TYPED_LITERAL] Literals of the type \"{}\" are not supported. \
             Supported types are \"DATE\", \"TIMESTAMP_NTZ\", \"TIMESTAMP_LTZ\", \"TIMESTAMP\", \
             \"INTERVAL\", \"X\", \"TIME\".",
            type_name.value.to_uppercase()
        )));
    }
    let value = from_ast_string(value)?;
    let Ok(BinaryValue(binary)) = value.parse::<BinaryValue>() else {
        return Err(SqlError::invalid(format!(
            "[INVALID_TYPED_LITERAL] The value of the typed literal \"X\" is invalid: '{value}'."
        )));
    };
    Ok(spec::Expr::Literal(spec::Literal::Binary {
        value: Some(binary),
    }))
}

pub(crate) fn from_ast_boolean_literal(value: BooleanLiteral) -> SqlResult<spec::Expr> {
    let value = match value {
        BooleanLiteral::True(_) => true,
        BooleanLiteral::False(_) => false,
    };
    Ok(spec::Expr::Literal(spec::Literal::Boolean {
        value: Some(value),
    }))
}

pub(crate) fn from_ast_string(s: StringLiteral) -> SqlResult<String> {
    let StringLiteral {
        span: _,
        tokens: _,
        value,
    } = s;
    match value {
        StringValue::Valid { value, prefix: _ } => Ok(value),
        StringValue::Invalid { reason } => Err(SqlError::invalid(reason)),
    }
}
