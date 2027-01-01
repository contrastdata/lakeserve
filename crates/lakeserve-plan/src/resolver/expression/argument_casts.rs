//! The casts that Spark adds to the operands of arithmetic operators and to the arguments of
//! functions, and the arguments that it refuses.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/AnsiTypeCoercion.scala>

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{ExprSchemable, expr, lit, when};
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_function::scalar::spark_cast::SparkCastMode;

use crate::error::{PlanError, PlanResult};
use crate::function::argument_types::{Argument, function_parameter};
use crate::resolver::PlanResolver;
use crate::resolver::expression::ordering::check_argument_types;

/// Whether the function `name` reads its BINARY arguments, such as sketches, only in Arrow's plain
/// layout. The columns of a table can be views.
fn reads_plain_binary(name: &str) -> bool {
    ["bitmap_", "hll_", "kll_", "st_", "theta_", "tuple_"]
        .iter()
        .any(|family| name.starts_with(family))
        || matches!(
            name,
            "concat" | "count_min_sketch" | "elt" | "overlay" | "||"
        )
}

/// Whether the function `name` looks for bytes of a string that are not UTF-8. The cast of a BINARY
/// value replaces them, where a STRING of Spark keeps them.
fn checks_utf8(name: &str) -> bool {
    name.ends_with("valid_utf8") || name.ends_with("validate_utf8")
}

/// The types that the operator `name` takes instead of `left` and `right`, one or both of them
/// strings. With ANSI mode a string next to an integer is a BIGINT, and otherwise a DOUBLE.
fn operand_types(
    name: &str,
    left: &DataType,
    right: &DataType,
    ansi: bool,
) -> Option<(DataType, DataType)> {
    let string_or_null = |t: &DataType| t.is_string() || t.is_null();
    // These functions cast a string next to another type themselves.
    if matches!(
        name,
        "try_add" | "try_divide" | "try_mod" | "try_multiply" | "try_subtract"
    ) {
        return (!ansi && string_or_null(left) && string_or_null(right))
            .then_some((DataType::Float64, DataType::Float64));
    }
    let integers_only = matches!(name, "div" | "&" | "|" | "^");
    if !integers_only && !matches!(name, "+" | "-" | "*" | "/" | "%" | "mod" | "pmod") {
        return None;
    }
    let other = if left.is_string() { right } else { left };
    let both = |to: DataType| Some((to.clone(), to));
    match other {
        other if other.is_integer() && ansi => both(DataType::Int64),
        // Spark has no integral division or bitwise operator for DOUBLE.
        _ if integers_only => None,
        other if other.is_numeric() => both(DataType::Float64),
        other if string_or_null(other) && !ansi => both(DataType::Float64),
        _ => None,
    }
}

fn is_binary(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    )
}

/// How Spark's errors call the argument at `index`.
fn ordinal(index: usize) -> String {
    match index {
        0 => "first".to_string(),
        1 => "second".to_string(),
        2 => "third".to_string(),
        index => format!("{}th", index + 1),
    }
}

impl PlanResolver<'_> {
    /// `arguments` of the built-in function or operator `name`, written as `names`, with the casts
    /// that Spark adds. Refuses those of a type that the function does not take, or without the
    /// order that it needs. An aggregate does not cast the rows that `filter` excludes.
    pub(super) fn cast_arguments(
        &self,
        name: &str,
        arguments: Vec<expr::Expr>,
        names: &[String],
        filter: Option<&expr::Expr>,
        schema: &DFSchemaRef,
    ) -> PlanResult<Vec<expr::Expr>> {
        // The type of a parameter marker is not known yet.
        let fields = arguments
            .iter()
            .map(|argument| Some(argument.to_field(schema).ok()?.1))
            .collect::<Vec<_>>();
        let types = fields
            .iter()
            .map(|field| Some(field.as_ref()?.data_type().clone()))
            .collect::<Vec<_>>();
        check_argument_types(name, &types)?;
        let ansi = self.config.ansi_mode;
        let targets = match types.as_slice() {
            [Some(left), Some(right)]
                if (left.is_string() || right.is_string())
                    && let Some((left, right)) = operand_types(name, left, right, ansi) =>
            {
                vec![Some(left), Some(right)]
            }
            _ => {
                let function = match (name, fields.len()) {
                    ("+", 1) => "positive",
                    ("-", 1) => "negative",
                    _ => name,
                };
                let target = |(index, from): (usize, &Option<FieldRef>)| {
                    let Some(from) = from else {
                        return Ok(None);
                    };
                    if let Some(parameter) = function_parameter(function, index, fields.len()) {
                        match parameter.argument(from, &self.config.session_timezone) {
                            Argument::Taken => {}
                            Argument::CastTo(_)
                                if is_binary(from.data_type()) && checks_utf8(name) => {}
                            Argument::CastTo(to) => return Ok(Some(to)),
                            // Spark refuses a BIGINT as the number of days. It is an INT here, and
                            // one that does not fit fails.
                            Argument::Refused
                                if matches!(function, "date_add" | "date_sub" | "dateadd")
                                    && from.data_type() == &DataType::Int64 => {}
                            Argument::Refused => {
                                let required = parameter.required_type();
                                return Err(wrong_type(name, names, index, &required, from));
                            }
                        }
                    }
                    let is_view = is_binary(from.data_type()) && reads_plain_binary(name);
                    Ok(is_view.then_some(DataType::Binary))
                };
                fields
                    .iter()
                    .enumerate()
                    .map(target)
                    .collect::<PlanResult<_>>()?
            }
        };
        arguments
            .into_iter()
            .zip(types)
            .zip(targets)
            .map(|((argument, from), to)| match (from, to) {
                (Some(from), Some(to)) if from.is_null() && is_null_literal(&argument) => {
                    Ok(lit(ScalarValue::try_from(&to)?))
                }
                (Some(from), Some(to)) if from != to => {
                    let can_fail = from.is_string() || to.is_integer();
                    let argument = match filter {
                        Some(filter) if ansi && can_fail => {
                            let excluded = lit(ScalarValue::try_from(&from)?);
                            when(filter.clone(), argument).otherwise(excluded)?
                        }
                        _ => argument,
                    };
                    let to = Field::new("value", to, true);
                    self.cast_value(argument, &to, SparkCastMode::new(ansi), schema)
                }
                _ => Ok(argument),
            })
            .collect()
    }
}

fn is_null_literal(expr: &expr::Expr) -> bool {
    matches!(expr, expr::Expr::Literal(ScalarValue::Null, _))
}

/// The error of an argument of the type `from`, at `index` of the function `name`, that should have
/// the `required` type. The arguments are written as `names`.
pub(super) fn wrong_type(
    name: &str,
    names: &[String],
    index: usize,
    required: &str,
    from: &Field,
) -> PlanError {
    let input = names.get(index).map_or("", String::as_str);
    PlanError::condition(
        "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
        &[
            ("sqlExpr", &format!("\"{name}({})\"", names.join(", "))),
            ("paramIndex", &ordinal(index)),
            ("requiredType", required),
            ("inputSql", &format!("\"{input}\"")),
            ("inputType", &format!("\"{}\"", spark_sql_type(from))),
        ],
    )
}
