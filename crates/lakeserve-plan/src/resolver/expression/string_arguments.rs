//! The casts that Spark adds to STRING arguments of arithmetic operators and of functions that take
//! numbers or dates.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/AnsiStringPromotionTypeCoercion.scala>

use arrow::datatypes::{DataType, Field};
use datafusion_common::{DFSchemaRef, ScalarValue};
use datafusion_expr::{ExprSchemable, expr, lit, when};
use lakeserve_function::scalar::spark_cast::SparkCastMode;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;

/// What a function makes of a STRING argument.
#[derive(Clone, Copy)]
enum Parameter {
    Date,
    Double,
    Int,
    BigInt,
    /// The DECIMAL that Spark makes of a string where it takes any DECIMAL.
    Decimal,
}

impl Parameter {
    fn data_type(self) -> DataType {
        match self {
            Self::Date => DataType::Date32,
            Self::Double => DataType::Float64,
            Self::Int => DataType::Int32,
            Self::BigInt => DataType::Int64,
            Self::Decimal => DataType::Decimal128(38, 18),
        }
    }
}

/// The type of the argument at `index` of `count` of the function `name`, if a STRING is cast to it.
fn function_argument(name: &str, index: usize, count: usize) -> Option<Parameter> {
    use Parameter::*;
    match (name, index) {
        (
            "day" | "dayname" | "dayofmonth" | "dayofweek" | "dayofyear" | "last_day" | "month"
            | "monthname" | "quarter" | "unix_date" | "weekday" | "weekofyear" | "year",
            0,
        ) => Some(Date),
        ("ceil" | "ceiling" | "floor", 0) if count == 2 => Some(Decimal),
        ("date_add" | "date_sub", 1) if count == 2 => Some(Int),
        (
            "abs" | "acos" | "acosh" | "asin" | "asinh" | "atan" | "atan2" | "atanh" | "cbrt"
            | "cos" | "cosh" | "cot" | "csc" | "degrees" | "exp" | "expm1" | "hypot" | "ln" | "log"
            | "log10" | "log1p" | "log2" | "nanvl" | "positive" | "pow" | "power" | "radians"
            | "rint" | "sec" | "sign" | "signum" | "sin" | "sinh" | "sqrt" | "tan" | "tanh",
            _,
        )
        | ("+" | "bround" | "ceil" | "ceiling" | "floor", 0)
        | ("width_bucket", 0..=2) => Some(Double),
        (
            "avg" | "corr" | "covar_pop" | "covar_samp" | "kurtosis" | "mean" | "regr_avgx"
            | "regr_avgy" | "regr_count" | "regr_intercept" | "regr_r2" | "regr_slope" | "regr_sxx"
            | "regr_sxy" | "regr_syy" | "skewness" | "std" | "stddev" | "stddev_pop"
            | "stddev_samp" | "try_avg" | "try_sum" | "var_pop" | "var_samp" | "variance",
            _,
        )
        | ("approx_percentile" | "median" | "percentile" | "percentile_approx", 0) => Some(Double),
        (
            "factorial" | "make_date" | "shiftleft" | "shiftright" | "shiftrightunsigned" | "space",
            _,
        )
        | ("add_months" | "left" | "lpad" | "repeat" | "right" | "rpad", 1)
        | ("slice" | "substr" | "substring", 1..) => Some(Int),
        ("char" | "chr", 0) | ("width_bucket", 3) => Some(BigInt),
        _ => None,
    }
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
        // An interval times or divided by a number.
        DataType::Duration(_) | DataType::Interval(_)
            if name == "*" || (name == "/" && right.is_string()) =>
        {
            Some(if left.is_string() {
                (DataType::Float64, right.clone())
            } else {
                (left.clone(), DataType::Float64)
            })
        }
        _ => None,
    }
}

impl PlanResolver<'_> {
    /// `arguments` of the built-in function or operator `name` with the casts that Spark adds
    /// where one of them is a STRING. An aggregate does not cast the rows that `filter` excludes.
    pub(super) fn cast_string_arguments(
        &self,
        name: &str,
        arguments: Vec<expr::Expr>,
        filter: Option<&expr::Expr>,
        schema: &DFSchemaRef,
    ) -> PlanResult<Vec<expr::Expr>> {
        // The type of a parameter marker is not known yet.
        let types = arguments
            .iter()
            .map(|argument| argument.get_type(schema).ok())
            .collect::<Vec<_>>();
        let has_string = types.iter().flatten().any(DataType::is_string);
        if !has_string && !types.iter().flatten().any(DataType::is_null) {
            return Ok(arguments);
        }
        let ansi = self.config.ansi_mode;
        let targets = match types.as_slice() {
            [Some(left), Some(right)]
                if has_string
                    && let Some((left, right)) = operand_types(name, left, right, ansi) =>
            {
                vec![Some(left), Some(right)]
            }
            // The binary operator, which has no such cast for these types.
            [_, _] if name == "+" => return Ok(arguments),
            types => {
                let target = |(index, from): (usize, &Option<DataType>)| {
                    let from = from.as_ref()?;
                    let parameter = function_argument(name, index, types.len())?;
                    // The functions that take numbers take a NULL without a type themselves.
                    let is_cast = from.is_string()
                        || (from.is_null() && matches!(parameter, Parameter::Date));
                    is_cast.then(|| parameter.data_type())
                };
                types.iter().enumerate().map(target).collect()
            }
        };
        arguments
            .into_iter()
            .zip(types)
            .zip(targets)
            .map(|((argument, from), to)| match (from, to) {
                (Some(from), Some(to)) if from != to => {
                    let argument = match filter {
                        Some(filter) if ansi && from.is_string() => {
                            let excluded = lit(ScalarValue::try_from(&from)?);
                            when(filter.clone(), argument).otherwise(excluded)?
                        }
                        _ => argument,
                    };
                    {
                        let to = Field::new("value", to, true);
                        self.cast_value(argument, &to, SparkCastMode::new(ansi), schema)
                    }
                }
                _ => Ok(argument),
            })
            .collect()
    }
}
