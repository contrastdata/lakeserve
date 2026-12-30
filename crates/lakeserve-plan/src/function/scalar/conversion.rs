use lakeserve_common::spec::{DataType, TimeUnit, TimestampType, Utf8Type};
use lakeserve_common_datafusion::utils::items::ItemTaker;

use crate::error::PlanError;
use crate::function::common::{ScalarFunction, ScalarFunctionInput};

/// The functions that are another way to write a `CAST`: `int(x)` is `CAST(x AS INT)`.
const CAST_FUNCTIONS: [&str; 13] = [
    "bigint",
    "binary",
    "boolean",
    "date",
    "decimal",
    "double",
    "float",
    "int",
    "smallint",
    "string",
    "time",
    "timestamp",
    "tinyint",
];

/// The type that the function `name` casts to, if it is one of [`CAST_FUNCTIONS`].
/// <https://github.com/apache/spark/blob/v4.1.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/FunctionRegistry.scala>
pub(crate) fn cast_function_type(name: &str) -> Option<DataType> {
    Some(match name {
        "bigint" => DataType::Int64,
        "binary" => DataType::ConfiguredBinary,
        "boolean" => DataType::Boolean,
        "date" => DataType::Date32,
        "decimal" => DataType::Decimal128 {
            precision: 10,
            scale: 0,
        },
        "double" => DataType::Float64,
        "float" => DataType::Float32,
        "int" => DataType::Int32,
        "smallint" => DataType::Int16,
        "string" => DataType::ConfiguredUtf8 {
            utf8_type: Utf8Type::Configured,
        },
        "time" => DataType::Time64 {
            time_unit: TimeUnit::Microsecond,
        },
        // Unlike the type in a CAST, this one does not follow `spark.sql.timestampType`.
        "timestamp" => DataType::Timestamp {
            time_unit: TimeUnit::Microsecond,
            timestamp_type: TimestampType::WithLocalTimeZone,
        },
        "tinyint" => DataType::Int8,
        _ => return None,
    })
}

pub(super) fn list_built_in_conversion_functions() -> Vec<(&'static str, ScalarFunction)> {
    use crate::function::common::ScalarFunctionBuilder as F;

    // The resolver plans these as casts, so that the entries only list the names.
    let resolved_as_cast = |input: ScalarFunctionInput| {
        input.arguments.one()?;
        Err(PlanError::internal("cast function outside the resolver"))
    };
    CAST_FUNCTIONS
        .into_iter()
        .map(|name| (name, F::custom(resolved_as_cast)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_cast_function_has_a_type() {
        for name in CAST_FUNCTIONS {
            assert!(cast_function_type(name).is_some(), "{name}");
        }
    }
}
