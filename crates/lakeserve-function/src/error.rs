use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, exec_datafusion_err, internal_datafusion_err};

pub fn invalid_arg_count_exec_err(
    function_name: &str,
    required_range: (i32, i32),
    provided: usize,
) -> DataFusionError {
    let (min_required, max_required) = required_range;
    let required = if min_required == max_required {
        format!(
            "{min_required} argument{}",
            if min_required == 1 { "" } else { "s" }
        )
    } else {
        format!("{min_required} to {max_required} arguments")
    };
    exec_datafusion_err!("Spark `{function_name}` function requires {required}, got {provided}")
}

pub fn unsupported_data_type_exec_err(
    function_name: &str,
    required: &str,
    provided: &DataType,
) -> DataFusionError {
    exec_datafusion_err!(
        "Unsupported Data Type: Spark `{function_name}` function expects {required}, got {provided}"
    )
}

pub fn unsupported_data_types_exec_err(
    function_name: &str,
    required: &str,
    provided: &[DataType],
) -> DataFusionError {
    exec_datafusion_err!(
        "Unsupported Data Type: Spark `{function_name}` function expects {required}, got {}",
        provided
            .iter()
            .map(|dt| format!("{dt}"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

pub fn generic_exec_err(function_name: &str, message: &str) -> DataFusionError {
    exec_datafusion_err!("Spark `{function_name}` function: {message}")
}

pub fn generic_internal_err(function_name: &str, message: &str) -> DataFusionError {
    internal_datafusion_err!("Spark `{function_name}` function: {message}")
}

/// Spark's `ARITHMETIC_OVERFLOW` error for an integral `data_type`, naming the `try_` function
/// that returns NULL instead if there is one.
pub fn arithmetic_overflow_err(
    data_type: &DataType,
    try_function: Option<&str>,
) -> DataFusionError {
    let name = match data_type {
        DataType::Int8 => "byte",
        DataType::Int16 => "short",
        DataType::Int64 => "long",
        _ => "integer",
    };
    let alternative = try_function
        .map(|function| format!(" Use '{function}' to tolerate overflow and return NULL instead."))
        .unwrap_or_default();
    DataFusionError::ArrowError(
        Box::new(ArrowError::ArithmeticOverflow(format!(
            "[ARITHMETIC_OVERFLOW] {name} overflow.{alternative} If necessary set \
             \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: 22003"
        ))),
        None,
    )
}
