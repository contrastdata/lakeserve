use datafusion::common::{DataFusionError, Result, plan_err};
use lakeserve_source::lakeprocedure::{LakeProcedureInvocation, LakeProcedureValue};

pub(super) fn required_i64(invocation: &LakeProcedureInvocation, name: &str) -> Result<i64> {
    optional_i64(invocation, name)?.ok_or_else(|| {
        DataFusionError::Plan(format!("Missing required procedure argument '{name}'"))
    })
}

pub(super) fn optional_i64(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<i64>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Int64(value)) => Ok(Some(*value)),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not an int64: {value:?}"),
    }
}

pub(super) fn optional_string_list(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<Vec<String>>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Utf8List(value)) => Ok(Some(value.clone())),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not an array of strings: {value:?}"),
    }
}

pub(super) fn required_timestamp_micros(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<i64> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::TimestampMicros(value)) => Ok(*value),
        value => plan_err!("Procedure argument '{name}' is not a timestamp: {value:?}"),
    }
}

pub(super) fn required_string(invocation: &LakeProcedureInvocation, name: &str) -> Result<String> {
    optional_string(invocation, name)?.ok_or_else(|| {
        DataFusionError::Plan(format!("Missing required procedure argument '{name}'"))
    })
}

pub(super) fn optional_string(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<String>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Utf8(value)) => Ok(Some(value.clone())),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a string: {value:?}"),
    }
}

pub(super) fn optional_string_map(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<std::collections::BTreeMap<String, String>>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::StringMap(value)) => Ok(Some(value.clone())),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a map of strings: {value:?}"),
    }
}

pub(super) fn optional_bool(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<bool>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Boolean(value)) => Ok(Some(*value)),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not a boolean: {value:?}"),
    }
}

pub(super) fn optional_i32(
    invocation: &LakeProcedureInvocation,
    name: &str,
) -> Result<Option<i32>> {
    match invocation.argument(name) {
        Some(LakeProcedureValue::Int32(value)) => Ok(Some(*value)),
        Some(LakeProcedureValue::Int64(value)) => i32::try_from(*value).map(Some).map_err(|_| {
            datafusion::common::plan_datafusion_err!(
                "Procedure argument '{name}' is out of range: {value}"
            )
        }),
        Some(LakeProcedureValue::Null) | None => Ok(None),
        value => plan_err!("Procedure argument '{name}' is not an integer: {value:?}"),
    }
}
