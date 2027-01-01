//! Types whose values Spark does not compare.
//!
//! A MAP, a VARIANT and a calendar interval have no order, and neither has an array or a struct that
//! contains one. Everything that compares values refuses them, `=` included. What only needs a hash
//! of the values is less strict, and refuses some of them.
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/ordering.scala>
//! <https://github.com/apache/spark/blob/v4.1.1/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/CheckAnalysis.scala>

use datafusion::arrow::datatypes::{DataType, Field, IntervalUnit};
use datafusion_common::{Column, DFSchema};
use datafusion_expr::{Expr, ExprSchemable};
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_common_datafusion::variant::is_marked_variant_storage_type;

use crate::error::{PlanError, PlanResult};
use crate::resolver::expression::string_arguments::is_binary;
use crate::resolver::state::PlanResolverState;

pub(crate) fn type_name(data_type: &DataType) -> String {
    spark_sql_type(&Field::new("value", data_type.clone(), true))
}

/// Whether `data_type` or a type in it, at any depth, is one that `is` accepts.
fn contains(data_type: &DataType, is: fn(&DataType) -> bool) -> bool {
    is(data_type)
        || match data_type {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::FixedSizeList(field, _)
            | DataType::Map(field, _) => contains(field.data_type(), is),
            DataType::Struct(fields) => fields.iter().any(|field| contains(field.data_type(), is)),
            DataType::Dictionary(_, value) => contains(value, is),
            _ => false,
        }
}

fn is_map(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Map(..))
}

fn is_unordered(data_type: &DataType) -> bool {
    is_map(data_type)
        || is_marked_variant_storage_type(data_type)
        || data_type == &DataType::Interval(IntervalUnit::MonthDayNano)
}

/// Whether Spark compares values of `data_type`.
pub(crate) fn has_order(data_type: &DataType) -> bool {
    !contains(data_type, is_unordered)
}

/// The arguments of a built-in function that must have an order.
fn ordered_arguments(name: &str, count: usize) -> Vec<usize> {
    match name {
        "=" | "==" | "<=>" | "!=" | "<>" | "<" | "<=" | ">" | ">=" | "equal_null" | "nullif"
        | "greatest" | "least" | "array_intersect" | "array_union" | "array_except"
        | "arrays_overlap" | "array_contains" | "array_position" | "array_remove" => {
            (0..count).collect()
        }
        "array_distinct" | "array_max" | "array_min" | "sort_array" | "max" | "min" => vec![0],
        // A function that compares the elements orders any of them.
        "array_sort" if count == 1 => vec![0],
        "max_by" | "min_by" => vec![1],
        // The value, and what it is compared with, before each result.
        "decode" if count > 2 => std::iter::once(0)
            .chain((1..count - 1).step_by(2))
            .collect(),
        _ => vec![],
    }
}

/// Refuses the arguments of the built-in function or operator `name` that have a type whose values
/// it cannot compare or hash. The type of an argument may not be known yet.
pub(super) fn check_argument_types(name: &str, types: &[Option<DataType>]) -> PlanResult<()> {
    let known = |index: usize| types.get(index).and_then(Option::as_ref);
    for data_type in ordered_arguments(name, types.len())
        .into_iter()
        .filter_map(known)
    {
        check_order(name, data_type)?;
    }
    let find = |step: usize, is: fn(&DataType) -> bool| {
        (0..types.len())
            .step_by(step)
            .find_map(|index| known(index).filter(|data_type| contains(data_type, is)))
    };
    match name {
        "hash" | "xxhash64" => {
            if let Some(data_type) = find(1, is_map) {
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.HASH_MAP_TYPE] Cannot resolve \"{name}\" due to data type mismatch: Input to the function `{name}` cannot contain elements of the \"MAP\" type, but one has the type \"{}\". In Spark, same maps may have different hashcode, thus hash expressions are prohibited on \"MAP\" elements.",
                    type_name(data_type)
                )));
            }
            if find(1, is_marked_variant_storage_type).is_some() {
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.HASH_VARIANT_TYPE] Cannot resolve \"{name}\" due to data type mismatch: Input to the function `{name}` cannot contain elements of the \"VARIANT\" type yet."
                )));
            }
        }
        "collect_set" => {
            if find(1, is_map).is_some() {
                return Err(PlanError::analysis(
                    "[DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE] Cannot resolve \"collect_set\" due to data type mismatch: The input of `collect_set` can't be \"MAP\" or \"COLLATED STRING\" type data.",
                ));
            }
        }
        "array_contains" | "array_position" => {
            if (0..2).filter_map(known).any(DataType::is_null) {
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.NULL_TYPE] Cannot resolve \"{name}\" due to data type mismatch: Null typed values cannot be used as arguments of `{name}`."
                )));
            }
        }
        // Unlike other functions of strings, these do not cast a BINARY.
        "collate" | "get_json_object" | "mask" | "str_to_map" => {
            if known(0).is_some_and(is_binary) {
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"{name}\" due to data type mismatch: The first parameter requires the \"STRING\" type, however it has the type \"BINARY\"."
                )));
            }
        }
        "map" | "map_from_arrays" => {
            if let Some(key) = find(2, |t| is_map(t) || is_marked_variant_storage_type(t)) {
                return Err(PlanError::analysis(format!(
                    "[DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE] Cannot resolve \"{name}\" due to data type mismatch: The key of map cannot be/contain \"{}\".",
                    type_name(key)
                )));
            }
        }
        _ => {}
    }
    Ok(())
}

/// Refuses values of `data_type` where `name` compares them, if they have no order.
pub(crate) fn check_order(name: &str, data_type: &DataType) -> PlanResult<()> {
    if has_order(data_type) {
        return Ok(());
    }
    Err(PlanError::analysis(format!(
        "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"{name}\" due to data type mismatch: The `{name}` does not support ordering on type \"{}\".",
        type_name(data_type)
    )))
}

/// Refuses `key` as the key that partitions a window, if it has no order.
pub(super) fn check_window_partition(key: &Expr, schema: &DFSchema) -> PlanResult<()> {
    let data_type = key.get_type(schema)?;
    if has_order(&data_type) {
        return Ok(());
    }
    Err(PlanError::analysis(format!(
        "[EXPRESSION_TYPE_IS_NOT_ORDERABLE] Column expression \"{key}\" cannot be sorted because its type \"{}\" is not orderable.",
        type_name(&data_type)
    )))
}

/// Refuses a VARIANT as a key that groups rows. Other values without an order have a hash.
pub(crate) fn check_grouping_key(key: &Expr, schema: &DFSchema) -> PlanResult<()> {
    let data_type = key.get_type(schema)?;
    if !contains(&data_type, is_marked_variant_storage_type) {
        return Ok(());
    }
    Err(PlanError::analysis(format!(
        "[GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE] The expression \"{key}\" cannot be used as a grouping expression because its data type \"{}\" is not an orderable data type.",
        type_name(&data_type)
    )))
}

/// Refuses a VARIANT as a key that distributes rows.
pub(crate) fn check_distribution_key(key: &Expr, schema: &DFSchema) -> PlanResult<()> {
    let data_type = key.get_type(schema)?;
    if !contains(&data_type, is_marked_variant_storage_type) {
        return Ok(());
    }
    Err(PlanError::analysis(format!(
        "[UNSUPPORTED_FEATURE.PARTITION_BY_VARIANT] The feature is not supported: Cannot use VARIANT producing expressions to partition a DataFrame, but the type of expression \"{key}\" is \"{}\".",
        type_name(&data_type)
    )))
}

/// Refuses the columns by which `DISTINCT` and the set operations tell rows apart if they have a MAP
/// or a VARIANT.
pub(crate) fn check_distinct_columns(
    columns: &[Column],
    schema: &DFSchema,
    state: &PlanResolverState,
) -> PlanResult<()> {
    for column in columns {
        let data_type = schema.qualified_field_from_column(column)?.1.data_type();
        let kind = if contains(data_type, is_map) {
            "MAP"
        } else if contains(data_type, is_marked_variant_storage_type) {
            "VARIANT"
        } else {
            continue;
        };
        let name = state.get_field_info(&column.name)?.name();
        return Err(PlanError::analysis(format!(
            "[UNSUPPORTED_FEATURE.SET_OPERATION_ON_{kind}_TYPE] The feature is not supported: Cannot have {kind} type columns in DataFrame which calls set operations (INTERSECT, EXCEPT, etc.), but the type of column `{name}` is \"{}\".",
            type_name(data_type)
        )));
    }
    Ok(())
}
