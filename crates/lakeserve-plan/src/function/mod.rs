use std::collections::HashMap;
use std::sync::Arc;

use chrono::FixedOffset;
use datafusion::arrow::array::timezone::Tz;
use datafusion::catalog::TableFunction;
use datafusion_common::utils::expr::COUNT_STAR_EXPANSION;
use datafusion_expr::expr::Expr;
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common_datafusion::catalog::FunctionStatus;
use lazy_static::lazy_static;

use crate::error::{PlanError, PlanResult};
use crate::function::common::ScalarFunction;

mod aggregate;
pub(crate) mod argument_count;
pub(crate) mod argument_types;
pub(crate) mod common;
pub(crate) mod datetime_utils;
mod generator;
mod metadata;
mod pandas;
mod scalar;
pub(crate) mod signature;
mod table;
mod tuple_sketch;
mod window;

pub(crate) use aggregate::get_built_in_aggregate_function;
pub(crate) use scalar::{
    array_item, array_item_type, cast_function_type, get_lambda_parameters,
    is_higher_order_function,
};
pub(crate) use window::{
    filter_window_aggregate, get_built_in_window_function, is_window_only_function,
};

lazy_static! {
    pub static ref BUILT_IN_SCALAR_FUNCTIONS: HashMap<&'static str, ScalarFunction> =
        HashMap::from_iter(scalar::list_built_in_scalar_functions());
    pub static ref BUILT_IN_GENERATOR_FUNCTIONS: HashMap<&'static str, ScalarFunction> =
        HashMap::from_iter(generator::list_built_in_generator_functions());
    pub static ref BUILT_IN_TABLE_FUNCTIONS: HashMap<&'static str, Arc<TableFunction>> =
        HashMap::from_iter(table::list_built_in_table_functions());
}

/// Names that Spark lists as functions and that are SQL syntax here, not functions called by
/// name: `CAST(expr AS type)` is parsed as a cast.
const BUILT_IN_OPERATOR_FUNCTION_NAMES: &[&str] = &["<>", "between", "cast", "||"];

/// Spark's built-in functions that Lakeserve does not implement. They are not registered, so
/// that function listings leave them out, and a call of one fails as not supported rather than
/// as a call of an unknown function.
const UNSUPPORTED_SPARK_FUNCTION_NAMES: &[&str] = &[
    "cast",
    "current_path",
    "from_avro",
    "from_protobuf",
    "is_valid_variant",
    "java_method",
    "measure",
    "reflect",
    "schema_of_avro",
    "schema_of_xml",
    "st_setsrid",
    "st_srid",
    "to_avro",
    "to_protobuf",
    "try_reflect",
];

/// Where Spark looks for functions before the current schema.
const FUNCTION_SEARCH_PATH: [&str; 2] = ["`system`.`builtin`", "`system`.`session`"];

/// The error for a call of `name`, a function that is not built in, nor in `schema` if given.
pub(crate) fn unknown_function_error(name: &str, schema: Option<&str>) -> PlanError {
    let canonical_name = name.to_ascii_lowercase();
    if UNSUPPORTED_SPARK_FUNCTION_NAMES.contains(&canonical_name.as_str()) {
        PlanError::unsupported(format!("function `{canonical_name}`"))
    } else {
        let path = FUNCTION_SEARCH_PATH.into_iter().chain(schema);
        let path = path.collect::<Vec<_>>().join(", ");
        PlanError::condition(
            "UNRESOLVED_ROUTINE",
            &[
                ("routineName", &quoted_name(&[name])),
                ("searchPath", &format!("[{path}]")),
            ],
        )
    }
}

pub fn get_built_in_function(name: &str) -> PlanResult<ScalarFunction> {
    Ok(BUILT_IN_SCALAR_FUNCTIONS
        .get(name)
        .or_else(|| BUILT_IN_GENERATOR_FUNCTIONS.get(name))
        .ok_or_else(|| unknown_function_error(name, None))?
        .clone())
}

pub fn get_built_in_table_function(name: &str) -> PlanResult<Arc<TableFunction>> {
    Ok(BUILT_IN_TABLE_FUNCTIONS
        .get(name)
        .ok_or_else(|| PlanError::unsupported(format!("unknown table function: {name}")))?
        .clone())
}

pub fn is_built_in_generator_function(name: &str) -> bool {
    BUILT_IN_GENERATOR_FUNCTIONS.contains_key(name)
}

/// Whether SQL calls a built-in function by this lowercase name, or reads it as syntax.
pub fn is_built_in_function(name: &str) -> bool {
    list_built_in_function_names().contains(&name)
        || UNSUPPORTED_SPARK_FUNCTION_NAMES.contains(&name)
}

fn list_built_in_function_names() -> Vec<&'static str> {
    let mut names = BUILT_IN_SCALAR_FUNCTIONS
        .keys()
        .chain(BUILT_IN_GENERATOR_FUNCTIONS.keys())
        .chain(BUILT_IN_TABLE_FUNCTIONS.keys())
        .copied()
        .chain(aggregate::list_built_in_aggregate_function_names())
        .chain(window::list_built_in_window_function_names())
        .chain(BUILT_IN_OPERATOR_FUNCTION_NAMES.iter().copied())
        .collect::<Vec<_>>();
    names.sort_unstable();
    names.dedup();
    names
}

pub(crate) fn list_built_in_function_statuses() -> Vec<FunctionStatus> {
    list_built_in_function_names()
        .into_iter()
        .filter_map(metadata::built_in_public_function_status)
        .collect()
}

pub use generator::get_outer_built_in_generator_functions;

/// This function is temporary and should ONLY be used for COUNT(*).
/// [`Expr::Wildcard`]
///
/// Only aware of this being applicable to [`datafusion::functions_aggregate::count`],
/// although it may be applicable elsewhere as well.
/// Similarly, this function may need to be adjusted if there are other possible pattern matches
/// that were not considered.
#[inline(always)]
pub(super) fn transform_count_star_wildcard_expr(arguments: Vec<Expr>) -> Vec<Expr> {
    match arguments.as_slice() {
        #[expect(deprecated)]
        [
            Expr::Wildcard {
                qualifier: None,
                options: _,
            },
        ] => {
            vec![Expr::Literal(COUNT_STAR_EXPANSION, None)]
        }
        _ => arguments,
    }
}

pub fn is_spark_compatible_arrow_fixed_offset(timezone: &str) -> bool {
    if !timezone.starts_with('+') && !timezone.starts_with('-') {
        return false;
    }
    if timezone.parse::<Tz>().is_err() {
        return false;
    }
    let normalized = (timezone.len() == 3).then(|| format!("{timezone}:00"));
    normalized
        .as_deref()
        .unwrap_or(timezone)
        .parse::<FixedOffset>()
        .is_ok_and(|offset| offset.local_minus_utc().unsigned_abs() <= 18 * 60 * 60)
}

#[cfg(test)]
mod tests {
    use super::{
        UNSUPPORTED_SPARK_FUNCTION_NAMES, get_built_in_aggregate_function, get_built_in_function,
        get_built_in_window_function, is_spark_compatible_arrow_fixed_offset,
        list_built_in_function_names, list_built_in_function_statuses, unknown_function_error,
    };

    #[test]
    fn unsupported_spark_functions_are_not_registered() {
        let names = list_built_in_function_names();
        let listed = list_built_in_function_statuses()
            .into_iter()
            .map(|status| status.name)
            .collect::<Vec<_>>();
        for &name in UNSUPPORTED_SPARK_FUNCTION_NAMES {
            // `cast` is listed for its syntax, as Spark lists it.
            assert_eq!(names.contains(&name), name == "cast", "{name}");
            assert_eq!(listed.iter().any(|listed| listed == name), name == "cast");
            assert!(get_built_in_function(name).is_err(), "{name}");
            assert!(get_built_in_aggregate_function(name).is_err(), "{name}");
            assert!(get_built_in_window_function(name).is_err(), "{name}");
            assert_eq!(
                unknown_function_error(name, None).to_string(),
                format!("not supported: function `{name}`")
            );
        }
        assert_eq!(
            unknown_function_error("REFLECT", None).to_string(),
            "not supported: function `reflect`"
        );
        assert_eq!(
            unknown_function_error("no_such_function", None).to_string(),
            "analysis error: [UNRESOLVED_ROUTINE] Cannot resolve routine `no_such_function` on \
             search path [`system`.`builtin`, `system`.`session`]."
        );
    }

    #[test]
    fn spark_compatible_arrow_fixed_offset_matrix() {
        for timezone in [
            "+00", "+01", "+0130", "+01:30", "-00:00", "-01", "-0130", "-01:30", "+18", "+1800",
            "+18:00", "-18", "-1800", "-18:00",
        ] {
            assert!(
                is_spark_compatible_arrow_fixed_offset(timezone),
                "{timezone}"
            );
        }

        for timezone in [
            "",
            "Z",
            "UTC",
            "UTC+01:30",
            "GMT+01:30",
            "+1:30",
            "+01:3",
            "+01:30:15",
            "+0160",
            "+18:01",
            "+1801",
            "+23:59",
            "-18:01",
            "America/Los_Angeles",
        ] {
            assert!(
                !is_spark_compatible_arrow_fixed_offset(timezone),
                "{timezone}"
            );
        }
    }
}
