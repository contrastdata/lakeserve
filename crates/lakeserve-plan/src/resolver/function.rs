//! The resolver's rejections of user-defined functions.
//!
//! Python UDF support is a work in progress and not reachable from any public API: the public
//! APIs reject user code before it is converted into a plan (see `lakeserve_common::unsupported`).
//! These rejections give the same answer for a plan that reaches the resolver another way.
use lakeserve_common::spec;
use lakeserve_common::unsupported::{self, UserCodeKind};

use crate::error::PlanError;

fn function_kind(function: &spec::FunctionDefinition, python: UserCodeKind) -> UserCodeKind {
    match function {
        spec::FunctionDefinition::PythonUdf { .. } => python,
        spec::FunctionDefinition::ScalarScalaUdf { .. }
        | spec::FunctionDefinition::JavaUdf { .. } => UserCodeKind::JvmFunction,
    }
}

/// The error for a UDF used in an expression or registered by name.
pub(super) fn unsupported_udf(function: &spec::FunctionDefinition) -> PlanError {
    unsupported::user_code(function_kind(function, UserCodeKind::PythonFunction)).into()
}

/// The error for a UDF applied to partitions or groups.
pub(super) fn unsupported_map_function(function: &spec::FunctionDefinition) -> PlanError {
    unsupported::user_code(function_kind(function, UserCodeKind::PythonMapFunction)).into()
}

/// The error for a UDTF used in a query or registered by name.
pub(super) fn unsupported_udtf(function: &spec::TableFunctionDefinition) -> PlanError {
    match function {
        spec::TableFunctionDefinition::PythonUdtf { .. } => {
            unsupported::user_code(UserCodeKind::PythonTableFunction).into()
        }
    }
}
