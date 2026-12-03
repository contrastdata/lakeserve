//! The features that Lakeserve rejects at its public APIs: Structured Streaming, and code that a
//! client sends with a request (Python UDFs, UDTFs and data sources, pandas and Arrow functions,
//! Scala and Java UDFs). Lakeserve runs neither Python nor a JVM.
//!
//! Every public API rejects such a request with [`structured_streaming`] or [`user_code`] before
//! it is converted into internal types. Structured Streaming has no types or plan nodes below that
//! boundary. Those for user code are kept for the work in progress, are unreachable, and refer to
//! this module.

use crate::error::CommonError;

/// The message of the error that a Structured Streaming request returns.
pub const STRUCTURED_STREAMING_MESSAGE: &str =
    "Structured Streaming is not supported in Lakeserve; use batch reads and writes instead.";

/// The error that a Structured Streaming request returns.
pub fn structured_streaming() -> CommonError {
    CommonError::unsupported(STRUCTURED_STREAMING_MESSAGE)
}

/// A kind of code that a client sends with a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserCodeKind {
    /// A Python UDF, including a pandas or Arrow UDF used in an expression.
    PythonFunction,
    /// A Python UDTF.
    PythonTableFunction,
    /// A pandas or Arrow function applied to partitions or groups, such as `mapInPandas`,
    /// `mapInArrow`, `applyInPandas` or `applyInPandasWithState`.
    PythonMapFunction,
    /// A Python data source.
    PythonDataSource,
    /// A Scala or Java UDF.
    JvmFunction,
}

impl UserCodeKind {
    fn description(self) -> &'static str {
        match self {
            UserCodeKind::PythonFunction => "Python user-defined functions",
            UserCodeKind::PythonTableFunction => "Python user-defined table functions",
            UserCodeKind::PythonMapFunction => {
                "Python map and group functions such as mapInPandas and applyInPandas"
            }
            UserCodeKind::PythonDataSource => "Python data sources",
            UserCodeKind::JvmFunction => "Scala and Java user-defined functions",
        }
    }
}

/// The message of the error that a request with code of `kind` returns.
pub fn user_code_message(kind: UserCodeKind) -> String {
    format!(
        "{} are a work in progress in Lakeserve and are not available in this release.",
        kind.description()
    )
}

/// The error that a request with code of `kind` returns.
pub fn user_code(kind: UserCodeKind) -> CommonError {
    CommonError::unsupported(user_code_message(kind))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_structured_streaming_is_not_supported() {
        let error = structured_streaming();
        assert!(
            matches!(&error, CommonError::NotSupported(message)
                if message == STRUCTURED_STREAMING_MESSAGE),
            "{error:?}"
        );
    }

    #[test]
    fn test_user_code_is_not_supported() {
        let kinds = [
            UserCodeKind::PythonFunction,
            UserCodeKind::PythonTableFunction,
            UserCodeKind::PythonMapFunction,
            UserCodeKind::PythonDataSource,
            UserCodeKind::JvmFunction,
        ];
        for kind in kinds {
            let error = user_code(kind);
            let expected = user_code_message(kind);
            assert!(
                matches!(&error, CommonError::NotSupported(message) if *message == expected),
                "{error:?}"
            );
        }
    }
}
