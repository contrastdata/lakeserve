//! Errors as PostgreSQL reports them: a severity, a SQLSTATE code and a message, and how the
//! errors of Lakeserve's statements map to them.

use std::fmt;

use lakeserve_common::error_condition::ErrorCondition;
use lakeserve_common::storage_credentials::redact_storage_options as redact;
use tonic::{Code, Status};
use tonic_types::StatusExt;

/// SQLSTATE codes the endpoint reports.
pub(crate) mod code {
    pub const SUCCESSFUL_COMPLETION: &str = "00000";
    pub const WARNING: &str = "01000";
    pub const CONNECTION_FAILURE: &str = "08006";
    pub const PROTOCOL_VIOLATION: &str = "08P01";
    pub const FEATURE_NOT_SUPPORTED: &str = "0A000";
    pub const INVALID_TEXT_REPRESENTATION: &str = "22P02";
    pub const INVALID_PARAMETER_VALUE: &str = "22023";
    pub const NUMERIC_VALUE_OUT_OF_RANGE: &str = "22003";
    pub const DATETIME_FIELD_OVERFLOW: &str = "22008";
    pub const INVALID_DATETIME_FORMAT: &str = "22007";
    pub const DIVISION_BY_ZERO: &str = "22012";
    pub const NOT_NULL_VIOLATION: &str = "23502";
    pub const INVALID_CURSOR_NAME: &str = "34000";
    pub const INVALID_SQL_STATEMENT_NAME: &str = "26000";
    pub const DUPLICATE_PREPARED_STATEMENT: &str = "42P05";
    pub const DUPLICATE_CURSOR: &str = "42P03";
    pub const IN_FAILED_SQL_TRANSACTION: &str = "25P02";
    pub const IDLE_IN_TRANSACTION_SESSION_TIMEOUT: &str = "25P03";
    pub const NO_ACTIVE_SQL_TRANSACTION: &str = "25P01";
    pub const ACTIVE_SQL_TRANSACTION: &str = "25001";
    pub const INVALID_AUTHORIZATION_SPECIFICATION: &str = "28000";
    pub const INVALID_PASSWORD: &str = "28P01";
    pub const INVALID_CATALOG_NAME: &str = "3D000";
    pub const INVALID_SCHEMA_NAME: &str = "3F000";
    pub const SERIALIZATION_FAILURE: &str = "40001";
    pub const STATEMENT_COMPLETION_UNKNOWN: &str = "40003";
    pub const SYNTAX_ERROR: &str = "42601";
    pub const UNDEFINED_COLUMN: &str = "42703";
    pub const UNDEFINED_TABLE: &str = "42P01";
    pub const UNDEFINED_FUNCTION: &str = "42883";
    pub const UNDEFINED_OBJECT: &str = "42704";
    pub const UNDEFINED_PARAMETER: &str = "42P02";
    pub const DATATYPE_MISMATCH: &str = "42804";
    pub const SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION: &str = "42000";
    pub const PROGRAM_LIMIT_EXCEEDED: &str = "54000";
    pub const STATEMENT_TOO_COMPLEX: &str = "54001";
    pub const INSUFFICIENT_RESOURCES: &str = "53000";
    pub const OUT_OF_MEMORY: &str = "53200";
    pub const TOO_MANY_CONNECTIONS: &str = "53300";
    pub const QUERY_CANCELED: &str = "57014";
    pub const ADMIN_SHUTDOWN: &str = "57P01";
    pub const IDLE_SESSION_TIMEOUT: &str = "57P05";
    pub const INTERNAL_ERROR: &str = "XX000";
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Severity {
    Error,
    Fatal,
    Warning,
    Notice,
}

impl Severity {
    pub fn as_str(self) -> &'static str {
        match self {
            Severity::Error => "ERROR",
            Severity::Fatal => "FATAL",
            Severity::Warning => "WARNING",
            Severity::Notice => "NOTICE",
        }
    }
}

/// An error or notice as an `ErrorResponse` or `NoticeResponse` sends it.
#[derive(Clone, Debug)]
pub(crate) struct PgError {
    pub severity: Severity,
    pub code: &'static str,
    pub message: String,
    pub detail: Option<String>,
    pub hint: Option<String>,
}

impl PgError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            severity: Severity::Error,
            code,
            message: message.into(),
            detail: None,
            hint: None,
        }
    }

    pub fn fatal(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            severity: Severity::Fatal,
            ..Self::new(code, message)
        }
    }

    pub fn notice(message: impl Into<String>) -> Self {
        Self {
            severity: Severity::Notice,
            ..Self::new(code::SUCCESSFUL_COMPLETION, message)
        }
    }

    pub fn warning(message: impl Into<String>) -> Self {
        Self {
            severity: Severity::Warning,
            ..Self::new(code::WARNING, message)
        }
    }

    pub fn syntax(message: impl Into<String>) -> Self {
        Self::new(code::SYNTAX_ERROR, message)
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(code::FEATURE_NOT_SUPPORTED, message)
    }

    pub fn protocol(message: impl Into<String>) -> Self {
        Self::fatal(code::PROTOCOL_VIOLATION, message)
    }

    pub fn internal(message: impl fmt::Display) -> Self {
        Self::new(code::INTERNAL_ERROR, message.to_string())
    }

    pub fn canceled() -> Self {
        Self::new(
            code::QUERY_CANCELED,
            "canceling statement due to user request",
        )
    }

    pub fn timed_out() -> Self {
        Self::new(
            code::QUERY_CANCELED,
            "canceling statement due to statement timeout",
        )
    }

    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }
}

impl fmt::Display for PgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.code)
    }
}

impl std::error::Error for PgError {}

impl From<std::io::Error> for PgError {
    fn from(error: std::io::Error) -> Self {
        Self::fatal(code::PROTOCOL_VIOLATION, error.to_string())
    }
}

impl From<datafusion::error::DataFusionError> for PgError {
    fn from(error: datafusion::error::DataFusionError) -> Self {
        let message = error.to_string();
        Self::new(sqlstate_of_message(&message, None), message)
    }
}

impl From<datafusion::arrow::error::ArrowError> for PgError {
    fn from(error: datafusion::arrow::error::ArrowError) -> Self {
        Self::from(datafusion::error::DataFusionError::from(error))
    }
}

/// The error of a statement that Lakeserve failed with `status`, with the SQLSTATE that its
/// Spark error condition, its class or its message names.
pub(crate) fn from_status(status: &Status) -> PgError {
    let message = redact(status.message()).into_owned();
    let info = status.get_details_error_info();
    let insert_code = info
        .as_ref()
        .filter(|i| i.domain == "lakeserve")
        .and_then(|i| match i.reason.as_str() {
            "INSERT_REFUSED" => Some(code::TOO_MANY_CONNECTIONS),
            "INSERT_CONFLICT" => Some(code::SERIALIZATION_FAILURE),
            _ => None,
        });
    if status.code() == Code::Unavailable
        && let Some(code) = insert_code
    {
        let error = PgError::new(code, message);
        return match status.get_details_retry_info().and_then(|i| i.retry_delay) {
            Some(delay) => error.with_hint(format!("Retry after {} ms.", delay.as_millis())),
            None => error,
        };
    }
    let condition = info
        .as_ref()
        .and_then(|info| info.metadata.get("errorClass").cloned());
    if is_session_closed(condition.as_deref(), &message) {
        return session_closed();
    }
    let class = info.as_ref().map(|info| info.reason.clone());
    let code = match status.code() {
        Code::Cancelled => code::QUERY_CANCELED,
        Code::Unavailable | Code::ResourceExhausted => {
            if message.contains("emory") {
                code::OUT_OF_MEMORY
            } else {
                code::INSUFFICIENT_RESOURCES
            }
        }
        _ => match class.as_deref() {
            Some("org.apache.iceberg.exceptions.CommitStateUnknownException") => {
                code::STATEMENT_COMPLETION_UNKNOWN
            }
            _ => sqlstate_of_condition(condition.as_deref())
                .unwrap_or_else(|| sqlstate_of_message(&message, class.as_deref())),
        },
    };
    // PostgreSQL's messages do not repeat the code.
    let message = match message.rsplit_once(" SQLSTATE: ") {
        Some((text, state)) if state.len() == 5 => text.to_string(),
        _ => message,
    };
    let message = match code {
        code::UNDEFINED_COLUMN => undefined_column_message(&message).unwrap_or(message),
        _ => message,
    };
    PgError::new(code, message)
}

/// PostgreSQL's message for a column that Lakeserve's planner did not find, which it names as
/// `attribute ObjectName([Identifier("a"), ...]) is missing from the schema`: `column "a" does
/// not exist`, or `column t.a does not exist` for a qualified name, as PostgreSQL writes them.
fn undefined_column_message(message: &str) -> Option<String> {
    let start = message.find("attribute ObjectName([")? + "attribute ObjectName([".len();
    let rest = &message[start..];
    let end = rest.find("]) is missing from the schema")?;
    let mut parts = Vec::new();
    let mut chars = rest[..end].chars();
    loop {
        let prefix: String = chars.by_ref().take_while(|c| *c != '"').collect();
        if prefix.trim_start_matches(", ") != "Identifier(" {
            return None;
        }
        let mut part = String::new();
        loop {
            match chars.next()? {
                '"' => break,
                '\\' => match chars.next()? {
                    'n' => part.push('\n'),
                    't' => part.push('\t'),
                    'r' => part.push('\r'),
                    '0' => part.push('\0'),
                    'u' => {
                        let code: String = chars.by_ref().take_while(|c| *c != '}').collect();
                        part.push(char::from_u32(
                            u32::from_str_radix(code.trim_start_matches('{'), 16).ok()?,
                        )?);
                    }
                    other => part.push(other),
                },
                c => part.push(c),
            }
        }
        if chars.next()? != ')' {
            return None;
        }
        parts.push(part);
        if chars.as_str().is_empty() {
            break;
        }
    }
    Some(match parts.as_slice() {
        [name] => format!("column \"{name}\" does not exist"),
        _ => format!("column {} does not exist", parts.join(".")),
    })
}

/// Whether an error says that the connection's Lakeserve session is gone, as when the server
/// closed it.
pub(crate) fn is_session_closed(condition: Option<&str>, message: &str) -> bool {
    condition == Some("INVALID_HANDLE.SESSION_CLOSED")
        || message.contains("[INVALID_HANDLE.SESSION_CLOSED]")
}

/// The error that ends a connection whose Lakeserve session is gone: what the session held,
/// such as its temporary views, cannot be had back, so the connection closes rather than go on
/// in a new session.
pub(crate) fn session_closed() -> PgError {
    PgError::fatal(
        code::ADMIN_SHUTDOWN,
        "terminating connection because the server closed its Lakeserve session",
    )
    .with_hint(
        "reconnect: the session's temporary views, settings and prepared statements are gone",
    )
}

/// The SQLSTATE of a Spark error condition. Spark takes most of them from PostgreSQL; this has
/// PostgreSQL's for the conditions for which Spark has one of its own.
fn sqlstate_of_condition(condition: Option<&str>) -> Option<&'static str> {
    let condition = condition?;
    let main = condition.split('.').next().unwrap_or(condition);
    Some(match main {
        "SCHEMA_NOT_FOUND" => code::INVALID_SCHEMA_NAME,
        "CATALOG_NOT_FOUND" => code::INVALID_CATALOG_NAME,
        "PARSE_EMPTY_STATEMENT" => code::SYNTAX_ERROR,
        "CAST_INVALID_INPUT" => code::INVALID_TEXT_REPRESENTATION,
        "DATATYPE_MISMATCH" | "INCOMPATIBLE_DATA_FOR_TABLE" => code::DATATYPE_MISMATCH,
        "NOT_NULL_ASSERT_VIOLATION" | "NOT_NULL_CONSTRAINT_VIOLATION" => code::NOT_NULL_VIOLATION,
        "OPERATION_CANCELED" => code::QUERY_CANCELED,
        _ => ErrorCondition::named(condition)?.sql_state,
    })
}

/// The SQLSTATE that a message names, for errors without a Spark condition.
pub(crate) fn sqlstate_of_message(message: &str, class: Option<&str>) -> &'static str {
    let lower = message.to_ascii_lowercase();
    if lower.contains("divide by zero")
        || lower.contains("division by zero")
        || lower.contains("remainder by zero")
    {
        code::DIVISION_BY_ZERO
    } else if lower.contains("the statement nests more than")
        || lower.contains("the statement chains more than")
    {
        code::STATEMENT_TOO_COMPLEX
    } else if lower.contains("is missing value for non-generated column") {
        code::NOT_NULL_VIOLATION
    } else if lower.contains("table or view not found")
        || lower.contains("table not found")
        || lower.contains("no table named")
    {
        code::UNDEFINED_TABLE
    } else if lower.contains("cannot resolve attribute")
        || lower.contains("no field named")
        || lower.contains("column not found")
    {
        code::UNDEFINED_COLUMN
    } else if lower.contains("resources exhausted")
        || lower.contains("out of memory")
        || lower.contains("memory limit")
    {
        code::OUT_OF_MEMORY
    } else if lower.contains("operation canceled")
        || lower.contains("[operation_canceled]")
        || lower.contains("interrupted")
    {
        code::QUERY_CANCELED
    } else if lower.contains("expected something else")
        || lower.contains("syntax error")
        || class == Some("org.apache.spark.sql.catalyst.parser.ParseException")
        || (lower.contains("found ") && lower.contains(" expected "))
    {
        code::SYNTAX_ERROR
    } else if lower.contains("overflow") {
        code::NUMERIC_VALUE_OUT_OF_RANGE
    } else if lower.starts_with("invalid timestamp") || lower.starts_with("invalid date") {
        code::INVALID_DATETIME_FORMAT
    } else if lower.contains("not implemented") || lower.contains("not supported") {
        code::FEATURE_NOT_SUPPORTED
    } else {
        match class {
            Some("java.lang.ArithmeticException") => code::NUMERIC_VALUE_OUT_OF_RANGE,
            Some("java.lang.NumberFormatException") => code::INVALID_TEXT_REPRESENTATION,
            Some("java.time.DateTimeException") => code::INVALID_DATETIME_FORMAT,
            Some("java.lang.UnsupportedOperationException") => code::FEATURE_NOT_SUPPORTED,
            Some("org.apache.spark.sql.AnalysisException") => {
                code::SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION
            }
            _ => code::INTERNAL_ERROR,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_name_their_sqlstate() {
        for (message, expected) in [
            (
                "Table not found: [TABLE_OR_VIEW_NOT_FOUND] Table or view not found: default.x",
                code::UNDEFINED_TABLE,
            ),
            (
                "attribute ObjectName([Identifier(\"nocol\")]) is missing from the schema: cannot resolve attribute",
                code::UNDEFINED_COLUMN,
            ),
            (
                "invalid argument: found SELEC at 0:5 expected something else, ';', statement, or end of input",
                code::SYNTAX_ERROR,
            ),
            ("divide by zero", code::DIVISION_BY_ZERO),
            (
                "invalid argument: the statement nests more than 1024 levels deep; simplify it",
                code::STATEMENT_TOO_COMPLEX,
            ),
            (
                "Arithmetic overflow: Remainder by zero",
                code::DIVISION_BY_ZERO,
            ),
            (
                "invalid argument: INSERT is missing value for non-generated column `t`",
                code::NOT_NULL_VIOLATION,
            ),
            (
                "invalid timestamp: not a time",
                code::INVALID_DATETIME_FORMAT,
            ),
            (
                "Resources exhausted: query used too much",
                code::OUT_OF_MEMORY,
            ),
            (
                "[OPERATION_CANCELED] Operation has been canceled.",
                code::QUERY_CANCELED,
            ),
        ] {
            assert_eq!(sqlstate_of_message(message, None), expected, "{message}");
        }
        for (message, expected) in [
            (
                r#"Error during planning: attribute ObjectName([Identifier("nope")]) is missing from the schema: cannot resolve attribute"#,
                r#"column "nope" does not exist"#,
            ),
            (
                r#"attribute ObjectName([Identifier("t"), Identifier("No\"pe")]) is missing from the schema: cannot resolve attribute or outer attribute"#,
                r#"column t.No"pe does not exist"#,
            ),
        ] {
            assert_eq!(
                undefined_column_message(message).as_deref(),
                Some(expected),
                "{message}"
            );
        }
        assert_eq!(
            undefined_column_message("[UNRESOLVED_COLUMN] cannot resolve `x`"),
            None
        );
        assert_eq!(
            sqlstate_of_condition(Some("UNRESOLVED_COLUMN.WITH_SUGGESTION")),
            Some(code::UNDEFINED_COLUMN)
        );
        assert_eq!(
            sqlstate_of_condition(Some("OPERATION_CANCELED")),
            Some(code::QUERY_CANCELED)
        );
    }

    fn spark_status(condition: &str, message: &str) -> Status {
        let mut metadata = std::collections::HashMap::new();
        metadata.insert("errorClass".to_string(), condition.to_string());
        let mut details = tonic_types::ErrorDetails::new();
        details.set_error_info(
            "org.apache.spark.SparkSQLException",
            "org.apache.spark",
            metadata,
        );
        Status::with_error_details(Code::Internal, message, details)
    }

    #[test]
    fn confirmed_insert_conflict_reports_a_serialization_failure() {
        let mut details = tonic_types::ErrorDetails::new();
        details.set_error_info(
            "INSERT_CONFLICT",
            "lakeserve",
            std::collections::HashMap::new(),
        );
        let status = Status::with_error_details(Code::Unavailable, "commit conflict", details);
        assert_eq!(from_status(&status).code, "40001");
    }

    #[test]
    fn spark_s_operation_canceled_is_query_canceled() {
        let error = from_status(&spark_status(
            "OPERATION_CANCELED",
            "[OPERATION_CANCELED] Operation has been canceled.",
        ));
        assert_eq!(error.code, code::QUERY_CANCELED);
        assert_eq!(error.severity, Severity::Error);
    }

    #[test]
    fn conditions_have_the_sqlstate_that_spark_gives_them() {
        let error = from_status(&spark_status(
            "SCALAR_SUBQUERY_TOO_MANY_ROWS",
            "[SCALAR_SUBQUERY_TOO_MANY_ROWS] More than one row returned. SQLSTATE: 21000",
        ));
        assert_eq!(error.code, "21000");
        assert_eq!(
            error.message,
            "[SCALAR_SUBQUERY_TOO_MANY_ROWS] More than one row returned."
        );
    }

    #[test]
    fn a_closed_session_ends_the_connection() {
        let error = from_status(&spark_status(
            "INVALID_HANDLE.SESSION_CLOSED",
            "[INVALID_HANDLE.SESSION_CLOSED] The handle x is invalid. Session was closed.",
        ));
        assert_eq!(
            (error.severity, error.code),
            (Severity::Fatal, code::ADMIN_SHUTDOWN)
        );
        let error = from_status(&Status::internal(
            "[INVALID_HANDLE.SESSION_CLOSED] The handle x is invalid. Session was closed.",
        ));
        assert_eq!(
            (error.severity, error.code),
            (Severity::Fatal, code::ADMIN_SHUTDOWN)
        );
    }
}
