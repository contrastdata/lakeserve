use std::collections::HashMap;
use std::num::ParseIntError;
use std::str::ParseBoolError;
use std::sync::PoisonError;

use datafusion::arrow::error::ArrowError;
use datafusion::common::DataFusionError;
use lakeserve_common::actor::ActorSendError;
use lakeserve_common::error::CommonError;
use lakeserve_common::error_condition::{ErrorDescription, condition_message};
use lakeserve_common_datafusion::error::{CommonErrorCause, UnavailableError};
use lakeserve_plan::error::PlanError;
use lakeserve_session::error::SessionError;
use lakeserve_sql_analyzer::error::SqlError;
use prost::{DecodeError, UnknownEnumValue};
use thiserror::Error;
use tokio::sync::mpsc::error::SendError;
use tokio::task::JoinError;
use tonic::{Code, Status};
use tonic_types::{ErrorDetails, StatusExt};

pub type SparkResult<T> = Result<T, SparkError>;

#[derive(Debug, Error)]
pub enum SparkError {
    #[error("error in DataFusion: {0}")]
    DataFusionError(#[from] DataFusionError),
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
    #[error("error in Arrow: {0}")]
    ArrowError(#[from] ArrowError),
    #[error("error in JSON serde: {0}")]
    JsonError(#[from] serde_json::Error),
    #[error("error in channel: {0}")]
    SendError(String),
    #[error("missing argument: {0}")]
    MissingArgument(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("not implemented: {0}")]
    NotImplemented(String),
    #[error("not supported: {0}")]
    NotSupported(String),
    #[error("internal error: {0}")]
    InternalError(String),
    #[error("unavailable: {0}")]
    Unavailable(String),
    #[error("analysis error: {0}")]
    AnalysisError(String),
    #[error("parse error: {0}")]
    ParseError(String),
    /// The execution was interrupted, as Spark reports it.
    #[error("[OPERATION_CANCELED] Operation has been canceled.")]
    OperationCanceled,
}

impl SparkError {
    pub fn todo(message: impl Into<String>) -> Self {
        SparkError::NotImplemented(message.into())
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        SparkError::NotSupported(message.into())
    }

    pub fn missing(message: impl Into<String>) -> Self {
        SparkError::MissingArgument(message.into())
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        SparkError::InvalidArgument(message.into())
    }

    pub fn internal(message: impl Into<String>) -> Self {
        SparkError::InternalError(message.into())
    }

    /// The error of Spark's condition `INVALID_CONF_VALUE.reason` for a `value` of the setting
    /// `key`.
    pub(crate) fn setting(
        key: &str,
        value: &str,
        reason: &str,
        parameters: &[(&str, &str)],
    ) -> Self {
        let mut all = vec![("confName", key), ("confValue", value)];
        all.extend_from_slice(parameters);
        SparkError::InvalidArgument(condition_message(
            &format!("INVALID_CONF_VALUE.{reason}"),
            &all,
        ))
    }

    /// The error of the name of a setting that there is not.
    pub(crate) fn unknown_setting(key: &str) -> Self {
        SparkError::InvalidArgument(condition_message(
            "SQL_CONF_NOT_FOUND",
            &[("sqlConf", &format!("\"{key}\""))],
        ))
    }
}

impl From<CommonError> for SparkError {
    fn from(error: CommonError) -> Self {
        match error {
            CommonError::MissingArgument(message) => SparkError::MissingArgument(message),
            CommonError::InvalidArgument(message) => SparkError::InvalidArgument(message),
            CommonError::NotSupported(message) => SparkError::NotSupported(message),
            CommonError::InternalError(message) => SparkError::InternalError(message),
        }
    }
}

impl From<SqlError> for SparkError {
    fn from(error: SqlError) -> Self {
        match error {
            SqlError::MissingArgument(message) => SparkError::MissingArgument(message),
            SqlError::InvalidArgument(message) => SparkError::InvalidArgument(message),
            SqlError::NotSupported(message) => SparkError::NotSupported(message),
            SqlError::InternalError(message) => SparkError::InternalError(message),
            SqlError::SqlParserError(message) => SparkError::ParseError(message),
            SqlError::NotImplemented(message) => SparkError::NotImplemented(message),
            SqlError::AnalysisError(message) => SparkError::AnalysisError(message),
        }
    }
}

impl From<PlanError> for SparkError {
    fn from(error: PlanError) -> Self {
        match error {
            PlanError::DataFusionError(e) => SparkError::DataFusionError(e),
            PlanError::ArrowError(e) => SparkError::ArrowError(e),
            PlanError::MissingArgument(message) => SparkError::MissingArgument(message),
            PlanError::InvalidArgument(message) => SparkError::InvalidArgument(message),
            PlanError::NotSupported(message) => SparkError::NotSupported(message),
            PlanError::InternalError(message) => SparkError::InternalError(message),
            PlanError::NotImplemented(message) => SparkError::NotImplemented(message),
            PlanError::AnalysisError(message) => SparkError::AnalysisError(message),
            PlanError::Unavailable(message) => SparkError::Unavailable(message),
        }
    }
}

impl From<SessionError> for SparkError {
    fn from(error: SessionError) -> Self {
        match error {
            SessionError::DataFusionError(e) => SparkError::DataFusionError(e),
            SessionError::IoError(e) => SparkError::IoError(e),
            SessionError::InvalidArgument(message) => SparkError::InvalidArgument(message),
            SessionError::InternalError(message) => SparkError::InternalError(message),
            SessionError::Unavailable(message) => SparkError::Unavailable(message),
        }
    }
}

impl<T> From<PoisonError<T>> for SparkError {
    fn from(error: PoisonError<T>) -> Self {
        SparkError::InternalError(error.to_string())
    }
}

impl<T> From<SendError<T>> for SparkError {
    fn from(error: SendError<T>) -> Self {
        SparkError::SendError(error.to_string())
    }
}

impl<T> From<ActorSendError<T>> for SparkError {
    fn from(error: ActorSendError<T>) -> Self {
        SparkError::SendError(error.to_string())
    }
}

impl From<JoinError> for SparkError {
    fn from(error: JoinError) -> Self {
        SparkError::InternalError(error.to_string())
    }
}

impl From<ParseBoolError> for SparkError {
    fn from(error: ParseBoolError) -> Self {
        SparkError::InvalidArgument(error.to_string())
    }
}

impl From<ParseIntError> for SparkError {
    fn from(error: ParseIntError) -> Self {
        SparkError::InvalidArgument(error.to_string())
    }
}

impl From<DecodeError> for SparkError {
    fn from(error: DecodeError) -> Self {
        SparkError::InvalidArgument(error.to_string())
    }
}

impl From<UnknownEnumValue> for SparkError {
    fn from(error: UnknownEnumValue) -> Self {
        SparkError::InvalidArgument(error.to_string())
    }
}

pub trait ProtoFieldExt<T> {
    fn required(self, description: impl Into<String>) -> SparkResult<T>;
}

impl<T> ProtoFieldExt<T> for Option<T> {
    fn required(self, description: impl Into<String>) -> SparkResult<T> {
        self.ok_or_else(|| SparkError::MissingArgument(description.into()))
    }
}

impl<T, E> ProtoFieldExt<T> for Result<T, E>
where
    E: std::fmt::Display,
{
    fn required(self, description: impl Into<String>) -> SparkResult<T> {
        self.map_err(|e| SparkError::InvalidArgument(format!("{}: {}", description.into(), e)))
    }
}

/// The classes of exceptions that clients know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SparkClass {
    Parse,
    Analysis,
    QueryExecution,
    NumberFormat,
    IllegalArgument,
    Arithmetic,
    UnsupportedOperation,
    ArrayIndexOutOfBounds,
    DateTime,
    NoSuchElement,
    Spark,
    SparkRuntime,
    SparkSql,
    IcebergValidation,
    /// A write whose commit may have taken effect although it failed, which Spark with Iceberg
    /// reports as Iceberg's exception, unwrapped, so that a client can tell it by its class.
    CommitStateUnknown,
}

/// The class of [`SparkClass::CommitStateUnknown`].
pub(crate) const COMMIT_STATE_UNKNOWN_CLASS: &str =
    "org.apache.iceberg.exceptions.CommitStateUnknownException";

impl SparkClass {
    fn name(self) -> &'static str {
        match self {
            Self::Parse => "org.apache.spark.sql.catalyst.parser.ParseException",
            Self::Analysis => "org.apache.spark.sql.AnalysisException",
            Self::QueryExecution => "org.apache.spark.sql.execution.QueryExecutionException",
            Self::NumberFormat => "java.lang.NumberFormatException",
            Self::IllegalArgument => "java.lang.IllegalArgumentException",
            Self::Arithmetic => "java.lang.ArithmeticException",
            Self::UnsupportedOperation => "java.lang.UnsupportedOperationException",
            Self::ArrayIndexOutOfBounds => "java.lang.ArrayIndexOutOfBoundsException",
            Self::DateTime => "java.time.DateTimeException",
            Self::NoSuchElement => "org.apache.spark.SparkNoSuchElementException",
            Self::Spark => "org.apache.spark.SparkException",
            Self::SparkRuntime => "org.apache.spark.SparkRuntimeException",
            Self::SparkSql => "org.apache.spark.SparkSQLException",
            Self::IcebergValidation => "org.apache.iceberg.exceptions.ValidationException",
            Self::CommitStateUnknown => COMMIT_STATE_UNKNOWN_CLASS,
        }
    }

    /// The class and the superclasses that Spark Connect lists in an error's `classes`, which
    /// clients match: Spark lists every superclass but `Object`, and no interfaces.
    fn names(self) -> Vec<&'static str> {
        let superclasses: &[&str] = match self {
            Self::CommitStateUnknown => &[
                "java.lang.RuntimeException",
                "java.lang.Exception",
                "java.lang.Throwable",
            ],
            _ => &[],
        };
        std::iter::once(self.name())
            .chain(superclasses.iter().copied())
            .collect()
    }

    /// The class of the exception that Spark raises for an error condition wherever it finds it.
    /// None for one that it raises with several classes, or as an [`Self::Analysis`] error.
    fn of_condition(error: &ErrorDescription) -> Option<Self> {
        let main = error.condition.split('.').next()?;
        Some(match main {
            "DUPLICATED_CTE_NAMES"
            | "INVALID_NUMERIC_LITERAL_RANGE"
            | "INVALID_TYPED_LITERAL"
            | "PARSE_EMPTY_STATEMENT"
            | "PARSE_SYNTAX_ERROR" => Self::Parse,
            "SCALAR_SUBQUERY_TOO_MANY_ROWS" => Self::Spark,
            "SQL_CONF_NOT_FOUND" => Self::NoSuchElement,
            "ARITHMETIC_OVERFLOW"
            | "BINARY_ARITHMETIC_OVERFLOW"
            | "CAST_OVERFLOW"
            | "CAST_OVERFLOW_IN_TABLE_INSERT"
            | "DATETIME_OVERFLOW"
            | "DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION"
            | "DIVIDE_BY_ZERO"
            | "INTERVAL_ARITHMETIC_OVERFLOW"
            | "INTERVAL_DIVIDED_BY_ZERO"
            | "NUMERIC_VALUE_OUT_OF_RANGE"
            | "REMAINDER_BY_ZERO" => Self::Arithmetic,
            "CAST_INVALID_INPUT" => {
                let target = error.parameters.get("targetType").map(String::as_str);
                match target.unwrap_or_default().trim_matches('"') {
                    "BOOLEAN" => Self::SparkRuntime,
                    target if target.starts_with("DATE") || target.starts_with("TIME") => {
                        Self::DateTime
                    }
                    _ => Self::NumberFormat,
                }
            }
            "CANNOT_PARSE_TIME"
            | "CANNOT_PARSE_TIMESTAMP"
            | "DATETIME_FIELD_OUT_OF_BOUNDS"
            | "INVALID_TIMEZONE" => Self::DateTime,
            "INVALID_ARRAY_INDEX" | "INVALID_ARRAY_INDEX_IN_ELEMENT_AT" => {
                Self::ArrayIndexOutOfBounds
            }
            "DUPLICATED_MAP_KEY"
            | "INVALID_INDEX_OF_ZERO"
            | "MERGE_CARDINALITY_VIOLATION"
            | "NOT_NULL_ASSERT_VIOLATION"
            | "NULL_MAP_KEY"
            | "USER_RAISED_EXCEPTION" => Self::SparkRuntime,
            "TABLE_OR_VIEW_ALREADY_EXISTS"
            | "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS"
            | "SCHEMA_ALREADY_EXISTS" => Self::Analysis,
            _ => return None,
        })
    }
}

/// An exception that a client raises for an error.
#[derive(Debug, Clone)]
pub(crate) struct SparkThrowable {
    class: SparkClass,
    message: String,
}

impl SparkThrowable {
    /// The exception of the error condition in `message`, or else one of `class`.
    fn new(class: SparkClass, message: impl Into<String>) -> Self {
        let message = message.into();
        let condition = ErrorDescription::of(&message);
        let class = condition
            .and_then(|error| SparkClass::of_condition(&error))
            .unwrap_or(class);
        Self { class, message }
    }
}

/// The maximum length of a gRPC status message in bytes.
///
/// gRPC has a hard limit of 16384 bytes for the total metadata size.
/// When error details are present, the message is encoded in two headers:
/// - `grpc-message`: percent-encoded (worst case 3x expansion for non-ASCII bytes)
/// - `grpc-status-details-bin`: base64-encoded protobuf (~4/3x expansion)
///
/// Combined worst-case encoding overhead is approximately 4.33x the raw message length
/// (3x + 4/3x). A cap of 2500 bytes leaves room for `ErrorInfo` details and other
/// gRPC headers in addition to the duplicated status message.
const MAX_GRPC_STATUS_MESSAGE_LEN: usize = 2500;

/// The longest parameters of a message that its status carries, which has to leave room for the
/// message: see [`MAX_GRPC_STATUS_MESSAGE_LEN`].
const MAX_MESSAGE_PARAMETERS_LEN: usize = 1000;

const TRUNCATED_MARKER: &str = "\n[truncated]\n";

/// Truncate a gRPC status message to at most [`MAX_GRPC_STATUS_MESSAGE_LEN`] bytes.
///
/// Truncation respects UTF-8 character boundaries and keeps both the start and the end
/// of the message. Error chains often end with the Spark error class, so prefix-only
/// truncation can hide the user-facing error.
fn truncate_grpc_message(message: &str) -> String {
    if message.len() <= MAX_GRPC_STATUS_MESSAGE_LEN {
        return message.to_string();
    }

    let keep = MAX_GRPC_STATUS_MESSAGE_LEN.saturating_sub(TRUNCATED_MARKER.len());
    let head_take = keep / 3;
    let tail_take = keep - head_take;

    let head_end = message.floor_char_boundary(head_take);
    let tail_start = message.ceil_char_boundary(message.len().saturating_sub(tail_take));

    format!(
        "{}{TRUNCATED_MARKER}{}",
        &message[..head_end],
        &message[tail_start..]
    )
}

impl From<SparkThrowable> for Status {
    fn from(throwable: SparkThrowable) -> Status {
        let SparkThrowable { class, mut message } = throwable;

        let mut metadata = HashMap::new();
        // We do not add the "stackTrace" field since the Java stack trace is not available.
        let classes = class.names().into_iter().map(|name| format!("\"{name}\""));
        let classes = classes.collect::<Vec<_>>().join(",");
        metadata.insert("classes".into(), format!("[{classes}]"));
        if let Some(error) = ErrorDescription::of(&message) {
            metadata.insert("errorClass".into(), error.condition.to_string());
            let parameters = serde_json::to_string(&error.parameters).unwrap_or_default();
            if !error.parameters.is_empty() && parameters.len() <= MAX_MESSAGE_PARAMETERS_LEN {
                metadata.insert("messageParameters".into(), parameters);
            }
            if let Some(sql_state) = error.sql_state {
                metadata.insert("sqlState".into(), sql_state.to_string());
                // Spark ends the text of a condition with its SQLSTATE.
                if !message.contains("SQLSTATE: ") {
                    message = format!("{} SQLSTATE: {sql_state}", message.trim_end());
                }
            }
        }

        let mut details = ErrorDetails::new();
        details.set_error_info(class.name(), "org.apache.spark", metadata);

        // Truncate the message if it exceeds the maximum length.
        // gRPC has a hard limit of 16384 bytes for total metadata size.
        // Both `grpc-message` and `grpc-status-details-bin` encode the message,
        // so long messages can easily exceed the limit.
        let message = truncate_grpc_message(&message);

        // The original Spark Connect server implementation uses the "INTERNAL" status code
        // for all Spark exceptions, so we do the same here.
        // Reference: org.apache.spark.sql.connect.utils.ErrorUtils#buildStatusFromThrowable
        Status::with_error_details(Code::Internal, message, details)
    }
}

impl From<CommonErrorCause> for SparkThrowable {
    fn from(value: CommonErrorCause) -> Self {
        let class = match &value {
            CommonErrorCause::NotImplemented(_) => SparkClass::UnsupportedOperation,
            CommonErrorCause::InvalidArgument(_) => SparkClass::IllegalArgument,
            CommonErrorCause::Unknown(_) | CommonErrorCause::Internal(_) => {
                SparkClass::SparkRuntime
            }
            CommonErrorCause::CommitStateUnknown(_) => SparkClass::CommitStateUnknown,
            CommonErrorCause::CommitValidation(_) => SparkClass::IcebergValidation,
            CommonErrorCause::Io(_)
            | CommonErrorCause::ArrowMemory(_)
            | CommonErrorCause::ArrowCompute(_)
            | CommonErrorCause::ArrowIpc(_)
            | CommonErrorCause::ArrowCDataInterface(_)
            | CommonErrorCause::FormatCsv(_)
            | CommonErrorCause::FormatJson(_)
            | CommonErrorCause::FormatParquet(_)
            | CommonErrorCause::FormatAvro(_)
            | CommonErrorCause::ArrowDictionaryKeyOverflow(_)
            | CommonErrorCause::ArrowRunEndIndexOverflow(_)
            | CommonErrorCause::ArrowOffsetOverflow(_) => SparkClass::QueryExecution,
            CommonErrorCause::ArrowDivideByZero(_)
            | CommonErrorCause::ArrowArithmeticOverflow(_) => SparkClass::Arithmetic,
            CommonErrorCause::ArrowParse(_) => SparkClass::Parse,
            CommonErrorCause::ArrowCast(message) => class_of_cast_error(message),
            // The text of a timestamp that does not have its format.
            CommonErrorCause::Execution(message)
                if message.starts_with("Error parsing timestamp") =>
            {
                SparkClass::DateTime
            }
            CommonErrorCause::Schema(_)
            | CommonErrorCause::Plan(_)
            | CommonErrorCause::Configuration(_)
            | CommonErrorCause::Execution(_) => SparkClass::Analysis,
        };
        let message = value.to_string();
        match class {
            // Iceberg's exceptions are told by their class alone.
            SparkClass::CommitStateUnknown | SparkClass::IcebergValidation => {
                Self { class, message }
            }
            class => Self::new(class, message),
        }
    }
}

/// Arrow's `CastError` message ends with "to value of <Type> type".
fn class_of_cast_error(message: &str) -> SparkClass {
    if message.contains("Boolean type") {
        SparkClass::SparkRuntime
    } else if [
        "Int8", "Int16", "Int32", "Int64", "UInt", "Float16", "Float32", "Float64", "Decimal",
    ]
    .iter()
    .any(|t| message.contains(t))
    {
        SparkClass::NumberFormat
    } else {
        SparkClass::Analysis
    }
}

impl From<SparkError> for Status {
    fn from(error: SparkError) -> Self {
        let status = spark_error_status(error);
        // Parse and analysis errors can quote the statement, and so the storage credentials that
        // the options of a view give: such a message loses them, and its details, which repeat it.
        let message =
            lakeserve_common::storage_credentials::redact_storage_options(status.message());
        match message {
            std::borrow::Cow::Borrowed(_) => status,
            std::borrow::Cow::Owned(message) => Status::new(status.code(), message),
        }
    }
}

fn spark_error_status(error: SparkError) -> Status {
    {
        match error {
            SparkError::ArrowError(e) => SparkThrowable::from(CommonErrorCause::new(&e)).into(),
            // Spark Connect clients retry requests that fail with UNAVAILABLE.
            // The delay a refusal names reaches them as `google.rpc.RetryInfo`, which PySpark's
            // retry policy waits at least.
            SparkError::DataFusionError(e) => {
                let Some(unavailable) = UnavailableError::of(&e) else {
                    return SparkThrowable::from(CommonErrorCause::new(&e)).into();
                };
                let message = truncate_grpc_message(&e.to_string());
                let mut details = ErrorDetails::new();
                if let Some(delay) = unavailable.retry_after {
                    details.set_retry_info(Some(delay));
                }
                if let Some(reason) = unavailable.admission_reason {
                    details.set_error_info(reason, "lakeserve", HashMap::new());
                }
                if unavailable.retry_after.is_some() || unavailable.admission_reason.is_some() {
                    Status::with_error_details(Code::Unavailable, message, details)
                } else {
                    Status::unavailable(message)
                }
            }
            // The text of a condition is that of Spark.
            SparkError::InvalidArgument(message) if message.starts_with('[') => {
                SparkThrowable::new(SparkClass::IllegalArgument, message).into()
            }
            e @ SparkError::MissingArgument(_) | e @ SparkError::InvalidArgument(_) => {
                SparkThrowable::new(SparkClass::IllegalArgument, e.to_string()).into()
            }
            SparkError::IoError(e) => {
                SparkThrowable::new(SparkClass::QueryExecution, e.to_string()).into()
            }
            SparkError::JsonError(e) => {
                SparkThrowable::new(SparkClass::IllegalArgument, e.to_string()).into()
            }
            SparkError::NotImplemented(s) | SparkError::NotSupported(s) => {
                SparkThrowable::new(SparkClass::UnsupportedOperation, s).into()
            }
            SparkError::AnalysisError(s) => SparkThrowable::new(SparkClass::Analysis, s).into(),
            SparkError::ParseError(s) => SparkThrowable::new(SparkClass::Parse, s).into(),
            e @ SparkError::SendError(_) => {
                Status::cancelled(truncate_grpc_message(&e.to_string()))
            }
            e @ SparkError::InternalError(_) => {
                Status::internal(truncate_grpc_message(&e.to_string()))
            }
            // Spark Connect clients retry requests that fail with UNAVAILABLE.
            e @ SparkError::Unavailable(_) => {
                Status::unavailable(truncate_grpc_message(&e.to_string()))
            }
            e @ SparkError::OperationCanceled => {
                SparkThrowable::new(SparkClass::SparkSql, e.to_string()).into()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A parse or analysis error that quotes the statement shows none of the storage credentials
    /// it gives.
    #[test]
    fn errors_quoting_storage_options_are_redacted() {
        let status = Status::from(SparkError::ParseError(
            "syntax error at: OPTIONS (path 's3://b/t', 's3.secret-access-key' 'S3CR3TVALUE', x"
                .to_string(),
        ));
        assert!(!status.message().contains("S3CR3TVALUE"), "{status:?}");
        assert!(status.message().contains("path 's3://b/t'"), "{status:?}");
        let status = Status::from(SparkError::AnalysisError("no such column".to_string()));
        assert!(status.message().contains("no such column"), "{status:?}");
    }

    #[test]
    fn an_ambiguous_commit_overrides_a_retryable_admission_error() {
        use lakeserve_common_datafusion::error::CommitStateUnknownError;

        let unavailable =
            UnavailableError::with_retry_after("busy", std::time::Duration::from_secs(2));
        let mixed = DataFusionError::Collection(vec![
            DataFusionError::External(Box::new(unavailable)),
            DataFusionError::External(Box::new(CommitStateUnknownError("timeout".into()))),
        ])
        .context("commit");
        let status = Status::from(SparkError::from(mixed));
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(
            status
                .get_details_error_info()
                .as_ref()
                .map(|info| info.reason.as_str()),
            Some(COMMIT_STATE_UNKNOWN_CLASS)
        );
        assert!(status.get_details_retry_info().is_none());
    }

    #[test]
    fn admission_status_carries_reason_and_delay() {
        let delay = std::time::Duration::from_secs(2);
        let error = UnavailableError {
            message: "busy".into(),
            admission_reason: Some("ADMISSION_FULL"),
            retry_after: Some(delay),
        };
        let status = Status::from(SparkError::from(DataFusionError::External(Box::new(error))));
        assert_eq!(status.code(), Code::Unavailable);
        let info = status.get_details_error_info();
        assert_eq!(
            info.as_ref()
                .map(|info| (info.domain.as_str(), info.reason.as_str())),
            Some(("lakeserve", "ADMISSION_FULL"))
        );
        assert_eq!(
            status
                .get_details_retry_info()
                .and_then(|info| info.retry_delay),
            Some(delay)
        );
    }

    #[test]
    fn truncate_grpc_message_preserves_tail() {
        let message = format!(
            "error start\n{}\n[UDTF_ARROW_TYPE_CONVERSION_ERROR]\n",
            "x".repeat(MAX_GRPC_STATUS_MESSAGE_LEN * 2)
        );

        let truncated = truncate_grpc_message(&message);

        assert!(truncated.len() <= MAX_GRPC_STATUS_MESSAGE_LEN);
        assert!(truncated.starts_with("error start\n"));
        assert!(truncated.contains(TRUNCATED_MARKER));
        assert!(truncated.ends_with("[UDTF_ARROW_TYPE_CONVERSION_ERROR]\n"));
    }

    #[test]
    fn a_commit_that_may_have_taken_effect_is_iceberg_s_exception() {
        use lakeserve_common_datafusion::error::CommitStateUnknownError;
        // As the catalog reports it, and as a metadata write does.
        let errors = [
            DataFusionError::External(Box::new(CommitStateUnknownError(
                "the catalog did not answer".to_string(),
            ))),
            DataFusionError::Context(
                "commit".to_string(),
                Box::new(DataFusionError::External(Box::new(
                    CommitStateUnknownError("the catalog did not answer".to_string()),
                ))),
            ),
        ];
        for error in errors {
            let status = Status::from(SparkError::DataFusionError(error));
            assert_eq!(status.code(), Code::Internal);
            assert!(status.message().contains("the catalog did not answer"));
            let info = status.get_details_error_info();
            assert_eq!(
                info.as_ref().map(|info| info.reason.as_str()),
                Some("org.apache.iceberg.exceptions.CommitStateUnknownException")
            );
            assert_eq!(
                info.as_ref().map(|info| info.domain.as_str()),
                Some("org.apache.spark")
            );
            // What Spark lists for it: PySpark maps none of these classes, and raises an
            // `UnknownException` whose `reason` names Iceberg's class.
            assert_eq!(
                info.as_ref()
                    .and_then(|info| info.metadata.get("classes"))
                    .map(String::as_str),
                Some(
                    "[\"org.apache.iceberg.exceptions.CommitStateUnknownException\",\
                     \"java.lang.RuntimeException\",\"java.lang.Exception\",\
                     \"java.lang.Throwable\"]"
                )
            );
        }
        // Other classes keep their one-class list.
        let status = Status::from(SparkThrowable::new(
            SparkClass::SparkRuntime,
            "x".to_string(),
        ));
        assert_eq!(
            status
                .get_details_error_info()
                .and_then(|info| info.metadata.get("classes").cloned()),
            Some("[\"org.apache.spark.SparkRuntimeException\"]".to_string())
        );
    }

    /// The class, the condition, the SQLSTATE and the parameters that a client reads.
    fn read(status: &Status) -> [String; 4] {
        let info = status.get_details_error_info();
        let entry = |key| {
            let info = info.as_ref();
            info.and_then(|info| info.metadata.get(key).cloned())
                .unwrap_or_default()
        };
        [
            info.as_ref()
                .map(|info| info.reason.clone())
                .unwrap_or_default(),
            entry("errorClass"),
            entry("sqlState"),
            entry("messageParameters"),
        ]
    }

    #[test]
    fn errors_of_a_condition_are_those_of_spark() {
        let cast = |target| {
            format!(
                "[CAST_INVALID_INPUT] The value 'a' of the type \"STRING\" cannot be cast to \
                 \"{target}\" because it is malformed. Correct the value as per the syntax, or change \
                 its target type. Use `try_cast` to tolerate malformed input and return NULL instead."
            )
        };
        for (message, class, condition, sql_state) in [
            (
                "[CAST_OVERFLOW_IN_TABLE_INSERT] write failed".to_string(),
                "java.lang.ArithmeticException",
                "CAST_OVERFLOW_IN_TABLE_INSERT",
                "22003",
            ),
            (
                "[NOT_NULL_ASSERT_VIOLATION] write failed".to_string(),
                "org.apache.spark.SparkRuntimeException",
                "NOT_NULL_ASSERT_VIOLATION",
                "42000",
            ),
            (
                "[SCHEMA_ALREADY_EXISTS] exists".to_string(),
                "org.apache.spark.sql.AnalysisException",
                "SCHEMA_ALREADY_EXISTS",
                "42P06",
            ),
            (
                cast("INT"),
                "java.lang.NumberFormatException",
                "CAST_INVALID_INPUT",
                "22018",
            ),
            (
                cast("TIMESTAMP_NTZ"),
                "java.time.DateTimeException",
                "CAST_INVALID_INPUT",
                "22018",
            ),
            (
                cast("BOOLEAN"),
                "org.apache.spark.SparkRuntimeException",
                "CAST_INVALID_INPUT",
                "22018",
            ),
        ] {
            // The same whatever layer reports it.
            for cause in [
                CommonErrorCause::Execution(message.clone()),
                CommonErrorCause::Unknown(message.clone()),
                CommonErrorCause::Plan(message.clone()),
            ] {
                let status = Status::from(SparkThrowable::from(cause));
                let [found, name, state, _] = read(&status);
                assert_eq!(
                    [found.as_str(), &name, &state],
                    [class, condition, sql_state]
                );
                let end = format!(" SQLSTATE: {sql_state}");
                assert!(status.message().ends_with(&end), "{}", status.message());
            }
        }
        let error = SparkThrowable::from(CommonErrorCause::Execution(cast("INT")));
        let [.., parameters] = read(&Status::from(error));
        assert_eq!(
            parameters,
            r#"{"expression":"'a'","sourceType":"\"STRING\"","targetType":"\"INT\""}"#
        );

        // A condition that several exceptions have keeps the class of its cause.
        let message = "[INVALID_CONF_VALUE.TIME_ZONE] text. SQLSTATE: 22022";
        let error = SparkError::InvalidArgument(message.to_string());
        let status = Status::from(error);
        assert_eq!(
            read(&status),
            [
                "java.lang.IllegalArgumentException",
                "INVALID_CONF_VALUE.TIME_ZONE",
                "22022",
                ""
            ]
        );
        assert!(status.message().ends_with(message), "{}", status.message());
        // So does one that Spark does not know.
        let status = Status::from(SparkError::AnalysisError("[NOPE] text".to_string()));
        let class = "org.apache.spark.sql.AnalysisException";
        assert_eq!(read(&status), [class, "NOPE", "", ""]);
        assert_eq!(status.message(), "[NOPE] text");
    }

    #[test]
    fn execution_timestamp_parse_error_maps_to_datetime_exception() {
        let error = SparkThrowable::from(CommonErrorCause::Execution(
            "Error parsing timestamp from '2023-01-01' using format '%d-%m-%Y': input contains invalid characters".to_string(),
        ));
        assert_eq!(error.class.name(), "java.time.DateTimeException");
    }
}
