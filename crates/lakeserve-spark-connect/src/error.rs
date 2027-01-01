use std::collections::HashMap;
use std::num::ParseIntError;
use std::str::ParseBoolError;
use std::sync::PoisonError;

use datafusion::arrow::error::ArrowError;
use datafusion::common::DataFusionError;
use lakeserve_common::actor::ActorSendError;
use lakeserve_common::error::CommonError;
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
            SqlError::SqlParserError(e) => SparkError::InvalidArgument(e.to_string()),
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

#[derive(Debug, Clone)]
#[expect(clippy::enum_variant_names)]
pub(crate) enum SparkThrowable {
    ParseException(String),
    AnalysisException(String),
    QueryExecutionException(String),
    NumberFormatException(String),
    IllegalArgumentException(String),
    ArithmeticException(String),
    UnsupportedOperationException(String),
    ArrayIndexOutOfBoundsException(String),
    DateTimeException(String),
    SparkRuntimeException(String),
    SparkSqlException(String),
    IcebergValidationException(String),
    /// A write whose commit may have taken effect although it failed, which Spark with Iceberg
    /// reports as Iceberg's exception, unwrapped, so that a client can tell it by its class.
    CommitStateUnknownException(String),
}

/// The class of [`SparkThrowable::CommitStateUnknownException`].
pub(crate) const COMMIT_STATE_UNKNOWN_CLASS: &str =
    "org.apache.iceberg.exceptions.CommitStateUnknownException";

impl SparkThrowable {
    pub fn message(&self) -> &str {
        match self {
            SparkThrowable::ParseException(message)
            | SparkThrowable::AnalysisException(message)
            | SparkThrowable::QueryExecutionException(message)
            | SparkThrowable::NumberFormatException(message)
            | SparkThrowable::IllegalArgumentException(message)
            | SparkThrowable::ArithmeticException(message)
            | SparkThrowable::UnsupportedOperationException(message)
            | SparkThrowable::ArrayIndexOutOfBoundsException(message)
            | SparkThrowable::DateTimeException(message)
            | SparkThrowable::SparkRuntimeException(message)
            | SparkThrowable::SparkSqlException(message)
            | SparkThrowable::IcebergValidationException(message)
            | SparkThrowable::CommitStateUnknownException(message) => message,
        }
    }

    pub fn class_name(&self) -> &'static str {
        match self {
            SparkThrowable::ParseException(_) => {
                "org.apache.spark.sql.catalyst.parser.ParseException"
            }
            SparkThrowable::AnalysisException(_) => "org.apache.spark.sql.AnalysisException",
            SparkThrowable::QueryExecutionException(_) => {
                "org.apache.spark.sql.execution.QueryExecutionException"
            }
            SparkThrowable::NumberFormatException(_) => "java.lang.NumberFormatException",
            SparkThrowable::IllegalArgumentException(_) => "java.lang.IllegalArgumentException",
            SparkThrowable::ArithmeticException(_) => "java.lang.ArithmeticException",
            SparkThrowable::UnsupportedOperationException(_) => {
                "java.lang.UnsupportedOperationException"
            }
            SparkThrowable::ArrayIndexOutOfBoundsException(_) => {
                "java.lang.ArrayIndexOutOfBoundsException"
            }
            SparkThrowable::DateTimeException(_) => "java.time.DateTimeException",
            SparkThrowable::SparkRuntimeException(_) => "org.apache.spark.SparkRuntimeException",
            SparkThrowable::SparkSqlException(_) => "org.apache.spark.SparkSQLException",
            SparkThrowable::IcebergValidationException(_) => {
                "org.apache.iceberg.exceptions.ValidationException"
            }
            SparkThrowable::CommitStateUnknownException(_) => COMMIT_STATE_UNKNOWN_CLASS,
        }
    }

    /// The class and the superclasses that Spark Connect lists in an error's `classes`, which
    /// clients match: Spark lists every superclass but `Object`, and no interfaces.
    fn classes(&self) -> Vec<&'static str> {
        let superclasses: &[&str] = match self {
            SparkThrowable::CommitStateUnknownException(_) => &[
                "java.lang.RuntimeException",
                "java.lang.Exception",
                "java.lang.Throwable",
            ],
            _ => &[],
        };
        std::iter::once(self.class_name())
            .chain(superclasses.iter().copied())
            .collect()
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

/// The Spark error condition a message starts with, as in `[CONDITION.SUBCONDITION] text`,
/// also after the `kind: ` prefixes that wrapping errors put in front of it.
fn error_condition(message: &str) -> Option<&str> {
    std::iter::once(message)
        .chain(message.match_indices(": [").map(|(i, _)| &message[i + 2..]))
        .find_map(leading_condition)
}

fn leading_condition(message: &str) -> Option<&str> {
    let (condition, _) = message.strip_prefix('[')?.split_once(']')?;
    let valid = condition.starts_with(|c: char| c.is_ascii_uppercase())
        && condition
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_' || c == '.');
    valid.then_some(condition)
}

impl From<SparkThrowable> for Status {
    fn from(throwable: SparkThrowable) -> Status {
        let class = throwable.class_name();

        let mut metadata = HashMap::new();
        // We do not add the "stackTrace" field since the Java stack trace is not available.
        metadata.insert(
            "classes".into(),
            format!(
                "[{}]",
                throwable
                    .classes()
                    .iter()
                    .map(|class| format!("\"{class}\""))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        );
        if let Some(condition) = error_condition(throwable.message()) {
            metadata.insert("errorClass".into(), condition.to_string());
        }

        let mut details = ErrorDetails::new();
        details.set_error_info(class, "org.apache.spark", metadata);

        // Truncate the message if it exceeds the maximum length.
        // gRPC has a hard limit of 16384 bytes for total metadata size.
        // Both `grpc-message` and `grpc-status-details-bin` encode the message,
        // so long messages can easily exceed the limit.
        let message = truncate_grpc_message(throwable.message());

        // The original Spark Connect server implementation uses the "INTERNAL" status code
        // for all Spark exceptions, so we do the same here.
        // Reference: org.apache.spark.sql.connect.utils.ErrorUtils#buildStatusFromThrowable
        Status::with_error_details(Code::Internal, message, details)
    }
}

impl From<CommonErrorCause> for SparkThrowable {
    fn from(value: CommonErrorCause) -> Self {
        match value {
            CommonErrorCause::NotImplemented(x) => SparkThrowable::UnsupportedOperationException(x),
            CommonErrorCause::InvalidArgument(x) => SparkThrowable::IllegalArgumentException(x),
            CommonErrorCause::Unknown(x)
                if matches!(
                    error_condition(&x),
                    Some("TABLE_OR_VIEW_ALREADY_EXISTS" | "SCHEMA_ALREADY_EXISTS")
                ) =>
            {
                SparkThrowable::AnalysisException(x)
            }
            CommonErrorCause::Unknown(x) | CommonErrorCause::Internal(x) => {
                SparkThrowable::SparkRuntimeException(x)
            }
            CommonErrorCause::CommitStateUnknown(x) => {
                SparkThrowable::CommitStateUnknownException(x)
            }
            CommonErrorCause::CommitValidation(x) => SparkThrowable::IcebergValidationException(x),
            CommonErrorCause::Io(x)
            | CommonErrorCause::ArrowMemory(x)
            | CommonErrorCause::ArrowCompute(x)
            | CommonErrorCause::ArrowIpc(x)
            | CommonErrorCause::ArrowCDataInterface(x)
            | CommonErrorCause::FormatCsv(x)
            | CommonErrorCause::FormatJson(x)
            | CommonErrorCause::FormatParquet(x)
            | CommonErrorCause::FormatAvro(x)
            | CommonErrorCause::ArrowDictionaryKeyOverflow(x)
            | CommonErrorCause::ArrowRunEndIndexOverflow(x)
            | CommonErrorCause::ArrowOffsetOverflow(x) => {
                SparkThrowable::QueryExecutionException(x)
            }
            CommonErrorCause::ArrowDivideByZero(x)
            | CommonErrorCause::ArrowArithmeticOverflow(x) => {
                SparkThrowable::ArithmeticException(x)
            }
            CommonErrorCause::ArrowParse(x) => SparkThrowable::ParseException(x),
            CommonErrorCause::ArrowCast(x) => cast_error_to_throwable(x),
            CommonErrorCause::Schema(x)
            | CommonErrorCause::Plan(x)
            | CommonErrorCause::Configuration(x) => SparkThrowable::AnalysisException(x),
            CommonErrorCause::Execution(x) => {
                if error_condition(&x) == Some("CAST_OVERFLOW_IN_TABLE_INSERT") {
                    SparkThrowable::ArithmeticException(x)
                } else if matches!(
                    error_condition(&x),
                    Some(
                        "NOT_NULL_ASSERT_VIOLATION"
                            | "MERGE_CARDINALITY_VIOLATION"
                            | "INVALID_INDEX_OF_ZERO"
                    )
                ) {
                    SparkThrowable::SparkRuntimeException(x)
                } else if is_timestamp_parse_error(&x) {
                    SparkThrowable::DateTimeException(x)
                } else if is_array_index_out_of_bounds_error(&x) {
                    SparkThrowable::ArrayIndexOutOfBoundsException(x)
                } else {
                    SparkThrowable::AnalysisException(x)
                }
            }
        }
    }
}

fn is_timestamp_parse_error(message: &str) -> bool {
    message.starts_with("Error parsing timestamp")
}

fn is_array_index_out_of_bounds_error(message: &str) -> bool {
    message.contains("[INVALID_ARRAY_INDEX]")
        || message.contains("[INVALID_ARRAY_INDEX_IN_ELEMENT_AT]")
}

fn cast_error_to_throwable(message: String) -> SparkThrowable {
    // Spark ANSI cast failures map by target type:
    //   numeric target -> NumberFormatException   (CAST('abc' AS DOUBLE/INT/...))
    //   boolean target -> SparkRuntimeException    (CAST('abc' AS BOOLEAN))
    // Arrow's `CastError` message ends with "to value of <Type> type".
    if message.contains("Boolean type") {
        SparkThrowable::SparkRuntimeException(message)
    } else if [
        "Int8", "Int16", "Int32", "Int64", "UInt", "Float16", "Float32", "Float64", "Decimal",
    ]
    .iter()
    .any(|t| message.contains(t))
    {
        SparkThrowable::NumberFormatException(message)
    } else {
        SparkThrowable::AnalysisException(message)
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
            e @ SparkError::MissingArgument(_) | e @ SparkError::InvalidArgument(_) => {
                SparkThrowable::IllegalArgumentException(e.to_string()).into()
            }
            SparkError::IoError(e) => SparkThrowable::QueryExecutionException(e.to_string()).into(),
            SparkError::JsonError(e) => {
                SparkThrowable::IllegalArgumentException(e.to_string()).into()
            }
            SparkError::NotImplemented(s) | SparkError::NotSupported(s) => {
                SparkThrowable::UnsupportedOperationException(s).into()
            }
            SparkError::AnalysisError(s) => SparkThrowable::AnalysisException(s).into(),
            SparkError::ParseError(s) => SparkThrowable::ParseException(s).into(),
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
                SparkThrowable::SparkSqlException(e.to_string()).into()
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
    fn runtime_catalog_conflicts_are_analysis_errors() {
        for condition in ["TABLE_OR_VIEW_ALREADY_EXISTS", "SCHEMA_ALREADY_EXISTS"] {
            let throwable = SparkThrowable::from(CommonErrorCause::Unknown(format!(
                "[{condition}] already exists"
            )));
            assert_eq!(
                throwable.class_name(),
                "org.apache.spark.sql.AnalysisException"
            );
        }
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
        let status = Status::from(SparkThrowable::SparkRuntimeException("x".to_string()));
        assert_eq!(
            status
                .get_details_error_info()
                .and_then(|info| info.metadata.get("classes").cloned()),
            Some("[\"org.apache.spark.SparkRuntimeException\"]".to_string())
        );
    }

    #[test]
    fn write_execution_errors_keep_their_spark_classes() {
        for (condition, class) in [
            (
                "CAST_OVERFLOW_IN_TABLE_INSERT",
                "java.lang.ArithmeticException",
            ),
            (
                "NOT_NULL_ASSERT_VIOLATION",
                "org.apache.spark.SparkRuntimeException",
            ),
            (
                "MERGE_CARDINALITY_VIOLATION",
                "org.apache.spark.SparkRuntimeException",
            ),
        ] {
            let throwable = SparkThrowable::from(CommonErrorCause::Execution(format!(
                "[{condition}] write failed"
            )));
            assert_eq!(throwable.class_name(), class);
            let status = Status::from(throwable);
            assert_eq!(
                status
                    .get_error_details()
                    .error_info()
                    .and_then(|info| info.metadata.get("errorClass")),
                Some(&condition.to_string())
            );
        }
    }

    #[test]
    fn error_conditions_are_read_from_the_message() {
        assert_eq!(
            error_condition("[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write"),
            Some("INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST")
        );
        assert_eq!(error_condition("[1] not a condition"), None);
        assert_eq!(
            error_condition(
                "error in DataFusion: Error during planning: [NOT_SUPPORTED_CHANGE_COLUMN] Cannot change"
            ),
            Some("NOT_SUPPORTED_CHANGE_COLUMN")
        );
        assert_eq!(error_condition("values: [1, 2] differ"), None);
        assert_eq!(error_condition("Table already exists: t"), None);

        let status = Status::from(SparkThrowable::AnalysisException(
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view `t` cannot be found.".to_string(),
        ));
        let info = status.get_error_details().error_info().cloned();
        assert_eq!(
            info.and_then(|info| info.metadata.get("errorClass").cloned()),
            Some("TABLE_OR_VIEW_NOT_FOUND".to_string())
        );
    }

    #[test]
    fn execution_timestamp_parse_error_maps_to_datetime_exception() {
        let throwable = SparkThrowable::from(CommonErrorCause::Execution(
            "Error parsing timestamp from '2023-01-01' using format '%d-%m-%Y': input contains invalid characters".to_string(),
        ));

        assert!(matches!(&throwable, SparkThrowable::DateTimeException(_)));
        assert_eq!(throwable.class_name(), "java.time.DateTimeException");
    }
}
