use std::collections::HashSet;
use std::fmt;
use std::fmt::Formatter;

use datafusion::arrow::error::ArrowError;
use datafusion_common::DataFusionError;
use lakeserve_common::error_condition::condition_message;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The error of Spark's condition `name`, whose text has `parameters`, found as a query runs: see
/// [`condition_message`].
pub fn condition_error(name: &str, parameters: &[(&str, &str)]) -> DataFusionError {
    DataFusionError::Execution(condition_message(name, parameters))
}

/// An error with a cause received from a remote worker.
#[derive(Debug, Clone, Error)]
#[error("remote error: {cause}")]
pub(crate) struct RemoteError {
    pub cause: CommonErrorCause,
}

/// A mutation may have committed and must not be retried automatically.
#[derive(Debug, Error)]
#[error("commit state unknown: {0}")]
pub struct CommitStateUnknownError(pub String);

/// The server cannot take the request now, for example under overload; clients may retry it.
/// A commit that conflicts with the commits made after the table state its write read.
#[derive(Debug, Error)]
#[error("{0}")]
pub struct CommitValidationError(pub String);

#[derive(Debug, Error)]
#[error("{message}")]
pub struct UnavailableError {
    pub message: String,
    /// Stable Spark Connect ErrorInfo reason for an admission refusal.
    pub admission_reason: Option<&'static str>,
    /// How long the client should wait before it retries, if the server knows.
    pub retry_after: Option<std::time::Duration>,
}

impl UnavailableError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            admission_reason: None,
            retry_after: None,
        }
    }

    pub fn with_retry_after(message: impl Into<String>, retry_after: std::time::Duration) -> Self {
        Self {
            message: message.into(),
            admission_reason: None,
            retry_after: Some(retry_after),
        }
    }

    /// Whether `error` was caused by an [`UnavailableError`].
    pub fn caused(error: &DataFusionError) -> bool {
        Self::of(error).is_some()
    }

    /// The [`UnavailableError`] that caused `error`, if one did.
    pub fn of(error: &DataFusionError) -> Option<&Self> {
        match CommonErrorCause::retryable_root(error)? {
            DataFusionError::External(e) => e.downcast_ref::<UnavailableError>(),
            _ => None,
        }
    }
}

impl From<String> for CommitStateUnknownError {
    fn from(message: String) -> Self {
        Self(message)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CommonErrorCause {
    Unknown(String),
    Internal(String),
    NotImplemented(String),
    InvalidArgument(String),
    Io(String),
    ArrowCast(String),
    ArrowMemory(String),
    ArrowParse(String),
    ArrowCompute(String),
    ArrowIpc(String),
    ArrowCDataInterface(String),
    ArrowDivideByZero(String),
    ArrowArithmeticOverflow(String),
    ArrowDictionaryKeyOverflow(String),
    ArrowRunEndIndexOverflow(String),
    ArrowOffsetOverflow(String),
    FormatCsv(String),
    FormatJson(String),
    FormatParquet(String),
    FormatAvro(String),
    Plan(String),
    Schema(String),
    Configuration(String),
    Execution(String),
    CommitStateUnknown(String),
    CommitValidation(String),
}

impl fmt::Display for CommonErrorCause {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            CommonErrorCause::Unknown(x)
            | CommonErrorCause::Internal(x)
            | CommonErrorCause::NotImplemented(x)
            | CommonErrorCause::InvalidArgument(x)
            | CommonErrorCause::Io(x)
            | CommonErrorCause::ArrowCast(x)
            | CommonErrorCause::ArrowMemory(x)
            | CommonErrorCause::ArrowParse(x)
            | CommonErrorCause::ArrowCompute(x)
            | CommonErrorCause::ArrowIpc(x)
            | CommonErrorCause::ArrowCDataInterface(x)
            | CommonErrorCause::ArrowDivideByZero(x)
            | CommonErrorCause::ArrowArithmeticOverflow(x)
            | CommonErrorCause::ArrowDictionaryKeyOverflow(x)
            | CommonErrorCause::ArrowRunEndIndexOverflow(x)
            | CommonErrorCause::ArrowOffsetOverflow(x)
            | CommonErrorCause::FormatCsv(x)
            | CommonErrorCause::FormatJson(x)
            | CommonErrorCause::FormatParquet(x)
            | CommonErrorCause::FormatAvro(x)
            | CommonErrorCause::Plan(x)
            | CommonErrorCause::Schema(x)
            | CommonErrorCause::Configuration(x)
            | CommonErrorCause::Execution(x)
            | CommonErrorCause::CommitStateUnknown(x)
            | CommonErrorCause::CommitValidation(x) => write!(f, "{x}"),
        }
    }
}

impl CommonErrorCause {
    pub fn is_retryable(&self) -> bool {
        !matches!(self, Self::CommitStateUnknown(_))
    }

    pub fn retryable_root(error: &DataFusionError) -> Option<&DataFusionError> {
        Self::new(error).is_retryable().then(|| error.find_root())
    }

    fn build(
        error: &(dyn std::error::Error + 'static),
        seen: &mut HashSet<*const dyn std::error::Error>,
    ) -> Self {
        let ptr = error as *const _;
        if seen.contains(&ptr) {
            return Self::Unknown("circular error reference".to_string());
        }
        seen.insert(ptr);
        if let Some(e) = error.downcast_ref::<ArrowError>() {
            return match e {
                ArrowError::NotYetImplemented(x) => Self::NotImplemented(x.clone()),
                ArrowError::ExternalError(e) => Self::build(e.as_ref(), seen),
                ArrowError::CastError(x) => Self::ArrowCast(x.clone()),
                ArrowError::MemoryError(x) => Self::ArrowMemory(x.clone()),
                ArrowError::ParseError(x) => Self::ArrowParse(x.clone()),
                ArrowError::SchemaError(x) => Self::Schema(x.clone()),
                ArrowError::ComputeError(x) => Self::ArrowCompute(x.clone()),
                ArrowError::DivideByZero => Self::ArrowDivideByZero("divide by zero".to_string()),
                ArrowError::ArithmeticOverflow(x) => Self::ArrowArithmeticOverflow(x.clone()),
                ArrowError::CsvError(x) => Self::FormatCsv(x.clone()),
                ArrowError::JsonError(x) => Self::FormatJson(x.clone()),
                ArrowError::IoError(message, e) => Self::Io(format!("{message}: {e}")),
                ArrowError::IpcError(x) => Self::ArrowIpc(x.clone()),
                ArrowError::InvalidArgumentError(x) => Self::InvalidArgument(x.clone()),
                ArrowError::ParquetError(x) => Self::FormatParquet(x.clone()),
                ArrowError::AvroError(x) => Self::FormatAvro(x.clone()),
                ArrowError::CDataInterface(x) => Self::ArrowCDataInterface(x.clone()),
                ArrowError::DictionaryKeyOverflowError => {
                    Self::ArrowDictionaryKeyOverflow("dictionary key overflow".to_string())
                }
                ArrowError::RunEndIndexOverflowError => {
                    Self::ArrowRunEndIndexOverflow("run-end index overflow".to_string())
                }
                ArrowError::OffsetOverflowError(x) => {
                    Self::ArrowOffsetOverflow(format!("offset overflow: {x}"))
                }
            };
        }

        if let Some(e) = error.downcast_ref::<DataFusionError>() {
            return match e {
                DataFusionError::ArrowError(e, _) => Self::build(e.as_ref(), seen),
                DataFusionError::ParquetError(e) => Self::FormatParquet(e.to_string()),
                DataFusionError::ObjectStore(e) => Self::Io(e.to_string()),
                DataFusionError::IoError(e) => Self::Io(e.to_string()),
                DataFusionError::NotImplemented(x) => Self::NotImplemented(x.clone()),
                DataFusionError::Internal(x) => Self::Internal(x.clone()),
                DataFusionError::Plan(x) => Self::Plan(x.clone()),
                DataFusionError::Configuration(x) => Self::Configuration(x.clone()),
                DataFusionError::SchemaError(e, _) => Self::Schema(e.to_string()),
                DataFusionError::Execution(x) => Self::Execution(x.clone()),
                DataFusionError::ExecutionJoin(e) => Self::Execution(e.to_string()),
                DataFusionError::ResourcesExhausted(x) => Self::Execution(x.clone()),
                DataFusionError::External(e) => Self::build(e.as_ref(), seen),
                DataFusionError::Context(_, e) => Self::build(e.as_ref(), seen),
                DataFusionError::Substrait(x) => Self::Unknown(x.clone()),
                DataFusionError::Diagnostic(_, e) => Self::build(e.as_ref(), seen),
                DataFusionError::Collection(errors) => {
                    let causes = errors
                        .iter()
                        .map(|e| Self::build(e, seen))
                        .collect::<Vec<_>>();
                    causes
                        .iter()
                        .find(|cause| !cause.is_retryable())
                        .or_else(|| causes.first())
                        .cloned()
                        .unwrap_or_else(|| Self::Unknown("empty error collection".to_string()))
                }
                DataFusionError::Shared(e) => Self::build(e.as_ref(), seen),
                DataFusionError::Ffi(x) => Self::Unknown(x.clone()),
            };
        }

        if let Some(e) = error.downcast_ref::<RemoteError>() {
            return e.cause.clone();
        }

        if let Some(e) = error.downcast_ref::<CommitStateUnknownError>() {
            return Self::CommitStateUnknown(e.to_string());
        }

        if let Some(e) = error.downcast_ref::<CommitValidationError>() {
            return Self::CommitValidation(e.to_string());
        }

        if let Some(e) = error.source() {
            Self::build(e, seen)
        } else {
            Self::Unknown(error.to_string())
        }
    }

    /// Recursively traverse the error source and determine the best error cause
    /// from the innermost error.
    pub fn new(error: &(dyn std::error::Error + 'static)) -> Self {
        Self::build(error, &mut HashSet::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_preserves_a_nonretryable_commit_in_a_collection() {
        let conflict =
            DataFusionError::External(Box::new(CommitValidationError("conflict".into())));
        let unknown =
            DataFusionError::External(Box::new(CommitStateUnknownError("timeout".into())));
        let collection = DataFusionError::Collection(vec![conflict, unknown]);
        for cause in [
            CommonErrorCause::new(&collection),
            CommonErrorCause::new(&collection.context("procedure")),
        ] {
            assert!(
                matches!(cause, CommonErrorCause::CommitStateUnknown(_)),
                "{cause:?}"
            );
            assert!(!cause.is_retryable());
        }
    }

    #[test]
    fn arrow_errors_in_datafusion_errors_keep_their_cause() {
        let error = DataFusionError::from(ArrowError::ArithmeticOverflow("overflow".to_string()));
        assert!(matches!(
            CommonErrorCause::new(&error),
            CommonErrorCause::ArrowArithmeticOverflow(message) if message == "overflow"
        ));
    }
}
