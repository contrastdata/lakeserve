use std::sync::PoisonError;

use datafusion::common::DataFusionError;
use lakeserve_common::actor::ActorSendError;
use thiserror::Error;

pub type SessionResult<T> = Result<T, SessionError>;

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("error in DataFusion: {0}")]
    DataFusionError(#[from] DataFusionError),
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("internal error: {0}")]
    InternalError(String),
    /// The server is at a limit for now, as gRPC's `UNAVAILABLE` says: a retry may succeed once
    /// what holds it is released.
    #[error("unavailable: {0}")]
    Unavailable(String),
}

impl SessionError {
    pub fn invalid(message: impl Into<String>) -> Self {
        SessionError::InvalidArgument(message.into())
    }

    pub fn internal(message: impl Into<String>) -> Self {
        SessionError::InternalError(message.into())
    }
}
impl<T> From<ActorSendError<T>> for SessionError {
    fn from(error: ActorSendError<T>) -> Self {
        SessionError::InternalError(error.to_string())
    }
}

impl<T> From<PoisonError<T>> for SessionError {
    fn from(error: PoisonError<T>) -> Self {
        SessionError::InternalError(error.to_string())
    }
}
