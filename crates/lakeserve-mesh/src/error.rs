use thiserror::Error;

use crate::proto::{ErrorKind, ErrorMessage};

pub type MeshResult<T> = Result<T, MeshError>;

#[derive(Debug, Error)]
pub enum MeshError {
    #[error("mesh I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("mesh protocol error: {0}")]
    Protocol(String),
    #[error("mesh authentication failed: {0}")]
    Authentication(String),
    #[error("mesh connection closed")]
    Closed,
    #[error("mesh timeout: {0}")]
    Timeout(String),
    #[error("mesh stream cancelled")]
    Cancelled,
    #[error("remote error: {}", .0.message)]
    Remote(ErrorMessage),
}

impl MeshError {
    /// Whether the peer or the connection to it was lost, so that the work may run elsewhere.
    pub fn is_retryable(&self) -> bool {
        match self {
            MeshError::Closed | MeshError::Io(_) | MeshError::Timeout(_) => true,
            MeshError::Remote(error) => error.retryable,
            _ => false,
        }
    }

    /// Whether the peer's work ran out of memory.
    pub fn is_resources_exhausted(&self) -> bool {
        matches!(self, MeshError::Remote(error) if error.kind() == ErrorKind::ResourcesExhausted)
    }
}
