use thiserror::Error;

pub type Result<T> = std::result::Result<T, MaintenanceError>;

#[derive(Debug, Error)]
pub enum MaintenanceError {
    /// The table changed under an action: an input file was removed, or a delete landed on one,
    /// after the action was planned. The scheduler plans again from fresh state.
    #[error("maintenance conflict: {0}")]
    Conflict(String),
    /// Any other failure of the backend. The scheduler backs off and tries again.
    #[error("maintenance backend error: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("invalid maintenance configuration: {0}")]
    InvalidConfig(String),
    #[error("invalid value {value:?} for table property {key}")]
    InvalidProperty { key: String, value: String },
}

impl MaintenanceError {
    /// Wraps a backend's own error.
    pub fn backend(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Backend(error.into())
    }

    /// Whether the scheduler retries on fresh state instead of backing off.
    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::Conflict(_))
    }
}
