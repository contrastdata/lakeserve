use std::fmt;

use datafusion_common::DataFusionError;
use lakeserve_common_datafusion::error::CommitStateUnknownError;
use thiserror::Error;

pub type CatalogResult<T> = Result<T, CatalogError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogObject {
    Catalog,
    Database,
    Schema,
    Namespace,
    Table,
    View,
    Function,
    TemporaryView,
    SessionVariable,
    LogicalPlan,
}

impl fmt::Display for CatalogObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            CatalogObject::Catalog => "Catalog",
            CatalogObject::Database => "Database",
            CatalogObject::Schema => "Schema",
            CatalogObject::Namespace => "Namespace",
            CatalogObject::Table => "Table",
            CatalogObject::View => "View",
            CatalogObject::Function => "Function",
            CatalogObject::TemporaryView => "Temporary View",
            CatalogObject::SessionVariable => "Variable",
            CatalogObject::LogicalPlan => "Logical Plan",
        };
        write!(f, "{name}")
    }
}

#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("error in DataFusion: {0}")]
    DataFusionError(#[from] DataFusionError),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("{0} not found: {1}")]
    NotFound(CatalogObject, String),
    #[error("{}", already_exists_message(.0, .1))]
    AlreadyExists(CatalogObject, String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("not supported: {0}")]
    NotSupported(String),
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("authentication expired: {0}")]
    AuthExpired(String),
    #[error("rate limited: {0}")]
    RateLimited(String),
    #[error("resource exhausted: {0}")]
    ResourceExhausted(String),
    #[error("read-only catalog object: {0}")]
    ReadOnly(String),
    #[error("unsupported catalog capability: {0}")]
    UnsupportedCapability(String),
    #[error("stale lakehouse metadata: {0}")]
    StaleMetadata(String),
    #[error("{0}")]
    CommitStateUnknown(#[from] CommitStateUnknownError),
    #[error("commit rejected: {0}")]
    CommitRejected(String),
    #[error("credential unavailable: {0}")]
    CredentialUnavailable(String),
    #[error("cross-format metadata conversion lag: {0}")]
    ConversionLag(String),
    #[error("cross-format metadata conversion failed: {0}")]
    ConversionFailed(String),
    #[error("remote catalog protocol error: {0}")]
    RemoteProtocol(String),
    #[error("internal error: {0}")]
    Internal(String),
    #[error("external error: {0}")]
    External(String),
    /// The catalog could not be reached and no held state was fresh enough. Retryable.
    #[error("catalog unavailable: {0}")]
    Unavailable(String),
}

/// The message of an object that already exists, with Spark's error class where it has one.
fn already_exists_message(object: &CatalogObject, name: &str) -> String {
    match object {
        CatalogObject::Table | CatalogObject::View | CatalogObject::TemporaryView => format!(
            "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view {name} because it \
             already exists."
        ),
        CatalogObject::Database | CatalogObject::Schema | CatalogObject::Namespace => format!(
            "[SCHEMA_ALREADY_EXISTS] Cannot create schema {name} because it already exists."
        ),
        _ => format!("{object} already exists: {name}"),
    }
}
