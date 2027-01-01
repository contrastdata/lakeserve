use std::fmt;

use datafusion_common::DataFusionError;
use lakeserve_common::error_condition::{condition_message, quoted_name};
use lakeserve_common_datafusion::catalog::TableStatus;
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
    /// What a table location holds, for a table that is no longer there.
    TableMetadata,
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
            CatalogObject::TableMetadata => "Table metadata",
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
    #[error("{}", not_found_message(.0, .1))]
    NotFound(CatalogObject, String),
    #[error("{}", already_exists_message(.0, .1))]
    AlreadyExists(CatalogObject, String),
    /// The schema of this name holds objects, and is dropped only with them.
    #[error("{}", condition_message("SCHEMA_NOT_EMPTY", &[("schemaName", &quoted_as_written(.0))]))]
    SchemaNotEmpty(String),
    /// No function that a statement can reach has the name.
    #[error("{0}")]
    UnresolvedRoutine(String),
    /// One of Spark's error conditions, with its message: see [`CatalogError::condition`].
    #[error("{0}")]
    Condition(String),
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

impl CatalogError {
    /// The error of Spark's condition `name`, whose text has `parameters`: see
    /// [`condition_message`].
    pub fn condition(name: &str, parameters: &[(&str, &str)]) -> Self {
        Self::Condition(condition_message(name, parameters))
    }

    /// The error of `operation`, which is for tables, on `view`. Some have an `ALTER VIEW` instead.
    pub fn expect_table(operation: &str, view: &TableStatus, has_view_variant: bool) -> Self {
        let name = match has_view_variant {
            true => "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
            false => "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
        };
        let view = view.quoted_name();
        Self::condition(name, &[("operation", operation), ("viewName", &view)])
    }

    /// The error of `operation`, which is for views, on `table`. Some have an `ALTER TABLE` instead.
    pub fn expect_view(operation: &str, table: &TableStatus, has_table_variant: bool) -> Self {
        let name = match has_table_variant {
            true => "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE",
            false => "EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE",
        };
        let table = table.quoted_name();
        Self::condition(name, &[("operation", operation), ("tableName", &table)])
    }
}

/// `name`, of which some parts may be quoted, as Spark's messages write it: with every part quoted.
fn quoted_as_written(name: &str) -> String {
    let mut in_quotes = false;
    let parts = name.split(|c| {
        in_quotes ^= c == '`';
        c == '.' && !in_quotes
    });
    let parts = parts.map(|part| {
        let written = part.strip_prefix('`').and_then(|x| x.strip_suffix('`'));
        written.map_or_else(|| part.to_string(), |x| x.replace("``", "`"))
    });
    quoted_name(&parts.collect::<Vec<_>>())
}

/// The message of an object that is not there, with Spark's error class where it has one.
fn not_found_message(object: &CatalogObject, name: &str) -> String {
    let quoted = &quoted_as_written(name);
    match object {
        CatalogObject::Table | CatalogObject::View | CatalogObject::TemporaryView => {
            condition_message("TABLE_OR_VIEW_NOT_FOUND", &[("relationName", quoted)])
        }
        CatalogObject::Database | CatalogObject::Schema | CatalogObject::Namespace => {
            condition_message("SCHEMA_NOT_FOUND", &[("schemaName", quoted)])
        }
        CatalogObject::Function => {
            condition_message("ROUTINE_NOT_FOUND", &[("routineName", quoted)])
        }
        CatalogObject::TableMetadata => {
            format!("[TABLE_OR_VIEW_NOT_FOUND] {object} not found: {name}")
        }
        _ => format!("{object} not found: {name}"),
    }
}

/// The message of an object that already exists, with Spark's error class where it has one.
fn already_exists_message(object: &CatalogObject, name: &str) -> String {
    let quoted = &quoted_as_written(name);
    match object {
        CatalogObject::Table | CatalogObject::View => {
            condition_message("TABLE_OR_VIEW_ALREADY_EXISTS", &[("relationName", quoted)])
        }
        CatalogObject::TemporaryView => condition_message(
            "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS",
            &[("relationName", quoted)],
        ),
        CatalogObject::Database | CatalogObject::Schema | CatalogObject::Namespace => {
            condition_message("SCHEMA_ALREADY_EXISTS", &[("schemaName", quoted)])
        }
        CatalogObject::Function => condition_message(
            "ROUTINE_ALREADY_EXISTS",
            &[
                ("routineName", quoted),
                ("newRoutineType", "routine"),
                ("existingRoutineType", "routine"),
            ],
        ),
        _ => format!("{object} already exists: {name}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_quote_names() {
        for (name, expected) in [
            ("t", "`t`"),
            ("a.t", "`a`.`t`"),
            ("`a.b`.t", "`a.b`.`t`"),
            ("`a``.b`.`c`", "`a``.b`.`c`"),
        ] {
            assert_eq!(quoted_as_written(name), expected);
        }
    }
}
