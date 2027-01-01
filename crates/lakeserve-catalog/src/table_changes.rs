//! What `ALTER TABLE` can change of a table, by its format.
//!
//! Lakehouse tables have metadata that says which schema each of their files has. Other tables
//! are only files, which stay as they were written: a change must leave them readable.

use datafusion::arrow::datatypes::{Field, Schema};
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec::ColumnChange;
use lakeserve_common_datafusion::catalog::{TableColumnStatus, TableKind, TableStatus};
use lakeserve_common_datafusion::column_change::alter_schema;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::type_metadata::ColumnType;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_source::datasource::{DataSourceRegistry, is_lakehouse_format};

use crate::error::{CatalogError, CatalogResult};
use crate::provider::AlterTableOptions;

impl AlterTableOptions {
    /// The statement that makes the change, as errors name it.
    fn statement(&self) -> &'static str {
        match self {
            Self::SetTableProperties { .. } => "ALTER TABLE ... SET TBLPROPERTIES",
            Self::UnsetTableProperties { .. } => "ALTER TABLE ... UNSET TBLPROPERTIES",
            Self::SetLocation { .. } => "ALTER TABLE ... SET LOCATION ...",
            Self::ReplaceColumns { .. } => "ALTER TABLE ... REPLACE COLUMNS",
            Self::AlterColumnDefault { .. } => "ALTER TABLE ... ALTER COLUMN",
            Self::AlterColumns { changes, .. } => match changes.first() {
                Some(ColumnChange::Add { .. }) => "ALTER TABLE ... ADD COLUMNS",
                Some(ColumnChange::Drop { .. }) => "ALTER TABLE ... DROP COLUMNS",
                Some(ColumnChange::Rename { .. }) => "ALTER TABLE ... RENAME COLUMN",
                _ => "ALTER TABLE ... ALTER COLUMN",
            },
            _ => "ALTER TABLE",
        }
    }

    fn column_changes(&self) -> &[ColumnChange<ColumnType>] {
        match self {
            Self::AlterColumns { changes, .. } => changes,
            _ => &[],
        }
    }

    /// The name of the operation if it is one of Iceberg tables with a location.
    fn iceberg_operation(&self) -> Option<&'static str> {
        match self {
            Self::Index(_) => Some("indexes"),
            Self::AlterSnapshotReference { .. } => Some("snapshot references"),
            Self::AlterIdentifierFields { .. } => Some("identifier fields"),
            Self::SetWriteOrder { .. } => Some("a write order"),
            Self::AlterPartitionSpec { .. } | Self::SetPartitioning { .. } => {
                Some("changes of its partitioning")
            }
            _ => None,
        }
    }
}

/// Fails if `table` cannot have the changes of `options`.
pub(crate) fn check_change<C: SessionExtensionAccessor>(
    ctx: &C,
    table: &TableStatus,
    options: &AlterTableOptions,
) -> CatalogResult<()> {
    let TableKind::Table {
        columns,
        format,
        location,
        ..
    } = &table.kind
    else {
        return Err(CatalogError::expect_table(options.statement(), table, true));
    };
    if let Some(operation) = options.iceberg_operation()
        && (location.is_none() || !format.eq_ignore_ascii_case("iceberg"))
    {
        return Err(unsupported(table, operation));
    }
    if is_lakehouse_format(format) {
        return Ok(());
    }
    let changes = options.column_changes();
    let any = |of: fn(&ColumnChange<ColumnType>) -> bool| changes.iter().any(of);
    if any(|change| matches!(change, ColumnChange::Rename { .. })) {
        return Err(unsupported(table, "RENAME COLUMN"));
    }
    // The columns of a CSV file are known by their position. A line can lack the last ones.
    let moves_columns = any(|change| {
        use ColumnChange::{Add, Drop, Position};
        matches!(
            change,
            Add {
                position: Some(_),
                ..
            } | Drop { .. }
                | Position { .. }
        )
    });
    if format.eq_ignore_ascii_case("csv")
        && (moves_columns || matches!(options, AlterTableOptions::ReplaceColumns { .. }))
    {
        return Err(CatalogError::NotSupported(
            "Columns of a CSV table can only be added after the others: its files have them by position"
                .to_string(),
        ));
    }
    if let AlterTableOptions::AlterColumns { case_sensitive, .. } = options {
        check_types(ctx, table, format, columns, changes, *case_sensitive)?;
    }
    Ok(())
}

/// Fails if `changes` give a column of files in `format` a type that they cannot be read as.
fn check_types<C: SessionExtensionAccessor>(
    ctx: &C,
    table: &TableStatus,
    format: &str,
    columns: &[TableColumnStatus],
    changes: &[ColumnChange<ColumnType>],
    case_sensitive: bool,
) -> CatalogResult<()> {
    let fields = columns.iter().map(TableColumnStatus::field);
    let mut schema = Schema::new(fields.collect::<Vec<_>>());
    for change in changes {
        let changed = alter_schema(&schema, std::slice::from_ref(change), case_sensitive)?;
        if let ColumnChange::Type { path, .. } = change {
            let pairs = schema.fields().iter().zip(changed.fields());
            let Some((from, to)) = pairs.into_iter().find(|(from, to)| from != to) else {
                continue;
            };
            let sources = ctx.extension::<DataSourceRegistry>()?;
            let source = sources.get_data_source(format)?;
            if !source.can_read_as(from.data_type(), to.data_type()) {
                return Err(type_change(table, path, from, to));
            }
        }
        schema = changed;
    }
    Ok(())
}

fn type_change(table: &TableStatus, path: &[String], from: &Field, to: &Field) -> CatalogError {
    // The error is of the whole column for a change within it.
    let name = quoted_name(&path[..1]);
    CatalogError::condition(
        "NOT_SUPPORTED_CHANGE_COLUMN",
        &[
            ("table", &table.quoted_name()),
            ("originName", &name),
            ("originType", &format!("\"{}\"", spark_sql_type(from))),
            ("newName", &name),
            ("newType", &format!("\"{}\"", spark_sql_type(to))),
        ],
    )
}

fn unsupported(table: &TableStatus, operation: &str) -> CatalogError {
    CatalogError::condition(
        "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        &[
            ("tableName", &table.quoted_name()),
            ("operation", operation),
        ],
    )
}
