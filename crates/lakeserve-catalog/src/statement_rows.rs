//! The rows of `SHOW` and `DESCRIBE` statements, with the columns that Spark gives them. What the
//! functions of the catalog API return has other columns, from the display of the session's
//! [`PlanService`](lakeserve_common_datafusion::session::plan::PlanService).

use lakeserve_common_datafusion::catalog::{
    CatalogPartitionField, DatabaseStatus, PartitionTransform, TableColumnStatus, TableStatus,
};
use lakeserve_common_datafusion::session::plan::PlanFormatter;
use serde::{Deserialize, Serialize};

use crate::create_statement::partition_field;
use crate::error::CatalogResult;
use crate::utils::quote_names_if_needed;

#[derive(Serialize, Deserialize)]
pub(crate) struct ShowCatalogsRow {
    pub(crate) catalog: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ShowCurrentNamespaceRow {
    pub(crate) catalog: String,
    pub(crate) namespace: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ShowDatabasesRow {
    namespace: String,
}

impl From<DatabaseStatus> for ShowDatabasesRow {
    fn from(status: DatabaseStatus) -> Self {
        Self {
            namespace: quote_names_if_needed(&status.database),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ShowTablesRow {
    namespace: String,
    table_name: String,
    is_temporary: bool,
}

impl From<TableStatus> for ShowTablesRow {
    fn from(status: TableStatus) -> Self {
        Self {
            namespace: quote_names_if_needed(&status.database),
            is_temporary: status.kind.is_temporary(),
            table_name: status.name,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ShowViewsRow {
    namespace: String,
    view_name: String,
    is_temporary: bool,
}

impl From<TableStatus> for ShowViewsRow {
    fn from(status: TableStatus) -> Self {
        Self {
            namespace: quote_names_if_needed(&status.database),
            is_temporary: status.kind.is_temporary(),
            view_name: status.name,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ShowTableExtendedRow {
    namespace: String,
    table_name: String,
    is_temporary: bool,
    information: String,
}

impl TryFrom<TableStatus> for ShowTableExtendedRow {
    type Error = datafusion_common::DataFusionError;

    fn try_from(status: TableStatus) -> Result<Self, Self::Error> {
        Ok(Self {
            namespace: quote_names_if_needed(&status.database),
            is_temporary: status.kind.is_temporary(),
            information: status.show_table_extended_information()?,
            table_name: status.name,
        })
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ShowColumnsRow {
    col_name: String,
}

impl From<TableColumnStatus> for ShowColumnsRow {
    fn from(status: TableColumnStatus) -> Self {
        Self {
            col_name: status.name,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ShowFunctionsRow {
    pub(crate) function: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct DescribeFunctionRow {
    pub(crate) function_desc: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct DescribeDatabaseRow {
    pub(crate) info_name: String,
    pub(crate) info_value: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct DescribeTableRow {
    col_name: String,
    data_type: String,
    comment: Option<String>,
}

impl DescribeTableRow {
    /// A row that is not about a column. Only the comment of a column can be NULL.
    fn about(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            col_name: name.into(),
            data_type: value.into(),
            comment: Some(String::new()),
        }
    }

    fn column(column: &TableColumnStatus, formatter: &dyn PlanFormatter) -> Self {
        Self {
            col_name: column.name.clone(),
            data_type: formatter
                .data_type_to_simple_string(&column.data_type)
                .unwrap_or_else(|_| "invalid".to_string()),
            comment: column.comment.clone(),
        }
    }

    /// What the table is partitioned by: its columns, or a list with the transforms of the columns
    /// if it has any.
    fn partitioning(
        fields: &[CatalogPartitionField],
        columns: &[TableColumnStatus],
        formatter: &dyn PlanFormatter,
    ) -> Vec<Self> {
        let transform = |field: &CatalogPartitionField| field.transform.unwrap_or_default();
        if fields.is_empty() {
            return vec![];
        }
        if (fields.iter()).any(|field| transform(field) != PartitionTransform::Identity) {
            let mut rows = vec![Self::about("", ""), Self::about("# Partitioning", "")];
            rows.extend(fields.iter().enumerate().map(|(index, field)| {
                Self::about(format!("Part {index}"), partition_field(field))
            }));
            return rows;
        }
        let mut rows = vec![
            Self::about("# Partition Information", ""),
            Self {
                col_name: "# col_name".to_string(),
                data_type: "data_type".to_string(),
                comment: Some("comment".to_string()),
            },
        ];
        rows.extend(fields.iter().filter_map(|field| {
            let of_field = |column: &&TableColumnStatus| column.name == field.column;
            let column = columns.iter().find(of_field)?;
            Some(Self::column(column, formatter))
        }));
        rows
    }

    /// The rows of `DESCRIBE TABLE`, with what else is known of the table if `extended`.
    pub(crate) fn of_table(
        status: &TableStatus,
        extended: bool,
        formatter: &dyn PlanFormatter,
    ) -> CatalogResult<Vec<Self>> {
        let columns = status.kind.columns();
        let mut rows = (columns.iter())
            .map(|column| Self::column(column, formatter))
            .collect::<Vec<_>>();
        rows.extend(Self::partitioning(
            status.kind.partition_by(),
            &columns,
            formatter,
        ));
        if extended {
            rows.push(Self::about("", ""));
            rows.push(Self::about("# Detailed Table Information", ""));
            let details = status.describe_extended_metadata().into_iter();
            rows.extend(details.map(|(name, value)| Self::about(name, value)));
        }
        Ok(rows)
    }
}
