//! Statements that say what a query, a column, a table or a view is: `DESCRIBE QUERY`,
//! `DESCRIBE TABLE ... column` and `SHOW CREATE TABLE`.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion_expr::LogicalPlan;
use lakeserve_catalog::create_statement::create_statement;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::type_name::spark_field_type_to_string;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::command::table_properties::View;
use crate::resolver::state::PlanResolverState;

/// The metadata in which a field keeps the comment of its column. Iceberg calls it a doc.
const COMMENTS: [&str; 2] = ["comment", "doc"];

impl PlanResolver<'_> {
    /// The names, types and comments of a query's columns.
    pub(super) async fn resolve_command_describe_query(
        &self,
        query: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let query = self.resolve_query_plan(query, state).await?;
        let names = Self::get_field_names(query.schema(), state)?;
        let mut types = vec![];
        let mut comments = vec![];
        for field in query.schema().fields() {
            types.push(Some(spark_field_type_to_string(field)?));
            let comment = COMMENTS
                .iter()
                .find_map(|key| field.metadata().get(key).cloned());
            comments.push(comment);
        }
        self.strings_plan([
            ("col_name", names.into_iter().map(Some).collect()),
            ("data_type", types),
            ("comment", comments),
        ])
    }

    /// One column of a table or a view. Spark lists its statistics with `EXTENDED`, which are not
    /// known here, as they are not in Spark before `ANALYZE TABLE`.
    pub(super) async fn resolve_command_describe_column(
        &self,
        table: spec::ObjectName,
        column: spec::ObjectName,
        extended: bool,
    ) -> PlanResult<LogicalPlan> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let status = manager.get_table_or_view(table.parts()).await?;
        let [name] = column.parts() else {
            let name = Vec::<String>::from(column).join(".");
            return Err(PlanError::AnalysisError(format!(
                "DESC TABLE COLUMN does not support nested column: {name}."
            )));
        };
        let name = name.as_ref();
        let columns = status.kind.columns();
        let column = columns
            .iter()
            .find(|column| match self.config.case_sensitive {
                true => column.name == name,
                false => column.name.eq_ignore_ascii_case(name),
            })
            .ok_or_else(|| {
                PlanError::AnalysisError(format!(
                    "[COLUMN_NOT_FOUND] The column `{name}` cannot be found. Verify the spelling and correctness of the column name according to the SQL config \"spark.sql.caseSensitive\"."
                ))
            })?;
        let null = || "NULL".to_string();
        let mut rows = vec![
            ("col_name", column.name.clone()),
            ("data_type", spark_field_type_to_string(&column.field())?),
            ("comment", column.comment.clone().unwrap_or_else(null)),
        ];
        if extended {
            let statistics = [
                "min",
                "max",
                "num_nulls",
                "distinct_count",
                "avg_col_len",
                "max_col_len",
                "histogram",
            ];
            rows.extend(statistics.map(|name| (name, null())));
        }
        let (names, values) = rows
            .into_iter()
            .map(|(name, value)| (Some(name.to_string()), Some(value)))
            .unzip();
        self.strings_plan([("info_name", names), ("info_value", values)])
    }

    pub(super) async fn resolve_command_show_create_table(
        &self,
        table: spec::ObjectName,
    ) -> PlanResult<LogicalPlan> {
        let table = self
            .table_properties(&table, &View::Properties(None))
            .await?;
        let status = table.status.ok_or_else(|| {
            PlanError::unsupported("SHOW CREATE TABLE of a table that is named by its path")
        })?;
        let statement = create_statement(&status, &table.properties)?;
        self.strings_plan([("createtab_stmt", vec![Some(statement)])])
    }

    /// Rows of strings, given by column.
    pub(super) fn strings_plan<const N: usize>(
        &self,
        columns: [(&str, Vec<Option<String>>); N],
    ) -> PlanResult<LogicalPlan> {
        let (fields, columns): (Vec<_>, Vec<_>) = columns
            .into_iter()
            .map(|(name, values)| {
                let nullable = values.iter().any(Option::is_none);
                let values: ArrayRef = Arc::new(StringArray::from(values));
                (Field::new(name, DataType::Utf8, nullable), values)
            })
            .unzip();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
        Ok(self.ctx.read_batch(batch)?.into_unoptimized_plan())
    }
}
