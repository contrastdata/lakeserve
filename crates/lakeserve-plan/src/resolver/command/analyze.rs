//! `ANALYZE TABLE` and `ANALYZE TABLES`: the statistics of a table's columns, which its lake
//! source's `compute_table_stats` procedure computes, so that the SQL statement and the
//! procedure compute them one way.
//! As in Spark, the statement computes column statistics with `FOR ALL COLUMNS` or `FOR COLUMNS`,
//! and otherwise table statistics, a table's row count and size, which Iceberg keeps in its
//! metadata: without either clause, and with `NOSCAN`, the statement has nothing to do.

use datafusion_expr::LogicalPlan;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{TableKind, TableStatus};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::DataSourceRegistry;
use lakeserve_source::lakeprocedure::LakeProcedureResolution;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

/// The procedure of a lake source that computes the statistics of a table's columns.
const COMPUTE_TABLE_STATS: &str = "compute_table_stats";

impl PlanResolver<'_> {
    pub(super) async fn resolve_command_analyze_table(
        &self,
        table: spec::ObjectName,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        columns: Option<Vec<spec::ObjectName>>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let parts: Vec<String> = table.clone().into();
        let reference = manager.resolve_table_reference_with_default_catalog(
            &manager.resolve_catalog_reference(None)?,
            &parts,
        )?;
        let status = manager.get_table_by_reference(&reference).await?;
        let TableKind::Table { .. } = &status.kind else {
            return Err(PlanError::invalid(format!(
                "ANALYZE TABLE needs a table: {} is not one",
                status.name
            )));
        };
        let format = self.statistics_format(&status);
        if !partition.is_empty() {
            let format = format.as_deref().unwrap_or("these");
            return Err(PlanError::unsupported(format!(
                "ANALYZE TABLE ... PARTITION: {format} tables keep the statistics of the whole table"
            )));
        }
        let Some(columns) = columns else {
            return Ok(empty_plan());
        };
        let format = format?;
        let arguments = if columns.is_empty() {
            vec![]
        } else {
            let names = columns
                .into_iter()
                .map(|column| {
                    let parts: Vec<String> = column.into();
                    spec::Expr::Literal(spec::Literal::Utf8 {
                        value: Some(parts.join(".")),
                    })
                })
                .collect();
            vec![(spec::Identifier::from("columns"), array(names))]
        };
        self.resolve_command_call_table_procedure(
            format,
            COMPUTE_TABLE_STATS.to_string(),
            table,
            arguments,
            state,
        )
        .await
    }

    /// `ANALYZE TABLES`, which computes the table statistics of a database's tables, as Spark's
    /// does: Iceberg keeps them in its metadata.
    pub(super) async fn resolve_command_analyze_tables(
        &self,
        from: Option<spec::ObjectName>,
    ) -> PlanResult<LogicalPlan> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let database: Vec<String> = from.map(Into::into).unwrap_or_default();
        manager.list_tables(&database, None).await?;
        Ok(empty_plan())
    }

    /// The format of `status`, if it is a table whose lake source computes column statistics.
    fn statistics_format(&self, status: &TableStatus) -> PlanResult<String> {
        let TableKind::Table { format, .. } = &status.kind else {
            return Err(PlanError::invalid(format!(
                "{} is not a table",
                status.name
            )));
        };
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let computes = registry
            .get_lake_source(format)
            .ok()
            .and_then(|source| source.procedure_provider())
            .is_some_and(|provider| {
                matches!(
                    provider.get_procedure(COMPUTE_TABLE_STATS),
                    LakeProcedureResolution::Supported(_)
                )
            });
        if computes {
            Ok(format.clone())
        } else {
            Err(PlanError::unsupported(format!(
                "ANALYZE TABLE: {format} tables keep no column statistics"
            )))
        }
    }
}

fn array(elements: Vec<spec::Expr>) -> spec::Expr {
    spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
        function_name: spec::ObjectName::bare("array"),
        arguments: elements,
        named_arguments: vec![],
        is_distinct: false,
        is_user_defined_function: false,
        is_internal: None,
        ignore_nulls: None,
        filter: None,
        order_by: None,
    })
}

/// A statement's result of no rows and no columns.
fn empty_plan() -> LogicalPlan {
    LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
        produce_one_row: false,
        schema: std::sync::Arc::new(datafusion_common::DFSchema::empty()),
    })
}
