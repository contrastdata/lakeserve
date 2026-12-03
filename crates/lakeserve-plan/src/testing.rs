//! Sessions and SQL execution for tests of planning.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::LogicalPlan;
use lakeserve_catalog::manager::{CatalogManager, CatalogManagerOptions};
use lakeserve_catalog::provider::CatalogProvider;
use lakeserve_catalog_memory::MemoryCatalogProvider;
use lakeserve_common_datafusion::catalog::display::DefaultCatalogDisplay;
use lakeserve_common_datafusion::session::plan::PlanService;
use lakeserve_source::datasource::DataSourceRegistry;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;

use crate::catalog::SparkCatalogObjectDisplay;
use crate::config::PlanConfig;
use crate::error::{PlanError, PlanResult};
use crate::formatter::SparkPlanFormatter;
use crate::resolver::PlanResolver;

pub(crate) fn create_session() -> PlanResult<SessionContext> {
    let mut state = SessionStateBuilder::new().build();
    let catalog_manager = CatalogManager::try_new(CatalogManagerOptions {
        catalogs: HashMap::from([(
            "spark_catalog".to_string(),
            Arc::new(MemoryCatalogProvider::new(
                "spark_catalog".to_string(),
                vec![Arc::from("default")].try_into()?,
                None,
            )) as Arc<dyn CatalogProvider>,
        )]),
        default_catalog: "spark_catalog".to_string(),
        default_database: vec!["default".to_string()],
        global_temporary_database: vec!["global_temp".to_string()],
        global_temporary_views: Default::default(),
    })?;
    let plan_service = PlanService::new(
        Box::new(DefaultCatalogDisplay::<SparkCatalogObjectDisplay>::default()),
        Box::new(SparkPlanFormatter),
    );
    state.config_mut().set_extension(Arc::new(catalog_manager));
    state.config_mut().set_extension(Arc::new(plan_service));
    // No formats: a read of a table finds it, or not, in the catalog.
    state
        .config_mut()
        .set_extension(Arc::new(DataSourceRegistry::new()));
    Ok(SessionContext::new_with_state(state))
}

/// The logical plan of the SQL query `sql`.
pub(crate) async fn resolve_sql(
    ctx: &SessionContext,
    sql: &str,
    ansi_mode: bool,
) -> PlanResult<LogicalPlan> {
    let plan = from_ast_statement(parse_one_statement(sql)?)?;
    let config = PlanConfig {
        ansi_mode,
        ..PlanConfig::new()?
    };
    let resolver = PlanResolver::new(ctx, Arc::new(config));
    Ok(resolver.resolve_named_plan(plan).await?.plan)
}

/// The rows the SQL query `sql` returns.
pub(crate) async fn execute_sql(sql: &str, ansi_mode: bool) -> PlanResult<Vec<Vec<ScalarValue>>> {
    let ctx = create_session()?;
    let plan = resolve_sql(&ctx, sql, ansi_mode).await?;
    let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
    let mut rows = vec![];
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| ScalarValue::try_from_array(column, row))
                    .collect::<datafusion_common::Result<_>>()?,
            );
        }
    }
    Ok(rows)
}

/// The error message of the SQL query `sql`, which must fail.
pub(crate) async fn execute_sql_error(sql: &str, ansi_mode: bool) -> PlanResult<String> {
    match execute_sql(sql, ansi_mode).await {
        Ok(rows) => Err(PlanError::internal(format!("{sql} returned {rows:?}"))),
        Err(error) => Ok(error.to_string()),
    }
}
