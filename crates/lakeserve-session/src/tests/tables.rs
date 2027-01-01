//! A session whose tables live in a temporary directory, which the tests of this crate share.

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{DataFrame, SessionContext, col};
use lakeserve_catalog::manager::pins::TablePins;
use lakeserve_catalog::provider::CatalogProvider;
use lakeserve_common::error_condition::ErrorDescription;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_plan::resolver::plan::NamedPlan;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;
use tempfile::TempDir;

use super::{create_session_of, memory_catalog};
use crate::optimizer::{default_analyzer_rules, default_optimizer_rules};

pub(super) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// A session whose tables live in a temporary directory.
pub(super) struct Tables {
    pub(super) session: SessionContext,
    pub(super) dir: TempDir,
    /// What the session shares with the other sessions of its server.
    pub(super) catalog: Arc<dyn CatalogProvider>,
    pub(super) pins: Arc<TablePins>,
}

impl Tables {
    pub(super) fn new() -> Result<Self> {
        Self::sharing(memory_catalog()?, Arc::default())
    }

    /// A session that optimizes queries with the logical rules of a server's.
    pub(super) fn with_server_rules() -> Result<Self> {
        let mut tables = Self::new()?;
        tables.session = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(tables.session.state())
                .with_analyzer_rules(default_analyzer_rules())
                .with_optimizer_rules(default_optimizer_rules())
                .build(),
        );
        Ok(tables)
    }

    /// Attach a fresh server cache with the given experimental setting.
    pub(super) fn set_text_indexes(&self, enabled: bool) {
        self.session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(IcebergMetadataCache::new(
                &IcebergMetadataCacheOptions {
                    text_indexes: enabled,
                    ..Default::default()
                },
            )));
    }

    /// A session of the server whose sessions share `catalog` and the table states `pins`.
    pub(super) fn sharing(catalog: Arc<dyn CatalogProvider>, pins: Arc<TablePins>) -> Result<Self> {
        Self::in_dir(tempfile::tempdir()?, catalog, pins)
    }

    /// Such a session, whose tables live in `dir`.
    pub(super) fn in_dir(
        dir: TempDir,
        catalog: Arc<dyn CatalogProvider>,
        pins: Arc<TablePins>,
    ) -> Result<Self> {
        let session = create_session_of(Arc::clone(&catalog), Arc::clone(&pins))?;
        let session = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(session.state())
                .with_physical_optimizer_rules(
                    lakeserve_physical_optimizer::get_physical_optimizers(Default::default()),
                )
                .build(),
        );
        let registry = crate::formats::create_data_source_registry()?;
        let metadata = IcebergMetadataCache::new(&IcebergMetadataCacheOptions::default());
        let state = session.state_ref();
        let mut state = state.write();
        state.config_mut().set_extension(registry);
        state.config_mut().set_extension(Arc::new(metadata));
        drop(state);
        Ok(Self {
            session,
            dir,
            catalog,
            pins,
        })
    }

    /// Creates table `name` with the columns, in the format, at a location of its own.
    pub(super) async fn create(&self, name: &str, columns: &str, format: &str) -> Result<()> {
        let location = self.dir.path().join(name);
        self.sql(&format!(
            "CREATE TABLE {name} ({columns}) USING {format} LOCATION '{}'",
            location.display()
        ))
        .await?;
        Ok(())
    }

    /// Runs a statement and returns its rows, with the columns named as Spark names them.
    pub(super) async fn sql(&self, sql: &str) -> Result<Vec<RecordBatch>> {
        self.sql_with_config(sql, PlanConfig::default()).await
    }

    pub(super) async fn sql_with_config(
        &self,
        sql: &str,
        config: PlanConfig,
    ) -> Result<Vec<RecordBatch>> {
        let dataframe = self.dataframe(sql, config).await?;
        Ok(dataframe
            .collect()
            .await
            .map_err(|error| format!("{sql}: {error}"))?)
    }

    /// The statement `sql`, planned and not yet run.
    pub(super) async fn dataframe(&self, sql: &str, config: PlanConfig) -> Result<DataFrame> {
        let resolver = PlanResolver::new(&self.session, Arc::new(config));
        let plan = from_ast_statement(parse_one_statement(sql)?)?;
        let NamedPlan { plan, fields } = resolver.resolve_named_plan(plan).await?;
        let mut dataframe = self.session.execute_logical_plan(plan).await?;
        if let Some(fields) = fields {
            let columns = dataframe
                .schema()
                .columns()
                .into_iter()
                .zip(fields)
                .map(|(column, name)| col(column).alias(name))
                .collect::<Vec<_>>();
            dataframe = dataframe.select(columns)?;
        }
        Ok(dataframe)
    }
}

/// The rows of `batches` in their order, the values of each joined by `|`.
pub(super) fn rows_of(batches: &[RecordBatch]) -> Result<Vec<String>> {
    let mut rows = vec![];
    for batch in batches {
        for row in 0..batch.num_rows() {
            let values = batch
                .columns()
                .iter()
                .map(|column| array_value_to_string(column, row))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            rows.push(values.join("|"));
        }
    }
    Ok(rows)
}

// Deeply nested joins need the server's planner stack in debug builds.
pub(super) fn on_server_stack<F: Future<Output = Result<()>> + 'static>(
    run: fn() -> F,
) -> Result<()> {
    let result = std::thread::Builder::new()
        .stack_size(8 << 20)
        .spawn(move || -> std::result::Result<(), String> {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?
                .block_on(run())
                .map_err(|e| e.to_string())
        })?
        .join()
        .map_err(|_| "query test thread panicked")?;
    Ok(result?)
}

/// Fails unless each statement is refused with the condition after it, whose message has the text
/// after that.
pub(super) async fn refused(tables: &Tables, statements: &[(&str, &str, &str)]) -> Result<()> {
    for (statement, condition, text) in statements {
        let message = match tables.sql(statement).await {
            Ok(_) => String::new(),
            Err(error) => error.to_string(),
        };
        let found = ErrorDescription::of(&message).map(|error| error.condition);
        assert_eq!(found, Some(*condition), "{statement}: {message}");
        assert!(message.contains(text), "{statement}: {message}");
    }
    Ok(())
}
