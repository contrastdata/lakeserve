//! The engine as table maintenance uses it: the tables of the catalogs in its scope, read
//! and maintained through a session of the server.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::arrow::array::{Array, RecordBatch, UInt64Array};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::session::activity::ActivityTracker;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_iceberg::live_files::{list_iceberg_tables, load_live_table};
use lakeserve_maintenance::{
    Action, MaintenanceBackend, MaintenanceError, Outcome, TableId, TableState,
};
use lakeserve_plan::resolve_and_execute_plan;
use lakeserve_session::session_manager::SessionManager;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;
use tonic::async_trait;
use uuid::Uuid;

use super::sql;
use super::state::{ColumnKinds, enabled_property, table_state};
use crate::session::SparkSession;

/// The user that the session of maintenance belongs to.
const USER_ID: &str = "maintenance";

/// What the errors of commits that lost to another writer say. The table is as it was, and
/// the scheduler plans again from its new state.
pub(crate) const CONFLICTS: [&str; 5] = [
    "Cannot commit",
    "Missing required files to delete",
    "found new delete for replaced data file",
    "Found concurrently added DV",
    "due to concurrent metadata updates",
];

type Error = Box<dyn std::error::Error + Send + Sync>;

/// The catalogs whose tables are maintained: each with whether its tables are maintained
/// unless their property says no, or only when it says yes.
#[derive(Debug, Clone, Default)]
pub(crate) struct Scope(Vec<(String, bool)>);

impl Scope {
    pub(crate) fn new(catalogs: Vec<(String, bool)>) -> Self {
        Self(catalogs)
    }

    pub(crate) fn catalogs(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|(name, _)| name.as_str())
    }

    /// Whether the tables of `catalog` are maintained unless they opt out. `None` for a
    /// catalog out of scope.
    pub(crate) fn by_default(&self, catalog: &str) -> Option<bool> {
        self.0
            .iter()
            .find(|(name, _)| name == catalog)
            .map(|(_, by_default)| *by_default)
    }

    /// Whether a table of `catalog` with these properties is maintained.
    pub(crate) fn admits(&self, catalog: &str, properties: &HashMap<String, String>) -> bool {
        match self.by_default(catalog) {
            Some(by_default) => enabled_property(properties).unwrap_or(by_default),
            None => false,
        }
    }
}

/// What the backend last found, which the observer of the server's commits reads.
#[derive(Default)]
pub(crate) struct Known {
    /// The tables of the last listing.
    tables: Mutex<HashSet<TableId>>,
    /// The session that maintenance runs in, as the server names it.
    session_id: Mutex<String>,
    /// The same session as its queries name it: what a commit tells of its session.
    query_session_id: Mutex<String>,
}

impl Known {
    pub(crate) fn lists(&self, table: &TableId) -> bool {
        self.tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(table)
    }

    pub(crate) fn is_own_session(&self, session_id: &str) -> bool {
        *self
            .query_session_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            == session_id
    }

    fn session_id(&self) -> String {
        self.session_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Maintenance through a session of the server.
pub(crate) struct SessionBackend {
    sessions: SessionManager,
    scope: Scope,
    known: Arc<Known>,
    /// The kinds of the partition columns of each table at the last read of its state, which
    /// the filters of its rewrites are spelled with.
    kinds: Mutex<HashMap<TableId, ColumnKinds>>,
    #[cfg(test)]
    pub(crate) pauses: Pauses,
}

/// Where a test holds an action: before its statement is planned, and once it is planned,
/// before it runs.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Pauses {
    pub(crate) before_plan: Mutex<Option<Pause>>,
    pub(crate) before_run: Mutex<Option<Pause>>,
}

/// Holds the statement it is given.
#[cfg(test)]
pub(crate) type Pause =
    Arc<dyn Fn(String) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

#[cfg(test)]
async fn pause(at: &Mutex<Option<Pause>>, sql: &str) {
    let pause = at.lock().unwrap_or_else(PoisonError::into_inner).clone();
    if let Some(pause) = pause {
        pause(sql.to_string()).await;
    }
}

impl SessionBackend {
    pub(crate) fn new(sessions: SessionManager, scope: Scope) -> Self {
        let known = Known::default();
        *known
            .session_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Uuid::new_v4().to_string();
        Self {
            sessions,
            scope,
            known: Arc::new(known),
            kinds: Mutex::default(),
            #[cfg(test)]
            pauses: Pauses::default(),
        }
    }

    pub(crate) fn known(&self) -> &Arc<Known> {
        &self.known
    }

    pub(crate) fn scope(&self) -> &Scope {
        &self.scope
    }

    /// The session that maintenance reads and maintains tables in. The server closes a session
    /// that is idle for long, or to make room for another, and does not start one again under
    /// its ID: then maintenance takes a new one.
    async fn session(&self) -> Result<SessionContext, MaintenanceError> {
        let id = self.known.session_id();
        let sessions = &self.sessions;
        match sessions
            .get_or_create_session_context(id.clone(), USER_ID.to_string())
            .await
        {
            Ok(ctx) => Ok(ctx),
            Err(_) => {
                let fresh = Uuid::new_v4().to_string();
                {
                    let mut held = self
                        .known
                        .session_id
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    if *held == id {
                        held.clone_from(&fresh);
                    }
                }
                sessions
                    .get_or_create_session_context(self.known.session_id(), USER_ID.to_string())
                    .await
                    .map_err(MaintenanceError::backend)
            }
        }
    }

    /// Runs one statement to its end and returns its rows.
    async fn execute(&self, ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>, Error> {
        let plan = from_ast_statement(parse_one_statement(sql)?)?;
        let config = ctx.extension::<SparkSession>()?.plan_config()?;
        let plan = resolve_and_execute_plan(ctx, config, plan).await?;
        #[cfg(test)]
        pause(&self.pauses.before_run, sql).await;
        let jobs = ctx.extension::<JobService>()?;
        let stream = jobs.runner().execute(ctx, plan).await?;
        Ok(stream.try_collect().await?)
    }

    /// The statement that carries out `action` on `table`.
    pub(crate) fn statement(&self, table: &TableId, action: &Action) -> String {
        let kinds = self.kinds.lock().unwrap_or_else(PoisonError::into_inner);
        match kinds.get(table) {
            Some(kinds) => sql::statement(table, action, kinds),
            None => sql::statement(table, action, &ColumnKinds::new()),
        }
    }
}

/// The name of `table` as SQL resolves it.
fn name(table: &TableId) -> Vec<String> {
    let mut name = vec![table.catalog.clone()];
    name.extend(table.namespace.iter().cloned());
    name.push(table.table.clone());
    name
}

/// The table that the catalog names `name`: its catalog, the levels of its database and the
/// table.
pub(crate) fn table_id(name: &[String]) -> Option<TableId> {
    match name {
        [catalog, namespace @ .., table] if !namespace.is_empty() => {
            Some(TableId::new(catalog, namespace, table))
        }
        _ => None,
    }
}

/// `ctx` running its queries at the priority of background queries: on the server's
/// background runtime, among as many background queries as the server runs at once.
///
/// Its plans are not spread over more partitions than they have. A rewrite reads each group of
/// files in one partition and writes it with one writer; spread over the session's partitions,
/// which the planner does above the transform of a partition field such as `days(at)`, a group
/// of a few small files would be written as that many files again.
fn in_background(ctx: &SessionContext) -> SessionContext {
    let mut state = ctx.state();
    QueryPolicy {
        background: true,
        ..QueryPolicy::of(state.config())
    }
    .install(state.config_mut());
    state
        .config_mut()
        .options_mut()
        .optimizer
        .enable_round_robin_repartition = false;
    SessionContext::new_with_state(state)
}

/// The count that the one row of a procedure's result has in `column`.
fn count(batches: &[RecordBatch], column: &str) -> Result<u64, MaintenanceError> {
    let missing = || MaintenanceError::backend(format!("the procedure returned no {column}"));
    let batch = batches
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .ok_or_else(missing)?;
    let values = batch.column_by_name(column).ok_or_else(missing)?;
    let values = cast(values, &DataType::UInt64).map_err(MaintenanceError::backend)?;
    let values = values
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(missing)?;
    if values.is_null(0) {
        return Err(missing());
    }
    Ok(values.value(0))
}

/// What the procedure of `action` reported.
fn outcome(action: &Action, rows: &[RecordBatch]) -> Result<Outcome, MaintenanceError> {
    Ok(match action {
        Action::RewriteDataFiles(_) => Outcome::RewriteDataFiles {
            rewritten_data_files: count(rows, "rewritten_data_files_count")?,
            added_data_files: count(rows, "added_data_files_count")?,
            rewritten_bytes: count(rows, "rewritten_bytes_count")?,
            failed_data_files: count(rows, "failed_data_files_count")?,
            removed_delete_files: count(rows, "removed_delete_files_count")?,
        },
        Action::ExpireSnapshots(_) => Outcome::ExpireSnapshots {
            deleted_data_files: count(rows, "deleted_data_files_count")?,
            deleted_delete_files: count(rows, "deleted_position_delete_files_count")?
                + count(rows, "deleted_equality_delete_files_count")?,
            deleted_manifests: count(rows, "deleted_manifest_files_count")?,
            deleted_manifest_lists: count(rows, "deleted_manifest_lists_count")?,
            deleted_statistics_files: count(rows, "deleted_statistics_files_count")?,
        },
        Action::RewriteManifests => Outcome::RewriteManifests {
            rewritten_manifests: count(rows, "rewritten_manifests_count")?,
            added_manifests: count(rows, "added_manifests_count")?,
        },
    })
}

/// The error of a statement that failed: a conflict if its commit lost to another writer.
fn failure(error: Error) -> MaintenanceError {
    let message = error.to_string();
    if CONFLICTS.iter().any(|conflict| message.contains(conflict)) {
        MaintenanceError::Conflict(message)
    } else {
        MaintenanceError::Backend(error)
    }
}

#[async_trait]
impl MaintenanceBackend for SessionBackend {
    async fn tables(&self) -> Result<Vec<TableId>, MaintenanceError> {
        let ctx = self.session().await?;
        let mut tables = vec![];
        for catalog in self.scope.catalogs() {
            let listed = list_iceberg_tables(&ctx, catalog)
                .await
                .map_err(MaintenanceError::backend)?;
            tables.extend(
                listed
                    .iter()
                    .filter(|table| self.scope.admits(catalog, &table.properties))
                    .filter_map(|table| table_id(&table.name)),
            );
        }
        *self
            .known
            .tables
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = tables.iter().cloned().collect();
        self.kinds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|table, _| tables.contains(table));
        Ok(tables)
    }

    async fn table_state(&self, table: &TableId) -> Result<TableState, MaintenanceError> {
        let ctx = self.session().await?;
        let live = load_live_table(&ctx, &name(table))
            .await
            .map_err(MaintenanceError::backend)?
            .ok_or_else(|| MaintenanceError::backend(format!("{table} is not an Iceberg table")))?;
        // The table may have left the scope since it was listed: then it has nothing to do.
        if !self.scope.admits(&table.catalog, &live.metadata.properties) {
            return Ok(TableState::default());
        }
        let (state, kinds) = table_state(&live)?;
        self.kinds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(table.clone(), kinds);
        Ok(state)
    }

    async fn run(&self, table: &TableId, action: &Action) -> Result<Outcome, MaintenanceError> {
        if self.scope.by_default(&table.catalog).is_none() {
            return Err(MaintenanceError::backend(format!(
                "{table} is not in a catalog of maintenance.catalogs"
            )));
        }
        let sql = self.statement(table, action);
        let ctx = self.session().await?;
        // The session counts as running an operation, so the server does not close it under
        // the action.
        let _running = ctx
            .extension::<ActivityTracker>()
            .ok()
            .map(|tracker| tracker.begin_operation());
        #[cfg(test)]
        pause(&self.pauses.before_plan, &sql).await;
        log::debug!("maintenance of {table}: {sql}");
        let ctx = in_background(&ctx);
        self.known
            .query_session_id
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone_from(&ctx.session_id());
        let rows = self.execute(&ctx, &sql).await.map_err(failure)?;
        outcome(action, &rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_is_in_scope_by_its_catalog_and_its_property() {
        let scope = Scope::new(vec![("local".to_string(), true), ("rest".to_string(), false)]);
        let property = |value: &str| {
            HashMap::from([(super::super::ENABLED_PROPERTY.to_string(), value.to_string())])
        };
        let none = HashMap::new();
        assert!(scope.admits("local", &none));
        assert!(!scope.admits("local", &property("false")));
        assert!(scope.admits("local", &property("true")));
        assert!(!scope.admits("rest", &none));
        assert!(scope.admits("rest", &property("true")));
        assert!(!scope.admits("other", &none));
        assert!(!scope.admits("other", &property("true")));
    }

    #[test]
    fn a_table_is_named_by_its_catalog_its_database_and_itself() {
        let parts = |parts: &[&str]| parts.iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(
            table_id(&parts(&["local", "a", "b", "t"])),
            Some(TableId::new("local", ["a", "b"], "t"))
        );
        assert_eq!(table_id(&parts(&["local", "t"])), None);
        assert_eq!(table_id(&[]), None);
    }

    #[test]
    fn lost_commits_are_conflicts() {
        let conflict = failure("Cannot commit, missing data files: [a.parquet]".into());
        assert!(conflict.is_conflict(), "{conflict}");
        let other = failure("No space left on device".into());
        assert!(!other.is_conflict(), "{other}");
    }
}
