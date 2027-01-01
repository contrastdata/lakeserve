use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use datafusion_expr::ScalarUDF;
use lakeserve_common::spec::SqlFunction;
use lakeserve_common_datafusion::catalog::{FunctionStatus, ViewPlan};
use lakeserve_common_datafusion::extension::SessionExtension;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::pins::{TableChanges, TablePins};
use crate::manager::tracker::{CatalogFunctionId, CatalogObjectTracker, CatalogViewPlanId};
use crate::provider::{CatalogProvider, Namespace};
use crate::session_variable::SessionVariables;
use crate::temp_view::TemporaryViewManager;

pub mod cached;
pub mod catalog;
pub mod database;
pub mod function;
pub mod pins;
pub mod table;
#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
pub mod tracker;
pub mod view;

/// A manager for all catalogs registered with the session.
/// Each catalog has a name and a corresponding [`CatalogProvider`] instance.
pub struct CatalogManager {
    state: Arc<Mutex<CatalogManagerState>>,
    pub(super) temporary_views: TemporaryViewManager,
    session_variables: Arc<SessionVariables>,
    /// The global temporary views, which every session of the server shares.
    pub(super) global_temporary_views: Arc<TemporaryViewManager>,
    pub(super) tracker: CatalogObjectTracker,
    /// The states of tables that the queries of sessions with a maximum staleness read: every
    /// session of the server shares them.
    pub(super) table_pins: Arc<TablePins>,
    /// When the session last changed each table that it changed: it reads what it wrote.
    pub(super) changed_tables: Mutex<TableChanges>,
    pub(super) cached: Mutex<cached::Cached>,
}

pub(super) struct CatalogManagerState {
    pub(super) catalogs: HashMap<Arc<str>, Arc<dyn CatalogProvider>>,
    pub(super) functions: HashMap<Arc<str>, datafusion_expr::ScalarUDF>,
    /// The temporary functions that are SQL, with their descriptions.
    pub(super) sql_functions: HashMap<Arc<str>, (Arc<SqlFunction>, FunctionStatus)>,
    pub(super) default_catalog: Arc<str>,
    pub(super) default_database: Namespace,
    pub(super) global_temporary_database: Namespace,
}

pub struct CatalogManagerOptions {
    pub catalogs: HashMap<String, Arc<dyn CatalogProvider>>,
    pub default_catalog: String,
    pub default_database: Vec<String>,
    pub global_temporary_database: Vec<String>,
    pub global_temporary_views: Arc<TemporaryViewManager>,
}

impl CatalogManager {
    pub fn try_new(options: CatalogManagerOptions) -> CatalogResult<Self> {
        let catalogs = options
            .catalogs
            .into_iter()
            .map(|(name, provider)| (name.into(), provider))
            .collect::<HashMap<_, _>>();
        if !catalogs.contains_key(options.default_catalog.as_str()) {
            return Err(CatalogError::NotFound(
                CatalogObject::Catalog,
                options.default_catalog.clone(),
            ));
        }
        // We do not validate the existence of the default database here,
        // since it requires an async method call to the catalog provider.
        // Even if the default database is valid now, it may be dropped externally later.
        let state = CatalogManagerState {
            catalogs,
            functions: HashMap::new(),
            sql_functions: HashMap::new(),
            default_catalog: options.default_catalog.into(),
            default_database: options.default_database.try_into()?,
            global_temporary_database: options.global_temporary_database.try_into()?,
        };
        Ok(CatalogManager {
            state: Arc::new(Mutex::new(state)),
            temporary_views: Default::default(),
            session_variables: Default::default(),
            global_temporary_views: options.global_temporary_views,
            tracker: Default::default(),
            table_pins: Arc::default(),
            changed_tables: Mutex::default(),
            cached: Mutex::default(),
        })
    }

    /// The manager with the table states that the sessions of a server share, in place of
    /// states of its own.
    pub fn with_table_pins(mut self, table_pins: Arc<TablePins>) -> Self {
        self.table_pins = table_pins;
        self
    }

    /// The variables that the session declared.
    pub fn session_variables(&self) -> &Arc<SessionVariables> {
        &self.session_variables
    }

    pub(super) fn state(&self) -> CatalogResult<MutexGuard<'_, CatalogManagerState>> {
        self.state
            .lock()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    pub(super) fn resolve_default_database(
        &self,
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Namespace)> {
        let state = self.state()?;
        let catalog = state.default_catalog.clone();
        let database = state.default_database.clone();
        Ok((state.get_catalog(&catalog)?, database))
    }

    pub(super) fn resolve_database<T: AsRef<str>>(
        &self,
        database: &[T],
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Namespace)> {
        let state = self.state()?;
        let (catalog, database) = state.resolve_database_reference(database)?;
        Ok((state.get_catalog(&catalog)?, database))
    }

    pub(super) fn resolve_database_by_qualifier<T: AsRef<str>>(
        &self,
        qualifier: &[T],
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Namespace)> {
        let state = self.state()?;
        if qualifier.is_empty() {
            let catalog = state.default_catalog.clone();
            let database = state.default_database.clone();
            Ok((state.get_catalog(&catalog)?, database))
        } else {
            let (catalog, database) = state.resolve_database_reference(qualifier)?;
            Ok((state.get_catalog(&catalog)?, database))
        }
    }

    pub(super) fn resolve_optional_database<T: AsRef<str>>(
        &self,
        database: &[T],
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Option<Namespace>)> {
        let state = self.state()?;
        let (catalog, database) = state.resolve_optional_database_reference(database)?;
        Ok((state.get_catalog(&catalog)?, database))
    }

    pub(super) fn resolve_object<T: AsRef<str>>(
        &self,
        object: &[T],
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Namespace, Arc<str>)> {
        let state = self.state()?;
        let (catalog, database, table) = state.resolve_object_reference(object)?;
        Ok((state.get_catalog(&catalog)?, database, table))
    }

    /// The catalog of `object`.
    pub fn catalog_of<T: AsRef<str>>(
        &self,
        object: &[T],
    ) -> CatalogResult<Arc<dyn CatalogProvider>> {
        Ok(self.resolve_object(object)?.0)
    }

    pub fn resolve_fully_qualified_object_name<T: AsRef<str>>(
        &self,
        object: &[T],
    ) -> CatalogResult<Vec<String>> {
        let state = self.state()?;
        let (catalog, database, name) = state.resolve_object_reference(object)?;
        let mut parts = vec![catalog.to_string()];
        parts.extend(Vec::<String>::from(database));
        parts.push(name.to_string());
        Ok(parts)
    }

    /// The name in full of an object that a stored query, whose names are those of `namespace`
    /// with its catalog in front, calls `object`.
    pub fn resolve_object_name_in<T: AsRef<str>>(
        &self,
        namespace: &[String],
        object: &[T],
    ) -> CatalogResult<Vec<String>> {
        let state = self.state()?;
        let object = object.iter().map(|part| part.as_ref().to_string());
        let object = object.collect::<Vec<_>>();
        let is_known = match object.as_slice() {
            [] | [_] => false,
            [database @ .., _] => {
                state.catalogs.contains_key(&object[0][..])
                    || state.is_global_temporary_view_database(database)
            }
        };
        let missing = match (namespace, object.len()) {
            _ if is_known => &[],
            (namespace, 1) => namespace,
            ([catalog, ..], _) => std::slice::from_ref(catalog),
            ([], _) => &[],
        };
        Ok(missing.iter().cloned().chain(object).collect())
    }

    /// The catalog and the namespace of the session.
    pub fn current_namespace(&self) -> CatalogResult<Vec<String>> {
        let state = self.state()?;
        let mut namespace = vec![state.default_catalog.to_string()];
        namespace.extend(Vec::<String>::from(state.default_database.clone()));
        Ok(namespace)
    }

    pub fn track_function(&self, udf: ScalarUDF) -> CatalogResult<CatalogFunctionId> {
        self.tracker.track_function(udf)
    }

    pub fn get_tracked_function(&self, id: CatalogFunctionId) -> CatalogResult<ScalarUDF> {
        self.tracker.get_tracked_function(id)
    }

    pub fn track_view_plan(&self, plan: ViewPlan) -> CatalogResult<CatalogViewPlanId> {
        self.tracker.track_view_plan(plan)
    }

    pub fn get_tracked_view_plan(&self, id: CatalogViewPlanId) -> CatalogResult<ViewPlan> {
        self.tracker.get_tracked_view_plan(id)
    }

    /// See [`CatalogObjectTracker::tracked_view_plans`].
    pub fn tracked_view_plans(&self) -> CatalogResult<usize> {
        self.tracker.tracked_view_plans()
    }
}

impl CatalogManagerState {
    pub fn resolve_database_reference<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Namespace)> {
        match reference {
            [] => Err(CatalogError::InvalidArgument(
                "empty database reference".to_string(),
            )),
            [head, tail @ ..] if self.catalogs.contains_key(head.as_ref()) => {
                let catalog = head.as_ref().into();
                let database = tail.try_into()?;
                Ok((catalog, database))
            }
            x => {
                let catalog = self.default_catalog.clone();
                let database = x.try_into()?;
                Ok((catalog, database))
            }
        }
    }

    pub fn resolve_optional_database_reference<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Option<Namespace>)> {
        match reference {
            [] => {
                let catalog = self.default_catalog.clone();
                Ok((catalog, None))
            }
            [name] if self.catalogs.contains_key(name.as_ref()) => {
                let catalog = name.as_ref().into();
                Ok((catalog, None))
            }
            x => {
                let (catalog, database) = self.resolve_database_reference(x)?;
                Ok((catalog, Some(database)))
            }
        }
    }

    pub fn resolve_object_reference<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Namespace, Arc<str>)> {
        self.resolve_object_reference_with_default_catalog(&self.default_catalog, reference)
    }

    pub fn resolve_object_reference_with_default_catalog<T: AsRef<str>>(
        &self,
        default_catalog: &str,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Namespace, Arc<str>)> {
        let provider = self.get_catalog(default_catalog)?;
        match reference {
            [] => Err(CatalogError::InvalidArgument(
                "empty object reference".to_string(),
            )),
            [name] => {
                let table = name.as_ref().into();
                let catalog = Arc::from(default_catalog);
                let database = if default_catalog == self.default_catalog.as_ref() {
                    self.default_database.clone()
                } else {
                    provider.default_namespace()
                };
                Ok((catalog, database, table))
            }
            [x @ .., last] => {
                let table = last.as_ref().into();
                let (catalog, database) = match x {
                    [head, tail @ ..] if self.catalogs.contains_key(head.as_ref()) => {
                        (head.as_ref().into(), tail.try_into()?)
                    }
                    database => (Arc::from(default_catalog), database.try_into()?),
                };
                Ok((catalog, database, table))
            }
        }
    }

    pub fn is_global_temporary_view_database<T: AsRef<str>>(&self, reference: &[T]) -> bool {
        match reference {
            [] => false,
            x => {
                let database = Vec::<String>::from(self.global_temporary_database.clone());
                database.len() == x.len()
                    && database
                        .iter()
                        .zip(x)
                        .all(|(name, part)| name.eq_ignore_ascii_case(part.as_ref()))
            }
        }
    }

    pub fn get_catalog(&self, catalog: &str) -> CatalogResult<Arc<dyn CatalogProvider>> {
        let Some(provider) = self.catalogs.get(catalog) else {
            return Err(CatalogError::NotFound(
                CatalogObject::Catalog,
                catalog.to_string(),
            ));
        };
        Ok(Arc::clone(provider))
    }
}

impl SessionExtension for CatalogManager {
    fn name() -> &'static str {
        "catalog manager"
    }
}
