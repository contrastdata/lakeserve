use std::sync::Arc;

use datafusion_expr::ScalarUDF;
use lakeserve_common::error_condition::{condition_message, quoted_name};
use lakeserve_common::spec::SqlFunction;
use lakeserve_common_datafusion::catalog::{FunctionStatus, StoredFunction};

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::CatalogManager;
use crate::provider::AlterDatabaseOptions;
use crate::utils::match_pattern;

impl CatalogManager {
    fn canonical_function_name(name: &str) -> Arc<str> {
        name.to_ascii_lowercase().into()
    }

    /// Registers a scalar UDF for the session. Python UDF support, which would register
    /// functions for clients, is a work in progress and not reachable from any public API (see
    /// `lakeserve_common::unsupported`), so only internal callers and tests register functions.
    pub fn register_function(&self, udf: ScalarUDF) -> CatalogResult<()> {
        let mut state = self.state()?;
        let name = Self::canonical_function_name(udf.name());
        state.functions.insert(name, udf);
        Ok(())
    }

    pub fn get_function<T: AsRef<str>>(&self, name: T) -> CatalogResult<Option<ScalarUDF>> {
        let state = self.state()?;
        let name = Self::canonical_function_name(name.as_ref());
        Ok(state.functions.get(&name).cloned())
    }

    /// Makes `function`, which `status` describes, a temporary function of the session.
    pub fn create_sql_function(
        &self,
        function: SqlFunction,
        status: FunctionStatus,
        replace: bool,
    ) -> CatalogResult<()> {
        let mut state = self.state()?;
        let name = Self::canonical_function_name(&function.name);
        if !replace && state.sql_functions.contains_key(&name) {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::Function,
                quoted_name(&[&function.name]),
            ));
        }
        (state.sql_functions).insert(name, (Arc::new(function), status));
        Ok(())
    }

    pub fn sql_function(&self, name: &str) -> CatalogResult<Option<Arc<SqlFunction>>> {
        let state = self.state()?;
        if state.sql_functions.is_empty() {
            return Ok(None);
        }
        let name = Self::canonical_function_name(name);
        Ok((state.sql_functions.get(&name)).map(|(function, _)| Arc::clone(function)))
    }

    /// Whether any function is registered, which would take the place of a built-in one of its
    /// name.
    pub fn has_functions(&self) -> CatalogResult<bool> {
        Ok(!self.state()?.functions.is_empty())
    }

    /// Makes `function` the one of a catalog that is called `name`.
    pub async fn create_stored_function<T: AsRef<str>>(
        &self,
        name: &[T],
        function: &StoredFunction,
        replace: bool,
        if_not_exists: bool,
    ) -> CatalogResult<()> {
        let (provider, database, name) = self.resolve_object(name)?;
        let name = Self::canonical_function_name(&name);
        let property = StoredFunction::property(&name);
        let status = provider.get_database(&database).await?;
        if status.properties.iter().any(|(key, _)| *key == property) {
            if if_not_exists {
                return Ok(());
            }
            if !replace {
                let mut parts = Vec::<String>::from(database);
                parts.push(name.to_string());
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::Function,
                    quoted_name(&parts),
                ));
            }
        }
        let properties = vec![(property, function.to_record()?)];
        let options = AlterDatabaseOptions::SetProperties { properties };
        provider.alter_database(&database, options).await
    }

    /// The function of a catalog that is called `name`, with its name in full, if there is one.
    pub async fn stored_function<T: AsRef<str>>(
        &self,
        name: &[T],
    ) -> CatalogResult<Option<(Vec<String>, StoredFunction)>> {
        let (provider, database, name) = self.resolve_object(name)?;
        let name = Self::canonical_function_name(&name);
        let status = match provider.get_database(&database).await {
            Ok(status) => status,
            Err(CatalogError::NotFound(..)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let property = StoredFunction::property(&name);
        let record = status.properties.iter().find(|(key, _)| *key == property);
        let Some((_, record)) = record else {
            return Ok(None);
        };
        let function = StoredFunction::from_record(&name, record)?;
        let mut parts = vec![provider.get_name().to_string()];
        parts.extend(Vec::<String>::from(database));
        parts.push(name.to_string());
        Ok(Some((parts, function)))
    }

    /// The error for a function that is none of the built-in ones, nor one of the session or of a
    /// catalog.
    pub fn unresolved_function<T: AsRef<str>>(&self, name: &[T]) -> CatalogResult<CatalogError> {
        Ok(CatalogError::UnresolvedRoutine(unresolved_function(
            name,
            Some(&self.current_namespace()?),
        )))
    }

    /// The functions of `database`, of the current one if it is empty. Those of the session are
    /// in every database.
    pub async fn list_functions<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
        system_functions: &[FunctionStatus],
        show_user_functions: bool,
        show_system_functions: bool,
    ) -> CatalogResult<Vec<FunctionStatus>> {
        let database = self.get_database_by_qualifier(database).await?;
        let mut functions = match show_system_functions {
            true => system_functions.to_vec(),
            false => vec![],
        };
        if show_user_functions {
            for (key, record) in &database.properties {
                if let Some(name) = StoredFunction::name_of(key) {
                    functions.push(StoredFunction::from_record(name, record)?.status(
                        name.to_string(),
                        database.catalog.clone(),
                        database.database.clone(),
                    ));
                }
            }
            let state = self.state()?;
            let registered = state.functions.keys();
            functions.extend(registered.map(|name| FunctionStatus::temporary(name.to_string())));
            let created = state.sql_functions.values();
            functions.extend(created.map(|(_, status)| status.clone()));
        }
        functions.retain(|status| match_pattern(&status.name, pattern));
        functions.sort_by_cached_key(FunctionStatus::full_name);
        functions.dedup_by_key(|status| status.full_name());
        Ok(functions)
    }

    pub async fn get_function_status<T: AsRef<str>>(
        &self,
        function: &[T],
        system_functions: &[FunctionStatus],
    ) -> CatalogResult<FunctionStatus> {
        if let [name] = function {
            let name = Self::canonical_function_name(name.as_ref());
            let state = self.state()?;
            if let Some((_, status)) = state.sql_functions.get(&name) {
                return Ok(status.clone());
            }
            if state.functions.contains_key(&name) {
                return Ok(FunctionStatus::temporary(name.to_string()));
            }
            let mut system_functions = system_functions.iter();
            if let Some(status) =
                system_functions.find(|status| Self::canonical_function_name(&status.name) == name)
            {
                return Ok(status.clone());
            }
        }
        match self.stored_function(function).await? {
            Some((name, function)) => match name.as_slice() {
                [catalog, namespace @ .., name] => {
                    Ok(function.status(name.clone(), catalog.clone(), namespace.to_vec()))
                }
                _ => Err(self.unresolved_function(&name)?),
            },
            None => Err(self.unresolved_function(function)?),
        }
    }

    /// Whether the session has a function called `name`.
    pub fn has_session_function(&self, name: &str) -> CatalogResult<bool> {
        let state = self.state()?;
        let name = Self::canonical_function_name(name);
        Ok(state.sql_functions.contains_key(&name) || state.functions.contains_key(&name))
    }

    /// Removes the function of the session that is called `name`.
    pub fn drop_session_function(&self, name: &str, if_exists: bool) -> CatalogResult<()> {
        let mut state = self.state()?;
        let canonical_name = Self::canonical_function_name(name);
        let found = state.sql_functions.remove(&canonical_name).is_some()
            | state.functions.remove(&canonical_name).is_some();
        match found || if_exists {
            true => Ok(()),
            false => Err(CatalogError::NotFound(
                CatalogObject::Function,
                quoted_name(&[name]),
            )),
        }
    }

    /// Removes the function of a catalog that is called `name`.
    pub async fn drop_stored_function<T: AsRef<str>>(
        &self,
        name: &[T],
        if_exists: bool,
    ) -> CatalogResult<()> {
        if self.stored_function(name).await?.is_none() {
            return match if_exists {
                true => Ok(()),
                false => Err(self.unresolved_function(name)?),
            };
        }
        let (provider, database, name) = self.resolve_object(name)?;
        let name = Self::canonical_function_name(&name);
        let keys = vec![StoredFunction::property(&name)];
        let options = AlterDatabaseOptions::UnsetProperties { keys };
        provider.alter_database(&database, options).await
    }
}

/// The message for a function `name` that is not among the built-in ones, nor those of the session,
/// nor those of `namespace` if it is given.
pub fn unresolved_function<T: AsRef<str>>(name: &[T], namespace: Option<&[String]>) -> String {
    let path = ["`system`.`builtin`", "`system`.`session`"]
        .into_iter()
        .map(str::to_string)
        .chain(namespace.map(quoted_name));
    condition_message(
        "UNRESOLVED_ROUTINE",
        &[
            ("routineName", &quoted_name(name)),
            (
                "searchPath",
                &format!("[{}]", path.collect::<Vec<_>>().join(", ")),
            ),
        ],
    )
}
