use std::sync::Arc;

use datafusion_expr::ScalarUDF;
use lakeserve_common::spec::SqlFunction;
use lakeserve_common_datafusion::catalog::FunctionStatus;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::CatalogManager;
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
            return Err(CatalogError::InvalidArgument(format!(
                "[ROUTINE_ALREADY_EXISTS] Cannot create the routine `{}` because a routine of that name already exists. Choose a different name, drop or replace the existing routine, or add the IF NOT EXISTS clause to tolerate a pre-existing routine.",
                function.name
            )));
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

    pub async fn list_functions<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
        system_functions: &[FunctionStatus],
        show_user_functions: bool,
        show_system_functions: bool,
    ) -> CatalogResult<Vec<FunctionStatus>> {
        let _ = self.get_database_by_qualifier(database).await?;
        let state = self.state()?;
        let mut functions = if show_system_functions {
            system_functions
                .iter()
                .filter(|status| match_pattern(&status.name, pattern))
                .cloned()
                .collect::<Vec<_>>()
        } else {
            vec![]
        };
        if show_user_functions {
            functions.extend(
                state
                    .functions
                    .keys()
                    .filter(|name| match_pattern(name.as_ref(), pattern))
                    .map(|name| FunctionStatus::temporary(name.to_string())),
            );
            functions.extend(
                (state.sql_functions.values())
                    .filter(|(function, _)| match_pattern(&function.name, pattern))
                    .map(|(_, status)| status.clone()),
            );
        }
        functions.sort_by(|left, right| left.name.cmp(&right.name));
        functions.dedup_by(|left, right| left.name == right.name);
        Ok(functions)
    }

    pub async fn get_function_status<T: AsRef<str>>(
        &self,
        function: &[T],
        system_functions: &[FunctionStatus],
    ) -> CatalogResult<FunctionStatus> {
        let (name, database) = function
            .split_last()
            .ok_or_else(|| CatalogError::InvalidArgument("empty function name".to_string()))?;
        if !database.is_empty() {
            let _ = self.get_database_by_qualifier(database).await?;
            return Err(CatalogError::NotFound(
                CatalogObject::Function,
                function
                    .iter()
                    .map(|part| part.as_ref())
                    .collect::<Vec<_>>()
                    .join("."),
            ));
        }
        let name = Self::canonical_function_name(name.as_ref());
        let state = self.state()?;
        if let Some((_, status)) = state.sql_functions.get(&name) {
            return Ok(status.clone());
        }
        if state.functions.contains_key(&name) {
            return Ok(FunctionStatus::temporary(name.to_string()));
        }
        system_functions
            .iter()
            .find(|status| Self::canonical_function_name(&status.name) == name)
            .cloned()
            .ok_or_else(|| CatalogError::NotFound(CatalogObject::Function, name.to_string()))
    }

    pub async fn deregister_function<T: AsRef<str>>(
        &self,
        function: &[T],
        if_exists: bool,
        is_temporary: bool,
    ) -> CatalogResult<()> {
        let [name] = function else {
            return Err(CatalogError::NotSupported(
                "qualified function name".to_string(),
            ));
        };
        let mut state = self.state()?;
        let name = Self::canonical_function_name(name.as_ref());
        if !is_temporary && state.sql_functions.contains_key(&name) {
            return Err(CatalogError::InvalidArgument(format!(
                "{name} is a built-in/temporary function. 'DROP FUNCTION' expects a persistent function."
            )));
        }
        let found =
            state.sql_functions.remove(&name).is_some() || state.functions.remove(&name).is_some();
        if !found && !if_exists {
            return Err(CatalogError::NotFound(
                CatalogObject::Function,
                name.to_string(),
            ));
        }
        Ok(())
    }
}
