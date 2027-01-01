use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::{Column, DFSchemaRef, TableReference};
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec;
use lakeserve_common_datafusion::utils::items::ItemTaker;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::unresolved::unresolved_column;
use crate::resolver::state::PlanResolverState;

/// Checks that no two of the `names` of columns are the same.
pub(super) fn check_distinct(names: impl IntoIterator<Item = String>) -> PlanResult<()> {
    let mut seen = HashSet::new();
    for name in names {
        if seen.contains(&name) {
            return Err(PlanError::condition(
                "COLUMN_ALREADY_EXISTS",
                &[("columnName", &quoted_name(&[name]))],
            ));
        }
        seen.insert(name);
    }
    Ok(())
}

impl PlanResolver<'_> {
    pub(super) fn resolve_table_reference(
        &self,
        name: &spec::ObjectName,
    ) -> PlanResult<TableReference> {
        let names = name.parts();
        match names {
            [a] => Ok(TableReference::Bare {
                table: Arc::from(a.as_ref()),
            }),
            [a, b] => Ok(TableReference::Partial {
                schema: Arc::from(a.as_ref()),
                table: Arc::from(b.as_ref()),
            }),
            [a, b, c] => Ok(TableReference::Full {
                catalog: Arc::from(a.as_ref()),
                schema: Arc::from(b.as_ref()),
                table: Arc::from(c.as_ref()),
            }),
            _ => Err(PlanError::invalid(format!("table reference: {names:?}"))),
        }
    }

    pub(super) fn resolve_column_candidates(
        &self,
        schema: &DFSchemaRef,
        name: &str,
        plan_id: Option<i64>,
        state: &PlanResolverState,
    ) -> Vec<Column> {
        schema
            .iter()
            .filter(|(_, field)| {
                state.get_field_info(field.name()).is_ok_and(|info| {
                    !info.is_hidden()
                        && info.matches(name, plan_id)
                        && (!self.config.case_sensitive || info.name() == name)
                })
            })
            .map(|x| x.into())
            .collect()
    }

    pub(super) fn resolve_optional_column(
        &self,
        schema: &DFSchemaRef,
        name: &str,
        plan_id: Option<i64>,
        state: &PlanResolverState,
    ) -> PlanResult<Option<Column>> {
        // TODO: Deduplicate candidates of the same attribute (e.g. `SELECT a, a`) as Spark does.
        let columns = self.resolve_column_candidates(schema, name, plan_id, state);
        if columns.len() > 1 {
            return Err(PlanError::AnalysisError(format!(
                "[AMBIGUOUS_REFERENCE] Reference {name} is ambiguous, found: {} matches",
                columns.len()
            )));
        }
        if columns.is_empty() {
            Ok(None)
        } else {
            Ok(Some(columns.one()?.clone()))
        }
    }

    /// Checks that no two columns of a new table have the same name.
    pub(super) fn check_distinct_columns<'a>(
        &self,
        names: impl IntoIterator<Item = &'a str>,
    ) -> PlanResult<()> {
        check_distinct(names.into_iter().map(|name| self.merge_name_key(name)))
    }

    pub(super) fn resolve_one_column(
        &self,
        schema: &DFSchemaRef,
        name: &str,
        state: &PlanResolverState,
    ) -> PlanResult<Column> {
        if let Some(column) = self.resolve_optional_column(schema, name, None, state)? {
            Ok(column)
        } else {
            let name = spec::ObjectName::bare(name);
            Err(unresolved_column(&name, schema, state))
        }
    }

    pub(super) fn resolve_columns<T: AsRef<str>>(
        &self,
        schema: &DFSchemaRef,
        names: &[T],
        state: &PlanResolverState,
    ) -> PlanResult<Vec<Column>> {
        names
            .iter()
            .map(|name| self.resolve_one_column(schema, name.as_ref(), state))
            .collect::<PlanResult<Vec<Column>>>()
    }

    /// Returns the user-visible field names for a resolved schema.
    pub(super) fn get_field_names(
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanResult<Vec<String>> {
        schema
            .fields()
            .iter()
            .map(|field| Ok(state.get_field_info(field.name())?.name().to_string()))
            .collect::<PlanResult<Vec<_>>>()
    }
}
