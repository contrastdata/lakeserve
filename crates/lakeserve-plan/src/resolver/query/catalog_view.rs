//! The reads of a view that a catalog stores. Its query is resolved anew for each of them, with
//! the names and the settings of the session that created it, and the columns that it has by now
//! are fitted to those that the view was created with.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::Field;
use datafusion_common::{Column, TableReference};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, SubqueryAlias};
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec::{self, ViewSchemaMode};
use lakeserve_common_datafusion::catalog::{TableColumnStatus, TableKind, TableStatus, ViewOrigin};
use lakeserve_common_datafusion::column_metadata::with_column_comments;
use lakeserve_common_datafusion::rename::logical_plan::rename_logical_plan;
use lakeserve_common_datafusion::type_coercion::up_cast::can_up_cast;
use lakeserve_common_datafusion::type_name::{is_same_spark_type, spark_sql_type};
use lakeserve_function::scalar::spark_cast::SparkCastMode;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

/// What of a stored view its read uses.
struct CatalogView<'a> {
    /// Its catalog, its namespace and its name.
    name: Vec<String>,
    definition: &'a str,
    columns: &'a [TableColumnStatus],
    origin: &'a ViewOrigin,
}

impl PlanResolver<'_> {
    /// Resolves the read of the view `status` of a catalog, which the statement calls
    /// `reference`.
    pub(super) async fn resolve_catalog_view(
        &self,
        status: &TableStatus,
        reference: TableReference,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let TableKind::View {
            definition,
            columns,
            origin,
            ..
        } = &status.kind
        else {
            return Err(PlanError::internal("the read of a view is not of a view"));
        };
        let name = (status.catalog.iter())
            .chain(&status.database)
            .chain([&status.name]);
        let view = CatalogView {
            name: name.cloned().collect(),
            definition,
            columns,
            origin,
        };
        let ast = lakeserve_sql_analyzer::parser::parse_one_statement(definition)?;
        let spec::Plan::Query(query) = lakeserve_sql_analyzer::statement::from_ast_statement(ast)?
        else {
            return Err(PlanError::invalid("view definition must be a query"));
        };
        let resolver = PlanResolver {
            ctx: self.ctx,
            config: Arc::new(self.config.with_view_settings(&origin.settings)),
            buffered_target: self.buffered_target,
        };
        let plan = {
            let mut scope = state.enter_own_scope();
            let state = scope.state();
            state.set_view_namespace(origin.namespace.clone());
            resolver.resolve_stored_query(query, state).await?
        };
        // The view has the columns of its query, whichever they are.
        if columns.is_empty() || origin.schema_mode == ViewSchemaMode::Evolution {
            let alias = SubqueryAlias::try_new(Arc::new(plan), reference)?;
            return Ok(LogicalPlan::SubqueryAlias(alias));
        }
        let plan = resolver.fit_view_columns(&view, plan, state)?;
        let plan = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(Arc::new(plan), reference)?);
        let names = state.register_field_names(columns.iter().map(|column| &column.name));
        let plan = rename_logical_plan(plan, &names)?;
        let comments = columns.iter().map(|column| column.comment.clone());
        let plan = with_column_comments(plan, &comments.collect::<Vec<_>>())?;
        // Spark renames view columns below the view's alias, so missing-reference
        // recovery must not see the definition's column names under this output.
        state.register_missing_input_boundary(&plan);
        Ok(plan)
    }

    /// The columns of `plan`, the query of `view`, that the columns of the view are, each of the
    /// type that the view allows it.
    fn fit_view_columns(
        &self,
        view: &CatalogView,
        plan: LogicalPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let queried = Self::get_field_names(plan.schema(), state)?;
        let indices = view.columns_of(&queried, self.config.case_sensitive)?;
        let schema = plan.schema();
        let mut unchanged = indices.len() == queried.len();
        let mut columns = vec![];
        for (position, (index, column)) in indices.into_iter().zip(view.columns).enumerate() {
            let (qualifier, field) = schema.qualified_field(index);
            let value = Expr::Column(Column::from((qualifier, field)));
            let cast =
                self.cast_view_column(view, value.clone(), field, &column.field(), schema)?;
            unchanged &= position == index && cast == value;
            columns.push((cast, index));
        }
        if unchanged {
            return Ok(plan);
        }
        let columns = columns.into_iter().map(|(value, index)| {
            let name = queried.get(index).cloned().unwrap_or_default();
            value.alias(state.register_field_name(name))
        });
        let columns = columns.collect::<Vec<_>>();
        Ok(LogicalPlanBuilder::from(plan).project(columns)?.build()?)
    }

    fn cast_view_column(
        &self,
        view: &CatalogView,
        value: Expr,
        field: &Field,
        to: &Field,
        schema: &datafusion_common::DFSchemaRef,
    ) -> PlanResult<Expr> {
        if is_same_spark_type(field, to) {
            return Ok(value);
        }
        match view.origin.schema_mode {
            ViewSchemaMode::TypeEvolution | ViewSchemaMode::Evolution => return Ok(value),
            ViewSchemaMode::Binding if !can_up_cast(field, to) => {
                return Err(PlanError::condition(
                    "CANNOT_UP_CAST_DATATYPE",
                    &[
                        ("expression", to.name()),
                        ("sourceType", &format!("\"{}\"", spark_sql_type(field))),
                        ("targetType", &format!("\"{}\"", spark_sql_type(to))),
                        (
                            "details",
                            "The type path of the target object is:\n\nYou can either add an \
                            explicit cast to the input data or choose a higher precision type of \
                            the field in the target object",
                        ),
                    ],
                ));
            }
            ViewSchemaMode::Binding | ViewSchemaMode::Compensation => {}
        }
        self.cast_value(value, to, SparkCastMode::Fail, schema)
    }
}

impl CatalogView<'_> {
    /// Where the columns of the view are among those of its query, which are `queried` now. They
    /// are found by the names that the query had for them; for a view whose catalog does not
    /// tell them, by position as long as there are as many, and by the view's names otherwise.
    fn columns_of(&self, queried: &[String], case_sensitive: bool) -> PlanResult<Vec<usize>> {
        let recorded = &self.origin.query_columns;
        let wanted: Vec<&String> = if recorded.len() == self.columns.len() {
            recorded.iter().collect()
        } else if queried.len() == self.columns.len() {
            return Ok((0..queried.len()).collect());
        } else {
            self.columns.iter().map(|column| &column.name).collect()
        };
        let key = |name: &str| match case_sensitive {
            true => name.to_string(),
            false => name.to_lowercase(),
        };
        let mut places = HashMap::<String, Vec<usize>>::new();
        for (index, name) in queried.iter().enumerate() {
            places.entry(key(name)).or_default().push(index);
        }
        let mut counts = HashMap::<String, usize>::new();
        for name in &wanted {
            *counts.entry(key(name)).or_default() += 1;
        }
        // The columns of one name are taken in turn.
        let mut taken = HashMap::<String, usize>::new();
        let mut indices = vec![];
        for name in wanted {
            let key = key(name);
            let found = places.get(&key).map(Vec::as_slice).unwrap_or_default();
            let expected = counts.get(&key).copied().unwrap_or_default();
            let turn = taken.entry(key).or_default();
            match found.get(*turn) {
                Some(index) if found.len() == expected => indices.push(*index),
                _ => return Err(self.lacks_column(name, expected, found, queried)),
            }
            *turn += 1;
        }
        Ok(indices)
    }

    /// The error that the query has `found` among its columns `queried` for the `expected` columns
    /// of the name `column`.
    fn lacks_column(
        &self,
        column: &str,
        expected: usize,
        found: &[usize],
        queried: &[String],
    ) -> PlanError {
        let found = found.iter().filter_map(|index| queried.get(*index));
        let found = found.map(|name| quoted_name(&[name])).collect::<Vec<_>>();
        let suggestion = format!(
            "CREATE OR REPLACE VIEW {} AS {}",
            self.name.join("."),
            self.definition.trim()
        );
        PlanError::condition(
            "INCOMPATIBLE_VIEW_SCHEMA_CHANGE",
            &[
                ("viewName", &quoted_name(&self.name)),
                ("colName", column),
                ("expectedNum", &expected.to_string()),
                ("actualCols", &format!("[{}]", found.join(","))),
                ("suggestion", &suggestion),
            ],
        )
    }
}
