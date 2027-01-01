use std::cmp::Ordering;
use std::sync::Arc;

use datafusion_common::TableReference;
use datafusion_expr::{LogicalPlan, SubqueryAlias};
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog::manager::tracker::CatalogViewPlanId;
use lakeserve_catalog::manager::view::ViewChange;
use lakeserve_catalog::provider::{
    CreateTemporaryViewColumnOptions, CreateTemporaryViewOptions, CreateViewColumnOptions,
    CreateViewOptions, DropTemporaryViewOptions, DropViewOptions,
};
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec;
use lakeserve_common::storage_credentials::is_storage_option_key;
use lakeserve_common_datafusion::catalog::{TableKind, TemporaryViewSource, ViewPlan};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::nesting::make_room_to_resolve;
use lakeserve_common_datafusion::rename::logical_plan::rename_logical_plan;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::schema::check_distinct;
use crate::resolver::state::{PlanResolverState, SessionVariableUse};

impl PlanResolver<'_> {
    pub(in super::super) async fn resolve_catalog_create_view(
        &self,
        view: spec::ObjectName,
        definition: spec::ViewDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ViewDefinition {
            definition,
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
        } = definition;
        // Resolve the query plan to register fields in state and extract column types.
        state.session_variables = SessionVariableUse::Refused;
        let resolved_input = self.resolve_query_plan(*input, state).await?;
        let schema = resolved_input.schema();
        let names = Self::get_field_names(schema, state)?;
        let names = self.view_column_names(&view, columns.as_deref(), names)?;
        let columns = if let Some(columns) = columns {
            columns
                .into_iter()
                .zip(schema.fields().iter())
                .map(|(x, field)| {
                    let spec::ViewColumnDefinition { name, comment } = x;
                    CreateViewColumnOptions {
                        name,
                        data_type: field.data_type().clone(),
                        nullable: field.is_nullable(),
                        comment,
                    }
                })
                .collect()
        } else {
            names
                .into_iter()
                .zip(schema.fields().iter())
                .map(|(name, field)| CreateViewColumnOptions {
                    name,
                    data_type: field.data_type().clone(),
                    nullable: field.is_nullable(),
                    comment: None,
                })
                .collect()
        };
        let command = CatalogCommand::CreateView {
            view: view.into(),
            options: CreateViewOptions {
                definition,
                columns,
                comment,
                if_not_exists,
                replace,
                properties,
            },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) async fn resolve_catalog_create_temporary_view(
        &self,
        view: spec::Identifier,
        is_global: bool,
        definition: spec::TemporaryViewDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let options = self
            .resolve_temporary_view_options(&view, is_global, definition, state)
            .await?;
        self.resolve_catalog_command(CatalogCommand::CreateTemporaryView {
            view: view.into(),
            is_global,
            options,
        })
    }

    /// Resolves `CACHE TABLE`, which with a query creates a temporary view of it.
    pub(in super::super) async fn resolve_catalog_cache_table(
        &self,
        table: spec::ObjectName,
        query: Option<Box<spec::QueryPlan>>,
        level: spec::StorageLevel,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let view = match (query, table.parts()) {
            (None, _) => None,
            (Some(input), [view]) => {
                let definition = spec::TemporaryViewDefinition {
                    input,
                    columns: None,
                    if_not_exists: false,
                    replace: false,
                    comment: None,
                    properties: vec![],
                };
                let options = self
                    .resolve_temporary_view_options(view, false, definition, state)
                    .await?;
                Some(options)
            }
            (Some(_), _) => {
                return Err(PlanError::invalid(
                    "CACHE TABLE of a query requires a name without a database",
                ));
            }
        };
        self.resolve_catalog_command(CatalogCommand::CacheTable {
            table: table.into(),
            view,
            level,
        })
    }

    /// The names of the columns of `view`, which are those of its query unless it lists others.
    fn view_column_names(
        &self,
        view: &spec::ObjectName,
        listed: Option<&[spec::ViewColumnDefinition]>,
        queried: Vec<String>,
    ) -> PlanResult<Vec<String>> {
        let names = match listed {
            None => queried,
            Some(listed) => {
                let listed = listed.iter().map(|x| x.name.clone()).collect::<Vec<_>>();
                let reason = match listed.len().cmp(&queried.len()) {
                    Ordering::Equal => None,
                    Ordering::Less => Some("TOO_MANY_DATA_COLUMNS"),
                    Ordering::Greater => Some("NOT_ENOUGH_DATA_COLUMNS"),
                };
                if let Some(reason) = reason {
                    let quoted = |names: &[String]| {
                        let names = names.iter().map(|name| quoted_name(&[name]));
                        names.collect::<Vec<_>>().join(", ")
                    };
                    return Err(PlanError::condition(
                        &format!("CREATE_VIEW_COLUMN_ARITY_MISMATCH.{reason}"),
                        &[
                            ("viewName", &quoted_name(view.parts())),
                            ("viewColumns", &quoted(&listed)),
                            ("dataColumns", &quoted(&queried)),
                        ],
                    ));
                }
                listed
            }
        };
        // Spark allows names that differ in case alone in the views of DataFrames.
        check_distinct(names.iter().cloned())?;
        Ok(names)
    }

    async fn resolve_temporary_view_options(
        &self,
        view: &spec::Identifier,
        is_global: bool,
        definition: spec::TemporaryViewDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<CreateTemporaryViewOptions<CatalogViewPlanId>> {
        let spec::TemporaryViewDefinition {
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
        } = definition;
        // A global temporary view is shared by every session, while the storage credentials of
        // a read stay with the session that gave them.
        if is_global
            && let spec::QueryNode::Read {
                read_type: spec::ReadType::DataSource(data_source),
                ..
            } = &input.node
            && let Some((key, _)) = data_source
                .options
                .iter()
                .find(|(key, _)| is_storage_option_key(key))
        {
            return Err(PlanError::invalid(format!(
                "storage option '{key}' is not supported for global temporary views"
            )));
        }
        // A view created with `USING` is backed by a data source. We keep the
        // format and options (which carry the `path`) so that `INSERT INTO` the
        // view can write to the same location, like Spark treats it as a table.
        // A view whose read gives storage credentials keeps no source: the
        // credentials stay with its resolved read alone, which is read-only.
        let source = match &input.node {
            spec::QueryNode::Read {
                read_type: spec::ReadType::DataSource(data_source),
                ..
            } if !data_source
                .options
                .iter()
                .any(|(key, _)| is_storage_option_key(key)) =>
            {
                data_source
                    .format
                    .clone()
                    .map(|format| TemporaryViewSource {
                        format,
                        options: data_source.options.clone(),
                    })
            }
            _ => None,
        };
        state.session_variables = SessionVariableUse::References;
        state.view_reads = Some(vec![]);
        let input = self.resolve_query_plan(*input, state).await?;
        let reads = state.view_reads.take().unwrap_or_default();
        // Another session has other DataFrames of the same plan IDs.
        let plan_columns = if is_global {
            vec![]
        } else {
            let fields = input.schema().fields().iter();
            fields
                .map(|field| Ok(state.get_field_info(field.name())?.plan_columns().clone()))
                .collect::<PlanResult<Vec<_>>>()?
        };
        let input = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
            Arc::new(input),
            TableReference::Bare {
                table: String::from(view.clone()).into(),
            },
        )?);

        let fields = Self::get_field_names(input.schema(), state)?;
        let name = spec::ObjectName::bare(view.clone());
        let fields = self.view_column_names(&name, columns.as_deref(), fields)?;
        let columns = columns
            .into_iter()
            .flatten()
            .map(|x| {
                let spec::ViewColumnDefinition { name: _, comment } = x;
                CreateTemporaryViewColumnOptions { comment }
            })
            .collect::<Vec<_>>();
        let input = rename_logical_plan(input, &fields)?;
        // A view may read the one before it, so that a session's views nest without end.
        make_room_to_resolve(&input).await?;
        let manager = self.ctx.extension::<CatalogManager>()?;
        let view = ViewPlan::new(Arc::new(input), reads).with_plan_columns(plan_columns);
        let input: CatalogViewPlanId = manager.track_view_plan(view)?;
        Ok(CreateTemporaryViewOptions {
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
            source,
        })
    }

    pub(in super::super) async fn resolve_catalog_alter_view(
        &self,
        view: spec::ObjectName,
        operation: spec::AlterViewOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::AlterViewOperation::{Query, Rename, SetProperties, UnsetProperties};
        let status = self
            .ctx
            .extension::<CatalogManager>()?
            .get_table_or_view(view.parts())
            .await?;
        let change = match operation {
            Query { definition, input } => {
                let (is_global, comment, properties) = match status.kind {
                    TableKind::Table { .. } => return Err(not_a_view(&status.name)),
                    TableKind::View {
                        comment,
                        properties,
                        ..
                    } => {
                        let definition = spec::ViewDefinition {
                            definition,
                            input,
                            columns: None,
                            if_not_exists: false,
                            replace: true,
                            comment,
                            properties,
                        };
                        return self
                            .resolve_catalog_create_view(view, definition, state)
                            .await;
                    }
                    TableKind::TemporaryView {
                        comment,
                        properties,
                        ..
                    } => (false, comment, properties),
                    TableKind::GlobalTemporaryView {
                        comment,
                        properties,
                        ..
                    } => (true, comment, properties),
                };
                let definition = spec::TemporaryViewDefinition {
                    input,
                    columns: None,
                    if_not_exists: false,
                    replace: true,
                    comment,
                    properties,
                };
                let view = spec::Identifier::from(status.name);
                return self
                    .resolve_catalog_create_temporary_view(view, is_global, definition, state)
                    .await;
            }
            Rename { name } => ViewChange::Rename(name.into()),
            SetProperties { properties } => ViewChange::SetProperties(properties),
            UnsetProperties { keys } => ViewChange::UnsetProperties(keys),
        };
        self.resolve_catalog_command(CatalogCommand::AlterView {
            view: view.into(),
            change,
        })
    }

    pub(in super::super) async fn resolve_catalog_drop_view(
        &self,
        view: spec::ObjectName,
        if_exists: bool,
    ) -> PlanResult<LogicalPlan> {
        let command = CatalogCommand::DropView {
            view: view.into(),
            options: DropViewOptions { if_exists },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) async fn resolve_catalog_drop_temporary_view(
        &self,
        view: spec::Identifier,
        is_global: bool,
        if_exists: bool,
    ) -> PlanResult<LogicalPlan> {
        let command = CatalogCommand::DropTemporaryView {
            view: view.into(),
            is_global,
            options: DropTemporaryViewOptions { if_exists },
        };
        self.resolve_catalog_command(command)
    }
}

fn not_a_view(name: &str) -> PlanError {
    PlanError::AnalysisError(format!(
        "[EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE] The table `{name}` does not support ALTER VIEW ... AS."
    ))
}
