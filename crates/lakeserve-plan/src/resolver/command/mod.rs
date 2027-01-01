use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion_expr::{Extension, LogicalPlan};
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_catalog::provider::{
    AlterDatabaseOptions, AlterTableOptions, DropDatabaseOptions, DropTableOptions,
};
use lakeserve_common::spec;
use lakeserve_source::lakesource::IndexOperation;

use crate::catalog::CatalogCommandNode;
use crate::error::{PlanError, PlanResult};
use crate::function::list_built_in_function_statuses;
use crate::resolver::PlanResolver;
use crate::resolver::command::session_variable::session_variable_name;
use crate::resolver::sql_function::CreatedFunction;
use crate::resolver::state::PlanResolverState;

mod analyze;
mod catalog;
mod checkpoint;
mod delete;
mod describe;
mod execute_immediate;
mod explain;
mod function;
mod insert;
mod merge;
mod partitions;
mod procedure;
mod row_level;
mod session_variable;
mod show;
mod store_assignment;
mod table_properties;
mod truncate;
mod update;
mod variable;
mod with_relations;
mod write;
mod write_v1;
mod write_v2;

pub(super) use store_assignment::quote_identifier;

impl PlanResolver<'_> {
    /// Resolves a command plan into a logical plan.
    #[async_recursion]
    pub(super) async fn resolve_command_plan(
        &self,
        plan: spec::CommandPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::CommandNode;

        match plan.node {
            CommandNode::ShowString(show) => self.resolve_command_show_string(show, state).await,
            CommandNode::HtmlString(html) => self.resolve_command_html_string(html, state).await,
            CommandNode::WithRelations { root, references } => {
                self.resolve_command_with_relations(*root, references, state)
                    .await
            }
            CommandNode::CallProcedure {
                procedure,
                arguments,
                named_arguments,
            } => {
                self.resolve_command_call_procedure(procedure, arguments, named_arguments, state)
                    .await
            }
            CommandNode::CurrentDatabase => {
                self.resolve_catalog_command(CatalogCommand::CurrentDatabase)
            }
            CommandNode::SetCurrentDatabase { database } => {
                self.resolve_catalog_command(CatalogCommand::SetCurrentDatabase {
                    database: database.into(),
                })
            }
            CommandNode::ListDatabases { qualifier, pattern } => {
                self.resolve_catalog_command(CatalogCommand::ListDatabases {
                    qualifier: qualifier.map(|x| x.into()).unwrap_or_default(),
                    pattern,
                })
            }
            CommandNode::ShowTableProperties { table, property } => {
                self.resolve_show_table_properties(
                    table,
                    table_properties::View::Properties(property),
                )
                .await
            }
            CommandNode::ShowIndexes {
                table,
                extended,
                verify,
            } => {
                self.resolve_show_table_properties(
                    table,
                    table_properties::View::Indexes { extended, verify },
                )
                .await
            }
            CommandNode::ShowDatabases { qualifier, pattern } => {
                self.resolve_catalog_command(CatalogCommand::ShowDatabases {
                    qualifier: qualifier.map(|x| x.into()).unwrap_or_default(),
                    pattern,
                })
            }
            CommandNode::ShowCatalogs { pattern } => {
                self.resolve_catalog_command(CatalogCommand::ShowCatalogs { pattern })
            }
            CommandNode::ShowViews { database, pattern } => {
                self.resolve_catalog_command(CatalogCommand::ShowViews {
                    database: database.map(|x| x.into()).unwrap_or_default(),
                    pattern,
                })
            }
            CommandNode::ShowColumns { table } => {
                self.resolve_catalog_command(CatalogCommand::ShowColumns {
                    table: table.into(),
                })
            }
            CommandNode::ShowTables { database, pattern } => {
                self.resolve_catalog_command(CatalogCommand::ShowTables {
                    database: database.map(|x| x.into()).unwrap_or_default(),
                    pattern,
                })
            }
            CommandNode::ShowTableExtended { database, pattern } => {
                self.resolve_catalog_command(CatalogCommand::ShowTableExtended {
                    database: database.map(|x| x.into()).unwrap_or_default(),
                    pattern,
                })
            }
            CommandNode::ShowFunctions {
                database,
                pattern,
                show_user_functions,
                show_system_functions,
            } => self.resolve_catalog_command(CatalogCommand::ShowFunctions {
                database: database.map(|x| x.into()).unwrap_or_default(),
                pattern,
                system_functions: list_built_in_function_statuses(),
                show_user_functions,
                show_system_functions,
            }),
            CommandNode::ListTables { database, pattern } => {
                self.resolve_catalog_command(CatalogCommand::ListTables {
                    database: database.map(|x| x.into()).unwrap_or_default(),
                    pattern,
                })
            }
            CommandNode::ListViews { database, pattern } => {
                self.resolve_catalog_command(CatalogCommand::ListViews {
                    database: database.map(|x| x.into()).unwrap_or_default(),
                    pattern,
                })
            }
            CommandNode::ListFunctions { database, pattern } => {
                self.resolve_catalog_command(CatalogCommand::ListFunctions {
                    database: database.map(|x| x.into()).unwrap_or_default(),
                    pattern,
                    system_functions: list_built_in_function_statuses(),
                })
            }
            CommandNode::ListColumns { table } => {
                self.resolve_catalog_command(CatalogCommand::ListColumns {
                    table: table.into(),
                })
            }
            CommandNode::GetDatabase { database } => {
                self.resolve_catalog_command(CatalogCommand::GetDatabase {
                    database: database.into(),
                })
            }
            CommandNode::GetTable { table } => {
                self.resolve_catalog_command(CatalogCommand::GetTable {
                    table: table.into(),
                })
            }
            CommandNode::GetFunction { function } => {
                self.resolve_catalog_command(CatalogCommand::GetFunction {
                    function: function.into(),
                    system_functions: list_built_in_function_statuses(),
                })
            }
            CommandNode::DatabaseExists { database } => {
                self.resolve_catalog_command(CatalogCommand::DatabaseExists {
                    database: database.into(),
                })
            }
            CommandNode::TableExists { table } => {
                self.resolve_catalog_command(CatalogCommand::TableExists {
                    table: table.into(),
                })
            }
            CommandNode::FunctionExists { function } => {
                self.resolve_catalog_command(CatalogCommand::FunctionExists {
                    function: function.into(),
                    system_functions: list_built_in_function_statuses(),
                })
            }
            CommandNode::CreateTable { table, definition } => {
                self.resolve_catalog_create_table(table, definition, state)
                    .await
            }
            CommandNode::CreateTableLike {
                table,
                source,
                definition,
            } => {
                self.resolve_catalog_create_table_like(table, source, definition)
                    .await
            }
            CommandNode::CreateTableAsSelect {
                table,
                definition,
                query,
            } => {
                self.resolve_catalog_create_table_as_select(table, definition, *query, state)
                    .await
            }
            CommandNode::DropView { view, if_exists } => {
                self.resolve_catalog_drop_view(view, if_exists).await
            }
            CommandNode::DropTemporaryView {
                view,
                is_global,
                if_exists,
            } => {
                self.resolve_catalog_drop_temporary_view(view, is_global, if_exists)
                    .await
            }
            CommandNode::DropDatabase {
                database,
                if_exists,
                cascade,
            } => self.resolve_catalog_command(CatalogCommand::DropDatabase {
                database: database.into(),
                options: DropDatabaseOptions { if_exists, cascade },
            }),
            CommandNode::CreateFunction {
                name,
                function,
                definition,
                replace,
                if_not_exists,
            } => {
                let created = CreatedFunction {
                    name,
                    function,
                    definition,
                };
                self.resolve_create_function(created, replace, if_not_exists, state)
                    .await
            }
            CommandNode::CreateTemporaryFunction { function, replace } => {
                self.resolve_create_temporary_function(function, replace, state)
                    .await
            }
            CommandNode::DropFunction {
                function,
                if_exists,
                is_temporary,
            } => self.resolve_drop_function(function, if_exists, is_temporary),
            CommandNode::DropTable {
                table,
                if_exists,
                purge,
            } => self.resolve_catalog_command(CatalogCommand::DropTable {
                table: table.into(),
                options: DropTableOptions { if_exists, purge },
            }),
            CommandNode::AlterPartitions { table, operation } => {
                self.resolve_command_alter_partitions(table, operation, state)
                    .await
            }
            CommandNode::RecoverPartitions { table, statement } => {
                self.resolve_command_recover_partitions(table, &statement, state)
                    .await
            }
            CommandNode::ShowPartitions { table, partition } => {
                self.resolve_command_show_partitions(table, partition, state)
                    .await
            }
            CommandNode::IsCached { table } => {
                self.resolve_catalog_command(CatalogCommand::IsCached {
                    table: table.into(),
                })
            }
            CommandNode::CacheTable {
                table,
                lazy: _,
                storage_level,
                query,
            } => {
                let level = storage_level.unwrap_or(spec::StorageLevel::DEFAULT);
                self.resolve_catalog_cache_table(table, query, level, state)
                    .await
            }
            CommandNode::UncacheTable { table, if_exists } => {
                self.resolve_catalog_command(CatalogCommand::UncacheTable {
                    table: table.into(),
                    if_exists,
                })
            }
            CommandNode::ClearCache => self.resolve_catalog_command(CatalogCommand::ClearCache),
            CommandNode::RefreshTable { table } => {
                self.resolve_catalog_command(CatalogCommand::RefreshTable {
                    table: table.into(),
                })
            }
            CommandNode::RefreshByPath { path } => {
                self.resolve_catalog_command(CatalogCommand::RefreshByPath { path })
            }
            CommandNode::CreateIndex {
                table,
                index,
                columns,
                if_not_exists,
            } => {
                let [column] = columns.as_slice() else {
                    return Err(PlanError::unsupported(
                        "CREATE INDEX requires one column per index",
                    ));
                };
                let [column] = column.parts() else {
                    return Err(PlanError::unsupported("Indexes require a top-level column"));
                };
                self.resolve_catalog_command(CatalogCommand::AlterTable {
                    table: table.into(),
                    if_exists: false,
                    options: AlterTableOptions::Index(IndexOperation::Create {
                        name: index.into(),
                        column: column.as_ref().to_owned(),
                        if_not_exists,
                        case_sensitive: self.config.case_sensitive,
                    }),
                })
            }
            CommandNode::MaterializeIndex {
                table,
                index,
                predicate,
                max_files,
            } => {
                let string =
                    |value| spec::Expr::Literal(spec::Literal::Utf8 { value: Some(value) });
                let mut arguments = vec![("index_name".into(), string(index.into()))];
                if let Some(predicate) = predicate {
                    arguments.push(("where".into(), string(predicate)));
                }
                if let Some(value) = max_files {
                    arguments.push((
                        "max_files".into(),
                        spec::Expr::Literal(spec::Literal::Int64 { value: Some(value) }),
                    ));
                }
                self.resolve_command_call_table_procedure(
                    "iceberg".to_string(),
                    "materialize_index".to_string(),
                    table,
                    arguments,
                    state,
                )
                .await
            }
            CommandNode::DropIndex {
                table,
                index,
                if_exists,
            } => self.resolve_catalog_command(CatalogCommand::AlterTable {
                table: table.into(),
                if_exists: false,
                options: AlterTableOptions::Index(IndexOperation::Drop {
                    name: index.into(),
                    if_exists,
                    case_sensitive: self.config.case_sensitive,
                }),
            }),
            CommandNode::CurrentCatalog => {
                self.resolve_catalog_command(CatalogCommand::CurrentCatalog)
            }
            CommandNode::SetCurrentCatalog { catalog } => {
                self.resolve_catalog_command(CatalogCommand::SetCurrentCatalog {
                    catalog: catalog.into(),
                })
            }
            CommandNode::ListCatalogs { pattern } => {
                self.resolve_catalog_command(CatalogCommand::ListCatalogs { pattern })
            }
            CommandNode::CreateCatalog { .. } => Err(PlanError::todo("create catalog")),
            CommandNode::CreateDatabase {
                database,
                definition,
            } => self.resolve_catalog_create_database(database, definition),
            CommandNode::AlterDatabase {
                database,
                operation,
            } => self.resolve_catalog_alter_database(database, operation),
            CommandNode::ShowCurrentNamespace => {
                self.resolve_catalog_command(CatalogCommand::ShowCurrentNamespace)
            }
            CommandNode::RegisterFunction(function) => {
                self.resolve_catalog_register_function(function, state)
            }
            CommandNode::RegisterTableFunction(function) => {
                self.resolve_catalog_register_table_function(function, state)
            }
            CommandNode::RefreshFunction { function } => {
                self.check_stored_function_name("REFRESH FUNCTION", &function, "")?;
                self.resolve_catalog_command(CatalogCommand::RefreshFunction {
                    function: function.into(),
                })
            }
            CommandNode::CreateView { view, definition } => {
                self.resolve_catalog_create_view(view, definition, state)
                    .await
            }
            CommandNode::CreateTemporaryView {
                view,
                is_global,
                definition,
            } => {
                self.resolve_catalog_create_temporary_view(view, is_global, definition, state)
                    .await
            }
            CommandNode::RemoteCheckpoint { relation_id, input } => {
                self.resolve_command_remote_checkpoint(relation_id, *input, state)
                    .await
            }
            CommandNode::Write(write) => self.resolve_command_write(write, state).await,
            CommandNode::WriteTo(write_to) => self.resolve_command_write_to(write_to, state).await,
            CommandNode::Explain { mode, input } => {
                self.resolve_command_explain(*input, mode, state).await
            }
            CommandNode::InsertOverwriteDirectory {
                input,
                local,
                location,
                file_format,
                row_format,
                options,
            } => {
                self.resolve_command_insert_overwrite_directory(
                    *input,
                    local,
                    location,
                    file_format,
                    row_format,
                    options,
                    state,
                )
                .await
            }
            CommandNode::InsertInto {
                input,
                table,
                mode,
                partition,
                if_not_exists,
                options,
            } => {
                self.resolve_command_insert_into(
                    *input,
                    table,
                    mode,
                    partition,
                    if_not_exists,
                    options,
                    state,
                )
                .await
            }
            CommandNode::MultiInsert { inserts } => {
                self.resolve_command_multi_insert(inserts, state).await
            }
            CommandNode::MergeInto(merge) => self.resolve_command_merge_into(merge, state).await,
            CommandNode::SetVariable { variable, value } => {
                self.resolve_command_set_variable(variable, value).await
            }
            CommandNode::ExecuteImmediate { .. } | CommandNode::WithParameters { .. } => Err(
                PlanError::internal("a statement that runs another is resolved as that one"),
            ),
            CommandNode::DeclareSessionVariables {
                names,
                replace,
                data_type,
                default,
            } => {
                self.resolve_command_declare_session_variables(
                    names, replace, data_type, default, state,
                )
                .await
            }
            CommandNode::SetSessionVariables { names, values } => {
                self.resolve_command_set_session_variables(names, values, state)
                    .await
            }
            CommandNode::DropSessionVariable { name, if_exists } => {
                self.resolve_catalog_command(CatalogCommand::DropSessionVariable {
                    name: session_variable_name(&name)?,
                    if_exists,
                })
            }
            CommandNode::ResetVariable {
                variable: Some(variable),
            } => Ok(self.resolve_command_reset_variable(variable)),
            CommandNode::ShowVariables { .. } => Err(PlanError::unsupported(
                "SET without a value requires a Spark session",
            )),
            CommandNode::ResetVariable { variable: None } => {
                Err(PlanError::unsupported("RESET requires a Spark session"))
            }
            CommandNode::Update {
                table,
                table_alias,
                assignments,
                condition,
            } => {
                self.resolve_command_update(table, table_alias, assignments, condition, state)
                    .await
            }
            CommandNode::Delete {
                table,
                table_alias,
                condition,
            } => {
                let delete = spec::Delete {
                    table,
                    table_alias,
                    condition,
                };
                self.resolve_command_delete(delete, state).await
            }
            CommandNode::TruncateTable { table, partition } if !partition.is_empty() => {
                self.resolve_command_truncate_partition(table, partition, state)
                    .await
            }
            CommandNode::TruncateTable { table, .. } => {
                self.resolve_command_truncate(table, state).await
            }
            CommandNode::AlterTable {
                table,
                if_exists,
                operation,
            } => self.resolve_catalog_alter_table(table, if_exists, operation, state),
            CommandNode::AlterView {
                view,
                if_exists: _,
                operation,
            } => {
                self.resolve_catalog_alter_view(view, operation, state)
                    .await
            }
            CommandNode::LoadData { .. } => Err(PlanError::todo("CommandNode::LoadData")),
            CommandNode::AnalyzeTable {
                table,
                partition,
                for_columns,
                columns,
                no_scan,
            } => {
                let columns = (for_columns && !no_scan).then_some(columns);
                self.resolve_command_analyze_table(table, partition, columns, state)
                    .await
            }
            CommandNode::AnalyzeTables { from, no_scan: _ } => {
                self.resolve_command_analyze_tables(from).await
            }
            CommandNode::DescribeQuery { query } => {
                self.resolve_command_describe_query(*query, state).await
            }
            CommandNode::ShowCreateTable { table } => {
                self.resolve_command_show_create_table(table).await
            }
            CommandNode::DescribeFunction { function, extended } => {
                self.resolve_catalog_command(CatalogCommand::DescribeFunction {
                    function: function.into(),
                    extended,
                    system_functions: list_built_in_function_statuses(),
                })
            }
            CommandNode::DescribeCatalog { .. } => {
                Err(PlanError::todo("CommandNode::DescribeCatalog"))
            }
            CommandNode::DescribeDatabase { database, extended } => {
                self.resolve_catalog_command(CatalogCommand::DescribeDatabase {
                    database: database.into(),
                    extended,
                })
            }
            CommandNode::DescribeTable {
                table,
                extended,
                partition,
                column,
            } => {
                if !partition.is_empty() {
                    return Err(PlanError::todo("DESCRIBE TABLE with partition spec"));
                }
                if let Some(column) = column {
                    return self
                        .resolve_command_describe_column(table, column, extended)
                        .await;
                }
                self.resolve_catalog_command(CatalogCommand::DescribeTable {
                    table: table.into(),
                    extended,
                })
            }
            CommandNode::CommentOnCatalog { .. } => {
                Err(PlanError::todo("CommandNode::CommentOnCatalog"))
            }
            CommandNode::CommentOnDatabase { database, value } => {
                self.resolve_catalog_command(CatalogCommand::AlterDatabase {
                    database: database.into(),
                    options: AlterDatabaseOptions::SetComment { comment: value },
                })
            }
            CommandNode::CommentOnTable { table, value } => {
                self.resolve_comment_on_table(table, value).await
            }
            CommandNode::CommentOnColumn { column, value } => {
                self.resolve_comment_on_column(column, value).await
            }
        }
    }

    pub(super) fn resolve_catalog_command(
        &self,
        command: CatalogCommand,
    ) -> PlanResult<LogicalPlan> {
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(CatalogCommandNode::try_new(self.ctx, command)?),
        }))
    }
}
