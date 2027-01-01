use std::collections::HashSet;
use std::iter::once;

use either::Either;
use lakeserve_common::error_condition::{condition_message, quoted_name};
use lakeserve_common::spec;
use lakeserve_common::spec::QueryPlan;
use lakeserve_common::stack::deeper;
use lakeserve_common::utils::datetime::{
    MAX_TIME_ZONE_OFFSET_MICROS, MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_SECOND,
    get_system_timezone,
};
use lakeserve_sql_parser::ast::expression::{
    AtomExpr, BooleanLiteral, Expr, IntervalExpr, OrderDirection,
};
use lakeserve_sql_parser::ast::identifier::{Ident, ObjectName};
use lakeserve_sql_parser::ast::keywords::{By, Cascade, Exists, If, Into, Name, Not, Overwrite};
use lakeserve_sql_parser::ast::literal::{IntegerLiteral, NumberLiteral, StringLiteral};
use lakeserve_sql_parser::ast::operator::{Minus, Plus};
use lakeserve_sql_parser::ast::query::{
    AliasClause, IdentList, NamedExpr, Query, QueryBody, QueryTerm, TableOptionsClause, WhereClause,
};
use lakeserve_sql_parser::ast::source::{SourceQuery, Sourced};
use lakeserve_sql_parser::ast::statement::{
    AlterColumnOperation, AlterDatabaseOperation, AlterTableOperation, AlterViewOperation,
    AnalyzeTableModifier, AsQueryClause, Assignment, AssignmentList, ColumnAlteration,
    ColumnAlterationList, ColumnAlterationOption, ColumnDefinition, ColumnDefinitionList,
    ColumnDefinitionOption, ColumnDropList, ColumnPosition, ColumnTypeDefinition, CommentValue,
    ConfigKey, CreateDatabaseClause, CreateTableClause, CreateViewClause, CreateViewDefinition,
    DeleteTableAlias, DescribeFunctionName, DescribeItem, ExplainFormat, FileFormat, FunctionBody,
    FunctionClause, FunctionDefinition, FunctionParameter, FunctionReturns, InsertBranch,
    InsertDirectoryDestination, MergeMatchClause, MergeMatchedAction,
    MergeNotMatchedBySourceAction, MergeNotMatchedByTargetAction, MergeSource, PartitionByItem,
    PartitionByList, PartitionClause, PartitionValue, PartitionValueList, PropertyKey,
    PropertyKeyList, PropertyKeyValue, PropertyList, PropertyValue, RowFormat,
    RowFormatDelimitedClause, SetClause, SetPropertyKeyValue, SetVariablesClause,
    ShowFunctionScope, ShowFunctionsClause, ShowFunctionsPattern, SortColumn, SortColumnClause,
    SortColumnList, Statement, TableColumnIdentityOption, TableColumnIdentityOptions,
    TimeZoneValue, UpdateTableAlias, ViewColumn, ViewColumnList, ViewSchemaMode, ViewUsingClause,
};
use lakeserve_sql_parser::common::Sequence;
use lakeserve_sql_parser::tree::TreeText;

use crate::data_type::from_ast_data_type;
use crate::error::{SqlError, SqlResult};

/// The table property of the default collation of its string columns.
const COLLATION_PROPERTY: &str = "collation";
use crate::expression::{
    expr_with_default_column_values, from_ast_expression, from_ast_function_arguments,
    from_ast_identifier_list, from_ast_object_name,
};
use crate::literal::interval::{IntervalValue, from_ast_signed_interval, multi_unit_interval_days};
use crate::literal::utils::Signed;
use crate::query::{
    from_ast_alias, from_ast_named_expression, from_ast_query, from_ast_with_clause,
};
use crate::value::from_ast_string;

fn from_ast_show_function_scope(scope: Option<ShowFunctionScope>) -> (bool, bool) {
    match scope {
        None | Some(ShowFunctionScope::All(_)) => (true, true),
        Some(ShowFunctionScope::User(_)) => (true, false),
        Some(ShowFunctionScope::System(_)) => (false, true),
    }
}

fn from_ast_show_functions_clause(
    clause: Option<ShowFunctionsClause>,
) -> SqlResult<(Option<spec::ObjectName>, Option<String>)> {
    let Some(clause) = clause else {
        return Ok((None, None));
    };
    match clause {
        ShowFunctionsClause::NamespacePattern(_, database, _, pattern) => Ok((
            Some(from_ast_object_name(database)?),
            Some(from_ast_string(pattern)?),
        )),
        ShowFunctionsClause::Namespace(_, database) => {
            Ok((Some(from_ast_object_name(database)?), None))
        }
        ShowFunctionsClause::Pattern(_, ShowFunctionsPattern::String(pattern)) => {
            Ok((None, Some(from_ast_string(pattern)?)))
        }
        ShowFunctionsClause::Pattern(_, ShowFunctionsPattern::Name(pattern)) => {
            let mut parts: Vec<String> = from_ast_object_name(pattern)?.into();
            let Some(pattern) = parts.pop() else {
                return Err(SqlError::invalid("SHOW FUNCTIONS with empty pattern"));
            };
            Ok((None, Some(pattern)))
        }
    }
}

fn from_ast_describe_function_name(name: DescribeFunctionName) -> SqlResult<spec::ObjectName> {
    let name = match name {
        DescribeFunctionName::Name(name) => return from_ast_object_name(name),
        DescribeFunctionName::String(name) => from_ast_string(name)?,
        DescribeFunctionName::TripleGreaterThan(name) => name.text().trim().to_string(),
        DescribeFunctionName::DoubleVerticalBar(name) => name.text().trim().to_string(),
        DescribeFunctionName::DoubleGreaterThan(name) => name.text().trim().to_string(),
        DescribeFunctionName::DoubleLessThan(name) => name.text().trim().to_string(),
        DescribeFunctionName::GreaterThanEquals(name) => name.text().trim().to_string(),
        DescribeFunctionName::LessThanEquals(name) => name.text().trim().to_string(),
        DescribeFunctionName::LessThanGreaterThan(name) => name.text().trim().to_string(),
        DescribeFunctionName::Spaceship(name) => name.text().trim().to_string(),
        DescribeFunctionName::NotEquals(name) => name.text().trim().to_string(),
        DescribeFunctionName::DoubleEquals(name) => name.text().trim().to_string(),
        DescribeFunctionName::ExclamationMark(name) => name.text().trim().to_string(),
        DescribeFunctionName::GreaterThan(name) => name.text().trim().to_string(),
        DescribeFunctionName::LessThan(name) => name.text().trim().to_string(),
        DescribeFunctionName::Plus(name) => name.text().trim().to_string(),
        DescribeFunctionName::Minus(name) => name.text().trim().to_string(),
        DescribeFunctionName::Asterisk(name) => name.text().trim().to_string(),
        DescribeFunctionName::Slash(name) => name.text().trim().to_string(),
        DescribeFunctionName::Percent(name) => name.text().trim().to_string(),
        DescribeFunctionName::Ampersand(name) => name.text().trim().to_string(),
        DescribeFunctionName::VerticalBar(name) => name.text().trim().to_string(),
        DescribeFunctionName::Caret(name) => name.text().trim().to_string(),
        DescribeFunctionName::Tilde(name) => name.text().trim().to_string(),
        DescribeFunctionName::Equals(name) => name.text().trim().to_string(),
    };
    Ok(spec::ObjectName::bare(name))
}

/// Where an insert puts its rows.
struct InsertTarget {
    into_or_overwrite: Either<Into, Overwrite>,
    name: ObjectName,
    options: Option<Box<TableOptionsClause>>,
    partition: Option<PartitionClause>,
    if_not_exists: Option<(If, Not, Exists)>,
    columns: Option<Either<(By, Name), IdentList>>,
}

fn from_ast_insert(target: InsertTarget, query: spec::QueryPlan) -> SqlResult<spec::CommandNode> {
    let InsertTarget {
        into_or_overwrite,
        name,
        options,
        partition,
        if_not_exists,
        columns,
    } = target;
    let overwrite = matches!(into_or_overwrite, Either::Right(Overwrite { .. }));
    if !overwrite && if_not_exists.is_some() {
        return Err(SqlError::invalid(
            "[INVALID_STATEMENT_OR_CLAUSE] The statement or clause: INSERT INTO ... IF NOT EXISTS is not valid.",
        ));
    }
    let partition = if let Some(partition) = partition {
        from_ast_partition(partition)?
    } else {
        vec![]
    };
    if if_not_exists.is_some() {
        let dynamic = partition
            .iter()
            .filter(|(_, value)| value.is_none())
            .map(|(name, _)| name.as_ref())
            .collect::<Vec<&str>>();
        if !dynamic.is_empty() {
            return Err(SqlError::invalid(format!(
                "[_LEGACY_ERROR_TEMP_0035] Operation not allowed: IF NOT EXISTS with dynamic partitions: {}.",
                dynamic.join(", ")
            )));
        }
    }
    let mode = match columns {
        Some(Either::Left((_, _))) => spec::InsertMode::InsertByName { overwrite },
        Some(Either::Right(columns)) => spec::InsertMode::InsertByColumns {
            columns: from_ast_identifier_list(columns)?,
            overwrite,
        },
        None => spec::InsertMode::InsertByPosition { overwrite },
    };
    Ok(spec::CommandNode::InsertInto {
        input: Box::new(query),
        table: from_ast_object_name(name)?,
        mode,
        partition,
        if_not_exists: if_not_exists.is_some(),
        options: from_ast_table_options(options)?,
    })
}

/// One of the inserts after `query`, which must be only a FROM.
fn from_ast_insert_branch(query: &Query, insert: InsertBranch) -> SqlResult<spec::CommandNode> {
    let InsertBranch {
        insert: _,
        into_or_overwrite,
        table: _,
        name,
        options,
        partition,
        if_not_exists,
        columns,
        body,
        modifiers,
    } = insert;
    let target = InsertTarget {
        into_or_overwrite,
        name,
        options,
        partition,
        if_not_exists,
        columns,
    };
    let mut query = query.clone();
    match query.body.as_mut() {
        QueryBody::Term(term) if query.modifiers.is_empty() => match term.as_mut() {
            QueryTerm::FromFirst(from) if from.body.is_none() => from.body = Some(body),
            _ => return Err(SqlError::invalid("INSERT after a query with a SELECT")),
        },
        _ => return Err(SqlError::invalid("INSERT after a query with a SELECT")),
    }
    query.modifiers = modifiers;
    from_ast_insert(target, from_ast_query(query)?)
}

/// Converts a parsed SQL AST statement into a spec plan (either a query or a command).
pub fn from_ast_statement(statement: Statement) -> SqlResult<spec::Plan> {
    deeper(|| from_ast_nested_statement(statement))
}

fn from_ast_nested_statement(statement: Statement) -> SqlResult<spec::Plan> {
    match statement {
        Statement::Query(query, inserts) if inserts.is_empty() => {
            let plan = from_ast_query(query)?;
            Ok(spec::Plan::Query(plan))
        }
        Statement::Query(query, inserts) => {
            let inserts = inserts
                .into_iter()
                .map(|insert| from_ast_insert_branch(&query, insert))
                .collect::<SqlResult<Vec<_>>>()?;
            let node = spec::CommandNode::MultiInsert { inserts };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CallProcedure {
            call: _,
            name,
            arguments,
        } => {
            if arguments.duplicate_treatment.is_some() || arguments.null_treatment.is_some() {
                return Err(SqlError::invalid(
                    "CALL arguments do not support DISTINCT/ALL or null-treatment modifiers",
                ));
            }
            let arguments = arguments
                .arguments
                .map(|arguments| arguments.into_items())
                .into_iter()
                .flatten();
            let (arguments, named_arguments) = from_ast_function_arguments(arguments)?;
            Ok(spec::Plan::Command(spec::CommandPlan::new(
                spec::CommandNode::CallProcedure {
                    procedure: from_ast_object_name(name)?,
                    arguments,
                    named_arguments,
                },
            )))
        }
        Statement::SetCatalog {
            set: _,
            catalog: _,
            name,
        } => {
            let name = match name {
                Either::Left(x) => x.value,
                Either::Right(x) => from_ast_string(x)?,
            };
            let node = spec::CommandNode::SetCurrentCatalog {
                catalog: name.into(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::UseCatalog {
            r#use: _,
            catalog: _,
            name,
        } => {
            let node = spec::CommandNode::SetCurrentCatalog {
                catalog: name.value.into(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::UseDatabase {
            r#use: _,
            database: _,
            name,
        } => {
            let node = spec::CommandNode::SetCurrentDatabase {
                database: from_ast_object_name(name)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CreateDatabase {
            create: _,
            database: _,
            name,
            if_not_exists,
            clauses,
        } => {
            let CreateDatabaseClauses {
                comment,
                location,
                properties,
            } = clauses.try_into()?;
            let node = spec::CommandNode::CreateDatabase {
                database: from_ast_object_name(name)?,
                definition: spec::DatabaseDefinition {
                    if_not_exists: if_not_exists.is_some(),
                    comment: comment.map(from_ast_string).transpose()?,
                    location: location.map(from_ast_string).transpose()?,
                    properties: properties
                        .map(from_ast_property_list)
                        .transpose()?
                        .unwrap_or_default(),
                },
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::AlterDatabase {
            alter: _,
            database: _,
            name,
            operation,
        } => {
            let operation = match operation {
                AlterDatabaseOperation::SetProperties(_, _, properties) => {
                    spec::AlterDatabaseOperation::SetProperties {
                        properties: from_ast_property_list(properties)?,
                    }
                }
                AlterDatabaseOperation::UnsetProperties(_, _, _, keys) => {
                    spec::AlterDatabaseOperation::UnsetProperties {
                        keys: from_ast_property_key_list(keys)?,
                    }
                }
                AlterDatabaseOperation::SetLocation(_, _, location) => {
                    spec::AlterDatabaseOperation::SetLocation {
                        location: from_ast_string(location)?,
                    }
                }
            };
            let node = spec::CommandNode::AlterDatabase {
                database: from_ast_object_name(name)?,
                operation,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::DropDatabase {
            drop: _,
            database: _,
            if_exists,
            name,
            specifier,
        } => {
            // `RESTRICT` is the default: a database that is not empty is not dropped.
            let cascade = matches!(specifier, Some(Either::Right(Cascade { .. })));
            let node = spec::CommandNode::DropDatabase {
                database: from_ast_object_name(name)?,
                if_exists: if_exists.is_some(),
                cascade,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowDatabases {
            show: _,
            databases: _,
            from,
            like,
        } => {
            let qualifier = from
                .map(|(_, name)| from_ast_object_name(name))
                .transpose()?;
            let pattern = like
                .map(|(_, pattern)| from_ast_string(pattern))
                .transpose()?;
            let node = spec::CommandNode::ShowDatabases { qualifier, pattern };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowCurrentNamespace { .. } => {
            let node = spec::CommandNode::ShowCurrentNamespace;
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowCatalogs {
            show: _,
            catalogs: _,
            like,
        } => {
            let pattern = like
                .map(|(_, pattern)| from_ast_string(pattern))
                .transpose()?;
            let node = spec::CommandNode::ShowCatalogs { pattern };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CreateTable {
            create: _,
            or_replace,
            temporary,
            external,
            table: _,
            if_not_exists,
            name,
            columns,
            like,
            using,
            clauses,
            r#as,
        } => {
            // There are no temporary tables. Spark reads `CREATE TEMPORARY TABLE ... USING` as
            // `CREATE TEMPORARY VIEW ... USING` and rejects the other forms.
            if temporary.is_some() {
                return Err(if if_not_exists.is_some() {
                    SqlError::invalid(
                        "[INVALID_STATEMENT_OR_CLAUSE] The statement or clause: CREATE TEMPORARY TABLE ... IF NOT EXISTS is not valid.",
                    )
                } else if r#as.is_some() {
                    SqlError::invalid(
                        "[_LEGACY_ERROR_TEMP_0035] Operation not allowed: CREATE TEMPORARY TABLE ... AS ..., use CREATE TEMPORARY VIEW instead.",
                    )
                } else if let Some((_, format)) = using
                    && like.is_none()
                    && external.is_none()
                {
                    let replace = or_replace.is_some();
                    return from_ast_temporary_table(name, replace, columns, format, clauses);
                } else {
                    SqlError::invalid(
                        "CREATE TEMPORARY TABLE without a provider is not allowed, use CREATE TEMPORARY VIEW instead",
                    )
                });
            }
            let definition = TableDefinition {
                external: external.is_some(),
                replace: false,
                or_replace: or_replace.is_some(),
                if_not_exists: if_not_exists.is_some(),
                using: using.map(|(_, x)| x),
                columns,
                clauses: clauses.try_into()?,
                query: r#as,
            };
            let table = from_ast_object_name(name)?;
            let source = like.map(|(_, source)| from_ast_object_name(source));
            let (definition, query) = from_ast_table_definition(definition)?;
            let node = if let Some(source) = source.transpose()? {
                let layout_is_given = !definition.columns.is_empty()
                    || !definition.partition_by.is_empty()
                    || !definition.cluster_by.is_empty()
                    || definition.bucket_by.is_some();
                if layout_is_given || definition.mode.is_replace() || query.is_some() {
                    return Err(SqlError::invalid(
                        "CREATE TABLE ... LIKE takes IF NOT EXISTS, USING, LOCATION and TBLPROPERTIES only",
                    ));
                }
                spec::CommandNode::CreateTableLike {
                    table,
                    source,
                    definition,
                }
            } else if let Some(query) = query {
                spec::CommandNode::CreateTableAsSelect {
                    table,
                    definition,
                    query,
                }
            } else {
                spec::CommandNode::CreateTable { table, definition }
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ReplaceTable {
            replace: _,
            external,
            table: _,
            name,
            columns,
            using,
            clauses,
            r#as,
        } => {
            let definition = TableDefinition {
                external: external.is_some(),
                replace: true,
                or_replace: false,
                if_not_exists: false,
                using: using.map(|(_, x)| x),
                columns,
                clauses: clauses.try_into()?,
                query: r#as,
            };
            let table = from_ast_object_name(name)?;
            let (definition, query) = from_ast_table_definition(definition)?;
            let node = if let Some(query) = query {
                spec::CommandNode::CreateTableAsSelect {
                    table,
                    definition,
                    query,
                }
            } else {
                spec::CommandNode::CreateTable { table, definition }
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::RefreshTable {
            refresh: _,
            table: _,
            name,
        } => {
            let node = spec::CommandNode::RefreshTable {
                table: from_ast_object_name(name)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::RefreshByPath { refresh: _, path } => {
            let node = spec::CommandNode::RefreshByPath {
                path: from_ast_string(path)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::AlterTable {
            alter: _,
            table: _,
            name,
            operation: AlterTableOperation::RecoverPartitions { .. },
        } => {
            let node = spec::CommandNode::RecoverPartitions {
                table: from_ast_object_name(name)?,
                statement: "ALTER TABLE RECOVER PARTITIONS".to_string(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::AlterTable {
            name,
            operation: AlterTableOperation::AddPartitions { partitions, .. },
            ..
        } => {
            let partitions = (partitions.into_iter())
                .map(|added| {
                    let location = added.location.map(|(_, x)| from_ast_string(x));
                    Ok((from_ast_partition(added.partition)?, location.transpose()?))
                })
                .collect::<SqlResult<_>>()?;
            alter_partitions(name, spec::PartitionOperation::Add { partitions })
        }
        Statement::AlterTable {
            name,
            operation:
                AlterTableOperation::DropPartitions {
                    partitions,
                    if_exists,
                    ..
                },
            ..
        } => {
            let partitions = (partitions.into_items())
                .map(from_ast_partition)
                .collect::<SqlResult<_>>()?;
            let if_exists = if_exists.is_some();
            alter_partitions(
                name,
                spec::PartitionOperation::Drop {
                    partitions,
                    if_exists,
                },
            )
        }
        Statement::AlterTable {
            name,
            operation: AlterTableOperation::RenamePartition { old, new, .. },
            ..
        } => alter_partitions(
            name,
            spec::PartitionOperation::Rename {
                from: from_ast_partition(old)?,
                to: from_ast_partition(new)?,
            },
        ),
        // Partitions are found in the directories of a table: there are none to add or drop.
        Statement::RepairTable { name, .. } => {
            let node = spec::CommandNode::RecoverPartitions {
                table: from_ast_object_name(name)?,
                statement: "MSCK REPAIR TABLE".to_string(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowPartitions {
            name, partition, ..
        } => {
            let partition = partition.map(from_ast_partition).transpose()?;
            let node = spec::CommandNode::ShowPartitions {
                table: from_ast_object_name(name)?,
                partition: partition.unwrap_or_default(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::AlterTable {
            alter: _,
            table: _,
            name,
            operation,
        } => {
            let node = spec::CommandNode::AlterTable {
                table: from_ast_object_name(name)?,
                if_exists: false,
                operation: from_ast_alter_table_operation(operation)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::DropTable {
            drop: _,
            table: _,
            if_exists,
            name,
            purge,
        } => {
            let node = spec::CommandNode::DropTable {
                table: from_ast_object_name(name)?,
                if_exists: if_exists.is_some(),
                purge: purge.is_some(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CreateIndex {
            create: _,
            index: _,
            if_not_exists,
            name,
            on: _,
            table: _,
            table_name,
            using,
            left: _,
            columns,
            right: _,
            options,
        } => {
            let hint = || {
                let sql_name = |name: &ObjectName| {
                    name.0
                        .items()
                        .map(|id| id.raw.as_str())
                        .collect::<Vec<_>>()
                        .join(".")
                };
                format!(
                    "Only text is supported. Try CREATE INDEX {}{} ON {} USING text ({})",
                    if if_not_exists.is_some() {
                        "IF NOT EXISTS "
                    } else {
                        ""
                    },
                    name.raw,
                    sql_name(&table_name),
                    sql_name(&columns.head.name),
                )
            };
            let Some(method) = using.and_then(|(_, method)| method) else {
                return Err(SqlError::invalid(format!(
                    "[PARSE_SYNTAX_ERROR] CREATE INDEX requires an index type. {}",
                    hint()
                )));
            };
            if !method.value.eq_ignore_ascii_case("text") {
                return Err(SqlError::unsupported(format!(
                    "Unknown index type '{}'. {}",
                    method.value,
                    hint()
                )));
            }
            if options.is_some() {
                return Err(SqlError::unsupported("CREATE INDEX options"));
            }
            let node = spec::CommandNode::CreateIndex {
                table: from_ast_object_name(table_name)?,
                index: name.value.into(),
                columns: columns
                    .into_items()
                    .map(|column| {
                        if column.options.is_some() {
                            return Err(SqlError::unsupported("Index column options"));
                        }
                        from_ast_object_name(column.name)
                    })
                    .collect::<SqlResult<_>>()?,
                if_not_exists: if_not_exists.is_some(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::MaterializeIndex {
            table_name,
            name,
            r#where,
            limit,
            ..
        } => {
            let node = spec::CommandNode::MaterializeIndex {
                table: from_ast_object_name(table_name)?,
                index: name.value.into(),
                predicate: r#where.map(|clause| clause.condition.text()),
                max_files: limit.map(|(_, count)| count.value),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::DropIndex {
            drop: _,
            index: _,
            if_exists,
            name,
            on: _,
            table: _,
            table_name,
        } => {
            let node = spec::CommandNode::DropIndex {
                table: from_ast_object_name(table_name)?,
                index: name.value.into(),
                if_exists: if_exists.is_some(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::TruncateTable {
            truncate: _,
            table: _,
            name,
            partition,
        } => {
            let partition = partition.map(from_ast_partition).transpose()?;
            let node = spec::CommandNode::TruncateTable {
                table: from_ast_object_name(name)?,
                partition: partition.unwrap_or_default(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowIndexes {
            table_name,
            extended,
            ..
        } => {
            let node = spec::CommandNode::ShowIndexes {
                table: from_ast_object_name(table_name)?,
                extended: extended.is_some(),
                verify: extended.is_some_and(|(_, verify)| verify.is_some()),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowTableProperties { name, property, .. } => {
            let property = property
                .map(|(_, key, _)| {
                    from_ast_property(PropertyKeyValue { key, value: None }).map(|(key, _)| key)
                })
                .transpose()?;
            let node = spec::CommandNode::ShowTableProperties {
                table: from_ast_object_name(name)?,
                property,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowTables {
            show: _,
            tables: _,
            from,
            like,
        } => {
            let database = from
                .map(|(_, name)| from_ast_object_name(name))
                .transpose()?;
            let pattern = like
                .map(|(_, pattern)| from_ast_string(pattern))
                .transpose()?;
            let node = spec::CommandNode::ShowTables { database, pattern };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowTableExtended {
            show: _,
            table: _,
            extended: _,
            from,
            like,
        } => {
            let database = from
                .map(|(_, name)| from_ast_object_name(name))
                .transpose()?;
            let pattern = from_ast_string(like.1)?;
            let node = spec::CommandNode::ShowTableExtended { database, pattern };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowCreateTable {
            show: _,
            create: _,
            table: _,
            name,
            as_serde,
        } => {
            if as_serde.is_some() {
                return Err(SqlError::unsupported("SHOW CREATE TABLE ... AS SERDE"));
            }
            let node = spec::CommandNode::ShowCreateTable {
                table: from_ast_object_name(name)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowColumns {
            show: _,
            columns: _,
            table: (_, table),
            database,
        } => {
            let table = from_ast_object_name(table)?;
            let table = if let Some((_, database)) = database {
                let mut table: Vec<String> = table.into();
                let table = match (table.pop(), table.is_empty()) {
                    (None, _) => {
                        return Err(SqlError::invalid("SHOW COLUMNS with no table name"));
                    }
                    (Some(_), false) => {
                        return Err(SqlError::todo(
                            "SHOW COLUMNS for qualified table name with conflicting database name",
                        ));
                    }
                    (Some(name), true) => name,
                };
                let mut database: Vec<String> = from_ast_object_name(database)?.into();
                database.push(table);
                database.into()
            } else {
                table
            };
            let node = spec::CommandNode::ShowColumns { table };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CreateView {
            create: _,
            or_replace,
            definition,
        } => {
            let view_columns = |columns: Option<ViewColumnList>| {
                columns.map(
                    |ViewColumnList {
                         left: _,
                         columns,
                         right: _,
                     }| columns.into_items().collect::<Vec<_>>(),
                )
            };
            let node = match definition {
                CreateViewDefinition::Query {
                    temporary,
                    view: _,
                    if_not_exists,
                    name,
                    columns,
                    clauses,
                    r#as: _,
                    query,
                } => {
                    let name = from_ast_object_name(name)?;
                    let CreateViewClauses {
                        comment,
                        properties,
                        schema_mode,
                    } = clauses.try_into()?;
                    if temporary.is_some() && schema_mode.is_some() {
                        return Err(SqlError::unsupported(condition_message(
                            "UNSUPPORTED_FEATURE.TEMPORARY_VIEW_WITH_SCHEMA_BINDING_MODE",
                            &[],
                        )));
                    }
                    let comment = comment.map(from_ast_string).transpose()?;
                    let properties = properties
                        .map(from_ast_property_list)
                        .transpose()?
                        .unwrap_or_default();
                    if if_not_exists.is_some() && or_replace.is_some() {
                        return Err(SqlError::invalid(
                            "CREATE VIEW with both IF NOT EXISTS and REPLACE is not allowed",
                        ));
                    }
                    if temporary.is_some() && !properties.is_empty() {
                        return Err(SqlError::invalid(
                            "TBLPROPERTIES can't coexist with CREATE TEMPORARY VIEW",
                        ));
                    }
                    if temporary.is_some() && if_not_exists.is_some() {
                        return Err(SqlError::invalid(
                            "It is not allowed to define a TEMPORARY view with IF NOT EXISTS",
                        ));
                    }
                    let columns = view_columns(columns)
                        .map(from_ast_view_columns)
                        .transpose()?;
                    let SourceQuery {
                        item: query,
                        source,
                    } = query;
                    let query = from_ast_query(query)?;
                    if let Some(temporary) = temporary {
                        spec::CommandNode::CreateTemporaryView {
                            view: temporary_view_name(name)?,
                            is_global: temporary.global.is_some(),
                            definition: spec::TemporaryViewDefinition {
                                input: Box::new(query),
                                columns,
                                if_not_exists: if_not_exists.is_some(),
                                replace: or_replace.is_some(),
                                comment,
                                properties,
                            },
                        }
                    } else {
                        spec::CommandNode::CreateView {
                            view: name,
                            definition: spec::ViewDefinition {
                                definition: source,
                                input: Box::new(query),
                                columns,
                                if_not_exists: if_not_exists.is_some(),
                                replace: or_replace.is_some(),
                                comment,
                                properties,
                                schema_mode: schema_mode.map(from_ast_view_schema_mode),
                            },
                        }
                    }
                }
                CreateViewDefinition::Using {
                    temporary,
                    view: _,
                    name,
                    columns,
                    using:
                        ViewUsingClause {
                            using: _,
                            format,
                            options,
                        },
                } => {
                    let name = from_ast_object_name(name)?;
                    let (schema, columns) = view_columns(columns)
                        .map(from_ast_view_using_columns)
                        .transpose()?
                        .map(|(schema, columns)| (Some(schema), Some(columns)))
                        .unwrap_or((None, None));
                    let options = options
                        .map(|(_, x)| from_ast_property_list(x))
                        .transpose()?
                        .unwrap_or_default();
                    let input = from_ast_data_source(format.value, schema, options)?;
                    spec::CommandNode::CreateTemporaryView {
                        view: temporary_view_name(name)?,
                        is_global: temporary.global.is_some(),
                        definition: spec::TemporaryViewDefinition {
                            input: Box::new(input),
                            columns,
                            if_not_exists: false,
                            replace: or_replace.is_some(),
                            comment: None,
                            properties: vec![],
                        },
                    }
                }
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::AlterView {
            alter: _,
            view: _,
            name,
            operation,
        } => {
            let node = spec::CommandNode::AlterView {
                view: from_ast_object_name(name)?,
                if_exists: false,
                operation: from_ast_alter_view_operation(operation)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::DropView {
            drop: _,
            view: _,
            if_exists,
            name,
        } => {
            let node = spec::CommandNode::DropView {
                view: from_ast_object_name(name)?,
                if_exists: if_exists.is_some(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowViews {
            show: _,
            views: _,
            from,
            like,
        } => {
            let database = from
                .map(|(_, name)| from_ast_object_name(name))
                .transpose()?;
            let pattern = like
                .map(|(_, pattern)| from_ast_string(pattern))
                .transpose()?;
            let node = spec::CommandNode::ShowViews { database, pattern };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::RefreshFunction {
            refresh: _,
            function: _,
            name,
        } => {
            let node = spec::CommandNode::RefreshFunction {
                function: from_ast_object_name(name)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CreateFunction {
            create: _,
            or_replace,
            temporary,
            function: _,
            if_not_exists,
            name,
            definition,
        } => {
            let replace = or_replace.is_some();
            let name = from_ast_object_name(name)?;
            match (&temporary, &if_not_exists) {
                (_, Some(_)) if replace => {
                    return Err(SqlError::invalid(
                        "[INVALID_SQL_SYNTAX.CREATE_ROUTINE_WITH_IF_NOT_EXISTS_AND_REPLACE] Invalid SQL syntax: Cannot create a routine with both IF NOT EXISTS and REPLACE specified.",
                    ));
                }
                (Some(_), Some(_)) => {
                    return Err(SqlError::invalid(
                        "[INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS] Invalid SQL syntax: CREATE TEMPORARY FUNCTION with IF NOT EXISTS is not allowed.",
                    ));
                }
                _ => {}
            }
            let Sourced {
                item: definition,
                source,
            } = definition;
            if temporary.is_none() {
                let Some(own_name) = name.parts().last() else {
                    return Err(SqlError::invalid("a function without a name"));
                };
                let own_name = own_name.as_ref().to_string();
                let node = spec::CommandNode::CreateFunction {
                    definition: format!("CREATE FUNCTION {}{source}", quoted_name(&[&own_name])),
                    function: from_ast_function(own_name, definition)?,
                    name,
                    replace,
                    if_not_exists: if_not_exists.is_some(),
                };
                return Ok(spec::Plan::Command(spec::CommandPlan::new(node)));
            }
            let [name] = name.parts() else {
                let database = &name.parts()[..name.parts().len().saturating_sub(1)];
                let database = database.iter().map(|part| format!("`{}`", part.as_ref()));
                return Err(SqlError::invalid(format!(
                    "[INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE] Invalid SQL syntax: CREATE TEMPORARY FUNCTION with specifying a database({}) is not allowed.",
                    database.collect::<Vec<_>>().join(".")
                )));
            };
            let node = spec::CommandNode::CreateTemporaryFunction {
                function: from_ast_function(name.as_ref().to_string(), definition)?,
                replace,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::DropFunction {
            drop: _,
            temporary,
            function: _,
            if_exists,
            name,
        } => {
            let node = spec::CommandNode::DropFunction {
                function: from_ast_object_name(name)?,
                if_exists: if_exists.is_some(),
                is_temporary: temporary.is_some(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ShowFunctions {
            show: _,
            scope,
            functions: _,
            clause,
        } => {
            let (database, pattern) = from_ast_show_functions_clause(clause)?;
            let (show_user_functions, show_system_functions) = from_ast_show_function_scope(scope);
            let node = spec::CommandNode::ShowFunctions {
                database,
                pattern,
                show_user_functions,
                show_system_functions,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::Explain {
            explain: _,
            format,
            statement,
        } => {
            let mode = from_ast_explain_format(format)?;
            let statement = from_ast_statement(*statement)?;
            let node = spec::CommandNode::Explain {
                mode,
                input: Box::new(statement),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::InsertOverwriteDirectory {
            with,
            insert: _,
            overwrite: _,
            local,
            directory: _,
            destination,
            query,
        } => {
            let (location, file_format, row_format, options) = match destination {
                InsertDirectoryDestination::Spark {
                    path,
                    using: (_, format),
                    options,
                } => {
                    let options = options
                        .map(|o| {
                            let (_, x) = *o;
                            from_ast_property_list(x)
                        })
                        .transpose()?
                        .unwrap_or_default();
                    (
                        path.map(from_ast_string).transpose()?,
                        Some(spec::TableFileFormat::General {
                            format: format.value,
                        }),
                        None,
                        options,
                    )
                }
                InsertDirectoryDestination::Hive {
                    path,
                    row_format,
                    stored_as,
                } => {
                    let path = from_ast_string(path)?;
                    let file_format = stored_as
                        .map(|s| {
                            let (_, _, x) = *s;
                            from_ast_file_format(x)
                        })
                        .transpose()?;
                    let row_format = row_format
                        .map(|r| {
                            let (_, _, x) = *r;
                            from_ast_row_format(x)
                        })
                        .transpose()?;
                    (Some(path), file_format, row_format, vec![])
                }
            };
            let node = spec::CommandNode::InsertOverwriteDirectory {
                input: Box::new(from_ast_with_clause(from_ast_query(query)?, with)?),
                local: local.is_some(),
                location,
                file_format,
                row_format,
                options,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::InsertIntoAndReplace {
            with,
            insert: _,
            into: _,
            table: _,
            name,
            options,
            by_name,
            replace: _,
            r#where,
            query,
        } => {
            let query = from_ast_with_clause(from_ast_query(query)?, with)?;
            let WhereClause {
                r#where: _,
                condition,
            } = r#where;
            let source = condition.text();
            let node = spec::CommandNode::InsertInto {
                input: Box::new(query),
                table: from_ast_object_name(name)?,
                mode: spec::InsertMode::Replace {
                    condition: Box::new(spec::ExprWithSource {
                        expr: from_ast_expression(condition)?,
                        source: Some(source),
                    }),
                    by_name: by_name.is_some(),
                },
                partition: vec![],
                if_not_exists: false,
                options: from_ast_table_options(options)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::InsertInto {
            with,
            insert: _,
            into_or_overwrite,
            table: _,
            name,
            options,
            partition,
            if_not_exists,
            columns,
            query,
        } => {
            let target = InsertTarget {
                into_or_overwrite,
                name,
                options,
                partition,
                if_not_exists,
                columns,
            };
            let query = from_ast_with_clause(from_ast_query(query)?, with)?;
            let node = from_ast_insert(target, query)?;
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::MergeInto {
            merge: _,
            with_schema_evolution,
            into: _,
            target,
            alias: target_alias,
            using,
            on,
            r#match,
        } => {
            let (_, source) = *using;
            let (_, on_expr) = *on;
            if r#match.is_empty() {
                return Err(SqlError::invalid(
                    "expected at least one WHEN ... MATCHED ... clause for MERGE",
                ));
            }

            let target_alias = from_ast_merge_alias(target_alias, "target")?;
            let source = match source {
                MergeSource::Table { name, alias } => spec::MergeSource::Table {
                    name: from_ast_object_name(name)?,
                    alias: from_ast_merge_alias(alias, "source")?,
                },
                MergeSource::Query {
                    query,
                    alias,
                    left: _,
                    right: _,
                } => spec::MergeSource::Query {
                    input: Box::new(from_ast_query(query)?),
                    alias: from_ast_merge_alias(alias, "source")?,
                },
            };
            let clauses = r#match
                .into_iter()
                .map(|clause| match clause {
                    MergeMatchClause::Matched {
                        condition, action, ..
                    } => {
                        let condition = from_ast_merge_optional_condition(condition)?;
                        let action = match action {
                            MergeMatchedAction::Delete(_) => spec::MergeMatchedAction::Delete,
                            MergeMatchedAction::UpdateAll(_, _, _) => {
                                spec::MergeMatchedAction::UpdateAll
                            }
                            MergeMatchedAction::Update(_, _, assignments) => {
                                let assignments = from_ast_merge_assignment_list(assignments)?;
                                spec::MergeMatchedAction::UpdateSet(assignments)
                            }
                        };
                        Ok(spec::MergeClause::Matched(spec::MergeMatchedClause {
                            condition,
                            action,
                        }))
                    }
                    MergeMatchClause::NotMatchedBySource {
                        condition, action, ..
                    } => {
                        let condition = from_ast_merge_optional_condition(condition)?;
                        let action = match action {
                            MergeNotMatchedBySourceAction::Delete(_) => {
                                spec::MergeNotMatchedBySourceAction::Delete
                            }
                            MergeNotMatchedBySourceAction::Update(_, _, assignments) => {
                                let assignments = from_ast_merge_assignment_list(assignments)?;
                                spec::MergeNotMatchedBySourceAction::UpdateSet(assignments)
                            }
                        };
                        Ok(spec::MergeClause::NotMatchedBySource(
                            spec::MergeNotMatchedBySourceClause { condition, action },
                        ))
                    }
                    MergeMatchClause::NotMatchedByTarget {
                        condition, action, ..
                    } => {
                        let condition = from_ast_merge_optional_condition(condition)?;
                        let action = match action {
                            MergeNotMatchedByTargetAction::InsertAll(_, _) => {
                                spec::MergeNotMatchedByTargetAction::InsertAll
                            }
                            MergeNotMatchedByTargetAction::Insert {
                                columns,
                                expressions,
                                ..
                            } => {
                                let columns = columns
                                    .into_items()
                                    .map(from_ast_object_name)
                                    .collect::<SqlResult<Vec<_>>>()?;
                                let mut values = expressions
                                    .into_items()
                                    .map(from_ast_expression)
                                    .collect::<SqlResult<Vec<_>>>()?;
                                if values.len() == 1 {
                                    let expr = values.pop().ok_or_else(|| {
                                        SqlError::invalid(
                                            "INSERT action must include at least one expression",
                                        )
                                    })?;
                                    if let spec::Expr::UnresolvedFunction(func) = expr {
                                        if func.function_name == spec::ObjectName::bare("struct")
                                            && func.named_arguments.is_empty()
                                        {
                                            values = func.arguments;
                                        } else {
                                            values = vec![spec::Expr::UnresolvedFunction(func)];
                                        }
                                    } else {
                                        values = vec![expr];
                                    }
                                }
                                if columns.len() != values.len() {
                                    return Err(SqlError::invalid(format!(
                                        "INSERT action has {} columns but {} expressions",
                                        columns.len(),
                                        values.len()
                                    )));
                                }
                                let values = values
                                    .into_iter()
                                    .map(expr_with_default_column_values)
                                    .collect();
                                spec::MergeNotMatchedByTargetAction::InsertColumns {
                                    columns,
                                    values,
                                }
                            }
                        };
                        Ok(spec::MergeClause::NotMatchedByTarget(
                            spec::MergeNotMatchedByTargetClause { condition, action },
                        ))
                    }
                })
                .collect::<SqlResult<Vec<_>>>()?;
            check_merge_clause_conditions(&clauses)?;

            let on_condition_source = on_expr.text();
            let on_condition = spec::ExprWithSource {
                expr: from_ast_expression(on_expr)?,
                source: Some(on_condition_source),
            };
            let node = spec::CommandNode::MergeInto(spec::MergeInto {
                target: from_ast_object_name(target)?,
                target_alias,
                source,
                on_condition,
                clauses,
                with_schema_evolution: with_schema_evolution.is_some(),
            });
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::Update {
            update: _,
            name,
            alias,
            set: SetClause {
                set: _,
                assignments,
            },
            r#where,
        } => {
            let table_alias = alias
                .map(|x| {
                    let UpdateTableAlias {
                        r#as: _,
                        table,
                        columns,
                    } = x;
                    if columns.is_some() {
                        return Err(SqlError::invalid(
                            "column list must not appear in table alias for UPDATE",
                        ));
                    }
                    Ok(table.value.into())
                })
                .transpose()?;
            let assignments = match assignments {
                AssignmentList::Delimited {
                    left: _,
                    assignments,
                    right: _,
                } => assignments,
                AssignmentList::NotDelimited { assignments } => assignments,
            };
            let assignments = assignments
                .into_items()
                .map(|x| {
                    let Assignment {
                        target,
                        equals: _,
                        value,
                    } = x;
                    Ok((
                        from_ast_object_name(target)?,
                        expr_with_default_column_values(from_ast_expression(value)?),
                    ))
                })
                .collect::<SqlResult<_>>()?;
            let condition = r#where
                .map(|x| {
                    let WhereClause {
                        r#where: _,
                        condition,
                    } = x;
                    let source = condition.text();
                    Ok::<_, SqlError>(spec::ExprWithSource {
                        expr: expr_with_default_column_values(from_ast_expression(condition)?),
                        source: Some(source),
                    })
                })
                .transpose()?;
            let node = spec::CommandNode::Update {
                table: from_ast_object_name(name)?,
                table_alias,
                assignments,
                condition,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::Delete {
            delete: _,
            from: _,
            name,
            alias,
            r#where,
        } => {
            let table_alias = alias
                .map(|x| {
                    let DeleteTableAlias {
                        r#as: _,
                        table,
                        columns,
                    } = x;
                    if columns.is_some() {
                        return Err(SqlError::invalid(
                            "column list must not appear in table alias for DELETE",
                        ));
                    }
                    Ok(table.value.into())
                })
                .transpose()?;
            let condition = r#where
                .map(|x| {
                    let WhereClause {
                        r#where: _,
                        condition,
                    } = x;
                    let source = condition.text();
                    Ok::<_, SqlError>(spec::ExprWithSource {
                        expr: from_ast_expression(condition)?,
                        source: Some(source),
                    })
                })
                .transpose()?;
            let node = spec::CommandNode::Delete {
                table: from_ast_object_name(name)?,
                table_alias,
                condition,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::LoadData {
            load_data: _,
            local,
            path: (_, path),
            overwrite,
            into_table: _,
            name,
            partition,
        } => {
            let partition = partition
                .map(from_ast_partition)
                .transpose()?
                .unwrap_or_default();
            let node = spec::CommandNode::LoadData {
                local: local.is_some(),
                location: from_ast_string(path)?,
                table: from_ast_object_name(name)?,
                overwrite: overwrite.is_some(),
                partition,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CacheTable {
            cache: _,
            lazy,
            table: _,
            name,
            options,
            r#as,
        } => {
            let storage_level = options
                .map(|x| {
                    let (_, properties) = x;
                    let properties = from_ast_property_list(properties)?;
                    let mut output = None;
                    for (key, value) in properties {
                        if key.eq_ignore_ascii_case("storageLevel") {
                            if output.replace(value).is_some() {
                                return Err(SqlError::invalid("duplicate 'storageLevel' option"));
                            }
                        } else {
                            return Err(SqlError::invalid(format!("unknown option: {key}")));
                        }
                    }
                    Ok(output)
                })
                .transpose()?
                .flatten()
                .map(|x| x.parse())
                .transpose()?;
            let query = r#as
                .map(|x| {
                    let AsQueryClause { r#as: _, query } = x;
                    from_ast_query(query)
                })
                .transpose()?
                .map(Box::new);
            let table = from_ast_object_name(name)?;
            if let (Some(_), [prefix @ .., _]) = (&query, table.parts())
                && !prefix.is_empty()
            {
                let prefix = prefix.iter().map(|x| x.as_ref()).collect::<Vec<&str>>();
                return Err(SqlError::invalid(format!(
                    "[_LEGACY_ERROR_TEMP_0037] It is not allowed to add catalog/namespace prefix {} to the table name in CACHE TABLE AS SELECT.",
                    prefix.join(".")
                )));
            }
            let node = spec::CommandNode::CacheTable {
                table,
                lazy: lazy.is_some(),
                storage_level,
                query,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::UncacheTable {
            uncache: _,
            table: _,
            if_exists,
            name,
        } => {
            let node = spec::CommandNode::UncacheTable {
                table: from_ast_object_name(name)?,
                if_exists: if_exists.is_some(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ClearCache { clear: _, cache: _ } => {
            let node = spec::CommandNode::ClearCache;
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ExecuteImmediate {
            execute: _,
            immediate: _,
            statement,
            into,
            using,
        } => {
            let arguments = using.map(|(_, x)| x.into_items().collect::<Vec<_>>());
            let arguments = match arguments.unwrap_or_default() {
                // The arguments can be in parentheses.
                arguments
                    if matches!(
                        arguments.as_slice(),
                        [NamedExpr {
                            expr: Expr::Atom(AtomExpr::Tuple(..)),
                            alias: None
                        }]
                    ) =>
                {
                    arguments
                        .into_iter()
                        .flat_map(|argument| match argument.expr {
                            Expr::Atom(AtomExpr::Tuple(_, x, _)) => x.into_items().collect(),
                            _ => vec![],
                        })
                        .collect()
                }
                arguments => arguments,
            };
            let node = spec::CommandNode::ExecuteImmediate {
                statement: from_ast_expression(statement)?,
                variables: into
                    .map(|(_, names)| names.into_items().map(from_ast_object_name).collect())
                    .transpose()?,
                arguments: arguments
                    .into_iter()
                    .map(from_ast_named_expression)
                    .collect::<SqlResult<_>>()?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::DeclareVariables {
            declare: _,
            or_replace,
            variable: _,
            names,
            data_type,
            default,
        } => {
            let node = spec::CommandNode::DeclareSessionVariables {
                names: names
                    .into_items()
                    .map(from_ast_object_name)
                    .collect::<SqlResult<_>>()?,
                replace: or_replace.is_some(),
                data_type: data_type.map(from_ast_data_type).transpose()?,
                default: default
                    .map(|(_, value)| from_ast_expression(value))
                    .transpose()?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::SetVariables {
            set: _,
            variable: _,
            values,
        } => {
            let (names, values) = from_ast_set_variables(values)?;
            let node = spec::CommandNode::SetSessionVariables { names, values };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::DropVariable {
            drop: _,
            temporary: _,
            variable: _,
            if_exists,
            name,
        } => {
            let node = spec::CommandNode::DropSessionVariable {
                name: from_ast_object_name(name)?,
                if_exists: if_exists.is_some(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::SetTimeZone { set: _, timezone } => {
            let node = spec::CommandNode::SetVariable {
                variable: SESSION_TIME_ZONE_KEY.to_string(),
                value: from_ast_time_zone(timezone)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::SetProperty { set: _, property } => {
            let node = match property.map(from_ast_set_property).transpose()? {
                None => spec::CommandNode::ShowVariables { variable: None },
                Some((variable, None)) => spec::CommandNode::ShowVariables {
                    variable: Some(variable),
                },
                Some((variable, Some(value))) => spec::CommandNode::SetVariable { variable, value },
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::ResetProperty {
            reset: _,
            key,
            rest,
        } => {
            // Spark takes the key as it is written, so a string literal is not a key and the parts of a
            // dotted key are not separated by spaces.
            let key_is_plain = key.as_ref().is_none_or(is_plain_config_key);
            let malformed = rest.is_some() || matches!(key, Some(ConfigKey::Literal(_)));
            let variable = key.map(from_ast_config_key).transpose()?;
            if malformed || (!key_is_plain && variable.as_deref() == Some(SESSION_TIME_ZONE_KEY)) {
                return Err(SqlError::invalid(INVALID_RESET_COMMAND_FORMAT));
            }
            let node = spec::CommandNode::ResetVariable { variable };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::AnalyzeTable {
            analyze: _,
            name,
            partition,
            compute: _,
            modifier,
        } => {
            let partition = partition
                .map(from_ast_partition)
                .transpose()?
                .unwrap_or_default();
            let (for_columns, columns, no_scan) = match modifier {
                Some(AnalyzeTableModifier::NoScan(_)) => (false, vec![], true),
                Some(AnalyzeTableModifier::ForAllColumns(_, _, _)) => (true, vec![], false),
                Some(AnalyzeTableModifier::ForColumns(_, _, x)) => {
                    let columns = x
                        .into_items()
                        .map(from_ast_object_name)
                        .collect::<SqlResult<_>>()?;
                    (true, columns, false)
                }
                None => (false, vec![], false),
            };
            let node = spec::CommandNode::AnalyzeTable {
                table: from_ast_object_name(name)?,
                partition,
                for_columns,
                columns,
                no_scan,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::AnalyzeTables {
            analyze: _,
            from,
            compute: _,
            no_scan,
        } => {
            let from = from.map(|(_, x)| from_ast_object_name(x)).transpose()?;
            let node = spec::CommandNode::AnalyzeTables {
                from,
                no_scan: no_scan.is_some(),
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::Describe { describe: _, item } => {
            let node = match item {
                DescribeItem::Query { query: _, item } => {
                    let query = from_ast_query(item)?;
                    spec::CommandNode::DescribeQuery {
                        query: Box::new(query),
                    }
                }
                DescribeItem::Function {
                    function: _,
                    extended,
                    item,
                } => spec::CommandNode::DescribeFunction {
                    function: from_ast_describe_function_name(item)?,
                    extended: extended.is_some(),
                },
                DescribeItem::Catalog {
                    catalog: _,
                    extended,
                    item,
                } => spec::CommandNode::DescribeCatalog {
                    catalog: from_ast_object_name(item)?,
                    extended: extended.is_some(),
                },
                DescribeItem::Database {
                    database: _,
                    extended,
                    item,
                } => spec::CommandNode::DescribeDatabase {
                    database: from_ast_object_name(item)?,
                    extended: extended.is_some(),
                },
                DescribeItem::Table {
                    table: _,
                    extended,
                    name,
                    partition,
                    column,
                    end: _,
                } => {
                    let partition = partition
                        .map(from_ast_partition)
                        .transpose()?
                        .unwrap_or_default();
                    let column = column.map(from_ast_object_name).transpose()?;
                    spec::CommandNode::DescribeTable {
                        table: from_ast_object_name(name)?,
                        extended: extended.is_some(),
                        partition,
                        column,
                    }
                }
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CommentOnCatalog {
            comment: _,
            name,
            is: _,
            value,
        } => {
            let node = spec::CommandNode::CommentOnCatalog {
                catalog: from_ast_object_name(name)?,
                value: from_ast_comment_value(value)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CommentOnDatabase {
            comment: _,
            name,
            is: _,
            value,
        } => {
            let node = spec::CommandNode::CommentOnDatabase {
                database: from_ast_object_name(name)?,
                value: from_ast_comment_value(value)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CommentOnTable {
            comment: _,
            name,
            is: _,
            value,
        } => {
            let node = spec::CommandNode::CommentOnTable {
                table: from_ast_object_name(name)?,
                value: from_ast_comment_value(value)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
        Statement::CommentOnColumn {
            comment: _,
            name,
            is: _,
            value,
        } => {
            let node = spec::CommandNode::CommentOnColumn {
                column: from_ast_object_name(name)?,
                value: from_ast_comment_value(value)?,
            };
            Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
        }
    }
}

struct TableDefinition {
    external: bool,
    replace: bool,
    or_replace: bool,
    if_not_exists: bool,
    using: Option<Ident>,
    columns: Option<ColumnDefinitionList>,
    clauses: CreateTableClauses,
    query: Option<AsQueryClause>,
}

fn from_ast_table_definition(
    definition: TableDefinition,
) -> SqlResult<(spec::TableDefinition, Option<Box<QueryPlan>>)> {
    let TableDefinition {
        external,
        replace,
        or_replace,
        if_not_exists,
        using,
        columns,
        clauses:
            CreateTableClauses {
                partition_by,
                bucket_by,
                cluster_by,
                row_format,
                stored_as,
                location,
                comment,
                options,
                properties,
                collation,
            },
        query,
    } = definition;
    let mode = if replace {
        spec::CreateTableMode::Replace
    } else if or_replace && if_not_exists {
        return Err(SqlError::invalid(
            "CREATE OR REPLACE TABLE cannot be used with IF NOT EXISTS",
        ));
    } else if or_replace {
        spec::CreateTableMode::CreateOrReplace
    } else if if_not_exists {
        spec::CreateTableMode::CreateIfNotExists
    } else {
        spec::CreateTableMode::Create
    };
    // Spark's rules for the clauses of a data source table.
    if using.is_some() && row_format.is_some() {
        return Err(SqlError::invalid(
            "[INVALID_STATEMENT_OR_CLAUSE] The statement or clause: CREATE TABLE ... USING ... ROW FORMAT is not valid.",
        ));
    }
    if cluster_by.is_some() && partition_by.is_some() {
        return Err(SqlError::invalid(
            "[SPECIFY_CLUSTER_BY_WITH_PARTITIONED_BY_IS_NOT_ALLOWED] Cannot specify both CLUSTER BY and PARTITIONED BY.",
        ));
    }
    if cluster_by.is_some() && bucket_by.is_some() {
        return Err(SqlError::invalid(
            "[SPECIFY_CLUSTER_BY_WITH_BUCKETING_IS_NOT_ALLOWED] Cannot specify both CLUSTER BY and CLUSTERED BY INTO BUCKETS.",
        ));
    }
    if let (Some(row_format), Some(FileFormat::General(format))) = (&row_format, &stored_as) {
        let format = format.value.to_lowercase();
        let compatible = match row_format {
            RowFormat::Serde { .. } => {
                matches!(format.as_str(), "sequencefile" | "textfile" | "rcfile")
            }
            RowFormat::Delimited { .. } => format == "textfile",
        };
        if !compatible {
            let message = match row_format {
                RowFormat::Serde { .. } => format!(
                    "ROW FORMAT SERDE is incompatible with format '{format}', which also specifies a serde"
                ),
                RowFormat::Delimited { .. } => {
                    format!(
                        "ROW FORMAT DELIMITED is only compatible with 'textfile', not '{format}'"
                    )
                }
            };
            return Err(SqlError::invalid(format!(
                "[_LEGACY_ERROR_TEMP_0035] Operation not allowed: {message}."
            )));
        }
    }
    if let Some(items) = &partition_by {
        let definitions = items
            .iter()
            .filter(|x| matches!(x, PartitionByItem::ColumnDefinition(_)))
            .count();
        if definitions > 0 && definitions < items.len() {
            return Err(SqlError::invalid(
                "[_LEGACY_ERROR_TEMP_0035] Operation not allowed: PARTITION BY: Cannot mix partition expressions and partition columns.",
            ));
        }
    }
    let row_format = row_format.map(from_ast_row_format).transpose()?;
    let file_format = match (using, stored_as) {
        (Some(using), None) => Some(spec::TableFileFormat::General {
            format: using.value,
        }),
        (None, Some(stored_as)) => Some(from_ast_file_format(stored_as)?),
        (None, None) => None,
        (Some(_), Some(_)) => {
            return Err(SqlError::invalid("conflicting USING and STORED AS clauses"));
        }
    };
    let partition_by = partition_by
        .into_iter()
        .flatten()
        .map(|x| match x {
            PartitionByItem::ColumnDefinition(ColumnTypeDefinition {
                name,
                data_type,
                not_null,
                comment,
                colon: _,
            }) => {
                let name = name.value;
                let data_type = from_ast_data_type(data_type)?;
                let comment = comment.map(|(_, s)| from_ast_string(s)).transpose()?;
                Ok(spec::PartitionColumn::Definition(
                    spec::TableColumnDefinition {
                        name,
                        data_type,
                        nullable: not_null.is_none(),
                        default: None,
                        comment,
                        generated_always_as: None,
                        identity: None,
                    },
                ))
            }
            PartitionByItem::Expression(expr) => {
                from_ast_expression(expr).map(spec::PartitionColumn::Expression)
            }
        })
        .collect::<SqlResult<Vec<_>>>()?;
    let (sort_by, bucket_by) = if let Some(bucket_by) = bucket_by {
        let CreateTableBucketBy {
            columns,
            sort_columns,
            buckets,
        } = bucket_by;
        let bucket_column_names = columns.into_iter().map(|x| x.value.into()).collect();
        let sort_columns = sort_columns
            .into_iter()
            .flatten()
            .map(from_ast_sort_column)
            .collect::<SqlResult<Vec<_>>>()?;
        let num_buckets = buckets
            .value
            .try_into()
            .map_err(|e| SqlError::invalid(format!("invalid number of buckets: {e}")))?;
        (
            sort_columns,
            Some(spec::SaveBucketBy {
                bucket_column_names,
                num_buckets,
            }),
        )
    } else {
        (vec![], None)
    };
    let cluster_by = cluster_by
        .into_iter()
        .flatten()
        .map(from_ast_object_name)
        .collect::<SqlResult<Vec<_>>>()?;
    let options = options.map(from_ast_property_list).transpose()?;
    let properties = properties.map(from_ast_property_list).transpose()?;
    let columns = from_ast_table_columns(columns)?;
    let location = location.map(from_ast_string).transpose()?;
    let options = options.into_iter().flatten().collect();
    let definition = spec::TableDefinition {
        external,
        columns,
        comment: comment.map(from_ast_string).transpose()?,
        constraints: vec![],
        location,
        file_format,
        row_format,
        partition_by,
        sort_by,
        bucket_by,
        cluster_by,
        mode,
        options,
        // Spark keeps the default collation in the reserved `collation` property.
        properties: properties
            .into_iter()
            .flatten()
            .chain(collation.map(|name| (COLLATION_PROPERTY.to_string(), name.value)))
            .collect(),
    };
    let query = query
        .map(|AsQueryClause { r#as: _, query }| from_ast_query(query).map(Box::new))
        .transpose()?;
    Ok((definition, query))
}

fn from_ast_table_columns(
    columns: Option<ColumnDefinitionList>,
) -> SqlResult<Vec<spec::TableColumnDefinition>> {
    let columns = columns.map(
        |ColumnDefinitionList {
             left: _,
             columns,
             right: _,
         }| columns,
    );
    let mut output = Vec::with_capacity(
        columns
            .as_ref()
            .map(|x| 1 + x.tail.len())
            .unwrap_or_default(),
    );
    for column in columns.map(|x| x.into_items()).into_iter().flatten() {
        let ColumnDefinition {
            name,
            data_type,
            options,
        } = column;
        let ColumnDefinitionOptions {
            not_null,
            default,
            generated_always_as,
            identity,
            comment,
        } = options.try_into()?;
        let comment = comment.map(from_ast_string).transpose()?;
        let default = default.map(|expr| expr.text().trim().to_string());
        let generated_always_as = generated_always_as.map(|expr| expr.text().trim().to_string());
        let identity = identity
            .map(|(options, allow_explicit_insert)| {
                from_ast_identity_column(options, allow_explicit_insert)
            })
            .transpose()?;
        let data_type = from_ast_data_type(data_type)?;
        if identity.is_some() && !matches!(data_type, spec::DataType::Int32 | spec::DataType::Int64)
        {
            return Err(SqlError::invalid(format!(
                "[IDENTITY_COLUMNS_UNSUPPORTED_DATA_TYPE] DataType {data_type:?} is not supported for IDENTITY COLUMNS."
            )));
        }
        let column = spec::TableColumnDefinition {
            name: name.value,
            data_type,
            nullable: !not_null,
            default,
            generated_always_as,
            identity,
            comment,
        };
        output.push(column);
    }
    Ok(output)
}

fn from_ast_function(name: String, definition: FunctionDefinition) -> SqlResult<spec::SqlFunction> {
    let FunctionDefinition {
        left: _,
        parameters,
        right: _,
        returns,
        clauses,
        r#return: _,
        body,
    } = definition;
    let parameters = (parameters.into_iter())
        .flat_map(|parameters| parameters.into_items())
        .map(|parameter| {
            let FunctionParameter {
                name,
                data_type,
                not_null,
                default,
                comment,
            } = parameter;
            if not_null.is_some() {
                return Err(SqlError::invalid(format!(
                    "[USER_DEFINED_FUNCTIONS.NOT_NULL_ON_FUNCTION_PARAMETERS] User defined function is invalid: Cannot specify NOT NULL on function parameters: {}",
                    name.value
                )));
            }
            Ok(spec::SqlFunctionParameter {
                name: name.value,
                data_type: from_ast_data_type(data_type)?,
                default: default.map(|(_, default)| default.source),
                comment: comment.map(|(_, x)| from_ast_string(x)).transpose()?,
            })
        })
        .collect::<SqlResult<Vec<_>>>()?;
    let returns = match returns {
        None => spec::SqlFunctionReturns::Scalar(None),
        Some((_, FunctionReturns::Scalar(data_type))) => {
            spec::SqlFunctionReturns::Scalar(Some(from_ast_data_type(data_type)?))
        }
        Some((_, FunctionReturns::Table { table: _, columns })) => {
            let columns = columns.map(|columns| {
                (columns.columns.into_items())
                    .map(|column| match column.data_type {
                        Some(data_type) => Ok((column.name.value, from_ast_data_type(data_type)?)),
                        None => Err(SqlError::invalid(format!(
                            "the column {} of a function needs a type",
                            column.name.value
                        ))),
                    })
                    .collect::<SqlResult<Vec<_>>>()
            });
            spec::SqlFunctionReturns::Table(columns.transpose()?)
        }
    };
    let (mut comment, mut deterministic) = (None, None);
    for clause in clauses {
        let repeated = match clause {
            FunctionClause::Comment(_, text) => comment.replace(from_ast_string(text)?).is_some(),
            FunctionClause::Deterministic(not, _) => deterministic.replace(not.is_none()).is_some(),
            FunctionClause::Language(_, language)
                if !language.value.eq_ignore_ascii_case("sql") =>
            {
                return Err(SqlError::invalid(format!(
                    "Operation not allowed: Unsupported language for user defined functions: {}.",
                    language.value
                )));
            }
            FunctionClause::Language(..)
            | FunctionClause::Contains(..)
            | FunctionClause::Reads(..)
            | FunctionClause::Security(..) => false,
        };
        if repeated {
            return Err(SqlError::invalid("a clause of a function is given twice"));
        }
    }
    let body = match body {
        FunctionBody::Query(query) => {
            from_ast_query(query.item)?;
            spec::SqlFunctionBody::Query(query.source)
        }
        FunctionBody::Expr(expr) => {
            from_ast_expression(expr.item)?;
            spec::SqlFunctionBody::Expression(expr.source)
        }
    };
    Ok(spec::SqlFunction {
        name,
        parameters,
        returns,
        body,
        comment,
        deterministic,
    })
}

fn from_ast_view_columns(columns: Vec<ViewColumn>) -> SqlResult<Vec<spec::ViewColumnDefinition>> {
    columns
        .into_iter()
        .map(|column| {
            let ViewColumn {
                name,
                data_type,
                not_null,
                comment,
            } = column;
            if data_type.is_some() || not_null.is_some() {
                return Err(SqlError::invalid(
                    "a typed column list can only be used in CREATE TEMPORARY VIEW ... USING",
                ));
            }
            let comment = comment.map(|(_, s)| from_ast_string(s)).transpose()?;
            Ok(spec::ViewColumnDefinition {
                name: name.value,
                comment,
            })
        })
        .collect::<SqlResult<Vec<_>>>()
}

/// What a data source reads, for a temporary view `USING` it.
fn from_ast_data_source(
    format: String,
    schema: Option<spec::Schema>,
    options: Vec<(String, String)>,
) -> SqlResult<spec::QueryPlan> {
    const FILE_FORMATS: [&str; 7] = ["avro", "csv", "json", "orc", "parquet", "text", "xml"];
    // The path is also kept in the options, since data sources such as
    // Python data sources read the path from the options.
    // Only the `path` option is a path source; `location` is forwarded
    // as an ordinary option and never used as the path in Spark.
    let path = options
        .iter()
        .rfind(|(key, _)| key.eq_ignore_ascii_case("path"))
        .map(|(_, path)| path.clone());
    let node = match (path, schema) {
        (Some(path), schema) => spec::QueryNode::Read {
            read_type: spec::ReadType::DataSource(Box::new(spec::ReadDataSource {
                format: Some(format),
                schema,
                options,
                paths: vec![path],
                predicates: vec![],
            })),
            is_streaming: false,
        },
        // No files have no rows.
        (None, Some(schema))
            if FILE_FORMATS
                .iter()
                .any(|name| format.eq_ignore_ascii_case(name)) =>
        {
            spec::QueryNode::LocalRelation {
                data: None,
                schema: Some(schema),
            }
        }
        (None, _) => {
            return Err(SqlError::invalid(
                "the data source path must be specified for CREATE TEMPORARY VIEW ... USING",
            ));
        }
    };
    Ok(spec::QueryPlan::new(node))
}

/// `CREATE TEMPORARY TABLE ... USING`, which creates a temporary view. Like Spark, it ignores the
/// layout, the comment and the properties of the table.
fn from_ast_temporary_table(
    name: ObjectName,
    replace: bool,
    columns: Option<ColumnDefinitionList>,
    format: Ident,
    clauses: Vec<CreateTableClause>,
) -> SqlResult<spec::Plan> {
    let (definition, _) = from_ast_table_definition(TableDefinition {
        external: false,
        replace: false,
        or_replace: false,
        if_not_exists: false,
        using: Some(format.clone()),
        columns,
        clauses: clauses.try_into()?,
        query: None,
    })?;
    let (fields, columns): (Vec<_>, Vec<_>) = (definition.columns.into_iter())
        .map(|column| {
            let comment = column.comment.iter();
            let field = spec::Field {
                name: column.name.clone(),
                data_type: column.data_type,
                nullable: column.nullable,
                metadata: comment
                    .map(|comment| ("comment".to_string(), comment.clone()))
                    .collect(),
            };
            let column = spec::ViewColumnDefinition {
                name: column.name,
                comment: column.comment,
            };
            (field, column)
        })
        .unzip();
    let has_columns = !columns.is_empty();
    let mut options = definition.options;
    options.extend(definition.location.map(|path| ("path".to_string(), path)));
    let input = from_ast_data_source(
        format.value,
        has_columns.then(|| spec::Schema {
            fields: fields.into(),
        }),
        options,
    )?;
    let node = spec::CommandNode::CreateTemporaryView {
        view: temporary_view_name(from_ast_object_name(name)?)?,
        is_global: false,
        definition: spec::TemporaryViewDefinition {
            input: Box::new(input),
            columns: has_columns.then_some(columns),
            if_not_exists: false,
            replace,
            comment: None,
            properties: vec![],
        },
    };
    Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
}

fn from_ast_view_using_columns(
    columns: Vec<ViewColumn>,
) -> SqlResult<(spec::Schema, Vec<spec::ViewColumnDefinition>)> {
    let columns = columns
        .into_iter()
        .map(|column| {
            let ViewColumn {
                name,
                data_type,
                not_null,
                comment,
            } = column;
            let Some(data_type) = data_type else {
                return Err(SqlError::invalid(
                    "expected a data type for each column in CREATE TEMPORARY VIEW ... USING",
                ));
            };
            let comment = comment
                .map(|(_, comment)| from_ast_string(comment))
                .transpose()?;
            let mut metadata = vec![];
            if let Some(comment) = comment.clone() {
                metadata.push(("comment".to_string(), comment));
            }
            let name = name.value;
            Ok((
                spec::Field {
                    name: name.clone(),
                    data_type: from_ast_data_type(data_type)?,
                    nullable: not_null.is_none(),
                    metadata,
                },
                spec::ViewColumnDefinition { name, comment },
            ))
        })
        .collect::<SqlResult<Vec<_>>>()?;
    let (fields, columns): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    Ok((
        spec::Schema {
            fields: fields.into(),
        },
        columns,
    ))
}

fn from_ast_row_format(format: RowFormat) -> SqlResult<spec::TableRowFormat> {
    match format {
        RowFormat::Serde {
            serde: _,
            name,
            properties,
        } => {
            let properties = properties
                .map(|(_, _, x)| from_ast_property_list(x))
                .transpose()?
                .unwrap_or_default();
            Ok(spec::TableRowFormat::Serde {
                name: from_ast_string(name)?,
                properties,
            })
        }
        RowFormat::Delimited {
            delimited: _,
            clauses,
        } => {
            let RowFormatDelimitedClauses {
                fields_terminated_by_escaped_by,
                collection_items_terminated_by,
                map_keys_terminated_by,
                lines_terminated_by,
                null_defined_as,
            } = clauses.try_into()?;
            let (fields_terminated_by, fields_escaped_by) = fields_terminated_by_escaped_by
                .map(|(t, e)| -> SqlResult<_> {
                    Ok((
                        Some(from_ast_string(t)?),
                        e.map(from_ast_string).transpose()?,
                    ))
                })
                .transpose()?
                .unwrap_or((None, None));
            let collection_items_terminated_by = collection_items_terminated_by
                .map(from_ast_string)
                .transpose()?;
            let map_keys_terminated_by = map_keys_terminated_by.map(from_ast_string).transpose()?;
            let lines_terminated_by = lines_terminated_by.map(from_ast_string).transpose()?;
            let null_defined_as = null_defined_as.map(from_ast_string).transpose()?;
            Ok(spec::TableRowFormat::Delimited {
                fields_terminated_by,
                fields_escaped_by,
                collection_items_terminated_by,
                map_keys_terminated_by,
                lines_terminated_by,
                null_defined_as,
            })
        }
    }
}

fn from_ast_file_format(format: FileFormat) -> SqlResult<spec::TableFileFormat> {
    match format {
        FileFormat::Table(_, input, _, output) => Ok(spec::TableFileFormat::Table {
            input_format: from_ast_string(input)?,
            output_format: from_ast_string(output)?,
        }),
        FileFormat::General(x) => Ok(spec::TableFileFormat::General { format: x.value }),
    }
}

#[derive(Default)]
struct RowFormatDelimitedClauses {
    fields_terminated_by_escaped_by: Option<(StringLiteral, Option<StringLiteral>)>,
    collection_items_terminated_by: Option<StringLiteral>,
    map_keys_terminated_by: Option<StringLiteral>,
    lines_terminated_by: Option<StringLiteral>,
    null_defined_as: Option<StringLiteral>,
}

impl TryFrom<Vec<RowFormatDelimitedClause>> for RowFormatDelimitedClauses {
    type Error = SqlError;

    fn try_from(value: Vec<RowFormatDelimitedClause>) -> Result<Self, Self::Error> {
        let mut output = Self::default();
        for clause in value {
            match clause {
                RowFormatDelimitedClause::Fields(_, _, _, terminate, escape) => {
                    let escape = escape.map(|(_, _, x)| x);
                    if output
                        .fields_terminated_by_escaped_by
                        .replace((terminate, escape))
                        .is_some()
                    {
                        return Err(SqlError::invalid("duplicate FIELDS TERMINATED BY clause"));
                    }
                }
                RowFormatDelimitedClause::CollectionItems(_, _, _, _, x) => {
                    if output.collection_items_terminated_by.replace(x).is_some() {
                        return Err(SqlError::invalid(
                            "duplicate COLLECTION ITEMS TERMINATED BY clause",
                        ));
                    }
                }
                RowFormatDelimitedClause::MapKeys(_, _, _, _, x) => {
                    if output.map_keys_terminated_by.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate MAP KEYS TERMINATED BY clause"));
                    }
                }
                RowFormatDelimitedClause::Lines(_, _, _, x) => {
                    if output.lines_terminated_by.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate LINES TERMINATED BY clause"));
                    }
                }
                RowFormatDelimitedClause::Null(_, _, _, x) => {
                    if output.null_defined_as.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate NULL DEFINED AS clause"));
                    }
                }
            }
        }
        Ok(output)
    }
}

#[derive(Default)]
struct ColumnDefinitionOptions {
    not_null: bool,
    default: Option<Expr>,
    generated_always_as: Option<Expr>,
    identity: Option<(Option<TableColumnIdentityOptions>, bool)>,
    comment: Option<StringLiteral>,
}

impl TryFrom<Vec<ColumnDefinitionOption>> for ColumnDefinitionOptions {
    type Error = SqlError;

    fn try_from(value: Vec<ColumnDefinitionOption>) -> Result<Self, Self::Error> {
        let mut output = Self::default();
        for option in value {
            match option {
                ColumnDefinitionOption::NotNull(_, _) => {
                    if output.not_null {
                        return Err(SqlError::invalid("duplicate NOT NULL clause"));
                    }
                    output.not_null = true;
                }
                ColumnDefinitionOption::Default(_, x) => {
                    if output.default.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate DEFAULT clause"));
                    }
                }
                ColumnDefinitionOption::Generated(_, _, _, _, x, _) => {
                    if output.generated_always_as.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate GENERATED clause"));
                    }
                }
                ColumnDefinitionOption::GeneratedAlwaysIdentity(_, _, _, _, options) => {
                    if output.identity.replace((options, false)).is_some() {
                        return Err(SqlError::invalid("duplicate GENERATED clause"));
                    }
                }
                ColumnDefinitionOption::GeneratedByDefaultIdentity(_, _, _, _, _, options) => {
                    if output.identity.replace((options, true)).is_some() {
                        return Err(SqlError::invalid("duplicate GENERATED clause"));
                    }
                }
                ColumnDefinitionOption::Comment(_, x) => {
                    if output.comment.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate COMMENT clause"));
                    }
                }
            }
        }
        if output.generated_always_as.is_some() && output.identity.is_some() {
            return Err(SqlError::invalid(
                "a column cannot have both a generation expression and identity",
            ));
        }
        Ok(output)
    }
}

fn from_ast_identity_column(
    options: Option<TableColumnIdentityOptions>,
    allow_explicit_insert: bool,
) -> SqlResult<spec::TableColumnIdentity> {
    let mut start = None;
    let mut step = None;
    if let Some(TableColumnIdentityOptions {
        left: _,
        options,
        right: _,
    }) = options
    {
        for option in options {
            match option {
                TableColumnIdentityOption::StartWith(_, _, sign, value) => {
                    if start
                        .replace(from_ast_identity_i64(sign, value, "START WITH")?)
                        .is_some()
                    {
                        return Err(SqlError::invalid(
                            "duplicate START WITH clause for identity column",
                        ));
                    }
                }
                TableColumnIdentityOption::IncrementBy(_, _, sign, value) => {
                    if step
                        .replace(from_ast_identity_i64(sign, value, "INCREMENT BY")?)
                        .is_some()
                    {
                        return Err(SqlError::invalid(
                            "duplicate INCREMENT BY clause for identity column",
                        ));
                    }
                }
            }
        }
    }
    if step == Some(0) {
        return Err(SqlError::invalid(
            "[IDENTITY_COLUMNS_ILLEGAL_STEP] Identity column step cannot be 0.",
        ));
    }
    Ok(spec::TableColumnIdentity {
        start,
        step,
        allow_explicit_insert,
    })
}

fn from_ast_identity_i64(
    sign: Option<Either<Plus, Minus>>,
    value: NumberLiteral,
    clause: &str,
) -> SqlResult<i64> {
    let raw = value.value.as_str();
    let unsigned = raw.parse::<i128>().map_err(|_| {
        SqlError::invalid(format!(
            "{clause} value for identity column must be an integer literal"
        ))
    })?;
    let signed = match sign {
        Some(Either::Right(_)) => -unsigned,
        _ => unsigned,
    };
    i64::try_from(signed).map_err(|_| {
        SqlError::invalid(format!(
            "{clause} value for identity column is outside the BIGINT range"
        ))
    })
}

#[derive(Default)]
struct CreateDatabaseClauses {
    comment: Option<StringLiteral>,
    location: Option<StringLiteral>,
    properties: Option<PropertyList>,
}

impl TryFrom<Vec<CreateDatabaseClause>> for CreateDatabaseClauses {
    type Error = SqlError;

    fn try_from(value: Vec<CreateDatabaseClause>) -> Result<Self, Self::Error> {
        let mut output = Self::default();
        for clause in value {
            match clause {
                CreateDatabaseClause::Comment(_, x) => {
                    if output.comment.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate COMMENT clause"));
                    }
                }
                CreateDatabaseClause::Location(_, x) => {
                    if output.location.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate LOCATION clause"));
                    }
                }
                CreateDatabaseClause::Properties(_, _, properties) => {
                    if output.properties.replace(properties).is_some() {
                        return Err(SqlError::invalid(
                            "duplicate PROPERTIES or DBPROPERTIES clause",
                        ));
                    }
                }
            }
        }
        Ok(output)
    }
}

struct CreateTableBucketBy {
    columns: Vec<Ident>,
    sort_columns: Option<Vec<SortColumn>>,
    buckets: IntegerLiteral,
}

#[derive(Default)]
struct CreateTableClauses {
    partition_by: Option<Vec<PartitionByItem>>,
    bucket_by: Option<CreateTableBucketBy>,
    cluster_by: Option<Vec<ObjectName>>,
    row_format: Option<RowFormat>,
    stored_as: Option<FileFormat>,
    location: Option<StringLiteral>,
    comment: Option<StringLiteral>,
    options: Option<PropertyList>,
    properties: Option<PropertyList>,
    collation: Option<Ident>,
}

impl TryFrom<Vec<CreateTableClause>> for CreateTableClauses {
    type Error = SqlError;

    fn try_from(value: Vec<CreateTableClause>) -> Result<Self, Self::Error> {
        let mut output = Self::default();
        for clause in value {
            match clause {
                CreateTableClause::PartitionedBy(
                    _,
                    _,
                    PartitionByList {
                        left: _,
                        columns,
                        right: _,
                    },
                ) => {
                    if output
                        .partition_by
                        .replace(columns.into_items().collect())
                        .is_some()
                    {
                        return Err(SqlError::invalid("duplicate PARTITIONED BY clause"));
                    }
                }
                CreateTableClause::ClusteredBy(
                    _,
                    _,
                    IdentList {
                        left: _,
                        names,
                        right: _,
                    },
                    sort,
                    _,
                    n,
                    _,
                ) => {
                    let bucket_by = CreateTableBucketBy {
                        columns: names.into_items().collect(),
                        sort_columns: sort.map(
                            |SortColumnClause {
                                 sorted: _,
                                 by: _,
                                 columns:
                                     SortColumnList {
                                         left: _,
                                         columns,
                                         right: _,
                                     },
                             }| columns.into_items().collect(),
                        ),
                        buckets: n,
                    };
                    if output.bucket_by.replace(bucket_by).is_some() {
                        return Err(SqlError::invalid("duplicate CLUSTERED BY clause"));
                    }
                }
                CreateTableClause::ClusterBy(_, _, _, cluster_by, _) => {
                    let cluster_by = cluster_by.into_items().collect();
                    if output.cluster_by.replace(cluster_by).is_some() {
                        return Err(SqlError::invalid("duplicate CLUSTER BY clause"));
                    }
                }
                CreateTableClause::RowFormat(_, _, x) => {
                    if output.row_format.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate ROW FORMAT clause"));
                    }
                }
                CreateTableClause::StoredAs(_, _, x) => {
                    if output.stored_as.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate STORED AS clause"));
                    }
                }
                CreateTableClause::Location(_, x) => {
                    if output.location.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate LOCATION clause"));
                    }
                }
                CreateTableClause::Comment(_, x) => {
                    if output.comment.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate COMMENT clause"));
                    }
                }
                CreateTableClause::Options(_, options) => {
                    if output.options.replace(options).is_some() {
                        return Err(SqlError::invalid("duplicate OPTIONS clause"));
                    }
                }
                CreateTableClause::Properties(_, properties) => {
                    if output.properties.replace(properties).is_some() {
                        return Err(SqlError::invalid("duplicate TBLPROPERTIES clause"));
                    }
                }
                CreateTableClause::DefaultCollation(_, _, name) => {
                    if output.collation.replace(name).is_some() {
                        return Err(SqlError::invalid("duplicate DEFAULT COLLATION clause"));
                    }
                }
            }
        }
        Ok(output)
    }
}

#[derive(Default)]
struct CreateViewClauses {
    comment: Option<StringLiteral>,
    properties: Option<PropertyList>,
    schema_mode: Option<ViewSchemaMode>,
}

impl TryFrom<Vec<CreateViewClause>> for CreateViewClauses {
    type Error = SqlError;

    fn try_from(value: Vec<CreateViewClause>) -> Result<Self, Self::Error> {
        let mut output = Self::default();
        for clause in value {
            let (repeated, name) = match clause {
                CreateViewClause::Comment(_, x) => (output.comment.replace(x).is_some(), "COMMENT"),
                CreateViewClause::Properties(_, x) => {
                    (output.properties.replace(x).is_some(), "TBLPROPERTIES")
                }
                CreateViewClause::Schema(_, _, x) => {
                    (output.schema_mode.replace(x).is_some(), "WITH SCHEMA")
                }
            };
            if repeated {
                return Err(SqlError::analysis(condition_message(
                    "DUPLICATE_CLAUSES",
                    &[("clauseName", name)],
                )));
            }
        }
        Ok(output)
    }
}

// The messages of these errors are the templates of Spark (`error-conditions.json`), with its SQLSTATE.
const INVALID_SET_SYNTAX: &str = "[INVALID_SET_SYNTAX] Expected format is 'SET', 'SET key', or \
    'SET key=value'. If you want to include special characters in key, or include semicolon in value, \
    please use backquotes, e.g., SET `key`=`value`. SQLSTATE: 42000";

const INVALID_RESET_COMMAND_FORMAT: &str = "[INVALID_RESET_COMMAND_FORMAT] Expected format is \
    'RESET' or 'RESET key'. If you want to include special characters in key, please use quotes, \
    e.g., RESET `key`. SQLSTATE: 42000";

/// The configuration key that `SET TIME ZONE` assigns to.
/// It must equal `SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE` in `lakeserve-spark-connect`.
const SESSION_TIME_ZONE_KEY: &str = "spark.sql.session.timeZone";

/// `QueryParsingErrors.intervalValueOutOfRangeError`, where `input` is the part of the interval that
/// Spark rejects: its months, its days, its whole hours, or its whole seconds.
fn interval_out_of_range(input: impl std::fmt::Display) -> SqlError {
    SqlError::invalid(format!(
        "[INVALID_INTERVAL_FORMAT.TIMEZONE_INTERVAL_OUT_OF_RANGE] Error parsing '{input}' to \
        interval. Please ensure that the value provided is in a valid format for defining an \
        interval. You can reference the documentation for the correct format. The interval value \
        must be in the range of [-18, +18] hours with second precision. SQLSTATE: 22006"
    ))
}

/// Resolves the argument of `SET TIME ZONE` to the value of the session time zone,
/// following `SparkSqlParser.visitSetTimeZone`.
fn from_ast_time_zone(timezone: TimeZoneValue) -> SqlResult<String> {
    match timezone {
        // `LOCAL` is resolved when the statement is analyzed, like `TimeZone.getDefault`
        // in Spark. The result depends on the host.
        TimeZoneValue::Local(_) => Ok(get_system_timezone().to_string()),
        TimeZoneValue::Literal(x) => from_ast_string(x),
        TimeZoneValue::Interval(_, interval) => {
            let interval = *interval;
            // Spark keeps the months, the days and the microseconds of an interval apart
            // (`SparkSqlParser.scala:379-399`). The days of an interval written with units are the
            // ones of its `DAY` and `WEEK` parts. An interval written as `FROM ... TO ...` splits
            // its whole days from the rest.
            let unit_days = match &interval {
                IntervalExpr::MultiUnit { head, tail } => {
                    Some(multi_unit_interval_days(once(head).chain(tail))?)
                }
                IntervalExpr::Standard { .. } => None,
                // Spark requires a unit, so `INTERVAL '1 hour'` is not a time zone displacement.
                IntervalExpr::Literal(_) => {
                    return Err(SqlError::invalid(
                        "[_LEGACY_ERROR_TEMP_0045] Invalid time zone displacement value.",
                    ));
                }
            };
            let (months, micros) = match from_ast_signed_interval(Signed::Positive(interval))? {
                IntervalValue::YearMonth { months, .. } => (i64::from(months), 0),
                IntervalValue::Microsecond { microseconds, .. } => (0, microseconds),
                IntervalValue::MonthDayNanosecond {
                    months,
                    days,
                    nanoseconds,
                } => (
                    i64::from(months),
                    i64::from(days) * MICROS_PER_DAY + nanoseconds / 1_000,
                ),
            };
            let (days, microseconds) = match unit_days {
                Some(days) => (days, micros),
                None => (micros / MICROS_PER_DAY, micros % MICROS_PER_DAY),
            };
            if months != 0 {
                return Err(interval_out_of_range(months));
            }
            if days != 0 {
                return Err(interval_out_of_range(days));
            }
            if microseconds.unsigned_abs() > MAX_TIME_ZONE_OFFSET_MICROS {
                return Err(interval_out_of_range(
                    microseconds.unsigned_abs() / (MICROS_PER_HOUR as u64),
                ));
            }
            if microseconds % MICROS_PER_SECOND != 0 {
                return Err(interval_out_of_range(microseconds / MICROS_PER_SECOND));
            }
            Ok(format_zone_offset(microseconds / MICROS_PER_SECOND))
        }
    }
}

/// Formats an offset like `java.time.ZoneOffset.toString`: `Z`, `+01:00` or `-08:00:30`.
fn format_zone_offset(total_seconds: i64) -> String {
    if total_seconds == 0 {
        return "Z".to_string();
    }
    let sign = if total_seconds < 0 { '-' } else { '+' };
    let abs = total_seconds.abs();
    let (hours, minutes, seconds) = (abs / 3_600, abs / 60 % 60, abs % 60);
    if seconds == 0 {
        format!("{sign}{hours:02}:{minutes:02}")
    } else {
        format!("{sign}{hours:02}:{minutes:02}:{seconds:02}")
    }
}

/// Whether a key is written as one word, like Spark requires: a dotted name has no spaces and no quoted part.
/// A key quoted as a whole, or a single name, is fine.
fn is_plain_config_key(key: &ConfigKey) -> bool {
    let ConfigKey::Name(parts) = key else {
        return true;
    };
    if parts.tail.is_empty() {
        return true;
    }
    let is_unquoted =
        |ident: &Ident| ident.span.end - ident.span.start == ident.value.chars().count();
    let mut end = parts.head.span.end;
    is_unquoted(&parts.head)
        && parts.tail.iter().all(|(separator, ident)| {
            let separator = match separator {
                Either::Left(period) => period.span,
                Either::Right(colon) => colon.span,
            };
            let adjacent = separator.start == end && ident.span.start == separator.end;
            end = ident.span.end;
            adjacent && is_unquoted(ident)
        })
}

fn from_ast_config_key(key: ConfigKey) -> SqlResult<String> {
    match key {
        ConfigKey::Name(Sequence { head, tail }) => {
            let mut name = head.value;
            for (separator, part) in tail {
                name.push(match separator {
                    Either::Left(_) => '.',
                    Either::Right(_) => ':',
                });
                name.push_str(&part.value);
            }
            Ok(name)
        }
        ConfigKey::Literal(x) => from_ast_string(x),
    }
}

fn from_ast_property_key(key: PropertyKey) -> SqlResult<String> {
    match key {
        PropertyKey::Name(ObjectName(parts)) => Ok(parts
            .into_items()
            .map(|x| x.value)
            .collect::<Vec<_>>()
            .join(".")),
        PropertyKey::Literal(x) => from_ast_string(x),
    }
}

fn from_ast_property_value(value: PropertyValue) -> SqlResult<String> {
    match value {
        PropertyValue::String(x) => from_ast_string(x),
        PropertyValue::Number(
            sign,
            NumberLiteral {
                value,
                suffix,
                span: _,
            },
        ) => {
            let sign = match sign {
                Some(Either::Left(Plus { .. })) => "+",
                Some(Either::Right(Minus { .. })) => "-",
                None => "",
            };
            let suffix = match suffix {
                None => "",
                Some(x) => x.as_str(),
            };
            Ok(format!("{sign}{value}{suffix}"))
        }
        PropertyValue::Boolean(BooleanLiteral::True(_)) => Ok("true".to_string()),
        PropertyValue::Boolean(BooleanLiteral::False(_)) => Ok("false".to_string()),
    }
}

fn from_ast_property(property: PropertyKeyValue) -> SqlResult<(String, Option<String>)> {
    let PropertyKeyValue { key, value } = property;
    let key = from_ast_property_key(key)?;
    let value = value
        .map(|(_, value)| from_ast_property_value(value))
        .transpose()?;
    Ok((key, value))
}

fn from_ast_set_property(property: SetPropertyKeyValue) -> SqlResult<(String, Option<String>)> {
    let SetPropertyKeyValue { key, value, rest } = property;
    let key_is_string = matches!(key, ConfigKey::Literal(_));
    let key_is_plain = is_plain_config_key(&key);
    let key = from_ast_config_key(key)?;
    // A missing time zone is not a property named `time`.
    if value.is_none()
        && key.eq_ignore_ascii_case("time")
        && rest
            .as_ref()
            .is_some_and(|rest| rest.value.eq_ignore_ascii_case("zone"))
    {
        return Err(SqlError::invalid(
            "[_LEGACY_ERROR_TEMP_0045] Invalid time zone displacement value.",
        ));
    }
    if rest.is_some() || key_is_string || !key_is_plain {
        return Err(SqlError::invalid(INVALID_SET_SYNTAX));
    }
    Ok((key, value.map(|(_, value)| value.value)))
}

fn from_ast_property_list(properties: PropertyList) -> SqlResult<Vec<(String, String)>> {
    let PropertyList {
        left: _,
        properties,
        right: _,
    } = properties;
    let mut seen = HashSet::new();
    let mut without_value = vec![];
    let mut list = vec![];
    for property in properties.into_items() {
        let (key, value) = from_ast_property(property)?;
        if !seen.insert(key.clone()) {
            return Err(SqlError::invalid(format!(
                "[DUPLICATE_KEY] Found duplicate keys `{key}`."
            )));
        }
        match value {
            Some(value) => list.push((key, value)),
            None => without_value.push(key),
        }
    }
    if !without_value.is_empty() {
        return Err(SqlError::invalid(format!(
            "Operation not allowed: Values must be specified for key(s): [{}].",
            without_value.join(",")
        )));
    }
    Ok(list)
}

/// The options that `WITH (...)` after the name of a table gives one read of it or insert into it.
pub(crate) fn from_ast_table_options(
    options: Option<Box<TableOptionsClause>>,
) -> SqlResult<Vec<(String, String)>> {
    match options {
        Some(clause) => from_ast_property_list(clause.options),
        None => Ok(vec![]),
    }
}

fn from_ast_property_key_list(properties: PropertyKeyList) -> SqlResult<Vec<String>> {
    let PropertyKeyList {
        left: _,
        properties,
        right: _,
    } = properties;
    properties
        .into_items()
        .map(|key| match key {
            PropertyKey::Name(ObjectName(parts)) => Ok(parts
                .into_items()
                .map(|x| x.value)
                .collect::<Vec<_>>()
                .join(".")),
            PropertyKey::Literal(x) => from_ast_string(x),
        })
        .collect::<SqlResult<Vec<_>>>()
}

fn alter_partitions(
    table: ObjectName,
    operation: spec::PartitionOperation,
) -> SqlResult<spec::Plan> {
    let node = spec::CommandNode::AlterPartitions {
        table: from_ast_object_name(table)?,
        operation,
    };
    Ok(spec::Plan::Command(spec::CommandPlan::new(node)))
}

fn from_ast_partition(partition: PartitionClause) -> SqlResult<spec::PartitionValues> {
    let PartitionClause {
        partition: _,
        values:
            PartitionValueList {
                left: _,
                values,
                right: _,
            },
    } = partition;
    values
        .into_items()
        .map(|x| {
            let PartitionValue { column, value } = x;
            let expr = value.map(|(_, e)| from_ast_expression(e)).transpose()?;
            Ok((column.value.into(), expr))
        })
        .collect::<SqlResult<Vec<_>>>()
}

fn from_ast_sort_column(sort: SortColumn) -> SqlResult<spec::SortOrder> {
    let SortColumn { column, direction } = sort;
    let direction = match direction {
        Some(OrderDirection::Asc(_)) => spec::SortDirection::Ascending,
        Some(OrderDirection::Desc(_)) => spec::SortDirection::Descending,
        None => spec::SortDirection::Unspecified,
    };
    Ok(spec::SortOrder {
        child: Box::new(from_ast_expression(column)?),
        direction,
        null_ordering: spec::NullOrdering::Unspecified,
    })
}

fn from_ast_explain_format(format: Option<ExplainFormat>) -> SqlResult<spec::ExplainMode> {
    // TODO(spark-compat):
    //   - COST: match Spark (logical + stats, not physical-with-stats).
    //   - FORMATTED: add outline + node-details sections to mirror Spark.
    //   - CODEGEN: keep "unsupported" notice until DataFusion adds support.
    //   - ANALYZE: align metrics formatting with Spark once available.
    //   Reference: https://spark.apache.org/docs/latest/sql-ref-syntax-qry-explain.html
    match format {
        None => Ok(spec::ExplainMode::Simple),
        Some(ExplainFormat::Extended(_)) => Ok(spec::ExplainMode::Extended),
        Some(ExplainFormat::Codegen(_)) => Ok(spec::ExplainMode::Codegen),
        Some(ExplainFormat::Cost(_)) => Ok(spec::ExplainMode::Cost),
        Some(ExplainFormat::Formatted(_)) => Ok(spec::ExplainMode::Formatted),
        Some(ExplainFormat::Analyze(_)) => Ok(spec::ExplainMode::Analyze),
        Some(ExplainFormat::Verbose(_)) => Ok(spec::ExplainMode::Verbose),
    }
}

fn from_ast_comment_value(value: CommentValue) -> SqlResult<Option<String>> {
    match value {
        CommentValue::NotNull(x) => Ok(Some(from_ast_string(x)?)),
        CommentValue::Null(_) => Ok(None),
    }
}

#[derive(Default)]
struct ColumnAlterationOptions {
    not_null: bool,
    default: Option<Expr>,
    comment: Option<StringLiteral>,
    position: Option<ColumnPosition>,
}

impl TryFrom<Vec<ColumnAlterationOption>> for ColumnAlterationOptions {
    type Error = SqlError;

    fn try_from(value: Vec<ColumnAlterationOption>) -> Result<Self, Self::Error> {
        let mut output = Self::default();
        for option in value {
            match option {
                ColumnAlterationOption::NotNull(_, _) => {
                    if output.not_null {
                        return Err(SqlError::invalid("duplicate NOT NULL clause"));
                    }
                    output.not_null = true;
                }
                ColumnAlterationOption::Default(_, x) => {
                    if output.default.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate DEFAULT clause"));
                    }
                }
                ColumnAlterationOption::Comment(_, x) => {
                    if output.comment.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate COMMENT clause"));
                    }
                }
                ColumnAlterationOption::Position(x) => {
                    if output.position.replace(x).is_some() {
                        return Err(SqlError::invalid("duplicate POSITION clause"));
                    }
                }
            }
        }
        Ok(output)
    }
}

fn from_ast_column_position(position: ColumnPosition) -> SqlResult<spec::ColumnPosition> {
    match position {
        ColumnPosition::First(_) => Ok(spec::ColumnPosition::First),
        ColumnPosition::After(_, name) => {
            let name: Vec<String> = from_ast_object_name(name)?.into();
            let [name] = name.as_slice() else {
                return Err(SqlError::invalid("AFTER requires a sibling column name"));
            };
            Ok(spec::ColumnPosition::After(name.clone()))
        }
    }
}

fn from_ast_column_alteration_list(
    items: ColumnAlterationList,
) -> SqlResult<Vec<spec::ColumnChange>> {
    let columns = match items {
        ColumnAlterationList::Delimited { columns, .. }
        | ColumnAlterationList::NotDelimited { columns } => columns,
    };
    columns
        .into_items()
        .map(|column| {
            let ColumnAlteration {
                name,
                data_type,
                options,
            } = column;
            let options: ColumnAlterationOptions = options.try_into()?;
            Ok(spec::ColumnChange::Add {
                path: from_ast_object_name(name)?.into(),
                data_type: from_ast_data_type(data_type)?,
                nullable: !options.not_null,
                comment: options.comment.map(from_ast_string).transpose()?,
                default: options.default.map(|expr| expr.text().trim().to_string()),
                position: options.position.map(from_ast_column_position).transpose()?,
            })
        })
        .collect()
}

/// The name of a table in MERGE, which cannot name its columns.
fn from_ast_merge_alias(
    alias: Option<AliasClause>,
    table: &str,
) -> SqlResult<Option<spec::Identifier>> {
    match alias.map(from_ast_alias).transpose()? {
        Some((_, Some(_))) => Err(SqlError::invalid(format!(
            "column aliases are not allowed for {table} table in MERGE"
        ))),
        alias => Ok(alias.map(|(name, _)| name)),
    }
}

/// Spark allows only the last clause of each kind to omit its condition.
fn check_merge_clause_conditions(clauses: &[spec::MergeClause]) -> SqlResult<()> {
    let (mut matched, mut by_target, mut by_source) = (vec![], vec![], vec![]);
    for clause in clauses {
        match clause {
            spec::MergeClause::Matched(c) => matched.push(c.condition.is_some()),
            spec::MergeClause::NotMatchedByTarget(c) => by_target.push(c.condition.is_some()),
            spec::MergeClause::NotMatchedBySource(c) => by_source.push(c.condition.is_some()),
        }
    }
    let kinds = [
        (matched, "MATCHED", "NON_LAST_MATCHED_CLAUSE_OMIT_CONDITION"),
        (
            by_target,
            "NOT MATCHED [BY TARGET]",
            "NON_LAST_NOT_MATCHED_BY_TARGET_CLAUSE_OMIT_CONDITION",
        ),
        (
            by_source,
            "NOT MATCHED BY SOURCE",
            "NON_LAST_NOT_MATCHED_BY_SOURCE_CLAUSE_OMIT_CONDITION",
        ),
    ];
    for (conditions, kind, error) in kinds {
        if let [init @ .., _] = conditions.as_slice()
            && !init.iter().all(|c| *c)
        {
            return Err(SqlError::invalid(format!(
                "[{error}] When there are more than one {kind} clauses in a MERGE statement, only the last {kind} clause can omit the condition."
            )));
        }
    }
    Ok(())
}

fn from_ast_merge_optional_condition<T>(
    condition: Option<(T, Expr)>,
) -> SqlResult<Option<spec::ExprWithSource>> {
    condition
        .map(|(_, expr)| {
            let source = expr.text();
            let expr = from_ast_expression(expr)?;
            Ok(spec::ExprWithSource {
                expr,
                source: Some(source),
            })
        })
        .transpose()
}

fn from_ast_set_variables(
    values: SetVariablesClause,
) -> SqlResult<(Vec<spec::ObjectName>, spec::SessionVariableValues)> {
    match values {
        SetVariablesClause::Query { names, query, .. } => {
            let names = names
                .into_items()
                .map(from_ast_object_name)
                .collect::<SqlResult<_>>()?;
            let query = Box::new(from_ast_query(*query)?);
            Ok((names, spec::SessionVariableValues::Query(query)))
        }
        SetVariablesClause::Assignments(assignments) => {
            let (names, values) = assignments
                .into_items()
                .map(|Assignment { target, value, .. }| {
                    let value = expr_with_default_column_values(from_ast_expression(value)?);
                    Ok((from_ast_object_name(target)?, value))
                })
                .collect::<SqlResult<Vec<_>>>()?
                .into_iter()
                .unzip();
            Ok((names, spec::SessionVariableValues::Expressions(values)))
        }
    }
}

fn from_ast_merge_assignment_list(
    assignments: AssignmentList,
) -> SqlResult<Vec<(spec::ObjectName, spec::Expr)>> {
    let assignments = match assignments {
        AssignmentList::Delimited { assignments, .. } => assignments,
        AssignmentList::NotDelimited { assignments } => assignments,
    };
    assignments
        .into_items()
        .map(|assignment| {
            let Assignment { target, value, .. } = assignment;
            Ok((
                from_ast_object_name(target)?,
                expr_with_default_column_values(from_ast_expression(value)?),
            ))
        })
        .collect()
}

fn from_ast_alter_table_operation(
    operation: AlterTableOperation,
) -> SqlResult<spec::AlterTableOperation> {
    match operation {
        AlterTableOperation::CreateSnapshotReference {
            action,
            kind,
            if_not_exists,
            name,
            version,
            retain,
            retention,
        } => {
            use lakeserve_sql_parser::ast::statement::{
                ReferenceSnapshotRetention, SnapshotReferenceCreateAction,
            };
            use spec::SnapshotReferenceCreateMode as Mode;
            let mode = match (action, if_not_exists.is_some()) {
                (SnapshotReferenceCreateAction::Create(_, None), false) => Mode::Create,
                (SnapshotReferenceCreateAction::Create(_, None), true) => Mode::CreateIfNotExists,
                (SnapshotReferenceCreateAction::Create(_, Some(_)), false) => Mode::CreateOrReplace,
                (SnapshotReferenceCreateAction::Replace(_), false) => Mode::Replace,
                _ => {
                    return Err(SqlError::invalid(
                        "IF NOT EXISTS cannot be combined with REPLACE",
                    ));
                }
            };
            let kind = from_ast_snapshot_reference_kind(kind);
            if kind == spec::SnapshotReferenceType::Tag && retention.is_some() {
                return Err(SqlError::invalid(
                    "Snapshot retention is only supported for branches",
                ));
            }
            let (min_snapshots_to_keep, max_snapshot_age_ms) = match retention
                .map(|(_, _, _, value)| value)
            {
                Some(ReferenceSnapshotRetention::Count(value, _, age)) => (
                    Some(
                        i32::try_from(value.value)
                            .map_err(|_| SqlError::invalid("Invalid snapshot retention count"))?,
                    ),
                    age.map(from_ast_reference_duration).transpose()?,
                ),
                Some(ReferenceSnapshotRetention::Age(age)) => {
                    (None, Some(from_ast_reference_duration(age)?))
                }
                None => (None, None),
            };
            Ok(spec::AlterTableOperation::AlterSnapshotReference {
                operation: spec::SnapshotReferenceOperation::Create {
                    name: name.value,
                    kind,
                    mode,
                    snapshot_id: version.map(|(_, _, _, value)| value.value),
                    max_ref_age_ms: retain
                        .map(|(_, age)| from_ast_reference_duration(age))
                        .transpose()?,
                    min_snapshots_to_keep,
                    max_snapshot_age_ms,
                },
            })
        }
        AlterTableOperation::DropSnapshotReference {
            kind,
            if_exists,
            name,
            ..
        } => Ok(spec::AlterTableOperation::AlterSnapshotReference {
            operation: spec::SnapshotReferenceOperation::Drop {
                name: name.value,
                kind: from_ast_snapshot_reference_kind(kind),
                if_exists: if_exists.is_some(),
            },
        }),
        AlterTableOperation::SetIdentifierFields { names, .. } => {
            Ok(spec::AlterTableOperation::AlterIdentifierFields {
                names: names
                    .into_items()
                    .map(from_ast_object_name)
                    .collect::<SqlResult<_>>()?,
                drop: false,
            })
        }
        AlterTableOperation::DropIdentifierFields { names, .. } => {
            Ok(spec::AlterTableOperation::AlterIdentifierFields {
                names: names
                    .into_items()
                    .map(from_ast_object_name)
                    .collect::<SqlResult<_>>()?,
                drop: true,
            })
        }
        AlterTableOperation::AddPartitionField {
            transform, name, ..
        } => Ok(spec::AlterTableOperation::AlterPartitionSpec {
            add: Some((
                from_ast_expression(transform)?,
                name.map(|(_, name)| name.value),
            )),
            drop: None,
        }),
        AlterTableOperation::DropPartitionField { transform, .. } => {
            Ok(spec::AlterTableOperation::AlterPartitionSpec {
                add: None,
                drop: Some(from_ast_expression(transform)?),
            })
        }
        AlterTableOperation::ReplacePartitionField { old, new, name, .. } => {
            Ok(spec::AlterTableOperation::AlterPartitionSpec {
                add: Some((from_ast_expression(*new)?, name.map(|(_, name)| name.value))),
                drop: Some(from_ast_expression(old)?),
            })
        }
        AlterTableOperation::Write { specifications, .. } => {
            use lakeserve_sql_parser::ast::statement::{TableWriteOrderList, TableWriteSpec};
            let mut distributed = false;
            let mut order = None;
            let mut distribution = None;
            for specification in specifications {
                match specification {
                    TableWriteSpec::Distributed { .. } => {
                        if distributed {
                            return Err(SqlError::invalid("Duplicate write distribution clause"));
                        }
                        distributed = true;
                    }
                    TableWriteSpec::Ordered {
                        locally, columns, ..
                    } => {
                        if order.is_some() {
                            return Err(SqlError::invalid("Duplicate write ordering clause"));
                        }
                        let columns = match columns {
                            TableWriteOrderList::Delimited { columns, .. }
                            | TableWriteOrderList::NotDelimited { columns } => columns,
                        };
                        order = Some(
                            columns
                                .into_items()
                                .map(crate::expression::from_ast_order_by)
                                .collect::<SqlResult<Vec<_>>>()?,
                        );
                        distribution = locally.is_none().then(|| "range".to_string());
                    }
                    TableWriteSpec::Unordered(_) => {
                        if order.is_some() {
                            return Err(SqlError::invalid("Duplicate write ordering clause"));
                        }
                        order = Some(vec![]);
                        distribution = Some("none".to_string());
                    }
                }
            }
            if !distributed && order.is_none() {
                return Err(SqlError::invalid(
                    "Missing write ordering or distribution clause",
                ));
            }
            if distributed {
                distribution = Some("hash".into());
            }
            Ok(spec::AlterTableOperation::SetWriteOrder {
                order: order.unwrap_or_default(),
                distribution,
            })
        }
        AlterTableOperation::SetTableProperties { properties, .. } => {
            let properties = from_ast_property_list(properties)?;
            Ok(spec::AlterTableOperation::SetTableProperties { properties })
        }
        AlterTableOperation::DefaultCollation { name, .. } => {
            Ok(spec::AlterTableOperation::SetTableProperties {
                properties: vec![(COLLATION_PROPERTY.to_string(), name.value)],
            })
        }
        // Spark ignores a property that the table does not have also without `IF EXISTS`.
        AlterTableOperation::UnsetTableProperties { properties, .. } => {
            let keys = from_ast_property_key_list(properties)?;
            Ok(spec::AlterTableOperation::UnsetTableProperties { keys })
        }
        AlterTableOperation::AlterColumn {
            name,
            operation: AlterColumnOperation::Type(_, data_type),
            ..
        } => Ok(spec::AlterTableOperation::AlterColumns {
            changes: vec![spec::ColumnChange::Type {
                path: from_ast_object_name(name)?.into(),
                data_type: from_ast_data_type(data_type)?,
            }],
        }),
        AlterTableOperation::AlterColumn {
            name,
            operation: AlterColumnOperation::SetDefault(_, _, expr),
            ..
        } => Ok(spec::AlterTableOperation::AlterColumnDefault {
            name: from_ast_object_name(name)?,
            default: Some(expr.text().trim().to_string()),
        }),
        AlterTableOperation::AlterColumn {
            name,
            operation: AlterColumnOperation::DropDefault(_, _),
            ..
        } => Ok(spec::AlterTableOperation::AlterColumnDefault {
            name: from_ast_object_name(name)?,
            default: None,
        }),
        AlterTableOperation::AddConstraint {
            name, expression, ..
        } => {
            let source = expression.text().trim().to_string();
            Ok(spec::AlterTableOperation::AddCheckConstraint {
                name: name.value.into(),
                expression: spec::ExprWithSource {
                    expr: from_ast_expression(expression)?,
                    source: Some(source),
                },
            })
        }
        AlterTableOperation::DropConstraint {
            name, if_exists, ..
        } => Ok(spec::AlterTableOperation::DropCheckConstraint {
            name: name.value.into(),
            if_exists: if_exists.is_some(),
        }),
        AlterTableOperation::RenameTable { name, .. } => {
            Ok(spec::AlterTableOperation::RenameTable {
                name: from_ast_object_name(name)?,
            })
        }
        AlterTableOperation::SetLocation {
            partition, value, ..
        } => {
            if partition.is_some() {
                return Err(SqlError::unsupported("ALTER TABLE PARTITION SET LOCATION"));
            }
            Ok(spec::AlterTableOperation::SetLocation {
                location: from_ast_string(value)?,
            })
        }
        AlterTableOperation::RenamePartition { .. }
        | AlterTableOperation::AddPartitions { .. }
        | AlterTableOperation::DropPartitions { .. }
        | AlterTableOperation::SetFileFormat { .. }
        | AlterTableOperation::RecoverPartitions { .. } => Ok(spec::AlterTableOperation::Unknown),
        AlterTableOperation::RenameColumn { old, new, .. } => {
            let names: Vec<String> = from_ast_object_name(new)?.into();
            let [name] = names.as_slice() else {
                return Err(SqlError::invalid(
                    "RENAME COLUMN requires a single new name",
                ));
            };
            Ok(spec::AlterTableOperation::AlterColumns {
                changes: vec![spec::ColumnChange::Rename {
                    path: from_ast_object_name(old)?.into(),
                    name: name.clone(),
                }],
            })
        }
        AlterTableOperation::DropColumns {
            names, if_exists, ..
        } => {
            let columns = match names {
                ColumnDropList::Delimited { columns, .. }
                | ColumnDropList::NotDelimited { columns } => columns,
            };
            let changes = columns
                .into_items()
                .map(|name| {
                    Ok(spec::ColumnChange::Drop {
                        path: from_ast_object_name(name)?.into(),
                        if_exists: if_exists.is_some(),
                    })
                })
                .collect::<SqlResult<Vec<_>>>()?;
            Ok(spec::AlterTableOperation::AlterColumns { changes })
        }
        AlterTableOperation::AlterColumn {
            name, operation, ..
        } => {
            let path = from_ast_object_name(name)?.into();
            let change = match operation {
                AlterColumnOperation::Comment(_, value) => spec::ColumnChange::Comment {
                    path,
                    comment: Some(from_ast_string(value)?),
                },
                AlterColumnOperation::SetNotNull(..) => spec::ColumnChange::Nullability {
                    path,
                    nullable: false,
                },
                AlterColumnOperation::DropNotNull(..) => spec::ColumnChange::Nullability {
                    path,
                    nullable: true,
                },
                AlterColumnOperation::Position(position) => spec::ColumnChange::Position {
                    path,
                    position: from_ast_column_position(position)?,
                },
                _ => return Err(SqlError::invalid("Unexpected ALTER COLUMN operation")),
            };
            Ok(spec::AlterTableOperation::AlterColumns {
                changes: vec![change],
            })
        }
        AlterTableOperation::ChangeColumn {
            name,
            new_name,
            data_type,
            options,
            ..
        } => {
            let path: Vec<String> = from_ast_object_name(name)?.into();
            let data_type = from_ast_data_type(data_type)?;
            let options: ColumnAlterationOptions = options.try_into()?;
            if path.last() != Some(&new_name.value) {
                return Err(SqlError::invalid(
                    "Renaming column is not supported in Hive-style ALTER COLUMN, please run RENAME COLUMN instead.",
                ));
            }
            if options.not_null {
                return Err(SqlError::invalid(
                    "NOT NULL is not supported in Hive-style ALTER COLUMN, please run ALTER COLUMN ... SET/DROP NOT NULL instead.",
                ));
            }
            if options.default.is_some() {
                return Err(SqlError::invalid(
                    "DEFAULT is not supported in Hive-style ALTER COLUMN, please run ALTER COLUMN ... SET DEFAULT instead.",
                ));
            }
            let mut changes = vec![spec::ColumnChange::Type {
                path: path.clone(),
                data_type,
            }];
            if let Some(comment) = options.comment {
                changes.push(spec::ColumnChange::Comment {
                    path: path.clone(),
                    comment: Some(from_ast_string(comment)?),
                });
            }
            if let Some(position) = options.position {
                changes.push(spec::ColumnChange::Position {
                    path,
                    position: from_ast_column_position(position)?,
                });
            }
            Ok(spec::AlterTableOperation::AlterColumns { changes })
        }
        AlterTableOperation::AddColumns { items, .. } => {
            Ok(spec::AlterTableOperation::AlterColumns {
                changes: from_ast_column_alteration_list(items)?,
            })
        }
        AlterTableOperation::ReplaceColumns { items, .. } => {
            let columns = from_ast_column_alteration_list(items)?;
            for column in &columns {
                if let spec::ColumnChange::Add {
                    path,
                    nullable,
                    position,
                    ..
                } = column
                {
                    let unsupported = if path.len() > 1 {
                        Some("Replacing with a nested column")
                    } else if !nullable {
                        Some("NOT NULL")
                    } else if position.is_some() {
                        Some("Column position")
                    } else {
                        None
                    };
                    if let Some(operation) = unsupported {
                        return Err(SqlError::invalid(format!(
                            "[_LEGACY_ERROR_TEMP_0034] Operation not allowed: {operation} is not supported in Hive-style REPLACE COLUMNS."
                        )));
                    }
                }
            }
            Ok(spec::AlterTableOperation::ReplaceColumns { columns })
        }
    }
}

fn from_ast_snapshot_reference_kind(
    kind: lakeserve_sql_parser::ast::statement::SnapshotReferenceKind,
) -> spec::SnapshotReferenceType {
    use lakeserve_sql_parser::ast::statement::SnapshotReferenceKind;
    match kind {
        SnapshotReferenceKind::Branch(_) => spec::SnapshotReferenceType::Branch,
        SnapshotReferenceKind::Tag(_) => spec::SnapshotReferenceType::Tag,
    }
}

fn from_ast_reference_duration(
    duration: lakeserve_sql_parser::ast::statement::ReferenceDuration,
) -> SqlResult<i64> {
    use lakeserve_sql_parser::ast::statement::ReferenceTimeUnit;
    let multiplier = match duration.unit {
        ReferenceTimeUnit::Days(_) => 86_400_000,
        ReferenceTimeUnit::Hours(_) => 3_600_000,
        ReferenceTimeUnit::Minutes(_) => 60_000,
    };
    duration
        .value
        .value
        .checked_mul(multiplier)
        .ok_or_else(|| SqlError::invalid("Snapshot retention duration is out of range"))
}

fn from_ast_alter_view_operation(
    operation: AlterViewOperation,
) -> SqlResult<spec::AlterViewOperation> {
    Ok(match operation {
        AlterViewOperation::RenameView {
            rename: _,
            to: _,
            name,
        } => spec::AlterViewOperation::Rename {
            name: from_ast_object_name(name)?,
        },
        AlterViewOperation::SetViewProperties {
            set: _,
            table_properties: _,
            properties,
        } => spec::AlterViewOperation::SetProperties {
            properties: from_ast_property_list(properties)?,
        },
        // Spark ignores a key that is not set, with or without `IF EXISTS`.
        AlterViewOperation::UnsetViewProperties {
            unset: _,
            table_properties: _,
            if_exists: _,
            properties,
        } => spec::AlterViewOperation::UnsetProperties {
            keys: from_ast_property_key_list(properties)?,
        },
        AlterViewOperation::SetSchemaMode(_, _, mode) => spec::AlterViewOperation::SetSchemaMode {
            mode: from_ast_view_schema_mode(mode),
        },
        AlterViewOperation::Query(
            _,
            SourceQuery {
                item: query,
                source,
            },
        ) => spec::AlterViewOperation::Query {
            definition: source,
            input: Box::new(from_ast_query(query)?),
        },
    })
}

fn from_ast_view_schema_mode(mode: ViewSchemaMode) -> spec::ViewSchemaMode {
    match mode {
        ViewSchemaMode::Binding(_) => spec::ViewSchemaMode::Binding,
        ViewSchemaMode::Compensation(_) => spec::ViewSchemaMode::Compensation,
        ViewSchemaMode::TypeEvolution(..) => spec::ViewSchemaMode::TypeEvolution,
        ViewSchemaMode::Evolution(_) => spec::ViewSchemaMode::Evolution,
    }
}

fn temporary_view_name(name: spec::ObjectName) -> SqlResult<spec::Identifier> {
    let mut name: Vec<String> = name.into();
    match (name.pop(), name.is_empty()) {
        (Some(x), true) => Ok(spec::Identifier::from(x)),
        _ => Err(SqlError::invalid(
            "expected a single identifier for temporary view name",
        )),
    }
}
