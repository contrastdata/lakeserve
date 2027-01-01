use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion_common::{Column, DFSchema, Result, ScalarValue};
use datafusion_expr::{
    BinaryExpr, Expr, Extension, LogicalPlan, LogicalPlanBuilder, Operator, UNNAMED_TABLE, col, lit,
};
use lakeserve_catalog::error::CatalogError;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::error_condition::quoted_name;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{
    PartitionTransform, TableColumnStatus, TableKind, TemporaryViewSource,
};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::literal::LiteralEvaluator;
use lakeserve_common_datafusion::rename::logical_plan::rename_logical_plan;
use lakeserve_common_datafusion::unresolved_column::unresolved_column_message;
use lakeserve_function::scalar::spark_cast::SparkCastMode;
use lakeserve_logical_plan::barrier::BarrierNode;
use lakeserve_source::append::ProducerCheckpoint;
use lakeserve_source::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use lakeserve_source::lakesource::LakeSource;
use uuid::Uuid;

use crate::error::{PlanError, PlanResult};
use crate::resolver::command::partitions::{duplicate_partition_column, partitions_not_found};
use crate::resolver::command::write::{
    TableInfo, WriteColumnMatch, WriteMode, WritePlanBuilder, WriteTarget, table_not_found,
};
use crate::resolver::state::PlanResolverState;
use crate::resolver::{AppendSchema, PlanResolver};

/// The partitions that an `INSERT` names with values.
pub(super) struct StaticPartition {
    /// Holds for the rows in them.
    pub condition: Expr,
    /// Whether the statement gives every partition column a value, and so names one partition.
    pub whole: bool,
}

impl PlanResolver<'_> {
    /// Resolves inserts that run one after the other. Each reads its source as it was before the
    /// first.
    pub(super) async fn resolve_command_multi_insert(
        &self,
        inserts: Vec<spec::CommandNode>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut plans = vec![];
        for insert in inserts {
            let insert = self.resolve_command_plan(spec::CommandPlan::new(insert), state);
            plans.push(Box::pin(insert).await?);
        }
        // The first is the outermost, so that no insert starts before the one ahead of it is done.
        plans
            .into_iter()
            .rev()
            .reduce(|later, insert| {
                LogicalPlan::Extension(Extension {
                    node: Arc::new(BarrierNode::new(vec![Arc::new(insert)], Arc::new(later))),
                })
            })
            .ok_or_else(|| PlanError::internal("multi-insert without an insert"))
    }

    pub(super) async fn resolve_command_insert_overwrite_directory(
        &self,
        input: spec::QueryPlan,
        // `local` is ignored since the object store is inferred from the URL scheme in
        // `location`.
        _local: bool,
        location: Option<String>,
        file_format: Option<spec::TableFileFormat>,
        row_format: Option<spec::TableRowFormat>,
        options: Vec<(String, String)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let Some(location) = location else {
            return Err(PlanError::invalid(
                "missing location for INSERT OVERWRITE DIRECTORY",
            ));
        };
        if row_format.is_some() {
            return Err(PlanError::todo("row format for INSERT OVERWRITE DIRECTORY"));
        }
        let format = match file_format {
            Some(spec::TableFileFormat::General { format }) => format,
            Some(spec::TableFileFormat::Table { .. }) => {
                return Err(PlanError::todo(
                    "table file format for INSERT OVERWRITE DIRECTORY",
                ));
            }
            None => {
                return Err(PlanError::invalid(
                    "missing file format for INSERT OVERWRITE DIRECTORY",
                ));
            }
        };
        let builder = WritePlanBuilder::new()
            .with_sql_insert()
            .with_mode(WriteMode::Replace {
                error_if_absent: false,
            })
            .with_target(WriteTarget::DataSource)
            .with_format(format)
            .with_options(options)
            .with_options(vec![("path".to_string(), location)]);
        let input = self.resolve_write_input(input, state).await?;
        self.resolve_write_with_builder(input, builder, state).await
    }

    pub(super) async fn resolve_command_insert_into(
        &self,
        input: spec::QueryPlan,
        table: spec::ObjectName,
        mode: spec::InsertMode,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        if_not_exists: bool,
        options: Vec<(String, String)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::InsertMode;

        if if_not_exists {
            check_insert_if_not_exists(&mode, &partition)?;
        }

        // Only BY NAME matches the query's column names. The other modes match columns by
        // position, which allows a query with duplicate column names.
        let input = if matches!(
            mode,
            InsertMode::InsertByName { .. } | InsertMode::Replace { by_name: true, .. }
        ) {
            self.resolve_write_input(input, state).await?
        } else {
            self.resolve_query_plan(input, state).await?
        };

        let (mode, column_match) = match mode {
            InsertMode::InsertByPosition { overwrite } => (
                Self::insert_write_mode(overwrite),
                WriteColumnMatch::ByPosition,
            ),
            InsertMode::InsertByName { overwrite } => {
                (Self::insert_write_mode(overwrite), WriteColumnMatch::ByName)
            }
            InsertMode::InsertByColumns { columns, overwrite } => (
                Self::insert_write_mode(overwrite),
                WriteColumnMatch::ByColumns { columns },
            ),
            InsertMode::Replace { condition, by_name } => (
                WriteMode::TruncateIf { condition },
                match by_name {
                    true => WriteColumnMatch::ByName,
                    false => WriteColumnMatch::ByPosition,
                },
            ),
        };

        // A temporary view created with `USING` is backed by a data source.
        // `INSERT INTO/OVERWRITE` writes to the same location, as Spark treats it as a table.
        if let Some((mut source, columns)) = self
            .resolve_temporary_view_insert_target(&table, !partition.is_empty())
            .await?
        {
            source.options.extend(options);
            return self
                .resolve_insert_into_temporary_view(
                    input,
                    &table,
                    source,
                    columns,
                    mode,
                    column_match,
                    state,
                )
                .await;
        }

        let builder = WritePlanBuilder::new()
            .with_sql_insert()
            .with_mode(mode)
            .with_insert_partition(partition)
            .unless_partition_exists(if_not_exists)
            .with_options(options)
            .with_target(WriteTarget::Table {
                table,
                column_match,
            });
        self.resolve_write_with_builder(input, builder, state).await
    }

    /// The schema to decode a request against and the identity to pin on its append.
    pub async fn append_schema(&self, table: &[String]) -> PlanResult<Option<AppendSchema>> {
        let table = spec::ObjectName::from(table.iter().map(String::as_str));
        let Some(info) = self.resolve_table_info(&table).await? else {
            return Err(table_not_found(&table));
        };
        let Some((lakehouse_table, version)) = info
            .lakehouse_table
            .and_then(|context| context.schema_version.map(|version| (context, version)))
        else {
            return Ok(None);
        };
        let fields = info
            .columns
            .iter()
            .map(|c| c.field().with_nullable(true))
            .collect::<Vec<_>>();
        Ok(Some(AppendSchema {
            version,
            schema: Arc::new(Schema::new(fields)),
            properties: info.properties,
            format: info.format,
            location: info.location,
            lakehouse_table,
        }))
    }

    /// The source of `target`'s format.
    pub fn append_source(&self, target: &AppendSchema) -> Result<Arc<dyn LakeSource>> {
        self.ctx
            .extension::<DataSourceRegistry>()?
            .get_lake_source(&target.format)
    }

    /// The last batch that `producer` committed to `target`.
    pub async fn producer_checkpoint(
        &self,
        target: &AppendSchema,
        producer: Uuid,
    ) -> Result<Option<ProducerCheckpoint>> {
        let info = SourceInfo {
            paths: target.location.iter().cloned().collect(),
            lakehouse_table: Some(target.lakehouse_table.clone()),
            schema: None,
            constraints: Default::default(),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            options: vec![OptionLayer::TablePropertyList {
                items: target.properties.clone(),
            }],
            settings: self.read_settings(),
        };
        self.append_source(target)?
            .producer_checkpoint(&self.ctx.state(), info, producer)
            .await
    }

    /// The plan that appends `batches`, rows of `schema`, to `table`, matching the table's
    /// columns by name and casting to their types as `INSERT BY NAME` does.
    pub async fn resolve_append(
        &self,
        table: &[String],
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> PlanResult<LogicalPlan> {
        let mut state = PlanResolverState::new();
        let provider = Arc::new(MemTable::try_new(schema, vec![batches])?);
        let input = self.resolve_table_provider_with_rename(
            provider,
            UNNAMED_TABLE,
            None,
            vec![],
            None,
            &mut state,
        )?;
        let fields = Self::get_field_names(input.schema(), &state)?;
        let input = rename_logical_plan(input, &fields)?;
        let builder = WritePlanBuilder::new()
            .with_mode(WriteMode::Append {
                error_if_absent: true,
            })
            .with_target(WriteTarget::Table {
                table: spec::ObjectName::from(table.iter().map(String::as_str)),
                column_match: WriteColumnMatch::ByName,
            });
        self.resolve_write_with_builder(input, builder, &mut state)
            .await
    }

    /// The value that a `PARTITION` clause gives for a column of type `data_type`. Spark makes
    /// every such value a string first.
    pub(super) async fn partition_value(
        &self,
        value: spec::Expr,
        data_type: &DataType,
        state: &mut PlanResolverState,
    ) -> PlanResult<ScalarValue> {
        if !is_partition_literal(&value) {
            return Err(PlanError::invalid("PARTITION values must be literals"));
        }
        let schema = Arc::new(DFSchema::empty());
        let value = self.resolve_expression(value, &schema, state).await?;
        let to = |data_type| Field::new("value", data_type, true);
        let mode = SparkCastMode::Fail;
        let value = self.cast_value(value, &to(DataType::Utf8), mode, &schema)?;
        let value = self.cast_value(value, &to(data_type.clone()), mode, &schema)?;
        Ok(LiteralEvaluator::new().evaluate(&value)?)
    }

    pub(super) async fn rewrite_insert_partition(
        &self,
        input: LogicalPlan,
        mut column_match: WriteColumnMatch,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        info: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<(LogicalPlan, WriteColumnMatch, Option<StaticPartition>)> {
        if partition.is_empty() {
            return Ok((input, column_match, None));
        }
        let mut seen = Vec::new();
        let mut static_values = Vec::new();
        for (name, value) in partition {
            let name = name.as_ref();
            if seen
                .iter()
                .any(|previous: &String| self.write_names_equal(previous, name))
            {
                return Err(duplicate_partition_column(name));
            }
            seen.push(name.to_string());
            let column = info
                .columns
                .iter()
                .find(|column| {
                    self.write_names_equal(&column.name, name)
                        && info.partition_by.iter().any(|field| {
                            field.column == column.name
                                && matches!(
                                    field.transform,
                                    None | Some(PartitionTransform::Identity)
                                )
                        })
                })
                .ok_or_else(|| {
                    if info.format.eq_ignore_ascii_case("iceberg") {
                        let name = quoted_name(&[name]);
                        PlanError::condition("NON_PARTITION_COLUMN", &[("columnName", &name)])
                    } else {
                        partitions_not_found(&quoted_name(&[name]), &info.name)
                    }
                })?;
            let Some(value) = value else {
                continue;
            };
            let value = self
                .partition_value(value, &column.data_type, state)
                .await?;
            static_values.push((column.name.clone(), value));
        }
        let input_names = match &mut column_match {
            WriteColumnMatch::ByPosition => None,
            WriteColumnMatch::ByName => Some(Self::input_column_names(&input, state)),
            WriteColumnMatch::ByColumns { columns } => {
                if columns.len() != input.schema().fields().len() {
                    return Err(Self::arity_mismatch(
                        info,
                        columns
                            .iter()
                            .map(|name| name.as_ref().to_string())
                            .collect(),
                        &input,
                        state,
                    ));
                }
                Some(
                    columns
                        .iter()
                        .map(|name| name.as_ref().to_string())
                        .collect(),
                )
            }
        };
        if let Some(names) = &input_names {
            for (name, _) in &static_values {
                if names
                    .iter()
                    .any(|input_name| self.write_names_equal(input_name, name))
                {
                    return Err(PlanError::analysis(format!(
                        "static partition column {name} is also specified in the input columns"
                    )));
                }
            }
        }
        let Some(condition) = has_partition_values(&static_values) else {
            return Ok((input, column_match, None));
        };
        let whole = static_values.len() == info.partition_by.len();
        let expressions = if matches!(column_match, WriteColumnMatch::ByPosition) {
            let mut input_columns = input.schema().columns().into_iter();
            let mut expressions = Vec::new();
            for column in &info.columns {
                if let Some((name, value)) =
                    static_values.iter().find(|(name, _)| *name == column.name)
                {
                    let name = state.register_field_name(name.clone());
                    expressions.push(lit(value.clone()).alias(name));
                } else if let Some(column) = input_columns.next() {
                    expressions.push(col(column));
                }
            }
            expressions.extend(input_columns.map(col));
            expressions
        } else {
            let mut expressions = input
                .schema()
                .columns()
                .into_iter()
                .map(col)
                .collect::<Vec<_>>();
            for (name, value) in static_values {
                let alias = if let WriteColumnMatch::ByColumns { columns } = &mut column_match {
                    columns.push(name.clone().into());
                    state.register_field_name(name)
                } else {
                    name
                };
                expressions.push(lit(value).alias(alias));
            }
            expressions
        };
        let input = LogicalPlanBuilder::new(input)
            .project(expressions)?
            .build()?;
        let partition = StaticPartition { condition, whole };
        Ok((input, column_match, Some(partition)))
    }

    /// Maps the `OVERWRITE` flag of an `INSERT` statement to the write mode for
    /// a target that is required to already exist.
    fn insert_write_mode(overwrite: bool) -> WriteMode {
        if overwrite {
            WriteMode::Truncate
        } else {
            WriteMode::Append {
                error_if_absent: true,
            }
        }
    }

    /// Resolves the data source backing an `INSERT` target when the target is a
    /// (global) temporary view created with `USING`. Returns `None` when the
    /// target is not such a view, so the caller falls back to the table path.
    async fn resolve_temporary_view_insert_target(
        &self,
        table: &spec::ObjectName,
        has_partition_clause: bool,
    ) -> PlanResult<Option<(TemporaryViewSource, Vec<TableColumnStatus>)>> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let status = match manager.get_table_or_view(table.parts()).await {
            Ok(status) => status,
            Err(CatalogError::NotFound(_, _)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match status.kind.clone() {
            TableKind::TemporaryView {
                source, columns, ..
            }
            | TableKind::GlobalTemporaryView {
                source, columns, ..
            } => {
                if has_partition_clause {
                    return Err(PlanError::unsupported(
                        "PARTITION for writes to temporary views",
                    ));
                }
                match source {
                    Some(source) => Ok(Some((source, columns))),
                    None => Err(CatalogError::expect_table("INSERT", &status, false).into()),
                }
            }
            TableKind::View { .. } => {
                Err(CatalogError::expect_table("INSERT", &status, false).into())
            }
            _ => Ok(None),
        }
    }

    /// `column_match` with the columns of a list named as those of the table are.
    pub(super) fn resolve_column_list(
        &self,
        column_match: WriteColumnMatch,
        info: &TableInfo,
    ) -> PlanResult<WriteColumnMatch> {
        let WriteColumnMatch::ByColumns { columns: list } = column_match else {
            return Ok(column_match);
        };
        let mut columns: Vec<spec::Identifier> = Vec::with_capacity(list.len());
        for name in list {
            let found = info
                .columns
                .iter()
                .find(|column| self.write_names_equal(&column.name, name.as_ref()));
            let Some(column) = found else {
                let names = info.columns.iter().map(|column| vec![column.name.clone()]);
                let message = unresolved_column_message(&[name], names.collect());
                return Err(PlanError::analysis(message));
            };
            if columns.iter().any(|other| other.as_ref() == column.name) {
                let name = quoted_name(&[&column.name]);
                return Err(PlanError::condition(
                    "COLUMN_ALREADY_EXISTS",
                    &[("columnName", &name)],
                ));
            }
            columns.push(column.name.clone().into());
        }
        Ok(WriteColumnMatch::ByColumns { columns })
    }

    /// Builds the write plan for `INSERT` into a data source temporary view.
    /// The input columns are first conformed to the view schema (so the written
    /// files carry the view's column names and types), then written to the data
    /// source location carried in the view options.
    async fn resolve_insert_into_temporary_view(
        &self,
        input: LogicalPlan,
        table: &spec::ObjectName,
        source: TemporaryViewSource,
        columns: Vec<TableColumnStatus>,
        mode: WriteMode,
        column_match: WriteColumnMatch,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let TemporaryViewSource { format, options } = source;
        let info = TableInfo {
            name: quoted_name(table.parts()),
            lakehouse_table: None,
            columns,
            default_values: Default::default(),
            location: None,
            format: format.clone(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            properties: vec![],
        };
        let column_match = self.resolve_column_list(column_match, &info)?;
        let input = self
            .rewrite_write_input(input, column_match, &info, state)
            .await?;
        let builder = WritePlanBuilder::new()
            .with_sql_insert()
            .with_mode(mode)
            .with_target(WriteTarget::DataSource)
            .with_format(format)
            .with_options(options);
        self.resolve_write_with_builder(input, builder, state).await
    }
}

/// Checks that `INSERT ... IF NOT EXISTS` names one partition to write, as Spark's parser does.
fn check_insert_if_not_exists(
    mode: &spec::InsertMode,
    partition: &[(spec::Identifier, Option<spec::Expr>)],
) -> PlanResult<()> {
    use spec::InsertMode;

    let overwrite = match mode {
        InsertMode::InsertByPosition { overwrite }
        | InsertMode::InsertByName { overwrite }
        | InsertMode::InsertByColumns { overwrite, .. } => *overwrite,
        InsertMode::Replace { .. } => false,
    };
    if !overwrite {
        return Err(PlanError::invalid(
            "[INVALID_STATEMENT_OR_CLAUSE] The statement or clause: INSERT INTO ... IF NOT EXISTS \
             is not valid. SQLSTATE: 42601",
        ));
    }
    let dynamic = partition.iter().filter(|(_, value)| value.is_none());
    let dynamic = dynamic.map(|(name, _)| name.as_ref()).collect::<Vec<_>>();
    if !dynamic.is_empty() || partition.is_empty() {
        return Err(PlanError::invalid(format!(
            "Operation not allowed: IF NOT EXISTS with dynamic partitions: {}",
            dynamic.join(", ")
        )));
    }
    Ok(())
}

/// Whether the partition columns have `values`; `None` without any.
pub(super) fn has_partition_values(values: &[(String, ScalarValue)]) -> Option<Expr> {
    values
        .iter()
        .map(|(name, value)| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col(Column::from_name(name))),
                Operator::IsNotDistinctFrom,
                Box::new(lit(value.clone())),
            ))
        })
        .reduce(Expr::and)
}

fn is_partition_literal(value: &spec::Expr) -> bool {
    match value {
        spec::Expr::Literal(_)
        | spec::Expr::UnresolvedDate { .. }
        | spec::Expr::UnresolvedTimestamp { .. }
        | spec::Expr::UnresolvedTime { .. } => true,
        spec::Expr::UnresolvedFunction(function) => {
            matches!(function.function_name.parts(), [name] if matches!(name.as_ref(), "+" | "-"))
                && matches!(function.arguments.as_slice(), [spec::Expr::Literal(_)])
                && function.named_arguments.is_empty()
                && !function.is_user_defined_function
        }
        _ => false,
    }
}
