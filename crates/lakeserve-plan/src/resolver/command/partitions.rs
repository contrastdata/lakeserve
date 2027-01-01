//! Statements over the partitions of a table that has a directory for each: `SHOW PARTITIONS`,
//! those that make the directories' partitions the table's, and those that drop, empty or rename
//! partitions.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, ScalarValue};
use datafusion_expr::{
    EmptyRelation, Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableSource, binary_expr, col,
    lit,
};
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{TableKind, TableStatus};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::DataSourceRegistry;
use lakeserve_source::partition::{DEFAULT_PARTITION, directory_name};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::command::insert::has_partition_values;
use crate::resolver::command::truncate::without_result;
use crate::resolver::command::write::{WriteColumnMatch, WriteMode, WritePlanBuilder, WriteTarget};
use crate::resolver::expression::coercion::cast_implicitly;
use crate::resolver::state::PlanResolverState;

/// A table that has a directory for each of its partitions.
struct PartitionedTable {
    /// What the statement calls it.
    table: spec::ObjectName,
    /// Its whole name, quoted for messages.
    name: String,
    location: Option<String>,
    /// Whether its files are not the catalog's to delete.
    is_external: bool,
    /// The distinct values of its partition columns, with a row for each partition.
    partitions: RecordBatch,
}

impl PartitionedTable {
    fn is_partitioned(&self) -> bool {
        self.partitions.num_columns() > 0
    }

    fn check_partitioned(&self, statement: &str) -> PlanResult<()> {
        if self.is_partitioned() {
            return Ok(());
        }
        Err(PlanError::analysis(format!(
            "[NOT_A_PARTITIONED_TABLE] Operation {statement} is not allowed for {} because it is not a partitioned table.",
            self.name
        )))
    }

    /// Refuses `values` that do not name one partition.
    fn check_whole(&self, values: &[(String, ScalarValue)]) -> PlanResult<()> {
        let schema = self.partitions.schema();
        if values.len() == schema.fields().len() {
            return Ok(());
        }
        let given = (values.iter().map(|(name, _)| name.as_str())).collect::<Vec<_>>();
        let columns =
            (schema.fields().iter().map(|field| field.name().as_str())).collect::<Vec<_>>();
        Err(PlanError::analysis(format!(
            "Partition spec is invalid. The spec ({}) must match the partition spec ({}) defined in table '{}'.",
            given.join(", "),
            columns.join(", "),
            self.name
        )))
    }

    /// Refuses a statement that deletes files of a table whose files are not the catalog's. Spark
    /// forgets partitions of such a table and keeps their files, but here the files are what
    /// makes the partitions.
    fn check_managed(&self, statement: &str) -> PlanResult<()> {
        if !self.is_external {
            return Ok(());
        }
        Err(PlanError::unsupported(format!(
            "[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: {statement} of the external table {}: its partitions are the directories that hold files, and the files of an external table are not deleted. Delete the directory instead, and run REFRESH TABLE.",
            self.name
        )))
    }
}

impl PlanResolver<'_> {
    /// The partitions of a table by the names of their directories, such as `p=1/q=a`, in the
    /// order of these names. Spark lists those that its catalog knows. Here a table has the
    /// partitions that it has directories with files for.
    pub(super) async fn resolve_command_show_partitions(
        &self,
        table: spec::ObjectName,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let table = self
            .partitioned_table(table, "SHOW PARTITIONS", state)
            .await?;
        if !table.is_partitioned() {
            return Err(PlanError::analysis(format!(
                "[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY] The partition command is invalid. Table {} is not partitioned.",
                table.name
            )));
        }
        let values = self.partition_values(&table, partition, state).await?;
        let partitions = self.partitions_with(&table.partitions, &values)?;
        let mut names = self.directory_names(&partitions)?;
        names.sort_unstable();
        names.dedup();
        self.strings_plan([("partition", names.into_iter().map(Some).collect())])
    }

    /// The names of the directories of `partitions`, such as `p=1/q=a`.
    fn directory_names(&self, partitions: &RecordBatch) -> PlanResult<Vec<String>> {
        let texts = self.partition_texts(partitions)?;
        let names = (0..partitions.num_rows()).map(|row| {
            (texts.iter())
                .map(|(name, texts)| {
                    let text = texts.is_valid(row).then(|| texts.value(row));
                    directory_name(name, text)
                })
                .collect::<Vec<_>>()
                .join("/")
        });
        Ok(names.collect())
    }

    /// The columns of `partitions` by name, with the texts that directories have for their values.
    fn partition_texts(&self, partitions: &RecordBatch) -> PlanResult<Vec<(String, StringArray)>> {
        let columns = partitions.schema();
        let schema = DFSchema::try_from(Arc::clone(&columns))?;
        columns
            .fields()
            .iter()
            .map(|field| {
                let value = Expr::Column(field.name().as_str().into());
                let text = Field::new("text", DataType::Utf8, true);
                let value = cast_implicitly(value, field, &text, &schema, &self.config)?;
                let texts = self.evaluate(value, &schema, partitions)?;
                Ok((field.name().clone(), texts.as_string::<i32>().clone()))
            })
            .collect()
    }

    /// Makes the partitions that a table has directories for known. They are found when the table
    /// is read, so what is left to do is to forget the files found before.
    pub(super) async fn resolve_command_recover_partitions(
        &self,
        table: spec::ObjectName,
        statement: &str,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let table = self.partitioned_table(table, statement, state).await?;
        table.check_partitioned(statement)?;
        self.resolve_catalog_command(CatalogCommand::RefreshTable {
            table: table.table.into(),
        })
    }

    /// `ALTER TABLE ... PARTITION`.
    pub(super) async fn resolve_command_alter_partitions(
        &self,
        table: spec::ObjectName,
        operation: spec::PartitionOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let statement = match &operation {
            spec::PartitionOperation::Add { .. } => "ALTER TABLE ... ADD PARTITION ...",
            spec::PartitionOperation::Drop { .. } => "ALTER TABLE ... DROP PARTITION ...",
            spec::PartitionOperation::Rename { .. } => "ALTER TABLE ... RENAME TO PARTITION",
        };
        let table = self.partitioned_table(table, statement, state).await?;
        table.check_partitioned(statement)?;
        match operation {
            spec::PartitionOperation::Add { partitions } => {
                self.add_partitions(table, partitions, state).await
            }
            spec::PartitionOperation::Drop {
                partitions,
                if_exists,
            } => {
                table.check_managed(statement)?;
                let mut dropped = vec![];
                for partition in partitions {
                    let values = self.partition_values(&table, partition, state).await?;
                    if self.partitions_with(&table.partitions, &values)?.num_rows() > 0 {
                        dropped.push(values);
                    } else if !if_exists {
                        return Err(self.partition_not_found(&table, &values)?);
                    }
                }
                self.empty_partitions(table, &dropped, state).await
            }
            spec::PartitionOperation::Rename { from, to } => {
                table.check_managed(statement)?;
                self.rename_partition(table, from, to, state).await
            }
        }
    }

    /// A table has the partitions that it has directories with files for, so that there is nothing
    /// to note of new ones: the files found before are forgotten. Partitions that exist are no
    /// error, as they may have been found before the statement.
    async fn add_partitions(
        &self,
        table: PartitionedTable,
        partitions: Vec<(spec::PartitionValues, Option<String>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        for (partition, location) in partitions {
            let values = self.partition_values(&table, partition, state).await?;
            table.check_whole(&values)?;
            let Some(location) = location else {
                continue;
            };
            let directory = self.directory_names(&one_partition(&table, &values)?)?;
            let own = (table.location.iter().zip(&directory)).any(|(table, directory)| {
                let own = format!("{}/{directory}", table.trim_end_matches('/'));
                without_file_scheme(&own) == without_file_scheme(location.trim_end_matches('/'))
            });
            if !own {
                return Err(PlanError::unsupported(format!(
                    "[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: a partition of {} at {location}: partitions are directories of the table, such as {}.",
                    table.name,
                    directory.join("")
                )));
            }
        }
        self.resolve_catalog_command(CatalogCommand::RefreshTable {
            table: table.table.into(),
        })
    }

    /// `TRUNCATE TABLE ... PARTITION`. An emptied partition has no files, and so is the table's no
    /// more; Spark keeps it in the list of partitions.
    pub(super) async fn resolve_command_truncate_partition(
        &self,
        table: spec::ObjectName,
        partition: spec::PartitionValues,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let statement = "TRUNCATE TABLE ... PARTITION";
        let table = self.partitioned_table(table, statement, state).await?;
        if !table.is_partitioned() {
            return Err(PlanError::analysis(format!(
                "Operation not allowed: TRUNCATE TABLE ... PARTITION is not supported for tables that are not partitioned: {}.",
                table.name
            )));
        }
        if table.is_external {
            return Err(PlanError::unsupported(format!(
                "[CANNOT_TRUNCATE_EXTERNAL_TABLE] Operation not allowed: TRUNCATE TABLE on external tables: {}.",
                table.name
            )));
        }
        let values = self.partition_values(&table, partition, state).await?;
        let found = self.partitions_with(&table.partitions, &values)?.num_rows() > 0;
        if !found && table.check_whole(&values).is_ok() {
            return Err(self.partition_not_found(&table, &values)?);
        }
        let emptied = match found {
            true => vec![values],
            false => vec![],
        };
        self.empty_partitions(table, &emptied, state).await
    }

    /// Deletes the files of the partitions that have any of `partitions`.
    async fn empty_partitions(
        &self,
        table: PartitionedTable,
        partitions: &[Vec<(String, ScalarValue)>],
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let condition = (partitions.iter())
            .filter_map(|values| has_partition_values(values))
            .reduce(Expr::or)
            .unwrap_or_else(|| lit(false));
        let info = self.resolve_table_info(&table.table).await?;
        let columns = info.map(|info| info.schema()).unwrap_or(Schema::empty());
        let names = state.register_fields(columns.fields());
        let fields = (columns.fields().iter().zip(names))
            .map(|(field, name)| field.as_ref().clone().with_name(name))
            .collect::<Vec<_>>();
        let nothing = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(Schema::new(fields))?),
        });
        self.replace_partitions(table.table, condition, nothing, vec![], state)
            .await
    }

    async fn rename_partition(
        &self,
        table: PartitionedTable,
        from: spec::PartitionValues,
        to: spec::PartitionValues,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let old = self.partition_values(&table, from, state).await?;
        let new = self.partition_values(&table, to.clone(), state).await?;
        table.check_whole(&old)?;
        table.check_whole(&new)?;
        if self.partitions_with(&table.partitions, &old)?.num_rows() == 0 {
            return Err(self.partition_not_found(&table, &old)?);
        }
        if self.partitions_with(&table.partitions, &new)?.num_rows() > 0 {
            return Err(PlanError::analysis(format!(
                "[PARTITIONS_ALREADY_EXIST] Cannot ADD or RENAME TO partition(s) {} in table {} because they already exist.",
                self.partition_text(&table, &new)?,
                table.name
            )));
        }
        let Some(condition) = has_partition_values(&old) else {
            return Err(PlanError::internal("a partition without values"));
        };
        let read = self.resolve_query_read_named_table(read_of(&table.table), state);
        let rows = read.await?;
        let names = Self::get_field_names(rows.schema(), state)?;
        let (mut of_partition, mut stored) = (vec![], vec![]);
        for (column, name) in rows.schema().columns().into_iter().zip(names) {
            match old.iter().find(|(partition, _)| *partition == name) {
                Some((_, value)) => of_partition.push(binary_expr(
                    col(column),
                    Operator::IsNotDistinctFrom,
                    lit(value.clone()),
                )),
                None => stored.push(col(column)),
            }
        }
        let rows = (of_partition.into_iter())
            .try_fold(LogicalPlanBuilder::new(rows), |rows, condition| {
                rows.filter(condition)
            })?
            .project(stored)?
            .build()?;
        self.replace_partitions(table.table, condition, rows, to, state)
            .await
    }

    /// Writes `rows` into `partition` and deletes the files of the partitions for which `condition`
    /// holds.
    async fn replace_partitions(
        &self,
        table: spec::ObjectName,
        condition: Expr,
        rows: LogicalPlan,
        partition: spec::PartitionValues,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let builder = WritePlanBuilder::new()
            .with_mode(WriteMode::TruncateWhere { condition })
            .with_insert_partition(partition)
            .with_target(WriteTarget::Table {
                table,
                column_match: WriteColumnMatch::ByPosition,
            });
        let write = self.resolve_write_with_builder(rows, builder, state);
        Ok(without_result(write.await?))
    }

    async fn partitioned_table(
        &self,
        table: spec::ObjectName,
        statement: &str,
        state: &mut PlanResolverState,
    ) -> PlanResult<PartitionedTable> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let status = manager.get_table_or_view(table.parts()).await?;
        let TableKind::Table {
            format,
            location,
            is_external,
            ..
        } = &status.kind
        else {
            return Err(PlanError::analysis(format!(
                "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] '{statement}' expects a table but {} is a view.",
                table_name(&status)
            )));
        };
        let plan = self
            .resolve_query_read_named_table(read_of(&table), state)
            .await?;
        let mut source: Option<Arc<dyn TableSource>> = None;
        plan.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                source = Some(Arc::clone(&scan.source));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let partitions = match source {
            Some(source) => {
                let data_source = registry.get_data_source(format)?;
                data_source.partitions(&source, &self.ctx.state()).await?
            }
            None => None,
        };
        match partitions {
            Some(partitions) => Ok(PartitionedTable {
                name: table_name(&status),
                table,
                location: location.clone(),
                is_external: *is_external,
                partitions,
            }),
            None => Err(PlanError::analysis(format!(
                "[INVALID_PARTITION_OPERATION.PARTITION_MANAGEMENT_IS_UNSUPPORTED] The partition command is invalid. Table {} does not support partition management.",
                table_name(&status)
            ))),
        }
    }

    /// The values that a `PARTITION` clause gives, for columns by which `table` is partitioned.
    async fn partition_values(
        &self,
        table: &PartitionedTable,
        partition: spec::PartitionValues,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<(String, ScalarValue)>> {
        let schema = table.partitions.schema();
        let mut values: Vec<(String, ScalarValue)> = vec![];
        for (name, value) in partition {
            let name: String = name.into();
            let column = schema
                .fields()
                .iter()
                .find(|field| match self.config.case_sensitive {
                    true => *field.name() == name,
                    false => field.name().eq_ignore_ascii_case(&name),
                })
                .ok_or_else(|| {
                    PlanError::analysis(format!(
                        "[PARTITIONS_NOT_FOUND] The partition(s) `{name}` cannot be found in table {}.",
                        table.name
                    ))
                })?;
            if values.iter().any(|(given, _)| given == column.name()) {
                return Err(PlanError::analysis(format!(
                    "[DUPLICATE_KEY] Found duplicate keys `{name}`."
                )));
            }
            let Some(value) = value else {
                return Err(PlanError::invalid(format!(
                    "the partition column {name} needs a value"
                )));
            };
            let value = self
                .partition_value(value, column.data_type(), state)
                .await?;
            values.push((column.name().clone(), value));
        }
        Ok(values)
    }

    /// The `partitions` that have `values`.
    fn partitions_with(
        &self,
        partitions: &RecordBatch,
        values: &[(String, ScalarValue)],
    ) -> PlanResult<RecordBatch> {
        let Some(condition) = has_partition_values(values) else {
            return Ok(partitions.clone());
        };
        let schema = DFSchema::try_from(partitions.schema())?;
        let found = self.evaluate(condition, &schema, partitions)?;
        Ok(filter_record_batch(partitions, found.as_boolean())?)
    }

    fn partition_not_found(
        &self,
        table: &PartitionedTable,
        values: &[(String, ScalarValue)],
    ) -> PlanResult<PlanError> {
        Ok(PlanError::analysis(format!(
            "[PARTITIONS_NOT_FOUND] The partition(s) {} cannot be found in table {}.",
            self.partition_text(table, values)?,
            table.name
        )))
    }

    /// `values` for a message, such as ``PARTITION (`p` = 1, `q` = a)``.
    fn partition_text(
        &self,
        table: &PartitionedTable,
        values: &[(String, ScalarValue)],
    ) -> PlanResult<String> {
        let texts = self.partition_texts(&one_partition(table, values)?)?;
        let values = texts.iter().map(|(name, texts)| {
            let text = match texts.is_valid(0) {
                true => texts.value(0),
                false => DEFAULT_PARTITION,
            };
            format!("`{name}` = {text}")
        });
        let values = values.collect::<Vec<_>>();
        Ok(format!("PARTITION ({})", values.join(", ")))
    }

    fn evaluate(&self, expr: Expr, schema: &DFSchema, batch: &RecordBatch) -> PlanResult<ArrayRef> {
        let expr = self.ctx.create_physical_expr(expr, schema)?;
        Ok(expr.evaluate(batch)?.into_array(batch.num_rows())?)
    }
}

/// A row of `values`, in the order that `table` has the columns in.
fn one_partition(
    table: &PartitionedTable,
    values: &[(String, ScalarValue)],
) -> PlanResult<RecordBatch> {
    let (mut fields, mut arrays) = (vec![], vec![]);
    for field in table.partitions.schema().fields() {
        if let Some((_, value)) = values.iter().find(|(name, _)| name == field.name()) {
            fields.push(Arc::clone(field));
            arrays.push(value.to_array()?);
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

fn read_of(table: &spec::ObjectName) -> spec::ReadNamedTable {
    spec::ReadNamedTable {
        name: table.clone(),
        temporal: None,
        sample: None,
        options: vec![],
    }
}

fn without_file_scheme(location: &str) -> &str {
    location
        .strip_prefix("file://")
        .or_else(|| location.strip_prefix("file:"))
        .unwrap_or(location)
}

fn table_name(status: &TableStatus) -> String {
    (status.catalog.iter())
        .chain(&status.database)
        .chain(std::iter::once(&status.name))
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}
