//! Statements over the partitions of a table that has a directory for each: `SHOW PARTITIONS`
//! and those that make the directories' partitions the table's.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, DFSchemaRef};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, TableSource};
use lakeserve_catalog::command::CatalogCommand;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::catalog::{TableKind, TableStatus};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_source::datasource::DataSourceRegistry;
use lakeserve_source::partition::directory_name;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::coercion::cast_implicitly;
use crate::resolver::state::PlanResolverState;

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
        let (status, partitions) = self
            .table_partitions(&table, "SHOW PARTITIONS", state)
            .await?;
        let name = table_name(&status);
        if partitions.num_columns() == 0 {
            return Err(PlanError::analysis(format!(
                "[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY] The partition command is invalid. Table {name} is not partitioned."
            )));
        }
        let partitions = self
            .partitions_with(&name, partitions, partition, state)
            .await?;
        let columns = partitions.schema();
        let schema = DFSchema::try_from(Arc::clone(&columns))?;
        let texts = columns
            .fields()
            .iter()
            .map(|field| {
                let value = Expr::Column(field.name().as_str().into());
                let text = Field::new("text", DataType::Utf8, true);
                let value = cast_implicitly(value, field, &text, &schema, &self.config)?;
                Ok((field.name(), self.evaluate(value, &schema, &partitions)?))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let mut names = (0..partitions.num_rows())
            .map(|row| {
                texts
                    .iter()
                    .map(|(name, texts)| {
                        let texts = texts.as_string::<i32>();
                        let text = texts.is_valid(row).then(|| texts.value(row));
                        directory_name(name, text)
                    })
                    .collect::<Vec<_>>()
                    .join("/")
            })
            .collect::<Vec<_>>();
        names.sort_unstable();
        names.dedup();
        self.strings_plan([("partition", names.into_iter().map(Some).collect())])
    }

    /// Makes the partitions that a table has directories for known. They are found when the table
    /// is read, so what is left to do is to forget the files found before.
    pub(super) async fn resolve_command_recover_partitions(
        &self,
        table: spec::ObjectName,
        statement: &str,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let (status, partitions) = self.table_partitions(&table, statement, state).await?;
        if partitions.num_columns() == 0 {
            return Err(PlanError::analysis(format!(
                "[NOT_A_PARTITIONED_TABLE] Operation {statement} is not allowed for {} because it is not a partitioned table.",
                table_name(&status)
            )));
        }
        self.resolve_catalog_command(CatalogCommand::RefreshTable {
            table: table.into(),
        })
    }

    async fn table_partitions(
        &self,
        table: &spec::ObjectName,
        statement: &str,
        state: &mut PlanResolverState,
    ) -> PlanResult<(TableStatus, RecordBatch)> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let status = manager.get_table_or_view(table.parts()).await?;
        let TableKind::Table { format, .. } = &status.kind else {
            return Err(PlanError::analysis(format!(
                "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] '{statement}' expects a table but {} is a view.",
                table_name(&status)
            )));
        };
        let read = spec::ReadNamedTable {
            name: table.clone(),
            temporal: None,
            sample: None,
            options: vec![],
        };
        let plan = self.resolve_query_read_named_table(read, state).await?;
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
            Some(partitions) => Ok((status, partitions)),
            None => Err(PlanError::analysis(format!(
                "[INVALID_PARTITION_OPERATION.PARTITION_MANAGEMENT_IS_UNSUPPORTED] The partition command is invalid. Table {} does not support partition management.",
                table_name(&status)
            ))),
        }
    }

    /// The `partitions` that have the values of `partition`, given for some of their columns.
    async fn partitions_with(
        &self,
        table: &str,
        mut partitions: RecordBatch,
        partition: Vec<(spec::Identifier, Option<spec::Expr>)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<RecordBatch> {
        let schema: DFSchemaRef = Arc::new(DFSchema::try_from(partitions.schema())?);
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
                        "[PARTITIONS_NOT_FOUND] The partition(s) `{name}` cannot be found in table {table}."
                    ))
                })?;
            let Some(value) = value else {
                return Err(PlanError::invalid(format!(
                    "the partition column {name} needs a value"
                )));
            };
            let empty: DFSchemaRef = Arc::new(DFSchema::empty());
            let value = self.resolve_expression(value, &empty, state).await?;
            let from = value.to_field(empty.as_ref())?.1;
            let value = cast_implicitly(value, &from, column, &empty, &self.config)?;
            let has_value = datafusion_expr::binary_expr(
                Expr::Column(column.name().as_str().into()),
                datafusion_expr::Operator::IsNotDistinctFrom,
                value,
            );
            let has_value = self.evaluate(has_value, &schema, &partitions)?;
            partitions = filter_record_batch(&partitions, has_value.as_boolean())?;
        }
        Ok(partitions)
    }

    fn evaluate(&self, expr: Expr, schema: &DFSchema, batch: &RecordBatch) -> PlanResult<ArrayRef> {
        let expr = self.ctx.create_physical_expr(expr, schema)?;
        Ok(expr.evaluate(batch)?.into_array(batch.num_rows())?)
    }
}

fn table_name(status: &TableStatus) -> String {
    (status.catalog.iter())
        .chain(&status.database)
        .chain(std::iter::once(&status.name))
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}
