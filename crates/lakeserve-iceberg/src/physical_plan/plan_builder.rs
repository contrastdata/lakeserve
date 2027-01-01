// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use lakeserve_common_datafusion::catalog::CatalogPartitionField;
use lakeserve_common_datafusion::command::CommandOutput;
use lakeserve_source::datasource::PhysicalSinkMode;
use url::Url;

use crate::operations::SnapshotUpdateKind;
use crate::operations::staged::StagedTable;
use crate::physical_plan::commit::validation::CommitValidation;
use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::write_distribution::{
    plan_insert_exchange, plan_memory_write, project_write_input,
};
use crate::physical_plan::write_requirements::{
    WriteCommand, WriteDistribution, WriteKey, WriteSortKey, table_write_requirements,
};
use crate::physical_plan::writer_exec::IcebergWriterExec;
use crate::physical_plan::writer_options::IcebergWriterExecOptions;
use crate::spec::Transform;

pub struct IcebergTableConfig {
    pub table_url: Url,
    pub partition_columns: Vec<CatalogPartitionField>,
    pub table_exists: bool,
    pub options: IcebergWriterExecOptions,
    pub write_context: IcebergWriteContext,
}

pub struct IcebergPlanBuilder {
    output: CommandOutput,
    input: Arc<dyn ExecutionPlan>,
    table_config: IcebergTableConfig,
    sink_mode: PhysicalSinkMode,
    expected_snapshot_id: Option<Option<i64>>,
    validation: Option<CommitValidation>,
    removed_data_file_paths: Vec<String>,
    dynamic_partition_overwrite: bool,
    staged_table: Option<StagedTable>,
    preserve_input_partitions: bool,
    expected_table_uuid: Option<uuid::Uuid>,
}

impl IcebergPlanBuilder {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_config: IcebergTableConfig,
        sink_mode: PhysicalSinkMode,
    ) -> Self {
        Self {
            output: CommandOutput::Count,
            input,
            table_config,
            sink_mode,
            expected_snapshot_id: None,
            validation: None,
            removed_data_file_paths: Vec::new(),
            dynamic_partition_overwrite: false,
            staged_table: None,
            preserve_input_partitions: false,
            expected_table_uuid: None,
        }
    }

    /// Has the commit fail as if the table were not found unless the table has `uuid`.
    pub fn with_expected_table_uuid(mut self, uuid: Option<uuid::Uuid>) -> Self {
        self.expected_table_uuid = uuid;
        self
    }

    pub fn with_output(mut self, output: CommandOutput) -> Self {
        self.output = output;
        self
    }

    pub fn with_expected_snapshot_id(mut self, expected_snapshot_id: Option<Option<i64>>) -> Self {
        self.expected_snapshot_id = expected_snapshot_id;
        self
    }

    pub fn with_validation(mut self, validation: Option<CommitValidation>) -> Self {
        self.validation = validation;
        self
    }

    pub fn with_removed_data_file_paths(mut self, paths: Vec<String>) -> Self {
        self.removed_data_file_paths = paths;
        self
    }

    pub fn with_dynamic_partition_overwrite(mut self, enabled: bool) -> Self {
        self.dynamic_partition_overwrite = enabled;
        self
    }

    /// Commits the write as the first snapshot of a staged create or replace.
    pub fn with_staged_table(mut self, staged_table: StagedTable) -> Self {
        self.staged_table = Some(staged_table);
        self
    }

    pub fn preserve_input_partitions(mut self) -> Self {
        self.preserve_input_partitions = true;
        self
    }

    pub async fn build(self, session: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        let writer = self.plan_writer(session).await?;
        self.add_commit_node(writer)
    }

    pub async fn build_writer(self, session: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        self.plan_writer(session).await
    }

    /// The writer over its exchange, as Spark distributes and orders an insert into the table.
    async fn plan_writer(&self, session: &dyn Session) -> Result<Arc<dyn ExecutionPlan>> {
        let config = &self.table_config;
        let mut options = config.options.clone();
        options.buffered_writer_id = self.expected_table_uuid.map(|_| uuid::Uuid::new_v4());
        options.requirements =
            table_write_requirements(WriteCommand::Insert, &config.write_context, &options)?;
        if self.staged_table.is_some()
            && config.partition_columns.is_empty()
            && options.requirements.ordering.is_empty()
            && matches!(
                options.requirements.distribution,
                WriteDistribution::Unspecified
            )
            && let Some(ordering) = selected_order(&self.input, &config.write_context)
        {
            if !self.preserve_input_partitions
                && options.distribution_mode.is_none()
                && !options
                    .table_properties
                    .iter()
                    .any(|(k, _)| k == "write.distribution-mode")
            {
                options.requirements.distribution = WriteDistribution::Ordered(ordering.clone());
            }
            options.requirements.ordering = ordering;
        }
        if self.preserve_input_partitions {
            options.requirements.distribution = WriteDistribution::Unspecified;
        }
        let sources = self.partition_source_columns()?;
        let input = self.add_projection_node(Arc::clone(&self.input), &sources)?;
        let memory = if self.preserve_input_partitions {
            None
        } else {
            plan_memory_write(
                session,
                &input,
                &config.write_context,
                &mut options,
                &sources,
            )?
        };
        let input = project_write_input(input, &config.write_context, &options.requirements)?;
        let writer = IcebergWriterExec::new(
            input,
            config.table_url.clone(),
            config.partition_columns.clone(),
            self.sink_mode.clone(),
            config.table_exists,
            options,
            config.write_context.clone(),
        )?;
        if self.preserve_input_partitions {
            return Ok(Arc::new(writer));
        }
        plan_insert_exchange(session, writer, memory).await
    }

    fn add_projection_node(
        &self,
        input: Arc<dyn ExecutionPlan>,
        source_columns: &[String],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        if source_columns
            .iter()
            .all(|name| schema.index_of(name).is_ok())
        {
            return Ok(input);
        }
        let mut expressions = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                (
                    Arc::new(Column::new(field.name(), index)) as Arc<dyn PhysicalExpr>,
                    field.name().clone(),
                )
            })
            .collect::<Vec<_>>();
        let writer_schema = self.table_config.write_context.writer_arrow_schema()?;
        for source_name in source_columns {
            if expressions.iter().any(|(_, name)| name == source_name) {
                continue;
            }
            let target = writer_schema.field_with_name(source_name)?;
            let value = match lakeserve_common_datafusion::schema_evolution::field_default(target)?
            {
                Some(value) => value,
                None if target.is_nullable() => {
                    datafusion_common::ScalarValue::try_from(target.data_type())?
                }
                None => {
                    return Err(datafusion::common::DataFusionError::Plan(format!(
                        "Required partition column '{}' is missing and has no write default",
                        source_name
                    )));
                }
            };
            expressions.push((
                Arc::new(datafusion::physical_expr::expressions::Literal::new(value)),
                source_name.clone(),
            ));
        }
        Ok(Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(expressions, input)?,
        ))
    }

    fn partition_source_columns(&self) -> Result<Vec<String>> {
        let context = &self.table_config.write_context;
        let mut columns = Vec::new();
        if let Some(spec) = &context.writer_partition_spec {
            for field in spec.fields() {
                if field.transform == crate::spec::Transform::Void {
                    continue;
                }
                let path = context
                    .writer_schema
                    .field_path_by_id(field.source_id)
                    .ok_or_else(|| {
                        datafusion::common::DataFusionError::Plan(format!(
                            "Cannot resolve partition source field ID {}",
                            field.source_id
                        ))
                    })?;
                let source = path.first().ok_or_else(|| {
                    datafusion::common::DataFusionError::Internal(
                        "Empty partition source path".to_string(),
                    )
                })?;
                if !columns.contains(&source.name) {
                    columns.push(source.name.clone());
                }
            }
        }
        Ok(columns)
    }

    fn add_commit_node(&self, input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let snapshot_update_kind = if self.table_config.table_exists {
            match &self.sink_mode {
                PhysicalSinkMode::Overwrite => SnapshotUpdateKind::FullOverwrite,
                PhysicalSinkMode::OverwriteIf { .. } | PhysicalSinkMode::OverwritePartitions => {
                    SnapshotUpdateKind::CopyOnWrite
                }
                _ => SnapshotUpdateKind::FastAppend,
            }
        } else {
            SnapshotUpdateKind::FastAppend
        };
        Ok(Arc::new(
            crate::physical_plan::commit::commit_exec::IcebergCommitExec::new(
                input,
                self.table_config.table_url.clone(),
                self.table_config.options.lakehouse_table.clone(),
                snapshot_update_kind,
            )
            .with_output(self.output)
            .with_branch(self.table_config.options.branch.clone())
            .with_expected_snapshot_id(self.expected_snapshot_id)
            .with_validation(self.validation.clone())
            .with_removed_data_file_paths(self.removed_data_file_paths.clone())
            .with_dynamic_partition_overwrite(self.dynamic_partition_overwrite)
            .with_staged_table(self.staged_table.clone())
            .with_expected_table_uuid(self.expected_table_uuid),
        ))
    }
}

/// Carry an explicit SELECT ordering through a CTAS writer's exchange. Projections
/// can rename the sort keys; the input properties expose them in the writer schema.
fn selected_order(
    input: &Arc<dyn ExecutionPlan>,
    context: &IcebergWriteContext,
) -> Option<Vec<WriteSortKey>> {
    let mut child = input;
    while let Some(projection) = child.downcast_ref::<ProjectionExec>() {
        child = projection.input();
    }
    let sort = child.downcast_ref::<SortExec>()?;
    if sort.fetch().is_some() {
        return None;
    }
    let ordering = input.output_ordering()?;
    ordering
        .iter()
        .map(|key| {
            let column = key.expr.downcast_ref::<Column>()?;
            let field = context.writer_schema.field_by_name(column.name())?;
            Some(WriteSortKey {
                key: WriteKey::Field {
                    source_id: field.id,
                    transform: Transform::Identity,
                },
                descending: key.options.descending,
                nulls_first: key.options.nulls_first,
            })
        })
        .collect()
}
