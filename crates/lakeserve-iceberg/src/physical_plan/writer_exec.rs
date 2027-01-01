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

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::context::TaskContext;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_expr::expressions::{CaseExpr, Column, IsNullExpr};
use datafusion::physical_expr::{
    Distribution, EquivalenceProperties, LexOrdering, OrderingRequirements, PhysicalExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, SpillMetrics, Time,
};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream, SpillManager,
};
use datafusion_common::stats::Precision;
use datafusion_common::{DataFusionError, Result, internal_err};
use futures::StreamExt;
use futures::stream::once;
use lakeserve_common_datafusion::catalog::{CatalogPartitionField, LakehouseExecutionContext};
use lakeserve_common_datafusion::session::policy::QueryPolicy;
use lakeserve_memory::QueryMemory;
use lakeserve_source::datasource::{
    MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, PhysicalSinkMode, RowLevelWriteMode,
};
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use tokio::sync::Semaphore;
use url::Url;

use crate::equality_index::IndexConfig;
use crate::io::StoreContext;
use crate::operations::write::compression::apply_compression;
use crate::operations::write::config::WriterConfig;
use crate::operations::write::encoding::leave_plain;
use crate::operations::write::memory::WriterMemory;
use crate::operations::write::metrics::MetricsConfig;
use crate::operations::write::table_writer::IcebergTableWriter;
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::physical_plan::action_schema::{
    CommitMeta, encode_add_data_files, encode_commit_meta, encode_delete_data_files,
    iceberg_action_schema,
};
use crate::physical_plan::merge_row_projection::IcebergMergeRowProjection;
use crate::physical_plan::position_delete_writer::PositionDeleteAccumulator;
use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::write_requirements::{
    DataFileOrder, WriteDistribution, WriteKey, WriteRequirements, key_exprs, sort_exprs,
};
use crate::physical_plan::write_statistics::WriterSketches;
use crate::physical_plan::writer_store::WriterStore;

mod input_pool;
use input_pool::InputPools;

use crate::physical_plan::writer_options::{
    IcebergWriterExecOptions, adaptive_compression, bytes_per_encoder,
    default_bloom_filter_columns, narrow_column_pages,
};
use crate::spec::{DataFile, FormatVersion, Transform};
use crate::utils::get_object_store_from_context;

#[derive(Debug)]
pub struct IcebergWriterExec {
    /// Stable across physical rewrites. A consumer running the writer
    /// separately has already registered the planned completion set.
    pub(crate) writer_id: String,
    input: Arc<dyn ExecutionPlan>,
    table_url: Url,
    partition_columns: Vec<CatalogPartitionField>,
    sink_mode: PhysicalSinkMode,
    table_exists: bool,
    options: IcebergWriterExecOptions,
    write_context: IcebergWriteContext,
    row_level_mode: Option<RowLevelWriteMode>,
    distribution: Distribution,
    /// The ordering whose ranges the writers receive, for an ordered distribution.
    range_ordering: Option<LexOrdering>,
    ordering: Option<LexOrdering>,
    parquet_properties: WriterProperties,
    equality_index: Option<IndexConfig>,
    lookup_dictionary: Vec<String>,
    /// Whether narrow columns get longer data pages than the wide ones of an indexed file.
    narrow_column_pages: bool,
    /// The columns that get Bloom filters by default, without the table naming them.
    default_bloom_filter_columns: Arc<[String]>,
    /// Whether data files write uncompressed the columns their codec barely shrinks.
    adaptive_compression: bool,
    bytes_per_encoder: Option<usize>,
    target_file_size_bytes: u64,
    delete_target_file_size_bytes: u64,
    metrics: MetricsConfig,
    plan_metrics: ExecutionPlanMetricsSet,
    input_pools: Option<InputPools>,
    retry_writers: OnceLock<Arc<Semaphore>>,
    cache: Arc<PlanProperties>,
}

impl IcebergWriterExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<CatalogPartitionField>,
        sink_mode: PhysicalSinkMode,
        table_exists: bool,
        options: IcebergWriterExecOptions,
        write_context: IcebergWriteContext,
    ) -> Result<Self> {
        Self::try_new(
            input,
            table_url,
            partition_columns,
            sink_mode,
            table_exists,
            options,
            write_context,
            None,
        )
    }

    pub fn new_merge(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<CatalogPartitionField>,
        sink_mode: PhysicalSinkMode,
        table_exists: bool,
        options: IcebergWriterExecOptions,
        write_context: IcebergWriteContext,
    ) -> Result<Self> {
        Self::try_new(
            input,
            table_url,
            partition_columns,
            sink_mode,
            table_exists,
            options,
            write_context,
            Some(RowLevelWriteMode::MergeOnRead),
        )
    }

    pub fn new_copy_on_write(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<CatalogPartitionField>,
        options: IcebergWriterExecOptions,
        write_context: IcebergWriteContext,
    ) -> Result<Self> {
        Self::try_new(
            input,
            table_url,
            partition_columns,
            PhysicalSinkMode::Append,
            true,
            options,
            write_context,
            Some(RowLevelWriteMode::CopyOnWrite),
        )
    }

    fn try_new(
        input: Arc<dyn ExecutionPlan>,
        table_url: Url,
        partition_columns: Vec<CatalogPartitionField>,
        sink_mode: PhysicalSinkMode,
        table_exists: bool,
        options: IcebergWriterExecOptions,
        write_context: IcebergWriteContext,
        row_level_mode: Option<RowLevelWriteMode>,
    ) -> Result<Self> {
        write_context.validate_table_state(table_exists)?;
        // DataFusion resets the exchange batch size when it decodes the
        // plan or replaces the input. Apply it when building the writer
        // so the local and remote plans agree. A sampled insert has one
        // range exchange, sometimes under a sort.
        let input = if let Some(rows) = options.range_batch_rows {
            input
                .transform_down(|node| {
                    if let Some(exchange) = node.downcast_ref::<RepartitionExec>()
                        && matches!(exchange.partitioning(), Partitioning::Range(_))
                    {
                        let exchange = exchange.clone().with_batch_size(rows)?;
                        return Ok(Transformed::complete(Arc::new(exchange)));
                    }
                    Ok(Transformed::no(node))
                })?
                .data
        } else {
            input
        };
        let schema = match iceberg_action_schema() {
            Ok(s) => s,
            Err(e) => {
                log::error!("failed to initialize iceberg action schema: {e}");
                Arc::new(datafusion::arrow::datatypes::Schema::empty())
            }
        };
        let output_partitions = input.output_partitioning().partition_count().max(1);
        let cache = Self::compute_properties(schema.clone(), output_partitions);
        let mut properties = options.properties(&write_context);
        let equality_index = match IndexConfig::resolve(&properties, &write_context.writer_schema) {
            // Another Iceberg writer may have changed the schema without updating
            // our optional property. Explicit CREATE and SET validate it at DDL time.
            Err(error) if table_exists => {
                log::warn!("Skipping stale Iceberg column index: {error}");
                properties
                    .to_mut()
                    .retain(|key, _| !crate::equality_index::index_property(key));
                None
            }
            other => other?,
        };
        let default_bloom_filter_columns = default_bloom_filter_columns(
            &properties,
            &write_context.writer_schema,
            &write_context.sort_order,
            write_context.writer_partition_spec.as_ref(),
            &write_context.bloom_probe_fields,
        )?;
        let mut parquet_properties =
            options.parquet_properties(&properties, &default_bloom_filter_columns)?;
        let mut adaptive_compression = adaptive_compression(&properties)?;
        if adaptive_compression && let Some(encoding) = &options.sampled_encoding {
            parquet_properties = apply_compression(
                parquet_properties,
                &encoding.uncompressed,
                &encoding.fast_zstd,
            );
            parquet_properties = leave_plain(parquet_properties, &encoding.plain);
            adaptive_compression = false;
        }
        let bytes_per_encoder = bytes_per_encoder(&properties)?;
        let target_file_size_bytes = options.target_file_size(&properties)?;
        let delete_target_file_size_bytes = options.delete_target_file_size(&properties)?;
        let input_schema = input.schema();
        let requirements = &options.requirements;
        let ordering = sort_exprs(&requirements.ordering, &input_schema, &write_context)?;
        let (distribution, range_ordering) = match &requirements.distribution {
            WriteDistribution::Unspecified => (Distribution::UnspecifiedDistribution, None),
            WriteDistribution::Single => (Distribution::SinglePartition, None),
            WriteDistribution::Clustered(keys) if keys.is_empty() => {
                (Distribution::UnspecifiedDistribution, None)
            }
            WriteDistribution::Clustered(keys) => {
                let exprs = match Self::deletion_vector_keys(
                    keys,
                    &input_schema,
                    &write_context,
                    row_level_mode,
                )? {
                    Some(exprs) => exprs,
                    None => key_exprs(keys, &input_schema, &write_context)?,
                };
                (Distribution::KeyPartitioned(exprs), None)
            }
            WriteDistribution::Ordered(keys) => {
                match sort_exprs(keys, &input_schema, &write_context)? {
                    Some(ordering) => (
                        Distribution::KeyPartitioned(
                            ordering.iter().map(|sort| Arc::clone(&sort.expr)).collect(),
                        ),
                        Some(ordering),
                    ),
                    None => (Distribution::UnspecifiedDistribution, None),
                }
            }
        };
        let metrics = MetricsConfig::from_properties(
            &write_context.writer_schema,
            &write_context.sort_order,
            &properties,
        )
        .map_err(DataFusionError::Plan)?;
        let narrow_column_pages = narrow_column_pages(&properties);
        // A text equality may have to read the original value to
        // verify punctuation and word order. Respect explicit limits.
        let lookup_dictionary = crate::equality_index::configured_columns(&properties)
            .filter(|_| !properties.contains_key("write.parquet.dict-size-bytes"))
            .filter(|(_, name)| {
                matches!(
                    write_context
                        .writer_schema
                        .field_by_name(name)
                        .map(|f| f.field_type.as_ref()),
                    Some(crate::spec::Type::Primitive(
                        crate::spec::PrimitiveType::String
                    ))
                )
            })
            .map(|(_, name)| name.to_owned())
            .collect();
        Ok(Self {
            writer_id: options
                .buffered_writer_id
                .unwrap_or_else(uuid::Uuid::new_v4)
                .to_string(),
            input,
            table_url,
            partition_columns,
            sink_mode,
            table_exists,
            input_pools: options.share_memory_with_input.then(InputPools::default),
            options,
            write_context,
            row_level_mode,
            distribution,
            range_ordering,
            ordering,
            parquet_properties,
            equality_index,
            lookup_dictionary,
            narrow_column_pages,
            default_bloom_filter_columns: default_bloom_filter_columns.into(),
            adaptive_compression,
            bytes_per_encoder,
            target_file_size_bytes,
            delete_target_file_size_bytes,
            metrics,
            plan_metrics: ExecutionPlanMetricsSet::new(),
            retry_writers: OnceLock::new(),
            cache,
        })
    }

    /// The keys that send every change to a v3 data file to one deletion vector writer, even
    /// when updates move its rows to other partitions; inserts spread by the partition keys
    /// among `keys`.
    fn deletion_vector_keys(
        keys: &[WriteKey],
        schema: &Schema,
        context: &IcebergWriteContext,
        row_level_mode: Option<RowLevelWriteMode>,
    ) -> Result<Option<Vec<Arc<dyn PhysicalExpr>>>> {
        let deletion_vectors = row_level_mode == Some(RowLevelWriteMode::MergeOnRead)
            && context
                .base_table
                .as_ref()
                .is_some_and(|base| base.format_version == FormatVersion::V3);
        let Ok(file_index) = schema.index_of(MERGE_FILE_COLUMN) else {
            return Ok(None);
        };
        if !deletion_vectors {
            return Ok(None);
        }
        let source_file: Arc<dyn PhysicalExpr> =
            Arc::new(Column::new(MERGE_FILE_COLUMN, file_index));
        let insert_row: Arc<dyn PhysicalExpr> = Arc::new(IsNullExpr::new(source_file.clone()));
        let partition_keys = keys
            .iter()
            .filter(|key| matches!(key, WriteKey::Field { .. }))
            .cloned()
            .collect::<Vec<_>>();
        let mut insert_keys = key_exprs(&partition_keys, schema, context)?;
        if insert_keys.is_empty() {
            // Unpartitioned inserts use their data values for distribution.
            for field in context.writer_schema.fields() {
                let index = schema.index_of(&field.name)?;
                insert_keys.push(Arc::new(Column::new(&field.name, index)));
            }
        }
        let mut keys = vec![source_file];
        for key in insert_keys {
            keys.push(Arc::new(CaseExpr::try_new(
                None,
                vec![(insert_row.clone(), key)],
                None,
            )?));
        }
        Ok(Some(keys))
    }

    fn compute_properties(
        schema: datafusion::arrow::datatypes::SchemaRef,
        output_partitions: usize,
    ) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(output_partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ))
    }

    /// The distribution the writer requires of its input.
    pub fn distribution(&self) -> &Distribution {
        &self.distribution
    }

    /// The order the writer requires of its input.
    pub(crate) fn ordering(&self) -> Option<&LexOrdering> {
        self.ordering.as_ref()
    }

    /// The ordering whose ranges the writers receive, for an ordered distribution.
    pub fn range_ordering(&self) -> Option<&LexOrdering> {
        self.range_ordering.as_ref()
    }

    /// The writer requiring `distribution` instead of the planned one.
    pub(crate) fn with_distribution(mut self, distribution: WriteDistribution) -> Result<Self> {
        self.options.requirements.distribution = distribution;
        let input = Arc::clone(&self.input);
        self.with_input(input)
    }

    /// The writer over `input`.
    pub(crate) fn with_input(self, input: Arc<dyn ExecutionPlan>) -> Result<Self> {
        let mut writer = Self::try_new(
            input,
            self.table_url,
            self.partition_columns,
            self.sink_mode,
            self.table_exists,
            self.options,
            self.write_context,
            self.row_level_mode,
        )?;
        writer.writer_id = self.writer_id;
        Ok(writer)
    }

    /// The codec of the data files.
    pub(crate) fn compression(&self) -> Compression {
        self.parquet_properties
            .compression(&ColumnPath::new(vec![]))
    }

    /// The size at which a data file is closed.
    pub(crate) fn target_file_size(&self) -> u64 {
        self.target_file_size_bytes
    }

    pub fn table_url(&self) -> &Url {
        &self.table_url
    }

    pub fn partition_columns(&self) -> &[CatalogPartitionField] {
        &self.partition_columns
    }

    pub fn sink_mode(&self) -> &PhysicalSinkMode {
        &self.sink_mode
    }

    pub fn table_exists(&self) -> bool {
        self.table_exists
    }

    pub fn options(&self) -> &IcebergWriterExecOptions {
        &self.options
    }

    pub fn lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.options.lakehouse_table.as_ref()
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn write_context(&self) -> &IcebergWriteContext {
        &self.write_context
    }

    pub fn row_level_mode(&self) -> Option<RowLevelWriteMode> {
        self.row_level_mode
    }
}

#[async_trait]
impl ExecutionPlan for IcebergWriterExec {
    fn name(&self) -> &'static str {
        "IcebergWriterExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![self.distribution.clone()]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![self.ordering.clone().map(OrderingRequirements::from)]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("IcebergWriterExec requires exactly one child");
        }
        let mut writer = Self::try_new(
            Arc::clone(&children[0]),
            self.table_url.clone(),
            self.partition_columns.clone(),
            self.sink_mode.clone(),
            self.table_exists,
            self.options.clone(),
            self.write_context.clone(),
            self.row_level_mode,
        )?;
        writer.writer_id.clone_from(&self.writer_id);
        Ok(Arc::new(writer))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.plan_metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input_partitions = self.input.output_partitioning().partition_count();
        if input_partitions == 0 {
            return internal_err!("IcebergWriterExec requires at least one input partition");
        }
        if partition >= input_partitions {
            return internal_err!(
                "IcebergWriterExec invalid partition {partition} (input partitions: {input_partitions})"
            );
        }

        let stream = self.input.execute(
            partition,
            input_context(&context, self.options.batch_rows, self.input_pools.as_ref())?,
        )?;
        let statistics =
            StatisticsContext::new().compute(self.input.as_ref(), &StatisticsArgs::new())?;
        let max_rows = match statistics.num_rows {
            Precision::Exact(rows) => Some(
                self.options
                    .max_rows
                    .map_or(rows as u64, |max| max.min(rows as u64)),
            ),
            _ => self.options.max_rows,
        };

        let table_url = self.table_url.clone();
        let sink_mode = self.sink_mode.clone();
        let table_exists = self.table_exists;
        let row_level_mode = self.row_level_mode;
        let merge_projection = row_level_mode
            .is_some()
            .then(|| IcebergMergeRowProjection::try_new(self.input.schema()))
            .transpose()?;
        let writes_position_deletes = row_level_mode == Some(RowLevelWriteMode::MergeOnRead)
            && self
                .input
                .schema()
                .field_with_name(MERGE_ROW_INDEX_COLUMN)
                .is_ok();
        let options = self.options.clone();
        let write_context = self.write_context.clone();
        let parquet_properties = self.parquet_properties.clone();
        let delete_parquet_properties = match writes_position_deletes {
            true => (self.options)
                .delete_parquet_properties(&self.options.properties(&self.write_context))?,
            false => WriterProperties::default(),
        };
        let equality_index = self.equality_index.clone();
        let lookup_dictionary = self.lookup_dictionary.clone();
        let narrow_column_pages = self.narrow_column_pages;
        let default_bloom_filter_columns = Arc::clone(&self.default_bloom_filter_columns);
        let adaptive_compression = self.adaptive_compression;
        let bytes_per_encoder = self.bytes_per_encoder;
        let target_file_size_bytes = self.target_file_size_bytes;
        let delete_target_file_size_bytes = self.delete_target_file_size_bytes;
        let metrics = self.metrics.clone();
        let fanout = self.options.requirements.fanout;
        let file_order =
            DataFileOrder::new(&self.options.requirements.ordering, &self.write_context);
        let encoders = row_group_encoders(
            &self.write_context,
            &self.options.requirements,
            self.input.output_ordering().is_some(),
            target_file_size_bytes,
            context.session_config().target_partitions(),
            input_partitions,
        );
        let plan_metrics = WriterMetrics::new(&self.plan_metrics, partition);
        let index_metrics = equality_index.as_ref().map(|_| {
            let counter = |name| MetricBuilder::new(&self.plan_metrics).counter(name, partition);
            (
                counter("equality_indexes_written"),
                counter("equality_index_bytes"),
                counter("equality_indexes_skipped"),
            )
        });

        let retry = (QueryPolicy::of(context.session_config()).memory_retry
            && context.runtime_env().disk_manager.tmp_files_enabled()
            && row_level_mode.is_none()
            && fanout
            && write_context
                .writer_partition_spec
                .as_ref()
                .is_some_and(|spec| !spec.is_unpartitioned())
            && input_partitions > 1)
            .then(|| {
                let gate = self
                    .retry_writers
                    .get_or_init(|| Arc::new(Semaphore::new(input_partitions.div_ceil(2).min(8))));
                let spill = SpillManager::new(
                    context.runtime_env(),
                    SpillMetrics::new(&self.plan_metrics, partition),
                    stream.schema(),
                )
                .with_compression_type(context.session_config().spill_compression());
                (Arc::clone(gate), spill)
            });
        let writer_id = self.writer_id.clone();
        let future = async move {
            match sink_mode {
                PhysicalSinkMode::ErrorIfExists => {
                    if table_exists {
                        return Err(DataFusionError::Plan(format!(
                            "Iceberg table already exists at path: {}",
                            table_url
                        )));
                    }
                }
                PhysicalSinkMode::IgnoreIfExists => {
                    if table_exists {
                        return encode_commit_meta(CommitMeta {
                            table_uri: table_url.to_string(),
                            skip_empty_commit: true,
                            writer_partitions: input_partitions,
                            writer_id,
                            writer_partition: partition,
                            ..Default::default()
                        });
                    }
                }
                PhysicalSinkMode::Append => {}
                PhysicalSinkMode::Overwrite
                | PhysicalSinkMode::OverwriteIf { .. }
                | PhysicalSinkMode::OverwritePartitions => {}
            }

            let data_location = write_context.file_location()?;
            let preserve_lineage = (row_level_mode.is_some() || options.rewrite_lineage)
                && write_context
                    .base_table
                    .as_ref()
                    .is_some_and(|base| base.format_version == FormatVersion::V3);
            let mut table_schema = write_context.writer_arrow_schema()?;
            if preserve_lineage {
                table_schema = Arc::new(crate::row_lineage::append_lineage_fields(&table_schema)?);
            }
            let iceberg_schema = write_context.writer_schema.clone();
            // Row-level writes keep the statistics of their parent.
            let mut sketches = options
                .statistics
                .clone()
                .filter(|_| row_level_mode.is_none())
                .map(|statistics| {
                    WriterSketches::new(
                        statistics,
                        iceberg_schema.clone(),
                        Arc::clone(&table_schema),
                        partition,
                        context.memory_pool(),
                    )
                });
            let spec_id_val = write_context.writer_partition_spec_id();
            let variant_shredding = write_context.variant_shredding.clone();
            let base_table_context = write_context.base_table.as_ref();

            let (stream, parquet_properties) = if input_partitions == 1
                && let Some(rows) = options
                    .sampled_encoding
                    .as_ref()
                    .and_then(|e| e.deferred_rows)
            {
                let (stream, trial) = super::write_distribution::trial_on_writer(
                    stream,
                    rows,
                    &context,
                    &options,
                    &write_context,
                )
                .await?;
                (
                    stream,
                    apply_compression(parquet_properties, &trial.uncompressed, &trial.fast_zstd),
                )
            } else {
                (stream, parquet_properties)
            };
            let writer_config = WriterConfig {
                table_schema: table_schema.clone(),
                writer_properties: parquet_properties.clone(),
                target_file_size_bytes,
                sort_order_id: file_order.sort_order_id,
                sorted_by: file_order.sorted_by.clone().into(),
                iceberg_schema: Arc::new(iceberg_schema.clone()),
                partition_spec: write_context.unbound_writer_partition_spec(),
                variant_shredding,
                metrics,
                fanout,
                fanout_max_open_files: options.fanout_max_open_files,
                encoders,
                bytes_per_encoder,
                adaptive_compression,
                default_bloom_filter_columns: Arc::clone(&default_bloom_filter_columns),
                max_rows,
            };

            let data_object_store = WriterStore::new(&context, &data_location.url)?;
            let writer_root = crate::utils::url_to_object_path(&data_location.url)
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let memory = WriterMemory::new(
                &format!("IcebergWriter[{partition}]"),
                context.memory_pool(),
                Arc::clone(&context.runtime_env().disk_manager),
                context.session_config().get_extension::<QueryMemory>(),
            );
            let mut writer = IcebergTableWriter::new(
                data_object_store.clone(),
                writer_root,
                writer_config,
                spec_id_val,
                data_location.clone(),
                memory,
            )
            .with_equality_index(equality_index, context.memory_pool())
            .with_lookup_dictionary(lookup_dictionary)
            .with_narrow_column_pages(narrow_column_pages);

            let mut position_deletes = if writes_position_deletes {
                let base_table_context = base_table_context.ok_or_else(|| {
                    DataFusionError::Internal(
                        "Iceberg MERGE position deletes require base table state".to_string(),
                    )
                })?;
                match base_table_context.format_version {
                    FormatVersion::V1 => {
                        return Err(DataFusionError::Plan(
                            "Iceberg position delete writes require table format-version 2"
                                .to_string(),
                        ));
                    }
                    FormatVersion::V2 | FormatVersion::V3 => {}
                }
                // The table's store, where the deletes that new delete files carry are read.
                let table_store = StoreContext::new(
                    get_object_store_from_context(&context, &table_url)?,
                    &table_url,
                )?;
                Some((
                    PositionDeleteAccumulator::try_new(base_table_context)?,
                    table_store,
                ))
            } else {
                None
            };

            let data_store_ctx = StoreContext::new(data_object_store.clone(), &data_location.url)?;
            // The files written here, until they are passed on to the commit.
            let mut uncommitted = UncommittedFiles::default();
            let deletion_vectors =
                base_table_context.is_some_and(|base| base.format_version == FormatVersion::V3);
            let delete_memory = MemoryConsumer::new(format!("IcebergPositionDeletes[{partition}]"))
                .register(context.memory_pool());
            let mut delete_writer_memory = WriterMemory::new(
                &format!("IcebergDeleteWriter[{partition}]"),
                context.memory_pool(),
                Arc::clone(&context.runtime_env().disk_manager),
                context.session_config().get_extension::<QueryMemory>(),
            );
            let mut delete_files = Vec::new();
            let mut total_rows = 0u64;
            let mut action_summary = write_context
                .operation
                .map(crate::operation_metrics::IcebergActionSummary::new);
            let mut removed_data_file_paths = BTreeSet::new();
            let mut data = stream;
            // Drain every shuffle output before waiting for an encoder. A partition that
            // waits without draining can hold up the producers of the partitions being written.
            let _writer_permit = if let Some((gate, spill)) = retry {
                let mut file = spill.create_in_progress_file("partitioned Iceberg write retry")?;
                while let Some(batch) = data.next().await {
                    file.append_batch(&batch?)?;
                }
                if let Some(file) = file.finish()? {
                    data = spill.read_spill_as_stream_unbuffered(file, None)?;
                }
                Some(
                    gate.acquire_owned()
                        .await
                        .map_err(|e| DataFusionError::Internal(e.to_string()))?,
                )
            } else {
                None
            };
            while let Some(batch_result) = data.next().await {
                let input_batch = batch_result?;
                if let Some(summary) = &mut action_summary {
                    summary.add_batch(&input_batch, row_level_mode)?;
                }
                let batch = if let Some(merge_projection) = &merge_projection {
                    if let Some((position_deletes, table_store)) = &mut position_deletes {
                        let base_table_context = base_table_context.ok_or_else(|| {
                            DataFusionError::Internal(
                                "Iceberg MERGE position deletes require base table state"
                                    .to_string(),
                            )
                        })?;
                        let delete_rows =
                            merge_projection.project_position_delete_rows(&input_batch)?;
                        position_deletes.add_batch(
                            base_table_context,
                            &delete_rows,
                            MERGE_FILE_COLUMN,
                            MERGE_ROW_INDEX_COLUMN,
                        )?;
                        if let Err(e) = delete_memory.try_resize(position_deletes.memory_size()) {
                            // A data file has at most one deletion vector per snapshot.
                            if deletion_vectors {
                                return Err(e);
                            }
                            let flushed = position_deletes
                                .flush(
                                    table_store,
                                    &data_store_ctx,
                                    &data_location,
                                    &delete_parquet_properties,
                                    delete_target_file_size_bytes,
                                    &mut delete_writer_memory,
                                    &delete_memory,
                                )
                                .await?;
                            uncommitted.add(&data_store_ctx, &flushed);
                            delete_files.extend(flushed);
                            delete_memory.free();
                        }
                    }
                    if row_level_mode == Some(RowLevelWriteMode::CopyOnWrite) {
                        removed_data_file_paths
                            .extend(merge_projection.removed_file_paths(&input_batch)?);
                    }
                    merge_projection.project_data_rows(
                        &input_batch,
                        row_level_mode,
                        preserve_lineage,
                    )?
                } else {
                    input_batch
                };
                let batch_row_count = batch.num_rows();
                if batch_row_count == 0 {
                    continue;
                }
                total_rows = total_rows
                    .checked_add(batch_row_count as u64)
                    .ok_or_else(|| {
                        datafusion_common::exec_datafusion_err!("Iceberg writer row count overflow")
                    })?;
                if let Some(sketches) = &mut sketches {
                    sketches.update(&batch).await;
                }
                let timer = plan_metrics.write_time.timer();
                writer.write(&batch).await?;
                timer.done();
            }

            let timer = plan_metrics.write_time.timer();
            let (data_files, stats) = writer.close().await?;
            uncommitted.add(&data_store_ctx, &data_files);
            plan_metrics
                .files_closed_for_memory
                .add(stats.files_closed_for_memory);
            plan_metrics
                .row_groups_ended_for_memory
                .add(stats.row_groups_ended_for_memory);
            plan_metrics
                .memory_wait_time
                .add_duration(stats.memory_wait);
            plan_metrics.page_spills.add(stats.page_spills);
            if let Some((written, bytes, skipped)) = index_metrics {
                written.add(stats.equality_indexes_written);
                bytes.add(stats.equality_index_bytes);
                skipped.add(stats.equality_indexes_skipped);
            }
            let mut replaced_delete_file_paths = vec![];
            if let Some((mut position_deletes, table_store)) = position_deletes {
                let flushed = if deletion_vectors {
                    position_deletes
                        .finish_deletion_vectors(
                            &table_store,
                            &data_store_ctx,
                            &data_location,
                            &delete_memory,
                        )
                        .await?
                } else {
                    let files = position_deletes
                        .flush(
                            &table_store,
                            &data_store_ctx,
                            &data_location,
                            &delete_parquet_properties,
                            delete_target_file_size_bytes,
                            &mut delete_writer_memory,
                            &delete_memory,
                        )
                        .await?;
                    replaced_delete_file_paths = position_deletes.take_replaced();
                    files
                };
                uncommitted.add(&data_store_ctx, &flushed);
                delete_files.extend(flushed);
            }
            delete_memory.free();
            timer.done();
            plan_metrics.record(&data_files, &delete_files);

            let commit_meta = CommitMeta {
                table_uri: table_url.to_string(),
                publish_deadline: data_object_store.publish_deadline(),
                row_count: total_rows,
                removed_data_file_paths: removed_data_file_paths.into_iter().collect(),
                replaced_delete_file_paths,
                skip_empty_commit: action_summary.is_none()
                    && (row_level_mode == Some(RowLevelWriteMode::CopyOnWrite)
                        || (row_level_mode == Some(RowLevelWriteMode::MergeOnRead)
                            && base_table_context
                                .is_some_and(|base| base.format_version == FormatVersion::V3))),
                action_summary,
                requirements: write_context.requirements.clone(),
                table_properties: options.table_properties,
                lakehouse_table: options.lakehouse_table,
                schema: write_context
                    .commit_writer_schema
                    .then(|| write_context.writer_schema.clone()),
                partition_spec: write_context
                    .commit_writer_partition_spec
                    .then(|| write_context.writer_partition_spec.clone())
                    .flatten(),
                writer_partitions: input_partitions,
                writer_id,
                writer_partition: partition,
                statistics: match sketches {
                    Some(sketches) => Some(sketches.finish().await),
                    None => None,
                },
            };

            let schema = iceberg_action_schema()?;
            let batches = vec![
                encode_add_data_files(data_files)?,
                encode_delete_data_files(delete_files)?,
                encode_commit_meta(commit_meta)?,
            ];
            let batch = concat_batches(&schema, &batches)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
            uncommitted.hand_on();
            Ok(batch)
        };

        let stream = once(future);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

/// The target size up to which a writer encodes a file's row groups itself: a file then ends by
/// what it wrote, which the row groups that tasks encode do not say until they are written, and
/// a small file would end at the uncompressed estimate of its first row groups.
const MAX_INLINE_FILE_BYTES: u64 = 16 << 20;

/// The row groups each data file of a writer encodes at the same time: the cores beyond the
/// writers, shared among them, when a file has no row order to keep, a writer has one file
/// open at a time, and files are larger than [`MAX_INLINE_FILE_BYTES`].
fn row_group_encoders(
    write_context: &IcebergWriteContext,
    requirements: &WriteRequirements,
    ordered_input: bool,
    target_file_size_bytes: u64,
    cores: usize,
    writers: usize,
) -> usize {
    if target_file_size_bytes <= MAX_INLINE_FILE_BYTES {
        return 1;
    }
    let partitioned = write_context
        .unbound_writer_partition_spec()
        .fields
        .iter()
        .any(|field| field.transform != Transform::Void);
    if partitioned
        || ordered_input
        || !requirements.ordering.is_empty()
        || !write_context.sort_order.is_unsorted()
    {
        return 1;
    }
    cores.div_ceil(writers.max(1)).max(1)
}

/// What one writer partition wrote.
struct WriterMetrics {
    rows_written: Count,
    bytes_written: Count,
    data_files_written: Count,
    delete_files_written: Count,
    files_closed_for_memory: Count,
    row_groups_ended_for_memory: Count,
    page_spills: Count,
    write_time: Time,
    memory_wait_time: Time,
}

impl WriterMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        let counter = |name| MetricBuilder::new(metrics).counter(name, partition);
        Self {
            rows_written: counter("rows_written"),
            bytes_written: counter("bytes_written"),
            data_files_written: counter("data_files_written"),
            delete_files_written: counter("delete_files_written"),
            files_closed_for_memory: counter("files_closed_for_memory"),
            row_groups_ended_for_memory: counter("row_groups_ended_for_memory"),
            page_spills: counter("page_spills"),
            write_time: MetricBuilder::new(metrics).subset_time("write_time", partition),
            memory_wait_time: MetricBuilder::new(metrics)
                .subset_time("memory_wait_time", partition),
        }
    }

    fn record(&self, data_files: &[DataFile], delete_files: &[DataFile]) {
        for file in data_files.iter().chain(delete_files) {
            self.bytes_written.add(file.file_size_in_bytes() as usize);
        }
        for file in data_files {
            self.rows_written.add(file.record_count() as usize);
        }
        self.data_files_written.add(data_files.len());
        self.delete_files_written.add(delete_files.len());
    }
}

impl DisplayAs for IcebergWriterExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let writers = self.input.output_partitioning().partition_count();
        let layout = if self.options.requirements.fanout {
            "fanout"
        } else {
            "clustered"
        };
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "IcebergWriterExec(table_path={}", self.table_url)?;
                if let Some(mode) = self.row_level_mode {
                    write!(f, ", row_level_mode={mode:?}")?;
                }
                write!(f, ", writers={writers}, {layout})")
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "format: iceberg")?;
                write!(f, "table_path={}", self.table_url)?;
                if let Some(mode) = self.row_level_mode {
                    write!(f, ", row_level_mode={mode:?}")?;
                }
                write!(f, ", writers={writers}, {layout}")
            }
        }
    }
}

/// The context the writer's input runs in: `context`, with batches of `batch_rows` rows if
/// fewer than its batch size, sharing half its memory pool across parallel rewrite inputs.
fn input_context(
    context: &Arc<TaskContext>,
    batch_rows: Option<usize>,
    input_pools: Option<&InputPools>,
) -> Result<Arc<TaskContext>> {
    let config = context.session_config();
    let batch_rows = batch_rows.filter(|&rows| rows < config.batch_size());
    let pool = input_pools.and_then(|pools| pools.half_of(context.memory_pool()));
    if batch_rows.is_none() && pool.is_none() {
        return Ok(Arc::clone(context));
    }
    let config = match batch_rows {
        Some(rows) => config.clone().with_batch_size(rows),
        None => config.clone(),
    };
    let runtime = match pool {
        Some(pool) => RuntimeEnvBuilder::from_runtime_env(&context.runtime_env())
            .with_memory_pool(pool)
            .build_arc()?,
        None => context.runtime_env(),
    };
    Ok(Arc::new(TaskContext::new(
        context.task_id(),
        context.session_id(),
        config,
        context.scalar_functions().clone(),
        context.higher_order_functions().clone(),
        context.aggregate_functions().clone(),
        context.window_functions().clone(),
        runtime,
    )))
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests;
