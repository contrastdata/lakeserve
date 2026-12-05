use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_stream::try_stream;
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StructArray, make_array};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, ParquetRowSelection};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, Distribution, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream,
};
use datafusion_common::stats::Precision;
use datafusion_common::{DataFusionError, Result, Statistics};
use futures::future::BoxFuture;
use futures::stream::TryStreamExt;
use lakeserve_common_datafusion::input_file::{
    InputFileMetadata, project_input_file_metadata_stream,
    projection_references_input_file_metadata,
};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, RowSelection, RowSelector};
use parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::schema::types::SchemaDescriptor;
use roaring::RoaringTreemap;

use crate::io::StoreContext;
use crate::physical_plan::merge_metadata_exec::IcebergMergeMetadataExec;
use crate::spec::Schema as IcebergSchema;
use crate::spec::delete_index::{DeleteFileRef, PositionDeleteFile};
use crate::utils::{external_error, parse_table_uri};

/// Column name used in Iceberg position-delete files for the target data-file path.
const POS_DELETE_FILE_PATH_COL: &str = "file_path";
/// Column name used in Iceberg position-delete files for the row position.
const POS_DELETE_POS_COL: &str = "pos";
const MAX_SELECTION_RUNS: usize = 4096;

/// Bound selector memory for fragmented deletes; the bitmap filter handles the rest.
fn live_row_selection(positions: &RoaringTreemap, rows: usize) -> Option<RowSelection> {
    if positions
        .max()
        .is_some_and(|position| position >= rows as u64)
    {
        return None;
    }
    if positions.len() == rows as u64 {
        return Some(RowSelection::from(vec![RowSelector::skip(rows)]));
    }
    let mut selectors = Vec::new();
    let mut offset = 0;
    let mut deleted = positions.iter().peekable();
    while let Some(start) = deleted.next() {
        let start = start as usize;
        if start > offset {
            selectors.push(RowSelector::select(start - offset));
        }
        let mut end = start + 1;
        while deleted.peek().is_some_and(|next| *next == end as u64) {
            deleted.next();
            end += 1;
        }
        selectors.push(RowSelector::skip(end - start));
        if selectors.len() > MAX_SELECTION_RUNS {
            return None;
        }
        offset = end;
    }
    if offset < rows {
        selectors.push(RowSelector::select(rows - offset));
    }
    Some(RowSelection::from(selectors))
}

fn select_live_parquet_rows(
    input: &Arc<dyn ExecutionPlan>,
    positions: &RoaringTreemap,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    // Delegated downcasts expose the wrapped plan, but replacing children acts
    // on the wrapper. Traverse and rebuild its actual child to retain both.
    let child = if let Some(delegate) = input.downcast_delegate() {
        let children = input.children();
        let [child] = children.as_slice() else {
            return Ok(None);
        };
        if !std::ptr::addr_eq(delegate, child.as_ref()) {
            return Ok(None);
        }
        Some(Arc::clone(child))
    } else {
        // Metadata uses the reader's physical positions, including after skips.
        input
            .downcast_ref::<ProjectionExec>()
            .map(|projection| Arc::clone(projection.input()))
            .or_else(|| {
                input
                    .downcast_ref::<IcebergMergeMetadataExec>()
                    .map(|metadata| Arc::clone(metadata.input()))
            })
    };
    if let Some(child) = child {
        return select_live_parquet_rows(&child, positions)?
            .map(|selected| {
                Arc::clone(input).replace_children(
                    vec![selected],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )
            })
            .transpose();
    }
    let Some(scan) = input.downcast_ref::<DataSourceExec>() else {
        return Ok(None);
    };
    let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
        return Ok(None);
    };
    if !config.file_source.is::<ParquetSource>()
        || config.file_source.filter().is_some()
        || config.limit.is_some()
    {
        return Ok(None);
    }
    let [group] = config.file_groups.as_slice() else {
        return Ok(None);
    };
    let [file] = group.files() else {
        return Ok(None);
    };
    if file.range.is_some()
        || file.extensions.get::<ParquetRowSelection>().is_some()
        || file.extensions.get::<ParquetAccessPlan>().is_some()
    {
        return Ok(None);
    }
    let Some(Precision::Exact(rows)) = file.statistics.as_ref().map(|stats| stats.num_rows) else {
        return Ok(None);
    };
    let Some(selection) = live_row_selection(positions, rows) else {
        return Ok(None);
    };
    let mut file = file.clone();
    file.extensions.insert(ParquetRowSelection::new(selection));
    let mut config = config.clone();
    config.file_groups = vec![FileGroup::from(vec![file])];
    Ok(Some(Arc::new(
        scan.clone().with_data_source(Arc::new(config)),
    )))
}

#[derive(Clone)]
struct ObjectStoreParquetReader {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    size: u64,
}

impl ObjectStoreParquetReader {
    fn new(store: Arc<dyn ObjectStore>, path: ObjectPath, size: u64) -> Self {
        Self { store, path, size }
    }
}

impl AsyncFileReader for ObjectStoreParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        Box::pin(async move {
            self.store
                .get_range(&self.path, range)
                .await
                .map_err(parquet_object_store_error)
        })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        Box::pin(async move {
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(parquet_object_store_error)
        })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        let size = self.size;
        Box::pin(async move {
            let metadata = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .load_and_finish(self, size)
                .await?;
            Ok(Arc::new(metadata))
        })
    }
}

fn parquet_object_store_error(error: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(error))
}

#[derive(Debug, Clone)]
pub struct IcebergDeleteApplyExec {
    /// Child plan: a scan of a single data file.
    input: Arc<dyn ExecutionPlan>,
    /// Absolute path of the data file this node is filtering.
    ///
    /// Used to narrow position-delete rows: `file_path == data_file_path` and, for
    /// partition-scoped position deletes, to identify positions relevant to this file.
    data_file_path: String,
    /// Applicable position-delete file references.
    positional_deletes: Vec<DeleteFileRef>,
    /// Applicable equality-delete file references.
    equality_deletes: Vec<DeleteFileRef>,
    /// Table root URL for resolving delete-file paths via the object store.
    table_url: String,
    /// Iceberg schema used to map equality-delete `equality_ids` (field ids) to
    /// column names.
    iceberg_schema: IcebergSchema,
    output_schema: SchemaRef,
    input_file_projection: Option<ProjectionExprs>,
    /// Cached plan properties (derived from the child's schema).
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl IcebergDeleteApplyExec {
    fn compute_properties(
        input: &Arc<dyn ExecutionPlan>,
        equivalence_properties: datafusion::physical_expr::EquivalenceProperties,
    ) -> Arc<PlanProperties> {
        Arc::new(PlanProperties::new(
            equivalence_properties,
            Partitioning::UnknownPartitioning(1),
            input.pipeline_behavior(),
            input.boundedness(),
        ))
    }

    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        data_file_path: String,
        positional_deletes: Vec<DeleteFileRef>,
        equality_deletes: Vec<DeleteFileRef>,
        table_url: String,
        iceberg_schema: IcebergSchema,
    ) -> Self {
        let input_partitions =
            datafusion::physical_plan::ExecutionPlanProperties::output_partitioning(&input)
                .partition_count();
        if input_partitions != 1 {
            log::warn!(
                "IcebergDeleteApplyExec: child scan has {} partitions; \
                 positional deletes may be incorrect",
                input_partitions
            );
        }
        let output_schema = input.schema();
        let cache = Self::compute_properties(&input, input.equivalence_properties().clone());
        Self {
            input,
            data_file_path,
            positional_deletes,
            equality_deletes,
            table_url,
            iceberg_schema,
            output_schema,
            input_file_projection: None,
            cache,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
    pub fn data_file_path(&self) -> &str {
        &self.data_file_path
    }
    pub fn positional_deletes(&self) -> &[DeleteFileRef] {
        &self.positional_deletes
    }
    pub fn equality_deletes(&self) -> &[DeleteFileRef] {
        &self.equality_deletes
    }
    pub fn table_url(&self) -> &str {
        &self.table_url
    }
    pub fn iceberg_schema(&self) -> &IcebergSchema {
        &self.iceberg_schema
    }

    pub fn input_file_projection(&self) -> Option<&ProjectionExprs> {
        self.input_file_projection.as_ref()
    }

    pub fn with_input_file_projection(
        mut self,
        projection: Option<ProjectionExprs>,
    ) -> Result<Self> {
        self.output_schema = match &projection {
            Some(projection) => Arc::new(projection.project_schema(self.input.schema().as_ref())?),
            None => self.input.schema(),
        };
        self.input_file_projection = projection;
        self.cache = self.projected_properties()?;
        Ok(self)
    }

    fn projected_properties(&self) -> Result<Arc<PlanProperties>> {
        let properties = self.input.equivalence_properties();
        let properties = match &self.input_file_projection {
            Some(projection) => properties.project(
                &projection.projection_mapping(&self.input.schema())?,
                Arc::clone(&self.output_schema),
            ),
            None => properties.clone(),
        };
        Ok(Self::compute_properties(&self.input, properties))
    }

    fn input_file_metadata(&self) -> Result<InputFileMetadata> {
        let mut metadata = None;
        self.input.apply(|plan| {
            if let Some(scan) = plan.downcast_ref::<DataSourceExec>()
                && let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>()
                && let Some(file) = config
                    .file_groups
                    .iter()
                    .flat_map(|group| group.files())
                    .next()
            {
                metadata = Some(InputFileMetadata::try_new(&config.object_store_url, file)?);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        metadata.ok_or_else(|| {
            DataFusionError::Internal(format!(
                "IcebergDeleteApplyExec could not find file metadata for {}",
                self.data_file_path
            ))
        })
    }
}

impl DisplayAs for IcebergDeleteApplyExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(
                    f,
                    "IcebergDeleteApplyExec: data_file={}, pos_deletes={}, eq_deletes={}",
                    self.data_file_path,
                    self.positional_deletes.len(),
                    self.equality_deletes.len()
                )
            }
        }
    }
}

#[async_trait]
impl ExecutionPlan for IcebergDeleteApplyExec {
    fn name(&self) -> &str {
        "IcebergDeleteApplyExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output_schema)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        datafusion::physical_plan::apply_expression_roots(
            self.input_file_projection
                .iter()
                .flat_map(|projection| projection.iter().map(|expression| &expression.expr)),
            f,
        )
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        // Advertising order preservation allows sort pushdown, but positional
        // filtering may fall back to counting rows in physical file order.
        vec![self.positional_deletes.is_empty()]
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    /// Deletes only remove rows, so the file's statistics bound what is left of it.
    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let input = input_stats[0].as_ref().clone().to_inexact();
        if self.input_file_projection.is_none() {
            return Ok(Arc::new(input));
        }
        let mut statistics = Statistics::new_unknown(&self.output_schema);
        statistics.num_rows = input.num_rows;
        Ok(Arc::new(statistics))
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
            return Err(DataFusionError::Internal(
                "IcebergDeleteApplyExec requires exactly one child".to_string(),
            ));
        }
        let mut cloned = (*self).clone();
        cloned.input = children[0].clone();
        cloned.output_schema = match &cloned.input_file_projection {
            Some(projection) => {
                Arc::new(projection.project_schema(cloned.input.schema().as_ref())?)
            }
            None => cloned.input.schema(),
        };
        cloned.cache = cloned.projected_properties()?;
        Ok(Arc::new(cloned))
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if self.input_file_projection.is_none()
            && !projection_references_input_file_metadata(projection.projection_expr())
        {
            return Ok(None);
        }
        let projection = match &self.input_file_projection {
            Some(current) => current.try_merge(projection.projection_expr())?,
            None => projection.projection_expr().clone(),
        };
        Ok(Some(Arc::new(
            self.clone().with_input_file_projection(Some(projection))?,
        )))
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "IcebergDeleteApplyExec only supports partition 0, got {partition}"
            )));
        }

        let data_schema = self.input.schema();
        let output_schema = self.schema();
        let input_file_projection = self.input_file_projection.clone();
        let input_file_metadata = input_file_projection
            .as_ref()
            .map(|_| self.input_file_metadata())
            .transpose()?;
        let input = Arc::clone(&self.input);
        let selections =
            MetricBuilder::new(&self.metrics).counter("position_delete_row_selections", partition);
        let fallbacks =
            MetricBuilder::new(&self.metrics).counter("position_delete_fallbacks", partition);
        let data_file_path = self.data_file_path.clone();
        let positional_deletes = self.positional_deletes.clone();
        let equality_deletes = self.equality_deletes.clone();
        let table_url = self.table_url.clone();
        let iceberg_schema = self.iceberg_schema.clone();
        let schema_for_adapter = Arc::clone(&data_schema);

        let stream = try_stream! {
            let parsed_table_url = parse_table_uri(&table_url)?;
            let base_store = context
                .runtime_env()
                .object_store_registry
                .get_store(&parsed_table_url)
                .map_err(external_error)?;
            let store_ctx = StoreContext::new(base_store, &parsed_table_url)?;

            let positional_deletes = positional_deletes.iter()
                .map(|delete| PositionDeleteFile::try_from(&delete.data_file))
                .collect::<Result<Vec<_>>>()?;
            let mut deleted_positions =
                load_deleted_positions(&store_ctx, &positional_deletes, &data_file_path).await?;

            // Materialize selections at the execution site, after worker decoding.
            let input = if !deleted_positions.is_empty() {
                if let Some(selected) = select_live_parquet_rows(&input, &deleted_positions)? {
                    selections.add(1);
                    deleted_positions.clear();
                    selected
                } else {
                    fallbacks.add(1);
                    input
                }
            } else {
                input
            };

            // Equality field IDs may differ between delete files, so each file is
            // loaded and matched independently.
            let loaded_equality_deletes =
                load_equality_deletes(&store_ctx, &equality_deletes, &iceberg_schema).await?;

            let mut row_offset: u64 = 0;
            let mut stream = input.execute(0, Arc::clone(&context))?;
            while let Some(batch) = stream.try_next().await? {
                if deleted_positions.is_empty() && loaded_equality_deletes.is_empty() {
                    yield batch;
                    continue;
                }
                let batch_row_count = batch.num_rows() as u64;
                let mask = compute_delete_mask(
                    &batch,
                    row_offset,
                    &deleted_positions,
                    &loaded_equality_deletes,
                )?;
                row_offset += batch_row_count;
                let filtered_batch = filter_record_batch(&batch, &mask)
                    .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
                if filtered_batch.num_rows() > 0 {
                    yield filtered_batch;
                }
            }
        };

        let filtered = Box::pin(RecordBatchStreamAdapter::new(
            schema_for_adapter,
            Box::pin(stream),
        ));
        match (input_file_projection, input_file_metadata) {
            (Some(projection), Some(metadata)) => {
                project_input_file_metadata_stream(filtered, &projection, &metadata)
            }
            _ => Ok(Box::pin(RecordBatchStreamAdapter::new(
                output_schema,
                filtered,
            ))),
        }
    }
}

/// Load all applicable position-delete rows for the target data file.
pub(crate) async fn load_deleted_positions(
    store_ctx: &StoreContext,
    delete_files: &[PositionDeleteFile],
    data_file_path: &str,
) -> Result<RoaringTreemap> {
    if delete_files.is_empty() {
        return Ok(RoaringTreemap::new());
    }

    let mut deleted_positions = RoaringTreemap::new();
    for delete_file in delete_files {
        let (file_path, file_size) = match delete_file {
            PositionDeleteFile::DeletionVector {
                path,
                range,
                cardinality,
            } => {
                deleted_positions |= crate::io::deletion_vector::read_deletion_vector(
                    store_ctx,
                    path,
                    range.clone(),
                    *cardinality,
                )
                .await?;
                continue;
            }
            PositionDeleteFile::Parquet { path, size } => (path, *size),
        };
        for_each_position_delete(store_ctx, file_path, file_size, |path, position| {
            if path == data_file_path {
                deleted_positions.insert(position);
            }
        })
        .await?;
    }

    Ok(deleted_positions)
}

/// The positions that the Parquet position-delete file at `file_path` deletes, by the path of
/// each data file it names.
pub(crate) async fn read_position_deletes(
    store_ctx: &StoreContext,
    file_path: &str,
    file_size: u64,
) -> Result<HashMap<String, RoaringTreemap>> {
    let mut deleted_positions = HashMap::<String, RoaringTreemap>::new();
    for_each_position_delete(store_ctx, file_path, file_size, |path, position| {
        match deleted_positions.get_mut(path) {
            Some(positions) => {
                positions.insert(position);
            }
            None => {
                deleted_positions.insert(path.to_string(), RoaringTreemap::from_iter([position]));
            }
        }
    })
    .await?;
    Ok(deleted_positions)
}

/// Calls `delete` with the data-file path and position of each row of the Parquet
/// position-delete file at `file_path`.
async fn for_each_position_delete(
    store_ctx: &StoreContext,
    file_path: &str,
    file_size: u64,
    mut delete: impl FnMut(&str, u64),
) -> Result<()> {
    let (store, path) = store_ctx.resolve(file_path)?;
    let reader = ObjectStoreParquetReader::new(Arc::clone(store), path, file_size);
    let mut batches = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(external_error)?
        .build()
        .map_err(external_error)?;
    while let Some(batch) = batches.try_next().await.map_err(external_error)? {
        let file_paths = batch
            .column_by_name(POS_DELETE_FILE_PATH_COL)
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "position-delete file {} missing '{}' column",
                    file_path, POS_DELETE_FILE_PATH_COL
                ))
            })?
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "position-delete file {} '{}' column is not Utf8",
                    file_path, POS_DELETE_FILE_PATH_COL
                ))
            })?
            .clone();
        let positions = batch
            .column_by_name(POS_DELETE_POS_COL)
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "position-delete file {} missing '{}' column",
                    file_path, POS_DELETE_POS_COL
                ))
            })?
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "position-delete file {} '{}' column is not Int64",
                    file_path, POS_DELETE_POS_COL
                ))
            })?
            .clone();
        for row_index in 0..file_paths.len() {
            if file_paths.is_null(row_index) || positions.is_null(row_index) {
                continue;
            }
            let position = positions.value(row_index);
            if position >= 0 {
                delete(file_paths.value(row_index), position as u64);
            }
        }
    }
    Ok(())
}

/// A fully-loaded equality-delete set for one delete file.
struct LoadedEqualityDelete {
    /// Ordered fields forming the equality key projection.
    key_fields: Vec<EqualityKeyField>,
    /// Converter used to encode rows into sortable byte representations; NULLs
    /// compare equal to NULLs (IS NOT DISTINCT FROM semantics).
    converter: RowConverter,
    /// Encoded rows from the equality-delete file.
    deleted_rows: HashSet<OwnedRow>,
}

struct EqualityKeyField {
    field_id: i32,
    data_column_path: Vec<String>,
    data_type: DataType,
    is_uuid: bool,
}

/// Resolve the current data-column name and Arrow type for each equality field id.
fn resolve_equality_key_fields(
    iceberg_schema: &IcebergSchema,
    equality_ids: &[i32],
) -> Result<Vec<EqualityKeyField>> {
    let mut key_fields = Vec::with_capacity(equality_ids.len());
    for field_id in equality_ids {
        let field = iceberg_schema.field_by_id(*field_id).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "equality delete references unknown field id {field_id}"
            ))
        })?;
        if !matches!(field.field_type.as_ref(), crate::spec::Type::Primitive(ty) if !matches!(ty, crate::spec::PrimitiveType::Float | crate::spec::PrimitiveType::Double | crate::spec::PrimitiveType::Variant | crate::spec::PrimitiveType::Unknown | crate::spec::PrimitiveType::Geometry { .. } | crate::spec::PrimitiveType::Geography { .. }))
        {
            return Err(DataFusionError::Plan(format!(
                "Unsupported equality-delete key type {} for field {field_id}",
                field.field_type
            )));
        }
        let arrow_type = crate::datasource::type_converter::iceberg_type_to_arrow(
            &field.field_type,
        )
        .map_err(|error| {
            DataFusionError::External(Box::new(std::io::Error::other(format!(
                "failed to translate equality field '{}' to Arrow: {error}",
                field.name
            ))))
        })?;
        key_fields.push(EqualityKeyField {
            field_id: *field_id,
            data_column_path: crate::equality_schema::equality_field_path(
                iceberg_schema.as_struct().fields(),
                *field_id,
            )
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "Equality field {field_id} must be a primitive field outside lists and maps"
                ))
            })?
            .iter()
            .map(|field| field.name.clone())
            .collect(),
            data_type: arrow_type,
            is_uuid: field.field_type.as_ref()
                == &crate::spec::Type::Primitive(crate::spec::PrimitiveType::Uuid),
        });
    }
    Ok(key_fields)
}

async fn load_equality_deletes(
    store_ctx: &StoreContext,
    delete_files: &[DeleteFileRef],
    iceberg_schema: &IcebergSchema,
) -> Result<Vec<LoadedEqualityDelete>> {
    if delete_files.is_empty() {
        return Ok(Vec::new());
    }

    let mut equality_deletes = Vec::with_capacity(delete_files.len());
    for delete_file in delete_files {
        if delete_file.data_file.equality_ids.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "equality delete file {} has empty equality_ids",
                delete_file.data_file.file_path
            )));
        }
        let key_fields =
            resolve_equality_key_fields(iceberg_schema, &delete_file.data_file.equality_ids)?;
        let sort_fields: Vec<SortField> = key_fields
            .iter()
            .map(|field| SortField::new(field.data_type.clone()))
            .collect();
        let converter = RowConverter::new(sort_fields)
            .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;

        let (store, path) = store_ctx.resolve(&delete_file.data_file.file_path)?;
        let size = delete_file.data_file.file_size_in_bytes;
        let key_batches = read_equality_delete_keys(
            store.clone(),
            &path,
            size,
            &key_fields,
            &delete_file.data_file.file_path,
        )
        .await?;
        let mut deleted_rows = HashSet::new();
        for key_columns in key_batches {
            let rows = converter
                .convert_columns(&key_columns)
                .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
            for row_index in 0..rows.num_rows() {
                deleted_rows.insert(rows.row(row_index).owned());
            }
        }
        equality_deletes.push(LoadedEqualityDelete {
            key_fields,
            converter,
            deleted_rows,
        });
    }

    Ok(equality_deletes)
}

fn equality_key_column(
    batch: &RecordBatch,
    path: &[String],
    expected: &DataType,
    is_uuid: bool,
) -> std::result::Result<ArrayRef, String> {
    let (root, children) = path.split_first().ok_or("Empty equality key path")?;
    let mut column = batch
        .column_by_name(root)
        .cloned()
        .ok_or_else(|| format!("missing equality column {root}"))?;
    for name in children {
        let parent = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| format!("Equality key parent is not a struct: {name}"))?;
        let child = parent
            .column_by_name(name)
            .ok_or_else(|| format!("missing equality key child {name}"))?;
        let nulls = NullBuffer::union(parent.nulls(), child.nulls());
        column = make_array(
            child
                .to_data()
                .into_builder()
                .nulls(nulls)
                .build()
                .map_err(|error| error.to_string())?,
        );
    }
    if column.data_type() == expected {
        return Ok(column);
    }
    if is_uuid {
        let target = datafusion::arrow::datatypes::Field::new("uuid", expected.clone(), true)
            .with_metadata(std::collections::HashMap::from([(
                lakeserve_common_datafusion::uuid::ICEBERG_TYPE_KEY.to_string(),
                "uuid".to_string(),
            )]));
        if let Some(column) = lakeserve_common_datafusion::uuid::cast_uuid_array(&column, &target)
            .map_err(|error| error.to_string())?
        {
            return Ok(column);
        }
    }
    let compatible = matches!(
        (column.data_type(), expected),
        (DataType::Int32, DataType::Int64)
            | (DataType::Utf8View | DataType::LargeUtf8, DataType::Utf8)
            | (
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary,
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary
            )
    ) || matches!((column.data_type(), expected), (DataType::Decimal128(p, s), DataType::Decimal128(q, t)) if p <= q && s == t);
    if !compatible {
        return Err(format!(
            "equality column {path:?} has type {}, expected {expected}",
            column.data_type()
        ));
    }
    datafusion::arrow::compute::cast(&column, expected).map_err(|error| error.to_string())
}

fn project_equality_key_columns(
    batch: &RecordBatch,
    key_fields: &[EqualityKeyField],
) -> std::result::Result<Vec<ArrayRef>, String> {
    key_fields
        .iter()
        .map(|field| {
            equality_key_column(
                batch,
                &field.data_column_path,
                &field.data_type,
                field.is_uuid,
            )
        })
        .collect()
}

struct EqualityDeleteProjection {
    mask: ProjectionMask,
    key_column_paths: Vec<Vec<String>>,
}

impl EqualityDeleteProjection {
    fn try_new(
        parquet_schema: &SchemaDescriptor,
        key_fields: &[EqualityKeyField],
    ) -> std::result::Result<Self, String> {
        let mut leaf_indices = Vec::with_capacity(key_fields.len());
        let mut key_column_paths = Vec::with_capacity(key_fields.len());
        for key_field in key_fields {
            let mut matching = parquet_schema
                .columns()
                .iter()
                .enumerate()
                .filter(|(_, column)| {
                    let info = column.self_type().get_basic_info();
                    info.has_id() && info.id() == key_field.field_id
                });
            let (index, column) = matching.next().ok_or_else(|| {
                format!(
                    "missing column with Iceberg field id {}",
                    key_field.field_id
                )
            })?;
            if matching.next().is_some() {
                return Err(format!(
                    "multiple columns have Iceberg field id {}",
                    key_field.field_id
                ));
            }
            if column.max_rep_level() != 0 {
                return Err(format!(
                    "Equality key {} cannot be nested in a list or map",
                    key_field.field_id
                ));
            }
            leaf_indices.push(index);
            key_column_paths.push(column.path().parts().to_vec());
        }
        Ok(Self {
            mask: ProjectionMask::leaves(parquet_schema, leaf_indices),
            key_column_paths,
        })
    }

    fn project_key_columns(
        &self,
        batch: &RecordBatch,
        key_fields: &[EqualityKeyField],
    ) -> std::result::Result<Vec<ArrayRef>, String> {
        self.key_column_paths
            .iter()
            .zip(key_fields)
            .map(|(path, field)| equality_key_column(batch, path, &field.data_type, field.is_uuid))
            .collect()
    }
}

async fn read_equality_delete_keys(
    store: Arc<dyn object_store::ObjectStore>,
    path: &ObjectPath,
    size: u64,
    key_fields: &[EqualityKeyField],
    display_path: &str,
) -> Result<Vec<Vec<ArrayRef>>> {
    let reader = ObjectStoreParquetReader::new(store, path.clone(), size);
    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(external_error)?;
    let projection = EqualityDeleteProjection::try_new(builder.parquet_schema(), key_fields)
        .map_err(|error| {
            DataFusionError::Internal(format!("equality delete file {display_path}: {error}"))
        })?;
    let mut stream = builder
        .with_projection(projection.mask.clone())
        .build()
        .map_err(external_error)?;
    let mut key_batches = Vec::new();
    while let Some(batch) = stream.try_next().await.map_err(external_error)? {
        key_batches.push(
            projection
                .project_key_columns(&batch, key_fields)
                .map_err(|error| {
                    DataFusionError::Internal(format!(
                        "equality delete file {display_path}: {error}"
                    ))
                })?,
        );
    }
    Ok(key_batches)
}

/// Compute a boolean mask where `true` keeps the row, `false` drops it.
fn compute_delete_mask(
    batch: &RecordBatch,
    row_offset: u64,
    deleted_positions: &RoaringTreemap,
    equality_deletes: &[LoadedEqualityDelete],
) -> Result<datafusion::arrow::array::BooleanArray> {
    let row_count = batch.num_rows();
    let mut keep_rows = vec![true; row_count];

    let end_offset = row_offset + row_count as u64;
    let mut positions = deleted_positions.iter();
    positions.advance_to(row_offset);
    for position in positions.take_while(|position| *position < end_offset) {
        keep_rows[(position - row_offset) as usize] = false;
    }

    // Equality deletes: convert data-batch rows once per key set and probe the set.
    for equality_delete in equality_deletes {
        let key_columns = project_equality_key_columns(batch, &equality_delete.key_fields)
            .map_err(|error| {
                DataFusionError::Internal(format!("equality-delete apply: {error}"))
            })?;
        let rows = equality_delete
            .converter
            .convert_columns(&key_columns)
            .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
        let key_rows = (0..row_count)
            .map(|row_index| rows.row(row_index).owned())
            .collect::<Vec<OwnedRow>>();
        for (row_index, keep_row) in keep_rows.iter_mut().enumerate() {
            if !*keep_row {
                continue;
            }
            if equality_delete.deleted_rows.contains(&key_rows[row_index]) {
                *keep_row = false;
            }
        }
    }

    Ok(datafusion::arrow::array::BooleanArray::from(keep_rows))
}

#[cfg(test)]
mod tests;
