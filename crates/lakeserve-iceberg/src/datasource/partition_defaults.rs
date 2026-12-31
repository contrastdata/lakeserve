use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::{
    DefaultParquetFileReaderFactory, DeferredParquetRowSelection, ParquetRowSelection,
};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::Guarantee;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion_common::parquet_config::RowGroupRangeAssignment;
use datafusion_common::{Result, ScalarValue, internal_datafusion_err, plan_datafusion_err};
use datafusion_datasource::FileRange;
use datafusion_datasource::file::FileSource;
use datafusion_pruning::PruningPredicateBuilder;
use lakeserve_common_datafusion::scan::{
    BloomPruning, ColumnGroupStatistics, ColumnSamples, FileBounds, FileBuckets, FileFieldIds,
    IndexHints, ParquetPlanning, ParquetReaderFactoryProvider, ParquetScanMetadata, PlannedReads,
    RowGroupBounds, Sampling, ScanTable, ValueFrequencies, is_scoped_store_url,
    plan_parquet_groups,
};
use lakeserve_common_datafusion::schema_evolution::{
    FIELD_DEFAULT_METADATA_KEY, SchemaEvolutionCastColumnExpr, StructFieldMatching,
    encode_field_default,
};
use lakeserve_common_datafusion::session::parallelism::session_topology;
use lakeserve_common_datafusion::session::topology::Deployment;
use serde::{Deserialize, Serialize};

use crate::datasource::type_converter::{iceberg_field_id, iceberg_type_to_arrow};
use crate::spec::{DataFile, Literal, PartitionSpec, PrimitiveLiteral, Transform, Type};
use crate::utils::conversions::to_scalar;

/// Consumed during scan construction; defaults travel to workers in field metadata.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct IdentityPartitionDefaults(BTreeMap<i32, String>);

impl IdentityPartitionDefaults {
    /// The bytes the defaults take beyond their own size.
    pub(crate) fn heap_size(&self) -> usize {
        self.0
            .values()
            .map(|value| size_of::<(i32, String)>() + value.len())
            .sum()
    }

    pub(crate) fn from_file(
        file: &DataFile,
        specs: &[PartitionSpec],
        schema: &crate::spec::Schema,
    ) -> Result<Self> {
        let spec = specs
            .iter()
            .find(|spec| spec.spec_id() == file.partition_spec_id)
            .ok_or_else(|| {
                plan_datafusion_err!("Unknown Iceberg partition spec {}", file.partition_spec_id)
            })?;
        let mut defaults = BTreeMap::new();
        for (index, partition_field) in spec.fields().iter().enumerate() {
            if partition_field.transform != Transform::Identity {
                continue;
            }
            let Some(field) = schema.field_by_id(partition_field.source_id) else {
                continue;
            };
            let value = file.partition.get(index).ok_or_else(|| {
                plan_datafusion_err!(
                    "Missing Iceberg partition value for {}",
                    partition_field.name
                )
            })?;
            let scalar = match value {
                // A day that the column's timestamps cannot represent fails the cast of a read
                // that takes the column, and no other read of the file.
                Some(Literal::Primitive(value @ PrimitiveLiteral::Int(day)))
                    if matches!(field.field_type.as_ref(),
                        Type::Primitive(primitive) if primitive.in_units(value).is_none()) =>
                {
                    ScalarValue::Date32(Some(*day))
                }
                Some(value) => to_scalar(value, &field.field_type)?,
                None => ScalarValue::try_new_null(&iceberg_type_to_arrow(&field.field_type)?)?,
            };
            defaults.insert(field.id, encode_field_default(&scalar)?);
        }
        Ok(Self(defaults))
    }

    pub(crate) fn field(&self, field: &Field) -> Result<Field> {
        let mut field = field.clone();
        if let DataType::Struct(fields) = field.data_type() {
            let fields = fields
                .iter()
                .map(|field| self.field(field).map(Arc::new))
                .collect::<Result<Vec<_>>>()?;
            field = field.with_data_type(DataType::Struct(fields.into()));
        }
        if let Some(id) = iceberg_field_id(&field)?
            && let Some(value) = self.0.get(&id)
        {
            let mut metadata = field.metadata().clone();
            metadata.insert(FIELD_DEFAULT_METADATA_KEY.to_string(), value.clone());
            field.set_metadata(metadata);
        }
        Ok(field)
    }

    pub(crate) fn schema(&self, schema: &Schema) -> Result<SchemaRef> {
        Ok(Arc::new(Schema::new_with_metadata(
            schema
                .fields()
                .iter()
                .map(|field| self.field(field))
                .collect::<Result<Vec<_>>>()?,
            schema.metadata().clone(),
        )))
    }
}

/// Planning probes Bloom filters for predicates that require at most this many values: it reads
/// a block per value of every file before the query starts, so it takes fewer values than a scan.
const MAX_PLANNING_PROBE_VALUES: usize = 8;

/// The scan of `config`'s files. `predicate`, over the files' schema, is what the scan will be
/// filtered by, if its source does not hold it yet: planning rules files out with it. Planning
/// samples the `sampled_columns` of a few files. A scan `limited` to a number of the rows that
/// its filter keeps leaves files to be planned as its streams reach them: see
/// [`ParquetPlanning::limited`].
///
/// With the scan comes whether the same files planned again would be planned alike (see
/// [`PlannedGroups::repeatable`](lakeserve_common_datafusion::scan::PlannedGroups::repeatable)).
pub(super) async fn create_data_scan(
    session: &dyn Session,
    mut config: FileScanConfig,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    sampled_columns: Vec<String>,
    workload: Option<(uuid::Uuid, &crate::spec::Schema)>,
    limited: bool,
) -> Result<(Arc<dyn ExecutionPlan>, bool)> {
    let mut repeatable = false;
    let parquet = config
        .file_source
        .downcast_ref::<ParquetSource>()
        .ok_or_else(|| internal_datafusion_err!("Iceberg scan requires a Parquet source"))?;
    // Explicit partitioning or preserved order prevents row-group repartitioning, so leave
    // footer reads to execution. Row-level delete scans set these flags and may be discarded
    // when the planner chooses a metadata-only delete, which must not read Parquet files: an
    // eager footer read of a missing or inaccessible file would fail the delete first. Keep
    // this guard.
    if config.output_partitioning.is_none() && !config.preserve_order {
        let store = session
            .runtime_env()
            .object_store(&config.object_store_url)?;
        let metadata_cache = lakeserve_common_datafusion::scan::file_metadata_cache_for(
            &session.runtime_env().cache_manager,
            &config.object_store_url,
        );
        let (pruning, index_hints) =
            bloom_pruning(predicate, parquet, config.file_schema(), workload);
        let sampling = (!sampled_columns.is_empty()).then(|| Sampling {
            columns: sampled_columns,
            readers: parquet
                .parquet_file_reader_factory()
                .cloned()
                .unwrap_or_else(|| {
                    Arc::new(DefaultParquetFileReaderFactory::new(Arc::clone(&store)))
                }),
        });
        let field_id_schema = Some(Arc::clone(config.file_schema()));
        let store_url: &url::Url = config.object_store_url.as_ref();
        let local_files = store_url.scheme() == "file";
        let probe_cache = if pruning.is_some()
            && !local_files
            && !is_scoped_store_url(&config.object_store_url)
        {
            session
                .config()
                .get_extension::<ParquetReaderFactoryProvider>()
                .and_then(|provider| provider.probe_cache.as_ref()?(&store))
        } else {
            None
        };
        let planned = plan_parquet_groups(
            config.file_groups,
            &store,
            &metadata_cache,
            parquet.table_parquet_options().global.metadata_size_hint,
            session.config_options().execution.meta_fetch_concurrency,
            ParquetPlanning {
                bloom_pruning: pruning.as_ref(),
                local_files,
                probe_cache,
                sampling,
                field_id_schema,
                index_hints,
                limited,
                one_process: session_topology(session.config())
                    .is_some_and(|topology| topology.deployment() == Deployment::SingleProcess),
            },
        )
        .await?;
        repeatable = planned.repeatable;
        config.file_groups = planned.groups;
    }
    Ok((
        create_data_scan_with_partition_defaults(config)?,
        repeatable,
    ))
}

/// Notes `predicate`, the filter of a scan of `parquet` whose files were planned before, as a
/// lookup of the `workload` table, as planning its files would (see [`create_data_scan`]).
pub(super) fn observe_lookup(
    predicate: Option<Arc<dyn PhysicalExpr>>,
    parquet: &ParquetSource,
    file_schema: &SchemaRef,
    workload: (uuid::Uuid, &crate::spec::Schema),
) {
    bloom_pruning(predicate, parquet, file_schema, Some(workload));
}

/// How planning rules files out by their Bloom filters, with `predicate` or else the source's
/// filter if it includes few enough values, and whether it reads their page indexes. The filter
/// counts as a lookup of the `workload` table.
fn bloom_pruning(
    predicate: Option<Arc<dyn PhysicalExpr>>,
    parquet: &ParquetSource,
    file_schema: &SchemaRef,
    workload: Option<(uuid::Uuid, &crate::spec::Schema)>,
) -> (Option<BloomPruning>, IndexHints) {
    let Some(predicate) = predicate
        .or_else(|| parquet.filter())
        .filter(|_| parquet.table_parquet_options().global.bloom_filter_on_read)
        .and_then(|predicate| {
            PruningPredicateBuilder::new()
                .with_file_schema(Arc::clone(file_schema))
                .try_build(predicate)
                .ok()
        })
    else {
        return (None, IndexHints::Read);
    };
    if let Some((id, schema)) = workload {
        crate::bloom_workload::observe(id, schema, &predicate);
    }
    // Bloom filters rule a file out only by included values they can be asked about. When they
    // may rule the file out, here or in the scan, its page index is left to the scan. Planning
    // probes a filter of few values in all: one that also excludes many keeps rows of most files,
    // and its probes would read Bloom filter blocks that seldom rule one out.
    let (mut testable, mut values) = (0, 0);
    for guarantee in predicate.literal_guarantees() {
        values += guarantee.literals.len();
        if guarantee.guarantee == Guarantee::In {
            testable += guarantee
                .literals
                .iter()
                .filter(|value| bloom_filter_can_test(value))
                .count();
        }
    }
    if testable == 0 {
        (None, IndexHints::Read)
    } else if values <= MAX_PLANNING_PROBE_VALUES {
        let pruning = BloomPruning {
            predicate: Arc::new(predicate),
            file_schema: Arc::clone(file_schema),
        };
        (Some(pruning), IndexHints::Defer)
    } else {
        (None, IndexHints::Defer)
    }
}

/// Whether a Parquet Bloom filter can rule out `value`, as the probes' and scans' Bloom filter
/// tests encode it: 32- and 64-bit integers, strings, binaries, booleans, nonzero floats and
/// decimals. They never rule out other values, such as dates and timestamps.
fn bloom_filter_can_test(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Float32(Some(v)) => *v != 0.0 && !v.is_nan(),
        ScalarValue::Float64(Some(v)) => *v != 0.0 && !v.is_nan(),
        ScalarValue::Dictionary(_, inner) => bloom_filter_can_test(inner),
        ScalarValue::Utf8(Some(_))
        | ScalarValue::Utf8View(Some(_))
        | ScalarValue::LargeUtf8(Some(_))
        | ScalarValue::Binary(Some(_))
        | ScalarValue::BinaryView(Some(_))
        | ScalarValue::LargeBinary(Some(_))
        | ScalarValue::FixedSizeBinary(_, Some(_))
        | ScalarValue::Boolean(Some(_))
        | ScalarValue::Int32(Some(_))
        | ScalarValue::Int64(Some(_))
        | ScalarValue::UInt32(Some(_))
        | ScalarValue::UInt64(Some(_))
        | ScalarValue::Decimal64(Some(_), _, _)
        | ScalarValue::Decimal128(Some(_), _, _) => true,
        _ => false,
    }
}

/// Bound scheduling by the first and last candidate row groups. The Parquet reader
/// intersects the range with the full, file-relative selection, including any gaps.
fn candidate_range(
    candidates: &ParquetRowSelection,
    metadata: &ParquetScanMetadata,
    file_size: u64,
) -> Option<FileRange> {
    let groups = &metadata.row_groups;
    if groups.len() < 2 || candidates.selection().as_mask().is_some() {
        return None;
    }
    let mut first = None;
    let (mut last, mut rows) = (0, 0u64);
    for run in candidates.selection().iter() {
        if !run.skip {
            first.get_or_insert(rows);
        }
        rows = rows.checked_add(run.row_count as u64)?;
        if !run.skip {
            last = rows;
        }
    }
    let first = first?;
    let size = i64::try_from(file_size).ok()?;
    let (mut start, mut end) = (0, size);
    let (mut position, mut previous) = (0u64, -1);
    for group in groups {
        if group.offset <= previous || group.offset >= size {
            return None;
        }
        previous = group.offset;
        if position <= first {
            start = group.offset;
        }
        if position >= last {
            end = end.min(group.offset);
        }
        position = position.checked_add(group.num_rows)?;
    }
    if position != rows || start >= end || (start == groups.first()?.offset && end == size) {
        return None;
    }
    Some(FileRange { start, end })
}

/// Drops the partition defaults consumed here, keeping what later planning and the scan read:
/// the row groups that splits follow, the reads that tasks ship to workers, the samples and value
/// frequencies that filter estimates read, the rows that the file's deletes leave, the buckets
/// that a scan may be read in, the bounds by which a join's keys may rule the file out, and the
/// bounds of its row groups by which the cost of a join prices what they rule out.
fn retain_planning_extensions(file: &mut PartitionedFile, by_start: bool) {
    let buckets = file.extensions.get_arc::<FileBuckets>();
    let bounds = file.extensions.get_arc::<FileBounds>();
    let row_group_bounds = file.extensions.get_arc::<RowGroupBounds>();
    let metadata = file.extensions.get_arc::<ParquetScanMetadata>();
    let reads = file.extensions.get_arc::<PlannedReads>();
    let samples = file.extensions.get_arc::<ColumnSamples>();
    let frequencies = file.extensions.get_arc::<ValueFrequencies>();
    let groups = file.extensions.get_arc::<ColumnGroupStatistics>();
    let candidates = file.extensions.get_arc::<ParquetRowSelection>();
    let required = file
        .extensions
        .get_arc::<lakeserve_common_datafusion::scan::RequiredRowSelection>();
    if let (Some(candidates), Some(metadata)) = (&candidates, &metadata)
        && by_start
        && file.range.is_none()
    {
        file.range = candidate_range(candidates, metadata, file.object_meta.size);
    }
    let selection = file.extensions.get_arc::<DeferredParquetRowSelection>();
    let table = file.extensions.get_arc::<ScanTable>();
    file.extensions = Default::default();
    if let Some(table) = table {
        file.extensions.insert_arc(table);
    }
    if let Some(metadata) = metadata {
        file.extensions.insert_arc(metadata);
    }
    if let Some(reads) = reads {
        file.extensions.insert_arc(reads);
    }
    if let Some(samples) = samples {
        file.extensions.insert_arc(samples);
    }
    if let Some(frequencies) = frequencies {
        file.extensions.insert_arc(frequencies);
    }
    if let Some(candidates) = candidates {
        file.extensions.insert_arc(candidates);
    }
    if let Some(required) = required {
        file.extensions.insert_arc(required);
    }
    if let Some(selection) = selection {
        file.extensions.insert_arc(selection);
    }
    if let Some(groups) = groups {
        file.extensions.insert_arc(groups);
    }
    if let Some(buckets) = buckets {
        file.extensions.insert_arc(buckets);
    }
    if let Some(bounds) = bounds {
        file.extensions.insert_arc(bounds);
    }
    if let Some(row_group_bounds) = row_group_bounds {
        file.extensions.insert_arc(row_group_bounds);
    }
}

pub(crate) fn create_data_scan_with_partition_defaults(
    mut config: FileScanConfig,
) -> Result<Arc<dyn ExecutionPlan>> {
    /// The field IDs of `field` and of the fields nested in it.
    fn field_ids(field: &Field, ids: &mut HashSet<i32>) {
        if let Some(id) = iceberg_field_id(field).ok().flatten() {
            ids.insert(id);
        }
        if let DataType::Struct(fields) = field.data_type() {
            fields.iter().for_each(|field| field_ids(field, ids));
        }
    }
    let source = config.file_source.downcast_ref::<ParquetSource>();
    let filtered = source.and_then(|source| source.filter()).is_some();
    let by_start = source.is_some_and(|source| {
        source
            .table_parquet_options()
            .global
            .row_group_range_assignment
            == RowGroupRangeAssignment::StartOffset
    });
    // The fields whose defaults the scan reads: all of a filtered scan's, as its filter may test
    // any column, and else those it projects.
    let mut projected = HashSet::new();
    if !filtered {
        for field in config.projected_schema()?.fields() {
            field_ids(field, &mut projected);
        }
    }
    // One scan reads the files unless one of them needs a default that the scan reads: of a
    // column it does not hold. Deciding before the files are grouped leaves them in place in
    // the common case.
    let one_scan = config
        .file_groups
        .iter()
        .flat_map(|group| group.iter())
        .all(|file| {
            let Some(defaults) = file
                .extensions
                .get::<IdentityPartitionDefaults>()
                .filter(|defaults| !defaults.0.is_empty())
            else {
                return true;
            };
            let held = file.extensions.get::<FileFieldIds>();
            !defaults.0.keys().any(|id| {
                !held.is_some_and(|held| held.contains(*id)) && (filtered || projected.contains(id))
            })
        });
    if one_scan {
        for group in &mut config.file_groups {
            let statistics = group.statistics().cloned();
            let mut files = std::mem::take(group).into_inner();
            files
                .iter_mut()
                .for_each(|file| retain_planning_extensions(file, by_start));
            let mut cleaned = FileGroup::from(files);
            if let Some(statistics) = statistics {
                cleaned = cleaned.with_statistics(statistics);
            }
            *group = cleaned;
        }
        return Ok(DataSourceExec::from_data_source(config));
    }

    let mut groups = BTreeMap::<IdentityPartitionDefaults, Vec<FileGroup>>::new();
    for group in std::mem::take(&mut config.file_groups) {
        let mut files = BTreeMap::<IdentityPartitionDefaults, Vec<_>>::new();
        for mut file in group.into_inner() {
            let mut defaults = file
                .extensions
                .get::<IdentityPartitionDefaults>()
                .cloned()
                .unwrap_or_default();
            if let Some(ids) = file.extensions.get::<FileFieldIds>() {
                defaults.0.retain(|id, _| !ids.contains(*id));
            }
            retain_planning_extensions(&mut file, by_start);
            files.entry(defaults).or_default().push(file);
        }
        for (defaults, files) in files {
            groups
                .entry(defaults)
                .or_default()
                .push(FileGroup::from(files));
        }
    }
    let target = config.projected_schema()?;
    let parquet = config
        .file_source
        .downcast_ref::<ParquetSource>()
        .ok_or_else(|| internal_datafusion_err!("Iceberg scan requires a Parquet source"))?;
    let mut scans = Vec::with_capacity(groups.len());
    for (defaults, file_groups) in groups {
        let table_schema =
            TableSchema::builder(defaults.schema(parquet.table_schema().file_schema())?)
                .with_table_partition_cols(parquet.table_schema().table_partition_cols().to_vec())
                .with_virtual_columns(parquet.table_schema().virtual_columns().clone())
                .build();
        // Preserve whole-file partitions without advertising compatible hash
        // partitioning: interleaving these scans would reset file-local row offsets.
        let partitioning = config
            .output_partitioning
            .as_ref()
            .map(|_| Partitioning::UnknownPartitioning(file_groups.len()));
        let mut source = ParquetSource::new(table_schema)
            .with_table_parquet_options(parquet.table_parquet_options().clone())
            .with_statistics_bounds(parquet.statistics_bounds());
        if let Some(reader_factory) = parquet.parquet_file_reader_factory() {
            source = source.with_parquet_file_reader_factory(Arc::clone(reader_factory));
        }
        if let Some(predicate) = parquet.filter() {
            source = source.with_predicate(predicate);
        }
        let source = match parquet.projection() {
            Some(projection) => source
                .try_pushdown_projection(projection)?
                .ok_or_else(|| internal_datafusion_err!("Cannot project Iceberg Parquet scan"))?,
            None => Arc::new(source),
        };
        let unknown =
            datafusion_common::Statistics::new_unknown(source.table_schema().table_schema());
        let statistics = lakeserve_common_datafusion::statistics::aggregate_statistics(
            source.table_schema().table_schema(),
            file_groups
                .iter()
                .flat_map(|group| group.files())
                .map(|file| file.statistics.as_deref().unwrap_or(&unknown)),
        );
        let scan = FileScanConfigBuilder::from(config.clone())
            .with_source(source)
            .with_file_groups(file_groups)
            .with_statistics(statistics)
            .with_output_partitioning(partitioning)
            .build();
        let scan_schema = scan.projected_schema()?;
        let expressions = target
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
                let column = if scan_schema.field(index).data_type() == field.data_type() {
                    column
                } else {
                    Arc::new(SchemaEvolutionCastColumnExpr::new_with_matching(
                        column,
                        scan_schema.fields()[index].clone(),
                        field.clone(),
                        None,
                        StructFieldMatching::FieldId,
                    ))
                };
                (column, field.name().clone())
            })
            .collect::<Vec<_>>();
        scans.push(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            expressions,
            DataSourceExec::from_data_source(scan),
            &target,
        )?) as Arc<dyn ExecutionPlan>);
    }
    let scan = if scans.len() == 1 {
        scans.remove(0)
    } else {
        UnionExec::try_new(scans)?
    };
    Ok(match config.limit {
        Some(limit) => Arc::new(datafusion::physical_plan::limit::GlobalLimitExec::new(
            scan,
            0,
            Some(limit),
        )),
        None => scan,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::logical_expr::Operator;
    use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use datafusion::parquet::file::metadata::{FileMetaData, ParquetMetaData};
    use datafusion::parquet::schema::types::{SchemaDescriptor, Type};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::{binary, col, in_list, lit};
    use datafusion_common::Result;
    use lakeserve_common_datafusion::scan::{
        FileBounds, FileBuckets, FileFieldIds, IndexHints, ParquetScanMetadata, PlannedReads,
        RowGroupBounds, ScanTable,
    };

    use super::{
        IdentityPartitionDefaults, MAX_PLANNING_PROBE_VALUES, bloom_pruning,
        create_data_scan_with_partition_defaults, retain_planning_extensions,
    };
    use crate::spec::{NestedField, PrimitiveType, Type as IcebergType};

    fn int_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, true),
            Field::new("other", DataType::Int32, true),
        ]))
    }

    /// `column IN` the first `count` integers, or `NOT IN` if `negated`.
    fn list(column: &str, count: usize, negated: bool) -> Result<Arc<dyn PhysicalExpr>> {
        let schema = int_schema();
        let values = (0_i32..).take(count).map(lit).collect();
        in_list(col(column, &schema)?, values, &negated, &schema)
    }

    fn and(
        left: Arc<dyn PhysicalExpr>,
        right: Arc<dyn PhysicalExpr>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        binary(left, Operator::And, right, &int_schema())
    }

    #[test]
    fn bloom_pruning_probes_bounded_inclusions() -> Result<()> {
        let schema = int_schema();
        let source = ParquetSource::new(Arc::clone(&schema));
        let limit = MAX_PLANNING_PROBE_VALUES;
        let key = || col("key", &schema);
        for (predicate, probes, index_hints) in [
            (
                binary(key()?, Operator::Eq, lit(7i32), &schema)?,
                true,
                IndexHints::Defer,
            ),
            (
                binary(key()?, Operator::NotEq, lit(7i32), &schema)?,
                false,
                IndexHints::Read,
            ),
            (list("other", 2, true)?, false, IndexHints::Read),
            (
                and(list("key", 0, false)?, list("other", 1, true)?)?,
                false,
                IndexHints::Read,
            ),
            (list("key", limit, false)?, true, IndexHints::Defer),
            (list("key", limit + 1, false)?, false, IndexHints::Defer),
            (
                and(list("key", 1, false)?, list("other", limit, true)?)?,
                false,
                IndexHints::Defer,
            ),
        ] {
            let (pruning, hints) = bloom_pruning(Some(predicate), &source, &schema, None);
            assert_eq!((pruning.is_some(), hints), (probes, index_hints));
        }
        Ok(())
    }

    #[test]
    fn bloom_pruning_ignores_values_bloom_filters_cannot_test() -> Result<()> {
        use datafusion::arrow::datatypes::TimeUnit;
        use datafusion_common::ScalarValue;

        let schema = Arc::new(Schema::new(vec![
            Field::new("day", DataType::Date32, true),
            Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("key", DataType::Int64, true),
            Field::new("ratio", DataType::Float64, true),
        ]));
        let source = ParquetSource::new(Arc::clone(&schema));
        let limit = MAX_PLANNING_PROBE_VALUES;
        let list = |column: &str, values: Vec<ScalarValue>| {
            in_list(
                col(column, &schema)?,
                values.into_iter().map(lit).collect(),
                &false,
                &schema,
            )
        };
        let days = |count: i32| (0..count).map(|d| ScalarValue::Date32(Some(d))).collect();
        let and = |l, r| binary(l, Operator::And, r, &schema);
        for (predicate, probes, index_hints) in [
            // No Bloom filter can rule out a date or a timestamp: planning reads the page index
            // with the footer, as for a filter without inclusions.
            (list("day", days(1))?, false, IndexHints::Read),
            (
                list("day", days(limit as i32 + 1))?,
                false,
                IndexHints::Read,
            ),
            (
                list("at", vec![ScalarValue::TimestampMicrosecond(Some(1), None)])?,
                false,
                IndexHints::Read,
            ),
            (
                list("ratio", vec![ScalarValue::Float64(Some(0.0))])?,
                false,
                IndexHints::Read,
            ),
            (
                list("ratio", vec![ScalarValue::Float64(Some(0.5))])?,
                true,
                IndexHints::Defer,
            ),
            // A testable value beside dates is probed within the budget of all values.
            (
                and(
                    list("key", vec![ScalarValue::Int64(Some(7))])?,
                    list("day", days(1))?,
                )?,
                true,
                IndexHints::Defer,
            ),
            (
                and(
                    list("key", vec![ScalarValue::Int64(Some(7))])?,
                    list("day", days(limit as i32))?,
                )?,
                false,
                IndexHints::Defer,
            ),
        ] {
            let (pruning, hints) = bloom_pruning(Some(predicate), &source, &schema, None);
            assert_eq!((pruning.is_some(), hints), (probes, index_hints));
        }
        Ok(())
    }

    #[test]
    fn probes_stay_within_the_value_budget_and_every_lookup_is_recorded() -> Result<()> {
        let schema = int_schema();
        let source = ParquetSource::new(Arc::clone(&schema));
        let table_schema = crate::spec::Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "key", IcebergType::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "other", IcebergType::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .map_err(datafusion_common::DataFusionError::Plan)?;
        let table = uuid::Uuid::new_v4();
        let limit = MAX_PLANNING_PROBE_VALUES;
        for included in [1, limit + 1] {
            for excluded in [1, limit, 4 * limit] {
                let predicate = and(
                    list("key", included, false)?,
                    list("other", excluded, true)?,
                )?;
                let workload = Some((table, &table_schema));
                let (pruning, hints) = bloom_pruning(Some(predicate), &source, &schema, workload);
                let probes = included + excluded <= limit;
                assert_eq!((pruning.is_some(), hints), (probes, IndexHints::Defer));
            }
        }
        assert_eq!(crate::bloom_workload::lookups(table), vec![vec![1]; 6]);
        Ok(())
    }

    #[test]
    fn planning_extensions_survive_consumed_partition_defaults() -> datafusion_common::Result<()> {
        let schema = Type::group_type_builder("schema").build()?;
        let metadata = ParquetMetaData::new(
            FileMetaData::new(
                1,
                0,
                None,
                None,
                Arc::new(SchemaDescriptor::new(Arc::new(schema))),
                None,
            ),
            vec![],
        );
        let mut file = PartitionedFile::new("a.parquet", 1)
            .with_extension(IdentityPartitionDefaults::default())
            .with_extension(ParquetScanMetadata {
                pages: None,
                row_groups: vec![],
                columns: vec![].into(),
            })
            .with_extension(PlannedReads {
                metadata: Arc::new(metadata),
                reads: vec![],
            })
            .with_extension(FileBuckets(vec![]))
            .with_extension(FileBounds(Arc::new(
                datafusion_common::Statistics::default(),
            )))
            .with_extension(RowGroupBounds(Arc::new([])));
        retain_planning_extensions(&mut file, true);
        assert!(file.extensions.get::<IdentityPartitionDefaults>().is_none());
        assert!(file.extensions.get::<ParquetScanMetadata>().is_some());
        assert!(file.extensions.get::<PlannedReads>().is_some());
        assert!(file.extensions.get::<FileBuckets>().is_some());
        assert!(file.extensions.get::<FileBounds>().is_some());
        assert!(file.extensions.get::<RowGroupBounds>().is_some());
        Ok(())
    }

    #[test]
    fn files_that_hold_an_identity_column_share_a_scan() -> Result<()> {
        let field = |name: &str, id: i32, data_type| {
            Field::new(name, data_type, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )]))
        };
        let schema = Arc::new(Schema::new(vec![
            field("day", 1, DataType::Date32),
            field("v", 2, DataType::Int64),
        ]));
        // Files of three days, of which the last lacks the `day` column.
        let file = |name: &str, day: &str, ids: &[i32]| {
            PartitionedFile::new(name, 1)
                .with_extension(IdentityPartitionDefaults(BTreeMap::from([(
                    1,
                    day.to_string(),
                )])))
                .with_extension(FileFieldIds::new(ids.iter().copied()))
        };
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(Arc::clone(&schema))),
        )
        .with_file_groups(vec![FileGroup::new(vec![
            file("a.parquet", "1", &[1, 2]),
            file("b.parquet", "2", &[1, 2]),
            file("c.parquet", "3", &[2]),
        ])])
        .build();
        let plan = create_data_scan_with_partition_defaults(config)?;
        let mut scans = 0;
        plan.apply(|node| {
            scans += usize::from(node.downcast_ref::<DataSourceExec>().is_some());
            Ok(TreeNodeRecursion::Continue)
        })?;
        // The files holding the column share a scan; the one that lacks it takes its default.
        assert_eq!(scans, 2);
        Ok(())
    }

    #[test]
    fn the_table_version_survives_consumed_partition_defaults() {
        let mut file = PartitionedFile::new("a.parquet", 1);
        let table = ScanTable {
            table: Arc::from("t"),
            snapshot: 7,
            rows: Some(10),
        };
        file.extensions.insert(table.clone());
        file.extensions.insert(IdentityPartitionDefaults::default());
        retain_planning_extensions(&mut file, true);
        assert_eq!(file.extensions.get::<ScanTable>(), Some(&table));
    }
}
