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

//! The exchange below an Iceberg writer: how many writers a write uses and how its rows reach
//! them.

use std::sync::Arc;

use chrono::Datelike;
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Operator, ScalarUDF};
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, lit};
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, RangePartitioning, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    Distribution, ExecutionPlan, ExecutionPlanProperties, Partitioning,
};
use datafusion_common::{Result, ScalarValue, SplitPoint};
use datafusion_datasource::{FileRange, PartitionedFile};
use futures::StreamExt;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_common_datafusion::session::parallelism::spread_partitions;
use lakeserve_function::scalar::math::random::Random;
use lakeserve_physical_plan::repartition::ExplicitRepartitionExec;
use parquet::basic::Compression;
use tokio::task::JoinSet;

use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::write_requirements::{
    WriteDistribution, WriteKey, WriteRequirements, partition_value_column, partition_value_exprs,
};
use crate::physical_plan::writer_exec::IcebergWriterExec;
use crate::spec::Transform;
use crate::utils::external_error;

mod memory;
use memory::{MemoryWrite, RangeSample};
pub(super) use memory::{plan_memory_write, trial_on_writer};

/// Sorted and clustered writes above this many bytes per core use every core, since sorting
/// and splitting run once per writer.
const PARALLEL_WRITE_BYTES_PER_CORE: u64 = 64 * 1024 * 1024;

/// A sorted write of rows in memory, as a buffered ingest publication, takes one writer for this
/// many bytes: one writer sorts and encodes some 30 MB of wide rows a second, so that a full
/// publication needs every core to keep up, while a small one makes one file.
const MEMORY_WRITE_BYTES_PER_WRITER: u64 = 4 * 1024 * 1024;

/// A sorted write to one writer of at least this many bytes sorts its rows on every core and
/// merges them in order for the writer, rather than sorting them all under the writer on one.
const PARALLEL_SORT_BYTES: u64 = 4 * 1024 * 1024;

/// An insert of at least this many partitions per writer hashes its rows by partition, which
/// keeps every writer busy; with fewer, a hash leaves writers idle or unevenly loaded.
const PARTITIONS_PER_HASHED_WRITER: u64 = 4;

/// Sampled rows per writer for range bounds, as Spark's
/// `spark.sql.execution.rangeExchange.sampleSizePerPartition`.
const SAMPLE_ROWS_PER_WRITER: usize = 100;

/// The most data files a range sample reads.
const SAMPLE_MAX_FILES: usize = 256;

/// The fraction of each sampled file that the sample reads, as the row groups that start in one
/// of this many equal byte ranges.
const SAMPLE_FILE_SLICES: u64 = 4;

/// `input` as the writer's exchange reads it: with the transformed partition values of the
/// writer's spec appended, so the exchange and the writer compute them once, and with string
/// and binary views copied out when `requirements` sort the rows after an exchange.
///
/// A view array taken into many partitions keeps the buffers of the batch it came from, which a
/// sort that holds every row would count once per partition.
pub fn project_write_input(
    input: Arc<dyn ExecutionPlan>,
    context: &IcebergWriteContext,
    requirements: &WriteRequirements,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input = normalize_uuid_input(input, context.writer_arrow_schema()?.as_ref())?;
    let schema = input.schema();
    let values = partition_value_exprs(&schema, context)?;
    let compact = !requirements.ordering.is_empty()
        && !matches!(requirements.distribution, WriteDistribution::Unspecified);
    let compacted = |data_type: &DataType| match data_type {
        DataType::Utf8View if compact => Some(DataType::Utf8),
        DataType::BinaryView if compact => Some(DataType::Binary),
        _ => None,
    };
    if values.is_empty()
        && !schema
            .fields()
            .iter()
            .any(|field| compacted(field.data_type()).is_some())
    {
        return Ok(input);
    }
    let expressions = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let column = Arc::new(Column::new(field.name(), index)) as Arc<dyn PhysicalExpr>;
            let expr = match compacted(field.data_type()) {
                Some(data_type) => Arc::new(CastExpr::new(column, data_type, None)) as _,
                None => column,
            };
            (expr, field.name().clone())
        })
        .chain(
            values
                .into_iter()
                .map(|(index, expr)| (expr, partition_value_column(index))),
        )
        .collect::<Vec<_>>();
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

pub(crate) fn normalize_uuid_input(
    input: Arc<dyn ExecutionPlan>,
    table: &datafusion::arrow::datatypes::Schema,
) -> Result<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_plan::projection::ProjectionExec;
    use lakeserve_common_datafusion::schema_evolution::SchemaEvolutionCastColumnExpr;
    let schema = input.schema();
    let mut changed = false;
    let expressions = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, source)| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(source.name(), index));
            let expression = if let Ok(target) = table.field_with_name(source.name())
                && target.data_type() != source.data_type()
                && datafusion::arrow::datatypes::Schema::new(vec![target.clone()])
                    .flattened_fields()
                    .iter()
                    .any(|field| lakeserve_common_datafusion::uuid::is_uuid_field(field))
            {
                changed = true;
                Arc::new(SchemaEvolutionCastColumnExpr::new(
                    column,
                    source.clone(),
                    Arc::new(target.clone()),
                    None,
                )) as Arc<dyn PhysicalExpr>
            } else {
                column
            };
            (expression, source.name().clone())
        })
        .collect::<Vec<_>>();
    if !changed {
        return Ok(input);
    }
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

/// The writer with the exchange that gives it the distribution it requires over the writer
/// count the input's size calls for.
///
/// An ordered distribution samples the input for its range bounds; an input that cannot be
/// sampled is written unspecified, with each writer still sorting its rows.
pub async fn plan_write_exchange(
    session: &dyn Session,
    writer: IcebergWriterExec,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan_insert_exchange(session, writer, None).await
}

pub(super) async fn plan_insert_exchange(
    session: &dyn Session,
    writer: IcebergWriterExec,
    memory: Option<MemoryWrite>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input = Arc::clone(writer.input());
    // Writers spread over every process that may run them, as a cluster's workers.
    let cores = spread_partitions(session.config());
    let requirements = &writer.options().requirements;
    let distributes = !matches!(requirements.distribution, WriteDistribution::Unspecified)
        || !requirements.ordering.is_empty();
    let (bytes, writers) = match &memory {
        Some(plan) => (Some(plan.bytes), plan.writers),
        None => {
            let bytes = write_bytes(input.as_ref(), writer.compression());
            let writers = if distributes
                && writer.row_level_mode().is_none()
                && memory_scan_bytes(input.as_ref()).is_some()
            {
                bytes.map_or(cores, |bytes| memory_writers(bytes, cores))
            } else {
                writer_count(bytes, writer.target_file_size(), cores, distributes)
            };
            (bytes, writers)
        }
    };
    if writers > 1
        && !distributes
        && writer.row_level_mode().is_none()
        && writer
            .write_context()
            .writer_partition_spec
            .as_ref()
            .is_none_or(|spec| spec.is_unpartitioned())
        // Not on a mesh of workers: placement on workers splits the scan again and undoes the
        // grouping.
        && session
            .config()
            .get_extension::<JobService>()
            .is_none_or(|service| !service.runner().topology().has_mesh)
        && let Some(grouped) = super::write_locality::group_scan(&input, writers, cores)?
    {
        return Ok(Arc::new(writer.with_input(grouped)?));
    }
    if writers == 1 {
        // One partition satisfies every distribution; the exchange keeps it one when the
        // optimizer splits the scans below.
        if cores > 1
            && writer.ordering().is_some()
            && writer.row_level_mode().is_none()
            && bytes.is_some_and(|bytes| bytes >= PARALLEL_SORT_BYTES)
        {
            return Ok(Arc::new(sorted_in_parallel(writer, cores)?));
        }
        let input = Arc::new(ExplicitRepartitionExec::new(
            input,
            Partitioning::UnknownPartitioning(1),
        ));
        return Ok(Arc::new(writer.with_input(input)?));
    }
    if writer.row_level_mode().is_none()
        && requirements.ordering.is_empty()
        && let WriteDistribution::Clustered(keys) = &requirements.distribution
        && let Distribution::KeyPartitioned(exprs) = writer.distribution()
        && let Some(partitions) = memory
            .as_ref()
            .and_then(|plan| plan.partitions)
            .or_else(|| estimated_partitions(input.as_ref(), keys, writer.write_context()))
    {
        match partition_spread(bytes, partitions, writer.target_file_size(), writers) {
            PartitionSpread::One => {}
            PartitionSpread::Writers(spread) => {
                let mut exprs = exprs.clone();
                exprs.push(salt(spread, &input.schema(), session)?);
                let input = Arc::new(ExplicitRepartitionExec::new(
                    input,
                    Partitioning::Hash(exprs, writers),
                ));
                return Ok(Arc::new(
                    writer
                        .with_distribution(WriteDistribution::Unspecified)?
                        .with_input(input)?,
                ));
            }
            PartitionSpread::All => {
                let input = unspecified_exchange(input, writers);
                return Ok(Arc::new(
                    writer
                        .with_distribution(WriteDistribution::Unspecified)?
                        .with_input(input)?,
                ));
            }
        }
    }
    let sampled = memory.is_some();
    let partitioning = match (writer.distribution(), writer.range_ordering()) {
        (_, Some(ordering)) => {
            let points = match memory.and_then(|plan| plan.range_sample) {
                Some(RangeSample::PartitionBounds(points)) => Some(points),
                Some(RangeSample::Rows(rows)) => {
                    let schema = rows.schema();
                    let source = MemorySourceConfig::try_new_exec(&[vec![rows]], schema, None)?;
                    let projected =
                        project_write_input(source, writer.write_context(), requirements)?;
                    let sample = project_sample(projected, ordering, session.config_options())?;
                    sample_split_points(session, &input, ordering, writers, Some(sample)).await?
                }
                None => {
                    let sample = sample_plan(&input, ordering, session.config_options())?;
                    sample_split_points(session, &input, ordering, writers, sample).await?
                }
            };
            match points {
                Some(split_points) => Some(Partitioning::Range(RangePartitioning::try_new(
                    ordering.clone(),
                    split_points,
                )?)),
                None => {
                    let input = unspecified_exchange(input, writers);
                    return Ok(Arc::new(
                        writer
                            .with_distribution(WriteDistribution::Unspecified)?
                            .with_input(input)?,
                    ));
                }
            }
        }
        (Distribution::KeyPartitioned(exprs), None) => {
            Some(Partitioning::Hash(exprs.clone(), writers))
        }
        _ => None,
    };
    // The explicit exchange already gives a sampled insert its chosen
    // destinations. A second key requirement lets EnsureRequirements add
    // a hash to the session's full parallelism, even on top of a range.
    // Keep the local ordering requirement on the writer.
    let writer = if sampled && partitioning.is_some() {
        writer.with_distribution(WriteDistribution::Unspecified)?
    } else {
        writer
    };
    let input = match partitioning {
        Some(partitioning) => Arc::new(ExplicitRepartitionExec::new(input, partitioning)),
        None => unspecified_exchange(input, writers),
    };
    Ok(Arc::new(writer.with_input(input)?))
}

fn memory_writers(bytes: u64, cores: usize) -> usize {
    usize::try_from(bytes / MEMORY_WRITE_BYTES_PER_WRITER)
        .unwrap_or(usize::MAX)
        .clamp(1, cores)
}

/// How a clustered insert sends each partition's rows to its writers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionSpread {
    /// Each partition to one writer: a hash by partition.
    One,
    /// Each partition to this many writers: a hash by partition and a salt.
    Writers(u64),
    /// Every partition to every writer: round-robin, each writer writing every partition.
    All,
}

/// How a clustered insert of `partitions` partitions and `bytes` on `writers` writers spreads
/// each partition: over as many writers as it fills with files of the target size, so that its
/// files neither shrink below the target nor wait on one writer, as Spark's rebalance splits a
/// partition into tasks of its advisory size. Partitions enough to keep every writer busy, or too
/// small to fill two writers' files, are hashed by partition; partitions each large enough for
/// every writer are written by all of them.
fn partition_spread(
    bytes: Option<u64>,
    partitions: u64,
    target_file_size: u64,
    writers: usize,
) -> PartitionSpread {
    let writers = writers as u64;
    let (Some(bytes), Some(per_writer)) = (bytes, partitions.checked_mul(target_file_size.max(1)))
    else {
        return PartitionSpread::One;
    };
    if partitions == 0 || partitions >= PARTITIONS_PER_HASHED_WRITER.saturating_mul(writers) {
        return PartitionSpread::One;
    }
    match (bytes / per_writer).min(writers) {
        0 | 1 => PartitionSpread::One,
        spread if spread == writers => PartitionSpread::All,
        spread => PartitionSpread::Writers(spread),
    }
}

/// A value in `0..spread` for each row, which hashed with a row's partition sends the rows of a
/// partition to up to `spread` writers: random, as a round-robin exchange is, since a write that
/// runs again writes its files anew.
fn salt(spread: u64, schema: &Schema, session: &dyn Session) -> Result<Arc<dyn PhysicalExpr>> {
    let random = Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(Random::new())),
        vec![],
        schema,
        Arc::new(session.config_options().clone()),
    )?);
    let scaled = Arc::new(BinaryExpr::new(
        random,
        Operator::Multiply,
        lit(ScalarValue::Float64(Some(spread as f64))),
    ));
    Ok(Arc::new(CastExpr::new(scaled, DataType::Int64, None)))
}

/// The most partitions the input's column statistics allow for `keys`, if they bound every key:
/// distinct counts for identity transforms, the span between the bounds for time transforms,
/// and the bucket count for buckets.
fn estimated_partitions(
    input: &dyn ExecutionPlan,
    keys: &[WriteKey],
    context: &IcebergWriteContext,
) -> Option<u64> {
    let statistics = StatisticsContext::new()
        .compute(input, &StatisticsArgs::new())
        .ok()?;
    let schema = input.schema();
    keys.iter().try_fold(1u64, |partitions, key| {
        let WriteKey::Field {
            source_id,
            transform,
        } = key
        else {
            return None;
        };
        let name = &context.writer_schema.field_by_id(*source_id)?.name;
        let column = &statistics.column_statistics[schema.index_of(name).ok()?];
        let values = match transform {
            Transform::Bucket(buckets) => u64::from(*buckets),
            Transform::Identity => *column.distinct_count.get_value()? as u64,
            Transform::Year | Transform::Month | Transform::Day | Transform::Hour => time_span(
                column.min_value.get_value()?,
                column.max_value.get_value()?,
                transform,
            )?,
            _ => return None,
        };
        partitions.checked_mul(values)
    })
}

/// The number of `transform` units from `min` to `max`, both included.
fn time_span(min: &ScalarValue, max: &ScalarValue, transform: &Transform) -> Option<u64> {
    const MICROS_PER_HOUR: i64 = 3_600_000_000;
    let micros = |value: &ScalarValue| match value {
        ScalarValue::Date32(Some(days)) => Some(i64::from(*days) * 24 * MICROS_PER_HOUR),
        ScalarValue::TimestampMicrosecond(Some(micros), _) => Some(*micros),
        ScalarValue::TimestampNanosecond(Some(nanos), _) => Some(nanos / 1000),
        _ => None,
    };
    let (min, max) = (micros(min)?, micros(max)?);
    let hours = (max - min) / MICROS_PER_HOUR;
    let months = |micros: i64| {
        let date = chrono::DateTime::from_timestamp_micros(micros)?.date_naive();
        Some(i64::from(date.year()) * 12 + i64::from(date.month0()))
    };
    let span = match transform {
        Transform::Hour => hours,
        Transform::Day => hours / 24,
        Transform::Month => months(max)? - months(min)?,
        Transform::Year => (months(max)? / 12) - (months(min)? / 12),
        _ => return None,
    };
    u64::try_from(span).ok().map(|span| span + 1)
}

/// `writer` as the one writer of its rows, which are sorted on `partitions` partitions at once
/// and merged in order for it: the rows reach it as sorted as one sort would leave them, while
/// the sorting runs on every core and each sort holds a share of the rows. Fewer input partitions
/// are spread first, except file scans, which the optimizer splits itself. The writer asks for
/// one input partition in its order, which the optimizer gives it as sorts of every partition
/// under a merge that keeps their order.
pub(crate) fn sorted_in_parallel(
    writer: IcebergWriterExec,
    partitions: usize,
) -> Result<IcebergWriterExec> {
    let input = Arc::clone(writer.input());
    let input = if input.output_partitioning().partition_count() < partitions
        && file_scan_bytes(input.as_ref()).is_none()
    {
        Arc::new(ExplicitRepartitionExec::new(
            input,
            Partitioning::RoundRobinBatch(partitions),
        ))
    } else {
        input
    };
    writer
        .with_distribution(WriteDistribution::Single)?
        .with_input(input)
}

/// Coalesces more input partitions than writers, and spreads fewer, except over file scans,
/// which the optimizer splits into as many partitions as there are cores, and which are
/// coalesced into the writers once split, so that each writer's files reach the target size.
fn unspecified_exchange(input: Arc<dyn ExecutionPlan>, writers: usize) -> Arc<dyn ExecutionPlan> {
    let partitions = input.output_partitioning().partition_count();
    let partitioning = if partitions > writers || file_scan_bytes(input.as_ref()).is_some() {
        Partitioning::UnknownPartitioning(writers)
    } else if partitions < writers {
        Partitioning::RoundRobinBatch(writers)
    } else {
        return input;
    };
    Arc::new(ExplicitRepartitionExec::new(input, partitioning))
}

/// The bytes a write of `input` writes: those of its files on disk for a file scan, otherwise its
/// decoded bytes compressed as the codec is expected to.
fn write_bytes(input: &dyn ExecutionPlan, codec: Compression) -> Option<u64> {
    file_scan_bytes(input)
        .or_else(|| memory_scan_bytes(input).map(|bytes| compressed(bytes, codec)))
        .or_else(|| decoded_bytes(input, codec))
}

/// The number of writers for a write of `bytes`: its bytes over the target file size, at most
/// `cores`, and `cores` for a distributed or sorted write of more than a little data or of unknown
/// size, where `cores` are those of all the processes that may run the writers.
fn writer_count(
    bytes: Option<u64>,
    target_file_size: u64,
    cores: usize,
    distributes: bool,
) -> usize {
    let Some(bytes) = bytes else {
        return cores;
    };
    if distributes && bytes > cores as u64 * PARALLEL_WRITE_BYTES_PER_CORE {
        return cores;
    }
    usize::try_from(bytes.div_ceil(target_file_size.max(1)))
        .unwrap_or(usize::MAX)
        .clamp(1, cores)
}

/// The decoded size of `input` from its statistics, compressed by the ratio Iceberg expects of
/// the codec (`SparkCompressionUtil` for uncompressed shuffle data).
fn decoded_bytes(input: &dyn ExecutionPlan, codec: Compression) -> Option<u64> {
    let statistics = StatisticsContext::new()
        .compute(input, &StatisticsArgs::new())
        .ok()?;
    // A source that knows its rows but not its bytes, such as `range`, is sized by its rows.
    let bytes = match statistics.total_byte_size.get_value() {
        Some(bytes) => *bytes,
        None => {
            let rows = *statistics.num_rows.get_value()?;
            let width = input
                .schema()
                .fields()
                .iter()
                .map(|field| estimated_width(field.data_type()))
                .sum::<usize>();
            rows.saturating_mul(width)
        }
    };
    Some(compressed(bytes as u64, codec))
}

/// `bytes` of decoded rows compressed by the ratio Iceberg expects of the codec.
fn compressed(bytes: u64, codec: Compression) -> u64 {
    let ratio = match codec {
        Compression::ZSTD(_) | Compression::GZIP(_) => 4.0,
        Compression::SNAPPY | Compression::LZ4 | Compression::LZ4_RAW => 3.0,
        _ => 2.0,
    };
    (bytes as f64 / ratio) as u64
}

/// The decoded bytes of the rows `input` reads from memory, if it only reads, filters, projects
/// and unions batches in memory: what each column's rows take of its buffers. Batches decoded
/// from one IPC stream share its buffers, which their statistics count whole for every column
/// of every batch.
fn memory_scan_bytes(input: &dyn ExecutionPlan) -> Option<u64> {
    if let Some(memory) = input
        .downcast_ref::<DataSourceExec>()
        .and_then(|exec| exec.data_source().downcast_ref::<MemorySourceConfig>())
    {
        let projection = memory.projection().clone();
        let bytes = memory
            .partitions()
            .iter()
            .flatten()
            .flat_map(|batch| {
                let columns = batch.columns();
                match &projection {
                    Some(indices) => indices
                        .iter()
                        .filter_map(|index| columns.get(*index))
                        .collect::<Vec<_>>(),
                    None => columns.iter().collect(),
                }
            })
            .map(|column| {
                column
                    .to_data()
                    .get_slice_memory_size()
                    .unwrap_or_else(|_| column.get_array_memory_size()) as u64
            })
            .sum();
        return Some(bytes);
    }
    if !passes_scans_through(input) {
        return None;
    }
    input
        .children()
        .into_iter()
        .map(|child| memory_scan_bytes(child.as_ref()))
        .sum()
}

/// The bytes a value of `data_type` takes decoded, on average for variable widths.
fn estimated_width(data_type: &DataType) -> usize {
    const VARIABLE: usize = 32;
    match data_type {
        DataType::Struct(fields) => fields
            .iter()
            .map(|field| estimated_width(field.data_type()))
            .sum(),
        DataType::List(field) | DataType::LargeList(field) | DataType::ListView(field) => {
            4 * estimated_width(field.data_type())
        }
        DataType::Map(entries, _) => 4 * estimated_width(entries.data_type()),
        other => other.primitive_width().unwrap_or(VARIABLE),
    }
}

/// The bytes on disk that `input` reads, if it only scans, filters, projects and unions files:
/// each file's size, or its scanned range, scaled to the projected columns.
fn file_scan_bytes(input: &dyn ExecutionPlan) -> Option<u64> {
    if let Some(scan) = file_scan(input) {
        let projection = projected_file_columns(scan);
        let bytes = scan
            .file_groups
            .iter()
            .flat_map(FileGroup::files)
            .map(|file| {
                let size = file.range.as_ref().map_or(file.object_meta.size, |range| {
                    (range.end - range.start).max(0) as u64
                });
                let fraction = projection
                    .as_deref()
                    .and_then(|columns| projected_fraction(file, columns))
                    .unwrap_or(1.0);
                (size as f64 * fraction) as u64
            })
            .sum();
        return Some(bytes);
    }
    if !passes_scans_through(input) {
        return None;
    }
    input
        .children()
        .into_iter()
        .map(|child| file_scan_bytes(child.as_ref()))
        .sum()
}

/// The file columns a scan reads, by index in the file schema.
fn projected_file_columns(scan: &FileScanConfig) -> Option<Vec<usize>> {
    let projected = scan.projected_schema().ok()?;
    let file_schema = scan.file_schema();
    Some(
        projected
            .fields()
            .iter()
            .filter_map(|field| file_schema.index_of(field.name()).ok())
            .collect(),
    )
}

/// The share of a file's decoded bytes in `columns`, from its column statistics.
fn projected_fraction(file: &PartitionedFile, columns: &[usize]) -> Option<f64> {
    let statistics = file.statistics.as_ref()?;
    let sizes = statistics
        .column_statistics
        .iter()
        .map(|column| column.byte_size.get_value().copied())
        .collect::<Option<Vec<_>>>()?;
    let total = sizes.iter().sum::<usize>();
    let projected = columns
        .iter()
        .map(|index| sizes.get(*index).copied())
        .sum::<Option<usize>>()?;
    (total > 0).then(|| projected as f64 / total as f64)
}

fn file_scan(plan: &dyn ExecutionPlan) -> Option<&FileScanConfig> {
    plan.downcast_ref::<DataSourceExec>()?
        .data_source()
        .downcast_ref::<FileScanConfig>()
}

/// Operators a write's size estimate and range sample see through to the scans below.
fn passes_scans_through(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<ProjectionExec>()
        || plan.is::<FilterExec>()
        || plan.is::<UnionExec>()
        || plan.is::<CooperativeExec>()
}

/// The split points that give `writers` ranges of `ordering` about equal numbers of rows,
/// from a sample of `input`'s files; `None` if `input` cannot be sampled or yields no rows.
///
/// Each sampled file is narrowed to the row groups that start in one slice of it, a different
/// slice for consecutive files, so every row has about the same chance to be read.
async fn sample_split_points(
    session: &dyn Session,
    input: &Arc<dyn ExecutionPlan>,
    ordering: &LexOrdering,
    writers: usize,
    sample: Option<Arc<dyn ExecutionPlan>>,
) -> Result<Option<Vec<SplitPoint>>> {
    let Some(sample) = sample else {
        return Ok(None);
    };
    let fields = ordering
        .iter()
        .map(|sort| {
            Ok(SortField::new_with_options(
                sort.expr.data_type(&input.schema())?,
                sort.options,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let partitions = sample.output_partitioning().partition_count();
    let rows_per_partition = (3 * SAMPLE_ROWS_PER_WRITER * writers).div_ceil(partitions.max(1));
    let context = session.task_ctx();
    let mut tasks = JoinSet::new();
    for partition in 0..partitions {
        let sample = Arc::clone(&sample);
        let context = Arc::clone(&context);
        let fields = fields.clone();
        tasks.spawn(async move {
            sample_partition(sample, partition, context, fields, rows_per_partition).await
        });
    }
    let mut rows = vec![];
    while let Some(sampled) = tasks.join_next().await {
        rows.extend(sampled.map_err(external_error)??);
    }
    if rows.is_empty() {
        return Ok(None);
    }
    let bounds = range_bounds(rows, writers);
    // The sampled rows come from a converter per partition, all of these fields.
    let converter = RowConverter::new(fields)?;
    let parser = converter.parser();
    let arrays = converter.convert_rows(bounds.iter().map(|row| parser.parse(row.row().data())))?;
    (0..bounds.len())
        .map(|index| {
            arrays
                .iter()
                .map(|array| ScalarValue::try_from_array(array, index))
                .collect::<Result<Vec<_>>>()
                .map(SplitPoint::new)
        })
        .collect::<Result<Vec<_>>>()
        .map(Some)
}

/// `input` narrowed to a sample of its files and projected to the keys of `ordering`.
fn sample_plan(
    input: &Arc<dyn ExecutionPlan>,
    ordering: &LexOrdering,
    config: &ConfigOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut sampleable = true;
    input.apply(|node| {
        sampleable = file_scan(node.as_ref()).is_some()
            || passes_scans_through(node.as_ref())
            || node
                .downcast_ref::<SortExec>()
                .is_some_and(|sort| sort.fetch().is_none());
        Ok(if sampleable {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })?;
    if !sampleable {
        return Ok(None);
    }
    let mut files = 0;
    input.apply(|node| {
        if let Some(scan) = file_scan(node.as_ref()) {
            files += scan.file_groups.iter().map(FileGroup::len).sum::<usize>();
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let stride = files.div_ceil(SAMPLE_MAX_FILES).max(1);
    let mut index = 0;
    let narrowed = Arc::clone(input)
        .transform_up(|node| {
            // Range bounds depend on the sampled keys, independently of their input order.
            if let Some(sort) = node.downcast_ref::<SortExec>() {
                return Ok(Transformed::yes(Arc::clone(sort.input())));
            }
            let Some(scan) = file_scan(node.as_ref()) else {
                return Ok(Transformed::no(node));
            };
            let mut groups = vec![];
            for file in scan.file_groups.iter().flat_map(FileGroup::files) {
                let position = index;
                index += 1;
                if position % stride == 0 {
                    let slice = (position / stride) as u64;
                    groups.push(FileGroup::new(vec![sampled_file(file, slice)]));
                }
            }
            let scan = FileScanConfigBuilder::from(scan.clone())
                .with_file_groups(groups)
                .build();
            Ok(Transformed::yes(DataSourceExec::from_data_source(scan)))
        })?
        .data;
    project_sample(narrowed, ordering, config).map(Some)
}

fn project_sample(
    narrowed: Arc<dyn ExecutionPlan>,
    ordering: &LexOrdering,
    config: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let keys = ordering
        .iter()
        .enumerate()
        .map(|(index, sort)| (Arc::clone(&sort.expr), format!("key_{index}")))
        .collect::<Vec<_>>();
    let projected: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(keys, narrowed)?);
    ProjectionPushdown::new().optimize(projected, config)
}

/// `file` limited to the row groups that start in its `slice`-th part.
fn sampled_file(file: &PartitionedFile, slice: u64) -> PartitionedFile {
    let (start, end) = file
        .range
        .as_ref()
        .map_or((0, file.object_meta.size as i64), |range| {
            (range.start, range.end)
        });
    let width = ((end - start) as u64).div_ceil(SAMPLE_FILE_SLICES) as i64;
    let start = start + width * (slice % SAMPLE_FILE_SLICES) as i64;
    let mut file = file.clone();
    file.range = Some(FileRange {
        start,
        end: (start + width).min(end),
    });
    file
}

/// Every `stride`-th row of one sample partition, with the stride doubled whenever more than
/// twice `rows` are kept, so the kept rows weigh the same.
async fn sample_partition(
    sample: Arc<dyn ExecutionPlan>,
    partition: usize,
    context: Arc<TaskContext>,
    fields: Vec<SortField>,
    rows: usize,
) -> Result<Vec<(OwnedRow, u64)>> {
    let converter = RowConverter::new(fields)?;
    let mut stream = sample.execute(partition, context)?;
    let mut kept: Vec<OwnedRow> = vec![];
    let mut stride = 1usize;
    let mut seen = 0usize;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let converted = converter.convert_columns(batch.columns())?;
        for row in converted.iter() {
            if seen.is_multiple_of(stride) {
                kept.push(row.owned());
            }
            seen += 1;
            if kept.len() > 2 * rows.max(1) {
                kept = kept.into_iter().step_by(2).collect();
                stride *= 2;
            }
        }
    }
    Ok(kept.into_iter().map(|row| (row, stride as u64)).collect())
}

/// The keys at equal steps of weight through the sorted sample, without repeats, as Spark's
/// `RangePartitioner.determineBounds`.
fn range_bounds(mut rows: Vec<(OwnedRow, u64)>, partitions: usize) -> Vec<OwnedRow> {
    rows.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
    let total = rows.iter().map(|(_, weight)| *weight as f64).sum::<f64>();
    let step = total / partitions as f64;
    let mut bounds: Vec<OwnedRow> = vec![];
    let mut cumulative = 0.0;
    let mut target = step;
    for (row, weight) in rows {
        cumulative += weight as f64;
        if bounds.len() + 1 >= partitions {
            break;
        }
        if cumulative >= target && bounds.last().is_none_or(|last| row > *last) {
            bounds.push(row);
            target += step;
        }
    }
    bounds
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
