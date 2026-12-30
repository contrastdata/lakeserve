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

//! Plan a write of rows already in memory before the exchange can reorder them.
//! Only physical column selections are safe to look through: never run a query,
//! evaluate a user expression or fetch a file for this estimate.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::AsArray;
use datafusion::arrow::compute::{
    LexicographicalComparator, SortColumn, cast, concat_batches, lexsort_to_indices,
};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::common::hash_utils::create_hashes;
use datafusion::common::utils::memory::RecordBatchMemoryTracker;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::REPARTITION_RANDOM_STATE;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_common::{ScalarValue, SplitPoint};
use futures::{StreamExt, TryStreamExt};
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_common_datafusion::session::parallelism::spread_partitions;
use parquet::arrow::ArrowSchemaConverter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;

use super::{compressed, memory_scan_bytes, memory_writers, writer_count};
use crate::operations::write::compression::{MIN_SAMPLE_ROWS, measure};
use crate::operations::write::encoding::{bounded_by_rows, integer_encodings, plain_columns};
use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::write_requirements::{
    FANOUT_ENABLED, WriteCommand, WriteDistribution, WriteKey, WriteSortKey, partition_value_exprs,
    sort_exprs, table_write_requirements,
};
use crate::physical_plan::writer_options::{
    IcebergWriterExecOptions, SampledEncoding, adaptive_compression,
};

/// Contiguous runs preserve local repetition and delta encoding. Use equal row
/// strata across the input, independent of how the producer split IPC batches.
const KEY_WINDOWS: usize = 64;
const VALUE_WINDOWS: usize = 16;
const WINDOW_ROWS: usize = 512;
const SAMPLE_BYTES: usize = 4 << 20;
// A staggered sample needs rows near the end of the input. Limit how much
// of the stream the writer can retain for that optional work.
const MAX_PREFETCH_BYTES: usize = 4 * SAMPLE_BYTES;

pub(in crate::physical_plan) struct MemoryWrite {
    pub(super) bytes: u64,
    pub(super) writers: usize,
    pub(super) partitions: Option<u64>,
    pub(super) range_sample: Option<RangeSample>,
}

pub(super) enum RangeSample {
    /// Sample the full ordering, including the sort keys within a partition.
    Rows(RecordBatch),
    /// The partition transforms alone gave balanced ranges.
    PartitionBounds(Vec<SplitPoint>),
}

pub(in crate::physical_plan) fn plan_memory_write(
    session: &dyn Session,
    input: &Arc<dyn ExecutionPlan>,
    context: &IcebergWriteContext,
    options: &mut IcebergWriterExecOptions,
    sources: &[String],
) -> Result<Option<MemoryWrite>> {
    let Some(input) = ResidentInput::new(input) else {
        return Ok(None);
    };
    let rows = input.rows;
    // Replacing a resident scan with a worker stream loses its exact row
    // count. Carry the same upper bound for sizing Parquet Bloom filters.
    if options.buffered_writer_id.is_some() {
        options.max_rows = Some(options.max_rows.unwrap_or(u64::MAX).min(rows as u64));
    }
    let decoded = input.decoded;
    let properties = options.properties(context);
    let props = options.parquet_properties(&properties, &[])?;
    let codec = props.compression(&ColumnPath::new(vec![]));
    let target = options.target_file_size(&properties)?;
    let group = props.max_row_group_bytes().unwrap_or(usize::MAX) as u64;
    let mut bytes = compressed(decoded, codec);
    let partitions = if matches!(
        options.requirements.distribution,
        WriteDistribution::Clustered(_)
    ) && context.sort_order.is_unsorted()
    {
        input
            .keys(sources, KEY_WINDOWS)
            .and_then(|batch| partition_sample(&batch, context).ok())
    } else {
        None
    };
    // A small file keeps the configured codec. Don't spend time running trial
    // encoders when even the busiest partition has too few rows to benefit.
    let largest = partitions.as_ref().map_or(rows, |keys| {
        let count = keys.values().map(|key| key.count).max().unwrap_or(0);
        rows.saturating_mul(count) / key_rows(keys).max(1)
    });
    let range = matches!(
        options.requirements.distribution,
        WriteDistribution::Ordered(_)
    );
    let adaptive = adaptive_compression(&properties)? && codec != Compression::UNCOMPRESSED;
    let trial = largest >= MIN_SAMPLE_ROWS && adaptive;
    let cores = spread_partitions(session.config());
    let distributes = !matches!(
        options.requirements.distribution,
        WriteDistribution::Unspecified
    ) || !options.requirements.ordering.is_empty();
    // Only defer if no layout decision needs the compressed size. Leave
    // room both for expansion on disk and for Arrow buffers and metadata.
    let defer = trial
        && options.buffered_writer_id.is_some()
        && !distributes
        && sources.is_empty()
        && input.partitions.len() == 1
        && decoded <= target / 4
        && decoded <= (MAX_PREFETCH_BYTES - SAMPLE_BYTES) as u64
        && decoded.div_ceil(rows as u64) <= (SAMPLE_BYTES / MIN_SAMPLE_ROWS) as u64
        && session
            .config()
            .get_extension::<JobService>()
            .is_some_and(|s| {
                s.runner()
                    .can_place_buffered_write(session.config(), decoded)
            });
    let sample = if range || trial && !defer {
        input.values(range)
    } else {
        None
    };
    if adaptive {
        let mut encoding = SampledEncoding::default();
        if defer {
            encoding.deferred_rows = Some(rows);
        } else if trial && let Some(sample) = sample.as_ref() {
            let multiple_keys = partitions.as_ref().is_some_and(|keys| keys.len() > 1);
            let default_level = options.compression_level(&properties).is_none();
            if let Some(size) =
                trial_encoding(props, sample, default_level, multiple_keys, &mut encoding)
            {
                bytes = (size as u64).saturating_mul(rows as u64) / sample.num_rows() as u64;
            }
        }
        options.sampled_encoding = Some(encoding);
    }
    let mut writers = if distributes {
        // Encoding and sorting also cost CPU for highly compressible rows.
        memory_writers(bytes.max(compressed(decoded, codec)), cores)
    } else {
        writer_count(Some(bytes), target, cores, false)
    };
    let mut spread = None;
    if let Some(keys) = partitions
        && !keys.is_empty()
    {
        // A salt reaches every key. Only split when even a cold partition
        // fills files on multiple writers, not because one hot key does.
        let cold = keys.values().map(|key| key.count).min().unwrap_or(1);
        let effective = key_rows(&keys).div_ceil(cold) as u64;
        spread = Some(effective);
        if bytes / effective < target.min(group).saturating_mul(2) {
            writers = writers.min(keys.len());
        }
        let capacity = options.fanout_max_open_files.max(1);
        if options.fanout_enabled.is_none()
            && !properties.contains_key(FANOUT_ENABLED)
            && keys.len() > capacity
            && competes(&keys, writers, capacity)
            && sort_fits(session, decoded)
        {
            // Use exactly the ordering and writer that explicit clustering
            // would select, including compaction of view arrays before a sort.
            let mut clustered = options.clone();
            clustered.fanout_enabled = Some(false);
            options.requirements =
                table_write_requirements(WriteCommand::Insert, context, &clustered)?;
        }
    }
    log::debug!(
        "Iceberg memory write: {rows} rows, {decoded} decoded bytes, {bytes} estimated file bytes, {writers} writers, fanout={}",
        options.requirements.fanout
    );
    let range_sample = if writers > 1
        && let WriteDistribution::Ordered(keys) = &mut options.requirements.distribution
        && let Some((prefix, bounds)) =
            partition_bounds(&input, sources, context, keys, writers, sample.as_ref())
    {
        // Shorten only the exchange key. Each writer still sorts by the full ordering.
        keys.truncate(prefix);
        // The exchange sends about a writer's share of a batch to each sort.
        // Coalescing it back to a full batch can copy the whole input again.
        if !options.requirements.ordering.is_empty() {
            options.range_batch_rows = Some(session.config().batch_size().div_ceil(writers));
        }
        Some(RangeSample::PartitionBounds(bounds))
    } else {
        sample.filter(|_| range).map(RangeSample::Rows)
    };
    Ok(Some(MemoryWrite {
        bytes,
        writers,
        partitions: spread,
        range_sample,
    }))
}

/// Keep a partition on one writer when a prefix of the range ordering
/// can do that without materially unbalancing the writers.
fn partition_bounds(
    input: &ResidentInput<'_>,
    sources: &[String],
    context: &IcebergWriteContext,
    keys: &[WriteSortKey],
    writers: usize,
    sample: Option<&RecordBatch>,
) -> Option<(usize, Vec<SplitPoint>)> {
    let spec = context.writer_partition_spec.as_ref()?;
    // Only an exact transform is known to be constant within a partition.
    // For example, sorting by timestamp also clusters by day, but a range
    // of timestamps can still split a day.
    let prefix = keys
        .iter()
        .take_while(|sort| {
            let WriteKey::Field {
                source_id,
                transform,
            } = sort.key
            else {
                return false;
            };
            // UUIDs may be normalized by project_write_input before the
            // exchange. Sample those through the projected plan as before.
            if context
                .writer_schema
                .field_by_id(source_id)
                .is_some_and(|field| {
                    matches!(
                        field.field_type.as_ref(),
                        crate::spec::Type::Primitive(crate::spec::PrimitiveType::Uuid)
                    )
                })
            {
                return false;
            }
            spec.fields()
                .iter()
                .any(|field| field.source_id == source_id && field.transform == transform)
        })
        .count();
    if prefix == 0 {
        return None;
    }

    // Keep the same number of full windows for wide and narrow rows.
    // If payloads shortened the runs, resample just the partition sources.
    let sample = match sample {
        Some(rows) if rows.num_rows() == VALUE_WINDOWS * WINDOW_ROWS => rows.clone(),
        _ => input.keys(sources, VALUE_WINDOWS)?,
    };
    let order = sort_exprs(&keys[..prefix], &sample.schema(), context).ok()??;
    let bounds = balanced_bounds(&sample, &order, writers).ok()??;
    Some((prefix, bounds))
}

fn balanced_bounds(
    sample: &RecordBatch,
    order: &LexOrdering,
    writers: usize,
) -> Result<Option<Vec<SplitPoint>>> {
    if sample.num_rows() < writers {
        return Ok(None);
    }
    let columns = order
        .iter()
        .map(|sort| {
            Ok(SortColumn {
                values: sort.expr.evaluate(sample)?.into_array(sample.num_rows())?,
                options: Some(sort.options),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let indices = lexsort_to_indices(&columns, None)?;
    let rows = indices.values();
    let comparator = LexicographicalComparator::try_new(&columns)?;

    // Move each cut by at most 5% of one writer's share. Even if its two
    // cuts move apart, a writer gets at most about 10% extra sampled rows.
    let tolerance = rows.len() / writers / 20;
    let mut bounds = vec![];
    for i in 1..writers {
        let target = i * rows.len() / writers;
        let key = rows[target] as usize;
        let before = rows.partition_point(|&row| comparator.compare(row as usize, key).is_lt());
        let after = rows.partition_point(|&row| !comparator.compare(row as usize, key).is_gt());
        let at = if target - before < after - target {
            before
        } else {
            after
        };
        if at == 0 || at == rows.len() || at.abs_diff(target) > tolerance {
            return Ok(None);
        }
        // DataFusion includes the split point in the range on its right.
        let values = columns
            .iter()
            .map(|column| ScalarValue::try_from_array(&column.values, rows[at] as usize))
            .collect::<Result<Vec<_>>>()?;
        bounds.push(SplitPoint::new(values));
    }
    Ok(Some(bounds))
}

#[expect(
    clippy::disallowed_methods,
    reason = "bound the optional sort by the query pool as in rewrite planning"
)]
fn sort_fits(session: &dyn Session, decoded: u64) -> bool {
    match session.runtime_env().memory_pool.memory_limit() {
        MemoryLimit::Finite(bytes) => decoded <= bytes as u64 / 4,
        MemoryLimit::Infinite | MemoryLimit::Unknown => true,
    }
}

struct Key {
    first: usize,
    last: usize,
    count: usize,
}

fn key_rows(keys: &HashMap<u64, Key>) -> usize {
    keys.values().map(|key| key.count).sum()
}

fn partition_sample(
    sample: &RecordBatch,
    context: &IcebergWriteContext,
) -> Result<HashMap<u64, Key>> {
    let values = partition_value_exprs(&sample.schema(), context)?
        .into_iter()
        .map(|(_, expr)| expr.evaluate(sample)?.into_array(sample.num_rows()))
        .collect::<Result<Vec<_>>>()?;
    let mut hashes = vec![0; sample.num_rows()];
    create_hashes(
        &values,
        REPARTITION_RANDOM_STATE.random_state(),
        &mut hashes,
    )?;
    let mut keys = HashMap::new();
    for (row, hash) in hashes.into_iter().enumerate() {
        let window = row * KEY_WINDOWS / sample.num_rows();
        let key = keys.entry(hash).or_insert(Key {
            first: window,
            last: window,
            count: 0,
        });
        key.last = window;
        key.count += 1;
    }
    Ok(keys)
}

/// At a cut between windows, a key seen on both sides needs an open file
/// to avoid reopening. Count these intervals per actual hash destination.
/// Disjoint runs can have arbitrarily many keys without competing.
fn competes(keys: &HashMap<u64, Key>, writers: usize, capacity: usize) -> bool {
    let mut changes = vec![[0i32; KEY_WINDOWS]; writers];
    for (&hash, key) in keys {
        let writer = &mut changes[(hash % writers as u64) as usize];
        writer[key.first] += 1;
        writer[key.last] -= 1;
    }
    changes.iter().any(|writer| {
        let mut open = 0;
        writer.iter().any(|delta| {
            open += delta;
            open as usize > capacity
        })
    })
}

/// The input in writer column order, stripped of aliases. Arrow slices share
/// their backing buffers, so charge their logical bytes before concatenating.
struct ResidentInput<'a> {
    partitions: &'a [Vec<RecordBatch>],
    schema: SchemaRef,
    indices: Vec<usize>,
    rows: usize,
    decoded: u64,
}

impl<'a> ResidentInput<'a> {
    fn new(input: &'a Arc<dyn ExecutionPlan>) -> Option<Self> {
        let schema = input.schema();
        let mut indices: Vec<_> = (0..schema.fields().len()).collect();
        let mut source = input;
        while let Some(projection) = source.downcast_ref::<ProjectionExec>() {
            for index in &mut indices {
                let mut expr = &projection.expr().get(*index)?.expr;
                // Assigning a client string/binary column to the table can change
                // only its Arrow representation. Apply that cast to the sample.
                if let Some(cast) = expr.downcast_ref::<CastExpr>() {
                    let from = cast.expr().data_type(&projection.input().schema()).ok()?;
                    if !matches!(
                        (from, cast.cast_type()),
                        (DataType::Utf8 | DataType::LargeUtf8, DataType::Utf8View)
                            | (
                                DataType::Binary | DataType::LargeBinary,
                                DataType::BinaryView
                            )
                    ) {
                        return None;
                    }
                    expr = cast.expr();
                }
                *index = expr.downcast_ref::<Column>()?.index();
            }
            source = projection.input();
        }
        let scan = source.downcast_ref::<DataSourceExec>()?;
        if scan.fetch().is_some() {
            return None;
        }
        let memory = scan.data_source().downcast_ref::<MemorySourceConfig>()?;
        if let Some(projection) = memory.projection() {
            for index in &mut indices {
                *index = *projection.get(*index)?;
            }
        }
        let rows: usize = memory
            .partitions()
            .iter()
            .flatten()
            .map(RecordBatch::num_rows)
            .sum();
        if rows < VALUE_WINDOWS {
            return None;
        }
        let decoded = memory_scan_bytes(input.as_ref())?;
        Some(Self {
            partitions: memory.partitions(),
            schema,
            indices,
            rows,
            decoded,
        })
    }

    fn values(&self, range: bool) -> Option<RecordBatch> {
        let width = (self.decoded as usize).div_ceil(self.rows).max(1);
        // The compression trial needs 4096 rows. Keep the larger sample for
        // range planning, which uses it to place split points.
        let limit = if range {
            WINDOW_ROWS
        } else {
            MIN_SAMPLE_ROWS / VALUE_WINDOWS
        };
        let length = (SAMPLE_BYTES / width / VALUE_WINDOWS).min(limit);
        self.sample(&self.schema, &self.indices, VALUE_WINDOWS, length)
    }

    fn keys(&self, sources: &[String], windows: usize) -> Option<RecordBatch> {
        let projection = sources
            .iter()
            .map(|name| self.schema.index_of(name))
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let schema = Arc::new(self.schema.project(&projection).ok()?);
        let indices = projection
            .into_iter()
            .map(|i| self.indices[i])
            .collect::<Vec<_>>();
        self.sample(&schema, &indices, windows, WINDOW_ROWS)
    }

    fn sample(
        &self,
        schema: &SchemaRef,
        indices: &[usize],
        windows: usize,
        limit: usize,
    ) -> Option<RecordBatch> {
        let rows = self.rows;
        let length = limit.min(rows / windows);
        let mut batches = self.partitions.iter().flatten();
        if length == 0 {
            return None;
        }
        let mut batch = batches.next()?;
        let mut offset = 0;
        let mut remaining = SAMPLE_BYTES;
        // Tiny IPC batches can otherwise create thousands of arrays per column.
        let mut metadata = SAMPLE_BYTES;
        let mut slices = vec![];
        for window in 0..windows {
            // Stagger the offsets within equal strata. Sampling the same offset
            // in each can pick only one of two alternating sets of keys. An odd
            // stride visits every offset bin for a power-of-two window count.
            let room = rows / windows - length;
            let offset_in_window = ((window * 37) % windows) * room / windows;
            let mut start = rows * window / windows + offset_in_window;
            let end = start + length;
            while start < end {
                while offset + batch.num_rows() <= start {
                    offset += batch.num_rows();
                    batch = batches.next()?;
                }
                let count = (end - start).min(offset + batch.num_rows() - start);
                metadata = metadata.checked_sub(
                    indices.len() * std::mem::size_of::<datafusion::arrow::array::ArrayData>(),
                )?;
                let mut columns = Vec::with_capacity(indices.len());
                for (&index, field) in indices.iter().zip(schema.fields()) {
                    let array = batch.columns().get(index)?.slice(start - offset, count);
                    let size = match array.data_type() {
                        DataType::Utf8View => array.as_string_view().total_bytes_len() + 16 * count,
                        DataType::BinaryView => {
                            array.as_binary_view().total_bytes_len() + 16 * count
                        }
                        _ => array.to_data().get_slice_memory_size().ok()?,
                    };
                    remaining = remaining.checked_sub(size)?;
                    columns.push(if array.data_type() == field.data_type() {
                        array
                    } else {
                        cast(&array, field.data_type()).ok()?
                    });
                }
                slices.push(RecordBatch::try_new(Arc::clone(schema), columns).ok()?);
                start += count;
            }
        }
        concat_batches(schema, &slices).ok()
    }
}

fn trial_encoding(
    props: WriterProperties,
    sample: &RecordBatch,
    default_level: bool,
    multiple_keys: bool,
    encoding: &mut SampledEncoding,
) -> Option<usize> {
    if sample.num_rows() < MIN_SAMPLE_ROWS {
        return None;
    }
    let schema = ArrowSchemaConverter::new()
        .with_coerce_types(props.coerce_types())
        .convert(sample.schema().as_ref())
        .ok()?;
    let props = integer_encodings(props, &schema, Some(sample));
    let props = bounded_by_rows(props, &schema, Some(sample.num_rows() as u64));
    // Hashing splits a large input into short per-key runs. The first
    // run can be too small to test a dictionary for a large file.
    if multiple_keys {
        encoding.plain = plain_columns(&props, &schema, Some(sample));
    }
    let measured = measure(&props, sample, default_level);
    encoding.uncompressed = measured.uncompressed;
    encoding.fast_zstd = measured.fast_zstd;
    measured.bytes
}

/// Sample the original batches once the writer is placed. If the memory
/// pool is busy, keep the table codec and let the writer stream normally.
pub(in crate::physical_plan) async fn trial_on_writer(
    input: SendableRecordBatchStream,
    rows: usize,
    context: &TaskContext,
    options: &IcebergWriterExecOptions,
    table: &IcebergWriteContext,
) -> Result<(SendableRecordBatchStream, SampledEncoding)> {
    let (stream, sample) = sample_stream(input, rows, context).await?;
    let mut encoding = SampledEncoding::default();
    if let Some(sample) = sample {
        let props = options.properties(table);
        let default_level = options.compression_level(&props).is_none();
        trial_encoding(
            options.parquet_properties(&props, &[])?,
            &sample,
            default_level,
            false,
            &mut encoding,
        );
    }
    Ok((stream, encoding))
}

/// Keep the batch boundaries and poll the rest of the stream even after
/// seeing all the rows. A late error must still fail the write.
async fn sample_stream(
    mut input: SendableRecordBatchStream,
    rows: usize,
    context: &TaskContext,
) -> Result<(SendableRecordBatchStream, Option<RecordBatch>)> {
    let held = MemoryConsumer::new("IcebergCompressionTrial").register(context.memory_pool());
    if held.try_grow_optional(MAX_PREFETCH_BYTES).is_err() {
        return Ok((input, None));
    }
    let mut memory = RecordBatchMemoryTracker::new();
    let mut batches = Vec::new();
    // Stop at a sample's worth of batches even for very small or empty
    // batches. Array metadata can outweigh the actual rows.
    let mut seen = 0;
    let schema = input.schema();
    while seen < rows
        && let Some(batch) = input.try_next().await?
    {
        memory.count_batch_with_array_overhead(&batch);
        let count = batch.num_rows();
        batches.push(batch);
        if memory.memory_usage() > MAX_PREFETCH_BYTES || batches.len() > MIN_SAMPLE_ROWS {
            break;
        }
        seen += count;
    }
    let sample = if seen == rows {
        let input = ResidentInput {
            partitions: std::slice::from_ref(&batches),
            schema: Arc::clone(&schema),
            indices: (0..schema.fields().len()).collect(),
            rows,
            decoded: memory.memory_usage() as u64,
        };
        input.sample(
            &schema,
            &input.indices,
            VALUE_WINDOWS,
            MIN_SAMPLE_ROWS / VALUE_WINDOWS,
        )
    } else {
        None
    };
    // The batch that crossed the cap is the one in flight. Don't request
    // another until the writer has consumed the entire reserved prefix.
    held.resize(memory.memory_usage().min(MAX_PREFETCH_BYTES));
    let prefix = futures::stream::iter(batches).map(move |batch| {
        memory.uncount_batch_with_array_overhead(&batch);
        held.resize(memory.memory_usage().min(MAX_PREFETCH_BYTES));
        Ok(batch)
    });
    let stream = RecordBatchStreamAdapter::new(schema, prefix.chain(input));
    Ok((Box::pin(stream), sample))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, BinaryArray, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use parquet::file::properties::WriterProperties;

    use super::*;

    fn stream(batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            batches[0].schema(),
            futures::stream::iter(batches.into_iter().map(Ok)),
        ))
    }

    #[tokio::test]
    async fn writer_trial_replays_slices_and_releases_shared_buffers() -> Result<()> {
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..16384)) as ArrayRef,
        )])?;
        let batches = vec![batch.slice(0, 4001), batch.slice(4001, 12383)];
        for limit in [1, MAX_PREFETCH_BYTES] {
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::new(GreedyMemoryPool::new(limit)))
                .build_arc()?;
            let ctx = TaskContext::default().with_runtime(runtime);
            let (mut replay, sample) = sample_stream(stream(batches.clone()), 16384, &ctx).await?;
            assert_eq!(sample.is_some(), limit > 1);
            assert_eq!(replay.try_next().await?, Some(batches[0].clone()));
            let reserved = ctx.memory_pool().reserved();
            if limit > 1 {
                assert!((16384 * 8..2 * 16384 * 8).contains(&reserved));
            } else {
                assert_eq!(reserved, 0);
            }
            assert_eq!(replay.try_next().await?, Some(batches[1].clone()));
            assert!(replay.try_next().await?.is_none());
            assert_eq!(ctx.memory_pool().reserved(), 0);
            let (cancelled, _) = sample_stream(stream(batches.clone()), 16384, &ctx).await?;
            drop(cancelled);
            assert_eq!(ctx.memory_pool().reserved(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn writer_trial_preserves_errors_before_and_after_the_final_row() -> Result<()> {
        let ctx = TaskContext::default();
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..4096)) as ArrayRef,
        )])?;
        for rows in [4096, 8192] {
            let input = RecordBatchStreamAdapter::new(
                batch.schema(),
                futures::stream::iter([
                    Ok(batch.clone()),
                    datafusion_common::exec_err!("upstream failed"),
                ]),
            );
            let result = sample_stream(Box::pin(input), rows, &ctx).await;
            let error = match result {
                Ok((mut replay, _)) => {
                    assert_eq!(rows, 4096);
                    assert_eq!(replay.try_next().await?, Some(batch.clone()));
                    replay.try_next().await.err().ok_or_else(|| {
                        datafusion_common::internal_datafusion_err!("missing stream failure")
                    })?
                }
                Err(error) => {
                    assert_eq!(rows, 8192);
                    error
                }
            };
            assert!(error.to_string().contains("upstream failed"));
            assert_eq!(ctx.memory_pool().reserved(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn writer_trial_skips_oversized_shared_buffers() -> Result<()> {
        let ctx = TaskContext::default();
        let values =
            BinaryArray::from_iter_values((0..4096).map(|_| [123u8; MAX_PREFETCH_BYTES / 4096]));
        let batch = RecordBatch::try_from_iter([("data", Arc::new(values) as ArrayRef)])?;
        // Slices pin the entire backing buffer even when the slice is tiny.
        let batches = vec![batch.slice(0, 1), batch.slice(1, 4095)];
        let (replay, sample) = sample_stream(stream(batches.clone()), 4096, &ctx).await?;
        assert!(sample.is_none());
        assert_eq!(replay.try_collect::<Vec<_>>().await?, batches);
        assert_eq!(ctx.memory_pool().reserved(), 0);
        Ok(())
    }

    #[test]
    fn partition_bounds_follow_the_first_key_on_the_right() -> Result<()> {
        use datafusion::physical_expr::PhysicalSortExpr;

        let order = LexOrdering::new([
            PhysicalSortExpr::new_default(Arc::new(Column::new("a", 0))),
            PhysicalSortExpr::new_default(Arc::new(Column::new("b", 1))).desc(),
        ])
        .ok_or_else(|| datafusion_common::internal_datafusion_err!("missing order"))?;
        let bounds = |left: usize| {
            let batch = RecordBatch::try_from_iter([
                ("a", Arc::new(Int64Array::from(vec![1; 100])) as ArrayRef),
                (
                    "b",
                    Arc::new(Int64Array::from_iter_values(
                        (0..100).map(|i| if i < left { 2 } else { 1 }),
                    )) as ArrayRef,
                ),
            ])?;
            balanced_bounds(&batch, &order, 2)
        };
        let split = SplitPoint::new(vec![ScalarValue::from(1_i64), ScalarValue::from(1_i64)]);
        for left in [48, 50, 52] {
            assert_eq!(bounds(left)?, Some(vec![split.clone()]));
        }
        for left in [0, 25, 47, 53, 75, 100] {
            assert!(bounds(left)?.is_none());
        }
        Ok(())
    }

    #[test]
    fn wide_payloads_do_not_hide_recurring_keys() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("payload", DataType::Binary, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values((0..4096).map(|i| i % 64))),
                Arc::new(BinaryArray::from_iter_values((0..4096).map(|_| [42; 2048]))),
            ],
        )?;
        let input: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;
        let view: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![
                (
                    Arc::new(Column::new("key", 0))
                        as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                    "part".into(),
                ),
                (
                    Arc::new(CastExpr::new(
                        Arc::new(Column::new("payload", 1)),
                        DataType::BinaryView,
                        None,
                    )),
                    "body".into(),
                ),
            ],
            Arc::clone(&input),
        )?);
        let Some(source) = ResidentInput::new(&view) else {
            return datafusion_common::internal_err!("expected a view cast");
        };
        assert_eq!(
            source
                .keys(&["part".into()], KEY_WINDOWS)
                .map(|batch| batch.num_rows()),
            Some(4096)
        );
        assert!(
            source
                .values(false)
                .is_none_or(|batch| batch.num_rows() < MIN_SAMPLE_ROWS)
        );
        let computed: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![(
                datafusion::physical_expr::expressions::lit(1_i64),
                "constant".to_string(),
            )],
            input,
        )?);
        assert!(ResidentInput::new(&computed).is_none());
        Ok(())
    }

    #[test]
    fn optional_clustering_leaves_headroom_for_the_writer() -> Result<()> {
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionContext;

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(64 << 20, 1.0)
            .build_arc()?;
        let session = SessionContext::new_with_config_rt(Default::default(), runtime).state();
        assert!(sort_fits(&session, 16 << 20));
        assert!(!sort_fits(&session, (16 << 20) + 1));
        Ok(())
    }

    #[test]
    fn concurrent_keys_are_counted_at_each_writer() {
        let mut keys = (0..64)
            .map(|hash| {
                (
                    hash,
                    Key {
                        first: 0,
                        last: 4,
                        count: 2,
                    },
                )
            })
            .collect::<HashMap<_, _>>();
        assert!(competes(&keys, 1, 32));
        assert!(!competes(&keys, 2, 32));
        keys.remove(&63);
        keys.insert(
            64,
            Key {
                first: 3,
                last: 5,
                count: 2,
            },
        );
        assert!(competes(&keys, 2, 32));
        keys.insert(
            64,
            Key {
                first: 4,
                last: 6,
                count: 2,
            },
        );
        assert!(!competes(&keys, 2, 32));
    }

    #[tokio::test]
    async fn codec_trials_span_the_projected_input_independent_of_batch_boundaries() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("bytes", DataType::Binary, false),
        ]));
        let mut state = 42u64;
        let binary = BinaryArray::from_iter_values((0..16384).map(|_| {
            let mut value = [0; 128];
            for byte in &mut value {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *byte = state as u8;
            }
            value
        }));
        let batch = |body: BinaryArray| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(0..16384)) as ArrayRef,
                    Arc::new(body),
                ],
            )
        };
        let random = batch(binary)?;
        let zeros = batch(BinaryArray::from_iter_values((0..16384).map(|_| [0; 128])))?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(Default::default()))
            .build();
        for (chunks, skip) in [
            ([&random, &random], true),
            ([&random, &zeros], false),
            ([&zeros, &random], false),
        ] {
            for size in [101, 1024, 16384] {
                let batches = chunks
                    .into_iter()
                    .flat_map(|b| {
                        (0..16384)
                            .step_by(size)
                            .map(move |i| b.slice(i, size.min(16384 - i)))
                    })
                    .collect();
                let input: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(
                    &[batches],
                    Arc::clone(&schema),
                    Some(vec![1]),
                )?;
                let Some(sample) = ResidentInput::new(&input).and_then(|input| input.values(false))
                else {
                    return datafusion_common::internal_err!("expected resident input");
                };
                let ctx = Arc::new(TaskContext::default());
                let (_, on_writer) =
                    sample_stream(input.execute(0, Arc::clone(&ctx))?, 32768, &ctx).await?;
                assert_eq!(on_writer.as_ref(), Some(&sample));
                assert_eq!(sample.num_rows(), MIN_SAMPLE_ROWS);
                assert_eq!(sample.num_columns(), 1);
                assert_eq!(
                    !measure(&props, &sample, true).uncompressed.is_empty(),
                    skip
                );
            }
        }
        Ok(())
    }
}
