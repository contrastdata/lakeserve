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
use datafusion::arrow::compute::{cast, concat_batches};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::common::hash_utils::create_hashes;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::REPARTITION_RANDOM_STATE;
use lakeserve_common_datafusion::session::parallelism::spread_partitions;
use parquet::arrow::ArrowSchemaConverter;
use parquet::basic::Compression;
use parquet::schema::types::ColumnPath;

use super::{compressed, memory_scan_bytes, memory_writers, writer_count};
use crate::operations::write::compression::{MIN_SAMPLE_ROWS, measure};
use crate::operations::write::encoding::{bounded_by_rows, integer_encodings, plain_columns};
use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::write_requirements::{
    FANOUT_ENABLED, WriteCommand, WriteDistribution, partition_value_exprs,
    table_write_requirements,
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

pub(in crate::physical_plan) struct MemoryWrite {
    pub(super) bytes: u64,
    pub(super) writers: usize,
    pub(super) partitions: Option<u64>,
    pub(super) range_sample: Option<RecordBatch>,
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
            .keys(sources)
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
    let sample = if range || trial {
        input.values(range)
    } else {
        None
    };
    if adaptive {
        let mut encoding = SampledEncoding::default();
        if trial
            && let Some(sample) = sample.as_ref().filter(|s| s.num_rows() >= MIN_SAMPLE_ROWS)
            && let Ok(schema) = ArrowSchemaConverter::new()
                .with_coerce_types(props.coerce_types())
                .convert(sample.schema().as_ref())
        {
            let props = integer_encodings(props, &schema, Some(sample));
            let props = bounded_by_rows(props, &schema, Some(sample.num_rows() as u64));
            // Hashing splits a large input into short per-key runs. The first
            // run can be too small to test a dictionary for a large file.
            if partitions.as_ref().is_some_and(|keys| keys.len() > 1) {
                encoding.plain = plain_columns(&props, &schema, Some(sample));
            }
            let default_level = options.compression_level(&properties).is_none();
            let measured = measure(&props, sample, default_level);
            encoding.uncompressed = measured.uncompressed;
            encoding.fast_zstd = measured.fast_zstd;
            if let Some(size) = measured.bytes {
                bytes = (size as u64).saturating_mul(rows as u64) / sample.num_rows() as u64;
            }
        }
        options.sampled_encoding = Some(encoding);
    }
    let cores = spread_partitions(session.config());
    let distributes = !matches!(
        options.requirements.distribution,
        WriteDistribution::Unspecified
    ) || !options.requirements.ordering.is_empty();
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
    Ok(Some(MemoryWrite {
        bytes,
        writers,
        partitions: spread,
        range_sample: if range { sample } else { None },
    }))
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
    memory: &'a MemorySourceConfig,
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
            memory,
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

    fn keys(&self, sources: &[String]) -> Option<RecordBatch> {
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
        self.sample(&schema, &indices, KEY_WINDOWS, WINDOW_ROWS)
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
        let mut batches = self.memory.partitions().iter().flatten();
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

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, BinaryArray, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use parquet::file::properties::WriterProperties;

    use super::*;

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
            source.keys(&["part".into()]).map(|batch| batch.num_rows()),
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

    #[test]
    fn codec_trials_span_the_projected_input_independent_of_batch_boundaries() -> Result<()> {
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
