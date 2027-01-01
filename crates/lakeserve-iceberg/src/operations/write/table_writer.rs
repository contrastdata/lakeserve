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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::array::{ArrayRef, UInt32Array};
use datafusion::arrow::compute::{partition, take_record_batch};
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion_common::{DataFusionError, Result};
use lakeserve_common_datafusion::schema_evolution::{
    StructFieldMatching, cast_array_with_schema_evolution_relaxed_tz,
};
use object_store::path::Path as ObjectPath;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::equality_index::{IndexConfig, IndexWriter};
use crate::operations::write::arrow_parquet::{ArrowParquetWriter, ParquetObjectSink};
use crate::operations::write::base_writer::DataFileWriter;
use crate::operations::write::config::WriterConfig;
use crate::operations::write::file_writer::location_generator::DefaultLocationGenerator;
use crate::operations::write::memory::{SpillablePages, WriterMemory};
use crate::operations::write::partition::build_partition_dir;
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::operations::write::variant_shredding::{
    VariantShreddingPlan, apply_variant_shredding_plan, build_variant_shredding_plan,
    unshred_shredded_variants_for_write,
};
use crate::physical_plan::write_location::DataLocation;
use crate::physical_plan::write_requirements::partition_value_column;
use crate::spec::DataFile;
use crate::spec::schema::Schema as IcebergSchema;
use crate::spec::types::values::Literal;
use crate::utils::conversions::array_value_to_literal;

/// The estimate of a row group in progress past which a file that has not reached its target
/// writes it before taking more rows: the estimate counts the values of the pages that have not
/// filled yet as they are, not compressed, so a larger one says little about the file.
const MIN_CALIBRATED_ROW_GROUP: u64 = 1 << 20;

/// A calibrated row group can finish a file at three quarters of its target.
pub(crate) fn file_close_threshold(target: u64) -> u64 {
    target - target / 4
}

/// How long a writer waits for room for what its files hold before it fails: a full server frees
/// memory as uploads finish and other operators spill. Scans read ahead while their writers
/// wait, so a longer wait would let a stalled write grow past the server's hard limit.
const MEMORY_WAIT: Duration = Duration::from_secs(5);

/// The first pause of a writer waiting for room; each next one is as long as all before it.
const FIRST_MEMORY_PAUSE: Duration = Duration::from_millis(10);

/// The longest pause of a writer waiting for room.
const LONGEST_MEMORY_PAUSE: Duration = Duration::from_millis(500);

enum PartitionWriterState {
    Pending {
        batches: Vec<RecordBatch>,
        num_rows: usize,
    },
    Open {
        writer: Box<ArrowParquetWriter<ParquetObjectSink>>,
        file_path: String,
        variant_shredding_plan: Option<VariantShreddingPlan>,
        pages: SpillablePages,
    },
}

impl PartitionWriterState {
    /// The bytes this state holds outside its file's pages.
    fn floor(&self) -> usize {
        match self {
            Self::Pending { batches, .. } => {
                batches.iter().map(|b| b.get_array_memory_size()).sum()
            }
            Self::Open { writer, pages, .. } => {
                writer.memory_size().saturating_sub(pages.resident()) + pages.metadata_size()
            }
        }
    }

    /// The encoded size of the row group in progress.
    fn in_progress_size(&self) -> usize {
        match self {
            Self::Pending { .. } => 0,
            Self::Open { writer, .. } => writer.in_progress_size(),
        }
    }

    fn pages(&self) -> Option<&SpillablePages> {
        match self {
            Self::Pending { .. } => None,
            Self::Open { pages, .. } => Some(pages),
        }
    }
}

struct PartitionWriter {
    partition_values: Vec<Option<Literal>>,
    partition_dir: String,
    state: PartitionWriterState,
    /// When rows were last written to it, by the writer's count of writes.
    last_used: u64,
}

/// File indexing and memory use of a table writer.
#[derive(Debug, Default, Clone, Copy)]
pub struct WriterStats {
    /// Files closed before they filled, as a writer kept the most files open it may or the pool
    /// refused what its open files hold.
    pub files_closed_for_memory: usize,
    /// Row groups ended early to free memory, in files that stay open.
    pub row_groups_ended_for_memory: usize,
    /// The time spent waiting for the pool to have room for what the files hold.
    pub memory_wait: Duration,
    /// Times a file's pages moved to disk.
    pub page_spills: usize,
    /// Companions successfully published, and their total bytes.
    pub equality_indexes_written: usize,
    pub equality_index_bytes: usize,
    /// Marked files whose companion could not be built or published.
    pub equality_indexes_skipped: usize,
}

/// Writes a stream of rows into data files that roll at the target size, one file at a time
/// per partition.
///
/// Rows carry their transformed partition values in the columns the plan projects for them.
/// With `fanout`, a file stays open for every partition seen; otherwise the input is clustered
/// by partition and a partition's file is closed when the next partition starts.
pub struct IcebergTableWriter {
    pub store: Arc<dyn object_store::ObjectStore>,
    pub config: WriterConfig,
    pub generator: DefaultLocationGenerator,
    location: DataLocation,
    /// Partition writers by the row-encoded partition values.
    writers: HashMap<Box<[u8]>, PartitionWriter>,
    memory: WriterMemory,
    equality_index: Option<Arc<IndexWriter>>,
    lookup_dictionary: Vec<String>,
    narrow_column_pages: bool,
    writes: u64,
    /// Rows consumed by this writer across partitions and rolled files.
    rows_written: u64,
    stats: WriterStats,
    /// The spec's non-void fields with the input columns of their values, once seen.
    partition_columns: Option<Vec<(usize, usize)>>,
    converter: Option<RowConverter>,
    written: Vec<DataFile>,
    /// The files it opened, its own until it closes: deleted if it fails or is dropped first.
    uncommitted: UncommittedFiles,
    pub partition_spec_id: i32,
}

impl IcebergTableWriter {
    pub(crate) fn new(
        store: Arc<dyn object_store::ObjectStore>,
        root: ObjectPath,
        config: WriterConfig,
        partition_spec_id: i32,
        location: DataLocation,
        memory: WriterMemory,
    ) -> Self {
        Self {
            generator: DefaultLocationGenerator::new(root, location.layout.clone()),
            store,
            config,
            location,
            writers: HashMap::new(),
            memory,
            equality_index: None,
            lookup_dictionary: Vec::new(),
            narrow_column_pages: false,
            writes: 0,
            rows_written: 0,
            stats: WriterStats::default(),
            partition_columns: None,
            converter: None,
            written: Vec::new(),
            uncommitted: UncommittedFiles::default(),
            partition_spec_id,
        }
    }

    pub(crate) fn with_equality_index(
        mut self,
        config: Option<IndexConfig>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Self {
        self.equality_index = config.map(|config| Arc::new(IndexWriter::new(config, pool)));
        self
    }

    pub(crate) fn with_lookup_dictionary(mut self, column: Vec<String>) -> Self {
        self.lookup_dictionary = column;
        self
    }

    /// Whether the narrow columns of each file get longer data pages than its row limit allows
    /// (`encoding::narrow_column_pages`).
    pub(crate) fn with_narrow_column_pages(mut self, enabled: bool) -> Self {
        self.narrow_column_pages = enabled;
        self
    }

    pub async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let aligned = self.align(batch)?;
        let partition_columns = self
            .partition_columns(batch)
            .map_err(DataFusionError::Execution)?;
        let written = if partition_columns.is_empty() {
            self.write_partition(&[], &[], 0, aligned).await
        } else {
            let values = partition_columns
                .iter()
                .map(|(_, column)| Arc::clone(batch.column(*column)))
                .collect::<Vec<_>>();
            if self.config.fanout {
                self.write_fanout(&values, aligned).await
            } else {
                self.write_clustered(&values, aligned).await
            }
        };
        written?;
        self.reserve().await
    }

    /// Reserves what the open files hold: the pages of their row groups, which move to disk,
    /// largest first, while the pool refuses them, what the files hold outside their pages, and
    /// the flush of the largest row group in progress. While the pool refuses those, pages move
    /// to disk, the largest row group ends early if it is no smaller than
    /// [`Self::min_early_row_group`], files close, least recently written first, while more than
    /// one is open or another is about to, and then the writer waits for room, as uploads finish and the server frees
    /// memory, for up to [`MEMORY_WAIT`].
    async fn reserve(&mut self) -> Result<()> {
        self.reserve_with_extra(0).await
    }

    /// Reserves as [`Self::reserve`] does, with `extra` bytes for a file about to open: then
    /// every open file may close for it.
    async fn reserve_with_extra(&mut self, extra: usize) -> Result<()> {
        let keep_open = usize::from(extra == 0);
        self.reserve_pages()?;
        let mut waited = Duration::ZERO;
        loop {
            let (held, flush) = self.floor();
            let Err(error) = self.memory.reserve_writer_floor(held + extra, flush) else {
                return Ok(());
            };
            if self
                .equality_index
                .as_ref()
                .is_some_and(|index| index.discard())
            {
                continue;
            }
            if let Some(pages) = self
                .writers
                .values()
                .filter_map(|writer| writer.state.pages())
                .filter(|pages| pages.resident() > 0)
                .max_by_key(|pages| pages.resident())
            {
                pages.spill()?;
                self.stats.page_spills += 1;
                self.reserve_pages()?;
                continue;
            }
            if flush >= self.min_early_row_group() && self.end_largest_row_group().await? {
                self.stats.row_groups_ended_for_memory += 1;
                self.reserve_pages()?;
                continue;
            }
            // Every open file holds its encoders and Bloom filters outside its pages: with more
            // than one open, or another about to open, the least recently written closes,
            // however small, before the writer waits or fails.
            if self.writers.len() > keep_open && self.close_least_recent_file().await? {
                self.stats.files_closed_for_memory += 1;
                self.reserve_pages()?;
                continue;
            }
            // A query the server cancelled is refused everything from then on.
            if waited >= MEMORY_WAIT || self.memory.cancelled() {
                return Err(error);
            }
            let pause = (waited + FIRST_MEMORY_PAUSE).min(LONGEST_MEMORY_PAUSE);
            tokio::time::sleep(pause).await;
            waited += pause;
            self.stats.memory_wait += pause;
        }
    }

    /// Closes the file of the partition written least recently, if one is open.
    async fn close_least_recent_file(&mut self) -> Result<bool> {
        let oldest = self
            .writers
            .iter()
            .min_by_key(|(_, writer)| writer.last_used)
            .map(|(key, _)| key.clone());
        let Some(writer) = oldest.and_then(|key| self.writers.remove(&key)) else {
            return Ok(false);
        };
        Box::pin(self.flush_partition(writer))
            .await
            .map_err(DataFusionError::Execution)?;
        Ok(true)
    }

    /// The smallest row group that ends early for memory, a sixteenth of the row group size
    /// limit, so that a write in a full server still writes row groups worth reading; without a
    /// limit in bytes, row groups do not end early.
    fn min_early_row_group(&self) -> usize {
        self.config
            .writer_properties
            .max_row_group_bytes()
            .map_or(usize::MAX, |bytes| bytes / 16)
    }

    /// Ends the largest row group in progress, whose flush is reserved ahead, if it can end.
    async fn end_largest_row_group(&mut self) -> Result<bool> {
        let largest = self
            .writers
            .values_mut()
            .max_by_key(|writer| writer.state.in_progress_size());
        let Some(PartitionWriter {
            state: PartitionWriterState::Open { writer, .. },
            ..
        }) = largest
        else {
            return Ok(false);
        };
        writer
            .end_row_group()
            .await
            .map_err(DataFusionError::Execution)
    }

    fn reserve_pages(&mut self) -> Result<()> {
        let Self {
            memory,
            writers,
            stats,
            ..
        } = self;
        let resident = |writers: &HashMap<Box<[u8]>, PartitionWriter>| {
            writers
                .values()
                .filter_map(|writer| writer.state.pages())
                .map(SpillablePages::resident)
                .sum::<usize>()
        };
        memory.resize_pages(resident(writers), || {
            if self
                .equality_index
                .as_ref()
                .is_some_and(|index| index.discard())
            {
                return Ok(Some(resident(writers)));
            }
            let Some(largest) = writers
                .values()
                .filter_map(|writer| writer.state.pages())
                .filter(|pages| pages.resident() > 0)
                .max_by_key(|pages| pages.resident())
            else {
                return Ok(None);
            };
            largest.spill()?;
            stats.page_spills += 1;
            Ok(Some(resident(writers)))
        })
    }

    /// What the open files hold outside their pages, and the encoded size of the largest row
    /// group in progress, which its flush gathers in memory.
    fn floor(&self) -> (usize, usize) {
        let states = self.writers.values().map(|writer| &writer.state);
        let held = states
            .clone()
            .map(PartitionWriterState::floor)
            .sum::<usize>();
        let flush = states
            .map(PartitionWriterState::in_progress_size)
            .max()
            .unwrap_or_default();
        (held, flush)
    }

    /// Writes runs of equal partition values in turn.
    async fn write_clustered(&mut self, values: &[ArrayRef], batch: RecordBatch) -> Result<()> {
        let runs = partition(values)?;
        let rows = self
            .convert_partition_values(values)
            .map_err(DataFusionError::Execution)?;
        for run in runs.ranges() {
            let key = rows.row(run.start);
            if !self.writers.contains_key(key.as_ref()) {
                for (_, writer) in std::mem::take(&mut self.writers) {
                    self.flush_partition(writer)
                        .await
                        .map_err(DataFusionError::Execution)?;
                }
            }
            let rows_in_run = batch.slice(run.start, run.end - run.start);
            self.write_partition(key.as_ref(), values, run.start, rows_in_run)
                .await?;
        }
        Ok(())
    }

    /// Writes the rows of every partition in the batch to that partition's file.
    async fn write_fanout(&mut self, values: &[ArrayRef], batch: RecordBatch) -> Result<()> {
        let rows = self
            .convert_partition_values(values)
            .map_err(DataFusionError::Execution)?;
        let mut groups: HashMap<&[u8], Vec<u32>> = HashMap::new();
        for (index, row) in rows.iter().enumerate() {
            groups.entry(row.data()).or_default().push(index as u32);
        }
        if groups.len() == 1 {
            return self
                .write_partition(rows.row(0).as_ref(), values, 0, batch)
                .await;
        }
        for (key, indices) in groups {
            let first = indices[0] as usize;
            let rows_in_group = take_record_batch(&batch, &UInt32Array::from(indices))?;
            self.write_partition(key, values, first, rows_in_group)
                .await?;
        }
        Ok(())
    }

    fn convert_partition_values(
        &mut self,
        values: &[ArrayRef],
    ) -> Result<datafusion::arrow::row::Rows, String> {
        let converter = match &mut self.converter {
            Some(converter) => converter,
            None => self.converter.insert(
                RowConverter::new(
                    values
                        .iter()
                        .map(|array| SortField::new(array.data_type().clone()))
                        .collect(),
                )
                .map_err(|e| e.to_string())?,
            ),
        };
        converter.convert_columns(values).map_err(|e| e.to_string())
    }

    /// The spec's non-void fields and the input columns holding their values.
    fn partition_columns(&mut self, batch: &RecordBatch) -> Result<Vec<(usize, usize)>, String> {
        if let Some(columns) = &self.partition_columns {
            return Ok(columns.clone());
        }
        let columns = self
            .config
            .partition_spec
            .fields
            .iter()
            .enumerate()
            .filter(|(_, field)| field.transform != crate::spec::Transform::Void)
            .map(|(index, field)| {
                let name = partition_value_column(index);
                batch
                    .schema()
                    .index_of(&name)
                    .map(|column| (index, column))
                    .map_err(|_| format!("missing partition value column {name} of {}", field.name))
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.partition_columns = Some(columns.clone());
        Ok(columns)
    }

    /// Writes rows of one partition, whose values are those of `values` at `row`; opens the
    /// partition's file first and closes it once it reaches the target size.
    async fn write_partition(
        &mut self,
        key: &[u8],
        values: &[ArrayRef],
        row: usize,
        batch: RecordBatch,
    ) -> Result<()> {
        let (key, mut partition) = if let Some(entry) = self.writers.remove_entry(key) {
            entry
        } else {
            if self.writers.len() >= self.config.fanout_max_open_files.max(1)
                && self.close_least_recent_file().await?
            {
                self.stats.files_closed_for_memory += 1;
                self.reserve().await?;
            }
            let partition_values = self
                .partition_literals(values, row)
                .map_err(DataFusionError::Execution)?;
            let partition_dir = build_partition_dir(
                &self.config.partition_spec,
                &self.config.iceberg_schema,
                &partition_values,
            )
            .map_err(DataFusionError::Execution)?;
            let state = self
                .new_partition_writer_state(&batch, &partition_dir)
                .await
                .map_err(DataFusionError::Execution)?;
            (
                key.into(),
                PartitionWriter {
                    partition_values,
                    partition_dir,
                    state,
                    last_used: 0,
                },
            )
        };
        let rows = batch.num_rows() as u64;
        self.rows_written = self.rows_written.saturating_add(rows);
        self.writes += 1;
        partition.last_used = self.writes;
        partition.state = self
            .write_partition_state(partition.state, batch, &partition.partition_dir)
            .await
            .map_err(DataFusionError::Execution)?;
        let target = self.config.target_file_size_bytes;
        // A sorted merge can end a batch a few rows short of the end of
        // the input. Avoid rolling the file or its last row group just for
        // those rows. Row group limits, partition changes and memory pressure
        // still close them as usual.
        let short_tail = self
            .config
            .max_rows
            .is_some_and(|max| max > self.rows_written && max - self.rows_written <= rows / 10);
        let full = match &mut partition.state {
            PartitionWriterState::Open { writer, .. }
                if !short_tail
                    && (writer.expected_size() >= target
                        || writer.in_progress_size() as u64
                            >= target.max(MIN_CALIBRATED_ROW_GROUP)) =>
            {
                // The row group in progress is written once it seems to fill the file, or once
                // its estimate is too large to say how it compresses, its pages being compressed
                // as they fill: the file ends once what it wrote reaches three quarters of its
                // target, and otherwise takes another row group, sized by how the last one took.
                !writer
                    .end_row_group()
                    .await
                    .map_err(DataFusionError::Execution)?
                    || writer.written_size() >= file_close_threshold(target)
            }
            _ => false,
        };
        if full {
            self.flush_partition(partition)
                .await
                .map_err(DataFusionError::Execution)?;
        } else {
            self.writers.insert(key, partition);
        }
        self.reserve().await
    }

    /// The Iceberg partition tuple of `row`, with `None` for void fields.
    fn partition_literals(
        &self,
        values: &[ArrayRef],
        row: usize,
    ) -> Result<Vec<Option<Literal>>, String> {
        let spec = &self.config.partition_spec;
        let mut literals = vec![None; spec.fields.len()];
        let fields = self.partition_columns.iter().flatten();
        for ((index, _), array) in fields.zip(values) {
            let field = &spec.fields[*index];
            let source = self
                .config
                .iceberg_schema
                .field_by_id(field.source_id)
                .ok_or_else(|| format!("Unknown partition source field id {}", field.source_id))?;
            let result_type = field.transform.result_type(&source.field_type)?;
            literals[*index] =
                array_value_to_literal(array, row, &result_type).map_err(|error| {
                    format!(
                        "Failed to read partition field '{}' at row {row}: {error}",
                        field.name
                    )
                })?;
        }
        Ok(literals)
    }

    async fn new_partition_writer_state(
        &mut self,
        batch: &RecordBatch,
        partition_dir: &str,
    ) -> Result<PartitionWriterState, String> {
        if self.config.variant_shredding.enabled {
            Ok(PartitionWriterState::Pending {
                batches: Vec::new(),
                num_rows: 0,
            })
        } else {
            // The batch is held only while it is written, as by any operator it passes through:
            // what the file keeps of it the reservation after the write counts.
            let (writer, file_path, pages) = self
                .new_arrow_writer(batch.schema(), Some(batch), partition_dir, 0)
                .await?;
            Ok(PartitionWriterState::Open {
                writer: Box::new(writer),
                file_path,
                variant_shredding_plan: None,
                pages,
            })
        }
    }

    async fn write_partition_state(
        &mut self,
        state: PartitionWriterState,
        batch: RecordBatch,
        partition_dir: &str,
    ) -> Result<PartitionWriterState, String> {
        match state {
            PartitionWriterState::Pending {
                mut batches,
                mut num_rows,
            } => {
                num_rows += batch.num_rows();
                batches.push(batch);
                if num_rows >= self.config.variant_shredding.inference_buffer_size.max(1) {
                    self.open_and_write_pending_batches(batches, partition_dir)
                        .await
                } else {
                    Ok(PartitionWriterState::Pending { batches, num_rows })
                }
            }
            PartitionWriterState::Open {
                mut writer,
                file_path,
                variant_shredding_plan,
                pages,
            } => {
                let batch = if let Some(plan) = variant_shredding_plan.as_ref() {
                    apply_variant_shredding_plan(&batch, plan)?
                } else {
                    batch
                };
                writer.write_batch(&batch).await?;
                Ok(PartitionWriterState::Open {
                    writer,
                    file_path,
                    variant_shredding_plan,
                    pages,
                })
            }
        }
    }

    async fn open_and_write_pending_batches(
        &mut self,
        batches: Vec<RecordBatch>,
        partition_dir: &str,
    ) -> Result<PartitionWriterState, String> {
        let headroom: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        Box::pin(self.reserve_with_extra(headroom))
            .await
            .map_err(|e| e.to_string())?;
        let first_bytes = batches
            .first()
            .map_or(0, RecordBatch::get_array_memory_size);
        let plan = build_variant_shredding_plan(
            &self.config.table_schema,
            &batches,
            self.config.variant_shredding.inference_buffer_size,
            self.config.variant_shredding.inference_node_budget,
        )?;
        let plan = (!plan.is_noop()).then_some(plan);
        let mut batches = batches.into_iter().map(|batch| {
            if let Some(plan) = plan.as_ref() {
                apply_variant_shredding_plan(&batch, plan)
            } else {
                Ok(batch)
            }
        });
        let first = batches.next().transpose()?;
        let headroom =
            headroom - first_bytes + first.as_ref().map_or(0, RecordBatch::get_array_memory_size);
        let schema = first
            .as_ref()
            .map(|batch| batch.schema())
            .unwrap_or_else(|| self.config.table_schema.clone());
        let (mut writer, file_path, pages) = self
            .new_arrow_writer(schema, first.as_ref(), partition_dir, headroom)
            .await?;
        if let Some(batch) = first {
            writer.write_batch(&batch).await?;
        }
        for batch in batches {
            writer.write_batch(&batch?).await?;
        }
        Ok(PartitionWriterState::Open {
            writer: Box::new(writer),
            file_path,
            variant_shredding_plan: plan,
            pages,
        })
    }

    /// Opens a data file, choosing its integer encodings from `sample`, its first batch, if given.
    async fn new_arrow_writer(
        &mut self,
        schema: SchemaRef,
        sample: Option<&RecordBatch>,
        partition_dir: &str,
        headroom: usize,
    ) -> Result<
        (
            ArrowParquetWriter<ParquetObjectSink>,
            String,
            SpillablePages,
        ),
        String,
    > {
        for (i, f) in schema.fields().iter().enumerate() {
            log::trace!(
                "iceberg.table_writer.writer_schema: field[{}]='{}' type={:?} field_id_meta={:?}",
                i,
                f.name(),
                f.data_type(),
                f.metadata().get(PARQUET_FIELD_ID_META_KEY)
            );
        }
        let index = self.equality_index.as_ref().filter(|index| index.enabled());
        let (relative, path) = self
            .generator
            .next_data_path_with_index(Some(partition_dir), index.map(|index| index.config()))?;
        self.uncommitted.push(&self.store, path.clone());
        let file_path = self
            .location
            .url
            .join(&format!("./{relative}"))
            .map_err(|error| error.to_string())?
            .to_string();
        let output = ParquetObjectSink::new(Arc::clone(&self.store), path, self.memory.output());
        let pages = self.memory.new_pages();
        let mut properties = super::arrow_parquet::with_sorting_columns(
            schema.as_ref(),
            self.config.writer_properties.clone(),
            &self.config.sorted_by,
        )?;
        for key in &self.lookup_dictionary {
            properties = super::encoding::lookup_dictionary(properties, key, sample);
        }
        if self.narrow_column_pages {
            properties = super::encoding::narrow_column_pages(properties, sample);
        }
        let writer = ArrowParquetWriter::try_new_with_pages(
            schema.as_ref(),
            properties,
            output,
            Some(Arc::new(pages.clone())),
            sample,
            self.config.adaptive_compression,
            self.config.max_rows,
        )?
        .with_default_bloom_filter_columns(&self.config.default_bloom_filter_columns);
        let writer = match index {
            Some(index) => writer.with_equality_index(index),
            None => writer,
        }
        .with_encoders(self.config.encoders, self.config.bytes_per_encoder);
        Box::pin(self.reserve_with_extra(headroom + writer.row_group_fixed_bytes()))
            .await
            .map_err(|e| e.to_string())?;
        Ok((writer, file_path, pages))
    }

    async fn finish_partition_state(
        &mut self,
        state: PartitionWriterState,
        partition_dir: &str,
    ) -> Result<(ArrowParquetWriter<ParquetObjectSink>, String), String> {
        match state {
            PartitionWriterState::Pending { batches, .. } => {
                let PartitionWriterState::Open {
                    writer, file_path, ..
                } = self
                    .open_and_write_pending_batches(batches, partition_dir)
                    .await?
                else {
                    return Err("failed to open pending Iceberg partition writer".to_string());
                };
                Ok((*writer, file_path))
            }
            PartitionWriterState::Open {
                writer, file_path, ..
            } => Ok((*writer, file_path)),
        }
    }

    async fn flush_partition(&mut self, writer: PartitionWriter) -> Result<(), String> {
        let PartitionWriter {
            partition_values,
            partition_dir,
            state,
            ..
        } = writer;
        let (writer, file_path) = self.finish_partition_state(state, &partition_dir).await?;
        let (file, meta, index) = writer.prepare_close().await?;
        let page_index = index.as_ref().and_then(|_| {
            lakeserve_common_datafusion::scan::page_index_range(&meta.parquet_metadata)
        });
        let mut df = DataFileWriter::new(self.partition_spec_id, file_path, partition_values)
            .finish_with_schema(
                meta,
                self.config.iceberg_schema.as_ref(),
                &self.config.metrics,
            )?
            .data_file;
        df.sort_order_id = self.config.sort_order_id;
        if let Some(index) = index {
            // Both objects stay in the same abort guard through the last upload.
            let (data, published) =
                tokio::join!(file.complete(), index.publish(&self.store, &df, page_index));
            data?;
            match published {
                Some(index) => {
                    self.stats.equality_indexes_written += 1;
                    self.stats.equality_index_bytes += index.bytes as usize;
                    df.text_index = Some(Box::new(index));
                }
                None => {
                    self.stats.equality_indexes_skipped += 1;
                    if let Some(writer) = &self.equality_index {
                        df.text_index = Some(Box::new(crate::equality_index::TextIndex::new(
                            &writer.config().fields,
                            0,
                            0,
                            None,
                        )));
                    }
                }
            }
        } else {
            file.complete().await?;
        }
        self.written.push(df);
        Ok(())
    }

    /// Closes its files and hands them on; if it fails, it deletes those it completed.
    pub async fn close(mut self) -> Result<(Vec<DataFile>, WriterStats)> {
        loop {
            let key = self.writers.keys().next().cloned();
            let Some(key) = key else {
                break;
            };
            if let Some(writer) = self.writers.remove(&key) {
                self.flush_partition(writer)
                    .await
                    .map_err(DataFusionError::Execution)?;
                self.reserve().await?;
            }
        }
        self.uncommitted.hand_on();
        Ok((self.written, self.stats))
    }

    /// The batch's table columns in the table's order and types, except that strings and
    /// binaries keep the layout they arrive in, which Parquet encodes the same.
    fn align(&self, batch: &RecordBatch) -> Result<RecordBatch, DataFusionError> {
        let table_schema = &self.config.table_schema;
        let padded =
            Self::align_batch_with_table_schema(batch, table_schema, &self.config.iceberg_schema)?;
        let normalized = unshred_shredded_variants_for_write(&padded, table_schema)
            .map_err(DataFusionError::Plan)?;
        let mut fields = Vec::with_capacity(table_schema.fields().len());
        let mut columns = Vec::with_capacity(table_schema.fields().len());
        for (column, field) in normalized.columns().iter().zip(table_schema.fields()) {
            if same_encoding(column.data_type(), field.data_type()) {
                fields.push(Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(column.data_type().clone()),
                ));
                columns.push(Arc::clone(column));
            } else {
                fields.push(Arc::clone(field));
                columns.push(cast_array_with_schema_evolution_relaxed_tz(
                    column,
                    field,
                    &Default::default(),
                    StructFieldMatching::Name,
                )?);
            }
        }
        let schema = Schema::new_with_metadata(fields, table_schema.metadata().clone());
        Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
    }

    fn align_batch_with_table_schema(
        batch: &RecordBatch,
        table_schema: &SchemaRef,
        iceberg_schema: &IcebergSchema,
    ) -> Result<RecordBatch, DataFusionError> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(table_schema.fields().len());
        let mut schema_fields: Vec<FieldRef> = Vec::with_capacity(table_schema.fields().len());

        for field in table_schema.fields() {
            match batch.schema().index_of(field.name()) {
                Ok(idx) => {
                    columns.push(batch.column(idx).clone());
                    schema_fields.push(Arc::new(batch.schema().field(idx).clone()));
                }
                Err(_) => {
                    let array =
                        Self::build_missing_column_array(field, iceberg_schema, batch.num_rows())?;
                    schema_fields.push(Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(array.data_type().clone()),
                    ));
                    columns.push(array);
                }
            }
        }

        let aligned_schema = Arc::new(Schema::new(schema_fields));
        Ok(RecordBatch::try_new(aligned_schema, columns)?)
    }

    fn build_missing_column_array(
        field: &FieldRef,
        iceberg_schema: &IcebergSchema,
        num_rows: usize,
    ) -> Result<ArrayRef, DataFusionError> {
        let iceberg_field = iceberg_schema.field_by_name(field.name()).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Column '{}' missing from Iceberg schema during alignment",
                field.name()
            ))
        })?;

        crate::schema_defaults::missing_write_value(iceberg_field.as_ref(), num_rows)
    }
}

/// Whether Parquet encodes an array of `input` type as one of `table` type: the same type, or
/// strings or binaries in either offset width or as views.
fn same_encoding(input: &DataType, table: &DataType) -> bool {
    use DataType::{Binary, BinaryView, LargeBinary, LargeUtf8, Utf8, Utf8View};
    input == table
        || matches!(
            (input, table),
            (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8)
                | (Binary | LargeBinary | BinaryView, Binary | LargeBinary)
        )
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
