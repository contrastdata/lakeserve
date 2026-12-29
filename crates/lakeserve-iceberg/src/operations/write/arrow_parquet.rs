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

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};

use bytes::Bytes;
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{
    DataType, Field, Fields, Float32Type, Float64Type, Schema, SchemaRef,
};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::runtime::SpawnedTask;
use futures::future::{BoxFuture, select_all};
use lakeserve_common_datafusion::schema_evolution::{
    StructFieldMatching, cast_array_with_schema_evolution_relaxed_tz,
};
use object_store::ObjectStore;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, ArrowWriterOptions,
    PageStoreFactory, compute_leaves,
};
use parquet::arrow::async_writer::AsyncFileWriter;
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter};
use parquet::basic::{LogicalType, Type as PhysicalType};
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, SortingColumn};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};
use parquet_variant_compute::VariantType;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

use crate::datasource::type_converter::{iceberg_field_id, is_uuid_arrow_field};
use crate::equality_index::{FileBuilder, GroupBuilder, IndexWriter};
use crate::operations::write::compression::column_compressions;
use crate::operations::write::encoding::{
    bounded_by_rows, byte_array_dictionaries, integer_encodings, row_group_fixed_bytes,
};
use crate::operations::write::memory::{
    UPLOAD_CONCURRENCY, UPLOAD_PART_SIZE, UploadReservation, WriterOutput,
};

mod upload;

/// Parquet output whose unfinished multipart upload is aborted on drop.
///
/// The bytes of a write go out in whole parts, which are slices of the buffer they came in.
/// What is left beyond the last whole part is copied, so that the buffer, a row group, goes once
/// its parts are sent rather than wait for the next write to complete the part.
pub(crate) struct ParquetObjectSink {
    output: Option<BufWriter>,
    reservation: WriterOutput,
    uploads: Vec<Weak<UploadReservation>>,
    /// The bytes written beyond the last whole part sent, fewer than a part.
    tail: Option<Bytes>,
}

impl ParquetObjectSink {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, path: Path, reservation: WriterOutput) -> Self {
        let output = BufWriter::with_capacity(
            Arc::new(upload::AbortOnDropStore(store)),
            path,
            UPLOAD_PART_SIZE,
        )
        .with_max_concurrency(UPLOAD_CONCURRENCY);
        Self {
            output: Some(output),
            reservation,
            uploads: Vec::new(),
            tail: None,
        }
    }

    /// `bytes`, counted until the last slice of them is dropped.
    fn counted(&mut self, bytes: Bytes) -> Bytes {
        let reservation = self.reservation.reserve(bytes.len());
        self.uploads.retain(|upload| upload.strong_count() > 0);
        self.uploads.push(Arc::downgrade(&reservation));
        Bytes::from_owner(ReservedBytes {
            bytes,
            _reservation: reservation,
        })
    }

    /// A counted copy of `pieces`, one after the other.
    fn counted_copy(&mut self, pieces: &[&[u8]]) -> Bytes {
        let mut copy = Vec::with_capacity(pieces.iter().map(|piece| piece.len()).sum());
        for piece in pieces {
            copy.extend_from_slice(piece);
        }
        self.counted(Bytes::from(copy))
    }

    async fn put(&mut self, part: Bytes) -> parquet::errors::Result<()> {
        let output = self
            .output
            .as_mut()
            .ok_or_else(|| ParquetError::General("Iceberg Parquet sink is closed".to_string()))?;
        output
            .put(part)
            .await
            .map_err(|error| ParquetError::External(Box::new(error)))
    }
}

struct ReservedBytes {
    bytes: Bytes,
    _reservation: Arc<dyn Send + Sync>,
}

impl AsRef<[u8]> for ReservedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl AsyncFileWriter for ParquetObjectSink {
    fn write(&mut self, bytes: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            if self.output.is_none() {
                return Err(ParquetError::General(
                    "Iceberg Parquet sink is closed".to_string(),
                ));
            }
            let mut bytes = self.counted(bytes);
            if let Some(tail) = self.tail.take() {
                let fill = (UPLOAD_PART_SIZE - tail.len()).min(bytes.len());
                let part = self.counted_copy(&[&tail, &bytes[..fill]]);
                drop(tail);
                bytes = bytes.slice(fill..);
                if part.len() < UPLOAD_PART_SIZE {
                    self.tail = Some(part);
                    return Ok(());
                }
                self.put(part).await?;
            }
            while bytes.len() >= UPLOAD_PART_SIZE {
                let part = bytes.split_to(UPLOAD_PART_SIZE);
                self.put(part).await?;
            }
            if !bytes.is_empty() {
                self.tail = Some(self.counted_copy(&[&bytes]));
            }
            Ok(())
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            if let Some(tail) = self.tail.take() {
                self.put(tail).await?;
            }
            let output = self.output.as_mut().ok_or_else(|| {
                ParquetError::General("Iceberg Parquet sink is closed".to_string())
            })?;
            output.shutdown().await?;
            self.output.take();
            for reservation in self.uploads.drain(..).filter_map(|upload| upload.upgrade()) {
                reservation.free();
            }
            Ok(())
        })
    }
}

pub struct ParquetFileMeta {
    pub num_rows: u64,
    pub file_size: u64,
    pub parquet_metadata: ParquetMetaData,
    /// The NaN values of each floating-point column outside lists and maps, by field id.
    pub nan_value_counts: HashMap<i32, u64>,
}

/// Counts the NaN values written to each floating-point column that lists and maps do not
/// contain, by field id, as Iceberg Java's writers keep them for `nan_value_counts`.
#[derive(Debug, Default)]
struct NanCounts {
    /// Each counted column's field id, and the indexes of the fields that lead to it.
    columns: Vec<(i32, Vec<usize>)>,
    counts: HashMap<i32, u64>,
}

impl NanCounts {
    fn new(schema: &Schema) -> Result<Self, String> {
        fn visit(
            fields: &Fields,
            path: &mut Vec<usize>,
            columns: &mut Vec<(i32, Vec<usize>)>,
        ) -> Result<(), String> {
            for (index, field) in fields.iter().enumerate() {
                path.push(index);
                match field.data_type() {
                    DataType::Float32 | DataType::Float64 => {
                        if let Some(id) = iceberg_field_id(field).map_err(|e| e.to_string())? {
                            columns.push((id, path.clone()));
                        }
                    }
                    DataType::Struct(children)
                        if !field.has_valid_extension_type::<VariantType>() =>
                    {
                        visit(children, path, columns)?
                    }
                    _ => {}
                }
                path.pop();
            }
            Ok(())
        }
        let mut columns = vec![];
        visit(schema.fields(), &mut vec![], &mut columns)?;
        let counts = columns.iter().map(|(id, _)| (*id, 0)).collect();
        Ok(Self { columns, counts })
    }

    fn count(&mut self, batch: &RecordBatch) {
        for (id, path) in &self.columns {
            let mut array = batch.column(path[0]);
            let mut nulls = array.nulls().cloned();
            for index in &path[1..] {
                array = array.as_struct().column(*index);
                nulls = NullBuffer::union(nulls.as_ref(), array.nulls());
            }
            let nans = match array.data_type() {
                DataType::Float32 => nan_count(
                    array.as_primitive::<Float32Type>().values(),
                    nulls.as_ref(),
                    f32::is_nan,
                ),
                DataType::Float64 => nan_count(
                    array.as_primitive::<Float64Type>().values(),
                    nulls.as_ref(),
                    f64::is_nan,
                ),
                _ => 0,
            };
            *self.counts.entry(*id).or_default() += nans;
        }
    }
}

/// The NaN values among `values` that `nulls` marks valid.
fn nan_count<T: Copy>(values: &[T], nulls: Option<&NullBuffer>, is_nan: fn(T) -> bool) -> u64 {
    let count = match nulls {
        None => values.iter().filter(|value| is_nan(**value)).count(),
        Some(nulls) => nulls
            .valid_indices()
            .filter(|index| is_nan(values[*index]))
            .count(),
    };
    count as u64
}

/// Writes one Parquet file, encoding up to `encoders` row groups at a time.
///
/// With one encoder the writer encodes its row groups in turn and keeps the rows in order. With
/// more, each row group is encoded by a task of its own that takes whole batches while the
/// others are busy, and a task of the file's own appends the row groups as they fill, so that a
/// file takes the cores of several writers without being split into several files.
pub struct ArrowParquetWriter<W: AsyncFileWriter = Vec<u8>> {
    factory: Arc<RowGroupFactory>,
    /// What each row group allocates before it holds a value.
    row_group_fixed_bytes: usize,
    encoding: Encoding<W>,
    storage_schema: SchemaRef,
    nan_counts: NanCounts,
}

/// Creates the column writers of each row group, numbered in the order they start.
struct RowGroupFactory {
    writers: ArrowRowGroupWriterFactory,
    started: AtomicUsize,
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
    equality_index: Option<Arc<FileBuilder>>,
}

impl RowGroupFactory {
    fn new_encoder(&self) -> parquet::errors::Result<RowGroupEncoder> {
        let index = self.started.fetch_add(1, Ordering::Relaxed);
        Ok(RowGroupEncoder {
            writers: self.writers.create_column_writers(index)?,
            rows: 0,
            equality_index: self
                .equality_index
                .as_ref()
                .and_then(|index| index.group())
                .map(Box::new),
        })
    }

    /// Encodes `batch` into `encoder`, or a new row group when there is none, and into the
    /// row groups that follow once each fills, handing the filled ones to `filled`.
    fn encode(
        &self,
        mut encoder: Option<RowGroupEncoder>,
        mut batch: RecordBatch,
        mut filled: impl FnMut(FilledRowGroup) -> parquet::errors::Result<()>,
    ) -> parquet::errors::Result<Option<RowGroupEncoder>> {
        loop {
            let current = match encoder.take() {
                Some(encoder) => encoder,
                None => self.new_encoder()?,
            };
            let encoded = current.encode(batch, self.max_rows, self.max_bytes)?;
            if let Some(row_group) = encoded.filled {
                filled(row_group)?;
            }
            encoder = encoded.encoder;
            match encoded.rest {
                Some(rest) => batch = rest,
                None => return Ok(encoder),
            }
        }
    }
}

enum Encoding<W: AsyncFileWriter> {
    /// The row group in progress, encoded by the writer itself, and the file.
    Inline {
        encoder: Option<RowGroupEncoder>,
        file: Box<ParquetFile<W>>,
    },
    Tasks(EncoderTasks<W>),
}

/// Row groups encoded by tasks of their own, and appended to the file by a task of its own.
struct EncoderTasks<W> {
    tasks: Vec<EncoderTask>,
    max: usize,
    /// Work sent to this file's encoders. Wide text can fill several MiB
    /// before the first row-count threshold.
    rows: usize,
    payload: usize,
    payload_per_task: Option<usize>,
    filled: mpsc::UnboundedSender<FilledRowGroup>,
    /// The anticipated encoded size of the row groups filled so far.
    filled_bytes: Arc<AtomicUsize>,
    file: SpawnedTask<Result<ParquetFile<W>, String>>,
    /// Why the file's task stopped before the row groups did, once it has.
    file_error: Arc<OnceLock<String>>,
}

/// A task encoding the batches sent to it into row groups, one at a time.
struct EncoderTask {
    batches: mpsc::Sender<RecordBatch>,
    task: SpawnedTask<Result<(), String>>,
    size: Arc<EncoderSize>,
}

/// The sizes of an encoder task's row group in progress, as of its last batch.
#[derive(Default)]
struct EncoderSize {
    memory: AtomicUsize,
    estimated: AtomicUsize,
}

/// The batches an encoder task holds before the writer passes over it for another.
const ENCODER_TASK_BATCHES: usize = 2;

/// The rows sent per encoder task before another starts, so that a small write stays in one
/// row group.
const ROWS_PER_ENCODER_TASK: usize = 64 * 1024;

/// Bytes of top-level strings and binary values to encode, excluding other
/// slices of the same IPC allocation. Nested inputs retain the row threshold.
fn payload_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| {
            let len = column.len();
            match column.data_type() {
                DataType::Utf8 => {
                    let offsets = column.as_string::<i32>().value_offsets();
                    (offsets[len] - offsets[0]) as usize
                }
                DataType::LargeUtf8 => {
                    let offsets = column.as_string::<i64>().value_offsets();
                    (offsets[len] - offsets[0]) as usize
                }
                DataType::Binary => {
                    let offsets = column.as_binary::<i32>().value_offsets();
                    (offsets[len] - offsets[0]) as usize
                }
                DataType::LargeBinary => {
                    let offsets = column.as_binary::<i64>().value_offsets();
                    (offsets[len] - offsets[0]) as usize
                }
                DataType::Utf8View => column.as_string_view().total_bytes_len(),
                DataType::BinaryView => column.as_binary_view().total_bytes_len(),
                _ => 0,
            }
        })
        .fold(0, usize::saturating_add)
}

/// A row group in progress.
struct RowGroupEncoder {
    writers: Vec<ArrowColumnWriter>,
    rows: usize,
    equality_index: Option<Box<GroupBuilder>>,
}

/// The column chunks of a row group that filled, and its anticipated encoded size.
struct FilledRowGroup {
    chunks: Vec<ArrowColumnChunk>,
    estimated: usize,
    equality_index: Option<Box<GroupBuilder>>,
}

/// What encoding a batch left: the row group, or itself filled, and the rows beyond it.
struct Encoded {
    encoder: Option<RowGroupEncoder>,
    filled: Option<FilledRowGroup>,
    rest: Option<RecordBatch>,
}

impl RowGroupEncoder {
    fn estimated_size(&self) -> usize {
        self.writers
            .iter()
            .map(ArrowColumnWriter::get_estimated_total_bytes)
            .sum()
    }

    fn memory_size(&self) -> usize {
        self.writers
            .iter()
            .map(ArrowColumnWriter::memory_size)
            .sum()
    }

    fn close(self) -> parquet::errors::Result<FilledRowGroup> {
        let estimated = self.estimated_size();
        let chunks = self
            .writers
            .into_iter()
            .map(ArrowColumnWriter::close)
            .collect::<parquet::errors::Result<Vec<_>>>()?;
        Ok(FilledRowGroup {
            chunks,
            estimated,
            equality_index: self.equality_index,
        })
    }

    /// Encodes the rows of `batch` that fit the row group's limits, as the Arrow writer does,
    /// and closes the row group once it reaches them.
    fn encode(
        mut self,
        batch: RecordBatch,
        max_rows: Option<usize>,
        max_bytes: Option<usize>,
    ) -> parquet::errors::Result<Encoded> {
        let mut fit = batch.num_rows();
        if let Some(max_rows) = max_rows {
            fit = fit.min(max_rows.saturating_sub(self.rows));
        }
        if let Some(max_bytes) = max_bytes
            && self.rows > 0
        {
            let bytes = self.estimated_size();
            fit = if bytes >= max_bytes {
                0
            } else {
                fit.min((max_bytes - bytes) / (bytes / self.rows).max(1))
            };
        }
        let mut index_full = false;
        if fit > 0 {
            let rows = batch.slice(0, fit);
            let mut writers = self.writers.iter_mut();
            for (field, column) in rows.schema().fields().iter().zip(rows.columns()) {
                for leaf in compute_leaves(field, column)? {
                    writers
                        .next()
                        .ok_or_else(|| {
                            ParquetError::General("Parquet column writer is missing".to_string())
                        })?
                        .write(&leaf)?;
                }
            }
            // Index the exact slice written above, including splits within a batch.
            // The builder owns its memory reservation even while queued for append.
            if let Some(index) = &mut self.equality_index {
                index_full = index.push(&rows);
            }
            self.rows += fit;
        }
        let rest = (fit < batch.num_rows()).then(|| batch.slice(fit, batch.num_rows() - fit));
        let full = index_full
            || rest.is_some()
            || max_rows.is_some_and(|max_rows| self.rows >= max_rows)
            || max_bytes.is_some_and(|max_bytes| self.estimated_size() >= max_bytes);
        if !full {
            return Ok(Encoded {
                encoder: Some(self),
                filled: None,
                rest,
            });
        }
        Ok(Encoded {
            encoder: None,
            filled: Some(self.close()?),
            rest,
        })
    }
}

/// A column given a Bloom filter by default is written without it in a row group whose values
/// repeat at least this many times on average. Such a row group holds nearly every value that
/// queries look up, and its bounds already rule out those outside them, so its filter rarely rules
/// it out, while a probe of the filter costs a request before the scan.
const MIN_REPEATS_WITHOUT_BLOOM_FILTER: u64 = 100;

/// At most how many distinct values a split block Bloom filter of `blocks` 32-byte blocks holds
/// after folding: folding stops before the false positive rate would pass its target, and at the
/// default 1% a block holds about 26 values, so a folded filter holds at most that many per block.
fn bloom_filter_values_at_most(blocks: usize) -> u64 {
    blocks as u64 * 27
}

/// The file and its open row group share this buffer so a completed column can go to the
/// async output before the next column's pages are read back from disk.
#[derive(Clone, Default)]
struct ColumnBuffer(Arc<Mutex<Vec<u8>>>);

impl ColumnBuffer {
    fn bytes(&self) -> MutexGuard<'_, Vec<u8>> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn reserve_column(&self, size: usize) {
        let mut buffer = self.bytes();
        let needed = buffer.len().saturating_add(size);
        if needed > buffer.capacity() {
            let capacity = needed.max(buffer.capacity().saturating_mul(2).min(UPLOAD_PART_SIZE));
            let additional = capacity - buffer.len();
            buffer.reserve_exact(additional);
        }
    }

    fn take(&self, minimum: usize) -> Option<Bytes> {
        let mut buffer = self.bytes();
        (buffer.len() >= minimum).then(|| Bytes::from(std::mem::take(&mut *buffer)))
    }
}

impl std::io::Write for ColumnBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.bytes().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The file the row groups are appended to, and the output its bytes go to.
pub(super) struct ParquetFile<W> {
    file: SerializedFileWriter<ColumnBuffer>,
    buffer: ColumnBuffer,
    output: W,
    equality_index: Option<Arc<FileBuilder>>,
    /// The leaf columns, by index, whose small Bloom filters are not written: those that get a
    /// filter by default rather than because the table names them.
    small_bloom_filters_dropped: Vec<usize>,
    /// The bytes the last row group appended took, and what it was estimated to take before.
    last_row_group: (usize, usize),
}

impl<W: AsyncFileWriter> ParquetFile<W> {
    async fn append(&mut self, row_group: FilledRowGroup) -> Result<(), String> {
        let before = self.file.bytes_written();
        let estimated = row_group.estimated;
        let mut writer = self
            .file
            .next_row_group()
            .map_err(|e| format!("parquet write: {e}"))?;
        for (index, mut chunk) in row_group.chunks.into_iter().enumerate() {
            let close = chunk.close_mut();
            if self.small_bloom_filters_dropped.contains(&index)
                && close.bloom_filter.as_ref().is_some_and(|filter| {
                    bloom_filter_values_at_most(filter.num_blocks())
                        .saturating_mul(MIN_REPEATS_WITHOUT_BLOOM_FILTER)
                        <= close.rows_written
                })
            {
                close.bloom_filter = None;
            }
            self.buffer.reserve_column(
                usize::try_from(close.metadata.compressed_size()).unwrap_or_default(),
            );
            chunk
                .append_to_row_group(&mut writer)
                .map_err(|e| format!("parquet write: {e}"))?;
            if let Some(bytes) = self.buffer.take(UPLOAD_PART_SIZE) {
                self.output
                    .write(bytes)
                    .await
                    .map_err(|e| format!("parquet write: {e}"))?;
            }
        }
        writer.close().map_err(|e| format!("parquet write: {e}"))?;
        // With several encoders, only append order determines physical row positions.
        if let (Some(index), Some(group)) = (&mut self.equality_index, row_group.equality_index) {
            index.append(*group).await;
        }
        self.last_row_group = (self.file.bytes_written().saturating_sub(before), estimated);
        self.write_buffered().await
    }

    async fn write_buffered(&mut self) -> Result<(), String> {
        let Some(buffer) = self.buffer.take(1) else {
            return Ok(());
        };
        self.output
            .write(buffer)
            .await
            .map_err(|e| format!("parquet write: {e}"))
    }

    pub(super) async fn complete(mut self) -> Result<W, String> {
        self.write_buffered().await?;
        self.output
            .complete()
            .await
            .map_err(|e| format!("parquet finish: {e}"))?;
        Ok(self.output)
    }
}

impl EncoderTask {
    fn spawn(
        factory: Arc<RowGroupFactory>,
        filled: mpsc::UnboundedSender<FilledRowGroup>,
        filled_bytes: Arc<AtomicUsize>,
        file_error: Arc<OnceLock<String>>,
    ) -> Self {
        let (batches, mut received) = mpsc::channel::<RecordBatch>(ENCODER_TASK_BATCHES);
        let size = Arc::new(EncoderSize::default());
        let sizes = Arc::clone(&size);
        let send = move |row_group: FilledRowGroup| {
            filled_bytes.fetch_add(row_group.estimated, Ordering::Relaxed);
            filled.send(row_group).map_err(|_| {
                ParquetError::General(
                    file_error
                        .get()
                        .cloned()
                        .unwrap_or_else(|| "Parquet file writer is closed".to_string()),
                )
            })
        };
        let task = SpawnedTask::spawn(async move {
            let encode = async {
                let mut encoder = None;
                while let Some(batch) = received.recv().await {
                    encoder = factory.encode(encoder, batch, &send)?;
                    let (memory, estimated) = encoder.as_ref().map_or((0, 0), |encoder| {
                        (encoder.memory_size(), encoder.estimated_size())
                    });
                    sizes.memory.store(memory, Ordering::Relaxed);
                    sizes.estimated.store(estimated, Ordering::Relaxed);
                }
                if let Some(encoder) = encoder.filter(|encoder| encoder.rows > 0) {
                    send(encoder.close()?)?;
                }
                sizes.memory.store(0, Ordering::Relaxed);
                sizes.estimated.store(0, Ordering::Relaxed);
                Ok::<_, ParquetError>(())
            };
            encode.await.map_err(|e| format!("parquet write: {e}"))
        });
        Self {
            batches,
            task,
            size,
        }
    }

    async fn join(self) -> Result<(), String> {
        drop(self.batches);
        self.task
            .join_unwind()
            .await
            .map_err(|e| format!("parquet encoder task: {e}"))?
    }
}

impl<W: AsyncFileWriter + Send + 'static> EncoderTasks<W> {
    fn new(file: ParquetFile<W>, max: usize, payload_per_task: Option<usize>) -> Self {
        let (filled, mut row_groups) = mpsc::unbounded_channel::<FilledRowGroup>();
        let file_error = Arc::new(OnceLock::new());
        let error = Arc::clone(&file_error);
        let file = SpawnedTask::spawn(async move {
            let mut file = file;
            while let Some(row_group) = row_groups.recv().await {
                if let Err(e) = file.append(row_group).await {
                    let _ = error.set(e.clone());
                    return Err(e);
                }
            }
            Ok(file)
        });
        Self {
            tasks: Vec::new(),
            max,
            rows: 0,
            payload: 0,
            payload_per_task,
            filled,
            filled_bytes: Arc::new(AtomicUsize::new(0)),
            file,
            file_error,
        }
    }

    /// Sends `batch` to the first task with room for it, starting a task while there are
    /// fewer than the most and the rows sent so far call for another, or else to the first
    /// task to make room.
    async fn send(
        &mut self,
        factory: &Arc<RowGroupFactory>,
        batch: RecordBatch,
    ) -> Result<(), String> {
        let mut batch = batch;
        if self.tasks.len() < self.max {
            self.rows = self.rows.saturating_add(batch.num_rows());
            if self.payload_per_task.is_some() {
                self.payload = self.payload.saturating_add(payload_bytes(&batch));
            }
        }
        for task in &self.tasks {
            match task.batches.try_send(batch) {
                Ok(()) => return Ok(()),
                Err(
                    mpsc::error::TrySendError::Full(rejected)
                    | mpsc::error::TrySendError::Closed(rejected),
                ) => batch = rejected,
            }
        }
        if self.tasks.len() < self.max
            && (self.tasks.is_empty()
                || self.rows > self.tasks.len() * ROWS_PER_ENCODER_TASK
                || self
                    .payload_per_task
                    .is_some_and(|bytes| self.payload > self.tasks.len().saturating_mul(bytes)))
        {
            self.tasks.push(EncoderTask::spawn(
                Arc::clone(factory),
                self.filled.clone(),
                Arc::clone(&self.filled_bytes),
                Arc::clone(&self.file_error),
            ));
        }
        let stopped = {
            let (permit, index, _) = select_all(
                self.tasks
                    .iter()
                    .map(|task| Box::pin(task.batches.reserve())),
            )
            .await;
            match permit {
                Ok(permit) => {
                    permit.send(batch);
                    return Ok(());
                }
                Err(_) => index,
            }
        };
        self.tasks.swap_remove(stopped).join().await?;
        Err("parquet encoder task stopped".to_string())
    }

    /// Encodes the remaining rows, and returns the file once every row group is appended.
    async fn finish(self) -> Result<ParquetFile<W>, String> {
        let Self {
            tasks,
            filled,
            file,
            ..
        } = self;
        drop(filled);
        for task in tasks {
            task.join().await?;
        }
        file.join_unwind()
            .await
            .map_err(|e| format!("parquet file task: {e}"))?
    }
}

impl<W: AsyncFileWriter + Send + 'static> ArrowParquetWriter<W> {
    pub fn try_new(
        schema: &datafusion::arrow::datatypes::Schema,
        props: WriterProperties,
        output: W,
    ) -> Result<Self, String> {
        Self::try_new_with_pages(schema, props, output, None, None, false, None)
    }

    /// A writer that buffers the completed pages of its row groups in `pages`, or in memory,
    /// and encodes integer columns as suits `sample`, the file's first batch, if given, and if
    /// `adaptive_compression`, writes uncompressed the columns their codec barely shrinks in it,
    /// and sizes what a row group holds before its first value for `max_rows` rows at most, if
    /// given ([`bounded_by_rows`]).
    pub fn try_new_with_pages(
        schema: &datafusion::arrow::datatypes::Schema,
        props: WriterProperties,
        output: W,
        pages: Option<Arc<dyn PageStoreFactory>>,
        sample: Option<&RecordBatch>,
        adaptive_compression: bool,
        max_rows: Option<u64>,
    ) -> Result<Self, String> {
        let fields = schema
            .fields()
            .iter()
            .map(|field| storage_field(field))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let storage_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let nan_counts = NanCounts::new(&storage_schema)?;
        let parquet_schema = parquet_schema(&storage_schema, &props)?;
        let props = integer_encodings(props, &parquet_schema, sample);
        let props = bounded_by_rows(props, &parquet_schema, max_rows);
        let props = byte_array_dictionaries(props, &parquet_schema, sample);
        let props = match sample {
            Some(sample) if adaptive_compression => column_compressions(props, sample),
            _ => props,
        };
        let row_group_fixed_bytes = row_group_fixed_bytes(&props, &parquet_schema);
        let max_rows = props.max_row_group_row_count();
        let max_bytes = props.max_row_group_bytes();
        // Readers take the types from the Iceberg schema, as for Spark's files.
        let options = ArrowWriterOptions::new()
            .with_properties(props)
            .with_parquet_schema(parquet_schema)
            .with_skip_arrow_metadata(true);
        let options = match pages {
            Some(pages) => options.with_page_store_factory(pages),
            None => options,
        };
        let buffer = ColumnBuffer::default();
        let (file, writers) =
            ArrowWriter::try_new_with_options(buffer.clone(), storage_schema.clone(), options)
                .and_then(ArrowWriter::into_serialized_writer)
                .map_err(|e| format!("parquet writer error: {e}"))?;
        Ok(Self {
            factory: Arc::new(RowGroupFactory {
                writers,
                started: AtomicUsize::new(0),
                max_rows,
                max_bytes,
                equality_index: None,
            }),
            row_group_fixed_bytes,
            encoding: Encoding::Inline {
                encoder: None,
                file: Box::new(ParquetFile {
                    file,
                    buffer,
                    output,
                    equality_index: None,
                    small_bloom_filters_dropped: vec![],
                    last_row_group: (0, 0),
                }),
            },
            storage_schema,
            nan_counts,
        })
    }

    /// The writer, with the top-level `columns` that get Bloom filters by default rather than
    /// because the table names them: a row group in which one of them repeats its values at least
    /// [`MIN_REPEATS_WITHOUT_BLOOM_FILTER`] times on average is written without its filter.
    pub fn with_default_bloom_filter_columns(mut self, columns: &[String]) -> Self {
        if let Encoding::Inline {
            encoder: None,
            file,
        } = &mut self.encoding
        {
            let schema = file.file.schema_descr();
            file.small_bloom_filters_dropped = (0..schema.num_columns())
                .filter(|&index| {
                    let column = schema.column(index);
                    let parts = column.path().parts();
                    parts.len() == 1 && columns.iter().any(|name| *name == parts[0])
                })
                .collect();
        }
        self
    }

    /// Enable indexing before the encoder tasks start. Keeping both builders optional
    /// leaves writers of ordinary data files and delete files allocation-free here.
    pub(crate) fn with_equality_index(mut self, index: &Arc<IndexWriter>) -> Self {
        if let Encoding::Inline {
            encoder: None,
            file,
        } = &mut self.encoding
            && let Some(factory) = Arc::get_mut(&mut self.factory)
        {
            file.equality_index = Some(index.file());
            factory.equality_index = file.equality_index.clone();
        }
        self
    }

    /// The writer with up to `encoders` row groups encoding at the same time.
    pub fn with_encoders(self, encoders: usize, bytes_per_encoder: Option<usize>) -> Self {
        let Encoding::Inline {
            encoder: None,
            file,
        } = self.encoding
        else {
            return self;
        };
        let encoding = if encoders > 1 {
            // Keep fixed Bloom and dictionary allocations below a quarter
            // of the input that justifies an extra encoder.
            let payload_per_task = bytes_per_encoder
                .map(|bytes| bytes.max(self.row_group_fixed_bytes.saturating_mul(4)));
            Encoding::Tasks(EncoderTasks::new(*file, encoders, payload_per_task))
        } else {
            Encoding::Inline {
                encoder: None,
                file,
            }
        };
        Self { encoding, ..self }
    }

    pub async fn write_batch(
        &mut self,
        batch: &datafusion::arrow::array::RecordBatch,
    ) -> Result<(), String> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = if batch.schema() == self.storage_schema {
            batch.clone()
        } else {
            let columns = self
                .storage_schema
                .fields()
                .iter()
                .map(|field| {
                    let source = batch
                        .column_by_name(field.name())
                        .ok_or_else(|| format!("Missing Parquet column '{}'", field.name()))?;
                    cast_array_with_schema_evolution_relaxed_tz(
                        source,
                        field,
                        &Default::default(),
                        StructFieldMatching::Name,
                    )
                    .map_err(|error| error.to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            RecordBatch::try_new_with_options(
                self.storage_schema.clone(),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )
            .map_err(|error| error.to_string())?
        };
        self.nan_counts.count(&batch);
        match &mut self.encoding {
            Encoding::Inline { encoder, file } => {
                let mut filled = Vec::new();
                *encoder = self
                    .factory
                    .encode(encoder.take(), batch, |row_group| {
                        filled.push(row_group);
                        Ok(())
                    })
                    .map_err(|e| format!("parquet write: {e}"))?;
                for row_group in filled {
                    file.append(row_group).await?;
                }
                Ok(())
            }
            Encoding::Tasks(tasks) => tasks.send(&self.factory, batch).await,
        }
    }

    /// The sizes of the row groups in progress, as their encoders last reported them: the
    /// memory each holds, its resident pages included, and its anticipated encoded size.
    fn row_group_sizes(&self) -> Vec<(usize, usize)> {
        match &self.encoding {
            Encoding::Inline { encoder, .. } => encoder
                .iter()
                .map(|encoder| (encoder.memory_size(), encoder.estimated_size()))
                .collect(),
            Encoding::Tasks(tasks) => tasks
                .tasks
                .iter()
                .map(|task| {
                    (
                        task.size.memory.load(Ordering::Relaxed),
                        task.size.estimated.load(Ordering::Relaxed),
                    )
                })
                .collect(),
        }
    }

    /// What a row group of the file allocates before it holds a value.
    pub fn row_group_fixed_bytes(&self) -> usize {
        self.row_group_fixed_bytes
    }

    /// The memory the row groups in progress hold, their resident pages included.
    pub fn memory_size(&self) -> usize {
        self.row_group_sizes()
            .into_iter()
            .map(|(memory, _)| memory)
            .sum()
    }

    /// The estimated encoded size of the largest row group in progress.
    pub fn in_progress_size(&self) -> usize {
        self.row_group_sizes()
            .into_iter()
            .map(|(_, estimated)| estimated)
            .max()
            .unwrap_or_default()
    }

    pub fn estimated_size(&self) -> u64 {
        let written = match &self.encoding {
            Encoding::Inline { file, .. } => file.file.bytes_written(),
            Encoding::Tasks(tasks) => tasks.filled_bytes.load(Ordering::Relaxed),
        };
        self.row_group_sizes()
            .into_iter()
            .map(|(_, estimated)| estimated)
            .sum::<usize>()
            .saturating_add(written) as u64
    }

    /// The size the file would take if it were closed now: what it wrote, and the row group in
    /// progress as its last row group took against its estimate. Until a row group is written,
    /// the estimate of the row group in progress, whose pages are mostly not compressed yet: a
    /// small file of values that compress well would end far below its target size.
    pub fn expected_size(&self) -> u64 {
        let Encoding::Inline { encoder, file } = &self.encoding else {
            return self.estimated_size();
        };
        let in_progress = encoder.as_ref().map_or(0, RowGroupEncoder::estimated_size);
        let in_progress = match file.last_row_group {
            (written, estimated) if estimated > 0 => {
                (in_progress as u128 * written as u128 / estimated as u128) as usize
            }
            _ => in_progress,
        };
        file.file.bytes_written().saturating_add(in_progress) as u64
    }

    /// The bytes the file has written.
    pub fn written_size(&self) -> u64 {
        match &self.encoding {
            Encoding::Inline { file, .. } => file.file.bytes_written() as u64,
            Encoding::Tasks(_) => self.estimated_size(),
        }
    }

    /// Ends the row group in progress, which moves out to the file, smaller than its limits
    /// would have made it; returns whether there was one. A writer encoding row groups on tasks of
    /// its own keeps them.
    pub async fn end_row_group(&mut self) -> Result<bool, String> {
        let Encoding::Inline { encoder, file } = &mut self.encoding else {
            return Ok(false);
        };
        let Some(encoder) = encoder.take_if(|encoder| encoder.rows > 0) else {
            return Ok(false);
        };
        let row_group = encoder.close().map_err(|e| format!("parquet write: {e}"))?;
        file.append(row_group).await?;
        Ok(true)
    }

    pub async fn close(self) -> Result<(W, ParquetFileMeta), String> {
        let (file, meta, _) = self.prepare_close().await?;
        Ok((file.complete().await?, meta))
    }

    /// Close the row groups and footer. At this point the data file's length and row
    /// positions are final, so its last upload and the companion upload can overlap.
    pub(super) async fn prepare_close(
        self,
    ) -> Result<(ParquetFile<W>, ParquetFileMeta, Option<Arc<FileBuilder>>), String> {
        let mut file = match self.encoding {
            Encoding::Inline { encoder, mut file } => {
                if let Some(encoder) = encoder.filter(|encoder| encoder.rows > 0) {
                    let row_group = encoder
                        .close()
                        .map_err(|e| format!("parquet finish: {e}"))?;
                    file.append(row_group).await?;
                }
                *file
            }
            Encoding::Tasks(tasks) => tasks.finish().await?,
        };
        let index = file.equality_index.take();
        let metadata = file
            .file
            .finish()
            .map_err(|e| format!("parquet finish: {e}"))?;
        let meta = ParquetFileMeta {
            num_rows: metadata.file_metadata().num_rows() as u64,
            file_size: file.file.bytes_written() as u64,
            parquet_metadata: metadata,
            nan_value_counts: self.nan_counts.counts,
        };
        Ok((file, meta, index))
    }
}

/// `props` declaring, as the `sorting_columns` of each row group, that the rows of a file of
/// `schema` are sorted by `sorted_by`: top-level columns by name, with whether each sorts
/// descending and places NULLs first. The declaration names each column's leaf in the file's
/// Parquet schema, and ends before a column without a leaf of its own.
pub(crate) fn with_sorting_columns(
    schema: &datafusion::arrow::datatypes::Schema,
    props: WriterProperties,
    sorted_by: &[(String, bool, bool)],
) -> Result<WriterProperties, String> {
    if sorted_by.is_empty() {
        return Ok(props);
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| storage_field(field))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let storage_schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    let parquet_schema = parquet_schema(&storage_schema, &props)?;
    let columns = sorted_by
        .iter()
        .map_while(|(name, descending, nulls_first)| {
            let index = parquet_schema.columns().iter().position(|column| {
                column.path().parts() == std::slice::from_ref(name) && column.max_rep_level() == 0
            })?;
            Some(SortingColumn {
                column_idx: i32::try_from(index).ok()?,
                descending: *descending,
                nulls_first: *nulls_first,
            })
        })
        .collect::<Vec<_>>();
    if columns.is_empty() {
        return Ok(props);
    }
    Ok(props
        .into_builder()
        .set_sorting_columns(Some(columns))
        .build())
}

fn parquet_schema(
    schema: &Schema,
    properties: &WriterProperties,
) -> Result<SchemaDescriptor, String> {
    let mut variant_ids = HashSet::new();
    let mut uuid_ids = HashSet::new();
    for field in schema.flattened_fields() {
        if field.has_valid_extension_type::<VariantType>() {
            let field_id = iceberg_field_id(field)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| {
                    format!("Missing Iceberg field ID for Variant '{}'", field.name())
                })?;
            variant_ids.insert(field_id);
        }
        if is_uuid_arrow_field(field) {
            let field_id = iceberg_field_id(field)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("Missing Iceberg field ID for UUID '{}'", field.name()))?;
            uuid_ids.insert(field_id);
        }
    }
    let parquet_schema = ArrowSchemaConverter::new()
        .with_coerce_types(properties.coerce_types())
        .convert(schema)
        .map_err(|error| error.to_string())?;
    // Field IDs identify logical types through Parquet's list/map wrapper groups.
    Ok(SchemaDescriptor::new(annotate_iceberg_types(
        &parquet_schema.root_schema_ptr(),
        &variant_ids,
        &uuid_ids,
    )?))
}

fn annotate_iceberg_types(
    parquet_type: &TypePtr,
    variant_ids: &HashSet<i32>,
    uuid_ids: &HashSet<i32>,
) -> Result<TypePtr, String> {
    let info = parquet_type.get_basic_info();
    if parquet_type.is_primitive() {
        // arrow-rs stores DECIMAL(1, s) as INT64; Iceberg Java, as the Parquet spec has it for
        // precisions up to 9, as INT32.
        if parquet_type.get_physical_type() == PhysicalType::INT64
            && let Some(LogicalType::Decimal(decimal)) = info.logical_type_ref()
            && decimal.precision <= 9
        {
            return Type::primitive_type_builder(info.name(), PhysicalType::INT32)
                .with_repetition(info.repetition())
                .with_logical_type(Some(LogicalType::decimal(decimal.scale, decimal.precision)))
                .with_precision(decimal.precision)
                .with_scale(decimal.scale)
                .with_id(info.has_id().then(|| info.id()))
                .build()
                .map(Arc::new)
                .map_err(|error| error.to_string());
        }
        if info.has_id() && uuid_ids.contains(&info.id()) {
            return Type::primitive_type_builder(info.name(), parquet_type.get_physical_type())
                .with_length(16)
                .with_repetition(info.repetition())
                .with_logical_type(Some(LogicalType::Uuid))
                .with_id(Some(info.id()))
                .build()
                .map(Arc::new)
                .map_err(|error| error.to_string());
        }
        return Ok(parquet_type.clone());
    }
    let logical_type = if info.has_id() && variant_ids.contains(&info.id()) {
        Some(LogicalType::variant(None))
    } else {
        info.logical_type_ref().cloned()
    };
    let fields = parquet_type
        .get_fields()
        .iter()
        .map(|field| annotate_iceberg_types(field, variant_ids, uuid_ids))
        .collect::<Result<Vec<_>, _>>()?;
    let mut builder = Type::group_type_builder(info.name())
        .with_fields(fields)
        .with_converted_type(info.converted_type())
        .with_logical_type(logical_type)
        .with_id(info.has_id().then(|| info.id()));
    if info.has_repetition() {
        builder = builder.with_repetition(info.repetition());
    }
    builder
        .build()
        .map(Arc::new)
        .map_err(|error| error.to_string())
}

fn storage_field(field: &Field) -> Result<Option<Field>, String> {
    let data_type = match field.data_type() {
        DataType::Null => return Ok(None),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| storage_field(field))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .into(),
        ),
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _) => {
            let element = Arc::new(storage_field(element)?.ok_or_else(|| {
                "Cannot write an Iceberg list with unknown elements to Parquet".to_string()
            })?);
            match field.data_type() {
                DataType::LargeList(_) => DataType::LargeList(element),
                DataType::FixedSizeList(_, size) => DataType::FixedSizeList(element, *size),
                _ => DataType::List(element),
            }
        }
        DataType::Map(entries, sorted) => {
            let entries = storage_field(entries)?.ok_or("Missing Iceberg map entry type")?;
            if !matches!(entries.data_type(), DataType::Struct(fields) if fields.len() == 2) {
                return Err(
                    "Cannot write an Iceberg map with unknown keys or values to Parquet"
                        .to_string(),
                );
            }
            DataType::Map(Arc::new(entries), *sorted)
        }
        other => other.clone(),
    };
    Ok(Some(field.clone().with_data_type(data_type)))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod multipart_tests;
