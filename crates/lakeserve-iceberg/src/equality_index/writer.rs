//! Collect index inputs from the slices actually accepted by each Parquet encoder.
//! Never publish a prefix: a failed allocation, missing field or count mismatch
//! discards the whole index for this file. Indexing cannot reject a data write.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use datafusion::arrow::array::{
    Int32Array, Int64Array, LargeStringArray, StringArray, StringViewArray,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReclaimer, MemoryReservation,
};
use object_store::{ObjectStore, PutMode, PutOptions};

use super::codec::{Layout, MAX_ROWS};
use super::tantivy_writer::{self, MAX_BUILD_BYTES, Run, Values};
use super::{IndexConfig, sidecar_path};
use crate::iceberg_field_id;
use crate::operations::write::uncommitted::UncommittedFiles;
use crate::spec::DataFile;
use crate::utils::{parse_absolute_url, url_to_object_path};

type Buffer = Mutex<Option<Collected>>;

// Leave room for the term table, the compressed runs and the next row
// group. The actual reservations and the hard per-file limits still apply.
const RUN_BYTES: usize = 96 << 20;
const RUN_ROWS: usize = 2 << 20;
const MAX_RUNS: usize = 64;

/// All live row groups and files of this table writer, including groups waiting
/// on the append queue. The writer and query pool can both free optional work
/// before spilling Parquet pages. Never wait for an encoder holding a lock.
#[derive(Default, Debug)]
struct Buffers(Mutex<Vec<Weak<Buffer>>>);

impl MemoryReclaimer for Buffers {
    fn reclaimable(&self) -> usize {
        self.visit(false)
    }

    fn reclaim(&self, _bytes: usize) -> usize {
        self.visit(true)
    }
}

impl Buffers {
    fn visit(&self, release: bool) -> usize {
        let Ok(active) = self.0.try_lock() else {
            return 0;
        };
        let mut bytes = 0;
        for slot in active.iter().filter_map(Weak::upgrade) {
            if let Ok(mut runs) = slot.try_lock() {
                bytes += runs.as_ref().map_or(0, Collected::reserved);
                if release {
                    *runs = None;
                }
            }
        }
        bytes
    }
}

/// One registration per table writer, shared by the parallel encoders.
pub(crate) struct IndexWriter {
    config: IndexConfig,
    buffers: Arc<Buffers>,
    memory: MemoryReservation,
    limit: usize,
    disabled: AtomicBool,
}

impl IndexWriter {
    #[expect(
        clippy::disallowed_methods,
        reason = "limit optional allocations at runtime against the writer's query pool"
    )]
    pub(crate) fn new(config: IndexConfig, pool: &Arc<dyn MemoryPool>) -> Self {
        let buffers = Arc::new(Buffers::default());
        let memory = MemoryConsumer::new("IcebergTextIndex")
            .with_reclaimer(buffers.clone())
            .register(pool);
        let limit = match pool.memory_limit() {
            MemoryLimit::Finite(bytes) => bytes / 8,
            _ => usize::MAX,
        };
        Self {
            config,
            buffers,
            memory,
            limit,
            disabled: AtomicBool::new(false),
        }
    }

    pub(crate) fn config(&self) -> &IndexConfig {
        &self.config
    }

    pub(crate) fn enabled(&self) -> bool {
        !self.disabled.load(Ordering::Relaxed)
    }

    pub(crate) fn discard(&self) -> bool {
        self.buffers.reclaim(usize::MAX) > 0
    }

    fn buffer(&self) -> Arc<Buffer> {
        let buffer = Arc::new(Mutex::new(self.enabled().then(|| {
            Collected {
                sealed: Vec::new(),
                columns: self
                    .config
                    .fields
                    .iter()
                    .map(|f| (f.field_id, Values::new(f.kind)))
                    .collect(),
                rows: 0,
                memory: self.memory.new_empty(),
                limit: self.limit,
            }
        })));
        let mut active = self
            .buffers
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if active.len() == active.capacity() {
            active.retain(|slot| slot.strong_count() != 0);
        }
        active.push(Arc::downgrade(&buffer));
        buffer
    }

    pub(crate) fn file(self: &Arc<Self>) -> Arc<FileBuilder> {
        Arc::new(FileBuilder {
            owner: Arc::clone(self),
            runs: self.buffer(),
        })
    }
}

#[derive(Debug)]
struct Collected {
    // Only a file can have sealed runs. The other fields describe the
    // uncompressed suffix that is still accepting row groups.
    sealed: Vec<Run>,
    columns: Vec<(i32, Values)>,
    rows: usize,
    memory: MemoryReservation,
    limit: usize,
}

/// Grow only after the pool has granted room. Failure invalidates this file's
/// index and drops the reservation with its buffers.
pub(super) fn reserve<T>(
    entries: &mut Vec<T>,
    additional: usize,
    memory: &MemoryReservation,
    limit: usize,
) -> Option<()> {
    let len = entries.len().checked_add(additional)?;
    if len > entries.capacity() {
        let target = len.max(entries.capacity() * 2).min(MAX_ROWS);
        if len > target {
            return None;
        }
        let growth = (target - entries.capacity()) * size_of::<T>();
        if memory.size() + growth > limit {
            return None;
        }
        memory.try_grow_optional(growth).ok()?;
        entries.try_reserve_exact(target - entries.len()).ok()?;
    }
    Some(())
}

impl Collected {
    fn total_rows(&self) -> usize {
        self.rows + self.sealed.iter().map(|r| r.rows).sum::<usize>()
    }

    fn reserved(&self) -> usize {
        self.memory.size() + self.sealed.iter().map(|r| r.memory.size()).sum::<usize>()
    }

    fn input_bytes(&self) -> usize {
        self.columns.iter().map(|(_, c)| c.input_bytes()).sum()
    }

    fn needs_run(&self, next: &Self) -> bool {
        self.rows > 0
            && (self.rows + next.rows > RUN_ROWS
                || self.input_bytes() + next.input_bytes() > RUN_BYTES)
    }

    fn add(&mut self, batch: &RecordBatch) -> Option<()> {
        if batch.num_rows() > MAX_ROWS - self.rows {
            return None;
        }
        let schema = batch.schema();
        for (field, entries) in &mut self.columns {
            let index = schema
                .fields()
                .iter()
                .position(|f| iceberg_field_id(f).ok().flatten() == Some(*field))?;
            let array = batch.column(index).as_any();
            if let Values::Numbers(values) = entries {
                reserve(values, batch.num_rows(), &self.memory, self.limit)?;
                if let Some(numbers) = array.downcast_ref::<Int64Array>() {
                    values.extend(numbers.iter());
                } else {
                    let numbers = array.downcast_ref::<Int32Array>()?;
                    values.extend(numbers.iter().map(|v| v.map(i64::from)));
                }
            } else if let Some(values) = array.downcast_ref::<StringViewArray>() {
                entries.strings(values.iter(), &self.memory, self.limit)?;
            } else if let Some(values) = array.downcast_ref::<StringArray>() {
                entries.strings(values.iter(), &self.memory, self.limit)?;
            } else {
                entries.strings(
                    array.downcast_ref::<LargeStringArray>()?.iter(),
                    &self.memory,
                    self.limit,
                )?;
            }
        }
        self.rows += batch.num_rows();
        Some(())
    }

    fn append(mut self, other: Self) -> Option<Self> {
        if self.rows == 0 {
            return Some(other);
        }
        if other.rows > MAX_ROWS - self.total_rows() || !other.sealed.is_empty() {
            return None;
        }
        let available = self
            .limit
            .min(MAX_BUILD_BYTES)
            .checked_sub(self.sealed.iter().map(|r| r.memory.size()).sum::<usize>())?;
        if self.needs_run(&other) {
            if self.sealed.len() + 1 >= MAX_RUNS {
                return None;
            }
            let run = Run::build(
                self.columns,
                self.rows,
                self.memory,
                available.checked_sub(other.memory.size())?,
                self.sealed.first(),
            )?;
            self.sealed.push(run);
            return Some(Self {
                sealed: self.sealed,
                ..other
            });
        }
        if self.columns.len() != other.columns.len() {
            return None;
        }
        for ((id, column), (field, incoming)) in self.columns.iter_mut().zip(other.columns) {
            if *id != field {
                return None;
            }
            column.append(incoming, &self.memory, available)?;
        }
        self.rows += other.rows;
        Some(self)
    }

    fn encode(mut self, layout: Layout) -> Option<(Vec<u8>, MemoryReservation)> {
        let limit = self.limit.min(MAX_BUILD_BYTES);
        if self.sealed.is_empty() {
            return tantivy_writer::encode(self.columns, layout, self.memory, limit);
        }
        let available = limit.checked_sub(self.sealed.iter().map(|r| r.memory.size()).sum())?;
        self.sealed.push(Run::build(
            self.columns,
            self.rows,
            self.memory,
            available,
            self.sealed.first(),
        )?);
        tantivy_writer::merge(self.sealed, layout, self.limit)
    }
}

pub(crate) struct GroupBuilder {
    runs: Arc<Buffer>,
}

impl GroupBuilder {
    /// A very wide input can fill an index run before its Parquet row group
    /// fills. Finish the group at this batch boundary to release its values.
    pub(crate) fn push(&mut self, batch: &RecordBatch) -> bool {
        let mut buffer = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(runs) = &mut *buffer
            && runs.add(batch).is_none()
        {
            *buffer = None;
        }
        buffer
            .as_ref()
            .is_some_and(|r| r.rows >= RUN_ROWS || r.input_bytes() >= RUN_BYTES)
    }
}

pub(crate) struct FileBuilder {
    owner: Arc<IndexWriter>,
    runs: Arc<Buffer>,
}

impl FileBuilder {
    pub(crate) fn group(&self) -> Option<GroupBuilder> {
        // Once coverage has been lost we cannot publish this file. Avoid any
        // more collection, without waiting on an append running in another task.
        if !self.owner.enabled() || self.runs.try_lock().is_ok_and(|runs| runs.is_none()) {
            return None;
        }
        Some(GroupBuilder {
            runs: self.owner.buffer(),
        })
    }

    pub(crate) async fn append(&self, group: GroupBuilder) {
        let group = group
            .runs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        {
            let mut runs = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
            let Some((file, next)) = runs.as_ref().zip(group.as_ref()) else {
                *runs = None;
                return;
            };
            if !file.needs_run(next) {
                *runs = runs
                    .take()
                    .zip(group)
                    .and_then(|(file, next)| file.append(next));
                return;
            }
        }
        // The single appender awaits the merge before taking more groups.
        // Keep collection available to parallel encoders (group uses
        // try_lock) and never block an async worker on a segment build.
        let buffer = Arc::clone(&self.runs);
        if tokio::task::spawn_blocking(move || {
            let mut runs = buffer.lock().unwrap_or_else(PoisonError::into_inner);
            *runs = runs
                .take()
                .zip(group)
                .and_then(|(file, next)| file.append(next));
        })
        .await
        .is_err()
        {
            *self.runs.lock().unwrap_or_else(PoisonError::into_inner) = None;
        }
    }

    async fn finish(&self, layout: Layout) -> Option<(Vec<u8>, MemoryReservation)> {
        if !self.owner.enabled() {
            return None;
        }
        let runs = self
            .runs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()?;
        if runs.total_rows() != layout.rows {
            return None;
        }
        let field = match runs.columns.as_slice() {
            [(id, _)] => *id,
            _ => 0,
        };
        if field != layout.field {
            return None;
        }
        tokio::task::spawn_blocking(move || runs.encode(layout))
            .await
            .ok()?
    }

    pub(crate) async fn publish(
        self: Arc<Self>,
        store: &Arc<dyn ObjectStore>,
        file: &DataFile,
    ) -> Option<super::TextIndex> {
        let path = url_to_object_path(&parse_absolute_url(file.file_path())?).ok()?;
        let layout = Layout::new(&path, file.file_size_in_bytes(), file.record_count())?;
        let index = sidecar_path(&path)?;
        let (bytes, memory) = self.finish(layout).await?;
        let receipt = super::TextIndex::for_payload(&self.owner.config.fields, &bytes, None)?;
        if IndexWriter::upload(store, &index, bytes, memory, true)
            .await
            .is_err()
        {
            // Avoid multiplying a store failure by the number of partitions.
            self.owner.disabled.store(true, Ordering::Relaxed);
            self.owner.discard();
            return None;
        }
        Some(receipt)
    }
}

impl IndexWriter {
    /// Hold the reservation in the upload task even if the caller is cancelled.
    /// Index reads use their own range cache. Staging the same bytes on disk would
    /// pay for a HEAD on every PUT and populate blocks no lookup will ever use.
    pub(crate) async fn upload(
        store: &Arc<dyn ObjectStore>,
        path: &object_store::path::Path,
        bytes: Vec<u8>,
        memory: MemoryReservation,
        optional: bool,
    ) -> object_store::Result<()> {
        let target = Arc::clone(store);
        let key = path.clone();
        UncommittedFiles::upload(store, path, true, async move {
            let _memory = memory;
            let mut options = PutOptions::from(PutMode::Create);
            options
                .extensions
                .insert(lakeserve_object_store::CacheFill::Bypass);
            let write = target.put_opts(&key, bytes.into(), options);
            if !optional {
                return write.await;
            }
            // A stalled optional upload must not block ingestion indefinitely.
            tokio::time::timeout(Duration::from_secs(10), write)
                .await
                .map_err(|error| object_store::Error::Generic {
                    store: "Iceberg text index",
                    source: Box::new(error),
                })?
        })
        .await?;
        Ok(())
    }

    /// Build from all physical rows, including rows hidden by deletes. Never use a logical
    /// query scan here: its row order, filtering and delete application would change doc IDs.
    pub(crate) async fn materialize(
        self: &Arc<Self>,
        store: &crate::io::StoreContext,
        file: &DataFile,
    ) -> datafusion_common::Result<Result<(Vec<u8>, MemoryReservation), String>> {
        use std::collections::HashMap;

        use datafusion::arrow::array::{ArrayRef, new_null_array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatchOptions;
        use datafusion_common::exec_datafusion_err;
        use futures::TryStreamExt;
        use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
        use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, ProjectionMask};

        use crate::io::parquet_reader::ObjectStoreParquetReader;

        let path = store.resolve_to_absolute_path(file.file_path())?;
        let marker = match self.config.fields.as_slice() {
            [field] => field.field_id,
            _ => 0,
        };
        let layout =
            Layout::for_field(&path, file.file_size_in_bytes, file.record_count, marker)
                .ok_or_else(|| exec_datafusion_err!("Invalid physical row count for {path}"))?;
        let reader = ObjectStoreParquetReader::new(
            Arc::clone(&store.base),
            path.clone(),
            file.file_size_in_bytes,
        )
        .for_projection()
        .await?;
        let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
        if builder.metadata().file_metadata().num_rows() != file.record_count as i64 {
            return Ok(Err(format!(
                "Parquet row count differs from the Iceberg manifest for {path}"
            )));
        }
        // Do not guess by name. A dropped column's name can be reused by another field.
        // A file written before its column was added holds only nulls for it, as Iceberg
        // reads it. That needs field IDs on every column: a file without them is read
        // through a name mapping, which this builder does not apply.
        let fields = builder.schema().fields();
        if fields.is_empty()
            || fields
                .iter()
                .any(|f| iceberg_field_id(f).ok().flatten().is_none())
        {
            return Ok(Err(format!(
                "Cannot materialize {path}: its Parquet columns lack Iceberg field IDs. Rewrite the file to index it"
            )));
        }
        let mut roots = vec![];
        let mut absent = vec![];
        for field in &self.config.fields {
            let ids = fields
                .iter()
                .enumerate()
                .filter(|(_, f)| iceberg_field_id(f).ok().flatten() == Some(field.field_id))
                .map(|(i, _)| i)
                .collect::<Vec<_>>();
            match ids.as_slice() {
                [root] => roots.push(*root),
                [] => absent.push(*field),
                _ => {
                    return Ok(Err(format!(
                        "Cannot materialize field ID {} in {path}: it names several columns",
                        field.field_id
                    )));
                }
            }
        }
        let nulls = |rows: usize| -> datafusion_common::Result<Vec<(Field, ArrayRef)>> {
            absent
                .iter()
                .map(|field| {
                    let data_type = match field.kind {
                        super::Analyzer::Integer => DataType::Int64,
                        super::Analyzer::String | super::Analyzer::Text => DataType::Utf8,
                    };
                    let metadata = HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_string(),
                        field.field_id.to_string(),
                    )]);
                    Ok((
                        Field::new(
                            format!("absent_{}", field.field_id),
                            data_type.clone(),
                            true,
                        )
                        .with_metadata(metadata),
                        new_null_array(&data_type, rows),
                    ))
                })
                .collect()
        };
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
        let mut batches = builder
            .with_projection(mask)
            .with_batch_size(8192)
            .build()?;
        let failed = || {
            format!(
                "Cannot build a complete text index for {path}. Check index size, token and memory limits"
            )
        };
        let builder = self.file();
        let Some(mut group) = builder.group() else {
            return Ok(Err(failed()));
        };
        while let Some(mut batch) = batches.try_next().await? {
            if !absent.is_empty() {
                let rows = batch.num_rows();
                let (mut schema_fields, mut columns): (Vec<_>, Vec<_>) = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .zip(batch.columns().iter().cloned())
                    .unzip();
                for (field, column) in nulls(rows)? {
                    schema_fields.push(field);
                    columns.push(column);
                }
                batch = RecordBatch::try_new_with_options(
                    Arc::new(Schema::new(schema_fields)),
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(rows)),
                )?;
            }
            if group.push(&batch) {
                builder.append(group).await;
                let Some(next) = builder.group() else {
                    return Ok(Err(failed()));
                };
                group = next;
            }
        }
        builder.append(group).await;
        Ok(builder.finish(layout).await.ok_or_else(failed))
    }
}
