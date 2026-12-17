//! Collect index inputs from the slices actually accepted by each Parquet encoder.
//! Never publish a prefix: a failed allocation, missing field or count mismatch
//! discards the whole index for this file. Indexing cannot reject a data write.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use datafusion::arrow::array::{
    Int32Array, Int64Array, LargeStringArray, StringArray, StringViewArray,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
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

const MAX_RUN_BYTES: usize = 96 << 20;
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

    // While sealing a run we also hold the next row group. Each input
    // buffer can have up to twice its used capacity. Leave another two
    // shares for postings, the term table and previously compressed runs.
    // The reservations still enforce the actual limit for every file.
    fn run_bytes(&self) -> usize {
        MAX_RUN_BYTES.min(self.limit / 6)
    }

    fn needs_run(&self, next: &Self) -> bool {
        self.rows > 0
            && (self.rows + next.rows > RUN_ROWS
                || self.input_bytes() + next.input_bytes() > self.run_bytes())
    }

    fn add(&mut self, batch: &RecordBatch, defaults: &[(i32, ScalarValue)]) -> Option<()> {
        if batch.num_rows() > MAX_ROWS - self.rows {
            return None;
        }
        let schema = batch.schema();
        for (field, entries) in &mut self.columns {
            let Some(index) = schema
                .fields()
                .iter()
                .position(|f| iceberg_field_id(f).ok().flatten() == Some(*field))
            else {
                // Only a backfill can supply a value for a missing physical ID.
                // Append directly to the reserved buffer. Expanding a long
                // default to a batch-sized Arrow array could exceed the budget.
                let (_, value) = defaults.iter().find(|(id, _)| id == field)?;
                let n = batch.num_rows();
                if let Values::Numbers(values) = entries {
                    let value = match value {
                        ScalarValue::Int64(v) => *v,
                        ScalarValue::Int32(v) => v.map(i64::from),
                        _ => return None,
                    };
                    reserve(values, n, &self.memory, self.limit)?;
                    values.extend(std::iter::repeat_n(value, n));
                } else {
                    let value = match value {
                        ScalarValue::Utf8(v)
                        | ScalarValue::LargeUtf8(v)
                        | ScalarValue::Utf8View(v) => v.as_deref(),
                        _ => return None,
                    };
                    entries.strings(std::iter::repeat_n(value, n), &self.memory, self.limit)?;
                }
                continue;
            };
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
        self.push_with_defaults(batch, &[]).unwrap_or(false)
    }

    fn push_with_defaults(
        &mut self,
        batch: &RecordBatch,
        defaults: &[(i32, ScalarValue)],
    ) -> Option<bool> {
        let mut buffer = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        let runs = buffer.as_mut()?;
        if runs.add(batch, defaults).is_none() {
            *buffer = None;
            return None;
        }
        Some(runs.rows >= RUN_ROWS || runs.input_bytes() >= runs.run_bytes())
    }
}

pub(crate) struct FileBuilder {
    owner: Arc<IndexWriter>,
    runs: Arc<Buffer>,
}

impl Layout {
    /// The Iceberg size remainder includes Bloom filters. When the page indexes
    /// follow them, a later row selection can skip those filters in the same GET.
    /// Keep only hints that narrow a bounded read by more than the Parquet magic.
    fn note_page_index(&mut self, file: &DataFile, index: Option<Range<u64>>) {
        if let Some(index) = index
            && index.start < index.end
            && index.end <= self.data_size
            && let Some(estimate) = file.parquet_index_hint()
            && let Ok(suffix) = u32::try_from(self.data_size - index.start)
            && (8..estimate.saturating_sub(4)).contains(&(suffix as usize))
        {
            self.parquet_suffix = std::num::NonZeroU32::new(suffix);
        }
    }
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
        page_index: Option<Range<u64>>,
    ) -> Option<super::TextIndex> {
        let path = url_to_object_path(&parse_absolute_url(file.file_path())?).ok()?;
        let mut layout = Layout::new(&path, file.file_size_in_bytes(), file.record_count())?;
        layout.note_page_index(file, page_index);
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
        schema: &crate::spec::Schema,
        specs: &[crate::spec::PartitionSpec],
    ) -> datafusion_common::Result<Option<(Vec<u8>, MemoryReservation)>> {
        use std::collections::HashMap;

        use datafusion_common::exec_datafusion_err;
        use futures::TryStreamExt;
        use lakeserve_common_datafusion::schema_evolution::field_default;
        use parquet::arrow::ProjectionMask;
        use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;

        use crate::datasource::partition_defaults::IdentityPartitionDefaults;
        use crate::datasource::type_converter::iceberg_field_to_arrow;
        use crate::io::parquet_reader::ObjectStoreParquetReader;

        let path = store.resolve_to_absolute_path(file.file_path())?;
        let skip = |reason: &str| {
            log::warn!("MATERIALIZE INDEX skipped {path}: {reason}");
            Ok(None)
        };
        let limited =
            || skip("cannot build a complete index within the token, size and memory limits");
        let marker = match self.config.fields.as_slice() {
            [field] => field.field_id,
            _ => 0,
        };
        let mut layout =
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
            return skip("Parquet row count differs from the Iceberg manifest");
        }
        layout.note_page_index(
            file,
            lakeserve_common_datafusion::scan::page_index_range(builder.metadata()),
        );
        // A missing ID means a missing field only if all physical columns
        // have unambiguous IDs. A reader might otherwise use a name mapping.
        let mut physical = HashMap::new();
        for (i, column) in builder.schema().fields().iter().enumerate() {
            let Ok(Some(id)) = iceberg_field_id(column) else {
                return skip("Parquet columns lack Iceberg field IDs");
            };
            if id <= 0 || physical.insert(id, i).is_some() {
                return skip("invalid or repeated Iceberg field ID in Parquet");
            }
        }
        if physical.is_empty() {
            return skip("no physical columns in Parquet");
        }
        let mut roots = vec![];
        let mut defaults = vec![];
        let mut partition = None;
        for field in &self.config.fields {
            if let Some(&root) = physical.get(&field.field_id) {
                roots.push(root);
                continue;
            }
            // Follow the scan's precedence for omitted columns: identity
            // partition value, initial default, then null. Never match by
            // name or substitute the current write default.
            let partition = match &partition {
                Some(known) => known,
                None => {
                    partition.insert(IdentityPartitionDefaults::from_file(file, specs, schema)?)
                }
            };
            let source = schema
                .field_by_id(field.field_id)
                .ok_or_else(|| exec_datafusion_err!("Missing indexed field {}", field.field_id))?;
            let arrow = partition.field(&iceberg_field_to_arrow(source)?)?;
            let value = match field_default(&arrow)? {
                Some(value) => value,
                None if !source.required => ScalarValue::try_new_null(arrow.data_type())?,
                None => return skip("required field has no value or initial default"),
            };
            defaults.push((field.field_id, value));
        }
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
        let mut batches = builder
            .with_projection(mask)
            .with_batch_size(8192)
            .build()?;
        let builder = self.file();
        let Some(mut group) = builder.group() else {
            return limited();
        };
        while let Some(batch) = batches.try_next().await? {
            let Some(full) = group.push_with_defaults(&batch, &defaults) else {
                return limited();
            };
            if full {
                builder.append(group).await;
                let Some(next) = builder.group() else {
                    return limited();
                };
                group = next;
            }
        }
        builder.append(group).await;
        match builder.finish(layout).await {
            Some(index) => Ok(Some(index)),
            None => limited(),
        }
    }
}
