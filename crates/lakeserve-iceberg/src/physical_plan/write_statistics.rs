//! The sketches of the rows one writer partition writes, for the statistics of the snapshot its
//! write commits.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::Result;
use datafusion::common::runtime::SpawnedTask;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use lakeserve_function::aggregate::iceberg_column_statistics::{
    ColumnGroupSketcher, ColumnSketch, ColumnSketcher,
};
use tokio::sync::mpsc;

use crate::operations::statistics_file::{SnapshotSketches, WrittenStatistics};
use crate::physical_plan::writer_options::WriteStatisticsOptions;
use crate::spec::Schema as IcebergSchema;

/// The most memory one writer partition's sketches hold; a writer of a table so wide that its
/// sketches need more gives them up.
const MAX_SKETCH_BYTES: usize = 64 << 20;

/// The tasks among which a writer partition's columns are sketched. Most writes run fewer writer
/// partitions than there are cores, and one task's sketches of every column of a wide table
/// would hold its writer back.
const SKETCH_TASKS: usize = 4;

/// The batches a writer queues for each sketch task before it waits for it.
const QUEUED_BATCHES: usize = 4;

/// Sketches the top-level primitive columns of the rows a writer writes, as the table's types
/// hold them, and the combinations of the groups of columns that the options name, on tasks
/// beside the writer, each of which sketches some of the columns and groups, so that the
/// sketches cost the write the cores it leaves idle rather than time. The writer waits for them
/// only when they fall [`QUEUED_BATCHES`] batches behind. Sketches that fail, or that the memory
/// pool can't hold, are given up, and then the write commits no statistics: statistics never fail
/// a write.
pub(crate) struct WriterSketches {
    batches: Vec<mpsc::Sender<RecordBatch>>,
    tasks: Vec<SpawnedTask<WrittenStatistics>>,
    replace: bool,
}

impl WriterSketches {
    pub(crate) fn new(
        options: WriteStatisticsOptions,
        schema: IcebergSchema,
        table_schema: SchemaRef,
        partition: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Self {
        let replace = options.replace;
        let (batches, tasks) = (0..SKETCH_TASKS)
            .map(|group| {
                let mut sketches = Sketches::new(
                    options.clone(),
                    schema.clone(),
                    Arc::clone(&table_schema),
                    group,
                    MemoryConsumer::new(format!("IcebergWriterStatistics[{partition}.{group}]"))
                        .register(pool),
                );
                let (sender, mut receiver) = mpsc::channel::<RecordBatch>(QUEUED_BATCHES);
                // A task on the runtime, as the operators of a query run: it holds no thread while
                // it waits for batches, however many writers a server runs.
                let task = SpawnedTask::spawn(async move {
                    while let Some(batch) = receiver.recv().await {
                        sketches.update(&batch);
                        if sketches.given_up {
                            // The writer's sends fail, and it stops queueing.
                            break;
                        }
                    }
                    sketches.finish()
                });
                (sender, task)
            })
            .unzip();
        Self {
            batches,
            tasks,
            replace,
        }
    }

    pub(crate) async fn update(&mut self, batch: &RecordBatch) {
        for batches in &self.batches {
            if batches.send(batch.clone()).await.is_err() {
                // The write keeps no statistics without the columns of that task.
                self.batches.clear();
                return;
            }
        }
    }

    /// The sketches of the rows written, for the commit.
    pub(crate) async fn finish(mut self) -> WrittenStatistics {
        self.batches.clear();
        let mut sketches = Some(SnapshotSketches {
            unreflected_rows: 0,
            base_snapshot_id: None,
            columns: vec![],
            groups: vec![],
            stride: None,
        });
        for task in self.tasks {
            let group = match task.join().await {
                Ok(statistics) => statistics.sketches,
                Err(error) => {
                    log::warn!("a writer keeps no statistics of its rows: {error}");
                    None
                }
            };
            sketches = match (sketches, group) {
                (Some(mut sketches), Some(group)) => {
                    sketches.columns.extend(group.columns);
                    sketches.groups.extend(group.groups);
                    sketches.stride = group.stride;
                    Some(sketches)
                }
                _ => None,
            };
        }
        WrittenStatistics {
            replace: self.replace,
            sketches,
        }
    }
}

/// Whether the values of `a` have the Iceberg single-value serialization of the same values of
/// `b`, so that they need no cast to be sketched as `b`'s: the string types, the binary types,
/// and timestamps of one unit with any time zone.
fn serialize_alike(a: &DataType, b: &DataType) -> bool {
    use DataType::*;
    match (a, b) {
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View) => true,
        (Binary | LargeBinary | BinaryView, Binary | LargeBinary | BinaryView) => true,
        (Timestamp(a, _), Timestamp(b, _)) => a == b,
        _ => a == b,
    }
}

/// A group of columns that a writer sketches the combinations of: its field IDs, and the column
/// of the written batches and the table's column of each of its columns.
struct GroupSketch {
    fields: Vec<i32>,
    columns: Vec<(usize, usize)>,
    sketcher: ColumnGroupSketcher,
}

/// The values of column `index` of `batch` as the writer writes them, which its statistics files
/// hash: an input of another type is cast to the table's, as the writer casts it.
fn table_values(
    batch: &RecordBatch,
    index: usize,
    table_schema: &SchemaRef,
    table_column: usize,
) -> Result<ArrayRef> {
    let values = batch.column(index);
    let data_type = table_schema.field(table_column).data_type();
    if serialize_alike(values.data_type(), data_type) {
        Ok(Arc::clone(values))
    } else {
        Ok(cast(values, data_type)?)
    }
}

/// The sketches of the columns of one group, every [`SKETCH_TASKS`]-th of the sketched columns,
/// and every [`SKETCH_TASKS`]-th of the groups of columns.
struct Sketches {
    options: WriteStatisticsOptions,
    group: usize,
    schema: IcebergSchema,
    /// The table's columns as the writer writes them.
    table_schema: SchemaRef,
    /// The column of the written batches, the field ID and the table's column of each sketched
    /// column, once a batch told which columns there are.
    columns: Option<Vec<(usize, i32, usize, ColumnSketcher)>>,
    groups: Vec<GroupSketch>,
    memory: MemoryReservation,
    given_up: bool,
}

impl Sketches {
    fn new(
        options: WriteStatisticsOptions,
        schema: IcebergSchema,
        table_schema: SchemaRef,
        group: usize,
        memory: MemoryReservation,
    ) -> Self {
        Self {
            options,
            group,
            schema,
            table_schema,
            columns: None,
            groups: vec![],
            memory,
            given_up: false,
        }
    }

    fn update(&mut self, batch: &RecordBatch) {
        if self.given_up {
            return;
        }
        if let Err(error) = self.try_update(batch) {
            log::warn!("a writer keeps no statistics of its rows: {error}");
            self.give_up();
        }
    }

    fn try_update(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.columns.is_none() {
            let batch_schema = batch.schema();
            let mut columns = vec![];
            let mut sketched = 0;
            for (index, field) in batch_schema.fields().iter().enumerate() {
                let Some(iceberg) = self.schema.field_by_name(field.name()) else {
                    continue;
                };
                let Ok(table_column) = self.table_schema.index_of(field.name()) else {
                    continue;
                };
                // Top-level columns only: a nested field's name is a path.
                if !iceberg.field_type.is_primitive()
                    || self.schema.as_struct().field_by_id(iceberg.id).is_none()
                    || !ColumnSketcher::supports(self.table_schema.field(table_column).data_type())
                {
                    continue;
                }
                sketched += 1;
                if (sketched - 1) % SKETCH_TASKS != self.group {
                    continue;
                }
                columns.push((
                    index,
                    iceberg.id,
                    table_column,
                    ColumnSketcher::new(
                        self.table_schema.field(table_column).data_type(),
                        self.options.stride,
                    )?,
                ));
            }
            self.columns = Some(columns);
            self.groups = self.group_sketches(&batch_schema)?;
        }
        let mut size = 0;
        for (index, _, table_column, sketcher) in self.columns.iter_mut().flatten() {
            let values = table_values(batch, *index, &self.table_schema, *table_column)?;
            sketcher.update(&values)?;
            size += sketcher.size();
        }
        for group in &mut self.groups {
            let values = group
                .columns
                .iter()
                .map(|(index, table_column)| {
                    table_values(batch, *index, &self.table_schema, *table_column)
                })
                .collect::<Result<Vec<_>>>()?;
            group.sketcher.update(&values)?;
            size += group.sketcher.size();
        }
        if size > MAX_SKETCH_BYTES / SKETCH_TASKS || self.memory.try_resize(size).is_err() {
            self.give_up();
        }
        Ok(())
    }

    /// The groups of this task, of those that the options name whose columns the written
    /// batches have, as top-level columns of types that can be sketched.
    fn group_sketches(&self, batch_schema: &SchemaRef) -> Result<Vec<GroupSketch>> {
        let column = |field_id: i32| {
            let field = self.schema.as_struct().field_by_id(field_id)?;
            let index = batch_schema.index_of(&field.name).ok()?;
            let table_column = self.table_schema.index_of(&field.name).ok()?;
            (field.field_type.is_primitive()
                && ColumnSketcher::supports(self.table_schema.field(table_column).data_type()))
            .then_some((index, table_column))
        };
        self.options
            .groups
            .iter()
            .enumerate()
            .filter(|(index, _)| index % SKETCH_TASKS == self.group)
            .filter_map(|(_, fields)| {
                let columns = fields
                    .iter()
                    .map(|&field_id| column(field_id))
                    .collect::<Option<Vec<_>>>()?;
                Some((fields, columns))
            })
            .map(|(fields, columns)| {
                Ok(GroupSketch {
                    fields: fields.clone(),
                    columns,
                    sketcher: ColumnGroupSketcher::new()?,
                })
            })
            .collect()
    }

    fn give_up(&mut self) {
        self.given_up = true;
        self.columns = None;
        self.groups.clear();
        self.memory.free();
    }

    fn finish(self) -> WrittenStatistics {
        let replace = self.options.replace;
        let stride = self.options.stride;
        let sketches = match (self.given_up, self.columns) {
            (false, Some(columns)) => {
                let finished = (|| {
                    let columns = columns
                        .into_iter()
                        .map(|(_, field_id, _, sketcher)| Ok((field_id, sketcher.finish()?)))
                        .collect::<Result<Vec<_>>>()?;
                    let groups = self
                        .groups
                        .into_iter()
                        .map(|group| Ok((group.fields, group.sketcher.finish()?)))
                        .collect::<Result<Vec<(Vec<i32>, ColumnSketch)>>>()?;
                    Ok::<_, datafusion::common::DataFusionError>((columns, groups))
                })();
                finished
                    .inspect_err(|error| {
                        log::warn!("a writer keeps no statistics of its rows: {error}")
                    })
                    .ok()
                    .map(|(columns, groups)| SnapshotSketches {
                        columns,
                        groups,
                        stride,
                        unreflected_rows: 0,
                        base_snapshot_id: None,
                    })
            }
            // A writer that wrote no rows sketched none.
            (false, None) => Some(SnapshotSketches {
                unreflected_rows: 0,
                base_snapshot_id: None,
                columns: vec![],
                groups: vec![],
                stride,
            }),
            (true, _) => None,
        };
        WrittenStatistics { replace, sketches }
    }
}
