//! Reading the columns that a top-N left out, for the rows it kept.
//!
//! A top-N over a wide scan sorts only the columns it orders by, each row with the file it
//! comes from and its index there. [`RowFetchExec`] then reads the other columns of the rows
//! that remain, selecting them in their files by index.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::{concat_batches, interleave};
use datafusion::arrow::datatypes::{DataType, Int64Type, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{
    Constraints, DataFusionError, Result, internal_datafusion_err, internal_err,
};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use datafusion::parquet::file::metadata::PageIndexPolicy;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::{
    ProjectionExprs, ProjectionMapping, ProjectionTargets,
};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, PlanProperties, collect,
};
use futures::TryStreamExt;
use lakeserve_common_datafusion::scan::{ParquetScanMetadata, parquet_scan};

/// Reads the columns its input left out of the rows of its input, in their order.
///
/// The input's last two columns are the name of each row's file and the row's index in it.
/// The source is a Parquet scan of all the files the rows may come from, of the columns to
/// read followed by the same two; it is run over the rows' files only, each selecting its rows.
#[derive(Debug)]
pub struct RowFetchExec {
    input: Arc<dyn ExecutionPlan>,
    source: Arc<dyn ExecutionPlan>,
    /// The positions in the output of the input's columns, in order.
    kept: Vec<usize>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl RowFetchExec {
    /// Creates the fetch of `source`'s columns for the rows of `input`, whose columns but the
    /// last two take the positions `kept` of the output.
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        source: Arc<dyn ExecutionPlan>,
        kept: Vec<usize>,
    ) -> Result<Self> {
        if parquet_scan(&source).is_none() {
            return internal_err!("the source of a row fetch must be a Parquet scan");
        }
        let (input_schema, source_schema) = (input.schema(), source.schema());
        for schema in [&input_schema, &source_schema] {
            let identity = schema.fields().len().checked_sub(2).map(|index| {
                (
                    schema.field(index).data_type(),
                    schema.field(index + 1).data_type(),
                )
            });
            if identity != Some((&DataType::Utf8, &DataType::Int64)) {
                return internal_err!(
                    "a row fetch reads a file name and a row index from the last two columns"
                );
            }
        }
        if kept.len() + 2 != input_schema.fields().len() || !kept.is_sorted_by(|a, b| a < b) {
            return internal_err!("a row fetch keeps its input's columns, in their order");
        }
        let columns = input_schema.fields().len() + source_schema.fields().len() - 4;
        let mut kept_fields = input_schema.fields().iter().take(kept.len());
        let mut fetched_fields = source_schema.fields().iter().take(columns - kept.len());
        let mut fields = Vec::with_capacity(columns);
        for position in 0..columns {
            let field = match kept.binary_search(&position) {
                Ok(_) => kept_fields.next(),
                Err(_) => fetched_fields.next(),
            };
            let Some(field) = field else {
                return internal_err!("a row fetch keeps a column past its last output position");
            };
            fields.push(Arc::clone(field));
        }
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            input_schema.metadata().clone(),
        ));
        let properties = PlanProperties::new(
            Self::equivalence(&input, &kept, &schema)?,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Ok(Self {
            input,
            source,
            kept,
            schema,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// The scan of the columns to read, over all the files the rows may come from.
    pub fn source(&self) -> &Arc<dyn ExecutionPlan> {
        &self.source
    }

    /// The positions in the output of the input's columns, in order.
    pub fn kept(&self) -> &[usize] {
        &self.kept
    }

    /// What the input's rows are known to satisfy, over the output: rows keep their order, and
    /// the input's columns keep their constants and equalities, as a predicate of its scan gives
    /// them; no constraint is carried. Without the constants, a sort above that relies on one
    /// would find its input unsorted: a sort by a column that a filter fixes and another, over
    /// input sorted by the other alone.
    fn equivalence(
        input: &Arc<dyn ExecutionPlan>,
        kept: &[usize],
        schema: &SchemaRef,
    ) -> Result<EquivalenceProperties> {
        let input_schema = input.schema();
        let mapping: ProjectionMapping = kept
            .iter()
            .enumerate()
            .map(|(index, &position)| {
                let source: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(input_schema.field(index).name(), index));
                let target: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(schema.field(position).name(), position));
                (source, ProjectionTargets::from(vec![(target, position)]))
            })
            .collect();
        // The input's constraints are not carried: projecting renumbers a constraint's columns
        // as if the output held only the kept ones, which the fetched columns shift.
        Ok(input
            .properties()
            .equivalence_properties()
            .project(&mapping, Arc::clone(schema))
            .with_constraints(Constraints::default()))
    }
}

impl DisplayAs for RowFetchExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let fetched = self.schema.fields().len() - self.kept.len();
        let files = parquet_scan(&self.source)
            .map(|(config, _)| config.file_groups.iter().map(FileGroup::len).sum::<usize>())
            .unwrap_or_default();
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(f, "{}: columns={fetched}, files={files}", self.name())
            }
            DisplayFormatType::TreeRender => {
                writeln!(f, "columns={fetched}")?;
                writeln!(f, "files={files}")
            }
        }
    }
}

impl ExecutionPlan for RowFetchExec {
    fn name(&self) -> &'static str {
        "RowFetchExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("{} has one child", self.name());
        };
        Ok(Arc::new(Self::try_new(
            Arc::clone(input),
            Arc::clone(&self.source),
            self.kept.clone(),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let Some((config, _)) = parquet_scan(&self.source) else {
            return internal_err!("the source of a row fetch must be a Parquet scan");
        };
        let fetch = RowFetch {
            config: config.clone(),
            kept: self.kept.clone(),
            schema: Arc::clone(&self.schema),
            metrics: BaselineMetrics::new(&self.metrics, partition),
            fetch_time: MetricBuilder::new(&self.metrics).subset_time("fetch_time", partition),
        };
        let input = self.input.execute(partition, Arc::clone(&context))?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            futures::stream::once(fetch.run(input, context)),
        )))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// One execution of a [`RowFetchExec`].
struct RowFetch {
    /// The scan of the columns to read.
    config: FileScanConfig,
    kept: Vec<usize>,
    schema: SchemaRef,
    metrics: BaselineMetrics,
    /// The time it takes to read the columns.
    fetch_time: Time,
}

impl RowFetch {
    /// The rows of `input` with the columns read from their files.
    async fn run(
        self,
        input: SendableRecordBatchStream,
        context: Arc<TaskContext>,
    ) -> Result<RecordBatch> {
        let input_schema = input.schema();
        let batches: Vec<RecordBatch> = input.try_collect().await?;
        let rows = concat_batches(&input_schema, &batches)?;
        if rows.num_rows() == 0 {
            return Ok(RecordBatch::new_empty(self.schema));
        }
        let fetched = {
            let _timer = self.fetch_time.timer();
            let groups = self
                .file_groups(&RowIdentities::of(&rows)?, &context)
                .await?;
            let splits = column_splits(
                self.schema.fields().len() - self.kept.len(),
                context.session_config().target_partitions() / groups.len().max(1),
            );
            let scans = splits
                .iter()
                .map(|columns| self.scan(groups.clone(), columns))
                .collect::<Result<Vec<_>>>()?;
            futures::future::try_join_all(
                scans
                    .into_iter()
                    .map(|scan| collect(scan, Arc::clone(&context))),
            )
            .await?
        };
        let _timer = self.metrics.elapsed_compute().timer();
        let batch = self.assemble(&rows, &fetched)?;
        self.metrics.record_output(batch.num_rows());
        Ok(batch)
    }

    /// The files of `rows`, each a group that selects its rows.
    async fn file_groups(
        &self,
        rows: &RowIdentities<'_>,
        context: &TaskContext,
    ) -> Result<Vec<FileGroup>> {
        let mut indexes = BTreeMap::<&str, Vec<i64>>::new();
        for row in 0..rows.len() {
            let (file, index) = rows.get(row);
            indexes.entry(file).or_default().push(index);
        }
        let files: HashMap<&str, &PartitionedFile> = self
            .config
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .map(|file| (file.object_meta.location.as_ref(), file))
            .collect();
        let store = context
            .runtime_env()
            .object_store(&self.config.object_store_url)?;
        let cache = lakeserve_common_datafusion::scan::file_metadata_cache_for(
            &context.runtime_env().cache_manager,
            &self.config.object_store_url,
        );
        futures::future::try_join_all(indexes.into_iter().map(|(name, indexes)| {
            let file = files.get(name).copied();
            let (store, cache) = (&store, &cache);
            async move {
                let file = file.ok_or_else(|| {
                    internal_datafusion_err!("a row to fetch comes from the unknown file {name}")
                })?;
                let count = match file.extensions.get::<ParquetScanMetadata>() {
                    Some(metadata) => metadata.row_groups.iter().map(|group| group.num_rows).sum(),
                    None => {
                        let metadata = DFParquetMetadata::new(store.as_ref(), &file.object_meta)
                            .with_metadata_size_hint(file.metadata_size_hint)
                            .with_file_metadata_cache(Some(Arc::clone(cache)))
                            .with_page_index_policy(Some(PageIndexPolicy::Skip))
                            .fetch_metadata()
                            .await?;
                        u64::try_from(metadata.file_metadata().num_rows()).unwrap_or_default()
                    }
                };
                let mut file = file.clone();
                file.range = None;
                file.statistics = None;
                let selection = ParquetRowSelection::new(selection(indexes, count)?);
                Ok::<_, DataFusionError>(FileGroup::new(vec![file.with_extension(selection)]))
            }
        }))
        .await
    }

    /// The scan of the fetched `columns` of the files of `groups`, each a partition, with
    /// the rows' identities.
    fn scan(&self, groups: Vec<FileGroup>, columns: &[usize]) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self.config.projected_schema()?;
        let identity = schema.fields().len() - 2;
        let indices: Vec<usize> = columns
            .iter()
            .copied()
            .chain([identity, identity + 1])
            .collect();
        let Some(source) = self
            .config
            .file_source()
            .try_pushdown_projection(&ProjectionExprs::from_indices(&indices, &schema))?
        else {
            return internal_err!("a row fetch reads some of its source's columns");
        };
        let config = FileScanConfigBuilder::from(self.config.clone())
            .with_source(source)
            .with_file_groups(groups)
            .build();
        Ok(DataSourceExec::from_data_source(config))
    }

    /// The output: for each of `rows`, its kept columns and its columns among `fetched`, the
    /// batches of each of the [`column_splits`] in turn.
    fn assemble(&self, rows: &RecordBatch, fetched: &[Vec<RecordBatch>]) -> Result<RecordBatch> {
        let wanted = RowIdentities::of(rows)?;
        // For each split, where each of `rows` is among its batches.
        let indices = fetched
            .iter()
            .map(|batches| {
                let mut found = HashMap::new();
                for (batch, identities) in batches.iter().enumerate() {
                    let identities = RowIdentities::of(identities)?;
                    for row in 0..identities.len() {
                        found.insert(identities.get(row), (batch, row));
                    }
                }
                (0..wanted.len())
                    .map(|row| {
                        let identity = wanted.get(row);
                        found.get(&identity).copied().ok_or_else(|| {
                            internal_datafusion_err!(
                                "row {} of {} was not read back",
                                identity.1,
                                identity.0
                            )
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len());
        let mut fetched_column = 0;
        for position in 0..self.schema.fields().len() {
            columns.push(match self.kept.binary_search(&position) {
                Ok(index) => Arc::clone(rows.column(index)),
                Err(_) => {
                    let split = fetched_column % fetched.len();
                    let arrays: Vec<&dyn Array> = fetched[split]
                        .iter()
                        .map(|batch| batch.column(fetched_column / fetched.len()).as_ref())
                        .collect();
                    fetched_column += 1;
                    interleave(&arrays, &indices[split])?
                }
            });
        }
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
    }
}

/// The file names and row indexes in the last two columns of a batch.
struct RowIdentities<'a> {
    files: &'a StringArray,
    indexes: &'a Int64Array,
}

impl<'a> RowIdentities<'a> {
    fn of(batch: &'a RecordBatch) -> Result<Self> {
        let columns = batch.num_columns();
        let (Some(files), Some(indexes)) = (
            batch.column(columns - 2).as_string_opt::<i32>(),
            batch.column(columns - 1).as_primitive_opt::<Int64Type>(),
        ) else {
            return internal_err!("a row fetch reads a file name and a row index");
        };
        if files.null_count() > 0 || indexes.null_count() > 0 {
            return internal_err!("a row to fetch has no file name or row index");
        }
        Ok(Self { files, indexes })
    }

    fn len(&self) -> usize {
        self.files.len()
    }

    fn get(&self, row: usize) -> (&'a str, i64) {
        (self.files.value(row), self.indexes.value(row))
    }
}

/// The `columns` fetched columns dealt to at most `splits` scans that read them at once, in
/// turn: split `s` reads columns `s`, `s + n`, `s + 2n` and so on of `n` splits.
fn column_splits(columns: usize, splits: usize) -> Vec<Vec<usize>> {
    let splits = splits.clamp(1, columns.max(1));
    (0..splits)
        .map(|split| (split..columns).step_by(splits).collect())
        .collect()
}

/// The selection of the rows at `indexes` of a file of `count` rows.
fn selection(mut indexes: Vec<i64>, count: u64) -> Result<RowSelection> {
    indexes.sort_unstable();
    indexes.dedup();
    let count = usize::try_from(count).unwrap_or(usize::MAX);
    let mut selectors = Vec::with_capacity(2 * indexes.len() + 1);
    let mut next = 0;
    for index in indexes {
        let index = usize::try_from(index)
            .ok()
            .filter(|&index| index < count)
            .ok_or_else(|| {
                internal_datafusion_err!("row {index} is not in a file of {count} rows")
            })?;
        if index > next {
            selectors.push(RowSelector::skip(index - next));
        }
        selectors.push(RowSelector::select(1));
        next = index + 1;
    }
    if next < count {
        selectors.push(RowSelector::skip(count - next));
    }
    Ok(RowSelection::from(selectors))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{Field, Int32Type};
    use datafusion::config::ConfigOptions;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::physical_plan::{FileSource, ParquetSource};
    use datafusion::execution::config::SessionConfig;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::functions::core::{file_row_index, input_file_name};
    use datafusion::logical_expr::Operator;
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::path::Path;
    use datafusion::object_store::{ObjectStore, ObjectStoreExt};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_expr::expressions::{BinaryExpr, lit};
    use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, ScalarFunctionExpr};
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::sorts::sort::SortExec;

    use super::*;

    const ROWS: i32 = 10_000;

    /// A context whose store holds files named `names`, and the files: each of columns `a`, `b`
    /// and `c` of [`ROWS`] rows in several row groups and pages, where `a` is the row's index,
    /// `b` twice and `c` three times that, plus the file's number of millions.
    async fn context(names: &[&str]) -> (Arc<TaskContext>, Vec<PartitionedFile>) {
        let store = InMemory::new();
        let mut files = vec![];
        for (number, name) in names.iter().enumerate() {
            let base = number as i32 * 1_000_000;
            let column = |factor: i32| -> ArrayRef {
                Arc::new(Int32Array::from_iter_values(
                    (0..ROWS).map(|row| base + factor * row),
                ))
            };
            let batch =
                RecordBatch::try_from_iter([("a", column(1)), ("b", column(2)), ("c", column(3))])
                    .unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(3_000))
                .set_data_page_row_count_limit(100)
                .set_write_batch_size(100)
                .build();
            let mut bytes = vec![];
            let mut writer =
                ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            files.push(PartitionedFile::new(name.to_string(), bytes.len() as u64));
            store.put(&Path::from(*name), bytes.into()).await.unwrap();
        }
        let context = Arc::new(TaskContext::default());
        context
            .runtime_env()
            .register_object_store(url().as_ref(), Arc::new(store) as Arc<dyn ObjectStore>);
        (context, files)
    }

    fn url() -> ObjectStoreUrl {
        ObjectStoreUrl::parse("memory://").unwrap()
    }

    /// The scan of columns `a` and `c` of `files`, then the file name and row index of each row.
    fn source(files: Vec<PartitionedFile>) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(
            ["a", "b", "c"]
                .map(|name| Field::new(name, DataType::Int32, true))
                .to_vec(),
        ));
        let config = Arc::new(ConfigOptions::default());
        let function = |name: &str, function, data_type| -> Arc<dyn PhysicalExpr> {
            Arc::new(ScalarFunctionExpr::new(
                name,
                function,
                vec![],
                Arc::new(Field::new(name, data_type, true)),
                Arc::clone(&config),
            ))
        };
        let projection = ProjectionExprs::new([
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c"),
            ProjectionExpr::new(
                function("input_file_name", input_file_name(), DataType::Utf8),
                "file",
            ),
            ProjectionExpr::new(
                function("file_row_index", file_row_index(), DataType::Int64),
                "row",
            ),
        ]);
        let source = ParquetSource::new(schema)
            .try_pushdown_projection(&projection)
            .unwrap()
            .unwrap();
        let config = FileScanConfigBuilder::new(url(), source)
            .with_file_group(FileGroup::new(files))
            .build();
        DataSourceExec::from_data_source(config)
    }

    /// Rows of column `b` as the files hold it, each with its file name and row index.
    fn rows(identities: &[(&str, i64)]) -> Arc<dyn ExecutionPlan> {
        let b: ArrayRef = Arc::new(Int32Array::from_iter_values(identities.iter().map(
            |(file, row)| {
                let base = if *file == "x.parquet" { 0 } else { 1_000_000 };
                base + 2 * *row as i32
            },
        )));
        let files: ArrayRef = Arc::new(StringArray::from_iter_values(
            identities.iter().map(|(file, _)| *file),
        ));
        let indexes: ArrayRef = Arc::new(Int64Array::from_iter_values(
            identities.iter().map(|(_, row)| *row),
        ));
        let batch =
            RecordBatch::try_from_iter([("b", b), ("file", files), ("row", indexes)]).unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None).unwrap()
    }

    fn values(batch: &RecordBatch, column: usize) -> Vec<i32> {
        batch
            .column(column)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec()
    }

    #[tokio::test]
    async fn rows_get_their_columns_in_input_order() {
        let (context, files) = context(&["x.parquet", "y.parquet"]).await;
        // Rows of both files, of several row groups and of one page, in no order.
        let identities = [
            ("y.parquet", 9_999),
            ("x.parquet", 3_001),
            ("x.parquet", 0),
            ("y.parquet", 42),
            ("x.parquet", 3_000),
            ("x.parquet", 7_500),
        ];
        let fetch =
            Arc::new(RowFetchExec::try_new(rows(&identities), source(files), vec![1]).unwrap());
        let names: Vec<_> = fetch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["a", "b", "c"]);
        let batches = collect(fetch, context).await.unwrap();
        let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
        let a: Vec<i32> = identities
            .iter()
            .map(|(file, row)| if *file == "x.parquet" { 0 } else { 1_000_000 } + *row as i32)
            .collect();
        assert_eq!(values(&batch, 0), a);
        let base = |value: &i32| value / 1_000_000 * 1_000_000;
        let scaled = |factor: i32| -> Vec<i32> {
            a.iter()
                .map(|value| base(value) + factor * (value - base(value)))
                .collect()
        };
        assert_eq!(values(&batch, 1), scaled(2));
        assert_eq!(values(&batch, 2), scaled(3));
    }

    #[tokio::test]
    async fn columns_read_in_several_scans_join_their_rows() {
        let (context, files) = context(&["x.parquet"]).await;
        // Two cores a file: columns a and c are read by a scan each.
        let context = Arc::try_unwrap(context)
            .unwrap()
            .with_session_config(SessionConfig::new().with_target_partitions(2));
        let identities = [("x.parquet", 7_500), ("x.parquet", 1), ("x.parquet", 3_000)];
        let fetch =
            Arc::new(RowFetchExec::try_new(rows(&identities), source(files), vec![1]).unwrap());
        let batches = collect(fetch, Arc::new(context)).await.unwrap();
        let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(values(&batch, 0), [7_500, 1, 3_000]);
        assert_eq!(values(&batch, 1), [15_000, 2, 6_000]);
        assert_eq!(values(&batch, 2), [22_500, 3, 9_000]);
    }

    #[test]
    fn columns_are_dealt_to_splits_in_turn() {
        assert_eq!(column_splits(5, 2), [vec![0, 2, 4], vec![1, 3]]);
        assert_eq!(column_splits(2, 8), [vec![0], vec![1]]);
        assert_eq!(column_splits(3, 0), [vec![0, 1, 2]]);
    }

    #[tokio::test]
    async fn no_rows_read_no_file() {
        let (context, _) = context(&[]).await;
        let missing = vec![PartitionedFile::new("missing.parquet", 1)];
        let fetch = Arc::new(RowFetchExec::try_new(rows(&[]), source(missing), vec![1]).unwrap());
        let batches = collect(fetch, context).await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    }

    #[tokio::test]
    async fn output_keeps_the_order_of_its_input() {
        let (_, files) = context(&["x.parquet"]).await;
        let input = rows(&[("x.parquet", 1)]);
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 0));
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(b)]).unwrap();
        let sorted: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(ordering, input));
        let fetch = RowFetchExec::try_new(sorted, source(files), vec![1]).unwrap();
        let ordering = fetch.properties().output_ordering().unwrap().to_string();
        assert_eq!(ordering, "b@1 ASC");
    }
    #[tokio::test]
    async fn output_keeps_the_constants_of_its_input() {
        let (_, files) = context(&["x.parquet"]).await;
        // A filter fixes b, as a predicate pushed into a scan does: rows sorted by b and then any
        // other column need no sort by b.
        let input = rows(&[("x.parquet", 1)]);
        let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 0));
        let fixed = Arc::new(BinaryExpr::new(Arc::clone(&b), Operator::Eq, lit(5)));
        let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(fixed, input).unwrap());
        let fetch = RowFetchExec::try_new(filtered, source(files), vec![1]).unwrap();
        let output_b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));
        let by_b = [PhysicalSortExpr::new_default(output_b)];
        assert!(
            fetch
                .properties()
                .equivalence_properties()
                .ordering_satisfy(by_b)
                .unwrap()
        );
    }
}
