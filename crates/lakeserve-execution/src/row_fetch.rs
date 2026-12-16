//! Reading the columns that a top-N left out, for the rows it kept.
//!
//! A top-N over wide rows sorts only the columns that it and the nodes under it read, each row
//! with the id of the row of a scan it comes from: the file's key and the row's index there,
//! in one `Int64`. [`RowFetchExec`] then reads the other columns of the rows that remain,
//! selecting them in their files by index.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Int64Array, RecordBatch, StringArray, UInt32Array,
};
use datafusion::arrow::compute::{concat_batches, take};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Constraints, Result, internal_datafusion_err, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::parquet::ParquetRowSelection;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    ColumnarValue, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use datafusion::parquet::file::metadata::PageIndexPolicy;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
use datafusion::physical_expr::projection::{
    ProjectionExprs, ProjectionMapping, ProjectionTargets,
};
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, ScalarFunctionExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, Time,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, PlanProperties, collect,
};
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use futures::TryStreamExt;
use lakeserve_common_datafusion::scan::{ParquetScanMetadata, parquet_scan};

/// The most bits of a row id that hold its file's key: the index of a row in its file takes
/// the others, at least 24.
pub const MAX_FILE_BITS: u32 = 40;

/// The id of each row of a scan: the top `file_bits` bits of its file's [`FileKey`], then the
/// row's index in the file.
///
/// The parts of a scan of the file each name it, and the index of a row is its position in the
/// whole file, so that all of them compute the same id.
pub fn row_id_expr(file_bits: u32, config: &Arc<ConfigOptions>) -> Arc<dyn PhysicalExpr> {
    use datafusion::functions::core::{file_row_index, input_file_name};
    let file = Arc::new(ScalarFunctionExpr::new(
        "input_file_name",
        input_file_name(),
        vec![],
        Arc::new(Field::new("input_file_name", DataType::Utf8, true)),
        Arc::clone(config),
    ));
    let hash = Arc::new(ScalarFunctionExpr::new(
        FileKey::NAME,
        Arc::new(ScalarUDF::from(FileKey::new())),
        vec![file],
        Arc::new(Field::new(FileKey::NAME, DataType::Int64, false)),
        Arc::clone(config),
    ));
    let row = Arc::new(ScalarFunctionExpr::new(
        "file_row_index",
        file_row_index(),
        vec![],
        Arc::new(Field::new("file_row_index", DataType::Int64, true)),
        Arc::clone(config),
    ));
    let key = Arc::new(BinaryExpr::new(
        hash,
        Operator::BitwiseAnd,
        lit(file_mask(file_bits)),
    ));
    Arc::new(BinaryExpr::new(key, Operator::BitwiseOr, row))
}

/// The Spark `xxhash64` of a file's name, of which the top bits of a row id are its file's key.
///
/// A scan reads the name of its file as one value for all the rows of a batch, which it hashes
/// once; Spark's function hashes only arrays of names.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FileKey {
    signature: Signature,
}

impl FileKey {
    pub const NAME: &str = "lakeserve_file_key";

    pub fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
        }
    }
}

impl Default for FileKey {
    fn default() -> Self {
        Self::new()
    }
}

impl ScalarUDFImpl for FileKey {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let hash = ScalarUDF::from(SparkXxhash64::new());
        match args.args.as_slice() {
            // Of one row, Spark's function returns one value.
            [ColumnarValue::Scalar(_)] => hash.invoke_with_args(ScalarFunctionArgs {
                number_rows: 1,
                ..args
            }),
            _ => hash.invoke_with_args(args),
        }
    }
}

/// The bits of a row id that hold its file's key.
fn file_mask(file_bits: u32) -> i64 {
    match file_bits {
        0 => 0,
        bits => i64::MIN >> (bits - 1),
    }
}

/// The Spark `xxhash64` of each of `names`, as [`row_id_expr`] computes it of a file's name.
pub fn file_hashes<'a>(names: impl ExactSizeIterator<Item = &'a str>) -> Result<Vec<i64>> {
    let rows = names.len();
    let names: ArrayRef = Arc::new(StringArray::from_iter_values(names));
    let args = ScalarFunctionArgs {
        args: vec![ColumnarValue::Array(names)],
        arg_fields: vec![Arc::new(Field::new("name", DataType::Utf8, true))],
        number_rows: rows,
        return_field: Arc::new(Field::new("xxhash64", DataType::Int64, false)),
        config_options: Arc::new(ConfigOptions::default()),
    };
    let hashes = ScalarUDF::from(SparkXxhash64::new())
        .invoke_with_args(args)?
        .into_array(rows)?;
    let Some(hashes) = hashes.as_primitive_opt::<Int64Type>() else {
        return internal_err!("xxhash64 returns Int64");
    };
    Ok(hashes.values().to_vec())
}

/// The fewest bits, of at least 16 and at most [`MAX_FILE_BITS`], whose keys tell apart the files
/// of `hashes`, which hold at most `max_rows` rows each if known; `None` if there are none.
pub fn file_bits(hashes: &[i64], max_rows: Option<u64>) -> Option<u32> {
    if hashes.is_empty() {
        return None;
    }
    // A file of unknown rows has fewer than 2^32.
    let index_bits = max_rows
        .map_or(32, |rows| 64 - rows.leading_zeros())
        .max(24);
    let most = MAX_FILE_BITS.min(64 - index_bits);
    (16..=most).find(|&bits| {
        let mask = file_mask(bits);
        let mut keys: Vec<i64> = hashes.iter().map(|hash| hash & mask).collect();
        keys.sort_unstable();
        keys.windows(2).all(|pair| pair[0] != pair[1])
    })
}

/// Fills columns of its input's rows with the columns of the rows of a scan that they read.
///
/// One input column holds the id of each row's row of the scan ([`row_id_expr`]), or NULL if
/// it has none, as on the side of an outer join without a match: then the columns it fills are
/// NULL. The source is a Parquet scan of all the files the rows may come from, without filter,
/// of the columns to read followed by the id; it is run over the rows' files only, each
/// selecting its rows.
#[derive(Debug)]
pub struct RowFetchExec {
    input: Arc<dyn ExecutionPlan>,
    source: Arc<dyn ExecutionPlan>,
    /// The input column of the ids.
    row_id: usize,
    /// The bits of an id that hold its file's key.
    file_bits: u32,
    /// The positions of the output that columns of the source fill, each with the column.
    fills: Vec<(usize, usize)>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl RowFetchExec {
    /// Creates the fetch into the positions of `fills` of the rows of `input` of the columns of
    /// `source` that they name, by the ids in the input's column `row_id`, whose top `file_bits`
    /// bits key the file. The output has the fields of `schema`: those of the input elsewhere.
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        source: Arc<dyn ExecutionPlan>,
        row_id: usize,
        file_bits: u32,
        fills: Vec<(usize, usize)>,
        schema: SchemaRef,
    ) -> Result<Self> {
        if parquet_scan(&source).is_none() {
            return internal_err!("the source of a row fetch must be a Parquet scan");
        }
        let (input_schema, source_schema) = (input.schema(), source.schema());
        let Some(read) = source_schema.fields().len().checked_sub(1) else {
            return internal_err!("the source of a row fetch reads a row id");
        };
        let is_id = |schema: &Schema, index: usize| {
            index < schema.fields().len() && schema.field(index).data_type() == &DataType::Int64
        };
        if !is_id(&input_schema, row_id) || !is_id(&source_schema, read) {
            return internal_err!(
                "a row fetch reads Int64 row ids, not {:?} at {row_id} of its input or {:?} \
                 at the end of its source",
                input_schema
                    .fields()
                    .get(row_id)
                    .map(|field| field.data_type()),
                source_schema
                    .fields()
                    .get(read)
                    .map(|field| field.data_type())
            );
        }
        if !(1..=MAX_FILE_BITS).contains(&file_bits) {
            return internal_err!("a row fetch keys files by 1 to {MAX_FILE_BITS} bits");
        }
        if schema.fields().len() != input_schema.fields().len() {
            return internal_err!("a row fetch keeps the columns of its input");
        }
        let mut filled = vec![false; schema.fields().len()];
        for &(position, column) in &fills {
            if position >= filled.len() || column >= read || filled[position] {
                return internal_err!("a row fetch fills each position once, from a column");
            }
            filled[position] = true;
            if schema.field(position).data_type() != source_schema.field(column).data_type() {
                return internal_err!("a row fetch fills a column with one of its type");
            }
        }
        if !filled[row_id] {
            return internal_err!("a row fetch replaces its row ids");
        }
        for (position, filled) in filled.iter().enumerate() {
            if !filled
                && schema.field(position).data_type() != input_schema.field(position).data_type()
            {
                return internal_err!("a row fetch keeps the type of a column it does not fill");
            }
        }
        let properties = PlanProperties::new(
            Self::equivalence(&input, &filled, &schema)?,
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Ok(Self {
            input,
            source,
            row_id,
            file_bits,
            fills,
            schema,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    /// The scan of the columns to read, then the row id, over all the files the rows may come
    /// from.
    pub fn source(&self) -> &Arc<dyn ExecutionPlan> {
        &self.source
    }

    /// The input column of the row ids.
    pub fn row_id(&self) -> usize {
        self.row_id
    }

    /// The bits of a row id that hold its file's key.
    pub fn file_bits(&self) -> u32 {
        self.file_bits
    }

    /// The positions of the output that columns of the source fill, each with the column.
    pub fn fills(&self) -> &[(usize, usize)] {
        &self.fills
    }

    /// What the input's rows are known to satisfy, over the output: rows keep their order, and
    /// the columns it does not fill keep their constants and equalities, as a predicate of its
    /// scan gives them; no constraint is carried. Without the constants, a sort above that
    /// relies on one would find its input unsorted: a sort by a column that a filter fixes and
    /// another, over input sorted by the other alone. Nothing is carried of a filled column,
    /// whose input was a placeholder: a NULL constant or a row id.
    fn equivalence(
        input: &Arc<dyn ExecutionPlan>,
        filled: &[bool],
        schema: &SchemaRef,
    ) -> Result<EquivalenceProperties> {
        let input_schema = input.schema();
        let mapping: ProjectionMapping = filled
            .iter()
            .enumerate()
            .filter(|(_, filled)| !**filled)
            .map(|(position, _)| {
                let source: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(input_schema.field(position).name(), position));
                let target: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(schema.field(position).name(), position));
                (source, ProjectionTargets::from(vec![(target, position)]))
            })
            .collect();
        // The input's constraints are not carried: they may hold of the row ids, not of the
        // columns that replace them.
        Ok(input
            .properties()
            .equivalence_properties()
            .project(&mapping, Arc::clone(schema))
            .with_constraints(Constraints::default()))
    }
}

impl DisplayAs for RowFetchExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let fetched = self.source.schema().fields().len() - 1;
        let files = parquet_scan(&self.source)
            .map(|(config, _)| config.file_groups.iter().map(FileGroup::len).sum::<usize>())
            .unwrap_or_default();
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "{}: columns={fetched}, files={files}, row_id={}",
                    self.name(),
                    self.row_id
                )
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
            self.row_id,
            self.file_bits,
            self.fills.clone(),
            Arc::clone(&self.schema),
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
            row_id: self.row_id,
            mask: file_mask(self.file_bits),
            fills: self.fills.clone(),
            columns: self.source.schema().fields().len() - 1,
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
    /// The scan of the columns to read, then the row id.
    config: FileScanConfig,
    row_id: usize,
    /// The bits of a row id that hold its file's key.
    mask: i64,
    fills: Vec<(usize, usize)>,
    /// The number of columns the source reads.
    columns: usize,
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
        let Some(ids) = rows.column(self.row_id).as_primitive_opt::<Int64Type>() else {
            return internal_err!("a row fetch reads Int64 row ids");
        };
        let ids = ids.clone();
        let fetched = if ids.null_count() == ids.len() {
            vec![]
        } else {
            let _timer = self.fetch_time.timer();
            let groups = self.file_groups(&ids, &context).await?;
            let splits = column_splits(
                self.columns,
                context.session_config().target_partitions() / groups.len().max(1),
            );
            let scans = splits
                .iter()
                .map(|columns| self.scan(groups.clone(), columns))
                .collect::<Result<Vec<_>>>()?;
            let schemas: Vec<SchemaRef> = scans.iter().map(|scan| scan.schema()).collect();
            let fetched = futures::future::try_join_all(
                scans
                    .into_iter()
                    .map(|scan| collect(scan, Arc::clone(&context))),
            )
            .await?;
            splits
                .into_iter()
                .zip(schemas)
                .zip(fetched)
                .map(|((columns, schema), batches)| (columns, schema, batches))
                .collect()
        };
        let _timer = self.metrics.elapsed_compute().timer();
        let batch = self.assemble(&rows, &ids, &fetched)?;
        self.metrics.record_output(batch.num_rows());
        Ok(batch)
    }

    /// The files of `ids`, each a group that selects its rows. If all rows are in one
    /// file, spread its selected row groups across the available partitions. A one-partition
    /// scan runs inline in `collect`, serializing even the separate columns' decoders.
    async fn file_groups(&self, ids: &Int64Array, context: &TaskContext) -> Result<Vec<FileGroup>> {
        let files: Vec<&PartitionedFile> = self
            .config
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .collect();
        let hashes = file_hashes(files.iter().map(|file| file.object_meta.location.as_ref()))?;
        let by_key: HashMap<i64, &PartitionedFile> = hashes
            .iter()
            .zip(&files)
            .map(|(hash, file)| (hash & self.mask, *file))
            .collect();
        let mut indexes = BTreeMap::<i64, Vec<i64>>::new();
        for id in ids.iter().flatten() {
            indexes
                .entry(id & self.mask)
                .or_default()
                .push(id & !self.mask);
        }
        let store = context
            .runtime_env()
            .object_store(&self.config.object_store_url)?;
        let cache = lakeserve_common_datafusion::scan::file_metadata_cache_for(
            &context.runtime_env().cache_manager,
            &self.config.object_store_url,
        );
        let partitions = if indexes.len() == 1 {
            context.session_config().target_partitions()
        } else {
            1
        };
        let groups = futures::future::try_join_all(indexes.into_iter().map(|(key, indexes)| {
            let file = by_key.get(&key).copied();
            let (store, cache) = (&store, &cache);
            async move {
                let file = file.ok_or_else(|| {
                    internal_datafusion_err!("a row to fetch comes from no file of the scan")
                })?;
                let (count, selections) = match file.extensions.get::<ParquetScanMetadata>() {
                    Some(metadata) => split_rows(
                        indexes,
                        metadata.row_groups.iter().map(|group| group.num_rows),
                        partitions,
                    ),
                    None => {
                        let metadata = DFParquetMetadata::new(store.as_ref(), &file.object_meta)
                            .with_metadata_size_hint(file.metadata_size_hint)
                            .with_file_metadata_cache(Some(Arc::clone(cache)))
                            .with_page_index_policy(Some(PageIndexPolicy::Skip))
                            .fetch_metadata()
                            .await?;
                        split_rows(
                            indexes,
                            metadata
                                .row_groups()
                                .iter()
                                .map(|group| group.num_rows() as u64),
                            partitions,
                        )
                    }
                };
                let mut file = file.clone();
                file.range = None;
                file.statistics = None;
                selections
                    .into_iter()
                    .map(|rows| {
                        let selection = ParquetRowSelection::new(selection(rows, count)?);
                        Ok(FileGroup::new(vec![file.clone().with_extension(selection)]))
                    })
                    .collect::<Result<Vec<_>>>()
            }
        }))
        .await?;
        Ok(groups.into_iter().flatten().collect())
    }

    /// The scan of the fetched `columns` of the files of `groups`, each a partition, with the
    /// rows' ids.
    fn scan(&self, groups: Vec<FileGroup>, columns: &[usize]) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self.config.projected_schema()?;
        let indices: Vec<usize> = columns.iter().copied().chain([self.columns]).collect();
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

    /// The output: `rows` with the positions of the fills holding their columns among `fetched`,
    /// the batches of each of the [`column_splits`] with its columns, by the rows' `ids`.
    fn assemble(
        &self,
        rows: &RecordBatch,
        ids: &Int64Array,
        fetched: &[(Vec<usize>, SchemaRef, Vec<RecordBatch>)],
    ) -> Result<RecordBatch> {
        // For each source column, its split and its index there.
        let mut found_in = vec![(0, 0); self.columns];
        // For each split, its rows in one batch and the index there of each of `rows`.
        let mut splits = Vec::with_capacity(fetched.len());
        for (split, (columns, schema, batches)) in fetched.iter().enumerate() {
            for (index, &column) in columns.iter().enumerate() {
                found_in[column] = (split, index);
            }
            let batch = concat_batches(schema, batches)?;
            let Some(read) = batch.column(columns.len()).as_primitive_opt::<Int64Type>() else {
                return internal_err!("a row fetch reads Int64 row ids");
            };
            let at: HashMap<i64, u32> = read
                .iter()
                .enumerate()
                .filter_map(|(row, id)| Some((id?, u32::try_from(row).ok()?)))
                .collect();
            let indices = ids
                .iter()
                .map(|id| match id {
                    None => Ok(None),
                    Some(id) => at.get(&id).copied().map(Some).ok_or_else(|| {
                        internal_datafusion_err!("row {} of a scan was not read back", id)
                    }),
                })
                .collect::<Result<UInt32Array>>()?;
            splits.push((batch, indices));
        }
        let mut columns: Vec<ArrayRef> = rows.columns().to_vec();
        for &(position, column) in &self.fills {
            let field = self.schema.field(position);
            columns[position] = match splits.is_empty() {
                // Every row has a NULL id.
                true => {
                    datafusion::arrow::array::new_null_array(field.data_type(), rows.num_rows())
                }
                false => {
                    let (split, index) = found_in[column];
                    let (batch, indices) = &splits[split];
                    take(batch.column(index).as_ref(), indices, None)?
                }
            };
        }
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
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

/// Deal the selected row groups to at most `partitions` readers. Keep every row of a
/// group with the same reader so that no column chunk or dictionary is read twice.
fn split_rows(
    mut indexes: Vec<i64>,
    sizes: impl Iterator<Item = u64>,
    partitions: usize,
) -> (u64, Vec<Vec<i64>>) {
    if partitions <= 1 || indexes.len() <= 1 {
        return (sizes.sum(), vec![indexes]);
    }
    indexes.sort_unstable();
    let mut rows = indexes.as_slice();
    let mut selections: Vec<Vec<i64>> = vec![];
    let mut count = 0;
    let mut next = 0;
    for size in sizes {
        count += size;
        let end = rows.partition_point(|&row| row < count as i64);
        if end > 0 {
            if next == selections.len() {
                selections.push(vec![]);
            }
            selections[next].extend_from_slice(&rows[..end]);
            rows = &rows[end..];
            next = (next + 1) % partitions;
        }
    }
    // Let selection() report any invalid indexes.
    if !rows.is_empty() {
        selections.push(rows.to_vec());
    }
    (count, selections)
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
    use datafusion::common::ScalarValue;

    use super::*;

    #[test]
    fn fetches_do_not_split_a_row_group_across_readers() {
        let rows = vec![11, 2, 8, 2, 3, 6, 14];
        let sizes = [3, 3, 0, 3, 6];
        let split = |n| split_rows(rows.clone(), sizes.into_iter(), n);
        assert_eq!(split(1), (15, vec![rows.clone()]));
        assert_eq!(split(2), (15, vec![vec![2, 2, 6, 8], vec![3, 11, 14]]));
        assert_eq!(
            split(8),
            (15, vec![vec![2, 2], vec![3], vec![6, 8], vec![11, 14]])
        );
    }

    #[test]
    fn a_file_key_hashes_the_name_a_scan_reads_once_for_a_batch() {
        let name = "s3://bucket/table/data/part-0.parquet";
        let args = |value: ColumnarValue| ScalarFunctionArgs {
            args: vec![value],
            arg_fields: vec![Arc::new(Field::new("name", DataType::Utf8, true))],
            number_rows: 3,
            return_field: Arc::new(Field::new(FileKey::NAME, DataType::Int64, false)),
            config_options: Arc::new(ConfigOptions::default()),
        };
        let key = ScalarUDF::from(FileKey::new());
        let expected = file_hashes([name].into_iter()).unwrap()[0];
        let scalar = key
            .invoke_with_args(args(ColumnarValue::Scalar(ScalarValue::from(name))))
            .unwrap()
            .into_array(3)
            .unwrap();
        let names: ArrayRef = Arc::new(StringArray::from(vec![name; 3]));
        let array = key
            .invoke_with_args(args(ColumnarValue::Array(names)))
            .unwrap()
            .into_array(3)
            .unwrap();
        for keys in [scalar, array] {
            assert_eq!(keys.as_primitive::<Int64Type>().values(), &[expected; 3]);
        }
    }
}
