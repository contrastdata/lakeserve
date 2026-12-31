//! The equality deletes of data files as the positions of the rows they delete, which the scan of
//! the files then leaves out as it does those of position deletes. A server finds them once: it
//! reads the key columns of a data file, looks them up in a table of the deleted keys that all of
//! the scan's files share, and keeps the positions. When delete files are added, it looks up only
//! their keys in the files whose positions it knows.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::sync::{Arc, Weak};

use datafusion::arrow::array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_arrays;
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::hash_utils::{RandomState, create_hashes};
use datafusion::common::runtime::SpawnedTask;
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::table_schema::TableSchema;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::UnboundedMemoryPool;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
use datafusion::physical_expr::{PhysicalExpr, conjunction_opt};
use datafusion::physical_plan::fingerprint::{Fingerprint, Fingerprinter};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionConfig;
use datafusion_common::{
    Result, ScalarValue, internal_datafusion_err, internal_err, plan_datafusion_err,
};
use datafusion_functions_aggregate_common::min_max::{max_batch, min_batch};
use futures::{StreamExt, TryStreamExt};
use hashbrown::HashTable;
use lakeserve_common_datafusion::scan::{parquet_reader_factory, uncached_parquet_reader_factory};
use object_store::ObjectMeta;
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::datasource::partition_defaults::IdentityPartitionDefaults;
use crate::datasource::position_deletes::FilePositions;
use crate::datasource::scan::iceberg_schema_evolution_adapter;
use crate::datasource::type_converter::{apply_name_mapping, iceberg_schema_to_spark_arrow};
use crate::io::StoreContext;
use crate::physical_plan::delete_apply_exec::{
    EqualityKeyField, project_equality_key_columns, read_equality_delete_keys,
    resolve_equality_key_fields,
};
use crate::row_level_metadata::parquet_row_position_field;
use crate::spec::Schema;
use crate::spec::delete_index::DeleteFileRef;
use crate::spec::name_mapping::NameMapping;
use crate::utils::external_error;

/// How many delete files are read at a time.
const DELETE_FILES_AT_ONCE: usize = 8;

/// An equality delete file: it deletes the rows with its keys of files added before it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EqualityDeleteFile {
    path: String,
    size: u64,
    data_sequence_number: i64,
    pub(crate) equality_ids: Vec<i32>,
}

impl From<&DeleteFileRef> for EqualityDeleteFile {
    fn from(delete: &DeleteFileRef) -> Self {
        Self {
            path: delete.data_file.file_path.clone(),
            size: delete.data_file.file_size_in_bytes,
            data_sequence_number: delete.data_sequence_number,
            equality_ids: delete.data_file.equality_ids.clone(),
        }
    }
}

/// How the key columns of a data file are read.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct KeyColumns {
    /// The columns, with nothing but keys in them.
    schema: Schema,
    name_mapping: Option<NameMapping>,
    /// The values of the columns that a file of the set's partition may leave out.
    defaults: IdentityPartitionDefaults,
}

impl KeyColumns {
    fn arrow_schema(&self) -> Result<ArrowSchemaRef> {
        let mut schema = iceberg_schema_to_spark_arrow(&self.schema)?;
        if let Some(mapping) = &self.name_mapping {
            schema = apply_name_mapping(&schema, mapping)?;
        }
        self.defaults.schema(&schema)
    }
}

#[derive(Serialize, Deserialize)]
struct EncodedSet {
    columns: KeyColumns,
    files: Vec<EqualityDeleteFile>,
}

/// The equality delete files that apply to the data files that a scan reads of a partition, each
/// of them to those added before it.
#[derive(Debug)]
pub struct EqualityDeleteSet {
    columns: KeyColumns,
    files: Vec<EqualityDeleteFile>,
    /// Of `columns`.
    columns_fingerprint: Fingerprint,
    /// Of each of `files`.
    file_fingerprints: Vec<Fingerprint>,
    /// The places of `files`, the last ones added first.
    newest: Vec<usize>,
}

impl EqualityDeleteSet {
    /// The set of `files`, whose keys are fields of `schema`.
    pub(crate) fn try_new(
        schema: Schema,
        name_mapping: Option<NameMapping>,
        defaults: IdentityPartitionDefaults,
        files: Vec<EqualityDeleteFile>,
    ) -> Result<Self> {
        let columns = KeyColumns {
            schema,
            name_mapping,
            defaults,
        };
        Self::of(EncodedSet { columns, files })
    }

    fn of(EncodedSet { columns, files }: EncodedSet) -> Result<Self> {
        let encoded = serde_json::to_string(&columns)
            .map_err(|error| plan_datafusion_err!("cannot encode equality keys: {error}"))?;
        let mut state = Fingerprinter::part();
        state.write_str(&encoded);
        let file_fingerprints: Vec<_> = files
            .iter()
            .map(|file| {
                let mut state = Fingerprinter::part();
                state.write_str(&file.path);
                state.write_u64(file.size);
                state.write_u64(file.data_sequence_number.cast_unsigned());
                state.write_hash(&file.equality_ids);
                state.finish()
            })
            .collect();
        let mut newest: Vec<_> = (0..files.len()).collect();
        newest.sort_unstable_by_key(|&index| {
            let sequence_number = files[index].data_sequence_number;
            (Reverse(sequence_number), file_fingerprints[index])
        });
        Ok(Self {
            columns,
            files,
            columns_fingerprint: state.finish(),
            file_fingerprints,
            newest,
        })
    }

    pub fn encode(&self) -> Result<String> {
        serde_json::to_string(&serde_json::json!({
            "columns": self.columns,
            "files": self.files,
        }))
        .map_err(|error| plan_datafusion_err!("cannot encode equality deletes: {error}"))
    }

    pub fn try_decode(encoded: &str) -> Result<Self> {
        Self::of(
            serde_json::from_str(encoded)
                .map_err(|error| plan_datafusion_err!("invalid equality deletes: {error}"))?,
        )
    }

    /// A rough size in memory.
    pub(crate) fn size(&self) -> usize {
        let file = size_of::<EqualityDeleteFile>() + size_of::<Fingerprint>() + 128;
        size_of::<Self>() + self.files.len() * file
    }

    /// The files whose keys are loaded to apply those at `indices`. The files among them that a
    /// data file does not need are no newer than it, or have none of its keys, so that one table of
    /// all keys serves the data files that are read for the first time. If a few of the newest
    /// files are enough, as for the data files known before a commit, a table of a power of two of
    /// them does, which the data files added shortly before the commit share.
    fn covering(&self, indices: &[usize]) -> &[usize] {
        let oldest = (self.newest.iter()).rposition(|index| indices.contains(index));
        let few = oldest.map_or(0, |oldest| (oldest + 1).next_power_of_two());
        if few * 4 <= self.newest.len() {
            &self.newest[..few]
        } else {
            &self.newest
        }
    }

    /// The fingerprints of the files at `indices`, in order.
    fn sorted_fingerprints(&self, indices: impl Iterator<Item = usize>) -> Vec<Fingerprint> {
        let mut files: Vec<_> = indices.map(|index| self.file_fingerprints[index]).collect();
        files.sort_unstable();
        files
    }

    /// The fingerprint of the files at `indices` with the columns.
    pub(crate) fn fingerprint(&self, indices: &[usize]) -> Fingerprint {
        let files = self.sorted_fingerprints(indices.iter().copied());
        let mut state = Fingerprinter::part();
        state.write_fingerprint(&self.columns_fingerprint);
        files.iter().for_each(|file| state.write_fingerprint(file));
        state.finish()
    }
}

/// The equality deletes of a data file.
#[derive(Debug, Clone)]
pub struct FileEqualityDeletes {
    set: Arc<EqualityDeleteSet>,
    /// The places in the set of the files that may delete rows of the data file.
    files: Vec<u32>,
    /// The data file's.
    data_sequence_number: i64,
    /// Where the data file is.
    object: ObjectMeta,
}

impl FileEqualityDeletes {
    /// The deletes in `set` that `files` place there of the data file at `object`.
    pub fn try_new(
        set: Arc<EqualityDeleteSet>,
        files: Vec<u32>,
        data_sequence_number: i64,
        object: ObjectMeta,
    ) -> Result<Self> {
        if (files.iter()).any(|&file| file as usize >= set.files.len()) {
            return internal_err!("unknown equality delete file");
        }
        Ok(Self {
            set,
            files,
            data_sequence_number,
            object,
        })
    }

    pub fn set(&self) -> &Arc<EqualityDeleteSet> {
        &self.set
    }

    pub fn files(&self) -> &[u32] {
        &self.files
    }

    pub fn data_sequence_number(&self) -> i64 {
        self.data_sequence_number
    }

    pub(crate) fn location(&self) -> &object_store::path::Path {
        &self.object.location
    }

    fn indices(&self) -> Vec<usize> {
        self.files.iter().map(|&file| file as usize).collect()
    }

    /// A rough size in memory, with a share of the set's, which may be of one file alone.
    pub(crate) fn size(&self) -> usize {
        size_of::<Self>()
            + self.files.len() * size_of::<u32>()
            + self.set.size() / Arc::strong_count(&self.set).max(1)
    }

    /// Tells the rows that these deletes delete of the data file from those of any others.
    pub(crate) fn fingerprint(&self) -> Fingerprint {
        self.set.fingerprint(&self.indices())
    }
}

/// The positions of the rows of a data file that equality deletes delete, with what deleted them.
#[derive(Debug)]
pub(crate) struct AppliedDeletes {
    columns: Fingerprint,
    /// The delete files applied, in order.
    files: Vec<Fingerprint>,
    pub(crate) positions: FilePositions,
}

impl AppliedDeletes {
    /// A rough size in memory.
    pub(crate) fn size(&self) -> usize {
        self.positions.size() + self.files.len() * size_of::<Fingerprint>()
    }
}

/// The positions last found of data files, by their tables and locations, while the cache keeps
/// them: with delete files added, only those are left to apply.
pub(crate) type LastApplied = moka::sync::Cache<String, Weak<AppliedDeletes>>;

/// The keys of equality delete files, and the last delete of each.
pub(crate) struct DeletedKeys(Vec<KeyTable>);

impl std::fmt::Debug for DeletedKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("DeletedKeys")
            .field(
                &self
                    .0
                    .iter()
                    .map(|table| table.rows.num_rows())
                    .sum::<usize>(),
            )
            .finish()
    }
}

impl DeletedKeys {
    /// The keys of the files of `set` at `indices`.
    pub(crate) async fn load(
        store: &StoreContext,
        set: &EqualityDeleteSet,
        indices: &[usize],
    ) -> Result<Self> {
        let mut by_ids = HashMap::<&[i32], Vec<&EqualityDeleteFile>>::new();
        for &index in indices {
            let file = &set.files[index];
            by_ids.entry(&file.equality_ids).or_default().push(file);
        }
        let mut tables = Vec::with_capacity(by_ids.len());
        for (ids, files) in by_ids {
            let fields = Arc::new(resolve_equality_key_fields(&set.columns.schema, ids)?);
            let mut table = KeyTable::try_new(Arc::clone(&fields))?;
            let mut batches = futures::stream::iter(files.into_iter().cloned())
                .map(|file| {
                    let (store, fields) = (store.clone(), Arc::clone(&fields));
                    SpawnedTask::spawn(async move {
                        let (store, path) = store.resolve(&file.path)?;
                        let keys = read_equality_delete_keys(
                            Arc::clone(store),
                            &path,
                            file.size,
                            &fields,
                            &file.path,
                        )
                        .await?;
                        Ok::<_, datafusion_common::DataFusionError>((
                            keys,
                            file.data_sequence_number,
                        ))
                    })
                })
                .buffer_unordered(DELETE_FILES_AT_ONCE);
            while let Some(read) = batches.next().await {
                let (keys, sequence_number) = read.map_err(external_error)??;
                for keys in keys {
                    table.insert(&keys, sequence_number)?;
                }
            }
            table.filter = KeyFilter::new(table.index.iter().map(|&(hash, _)| hash));
            tables.push(table);
        }
        Ok(Self(tables))
    }

    /// What holds for every row of a file with `schema` that has one of the keys, if anything is
    /// known.
    fn predicate(&self, schema: &ArrowSchema) -> Option<Arc<dyn PhysicalExpr>> {
        let ranges: Option<Vec<_>> = self.0.iter().map(|table| table.range(schema)).collect();
        (ranges?.into_iter()).reduce(|a, b| Arc::new(BinaryExpr::new(a, Operator::Or, b)))
    }

    /// A rough size in memory.
    pub(crate) fn size(&self) -> usize {
        self.0.iter().map(KeyTable::size).sum()
    }
}

/// A bit for each of a few values of the hash of a key: most rows have no deleted key, which a look
/// at one bit tells of nearly all of them, in less memory than the keys take.
struct KeyFilter {
    words: Vec<u64>,
    /// What leaves of a hash the place of its bit.
    shift: u32,
}

impl KeyFilter {
    const BITS_PER_KEY: usize = 16;

    fn new(hashes: impl ExactSizeIterator<Item = u64>) -> Self {
        let words = (hashes.len() * Self::BITS_PER_KEY)
            .div_ceil(64)
            .next_power_of_two();
        let mut filter = Self {
            words: vec![0; words],
            shift: 64 - (words * 64).ilog2(),
        };
        for hash in hashes {
            let bit = hash >> filter.shift;
            filter.words[(bit / 64) as usize] |= 1 << (bit % 64);
        }
        filter
    }

    fn may_hold(&self, hash: u64) -> bool {
        let bit = hash >> self.shift;
        self.words[(bit / 64) as usize] >> (bit % 64) & 1 == 1
    }
}

/// What is kept from one lookup to the next.
#[derive(Default)]
struct Lookup {
    hashes: Vec<u64>,
    found: Vec<u32>,
}

/// The deleted keys of the same fields. NULLs are equal.
struct KeyTable {
    fields: Arc<Vec<EqualityKeyField>>,
    converter: RowConverter,
    /// Each key once.
    rows: Rows,
    /// The last sequence number of a file that deletes each key.
    sequence_numbers: Vec<i64>,
    /// The least and the greatest value of each field, unless a key has no value in it.
    bounds: Vec<Option<(ScalarValue, ScalarValue)>>,
    /// The hash and the place of each key.
    index: HashTable<(u64, u32)>,
    /// Of the hashes of all keys, once they are inserted.
    filter: KeyFilter,
    hasher: RandomState,
    hashes: Vec<u64>,
}

impl KeyTable {
    fn try_new(fields: Arc<Vec<EqualityKeyField>>) -> Result<Self> {
        let converter = RowConverter::new(
            (fields.iter())
                .map(|field| SortField::new(field.data_type.clone()))
                .collect(),
        )?;
        Ok(Self {
            rows: converter.empty_rows(0, 0),
            converter,
            fields,
            sequence_numbers: vec![],
            bounds: vec![],
            index: HashTable::new(),
            filter: KeyFilter::new([].into_iter()),
            hasher: RandomState::default(),
            hashes: vec![],
        })
    }

    fn insert(&mut self, keys: &[ArrayRef], sequence_number: i64) -> Result<()> {
        if keys.iter().all(|keys| keys.is_empty()) {
            return Ok(());
        }
        let first = self.sequence_numbers.is_empty();
        let bounds = keys.iter().enumerate().map(|(field, keys)| {
            if keys.null_count() > 0 {
                return None;
            }
            let (min, max) = (min_batch(keys).ok()?, max_batch(keys).ok()?);
            if first {
                return Some((min, max));
            }
            let (least, greatest) = self.bounds[field].clone()?;
            Some((
                if min < least { min } else { least },
                if max > greatest { max } else { greatest },
            ))
        });
        self.bounds = bounds.collect();
        let encoded = self.converter.convert_columns(keys)?;
        self.hashes.clear();
        self.hashes.resize(encoded.num_rows(), 0);
        create_hashes(keys, &self.hasher, &mut self.hashes)?;
        for (row, &hash) in encoded.iter().zip(&self.hashes) {
            let known = self.index.find(hash, |&(other, index)| {
                other == hash && self.rows.row(index as usize) == row
            });
            if let Some(&(_, index)) = known {
                let last = &mut self.sequence_numbers[index as usize];
                *last = sequence_number.max(*last);
                continue;
            }
            let index = u32::try_from(self.sequence_numbers.len())
                .map_err(|_| internal_datafusion_err!("too many equality deletes"))?;
            self.rows.push(row);
            self.sequence_numbers.push(sequence_number);
            (self.index).insert_unique(hash, (hash, index), |&(hash, _)| hash);
        }
        Ok(())
    }

    /// The range of the keys in the columns of `schema`, if any is known.
    fn range(&self, schema: &ArrowSchema) -> Option<Arc<dyn PhysicalExpr>> {
        let ranges = self
            .fields
            .iter()
            .zip(&self.bounds)
            .filter_map(|(key, bounds)| {
                let ((min, max), name) = (bounds.as_ref()?, key.column()?);
                let (index, field) = schema.column_with_name(name)?;
                let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(name, index));
                let compare = |operator, bound: &ScalarValue| {
                    let bound = bound.cast_to(field.data_type()).ok()?;
                    let compared = BinaryExpr::new(Arc::clone(&column), operator, lit(bound));
                    Some(Arc::new(compared) as Arc<dyn PhysicalExpr>)
                };
                conjunction_opt([compare(Operator::GtEq, min)?, compare(Operator::LtEq, max)?])
            });
        conjunction_opt(ranges)
    }

    /// Adds to `deleted` the `positions` of the rows of `batch`, of a file added at
    /// `sequence_number`, whose keys were deleted since.
    fn find(
        &self,
        batch: &RecordBatch,
        positions: &Int64Array,
        sequence_number: i64,
        Lookup { hashes, found }: &mut Lookup,
        deleted: &mut RoaringTreemap,
    ) -> Result<()> {
        let keys = project_equality_key_columns(batch, &self.fields)
            .map_err(|error| internal_datafusion_err!("equality-delete apply: {error}"))?;
        hashes.clear();
        hashes.resize(batch.num_rows(), 0);
        create_hashes(&keys, &self.hasher, hashes)?;
        found.clear();
        found.resize(batch.num_rows(), 0);
        let mut count = 0;
        for (row, &hash) in (0u32..).zip(hashes.iter()) {
            found[count] = row;
            count += usize::from(self.filter.may_hold(hash));
        }
        found.truncate(count);
        // Few rows share the hash of a deleted key without having it: only the keys of those that
        // do are encoded to be compared.
        found.retain(|&row| {
            let hash = hashes[row as usize];
            (self.index.find(hash, |&(other, _)| other == hash)).is_some()
        });
        if found.is_empty() {
            return Ok(());
        }
        let found = UInt32Array::from(found.clone());
        let encoded = self
            .converter
            .convert_columns(&take_arrays(&keys, &found, None)?)?;
        for (&row, key) in found.values().iter().zip(encoded.iter()) {
            let hash = hashes[row as usize];
            let index = self.index.find(hash, |&(other, index)| {
                other == hash && self.rows.row(index as usize) == key
            });
            if index
                .is_some_and(|&(_, index)| self.sequence_numbers[index as usize] > sequence_number)
            {
                let position = positions.value(row as usize);
                deleted.insert(u64::try_from(position).map_err(external_error)?);
            }
        }
        Ok(())
    }

    fn size(&self) -> usize {
        self.rows.size()
            + self.sequence_numbers.capacity() * size_of::<i64>()
            + self.index.allocation_size()
            + self.filter.words.len() * size_of::<u64>()
    }
}

/// What reads the key columns of data files, outside of any query's memory.
#[derive(Clone)]
pub(crate) struct KeyReader {
    url: ObjectStoreUrl,
    readers: Arc<dyn ParquetFileReaderFactory>,
    context: Arc<TaskContext>,
}

impl KeyReader {
    /// The reader of the files of the table at `table_url` in a session with `runtime` and
    /// `config`.
    pub(crate) fn try_new(
        runtime: &RuntimeEnv,
        config: &SessionConfig,
        table_url: &Url,
    ) -> Result<Self> {
        let url = ObjectStoreUrl::parse(&table_url[..url::Position::BeforePath])?;
        let store = runtime.object_store(&url)?;
        let readers = if crate::scoped::is_scoped_url(url.as_str()) {
            uncached_parquet_reader_factory(config, store)
        } else {
            parquet_reader_factory(config, &url, store, &runtime.cache_manager)
        };
        let runtime = RuntimeEnvBuilder::from_runtime_env(runtime)
            .with_memory_pool(Arc::new(UnboundedMemoryPool::default()))
            .build_arc()?;
        Ok(Self {
            url,
            context: Arc::new(
                TaskContext::default()
                    .with_session_config(SessionConfig::from(ConfigOptions::clone(
                        config.options(),
                    )))
                    .with_runtime(runtime),
            ),
            readers,
        })
    }

    /// The positions of the rows of the data file of `deletes` with `keys` deleted since the file
    /// was added.
    async fn deleted_rows(
        &self,
        deletes: &FileEqualityDeletes,
        keys: &Arc<DeletedKeys>,
    ) -> Result<RoaringTreemap> {
        let schema = deletes.set.columns.arrow_schema()?;
        let position = parquet_row_position_field(&schema);
        let options = self.context.session_config().options();
        let mut parquet = crate::datasource::parquet::parquet_options(
            &schema,
            false,
            options.execution.parquet.clone(),
        );
        // The rows are looked up either way: the range of the keys only tells what not to read.
        parquet.global.pushdown_filters = false;
        let predicate = keys.predicate(&schema);
        let position_index = schema.fields().len();
        let schema = TableSchema::builder(schema)
            .with_virtual_columns(vec![position])
            .build();
        let mut source = ParquetSource::new(schema)
            .with_table_parquet_options(parquet)
            .with_parquet_file_reader_factory(Arc::clone(&self.readers));
        if let Some(predicate) = predicate {
            source = source.with_predicate(predicate);
        }
        let config = FileScanConfigBuilder::new(self.url.clone(), Arc::new(source))
            .with_file(PartitionedFile::new_from_meta(deletes.object.clone()))
            .with_expr_adapter(Some(iceberg_schema_evolution_adapter()))
            .build();
        let mut scan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
        if let Some(parts) =
            scan.repartitioned(options.execution.target_partitions, options.as_ref())?
        {
            scan = parts;
        }
        let mut parts = Vec::new();
        for part in 0..scan.output_partitioning().partition_count() {
            let mut batches = scan.execute(part, Arc::clone(&self.context))?;
            let (keys, sequence_number) = (Arc::clone(keys), deletes.data_sequence_number);
            parts.push(SpawnedTask::spawn(async move {
                let mut deleted = RoaringTreemap::new();
                let mut lookup = Lookup::default();
                while let Some(batch) = batches.try_next().await? {
                    let positions = (batch.column(position_index).as_any())
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| internal_datafusion_err!("row positions are not Int64"))?;
                    for table in &keys.0 {
                        table.find(
                            &batch,
                            positions,
                            sequence_number,
                            &mut lookup,
                            &mut deleted,
                        )?;
                    }
                }
                Ok::<_, datafusion_common::DataFusionError>(deleted)
            }));
        }
        let mut deleted = RoaringTreemap::new();
        for part in parts {
            deleted |= part.join_unwind().await.map_err(external_error)??;
        }
        Ok(deleted)
    }

    /// The rows that `deletes` delete of their data file, which `last` knows as `file` if fewer of
    /// them were applied to it before. `load_keys` loads, or shares, the keys of the delete files
    /// at some places of the set.
    pub(crate) async fn apply<F>(
        &self,
        deletes: &FileEqualityDeletes,
        file: String,
        last: &LastApplied,
        load_keys: impl FnOnce(Vec<usize>) -> F,
    ) -> Result<Arc<AppliedDeletes>>
    where
        F: Future<Output = Result<Arc<DeletedKeys>>>,
    {
        let set = &deletes.set;
        let mut own = deletes.indices();
        let files = set.sorted_fingerprints(own.iter().copied());
        let known = last.get(&file).and_then(|known| known.upgrade());
        let known = known.filter(|known| {
            known.columns == set.columns_fingerprint
                && (known.files.iter()).all(|file| files.binary_search(file).is_ok())
        });
        if let Some(known) = &known {
            own.retain(|&file| (known.files.binary_search(&set.file_fingerprints[file])).is_err());
            if own.is_empty() {
                return Ok(Arc::clone(known));
            }
        }
        let keys = load_keys(set.covering(&own).to_vec()).await?;
        let mut positions = self.deleted_rows(deletes, &keys).await?;
        if let Some(known) = known {
            positions |= &known.positions.positions;
        }
        let applied = Arc::new(AppliedDeletes {
            columns: set.columns_fingerprint,
            files,
            positions: FilePositions::new(positions),
        });
        last.insert(file, Arc::downgrade(&applied));
        Ok(applied)
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};

    use super::*;
    use crate::spec::{NestedField, PrimitiveType, Type};

    fn schema() -> Schema {
        let field = |id, name, primitive| {
            Arc::new(NestedField::optional(id, name, Type::Primitive(primitive)))
        };
        Schema::builder()
            .with_fields([
                field(1, "id", PrimitiveType::Long),
                field(2, "name", PrimitiveType::String),
            ])
            .build()
            .unwrap()
    }

    fn keys(ids: &[Option<i64>], names: &[Option<&str>]) -> Vec<ArrayRef> {
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ]
    }

    #[test]
    fn the_last_delete_of_a_key_deletes_the_rows_before_it() {
        let fields = Arc::new(resolve_equality_key_fields(&schema(), &[1, 2]).unwrap());
        let mut table = KeyTable::try_new(fields).unwrap();
        let (a, b) = (Some("a"), Some("b"));
        for (ids, names, sequence_number) in [
            (vec![Some(1), None], vec![a, a], 5),
            (vec![Some(1), Some(2)], vec![a, None], 3),
            (vec![Some(1)], vec![b], 7),
        ] {
            table.insert(&keys(&ids, &names), sequence_number).unwrap();
        }
        table.filter = KeyFilter::new(table.index.iter().map(|&(hash, _)| hash));
        assert_eq!(table.rows.num_rows(), 4);

        let ids = [Some(1), Some(1), None, Some(2), Some(2), None];
        let names = [a, b, a, None, a, None];
        let batch = RecordBatch::try_from_iter_with_nullable(
            ["id", "name"]
                .into_iter()
                .zip(keys(&ids, &names))
                .map(|(name, column)| (name, column, true)),
        )
        .unwrap();
        let positions = Int64Array::from_iter_values(100..106);
        let deleted = |sequence_number| {
            let mut deleted = RoaringTreemap::new();
            table
                .find(
                    &batch,
                    &positions,
                    sequence_number,
                    &mut Lookup::default(),
                    &mut deleted,
                )
                .unwrap();
            deleted.into_iter().collect::<Vec<_>>()
        };
        assert_eq!(deleted(1), [100, 101, 102, 103]);
        assert_eq!(deleted(3), [100, 101, 102]);
        assert_eq!(deleted(5), [101]);
        assert!(deleted(7).is_empty());
    }

    #[test]
    fn the_range_of_the_keys_holds_for_the_rows_deleted() {
        let schema = schema();
        let columns = ArrowSchema::new(vec![
            Field::new("name", DataType::Utf8View, true),
            Field::new("id", DataType::Int64, true),
        ]);
        let table = |ids: &[i32], inserted: &[Vec<ArrayRef>]| {
            let fields = Arc::new(resolve_equality_key_fields(&schema, ids).unwrap());
            let mut table = KeyTable::try_new(fields).unwrap();
            for keys in inserted {
                table.insert(keys, 1).unwrap();
            }
            table
        };
        let range = |tables| {
            let predicate = DeletedKeys(tables).predicate(&columns);
            predicate.map(|predicate| predicate.to_string())
        };
        let both = || {
            table(
                &[1, 2],
                &[
                    keys(&[Some(5), Some(3)], &[Some("b"), Some("c")]),
                    keys(&[], &[]),
                    keys(&[Some(9)], &[None]),
                    keys(&[Some(4)], &[Some("a")]),
                ],
            )
        };
        let names = |name| table(&[2], &[vec![Arc::new(StringArray::from(vec![name]))]]);
        // Rows with a NULL name are deleted, so that only the ids tell.
        assert_eq!(range(vec![both()]).unwrap(), "id@1 >= 3 AND id@1 <= 9");
        assert_eq!(
            range(vec![both(), names(Some("d"))]).unwrap(),
            "id@1 >= 3 AND id@1 <= 9 OR name@0 >= d AND name@0 <= d"
        );
        assert_eq!(range(vec![both(), names(None)]), None);
        assert_eq!(range(vec![]), None);
    }

    #[test]
    fn a_filter_holds_the_hashes_of_all_keys() {
        // Spread as those of keys are.
        let hash = |key: u64| key.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        for keys in [0, 1, 3, 4, 5, 1000] {
            let filter = KeyFilter::new((0..keys).map(hash).collect::<Vec<_>>().into_iter());
            assert!((0..keys).all(|key| filter.may_hold(hash(key))));
            let others = (keys..keys + 10_000).filter(|&key| filter.may_hold(hash(key)));
            assert!(others.count() < 1000, "{keys} keys");
        }
    }

    #[test]
    fn few_new_deletes_are_applied_without_the_keys_of_the_others() {
        let files =
            [30, 10, 90, 50, 20, 70, 40, 80, 60].map(|data_sequence_number| EqualityDeleteFile {
                path: data_sequence_number.to_string(),
                size: 10,
                data_sequence_number,
                equality_ids: vec![1],
            });
        let set = EqualityDeleteSet::try_new(
            schema(),
            None,
            IdentityPartitionDefaults::default(),
            files.to_vec(),
        )
        .unwrap();
        let covering = |indices: &[usize]| {
            let covering = set.covering(indices).iter();
            covering
                .map(|&index| files[index].data_sequence_number)
                .collect::<Vec<_>>()
        };
        assert!(covering(&[]).is_empty());
        assert_eq!(covering(&[2]), [90]);
        assert_eq!(covering(&[7]), [90, 80]);
        assert_eq!(covering(&[7, 2]), [90, 80]);
        // Most of the files: all of them.
        let all = [90, 80, 70, 60, 50, 40, 30, 20, 10];
        assert_eq!(covering(&[5, 2]), all);
        assert_eq!(covering(&[1]), all);
    }

    #[test]
    fn a_decoded_set_is_the_set_encoded() {
        let file = |path: &str, data_sequence_number| EqualityDeleteFile {
            path: path.to_string(),
            size: 10,
            data_sequence_number,
            equality_ids: vec![1],
        };
        let set = |files| {
            EqualityDeleteSet::try_new(schema(), None, IdentityPartitionDefaults::default(), files)
                .unwrap()
        };
        let both = set(vec![file("a", 2), file("b", 3)]);
        let decoded = EqualityDeleteSet::try_decode(&both.encode().unwrap()).unwrap();
        assert_eq!(decoded.files, both.files);
        assert_eq!(decoded.fingerprint(&[0, 1]), both.fingerprint(&[1, 0]));
        // A set of other files knows those they share by the same fingerprint.
        assert_eq!(
            set(vec![file("b", 3)]).fingerprint(&[0]),
            both.fingerprint(&[1])
        );
        assert_ne!(
            set(vec![file("b", 4)]).fingerprint(&[0]),
            both.fingerprint(&[1])
        );
        let object = crate::utils::immutable_object_meta("data".into(), 1);
        assert!(FileEqualityDeletes::try_new(Arc::new(both), vec![2], 1, object).is_err());
    }
}
