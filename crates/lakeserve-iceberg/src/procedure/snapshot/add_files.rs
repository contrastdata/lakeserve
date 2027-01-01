//! `add_files`: lists existing Parquet files in a table, which stay where they are.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::{DataFusionError, Result, ScalarValue, not_impl_err, plan_err};
use datafusion::execution::TaskContext;
use futures::{StreamExt, TryStreamExt, stream};
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::storage_credentials::store_scope;
use lakeserve_common_datafusion::catalog::{LakehouseExecutionContext, PublishDeadline, TableKind};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_data_source::listing::utils::hive_partition_values;
use lakeserve_source::lakeprocedure::LakeProcedureInvocation;
use lakeserve_sql_analyzer::expression::from_ast_object_name;
use lakeserve_sql_analyzer::parser::parse_object_name;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectMeta, ObjectStore};
use parquet::arrow::async_reader::AsyncFileReader;
use url::{Position, Url};

use super::super::arguments::{optional_bool, optional_i32, optional_string_map, required_string};
use super::commit::commit_prepared_operation;
use super::operation::PreparedSnapshotOperation;
use super::producer::{NextSnapshot, prepare_snapshot};
use crate::datasource::type_converter::iceberg_type_to_arrow;
use crate::ddl::default_name_mapping;
use crate::io::StoreContext;
use crate::io::parquet_reader::ObjectStoreParquetReader;
use crate::operations::write::arrow_parquet::ParquetFileMeta;
use crate::operations::write::base_writer::DataFileWriter;
use crate::operations::write::metrics::MetricsConfig;
use crate::operations::{CommitBranch, SnapshotUpdateKind};
use crate::spec::types::Type;
use crate::spec::types::values::Literal;
use crate::spec::{
    DEFAULT_SCHEMA_NAME_MAPPING, DataFile, NameMapping, PartitionSpec, Schema, SortOrder,
    TableMetadata, TableUpdate, Transform,
};
use crate::table::files::collect_live_files;
use crate::utils::conversions::scalar_to_primitive_literal;
use crate::utils::{external_error, parse_absolute_url};

/// The footers that are read at once if the call does not say.
const PARALLELISM: usize = 32;

/// The manifests that the search for files that are in the table already reads at once.
const MANIFEST_CONCURRENCY: usize = 16;

/// The values of a file's partition directories, by their names.
type PartitionValues = Vec<(String, Option<String>)>;

/// A file to add.
struct Found {
    object: ObjectMeta,
    partition: PartitionValues,
}

/// The files to add, as they are in a table of `basis`.
struct Described {
    basis: Basis,
    files: Vec<DataFile>,
}

/// What the description of a file depends on, which a concurrent commit may change.
#[derive(PartialEq)]
struct Basis {
    schema_id: i32,
    specs: Vec<PartitionSpec>,
    properties: HashMap<String, String>,
}

impl Basis {
    fn of(metadata: &TableMetadata) -> Self {
        Self {
            schema_id: metadata.current_schema_id,
            specs: metadata.partition_specs.clone(),
            properties: metadata.properties.clone(),
        }
    }
}

struct AddFiles<'a> {
    /// The table as the call names it, for messages.
    table: String,
    store: &'a StoreContext,
    table_url: &'a Url,
    time_zone: String,
    found: Vec<Found>,
    filter: BTreeMap<String, String>,
    check_duplicates: bool,
    parallelism: usize,
    described: tokio::sync::Mutex<Option<Described>>,
}

pub(crate) async fn add_files(
    ctx: &TaskContext,
    table_url: &Url,
    table_properties: &[(String, String)],
    lakehouse_table: Option<&LakehouseExecutionContext>,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    let source = source_location(ctx, &required_string(invocation, "source_table")?).await?;
    let parallelism = match optional_i32(invocation, "parallelism")? {
        None => PARALLELISM,
        Some(value) => match usize::try_from(value) {
            Ok(value) if value > 0 => value,
            _ => return plan_err!("Parallelism should be larger than 0"),
        },
    };
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(table_url)
        .map_err(external_error)?;
    let store = StoreContext::new(object_store, table_url)?;
    let execution = &ctx.session_config().options().execution;
    let call = AddFiles {
        table: lakehouse_table.map_or_else(
            || table_url.to_string(),
            |table| table.catalog_table().join("."),
        ),
        found: find(&store.base, &source_prefix(table_url, &source)?, &source).await?,
        store: &store,
        table_url,
        time_zone: (execution.time_zone.as_ref()).map_or("UTC".into(), |zone| zone.to_string()),
        filter: optional_string_map(invocation, "partition_filter")?.unwrap_or_default(),
        check_duplicates: optional_bool(invocation, "check_duplicate_files")?.unwrap_or(true),
        parallelism,
        described: Default::default(),
    };
    let committed = commit_prepared_operation(
        ctx,
        table_url,
        table_properties,
        lakehouse_table,
        false,
        None,
        (PublishDeadline::start(), Default::default()),
        |metadata| {
            let (call, schema) = (&call, invocation.procedure.schema());
            async move { call.prepare(&metadata, schema).await }
        },
    )
    .await?;
    Ok(committed.output)
}

/// The location of `source`, which is `parquet` and a path, or a table of a catalog that is a
/// directory of Parquet files.
async fn source_location(ctx: &TaskContext, source: &str) -> Result<String> {
    let parts = parse_object_name(source)
        .and_then(from_ast_object_name)
        .map(Vec::<String>::from)
        .map_err(|_| {
            DataFusionError::Plan(format!(
                "Cannot parse identifier for parameter 'source_table': {source}"
            ))
        })?;
    if let [format, path] = parts.as_slice() {
        match format.to_ascii_lowercase().as_str() {
            "parquet" => return Ok(path.clone()),
            "orc" | "avro" => {
                return not_impl_err!("add_files reads Parquet files, and not {format}");
            }
            _ => {}
        }
    }
    let status = ctx
        .extension::<CatalogManager>()?
        .get_table(&parts)
        .await
        .map_err(external_error)?;
    match status.kind {
        TableKind::Table {
            location: Some(location),
            format,
            ..
        } if format.eq_ignore_ascii_case("parquet") => Ok(location),
        TableKind::Table { format, .. } => {
            plan_err!("add_files reads tables of Parquet files, and {source} is stored as {format}")
        }
        _ => plan_err!("add_files reads tables, and {source} is a view"),
    }
}

/// The path of `source` in the store of the table, the only one that a read of the table uses.
fn source_prefix(table_url: &Url, source: &str) -> Result<ObjectPath> {
    if let Some(url) = parse_absolute_url(source) {
        let scope = |url: &Url| store_scope(url.scheme(), url.authority());
        if scope(&url) != scope(table_url) {
            return plan_err!(
                "Cannot add files of {source}: they must be in {}, the store of the table",
                scope(table_url)
            );
        }
        return crate::utils::url_to_object_path(&url);
    }
    match source.strip_prefix('/') {
        Some(path) if table_url.scheme() == "file" => {
            ObjectPath::parse(path).map_err(external_error)
        }
        _ => plan_err!("Cannot add files of {source}: give the URL of their directory"),
    }
}

/// The files below `prefix`, without those that Spark takes for hidden or that are in
/// directories other than of partitions, as Spark does not look there.
async fn find(
    store: &Arc<dyn ObjectStore>,
    prefix: &ObjectPath,
    source: &str,
) -> Result<Vec<Found>> {
    let objects = store
        .list(Some(prefix))
        .try_collect::<Vec<_>>()
        .await
        .map_err(external_error)?;
    if objects.is_empty() {
        return plan_err!("Path does not exist or is empty: {source}");
    }
    let hidden = |name: &str, file: bool| {
        name.starts_with('.') || (name.starts_with('_') && (file || !name.contains('=')))
    };
    let mut found = objects
        .into_iter()
        .filter_map(|object| {
            let partition = hive_partition_values(prefix, &object.location)?;
            let shown = !(object.location.prefix_match(prefix)?.enumerate())
                .any(|(depth, name)| hidden(name.as_ref(), depth == partition.len()));
            shown.then_some(Found { object, partition })
        })
        .collect::<Vec<_>>();
    found.sort_by(|a, b| a.object.location.cmp(&b.object.location));
    Ok(found)
}

/// A spec whose partitions the directories of `names` are: of those columns as they are.
fn matching_spec<'a>(
    metadata: &'a TableMetadata,
    names: &[String],
    table: &str,
) -> Result<&'a PartitionSpec> {
    let matches = |spec: &&PartitionSpec| {
        spec.fields().len() == names.len()
            && spec.fields().iter().all(|field| {
                field.transform == Transform::Identity
                    && names
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(&field.name))
            })
    };
    (metadata.default_partition_spec().into_iter())
        .chain(&metadata.partition_specs)
        .find(matches)
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "Cannot find a partition spec in Iceberg table {table} that matches the partition \
                 columns ([{}]) in input table",
                names.join(", ")
            ))
        })
}

/// The name mapping by which the table reads files without field IDs, and whether the table has
/// none yet.
fn name_mapping(metadata: &TableMetadata, schema: &Schema) -> Result<(NameMapping, bool)> {
    match metadata.properties.get(DEFAULT_SCHEMA_NAME_MAPPING) {
        None => Ok((default_name_mapping(schema), true)),
        Some(mapping) => serde_json::from_str(mapping)
            .map(|mapping| (mapping, false))
            .map_err(|error| {
                DataFusionError::Plan(format!("Invalid Iceberg name mapping: {error}"))
            }),
    }
}

fn current_schema(metadata: &TableMetadata) -> Result<&Schema> {
    metadata.current_schema().ok_or_else(|| {
        DataFusionError::Plan("Iceberg table metadata has no current schema".to_string())
    })
}

impl AddFiles<'_> {
    async fn prepare(
        &self,
        metadata: &TableMetadata,
        schema: SchemaRef,
    ) -> Result<PreparedSnapshotOperation> {
        let files = self.files(metadata).await?;
        if files.is_empty() {
            return Ok(PreparedSnapshotOperation {
                requirements: vec![],
                updates: vec![],
                staged: Default::default(),
                manifests: vec![],
                output: output(schema, 0, 0)?,
                changed: false,
            });
        }
        if self.check_duplicates {
            self.check_not_in_table(metadata, &files).await?;
        }
        let partitions = (files.iter())
            .map(|file| format!("{:?}", file.partition))
            .collect::<HashSet<_>>()
            .len();
        let added = files.len();
        let (mapping, missing) = name_mapping(metadata, current_schema(metadata)?)?;
        let next = NextSnapshot::new(
            self.store,
            self.table_url,
            metadata,
            CommitBranch::default(),
        )?;
        let mut prepared = prepare_snapshot(
            next.producer(files)?,
            SnapshotUpdateKind::FastAppend,
            |_, _| output(schema, added, partitions),
        )
        .await?;
        if missing {
            let mapping = serde_json::to_string(&mapping).map_err(external_error)?;
            prepared.updates.push(TableUpdate::SetProperties {
                updates: HashMap::from([(DEFAULT_SCHEMA_NAME_MAPPING.to_string(), mapping)]),
            });
        }
        Ok(prepared)
    }

    /// The files to add as data files of the table. Another attempt to commit reads their
    /// footers again only if the table changed what it says of them.
    async fn files(&self, metadata: &TableMetadata) -> Result<Vec<DataFile>> {
        let basis = Basis::of(metadata);
        let mut described = self.described.lock().await;
        if let Some(described) = &*described
            && described.basis == basis
        {
            return Ok(described.files.clone());
        }
        let files = self.describe(metadata).await?;
        *described = Some(Described {
            basis,
            files: files.clone(),
        });
        Ok(files)
    }

    async fn describe(&self, metadata: &TableMetadata) -> Result<Vec<DataFile>> {
        let schema = current_schema(metadata)?;
        let names = self.partition_names()?;
        self.check_filter(metadata, &names)?;
        let spec = matching_spec(metadata, &names, &self.table)?;
        let fields = (spec.fields().iter())
            .map(|field| {
                let column = schema.field_by_id(field.source_id).ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "The partition column {} is no longer in {}",
                        field.name, self.table
                    ))
                })?;
                Ok((field.name.as_str(), column.field_type.as_ref()))
            })
            .collect::<Result<Vec<_>>>()?;
        let wanted = (fields.iter())
            .map(|(name, column)| {
                (self.filter.iter())
                    .find(|(key, _)| key.eq_ignore_ascii_case(name))
                    .map(|(_, value)| self.partition_value(name, value, column))
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;

        let mut selected = Vec::with_capacity(self.found.len());
        for found in &self.found {
            let partition = (fields.iter())
                .map(|(name, column)| {
                    (found.partition.iter())
                        .find(|(directory, _)| directory.eq_ignore_ascii_case(name))
                        .and_then(|(_, value)| value.as_ref())
                        .map(|value| self.partition_value(name, value, column))
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            let matches = (wanted.iter().zip(&partition))
                .all(|(wanted, value)| wanted.is_none() || wanted == value);
            if matches {
                selected.push((found, partition));
            }
        }
        if selected.is_empty() && !self.filter.is_empty() {
            return plan_err!(
                "Cannot find any matching partitions in table {}",
                self.table
            );
        }

        let (mapping, _) = name_mapping(metadata, schema)?;
        let order = (metadata.sort_orders.iter())
            .find(|order| i64::from(metadata.default_sort_order_id.unwrap_or(0)) == order.order_id)
            .cloned()
            .unwrap_or_else(SortOrder::unsorted_order);
        let metrics = MetricsConfig::from_properties(schema, &order, &metadata.properties)
            .map_err(DataFusionError::Plan)?;
        let root = parse_absolute_url(&metadata.location).unwrap_or_else(|| self.table_url.clone());
        let files = selected
            .into_iter()
            .map(|(found, partition)| {
                let (mapping, metrics, root) = (&mapping, &metrics, &root);
                async move {
                    let location = &found.object.location;
                    let path = format!("{}/{location}", &root[..Position::BeforePath]);
                    if self.store.resolve(&path)?.1 != *location {
                        return plan_err!(
                            "Cannot add {path}: an Iceberg table cannot refer to this path"
                        );
                    }
                    let footer = self.footer(&found.object).await.map_err(|error| {
                        error.context(format!("Cannot read the Parquet footer of {path}"))
                    })?;
                    DataFileWriter::new(spec.spec_id(), path, partition)
                        .imported(mapping.clone())
                        .finish_with_schema(footer, schema, metrics)
                        .map(|outcome| outcome.data_file)
                        .map_err(DataFusionError::Execution)
                }
            })
            .collect::<Vec<_>>();
        stream::iter(files)
            .buffered(self.parallelism)
            .try_collect()
            .await
    }

    async fn footer(&self, object: &ObjectMeta) -> Result<ParquetFileMeta> {
        let mut reader = ObjectStoreParquetReader::new(
            Arc::clone(&self.store.base),
            object.location.clone(),
            object.size,
        )
        .for_projection()
        .await?;
        let metadata = reader.get_metadata(None).await?;
        Ok(ParquetFileMeta {
            num_rows: u64::try_from(metadata.file_metadata().num_rows()).map_err(external_error)?,
            file_size: object.size,
            parquet_metadata: Arc::unwrap_or_clone(metadata),
            nan_value_counts: HashMap::new(),
        })
    }

    /// The names of the partition directories, which all files must share.
    fn partition_names(&self) -> Result<Vec<String>> {
        let names = |found: &Found| {
            (found.partition.iter())
                .map(|(name, _)| name.clone())
                .collect::<Vec<_>>()
        };
        let Some(first) = self.found.first() else {
            return Ok(vec![]);
        };
        let shared = names(first);
        match self.found.iter().find(|found| names(found) != shared) {
            None => Ok(shared),
            Some(other) => plan_err!(
                "Conflicting partition column names detected: {} has [{}] and {} has [{}]",
                first.object.location,
                shared.join(", "),
                other.object.location,
                names(other).join(", ")
            ),
        }
    }

    fn check_filter(&self, metadata: &TableMetadata, names: &[String]) -> Result<()> {
        if self.filter.is_empty() {
            return Ok(());
        }
        let table = &self.table;
        if (metadata.default_partition_spec()).is_none_or(|spec| spec.fields().is_empty()) {
            return plan_err!("Cannot use partition filter with an unpartitioned table {table}");
        }
        let unknown = (self.filter.keys())
            .filter(|key| !names.iter().any(|name| name.eq_ignore_ascii_case(key)))
            .map(String::as_str)
            .collect::<Vec<_>>();
        if unknown.is_empty() {
            return Ok(());
        }
        plan_err!(
            "Cannot add files to target table {table}. {table} is partitioned but the specified \
             partition filter refers to columns that are not partitioned: [{}] . Valid partition \
             columns: [{}]",
            unknown.join(", "),
            names.join(", ")
        )
    }

    /// The partition value that `value`, a part of a path, is of a column of `column`.
    fn partition_value(&self, name: &str, value: &str, column: &Type) -> Result<Literal> {
        let invalid = || {
            DataFusionError::Plan(format!(
                "[INVALID_PARTITION_VALUE] Failed to cast value '{value}' to data type \"{column}\" \
                 for partition column `{name}`. Ensure the value matches the expected data type for \
                 this partition column."
            ))
        };
        let data_type = iceberg_type_to_arrow(column)?;
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        let text = ScalarValue::from(value);
        let scalar = match &data_type {
            // The path has the session's time of an instant.
            DataType::Timestamp(unit, Some(_)) => text
                .cast_to_with_options(
                    &DataType::Timestamp(*unit, Some(self.time_zone.as_str().into())),
                    &strict,
                )
                .and_then(|value| value.cast_to(&data_type)),
            data_type => text.cast_to_with_options(data_type, &strict),
        }
        .map_err(|_| invalid())?;
        scalar_to_primitive_literal(&scalar, column)
            .map(Literal::Primitive)
            .map_err(|_| invalid())
    }

    async fn check_not_in_table(&self, metadata: &TableMetadata, files: &[DataFile]) -> Result<()> {
        // Programs write the same path in several ways, as `file:/a` and `file:///a`.
        let object = |path: &str| self.store.resolve_to_absolute_path(path);
        let added = (files.iter())
            .map(|file| object(&file.file_path))
            .collect::<Result<HashSet<_>>>()?;
        let present = collect_live_files(self.store, metadata, MANIFEST_CONCURRENCY, |file| {
            Ok(added
                .contains(&object(&file.file_path)?)
                .then_some(file.file_path))
        })
        .await?;
        if present.is_empty() {
            return Ok(());
        }
        plan_err!(
            "Cannot complete import because data files to be imported already exist within the \
             target table: {}. This is disabled by default as Iceberg is not designed for multiple \
             references to the same file within the same table. If you are sure, you may set \
             'check_duplicate_files' to false to force the import.",
            present.join(",")
        )
    }
}

fn output(schema: SchemaRef, files: usize, partitions: usize) -> Result<RecordBatch> {
    let columns = [files, partitions]
        .into_iter()
        .map(|count| {
            let count = i64::try_from(count).unwrap_or(i64::MAX);
            Arc::new(Int64Array::from(vec![count])) as _
        })
        .collect();
    Ok(RecordBatch::try_new(schema, columns)?)
}
