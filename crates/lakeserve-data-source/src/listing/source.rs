use std::any::Any;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::physical_plan::FileSinkConfig;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, LogicalPlanBuilder, TableScan, TableSource,
};
use datafusion::physical_expr::{LexRequirement, Partitioning};
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{Result, Statistics, not_impl_err, plan_err};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::{ListingTableUrl, TableSchema};
use futures::TryStreamExt;
use lakeserve_common::error_condition::{condition_message, quoted_name};
use lakeserve_common_datafusion::catalog::CatalogPartitionField;
use lakeserve_common_datafusion::type_name::spark_sql_type;
use lakeserve_common_datafusion::variant::is_variant_storage_field;
use lakeserve_source::datasource::{
    DataSource, FileSample, OptionLayer, SinkInfo, SinkMode, SourceInfo, find_path_in_options,
    get_partition_columns_and_file_schema,
};
use object_store::{ObjectMeta, ObjectStore};
use url::Url;

use crate::listing::partition_types::PartitionTypes;
use crate::listing::partitions::{partitions, with_partition_texts};
use crate::listing::planner::kept_files_for_scan;
use crate::listing::table::{ListingTableSource, ListingTableSourceConfig};
use crate::listing::utils::{
    SAMPLED_FILES, infer_partitions, inferred_partition_fields, list_all_files,
    remove_partition_collisions, rewrite_unsupported_fields, sample_listing_files,
    validate_partitions,
};
use crate::listing::write::{ExistingFiles, FileWriteNode, FileWriteOptions};
use crate::url::{PathGlobFilter, resolve_listing_writer_url};
use crate::{listing_url_exists, resolve_listing_urls};

/// A trait for creating format instances when reading and writing listing files.
pub trait FormatFactory: Debug + Send + Sync + 'static {
    type Read: ReadFormat;
    type Write: WriteFormat;

    /// The name of the format.
    fn name() -> &'static str;

    /// The name of the format in an error message.
    fn title() -> &'static str {
        Self::name()
    }

    /// Whether the files of the format can have a column of the type of `field`.
    fn stores(_field: &Field) -> bool {
        true
    }

    /// Whether the values of type `from` in files of the format can be read as values of type `to`.
    fn can_read_as(_from: &DataType, _to: &DataType) -> bool {
        false
    }

    /// Creates the read format.
    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read>;

    /// Creates the write format.
    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write>;
}

/// Whether `stored` holds for the types in `field` that are not nested. A VARIANT is one of them.
pub(crate) fn each_type(field: &Field, stored: fn(&Field) -> bool) -> bool {
    match field.data_type() {
        _ if is_variant_storage_field(field) => stored(field),
        DataType::List(item) | DataType::LargeList(item) | DataType::Map(item, _) => {
            each_type(item, stored)
        }
        DataType::Struct(fields) => fields.iter().all(|field| each_type(field, stored)),
        _ => stored(field),
    }
}

/// A trait for format-specific logic for reading listing files.
#[async_trait]
pub trait ReadFormat: Any + Debug + Send + Sync + 'static {
    /// Whether `other` is of the same format and reads every file as this one does: with the
    /// same options.
    fn reads_as(&self, other: &dyn ReadFormat) -> bool;

    async fn infer_compression(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
    ) -> Result<CompressionTypeVariant>;

    /// Whether every file tells something of the schema, rather than a few of them.
    fn infers_from_all_files(&self) -> bool {
        false
    }

    /// Infer the file schema from the given files.
    async fn infer_schema(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef>;

    /// The file schema when only the names of its columns matter, whatever types it has.
    async fn infer_names(
        &self,
        ctx: &dyn Session,
        files: &[ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<SchemaRef> {
        self.infer_schema(ctx, files, compression).await
    }

    /// Infer file-level metadata needed for planning.
    /// The metadata includes statistics and ordering. The listing planner
    /// sets `parallel` when a bounded task on this runtime may do the work.
    async fn infer_file_meta(
        &self,
        ctx: &dyn Session,
        url: &ObjectStoreUrl,
        store: &Arc<dyn ObjectStore>,
        object: &ObjectMeta,
        file_schema: SchemaRef,
        parallel: bool,
    ) -> Result<ListingFileMeta> {
        let _ = (ctx, url, store, object, parallel);
        Ok(ListingFileMeta {
            statistics: Statistics::new_unknown(&file_schema),
            ordering: None,
        })
    }

    /// Attaches to the listed files what planning reads of them for any scan, such as their row
    /// groups. It depends on the files and this format alone, not on what a query reads of them,
    /// so the listing planner keeps the result for later scans of the same files.
    async fn plan_files(
        &self,
        ctx: &dyn Session,
        url: &ObjectStoreUrl,
        file_groups: Vec<FileGroup>,
    ) -> Result<Vec<FileGroup>> {
        let _ = (ctx, url);
        Ok(file_groups)
    }

    /// Build a scan configuration for listing reads, of files that [`Self::plan_files`] planned.
    async fn scan(&self, ctx: &dyn Session, input: ListingScanInput) -> Result<FileScanConfig>;

    /// Whether validating an explicit schema requires the physical file schema.
    fn requires_explicit_schema_validation(&self) -> bool {
        false
    }

    /// Validate a user-provided file schema against the physical file schema.
    fn validate_explicit_schema(&self, _schema: &Schema, _physical: &Schema) -> Result<()> {
        Ok(())
    }

    /// File-name glob restricting which listed files compose the dataset.
    fn path_glob_filter(&self) -> Option<&str> {
        None
    }
}

#[derive(Debug)]
pub struct ListingFileSample<'a> {
    pub url: &'a ListingTableUrl,
    pub store: Arc<dyn ObjectStore>,
    pub objects: Vec<ObjectMeta>,
}

#[derive(Debug, Clone)]
pub struct ListingFileMeta {
    pub statistics: Statistics,
    pub ordering: Option<LexOrdering>,
}

#[derive(Debug)]
pub struct ListingScanInput {
    pub object_store_url: ObjectStoreUrl,
    pub file_groups: Vec<FileGroup>,
    pub constraints: datafusion_common::Constraints,
    pub projection: Option<Vec<usize>>,
    pub limit: Option<usize>,
    pub preserve_order: bool,
    pub output_ordering: Vec<LexOrdering>,
    pub statistics: Statistics,
    pub output_partitioning: Option<Partitioning>,
    pub schema: TableSchema,
    pub compression: CompressionTypeVariant,
}

/// Configuration for creating a listing-file sink execution plan.
pub struct ListingSinkInput {
    pub input: Arc<dyn ExecutionPlan>,
    pub sink: FileSinkConfig,
    pub sort_order: Option<LexRequirement>,
}

/// A trait for format-specific logic for writing listing files.
#[async_trait]
pub trait WriteFormat: Debug + Send + Sync + 'static {
    async fn sink(
        &self,
        ctx: &dyn Session,
        input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>>;
}

#[derive(Debug, Default)]
pub struct ListingDataSource<T: FormatFactory> {
    phantom: PhantomData<T>,
}

#[async_trait]
impl<T: FormatFactory> DataSource for ListingDataSource<T> {
    fn name(&self) -> &str {
        T::name()
    }

    fn can_read_as(&self, from: &DataType, to: &DataType) -> bool {
        T::can_read_as(from, to)
    }

    fn title(&self) -> &str {
        T::title()
    }

    fn check_columns(
        &self,
        columns: &[FieldRef],
        partition_by: &[CatalogPartitionField],
    ) -> Result<()> {
        let mut stored = columns.iter().filter(|column| {
            let mut partitions = partition_by.iter();
            !partitions.any(|by| by.column.eq_ignore_ascii_case(column.name()))
        });
        match stored.find(|column| !T::stores(column)) {
            Some(column) => plan_err!(
                "{}",
                condition_message(
                    "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE",
                    &[
                        ("format", T::title()),
                        ("columnName", &quoted_name(&[column.name()])),
                        ("columnType", &format!("\"{}\"", spark_sql_type(column))),
                    ],
                )
            ),
            None => Ok(()),
        }
    }

    fn sample_files(
        &self,
        source: &Arc<dyn TableSource>,
        sample: FileSample,
    ) -> Option<Arc<dyn TableSource>> {
        let source = source.downcast_ref::<ListingTableSource>()?;
        Some(Arc::new(source.clone().with_file_sample(sample)))
    }

    fn plans_alike(&self, a: &Arc<dyn TableSource>, b: &Arc<dyn TableSource>) -> bool {
        match (
            a.downcast_ref::<ListingTableSource>(),
            b.downcast_ref::<ListingTableSource>(),
        ) {
            (Some(a), Some(b)) => a.plans_as(b),
            _ => false,
        }
    }

    async fn partitions(
        &self,
        source: &Arc<dyn TableSource>,
        ctx: &dyn Session,
    ) -> Result<Option<RecordBatch>> {
        match source.downcast_ref::<ListingTableSource>() {
            Some(source) => partitions(source, ctx).await.map(Some),
            None => Ok(None),
        }
    }

    async fn planned_files(
        &self,
        scan: &TableScan,
        ctx: &dyn Session,
    ) -> Result<Option<Arc<dyn Any + Send + Sync>>> {
        let Some(source) = scan.source.downcast_ref::<ListingTableSource>() else {
            return Ok(None);
        };
        let kept = kept_files_for_scan(source, scan, ctx).await?;
        Ok(kept.map(|kept| kept as Arc<dyn Any + Send + Sync>))
    }

    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            constraints,
            partition_by,
            bucket_by: _,
            sort_order,
            options,
            settings,
        } = info;

        let read_format = T::read(ctx, options)?;
        let path_glob_filter = read_format
            .path_glob_filter()
            .map(PathGlobFilter::parse)
            .transpose()?;
        let mut urls = vec![];
        let mut named = vec![];
        for path in paths {
            let resolved = resolve_listing_urls(ctx, &path).await?;
            named.push((path, urls.len()..urls.len() + resolved.len()));
            urls.extend(resolved);
        }
        let has_schema = (schema.as_ref()).is_some_and(|schema| !schema.fields().is_empty());
        let limit = match !has_schema && read_format.infers_from_all_files() {
            true => None,
            false => Some(SAMPLED_FILES),
        };
        let sampled_files =
            sample_listing_files(ctx, &urls, path_glob_filter.as_ref(), limit).await?;
        // A table can be without files, but a path that a read names is there.
        let is_table = lakehouse_table.is_some();
        if !is_table {
            for (path, range) in named {
                check_path_exists(ctx, &path, &sampled_files[range]).await?;
            }
        }
        let compression = read_format.infer_compression(ctx, &sampled_files).await?;

        let (schema, partition_fields) = match schema {
            Some(schema) if !schema.fields().is_empty() => {
                let physical = if read_format.requires_explicit_schema_validation() {
                    Some(
                        read_format
                            .infer_schema(ctx, &sampled_files, compression)
                            .await?,
                    )
                } else if settings.case_sensitive {
                    None
                } else {
                    read_format
                        .infer_names(ctx, &sampled_files, compression)
                        .await
                        .ok()
                };
                // Spark matches a user-specified schema against the physical file
                // columns case-insensitively by default (`spark.sql.caseSensitive=false`).
                // Reconcile the user column names to the physical names up front so that both
                // the file stats and reader (which resolve columns by exact name) find the data.
                let schema = if settings.case_sensitive {
                    schema
                } else if let Some(physical) = &physical {
                    reconcile_schema_names_case_insensitive(schema, physical)?
                } else {
                    // Keeps the user schema if physical schema inference is unavailable.
                    schema
                };
                // When the partition columns are not specified, auto-discover
                // them from `key=value` segments in the listing paths.
                // Without this, columns that exist only in the directory tree
                // are treated as file columns, and the file reader fails
                // because the file itself does not contain them.
                let partition_by = if partition_by.is_empty() {
                    infer_partitions(&sampled_files)?
                        .into_iter()
                        .filter(|name| {
                            schema
                                .fields()
                                .iter()
                                .any(|f| f.name().eq_ignore_ascii_case(name))
                        })
                        .collect::<Vec<_>>()
                } else {
                    partition_by
                };
                let (partition_fields, schema) =
                    get_partition_columns_and_file_schema(&schema, partition_by)?;
                if let Some(physical) = physical {
                    read_format.validate_explicit_schema(&schema, &physical)?;
                }
                (Arc::new(schema), partition_fields)
            }
            _ => {
                let schema = read_format
                    .infer_schema(ctx, &sampled_files, compression)
                    .await?;
                if !is_table && schema.fields().is_empty() {
                    check_has_files::<T>(ctx, &sampled_files, path_glob_filter.as_ref()).await?;
                }
                let schema = rewrite_unsupported_fields(schema);

                let partition_by = if partition_by.is_empty() {
                    infer_partitions(&sampled_files)?
                } else {
                    partition_by
                };

                // A column stored in the files and named by a directory is exposed once, with
                // the directory value, as Spark does. Otherwise the table has a duplicate field.
                let width = schema.fields().len();
                let schema =
                    remove_partition_collisions(schema, &partition_by, settings.case_sensitive);
                // A positional decoder would silently shift every later column.
                if schema.fields().len() != width
                    && !matches!(T::name(), "parquet" | "json" | "xml")
                {
                    return plan_err!(
                        "{} cannot read a physical column that is also a directory partition",
                        T::name()
                    );
                }

                let types = match settings.infer_partition_types {
                    true => {
                        let found = PartitionTypes::new(ctx, &partition_by, settings);
                        found
                            .infer(ctx, &sampled_files, path_glob_filter.as_ref())
                            .await?
                    }
                    false => vec![DataType::Utf8; partition_by.len()],
                };
                let partition_fields =
                    inferred_partition_fields(partition_by.into_iter().zip(types));
                (schema, partition_fields)
            }
        };

        validate_partitions(&sampled_files, &partition_fields)?;

        let source = ListingTableSource::try_new(ListingTableSourceConfig {
            table_paths: urls,
            schema: TableSchema::builder(schema)
                .with_table_partition_cols(partition_fields)
                .build(),
            constraints,
            // No declared order is no ordering, not an ordering of no keys: the scan's planner
            // and its optimizer rules then go by the files' own.
            file_sort_order: if sort_order.is_empty() {
                vec![]
            } else {
                vec![sort_order]
            },
            collect_stat: ctx.config().collect_statistics(),
            target_partitions: ctx.config().target_partitions(),
            read_format: Arc::new(read_format),
            path_glob_filter,
            compression,
        })?;
        Ok(Arc::new(source))
    }

    async fn create_writer(&self, ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        let Some(path) = find_path_in_options(&info.options) else {
            return plan_err!("'path' is not specified.");
        };
        let SinkInfo {
            input,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            options,
            lakehouse_table,
            sql_insert: _,
        } = info;
        let catalog_managed = lakehouse_table.is_some();
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for writing listing data source");
        }
        if partition_by.iter().any(|field| field.transform.is_some()) {
            return not_impl_err!("partition transforms for writing listing data source");
        }
        let url = resolve_listing_writer_url(path.clone())?;
        let existing = match mode {
            SinkMode::ErrorIfExists => {
                if (!catalog_managed && listing_target_exists(ctx, &url).await?)
                    || (catalog_managed && listing_target_nonempty(ctx, &url).await?)
                {
                    return plan_err!(
                        "{}",
                        condition_message("PATH_ALREADY_EXISTS", &[("outputPath", &path)])
                    );
                }
                ExistingFiles::Keep
            }
            SinkMode::IgnoreIfExists => {
                if listing_target_exists(ctx, &url).await? {
                    return LogicalPlanBuilder::empty(false).build();
                }
                ExistingFiles::Keep
            }
            SinkMode::Append => ExistingFiles::Keep,
            SinkMode::Overwrite | SinkMode::Replace => ExistingFiles::Replace,
            // All of a table without partitions is the one partition that every write has rows for.
            SinkMode::OverwritePartitions if partition_by.is_empty() => ExistingFiles::Replace,
            SinkMode::OverwritePartitions => ExistingFiles::ReplaceWritten,
            SinkMode::OverwriteIf { condition } => {
                ExistingFiles::ReplaceIf(partition_condition(condition.expr, &partition_by)?)
            }
            SinkMode::AppendUnless { condition } => {
                ExistingFiles::KeepUnless(partition_condition(condition.expr, &partition_by)?)
            }
        };
        self.check_columns(input.schema().fields(), &partition_by)?;
        let input = with_partition_texts(ctx, input, &partition_by)?;
        let write_format = T::write(ctx, options)?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(FileWriteNode::new(
                Arc::new(input),
                FileWriteOptions {
                    format: Arc::new(write_format),
                    url,
                    existing,
                    partition_by,
                    sort_by: sort_order,
                },
            )),
        }))
    }
}

/// `condition`, which must be over the partition columns alone: it chooses among the files without
/// reading them.
fn partition_condition(condition: Expr, partition_by: &[CatalogPartitionField]) -> Result<Expr> {
    for column in condition.column_refs() {
        if !partition_by.iter().any(|by| by.column == column.name) {
            return not_impl_err!(
                "overwriting a table of files by a condition on `{}`, which is not one of its \
                 partition columns",
                column.name
            );
        }
    }
    Ok(condition)
}

/// Fails if there is nothing at a `path` that a read names, whose files are `samples`.
async fn check_path_exists(
    ctx: &dyn Session,
    path: &str,
    samples: &[ListingFileSample<'_>],
) -> Result<()> {
    if samples.iter().any(|sample| !sample.objects.is_empty()) {
        return Ok(());
    }
    for sample in samples {
        if listing_url_exists(ctx, sample.url).await? {
            return Ok(());
        }
    }
    plan_err!("{}", condition_message("PATH_NOT_FOUND", &[("path", path)]))
}

/// Fails if there are no files, not even empty ones, that say which columns a read has.
async fn check_has_files<T: FormatFactory>(
    ctx: &dyn Session,
    samples: &[ListingFileSample<'_>],
    path_glob_filter: Option<&PathGlobFilter>,
) -> Result<()> {
    for ListingFileSample { url, store, .. } in samples {
        let mut files = list_all_files(url, ctx, store.as_ref(), path_glob_filter).await?;
        if files.try_next().await?.is_some() {
            return Ok(());
        }
    }
    let format = match T::name() {
        "parquet" => "Parquet",
        "csv" => "CSV",
        "json" => "JSON",
        "avro" => "Avro",
        "xml" => "XML",
        name => name,
    };
    plan_err!(
        "[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for {format}. It must be specified manually."
    )
}

async fn listing_target_exists(ctx: &dyn Session, url: &Url) -> Result<bool> {
    // For file systems, treat the target as existing even if it is an empty directory.
    if url.scheme() == "file"
        && let Ok(path) = url.to_file_path()
        && path.exists()
    {
        return Ok(true);
    }
    listing_target_nonempty(ctx, url).await
}
async fn listing_target_nonempty(ctx: &dyn Session, url: &Url) -> Result<bool> {
    let path = ListingTableUrl::try_new(url.clone(), None)?;
    let store = ctx.runtime_env().object_store(&path)?;
    Ok(store.list(Some(path.prefix())).try_next().await?.is_some())
}

// Reconciles a user-specified schema's field names with the physical file schema
// case-insensitively, matching Spark's default `spark.sql.caseSensitive=false`.
fn reconcile_schema_names_case_insensitive(schema: Schema, physical: &Schema) -> Result<Schema> {
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        let mut matches = physical
            .fields()
            .iter()
            .filter(|f| f.name().eq_ignore_ascii_case(name));
        let reconciled = match matches.next() {
            None => Arc::clone(field),
            Some(first) => {
                if let Some(second) = matches.next() {
                    let mut names = vec![first.name().as_str(), second.name().as_str()];
                    names.extend(matches.map(|f| f.name().as_str()));
                    return plan_err!(
                        "Ambiguous case-insensitive column match for `{name}`: [{}]",
                        names.join(", ")
                    );
                }
                if first.name() == name {
                    Arc::clone(field)
                } else {
                    Arc::new(field.as_ref().clone().with_name(first.name().as_str()))
                }
            }
        };
        fields.push(reconciled);
    }
    Ok(Schema::new_with_metadata(fields, schema.metadata().clone()))
}
