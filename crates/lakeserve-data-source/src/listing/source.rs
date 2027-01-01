use std::any::Any;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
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
use lakeserve_common_datafusion::catalog::CatalogPartitionField;
use lakeserve_source::datasource::{
    DataSource, FileSample, OptionLayer, SinkInfo, SinkMode, SourceInfo, find_path_in_options,
    get_partition_columns_and_file_schema,
};
use object_store::{ObjectMeta, ObjectStore};
use url::Url;

use crate::listing::planner::kept_files_for_scan;
use crate::listing::table::{ListingTableSource, ListingTableSourceConfig};
use crate::listing::utils::{
    infer_partitions, inferred_partition_fields, remove_partition_collisions,
    rewrite_unsupported_fields, sample_listing_files, validate_partitions,
};
use crate::listing::write::{ExistingFiles, FileWriteNode, FileWriteOptions};
use crate::resolve_listing_urls;
use crate::url::{PathGlobFilter, resolve_listing_writer_url};

/// A trait for creating format instances when reading and writing listing files.
pub trait FormatFactory: Debug + Send + Sync + 'static {
    type Read: ReadFormat;
    type Write: WriteFormat;

    /// The name of the format.
    fn name() -> &'static str;

    /// Creates the read format.
    fn read(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Read>;

    /// Creates the write format.
    fn write(ctx: &dyn Session, options: Vec<OptionLayer>) -> Result<Self::Write>;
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
            lakehouse_table: _,
            schema,
            constraints,
            partition_by,
            bucket_by: _,
            sort_order,
            options,
            read_case_sensitive,
        } = info;

        let read_format = T::read(ctx, options)?;
        let path_glob_filter = read_format
            .path_glob_filter()
            .map(PathGlobFilter::parse)
            .transpose()?;
        let urls = resolve_listing_urls(ctx, paths).await?;
        let sampled_files = sample_listing_files(ctx, &urls, path_glob_filter.as_ref()).await?;
        let compression = read_format.infer_compression(ctx, &sampled_files).await?;

        let (schema, partition_fields) = match schema {
            Some(schema) if !schema.fields().is_empty() => {
                let physical = if read_format.requires_explicit_schema_validation() {
                    Some(
                        read_format
                            .infer_schema(ctx, &sampled_files, compression)
                            .await?,
                    )
                } else if read_case_sensitive {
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
                let schema = if read_case_sensitive {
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
                    remove_partition_collisions(schema, &partition_by, read_case_sensitive);
                // A positional decoder would silently shift every later column.
                if schema.fields().len() != width && !matches!(T::name(), "parquet" | "json") {
                    return plan_err!(
                        "{} cannot read a physical column that is also a directory partition",
                        T::name()
                    );
                }

                // TODO: infer concrete partition types from observed values to match
                //   the `spark.sql.sources.partitionColumnTypeInference.enabled` option.
                let partition_fields = inferred_partition_fields(partition_by);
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
            return plan_err!("missing path in listing table options");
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
                    return plan_err!("listing table path already exists: {path}");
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
