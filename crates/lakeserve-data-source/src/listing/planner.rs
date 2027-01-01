// The listing table planner is adapted from the DataFusion `ListingTable` implementation,
// specifically the `TableProvider::scan_with_args` trait method.
// [CREDIT]: https://github.com/apache/datafusion/blob/53.1.0/datafusion/catalog-listing/src/table.rs

use std::collections::VecDeque;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::listing::helpers::pruned_partition_list;
use datafusion::datasource::physical_plan::{FileOutputMode, FileSinkConfig};
use datafusion::execution::cache::cache_manager::{CachedFileMetadata, FileStatisticsCache};
use datafusion::execution::cache::{SchemaFingerprint, TableScopedPath};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::expr_rewriter::unnormalize_cols;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, LogicalPlan, TableScan, UserDefinedLogicalNode};
use datafusion::physical_expr::create_lex_ordering;
use datafusion::physical_expr_common::sort_expr::LexOrdering;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion_common::stats::Precision;
use datafusion_common::{
    DFSchema, SplitPoint, Statistics, TableReference, internal_err, project_schema,
};
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::{
    FileScanConfig, output_range_partitioning_from_split_points,
};
use datafusion_datasource::source::DataSourceExec;
use datafusion_datasource::{ListingTableUrl, PartitionedFile};
use futures::{Stream, StreamExt, TryStreamExt, future, stream};
use lakeserve_common_datafusion::catalog::CatalogPartitionField;
use lakeserve_source::datasource::create_sort_order;
use object_store::ObjectStore;

use crate::listing::kept::{self, FilesKey, KeptFiles};
use crate::listing::replace::{FileReplaceExec, MatchingPartitions, Replaced, Replacement};
use crate::listing::source::{ListingScanInput, ListingSinkInput};
use crate::listing::table::ListingTableSource;
use crate::listing::utils::{
    can_be_evaluated_for_partition_pruning, has_hidden_path_component, matches_path_glob_filter,
    partition_filters,
};
use crate::listing::write::{ExistingFiles, FileWriteNode, FileWriteOptions};

/// Result of a file listing operation for listing table scans.
#[derive(Debug, Clone)]
pub(super) struct ListFilesResult {
    /// The files with their statistics, as [`ReadFormat::plan_files`] planned them.
    pub(super) file_groups: Vec<FileGroup>,
    statistics: Statistics,
    grouped_by_partition: bool,
    /// The boundaries between the file groups, empty unless `grouped_by_partition` is true.
    partition_split_points: Vec<SplitPoint>,
}

/// Physical planner for logical listing table scans.
///
/// Plans `ListingTableSource` table scans directly without an intermediate `TableProvider`.
#[derive(Debug, Default)]
pub struct ListingPhysicalPlanner;

#[async_trait]
impl ExtensionPlanner for ListingPhysicalPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(node) = node.as_any().downcast_ref::<FileWriteNode>() {
            let [logical_input] = logical_inputs else {
                return internal_err!("FileWriteNode requires exactly one logical input");
            };
            let [physical_input] = physical_inputs else {
                return internal_err!("FileWriteNode requires exactly one physical input");
            };
            return plan_file_write(session, logical_input, physical_input.clone(), node)
                .await
                .map(Some);
        }
        Ok(None)
    }

    async fn plan_table_scan(
        &self,
        _planner: &dyn PhysicalPlanner,
        scan: &TableScan,
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> datafusion_common::Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(source) = scan.source.downcast_ref::<ListingTableSource>() else {
            return Ok(None);
        };

        let projection = scan.projection.clone();
        let limit = scan.fetch;

        let ScanFilters {
            partition_filters,
            file_limit,
        } = ScanFilters::of(source, scan);

        let ListFilesResult {
            mut file_groups,
            statistics,
            grouped_by_partition: partitioned_by_file_group,
            partition_split_points,
        } = list_files_for_scan(source, session, &partition_filters, file_limit).await?;

        let table_schema = source.config().schema.table_schema();
        if file_groups.is_empty() {
            let projected_schema = project_schema(table_schema, projection.as_ref())?;
            return Ok(Some(Arc::new(EmptyExec::new(projected_schema))));
        }

        let output_ordering = try_create_output_ordering(source, session.execution_props())?;

        // Groups re-cut by statistics no longer follow the partition values.
        let mut regrouped_by_statistics = false;
        match session
            .config_options()
            .execution
            .split_file_groups_by_statistics
            .then(|| {
                output_ordering.first().map(|output_ordering| {
                    FileScanConfig::split_groups_by_statistics_with_target_partitions(
                        table_schema,
                        &file_groups,
                        output_ordering,
                        source.config().target_partitions,
                    )
                })
            })
            .flatten()
        {
            Some(Err(e)) => log::debug!("failed to split file groups by statistics: {e}"),
            Some(Ok(new_groups)) => {
                if new_groups.len() <= source.config().target_partitions {
                    file_groups = new_groups;
                    regrouped_by_statistics = true;
                } else {
                    log::debug!(
                        "attempted to split file groups by statistics, but there were more file groups than target_partitions; falling back to unordered"
                    )
                }
            }
            None => {} // no ordering required
        };

        let Some(object_store_url) = source
            .config()
            .table_paths
            .first()
            .map(datafusion_datasource::ListingTableUrl::object_store)
        else {
            return Ok(Some(Arc::new(EmptyExec::new(Arc::new(
                datafusion::arrow::datatypes::Schema::empty(),
            )))));
        };

        // The groups hold contiguous runs of the partition values, as a range partitioning by the
        // partition columns: no hash routes them.
        let output_partitioning = if partitioned_by_file_group && !regrouped_by_statistics {
            output_range_partitioning_from_split_points(
                table_schema,
                source.config().schema.table_partition_cols(),
                partition_split_points,
            )?
        } else {
            None
        };

        let config = source
            .config()
            .read_format
            .scan(
                session,
                ListingScanInput {
                    object_store_url,
                    file_groups,
                    constraints: source.config().constraints.clone(),
                    projection,
                    limit,
                    preserve_order: false,
                    output_ordering,
                    statistics,
                    output_partitioning,
                    schema: source.config().schema.clone(),
                    compression: source.config().compression,
                },
            )
            .await?;

        Ok(Some(DataSourceExec::from_data_source(config)))
    }
}

async fn plan_file_write(
    session: &dyn Session,
    logical_input: &LogicalPlan,
    physical_input: Arc<dyn ExecutionPlan>,
    node: &FileWriteNode,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let FileWriteOptions {
        format,
        url,
        existing,
        partition_by,
        sort_by,
    } = node.options();
    let table_path = ListingTableUrl::try_new(url.clone(), None)?;
    let object_store_url = table_path.object_store();
    // We do not need to specify the exact data type for partition columns,
    // since the type is inferred from the record batch during writing.
    let table_partition_cols = partition_by
        .iter()
        .map(|field| (field.column.clone(), DataType::Null))
        .collect::<Vec<_>>();
    let conf = FileSinkConfig {
        original_url: url.to_string(),
        object_store_url: object_store_url.clone(),
        file_group: Default::default(),
        table_paths: vec![table_path.clone()],
        output_schema: physical_input.schema(),
        table_partition_cols,
        insert_op: InsertOp::Append,
        keep_partition_by_columns: false,
        file_extension: String::new(),
        file_output_mode: FileOutputMode::Automatic,
    };
    let sort_order = create_sort_order(session, sort_by.clone(), logical_input.schema())?;
    let plan = format
        .sink(
            session,
            ListingSinkInput {
                input: physical_input,
                sink: conf,
                sort_order,
            },
        )
        .await?;
    let matching = |condition: &Expr| {
        matching_partitions(session, logical_input.schema(), partition_by, condition)
    };
    let replacement = match existing {
        ExistingFiles::Keep => return Ok(plan),
        ExistingFiles::Replace => Replacement::Replace(Replaced::All),
        ExistingFiles::ReplaceWritten => Replacement::Replace(Replaced::Written),
        ExistingFiles::ReplaceIf(condition) => {
            Replacement::Replace(Replaced::Matching(matching(condition)?))
        }
        ExistingFiles::KeepUnless(condition) => Replacement::Unless(matching(condition)?),
    };
    Ok(Arc::new(FileReplaceExec::new(
        plan,
        table_path,
        replacement,
    )))
}

/// The partitions of a write's path for which `condition` holds, with the types that the write's
/// `input` has for them.
fn matching_partitions(
    session: &dyn Session,
    input: &DFSchema,
    partition_by: &[CatalogPartitionField],
    condition: &Expr,
) -> datafusion_common::Result<MatchingPartitions> {
    let fields = partition_by.iter().map(|by| {
        let field = input.field_with_unqualified_name(&by.column)?;
        Ok(Field::new(field.name(), field.data_type().clone(), true))
    });
    let fields = fields.collect::<datafusion_common::Result<Vec<_>>>()?;
    let columns = Arc::new(Schema::new(fields));
    let schema = DFSchema::try_from(Arc::clone(&columns))?;
    let condition = session.create_physical_expr(condition.clone(), &schema)?;
    Ok(MatchingPartitions { condition, columns })
}

/// The ordering the table declares for its files, if it declares one. An ordering the files'
/// metadata proves is not declared here: it would cost every scan of the files the parallelism
/// that an ordered scan gives up, sorted or not. `lakeserve_physical_optimizer`'s
/// `DeclareFileOrdering` declares it for scans whose order a sort above them can use, from the
/// ordering of each file (see `PartitionedFile::ordering`).
fn try_create_output_ordering(
    source: &ListingTableSource,
    execution_props: &datafusion::logical_expr::execution_props::ExecutionProps,
) -> datafusion_common::Result<Vec<LexOrdering>> {
    if source.config().file_sort_order.is_empty() {
        return Ok(vec![]);
    }
    create_lex_ordering(
        source.config().schema.table_schema(),
        &source.config().file_sort_order,
        execution_props,
    )
}

pub(super) async fn list_files_for_scan(
    source: &ListingTableSource,
    ctx: &dyn Session,
    filters: &[Expr],
    limit: Option<usize>,
) -> datafusion_common::Result<ListFilesResult> {
    Ok(match plan_files(source, ctx, filters, limit).await? {
        PlannedFiles::Kept(kept) => kept.planned().clone(),
        PlannedFiles::Once(planned) => planned,
    })
}

/// The planned files that `scan` of `source` would read now, if they are kept for later scans:
/// the same `Arc` for as long as the listing finds the same files, and nothing else that
/// [`ListingPhysicalPlanner`] plans the scan from has changed.
pub(super) async fn kept_files_for_scan(
    source: &ListingTableSource,
    scan: &TableScan,
    ctx: &dyn Session,
) -> datafusion_common::Result<Option<Arc<KeptFiles>>> {
    let ScanFilters {
        partition_filters,
        file_limit,
    } = ScanFilters::of(source, scan);
    Ok(
        match plan_files(source, ctx, &partition_filters, file_limit).await? {
            PlannedFiles::Kept(kept) => Some(kept),
            PlannedFiles::Once(_) => None,
        },
    )
}

/// The filters of a scan, as its planning takes them.
struct ScanFilters {
    /// Those that the partition values of the files decide.
    partition_filters: Vec<Expr>,
    /// How many rows the scan needs of the files at most, whichever they are.
    file_limit: Option<usize>,
}

impl ScanFilters {
    fn of(source: &ListingTableSource, scan: &TableScan) -> Self {
        let partition_column_names = source
            .config()
            .schema
            .table_partition_cols()
            .iter()
            .map(|col| col.name().as_str())
            .collect::<Vec<_>>();
        let (partition_filters, filters): (Vec<_>, Vec<_>) = unnormalize_cols(scan.filters.clone())
            .into_iter()
            .partition(|filter| {
                can_be_evaluated_for_partition_pruning(&partition_column_names, filter)
            });
        Self {
            partition_filters,
            file_limit: scan.fetch.filter(|_| filters.is_empty()),
        }
    }
}

/// The planned files of a scan.
enum PlannedFiles {
    /// Kept for later scans.
    Kept(Arc<KeptFiles>),
    /// Of this scan alone.
    Once(ListFilesResult),
}

async fn plan_files<'a>(
    source: &'a ListingTableSource,
    ctx: &'a dyn Session,
    filters: &'a [Expr],
    limit: Option<usize>,
) -> datafusion_common::Result<PlannedFiles> {
    let (store, object_store_url) = if let Some(url) = source.config().table_paths.first() {
        (ctx.runtime_env().object_store(url)?, url.object_store())
    } else {
        return Ok(PlannedFiles::Once(ListFilesResult {
            file_groups: vec![],
            statistics: Statistics::new_unknown(source.config().schema.file_schema()),
            grouped_by_partition: false,
            partition_split_points: vec![],
        }));
    };

    let partition_cols: Vec<(String, DataType)> = source
        .config()
        .schema
        .table_partition_cols()
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .collect();

    let store_ref = store.as_ref();
    let partition_cols_ref = partition_cols.as_slice();
    let filters = partition_filters(partition_cols_ref, filters);
    let filters = filters.as_slice();
    let path_glob_filter = source.config().path_glob_filter.as_ref();
    let file_sample = source.file_sample();
    let file_list = future::try_join_all(source.config().table_paths.iter().map(
        |table_path| async move {
            let files =
                pruned_partition_list(ctx, store_ref, table_path, filters, "", partition_cols_ref)
                    .await?;
            // Apply listing-level file-name filters so scans agree with `inputFiles` and sampling.
            // `TABLESAMPLE SYSTEM` drops files here, before their statistics are read.
            let files = files.try_filter(move |file| {
                let location = &file.object_meta.location;
                futures::future::ready(
                    !has_hidden_path_component(table_path, location)
                        && matches_path_glob_filter(path_glob_filter, location)
                        && file_sample.is_none_or(|sample| sample.keeps(location.as_ref())),
                )
            });
            Ok::<_, datafusion_common::DataFusionError>(files.boxed())
        },
    ))
    .await?;

    let meta_fetch_concurrency: usize =
        ctx.config_options().execution.meta_fetch_concurrency.into();
    let threshold = ctx.config_options().optimizer.preserve_file_partitions;
    let mut file_list = stream::iter(file_list)
        .flatten_unordered(meta_fetch_concurrency)
        .boxed();

    let statistics_cache = if source.config().collect_stat {
        ctx.runtime_env()
            .cache_manager
            .get_file_statistic_cache()
            .map(|cache| ScanStatisticsCache::new(cache, source.config().schema.file_schema()))
    } else {
        None
    };
    // A scan that may stop at its limit does not list all files, and one without the cache of
    // statistics is to read them anew.
    let key = statistics_cache
        .as_ref()
        .filter(|_| limit.is_none())
        .map(|cache| FilesKey {
            source,
            store: &store,
            statistics: &cache.files,
            preserve_file_partitions: threshold,
        });
    if let Some(key) = &key {
        // Without an earlier scan of the table, its files are planned as the listing finds them.
        let candidates = kept::candidates(key);
        if !candidates.is_empty() {
            let mut listed: Vec<_> = file_list.try_collect().await?;
            sort_by_path(&mut listed);
            if let Some(kept) = kept::find(&candidates, &listed) {
                return Ok(PlannedFiles::Kept(kept));
            }
            file_list = stream::iter(listed.into_iter().map(Ok)).boxed();
        }
    }
    // Local footer decoding is CPU-bound. The hundreds of concurrent requests
    // useful for a remote store just contend for the cache and runtime here.
    // Bound speculative work too, since a LIMIT may only need the first files.
    let parallel = source.config().collect_stat
        && object_store_url == ObjectStoreUrl::local_filesystem()
        && meta_fetch_concurrency > 1
        && tokio::runtime::Handle::try_current().is_ok_and(|runtime| {
            runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
                && runtime.metrics().num_workers() > 1
        });
    let slots = if parallel {
        meta_fetch_concurrency.min(8)
    } else {
        meta_fetch_concurrency
    };
    let (url, store, cache) = (&object_store_url, &store, statistics_cache.as_ref());
    let files = file_list
        .enumerate()
        .map(|(index, part_file)| async move {
            let part_file = part_file?;
            let (statistics, ordering) = if source.config().collect_stat {
                do_collect_statistics_and_ordering(
                    source,
                    ctx,
                    url,
                    store,
                    &part_file,
                    cache,
                    // Keep a singleton inline without waiting for a second file.
                    parallel && index > 0,
                )
                .await?
            } else {
                (
                    Arc::new(Statistics::new_unknown(
                        source.config().schema.file_schema(),
                    )),
                    None,
                )
            };
            Ok(part_file
                .with_statistics(statistics)
                .with_ordering(ordering))
        })
        .boxed()
        .buffer_unordered(slots);

    let (file_group, inexact_stats) =
        get_files_with_limit(files, limit, source.config().collect_stat).await?;

    let listed = key.is_some().then(|| {
        let mut listed: Vec<_> = file_group
            .iter()
            .map(|file| PartitionedFile {
                statistics: None,
                ordering: None,
                ..file.clone()
            })
            .collect();
        sort_by_path(&mut listed);
        listed
    });

    let (file_groups, grouped_by_partition, partition_split_points) =
        if threshold > 0 && !partition_cols.is_empty() {
            let (grouped, split_points) = file_group
                .group_by_partition_values_with_split_points(source.config().target_partitions);
            if grouped.len() >= threshold {
                (grouped, true, split_points)
            } else {
                let all_files: Vec<_> = grouped.into_iter().flat_map(|g| g.into_inner()).collect();
                (
                    FileGroup::new(all_files).split_files(source.config().target_partitions),
                    false,
                    vec![],
                )
            }
        } else {
            (
                file_group.split_files(source.config().target_partitions),
                false,
                vec![],
            )
        };

    let (file_groups, stats) = merged_statistics(
        file_groups,
        source.config().schema.table_schema().clone(),
        source.config().collect_stat,
        inexact_stats,
    )?;
    let file_groups = source
        .config()
        .read_format
        .plan_files(ctx, &object_store_url, file_groups)
        .await?;

    let planned = ListFilesResult {
        file_groups,
        statistics: stats,
        grouped_by_partition,
        partition_split_points,
    };
    Ok(
        match key
            .zip(listed)
            .and_then(|(key, listed)| kept::keep(&key, listed, &planned))
        {
            Some(kept) => PlannedFiles::Kept(kept),
            None => PlannedFiles::Once(planned),
        },
    )
}

/// Sorts listed files by path: stores list them in any order.
fn sort_by_path(files: &mut [PartitionedFile]) {
    files.sort_by(|a, b| a.path().cmp(b.path()));
}

/// What [`datafusion_datasource::compute_all_files_statistics`] made of the statistics of the
/// files of a scan, kept for later scans of the same files in the same groups: the statistics of
/// each file come from the statistics cache, so a scan of a table that has not changed finds the
/// same ones, and merging every column of every file again costs each query's planning.
struct MergedStatistics {
    schema: SchemaRef,
    inexact: bool,
    /// The statistics of each file of each group, held so that their addresses name them.
    files: Vec<Vec<Arc<Statistics>>>,
    groups: Vec<Arc<Statistics>>,
    merged: Statistics,
}

impl MergedStatistics {
    fn matches(&self, schema: &SchemaRef, inexact: bool, files: &[Vec<Arc<Statistics>>]) -> bool {
        self.inexact == inexact
            && self.files.len() == files.len()
            && self.files.iter().zip(files).all(|(kept, given)| {
                kept.len() == given.len() && kept.iter().zip(given).all(|(a, b)| Arc::ptr_eq(a, b))
            })
            && self.schema == *schema
    }
}

/// The merged statistics kept: a few tables' recent scans.
const MERGED_STATISTICS_KEPT: usize = 16;

static MERGED_STATISTICS: LazyLock<Mutex<VecDeque<Arc<MergedStatistics>>>> =
    LazyLock::new(Mutex::default);

/// [`datafusion_datasource::compute_all_files_statistics`] of `file_groups`, from what an earlier
/// scan of the same files' statistics merged if one did.
fn merged_statistics(
    file_groups: Vec<FileGroup>,
    schema: SchemaRef,
    collect: bool,
    inexact: bool,
) -> datafusion_common::Result<(Vec<FileGroup>, Statistics)> {
    let files: Option<Vec<Vec<Arc<Statistics>>>> = file_groups
        .iter()
        .map(|group| group.iter().map(|file| file.statistics.clone()).collect())
        .collect();
    let Some(files) = files.filter(|_| collect) else {
        return datafusion_datasource::compute_all_files_statistics(
            file_groups,
            schema,
            collect,
            inexact,
        );
    };
    let kept = MERGED_STATISTICS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|kept| kept.matches(&schema, inexact, &files))
        .cloned();
    if let Some(kept) = kept {
        let groups = file_groups
            .into_iter()
            .zip(&kept.groups)
            .map(|(group, statistics)| group.with_statistics(Arc::clone(statistics)))
            .collect();
        return Ok((groups, kept.merged.clone()));
    }
    let (groups, merged) = datafusion_datasource::compute_all_files_statistics(
        file_groups,
        Arc::clone(&schema),
        collect,
        inexact,
    )?;
    let group_statistics: Option<Vec<Arc<Statistics>>> = groups
        .iter()
        .map(|group| group.statistics().cloned())
        .collect();
    if let Some(group_statistics) = group_statistics {
        let mut kept = MERGED_STATISTICS
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if kept.len() == MERGED_STATISTICS_KEPT {
            kept.pop_back();
        }
        kept.push_front(Arc::new(MergedStatistics {
            schema,
            inexact,
            files,
            groups: group_statistics,
            merged: merged.clone(),
        }));
    }
    Ok((groups, merged))
}

async fn do_collect_statistics_and_ordering(
    source: &ListingTableSource,
    ctx: &dyn Session,
    url: &ObjectStoreUrl,
    store: &Arc<dyn ObjectStore>,
    part_file: &PartitionedFile,
    cache: Option<&ScanStatisticsCache>,
    parallel: bool,
) -> datafusion_common::Result<(Arc<Statistics>, Option<LexOrdering>)> {
    let meta = &part_file.object_meta;
    let file_schema = source.config().schema.file_schema();
    let entry = cache.map(|cache| (cache, cache.key(part_file)));
    if let Some((cache, key)) = &entry
        && let Some(cached) = cache.files.get(key)
        && cached.is_valid_for(meta, &cache.fingerprint)
        && cached.statistics.column_statistics.len() == file_schema.fields().len()
    {
        return Ok((cached.statistics, cached.ordering));
    }

    let file_meta = source
        .config()
        .read_format
        .infer_file_meta(ctx, url, store, meta, Arc::clone(file_schema), parallel)
        .await?;
    let statistics = Arc::new(file_meta.statistics);

    if let Some((cache, key)) = entry {
        cache.files.put(
            &key,
            CachedFileMetadata::new(
                meta.clone(),
                Arc::clone(&cache.fingerprint),
                Arc::clone(&statistics),
                file_meta.ordering.clone(),
            ),
        );
    }

    Ok((statistics, file_meta.ordering))
}

/// All paths in a listing scan use the same file schema. Derive its cache namespace
/// and exact validation fingerprint once, even when many files are planned concurrently.
struct ScanStatisticsCache {
    files: Arc<FileStatisticsCache>,
    fingerprint: Arc<SchemaFingerprint>,
    schema_hash: u64,
}

impl ScanStatisticsCache {
    fn new(files: Arc<FileStatisticsCache>, schema: &arrow::datatypes::Schema) -> Self {
        let mut hasher = DefaultHasher::new();
        for field in schema.fields() {
            field.name().hash(&mut hasher);
            field.data_type().to_string().hash(&mut hasher);
            field.is_nullable().hash(&mut hasher);
        }
        Self {
            files,
            fingerprint: Arc::new(SchemaFingerprint::from_schema(schema)),
            schema_hash: hasher.finish(),
        }
    }

    fn key(&self, file: &PartitionedFile) -> TableScopedPath {
        let table = file
            .table_reference
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| "listing".to_string());
        TableScopedPath {
            table: Some(TableReference::bare(format!(
                "{table}_{:016x}",
                self.schema_hash
            ))),
            path: file.object_meta.location.clone(),
        }
    }
}

async fn get_files_with_limit(
    files: impl Stream<Item = datafusion_common::Result<PartitionedFile>>,
    limit: Option<usize>,
    collect_stats: bool,
) -> datafusion_common::Result<(FileGroup, bool)> {
    let mut file_group = FileGroup::default();
    let mut all_files = Box::pin(files.fuse());
    enum ProcessingState {
        ReadingFiles,
        ReachedLimit,
    }

    let mut state = ProcessingState::ReadingFiles;
    let mut num_rows = Precision::Absent;

    while let Some(file_result) = all_files.next().await {
        if matches!(state, ProcessingState::ReachedLimit) {
            break;
        }

        let file = file_result?;

        if collect_stats && let Some(file_stats) = &file.statistics {
            num_rows = if file_group.is_empty() {
                file_stats.num_rows
            } else {
                num_rows.add(&file_stats.num_rows)
            };
        }

        file_group.push(file);

        if let Some(limit) = limit
            && let Precision::Exact(row_count) = num_rows
            && row_count > limit
        {
            state = ProcessingState::ReachedLimit;
        }
    }

    let inexact_stats = all_files.next().await.is_some();
    Ok((file_group, inexact_stats))
}
