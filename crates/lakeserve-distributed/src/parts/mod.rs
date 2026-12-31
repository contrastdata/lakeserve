//! Reading a scan's file ranges in parts. Each part reads a slice of a range's rows, which its
//! access plan selects.
//!
//! A scan of few ranges reads them in parts so that a range of a few large row groups is read by
//! as many cores; the slices hold equal shares of the rows that the scan's predicate keeps, by
//! the page index. A scan below a top-N reads its ranges in parts of their own bounds: see
//! [`top_n`].

mod top_n;
mod work;

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::datatypes::{FieldRef, SchemaRef};
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::listing::{FileRange, PartitionedFile};
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::datasource::physical_plan::parquet::{
    PagePruningAccessPlanFilter, ParquetAccessPlan, ParquetFileMetrics, ParquetRowSelection,
    RowGroupAccess, RowGroupAccessPlanFilter, apply_file_schema_type_coercions, condition_hash,
};
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfig, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, RowGroupMetaData,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion::physical_expr::utils::{collect_columns, conjunction, split_conjunction};
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapterFactory,
};
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::tree_node::PlanContext;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, Distribution, ExecutionPlan, ReplaceChildrenOptions,
};
use datafusion_datasource::ScanCost;
use lakeserve_common_datafusion::scan::{
    CachedBytes, KeptParts, MetadataReads, ParquetScanMetadata, Parts, PartsFor, ScanPart,
    cached_footer, file_metadata_cache_for, parquet_scan, read_and_fetched, read_columns,
};
use lakeserve_iceberg::physical_plan::{IcebergReadFilesExec, ReadOverlap};
use lakeserve_memory::detached;
use top_n::TopNScan;
pub(crate) use top_n::{FilteredTopN, filtered_top_n, uses_index_bounds};
use work::{Recorded, RowWork, finer, may_be_finer};

/// The most parts a file range is read in on fewer cores than this; on more, a part per core.
const MAX_READ_PARTS: usize = 8;

/// The cores per range, at least, of a scan whose ranges without an offset index are read in parts.
const UNINDEXED_CORES_PER_RANGE: usize = 4;

/// The fewest compressed bytes of row groups in a part: several pages of each column, since the
/// parts on both sides of a slice's edge decode the pages there.
const MIN_PART_BYTES: u128 = 8 << 20;

/// The same where the pages of the columns that the scan reads are known, and its cost asks for
/// more parts than that ([`work::finer`]): only the pages at their edges are decoded twice.
const MIN_LOCATED_PART_BYTES: u128 = 1 << 20;

/// A column chunk of at most as many bytes, a page or two, is read whole by each part of its row
/// group about as fast as by one: whether its pages are known decides nothing. A scan may never
/// learn them, as of a column that holds one value in the file, which it does not read.
const SMALL_CHUNK_BYTES: i64 = 64 << 10;

/// The fewest bytes that a scan reading through a cache fetches from its store for its remote
/// reads to overlap in more partitions: fewer take a round trip or two, which its streams
/// overlap already, while more partitions cost every operator above the scan their overhead.
const MIN_REMOTE_BYTES: u64 = 64 << 20;

/// The most files of a scan that tell whether it fetches [`MIN_REMOTE_BYTES`] of its store: see
/// [`Cached::fetches_less`].
const SAMPLED_FILES: usize = 256;

/// The parts per core that a scan is read in where its ranges are large: its partitions then
/// finish within a part of each other, rather than within a row group, which a writer without a
/// row limit (Spark's, Iceberg Java's) makes 128 MB.
const PARTS_PER_CORE: u128 = 4;

/// The largest part, in compressed bytes of the columns it reads, of a range that a process with
/// `read_room` bytes of room for ranged reads and `cores` cores reads in parts: what each core's
/// stream may hold for the part it decodes and the one it reads ahead, so that the streams of
/// every query together fit the room, as Trino reads a column chunk in pieces of at most
/// `parquet.max-buffer-size`. A stream that holds a whole row group larger than its share would
/// wait, holding it, for room for the rest; the room then lets reads past it, and memory grows
/// until queries are cancelled. At least [`MIN_PART_BYTES`]. A range is read in at most
/// [`MAX_READ_PARTS`] or one part per core (`split_of`), so a part of a range larger than that
/// many times this bound holds more than it.
pub(crate) fn largest_part(read_room: u64, cores: usize) -> u128 {
    (u128::from(read_room) / (2 * cores.max(1) as u128)).max(MIN_PART_BYTES)
}

/// How a scan reads its file ranges in parts.
#[derive(Debug, PartialEq)]
enum Split {
    /// Each range in this many parts, each part a partition of its own: ranges of no known cost.
    Spread(usize),
    /// Each range in the parts given for it, packed by their cost into this many partitions.
    Packed(Vec<usize>, usize),
}

/// `plan` with each Parquet scan whose output may have any number of partitions reading its ranges
/// in parts: below a top-N each in `top_n_parts` parts where that pays, otherwise if it has fewer
/// ranges than twice `cores` or ranges larger than its share of a core, as [`split_of`] has it.
pub(crate) async fn scans_in_parts(
    runtime: &RuntimeEnv,
    plan: Arc<dyn ExecutionPlan>,
    cores: usize,
    top_n_parts: usize,
    largest_part: Option<u128>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let scans = free_scans(&plan)?;
    let made_for = PartsFor {
        cores,
        largest_part,
        top_n: None,
    };
    let row_work = RowWork::of(&plan);
    let mut parted: Vec<_> = futures::future::join_all(scans.into_iter().map(|scan| async {
        let parts = kept_or_planned(runtime, &scan, made_for, row_work.above(&scan)).await?;
        Some((scan, parts))
    }))
    .await
    .into_iter()
    .flatten()
    .collect();
    for scan in top_n::top_n_scans(&plan)? {
        let made_for = PartsFor {
            top_n: Some(top_n_parts),
            ..made_for
        };
        let Some(parts) = kept_or_planned_top_n(runtime, &scan, made_for).await else {
            continue;
        };
        // Replace this merge's subtree only: another consumer of the scan may rely on its
        // partitioning or apply its limit once per partition.
        let replace = |node: &Arc<dyn ExecutionPlan>, child| {
            Arc::clone(node).replace_children(
                vec![child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
        };
        let merge = Arc::clone(&scan.merge);
        let sort = replace(merge.children()[0], parts)?;
        let result = replace(&merge, sort)?;
        parted.push((merge, result));
    }
    if parted.is_empty() {
        return Ok(plan);
    }
    plan.transform_down(|node| {
        let Some(index) = parted.iter().position(|(scan, _)| Arc::ptr_eq(scan, &node)) else {
            return Ok(Transformed::no(node));
        };
        Ok(Transformed::yes(parted.swap_remove(index).1))
    })
    .map(|t| t.data)
}

/// `scan` read in parts as an earlier run of the same kept plan read it (see [`KeptParts`]), or as
/// planned now, which is kept with the plan if it is a kept one. `None` if it is read as planned.
async fn kept_or_planned(
    runtime: &RuntimeEnv,
    scan: &Arc<dyn ExecutionPlan>,
    made_for: PartsFor,
    row_work: u32,
) -> Option<Arc<dyn ExecutionPlan>> {
    let (config, source) = parquet_scan(scan)?;
    let place = KeptParts::of(config);
    let groups = &config.file_groups;
    let kept = place.and_then(|place| place.get(groups, made_for));
    if let Some(parts) = kept.filter(|parts| !recorded_since(source, parts)) {
        return in_groups(scan, parts);
    }
    // Which rows are kept is only known of files whose footers are.
    let place = place.filter(|_| {
        let files: Vec<&PartitionedFile> = groups.iter().flat_map(FileGroup::iter).collect();
        let (footers, _) = cached_footers(runtime, config, &files);
        footers.iter().all(Option::is_some)
    });

    // Ranges that statistics rule out would each be opened only to be pruned, and the partitions
    // that hold only such ranges would start and finish without rows.
    let kept = without_pruned_ranges(runtime, config, source, made_for.cores).await;
    let base = kept.as_ref().unwrap_or(groups);
    let mut parts = scan_in_parts(runtime, config, source, base, made_for, row_work)
        .await
        .unwrap_or(Parts {
            groups: None,
            pruned: false,
            located: None,
            unrecorded: None,
        });
    parts.groups = parts.groups.or(kept);
    if let Some(place) = place {
        // What is kept outlives the query, so it is allocated for none.
        detached(|| place.put(groups, made_for, &parts));
    }
    in_groups(scan, parts)
}

/// Whether the condition cache now knows the filter of the scan of `source` on the file that it
/// knew nothing of when `parts` were planned.
fn recorded_since(source: &ParquetSource, parts: &Parts) -> bool {
    let Some(key) = &parts.unrecorded else {
        return false;
    };
    let cache = source
        .parquet_file_reader_factory()
        .and_then(|f| f.condition_cache());
    cache.is_some_and(|cache| cache.get(key).is_some())
}

/// As [`kept_or_planned`], for the scan of a top-N.
async fn kept_or_planned_top_n(
    runtime: &RuntimeEnv,
    top_n: &TopNScan,
    made_for: PartsFor,
) -> Option<Arc<dyn ExecutionPlan>> {
    let planned = top_n.scan();
    let (config, _) = parquet_scan(planned)?;
    let place = KeptParts::of(config);
    let groups = &config.file_groups;
    if let Some(parts) = place.and_then(|place| place.get(groups, made_for)) {
        return in_groups(planned, parts);
    }
    // The top-N's files first, then the parts of those it reads.
    let selected = top_n.select_files();
    let top_n = selected.as_ref().unwrap_or(top_n);
    let parts = match made_for.top_n {
        Some(parts) if parts >= 2 => top_n.in_parts(runtime, made_for.cores, parts).await,
        _ => None,
    };
    // The files may be read as planned because a footer could not be read, which may pass.
    let place = place.filter(|_| {
        parts.is_some()
            || parquet_scan(top_n.scan()).is_some_and(|(config, _)| {
                let files: Vec<_> = config
                    .file_groups
                    .iter()
                    .flat_map(FileGroup::iter)
                    .collect();
                let (footers, _) = cached_footers(runtime, config, &files);
                footers.iter().all(Option::is_some)
            })
    });
    let parts = parts.unwrap_or_else(|| Parts {
        groups: selected
            .as_ref()
            .and_then(|selected| parquet_scan(selected.scan()))
            .map(|(config, _)| config.file_groups.clone()),
        pruned: false,
        located: None,
        unrecorded: None,
    });
    if let Some(place) = place {
        // What is kept outlives the query, so it is allocated for none.
        detached(|| place.put(groups, made_for, &parts));
    }
    in_groups(planned, parts)
}

/// `scan`, a Parquet scan, of the file groups of `parts`; `None` if it has none.
fn in_groups(scan: &Arc<dyn ExecutionPlan>, parts: Parts) -> Option<Arc<dyn ExecutionPlan>> {
    let groups = parts.groups?;
    let (config, source) = parquet_scan(scan)?;
    let mut builder = FileScanConfigBuilder::from(config.clone());
    if parts.pruned {
        // The parts' plans hold only the pages the files keep: they do not prune them again.
        builder = builder.with_source(Arc::new(source.clone().with_enable_page_index(false)));
    }
    let config = builder.with_file_groups(groups).build();
    let planned = scan.downcast_ref::<DataSourceExec>()?;
    if !config.output_ordering.is_empty() {
        // The groups may not keep the order.
        return Some(DataSourceExec::from_data_source(config));
    }
    // The rows are the same, only in other partitions.
    let partitioning = config.output_partitioning();
    let scan = planned
        .clone()
        .with_equivalent_data_source(Arc::new(config));
    Some(Arc::new(scan.with_partitioning(partitioning)))
}

/// The Parquet scans of `plan` whose output may have any number of partitions.
///
/// A stage's output may have any number of partitions, since writers hash it and tasks stream it
/// whole. So may an input that a node takes in any distribution, if the node's own output may
/// or the node repartitions it, but not a collected join's build side or the inputs of a
/// partitioned join. Nor may the input of a node that keeps at most a number of rows, such as a
/// join that took a limit: it keeps that many of each partition, and the limit above it that
/// would have kept them of all was removed when it had one partition.
pub(crate) fn free_scans(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<Arc<dyn ExecutionPlan>>> {
    free_reads(plan, |node| parquet_scan(node).is_some())
}

/// The nodes of `plan` that `is_read` picks whose output may have any number of partitions, as
/// [`free_scans`] tells them.
fn free_reads(
    plan: &Arc<dyn ExecutionPlan>,
    is_read: impl Fn(&Arc<dyn ExecutionPlan>) -> bool,
) -> Result<Vec<Arc<dyn ExecutionPlan>>> {
    let mut scans = vec![];
    // A node's data is whether its output may have any number of partitions.
    let mut root = PlanContext::<bool>::new_default(Arc::clone(plan));
    root.data = true;
    root.transform_down(|mut node| {
        if is_read(&node.plan) {
            if node.data {
                scans.push(Arc::clone(&node.plan));
            }
            return Ok(Transformed::no(node));
        }
        let repartitions = node.plan.downcast_ref::<RepartitionExec>().is_some()
            || node.plan.downcast_ref::<CoalescePartitionsExec>().is_some()
            || node
                .plan
                .downcast_ref::<SortPreservingMergeExec>()
                .is_some();
        let required = node.plan.input_distribution_requirements();
        for (index, child) in node.children.iter_mut().enumerate() {
            let any = matches!(
                required.child_distribution(index),
                Some(Distribution::UnspecifiedDistribution)
            );
            child.data = any && (repartitions || (node.data && node.plan.fetch().is_none()));
        }
        Ok(Transformed::no(node))
    })?;
    Ok(scans)
}

/// Overlap remote reads of existing row-group ranges, or whole files, in an idle process.
/// The number of hash, sort, aggregate and explicitly distributed partitions is unchanged. With
/// `cached`, the scans read through a cache, which reads what it holds from local disk: only
/// those that fetch at least [`MIN_REMOTE_BYTES`] of what they read from their store are read in
/// more partitions. A read of files as they are listed is given more streams alike, which join
/// as it finds that it fetches its files: see [`remote_read_streams`].
pub(super) fn overlap_remote_reads(
    plan: Arc<dyn ExecutionPlan>,
    cores: usize,
    available: usize,
    runtime: &RuntimeEnv,
    cached: Option<Cached<'_>>,
) -> Result<Arc<dyn ExecutionPlan>> {
    // Only automatic, read-only queries that run alone call this. A scan may change its
    // partition count only where its parent accepts an unspecified distribution.
    let free = free_reads(&plan, |node| {
        parquet_scan(node).is_some() || node.is::<IcebergReadFilesExec>()
    })?;
    let mut remaining = available / 8;
    plan.transform_down(|node| {
        if !free.iter().any(|s| Arc::ptr_eq(s, &node)) {
            return Ok(Transformed::no(node));
        }
        if let Some(read) = node.downcast_ref::<IcebergReadFilesExec>() {
            let Some((streams, budget)) = remote_read_streams(
                read.file_scan_config(),
                read.listed_size(),
                cores,
                &mut remaining,
            ) else {
                return Ok(Transformed::no(node));
            };
            let overlap = ReadOverlap {
                streams,
                cached: cached.as_ref().map(|cached| Arc::clone(cached.bytes)),
                budget,
                least_fetched: MIN_REMOTE_BYTES,
            };
            return Ok(Transformed::yes(
                Arc::new(read.with_overlap(overlap)) as Arc<dyn ExecutionPlan>
            ));
        }
        let Some((config, _)) = parquet_scan(&node) else {
            return Ok(Transformed::no(node));
        };
        // A scan split between workers has more partitions than cores: it asks the cache nothing.
        if !may_overlap(config, cores)
            || cached
                .as_ref()
                .is_some_and(|cached| cached.fetches_less(config, MIN_REMOTE_BYTES))
        {
            return Ok(Transformed::no(node));
        }
        let footers = file_metadata_cache_for(&runtime.cache_manager, &config.object_store_url);
        let columns = read_columns(config);
        let held = |file: &PartitionedFile| match file.extensions.get::<ScanCost>() {
            Some(cost) => cost.0,
            None => read_and_fetched(footers.as_ref(), file, columns.as_deref(), |_| 0)
                .map_or_else(|| file.effective_size(), |(read, _)| read),
        };
        let Some(groups) = remote_read_groups(config, cores, &mut remaining, held) else {
            return Ok(Transformed::no(node));
        };
        let config = FileScanConfigBuilder::from(config.clone())
            .with_file_groups(groups)
            .build();
        Ok(Transformed::yes(DataSourceExec::from_data_source(config)))
    })
    .map(|change| change.data)
}

/// A cache that scans read through, and the runtime of their stores.
pub(super) struct Cached<'a> {
    pub(super) runtime: &'a RuntimeEnv,
    pub(super) bytes: &'a Arc<CachedBytes>,
}

impl Cached<'_> {
    /// Whether `config`'s scan fetches fewer than `least` bytes from its store: of the chunks of
    /// the columns it reads of the row groups in its ranges, by the footers that planning cached,
    /// those that the cache does not hold. A file whose footer is not cached counts as not held.
    ///
    /// A scan of more than [`SAMPLED_FILES`] files is told by an evenly spread sample of that
    /// many, each standing for its share of the scan's files, as Oracle's dynamic sampling and
    /// PostgreSQL's `ANALYZE` estimate from a bounded sample rather than from every block: asking
    /// the cache about every file costs a scan of many files more than the rest of its planning.
    /// The sample is the same for the same files, and the answer chooses partitions, not rows.
    fn fetches_less(&self, config: &FileScanConfig, least: u64) -> bool {
        let Ok(store) = self.runtime.object_store(&config.object_store_url) else {
            return false;
        };
        let footers =
            file_metadata_cache_for(&self.runtime.cache_manager, &config.object_store_url);
        let columns = read_columns(config);
        let fetched = |file: &PartitionedFile| {
            read_and_fetched(footers.as_ref(), file, columns.as_deref(), |ranges| {
                (**self.bytes)(&store, &file.object_meta.location, ranges)
            })
            .map_or_else(|| read_cost(file), |(_, fetched)| fetched)
        };
        let files: Vec<&PartitionedFile> = config
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .collect();
        let sampled = files.len().min(SAMPLED_FILES);
        // The bytes the scan fetches, as far as the files of the sample tell: each stands for
        // `files / sampled` of the scan's files. More of the sample only adds to them.
        let estimate = |bytes: u64| {
            u64::try_from(u128::from(bytes) * files.len() as u128 / sampled.max(1) as u128)
                .unwrap_or(u64::MAX)
        };
        let mut bytes = 0u64;
        for n in 0..sampled {
            bytes = bytes.saturating_add(fetched(files[n * files.len() / sampled]));
            if estimate(bytes) >= least {
                return false;
            }
        }
        true
    }
}

/// Whether `config`'s file groups may be split for their remote reads to overlap, whatever they
/// hold: those of a scan of S3 that reads in any order, in at most a partition per core.
fn may_overlap(config: &FileScanConfig, cores: usize) -> bool {
    config.object_store_url.as_str().starts_with("s3://")
        && reads_in_any_order(config)
        && config.file_groups.len() <= cores
        && !config.file_groups.iter().any(chosen)
}

/// `config`'s file groups with each of at least two files and [`MIN_PART_BYTES`] twice over split
/// in two, the second half read by a partition of its own, while `remaining` holds what the added
/// partition reads at once: the largest file of its group, of the bytes `held` tells for it. The
/// groups beyond that stay whole; `None` if none is split.
fn remote_read_groups(
    config: &FileScanConfig,
    cores: usize,
    remaining: &mut usize,
    held: impl Fn(&PartitionedFile) -> u64,
) -> Option<Vec<FileGroup>> {
    if !may_overlap(config, cores) {
        return None;
    }
    let mut groups = Vec::with_capacity(config.file_groups.len().saturating_mul(2));
    let mut added_working_set = 0usize;
    for group in &config.file_groups {
        let files = group.files();
        let cost = files.iter().map(read_cost).fold(0u64, u64::saturating_add);
        // Leave room for decompression and the operators consuming this scan.
        let largest = files.iter().map(&held).max().unwrap_or(0);
        let largest = usize::try_from(largest).unwrap_or(usize::MAX);
        if files.len() < 2
            || u128::from(cost) < 2 * MIN_PART_BYTES
            || added_working_set.saturating_add(largest) > *remaining
        {
            groups.push(group.clone());
            continue;
        }
        // Planning balances row groups by projected size. Preserve the ranges and
        // their attached pruning information, and start the second half independently.
        let mut prefix = 0u64;
        let split = files
            .iter()
            .take(files.len() - 1)
            .position(|file| {
                prefix = prefix.saturating_add(read_cost(file));
                prefix >= cost / 2
            })
            .map_or(files.len() - 1, |index| index + 1);
        let (a, b) = files.split_at(split);
        groups.push(FileGroup::new(a.to_vec()));
        groups.push(FileGroup::new(b.to_vec()));
        added_working_set = added_working_set.saturating_add(largest);
    }
    if groups.len() <= config.file_groups.len() {
        return None;
    }
    *remaining -= added_working_set;
    Some(groups)
}

/// The streams a read of files as they are listed, whose streams take them from one queue, may
/// add to its `config`'s, as many again, as a planned scan of the same files has its groups split
/// by [`remote_read_groups`]; with the bytes the added streams may hold between them. Its files are
/// not known until they are listed, so the manifest list's count of them and their bytes,
/// `listed`, stand for them: more files than streams, so that an added stream has one to take, of
/// at least the bytes a group needs to be split. An added stream holds at most a file, which their
/// average size, of all of their columns, bounds: the room left gives as much of that as it has.
/// How many of them join, by what its files read and fetch, the read tells as it plans them:
/// see [`ReadOverlap`].
fn remote_read_streams(
    config: &FileScanConfig,
    listed: Option<(u64, u64)>,
    cores: usize,
    remaining: &mut usize,
) -> Option<(usize, u64)> {
    let streams = config.file_groups.len();
    if !config.object_store_url.as_str().starts_with("s3://")
        || !reads_in_any_order(config)
        || streams > cores
    {
        return None;
    }
    let (files, bytes) = listed?;
    let count = u64::try_from(streams).ok()?.max(1);
    if files <= count || u128::from(bytes / count) < 2 * MIN_PART_BYTES {
        return None;
    }
    let held = usize::try_from(bytes / files).ok()?.saturating_mul(streams);
    let budget = held.min(*remaining);
    if budget == 0 {
        return None;
    }
    *remaining -= budget;
    Some((streams, u64::try_from(budget).ok()?))
}

/// The bytes a scan reads of `file`: its planned cost, or else its range's or the whole file's
/// bytes, as a scan balanced by its files as it runs leaves them whole.
fn read_cost(file: &PartitionedFile) -> u64 {
    file.extensions
        .get::<ScanCost>()
        .map_or_else(|| file.effective_size(), |cost| cost.0)
}

/// How many parts each file range of a scan with file `groups` is read in on `cores` cores: enough
/// for two per core, at most [`MAX_READ_PARTS`] or one per core, as the scan may rule out most of
/// a range. `None` if the scan reads its ranges as planned:
/// it has at least twice `cores` of them, or a file that chooses its rows already.
fn part_count(groups: &[FileGroup], cores: usize) -> Option<usize> {
    let files: Vec<&PartitionedFile> = groups.iter().flat_map(FileGroup::iter).collect();
    // Some ranges hold no row group's first page and read nothing: twice the cores in parts.
    let wanted = 2 * cores;
    if files.is_empty() || files.len() >= wanted || groups.iter().any(chosen) {
        return None;
    }
    // Row-group planning has already balanced these groups by compressed bytes
    // of the columns the scan reads. With a group per core and no large read,
    // splitting by the size of all columns only repeats opens and Bloom probes.
    if groups.iter().filter(|group| !group.is_empty()).count() >= cores
        && files.iter().all(|file| {
            file.extensions.contains::<ParquetScanMetadata>()
                && file
                    .extensions
                    .get::<ScanCost>()
                    .is_some_and(|cost| u128::from(cost.0) <= MIN_PART_BYTES)
        })
    {
        return None;
    }
    Some(wanted.div_ceil(files.len()).min(MAX_READ_PARTS.max(cores)))
}

/// How a scan with file `groups` on `cores` cores reads its ranges in parts. A scan of few
/// ranges, as [`part_count`] has it, is read in parts of [`PARTS_PER_CORE`] a core in all, as many
/// of each range as it holds of the scan's cost, in a partition a core; a scan of fewer ranges
/// than [`PARTS_PER_CORE`] a core in the partitions it has, where a range holds more than such a
/// part and [`MIN_PART_BYTES`]. A range larger than `largest_part` ([`largest_part`]) is read in
/// enough parts that none is larger, in any scan, but in at most [`MAX_READ_PARTS`] or one per
/// core, so that a part of a very large range may still be larger. `None` if the scan reads its
/// ranges as planned: with as many ranges and none too large, its partitions already finish
/// within a range of each other, and each part's edges would decode a page of each column again.
fn split_of(groups: &[FileGroup], cores: usize, largest_part: Option<u128>) -> Option<Split> {
    let costs = groups
        .iter()
        .flat_map(FileGroup::iter)
        .map(|file| {
            file.extensions
                .get::<ScanCost>()
                .map(|cost| u128::from(cost.0))
        })
        .collect::<Option<Vec<_>>>();
    if let Some(count) = part_count(groups, cores) {
        return Some(match costs {
            Some(costs) => {
                let counts = within(shares(&costs, cores, 1), &costs, cores, largest_part);
                Split::Packed(counts, groups.len().max(cores))
            }
            None => Split::Spread(count),
        });
    }
    if groups.iter().any(chosen) {
        return None;
    }
    let costs = costs?;
    let counts = match costs.len() as u128 >= PARTS_PER_CORE * cores.max(1) as u128 {
        true => vec![1; costs.len()],
        false => shares(&costs, cores, MIN_PART_BYTES),
    };
    let counts = within(counts, &costs, cores, largest_part);
    counts
        .iter()
        .any(|&count| count > 1)
        .then_some(Split::Packed(counts, groups.len()))
}

/// `counts` parts of the ranges of `costs`, raised where a part would hold more than
/// `largest_part`, to at most [`MAX_READ_PARTS`] or one per core.
fn within(
    counts: Vec<usize>,
    costs: &[u128],
    cores: usize,
    largest_part: Option<u128>,
) -> Vec<usize> {
    let Some(largest) = largest_part.filter(|&largest| largest > 0) else {
        return counts;
    };
    let most = MAX_READ_PARTS.max(cores);
    counts
        .into_iter()
        .zip(costs)
        .map(|(count, cost)| count.max((cost.div_ceil(largest) as usize).min(most)))
        .collect()
}

/// How many parts each range of `costs` is read in on `cores` cores: enough that none holds more
/// than the scan's cost over [`PARTS_PER_CORE`] parts a core, unless it would hold less than
/// `least`, and at most [`MAX_READ_PARTS`] or one per core.
fn shares(costs: &[u128], cores: usize, least: u128) -> Vec<usize> {
    let cores = cores.max(1);
    let least = least.max(1);
    let part = (costs.iter().sum::<u128>() / (PARTS_PER_CORE * cores as u128)).max(least);
    let most = MAX_READ_PARTS.max(cores) as u128;
    costs
        .iter()
        .map(|cost| cost.div_ceil(part).min(cost / least).clamp(1, most) as usize)
        .collect()
}

/// `parts`, each with its weight, in `partitions` file groups: the heaviest first, each in the
/// group that weighs least so far, as row-group planning packs ranges. Groups left empty are left
/// out.
fn packed(mut parts: Vec<(u128, PartitionedFile)>, partitions: usize) -> Vec<FileGroup> {
    parts.sort_by_key(|(weight, _)| Reverse(*weight));
    let mut groups = vec![vec![]; partitions.max(1)];
    let mut loads: BinaryHeap<_> = (0..groups.len()).map(|index| Reverse((0, index))).collect();
    for (weight, part) in parts {
        let Some(Reverse((load, index))) = loads.pop() else {
            break;
        };
        groups[index].push(part);
        loads.push(Reverse((load + weight, index)));
    }
    groups
        .into_iter()
        .filter(|group| !group.is_empty())
        .map(FileGroup::new)
        .collect()
}

/// Whether a file of `group` chooses its rows already.
fn chosen(group: &FileGroup) -> bool {
    group.iter().any(|file| {
        file.extensions.get::<ParquetAccessPlan>().is_some()
            || file.extensions.get::<ParquetRowSelection>().is_some()
    })
}

/// Whether the scan of `config` promises neither an order nor a partitioning, which its file
/// groups would have to keep, and applies no limit, which each part would apply on its own.
fn reads_in_any_order(config: &FileScanConfig) -> bool {
    !config.preserve_order
        && config.output_ordering.is_empty()
        && config.output_partitioning.is_none()
        && config.limit.is_none()
}

/// The file groups of a scan without the ranges of which the statistics of the static conjuncts of its
/// predicate rule out every row group, which its reader would prune as it opened them, in file
/// groups without those left empty. A scan that keeps no range keeps its first, in a group of its
/// own. `None` if it keeps every range, or cannot tell. A range with an access plan of its own,
/// or of a file whose footer is not cached, is kept.
async fn without_pruned_ranges(
    runtime: &RuntimeEnv,
    config: &FileScanConfig,
    source: &ParquetSource,
    cores: usize,
) -> Option<Vec<FileGroup>> {
    if !reads_in_any_order(config) {
        return None;
    }
    let statistics = FilePages::of_scan_static(config, source)?;
    let files: Vec<&PartitionedFile> = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .collect();
    if files.len() < 2 {
        return None;
    }
    let (footers, of_file) = cached_footers(runtime, config, &files);
    let kept = plan_each(footers.clone(), cores, move |footer| {
        footer
            .as_ref()
            .and_then(|footer| statistics.row_groups_kept(footer))
    })
    .await
    .ok()?;
    let keeps = |file: &PartitionedFile, index: usize| {
        let object = of_file[index];
        let (Some(footer), Some(kept)) = (&footers[object], &kept[object]) else {
            return true;
        };
        file.extensions.contains::<ParquetAccessPlan>()
            || row_groups_in(footer.row_groups(), file.range.as_ref())
                .into_iter()
                .any(|group| kept[group])
    };
    let mut index = 0;
    let mut first = None;
    let mut pruned = false;
    let mut groups = vec![];
    for group in &config.file_groups {
        let mut files = vec![];
        for file in group.iter() {
            if keeps(file, index) {
                files.push(file.clone());
            } else {
                pruned = true;
                first.get_or_insert_with(|| file.clone());
            }
            index += 1;
        }
        if files.len() == group.len() {
            groups.push(group.clone());
        } else if !files.is_empty() {
            groups.push(FileGroup::new(files));
        }
    }
    if !pruned {
        return None;
    }
    if groups.is_empty() {
        groups.push(FileGroup::new(vec![first?]));
    }
    Some(groups)
}

/// The footers of the objects of `files` of `config`'s scan that the metadata cache holds, as
/// [`footers`] has them, without reading any: a footer that is not cached is `None`.
fn cached_footers(
    runtime: &RuntimeEnv,
    config: &FileScanConfig,
    files: &[&PartitionedFile],
) -> (Vec<Option<Arc<ParquetMetaData>>>, Vec<usize>) {
    let cache = file_metadata_cache_for(&runtime.cache_manager, &config.object_store_url);
    let mut objects = HashMap::new();
    let mut unique = Vec::new();
    let mut indices = Vec::with_capacity(files.len());
    for &file in files {
        let meta = &file.object_meta;
        let key = (&meta.location, meta.size, meta.last_modified, &meta.e_tag);
        let index = objects.entry(key).or_insert_with(|| {
            let index = unique.len();
            unique.push(cached_footer(cache.as_ref(), file));
            index
        });
        indices.push(*index);
    }
    (unique, indices)
}

/// How the scan of `config` and `source` reads each of the file ranges of `groups` in parts, in
/// file groups as [`split_of`] has them. `None` if it reads them as planned, or if a footer cannot
/// be read, which leaves the error to the scan.
async fn scan_in_parts(
    runtime: &RuntimeEnv,
    config: &FileScanConfig,
    source: &ParquetSource,
    groups: &[FileGroup],
    PartsFor {
        cores,
        largest_part,
        ..
    }: PartsFor,
    row_work: u32,
) -> Option<Parts> {
    if !reads_in_any_order(config) {
        return None;
    }
    let mut split = split_of(groups, cores, largest_part);
    if split.is_none() && !may_be_finer(groups, cores) {
        return None;
    }
    let files: Vec<&PartitionedFile> = groups.iter().flat_map(FileGroup::iter).collect();
    let ranges = files.len();
    let (footers, of_file) = match footers(runtime, config, &files).await {
        Ok(footers) => footers,
        Err(e) => {
            log::debug!("cannot read a scan in parts: {e}");
            return None;
        }
    };
    // Before the layouts, so that a chunk located meanwhile counts as new.
    let located = ParquetMetaData::learned_column_chunks();
    let layouts = page_layouts(
        FilePages::of_scan(config, source),
        read_columns(config),
        &footers,
        cores,
    )
    .await
    .ok()?;
    let pruned = files_prune_as_planned(source, &layouts);
    // Remote files are read in fewer, larger requests than such parts would make.
    let cut = |recorded: &Recorded| {
        finer(
            &files, &of_file, &footers, &layouts, recorded, cores, row_work,
        )
    };
    let local = config.object_store_url == ObjectStoreUrl::local_filesystem();
    let mut finer = local.then(|| cut(&Recorded::default())).flatten();
    let mut unrecorded = None;
    if local && (finer.is_some() || matches!(split, Some(Split::Packed(..)))) {
        let recorded = Recorded::of(source, &files, &of_file, &layouts);
        if let Some(Split::Packed(counts, _)) = &mut split {
            for ((count, file), &object) in counts.iter_mut().zip(&files).zip(&of_file) {
                *count = recorded.share(*count, file, object, &footers[object]);
            }
        }
        finer = cut(&recorded);
        unrecorded = recorded.missing;
    }
    let split = match (split, &finer) {
        (Some(split), None) => split,
        (None, Some(finer)) => Split::Packed(finer.clone(), groups.len()),
        (Some(Split::Packed(counts, partitions)), Some(finer)) => {
            let counts = counts.iter().zip(finer).map(|(&a, &b)| a.max(b)).collect();
            Split::Packed(counts, partitions)
        }
        (Some(split @ Split::Spread(_)), Some(_)) => split,
        (None, None) => {
            let learns = layouts.iter().any(|layout| layout.learns);
            // Read as planned, until the pages of its columns are known.
            return learns.then_some(Parts {
                groups: None,
                pruned: false,
                located: Some(located),
                unrecorded: None,
            });
        }
    };
    // Local files are read again cheaply, which the parts of a range without an offset index do.
    // Their parts give up reading whole chunks, which the caches of decoded pages serve: only a
    // scan of a few ranges for its cores gains more from them.
    let rereads = config.object_store_url == ObjectStoreUrl::local_filesystem()
        && ranges.saturating_mul(UNINDEXED_CORES_PER_RANGE) <= cores;
    let mut planned: Vec<(&PartitionedFile, usize, ParquetAccessPlan)> = files
        .into_iter()
        .zip(of_file)
        .enumerate()
        .flat_map(|(index, (file, object))| {
            let layout = &layouts[object];
            let count = match &split {
                Split::Spread(count) => *count,
                Split::Packed(counts, _) => counts[index],
            };
            part_plans(
                footers[object].row_groups(),
                file.range.as_ref(),
                count,
                &layout.kept,
                &layout.starts,
                pruned,
                rereads,
                match finer {
                    Some(_) => MIN_LOCATED_PART_BYTES,
                    None => MIN_PART_BYTES,
                },
            )
            .into_iter()
            .map(move |plan| (file, index, plan))
        })
        .collect();
    if pruned {
        // Parts that read no row are left out, but for one if all would be.
        let first = planned.remove(0);
        planned.retain(|(_, _, plan)| plan.row_group_index_iter().next().is_some());
        if planned.is_empty() || first.2.row_group_index_iter().next().is_some() {
            planned.insert(0, first);
        }
    }
    // Each part says which it is of those of its range, which follow one another: the parts of
    // a range read all of what the scan keeps of it, and a scan with all of them reads the range.
    let mut places = Vec::with_capacity(planned.len());
    while places.len() < planned.len() {
        let file = planned[places.len()].0;
        let rest = &planned[places.len()..];
        let of = rest
            .iter()
            .take_while(|part| std::ptr::eq(part.0, file))
            .count();
        places.extend((0..of).map(|index| ScanPart { index, of }));
    }
    let parts_in_place = planned
        .into_iter()
        .zip(places)
        .map(|((file, index, plan), place)| {
            (
                index,
                file.clone().with_extension(plan).with_extension(place),
            )
        });
    let groups = match split {
        Split::Spread(_) => parts_in_place
            .map(|(_, part)| FileGroup::new(vec![part]))
            .collect(),
        Split::Packed(_, partitions) => {
            // Each part weighs its share of its range's cost.
            let mut parts_of_range = vec![0u128; ranges];
            let parts: Vec<(usize, PartitionedFile)> = parts_in_place.collect();
            for (index, _) in &parts {
                parts_of_range[*index] += 1;
            }
            let weighed = parts
                .into_iter()
                .map(|(index, part)| {
                    let cost = part
                        .extensions
                        .get::<ScanCost>()
                        .map_or(1, |cost| u128::from(cost.0));
                    (cost / parts_of_range[index], part)
                })
                .collect();
            packed(weighed, partitions)
        }
    };
    Some(Parts {
        groups: Some(groups),
        pruned,
        located: (layouts.iter().any(|layout| layout.learns)).then_some(located),
        unrecorded,
    })
}

/// Whether the files of a scan by `source`, of which `layouts` are the page layouts, prune when
/// they open the pages that their parts' plans leave out ([`kept_rows`]): the predicate has no
/// dynamic filter, which only an opening file sees, and [`FilePages`] adapted it to every file,
/// as the file's reader adapts it. Then the parts' plans hold only pages that the reader would
/// keep of each file, and the parts do not prune them again.
fn files_prune_as_planned(source: &ParquetSource, layouts: &[PageLayout]) -> bool {
    let Some(predicate) = source.filter() else {
        return false;
    };
    let dynamic =
        predicate.exists(|expr| Ok(expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some()));
    matches!(dynamic, Ok(false)) && layouts.iter().all(|layout| layout.adapted)
}

/// The columns of its files that `config`'s scan reads, as its table has them; `None` for all.
fn read_file_columns(config: &FileScanConfig) -> Option<Vec<FieldRef>> {
    let fields = config.file_schema().fields();
    let columns = read_columns(config)?;
    // The others are not the files': partition columns, or those that the reader makes.
    let of_files = columns.iter().filter_map(|name| fields.find(name));
    Some(of_files.map(|(_, field)| Arc::clone(field)).collect())
}

/// The footers of the objects of `files` of `config`'s scan, and the index among them of each
/// file's, read as the scan reads them: through the metadata cache, and with the page index of
/// the columns that the scan reads, which then every part that selects rows finds there. The
/// index of all columns of a wide file can be more bytes than a selective scan reads of its data.
async fn footers(
    runtime: &RuntimeEnv,
    config: &FileScanConfig,
    files: &[&PartitionedFile],
) -> Result<(Vec<Arc<ParquetMetaData>>, Vec<usize>)> {
    // Reads of metadata that the cache does not hold are probes, kept apart from data.
    let store = MetadataReads::new(runtime.object_store(&config.object_store_url)?);
    // Keyed by the store, and none for a store of a read with storage credentials of its own.
    let cache = file_metadata_cache_for(&runtime.cache_manager, &config.object_store_url);
    // Row-group planning can put many ranges of one object in different partitions.
    // A completed metadata cache entry is shared, but concurrent misses would each
    // load and decode its page index. Fetch it once for this set of ranges.
    let mut objects = HashMap::new();
    let mut unique = Vec::new();
    let mut indices = Vec::with_capacity(files.len());
    for &file in files {
        let meta = &file.object_meta;
        let key = (
            &meta.location,
            meta.size,
            meta.last_modified,
            &meta.e_tag,
            &meta.version,
        );
        let index = objects.entry(key).or_insert_with(|| {
            let index = unique.len();
            unique.push(file);
            index
        });
        indices.push(*index);
    }
    let columns = read_file_columns(config);
    let footers = futures::future::try_join_all(unique.into_iter().map(|file| {
        let (store, cache, columns) = (&store, &cache, columns.as_deref());
        async move {
            DFParquetMetadata::new(store, &file.object_meta)
                .with_metadata_size_hint(file.metadata_size_hint)
                .with_file_metadata_cache(Some(Arc::clone(cache)))
                .with_page_index_policy(Some(PageIndexPolicy::Optional))
                .with_page_index_columns(columns)
                .fetch_metadata()
                .await
        }
    }))
    .await?;
    Ok((footers, indices))
}

/// `plan` of each of `items`, in order, computed by up to `cores` tasks of the runtime: planning
/// parts reads every file's page index, which one task takes long over the many files of a scan.
async fn plan_each<T: Send + 'static, R: Send + 'static>(
    items: Vec<T>,
    cores: usize,
    plan: impl Fn(&T) -> R + Send + Sync + 'static,
) -> Result<Vec<R>> {
    let count = items.len();
    let per_task = count.div_ceil(cores.max(1)).max(1);
    let plan = Arc::new(plan);
    let mut items = items.into_iter();
    let mut tasks = vec![];
    loop {
        let chunk: Vec<T> = items.by_ref().take(per_task).collect();
        if chunk.is_empty() {
            break;
        }
        let plan = Arc::clone(&plan);
        tasks.push(SpawnedTask::spawn(async move {
            chunk.iter().map(|item| plan(item)).collect::<Vec<_>>()
        }));
    }
    let mut planned = Vec::with_capacity(count);
    for task in tasks {
        planned.extend(
            task.join_unwind()
                .await
                .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))?,
        );
    }
    Ok(planned)
}

/// What a scan keeps of the rows of a file and where the pages of its widest read column start,
/// which the parts of every range of the file share.
struct PageLayout {
    /// See [`kept_rows`]; `None` for every row group of a file that the scan's predicate was
    /// not adapted to.
    kept: Vec<Option<RowSelection>>,
    /// What the condition cache knows the scan's filter on the file by.
    condition: Option<u64>,
    /// Whether [`FilePages`] adapted the scan's predicate to the file.
    adapted: bool,
    /// See [`page_starts`].
    starts: Vec<Option<Vec<u128>>>,
    /// Whether the pages of a column chunk that the scan reads are not known, but will be once
    /// the chunk is read.
    learns: bool,
}

/// The [`PageLayout`] of each of `footers`, for a scan that reads `columns` and keeps the rows
/// that `pages` keeps of each file, planned on up to `cores` tasks.
async fn page_layouts(
    pages: Option<FilePages>,
    columns: Option<Vec<String>>,
    footers: &[Arc<ParquetMetaData>],
    cores: usize,
) -> Result<Vec<PageLayout>> {
    plan_each(footers.to_vec(), cores, move |footer| {
        let adapted = pages.as_ref().and_then(|pages| pages.adapted(footer));
        let condition = adapted
            .as_ref()
            .and_then(|(predicate, file)| condition_hash(predicate, file));
        let kept = adapted.map(|(predicate, file)| kept_rows(&predicate, &file, footer));
        let leaves = read_leaves(footer, columns.as_deref());
        PageLayout {
            condition,
            adapted: kept.is_some(),
            kept: kept.unwrap_or_else(|| vec![None; footer.num_row_groups()]),
            starts: page_starts(footer, &leaves),
            learns: (0..footer.num_row_groups()).any(|group| {
                leaves.iter().any(|&leaf| {
                    footer.learns_page_locations(group, leaf)
                        && !is_small(footer.row_group(group).column(leaf))
                })
            }),
        }
    })
    .await
}

/// The static conjuncts of a scan's predicate over the columns of its files, which prune each
/// file's pages as the file's reader prunes them when it opens the file: adapted to the schema
/// that the file's footer gives by the scan's expression adapter, which finds a table column in
/// the file as the scan does (by field ID or name mapping, for Iceberg) and casts the file's
/// type to the table's, so that the page index is read in the type the file stores.
struct FilePages {
    predicate: Arc<dyn PhysicalExpr>,
    /// The scan's file schema, which the predicate is over.
    schema: SchemaRef,
    adapter: Arc<dyn PhysicalExprAdapterFactory>,
}

impl FilePages {
    /// `None` if `source`'s scan, of `config`, has no predicate over its files' columns. Its
    /// conjuncts over partition or virtual columns, which the file's reader supplies, prune no
    /// pages and are left out.
    fn of_scan(config: &FileScanConfig, source: &ParquetSource) -> Option<Self> {
        let predicate = source.filter()?;
        let schema = Arc::clone(config.file_schema());
        let conjuncts: Vec<Arc<dyn PhysicalExpr>> = split_conjunction(&predicate)
            .into_iter()
            .filter(|conjunct| {
                collect_columns(conjunct).iter().all(|column| {
                    schema
                        .fields()
                        .get(column.index())
                        .is_some_and(|field| field.name() == column.name())
                })
            })
            .map(Arc::clone)
            .collect();
        if conjuncts.is_empty() {
            return None;
        }
        Some(Self {
            predicate: conjunction(conjuncts),
            schema,
            adapter: config
                .expr_adapter_factory
                .clone()
                .unwrap_or_else(|| Arc::new(DefaultPhysicalExprAdapterFactory)),
        })
    }

    /// [`Self::of_scan`] with the conjuncts that hold no dynamic filter, which change as the
    /// query runs: what the statistics of a row group rule out whatever the filters become.
    fn of_scan_static(config: &FileScanConfig, source: &ParquetSource) -> Option<Self> {
        let pages = Self::of_scan(config, source)?;
        let conjuncts: Vec<Arc<dyn PhysicalExpr>> = split_conjunction(&pages.predicate)
            .into_iter()
            .filter(|conjunct| {
                matches!(
                    conjunct.exists(|expr| Ok(expr.is::<DynamicFilterPhysicalExpr>())),
                    Ok(false)
                )
            })
            .map(Arc::clone)
            .collect();
        if conjuncts.is_empty() {
            return None;
        }
        Some(Self {
            predicate: conjunction(conjuncts),
            ..pages
        })
    }

    /// Whether the statistics of each row group of the file with metadata `footer` leave rows
    /// that the predicate may keep; `None` if the predicate cannot be adapted to the file or
    /// prunes nothing by statistics.
    fn row_groups_kept(&self, footer: &ParquetMetaData) -> Option<Vec<bool>> {
        let (predicate, file) = self.adapted(footer)?;
        let pruning = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(&file))
            .try_build(predicate)
            .ok()?;
        if pruning.always_true() {
            return None;
        }
        let metrics = ParquetFileMetrics::new(0, "parts", &ExecutionPlanMetricsSet::new());
        let mut filter =
            RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(footer.num_row_groups()));
        filter.prune_by_statistics_with_metadata(&file, footer, &pruning, &metrics);
        let plan = filter.build();
        Some(
            (0..footer.num_row_groups())
                .map(|group| plan.should_scan(group))
                .collect(),
        )
    }

    /// The predicate adapted to the file with metadata `footer`, and the schema the file is read
    /// as; `None` if it cannot be adapted.
    fn adapted(&self, footer: &ParquetMetaData) -> Option<(Arc<dyn PhysicalExpr>, SchemaRef)> {
        let metadata = footer.file_metadata();
        let mut file =
            parquet_to_arrow_schema(metadata.schema_descr(), metadata.key_value_metadata()).ok()?;
        if let Some(coerced) = apply_file_schema_type_coercions(&self.schema, &file) {
            file = coerced;
        }
        let file = Arc::new(file);
        let adapter = self
            .adapter
            .create(Arc::clone(&self.schema), Arc::clone(&file))
            .ok()?;
        let predicate = PhysicalExprSimplifier::new(&file)
            .simplify(adapter.rewrite(Arc::clone(&self.predicate)).ok()?)
            .ok()?;
        Some((predicate, file))
    }
}

/// The rows of each row group of a file with metadata `footer` that `predicate` keeps, which is
/// the scan's as [`FilePages::adapted`] to the file and its schema `file`, as the file's page index
/// tells; `None` for a row group it keeps whole.
///
/// Unless the files prune their pages as planned (see [`files_prune_as_planned`]), this only
/// places the parts' edges: each part prunes its pages again when it opens the file.
fn kept_rows(
    predicate: &Arc<dyn PhysicalExpr>,
    file: &SchemaRef,
    footer: &ParquetMetaData,
) -> Vec<Option<RowSelection>> {
    // It finds a column's chunk in the file's schema by the place of its name.
    let filter = PagePruningAccessPlanFilter::new(predicate, Arc::clone(file));
    let metrics = ParquetFileMetrics::new(0, "parts", &ExecutionPlanMetricsSet::new());
    let plan = filter.prune_plan_with_page_index(
        ParquetAccessPlan::new_all(footer.num_row_groups()),
        file,
        footer.file_metadata().schema_descr(),
        footer,
        &metrics,
    );
    plan.inner()
        .iter()
        .map(|access| match access {
            RowGroupAccess::Scan => None,
            RowGroupAccess::Skip => Some(RowSelection::from(vec![])),
            RowGroupAccess::Selection(selection) => Some(selection.clone()),
        })
        .collect()
}

/// The access plans of the parts of what `range` reads of a file with row groups `groups`, of
/// which the scan keeps `kept` rows (see [`kept_rows`]) and its widest column starts pages at the
/// rows `pages` (see [`page_starts`]); parts that would read nothing are left out.
///
/// Of the rows of the row groups whose first page is in the range, in order, up to `parts` parts
/// read the slices of [`part_slices`]: the kept rows, and in one part the rows before and after
/// them, which it prunes when it opens the file. Where the pages of the column chunks are not
/// known, with which a reader reads some rows of a row group cheaply, one part reads the range
/// whole, unless re-reading whole column chunks is cheap (`rereads`) and no column repeats; see
/// [`slices_rows`]. If the
/// files prune their pages as `kept` does (`pruned`), the parts read the kept rows only, and none
/// the others. A part has at least `least` compressed bytes of its row groups.
fn part_plans(
    groups: &[RowGroupMetaData],
    range: Option<&FileRange>,
    parts: usize,
    kept: &[Option<RowSelection>],
    pages: &[Option<Vec<u128>>],
    pruned: bool,
    rereads: bool,
    least: u128,
) -> Vec<ParquetAccessPlan> {
    let plans = plans_of_slices(groups, range, parts, kept, pages, pruned, rereads, least);
    if !pruned {
        return plans;
    }
    plans
        .into_iter()
        .map(|plan| {
            let accesses = plan
                .into_inner()
                .into_iter()
                .zip(kept)
                .map(|(access, kept)| of_kept(access, kept.as_ref()))
                .collect();
            ParquetAccessPlan::new(accesses)
        })
        .collect()
}

/// What `access` reads of a row group of which the scan keeps `kept` rows (all if `None`).
fn of_kept(access: RowGroupAccess, kept: Option<&RowSelection>) -> RowGroupAccess {
    let Some(kept) = kept else {
        return access;
    };
    let selection = match access {
        RowGroupAccess::Skip => return RowGroupAccess::Skip,
        RowGroupAccess::Scan => kept.clone(),
        RowGroupAccess::Selection(selection) if kept.selects_any() => selection.intersection(kept),
        RowGroupAccess::Selection(_) => return RowGroupAccess::Skip,
    };
    if selection.selects_any() {
        RowGroupAccess::Selection(selection)
    } else {
        RowGroupAccess::Skip
    }
}

/// The access plans of the parts of [`part_plans`], before they take only the kept rows.
fn plans_of_slices(
    groups: &[RowGroupMetaData],
    range: Option<&FileRange>,
    parts: usize,
    kept: &[Option<RowSelection>],
    pages: &[Option<Vec<u128>>],
    pruned: bool,
    rereads: bool,
    least: u128,
) -> Vec<ParquetAccessPlan> {
    let read = row_groups_in(groups, range);
    let rows = |index: usize| u128::try_from(groups[index].num_rows()).unwrap_or(0);
    let total: u128 = read.iter().map(|&index| rows(index)).sum();
    if !slices_rows(groups, &read, pages, rereads) || total == 0 {
        let mut plan = vec![RowGroupAccess::Skip; groups.len()];
        for &index in &read {
            plan[index] = RowGroupAccess::Scan;
        }
        return vec![ParquetAccessPlan::new(plan)];
    }
    part_slices(groups, &read, parts, kept, pages, !pruned, least)
        .into_iter()
        .map(|slices| {
            let mut plan = vec![RowGroupAccess::Skip; groups.len()];
            let mut start = 0;
            for &index in &read {
                let count = rows(index);
                let within: Vec<(usize, usize)> = slices
                    .iter()
                    .filter_map(|slice| {
                        let (low, high) = (slice.start.max(start), slice.end.min(start + count));
                        (low < high).then(|| ((low - start) as usize, (high - start) as usize))
                    })
                    .collect();
                if let [(0, end)] = within[..]
                    && end as u128 == count
                {
                    plan[index] = RowGroupAccess::Scan;
                } else if !within.is_empty() {
                    plan[index] = RowGroupAccess::Selection(selection(&within, count as usize));
                }
                start += count;
            }
            ParquetAccessPlan::new(plan)
        })
        .collect()
}

/// The rows that each part reads of the rows of row groups `read` of `groups`, in order, as
/// ranges of their positions among those rows.
///
/// The `kept` rows (all of a row group that keeps `None`) are split in equal slices, as many as
/// they fill with the kept rows in `least` bytes and at most `parts`, each from the first
/// kept row of its share to the first of the next, so that no part reads past the kept rows.
/// Edges move to the nearest row of `pages` at which the row group's widest column starts a page,
/// so that the parts on its two sides do not both decode that page. A part beyond them reads the
/// rows before the first kept row and after the last, if any and if `outside`; the parts open the
/// file and prune its pages again, by the file's own schema, so that every row is read once
/// though the estimate differs. With none kept, or one part, one part reads all the rows.
fn part_slices(
    groups: &[RowGroupMetaData],
    read: &[usize],
    parts: usize,
    kept: &[Option<RowSelection>],
    pages: &[Option<Vec<u128>>],
    outside: bool,
    least: u128,
) -> Vec<Vec<Range<u128>>> {
    let rows = |index: usize| u128::try_from(groups[index].num_rows()).unwrap_or(0);
    let kept_in = |index: usize| match kept.get(index) {
        Some(Some(selection)) => selection.row_count() as u128,
        _ => rows(index),
    };
    let weights: Vec<u128> = read.iter().map(|&index| kept_in(index)).collect();
    let total: u128 = weights.iter().sum();
    let all: u128 = read.iter().map(|&index| rows(index)).sum();
    if total == 0 {
        let rows = 0..all;
        return vec![vec![rows]];
    }
    let bytes: u128 = read
        .iter()
        .zip(&weights)
        .map(|(&index, &weight)| {
            let size = u128::try_from(groups[index].compressed_size()).unwrap_or(0);
            size * weight / rows(index).max(1)
        })
        .sum();
    let grid = (total * least.max(1)).div_ceil(bytes.max(1)).max(1);
    // The row, of all the rows in order, of the `nth` kept row, and the row group it is in.
    let row_of = |nth: u128| {
        let (mut start, mut before) = (0, 0);
        for (&index, &weight) in read.iter().zip(&weights) {
            if nth < before + weight {
                let within = (nth - before) as usize;
                let position = match kept.get(index) {
                    Some(Some(selection)) if weight != rows(index) => {
                        kept_position(selection, within) as u128
                    }
                    _ => within as u128,
                };
                return start + position;
            }
            start += rows(index);
            before += weight;
        }
        all
    };
    // `row` moved to the nearest start of a page of its row group's widest column.
    let on_page = |row: u128| {
        let mut start = 0;
        for &index in read {
            let count = rows(index);
            if row < start + count {
                let within = row - start;
                let Some(Some(starts)) = pages.get(index) else {
                    return row;
                };
                if starts.is_empty() {
                    return row;
                }
                let nearest = starts
                    .iter()
                    .copied()
                    .chain([count])
                    .min_by_key(|&first| first.abs_diff(within))
                    .unwrap_or(within);
                return start + nearest;
            }
            start += count;
        }
        row
    };
    let (first, last) = (row_of(0), row_of(total - 1) + 1);
    if parts <= 1 {
        let rows = 0..all;
        return vec![vec![rows]];
    }
    // The part that prunes the rows outside the kept ones decodes none of them, so it takes
    // none of the cores that `parts` stand for.
    let slices = total.div_ceil(grid).clamp(1, parts as u128);
    let mut edges = vec![first];
    for slice in 1..slices {
        let edge = on_page(row_of(total * slice / slices)).clamp(first, last);
        if edge > edges[edges.len() - 1] {
            edges.push(edge);
        }
    }
    if last > edges[edges.len() - 1] {
        edges.push(last);
    }
    let mut parted: Vec<Vec<Range<u128>>> = edges
        .windows(2)
        .map(|pair| {
            let rows = pair[0]..pair[1];
            vec![rows]
        })
        .collect();
    let rest: Vec<Range<u128>> = [0..first, last..all]
        .into_iter()
        .filter(|range| outside && !range.is_empty())
        .collect();
    if !rest.is_empty() {
        parted.push(rest);
    }
    parted
}

/// The leaf columns of the file with metadata `footer` that `columns` (all, if `None`) name.
fn read_leaves(footer: &ParquetMetaData, columns: Option<&[String]>) -> Vec<usize> {
    let schema = footer.file_metadata().schema_descr();
    let read = |&leaf: &usize| {
        let name = schema.column(leaf).path().parts().first().cloned();
        columns.is_none_or(|columns| name.is_some_and(|name| columns.contains(&name)))
    };
    (0..schema.num_columns()).filter(read).collect()
}

/// For each row group of the file with metadata `footer`, the rows at which the pages of its
/// widest column of `leaves` start (none if that is not known); `None` for a row group in which the
/// pages of one of them are not known, neither from the file's offset index nor from an earlier read
/// of the column chunk, unless the chunk is so small that each part may read it whole.
fn page_starts(footer: &ParquetMetaData, leaves: &[usize]) -> Vec<Option<Vec<u128>>> {
    (0..footer.num_row_groups())
        .map(|index| {
            let group = footer.row_group(index);
            let size = |leaf: &usize| group.column(*leaf).compressed_size();
            let located = |leaf: &usize| {
                footer.offset_index(index, *leaf).is_some() || is_small(group.column(*leaf))
            };
            if !leaves.iter().all(located) {
                return None;
            }
            let widest = leaves.iter().copied().max_by_key(size)?;
            let Some(pages) = footer.offset_index(index, widest) else {
                return Some(vec![]);
            };
            Some(
                pages
                    .page_locations()
                    .iter()
                    .map(|page| u128::try_from(page.first_row_index).unwrap_or(0))
                    .collect(),
            )
        })
        .collect()
}

/// Whether the parts of its row group may each read all of `chunk`: see [`SMALL_CHUNK_BYTES`].
/// The pages of a repeated column do not tell which rows they hold.
fn is_small(chunk: &ColumnChunkMetaData) -> bool {
    chunk.compressed_size() <= SMALL_CHUNK_BYTES && chunk.column_descr().max_rep_level() == 0
}

/// The position in its row group of the `nth` row that `selection` selects.
fn kept_position(selection: &RowSelection, nth: usize) -> usize {
    let (mut position, mut selected) = (0, 0);
    for selector in selection.iter() {
        if !selector.skip {
            if nth < selected + selector.row_count {
                return position + nth - selected;
            }
            selected += selector.row_count;
        }
        position += selector.row_count;
    }
    position
}

/// The row groups of `groups` whose first page is in `range`, in order.
fn row_groups_in(groups: &[RowGroupMetaData], range: Option<&FileRange>) -> Vec<usize> {
    (0..groups.len())
        .filter(|&index| {
            groups[index].columns().first().is_some_and(|column| {
                let offset = column
                    .dictionary_page_offset()
                    .unwrap_or_else(|| column.data_page_offset());
                range.is_none_or(|range| range.contains(offset))
            })
        })
        .collect()
}

/// Whether parts may read slices of the rows of the row groups `read` of `groups`: where the pages
/// of the columns are known, by the file's offset index or by `pages` (see [`page_starts`]), a part
/// reads only those of its rows. Elsewhere, each part reads the column chunks whole, which
/// `rereads` says is cheap, as from a local disk, and skips the pages before its rows by their
/// headers, without decompressing them, where no column repeats: a page's values are then its rows.
fn slices_rows(
    groups: &[RowGroupMetaData],
    read: &[usize],
    pages: &[Option<Vec<u128>>],
    rereads: bool,
) -> bool {
    has_offset_indexes(groups, read)
        || read
            .iter()
            .all(|&index| pages.get(index).is_some_and(Option::is_some))
        || rereads
            && read.iter().all(|&index| {
                groups[index]
                    .columns()
                    .iter()
                    .all(|column| column.column_descr().max_rep_level() == 0)
            })
}

/// Whether every column chunk of the row groups `read` of `groups` has an offset index.
fn has_offset_indexes(groups: &[RowGroupMetaData], read: &[usize]) -> bool {
    read.iter().all(|&index| {
        groups[index]
            .columns()
            .iter()
            .all(|column| column.offset_index_offset().is_some())
    })
}

/// The rows of a row group of `count` rows in `ranges`, which are in order and apart.
fn selection(ranges: &[(usize, usize)], count: usize) -> RowSelection {
    let mut selectors = Vec::with_capacity(2 * ranges.len() + 1);
    let mut at = 0;
    for &(start, end) in ranges {
        if start > at {
            selectors.push(RowSelector::skip(start - at));
        }
        selectors.push(RowSelector::select(end - start));
        at = end;
    }
    if count > at {
        selectors.push(RowSelector::skip(count - at));
    }
    RowSelection::from(selectors)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests;
