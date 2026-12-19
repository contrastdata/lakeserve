//! Reads sorted files in their order, or in the reverse of it, for the limited sorts that the
//! order serves.
//!
//! A scan's files may each come with the ordering their rows are in (`PartitionedFile::ordering`):
//! the ordering a Parquet file's footer declares and its row groups' statistics confirm, for a
//! listing table's files and an Iceberg table's alike. The scan declares none of it: an ordered
//! scan keeps its files' order across its partitions, so it gives up the row-group balancing,
//! bucket grouping and distributed splitting that an unordered one gets, sorted above or not.
//!
//! [`DeclareFileOrdering`] declares the files' common ordering, or its reverse, for a scan below a
//! sort with a limit that it satisfies, with the files of each partition in the order their
//! bounds prove, so that the enforcement of sorting replaces the sort with a merge of the scan's
//! partitions that stops at the limit. Files that overlap are regrouped into chains of files that
//! do not, a partition each, if there are at most as many as the target partitions.
//! [`DropUnusedFileOrdering`] takes the ordering back from a scan whose rows a later exchange or
//! sort reorders anyway, and [`BufferFileOrdering`] lets the partitions of one whose order a merge
//! uses read ahead. [`ReverseFileOrdering`], after the pushdown of limits, reads the files of a
//! scan declared in the reverse of their order last to first, each file's row groups last to
//! first, and reverses each run of rows that comes out ([`ReverseRunsExec`]); a few rows it reads
//! in the fewest partitions it can.
//!
//! Only a limited sort: a merge reads the partitions of an ordered scan one after another, each
//! holding the keys after the last's, and an ordered scan runs on the coordinator of a cluster,
//! so a scan that the merge reads to its end runs on one process and nearly one thread, where an
//! unordered one and its sorts run on all of them. A limit stops the merge after the rows it
//! needs. Those are the first rows the scan reads when nothing filters the rows, or only a range
//! of the leading key does: the rows in the range follow one another in the files' order, and
//! the files and row groups outside it are pruned by their statistics. Any other filter leaves
//! the rows the limit needs anywhere in the files, and the scan may read them all: that costs a
//! cluster its parallelism, but not a single process, which reads the partitions of the merge
//! at once.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::stats::{Precision, is_known_empty};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, IsNotNullExpr, Literal};
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, LexRequirement, PhysicalExpr, PhysicalSortExpr,
    split_conjunction,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, ReplaceChildrenOptions,
    SortOrderPushdownResult,
};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file_groups::FileGroup;
use datafusion_datasource::file_scan_config::FileScanConfig;
use datafusion_datasource::source::{DataSource, DataSourceExec};
use lakeserve_common_datafusion::scan::FileBounds;
use lakeserve_physical_plan::reverse_runs::ReverseRunsExec;

/// Declares, for a Parquet scan below a sort with a limit, the ordering that its files' rows are
/// in, or its reverse, if that satisfies the sort and the files' bounds prove each partition
/// reads its files in it. Runs before the enforcement of distribution and sorting, which then
/// removes the sort.
///
/// DataFusion's `enable_sort_pushdown` turns it off.
#[derive(Debug, Default)]
pub struct DeclareFileOrdering {
    /// Whether the plan runs in one process, where a scan whose rows a filter selects may be
    /// read in order too: the merge reads the scan's partitions at once, which a cluster's
    /// coordinator does alone.
    single_process: bool,
}

impl DeclareFileOrdering {
    pub fn new(single_process: bool) -> Self {
        Self { single_process }
    }
}

impl PhysicalOptimizerRule for DeclareFileOrdering {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_sort_pushdown {
            return Ok(plan);
        }
        let scope = Scope {
            single_process: self.single_process,
            target_partitions: config.execution.target_partitions,
        };
        declare(plan, false, &scope).data()
    }

    fn name(&self) -> &str {
        "DeclareFileOrdering"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Where [`DeclareFileOrdering`] declares orderings.
struct Scope {
    /// See [`DeclareFileOrdering::single_process`].
    single_process: bool,
    /// The most partitions that a scan's files may be read in, as chains of files that do not
    /// overlap, when its own partitions' files do.
    target_partitions: usize,
}

/// `plan` with the orderings of the scans below its limited sorts declared. `limited` says that a
/// limit above `plan` reaches it, through operators that pass each row on: a sort below a `LIMIT`
/// in a subquery gets the limit as its fetch only when DataFusion pushes limits down, after the
/// enforcement of sorting.
fn declare(
    plan: Arc<dyn ExecutionPlan>,
    limited: bool,
    scope: &Scope,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(sort) = plan.downcast_ref::<SortExec>()
        && (limited || sort.fetch().is_some())
        && let Some(input) = ordered_input(
            sort.input(),
            &LexRequirement::from(sort.expr().clone()),
            scope,
        )?
    {
        return Ok(Transformed::yes(with_child(plan, input)?));
    }
    let limits =
        (plan.is::<GlobalLimitExec>() || plan.is::<LocalLimitExec>()) && plan.fetch().is_some();
    let passes_limit = limits
        || limited
            && (plan.is::<ProjectionExec>()
                || plan.is::<CooperativeExec>()
                || plan.is::<OutputRequirementExec>());
    plan.map_children(|child| declare(child, passes_limit, scope))
}

/// Takes back an ordering that [`DeclareFileOrdering`] declared from a scan whose rows a sort or
/// an exchange that does not keep their order reads, when the enforcement of distribution and
/// sorting kept the sort: the scan's order does nothing for the plan then, and would cost the
/// scan the parallelism of an unordered one.
#[derive(Debug, Default)]
pub struct DropUnusedFileOrdering;

impl PhysicalOptimizerRule for DropUnusedFileOrdering {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let reorders = if let Some(sort) = plan.downcast_ref::<SortExec>() {
                // A sort that its input's order starts does less work for it.
                let first = sort.expr().first().clone();
                !sort
                    .input()
                    .equivalence_properties()
                    .ordering_satisfy([first])?
            } else {
                plan.is::<RepartitionExec>() && plan.maintains_input_order() == [false]
            };
            if !reorders {
                return Ok(Transformed::no(plan));
            }
            let [input] = plan.children()[..] else {
                return Ok(Transformed::no(plan));
            };
            match unordered(input)? {
                Some(input) => Ok(Transformed::yes(with_child(plan, input)?)),
                None => Ok(Transformed::no(plan)),
            }
        })
        .data()
    }

    fn name(&self) -> &str {
        "DropUnusedFileOrdering"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Buffers the partitions of a scan whose ordering [`DeclareFileOrdering`] declared and that a
/// merge reads, up to DataFusion's `sort_pushdown_buffer_capacity` bytes each, as DataFusion's
/// sort pushdown does where it removes a sort below a merge: the merge reads the first partition
/// while the others read ahead, as their sorts would have. Runs after limits are pushed down, and
/// buffers only a scan that the merge's limit reached: each partition then buffers at most the
/// rows that the sort it replaces held.
#[derive(Debug, Default)]
pub struct BufferFileOrdering;

impl PhysicalOptimizerRule for BufferFileOrdering {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let capacity = config.execution.sort_pushdown_buffer_capacity;
        plan.transform_up(|plan| {
            let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() else {
                return Ok(Transformed::no(plan));
            };
            let input = merge.input();
            let limited = merge.fetch().is_some()
                && (declared_scan(input, &mut vec![])
                    .is_some_and(|(_, scan, _)| scan.limit.is_some())
                    || reads_limited_runs(input));
            if !limited || input.output_partitioning().partition_count() < 2 {
                return Ok(Transformed::no(plan));
            }
            let buffered = Arc::new(BufferExec::new(Arc::clone(input), capacity));
            Ok(Transformed::yes(with_child(plan, buffered)?))
        })
        .data()
    }

    fn name(&self) -> &str {
        "BufferFileOrdering"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether `plan` passes on the rows of a [`ReverseRunsExec`] with a fetch, which reads a scan
/// backwards for [`ReverseFileOrdering`].
fn reads_limited_runs(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut plan = plan;
    while passes_order(plan) {
        let [input] = plan.children()[..] else {
            return false;
        };
        plan = input;
    }
    plan.downcast_ref::<ReverseRunsExec>()
        .is_some_and(|runs| runs.fetch().is_some())
}

/// Reads a scan that [`DeclareFileOrdering`] declared in the reverse of its files' ordering
/// backwards: each partition's files in the order the scan lists them, the reverse of theirs,
/// each file's row groups last to first, and a [`ReverseRunsExec`] that reverses each run of rows
/// in its files' order, with the scan's limit. Runs after every rule that may reorder, regroup or
/// limit the scan by the ordering it declares, up to the pushdown of limits, and before rules
/// that may push a projection into the scan that leaves out the keys it reverses the runs by.
///
/// A scan without a limit, whose runs of equal keys a [`ReverseRunsExec`] would hold in memory
/// however many rows they have, or whose source cannot read row groups in reverse, which no rule
/// makes so, is sorted in each partition instead.
#[derive(Debug, Default)]
pub struct ReverseFileOrdering;

impl PhysicalOptimizerRule for ReverseFileOrdering {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let Some(scan) = plan.downcast_ref::<DataSourceExec>() else {
                return Ok(Transformed::no(plan));
            };
            let Some(config) = scan.data_source().downcast_ref::<FileScanConfig>() else {
                return Ok(Transformed::no(plan));
            };
            if config.output_ordering.is_empty() {
                return Ok(Transformed::no(plan));
            }
            match declared(config) {
                Some(Direction::Reverse) => {}
                Some(Direction::Forward) => return Ok(Transformed::no(plan)),
                // A scan with files marked to read backwards and others not, which no rule
                // makes: it declares an ordering that it reads none of its files in.
                None if marked_reverse(config) => {
                    return internal_err!(
                        "a scan declares the reverse of its files' order for only some of them"
                    );
                }
                None => return Ok(Transformed::no(plan)),
            }
            let ordering = plan.output_ordering().cloned();
            let mut read = config.clone();
            read.output_ordering.clear();
            read.preserve_order = true;
            read.limit = None;
            let reversed = config
                .file_source
                .downcast_ref::<ParquetSource>()
                .filter(|source| {
                    source.sort_order_for_reorder().is_none() && !source.reverse_row_groups()
                })
                .map(|source| source.clone().with_reverse_row_groups(true));
            let Some(ordering) = ordering else {
                // The scan returns none of the keys, which its declaration projected: no plan
                // above it reads their order, but a limit of the scan would keep the wrong rows.
                if config.limit.is_some() {
                    return internal_err!(
                        "a scan declared in the reverse of its files' order returns none of its keys"
                    );
                }
                read.preserve_order = false;
                return Ok(Transformed::yes(Arc::new(
                    scan.clone().with_data_source(Arc::new(read)),
                )));
            };
            // Without a limit a run of equal keys may hold any number of rows, which a sort
            // spills and a `ReverseRunsExec` does not.
            let plan: Arc<dyn ExecutionPlan> = match reversed.filter(|_| config.limit.is_some()) {
                Some(source) => {
                    read.file_source = Arc::new(source);
                    if config
                        .limit
                        .is_some_and(|rows| rows <= REVERSE_ROWS_IN_FEWEST_PARTITIONS)
                        && let Some(groups) = fewest_chains(config)
                    {
                        read.file_groups = groups;
                    }
                    let read = Arc::new(scan.clone().with_data_source(Arc::new(read)));
                    Arc::new(ReverseRunsExec::new(read, ordering, config.limit))
                }
                None => {
                    let read = Arc::new(scan.clone().with_data_source(Arc::new(read)));
                    Arc::new(
                        SortExec::new(ordering, read)
                            .with_preserve_partitioning(true)
                            .with_fetch(config.limit),
                    )
                }
            };
            Ok(Transformed::yes(plan))
        })
        .data()
    }

    fn name(&self) -> &str {
        "ReverseFileOrdering"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The most rows that a limit of a scan read backwards keeps for [`ReverseFileOrdering`] to read
/// its files in the fewest partitions it can (see [`fewest_chains`]). A partition read backwards
/// returns no row before it has read the first row group it reads to its end, and a merge waits
/// for a row of each partition: a few rows are read sooner from one row group than from one in
/// each partition. More rows are read in the scan's partitions at once, which a merge's buffers
/// read ahead.
const REVERSE_ROWS_IN_FEWEST_PARTITIONS: usize = 100_000;

/// The files of `config`, a scan that declares the reverse of its files' order, in the fewest
/// partitions that each read a chain of files that do not overlap, last to first, if that is fewer
/// than its partitions. The ranges of a file that follow one another, which the planning of
/// partitions splits a file into and reads backwards in turn, are read as one range.
fn fewest_chains(config: &FileScanConfig) -> Option<Vec<FileGroup>> {
    let ordering = config.output_ordering.first()?;
    let mut files = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .cloned()
        .collect::<Vec<_>>();
    files.sort_by(|a, b| {
        let start = |file: &PartitionedFile| file.range.as_ref().map(|range| range.start);
        (a.object_meta.location.as_ref(), start(a))
            .cmp(&(b.object_meta.location.as_ref(), start(b)))
    });
    let mut joined: Vec<PartitionedFile> = Vec::with_capacity(files.len());
    for file in files {
        if let Some(last) = joined.last_mut()
            && last.object_meta.location == file.object_meta.location
            && let (Some(before), Some(after)) = (last.range.as_mut(), file.range.as_ref())
            && before.end == after.start
        {
            before.end = after.end;
            continue;
        }
        joined.push(file);
    }
    let mut all = config.clone();
    all.file_groups = vec![FileGroup::new(joined)];
    let chains = FileScanConfig::split_groups_by_statistics(
        config.file_source.table_schema().table_schema(),
        &with_file_bounds(&all).file_groups,
        ordering,
    )
    .ok()?;
    if chains.len() >= config.file_groups.len() {
        return None;
    }
    let mut chained = all.clone();
    chained.file_groups = chains;
    Some(with_files_of(&chained, &all, Direction::Reverse)?.file_groups)
}

/// `plan` over `child` in place of its single input, with its properties recomputed: the child's
/// ordering is what changed.
fn with_child(
    plan: Arc<dyn ExecutionPlan>,
    child: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// Which way a scan whose ordering [`DeclareFileOrdering`] declared reads its files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    /// In their ordering.
    Forward,
    /// In its reverse.
    Reverse,
}

/// Marks the files of a scan whose ordering [`DeclareFileOrdering`] declared.
#[derive(Debug, Clone, Copy)]
struct DeclaredFileOrdering(Direction);

/// Which way [`DeclareFileOrdering`] declared the ordering of the scan of `config`, if it did.
fn declared(config: &FileScanConfig) -> Option<Direction> {
    let mut files = config.file_groups.iter().flat_map(FileGroup::iter);
    let DeclaredFileOrdering(direction) = *files.next()?.extensions.get()?;
    files
        .all(|file| {
            file.extensions
                .get::<DeclaredFileOrdering>()
                .is_some_and(|DeclaredFileOrdering(other)| *other == direction)
        })
        .then_some(direction)
}

/// Whether any file of the scan of `config` is marked to be read backwards.
fn marked_reverse(config: &FileScanConfig) -> bool {
    config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .any(|file| {
            file.extensions
                .get::<DeclaredFileOrdering>()
                .is_some_and(|DeclaredFileOrdering(direction)| *direction == Direction::Reverse)
        })
}

/// Whether a plan passes its single input's rows on in their order, so that a sort above it can
/// use the order of a scan below it.
fn passes_order(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<ProjectionExec>()
        || plan.is::<CooperativeExec>()
        || plan
            .downcast_ref::<FilterExec>()
            .is_some_and(|filter| filter.fetch().is_none())
}

/// The Parquet scan that `plan` passes on, through the plans of `path`, top first.
fn file_scan<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    path: &mut Vec<&'a Arc<dyn ExecutionPlan>>,
) -> Option<(&'a DataSourceExec, &'a FileScanConfig)> {
    let mut plan = plan;
    while passes_order(plan) {
        path.push(plan);
        let [input] = plan.children()[..] else {
            return None;
        };
        plan = input;
    }
    let scan = plan.downcast_ref::<DataSourceExec>()?;
    let config = scan.data_source().downcast_ref::<FileScanConfig>()?;
    config
        .file_source
        .downcast_ref::<ParquetSource>()
        .is_some()
        .then_some((scan, config))
}

/// `input` with its Parquet scan reading in the ordering of its files, or its reverse, if that
/// satisfies `required`; `None` if neither does, or the files' bounds do not prove that each of
/// the scan's partitions reads its files in it.
fn ordered_input(
    input: &Arc<dyn ExecutionPlan>,
    required: &LexRequirement,
    scope: &Scope,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut path = vec![];
    let Some((scan, config)) = file_scan(input, &mut path) else {
        return Ok(None);
    };
    // A scan that declares an order, keeps its files' order, applies a limit or promises a
    // partitioning is planned by what it declares.
    if !config.output_ordering.is_empty()
        || config.preserve_order
        || config.limit.is_some()
        || config.output_partitioning.is_some()
    {
        return Ok(None);
    }
    let filters = config
        .file_source
        .filter()
        .into_iter()
        .chain(
            path.iter()
                .filter_map(|node| node.downcast_ref::<FilterExec>())
                .map(|filter| Arc::clone(filter.predicate())),
        )
        .collect::<Vec<_>>();
    // A filter's rows are read in order only below the projections, if any, of the path, where
    // its columns are the scan's.
    let below_projections = path
        .iter()
        .skip_while(|node| !node.is::<FilterExec>())
        .all(|node| !node.is::<ProjectionExec>());
    let schema = config.file_source.table_schema().table_schema();
    let validation = with_file_bounds(config);
    for (direction, candidate) in candidate_orderings(config, required) {
        // A filter that selects a range of the leading key, or any filter in one process.
        let leading = candidate
            .first()
            .expr
            .downcast_ref::<Column>()
            .map(|column| schema.field(column.index()).name().as_str());
        let filtered = !filters.is_empty()
            && !(scope.single_process
                || below_projections
                    && leading.is_some_and(|leading| {
                        filters.iter().all(|filter| selects_range(filter, leading))
                    }));
        if filtered {
            continue;
        }
        // A scan read backwards needs the limit, which a filter that the scan does not apply
        // itself takes, to bound the runs it holds.
        if direction == Direction::Reverse
            && (path.iter().any(|node| node.is::<FilterExec>())
                || config
                    .file_source
                    .downcast_ref::<ParquetSource>()
                    .is_none_or(|source| {
                        source.sort_order_for_reorder().is_some() || source.reverse_row_groups()
                    }))
        {
            continue;
        }
        let mut declared = validation.clone();
        declared.output_ordering = vec![candidate.clone()];
        let Some(request) = scan_ordering(&declared, candidate.clone())? else {
            continue;
        };
        let ordered = match in_order(&declared, &request)? {
            Some(ordered) => ordered,
            // Files that overlap within a partition may form few chains of files that do not:
            // a partition for each chain, which the merge reads at once.
            None => match FileScanConfig::split_groups_by_statistics_with_target_partitions(
                schema,
                &declared.file_groups,
                &candidate,
                scope.target_partitions.max(1),
            ) {
                Ok(chains) if chains.len() <= scope.target_partitions => {
                    declared.file_groups = chains;
                    let Some(ordered) = in_order(&declared, &request)? else {
                        continue;
                    };
                    ordered
                }
                _ => continue,
            },
        };
        let Some(ordered) = with_files_of(&ordered, config, direction) else {
            continue;
        };
        let mut plan: Arc<dyn ExecutionPlan> =
            Arc::new(scan.clone().with_data_source(Arc::new(ordered)));
        for node in path.iter().rev() {
            plan = with_child(Arc::clone(*node), plan)?;
        }
        if plan
            .equivalence_properties()
            .ordering_satisfy_requirement(required.iter().cloned())?
        {
            return Ok(Some(plan));
        }
    }
    Ok(None)
}

/// `declared`, a scan that declares an ordering, with each partition's files in the order of
/// their bounds for `request`, its ordering of the columns that it outputs, if they then do not
/// overlap: DataFusion's sort pushdown keeps the ordering only then.
fn in_order(declared: &FileScanConfig, request: &LexOrdering) -> Result<Option<FileScanConfig>> {
    let SortOrderPushdownResult::Exact { inner } = declared.try_pushdown_sort(request)? else {
        return Ok(None);
    };
    Ok(inner
        .downcast_ref::<FileScanConfig>()
        .filter(|ordered| !ordered.output_ordering.is_empty())
        .cloned())
}

/// Whether `filter` holds only for a range of the values of the column `leading`: each of its
/// conjuncts compares the column with a literal (`=`, `<`, `<=`, `>`, `>=`) or tests it for
/// NULLs. The rows it holds for follow one another in an order of the column, and the files and
/// row groups outside the range are pruned by their statistics.
fn selects_range(filter: &Arc<dyn PhysicalExpr>, leading: &str) -> bool {
    let is_leading = |expr: &Arc<dyn PhysicalExpr>| {
        expr.downcast_ref::<Column>()
            .is_some_and(|column| column.name() == leading)
    };
    split_conjunction(filter).into_iter().all(|conjunct| {
        if let Some(binary) = conjunct.downcast_ref::<BinaryExpr>() {
            let compares = matches!(
                binary.op(),
                Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            );
            let literal = |expr: &Arc<dyn PhysicalExpr>| expr.is::<Literal>();
            compares
                && (is_leading(binary.left()) && literal(binary.right())
                    || literal(binary.left()) && is_leading(binary.right()))
        } else if let Some(not_null) = conjunct.downcast_ref::<IsNotNullExpr>() {
            is_leading(not_null.arg())
        } else {
            conjunct
                .downcast_ref::<Literal>()
                .is_some_and(|literal| literal.value() == &true.into())
        }
    })
}

/// The orderings to try to declare for the scan of `config`, longest first: the ordering its
/// files with rows all start with, its reverse, and their prefixes, each with the way the scan
/// reads its files for it.
///
/// Where a key's column holds no NULLs, the ordering holds with NULLs first or last, which a
/// writer's declaration does not tell from the sort's: the ordering is tried with them placed as
/// `required` places them at the same position, as a Spark sort places them by default, and as
/// declared.
fn candidate_orderings(
    config: &FileScanConfig,
    required: &LexRequirement,
) -> Vec<(Direction, LexOrdering)> {
    let files: Vec<&PartitionedFile> = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .filter(|file| !file.statistics.as_deref().is_some_and(is_known_empty))
        .collect();
    let Some((first, rest)) = files.split_first() else {
        return vec![];
    };
    let Some(ordering) = &first.ordering else {
        return vec![];
    };
    let mut common = ordering.to_vec();
    for file in rest {
        let Some(ordering) = &file.ordering else {
            return vec![];
        };
        let shared = common
            .iter()
            .zip(ordering.iter())
            .take_while(|(a, b)| a == b)
            .count();
        common.truncate(shared);
    }
    if common.is_empty() {
        return vec![];
    }

    let schema = config.file_source.table_schema().table_schema();
    let null_free = |key: &PhysicalSortExpr| {
        let Some(column) = key.expr.downcast_ref::<Column>() else {
            return false;
        };
        schema
            .fields()
            .get(column.index())
            .is_some_and(|field| !field.is_nullable())
            || files.iter().all(|file| {
                bounds(file)
                    .and_then(|statistics| statistics.column_statistics.get(column.index()))
                    .is_some_and(|column| column.null_count.get_value() == Some(&0))
            })
    };
    let mut candidates: Vec<(Direction, LexOrdering)> = vec![];
    for direction in [Direction::Forward, Direction::Reverse] {
        let keys = match direction {
            Direction::Forward => common.clone(),
            Direction::Reverse => common.iter().map(PhysicalSortExpr::reverse).collect(),
        };
        let placed = |nulls_first: &dyn Fn(usize, &PhysicalSortExpr) -> Option<bool>| {
            keys.iter()
                .enumerate()
                .map(|(index, key)| {
                    let mut key = key.clone();
                    if null_free(&key)
                        && let Some(nulls_first) = nulls_first(index, &key)
                    {
                        key.options.nulls_first = nulls_first;
                    }
                    key
                })
                .collect::<Vec<_>>()
        };
        let variants = [
            placed(&|index, key| {
                required
                    .get(index)
                    .and_then(|sort| sort.options)
                    .filter(|options| options.descending == key.options.descending)
                    .map(|options| options.nulls_first)
            }),
            placed(&|_, key| Some(!key.options.descending)),
            keys.clone(),
        ];
        for len in (1..=keys.len()).rev() {
            for variant in &variants {
                if let Some(candidate) = LexOrdering::new(variant[..len].iter().cloned())
                    && !candidates.iter().any(|(_, other)| *other == candidate)
                {
                    candidates.push((direction, candidate));
                }
            }
        }
    }
    candidates
}

/// The statistics of `file` that bound every row of it: Iceberg's file bounds, which hold
/// whatever precision the statistics claim, or else its statistics.
fn bounds(file: &PartitionedFile) -> Option<&datafusion::common::Statistics> {
    match file.extensions.get::<FileBounds>() {
        Some(FileBounds(statistics)) => Some(statistics),
        None => file.statistics.as_deref(),
    }
}

/// `config` with each file's statistics those that bound its rows (see [`bounds`]), for
/// DataFusion's sort pushdown to order and check the files by: Iceberg's counts of NULLs are
/// counts (deletes only remove rows), which its inexact statistics leave out.
fn with_file_bounds(config: &FileScanConfig) -> FileScanConfig {
    let mut config = config.clone();
    config.file_groups = std::mem::take(&mut config.file_groups)
        .into_iter()
        .map(|group| {
            let statistics = group.statistics().cloned();
            let files = group
                .into_inner()
                .into_iter()
                .map(|mut file| {
                    if let Some(FileBounds(bounds)) = file.extensions.get::<FileBounds>() {
                        let mut bounds = bounds.as_ref().clone();
                        for column in &mut bounds.column_statistics {
                            if let Precision::Inexact(nulls) = column.null_count {
                                column.null_count = Precision::Exact(nulls);
                            }
                        }
                        file.statistics = Some(Arc::new(bounds));
                    }
                    file
                })
                .collect();
            let group = FileGroup::new(files);
            match statistics {
                Some(statistics) => group.with_statistics(statistics),
                None => group,
            }
        })
        .collect();
    config
}

/// `ordered`, a scan of the files of `config` in the groups and order that DataFusion's sort
/// pushdown put them in, with the files of `config` in their places, marked as the files of a
/// scan whose ordering [`DeclareFileOrdering`] declared to read them `direction`.
fn with_files_of(
    ordered: &FileScanConfig,
    config: &FileScanConfig,
    direction: Direction,
) -> Option<FileScanConfig> {
    let key = |file: &PartitionedFile| {
        (
            file.object_meta.location.clone(),
            file.range.as_ref().map(|range| (range.start, range.end)),
        )
    };
    let mut files: HashMap<_, &PartitionedFile> = config
        .file_groups
        .iter()
        .flat_map(FileGroup::iter)
        .map(|file| (key(file), file))
        .collect();
    let mut ordered = ordered.clone();
    let mut groups = Vec::with_capacity(ordered.file_groups.len());
    for group in std::mem::take(&mut ordered.file_groups) {
        let statistics = group.statistics().cloned();
        let files = group
            .iter()
            .map(|file| {
                let mut file = files.remove(&key(file))?.clone();
                with_exact_zero_nulls(&mut file);
                file.extensions.insert(DeclaredFileOrdering(direction));
                Some(file)
            })
            .collect::<Option<Vec<_>>>()?;
        let group = FileGroup::new(files);
        groups.push(match statistics {
            Some(statistics) => group.with_statistics(statistics),
            None => group,
        });
    }
    files.is_empty().then_some(())?;
    ordered.file_groups = groups;
    Some(ordered)
}

/// `file` with an exact count of NULLs of 0 for each column that its bounds (see [`bounds`]) count
/// none in, which a count of its rows' NULLs that deletes may lower is exactly. The scan checks its
/// ordering against its files' statistics, which take a column that may hold NULLs to hold some.
fn with_exact_zero_nulls(file: &mut PartitionedFile) {
    let (Some(FileBounds(bounds)), Some(statistics)) = (
        file.extensions.get::<FileBounds>(),
        file.statistics.as_deref(),
    ) else {
        return;
    };
    let mut exact = statistics.clone();
    let mut changed = false;
    for (column, bound) in exact
        .column_statistics
        .iter_mut()
        .zip(&bounds.column_statistics)
    {
        if bound.null_count.get_value() == Some(&0) && column.null_count != Precision::Exact(0) {
            column.null_count = Precision::Exact(0);
            changed = true;
        }
    }
    if changed {
        file.statistics = Some(Arc::new(exact));
    }
}

/// `ordering`, an ordering of the table's columns, as an ordering of the columns that the scan of
/// `config` outputs, as `FileScanConfig::eq_properties` projects it.
fn scan_ordering(config: &FileScanConfig, ordering: LexOrdering) -> Result<Option<LexOrdering>> {
    let schema = config.file_source.table_schema().table_schema();
    let mut properties = EquivalenceProperties::new_with_orderings(Arc::clone(schema), [ordering]);
    if let Some(projection) = config.file_source.projection() {
        let output = projection.project_schema(schema)?;
        let mapping = projection.projection_mapping(schema)?;
        properties = properties.project(&mapping, Arc::new(output));
    }
    Ok(properties.output_ordering())
}

/// The Parquet scan that `plan` passes on, through the plans of `path`, top first, if
/// [`DeclareFileOrdering`] declared its ordering, with the way it reads its files.
fn declared_scan<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    path: &mut Vec<&'a Arc<dyn ExecutionPlan>>,
) -> Option<(&'a DataSourceExec, &'a FileScanConfig, Direction)> {
    let (scan, config) = file_scan(plan, path)?;
    if config.output_ordering.is_empty() {
        return None;
    }
    let direction = declared(config)?;
    Some((scan, config, direction))
}

/// `plan` without the ordering that [`DeclareFileOrdering`] declared for the Parquet scan it
/// passes on; `None` if it passes on no such scan.
fn unordered(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut path = vec![];
    let Some((scan, config, _)) = declared_scan(plan, &mut path) else {
        return Ok(None);
    };
    let mut config = config.clone();
    config.output_ordering.clear();
    let mut plan: Arc<dyn ExecutionPlan> =
        Arc::new(scan.clone().with_data_source(Arc::new(config)));
    for node in path.iter().rev() {
        plan = with_child(Arc::clone(*node), plan)?;
    }
    Ok(Some(plan))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::Partitioning;
    use datafusion_datasource::FileRange;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]))
    }

    fn ascending(nulls_first: bool) -> LexOrdering {
        LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("k", 0)),
            SortOptions {
                descending: false,
                nulls_first,
            },
        )])
        .unwrap()
    }

    /// A file of keys `min..=max`, none NULL, sorted ascending with NULLs last.
    fn file(name: &str, min: i64, max: i64) -> PartitionedFile {
        let statistics = Statistics {
            num_rows: Precision::Exact(usize::try_from(max - min + 1).unwrap()),
            total_byte_size: Precision::Absent,
            column_statistics: vec![ColumnStatistics {
                null_count: Precision::Exact(0),
                min_value: Precision::Exact(ScalarValue::from(min)),
                max_value: Precision::Exact(ScalarValue::from(max)),
                ..Default::default()
            }],
        };
        PartitionedFile::new(name, 100)
            .with_statistics(Arc::new(statistics))
            .with_ordering(Some(ascending(false)))
    }

    fn scan(groups: Vec<Vec<PartitionedFile>>) -> Arc<dyn ExecutionPlan> {
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema())),
        )
        .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
        .build();
        DataSourceExec::from_data_source(config)
    }

    /// A sort, limited as a `LIMIT` limits it, of `input`.
    fn sort(input: Arc<dyn ExecutionPlan>, nulls_first: bool) -> Arc<dyn ExecutionPlan> {
        Arc::new(SortExec::new(ascending(nulls_first), input).with_fetch(Some(10)))
    }

    /// The scan below `plan`'s unary operators.
    fn scan_of(plan: &Arc<dyn ExecutionPlan>) -> FileScanConfig {
        let mut plan = Arc::clone(plan);
        while let [input] = plan.children()[..] {
            plan = Arc::clone(input);
        }
        plan.downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .unwrap()
            .clone()
    }

    /// Options with 4 target partitions, whatever the machine.
    fn options() -> ConfigOptions {
        let mut options = ConfigOptions::default();
        options.execution.target_partitions = 4;
        options
    }

    fn declare(plan: Arc<dyn ExecutionPlan>) -> FileScanConfig {
        let plan = DeclareFileOrdering::default()
            .optimize(plan, &options())
            .unwrap();
        scan_of(&plan)
    }

    #[test]
    fn declares_the_files_order_for_a_sort_it_satisfies() {
        // Spark's NULLs-first sort over keys that hold no NULLs.
        let config = declare(sort(
            scan(vec![vec![file("a", 0, 9), file("b", 10, 19)]]),
            true,
        ));
        assert_eq!(config.output_ordering, vec![ascending(true)]);
        // Files listed out of order are read in their statistics' order.
        let config = declare(sort(
            scan(vec![vec![file("b", 10, 19), file("a", 0, 9)]]),
            false,
        ));
        assert_eq!(config.output_ordering, vec![ascending(false)]);
        let files = config.file_groups[0]
            .iter()
            .map(|file| file.object_meta.location.to_string())
            .collect::<Vec<_>>();
        assert_eq!(files, ["a", "b"]);
    }

    #[test]
    fn reads_overlapping_files_as_chains_of_files_that_do_not_overlap() {
        let files = vec![
            file("a", 0, 10),
            file("b", 5, 19),
            file("c", 11, 30),
            file("d", 20, 40),
            file("e", 31, 50),
        ];
        let config = declare(sort(scan(vec![files]), false));
        assert_eq!(config.output_ordering, vec![ascending(false)]);
        assert!(config.file_groups.len() <= 4);
        let mut read = names(&config).concat();
        read.sort();
        assert_eq!(read, ["a", "b", "c", "d", "e"]);
        for group in &config.file_groups {
            for pair in group.files().windows(2) {
                let max = &pair[0].statistics.as_deref().unwrap().column_statistics[0].max_value;
                let min = &pair[1].statistics.as_deref().unwrap().column_statistics[0].min_value;
                assert!(max.get_value().unwrap() < min.get_value().unwrap());
            }
        }
        // And in reverse.
        let files = vec![file("a", 0, 10), file("b", 5, 19), file("c", 11, 30)];
        let config = declare(Arc::new(
            SortExec::new(descending(false), scan(vec![files])).with_fetch(Some(10)),
        ));
        assert_eq!(config.output_ordering, vec![descending(false)]);
    }

    #[test]
    fn reads_backwards_only_where_the_limit_reaches_the_scan() {
        // A filter that the scan does not apply itself takes the limit: the reverse order, which
        // needs it, is not declared, even in one process.
        let plan = Arc::new(
            SortExec::new(descending(false), filtered(compare(Operator::Gt, 3)))
                .with_fetch(Some(10)),
        );
        let plan = DeclareFileOrdering::new(true)
            .optimize(plan, &options())
            .unwrap();
        assert!(scan_of(&plan).output_ordering.is_empty());

        // A merge with a limit buffers the partitions of a scan read backwards, as forwards.
        let rows = REVERSE_ROWS_IN_FEWEST_PARTITIONS + 1;
        let declared = declare(Arc::new(
            SortExec::new(
                descending(false),
                scan(vec![vec![file("a", 0, 9)], vec![file("b", 10, 19)]]),
            )
            .with_fetch(Some(rows)),
        ));
        assert_eq!(declared.file_groups.len(), 2);
        let mut limited = declared.clone();
        limited.limit = Some(rows);
        let runs = ReverseFileOrdering
            .optimize(
                DataSourceExec::from_data_source(limited),
                &ConfigOptions::default(),
            )
            .unwrap();
        assert!(runs.is::<ReverseRunsExec>());
        let merge: Arc<dyn ExecutionPlan> =
            Arc::new(SortPreservingMergeExec::new(descending(false), runs).with_fetch(Some(rows)));
        let buffered = BufferFileOrdering
            .optimize(merge, &ConfigOptions::default())
            .unwrap();
        assert!(buffered.children()[0].is::<BufferExec>());

        // A scan that declares the reverse order with files of which only some are marked for
        // it fails rather than read the others forwards.
        let mut mixed = declared;
        let mut files = mixed.file_groups[1].files().to_vec();
        files.push(file("c", 20, 29));
        mixed.file_groups[1] = FileGroup::new(files);
        assert!(
            ReverseFileOrdering
                .optimize(
                    DataSourceExec::from_data_source(mixed),
                    &ConfigOptions::default()
                )
                .is_err()
        );
    }

    #[test]
    fn declares_nothing_it_cannot_prove() {
        // Files that overlap one another more than the target partitions read at once.
        let overlapping = ["a", "b", "c", "d", "e"].map(|name| file(name, 0, 10));
        let config = declare(sort(scan(vec![overlapping.to_vec()]), false));
        assert!(config.output_ordering.is_empty());
        // A file of no ordering.
        let mut unordered = file("b", 10, 19);
        unordered.ordering = None;
        let config = declare(sort(scan(vec![vec![file("a", 0, 9), unordered]]), false));
        assert!(config.output_ordering.is_empty());
        // NULLs first where the files place NULLs last and may hold some.
        let mut nulls = file("b", 10, 19);
        let mut statistics = nulls.statistics.as_deref().unwrap().clone();
        statistics.column_statistics[0].null_count = Precision::Exact(1);
        nulls.statistics = Some(Arc::new(statistics));
        let config = declare(sort(scan(vec![vec![file("a", 0, 9), nulls]]), true));
        assert!(config.output_ordering.is_empty());
        // No sort above the scan.
        let config = declare(scan(vec![vec![file("a", 0, 9)]]));
        assert!(config.output_ordering.is_empty());
        // Rows that a filter of other values than a range selects, which the limit may need from
        // anywhere in the files.
        let filtered = FilterExec::try_new(
            Arc::new(BinaryExpr::new(
                compare(Operator::Gt, 5),
                Operator::Or,
                compare(Operator::Lt, 2),
            )),
            scan(vec![vec![file("a", 0, 9), file("b", 10, 19)]]),
        )
        .unwrap();
        let config = declare(sort(Arc::new(filtered), false));
        assert!(config.output_ordering.is_empty());
        // A sort without a limit, which reads every row.
        let unlimited: Arc<dyn ExecutionPlan> = Arc::new(SortExec::new(
            ascending(false),
            scan(vec![vec![file("a", 0, 9), file("b", 10, 19)]]),
        ));
        assert!(declare(Arc::clone(&unlimited)).output_ordering.is_empty());
        // Unless a limit reaches it through operators that pass each row on, as from a
        // subquery's `LIMIT` before DataFusion pushes the limit into the sort.
        let required = OutputRequirementExec::new(
            Arc::clone(&unlimited),
            None,
            datafusion::physical_plan::Distribution::SinglePartition,
            None,
        );
        let projected = ProjectionExec::try_new(
            vec![(Arc::new(Column::new("k", 0)) as _, "key".to_string())],
            Arc::new(required),
        )
        .unwrap();
        let limited = Arc::new(GlobalLimitExec::new(Arc::new(projected), 0, Some(10)));
        assert!(!declare(limited).output_ordering.is_empty());
        // But not through an operator that changes the rows.
        let filtered = FilterExec::try_new(
            Arc::new(datafusion::physical_expr::expressions::Literal::new(
                ScalarValue::Boolean(Some(true)),
            )),
            unlimited,
        )
        .unwrap();
        let limited = Arc::new(GlobalLimitExec::new(Arc::new(filtered), 0, Some(10)));
        assert!(declare(limited).output_ordering.is_empty());
    }

    #[test]
    fn an_order_that_an_exchange_drops_is_taken_back() {
        let ordered = declare(sort(
            scan(vec![vec![file("a", 0, 9)], vec![file("b", 10, 19)]]),
            false,
        ));
        assert!(!ordered.output_ordering.is_empty());
        let exchange = |config: FileScanConfig| {
            Arc::new(
                RepartitionExec::try_new(
                    DataSourceExec::from_data_source(config),
                    Partitioning::RoundRobinBatch(4),
                )
                .unwrap(),
            ) as Arc<dyn ExecutionPlan>
        };
        let plan = DropUnusedFileOrdering
            .optimize(
                sort(exchange(ordered.clone()), false),
                &ConfigOptions::default(),
            )
            .unwrap();
        assert!(scan_of(&plan).output_ordering.is_empty());

        // A declared ordering stays.
        let mut declared = scan_of(&scan(vec![vec![file("a", 0, 9)], vec![file("b", 10, 19)]]));
        declared.output_ordering = vec![ascending(false)];
        let plan = DropUnusedFileOrdering
            .optimize(sort(exchange(declared), false), &ConfigOptions::default())
            .unwrap();
        assert!(!scan_of(&plan).output_ordering.is_empty());

        // So does one that a merge of the scan's partitions uses.
        let merge = |config: FileScanConfig, fetch: Option<usize>| {
            Arc::new(
                SortPreservingMergeExec::new(
                    ascending(false),
                    DataSourceExec::from_data_source(config),
                )
                .with_fetch(fetch),
            ) as Arc<dyn ExecutionPlan>
        };
        let plan = DropUnusedFileOrdering
            .optimize(merge(ordered.clone(), None), &ConfigOptions::default())
            .unwrap();
        assert!(!scan_of(&plan).output_ordering.is_empty());
    }

    #[test]
    fn a_merge_buffers_the_partitions_of_an_ordered_scan_that_its_limit_reaches() {
        let ordered = declare(sort(
            scan(vec![vec![file("a", 0, 9)], vec![file("b", 10, 19)]]),
            false,
        ));
        let merge = |config: FileScanConfig, fetch: Option<usize>| {
            Arc::new(
                SortPreservingMergeExec::new(
                    ascending(false),
                    DataSourceExec::from_data_source(config),
                )
                .with_fetch(fetch),
            ) as Arc<dyn ExecutionPlan>
        };
        let buffer = |plan| {
            BufferFileOrdering
                .optimize(plan, &ConfigOptions::default())
                .unwrap()
        };
        let mut limited = ordered.clone();
        limited.limit = Some(10);
        let plan = buffer(merge(limited.clone(), Some(10)));
        assert!(plan.children()[0].is::<BufferExec>());
        // Once.
        let again = buffer(Arc::clone(&plan));
        assert!(Arc::ptr_eq(&plan, &again));

        // Not a scan that the limit did not reach, whose partitions would read ahead without one.
        assert!(!buffer(merge(ordered.clone(), Some(10))).children()[0].is::<BufferExec>());
        assert!(!buffer(merge(ordered, None)).children()[0].is::<BufferExec>());
        // Nor one whose ordering the files did not prove.
        let mut declared = scan_of(&scan(vec![vec![file("a", 0, 9)], vec![file("b", 10, 19)]]));
        declared.output_ordering = vec![ascending(false)];
        declared.limit = Some(10);
        assert!(!buffer(merge(declared, Some(10))).children()[0].is::<BufferExec>());
    }

    fn descending(nulls_first: bool) -> LexOrdering {
        LexOrdering::new([PhysicalSortExpr::new(
            Arc::new(Column::new("k", 0)),
            SortOptions {
                descending: true,
                nulls_first,
            },
        )])
        .unwrap()
    }

    fn names(config: &FileScanConfig) -> Vec<Vec<String>> {
        config
            .file_groups
            .iter()
            .map(|group| {
                group
                    .iter()
                    .map(|file| file.object_meta.location.to_string())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn declares_the_reverse_of_the_files_order_for_a_descending_sort() {
        // Spark's `ORDER BY k DESC` places NULLs last, of keys that hold none.
        let plan = Arc::new(
            SortExec::new(
                descending(false),
                scan(vec![
                    vec![file("a", 0, 9), file("b", 10, 19)],
                    vec![file("d", 30, 39), file("c", 20, 29)],
                ]),
            )
            .with_fetch(Some(10)),
        );
        let config = declare(plan);
        assert_eq!(config.output_ordering, vec![descending(false)]);
        // Each partition lists its files last to first.
        assert_eq!(names(&config), [["b", "a"], ["d", "c"]]);
        assert_eq!(declared(&config), Some(Direction::Reverse));

        // Not of files that may hold NULLs, which they place last, and a descending sort first.
        let mut nulls = file("b", 10, 19);
        let mut statistics = nulls.statistics.as_deref().unwrap().clone();
        statistics.column_statistics[0].null_count = Precision::Exact(1);
        nulls.statistics = Some(Arc::new(statistics));
        let plan = Arc::new(
            SortExec::new(descending(false), scan(vec![vec![file("a", 0, 9), nulls]]))
                .with_fetch(Some(10)),
        );
        assert!(declare(plan).output_ordering.is_empty());
    }

    #[test]
    fn reads_a_scan_declared_in_reverse_backwards() {
        let plan = Arc::new(
            SortExec::new(
                descending(false),
                scan(vec![vec![file("a", 0, 9), file("b", 10, 19)]]),
            )
            .with_fetch(Some(10)),
        );
        let plan = DeclareFileOrdering::default()
            .optimize(plan, &ConfigOptions::default())
            .unwrap();
        // As the enforcement of sorting and the limit pushdown leave it.
        let mut limited = scan_of(&plan);
        // Without a limit, a sort in each partition reads it.
        let unlimited: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(limited.clone());
        let sorted = ReverseFileOrdering
            .optimize(unlimited, &ConfigOptions::default())
            .unwrap();
        let per_partition = sorted.downcast_ref::<SortExec>().unwrap();
        assert!(per_partition.preserve_partitioning());
        assert_eq!(per_partition.expr(), &descending(false));
        assert!(
            !scan_of(&sorted)
                .file_source
                .downcast_ref::<ParquetSource>()
                .unwrap()
                .reverse_row_groups()
        );
        limited.limit = Some(10);
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(limited);
        let reversed = ReverseFileOrdering
            .optimize(Arc::clone(&plan), &ConfigOptions::default())
            .unwrap();
        let runs = reversed.downcast_ref::<ReverseRunsExec>().unwrap();
        assert_eq!(runs.fetch(), Some(10));
        assert_eq!(runs.ordering(), &descending(false));
        assert_eq!(reversed.output_ordering(), Some(&descending(false)));
        let read = scan_of(&reversed);
        assert!(read.output_ordering.is_empty());
        assert!(read.preserve_order);
        assert_eq!(read.limit, None);
        assert_eq!(names(&read), [["b", "a"]]);
        let source = read.file_source.downcast_ref::<ParquetSource>().unwrap();
        assert!(source.reverse_row_groups());
        assert!(source.sort_order_for_reorder().is_none());

        // A scan that reads in its files' order stays as it is.
        let forward = declare(sort(
            scan(vec![vec![file("a", 0, 9), file("b", 10, 19)]]),
            false,
        ));
        let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(forward);
        let same = ReverseFileOrdering
            .optimize(Arc::clone(&plan), &ConfigOptions::default())
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &same));
    }

    #[test]
    fn reads_a_few_rows_backwards_in_the_fewest_partitions() {
        let declared_scan = declare(Arc::new(
            SortExec::new(
                descending(false),
                scan(vec![
                    vec![file("a", 0, 9), file("b", 10, 19)],
                    vec![file("c", 20, 29), file("d", 30, 39)],
                ]),
            )
            .with_fetch(Some(10)),
        ));
        assert_eq!(names(&declared_scan), [["b", "a"], ["d", "c"]]);
        let (b, a) = (
            &declared_scan.file_groups[0][0],
            &declared_scan.file_groups[0][1],
        );
        let (d, c) = (
            &declared_scan.file_groups[1][0],
            &declared_scan.file_groups[1][1],
        );
        let range = |file: &PartitionedFile, start: i64, end: i64| {
            let mut file = file.clone();
            file.range = Some(FileRange { start, end });
            file
        };
        // As the planning of partitions balances the scan, by ranges of files that follow one
        // another in each partition.
        let mut balanced = declared_scan.clone();
        balanced.file_groups = vec![
            FileGroup::new(vec![range(b, 50, 100)]),
            FileGroup::new(vec![range(b, 0, 50), a.clone()]),
            FileGroup::new(vec![range(d, 60, 100)]),
            FileGroup::new(vec![range(d, 0, 60), c.clone()]),
        ];
        let read = |rows: usize| {
            let mut limited = balanced.clone();
            limited.limit = Some(rows);
            let plan = ReverseFileOrdering
                .optimize(
                    DataSourceExec::from_data_source(limited),
                    &ConfigOptions::default(),
                )
                .unwrap();
            assert!(plan.is::<ReverseRunsExec>());
            scan_of(&plan)
        };
        // A few rows are read in one partition, which reads the ranges of a file as one.
        let few = read(10);
        assert_eq!(names(&few), [["d", "c", "b", "a"]]);
        let ranges = few.file_groups[0]
            .iter()
            .map(|file| file.range.as_ref().map(|range| (range.start, range.end)))
            .collect::<Vec<_>>();
        assert_eq!(ranges, [Some((0, 100)), None, Some((0, 100)), None]);
        assert_eq!(declared(&few), Some(Direction::Reverse));
        // More are read in the scan's partitions.
        let many = read(REVERSE_ROWS_IN_FEWEST_PARTITIONS + 1);
        assert_eq!(names(&many), names(&balanced));

        // Files that overlap are read in as many partitions as chains of files that do not.
        let mut overlapping = declared_scan.clone();
        let mut e = file("e", 5, 25);
        e.extensions = a.extensions.clone();
        overlapping.file_groups = vec![
            FileGroup::new(vec![d.clone()]),
            FileGroup::new(vec![c.clone()]),
            FileGroup::new(vec![b.clone()]),
            FileGroup::new(vec![a.clone()]),
            FileGroup::new(vec![e]),
        ];
        overlapping.limit = Some(10);
        let plan = ReverseFileOrdering
            .optimize(
                DataSourceExec::from_data_source(overlapping),
                &ConfigOptions::default(),
            )
            .unwrap();
        let chains = names(&scan_of(&plan));
        assert_eq!(chains.len(), 2, "{chains:?}");
        assert!(chains.contains(&vec!["d".to_string(), "c".into(), "b".into(), "a".into()]));
    }

    fn filtered(predicate: Arc<dyn PhysicalExpr>) -> Arc<dyn ExecutionPlan> {
        Arc::new(
            FilterExec::try_new(
                predicate,
                scan(vec![vec![file("a", 0, 9), file("b", 10, 19)]]),
            )
            .unwrap(),
        )
    }

    fn compare(op: Operator, value: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("k", 0)),
            op,
            Arc::new(Literal::new(ScalarValue::from(value))),
        ))
    }

    #[test]
    fn a_range_of_the_leading_key_keeps_the_rows_in_order() {
        let range = Arc::new(BinaryExpr::new(
            compare(Operator::GtEq, 5),
            Operator::And,
            compare(Operator::Lt, 15),
        ));
        assert!(
            !declare(sort(filtered(range), false))
                .output_ordering
                .is_empty()
        );
        // A filter of other values may need rows from anywhere in the files.
        let other = Arc::new(BinaryExpr::new(
            compare(Operator::Gt, 5),
            Operator::Or,
            compare(Operator::Lt, 2),
        ));
        assert!(
            declare(sort(filtered(Arc::clone(&other) as _), false))
                .output_ordering
                .is_empty()
        );
        // Which one process reads at once.
        let plan = DeclareFileOrdering::new(true)
            .optimize(sort(filtered(other), false), &ConfigOptions::default())
            .unwrap();
        assert!(!scan_of(&plan).output_ordering.is_empty());
    }

    #[test]
    fn file_bounds_prove_the_order_of_inexact_statistics() {
        // Iceberg's statistics are inexact, with bounds and NULL counts that hold.
        let iceberg = |name: &str, min: i64, max: i64| {
            let mut file = file(name, min, max);
            let exact = file.statistics.as_deref().unwrap().clone();
            file.extensions
                .insert(FileBounds(Arc::new(exact.clone().to_inexact())));
            file.statistics = Some(Arc::new(exact.to_inexact()));
            file
        };
        let config = declare(sort(
            scan(vec![vec![iceberg("b", 10, 19), iceberg("a", 0, 9)]]),
            true,
        ));
        assert_eq!(config.output_ordering, vec![ascending(true)]);
        assert_eq!(names(&config), [["a", "b"]]);
        // The scan keeps the files' own statistics.
        let statistics = config.file_groups[0].files()[0]
            .statistics
            .as_deref()
            .unwrap();
        assert!(
            !statistics.column_statistics[0]
                .min_value
                .is_exact()
                .unwrap()
        );
        // But for the count of NULLs where there are none, which deletes cannot change.
        assert_eq!(
            statistics.column_statistics[0].null_count,
            Precision::Exact(0)
        );
    }
}
