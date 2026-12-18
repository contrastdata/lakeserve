//! Declares the order that Parquet files' metadata proves for the scans whose order a limited sort
//! uses.
//!
//! The listing planner gives each file the ordering its metadata proves (see
//! `PartitionedFile::ordering`) but declares none for the scan: an ordered scan keeps its files'
//! order across its partitions, so it gives up the row-group balancing, bucket grouping and
//! distributed splitting that an unordered one gets, sorted above or not. [`DeclareFileOrdering`]
//! declares the files' common ordering only for a scan below a sort with a limit that the ordering
//! satisfies, with the files of each partition in the order their statistics prove, so that the
//! enforcement of sorting replaces the sort with a merge of the scan's partitions that stops at
//! the limit. [`DropUnusedFileOrdering`] takes the ordering back from a scan whose rows a later
//! exchange or sort reorders anyway, and [`BufferFileOrdering`] lets the partitions of one whose
//! order a merge uses read ahead.
//!
//! Only a limited sort of rows that nothing filters: a merge reads the partitions of an ordered
//! scan one after another, each holding the keys after the last's, and an ordered scan runs on
//! the coordinator of a cluster, so a scan that the merge reads to its end runs on one process
//! and nearly one thread, where an unordered one and its sorts run on all of them. A limit stops
//! the merge after the rows it needs, and without a filter those are the first rows the scan
//! reads.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::stats::{Precision, is_known_empty};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, LexRequirement, PhysicalSortExpr,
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

/// Declares, for a Parquet scan below a sort with a limit, the ordering that its files' metadata
/// proves, if that ordering satisfies the sort and the files' statistics prove each partition
/// reads its files in it. Runs before the enforcement of distribution and sorting, which then
/// removes the sort.
///
/// DataFusion's `enable_sort_pushdown` turns it off.
#[derive(Debug, Default)]
pub struct DeclareFileOrdering;

impl PhysicalOptimizerRule for DeclareFileOrdering {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_sort_pushdown {
            return Ok(plan);
        }
        declare(plan, false).data()
    }

    fn name(&self) -> &str {
        "DeclareFileOrdering"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `plan` with the orderings of the scans below its limited sorts declared. `limited` says that a
/// limit above `plan` reaches it, through operators that pass each row on: a sort below a `LIMIT`
/// in a subquery gets the limit as its fetch only when DataFusion pushes limits down, after the
/// enforcement of sorting.
fn declare(
    plan: Arc<dyn ExecutionPlan>,
    limited: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(sort) = plan.downcast_ref::<SortExec>()
        && (limited || sort.fetch().is_some())
        && let Some(input) =
            ordered_input(sort.input(), &LexRequirement::from(sort.expr().clone()))?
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
    plan.map_children(|child| declare(child, passes_limit))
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
                && declared_scan(input, &mut vec![]).is_some_and(|(_, scan)| scan.limit.is_some());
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

/// Marks the files of a scan whose ordering [`DeclareFileOrdering`] declared.
#[derive(Debug)]
struct DeclaredFileOrdering;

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

/// `input` with its Parquet scan reading in the ordering of its files, if that ordering satisfies
/// `required`; `None` if the files' ordering does not, or their statistics do not prove that each
/// of the scan's partitions reads its files in it.
fn ordered_input(
    input: &Arc<dyn ExecutionPlan>,
    required: &LexRequirement,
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
    // A filter leaves the rows that the limit needs anywhere in the files: the scan, which an
    // ordered scan's merge reads on one process, may read them all. An unordered one spreads
    // them over the cluster's workers, and its top-K's dynamic filter skips the row groups that
    // cannot make the limit.
    if config.file_source.filter().is_some() || path.iter().any(|node| node.is::<FilterExec>()) {
        return Ok(None);
    }
    for candidate in candidate_orderings(config, required) {
        let mut declared = config.clone();
        declared.output_ordering = vec![candidate.clone()];
        let Some(request) = scan_ordering(&declared, candidate)? else {
            continue;
        };
        // DataFusion's sort pushdown puts each partition's files in the order of their
        // statistics and keeps the ordering only if they then do not overlap.
        let SortOrderPushdownResult::Exact { inner } = declared.try_pushdown_sort(&request)? else {
            continue;
        };
        let Some(ordered) = inner.downcast_ref::<FileScanConfig>() else {
            continue;
        };
        if ordered.output_ordering.is_empty() {
            continue;
        }
        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(
            scan.clone()
                .with_data_source(Arc::new(marked(ordered.clone()))),
        );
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

/// The orderings to try to declare for the scan of `config`, longest first: the ordering its
/// files with rows all start with, and its prefixes.
///
/// Where a key's column holds no NULLs, the ordering holds with NULLs first or last, which a
/// writer's declaration does not tell from the sort's: the ordering is tried with them placed as
/// `required` places them at the same position, as a Spark sort places them by default, and as
/// declared.
fn candidate_orderings(config: &FileScanConfig, required: &LexRequirement) -> Vec<LexOrdering> {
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
                file.statistics
                    .as_ref()
                    .and_then(|statistics| statistics.column_statistics.get(column.index()))
                    .is_some_and(|column| column.null_count == Precision::Exact(0))
            })
    };
    let placed = |nulls_first: &dyn Fn(usize, &PhysicalSortExpr) -> Option<bool>| {
        common
            .iter()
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
        common.clone(),
    ];
    let mut candidates: Vec<LexOrdering> = vec![];
    for len in (1..=common.len()).rev() {
        for variant in &variants {
            if let Some(candidate) = LexOrdering::new(variant[..len].iter().cloned())
                && !candidates.contains(&candidate)
            {
                candidates.push(candidate);
            }
        }
    }
    candidates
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

/// `config` with its files marked as the files of a scan whose ordering
/// [`DeclareFileOrdering`] declared.
fn marked(mut config: FileScanConfig) -> FileScanConfig {
    config.file_groups = config
        .file_groups
        .into_iter()
        .map(|group| {
            let statistics = group.statistics().cloned();
            let files = group
                .into_inner()
                .into_iter()
                .map(|mut file| {
                    file.extensions.insert(DeclaredFileOrdering);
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

/// The Parquet scan that `plan` passes on, through the plans of `path`, top first, if
/// [`DeclareFileOrdering`] declared its ordering.
fn declared_scan<'a>(
    plan: &'a Arc<dyn ExecutionPlan>,
    path: &mut Vec<&'a Arc<dyn ExecutionPlan>>,
) -> Option<(&'a DataSourceExec, &'a FileScanConfig)> {
    let (scan, config) = file_scan(plan, path)?;
    let declared = !config.output_ordering.is_empty()
        && config
            .file_groups
            .iter()
            .flat_map(FileGroup::iter)
            .all(|file| file.extensions.get::<DeclaredFileOrdering>().is_some());
    declared.then_some((scan, config))
}

/// `plan` without the ordering that [`DeclareFileOrdering`] declared for the Parquet scan it
/// passes on; `None` if it passes on no such scan.
fn unordered(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut path = vec![];
    let Some((scan, config)) = declared_scan(plan, &mut path) else {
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

    fn declare(plan: Arc<dyn ExecutionPlan>) -> FileScanConfig {
        let plan = DeclareFileOrdering
            .optimize(plan, &ConfigOptions::default())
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
    fn declares_nothing_it_cannot_prove() {
        // Overlapping files in one partition.
        let config = declare(sort(
            scan(vec![vec![file("a", 0, 10), file("b", 5, 19)]]),
            false,
        ));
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
        // Filtered rows, which the limit may need from anywhere in the files.
        let filtered = FilterExec::try_new(
            Arc::new(datafusion::physical_expr::expressions::Literal::new(
                ScalarValue::Boolean(Some(true)),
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
}
