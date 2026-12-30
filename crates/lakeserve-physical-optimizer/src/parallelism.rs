//! Choose the width of a local reduction once its inputs are known. File
//! splitting and hash distribution must see the same target. Leave the
//! session and the runner's accounting of the machine's cores alone.

use std::collections::HashSet;
use std::sync::{Arc, Weak};

use datafusion::arrow::datatypes::DataType;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, NullEquality};
use datafusion::config::ConfigOptions;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::physical_expr::expressions::{CastExpr, Column, TryCastExpr};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion::prelude::SessionConfig;
use lakeserve_common_datafusion::session::job::JobService;
use lakeserve_common_datafusion::session::parallelism::Parallelism;
use lakeserve_common_datafusion::session::topology::{Deployment, PlacementClass};
use lakeserve_function::aggregate::avg::SparkAvg;
use lakeserve_function::aggregate::checked_sum::CheckedSum;

/// The session's explicit setting and a view of the local query load.
/// An optimizer retained by a plan must not keep the runner alive.
#[derive(Debug, Clone)]
pub struct LocalParallelism {
    setting: Arc<Parallelism>,
    jobs: Weak<JobService>,
}

/// A mesh awaiting its first worker still follows the cluster's sizing policy.
pub fn local_parallelism(config: &SessionConfig) -> Option<LocalParallelism> {
    let jobs = config.get_extension::<JobService>()?;
    if jobs.runner().topology().deployment() != Deployment::SingleProcess {
        return None;
    }
    Some(LocalParallelism {
        setting: config.get_extension::<Parallelism>()?,
        jobs: Arc::downgrade(&jobs),
    })
}

impl LocalParallelism {
    fn share(&self, maximum: usize) -> usize {
        let Some(jobs) = self.jobs.upgrade() else {
            return maximum;
        };
        let topology = jobs.runner().topology();
        let mut site = topology.site(PlacementClass::Local);
        // The runner counts this query when it starts executing, after planning.
        site.process.cores = maximum;
        site.concurrent = topology.running_here.saturating_add(1);
        site.cores_for_query()
    }
}

// Below 64 idle inputs, decoding and aggregating wide rows lost more
// time than we saved on exchange overhead. Even 96 -> 64 cost latency
// on one socket. Only intervene on hosts with room for twice this width.
const MIN_IDLE_PARTITIONS: usize = 64;
// When queries compete for the same cores, leave some slack for skew.
const MIN_BUSY_PARTITIONS: usize = 32;
const BATCHES_PER_PAIR: usize = 3;

/// An ordinary exchange can open P² input/output pairs. Use that as a
/// budget for fan-out, not a prediction of tasks (a fused aggregate can
/// subdivide its partitions).
fn target(rows: usize, batch_size: usize) -> usize {
    // ceil(sqrt(rows / (batch_size * BATCHES_PER_PAIR))) without overflow.
    let pairs = rows.saturating_sub(1) / batch_size / BATCHES_PER_PAIR;
    (pairs.isqrt() + 1).max(MIN_IDLE_PARTITIONS)
}

/// Look at the work read, before estimated filter selectivity. Only use
/// statistics already held by the source. In particular, neither list files
/// nor ask an arbitrary provider to compute statistics.
fn local_rows(source: &DataSourceExec, use_estimates: bool) -> Option<usize> {
    if source.fetch().is_some() || source.properties().output_ordering().is_some() {
        return None;
    }
    let data = source.data_source();
    if let Some(scan) = data.downcast_ref::<FileScanConfig>() {
        if scan.object_store_url != ObjectStoreUrl::local_filesystem()
            || scan.output_partitioning.is_some()
            || scan.preserves_file_order()
            || scan.limit.is_some()
        {
            return None;
        }
        // FileScanConfig marks the original count inexact when a predicate
        // may remove rows. It still describes the work before filtering.
        return match scan.statistics().num_rows {
            Precision::Exact(rows) => Some(rows),
            Precision::Inexact(rows) if use_estimates || scan.file_source.filter().is_some() => {
                Some(rows)
            }
            _ => None,
        };
    }
    let memory = data.downcast_ref::<MemorySourceConfig>()?;
    memory
        .partitions()
        .iter()
        .flatten()
        .try_fold(0usize, |n, batch| n.checked_add(batch.num_rows()))
}

/// A smaller fan-out can make sketches dense or require sorting much
/// larger runs. Only resize aggregates with known update and merge work.
/// Match implementations so a user-defined function with the same name
/// cannot accidentally opt in.
fn simple_aggregate(aggregate: &AggregateExec) -> bool {
    aggregate.group_expr().is_single()
        && aggregate.aggr_expr().iter().all(|expr| {
            if !expr.order_bys().is_empty() {
                return false;
            }
            let f = expr.fun().inner();
            if f.is::<Count>() {
                return true;
            }
            if expr.is_distinct() {
                return false;
            }
            // Row counts do not bound the bytes read, compared and retained
            // for string or binary extrema. Narrowing these scans hurt the
            // first pass even when it helped repeated reads.
            if f.is::<Min>() || f.is::<Max>() {
                return expr.field().data_type().is_primitive();
            }
            f.is::<Sum>() || f.is::<CheckedSum>() || f.is::<Avg>() || f.is::<SparkAvg>()
        })
}

/// Whether values of `data_type` are made a row at a time as strings or bytes, or hold them.
fn makes_strings(data_type: &DataType) -> bool {
    !(data_type.is_numeric()
        || data_type.is_temporal()
        || matches!(data_type, DataType::Boolean | DataType::Null))
}

/// Whether `join` finds each row of its right side at most one of its left, whose groups by the
/// join's keys the left side has a row each of.
fn joins_groups(join: &HashJoinExec) -> bool {
    let Some(aggregate) = join.left().downcast_ref::<AggregateExec>() else {
        return false;
    };
    let keys: HashSet<usize> = join
        .on()
        .iter()
        .filter_map(|(key, _)| Some(key.downcast_ref::<Column>()?.index()))
        .collect();
    *join.join_type() == JoinType::Right
        && aggregate.mode() == &AggregateMode::FinalPartitioned
        && aggregate.group_expr().is_single()
        && (0..aggregate.group_expr().expr().len()).all(|group| keys.contains(&group))
}

/// Accept only reductions over bounded inputs. A semi or anti join, or one with
/// the groups of an aggregate by its keys, cannot multiply its probe rows. Both sides must qualify and receive the same
/// target. A general join, a full sort, an explicit repartition, a writer
/// or an unfamiliar operator leaves the whole plan unchanged.
pub(super) fn scan_target(
    plan: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    prepared: bool,
) -> Option<usize> {
    let maximum = config.execution.target_partitions;
    if maximum < 2 * MIN_IDLE_PARTITIONS || !config.optimizer.repartition_file_scans {
        return None;
    }
    let mut reduces = false;
    let mut rows = 0usize;
    let mut planned = maximum;
    let visited = plan
        .apply(|node| {
            if let Some(source) = node.downcast_ref::<DataSourceExec>() {
                let Some(count) = local_rows(
                    source,
                    config
                        .execution
                        .use_row_number_estimates_to_optimize_partitioning,
                ) else {
                    return Ok(TreeNodeRecursion::Stop);
                };
                rows = rows.saturating_add(count);
            } else if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
                if !simple_aggregate(aggregate) {
                    return Ok(TreeNodeRecursion::Stop);
                }
                // A scalar final merge has no all-to-all cost. It may follow a
                // partitioned distinct reduction, so keep looking below it.
                reduces |= !aggregate.group_expr().is_empty()
                    && matches!(
                        aggregate.mode(),
                        AggregateMode::FinalPartitioned | AggregateMode::SinglePartitioned
                    );
            } else if let Some(sort) = node.downcast_ref::<SortExec>() {
                // Bound the rows kept at each input. Large fetches can approach
                // a full sort, whose spill behavior depends on the input width.
                if sort
                    .fetch()
                    .is_none_or(|k| k > config.execution.batch_size.get())
                {
                    return Ok(TreeNodeRecursion::Stop);
                }
                reduces = true;
            } else if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                // Residual conditions and matching nulls can require many
                // comparisons for each probe, even with bounded output.
                let reduction = join.null_equality() == NullEquality::NullEqualsNothing
                    && matches!(
                        join.join_type(),
                        JoinType::LeftSemi
                            | JoinType::RightSemi
                            | JoinType::LeftAnti
                            | JoinType::RightAnti
                    );
                if *join.partition_mode() != PartitionMode::Partitioned
                    || join.filter().is_some()
                    || !(reduction || joins_groups(join))
                {
                    return Ok(TreeNodeRecursion::Stop);
                }
                reduces = true;
            } else if prepared && node.is::<RepartitionExec>() {
                // Load can have fallen since this exchange was planned.
                planned = planned.min(node.output_partitioning().partition_count());
            } else if !(node.is::<ProjectionExec>()
                || node.is::<FilterExec>()
                || node.is::<GlobalLimitExec>()
                || node.is::<LocalLimitExec>()
                || node.is::<OutputRequirementExec>()
                || node.is::<BufferExec>()
                || (prepared
                    && (node.is::<CoalescePartitionsExec>()
                        || node.is::<SortPreservingMergeExec>()
                        || node.is::<CooperativeExec>())))
            {
                return Ok(TreeNodeRecursion::Stop);
            }
            // Formatting a value as a string, or parsing one, can spend far
            // more time per input row than the exchange saves. Functions and
            // conversions that make numbers or times, such as a date part, a
            // length or a time from seconds, cost less than the contention of
            // a wider aggregation.
            // Look below the reduction, including its keys and arguments.
            // A function in the final projection can run on just a few rows.
            if reduces {
                let input = node.children().first().map(|child| child.schema());
                let converts_strings = |from: &Arc<dyn PhysicalExpr>, to: &DataType| {
                    makes_strings(to)
                        || input.as_ref().is_none_or(|schema| {
                            from.data_type(schema)
                                .is_ok_and(|from| makes_strings(&from))
                        })
                };
                return node.apply_expressions(&mut |expr| {
                    if expr.exists(|part| {
                        Ok(part
                            .downcast_ref::<ScalarFunctionExpr>()
                            .is_some_and(|function| makes_strings(function.return_type()))
                            || part.downcast_ref::<TryCastExpr>().is_some_and(|cast| {
                                converts_strings(cast.expr(), cast.cast_type())
                            })
                            || part.downcast_ref::<CastExpr>().is_some_and(|cast| {
                                converts_strings(cast.expr(), cast.cast_type())
                            }))
                    })? {
                        Ok(TreeNodeRecursion::Stop)
                    } else {
                        Ok(TreeNodeRecursion::Continue)
                    }
                });
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .ok()?;
    if visited == TreeNodeRecursion::Stop || !reduces || rows == 0 {
        return None;
    }
    let width = target(rows, config.execution.batch_size.get()).min(planned);
    (width < maximum).then_some(width)
}

/// Preparation can split ranges again for otherwise idle cores. Keep both
/// the load allowance and the input budget. Never resize a planned exchange.
pub fn local_scan_cores(
    plan: &Arc<dyn ExecutionPlan>,
    config: &SessionConfig,
    cores: usize,
) -> usize {
    if cores <= MIN_BUSY_PARTITIONS
        || local_parallelism(config).is_none_or(|scope| scope.setting.is_set())
    {
        return cores;
    }
    scan_target(plan, config.options(), true).map_or(cores, |width| width.min(cores))
}

/// Apply the local target without changing the plan that DataFusion sees.
/// In particular, EnsureRequirements must be able to follow a global ORDER BY
/// through an offset even if a projection hides the sort keys.
#[derive(Debug, Default)]
pub(super) struct SizedRequirements {
    pub(super) local_parallelism: Option<LocalParallelism>,
}

impl PhysicalOptimizerRule for SizedRequirements {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let sized = requirements_config(&plan, config, self.local_parallelism.as_ref());
        EnsureRequirements::new().optimize(plan, sized.as_ref().unwrap_or(config))
    }

    fn name(&self) -> &str {
        "EnsureRequirements"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Use the same target for all of EnsureRequirements, including the
/// source splits and every side of an exchange. SET and RESET affect the
/// next plan, even when SET names the original core count.
fn requirements_config(
    plan: &Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    scope: Option<&LocalParallelism>,
) -> Option<ConfigOptions> {
    let scope = scope?;
    if scope.setting.is_set() {
        return None;
    }
    let width = scan_target(plan, config, false)?;
    let maximum = config.execution.target_partitions;
    let share = scope.share(maximum);
    let width = width.min(share.max(MIN_BUSY_PARTITIONS));
    log::debug!(
        "Local reduction planned in {width} partitions (target {maximum}, available share {share})"
    );
    let mut sized = config.clone();
    sized.execution.target_partitions = width;
    Some(sized)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::{Result, Statistics};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;

    use super::*;
    use crate::{PhysicalOptimizerOptions, get_physical_optimizers};

    fn idle(setting: Arc<Parallelism>) -> LocalParallelism {
        LocalParallelism {
            setting,
            jobs: Weak::new(),
        }
    }

    fn scan(rows: Precision<usize>, files: usize) -> FileScanConfigBuilder {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let mut stats = Statistics::new_unknown(&schema);
        stats.num_rows = rows;
        let partitions = (0..files)
            .map(|i| FileGroup::new(vec![PartitionedFile::new(format!("{i}.parquet"), 16 << 20)]))
            .collect();
        FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .with_statistics(stats)
        .with_file_groups(partitions)
    }

    fn grouped(scan: FileScanConfigBuilder) -> Result<Arc<dyn ExecutionPlan>> {
        grouped_input(DataSourceExec::from_data_source(scan.build()))
    }

    fn grouped_input(input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        let by = PhysicalGroupBy::new_single(vec![(col("id", &schema)?, "id".into())]);
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            by.clone(),
            vec![],
            vec![],
            input,
            Arc::clone(&schema),
        )?;
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            by.as_final(),
            vec![],
            vec![],
            Arc::new(partial),
            schema,
        )?))
    }

    fn config() -> ConfigOptions {
        let mut config = ConfigOptions::default();
        config.execution.target_partitions = 192;
        config
    }

    #[test]
    fn a_local_grouping_sizes_the_scan_and_hash_exchange_together() -> Result<()> {
        let scope = Arc::new(Parallelism::new(false));
        let rules = get_physical_optimizers(PhysicalOptimizerOptions {
            local_parallelism: Some(idle(Arc::clone(&scope))),
            ..Default::default()
        });
        let config = config();
        // The same session, including SET to exactly its default and RESET.
        for (explicit, rows, files, width) in [
            (false, 100_000_000, 100, 64),
            (true, 100_000_000, 100, 192),
            (false, 100_000_000, 10, 64),
            (false, 400_000_000, 100, 128),
            (false, 1_000_000_000, 100, 192),
        ] {
            scope.record_set(explicit);
            let mut plan = grouped(scan(Precision::Exact(rows), files))?;
            for rule in &rules {
                plan = rule.optimize(plan, &config)?;
            }
            let mut seen = vec![];
            plan.apply(|node| {
                if node.is::<DataSourceExec>() || node.is::<RepartitionExec>() {
                    seen.push(node.output_partitioning().partition_count());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(seen, [width, width], "{rows} rows in {files} files");
            assert_eq!(config.execution.target_partitions, 192);
            if !explicit && width < 192 {
                assert_eq!(scan_target(&plan, &config, true), Some(width));
            }
        }
        Ok(())
    }

    // Run the full optimizer on real Parquet ranges. Adjacent files share
    // keys, including nulls, and also contain keys unique to each file.
    #[tokio::test]
    async fn a_smaller_exchange_returns_the_same_groups() -> Result<()> {
        use std::collections::BTreeSet;

        use datafusion::arrow::array::{AsArray, Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::Int64Type;
        use datafusion::execution::TaskContext;
        use datafusion::object_store::ObjectStoreExt;
        use datafusion::object_store::memory::InMemory;
        use datafusion::object_store::path::Path;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::physical_plan::collect;

        let mut config = config();
        config.optimizer.repartition_file_min_size = 1;
        let context = Arc::new(
            TaskContext::default().with_session_config(SessionConfig::from(config.clone())),
        );
        let store = Arc::new(InMemory::new());
        let mut expected = BTreeSet::new();
        let mut files = vec![];
        for file in 0..40 {
            let values =
                Int64Array::from_iter((0..1000).map(|i| (i % 37 != 0).then_some(i + file * 500)));
            expected.extend(values.iter());
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
                vec![Arc::new(values)],
            )?;
            let mut bytes = vec![];
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None)?;
            writer.write(&batch)?;
            writer.close()?;
            let path = format!("{file}.parquet");
            let size = bytes.len() as u64;
            store.put(&Path::from(path.as_str()), bytes.into()).await?;
            files.push(FileGroup::new(vec![PartitionedFile::new(path, size)]));
        }
        context
            .runtime_env()
            .register_object_store(ObjectStoreUrl::local_filesystem().as_ref(), store);
        let expected: Vec<_> = expected.into_iter().collect();
        for fixed in [false, true] {
            let mut plan =
                grouped(scan(Precision::Exact(40_000), 0).with_file_groups(files.clone()))?;
            for rule in get_physical_optimizers(PhysicalOptimizerOptions {
                local_parallelism: Some(idle(Arc::new(Parallelism::new(fixed)))),
                ..Default::default()
            }) {
                plan = rule.optimize(plan, &config)?;
            }
            assert_eq!(
                plan.output_partitioning().partition_count(),
                if fixed { 192 } else { 64 }
            );
            let batches = collect(plan, Arc::clone(&context)).await?;
            let mut actual: Vec<_> = batches
                .iter()
                .flat_map(|batch| batch.column(0).as_primitive::<Int64Type>().iter())
                .collect();
            actual.sort_unstable();
            assert_eq!(actual, expected);
        }
        Ok(())
    }

    #[test]
    fn only_automatic_local_reductions_are_sized() -> Result<()> {
        let config = config();
        let scan = scan(Precision::Exact(100_000_000), 100).build();
        let mut remote = scan.clone();
        remote.object_store_url = ObjectStoreUrl::parse("s3://bucket")?;
        let plan = grouped(FileScanConfigBuilder::from(remote))?;
        assert_eq!(scan_target(&plan, &config, false), None);
        let input: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(scan);
        assert_eq!(scan_target(&input, &config, false), None);
        let order = LexOrdering::new([PhysicalSortExpr::new_default(col("id", &input.schema())?)])
            .ok_or_else(|| datafusion::common::internal_datafusion_err!("missing ordering"))?;
        let sort = SortExec::new(order, input);
        let large: Arc<dyn ExecutionPlan> = Arc::new(sort.with_fetch(Some(100_000)));
        assert_eq!(scan_target(&large, &config, false), None);
        let top: Arc<dyn ExecutionPlan> = Arc::new(sort.with_fetch(Some(10)));
        let full: Arc<dyn ExecutionPlan> = Arc::new(sort);
        assert_eq!(scan_target(&full, &config, false), None);
        assert_eq!(scan_target(&top, &config, false), Some(64));
        assert!(requirements_config(&top, &config, None).is_none());
        assert!(
            requirements_config(&top, &config, Some(&idle(Arc::new(Parallelism::new(true)))))
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn unknown_work_and_scan_contracts_keep_their_partitions() -> Result<()> {
        let config = config();
        for scan in [
            scan(Precision::Absent, 100),
            scan(Precision::Exact(500_000), 100).with_limit(Some(10)),
            scan(Precision::Exact(500_000), 100).with_preserve_order(true),
            scan(Precision::Exact(500_000), 100)
                .with_output_partitioning(Some(Partitioning::UnknownPartitioning(100))),
        ] {
            let plan = grouped(scan)?;
            assert_eq!(scan_target(&plan, &config, false), None);
        }
        let plan = grouped(scan(Precision::Exact(500_000), 100))?;
        let explicit: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            plan.clone(),
            Partitioning::RoundRobinBatch(128),
        )?);
        assert_eq!(scan_target(&explicit, &config, false), None);
        let mut small = config;
        for maximum in [1, 16, 32, 64, 96, 127] {
            small.execution.target_partitions = maximum;
            assert_eq!(scan_target(&plan, &small, false), None);
            assert_eq!(scan_target(&plan, &small, true), None);
        }
        small.execution.target_partitions = 128;
        assert_eq!(scan_target(&plan, &small, false), Some(64));
        assert_eq!(target(usize::MAX, 1), (usize::MAX / 3).isqrt() + 1);
        Ok(())
    }

    #[test]
    fn input_size_and_batch_budget_have_no_fixed_ceiling() -> Result<()> {
        let mut cfg = config();
        let plan = grouped(scan(Precision::Exact(100_000_000), 100))?;
        cfg.execution.batch_size = datafusion::common::config::ConfigNonZeroUsize::try_new(2048)?;
        assert_eq!(scan_target(&plan, &cfg, false), Some(128));
        cfg.execution.batch_size = datafusion::common::config::ConfigNonZeroUsize::try_new(1)?;
        assert_eq!(scan_target(&plan, &cfg, false), None);
        let mut cfg = config();
        cfg.optimizer.repartition_file_scans = false;
        assert_eq!(scan_target(&plan, &cfg, false), None);
        cfg.optimizer.repartition_file_scans = true;
        let estimate = grouped(scan(Precision::Inexact(100_000_000), 100))?;
        assert_eq!(scan_target(&estimate, &cfg, false), None);
        cfg.execution
            .use_row_number_estimates_to_optimize_partitioning = true;
        assert_eq!(scan_target(&estimate, &cfg, false), Some(64));
        assert_eq!(target(64 * 64 * 3 * 8192, 8192), 64);
        assert_eq!(target(64 * 64 * 3 * 8192 + 1, 8192), 65);
        assert_eq!(target(usize::MAX, usize::MAX), 64);
        Ok(())
    }

    #[test]
    fn a_scalar_aggregate_leaves_expression_parallelism_alone() -> Result<()> {
        use datafusion::functions_aggregate::count::count_udaf;
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;

        let input = DataSourceExec::from_data_source(scan(Precision::Exact(10_000_000), 1).build());
        let schema = input.schema();
        let count = AggregateExprBuilder::new(count_udaf(), vec![col("id", &schema)?])
            .schema(Arc::clone(&schema))
            .alias("n")
            .build()?;
        let plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![]),
            vec![Arc::new(count)],
            vec![None],
            input,
            schema,
        )?);
        assert_eq!(scan_target(&plan, &config(), false), None);
        Ok(())
    }

    #[test]
    fn sketches_and_variable_width_extrema_keep_the_input_width() -> Result<()> {
        use datafusion::arrow::array::{BinaryArray, Int64Array, RecordBatch, StringViewArray};
        use datafusion::functions_aggregate::approx_distinct::approx_distinct_udaf;
        use datafusion::functions_aggregate::count::count_udaf;
        use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
        use datafusion::physical_expr::aggregate::AggregateExprBuilder;

        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as _),
            ("text", Arc::new(StringViewArray::from(vec!["a", "b"])) as _),
            (
                "bytes",
                Arc::new(BinaryArray::from_vec(vec![b"a", b"b"])) as _,
            ),
        ])?;
        let schema = batch.schema();
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let by = PhysicalGroupBy::new_single(vec![(col("id", &schema)?, "id".into())]);
        let count = Arc::new(
            AggregateExprBuilder::new(count_udaf(), vec![col("id", &schema)?])
                .schema(Arc::clone(&schema))
                .alias("n")
                .build()?,
        );
        for (function, column, eligible) in [
            (approx_distinct_udaf(), "id", false),
            (min_udaf(), "text", false),
            (max_udaf(), "bytes", false),
            (max_udaf(), "id", true),
            (count_udaf(), "text", true),
        ] {
            let expr = AggregateExprBuilder::new(function, vec![col(column, &schema)?])
                .schema(Arc::clone(&schema))
                .alias("other")
                .build()?;
            let plan: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
                AggregateMode::SinglePartitioned,
                by.clone(),
                vec![Arc::clone(&count), Arc::new(expr)],
                vec![None, None],
                input.clone(),
                Arc::clone(&schema),
            )?);
            assert_eq!(scan_target(&plan, &config(), false).is_some(), eligible);
            assert_eq!(scan_target(&plan, &config(), true).is_some(), eligible);
        }
        Ok(())
    }

    #[test]
    fn formatting_and_parsing_keep_the_input_width() -> Result<()> {
        use datafusion::arrow::datatypes::TimeUnit;
        use datafusion::physical_expr::expressions::lit;

        let input =
            DataSourceExec::from_data_source(scan(Precision::Exact(100_000_000), 100).build());
        let id = col("id", &input.schema())?;
        let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let expressions: [(Arc<dyn PhysicalExpr>, bool); 6] = [
            (
                Arc::new(CastExpr::new(id.clone(), DataType::Utf8, None)),
                false,
            ),
            (
                Arc::new(TryCastExpr::new(id.clone(), DataType::LargeUtf8)),
                false,
            ),
            (
                Arc::new(CastExpr::new(lit("2013-07-01"), timestamp.clone(), None)),
                false,
            ),
            (
                Arc::new(CastExpr::new(id.clone(), DataType::Date64, None)),
                true,
            ),
            (Arc::new(TryCastExpr::new(id.clone(), timestamp)), true),
            (Arc::new(CastExpr::new(id, DataType::Float64, None)), true),
        ];
        for (expr, eligible) in expressions {
            let project = ProjectionExec::try_new([(expr, "id".to_string())], input.clone())?;
            let plan = grouped_input(Arc::new(project))?;
            assert_eq!(scan_target(&plan, &config(), false).is_some(), eligible);
        }
        Ok(())
    }

    #[test]
    fn string_functions_on_input_rows_keep_their_cpu_budget() -> Result<()> {
        use datafusion::functions::math::abs;
        use datafusion::functions::string::to_hex;
        use datafusion::logical_expr::ScalarUDF;

        let project = |function: Arc<ScalarUDF>,
                       plan: Arc<dyn ExecutionPlan>|
         -> Result<Arc<dyn ExecutionPlan>> {
            let schema = plan.schema();
            let f = ScalarFunctionExpr::try_new(
                function,
                vec![col("id", &schema)?],
                &schema,
                Arc::new(config()),
            )?;
            Ok(Arc::new(ProjectionExec::try_new(
                [(Arc::new(f) as Arc<dyn PhysicalExpr>, "id".to_string())],
                plan,
            )?))
        };
        let input =
            DataSourceExec::from_data_source(scan(Precision::Exact(100_000_000), 100).build());
        let formatting = grouped_input(project(to_hex(), input.clone())?)?;
        assert_eq!(scan_target(&formatting, &config(), false), None);
        let numeric = grouped_input(project(abs(), input.clone())?)?;
        assert_eq!(scan_target(&numeric, &config(), false), Some(64));
        let output = project(to_hex(), grouped_input(input)?)?;
        assert_eq!(scan_target(&output, &config(), false), Some(64));
        Ok(())
    }

    #[test]
    fn in_memory_grouping_uses_the_same_budget() -> Result<()> {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..2048)) as _,
        )])?;
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch.clone(); 80]], batch.schema(), None)?;
        let mut plan = grouped_input(input)?;
        let cfg = config();
        assert_eq!(scan_target(&plan, &cfg, false), Some(64));
        for rule in get_physical_optimizers(PhysicalOptimizerOptions {
            local_parallelism: Some(idle(Arc::new(Parallelism::new(false)))),
            ..Default::default()
        }) {
            plan = rule.optimize(plan, &cfg)?;
        }
        assert_eq!(plan.output_partitioning().partition_count(), 64);
        Ok(())
    }

    #[test]
    fn require_both_join_inputs_and_keep_the_exchange_aligned() -> Result<()> {
        use datafusion::physical_plan::joins::HashJoinExecBuilder;

        let cfg = config();
        let join = |kind, right: FileScanConfig| -> Result<Arc<dyn ExecutionPlan>> {
            let left =
                DataSourceExec::from_data_source(scan(Precision::Exact(60_000_000), 60).build());
            let key = col("id", &left.schema())?;
            Ok(Arc::new(
                HashJoinExecBuilder::new(
                    left,
                    DataSourceExec::from_data_source(right),
                    vec![(Arc::clone(&key), key)],
                    kind,
                )
                .with_partition_mode(PartitionMode::Partitioned)
                .build()?,
            ))
        };
        let mut right = scan(Precision::Exact(40_000_000), 40).build();
        let general = join(JoinType::Inner, right.clone())?;
        assert_eq!(scan_target(&general, &cfg, false), None);
        let rule = SizedRequirements {
            local_parallelism: Some(idle(Arc::new(Parallelism::new(false)))),
        };
        for kind in [JoinType::LeftSemi, JoinType::RightAnti] {
            let plan = join(kind, right.clone())?;
            assert_eq!(scan_target(&plan, &cfg, false), Some(64));
            let join = plan.downcast_ref::<HashJoinExec>().ok_or_else(|| {
                datafusion::common::internal_datafusion_err!("expected a hash join")
            })?;
            let null_safe: Arc<dyn ExecutionPlan> = Arc::new(
                join.builder()
                    .with_null_equality(NullEquality::NullEqualsNull)
                    .build()?,
            );
            assert_eq!(scan_target(&null_safe, &cfg, false), None);
            let plan = rule.optimize(plan, &cfg)?;
            let mut widths = vec![];
            plan.apply(|node| {
                if let Some(exchange) = node.downcast_ref::<RepartitionExec>()
                    && let Partitioning::Hash(_, width) = exchange.partitioning()
                {
                    widths.push(*width);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(widths, [64, 64]);
        }
        right.object_store_url = ObjectStoreUrl::parse("s3://remote")?;
        assert_eq!(
            scan_target(&join(JoinType::LeftSemi, right)?, &cfg, false),
            None
        );
        assert_eq!(
            scan_target(
                &join(JoinType::LeftAnti, scan(Precision::Absent, 1).build())?,
                &cfg,
                false
            ),
            None
        );
        Ok(())
    }
}

#[cfg(test)]
mod offset_tests {
    use datafusion::arrow::array::{ArrayRef, AsArray, Int32Array};
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::Result;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_optimizer::output_requirements::OutputRequirements;
    use datafusion::physical_plan::collect;

    use super::*;

    fn sorted(input: Arc<dyn ExecutionPlan>, descending: bool) -> Result<Arc<dyn ExecutionPlan>> {
        let key = PhysicalSortExpr::new_default(col("k", &input.schema())?);
        let order = if descending { key.desc() } else { key.asc() };
        Ok(Arc::new(SortExec::new([order].into(), input)))
    }

    fn offset() -> Result<Arc<dyn ExecutionPlan>> {
        let values = Int32Array::from(vec![5, 2, 7, 6, 3, 1, 4]);
        let batch = RecordBatch::try_from_iter([("k", Arc::new(values) as ArrayRef)])?;
        let schema = batch.schema();
        let input = MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?;
        Ok(Arc::new(GlobalLimitExec::new(
            sorted(input, false)?,
            2,
            None,
        )))
    }

    async fn run(plan: Arc<dyn ExecutionPlan>) -> Result<Vec<RecordBatch>> {
        let config = SessionConfig::new()
            .with_target_partitions(4)
            .with_batch_size(2);
        let plan = OutputRequirements::new_add_mode().optimize(plan, config.options())?;
        let plan = SizedRequirements::default().optimize(plan, config.options())?;
        let plan = OutputRequirements::new_remove_mode().optimize(plan, config.options())?;
        assert_eq!(plan.output_partitioning().partition_count(), 1);
        collect(
            plan,
            Arc::new(TaskContext::default().with_session_config(config)),
        )
        .await
    }

    #[tokio::test]
    async fn computed_projection_keeps_the_order_after_an_offset() -> Result<()> {
        let input = offset()?;
        let text = CastExpr::new(col("k", &input.schema())?, DataType::Utf8, None);
        let projection = ProjectionExec::try_new(
            [(Arc::new(text) as Arc<dyn PhysicalExpr>, "text".to_owned())],
            input,
        )?;
        let batches = run(Arc::new(projection)).await?;
        let values: Vec<_> = batches
            .iter()
            .flat_map(|b| b.column(0).as_string::<i32>().iter())
            .collect();
        assert_eq!(values, ["3", "4", "5", "6", "7"].map(Some));
        Ok(())
    }

    #[tokio::test]
    async fn an_outer_sort_only_reorders_the_rows_left_after_an_offset() -> Result<()> {
        let batches = run(sorted(offset()?, true)?).await?;
        let values: Vec<_> = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int32Type>().iter())
            .collect();
        assert_eq!(values, [7, 6, 5, 4, 3].map(Some));
        Ok(())
    }
}
