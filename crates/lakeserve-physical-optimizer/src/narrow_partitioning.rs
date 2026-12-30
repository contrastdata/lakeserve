use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::fingerprint::{Fingerprint, InQueryFingerprint};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, replace_children_if_necessary};
use lakeserve_common_datafusion::fingerprint::{fingerprint_salt, plan_in_query_fingerprints};
use lakeserve_common_datafusion::statistics::Estimates;
use lakeserve_common_datafusion::utils::plan::node_id;

use crate::statistics::column_groups::grouped_columns_estimate;
use crate::statistics::session_statistics;

/// The fewest distinct values, for each partition, of the keys that the groups of an aggregate are
/// partitioned by in place of all of its keys. Few values leave some partitions without rows and
/// others with those of several: of 32 each, the fullest partition has about a third more than an
/// even share.
const VALUES_PER_PARTITION: usize = 32;

/// Partitions the input of a final aggregate on the grouping keys that a node above it partitions
/// the groups by again. Each group still lies in one partition, so the exchange between the two
/// goes away.
///
/// The rows then spread over the partitions only as far as those keys tell them apart. A hash join
/// is partitioned because its build side is large, so its keys usually tell many apart, and its
/// runtime filters reach the rows before they are grouped. A window may partition by keys of few
/// values, such as a team: its aggregate is narrowed if the keys are estimated to have
/// [`VALUES_PER_PARTITION`]. So is one below any other node, but not an aggregate that the plan
/// holds several times, as a common table expression that windows of different keys read: its
/// copies are computed once (`lakeserve.reuse.shared_subplans`) while they are the same.
#[derive(Debug, Default)]
pub struct NarrowAggregatePartitioning;

impl PhysicalOptimizerRule for NarrowAggregatePartitioning {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = plan.transform_up(narrow_join_inputs)?.data;
        if !plan.exists(|node| Ok(Narrowing::of(node).is_some()))? {
            return Ok(plan);
        }
        let statistics = session_statistics(context);
        let repeated = repeated_aggregates(&plan, context.config_options());
        // From the top, so that the nodes under one that changes are still those of `repeated`.
        Ok(plan
            .transform_down(|node| {
                let Some(narrowing) = Narrowing::of(&node) else {
                    return Ok(Transformed::no(node));
                };
                if repeated.contains(&node_id(narrowing.aggregate))
                    || !narrowing.spreads(statistics.estimates())?
                {
                    return Ok(Transformed::no(node));
                }
                Ok(Transformed::yes(narrowing.apply()?))
            })?
            .data)
    }

    fn name(&self) -> &str {
        "NarrowAggregatePartitioning"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `plan`, if it is a partitioned hash join, over inputs without the exchanges that partition the
/// groups of aggregates again.
fn narrow_join_inputs(plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(Transformed::no(plan));
    };
    if *join.partition_mode() != PartitionMode::Partitioned {
        return Ok(Transformed::no(plan));
    }
    let narrowed = |side| Narrowing::of(side).map(|side| side.apply()).transpose();
    let (left, right) = (narrowed(join.left())?, narrowed(join.right())?);
    if left.is_none() && right.is_none() {
        return Ok(Transformed::no(plan));
    }
    let children = vec![
        left.unwrap_or_else(|| Arc::clone(join.left())),
        right.unwrap_or_else(|| Arc::clone(join.right())),
    ];
    Ok(Transformed::yes(replace_children_if_necessary(
        plan, children,
    )?))
}

/// The final aggregates that `plan` holds more than once, by [`node_id`].
fn repeated_aggregates(plan: &Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> HashSet<usize> {
    fn walk(
        plan: &Arc<dyn ExecutionPlan>,
        fingerprint: &InQueryFingerprint,
        copies: &mut HashMap<Fingerprint, Vec<usize>>,
    ) {
        if let Some(aggregate) = plan.downcast_ref::<AggregateExec>()
            && *aggregate.mode() == AggregateMode::FinalPartitioned
            && let Ok((digest, _)) = &fingerprint.key
        {
            copies.entry(*digest).or_default().push(node_id(plan));
        }
        for (child, input) in plan.children().into_iter().zip(&fingerprint.inputs) {
            walk(child, input, copies);
        }
    }
    let mut copies = HashMap::new();
    // Only compared with one another.
    let salt = fingerprint_salt(config);
    walk(
        plan,
        &plan_in_query_fingerprints(plan.as_ref(), &salt),
        &mut copies,
    );
    let repeated = copies.into_values().filter(|copies| copies.len() > 1);
    repeated.flatten().collect()
}

/// A hash exchange of the groups of a final aggregate by some of their keys, passed on by
/// projections of columns, that partitioning the aggregate's own input by those keys spares.
struct Narrowing<'a> {
    /// The projections between the exchange and the aggregate, from the top.
    projections: Vec<&'a Arc<dyn ExecutionPlan>>,
    aggregate: &'a Arc<dyn ExecutionPlan>,
    /// What the aggregate's own exchange reads.
    input: &'a Arc<dyn ExecutionPlan>,
    /// The aggregate's output columns that the exchange hashes, and the keys they are.
    columns: Vec<usize>,
    keys: Vec<PhysicalExprRef>,
    partitions: usize,
}

impl<'a> Narrowing<'a> {
    fn of(plan: &'a Arc<dyn ExecutionPlan>) -> Option<Self> {
        let outer = plan.downcast_ref::<RepartitionExec>()?;
        let Partitioning::Hash(keys, partitions) = outer.partitioning() else {
            return None;
        };
        if outer.preserve_order() {
            return None;
        }
        let column = |expr: &PhysicalExprRef| expr.downcast_ref::<Column>().map(Column::index);
        let mut columns = keys.iter().map(column).collect::<Option<Vec<_>>>()?;
        let mut projections = vec![];
        let mut input = outer.input();
        while let Some(projection) = input.downcast_ref::<ProjectionExec>() {
            columns = columns
                .iter()
                .map(|&c| column(&projection.expr().get(c)?.expr))
                .collect::<Option<Vec<_>>>()?;
            projections.push(input);
            input = projection.input();
        }
        let aggregate = input.downcast_ref::<AggregateExec>()?;
        if *aggregate.mode() != AggregateMode::FinalPartitioned
            || !aggregate.group_expr().is_single()
        {
            return None;
        }
        let inner = aggregate.input().downcast_ref::<RepartitionExec>()?;
        if inner.preserve_order()
            || !matches!(inner.partitioning(), Partitioning::Hash(_, n) if n == partitions)
        {
            return None;
        }
        let groups = aggregate.group_expr().expr();
        let keys = columns
            .iter()
            .map(|&c| groups.get(c).map(|(expr, _)| Arc::clone(expr)))
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            projections,
            aggregate: input,
            input: inner.input(),
            columns,
            keys,
            partitions: *partitions,
        })
    }

    /// Whether the keys are estimated to have the values to spread the rows over the partitions.
    fn spreads(&self, estimates: &Estimates<'_>) -> Result<bool> {
        let statistics = estimates.statistics(self.aggregate)?;
        let values = grouped_columns_estimate(self.aggregate, &statistics, &self.columns, false)?;
        Ok(values
            .is_some_and(|values| values >= self.partitions.saturating_mul(VALUES_PER_PARTITION)))
    }

    /// The groups, partitioned by the keys once.
    fn apply(&self) -> Result<Arc<dyn ExecutionPlan>> {
        let exchange: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            Arc::clone(self.input),
            Partitioning::Hash(self.keys.clone(), self.partitions),
        )?);
        let mut plan = replace_children_if_necessary(Arc::clone(self.aggregate), vec![exchange])?;
        for projection in self.projections.iter().rev() {
            plan = replace_children_if_necessary(Arc::clone(projection), vec![plan])?;
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::stats::Precision;
    use datafusion::common::{ColumnStatistics, Statistics};
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::{ExecutionPlanProperties, displayable};
    use datafusion_datasource::PartitionedFile;

    use super::*;

    fn column(
        plan: &Arc<dyn ExecutionPlan>,
        index: usize,
    ) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
        Arc::new(Column::new(plan.schema().field(index).name(), index))
    }

    /// Groups by (`a`, `b`) in 4 partitions, then a projection to (`b`, `a`) hashed on `key` of it
    /// into `partitions`.
    fn grouped(key: usize, partitions: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let scan: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]))));
        let by = |plan: &Arc<dyn ExecutionPlan>| {
            PhysicalGroupBy::new_single(
                (0..2)
                    .map(|i| (column(plan, i), plan.schema().field(i).name().clone()))
                    .collect(),
            )
        };
        let partial: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            by(&scan),
            vec![],
            vec![],
            Arc::clone(&scan),
            scan.schema(),
        )?);
        let exchange: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            Arc::clone(&partial),
            Partitioning::Hash(vec![column(&partial, 0), column(&partial, 1)], 4),
        )?);
        let last: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::FinalPartitioned,
            by(&exchange),
            vec![],
            vec![],
            exchange,
            scan.schema(),
        )?);
        let swapped: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            [1, 0].map(|i| datafusion::physical_plan::projection::ProjectionExpr {
                expr: column(&last, i),
                alias: last.schema().field(i).name().clone(),
            }),
            last,
        )?);
        Ok(Arc::new(RepartitionExec::try_new(
            Arc::clone(&swapped),
            Partitioning::Hash(vec![column(&swapped, key)], partitions),
        )?))
    }

    /// A partitioned join of `probe` with a scan of `a` hashed into 4 partitions.
    fn joined(probe: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let scan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![Field::new(
                "a",
                DataType::Int64,
                true,
            )]))));
        let build: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
            Arc::clone(&scan),
            Partitioning::Hash(vec![column(&scan, 0)], 4),
        )?);
        let on = vec![(column(&build, 0), column(&probe, 1))];
        Ok(Arc::new(HashJoinExec::try_new(
            build,
            probe,
            on,
            None,
            &datafusion::common::JoinType::Inner,
            None,
            PartitionMode::Partitioned,
            datafusion::common::NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    /// A scan of a million rows of file `name`, whose `a` has `values` values and `b` 365.
    fn file(name: &str, values: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let distinct = |distinct| ColumnStatistics {
            distinct_count: Precision::Inexact(distinct),
            null_count: Precision::Exact(0),
            ..ColumnStatistics::new_unknown()
        };
        let statistics = Statistics {
            num_rows: Precision::Exact(1_000_000),
            total_byte_size: Precision::Exact(16_000_000),
            column_statistics: vec![distinct(values), distinct(365)],
        };
        // A file that a fingerprint can tell from others.
        let mut file = PartitionedFile::new(name, 16_000_000);
        file.object_meta.e_tag = Some(name.to_string());
        let source = Arc::new(ParquetSource::new(schema));
        let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
            .with_statistics(statistics)
            .with_file(file)
            .build();
        DataSourceExec::from_data_source(config)
    }

    /// The groups by both columns of [`file`], hashed by `a` into 8 partitions as a window by it
    /// needs them.
    fn windowed(name: &str, values: usize) -> Result<Arc<dyn ExecutionPlan>> {
        let scan = file(name, values);
        let schema = scan.schema();
        let hashed = |input: Arc<dyn ExecutionPlan>, keys: &[usize]| -> Result<Arc<_>> {
            let keys = keys.iter().map(|&key| column(&input, key)).collect();
            RepartitionExec::try_new(input, Partitioning::Hash(keys, 8)).map(Arc::new)
        };
        let grouped = |mode, input: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
            let keys = (0..2).map(|i| (column(&input, i), input.schema().field(i).name().clone()));
            let by = PhysicalGroupBy::new_single(keys.collect());
            let schema = Arc::clone(&schema);
            Ok(Arc::new(AggregateExec::try_new(
                mode,
                by,
                vec![],
                vec![],
                input,
                schema,
            )?))
        };
        let partial = grouped(AggregateMode::Partial, scan)?;
        let last = grouped(AggregateMode::FinalPartitioned, hashed(partial, &[0, 1])?)?;
        Ok(hashed(last, &[0])?)
    }

    fn exchanges(plan: &Arc<dyn ExecutionPlan>) -> Result<usize> {
        let mut exchanges = 0;
        plan.apply(|node| {
            exchanges += usize::from(node.is::<RepartitionExec>());
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        Ok(exchanges)
    }

    fn optimized(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut config = ConfigOptions::new();
        config.optimizer.use_statistics_registry = true;
        NarrowAggregatePartitioning.optimize(plan, &config)
    }

    #[test]
    fn groups_are_partitioned_once_by_a_key_of_many_values() -> Result<()> {
        // 256 values are 32 for each of 8 partitions.
        for (values, expected) in [(100_000, 1), (256, 1), (255, 2)] {
            let plan = optimized(windowed("t", values)?)?;
            assert_eq!(exchanges(&plan)?, expected, "{values}");
            let hash = plan.output_partitioning().to_string();
            assert!(
                hash.starts_with("Hash([") && hash.ends_with("@0], 8)"),
                "{hash}"
            );
        }
        Ok(())
    }

    #[test]
    fn groups_that_a_plan_reads_twice_stay_as_they_are() -> Result<()> {
        let both = |names: [&str; 2]| -> Result<Arc<dyn ExecutionPlan>> {
            let inputs = names.map(|name| windowed(name, 100_000));
            let inputs = inputs.into_iter().collect::<Result<Vec<_>>>()?;
            UnionExec::try_new(inputs)
        };
        assert_eq!(exchanges(&optimized(both(["s", "t"])?)?)?, 2);
        // One of the copies may be read by other keys, and is then computed again.
        assert_eq!(exchanges(&optimized(both(["t", "t"])?)?)?, 4);
        Ok(())
    }

    #[test]
    fn groups_a_partitioned_join_partitions_again_by_one_of_their_keys_are_partitioned_by_it_once()
    -> Result<()> {
        let plan =
            NarrowAggregatePartitioning.optimize(joined(grouped(1, 4)?)?, &ConfigOptions::new())?;
        let probe = plan.children()[1];
        assert!(probe.is::<ProjectionExec>());
        assert_eq!(
            probe.output_partitioning().to_string(),
            "Hash([a@1], 4)",
            "{}",
            displayable(plan.as_ref()).indent(true)
        );
        assert_eq!(exchanges(probe)?, 1);

        for unchanged in [joined(grouped(1, 8)?)?, grouped(1, 4)?] {
            let optimized = NarrowAggregatePartitioning
                .optimize(Arc::clone(&unchanged), &ConfigOptions::new())?;
            assert!(Arc::ptr_eq(&optimized, &unchanged));
        }
        Ok(())
    }
}
