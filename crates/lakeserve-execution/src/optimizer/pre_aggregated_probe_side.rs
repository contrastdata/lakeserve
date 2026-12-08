//! A join of facts that eager aggregation pre-aggregated (see
//! [`eager_aggregation`](super::eager_aggregation)) to a side that the dynamic filters of joins
//! above it reduce builds its hash table from that side, so that the side reduces the facts in
//! turn.
//!
//! A hash join hands the keys of its build side to the scans of its probe side as a dynamic
//! filter, which passes through projections, filters and aggregations grouped by the filtered
//! columns. Joined to facts, a dimension builds, as the facts outnumber it, and its keys then
//! reduce them by all that reduced it, including the dynamic filters of joins above, which
//! statistics do not count. Pre-aggregated, the facts may be estimated as fewer rows than the
//! dimension, and join selection builds them instead: the pre-aggregation then reads every fact
//! row, and those of keys that the dimension drops are pre-aggregated only to find no match.
//! Where the scans of the other side receive a dynamic filter of a join above, that side builds
//! instead, as it would without the pre-aggregation, and the pre-aggregation reads only the facts
//! of keys it keeps. Its hash table holds no more rows than it would have without the
//! pre-aggregation. A join above whose build side reads a whole table, as a dimension joined by
//! its key, is taken to keep every row: the keys of all its rows are those its probe side may
//! hold.
//!
//! Runs after join selection and before dynamic filters are pushed down.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use lakeserve_physical_optimizer::statistics::base_column;

use super::eager_aggregation::PARTIAL_PREFIX;

/// The rule described in the module documentation.
#[derive(Debug, Default)]
pub struct PreAggregatedProbeSide;

impl PhysicalOptimizerRule for PreAggregatedProbeSide {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.join_reordering
            || !config.optimizer.enable_join_dynamic_filter_pushdown
        {
            return Ok(plan);
        }
        let filtered = filtered_scans(&plan)?;
        if filtered.is_empty() {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if !builds_pre_aggregated_facts(join) || pre_aggregated(join.right(), &[]).is_some() {
                return Ok(Transformed::no(node));
            }
            let mut reduced = false;
            join.right().apply(|node| {
                reduced = node.children().is_empty() && filtered.contains(&address(node));
                Ok(if reduced {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            if !reduced {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(
                join.swap_inputs(PartitionMode::Partitioned)?,
            ))
        })
        .map(|result| result.data)
    }

    fn name(&self) -> &str {
        "PreAggregatedProbeSide"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether `join` is a partitioned inner join that builds from facts that eager aggregation
/// pre-aggregated by its keys.
fn builds_pre_aggregated_facts(join: &HashJoinExec) -> bool {
    if join.join_type() != &JoinType::Inner
        || join.partition_mode() != &PartitionMode::Partitioned
        || join.null_aware
    {
        return false;
    }
    join.on()
        .iter()
        .map(|(left, _)| left.downcast_ref::<Column>().map(Column::index))
        .collect::<Option<Vec<_>>>()
        .is_some_and(|keys| pre_aggregated(join.left(), &keys).is_some())
}

/// The scans that the dynamic filter of a hash join reaches: those its probe keys are read from.
/// The joins that build from pre-aggregated facts are left out, as the filters they hand to the
/// other side are the facts' keys, and so are those that build from a whole table.
fn filtered_scans(plan: &Arc<dyn ExecutionPlan>) -> Result<HashSet<usize>> {
    let mut scans = HashSet::new();
    plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>()
            && matches!(
                join.join_type(),
                JoinType::Inner | JoinType::Right | JoinType::LeftSemi | JoinType::RightSemi
            )
            && !builds_pre_aggregated_facts(join)
            && !whole_table(join.left())
        {
            for (_, key) in join.on() {
                if let Some(key) = key.downcast_ref::<Column>()
                    && let Some((scan, _)) = base_column(join.right(), key.index())
                {
                    scans.insert(address(scan));
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(scans)
}

/// Whether `plan` reads a whole table: a scan without a predicate, under operators that pass its
/// rows on as they are.
fn whole_table(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
        return scan
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .is_none_or(|config| config.file_source().filter().is_none());
    }
    let passes_rows = plan.is::<ProjectionExec>()
        || plan.is::<RepartitionExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<CooperativeExec>();
    match plan.children().as_slice() {
        [input] if passes_rows => whole_table(input),
        _ => false,
    }
}

/// The identity of the operator `plan` points to.
fn address(plan: &Arc<dyn ExecutionPlan>) -> usize {
    Arc::as_ptr(plan).cast::<()>() as usize
}

/// The input of the pre-aggregation that `plan` is, through projections of columns, if eager
/// aggregation made it and `keys` of its output are among its grouping columns.
fn pre_aggregated(plan: &Arc<dyn ExecutionPlan>, keys: &[usize]) -> Option<Arc<dyn ExecutionPlan>> {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let keys = keys
            .iter()
            .map(|&key| {
                projection
                    .expr()
                    .get(key)?
                    .expr
                    .downcast_ref::<Column>()
                    .map(Column::index)
            })
            .collect::<Option<Vec<_>>>()?;
        return pre_aggregated(projection.input(), &keys);
    }
    let last = plan.downcast_ref::<AggregateExec>()?;
    if !matches!(
        last.mode(),
        AggregateMode::Final | AggregateMode::FinalPartitioned
    ) || !last
        .aggr_expr()
        .iter()
        .any(|aggregate| aggregate.name().starts_with(PARTIAL_PREFIX))
        || !last.group_expr().is_single()
        || keys
            .iter()
            .any(|&key| key >= last.group_expr().expr().len())
    {
        return None;
    }
    let partial = last.input().downcast_ref::<AggregateExec>()?;
    (*partial.mode() == AggregateMode::Partial).then(|| Arc::clone(partial.input()))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::common::{NullEquality, ScalarValue};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::filter::FilterExec;

    use super::*;

    fn scan(columns: Vec<(&str, ArrayRef)>) -> Arc<dyn ExecutionPlan> {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None).unwrap()
    }

    fn ints(name: &str, rows: i64) -> (&str, ArrayRef) {
        (name, Arc::new(Int64Array::from_iter_values(0..rows)) as _)
    }

    /// Ten thousand sales of a thousand customers.
    fn sales() -> Arc<dyn ExecutionPlan> {
        scan(vec![
            (
                "customer",
                Arc::new(Int64Array::from_iter_values((0..10_000).map(|i| i % 1_000))) as _,
            ),
            ints("amount", 10_000),
        ])
    }

    /// A thousand customers with their names.
    fn customers() -> Arc<dyn ExecutionPlan> {
        scan(vec![
            ints("c_key", 1_000),
            (
                "name",
                Arc::new(StringArray::from_iter_values(
                    (0..1_000).map(|i| format!("c{i}")),
                )) as _,
            ),
        ])
    }

    /// The sum of `amount` of the sales by customer, named as eager aggregation names it if
    /// `eager`.
    fn sales_by_customer(eager: bool) -> Arc<dyn ExecutionPlan> {
        let input = sales();
        let schema = input.schema();
        let column = |name: &str| -> Arc<dyn PhysicalExpr> {
            Arc::new(Column::new_with_schema(name, &schema).unwrap())
        };
        let name = if eager { "__eager_partial_0" } else { "total" };
        let sum = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![column("amount")])
                .schema(Arc::clone(&schema))
                .alias(name)
                .build()
                .unwrap(),
        );
        let group_by = PhysicalGroupBy::new_single(vec![(column("customer"), "customer".into())]);
        let partial = AggregateExec::try_new(
            AggregateMode::Partial,
            group_by.clone(),
            vec![Arc::clone(&sum)],
            vec![None],
            input,
            Arc::clone(&schema),
        )
        .unwrap();
        Arc::new(
            AggregateExec::try_new(
                AggregateMode::FinalPartitioned,
                group_by.as_final(),
                vec![sum],
                vec![None],
                Arc::new(partial),
                schema,
            )
            .unwrap(),
        )
    }

    /// The inner join of `left` and `right` on their columns named `keys`, building from `left`.
    fn join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        keys: (&str, &str),
    ) -> Arc<dyn ExecutionPlan> {
        let on = vec![(
            Arc::new(Column::new_with_schema(keys.0, &left.schema()).unwrap()) as _,
            Arc::new(Column::new_with_schema(keys.1, &right.schema()).unwrap()) as _,
        )];
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::Inner,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    /// The customers of the sums that a join above filters by `key` to those of a table that
    /// `reduced` or not.
    fn picked_by(eager: bool, key: &str, reduced: bool) -> Arc<dyn ExecutionPlan> {
        let sums = join(sales_by_customer(eager), customers(), ("customer", "c_key"));
        let mut picked = scan(vec![ints("picked", 1_000)]);
        if reduced {
            let schema = picked.schema();
            let predicate = Arc::new(BinaryExpr::new(
                Arc::new(Column::new_with_schema("picked", &schema).unwrap()),
                Operator::Lt,
                Arc::new(Literal::new(ScalarValue::Int64(Some(10)))),
            ));
            picked = Arc::new(FilterExec::try_new(predicate, picked).unwrap());
        }
        join(picked, sums, ("picked", key))
    }

    fn picked(eager: bool, key: &str) -> Arc<dyn ExecutionPlan> {
        picked_by(eager, key, true)
    }

    /// What the deepest hash join of `plan` builds from.
    fn deepest_build_side(plan: &Arc<dyn ExecutionPlan>) -> String {
        let mut found = String::new();
        plan.apply(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                found = displayable(join.left().as_ref()).one_line().to_string();
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        found
    }

    fn optimized(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        PreAggregatedProbeSide
            .optimize(plan, &ConfigOptions::default())
            .unwrap()
    }

    #[test]
    fn a_dimension_that_a_join_above_filters_builds_where_the_facts_are_pre_aggregated() {
        let plan = optimized(picked(true, "c_key"));
        let build = deepest_build_side(&plan);
        assert!(build.starts_with("DataSourceExec"), "{build}");
        // The columns stay as they were.
        assert_eq!(plan.schema(), picked(true, "c_key").schema());
    }

    #[test]
    fn a_dimension_that_no_join_filters_is_probed() {
        let plan = join(sales_by_customer(true), customers(), ("customer", "c_key"));
        let build = deepest_build_side(&optimized(plan));
        assert!(build.starts_with("AggregateExec"), "{build}");
    }

    #[test]
    fn a_join_above_that_builds_from_a_whole_table_reduces_no_dimension() {
        let build = deepest_build_side(&optimized(picked_by(true, "c_key", false)));
        assert!(build.starts_with("AggregateExec"), "{build}");
    }

    #[test]
    fn a_join_above_that_filters_the_facts_keeps_them_built() {
        let build = deepest_build_side(&optimized(picked(true, "customer")));
        assert!(build.starts_with("AggregateExec"), "{build}");
    }

    #[test]
    fn only_pre_aggregations_of_eager_aggregation_are_probed() {
        let build = deepest_build_side(&optimized(picked(false, "c_key")));
        assert!(build.starts_with("AggregateExec"), "{build}");
    }
}
