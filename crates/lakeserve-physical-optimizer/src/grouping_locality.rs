//! Estimates what an aggregation's groups cost to bring together, by whether its rows arrive
//! hashed by the key of a join below it.
//!
//! Each partition groups its own rows first, and sends its groups to the partitions that finish
//! them. Where the rows of a group are spread over all partitions, each of them sends the group:
//! more groups than there are rows in a partition are not reduced at all. A join that exchanges
//! its inputs brings the rows of a key together, and with them those of the groups by a column of
//! the table joined on it: a product's name comes from one partition, or from as many as it has
//! products.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::TreeNode;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::HashJoinExec;
use lakeserve_common_datafusion::statistics::Estimates;

use crate::statistics::base_column;
use crate::statistics::column_groups::{grouped_columns_estimate, repeated_groups};

/// The fewest keys for each partition of a join that is exchanged to spare a grouping. Few keys
/// leave some partitions without rows and others with those of several: of 32 each, the fullest
/// partition has about a third more than an even share.
const KEYS_PER_PARTITION: usize = 32;

/// What hashing the rows of an aggregation by a join's key saves it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupingLocality {
    /// The groups that the partitions need not send, of all that they would.
    pub groups: u64,
    /// Whether each group's rows are all in one partition, so that the aggregation finishes them
    /// there and exchanges nothing.
    pub finished: bool,
}

/// What `aggregate`, which groups the rows of each of `partitions` partitions by itself, saves if
/// `join`, below it in its pipeline, exchanges both its inputs by its keys, against rows that
/// arrive in no such order. `None` if it saves nothing, if the join has too few keys to spread the
/// rows over the partitions, or if the statistics do not tell.
pub fn grouping_locality(
    aggregate: &AggregateExec,
    join: &HashJoinExec,
    partitions: usize,
    estimates: &Estimates<'_>,
) -> Result<Option<GroupingLocality>> {
    let input = aggregate.input();
    let group_by = aggregate.group_expr();
    let Some(columns) = group_by
        .expr()
        .iter()
        .map(|(expr, _)| expr.downcast_ref::<Column>().map(Column::index))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let statistics = estimates.statistics(input)?;
    let Some(&rows) = statistics.num_rows.get_value() else {
        return Ok(None);
    };
    let Some(keys) = distinct_keys(join, estimates)? else {
        return Ok(None);
    };
    if keys < partitions.saturating_mul(KEYS_PER_PARTITION) {
        return Ok(None);
    }

    // The columns that the join's build side brings, and which of the join's keys each is.
    let key_leaves = join
        .on()
        .iter()
        .map(|(left, right)| {
            [(join.left(), left), (join.right(), right)].map(|(side, key)| {
                let key = key.downcast_ref::<Column>()?;
                base_column(side, key.index())
            })
        })
        .collect::<Vec<_>>();
    let mut brought = Vec::with_capacity(columns.len());
    let mut key_of = Vec::with_capacity(columns.len());
    for &column in &columns {
        let leaf = base_column(input, column);
        let is = |key: &Option<(&_, usize)>| match (&leaf, key) {
            (Some((leaf, index)), Some((key, key_index))) => {
                Arc::ptr_eq(leaf, key) && index == key_index
            }
            _ => false,
        };
        key_of.push(key_leaves.iter().position(|sides| sides.iter().any(is)));
        brought.push(match leaf {
            Some((leaf, _)) => join.left().exists(|node| Ok(Arc::ptr_eq(node, leaf)))?,
            None => false,
        });
    }

    let sets = group_by.groups();
    let mut now = 0u64;
    let mut then = 0u64;
    let mut finished = !group_by.has_grouping_set();
    for nulls in sets {
        let kept = (0..columns.len()).filter(|&i| !nulls[i]);
        let set = kept.clone().map(|i| columns[i]).collect::<Vec<_>>();
        if set.is_empty() {
            finished = false;
            continue;
        }
        let whole = (0..key_leaves.len()).all(|key| kept.clone().any(|i| key_of[i] == Some(key)));
        finished &= whole;
        let combinations = |columns: &[usize]| -> Result<Option<usize>> {
            if let Some(estimate) = grouped_columns_estimate(input, &statistics, columns, false)? {
                return Ok(Some(estimate));
            }
            Ok(columns.iter().try_fold(1usize, |product, &column| {
                let column = statistics.column_statistics.get(column)?;
                let distinct = *column.distinct_count.get_value()?;
                Some(product.saturating_mul(distinct.max(1)))
            }))
        };
        let Some(groups) = combinations(&set)? else {
            return Ok(None);
        };
        let of_build = kept
            .clone()
            .filter(|&i| brought[i])
            .map(|i| columns[i])
            .collect::<Vec<_>>();
        let values = match (whole, of_build.is_empty()) {
            (true, _) => keys,
            (false, true) => 1,
            (false, false) => match combinations(&of_build)? {
                Some(values) => values.clamp(1, keys),
                None => return Ok(None),
            },
        };
        now = now.saturating_add(sent(groups, rows, partitions, partitions as f64));
        let spread = spread(keys as f64 / values as f64, partitions);
        then = then.saturating_add(sent(groups, rows, partitions, spread));
    }
    let saved = GroupingLocality {
        // Finished where they are, no groups are sent.
        groups: if finished {
            now
        } else {
            now.saturating_sub(then)
        },
        finished,
    };
    Ok((saved.groups > 0).then_some(saved))
}

/// The distinct keys that the output rows of `join` have.
fn distinct_keys(join: &HashJoinExec, estimates: &Estimates<'_>) -> Result<Option<usize>> {
    let mut bound = usize::MAX;
    for (side, left) in [(join.left(), true), (join.right(), false)] {
        let statistics = estimates.statistics(side)?;
        if let Some(&rows) = statistics.num_rows.get_value() {
            bound = bound.min(rows);
        }
        let mut product = Some(1usize);
        for (l, r) in join.on() {
            let key = if left { l } else { r };
            let distinct = key.downcast_ref::<Column>().and_then(|key| {
                let column = statistics.column_statistics.get(key.index())?;
                column.distinct_count.get_value().copied()
            });
            product = product
                .zip(distinct)
                .map(|(product, distinct)| product.saturating_mul(distinct));
        }
        bound = bound.min(product.unwrap_or(usize::MAX));
    }
    Ok((bound < usize::MAX).then_some(bound.max(1)))
}

/// How many of `partitions` the rows of a value reach that has `keys` keys, each of them hashed
/// to one partition.
fn spread(keys: f64, partitions: usize) -> f64 {
    let partitions = partitions.max(1) as f64;
    let missed = (1.0 - 1.0 / partitions).powf(keys.max(1.0));
    (partitions * (1.0 - missed)).clamp(1.0, partitions)
}

/// The groups that `partitions` partitions send, which hold even shares of `rows` rows of `groups`
/// groups, each group in `spread` of the partitions.
fn sent(groups: usize, rows: usize, partitions: usize, spread: f64) -> u64 {
    let partitions = partitions.max(1);
    let here = (groups as f64 * spread / partitions as f64).ceil() as usize;
    let rows = rows.div_ceil(partitions);
    (repeated_groups(here.max(1), rows) as u64)
        .min(rows as u64)
        .saturating_mul(partitions as u64)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use datafusion::common::{JoinType, NullEquality, Result};
    use datafusion::physical_expr::expressions::{Column, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
    use lakeserve_common_datafusion::statistics::Estimates;

    use super::{GroupingLocality, grouping_locality, sent, spread};
    use crate::statistics::statistics_registry;
    use crate::statistics::tests::table;

    /// The partial aggregation of 5 million sales, joined with their 100,000 products, by the
    /// columns `sets` of (0) the product's key, (1) its name, (2) its one of 500 brands and (3)
    /// the sale's product, (4) month and (5) customer of 3 million.
    fn saved(sets: &[&[usize]]) -> Result<Option<GroupingLocality>> {
        saved_over(sets, 8)
    }

    fn saved_over(sets: &[&[usize]], partitions: usize) -> Result<Option<GroupingLocality>> {
        let products = table("p", 100_000, &[100_000, 100_000, 500]);
        let sales = table("s", 5_000_000, &[100_000, 12, 3_000_000]);
        let key =
            |plan: &Arc<dyn ExecutionPlan>| -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
                Arc::new(Column::new(plan.schema().field(0).name(), 0))
            };
        let on = vec![(key(&products), key(&sales))];
        let join = Arc::new(HashJoinExec::try_new(
            products,
            sales,
            on,
            None,
            &JoinType::Inner,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        let schema = join.schema();
        let mut columns = sets.concat();
        columns.sort_unstable();
        columns.dedup();
        let named = |&index: &usize| schema.field(index).name().clone();
        let group = PhysicalGroupBy::new(
            columns
                .iter()
                .map(|index| {
                    (
                        Arc::new(Column::new(&named(index), *index)) as _,
                        named(index),
                    )
                })
                .collect(),
            columns
                .iter()
                .map(|index| {
                    (
                        lit(datafusion::common::ScalarValue::Int64(None)),
                        named(index),
                    )
                })
                .collect(),
            sets.iter()
                .map(|set| columns.iter().map(|column| !set.contains(column)).collect())
                .collect(),
            sets.len() > 1,
        );
        let input = Arc::clone(&join) as Arc<dyn ExecutionPlan>;
        let aggregate =
            AggregateExec::try_new(AggregateMode::Partial, group, vec![], vec![], input, schema)?;
        let estimates = Estimates::with_registry(Some(statistics_registry()));
        grouping_locality(&aggregate, &join, partitions, &estimates)
    }

    #[test]
    fn groups_by_the_joins_key_are_finished_where_they_are() -> Result<()> {
        // By either side's key: each partition would send nearly every product by month.
        for key in [0, 3] {
            let saved = saved(&[&[key, 4]])?.unwrap();
            assert!(saved.finished);
            assert!(saved.groups > 3_000_000, "{saved:?}");
        }
        Ok(())
    }

    #[test]
    fn groups_by_what_the_key_brings_are_sent_by_fewer_partitions() -> Result<()> {
        // A name is one product's, so one partition sends it in place of eight.
        let names = saved(&[&[1]])?.unwrap();
        assert!(!names.finished);
        assert!((690_000..710_000).contains(&names.groups), "{names:?}");
        // The products of a brand are in every partition, as its sales are without the exchange.
        let brands = saved(&[&[2]])?;
        assert!(brands.is_none_or(|saved| saved.groups < 50), "{brands:?}");
        // Neither do groups by the sales' own columns gain.
        assert_eq!(saved(&[&[4]])?, None);
        assert_eq!(saved(&[&[4, 5]])?, None);
        Ok(())
    }

    #[test]
    fn a_join_of_few_keys_does_not_spread_the_rows() -> Result<()> {
        assert!(saved_over(&[&[0, 4]], 3125)?.is_some());
        assert_eq!(saved_over(&[&[0, 4]], 3126)?, None);
        Ok(())
    }

    #[test]
    fn each_grouping_set_counts_by_its_own_columns() -> Result<()> {
        let sets = saved(&[&[1, 4], &[1], &[]])?.unwrap();
        let apart = [saved(&[&[1, 4]])?, saved(&[&[1]])?].map(|saved| saved.unwrap().groups);
        assert_eq!(sets.groups, apart.iter().sum::<u64>());
        // Grouping sets are always finished after an exchange.
        assert!(!saved(&[&[0, 4], &[0]])?.unwrap().finished);
        Ok(())
    }

    #[test]
    fn a_value_reaches_as_many_partitions_as_its_keys() {
        assert!((spread(1.0, 8) - 1.0).abs() < 1e-9);
        assert!((spread(2.0, 8) - 1.875).abs() < 1e-9);
        assert!(spread(100.0, 8) > 7.99);
        assert!((spread(5.0, 1) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn partitions_send_the_groups_that_they_share_once_each() {
        // 1000 groups of a million rows: each of 8 partitions sends them all, or its own.
        assert_eq!(sent(1000, 1_000_000, 8, 8.0), 8000);
        assert_eq!(sent(1000, 1_000_000, 8, 1.0), 1000);
        // More groups than rows: a partition sends about its rows, however they arrive.
        let (apart, together) = (
            sent(1 << 30, 1 << 20, 8, 8.0),
            sent(1 << 30, 1 << 20, 8, 1.0),
        );
        assert!(
            apart <= 1 << 20 && apart - together < 1 << 13,
            "{apart} {together}"
        );
        // TPC-DS q67 at SF 10, the products by month: 5.5 million sales of 1.2 million groups.
        let (apart, together) = (
            sent(1_224_000, 5_500_000, 8, 8.0),
            sent(1_224_000, 5_500_000, 8, 1.0),
        );
        assert!((4_100_000..4_300_000).contains(&apart), "{apart}");
        assert!((1_190_000..1_224_001).contains(&together), "{together}");
    }
}
