//! Whether partitioning a join by its keys clusters the groups of an aggregation above it.

use datafusion::error::Result;

use crate::statistics::column_groups::repeated_groups;

/// A grouping set of an aggregation above a join, as the join's build side sees it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct GroupingSet<C> {
    /// The columns of the build side that the set groups by, sorted and without repeats.
    pub columns: Vec<C>,
    /// The groups of the set's other expressions: the product of their distinct values, if each
    /// is known.
    pub others: Option<usize>,
}

impl<C: Ord + Copy> GroupingSet<C> {
    /// The grouping sets of an aggregation, each the expressions it leaves out (`sets`), where
    /// `columns` are the build side's columns that the expressions take, by expression, and
    /// `distinct` the distinct values of each expression where known.
    pub fn of_sets(
        sets: &[Vec<bool>],
        columns: &[Option<C>],
        distinct: &[Option<usize>],
    ) -> Vec<Self> {
        sets.iter()
            .map(|set| {
                let mut set_columns = vec![];
                let mut others = Some(1usize);
                for (index, null) in set.iter().enumerate() {
                    if *null {
                        continue;
                    }
                    match columns.get(index).copied().flatten() {
                        Some(column) => set_columns.push(column),
                        None => {
                            others = others
                                .zip(distinct.get(index).copied().flatten())
                                .map(|(others, distinct)| others.saturating_mul(distinct.max(1)));
                        }
                    }
                }
                set_columns.sort_unstable();
                set_columns.dedup();
                Self {
                    columns: set_columns,
                    others,
                }
            })
            .collect()
    }
}

/// Whether the partitions of a join by its build `keys` would hold the groups that an aggregation
/// above it makes of its `rows` rows in fewer partitions each than the query's `partitions`, so
/// much that its partial aggregation then keeps at most three quarters of the rows it keeps of the
/// probe's partitions, where every group may reach every partition. A partitioned join is then
/// kept: its output holds each group in few partitions, so the partial aggregation keeps a few
/// rows of each group, where it would keep one in each probe partition. Each row it keeps crosses
/// an exchange and is hashed again by the final aggregation, with its grouping columns, which
/// costs more than moving a row of the probe: a quarter fewer rows pays for the exchange.
///
/// Each grouping set of the aggregation is taken by itself, as a rollup keeps the rows of each.
/// Its groups are the combinations of its columns of the build side that the join's rows reach
/// (Cardenas), times the distinct values of its other expressions, and at most the rows. A group
/// holds the keys of its combination of the build's columns: one where those columns hold the
/// keys, and otherwise its share of the combinations of those columns and the keys among the
/// build's `build_rows` rows, which `combinations` counts after the build's filters, which can
/// leave few combinations of the columns they test, each with many keys. A join on an item's key
/// clusters the groups of item names, not the groups of item categories, nor those of the items of
/// the sales of a customer, which hold a key for each row. Sets whose groups are unknown, or no
/// fewer than the rows, gain nothing.
pub(crate) fn clusters_groups<C: Ord + Clone>(
    rows: usize,
    build_rows: usize,
    keys: &[C],
    sets: &[GroupingSet<C>],
    partitions: usize,
    mut combinations: impl FnMut(&[C]) -> Result<Option<usize>>,
) -> Result<bool> {
    let rows = rows.max(1);
    let build_rows = build_rows.max(1);
    let mut sorted_keys = keys.to_vec();
    sorted_keys.sort_unstable();
    sorted_keys.dedup();
    let build_keys = combinations(&sorted_keys)?.map(|keys| keys.clamp(1, build_rows));
    let (mut shared, mut partitioned) = (0usize, 0usize);
    for set in sets {
        let estimate = match (set.columns.is_empty(), set.others) {
            (false, Some(others)) => combinations(&set.columns)?.map(|combinations| {
                let reached = repeated_groups(combinations.clamp(1, build_rows), rows);
                (reached, others)
            }),
            _ => None,
        };
        let Some((reached, others)) = estimate else {
            // The set's groups take as many rows either way.
            let kept = set
                .others
                .map_or(rows, |others| rows.min(others.saturating_mul(partitions)));
            shared = shared.saturating_add(kept);
            partitioned = partitioned.saturating_add(kept);
            continue;
        };
        let groups = reached.saturating_mul(others).clamp(1, rows);
        let keys_per_combination = if sorted_keys.iter().all(|key| set.columns.contains(key)) {
            Some(1)
        } else {
            let mut both = set.columns.clone();
            both.extend(sorted_keys.iter().cloned());
            both.sort_unstable();
            both.dedup();
            match (build_keys, combinations(&both)?) {
                (Some(build_keys), Some(pairs)) => {
                    let reached_keys = repeated_groups(build_keys, rows) as f64;
                    let pairs = reached_keys * pairs.max(build_keys) as f64 / build_keys as f64;
                    Some((pairs / reached as f64).ceil().max(1.0) as usize)
                }
                _ => None,
            }
        };
        // A group holds no more keys than rows.
        let keys_per_group = keys_per_combination
            .unwrap_or(partitions)
            .min(rows.div_ceil(groups));
        shared = shared.saturating_add(rows.min(groups.saturating_mul(partitions)));
        partitioned = partitioned
            .saturating_add(rows.min(groups.saturating_mul(keys_per_group.min(partitions))));
    }
    Ok(shared.saturating_mul(3) >= partitioned.saturating_mul(4))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// Distinct values of the build's columns 0 (the key, 20,000 values), 1 (a name per key) and
    /// 2 (one of 10 categories), and of their combinations.
    fn combinations(columns: &[usize]) -> Result<Option<usize>> {
        Ok(Some(match columns {
            [0] | [1] | [0, 1] | [0, 2] | [0, 1, 2] => 20_000,
            [2] => 10,
            [1, 2] => 20_000,
            _ => return Ok(None),
        }))
    }

    fn clusters(columns: Vec<usize>) -> bool {
        let sets = [GroupingSet {
            columns,
            others: Some(1),
        }];
        clusters_groups(10_000_000, 20_000, &[0], &sets, 16, combinations).unwrap()
    }

    #[test]
    fn groups_of_the_key_or_a_column_unique_with_it_cluster() {
        assert!(clusters(vec![0]));
        assert!(clusters(vec![1]));
    }

    #[test]
    fn groups_of_a_column_with_many_keys_each_do_not_cluster() {
        assert!(!clusters(vec![2]));
    }

    #[test]
    fn unknown_groups_do_not_cluster() {
        let sets = [GroupingSet {
            columns: vec![0],
            others: None,
        }];
        assert!(!clusters_groups(10_000_000, 20_000, &[0], &sets, 16, combinations).unwrap());
    }
}
