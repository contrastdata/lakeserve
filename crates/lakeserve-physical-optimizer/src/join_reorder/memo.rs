//! The join orders the reorder found, by everything it found them from, so that a region planned
//! again from the same inputs takes its join order without enumerating join orders again.
//!
//! Enumeration is a function of the query graph (its relations, their statistics and estimates,
//! its edges), the reorder's options, and what the history observed of the graph's joins. A
//! region's key hashes all of them, so a key that matches is the same enumeration: repeated
//! queries, and the parts that queries share, plan their join orders once. The key changes with
//! anything enumeration reads, such as the rows the history observes of a scan or a join, and
//! then the region is enumerated afresh. A graph whose observed joins the history could not find
//! before planning reads the history as enumeration goes, and is not kept.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, LazyLock, Mutex};

use datafusion::common::Statistics;
use datafusion::physical_plan::displayable;
use lakeserve_common_datafusion::history::{Feedback, describe};

use crate::join_reorder::JoinReorderOptions;
use crate::join_reorder::dp_plan::DPPlan;
use crate::join_reorder::enumerator::RegionGrouping;
use crate::join_reorder::graph::QueryGraph;
use crate::join_reorder::join_set::JoinSet;

/// The most regions kept; the least recently used go first.
const MAX_REGIONS: usize = 1024;

/// The plans of the sets of a region's join order, by the region's key.
type JoinOrder = Arc<Vec<(JoinSet, Arc<DPPlan>)>>;

#[derive(Default)]
struct Regions {
    orders: HashMap<Key, (u64, JoinOrder)>,
    clock: u64,
}

static REGIONS: LazyLock<Mutex<Regions>> = LazyLock::new(Mutex::default);

/// The graph (including its leaf statistics) and the observations of joins used to cost it.
/// The twin costs the same graph without those observations. Both orders share the memo's bound.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Key {
    graph: u64,
    joins: Option<u64>,
}

impl Key {
    pub fn without_observed_joins(self) -> Self {
        Self {
            joins: None,
            ..self
        }
    }
}

/// The key of the enumeration of `graph` with `options`, below an aggregation that groups its
/// rows by `grouping`, given what the history observed of its joins (`None` if planning keeps no
/// history).
pub(crate) fn key(
    graph: &QueryGraph,
    options: &JoinReorderOptions,
    grouping: Option<&RegionGrouping>,
    observed: Option<&[(JoinSet, Feedback)]>,
) -> Key {
    let mut hasher = DefaultHasher::new();
    format!(
        "{:?}",
        JoinReorderOptions {
            history: None,
            ..options.clone()
        }
    )
    .hash(&mut hasher);
    format!("{grouping:?}").hash(&mut hasher);
    for relation in &graph.relations {
        relation.relation_id.hash(&mut hasher);
        relation.initial_cardinality.to_bits().hash(&mut hasher);
        relation.base_cardinality.to_bits().hash(&mut hasher);
        hash_statistics(&relation.statistics, &mut hasher);
        relation.session_statistics.is_some().hash(&mut hasher);
        if let Some(statistics) = &relation.session_statistics {
            hash_statistics(statistics, &mut hasher);
        }
        // A relation the history describes is known by its key (what it reads and keeps);
        // another by its plan.
        let description = describe(relation.plan.as_ref());
        match description.as_ref().and_then(|d| d.leaf()) {
            Some(leaf) => {
                leaf.key.hash(&mut hasher);
                for table in &leaf.tables {
                    (&table.table, table.snapshot).hash(&mut hasher);
                }
            }
            None => displayable(relation.plan.as_ref())
                .indent(true)
                .to_string()
                .hash(&mut hasher),
        }
        for field in relation.plan.schema().fields() {
            field.name().hash(&mut hasher);
            field.data_type().hash(&mut hasher);
        }
    }
    for edge in &graph.edges {
        edge.join_set.bits().hash(&mut hasher);
        edge.left_endpoint.bits().hash(&mut hasher);
        edge.right_endpoint.bits().hash(&mut hasher);
        format!(
            "{:?} {:?} {}",
            edge.join_type, edge.null_equality, edge.filter
        )
        .hash(&mut hasher);
    }
    let graph = hasher.finish();
    let joins = observed.map(|observed| {
        let mut hasher = DefaultHasher::new();
        if let Some(history) = &options.history {
            history.options().switch_margin.to_bits().hash(&mut hasher);
        }
        let mut observed = observed.to_vec();
        observed.sort_by_key(|(set, _)| set.bits());
        for (set, feedback) in observed {
            let (rows, exact) = match feedback {
                Feedback::Exact(rows) => (rows, true),
                Feedback::AtLeast(rows) => (rows, false),
            };
            (set.bits(), rows.to_bits(), exact).hash(&mut hasher);
        }
        hasher.finish()
    });
    Key { graph, joins }
}

/// Hashes what enumeration reads of `statistics`.
fn hash_statistics(statistics: &Statistics, hasher: &mut impl Hasher) {
    statistics.num_rows.get_value().hash(hasher);
    statistics.total_byte_size.get_value().hash(hasher);
    for column in &statistics.column_statistics {
        column.distinct_count.get_value().hash(hasher);
        column.null_count.get_value().hash(hasher);
        column.min_value.get_value().hash(hasher);
        column.max_value.get_value().hash(hasher);
        column.byte_size.get_value().hash(hasher);
    }
}

/// The join order kept for `key`, if any.
pub(crate) fn get(key: Key) -> Option<JoinOrder> {
    let mut regions = REGIONS.lock().ok()?;
    regions.clock += 1;
    let clock = regions.clock;
    let (used, order) = regions.orders.get_mut(&key)?;
    *used = clock;
    Some(Arc::clone(order))
}

/// Keeps `order`, the plans of the sets of the join order found for `key`, without their
/// statistics.
///
/// The memo is the process's and outlives the query that planned the order, but the statistics
/// of a plan know the leaves of the query's plan that its columns come from, and with them
/// whatever those leaves hold, such as the rows that a CTE buffered and the memory that the
/// query reserved for them. Reconstruction reads the order alone, and a comparison against
/// another order costs it again with the current query's estimates.
pub(crate) fn put(key: Key, order: Vec<(JoinSet, Arc<DPPlan>)>) {
    let order = order
        .into_iter()
        .map(|(set, plan)| {
            let plan = match plan.statistics {
                Some(_) => Arc::new(DPPlan {
                    statistics: None,
                    ..DPPlan::clone(&plan)
                }),
                None => plan,
            };
            (set, plan)
        })
        .collect();
    let Ok(mut regions) = REGIONS.lock() else {
        return;
    };
    regions.clock += 1;
    let clock = regions.clock;
    if regions.orders.len() >= MAX_REGIONS
        && !regions.orders.contains_key(&key)
        && let Some(oldest) = regions
            .orders
            .iter()
            .min_by_key(|(_, (used, _))| *used)
            .map(|(key, _)| *key)
    {
        regions.orders.remove(&oldest);
    }
    regions.orders.insert(key, (clock, Arc::new(order)));
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::join_reorder::cardinality_estimator::SetStatistics;
    use crate::join_reorder::dp_plan::DPPlan;

    #[test]
    fn a_region_is_kept_by_what_it_was_planned_from() {
        let graph = QueryGraph::new();
        let options = JoinReorderOptions::default();
        let set = JoinSet::new_singleton(0).unwrap();
        let without = key(&graph, &options, None, None);
        let observed = [(set, Feedback::Exact(10.0))];
        let with = key(&graph, &options, None, Some(&observed));
        // What the history observed is part of the key, and so is what it observed it to be.
        assert_ne!(without, with);
        assert_eq!(without, with.without_observed_joins());
        assert_ne!(
            with,
            key(
                &graph,
                &options,
                None,
                Some(&[(set, Feedback::AtLeast(10.0))])
            )
        );
        assert_eq!(with, key(&graph, &options, None, Some(&observed)));
        let other = JoinReorderOptions {
            emit_threshold: options.emit_threshold + 1,
            ..options.clone()
        };
        assert_ne!(without, key(&graph, &other, None, None));

        let plan = Arc::new(DPPlan::new_leaf(0, 10.0).unwrap());
        put(with, vec![(set, Arc::clone(&plan))]);
        let order = get(with).unwrap();
        assert_eq!(order.len(), 1);
        assert!(Arc::ptr_eq(&order[0].1, &plan));
        assert!(get(without).is_none());
    }

    #[test]
    fn a_kept_order_holds_nothing_of_the_statistics_it_was_planned_with() {
        let set = JoinSet::new_singleton(0).unwrap();
        let statistics = Arc::new(SetStatistics::of_rows(10.0));
        let plan = DPPlan::new_leaf(0, 10.0)
            .unwrap()
            .with_statistics(Arc::clone(&statistics));
        let key = Key {
            graph: u64::MAX - 1,
            joins: None,
        };
        put(key, vec![(set, Arc::new(plan))]);
        // The statistics reach the leaves of the query that planned the order.
        assert_eq!(Arc::strong_count(&statistics), 1);
        let order = get(key).unwrap();
        assert_eq!(order[0].0, set);
        assert!(order[0].1.statistics.is_none());
        assert_eq!(order[0].1.cardinality, 10.0);
    }
}
