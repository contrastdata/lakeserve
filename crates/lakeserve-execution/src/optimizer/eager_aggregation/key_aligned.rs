//! Eager aggregation of facts grouped by the keys of the dimensions they are joined to.
//!
//! ```text
//! Aggregate(c.key, [sum(s.x)])               Aggregate(c.key, [sum(p)])
//!   Join(s.day = d.key)                        Join(s.cust = c.key)
//!     Join(s.cust = c.key)            =>         Aggregate([s.cust], [sum(s.x) AS p])
//!       s                                          Join(s.day = d.key)
//!       c                                            s
//!     Filter(d.year = 2000)                          Filter(d.year = 2000)
//!       d                                              d
//!                                                c
//! ```
//!
//! An aggregate whose group columns on a dimension are all keys that the dimension is joined on
//! to the facts groups the joined rows by the facts' keys, value for value. Pre-aggregating the
//! facts by those keys then takes nothing away from the aggregate above: it sees one row per key
//! where it saw every joined row, so the aggregation moves below the join instead of being done
//! twice, and the join meets a row per key instead of a row per fact. The partial aggregation
//! before the exchange may give up on many groups, as it would have above; what pays is that the
//! join and the aggregate above see the keys once. The other rewrites ask that each partition
//! shrink, or that the aggregate above group by strings, because there the aggregate above still
//! sees every row its groups have; here it does not.
//!
//! The dimensions are the inputs that hold group columns, all of them keys joined to the facts,
//! and read a whole table, so that no dimension filters the facts after the rewrite more than
//! before. The facts are the inputs holding the aggregated columns and every other input, joined
//! to them before the pre-aggregation as they were: a date table filtered to a year still filters
//! the sales it is joined to. As the other rewrites, it is exact for SUM, COUNT, MIN and MAX, an
//! aggregate's argument being an expression that cannot fail on the fact rows the dimensions
//! would have dropped.
//!
//! It applies where the facts, by statistics, are at least [`MIN_ROWS`] rows and
//! [`MIN_KEY_REDUCTION`] times as many as the combinations of their keys: by the distinct counts
//! of the keys, or else, for a key a dimension is joined on, the rows of the dimension.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::{Column, Result};
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan};
use lakeserve_function::infallible::cannot_fail;

use super::cardinality::Cardinality;
use super::fact_joins::{JoinGraph, join_graph, join_inputs};
use super::{
    MIN_ROWS, PARTIAL_PREFIX, final_aggregate, pushable_aggregates, restore_output, table_scan,
};

/// How many times fewer combinations of their keys there must be than fact rows.
const MIN_KEY_REDUCTION: u64 = 4;

/// `aggregate` with its aggregates computed in part over the facts of the joins under it, grouped
/// by the keys of the dimensions its groups come from, if that is exact and pays.
pub(super) fn rewrite(aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
    let Some(graph) = join_graph(&aggregate.input) else {
        return Ok(None);
    };
    let Some(groups) = super::column_groups(aggregate) else {
        return Ok(None);
    };
    if groups.is_empty() {
        return Ok(None);
    }
    let input_schema = aggregate.input.schema();
    let Some(pushable) =
        pushable_aggregates(aggregate, &|arg| cannot_fail(arg, input_schema.as_ref()))
    else {
        return Ok(None);
    };
    let input_of = |column: &Column| {
        graph
            .inputs
            .iter()
            .position(|input| input.schema().has_column(column))
    };
    let mut aggregated = HashSet::new();
    for p in &pushable {
        for arg in &p.func.params.args {
            for column in arg.column_refs() {
                let Some(input) = input_of(column) else {
                    return Ok(None);
                };
                aggregated.insert(input);
            }
        }
    }
    // COUNT(*) alone tells no input the facts are.
    if aggregated.is_empty() {
        return Ok(None);
    }
    let Some(dimensions) = dimensions(&graph, &groups, &aggregated, &input_of) else {
        return Ok(None);
    };
    let facts: HashSet<usize> = (0..graph.inputs.len())
        .filter(|i| !dimensions.contains(i))
        .collect();
    if !connected(&graph, &facts, &input_of) {
        return Ok(None);
    }
    // The fact columns the dimensions are joined on, then the group columns the facts hold.
    let mut keys = Vec::<Column>::new();
    for (left, right) in &graph.pairs {
        let (Some(l), Some(r)) = (input_of(left), input_of(right)) else {
            return Ok(None);
        };
        let key = match (facts.contains(&l), facts.contains(&r)) {
            (true, false) => left,
            (false, true) => right,
            _ => continue,
        };
        if !keys.contains(key) {
            keys.push(key.clone());
        }
    }
    for group in &groups {
        if input_of(group).is_some_and(|input| facts.contains(&input)) && !keys.contains(group) {
            keys.push(group.clone());
        }
    }
    let fact_inputs: Vec<usize> = (0..graph.inputs.len())
        .filter(|i| facts.contains(i))
        .collect();
    let Some(fact_join) = join_inputs(&graph, fact_inputs.iter().map(|&i| graph.inputs[i].clone()))
    else {
        return Ok(None);
    };
    if !pays(&graph, &fact_join, &keys, &dimensions, &input_of) {
        return Ok(None);
    }

    let partial_names = (0..pushable.len())
        .map(|i| format!("{PARTIAL_PREFIX}{i}"))
        .collect::<Vec<_>>();
    // A plan that does not build, as for a column named like a partial, is left as it is.
    let Ok(pre_aggregated) = Aggregate::try_new(
        Arc::new(fact_join),
        keys.into_iter().map(Expr::Column).collect(),
        pushable
            .iter()
            .zip(&partial_names)
            .map(|(p, name)| Expr::AggregateFunction(p.func.clone()).alias(name))
            .collect(),
    ) else {
        return Ok(None);
    };
    let pre_aggregated = Arc::new(LogicalPlan::Aggregate(pre_aggregated));
    let rest = std::iter::once(pre_aggregated).chain(
        (0..graph.inputs.len())
            .filter(|i| dimensions.contains(i))
            .map(|i| graph.inputs[i].clone()),
    );
    let Some(joined) = join_inputs(&graph, rest) else {
        return Ok(None);
    };
    let final_names = (0..pushable.len())
        .map(|i| format!("__eager_final_{i}"))
        .collect::<Vec<_>>();
    let Ok(aggregated) = final_aggregate(joined, &groups, &pushable, &partial_names, &final_names)
    else {
        return Ok(None);
    };
    let Ok(projection) = restore_output(aggregated, groups, &pushable, &final_names) else {
        return Ok(None);
    };
    if projection
        .schema()
        .has_equivalent_names_and_types(&aggregate.schema)
        .is_err()
    {
        return Ok(None);
    }
    Ok(Some(projection))
}

/// The dimensions: the inputs not aggregated that hold a group column, if each reads a whole
/// table, every group column it holds is a key it is joined on to an input that is no dimension,
/// and it is joined to no other dimension.
fn dimensions(
    graph: &JoinGraph,
    groups: &[Column],
    aggregated: &HashSet<usize>,
    input_of: &impl Fn(&Column) -> Option<usize>,
) -> Option<HashSet<usize>> {
    let mut dimensions = HashSet::new();
    for group in groups {
        let input = input_of(group)?;
        if !aggregated.contains(&input) {
            dimensions.insert(input);
        }
    }
    if dimensions.is_empty() {
        return None;
    }
    for &dimension in &dimensions {
        // A filtered dimension filters the facts it is joined to: pre-aggregated, they would
        // be aggregated whole. Rejecting null keys filters none, as the join drops them.
        let keys = joined_columns(graph, dimension, input_of);
        let whole = table_scan(graph.inputs[dimension].as_ref()).is_some_and(|scan| {
            scan.filters
                .iter()
                .flat_map(|filter| split_conjunction(filter))
                .all(|condition| rejects_null_keys(condition, &keys))
        });
        if !whole {
            log::trace!("key-aligned eager aggregation: a dimension is filtered or not a table");
            return None;
        }
    }
    for (left, right) in &graph.pairs {
        let (l, r) = (input_of(left)?, input_of(right)?);
        if dimensions.contains(&l) && dimensions.contains(&r) {
            return None;
        }
    }
    for group in groups {
        let input = input_of(group)?;
        if !dimensions.contains(&input) {
            continue;
        }
        let joined_to_facts = graph.pairs.iter().any(|(left, right)| {
            (left == group && input_of(right).is_some_and(|i| !dimensions.contains(&i)))
                || (right == group && input_of(left).is_some_and(|i| !dimensions.contains(&i)))
        });
        if !joined_to_facts {
            log::trace!("key-aligned eager aggregation: {group} is not a key joined to the facts");
            return None;
        }
    }
    Some(dimensions)
}

/// The columns of input `input` that `graph` joins on.
fn joined_columns(
    graph: &JoinGraph,
    input: usize,
    input_of: &impl Fn(&Column) -> Option<usize>,
) -> Vec<Column> {
    graph
        .pairs
        .iter()
        .flat_map(|(left, right)| [left, right])
        .filter(|column| input_of(column) == Some(input))
        .cloned()
        .collect()
}

/// Whether `condition` only rejects nulls of `keys`, which an equi-join on them drops anyway.
fn rejects_null_keys(condition: &Expr, keys: &[Column]) -> bool {
    match condition {
        Expr::IsNotNull(inner) => matches!(inner.as_ref(), Expr::Column(c) if keys.contains(c)),
        _ => false,
    }
}

/// Whether `inputs` are joined to one another through the pairs among them.
fn connected(
    graph: &JoinGraph,
    inputs: &HashSet<usize>,
    input_of: &impl Fn(&Column) -> Option<usize>,
) -> bool {
    let Some(&start) = inputs.iter().next() else {
        return false;
    };
    let mut reached = HashSet::from([start]);
    let mut grown = true;
    while grown {
        grown = false;
        for (left, right) in &graph.pairs {
            let (Some(l), Some(r)) = (input_of(left), input_of(right)) else {
                return false;
            };
            if !inputs.contains(&l) || !inputs.contains(&r) {
                continue;
            }
            for (from, to) in [(l, r), (r, l)] {
                if reached.contains(&from) && reached.insert(to) {
                    grown = true;
                }
            }
        }
    }
    reached.len() == inputs.len()
}

/// Whether pre-aggregating `fact_join` by `keys` pays: see the module documentation.
fn pays(
    graph: &JoinGraph,
    fact_join: &LogicalPlan,
    keys: &[Column],
    dimensions: &HashSet<usize>,
    input_of: &impl Fn(&Column) -> Option<usize>,
) -> bool {
    let Some(facts) = Cardinality::of(fact_join) else {
        log::trace!("key-aligned eager aggregation: no row count for the facts");
        return false;
    };
    let combinations = keys.iter().try_fold(1u64, |product, key| {
        let values = facts.distinct(std::slice::from_ref(key)).or_else(|| {
            // A key a dimension is joined on takes at most the dimension's values that match.
            graph.pairs.iter().find_map(|(left, right)| {
                let other = if left == key {
                    right
                } else if right == key {
                    left
                } else {
                    return None;
                };
                let input = input_of(other)?;
                dimensions
                    .contains(&input)
                    .then(|| Cardinality::of(graph.inputs[input].as_ref()).map(|c| c.rows))
                    .flatten()
            })
        })?;
        Some(product.saturating_mul(values.max(1)))
    });
    let Some(combinations) = combinations else {
        log::trace!("key-aligned eager aggregation: no distinct count for a key");
        return false;
    };
    log::trace!(
        "key-aligned eager aggregation: {} fact rows, {combinations} key combinations",
        facts.rows
    );
    facts.rows >= MIN_ROWS && combinations.saturating_mul(MIN_KEY_REDUCTION) <= facts.rows
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use async_trait::async_trait;
    use datafusion::arrow::array::{
        ArrayRef, Decimal128Array, Int64Array, RecordBatch, StringArray,
    };
    use datafusion::arrow::datatypes::{DataType, SchemaRef};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::common::Statistics;
    use datafusion::common::stats::Precision;
    use datafusion::datasource::{MemTable, TableType, provider_as_source};
    use datafusion::functions_aggregate::expr_fn::{count, sum};
    use datafusion::logical_expr::{JoinType, LogicalPlanBuilder, TableSource, cast, col, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;

    use super::*;

    /// A table in memory with the statistics of a larger one.
    #[derive(Debug)]
    struct CountedTable {
        table: MemTable,
        statistics: Statistics,
    }

    #[async_trait]
    impl TableProvider for CountedTable {
        fn schema(&self) -> SchemaRef {
            self.table.schema()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&[usize]>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.table.scan(state, projection, filters, limit).await
        }

        fn statistics(&self) -> Option<Statistics> {
            Some(self.statistics.clone())
        }
    }

    /// A table of `columns` whose statistics count `rows` rows and, if given, `ndv` distinct
    /// values of each column.
    fn counted(
        columns: Vec<(&str, ArrayRef)>,
        rows: usize,
        ndv: Option<&[usize]>,
    ) -> Arc<dyn TableSource> {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let mut statistics = Statistics::new_unknown(&batch.schema());
        statistics.num_rows = Precision::Inexact(rows);
        for (column, &n) in statistics
            .column_statistics
            .iter_mut()
            .zip(ndv.unwrap_or_default())
        {
            column.distinct_count = Precision::Inexact(n);
        }
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
        provider_as_source(Arc::new(CountedTable { table, statistics }))
    }

    fn ints(values: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    fn prices(values: &[i128]) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values.to_vec())
                .with_precision_and_scale(7, 2)
                .unwrap(),
        )
    }

    /// Ten million sales of a million customers, as `sales(customer, day, quantity, price)`;
    /// customer 1 appears twice in `customers`, and a sale has no customer.
    fn sales(customer_ndv: Option<usize>) -> LogicalPlanBuilder {
        let sales = counted(
            vec![
                (
                    "customer",
                    ints(&[Some(1), Some(1), Some(2), Some(3), None, Some(4)]),
                ),
                (
                    "day",
                    ints(&[Some(10), Some(11), Some(10), Some(20), Some(11), Some(20)]),
                ),
                (
                    "quantity",
                    ints(&[Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)]),
                ),
                ("price", prices(&[150, 225, 300, 1999, 1, 50])),
            ],
            10_000_000,
            customer_ndv
                .as_ref()
                .map(|ndv| [*ndv, 2_000, 100, 1_000])
                .as_ref()
                .map(|ndv| ndv.as_slice()),
        );
        LogicalPlanBuilder::scan("sales", sales, None).unwrap()
    }

    fn customers(filters: Vec<Expr>) -> LogicalPlan {
        let names: ArrayRef = Arc::new(StringArray::from(vec!["ann", "ann", "bob", "cy"]));
        let customers = counted(
            vec![
                ("c_key", ints(&[Some(1), Some(1), Some(2), Some(3)])),
                ("name", names),
            ],
            1_000_000,
            Some(&[1_000_000, 900_000]),
        );
        let mut builder = LogicalPlanBuilder::table_scan(
            datafusion::logical_expr::TableScanBuilder::new("customers", customers)
                .with_filters(filters.clone())
                .build()
                .unwrap(),
        )
        .unwrap();
        for filter in filters {
            builder = builder.filter(filter).unwrap();
        }
        builder.build().unwrap()
    }

    fn dates() -> LogicalPlan {
        let dates = counted(
            vec![
                ("d_key", ints(&[Some(10), Some(11), Some(20)])),
                ("year", ints(&[Some(2001), Some(2001), Some(2002)])),
            ],
            73_049,
            Some(&[73_049, 200]),
        );
        let condition = col("dates.year").eq(lit(2001_i64));
        LogicalPlanBuilder::table_scan(
            datafusion::logical_expr::TableScanBuilder::new("dates", dates)
                .with_filters(vec![condition.clone()])
                .build()
                .unwrap(),
        )
        .unwrap()
        .filter(condition)
        .unwrap()
        .build()
        .unwrap()
    }

    /// The amount `quantity * price` of each customer key's sales, in 2001 if `dated`.
    fn amount_per_customer(
        sales: LogicalPlanBuilder,
        customers: LogicalPlan,
        dated: bool,
        group: &str,
    ) -> LogicalPlan {
        let mut builder = sales
            .join(
                customers,
                JoinType::Inner,
                (vec!["sales.customer"], vec!["customers.c_key"]),
                None,
            )
            .unwrap();
        if dated {
            builder = builder
                .join(
                    dates(),
                    JoinType::Inner,
                    (vec!["sales.day"], vec!["dates.d_key"]),
                    None,
                )
                .unwrap();
        }
        let amount = cast(col("sales.quantity"), DataType::Decimal128(20, 0)) * col("sales.price");
        builder
            .aggregate(
                vec![col(group)],
                vec![sum(amount).alias("amount"), count(lit(1)).alias("sales")],
            )
            .unwrap()
            .build()
            .unwrap()
    }

    fn rewritten(plan: &LogicalPlan) -> Option<LogicalPlan> {
        let LogicalPlan::Aggregate(aggregate) = plan else {
            unreachable!("built as an aggregate");
        };
        rewrite(aggregate).unwrap()
    }

    async fn sorted_rows(plan: LogicalPlan) -> String {
        let first = plan.schema().field(0).name().clone();
        let plan = LogicalPlanBuilder::from(plan)
            .sort(vec![col(first).sort(true, false)])
            .unwrap()
            .build()
            .unwrap();
        let batches = SessionContext::new()
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        pretty_format_batches(&batches).unwrap().to_string()
    }

    #[tokio::test]
    async fn sales_per_customer_key_are_summed_before_the_customers_join_them() {
        let plan = amount_per_customer(
            sales(Some(1_000_000)),
            customers(vec![]),
            false,
            "customers.c_key",
        );
        let rewritten = rewritten(&plan).unwrap();
        let text = rewritten.display_indent().to_string();
        assert!(
            text.contains("Aggregate: groupBy=[[sales.customer]]"),
            "{text}"
        );
        let expected = sorted_rows(plan).await;
        assert_eq!(sorted_rows(rewritten).await, expected);
        // Customer 1 is in the customers twice: each of its rows meets both its sales.
        assert!(
            expected.contains("| 1     | 12.00  | 4     |"),
            "{expected}"
        );
    }

    #[tokio::test]
    async fn a_filtered_date_table_stays_joined_to_the_facts_it_filters() {
        // A year of the 2,000 days of sales keeps about 1.8 million sales of 100,000 customers.
        let plan = amount_per_customer(
            sales(Some(100_000)),
            customers(vec![]),
            true,
            "customers.c_key",
        );
        let rewritten = rewritten(&plan).unwrap();
        let text = rewritten.display_indent().to_string();
        assert!(
            text.contains("Aggregate: groupBy=[[sales.customer]]"),
            "{text}"
        );
        // The dates are joined below the pre-aggregation, the customers above it.
        let lines: Vec<&str> = text.lines().collect();
        let pre = lines
            .iter()
            .position(|line| line.contains("Aggregate: groupBy=[[sales.customer]]"))
            .unwrap();
        let depth = |line: &str| line.len() - line.trim_start().len();
        let below: Vec<&str> = lines[pre + 1..]
            .iter()
            .take_while(|line| depth(line) > depth(lines[pre]))
            .copied()
            .collect();
        assert!(below.iter().any(|line| line.contains("dates")), "{text}");
        assert!(
            !below.iter().any(|line| line.contains("customers")),
            "{text}"
        );
        assert_eq!(sorted_rows(rewritten).await, sorted_rows(plan).await);
    }

    #[tokio::test]
    async fn the_dimension_rows_bound_the_keys_without_distinct_counts() {
        let plan = amount_per_customer(sales(None), customers(vec![]), false, "customers.c_key");
        let rewritten = rewritten(&plan).unwrap();
        assert_eq!(sorted_rows(rewritten).await, sorted_rows(plan).await);
    }

    #[test]
    fn a_dimension_filtered_beyond_null_keys_declines() {
        let filtered = customers(vec![col("customers.name").eq(lit("ann"))]);
        let plan = amount_per_customer(sales(Some(1_000_000)), filtered, false, "customers.c_key");
        assert!(rewritten(&plan).is_none());
        let not_null = customers(vec![col("customers.c_key").is_not_null()]);
        let plan = amount_per_customer(sales(Some(1_000_000)), not_null, false, "customers.c_key");
        assert!(rewritten(&plan).is_some());
    }

    #[test]
    fn a_group_column_that_is_no_join_key_declines() {
        let plan = amount_per_customer(
            sales(Some(1_000_000)),
            customers(vec![]),
            false,
            "customers.name",
        );
        assert!(rewritten(&plan).is_none());
    }

    #[test]
    fn facts_with_few_rows_per_key_decline() {
        // Ten million sales of three million customers: about three per key.
        let plan = amount_per_customer(
            sales(Some(3_000_000)),
            customers(vec![]),
            false,
            "customers.c_key",
        );
        assert!(rewritten(&plan).is_none());
    }
}
