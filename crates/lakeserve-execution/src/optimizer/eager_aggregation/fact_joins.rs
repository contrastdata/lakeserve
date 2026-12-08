//! Eager aggregation of the inputs of a tree of inner joins that hold the aggregated columns.
//!
//! ```text
//! Aggregate(c.name, n.name, [sum(l.x)])          Aggregate(c.name, n.name, [sum(p)])
//!   Join(c.nation = n.key)                         Join(c.nation = n.key)
//!     Join(o.key = l.order)              =>          Join(c.key = o.cust)
//!       Join(c.key = o.cust)                           c
//!         c                                            Aggregate([o.cust], [sum(l.x) AS p])
//!         o                                              Join(o.key = l.order)
//!       l                                                  o
//!     n                                                    l
//!                                                    n
//! ```
//!
//! The facts are the join inputs that hold the aggregated columns, joined to the inputs that hold
//! no group column other than fixed-width ones through the keys among them; the dimensions are
//! the other inputs. The facts are aggregated by the keys that join them to the dimensions and by
//! the group columns they hold, so that the dimensions join groups instead of rows and the
//! aggregate above groups by its wide columns once per group. A filtered date table grouped by
//! year, say, stays joined to the sales it filters, and the year becomes a key of the
//! pre-aggregation. As the single-join rewrite, it is exact for SUM, COUNT, MIN and MAX; an
//! aggregate's argument may be an expression that cannot fail on the fact rows the dimensions
//! would have dropped.
//!
//! It applies where it saves the aggregate above work and costs the joins none, by statistics:
//! - the aggregate above groups by a string into many groups;
//! - the fact keys are fixed-width and at least [`MIN_FACT_REDUCTION`] times fewer than the rows
//!   of the largest fact;
//! - every dimension reads a whole table, so no dimension filters the facts it is joined to after
//!   the rewrite.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Column, DFSchema, NullEquality, Result, ScalarValue};
use datafusion::logical_expr::{
    Aggregate, Expr, ExprSchemable, Join, JoinConstraint, JoinType, LogicalPlan, Operator,
    Projection,
};
use lakeserve_function::scalar::math::spark_decimal_divide::{
    SparkDecimalDivide, spark_decimal_divide_type,
};

use super::{
    MIN_ROWS, PARTIAL_PREFIX, filtered_domain, final_aggregate, pushable_aggregates,
    restore_output, table_scan,
};

/// The fewest groups, by statistics, of the aggregate above that make it costly enough to repay a
/// pre-aggregation of its facts.
const MIN_GROUPS: u64 = 100_000;
/// How many times fewer groups of the fact keys there must be than rows in the largest fact.
const MIN_FACT_REDUCTION: u64 = 4;

/// The inputs of a tree of inner equi-joins and the pairs of columns they are joined on.
pub(super) struct JoinGraph {
    pub(super) inputs: Vec<Arc<LogicalPlan>>,
    pub(super) pairs: Vec<(Column, Column)>,
    null_equality: NullEquality,
}

/// `aggregate` with its aggregates computed in part over the facts of the joins under it, if that
/// is exact and pays.
pub(super) fn rewrite(aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
    let Some(graph) = join_graph(&aggregate.input) else {
        return Ok(None);
    };
    // Two inputs are the single-join rewrite's.
    if graph.inputs.len() < 3 {
        return Ok(None);
    }
    let Some(groups) = super::column_groups(aggregate) else {
        return Ok(None);
    };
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
    // The inputs that hold a group column the facts cannot hold as a key of fixed width.
    let mut grouped = HashSet::new();
    for group in &groups {
        let Some(input) = input_of(group) else {
            return Ok(None);
        };
        if !fixed_width(group, input_schema.as_ref()) {
            grouped.insert(input);
        }
    }
    if aggregated.is_empty() || !aggregated.is_disjoint(&grouped) {
        return Ok(None);
    }
    let Some(facts) = facts(&graph, &aggregated, &grouped, &input_of) else {
        return Ok(None);
    };
    // The fact columns the dimensions are joined on.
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
    if keys.is_empty() {
        return Ok(None);
    }
    // Then the group columns that the facts hold.
    for group in &groups {
        if input_of(group).is_some_and(|input| facts.contains(&input)) && !keys.contains(group) {
            keys.push(group.clone());
        }
    }
    if !pays(
        &graph,
        &facts,
        &keys,
        &groups,
        input_schema.as_ref(),
        &input_of,
    ) {
        return Ok(None);
    }

    let partial_names = (0..pushable.len())
        .map(|i| format!("{PARTIAL_PREFIX}{i}"))
        .collect::<Vec<_>>();
    let fact_inputs: Vec<usize> = (0..graph.inputs.len())
        .filter(|i| facts.contains(i))
        .collect();
    let Some(fact_join) = join_inputs(&graph, fact_inputs.iter().map(|&i| graph.inputs[i].clone()))
    else {
        return Ok(None);
    };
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
            .filter(|i| !facts.contains(i))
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

/// The inputs and join pairs of the inner equi-joins at the root of `plan`, through projections
/// of columns, if there is at least one join.
pub(super) fn join_graph(plan: &LogicalPlan) -> Option<JoinGraph> {
    let mut graph = JoinGraph {
        inputs: vec![],
        pairs: vec![],
        null_equality: NullEquality::NullEqualsNothing,
    };
    let mut null_equality = None;
    collect(plan, &mut graph, &mut null_equality)?;
    graph.null_equality = null_equality?;
    // Columns are told apart by name: each input's must be its own.
    let mut names = HashSet::new();
    for input in &graph.inputs {
        for field in input.schema().fields() {
            if !names.insert(field.name().clone()) {
                return None;
            }
        }
    }
    Some(graph)
}

/// Adds the inputs and pairs of the joins of `plan` to `graph`; `None` for a join that is not an
/// inner equi-join of columns, or that treats nulls unlike the others.
fn collect(
    plan: &LogicalPlan,
    graph: &mut JoinGraph,
    null_equality: &mut Option<NullEquality>,
) -> Option<()> {
    match plan {
        LogicalPlan::Join(join) => {
            let Join {
                left,
                right,
                on,
                filter,
                join_type,
                null_aware,
                ..
            } = join;
            if *join_type != JoinType::Inner || filter.is_some() || *null_aware || on.is_empty() {
                return None;
            }
            if *null_equality.get_or_insert(join.null_equality) != join.null_equality {
                return None;
            }
            for (l, r) in on {
                let (Expr::Column(l), Expr::Column(r)) = (l, r) else {
                    return None;
                };
                graph.pairs.push((l.clone(), r.clone()));
            }
            for side in [left, right] {
                if is_join(side) {
                    collect(side, graph, null_equality)?;
                } else {
                    graph.inputs.push(Arc::clone(side));
                }
            }
            Some(())
        }
        LogicalPlan::Projection(Projection { expr, input, .. })
            if expr.iter().all(|e| matches!(e, Expr::Column(_))) && is_join(input) =>
        {
            collect(input, graph, null_equality)
        }
        _ => None,
    }
}

/// Whether `plan` is a join, possibly under a projection of columns.
fn is_join(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join(_) => true,
        LogicalPlan::Projection(Projection { expr, input, .. }) => {
            expr.iter().all(|e| matches!(e, Expr::Column(_))) && is_join(input)
        }
        _ => false,
    }
}

/// The facts: the inputs `aggregated` holds and the inputs not `grouped` joined to them, if they
/// are connected and leave a dimension.
fn facts(
    graph: &JoinGraph,
    aggregated: &HashSet<usize>,
    grouped: &HashSet<usize>,
    input_of: &impl Fn(&Column) -> Option<usize>,
) -> Option<HashSet<usize>> {
    let start = *aggregated.iter().next()?;
    let mut facts = HashSet::from([start]);
    let mut grown = true;
    while grown {
        grown = false;
        for (left, right) in &graph.pairs {
            let (l, r) = (input_of(left)?, input_of(right)?);
            for (from, to) in [(l, r), (r, l)] {
                if facts.contains(&from) && !grouped.contains(&to) && facts.insert(to) {
                    grown = true;
                }
            }
        }
    }
    (aggregated.is_subset(&facts) && facts.len() < graph.inputs.len()).then_some(facts)
}

/// Whether pre-aggregating the facts by `keys` pays: see the module documentation.
fn pays(
    graph: &JoinGraph,
    facts: &HashSet<usize>,
    keys: &[Column],
    groups: &[Column],
    schema: &DFSchema,
    input_of: &impl Fn(&Column) -> Option<usize>,
) -> bool {
    let wide = groups.iter().any(|group| {
        schema
            .qualified_field_from_column(group)
            .is_ok_and(|(_, field)| {
                matches!(
                    field.data_type(),
                    DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::Binary
                        | DataType::LargeBinary
                        | DataType::BinaryView
                )
            })
    });
    if !wide {
        log::trace!("eager aggregation over joins: no wide group column");
        return false;
    }
    // Every dimension a whole table: its join keeps the facts it would have kept before.
    let whole_tables = (0..graph.inputs.len())
        .filter(|i| !facts.contains(i))
        .all(|i| table_scan(graph.inputs[i].as_ref()).is_some_and(|scan| scan.filters.is_empty()));
    if !whole_tables {
        log::trace!("eager aggregation over joins: a dimension is filtered or not a table");
        return false;
    }
    if keys.iter().any(|key| {
        input_of(key)
            .and_then(|input| {
                graph.inputs[input]
                    .schema()
                    .qualified_field_from_column(key)
                    .ok()
            })
            .is_none_or(|(_, field)| !field.data_type().is_primitive())
    }) {
        log::trace!("eager aggregation over joins: a fact key is not fixed-width");
        return false;
    }
    let (Some(fact_groups), Some(upper_groups)) = (
        distinct_values(graph, keys, input_of),
        distinct_values(graph, groups, input_of),
    ) else {
        log::trace!("eager aggregation over joins: no distinct counts");
        return false;
    };
    let fact_rows = facts
        .iter()
        .filter_map(|&i| table_scan(graph.inputs[i].as_ref())?.rows())
        .max()
        .unwrap_or(0);
    log::trace!(
        "eager aggregation over joins: {fact_groups} fact groups of up to {fact_rows} rows, \
         {upper_groups} groups above"
    );
    fact_rows >= MIN_ROWS
        && upper_groups >= MIN_GROUPS
        && fact_groups.saturating_mul(MIN_FACT_REDUCTION) <= fact_rows
}

/// The combinations of values of `columns` by the distinct counts of the tables they come from,
/// if each has one, and the values their filters keep.
fn distinct_values(
    graph: &JoinGraph,
    columns: &[Column],
    input_of: &impl Fn(&Column) -> Option<usize>,
) -> Option<u64> {
    columns.iter().try_fold(1u64, |product, column| {
        let input = graph.inputs[input_of(column)?].as_ref();
        let scan = table_scan(input)?;
        let &index = scan.columns.get(&column.name)?;
        let &ndv = scan
            .statistics
            .column_statistics
            .get(index)?
            .distinct_count
            .get_value()?;
        let values = filtered_domain(input, index).map_or(ndv as u64, |kept| kept.min(ndv as u64));
        Some(product.saturating_mul(values.max(1)))
    })
}

/// Whether `column` of `schema` is of a fixed width, as the keys of a pre-aggregation must be.
fn fixed_width(column: &Column, schema: &DFSchema) -> bool {
    schema
        .qualified_field_from_column(column)
        .is_ok_and(|(_, field)| field.data_type().is_primitive())
}

/// `inputs` joined in order on the pairs of `graph` between each and those before it, if each
/// has one and the joins build.
pub(super) fn join_inputs(
    graph: &JoinGraph,
    inputs: impl IntoIterator<Item = Arc<LogicalPlan>>,
) -> Option<LogicalPlan> {
    let mut pending: Vec<Arc<LogicalPlan>> = inputs.into_iter().collect();
    if pending.is_empty() {
        return None;
    }
    let mut joined = pending.remove(0);
    while !pending.is_empty() {
        let next = pending
            .iter()
            .position(|input| !pairs_between(graph, &joined, input).is_empty());
        let input = pending.remove(next?);
        let on = pairs_between(graph, &joined, &input);
        joined = Arc::new(LogicalPlan::Join(
            Join::try_new(
                joined,
                input,
                on,
                None,
                JoinType::Inner,
                JoinConstraint::On,
                graph.null_equality,
                false,
            )
            .ok()?,
        ));
    }
    Some(Arc::unwrap_or_clone(joined))
}

/// The pairs of `graph` with one column in `left` and the other in `right`, as left, right.
fn pairs_between(graph: &JoinGraph, left: &LogicalPlan, right: &LogicalPlan) -> Vec<(Expr, Expr)> {
    let (left, right) = (left.schema(), right.schema());
    graph
        .pairs
        .iter()
        .filter_map(|(a, b)| {
            if left.has_column(a) && right.has_column(b) {
                Some((Expr::Column(a.clone()), Expr::Column(b.clone())))
            } else if left.has_column(b) && right.has_column(a) {
                Some((Expr::Column(b.clone()), Expr::Column(a.clone())))
            } else {
                None
            }
        })
        .collect()
}

/// Whether evaluating `expr` cannot fail on any row: columns, literals, casts that widen a number,
/// sums, differences and products of decimals whose exact results fit 38 digits, or of floats,
/// and decimal quotients that cannot overflow.
pub(super) fn cannot_fail(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::Column(_) | Expr::Literal(..) => true,
        // A literal's cast too: the facts the dimensions drop may be all the rows it would see.
        Expr::Cast(cast) => {
            cannot_fail(&cast.expr, schema)
                && cast
                    .expr
                    .get_type(schema)
                    .is_ok_and(|from| widens(&from, cast.field.data_type()))
        }
        Expr::BinaryExpr(binary) => {
            if !matches!(
                binary.op,
                Operator::Plus | Operator::Minus | Operator::Multiply
            ) {
                return false;
            }
            if !cannot_fail(&binary.left, schema) || !cannot_fail(&binary.right, schema) {
                return false;
            }
            let (Ok(left), Ok(right)) =
                (binary.left.get_type(schema), binary.right.get_type(schema))
            else {
                return false;
            };
            match (left, right) {
                (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) => {
                    let (p1, s1, p2, s2) = (p1 as i32, s1 as i32, p2 as i32, s2 as i32);
                    let digits = match binary.op {
                        Operator::Multiply => p1 + p2 + 1,
                        _ => s1.max(s2) + (p1 - s1).max(p2 - s2) + 1,
                    };
                    digits <= 38
                }
                (l, r) => l.is_floating() && r.is_floating(),
            }
        }
        Expr::ScalarFunction(function) => {
            let Some(divide) = function.func.inner().downcast_ref::<SparkDecimalDivide>() else {
                return false;
            };
            let [dividend, divisor] = function.args.as_slice() else {
                return false;
            };
            cannot_fail(dividend, schema)
                && cannot_fail(divisor, schema)
                && (!divide.fail_on_overflow() || quotient_fits(divide, divisor))
        }
        _ => false,
    }
}

/// Whether every quotient of `divide` by the constant `divisor` fits its result type: a divisor
/// of at least 1 in magnitude gives a quotient no larger than the dividend, which a result type
/// with as many integer digits and no smaller scale holds after rounding.
fn quotient_fits(divide: &SparkDecimalDivide, divisor: &Expr) -> bool {
    let Expr::Literal(ScalarValue::Decimal128(Some(value), _, scale), _) = divisor else {
        return false;
    };
    let at_least_one = 10u128
        .checked_pow(u32::from((*scale).max(0).unsigned_abs()))
        .is_some_and(|one| value.unsigned_abs() >= one);
    let ((p1, s1), (p2, s2)) = divide.operands();
    let (p, s) = spark_decimal_divide_type(p1, s1, p2, s2);
    at_least_one && s >= s1 && i32::from(p) - i32::from(s) >= i32::from(p1) - i32::from(s1)
}

/// Whether every value of `from` is a value of `to`.
fn widens(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Decimal128(p, s), DataType::Decimal128(p2, s2)) => {
            s2 >= s && (*p2 as i32 - *s2 as i32) >= (*p as i32 - *s as i32)
        }
        (DataType::Int32, DataType::Decimal128(p, s)) => (*p as i32 - *s as i32) >= 10,
        (DataType::Int64, DataType::Decimal128(p, s)) => (*p as i32 - *s as i32) >= 19,
        (DataType::Int32, DataType::Int64) => true,
        (from, to) => from == to || (from.is_numeric() && to.is_floating()),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use async_trait::async_trait;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::common::stats::Precision;
    use datafusion::common::{ScalarValue, Statistics};
    use datafusion::datasource::{MemTable, TableType, provider_as_source};
    use datafusion::functions_aggregate::expr_fn::sum;
    use datafusion::logical_expr::{LogicalPlanBuilder, TableSource, cast, col, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;

    use super::*;

    fn schema() -> DFSchema {
        DFSchema::try_from(Schema::new(vec![
            Field::new("price", DataType::Decimal128(15, 2), false),
            Field::new("discount", DataType::Decimal128(15, 2), false),
            Field::new("quantity", DataType::Int64, false),
            Field::new("ratio", DataType::Float64, false),
        ]))
        .unwrap()
    }

    #[test]
    fn only_expressions_that_cannot_fail_are_pushed_below_joins() {
        let schema = schema();
        // A discounted revenue as optimized: decimal(15, 2) * decimal(16, 2) fits 32 digits.
        let one = lit(ScalarValue::Decimal128(Some(1), 1, 0));
        let revenue = cast(col("price"), DataType::Decimal128(15, 2))
            * cast(
                one - cast(col("discount"), DataType::Decimal128(15, 2)),
                DataType::Decimal128(16, 2),
            );
        assert!(cannot_fail(&revenue, &schema));
        // A literal's cast may fail, on rows the dimensions would have dropped.
        let parsed = cast(lit("abc"), DataType::Decimal128(10, 2));
        assert!(!cannot_fail(&(col("price") * parsed), &schema));
        assert!(cannot_fail(&(col("ratio") * col("ratio")), &schema));
        // Integers overflow, quotients divide by zero, narrowing casts overflow.
        assert!(!cannot_fail(&(col("quantity") * col("quantity")), &schema));
        assert!(!cannot_fail(&(col("price") / col("discount")), &schema));
        assert!(!cannot_fail(
            &cast(col("price"), DataType::Decimal128(5, 2)),
            &schema
        ));
        assert!(cannot_fail(
            &cast(col("quantity"), DataType::Decimal128(21, 2)),
            &schema
        ));
        assert!(!cannot_fail(
            &cast(col("quantity"), DataType::Decimal128(20, 2)),
            &schema
        ));
    }

    #[test]
    fn decimal_quotients_by_constants_of_at_least_one_cannot_fail() {
        let schema = schema();
        let quotient_cannot_fail = |dividend: (u8, i8), divisor: Expr, ansi: bool| {
            let dividend_type = DataType::Decimal128(dividend.0, dividend.1);
            let quotient = SparkDecimalDivide::new(dividend, (1, 0), ansi)
                .into_udf()
                .call(vec![cast(col("price"), dividend_type), divisor]);
            cannot_fail(&quotient, &schema)
        };
        let constant = |value, scale| lit(ScalarValue::Decimal128(Some(value), 1, scale));
        // decimal(15, 2) / 2 is decimal(19, 6): the quotient keeps the integer digits.
        assert!(quotient_cannot_fail((15, 2), constant(2, 0), true));
        assert!(quotient_cannot_fail((15, 2), constant(-2, 0), true));
        // Dividing by 0.5 doubles the dividend; by a column, the divisor may be anything.
        assert!(!quotient_cannot_fail((15, 2), constant(5, 1), true));
        assert!(!quotient_cannot_fail((15, 2), col("discount"), true));
        // decimal(38, 0) / 2 is decimal(38, 6), with fewer integer digits.
        assert!(!quotient_cannot_fail((38, 0), constant(2, 0), true));
        // Without ANSI mode an overflow is NULL.
        assert!(quotient_cannot_fail((15, 2), constant(5, 1), false));
    }

    #[test]
    fn decimal_products_must_fit_38_digits() {
        let schema = DFSchema::try_from(Schema::new(vec![
            Field::new("a", DataType::Decimal128(20, 2), false),
            Field::new("b", DataType::Decimal128(18, 2), false),
        ]))
        .unwrap();
        assert!(!cannot_fail(&(col("a") * col("b")), &schema));
        assert!(cannot_fail(&(col("a") + col("b")), &schema));
    }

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

    /// A table of `columns` whose statistics count `rows` rows and `ndv` distinct values of each
    /// column.
    fn counted(columns: Vec<(&str, ArrayRef)>, rows: usize, ndv: &[usize]) -> Arc<dyn TableSource> {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let mut statistics = Statistics::new_unknown(&batch.schema());
        statistics.num_rows = Precision::Inexact(rows);
        for (column, &n) in statistics.column_statistics.iter_mut().zip(ndv) {
            column.distinct_count = Precision::Inexact(n);
        }
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
        provider_as_source(Arc::new(CountedTable { table, statistics }))
    }

    fn ints(values: &[i64]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    /// The sales of each customer name in `year`, from ten million sales of ten thousand
    /// customers on days of a date table filtered to the year, whose `year` column is `years`.
    fn sales_by_name(years: ArrayRef, year: Expr) -> LogicalPlan {
        let names: ArrayRef = Arc::new(StringArray::from(vec!["ann", "bob", "ann"]));
        let customers = counted(
            vec![("c_key", ints(&[1, 2, 3])), ("name", names)],
            200_000,
            &[200_000, 150_000],
        );
        let sales = counted(
            vec![
                ("customer", ints(&[1, 1, 2, 3, 3, 1])),
                ("day", ints(&[10, 11, 10, 20, 11, 20])),
                ("amount", ints(&[1, 2, 3, 4, 5, 6])),
            ],
            10_000_000,
            &[10_000, 1_000, 1_000],
        );
        let dates = counted(
            vec![("d_key", ints(&[10, 11, 20])), ("year", years)],
            73_049,
            &[73_049, 200],
        );
        let condition = col("dates.year").eq(year);
        let dates = LogicalPlanBuilder::table_scan(
            datafusion::logical_expr::TableScanBuilder::new("dates", dates)
                .with_filters(vec![condition.clone()])
                .build()
                .unwrap(),
        )
        .unwrap()
        .filter(condition)
        .unwrap()
        .build()
        .unwrap();
        // A condition that simplified to `true` filters no customer.
        LogicalPlanBuilder::table_scan(
            datafusion::logical_expr::TableScanBuilder::new("customers", customers)
                .with_filters(vec![lit(true)])
                .build()
                .unwrap(),
        )
        .unwrap()
        .join(
            LogicalPlanBuilder::scan("sales", sales, None)
                .unwrap()
                .build()
                .unwrap(),
            JoinType::Inner,
            (vec!["customers.c_key"], vec!["sales.customer"]),
            None,
        )
        .unwrap()
        .join(
            dates,
            JoinType::Inner,
            (vec!["sales.day"], vec!["dates.d_key"]),
            None,
        )
        .unwrap()
        .aggregate(
            vec![col("customers.name"), col("dates.year")],
            vec![sum(col("sales.amount")).alias("total")],
        )
        .unwrap()
        .build()
        .unwrap()
    }

    async fn sorted_rows(plan: LogicalPlan) -> String {
        let plan = LogicalPlanBuilder::from(plan)
            .sort(vec![col("name").sort(true, false)])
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
    async fn a_filtered_dimension_grouped_by_fixed_width_columns_joins_the_facts() {
        let plan = sales_by_name(ints(&[2001, 2001, 2002]), lit(2001_i64));
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            unreachable!("built as an aggregate");
        };
        let rewritten = rewrite(aggregate).unwrap().unwrap();
        // The sales of the year are aggregated by customer, and the year is one value of the key.
        assert!(
            rewritten
                .display_indent()
                .to_string()
                .contains("Aggregate: groupBy=[[sales.customer, dates.year]]"),
            "{}",
            rewritten.display_indent()
        );
        let expected = sorted_rows(plan.clone()).await;
        assert_eq!(sorted_rows(rewritten).await, expected);
        assert!(expected.contains("| ann  | 2001 | 8     |"), "{expected}");
    }

    #[test]
    fn a_filtered_dimension_grouped_by_strings_stays_a_dimension() {
        let years: ArrayRef = Arc::new(StringArray::from(vec!["2001", "2001", "2002"]));
        let plan = sales_by_name(years, lit("2001"));
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            unreachable!("built as an aggregate");
        };
        // Pre-aggregated by its join key, the dates would no longer filter the sales.
        assert!(rewrite(aggregate).unwrap().is_none());
    }
}
