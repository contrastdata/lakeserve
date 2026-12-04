//! Eager aggregation of both inputs of an inner join that multiplies rows (Yan and Larson's double
//! eager group-by-count).
//!
//! ```text
//! Aggregate(G, [sum(l.x), count(*)])          Aggregate(G, [sum(px * cr), sum(cl * cr)])
//!   Join(l.k = r.k)                      =>     Join(l.k = r.k)
//!     l                                           Aggregate([l.k, G ∩ l], [sum(l.x) AS px, count(*) AS cl])
//!     r                                             l
//!                                                 Aggregate([r.k, G ∩ r], [count(*) AS cr])
//!                                                   r
//! ```
//!
//! A joined row stands for one row of each input, so a side's partial sums and counts are
//! multiplied by the other side's count, and extrema are kept as they are; a side that would not
//! collapse joins as it is. Exact for SUM of decimals and integers (wrapping, or for Spark's checked
//! sum failing, in the multiplication, where the copies' sum would), COUNT, MIN and MAX;
//! floating-point sums agree within rounding. It applies where, by the statistics of the inputs (see [`Cardinality`]), the join and
//! the aggregate above it take at least [`MIN_SAVING`] times the rewrite's work.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Column, DFSchema, Result};
use datafusion::functions_aggregate::count::{Count, count_all};
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    Aggregate, AggregateUDF, Expr, ExprSchemable, Join, JoinType, LogicalPlan, Operator, cast, lit,
    when,
};
use lakeserve_function::aggregate::checked_sum::CheckedSum;
use lakeserve_function::scalar::math::spark_checked_arithmetic::SparkCheckedArithmetic;

use super::cardinality::Cardinality;
use super::fact_joins::cannot_fail;
use super::{
    MIN_ROWS, Pushable, Side, column_groups, join_input, pushable_aggregates, restore_output,
};

/// How many times the work of the rewrite the join and aggregate it replaces must take.
const MIN_SAVING: u128 = 4;

/// The rows of one join input and their distinct join keys and groups, by statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SideRows {
    rows: u64,
    keys: u64,
    groups: u64,
}

/// How an aggregate is computed over the rows of its side, as they are or pre-aggregated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Measure {
    /// SUM or COUNT of one side's rows, multiplied by the other side's count.
    Additive(Side),
    /// MIN or MAX of one side's rows, which the other side's count leaves as they are.
    Extremum(Side),
    /// COUNT(*) or the count of a literal: the product of the sides' counts.
    Rows,
}

/// `aggregate` computed in part below both inputs of its join, if that is exact and pays.
pub(super) fn rewrite(aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
    let Some(join) = join_input(aggregate) else {
        return Ok(None);
    };
    if join.join_type != JoinType::Inner
        || join.filter.is_some()
        || join.null_aware
        || join.on.is_empty()
    {
        return Ok(None);
    }
    let Some(keys) = join_keys(join) else {
        return Ok(None);
    };
    let Some(groups) = column_groups(aggregate) else {
        return Ok(None);
    };
    let input_schema = aggregate.input.schema();
    let Some(pushable) =
        pushable_aggregates(aggregate, &|arg| cannot_fail(arg, input_schema.as_ref()))
    else {
        return Ok(None);
    };
    let Some(measures) = pushable
        .iter()
        .map(|p| measure(join, p))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(lower_groups) = lower_groups(join, &keys, &groups) else {
        return Ok(None);
    };
    let (Some(left), Some(right)) = (
        side_rows(&join.left, &keys, Side::Left, &lower_groups[0]),
        side_rows(&join.right, &keys, Side::Right, &lower_groups[1]),
    ) else {
        log::trace!("double eager aggregation: no estimate of the rows of a join input");
        return Ok(None);
    };
    let Some(pre_aggregated) = choose_sides(left, right) else {
        log::trace!("double eager aggregation: {left:?} joined to {right:?} does not pay");
        return Ok(None);
    };
    log::trace!(
        "double eager aggregation: {left:?} joined to {right:?}, pre-aggregating {pre_aggregated:?}"
    );
    let rewritten = build(
        join,
        &pushable,
        &measures,
        groups,
        lower_groups,
        pre_aggregated,
    );
    Ok(rewritten.filter(|plan| {
        plan.schema()
            .has_equivalent_names_and_types(&aggregate.schema)
            .is_ok()
    }))
}

/// The columns `join` matches, left then right, if every condition compares two columns.
fn join_keys(join: &Join) -> Option<Vec<[Column; 2]>> {
    join.on
        .iter()
        .map(|pair| match pair {
            (Expr::Column(left), Expr::Column(right)) => Some([left.clone(), right.clone()]),
            _ => None,
        })
        .collect()
}

/// The columns each side of `join` groups by, left then right: its join keys, then the group
/// columns it holds.
fn lower_groups(join: &Join, keys: &[[Column; 2]], groups: &[Column]) -> Option<[Vec<Column>; 2]> {
    let mut lower_groups: [Vec<Column>; 2] = [vec![], vec![]];
    let key_columns = keys
        .iter()
        .flat_map(|[left, right]| [(Side::Left, left), (Side::Right, right)]);
    let group_columns = groups
        .iter()
        .map(|group| Some((side_of(join, group)?, group)))
        .collect::<Option<Vec<_>>>()?;
    for (side, column) in key_columns.chain(group_columns) {
        let columns = &mut lower_groups[side.index()];
        if !columns.contains(column) {
            columns.push(column.clone());
        }
    }
    Some(lower_groups)
}

/// The input of `join` that holds `column`.
fn side_of(join: &Join, column: &Column) -> Option<Side> {
    if join.left.schema().has_column(column) {
        Some(Side::Left)
    } else if join.right.schema().has_column(column) {
        Some(Side::Right)
    } else {
        None
    }
}

/// How `p` is computed, if it reads at most one side and a count can multiply its partial result.
fn measure(join: &Join, p: &Pushable<'_>) -> Option<Measure> {
    let args = &p.func.params.args;
    let mut side = None;
    for column in args.iter().flat_map(|arg| arg.column_refs()) {
        let this = side_of(join, column)?;
        if side.replace(this).is_some_and(|previous| previous != this) {
            return None;
        }
    }
    let udaf = p.func.func.inner();
    if udaf.is::<Min>() || udaf.is::<Max>() {
        return side.map(Measure::Extremum);
    }
    if udaf.is::<Count>() {
        return match (side, args.as_slice()) {
            (Some(side), [_]) => Some(Measure::Additive(side)),
            (None, [Expr::Literal(value, _)]) if !value.is_null() => Some(Measure::Rows),
            _ => None,
        };
    }
    // A sum's partial result has the type of its output.
    matches!(
        p.output_type,
        DataType::Int64 | DataType::Float64 | DataType::Decimal128(..)
    )
    .then_some(Measure::Additive(side?))
}

/// The rows of the `side` input by statistics, with the distinct values of its columns of `keys`
/// and of `groups`, if they are known.
fn side_rows(
    input: &LogicalPlan,
    keys: &[[Column; 2]],
    side: Side,
    groups: &[Column],
) -> Option<SideRows> {
    let cardinality = Cardinality::of(input)?;
    let side_keys = keys
        .iter()
        .map(|pair| pair[side.index()].clone())
        .collect::<Vec<_>>();
    Some(SideRows {
        rows: cardinality.rows,
        keys: cardinality.distinct(&side_keys)?,
        groups: cardinality.distinct(groups)?,
    })
}

/// Which sides to pre-aggregate, left then right: of those choices that pay, the one with the
/// least work. The work is the rows aggregated below the join, plus the rows the join makes, once
/// as it makes them and once as the aggregate above reads them.
fn choose_sides(left: SideRows, right: SideRows) -> Option<[bool; 2]> {
    let keys = u128::from(left.keys.max(right.keys).max(1));
    let joined = |left: u64, right: u64| u128::from(left) * u128::from(right) / keys;
    let joined_before = joined(left.rows, right.rows);
    if joined_before < u128::from(MIN_ROWS) {
        return None;
    }
    let work = |[l, r]: [bool; 2]| {
        let rows = |side: SideRows, pre_aggregated: bool| {
            if pre_aggregated {
                side.groups
            } else {
                side.rows
            }
        };
        let aggregated =
            u128::from(if l { left.rows } else { 0 }) + u128::from(if r { right.rows } else { 0 });
        aggregated + 2 * joined(rows(left, l), rows(right, r))
    };
    [[true, true], [true, false], [false, true]]
        .into_iter()
        .map(|sides| (work(sides), sides))
        .filter(|&(work, _)| work.saturating_mul(MIN_SAVING) <= 2 * joined_before)
        .min_by_key(|&(work, _)| work)
        .map(|(_, sides)| sides)
}

/// The rewritten plan, if each step builds: not, for instance, where an input has a column named
/// like a partial.
fn build(
    join: &Join,
    pushable: &[Pushable<'_>],
    measures: &[Measure],
    groups: Vec<Column>,
    lower_groups: [Vec<Column>; 2],
    pre_aggregated: [bool; 2],
) -> Option<LogicalPlan> {
    let mut inputs = [Arc::clone(&join.left), Arc::clone(&join.right)];
    for (side, lower_groups) in [Side::Left, Side::Right].into_iter().zip(lower_groups) {
        if pre_aggregated[side.index()] {
            let input = Arc::clone(&inputs[side.index()]);
            let lower = pre_aggregate(input, side, lower_groups, pushable, measures)?;
            inputs[side.index()] = Arc::new(lower);
        }
    }
    let [left, right] = inputs;
    let joined = LogicalPlan::Join(
        Join::try_new(
            left,
            right,
            join.on.clone(),
            None,
            JoinType::Inner,
            join.join_constraint,
            join.null_equality,
            false,
        )
        .ok()?,
    );
    let count = |side: Side| {
        pre_aggregated[side.index()].then(|| Expr::Column(Column::from_name(count_name(side))))
    };
    let final_name = |i: usize| format!("__eager_final_{i}");
    let mut upper = Vec::with_capacity(pushable.len());
    for (i, (p, &measure)) in pushable.iter().zip(measures).enumerate() {
        let partial = Expr::Column(Column::from_name(partial_name(i)));
        let (func, arg) = upper_aggregate(p, measure, partial, &count, joined.schema())?;
        upper.push(
            Expr::AggregateFunction(AggregateFunction::new_udf(
                func,
                vec![arg],
                false,
                None,
                vec![],
                None,
            ))
            .alias(final_name(i)),
        );
    }
    let upper = Aggregate::try_new(
        Arc::new(joined),
        groups.iter().cloned().map(Expr::Column).collect(),
        upper,
    )
    .ok()?;
    let final_names = (0..pushable.len()).map(final_name).collect::<Vec<_>>();
    restore_output(
        LogicalPlan::Aggregate(upper),
        groups,
        pushable,
        &final_names,
    )
    .ok()
}

/// `input`, the `side` input of the join, aggregated by `groups` into the partial aggregates of
/// that side and its count.
fn pre_aggregate(
    input: Arc<LogicalPlan>,
    side: Side,
    groups: Vec<Column>,
    pushable: &[Pushable<'_>],
    measures: &[Measure],
) -> Option<LogicalPlan> {
    let mut partials = vec![];
    for (i, (p, measure)) in pushable.iter().zip(measures).enumerate() {
        if measure.side() == Some(side) {
            partials.push(Expr::AggregateFunction(p.func.clone()).alias(partial_name(i)));
        }
    }
    partials.push(count_all().alias(count_name(side)));
    let lower = Aggregate::try_new(
        input,
        groups.into_iter().map(Expr::Column).collect(),
        partials,
    );
    Some(LogicalPlan::Aggregate(lower.ok()?))
}

fn partial_name(i: usize) -> String {
    format!("__eager_partial_{i}")
}

fn count_name(side: Side) -> String {
    format!("__eager_count_{}", side.index())
}

/// The aggregate above the join for `p` and its argument: over `partial`, its partial result, if
/// its side is pre-aggregated, and multiplied by `count`, the count column of the other side if
/// that one is.
fn upper_aggregate(
    p: &Pushable<'_>,
    measure: Measure,
    partial: Expr,
    count: &dyn Fn(Side) -> Option<Expr>,
    schema: &DFSchema,
) -> Option<(Arc<AggregateUDF>, Expr)> {
    let func = &p.func;
    let side = match measure {
        Measure::Rows => {
            // Each joined row stands for as many rows as the product of the sides' counts.
            let rows = [count(Side::Left), count(Side::Right)]
                .into_iter()
                .flatten()
                .reduce(|left, right| left * right)?;
            return Some((sum_udaf(), rows));
        }
        Measure::Extremum(side) | Measure::Additive(side) => side,
    };
    let pre_aggregated = count(side).is_some();
    let arg = &func.params.args[0];
    if let Measure::Extremum(_) = measure {
        let value = if pre_aggregated { partial } else { arg.clone() };
        return Some((Arc::clone(&func.func), value));
    }
    let multiplier = count(side.other());
    if func.func.inner().is::<Count>() {
        let counted = match (pre_aggregated, multiplier) {
            (true, Some(multiplier)) => partial * multiplier,
            (true, None) => partial,
            (false, Some(multiplier)) => when(arg.clone().is_not_null(), multiplier)
                .otherwise(lit(0i64))
                .ok()?,
            (false, None) => return Some((Arc::clone(&func.func), arg.clone())),
        };
        return Some((sum_udaf(), counted));
    }
    let value_type = &p.output_type;
    let value = if pre_aggregated {
        partial
    } else if arg.get_type(schema).ok()? == *value_type {
        arg.clone()
    } else {
        cast(arg.clone(), value_type.clone())
    };
    let value = match multiplier {
        // A checked sum's copies overflow where their product does.
        Some(multiplier) if func.func.inner().is::<CheckedSum>() => {
            let multiply = SparkCheckedArithmetic::new(Operator::Multiply)?.into_udf();
            Arc::new(multiply).call(vec![value, multiplier])
        }
        Some(multiplier) => value * factor(multiplier, value_type),
        None => value,
    };
    Some((Arc::clone(&func.func), value))
}

/// A count as the factor of a sum of `value_type`: of scale 0 for a decimal, so that the product
/// keeps the sum's scale.
fn factor(count: Expr, value_type: &DataType) -> Expr {
    match value_type {
        DataType::Int64 => count,
        DataType::Decimal128(..) => cast(count, DataType::Decimal128(19, 0)),
        other => cast(count, other.clone()),
    }
}

impl Measure {
    /// The side whose rows it aggregates.
    fn side(self) -> Option<Side> {
        match self {
            Measure::Additive(side) | Measure::Extremum(side) => Some(side),
            Measure::Rows => None,
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use async_trait::async_trait;
    use datafusion::arrow::array::{
        ArrayRef, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    };
    use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::common::stats::Precision;
    use datafusion::common::{ColumnStatistics, Statistics};
    use datafusion::datasource::MemTable;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions_aggregate::expr_fn::{avg, count, max, min, sum};
    use datafusion::logical_expr::{TableType, col};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::optimizer::eager_aggregation::EagerAggregation;
    use crate::options::{LakeserveOptions, default_session_options};

    fn side(rows: u64, keys: u64, groups: u64) -> SideRows {
        SideRows { rows, keys, groups }
    }

    #[test]
    fn sides_that_collapse_are_pre_aggregated_where_the_join_multiplies_rows() {
        // 200,000 rows by (key, group) into 200,000 of 400,000 possible groups, joined on 1,000
        // keys to 120,000 rows: the right side collapses, the left does not.
        assert_eq!(
            choose_sides(side(200_000, 1_000, 200_000), side(120_000, 1_000, 1_000)),
            Some([false, true])
        );
        // Thirty times the rows: both collapse.
        assert_eq!(
            choose_sides(
                side(6_000_000, 1_000, 400_000),
                side(3_600_000, 1_000, 1_000)
            ),
            Some([true, true])
        );
        // A foreign key joined to a primary key keeps the rows of the facts.
        assert_eq!(
            choose_sides(
                side(60_000_000, 15_000_000, 15_000_000),
                side(15_000_000, 15_000_000, 15_000_000)
            ),
            None
        );
        // A star of dimension rows per key that the facts collapse into is the one-sided rewrite's.
        assert_eq!(
            choose_sides(side(60_000_000, 25, 25), side(25, 25, 25)),
            None
        );
        // Too few joined rows.
        assert_eq!(
            choose_sides(side(20_000, 1_000, 1_000), side(12_000, 1_000, 1_000)),
            None
        );
        // A fan-out that pre-aggregation barely reduces.
        assert_eq!(
            choose_sides(side(100_000, 100, 50_000), side(100_000, 100, 50_000)),
            None
        );
    }

    /// A table in memory with the statistics planning reads.
    #[derive(Debug)]
    struct WithStatistics {
        table: MemTable,
        statistics: Statistics,
    }

    #[async_trait]
    impl TableProvider for WithStatistics {
        fn schema(&self) -> SchemaRef {
            self.table.schema()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn Session,
            projection: Option<&Vec<usize>>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            self.table.scan(state, projection, filters, limit).await
        }

        fn statistics(&self) -> Option<Statistics> {
            Some(self.statistics.clone())
        }
    }

    /// `rows` rows of keys from 0 to 49, a tenth of them null, with group and value columns of
    /// each type; its statistics claim `claimed_rows` rows, so that the join looks large.
    fn table(rng: &mut StdRng, prefix: &str, rows: usize, claimed_rows: usize) -> WithStatistics {
        let schema = Arc::new(Schema::new(vec![
            Field::new(format!("{prefix}k"), DataType::Int32, true),
            Field::new(format!("{prefix}k2"), DataType::Int32, false),
            Field::new(format!("{prefix}g"), DataType::Int32, false),
            Field::new(format!("{prefix}i"), DataType::Int32, true),
            Field::new(format!("{prefix}l"), DataType::Int64, false),
            Field::new(format!("{prefix}d"), DataType::Decimal128(15, 2), true),
            Field::new(format!("{prefix}f"), DataType::Float64, false),
            Field::new(format!("{prefix}m"), DataType::Int64, true),
        ]));
        let key = |rng: &mut StdRng| (!rng.random_bool(0.1)).then(|| rng.random_range(0..50));
        let columns: Vec<ArrayRef> = vec![
            Arc::new((0..rows).map(|_| key(rng)).collect::<Int32Array>()),
            Arc::new(
                (0..rows)
                    .map(|_| rng.random_range(0..3))
                    .collect::<Int32Array>(),
            ),
            Arc::new(
                (0..rows)
                    .map(|_| rng.random_range(0..7))
                    .collect::<Int32Array>(),
            ),
            Arc::new(
                (0..rows)
                    .map(|_| (!rng.random_bool(0.2)).then(|| rng.random_range(-1000..1000)))
                    .collect::<Int32Array>(),
            ),
            // Large enough that sums of copies wrap.
            Arc::new(
                (0..rows)
                    .map(|_| rng.random_range(i64::MAX / 4..i64::MAX))
                    .collect::<Int64Array>(),
            ),
            Arc::new(
                (0..rows)
                    .map(|_| {
                        (!rng.random_bool(0.2)).then(|| rng.random_range(-10_000_000..10_000_000))
                    })
                    .collect::<Decimal128Array>()
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            ),
            // Halves add up exactly in any order.
            Arc::new(
                (0..rows)
                    .map(|_| f64::from(rng.random_range(-100..100)) / 2.0)
                    .collect::<Float64Array>(),
            ),
            Arc::new(
                (0..rows)
                    .map(|_| {
                        (!rng.random_bool(0.1)).then(|| rng.random_range(-1_000_000..1_000_000))
                    })
                    .collect::<Int64Array>(),
            ),
        ];
        // The 64-bit values are as many as the rows claimed: grouped by them, a side does not
        // collapse.
        let distinct = [50, 3, 7, 2000, claimed_rows, rows, 400, rows];
        let statistics = Statistics {
            num_rows: Precision::Inexact(claimed_rows),
            total_byte_size: Precision::Absent,
            column_statistics: distinct
                .into_iter()
                .map(|ndv| ColumnStatistics {
                    distinct_count: Precision::Inexact(ndv),
                    ..ColumnStatistics::new_unknown()
                })
                .collect(),
        };
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let batches = batch
            .columns()
            .first()
            .map(|_| {
                (0..rows)
                    .step_by(500)
                    .map(|i| batch.slice(i, 500.min(rows - i)))
            })
            .unwrap()
            .collect();
        WithStatistics {
            table: MemTable::try_new(schema, vec![batches]).unwrap(),
            statistics,
        }
    }

    /// Tables `l`, `r` and `s` in a session with eager aggregation on or off.
    fn tables(eager: bool) -> [DataFrame; 3] {
        let mut options = default_session_options();
        options.execution.target_partitions = 4;
        options
            .extensions
            .get_mut::<LakeserveOptions>()
            .unwrap()
            .optimizer
            .enable_eager_aggregation = eager;
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::from(options))
            .with_default_features()
            .with_optimizer_rule(Arc::new(EagerAggregation))
            .build();
        let ctx = SessionContext::new_with_state(state);
        let mut rng = StdRng::seed_from_u64(7);
        [
            ("l", 3000, 2_000_000),
            ("r", 2000, 1_000_000),
            ("s", 1000, 500_000),
        ]
        .map(|(name, rows, claimed_rows)| {
            let table = table(&mut rng, name, rows, claimed_rows);
            ctx.read_table(Arc::new(table))
                .unwrap()
                .alias(name)
                .unwrap()
        })
    }

    /// The sorted rows of `df`, or its error, and whether its plan pre-aggregates both sides of a
    /// join.
    async fn run(df: DataFrame) -> (String, bool) {
        let plan = df.clone().into_optimized_plan().unwrap();
        let rewritten = plan.display_indent().to_string().contains("__eager_count");
        let batches = match df.collect().await {
            Ok(batches) => batches,
            Err(error) => return (format!("error: {}", error.strip_backtrace()), rewritten),
        };
        let mut lines = pretty_format_batches(&batches)
            .unwrap()
            .to_string()
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>();
        lines.sort();
        (lines.join("\n"), rewritten)
    }

    /// Query `n` of the test over the tables, and whether it should be rewritten.
    fn query([l, r, s]: &[DataFrame; 3], n: usize) -> Option<(DataFrame, bool)> {
        let join = |join_type, keys: &[(&str, &str)]| {
            let (left, right): (Vec<_>, Vec<_>) = keys.iter().copied().unzip();
            l.clone()
                .join(r.clone(), join_type, &left, &right, None)
                .unwrap()
        };
        let inner = join(JoinType::Inner, &[("lk", "rk")]);
        let (df, rewritten) = match n {
            0 => (
                inner.aggregate(vec![col("lg")], vec![sum(col("li")), sum(col("ri"))]),
                true,
            ),
            1 => (
                inner.aggregate(
                    vec![col("lg"), col("rg")],
                    vec![
                        count_all(),
                        count(col("ld")),
                        count(col("ri")),
                        min(col("rd")),
                        max(col("lf")),
                    ],
                ),
                true,
            ),
            2 => (
                inner.aggregate(
                    vec![],
                    vec![
                        sum(col("ll")),
                        sum(col("rl")),
                        sum(col("ld")),
                        sum(col("rd")),
                        sum(col("lf")),
                        sum(col("rf")),
                        count_all(),
                    ],
                ),
                true,
            ),
            3 => (
                inner.aggregate(
                    vec![col("rg")],
                    vec![
                        sum(col("lf") * col("lf")),
                        sum(cast(col("ld"), DataType::Decimal128(16, 2))),
                        count(lit(1)),
                    ],
                ),
                true,
            ),
            4 => (
                join(JoinType::Inner, &[("lk", "rk"), ("lk2", "rk2")])
                    .filter(col("rg").lt(lit(5)))
                    .unwrap()
                    .aggregate(
                        vec![col("lg")],
                        vec![sum(col("rd")), max(col("ri")), count_all()],
                    ),
                true,
            ),
            5 => (inner.aggregate(vec![col("lg")], vec![sum(col("li"))]), true),
            // Sides that do not collapse join as they are.
            6 => (
                inner.aggregate(
                    vec![col("ll")],
                    vec![
                        sum(col("ri")),
                        sum(col("li")),
                        sum(col("ld")),
                        count(col("ld")),
                        count_all(),
                        min(col("lf")),
                        max(col("rd")),
                    ],
                ),
                true,
            ),
            7 => (
                inner.aggregate(
                    vec![col("rl")],
                    vec![sum(col("lf")), count(col("ri")), count_all()],
                ),
                true,
            ),
            // Spark's checked sum of 64-bit integers, which overflows in both plans for the
            // largest values.
            8 => (
                inner.aggregate(
                    vec![col("lg"), col("rg")],
                    vec![
                        CheckedSum::udaf().call(vec![col("lm")]),
                        CheckedSum::udaf().call(vec![col("rm")]),
                    ],
                ),
                true,
            ),
            9 => (
                inner.aggregate(
                    vec![col("lg")],
                    vec![CheckedSum::udaf().call(vec![col("ll")])],
                ),
                true,
            ),
            // A side that is itself a join.
            10 => (
                inner
                    .join(s.clone(), JoinType::Inner, &["lk"], &["sk"], None)
                    .unwrap()
                    .aggregate(
                        vec![col("rg")],
                        vec![
                            count_all(),
                            sum(col("sd")),
                            CheckedSum::udaf().call(vec![col("lm")]),
                            min(col("si")),
                        ],
                    ),
                true,
            ),
            // An argument of both sides, an average, an outer join, an integer sum and a quotient
            // that may fail below the join.
            11 => (
                inner.aggregate(vec![col("lg")], vec![sum(col("li") + col("ri"))]),
                false,
            ),
            12 => (
                inner.aggregate(vec![col("lg")], vec![avg(col("ld"))]),
                false,
            ),
            13 => (
                join(JoinType::Left, &[("lk", "rk")])
                    .aggregate(vec![col("lg")], vec![sum(col("ri")), count_all()]),
                false,
            ),
            14 => (
                inner.aggregate(vec![col("lg")], vec![sum(col("rl") / col("ll"))]),
                false,
            ),
            15 => (
                inner.aggregate(vec![col("lg")], vec![sum(col("ll") + col("ll"))]),
                false,
            ),
            _ => return None,
        };
        Some((df.unwrap(), rewritten))
    }

    #[tokio::test]
    async fn the_rows_of_a_join_come_from_the_rows_and_keys_of_its_inputs() {
        let [l, r, _] = tables(true);
        let joined = l.join(r, JoinType::Inner, &["lk"], &["rk"], None).unwrap();
        // 2,000,000 by 1,000,000 rows on 50 keys, of which the filter is taken to keep a tenth.
        let filtered = joined.clone().filter(col("rg").lt(lit(5))).unwrap();
        let cardinality = Cardinality::of(filtered.logical_plan()).unwrap();
        assert_eq!(cardinality.rows, 4_000_000_000);
        let lk = Column::new(Some("l"), "lk");
        assert_eq!(cardinality.distinct(std::slice::from_ref(&lk)), Some(50));
        let grouped = joined
            .aggregate(vec![col("lg"), col("rg")], vec![])
            .unwrap();
        assert_eq!(Cardinality::of(grouped.logical_plan()).unwrap().rows, 49);
    }

    #[tokio::test]
    async fn pre_aggregating_both_sides_answers_as_the_join_does() {
        let (on, off) = (tables(true), tables(false));
        for n in 0.. {
            let Some((plain, _)) = query(&off, n) else {
                break;
            };
            let (expected_rows, rewritten) = run(plain).await;
            assert!(!rewritten, "query {n}");
            let (eager, expected) = query(&on, n).unwrap();
            let (rows, rewritten) = run(eager).await;
            assert_eq!(rewritten, expected, "query {n}");
            assert_eq!(rows, expected_rows, "query {n}");
        }
    }
}
