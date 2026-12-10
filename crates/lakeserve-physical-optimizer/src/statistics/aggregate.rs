use std::sync::Arc;

use datafusion::common::{Result, Statistics};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, Literal, NegativeExpr, TryCastExpr,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

use super::comparison::{column_of, to_f64};
use super::domain::source_column;

/// The fraction of the groups of `plan`, of which `groups` estimates the rows, that `conjunct`
/// keeps if it compares an aggregate with a literal (`HAVING sum(x) > 300`), from the
/// distribution of the aggregate over the groups ([`group_distribution`]).
pub(super) fn aggregate_selectivity(
    conjunct: &Arc<dyn PhysicalExpr>,
    plan: &Arc<dyn ExecutionPlan>,
    groups: &Statistics,
) -> Result<Option<f64>> {
    let Some((column, op, threshold)) = compared_with_literal(conjunct) else {
        return Ok(None);
    };
    let Some((aggregate, index)) = aggregate_output(plan, column.index()) else {
        return Ok(None);
    };
    let rows = |plan: &dyn ExecutionPlan| {
        Ok(StatisticsContext::new()
            .compute(plan, &StatisticsArgs::new())?
            .num_rows
            .get_value()
            .copied())
    };
    let Some((distribution, _)) = group_distribution(
        aggregate,
        index,
        groups.num_rows.get_value().copied(),
        &rows,
    )?
    else {
        return Ok(None);
    };
    let above = distribution.above(threshold);
    let selectivity = match op {
        Operator::Gt | Operator::GtEq => above,
        _ => 1.0 - above,
    };
    // As PostgreSQL does, believe neither that no group matches nor that every group does.
    Ok(Some(selectivity.clamp(0.0001, 0.9999)))
}

/// The value that aggregate function `name` gives the values of output column `index` of
/// `plan`, if they are the aggregates of the groups of an aggregation: the mean of their
/// distribution ([`group_distribution`]) for an average, and times the groups for a sum. The
/// greatest or least of them is left unknown: it lies in a tail that the distribution places
/// too near the mean where the rows of a group arrive together, in the orders or tickets of a
/// customer, and a filter's estimate is better without it than with a value near the mean.
/// `rows` estimates the rows of a plan.
pub(super) fn aggregate_of_groups(
    name: &str,
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
    rows: &dyn Fn(&dyn ExecutionPlan) -> Result<Option<usize>>,
) -> Result<Option<f64>> {
    let Some((aggregate, index)) = aggregate_output(plan, index) else {
        return Ok(None);
    };
    let Some((distribution, groups)) = group_distribution(aggregate, index, None, rows)? else {
        return Ok(None);
    };
    Ok(match name {
        "avg" => Some(distribution.moments().0),
        "sum" => Some(distribution.moments().0 * groups as f64),
        _ => None,
    })
}

/// The distribution over the groups of aggregate `index` of `aggregate`, of `groups` groups or
/// as many as `rows` estimates, with the number of groups: from the mean and variance of the
/// aggregated values, the aggregates of the groups of another aggregation or else uniform over
/// their range, and groups of the mean size. Sums and averages are about normal (the central
/// limit theorem), counts Poisson, and minimums and maximums follow the order statistics of the
/// group's values.
fn group_distribution(
    aggregate: &AggregateExec,
    index: usize,
    groups: Option<usize>,
    rows: &dyn Fn(&dyn ExecutionPlan) -> Result<Option<usize>>,
) -> Result<Option<(Distribution, usize)>> {
    let Some(input) = aggregated_input(aggregate) else {
        return Ok(None);
    };
    let function = &aggregate.aggr_expr()[index];
    if function.is_distinct() {
        return Ok(None);
    }
    let groups = match groups {
        Some(groups) => Some(groups),
        None => rows(aggregate)?,
    };
    let (Some(input_rows), Some(groups)) = (rows(input.as_ref())?, groups) else {
        return Ok(None);
    };
    let size = input_rows as f64 / groups.max(1) as f64;
    let name = function.fun().name();
    if name == "count" {
        let distribution = Distribution::Normal {
            mean: size,
            variance: size,
        };
        return Ok(Some((distribution, groups)));
    }
    let arguments = function.expressions();
    let [argument] = arguments.as_slice() else {
        return Ok(None);
    };
    let Some((mean, variance)) = value_moments(argument, input, rows)? else {
        return Ok(None);
    };
    let distribution = match name {
        "sum" => Distribution::Normal {
            mean: size * mean,
            variance: size * variance,
        },
        "avg" => Distribution::Normal {
            mean,
            variance: variance / size.max(1.0),
        },
        "min" | "max" => {
            // The uniform range of the moments.
            let half = (3.0 * variance).sqrt();
            let (low, high) = (mean - half, mean + half);
            if name == "min" {
                Distribution::Minimum { low, high, size }
            } else {
                Distribution::Maximum { low, high, size }
            }
        }
        _ => return Ok(None),
    };
    Ok(Some((distribution, groups)))
}

/// The mean and variance of the values of `expr` over the rows of `plan`: those of the
/// aggregates of the groups of an aggregation that a column passes on, and else of values
/// uniform over the range of the expression.
fn value_moments(
    expr: &Arc<dyn PhysicalExpr>,
    plan: &Arc<dyn ExecutionPlan>,
    rows: &dyn Fn(&dyn ExecutionPlan) -> Result<Option<usize>>,
) -> Result<Option<(f64, f64)>> {
    if let Some(column) = column_of(expr)
        && let Some((aggregate, index)) = aggregate_output(plan, column.index())
    {
        return Ok(group_distribution(aggregate, index, None, rows)?
            .map(|(distribution, _)| distribution.moments()));
    }
    let statistics = StatisticsContext::new().compute(plan.as_ref(), &StatisticsArgs::new())?;
    Ok(expression_range(expr, &statistics)
        .filter(|(low, high)| low <= high)
        .map(|(low, high)| ((low + high) / 2.0, (high - low).powi(2) / 12.0)))
}

/// The least and greatest value of `expr` over rows of `statistics`, by interval arithmetic on
/// the ranges of the columns it reads.
pub(super) fn expression_range(
    expr: &Arc<dyn PhysicalExpr>,
    statistics: &Statistics,
) -> Option<(f64, f64)> {
    if let Some(column) = expr.downcast_ref::<Column>() {
        let column = statistics.column_statistics.get(column.index())?;
        return Some((
            to_f64(column.min_value.get_value()?)?,
            to_f64(column.max_value.get_value()?)?,
        ));
    }
    if let Some(literal) = expr.downcast_ref::<Literal>() {
        let value = to_f64(literal.value())?;
        return Some((value, value));
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        return expression_range(cast.expr(), statistics);
    }
    if let Some(cast) = expr.downcast_ref::<TryCastExpr>() {
        return expression_range(cast.expr(), statistics);
    }
    if let Some(negative) = expr.downcast_ref::<NegativeExpr>() {
        let (low, high) = expression_range(negative.arg(), statistics)?;
        return Some((-high, -low));
    }
    let binary = expr.downcast_ref::<BinaryExpr>()?;
    let (a, b) = expression_range(binary.left(), statistics)?;
    let (c, d) = expression_range(binary.right(), statistics)?;
    let span = |values: [f64; 4]| {
        let low = values.iter().copied().fold(f64::INFINITY, f64::min);
        let high = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        (low.is_finite() && high.is_finite()).then_some((low, high))
    };
    match binary.op() {
        Operator::Plus => Some((a + c, b + d)),
        Operator::Minus => Some((a - d, b - c)),
        Operator::Multiply => span([a * c, a * d, b * c, b * d]),
        Operator::Divide if c > 0.0 || d < 0.0 => span([a / c, a / d, b / c, b / d]),
        _ => None,
    }
}

/// The distribution of an aggregate of a group's values.
#[derive(Debug)]
enum Distribution {
    Normal { mean: f64, variance: f64 },
    Minimum { low: f64, high: f64, size: f64 },
    Maximum { low: f64, high: f64, size: f64 },
}

impl Distribution {
    /// The probability that the aggregate is above `value`.
    fn above(&self, value: f64) -> f64 {
        match *self {
            Self::Normal { mean, variance } if variance > 0.0 => {
                0.5 * libm::erfc((value - mean) / (2.0 * variance).sqrt())
            }
            Self::Normal { mean, .. } => f64::from(u8::from(mean > value)),
            Self::Minimum { low, high, size } => {
                // Every value of the group is above `value`.
                uniform_above(low, high, value).powf(size)
            }
            Self::Maximum { low, high, size } => {
                // Not every value of the group is at most `value`.
                1.0 - (1.0 - uniform_above(low, high, value)).powf(size)
            }
        }
    }

    /// The mean and variance of the aggregate. The least of `n` values uniform over a range lies
    /// `1 / (n + 1)` of the way up it, the greatest `n / (n + 1)`, and both vary by
    /// `n / ((n + 1)^2 (n + 2))` of the range squared.
    fn moments(&self) -> (f64, f64) {
        match *self {
            Self::Normal { mean, variance } => (mean, variance),
            Self::Minimum { low, high, size } | Self::Maximum { low, high, size } => {
                let up = match self {
                    Self::Minimum { .. } => 1.0 / (size + 1.0),
                    _ => size / (size + 1.0),
                };
                let variance = (high - low).powi(2) * size / ((size + 1.0).powi(2) * (size + 2.0));
                (low + (high - low) * up, variance)
            }
        }
    }
}

/// The probability that a value uniform over `low..=high` is above `value`.
fn uniform_above(low: f64, high: f64, value: f64) -> f64 {
    if high > low {
        ((high - value) / (high - low)).clamp(0.0, 1.0)
    } else {
        f64::from(u8::from(low > value))
    }
}

/// The column, comparison and literal of `conjunct` if it compares a column, or a cast of one,
/// with a numeric literal by order, with the column on the left.
fn compared_with_literal(conjunct: &Arc<dyn PhysicalExpr>) -> Option<(&Column, Operator, f64)> {
    let binary = conjunct.downcast_ref::<BinaryExpr>()?;
    let literal = |expr: &Arc<dyn PhysicalExpr>| to_f64(expr.downcast_ref::<Literal>()?.value());
    let (column, op, value) = match (column_of(binary.left()), binary.right()) {
        (Some(column), right) => (column, *binary.op(), literal(right)?),
        (None, right) => (
            column_of(right)?,
            binary.op().swap()?,
            literal(binary.left())?,
        ),
    };
    matches!(
        op,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    )
    .then_some((column, op, value))
}

/// The aggregation and the index of its aggregate that output column `index` of `plan` is,
/// through the operators that pass columns on unchanged.
fn aggregate_output(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
) -> Option<(&AggregateExec, usize)> {
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let groups = aggregate.group_expr();
        let complete = is_complete(aggregate);
        let grouped = groups.expr().len();
        return (complete && groups.is_single() && index >= grouped)
            .then(|| (aggregate, index - grouped))
            .filter(|(aggregate, index)| *index < aggregate.aggr_expr().len());
    }
    let (input, index) = source_column(plan.as_ref(), index)?;
    aggregate_output(input, index)
}

/// Whether `aggregate` returns its aggregates' final values.
pub(super) fn is_complete(aggregate: &AggregateExec) -> bool {
    matches!(
        aggregate.mode(),
        AggregateMode::Final
            | AggregateMode::FinalPartitioned
            | AggregateMode::Single
            | AggregateMode::SinglePartitioned
    )
}

/// The input whose rows `aggregate` aggregates: its own, or that of the partial aggregation
/// below it.
pub(super) fn aggregated_input(aggregate: &AggregateExec) -> Option<&Arc<dyn ExecutionPlan>> {
    if matches!(
        aggregate.mode(),
        AggregateMode::Single | AggregateMode::SinglePartitioned
    ) {
        return Some(aggregate.input());
    }
    let mut plan = aggregate.input();
    loop {
        if let Some(partial) = plan.downcast_ref::<AggregateExec>() {
            return matches!(partial.mode(), AggregateMode::Partial).then(|| partial.input());
        }
        let children = plan.children();
        let [input] = children.as_slice() else {
            return None;
        };
        plan = *input;
    }
}

#[cfg(test)]
mod tests {
    use super::Distribution;

    #[test]
    fn sums_of_many_values_rarely_reach_far_above_their_mean() {
        // Four values uniform over 1..=50: a sum of mean 102.
        let variance = 4.0 * 49.0 * 49.0 / 12.0;
        let sum = Distribution::Normal {
            mean: 4.0 * 25.5,
            variance,
        };
        assert!((sum.above(102.0) - 0.5).abs() < 1e-9);
        assert!(sum.above(300.0) < 1e-9);
        // One standard deviation above the mean.
        let sigma = f64::sqrt(variance);
        assert!((sum.above(102.0 + sigma) - 0.1587).abs() < 1e-3);
    }

    #[test]
    fn extremes_of_uniform_values_lie_toward_their_ends() {
        let max = Distribution::Maximum {
            low: 0.0,
            high: 100.0,
            size: 4.0,
        };
        // The greatest of 4 uniform values lies 4/5 of the way up on average.
        assert!((max.moments().0 - 80.0).abs() < 1e-9);
        let min = Distribution::Minimum {
            low: 0.0,
            high: 100.0,
            size: 4.0,
        };
        assert!((min.moments().0 - 20.0).abs() < 1e-9);
    }

    #[test]
    fn maximums_of_groups_are_above_most_values() {
        let max = Distribution::Maximum {
            low: 0.0,
            high: 100.0,
            size: 4.0,
        };
        // Not all four values at most 50: 1 - 0.5^4.
        assert!((max.above(50.0) - 0.9375).abs() < 1e-9);
        let min = Distribution::Minimum {
            low: 0.0,
            high: 100.0,
            size: 4.0,
        };
        assert!((min.above(50.0) - 0.0625).abs() < 1e-9);
    }
}

#[cfg(test)]
mod plan_tests {
    use std::sync::Arc;

    use datafusion::common::Result;
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, col, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

    use crate::statistics::statistics_registry;
    use crate::statistics::tests::table;

    /// The rows of `SELECT l0 FROM l GROUP BY l0 HAVING sum(l1) > threshold` over 4000 line
    /// items of 1000 orders with quantities of 1 to 50.
    fn groups_above(threshold: i64) -> Result<usize> {
        let input = table("l", 4000, &[1000, 50]);
        let schema = input.schema();
        let sum = AggregateExprBuilder::new(sum_udaf(), vec![col("l1", &schema)?])
            .schema(Arc::clone(&schema))
            .alias("total")
            .build()?;
        let group = PhysicalGroupBy::new_single(vec![(col("l0", &schema)?, "l0".to_string())]);
        let aggregate: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group,
            vec![Arc::new(sum)],
            vec![None],
            input,
            schema,
        )?);
        let predicate = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("total", 1)),
            Operator::Gt,
            lit(threshold),
        ));
        let filter: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, aggregate)?);
        let statistics = StatisticsContext::new_with_registry(statistics_registry())
            .compute(filter.as_ref(), &StatisticsArgs::new())?;
        Ok(*statistics.num_rows.get_value().unwrap_or(&usize::MAX))
    }

    #[test]
    fn having_on_sums_follows_their_distribution() -> Result<()> {
        // Groups of four quantities sum to 102 on average, 28.3 the standard deviation.
        assert_eq!(groups_above(102)?, 500);
        let tail = groups_above(150)?;
        assert!((40..=50).contains(&tail), "{tail}");
        assert_eq!(groups_above(300)?, 0);
        Ok(())
    }
}
