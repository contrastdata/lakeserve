use std::sync::Arc;

use arrow::array::{Decimal128Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::execution::SessionStateBuilder;
use datafusion::functions_aggregate::expr_fn::{avg, count, count_distinct, max, sum};
use datafusion::optimizer::Optimizer;
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion_expr::{TableSource, col, lit, scalar_subquery, when};

use super::*;
use crate::simplify_expressions::SimplifyExpressions;

/// Facts `f` (key `k` with nulls, `q` from 0 to 99, a price `p` and a nullable `x`), the same
/// rows as another table `g`, and a dimension `d` of their keys.
struct Tables {
    f: Arc<dyn TableSource>,
    g: Arc<dyn TableSource>,
    d: Arc<dyn TableSource>,
}

fn tables() -> Result<Tables> {
    let rows = 0..1000i64;
    let facts = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("q", DataType::Int64, true),
            Field::new("p", DataType::Decimal128(7, 2), true),
            Field::new("x", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter(
                rows.clone().map(|i| (i % 11 != 0).then_some(i % 7)),
            )),
            Arc::new(Int64Array::from_iter(
                rows.clone().map(|i| (i % 13 != 0).then_some(i % 100)),
            )),
            Arc::new(
                Decimal128Array::from_iter(rows.clone().map(|i| Some(i128::from(i * 37 % 1009))))
                    .with_precision_and_scale(7, 2)?,
            ),
            Arc::new(Int64Array::from_iter(
                rows.map(|i| (i % 3 != 0).then_some(i % 5)),
            )),
        ],
    )?;
    let dimension = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("dk", DataType::Int64, false),
            Field::new("hour", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..7)),
            Arc::new(Int64Array::from_iter_values((0..7).map(|i| i / 2))),
            Arc::new(StringArray::from_iter_values(
                (0..7).map(|i| ["a", "b"][i % 2]),
            )),
        ],
    )?;
    let source = |batch: &RecordBatch| -> Result<Arc<dyn TableSource>> {
        let table = MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])?;
        Ok(provider_as_source(Arc::new(table)))
    };
    Ok(Tables {
        f: source(&facts)?,
        g: source(&facts)?,
        d: source(&dimension)?,
    })
}

impl Tables {
    fn f(&self) -> Result<LogicalPlanBuilder> {
        LogicalPlanBuilder::scan("f", Arc::clone(&self.f), None)
    }

    fn g(&self) -> Result<LogicalPlanBuilder> {
        LogicalPlanBuilder::scan("g", Arc::clone(&self.g), None)
    }

    fn d(&self) -> Result<LogicalPlanBuilder> {
        LogicalPlanBuilder::scan("d", Arc::clone(&self.d), None)
    }

    /// `SELECT (SELECT value FROM f WHERE filter)`, a value of the facts.
    fn of_f(&self, value: Expr, filter: Expr) -> Result<Expr> {
        value_of(self.f()?.filter(filter)?, value)
    }
}

/// A session with the rewrite, or with it turned off.
fn session(fuse: bool) -> SessionContext {
    let mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> = vec![];
    for rule in Optimizer::new().rules {
        let simplifies = rule.name() == SimplifyExpressions::default().name();
        rules.push(rule);
        if simplifies {
            // As statistics would count them of `f`: few of `x`, and many of `p`.
            rules.push(Arc::new(FuseScalarAggregates::new(
                |_, column| match column.name() {
                    "x" => Some(5),
                    "p" => Some(MAX_DISTINCT_VALUES + 1),
                    _ => None,
                },
                if fuse { |_| true } else { |_| false },
            )));
        }
    }
    SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rules(rules)
            .build(),
    )
}

/// The `values` of the rows of `input`, in one row.
fn total(input: LogicalPlanBuilder, values: Vec<Expr>) -> Result<LogicalPlanBuilder> {
    input.aggregate(Vec::<Expr>::new(), values)
}

/// `(SELECT value FROM input)`.
fn value_of(input: LogicalPlanBuilder, value: Expr) -> Result<Expr> {
    Ok(scalar_subquery(Arc::new(
        total(input, vec![value])?.build()?,
    )))
}

/// `SELECT values FROM input`, each value under a name of its own.
fn select(input: LogicalPlanBuilder, values: Vec<Expr>) -> Result<LogicalPlan> {
    let named = values
        .into_iter()
        .enumerate()
        .map(|(index, value)| value.alias(format!("v{index}")));
    input.project(named)?.build()
}

/// `SELECT values`.
fn values(values: Vec<Expr>) -> Result<LogicalPlan> {
    select(LogicalPlanBuilder::empty(true), values)
}

/// The cross join of `inputs`, under the names `a`, `b` and so on.
fn crossed(inputs: Vec<LogicalPlanBuilder>) -> Result<LogicalPlan> {
    let mut joined: Option<LogicalPlanBuilder> = None;
    for (input, name) in inputs.into_iter().zip(["a", "b", "c"]) {
        let input = input.alias(name)?;
        joined = Some(match joined {
            Some(joined) => joined.cross_join(input.build()?)?,
            None => input,
        });
    }
    match joined {
        Some(joined) => joined.build(),
        None => datafusion_common::internal_err!("nothing to join"),
    }
}

fn q() -> Expr {
    col("q")
}

fn x() -> Expr {
    col("x")
}

fn rows() -> Expr {
    count(lit(1i64))
}

/// Runs `plan` with the rewrite and without it: the answers and their schemas are the same, and
/// the optimized plan with it has `scans` scans.
async fn check(plan: LogicalPlan, scans: usize) -> Result<LogicalPlan> {
    let mut answers = vec![];
    let mut plans = vec![];
    for fuse in [false, true] {
        let frame = DataFrame::new(session(fuse).state(), plan.clone());
        let schema = frame.schema().clone();
        plans.push(frame.clone().into_optimized_plan()?);
        let batches = frame.collect().await?;
        answers.push((schema, pretty_format_batches(&batches)?.to_string()));
    }
    let text = plan.display_indent();
    assert_eq!(answers[0], answers[1], "{text}");
    let apart = plans[0].display_indent().to_string();
    assert!(!apart.contains("__fused"), "{apart}");
    let Some(optimized) = plans.pop() else {
        return datafusion_common::internal_err!("no plan");
    };
    let mut read = 0;
    optimized.apply_with_subqueries(|node| {
        read += usize::from(matches!(node, LogicalPlan::TableScan(_)));
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(read, scans, "{text}\n{}", optimized.display_indent());
    Ok(optimized)
}

#[tokio::test]
async fn scalar_subqueries_of_a_projection() -> Result<()> {
    let t = tables()?;
    // The buckets of TPC-DS q9, which share their filters by three, and one that keeps no row.
    let bucket = |low: i64, high: i64, least: i64| -> Result<Expr> {
        let of = |value| t.of_f(value, q().between(lit(low), lit(high)));
        when(of(rows())?.gt(lit(least)), of(avg(col("p")))?).otherwise(of(avg(x()))?)
    };
    let none = || q().between(lit(200i64), lit(239i64));
    let next = total(t.f()?.filter(none())?, vec![sum(x()).alias("s")])?
        .project(vec![col("s") + lit(1i64)])?
        .build()?;
    let plan = select(
        t.d()?.sort(vec![col("dk").sort(true, false)])?,
        vec![
            col("name"),
            bucket(0, 19, 100)?,
            bucket(20, 39, 1000)?,
            t.of_f(rows(), none())?,
            scalar_subquery(Arc::new(next)),
        ],
    )?;
    let plan = check(plan, 2).await?;
    let text = plan.display_indent().to_string();
    assert!(text.contains("FILTER"), "{text}");
    let sums = || -> Result<Vec<Expr>> {
        Ok(vec![
            t.of_f(sum(x()), q().lt(lit(9i64)))?,
            t.of_f(sum(x()), q().gt(lit(90i64)))?,
        ])
    };
    // Without rows to project there are no values.
    check(select(t.d()?.filter(col("dk").lt(lit(0i64)))?, sums()?)?, 2).await?;
    check(values(sums()?)?, 1).await?;
    Ok(())
}

#[tokio::test]
async fn cross_joined_aggregates() -> Result<()> {
    let t = tables()?;
    let one = || col("k").eq(lit(1i64));
    let plan = crossed(vec![
        total(
            t.f()?.filter(q().lt(lit(10i64)).and(one()))?,
            vec![rows().alias("n"), sum(col("p")).alias("s")],
        )?,
        total(t.d()?, vec![max(col("name")).alias("m")])?,
        total(
            t.f()?.filter(one().and(q().gt_eq(lit(50i64))))?,
            vec![rows().alias("n"), sum(col("p")).alias("t")],
        )?,
    ])?;
    check(plan, 2).await?;
    // The same name for the values of different aggregates.
    let counted = |filter| total(t.f()?.filter(filter)?, vec![count(x()).alias("n")]);
    let plan = crossed(vec![
        counted(q().lt(lit(10i64)))?,
        counted(q().gt(lit(10i64)))?,
    ])?;
    let plan = select(
        LogicalPlanBuilder::from(plan),
        vec![col("a.n") - col("b.n")],
    )?;
    check(plan, 1).await?;
    Ok(())
}

#[tokio::test]
async fn aggregates_of_the_same_joins() -> Result<()> {
    let t = tables()?;
    // The half hours of TPC-DS q88: the filters are on a dimension, some under other names.
    let hour = |hour: i64| {
        let filter = col("k")
            .eq(col("dk"))
            .and(col("hour").eq(lit(hour)))
            .and(col("name").eq(lit("a")));
        let joined = t.f()?.cross_join(t.d()?.build()?)?.filter(filter)?;
        total(joined, vec![rows().alias(format!("h{hour}"))])
    };
    let plan = check(crossed(vec![hour(0)?, hour(1)?, hour(2)?])?, 2).await?;
    let text = plan.display_indent().to_string();
    assert_eq!(text.matches("Join").count(), 1, "{text}");
    let renamed = |name: &str, key: &str, filter: fn(Expr) -> Expr| {
        let column = |column: &str| col(format!("{name}.{column}"));
        let facts = t
            .f()?
            .project(vec![col("k").alias(key), col("p"), col("q")])?
            .alias(name)?;
        let joined = facts
            .join_on(
                t.d()?.build()?,
                JoinType::Inner,
                vec![column(key).eq(col("dk"))],
            )?
            .filter(filter(column("q")))?;
        total(joined, vec![sum(column("p")).alias(format!("h_{name}"))])
    };
    let plan = crossed(vec![
        renamed("u", "a", |q| q.lt(lit(5i64)))?,
        renamed("v", "b", |q| q.gt(lit(95i64)))?,
    ])?;
    check(plan, 2).await?;
    Ok(())
}

#[tokio::test]
async fn keeps_aggregates_of_other_rows() -> Result<()> {
    let t = tables()?;
    let few = || q().lt(lit(9i64));
    let many = || q().gt(lit(9i64));
    let joined = |key: &str, filter: Expr| -> Result<LogicalPlanBuilder> {
        t.f()?
            .join_on(
                t.d()?.build()?,
                JoinType::Inner,
                vec![col(key).eq(col("dk"))],
            )?
            .filter(filter)
    };
    // Another table, and other joins.
    let of_g = value_of(t.g()?.filter(many())?, sum(x()))?;
    check(values(vec![t.of_f(sum(x()), few())?, of_g])?, 2).await?;
    let of_join = value_of(joined("k", many())?, sum(x()))?;
    check(values(vec![t.of_f(sum(x()), few())?, of_join])?, 3).await?;
    let plan = values(vec![
        value_of(joined("k", few())?, sum(x()))?,
        value_of(joined("q", many())?, sum(x()))?,
    ])?;
    check(plan, 4).await?;
    // Groups may be none or many.
    let grouped = t
        .f()?
        .filter(few())?
        .aggregate(vec![col("k")], vec![sum(x()).alias("s")])?
        .project(vec![col("s")])?;
    let single = total(t.f()?.filter(q().lt(lit(0i64)))?, vec![sum(x()).alias("s")])?;
    let plan = LogicalPlanBuilder::from(crossed(vec![grouped, single])?)
        .filter(col("a.s").eq(lit(7i64)))?
        .build()?;
    check(plan, 2).await?;
    // A HAVING may drop the row.
    let having = total(t.f()?.filter(few())?, vec![sum(x()).alias("s")])?
        .filter(col("s").gt(lit(1000i64)))?;
    let other = total(t.f()?.filter(many())?, vec![sum(x()).alias("t")])?;
    check(crossed(vec![having, other])?, 2).await?;
    Ok(())
}

#[tokio::test]
async fn keeps_aggregates_that_do_better_alone() -> Result<()> {
    let t = tables()?;
    let few = || q().lt(lit(9i64));
    let many = || q().gt(lit(9i64));
    let key = |key: i64| col("k").eq(lit(key));
    let of_all = |value| value_of(t.f()?, value);
    // Filters on different columns, one of them none.
    let plan = values(vec![t.of_f(sum(x()), few())?, t.of_f(sum(x()), key(3))?])?;
    check(plan, 2).await?;
    check(
        values(vec![of_all(sum(x()))?, t.of_f(sum(x()), key(3))?])?,
        2,
    )
    .await?;
    // The other aggregates of a query still fuse.
    let plan = values(vec![
        t.of_f(sum(x()), few())?,
        t.of_f(sum(x()), key(3))?,
        t.of_f(sum(x()), many())?,
        t.of_f(sum(x()), key(4))?,
    ])?;
    check(plan, 2).await?;
    // Distinct values, unless they are few.
    for (column, scans) in [("p", 2), ("k", 2), ("x", 1)] {
        let distinct = || count_distinct(col(column));
        let plan = values(vec![
            t.of_f(distinct(), few())?,
            t.of_f(distinct(), many())?,
        ])?;
        check(plan, scans).await?;
    }
    let of_x = |filter| {
        let of_x = vec![
            avg(x()).alias("mean"),
            count(x()).alias("n"),
            count_distinct(x()).alias("distinct"),
        ];
        total(t.f()?.filter(filter)?, of_x)
    };
    check(crossed(vec![of_x(few())?, of_x(many())?])?, 1).await?;
    // Statistics answer the first.
    check(values(vec![of_all(max(x()))?, of_all(sum(x()))?])?, 2).await?;
    check(values(vec![of_all(avg(x()))?, of_all(sum(x()))?])?, 1).await?;
    Ok(())
}

#[tokio::test]
async fn evaluates_no_expression_that_fails_on_the_rows_of_others() -> Result<()> {
    let t = tables()?;
    let zero = || x().eq(lit(0i64));
    // A quotient may divide by zero on the rows of the second. A filter evaluates its conjuncts on
    // all rows, so the divisor is never zero here, which the rule cannot know.
    let quotient = lit(10i64) / (x() + lit(1i64));
    let safe = x().gt(lit(0i64)).and(quotient.gt(lit(2i64)));
    check(
        values(vec![t.of_f(sum(q()), safe)?, t.of_f(sum(q()), zero())?])?,
        2,
    )
    .await?;
    // The rows of the second divide by zero.
    let quotient = || lit(10i64) / x();
    let both = |filter: Expr| -> Result<Expr> {
        let values = vec![sum(quotient()).alias("s"), avg(quotient()).alias("a")];
        let plan = total(t.f()?.filter(filter)?, values)?.project(vec![col("s") + col("a")])?;
        Ok(scalar_subquery(Arc::new(plan.build()?)))
    };
    let plan = values(vec![both(x().gt(lit(0i64)))?, t.of_f(sum(q()), zero())?])?;
    check(plan, 2).await?;
    // All evaluate the quotient, on the rows that the fused aggregate reads.
    let plan = values(vec![
        both(x().eq(lit(1i64)))?,
        t.of_f(sum(quotient()), x().gt(lit(2i64)))?,
    ])?;
    check(plan, 1).await?;
    Ok(())
}

#[tokio::test]
async fn fuses_up_to_a_number_of_filters() -> Result<()> {
    let t = tables()?;
    let sums = |count: usize| -> Result<LogicalPlan> {
        let sums = (0..count as i64).map(|i| t.of_f(sum(x()), q().eq(lit(i))));
        values(sums.collect::<Result<Vec<_>>>()?)
    };
    check(sums(MAX_FILTERS)?, 1).await?;
    check(sums(MAX_FILTERS + 2)?, 2).await?;
    Ok(())
}
