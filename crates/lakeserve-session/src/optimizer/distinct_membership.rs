//! Exact top-K pruning for membership in the groups with the most distinct values:
//!
//! ```sql
//! SELECT * FROM f WHERE f.g IN (
//!   SELECT g FROM t GROUP BY g ORDER BY COUNT(DISTINCT v) DESC LIMIT 10)
//! ```
//!
//! Only which groups are in the top K matters. A group's row count bounds its distinct count
//! from above, and the distinct count of a hash sample of its values (`xxhash64(v)` in one of
//! `SAMPLE_BUCKETS` buckets) bounds it from below. A group whose upper bound is below the K-th
//! largest lower bound cannot be in the top K and is dropped. A group whose lower bound exceeds
//! the K-th largest upper bound is certainly in it and is scored `i64::MAX` without its full
//! distinct set. Only the groups in between are counted exactly, so the sort and limit above
//! select the same groups. The rule requires that the limit has no offset and nothing above the
//! aggregate but the sort and limit reads the count.
//!
//! It is a [`LogicalRewriter`] that the query planner runs after logical optimization, since it
//! awaits the table's measured value frequencies. It fires only in a single process with the
//! automatic distinct rewrite on, over an Iceberg scan whose statistics count many distinct
//! values and few groups, and when those frequencies predict that the bounds resolve enough
//! groups; see the constants below.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::Session;
use datafusion::common::alias::AliasGenerator;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{NullEquality, Result, ScalarValue};
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions_aggregate::count::{Count, count, count_distinct};
use datafusion::functions_window::nth_value::nth_value;
use datafusion::logical_expr::logical_plan::{FetchType, SkipType};
use datafusion::logical_expr::{
    Aggregate, Expr, ExprFunctionExt, Join, JoinType, LogicalPlan, LogicalPlanBuilder, Projection,
    ScalarUDF, TableScan, WindowFrame, bitwise_and, col, lit, when,
};
use datafusion_spark::function::hash::xxhash64::SparkXxhash64;
use lakeserve_common_datafusion::logical_rewriter::LogicalRewriter;
use lakeserve_common_datafusion::options::AutoDistinctRewrite;
use lakeserve_common_datafusion::scan::ColumnFrequencies;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_iceberg::logical::IcebergTableSource;

use super::grouped_distinct::scan_columns;

/// The hash buckets of the sample, a power of two: a value is sampled when the low bits of its
/// hash are zero.
const SAMPLE_BUCKETS: i64 = 128;
/// The fewest rows that the limit keeps. A cost threshold.
const MIN_LIMIT: usize = 2;
/// The most rows that the limit keeps. A cost threshold.
const MAX_LIMIT: usize = 32;
/// The most groups, as the table's statistics count them. A cost threshold.
const MAX_GROUPS: usize = 128;
/// The fewest distinct values, as the table's statistics count them, for the full distinct
/// sets to be worth avoiding. A cost threshold.
const MIN_DISTINCT_VALUES: usize = 1 << 25;
/// The fewest values the measured frequencies must have counted to be trusted. A cost
/// threshold.
const MIN_COUNTED_VALUES: u64 = 1024;
/// The least frequency assumed at the top-K boundary of the measured frequencies. A cost
/// threshold.
const MIN_BOUNDARY: u64 = 4;
/// How many times the boundary a frequent group's expected sampled distinct count must be for
/// its bounds to be predicted to resolve it. A cost threshold.
const RESOLVE_MARGIN: f64 = 2.0;
/// The groups predicted to resolve must hold at least one in this many counted values. A cost
/// threshold.
const RESOLVED_SHARE: u64 = 4;

/// The rewrite described in the module documentation.
#[derive(Debug)]
pub(crate) struct DistinctMembership;

#[async_trait]
impl LogicalRewriter for DistinctMembership {
    fn name(&self) -> &str {
        "distinct_membership"
    }

    async fn rewrite(
        &self,
        plan: LogicalPlan,
        session: &dyn Session,
    ) -> Result<Transformed<LogicalPlan>> {
        if !session
            .config()
            .get_extension::<AutoDistinctRewrite>()
            .is_some_and(|s| s.deployment == Deployment::SingleProcess && s.is_automatic())
        {
            return Ok(Transformed::no(plan));
        }
        let mut builds = Vec::new();
        plan.apply_with_subqueries(|p| {
            if let LogicalPlan::Join(j) = p
                && let Some(build) = membership_input(j)
                && ranked_group(build).is_some()
            {
                builds.push(Arc::clone(build));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let mut replacements = Vec::new();
        let aliases = AliasGenerator::new();
        for build in builds {
            if let Some(ranked) = classify_if_skewed(&build, session, &aliases).await? {
                replacements.push((build, Arc::new(ranked)));
            }
        }
        if replacements.is_empty() {
            return Ok(Transformed::no(plan));
        }
        plan.transform_up_with_subqueries(|p| {
            let LogicalPlan::Join(mut join) = p else {
                return Ok(Transformed::no(p));
            };
            if let Some(input) = membership_input(&join)
                && let Some((_, ranked)) = replacements.iter().find(|(old, _)| old == input)
            {
                if join.join_type == JoinType::LeftSemi {
                    join.right = Arc::clone(ranked)
                } else {
                    join.left = Arc::clone(ranked)
                }
                return Ok(Transformed::yes(LogicalPlan::Join(join)));
            }
            Ok(Transformed::no(LogicalPlan::Join(join)))
        })
    }
}

fn membership_input(join: &Join) -> Option<&Arc<LogicalPlan>> {
    let build = match join.join_type {
        JoinType::LeftSemi => &join.right,
        JoinType::RightSemi => &join.left,
        _ => return None,
    };
    (!join.null_aware
        && join.filter.is_none()
        && matches!(join.on.as_slice(), [(Expr::Column(_), Expr::Column(_))])
        && build.schema().fields().len() == 1)
        .then_some(build)
}

async fn classify_if_skewed(
    build: &LogicalPlan,
    session: &dyn Session,
    aliases: &AliasGenerator,
) -> Result<Option<LogicalPlan>> {
    let Some((depth, k, aggregate)) = ranked_group(build) else {
        return Ok(None);
    };
    let Some((value, scan, group_name, ndv)) = eligible(aggregate, k) else {
        return Ok(None);
    };
    let Some(source) = scan.source.downcast_ref::<IcebergTableSource>() else {
        return Ok(None);
    };
    let frequencies = source
        .scan()
        .filter_value_frequencies(session, &scan.filters)
        .await;
    if !frequencies
        .as_ref()
        .and_then(|f| f.get(&group_name))
        .is_some_and(|f| likely_to_resolve(f, k, ndv))
    {
        return Ok(None);
    }
    let hash = ScalarUDF::from(SparkXxhash64::new()).call(vec![col("user_key")]);
    let sample = bitwise_and(hash, lit(SAMPLE_BUCKETS - 1)).eq(lit(0i64));
    let mut ranked = classify(aggregate, value, sample, k, aliases)?;
    let mut node = build;
    let mut ancestors = Vec::with_capacity(depth);
    for _ in 0..depth {
        ancestors.push(node);
        node = node.inputs()[0];
    }
    for parent in ancestors.into_iter().rev() {
        ranked = parent.with_new_exprs(parent.expressions(), vec![ranked])?;
    }
    Ok(Some(session.optimize(&ranked)?))
}

fn likely_to_resolve(freq: &ColumnFrequencies, k: usize, ndv: usize) -> bool {
    if freq.counted < MIN_COUNTED_VALUES || freq.table_rows == 0 || freq.rows != freq.table_rows {
        return false;
    }
    // scan_columns admits at most one excluded value of this group column.
    let mut counts: Vec<_> = freq
        .frequent
        .iter()
        .filter(|(key, _)| !freq.files.iter().any(|(excluded, _)| excluded == key))
        .map(|(_, count)| *count)
        .collect();
    counts.sort_unstable_by(|a, b| b.cmp(a));
    let boundary = counts
        .get(k - 1)
        .copied()
        .unwrap_or(0)
        .saturating_add(freq.max_error)
        .max(MIN_BOUNDARY);
    // Estimate distinct density from the whole snapshot, with headroom for
    // the sampled frequencies. Exact bounds measured on the rows decide which
    // groups to skip even when this estimate is wrong.
    let sampled_fraction = ndv as f64 / freq.table_rows as f64 / SAMPLE_BUCKETS as f64;
    let resolved: u64 = counts
        .into_iter()
        .take_while(|&n| n as f64 * sampled_fraction > RESOLVE_MARGIN * boundary as f64)
        .sum();
    resolved >= freq.counted.div_ceil(RESOLVED_SHARE)
}

fn source_column(mut expr: &Expr, schema: &datafusion::common::DFSchema) -> Option<usize> {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    let Expr::Column(c) = expr else { return None };
    schema.index_of_column(c).ok()
}

/// Track the membership key and leading sort key through column renames.
/// Reject offsets and every operator that could use the substituted count.
fn ranked_group(mut p: &LogicalPlan) -> Option<(usize, usize, &Aggregate)> {
    let mut group = 0;
    let mut score = None;
    let mut limit = None;
    let mut depth = 0;
    loop {
        p = match p {
            LogicalPlan::SubqueryAlias(a) => &a.input,
            LogicalPlan::Projection(pr) => {
                let map = |i| source_column(pr.expr.get(i)?, pr.input.schema());
                // Computed columns could expose the count or its evaluation error.
                if !pr
                    .expr
                    .iter()
                    .all(|e| source_column(e, pr.input.schema()).is_some())
                {
                    return None;
                }
                group = map(group)?;
                if let Some(i) = score {
                    score = Some(map(i)?);
                }
                &pr.input
            }
            LogicalPlan::Limit(l) if score.is_none() => {
                if !matches!(l.get_skip_type().ok()?, SkipType::Literal(0)) {
                    return None;
                }
                let FetchType::Literal(Some(n)) = l.get_fetch_type().ok()? else {
                    return None;
                };
                limit = Some(limit.map_or(n, |old: usize| old.min(n)));
                &l.input
            }
            LogicalPlan::Sort(s) if score.is_none() => {
                let first = s.expr.first()?;
                if first.asc
                    || !s
                        .expr
                        .iter()
                        .all(|e| source_column(&e.expr, s.input.schema()).is_some())
                {
                    return None;
                }
                score = Some(source_column(&first.expr, s.input.schema())?);
                if let Some(n) = s.fetch {
                    limit = Some(limit.map_or(n, |old| old.min(n)));
                }
                &s.input
            }
            LogicalPlan::Aggregate(a)
                if group == 0
                    && score == Some(1)
                    && a.group_expr.len() == 1
                    && a.aggr_expr.len() == 1 =>
            {
                let k = limit?;
                return (MIN_LIMIT..=MAX_LIMIT)
                    .contains(&k)
                    .then_some((depth, k, a));
            }
            _ => return None,
        };
        depth += 1;
    }
}

fn eligible(aggregate: &Aggregate, k: usize) -> Option<(Expr, &TableScan, String, usize)> {
    let Expr::Column(group) = &aggregate.group_expr[0] else {
        return None;
    };
    let mut e = &aggregate.aggr_expr[0];
    while let Expr::Alias(a) = e {
        e = &a.expr;
    }
    let Expr::AggregateFunction(f) = e else {
        return None;
    };
    let [Expr::Column(v)] = f.params.args.as_slice() else {
        return None;
    };
    if !f.func.inner().is::<Count>()
        || !f.params.distinct
        || !f.params.order_by.is_empty()
        || f.params.filter.is_some()
        || f.params.null_treatment.is_some()
    {
        return None;
    }
    let (scan, vi, gi) = scan_columns(&aggregate.input, v, group)?;
    let source = scan.source.downcast_ref::<IcebergTableSource>()?;
    let schema = scan.source.schema();
    if !matches!(
        schema.field(gi).data_type(),
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::LargeUtf8
    ) || schema.field(vi).data_type() != &DataType::Int64
    {
        return None;
    }
    let stats = source.statistics();
    let ndv = |i: usize| {
        stats
            .column_statistics
            .get(i)?
            .distinct_count
            .get_value()
            .copied()
    };
    let rows = *stats.num_rows.get_value()?;
    if rows >= i64::MAX as usize
        || ndv(vi)?.min(rows) < MIN_DISTINCT_VALUES
        || !(k + 1..=MAX_GROUPS).contains(&ndv(gi)?)
    {
        return None;
    }
    Some((
        Expr::Column(v.clone()),
        scan,
        schema.field(gi).name().clone(),
        ndv(vi)?.min(rows),
    ))
}

fn classify(
    aggregate: &Aggregate,
    value: Expr,
    sample: Expr,
    k: usize,
    aliases: &AliasGenerator,
) -> Result<LogicalPlan> {
    let group = aggregate.group_expr[0].clone();
    let base = LogicalPlanBuilder::from(Arc::clone(&aggregate.input))
        .project([group.alias("group_key"), value.alias("user_key")])?;
    let sampled = when(sample, col("user_key")).otherwise(lit(ScalarValue::Int64(None)))?;
    let kth = |name: &str| {
        nth_value(col(name), k as i64)
            .order_by(vec![col(name).sort(false, false)])
            .window_frame(WindowFrame::new(None))
            .build()
    };
    let flags = base
        .clone()
        .aggregate(
            [col("group_key")],
            [
                count(lit(1i64)).alias("upper_count"),
                count_distinct(sampled).alias("lower_count"),
            ],
        )?
        .window([kth("upper_count")?.alias("upper_bound")])?
        .window([kth("lower_count")?.alias("lower_bound")])?
        .filter(col("upper_count").gt_eq(coalesce(vec![col("lower_bound"), lit(0i64)])))?
        .project([
            col("group_key"),
            coalesce(vec![col("lower_count").gt(col("upper_bound")), lit(false)]).alias("certain"),
        ])?
        .alias(aliases.next("distinct_bounds"))?
        .build()?;
    let facts = base.alias(aliases.next("distinct_rows"))?.build()?;
    let f = flags.schema().columns();
    let h = facts.schema().columns();
    let grouped = LogicalPlanBuilder::from(flags)
        .join_detailed(
            facts,
            JoinType::Left,
            (vec![f[0].clone()], vec![h[0].clone()]),
            Some(Expr::Not(Box::new(Expr::Column(f[1].clone())))),
            NullEquality::NullEqualsNull,
        )?
        .aggregate(
            [Expr::Column(f[0].clone()), Expr::Column(f[1].clone())],
            [count_distinct(Expr::Column(h[1].clone())).alias("resolved")],
        )?
        .build()?;
    let fields = grouped.schema().columns();
    let score = when(Expr::Column(fields[1].clone()), lit(i64::MAX))
        .otherwise(Expr::Column(fields[2].clone()))?;
    let original = |expr: Expr, i| {
        let (q, f) = aggregate.schema.qualified_field(i);
        expr.alias_qualified(q.cloned(), f.name())
    };
    Ok(LogicalPlan::Projection(Projection::try_new_with_schema(
        vec![
            original(Expr::Column(fields[0].clone()), 0),
            original(score, 1),
        ],
        Arc::new(grouped),
        Arc::clone(&aggregate.schema),
    )?))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use datafusion::execution::context::SessionContext;

    use super::*;

    #[test]
    fn only_use_bounds_if_measured_frequencies_predict_resolved_groups() {
        use lakeserve_common_datafusion::scan::FileRows;

        let frequencies = |counts: &[u64]| ColumnFrequencies {
            counted: counts.iter().sum(),
            rows: 1_000_000_000,
            table_rows: 1_000_000_000,
            frequent: counts
                .iter()
                .enumerate()
                .map(|(i, n)| (ScalarValue::from(i as i64), *n))
                .collect(),
            ..Default::default()
        };
        let ndv = 175_000_000;
        let mut skewed = frequencies(&[35_000, 15_000, 8_000, 30, 5, 3, 1]);
        assert!(likely_to_resolve(&skewed, 5, ndv));
        assert!(!likely_to_resolve(&frequencies(&[8_192; 8]), 5, ndv));
        assert!(!likely_to_resolve(&frequencies(&[10; 8]), 5, ndv));
        assert!(!likely_to_resolve(&skewed, 5, 1000));
        skewed.table_rows += 1;
        assert!(!likely_to_resolve(&skewed, 5, ndv));
        let mut excluded = frequencies(&[65_000, 100, 60, 20, 5, 3, 1]);
        assert!(likely_to_resolve(&excluded, 5, ndv));
        excluded
            .files
            .push((ScalarValue::from(0i64), FileRows::default()));
        assert!(!likely_to_resolve(&excluded, 5, ndv));
    }

    #[tokio::test]
    async fn membership_preserves_ties_nulls_duplicates_and_short_top_k() -> Result<()> {
        let ctx = SessionContext::new();
        let config = AliasGenerator::new();
        let key = col("column1");
        let value = col("column2");
        // Several groups pass the lower bound, two tie at the boundary, and a
        // null key competes in the same sort. Null users count in the upper bound.
        let mut rows = vec![];
        for (g, users) in [
            (None, 16i64),
            (Some(8), 12),
            (Some(2), 8),
            (Some(-2), 3),
            (Some(4), 3),
            (Some(1), 0),
        ] {
            for v in 0..users {
                rows.push(vec![lit(ScalarValue::Int64(g)), lit((v - 7) * 128)]);
                rows.push(vec![lit(ScalarValue::Int64(g)), lit((v - 7) * 128)]);
            }
            rows.push(vec![
                lit(ScalarValue::Int64(g)),
                lit(ScalarValue::Int64(None)),
            ]);
        }
        let input = LogicalPlanBuilder::values(rows)?;
        for keep in [true, false] {
            for k in [2usize, 4, 16] {
                let agg = input
                    .clone()
                    .filter(lit(keep))?
                    .aggregate([key.clone()], [count_distinct(value.clone()).alias("n")])?
                    .build()?;
                let LogicalPlan::Aggregate(a) = &agg else {
                    unreachable!()
                };
                let certain = classify(a, value.clone(), lit(true), k, &config)?;
                let unresolved = classify(a, value.clone(), lit(false), k, &config)?;
                assert_eq!(certain.schema(), agg.schema());
                if keep && k == 4 {
                    let guaranteed = ctx
                        .execute_logical_plan(certain.clone())
                        .await?
                        .filter(col("n").eq(lit(i64::MAX)))?
                        .count()
                        .await?;
                    assert_eq!(guaranteed, 3);
                }
                let mut memberships = vec![];
                for plan in [agg, certain, unresolved] {
                    let df = ctx
                        .execute_logical_plan(plan)
                        .await?
                        .sort(vec![
                            col("n").sort(false, false),
                            key.clone().sort(true, true),
                        ])?
                        .limit(0, Some(k))?
                        .select(vec![key.clone()])?;
                    let mut keys = HashSet::new();
                    for batch in df.collect().await? {
                        for i in 0..batch.num_rows() {
                            keys.insert(ScalarValue::try_from_array(batch.column(0), i)?);
                        }
                    }
                    memberships.push(keys);
                }
                assert_eq!(memberships[0], memberships[1]);
                assert_eq!(memberships[0], memberships[2]);
            }
        }
        Ok(())
    }

    #[test]
    fn score_must_be_the_leading_descending_key_of_an_unoffset_limit() -> Result<()> {
        let input = LogicalPlanBuilder::values(vec![vec![lit(1i64), lit(2i64)]])?;
        let agg = input.aggregate(
            [col("column1")],
            [count_distinct(col("column2")).alias("n")],
        )?;
        let build = |desc: bool, skip, k| {
            agg.clone()
                .sort(vec![
                    col("n").sort(!desc, false),
                    col("column1").sort(true, true),
                ])?
                .limit(skip, Some(k))?
                .project([col("column1")])?
                .build()
        };
        assert!(ranked_group(&build(true, 0, 3)?).is_some());
        assert!(ranked_group(&build(false, 0, 3)?).is_none());
        assert!(ranked_group(&build(true, 1, 3)?).is_none());
        assert!(ranked_group(&build(true, 0, 0)?).is_none());
        Ok(())
    }
}
