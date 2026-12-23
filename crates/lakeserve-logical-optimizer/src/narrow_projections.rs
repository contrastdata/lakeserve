use std::collections::HashSet;
use std::sync::Arc;

use datafusion::optimizer::AnalyzerRule;
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::{Expr, LogicalPlan, Projection, SubqueryAlias, TableScan};

use crate::scalar_subquery_window::same_source;

/// Drop the columns that a projection passes on and that the query above it never reads, before
/// the other rules walk them.
///
/// A view or a CTE that names every column of a wide table is a projection of all of them, and
/// each analyzer and optimizer rule visits every one, until the projection pushdown at their end
/// leaves the few that the query reads. For a short query over a wide view, that is most of the
/// planning time.
///
/// Only plain columns go, whether or not they are renamed. Any other expression stays for the
/// rules that follow, so one that does not type-check still fails the query, and the projection
/// pushdown decides about it as before.
///
/// A plan that reads a table more than once keeps all its columns. The rules that answer several
/// reads with one, such as [`FuseScalarAggregates`], compare what is above them, and reads alike
/// but for the columns named above each would no longer match.
///
/// [`FuseScalarAggregates`]: crate::fused_aggregates::FuseScalarAggregates
#[derive(Debug)]
pub struct NarrowProjections;

impl AnalyzerRule for NarrowProjections {
    fn name(&self) -> &str {
        "narrow_projections"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        if reads_a_table_twice(&plan)? {
            return Ok(plan);
        }
        Ok(plan.transform_down_with_subqueries(narrow_input)?.data)
    }
}

fn reads_a_table_twice(plan: &LogicalPlan) -> Result<bool> {
    let mut scans: Vec<TableScan> = vec![];
    let mut twice = false;
    plan.apply_with_subqueries(|node| {
        let LogicalPlan::TableScan(scan) = node else {
            return Ok(TreeNodeRecursion::Continue);
        };
        if scans.iter().any(|other| same_source(other, scan)) {
            twice = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        scans.push(scan.clone());
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(twice)
}

/// Narrow what a projection or an aggregation reads to the columns that it names. Its own output
/// stays the same.
fn narrow_input(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let input = match &plan {
        LogicalPlan::Projection(projection) => &projection.input,
        LogicalPlan::Aggregate(aggregate) => &aggregate.input,
        _ => return Ok(Transformed::no(plan)),
    };
    if !reaches_projection(input) {
        return Ok(Transformed::no(plan));
    }
    let mut reads = HashSet::new();
    if !collect_reads(&plan, &mut reads)? {
        return Ok(Transformed::no(plan));
    }
    let Some(input) = narrow(input, &mut reads)? else {
        return Ok(Transformed::no(plan));
    };
    Ok(match plan {
        LogicalPlan::Projection(mut projection) => {
            projection.input = Arc::new(input);
            Transformed::yes(LogicalPlan::Projection(projection))
        }
        LogicalPlan::Aggregate(mut aggregate) => {
            aggregate.input = Arc::new(input);
            Transformed::yes(LogicalPlan::Aggregate(aggregate))
        }
        plan => Transformed::no(plan),
    })
}

/// Whether [`narrow`] reaches a projection from `plan`.
fn reaches_projection(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(_) => true,
        LogicalPlan::SubqueryAlias(alias) => reaches_projection(&alias.input),
        LogicalPlan::Filter(filter) => reaches_projection(&filter.input),
        LogicalPlan::Sort(sort) => reaches_projection(&sort.input),
        LogicalPlan::Limit(limit) => reaches_projection(&limit.input),
        _ => false,
    }
}

/// `plan` without the plain columns of its projection that neither `reads` nor the nodes down to
/// it name, or `None` if it has none. Those nodes pass on all the columns of their input.
fn narrow(plan: &LogicalPlan, reads: &mut HashSet<String>) -> Result<Option<LogicalPlan>> {
    if let LogicalPlan::Projection(projection) = plan {
        return narrow_projection(projection, reads);
    }
    if !collect_reads(plan, reads)? {
        return Ok(None);
    }
    Ok(match plan {
        LogicalPlan::SubqueryAlias(alias) => narrow(&alias.input, reads)?
            .map(|input| SubqueryAlias::try_new(Arc::new(input), alias.alias.clone()))
            .transpose()?
            .map(LogicalPlan::SubqueryAlias),
        LogicalPlan::Filter(filter) => narrow(&filter.input, reads)?.map(|input| {
            let mut filter = filter.clone();
            filter.input = Arc::new(input);
            LogicalPlan::Filter(filter)
        }),
        LogicalPlan::Sort(sort) => narrow(&sort.input, reads)?.map(|input| {
            let mut sort = sort.clone();
            sort.input = Arc::new(input);
            LogicalPlan::Sort(sort)
        }),
        LogicalPlan::Limit(limit) => narrow(&limit.input, reads)?.map(|input| {
            let mut limit = limit.clone();
            limit.input = Arc::new(input);
            LogicalPlan::Limit(limit)
        }),
        _ => None,
    })
}

fn narrow_projection(
    projection: &Projection,
    reads: &HashSet<String>,
) -> Result<Option<LogicalPlan>> {
    let mut kept = projection
        .expr
        .iter()
        .zip(projection.schema.fields())
        .filter(|(expr, field)| !is_plain_column(expr) || reads.contains(field.name()))
        .map(|(expr, _)| expr.clone())
        .collect::<Vec<_>>();
    if kept.is_empty() {
        // `count(*)` reads the rows and none of their columns.
        kept.extend(projection.expr.first().cloned());
    }
    if kept.len() == projection.expr.len() {
        return Ok(None);
    }
    Projection::try_new(kept, Arc::clone(&projection.input))
        .map(|projection| Some(LogicalPlan::Projection(projection)))
}

fn is_plain_column(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_) => true,
        Expr::Alias(alias) => is_plain_column(&alias.expr),
        _ => false,
    }
}

/// Add to `reads` the names of the columns that the expressions of `plan` read, and all those
/// that their subqueries name, which may be columns of `plan`'s input. Names alone keep a column
/// that another relation shares the name of. Returns false for a wildcard, which names none.
fn collect_reads(plan: &LogicalPlan, reads: &mut HashSet<String>) -> Result<bool> {
    let mut named = collect_own_reads(plan, reads)?;
    plan.apply_subqueries(|subquery| {
        subquery.apply_with_subqueries(|node| {
            named &= collect_own_reads(node, reads)?;
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(named)
}

#[expect(deprecated)]
fn collect_own_reads(plan: &LogicalPlan, reads: &mut HashSet<String>) -> Result<bool> {
    let mut named = true;
    plan.apply_expressions(|expr| {
        expr.apply(|expr| {
            match expr {
                Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => {
                    if !reads.contains(&column.name) {
                        reads.insert(column.name.clone());
                    }
                }
                Expr::Wildcard { .. } => named = false,
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(named)
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::functions_aggregate::count::count;
    use datafusion_common::DFSchema;
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::{
        EmptyRelation, LogicalPlanBuilder, TableSource, col, exists, lit, out_ref_col,
    };

    use super::*;

    fn table(name: &str) -> Result<LogicalPlanBuilder> {
        let fields = ["a", "b", "c", "d"].map(|name| Field::new(name, DataType::Int64, true));
        let schema = DFSchema::try_from(Schema::new(fields.to_vec()))?;
        LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(schema),
        }))
        .alias(name)
    }

    /// The view `v` of the columns of a table, one of which it computes.
    fn view() -> Result<LogicalPlanBuilder> {
        table("t")?
            .project([
                col("a").alias("w"),
                col("b").alias("x"),
                (col("c") + lit(1i64)).alias("y"),
                col("d").alias("z"),
            ])?
            .alias("v")
    }

    /// The analyzed `plan`, whose output must not change.
    fn analyze(plan: LogicalPlan) -> Result<String> {
        let schema = Arc::clone(plan.schema());
        let plan = NarrowProjections.analyze(plan, &ConfigOptions::default())?;
        assert_eq!(plan.schema(), &schema);
        Ok(plan.display_indent().to_string())
    }

    fn inner_projection(plan: &str) -> Option<&str> {
        plan.lines()
            .map(str::trim)
            .rfind(|line| line.starts_with("Projection:"))
    }

    #[test]
    fn a_view_keeps_what_the_query_and_the_nodes_between_read() -> Result<()> {
        let plan = view()?
            .filter(col("v.z").gt(lit(0i64)))?
            .aggregate([col("v.w")], [count(lit(1i64))])?
            .build()?;
        let plan = analyze(plan)?;
        // `x` goes. `y` is computed, so its fate is left to the projection pushdown.
        assert_eq!(
            inner_projection(&plan),
            Some("Projection: t.a AS w, t.c + Int64(1) AS y, t.d AS z"),
            "{plan}"
        );
        Ok(())
    }

    #[test]
    fn a_plan_that_reads_a_table_twice_keeps_every_column() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]);
        let source = |schema: &Schema| {
            Arc::new(LogicalTableSource::new(Arc::new(schema.clone()))) as Arc<dyn TableSource>
        };
        let count = |source: &Arc<dyn TableSource>, name: &str| {
            LogicalPlanBuilder::scan(name, Arc::clone(source), None)?
                .project([col("a").alias("x"), col("b").alias("y")])?
                .aggregate(Vec::<Expr>::new(), [count(col("x")).alias(name)])?
                .build()
        };
        let one = source(&schema);
        let twice = LogicalPlanBuilder::from(count(&one, "t")?)
            .cross_join(count(&one, "u")?)?
            .build()?;
        assert_eq!(analyze(twice.clone())?, twice.display_indent().to_string());
        let apart = LogicalPlanBuilder::from(count(&one, "t")?)
            .cross_join(count(&source(&schema), "u")?)?
            .build()?;
        let plan = analyze(apart)?;
        assert!(!plan.contains("AS y"), "{plan}");
        Ok(())
    }

    #[test]
    fn a_count_of_rows_leaves_one_column() -> Result<()> {
        let plan = table("t")?
            .project([col("a"), col("b")])?
            .alias("v")?
            .aggregate(Vec::<Expr>::new(), [count(lit(1i64))])?
            .build()?;
        let plan = analyze(plan)?;
        assert_eq!(inner_projection(&plan), Some("Projection: t.a"), "{plan}");
        Ok(())
    }

    #[test]
    fn a_column_that_only_a_correlated_subquery_reads_stays() -> Result<()> {
        let subquery = table("u")?
            .filter(col("u.a").eq(out_ref_col(DataType::Int64, "v.x")))?
            .build()?;
        let plan = view()?
            .filter(exists(Arc::new(subquery)))?
            .project([col("v.w")])?
            .build()?;
        let plan = analyze(plan)?;
        assert!(
            plan.contains("Projection: t.a AS w, t.b AS x, t.c + Int64(1) AS y"),
            "{plan}"
        );
        assert!(!plan.contains("AS z"), "{plan}");
        Ok(())
    }

    #[test]
    fn a_query_that_names_no_columns_of_its_own_keeps_them_all() -> Result<()> {
        // The output of the query, and each input of a union by position.
        let plan = view()?.build()?;
        assert_eq!(analyze(plan.clone())?, plan.display_indent().to_string());
        let plan = LogicalPlanBuilder::from(plan.clone())
            .union(plan)?
            .build()?;
        assert_eq!(analyze(plan.clone())?, plan.display_indent().to_string());
        Ok(())
    }
}
