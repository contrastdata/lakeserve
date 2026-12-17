//! Narrows inner hash joins to the columns that the operators above them read.
//!
//! DataFusion's projection pushdown moves a projection into a join only while the join has none of
//! its own, and never narrows a join's children through it. The join reorder rebuilds the joins of
//! a region with projections, and keeps every column of the region's original output: its joins
//! can then carry columns that nothing reads. The key of the region's original top join, for one,
//! which a projection above the region drops, or the second of two columns that a join made
//! equal, of which a later join compares only one. Each such column is hashed into a build,
//! moved through an exchange and gathered into every output row of the joins that carry it.

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinSide, JoinType, Result, internal_datafusion_err};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, LambdaVariable};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use lakeserve_common_datafusion::input_file::expression_references_input_file_metadata;

/// Drops the columns of inner hash joins, and of the plain projections between them, that no
/// operator above reads: neither the projection or join above them, nor a key or filter of a
/// join they feed.
///
/// A join keeps the columns that its own projection, keys and filter read of its inputs, so a
/// column dropped at the top of a chain of joins is dropped all the way down to the join that
/// reads it. A join under an operator other than a projection or a join keeps its output, and a
/// join without a projection of its own under a projection is left to DataFusion's projection
/// pushdown, which moves the projection into the join's inputs.
#[derive(Debug, Default)]
pub struct PruneJoinOutputs;

impl PhysicalOptimizerRule for PruneJoinOutputs {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(prune(&plan, None, false)?.plan)
    }

    fn name(&self) -> &str {
        "PruneJoinOutputs"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// A plan with columns of its output dropped.
struct Pruned {
    plan: Arc<dyn ExecutionPlan>,
    /// Where each column of the original output went, if anywhere; `None` if the output is the
    /// same.
    positions: Option<Vec<Option<usize>>>,
}

impl Pruned {
    fn same(plan: Arc<dyn ExecutionPlan>) -> Self {
        Self {
            plan,
            positions: None,
        }
    }

    /// Where the original output's column `index` went.
    fn position(&self, index: usize) -> Result<usize> {
        match &self.positions {
            None => Ok(index),
            Some(positions) => positions.get(index).copied().flatten().ok_or_else(|| {
                internal_datafusion_err!("PruneJoinOutputs: column {index} was dropped")
            }),
        }
    }
}

/// `plan` with only the columns of its output in `used` kept, if it is a join or a projection
/// that can drop them (`None` keeps them all). Below `plan`, the joins and projections drop what
/// they can. A join without a projection keeps its output unless it feeds a join (`below_join`).
fn prune(plan: &Arc<dyn ExecutionPlan>, used: Option<&[bool]>, below_join: bool) -> Result<Pruned> {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>()
        && prunable_projection(projection)?
    {
        return prune_projection(plan, projection, used);
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>()
        && prunable_join(join)?
    {
        let narrow = used.filter(|_| below_join || join.contains_projection());
        return prune_join(plan, join, narrow);
    }
    let children = plan
        .children()
        .into_iter()
        .map(|child| Ok(prune(child, None, false)?.plan))
        .collect::<Result<Vec<_>>>()?;
    Ok(Pruned::same(replace_children_if_necessary(
        Arc::clone(plan),
        children,
    )?))
}

/// The indices of the `columns` columns that `used` keeps, and at least one: an operator
/// whose rows no column above reads still counts them.
fn kept(columns: usize, used: Option<&[bool]>) -> Vec<usize> {
    let keep = (0..columns)
        .filter(|&index| used.is_none_or(|used| used.get(index).copied().unwrap_or(true)))
        .collect::<Vec<_>>();
    if keep.is_empty() && columns > 0 {
        vec![0]
    } else {
        keep
    }
}

/// Where each of `columns` columns goes when only `keep` stay, if any is dropped.
fn positions(columns: usize, keep: &[usize]) -> Option<Vec<Option<usize>>> {
    (keep.len() < columns).then(|| {
        let mut positions = vec![None; columns];
        for (position, &index) in keep.iter().enumerate() {
            positions[index] = Some(position);
        }
        positions
    })
}

/// `expr` reading its input's columns where `input` put them.
fn remap(expr: &Arc<dyn PhysicalExpr>, input: &Pruned) -> Result<Arc<dyn PhysicalExpr>> {
    if input.positions.is_none() {
        return Ok(Arc::clone(expr));
    }
    Arc::clone(expr)
        .transform(|expr| {
            let Some(column) = expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(expr));
            };
            let index = input.position(column.index())?;
            Ok(Transformed::yes(
                Arc::new(Column::new(column.name(), index)) as Arc<dyn PhysicalExpr>,
            ))
        })
        .map(|transformed| transformed.data)
}

/// A projection whose expressions read no lambda's variables or a file's metadata, which live
/// in schemas other than its input's.
fn prunable_projection(projection: &ProjectionExec) -> Result<bool> {
    if projection.expr().is_empty() {
        return Ok(false);
    }
    for expr in projection.expr() {
        if expression_references_input_file_metadata(&expr.expr)
            || expr.expr.exists(|expr| Ok(expr.is::<LambdaVariable>()))?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn prune_projection(
    plan: &Arc<dyn ExecutionPlan>,
    projection: &ProjectionExec,
    used: Option<&[bool]>,
) -> Result<Pruned> {
    let exprs = projection.expr();
    let keep = kept(exprs.len(), used);
    let input = projection.input();
    let mut needs = vec![false; input.schema().fields().len()];
    for &index in &keep {
        for column in collect_columns(&exprs[index].expr) {
            if let Some(need) = needs.get_mut(column.index()) {
                *need = true;
            }
        }
    }
    let pruned = prune(input, Some(&needs), false)?;
    if keep.len() == exprs.len() && Arc::ptr_eq(&pruned.plan, input) {
        return Ok(Pruned::same(Arc::clone(plan)));
    }
    let kept_exprs = keep
        .iter()
        .map(|&index| {
            Ok(ProjectionExpr {
                expr: remap(&exprs[index].expr, &pruned)?,
                alias: exprs[index].alias.clone(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let schema = plan.schema();
    let fields = keep
        .iter()
        .map(|&index| Arc::clone(&schema.fields()[index]))
        .collect::<Vec<_>>();
    let projected = Schema::new_with_metadata(fields, schema.metadata().clone());
    let plan = ProjectionExec::try_new_with_schema_metadata(kept_exprs, pruned.plan, &projected)?;
    Ok(Pruned {
        plan: Arc::new(plan),
        positions: positions(exprs.len(), &keep),
    })
}

/// An inner join, whose output is its inputs' columns side by side, without a lambda in its
/// filter.
fn prunable_join(join: &HashJoinExec) -> Result<bool> {
    if *join.join_type() != JoinType::Inner || join.null_aware {
        return Ok(false);
    }
    match join.filter() {
        Some(filter) => Ok(!filter
            .expression()
            .exists(|expr| Ok(expr.is::<LambdaVariable>()))?),
        None => Ok(true),
    }
}

fn prune_join(
    plan: &Arc<dyn ExecutionPlan>,
    join: &HashJoinExec,
    used: Option<&[bool]>,
) -> Result<Pruned> {
    let (left, right) = (join.left(), join.right());
    let left_columns = left.schema().fields().len();
    let right_columns = right.schema().fields().len();
    let projection = join.projection.as_deref().map_or_else(
        || (0..left_columns + right_columns).collect::<Vec<_>>(),
        <[usize]>::to_vec,
    );
    let keep = kept(projection.len(), used);

    // What the join reads of each input: the columns it outputs, its keys and its filter's.
    let mut left_needs = vec![false; left_columns];
    let mut right_needs = vec![false; right_columns];
    let mut need = |side: JoinSide, index: usize| {
        let needs = match side {
            JoinSide::Left => &mut left_needs,
            JoinSide::Right => &mut right_needs,
            JoinSide::None => return,
        };
        if let Some(need) = needs.get_mut(index) {
            *need = true;
        }
    };
    for &output in &keep {
        let index = projection[output];
        if index < left_columns {
            need(JoinSide::Left, index);
        } else {
            need(JoinSide::Right, index - left_columns);
        }
    }
    for (left_key, right_key) in join.on() {
        for column in collect_columns(left_key) {
            need(JoinSide::Left, column.index());
        }
        for column in collect_columns(right_key) {
            need(JoinSide::Right, column.index());
        }
    }
    if let Some(filter) = join.filter() {
        for column in filter.column_indices() {
            need(column.side, column.index);
        }
    }

    let left = prune(left, Some(&left_needs), true)?;
    let right = prune(right, Some(&right_needs), true)?;
    if keep.len() == projection.len()
        && Arc::ptr_eq(&left.plan, join.left())
        && Arc::ptr_eq(&right.plan, join.right())
    {
        return Ok(Pruned::same(Arc::clone(plan)));
    }

    let left_kept = left.plan.schema().fields().len();
    let position = |index: usize| {
        if index < left_columns {
            left.position(index)
        } else {
            Ok(left_kept + right.position(index - left_columns)?)
        }
    };
    let on = join
        .on()
        .iter()
        .map(|(left_key, right_key)| Ok((remap(left_key, &left)?, remap(right_key, &right)?)))
        .collect::<Result<Vec<_>>>()?;
    let filter = join
        .filter()
        .map(|filter| -> Result<JoinFilter> {
            let column_indices = filter
                .column_indices()
                .iter()
                .map(|column| {
                    let index = match column.side {
                        JoinSide::Left => left.position(column.index)?,
                        JoinSide::Right => right.position(column.index)?,
                        JoinSide::None => column.index,
                    };
                    Ok(ColumnIndex {
                        index,
                        side: column.side,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(JoinFilter::new(
                Arc::clone(filter.expression()),
                column_indices,
                Arc::clone(filter.schema()),
            ))
        })
        .transpose()?;
    let kept_projection = keep
        .iter()
        .map(|&output| position(projection[output]))
        .collect::<Result<Vec<_>>>()?;
    let all = left_kept + right.plan.schema().fields().len();
    let kept_projection = (join.projection.is_some() || kept_projection.iter().copied().ne(0..all))
        .then_some(kept_projection);

    // A join that cannot take its new inputs, as one holding a build prepared for its old one,
    // stays as it is, with the inputs it had.
    let rebuilt = join
        .builder()
        .with_new_children(vec![left.plan, right.plan])
        .and_then(|builder| {
            builder
                .with_on(on)
                .with_filter(filter)
                .with_projection(kept_projection)
                .build_exec()
        });
    let Ok(plan) = rebuilt else {
        return Ok(Pruned::same(Arc::clone(plan)));
    };
    Ok(Pruned {
        plan,
        positions: positions(projection.len(), &keep),
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::NullEquality;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::BinaryExpr;
    use datafusion::physical_plan::displayable;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::joins::PartitionMode;

    use super::*;

    fn table(columns: &[&str]) -> Arc<dyn ExecutionPlan> {
        let fields = columns
            .iter()
            .map(|name| Field::new(*name, DataType::Int64, true))
            .collect::<Vec<_>>();
        Arc::new(EmptyExec::new(Arc::new(Schema::new(fields))))
    }

    fn col(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Arc<dyn PhysicalExpr> {
        let index = plan.schema().index_of(name).unwrap();
        Arc::new(Column::new(name, index))
    }

    fn join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: &[(&str, &str)],
        projection: Option<&[&str]>,
    ) -> Arc<dyn ExecutionPlan> {
        let on = on
            .iter()
            .map(|(l, r)| (col(&left, l), col(&right, r)))
            .collect::<Vec<_>>();
        let names = left
            .schema()
            .fields()
            .iter()
            .chain(right.schema().fields().iter())
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        let projection = projection.map(|columns| {
            columns
                .iter()
                .map(|column| names.iter().position(|name| name == column).unwrap())
                .collect::<Vec<_>>()
        });
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &JoinType::Inner,
                projection,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    fn project(input: Arc<dyn ExecutionPlan>, columns: &[&str]) -> Arc<dyn ExecutionPlan> {
        let exprs = columns
            .iter()
            .map(|name| ProjectionExpr {
                expr: col(&input, name),
                alias: name.to_string(),
            })
            .collect::<Vec<_>>();
        Arc::new(ProjectionExec::try_new(exprs, input).unwrap())
    }

    fn lines(plan: &str) -> Vec<&str> {
        plan.lines().collect()
    }

    fn pruned(plan: Arc<dyn ExecutionPlan>) -> String {
        let schema = plan.schema();
        let plan = PruneJoinOutputs
            .optimize(plan, &ConfigOptions::default())
            .unwrap();
        assert_eq!(plan.schema(), schema);
        displayable(plan.as_ref()).indent(true).to_string()
    }

    /// Nations joined to suppliers, joined on the supplier to sales that carry both the supplier
    /// of their part and their own, which an earlier join made equal: of the region's output, the
    /// projection above reads the nation's name and the price.
    fn region() -> Arc<dyn ExecutionPlan> {
        let suppliers = join(
            table(&["n_nationkey", "n_name"]),
            table(&["s_suppkey", "s_nationkey"]),
            &[("n_nationkey", "s_nationkey")],
            None,
        );
        let sales = join(
            table(&["ps_partkey", "ps_suppkey"]),
            table(&["l_partkey", "l_suppkey", "l_price"]),
            &[("ps_partkey", "l_partkey"), ("ps_suppkey", "l_suppkey")],
            Some(&["ps_suppkey", "l_suppkey", "l_price"]),
        );
        let region = join(
            suppliers,
            sales,
            &[("s_suppkey", "l_suppkey")],
            Some(&["n_nationkey", "n_name", "s_nationkey", "l_price"]),
        );
        project(region, &["n_name", "l_price"])
    }

    #[test]
    fn joins_drop_the_columns_that_nothing_above_reads() {
        assert_eq!(
            lines(&pruned(region())),
            [
                "ProjectionExec: expr=[n_name@0 as n_name, l_price@1 as l_price]",
                "  HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s_suppkey@1, l_suppkey@0)], projection=[n_name@0, l_price@3]",
                "    HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(n_nationkey@0, s_nationkey@1)], projection=[n_name@1, s_suppkey@2]",
                "      EmptyExec",
                "      EmptyExec",
                "    HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(ps_partkey@0, l_partkey@0), (ps_suppkey@1, l_suppkey@1)], projection=[l_suppkey@3, l_price@4]",
                "      EmptyExec",
                "      EmptyExec",
            ]
        );
    }

    #[test]
    fn a_join_under_another_operator_keeps_its_output() {
        let region = region();
        let joins = Arc::clone(region.children()[0]);
        let filter = Arc::new(BinaryExpr::new(
            col(&joins, "n_nationkey"),
            Operator::Eq,
            col(&joins, "s_nationkey"),
        ));
        let plan = Arc::new(
            datafusion::physical_plan::filter::FilterExec::try_new(filter, joins).unwrap(),
        );
        // The filter keeps the join's four columns; the joins below it still drop theirs.
        assert_eq!(
            lines(&pruned(plan)),
            [
                "FilterExec: n_nationkey@0 = s_nationkey@2",
                "  HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(s_suppkey@2, l_suppkey@0)], projection=[n_nationkey@0, n_name@1, s_nationkey@3, l_price@5]",
                "    HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(n_nationkey@0, s_nationkey@1)]",
                "      EmptyExec",
                "      EmptyExec",
                "    HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(ps_partkey@0, l_partkey@0), (ps_suppkey@1, l_suppkey@1)], projection=[l_suppkey@3, l_price@4]",
                "      EmptyExec",
                "      EmptyExec",
            ]
        );
    }

    #[test]
    fn a_join_without_a_projection_under_a_projection_is_left_to_projection_pushdown() {
        let plan = project(
            join(table(&["a", "b"]), table(&["c", "d"]), &[("a", "c")], None),
            &["b"],
        );
        let before = displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(pruned(plan), before);
    }

    #[test]
    fn a_join_whose_columns_are_all_read_is_unchanged() {
        let plan = join(
            table(&["a", "b"]),
            table(&["c", "d"]),
            &[("a", "c")],
            Some(&["b", "d"]),
        );
        let pruned = PruneJoinOutputs
            .optimize(Arc::clone(&plan), &ConfigOptions::default())
            .unwrap();
        assert!(Arc::ptr_eq(&pruned, &plan));
    }
}
