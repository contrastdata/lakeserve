//! What the runner may evaluate before a query with a recursive common table expression runs, and
//! what belongs to one iteration of it.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::work_table::WorkTableExec;

/// `node` if it evaluates scalar subqueries that have one value for the whole query.
pub(super) fn evaluated_once(node: &Arc<dyn ExecutionPlan>) -> Result<Option<&ScalarSubqueryExec>> {
    let Some(exec) = node.downcast_ref::<ScalarSubqueryExec>() else {
        return Ok(None);
    };
    for subquery in exec.subqueries() {
        if reads_iteration(&subquery.plan)? {
            return Ok(None);
        }
    }
    Ok(Some(exec))
}

/// Whether `plan` reads the rows of the previous iteration of a recursive query that it is within,
/// so that it only runs as a part of that query.
pub(super) fn reads_iteration(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut queries = HashSet::new();
    plan.apply(|node| {
        if let Some(query) = node.downcast_ref::<RecursiveQueryExec>() {
            queries.insert(query.name().to_string());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    plan.exists(|node| {
        Ok(node
            .downcast_ref::<WorkTableExec>()
            .is_some_and(|table| !queries.contains(table.name())))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Result;
    use datafusion::logical_expr::physical_planning_context::{
        ScalarSubqueryResults, SubqueryIndex,
    };
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
    use datafusion::physical_plan::scalar_subquery::{ScalarSubqueryExec, ScalarSubqueryLink};
    use datafusion::physical_plan::work_table::WorkTableExec;

    use super::{evaluated_once, reads_iteration};

    #[test]
    fn a_subquery_over_an_iteration_is_not_evaluated_before_the_query() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let table = || -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(WorkTableExec::new(
                "r".to_string(),
                Arc::clone(&schema),
                None,
            )?))
        };
        let empty = || -> Arc<dyn ExecutionPlan> { Arc::new(EmptyExec::new(Arc::clone(&schema))) };
        let whole: Arc<dyn ExecutionPlan> = Arc::new(RecursiveQueryExec::try_new(
            "r".to_string(),
            Arc::clone(&schema),
            empty(),
            table()?,
            false,
        )?);
        assert!(reads_iteration(&table()?)?);
        assert!(!reads_iteration(&whole)?);

        for (plan, once) in [(empty(), true), (whole, true), (table()?, false)] {
            let link = ScalarSubqueryLink {
                plan,
                index: SubqueryIndex::new(0),
            };
            let results = ScalarSubqueryResults::new(1);
            let exec: Arc<dyn ExecutionPlan> =
                Arc::new(ScalarSubqueryExec::new(empty(), vec![link], results));
            assert_eq!(evaluated_once(&exec)?.is_some(), once);
        }
        assert!(evaluated_once(&empty())?.is_none());
        Ok(())
    }
}
