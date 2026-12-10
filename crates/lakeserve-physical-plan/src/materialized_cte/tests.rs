#![expect(clippy::unwrap_used)]

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::Schema;
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::lit;
use datafusion::physical_plan::collect;
use datafusion::physical_plan::materialized_cte::MaterializedCteBuffer;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::fingerprint::plan_fingerprints;

use super::*;

/// One row of `value`.
fn body(value: i64) -> Arc<dyn ExecutionPlan> {
    let input = Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty())));
    Arc::new(ProjectionExec::try_new(vec![(lit(value), "a".to_string())], input).unwrap())
}

/// A CTE of id `id` whose body is `body`, scanned twice.
fn twice(id: u64, body: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let buffer = Arc::new(MaterializedCteBuffer::new(id, "c"));
    let scan = || -> Arc<dyn ExecutionPlan> {
        Arc::new(MaterializedCteScanExec::new(id, "c", body.schema(), 2).bind(Arc::clone(&buffer)))
    };
    let continuation = UnionExec::try_new(vec![scan(), scan()]).unwrap();
    Arc::new(MaterializedCteExec::new(body, continuation, buffer))
}

fn fingerprint(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<datafusion::physical_plan::fingerprint::Fingerprint> {
    plan_fingerprints(plan.as_ref(), &ConfigOptions::new())
        .fingerprint
        .ok()
}

#[test]
fn scans_with_their_body_have_its_fingerprint() -> Result<()> {
    let plan = twice(1, body(1));
    assert_eq!(fingerprint(&plan), None);
    let plan = with_cte_bodies(plan)?;
    let same = with_cte_bodies(twice(2, body(1)))?;
    let other = with_cte_bodies(twice(3, body(2)))?;
    assert!(fingerprint(&plan).is_some());
    // The id of a CTE is the query's own: the same body is the same rows in another query.
    assert_eq!(fingerprint(&plan), fingerprint(&same));
    assert_ne!(fingerprint(&plan), fingerprint(&other));
    // Once is enough.
    assert_eq!(
        fingerprint(&with_cte_bodies(Arc::clone(&plan))?),
        fingerprint(&plan)
    );
    // The scans are scans to every other reader.
    let mut scans = 0;
    plan.apply(|node| {
        if scanned_cte(node.as_ref()) == Some(1) {
            assert!(node.is::<MaterializedCteScanExec>());
            scans += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(scans, 2);
    Ok(())
}

#[tokio::test]
async fn scans_with_their_body_return_its_rows() -> Result<()> {
    let plan = with_cte_bodies(twice(4, body(7)))?;
    let batches = collect(plan, SessionContext::new().task_ctx()).await?;
    let values = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            column.values().to_vec()
        })
        .collect::<Vec<_>>();
    assert_eq!(values, vec![7, 7]);
    Ok(())
}

#[test]
fn scans_beside_their_cte_have_its_body_too() -> Result<()> {
    let body = body(1);
    let cte = twice(5, Arc::clone(&body));
    let buffer = Arc::clone(cte.downcast_ref::<MaterializedCteExec>().unwrap().buffer());
    // As a scalar subquery beside the CTE reads it.
    let beside: Arc<dyn ExecutionPlan> =
        Arc::new(MaterializedCteScanExec::new(5, "c", body.schema(), 2).bind(buffer));
    let plan = UnionExec::try_new(vec![cte, beside])?;
    assert_eq!(fingerprint(&plan), None);
    assert!(fingerprint(&with_cte_bodies(plan)?).is_some());
    Ok(())
}
