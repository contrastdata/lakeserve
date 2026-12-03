//! Queries that join a table whose filter prunes every file of it plan to what they return
//! without the join: no rows, or the row of an aggregation over none, with no scan of the table
//! they join it with.

use std::sync::Arc;

use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::SessionContext;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

/// A table `fact` of 1,000 rows over the keys 0 to 9 of a table `dim`, each a file of its own,
/// whose `x` is its key: a filter on `x` above 9 prunes the one file of `dim`.
async fn tables() -> Result<Tables> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    tables
        .create("fact", "k BIGINT, v BIGINT", "iceberg")
        .await?;
    tables
        .create("dim", "k BIGINT, x BIGINT", "iceberg")
        .await?;
    tables
        .sql("INSERT INTO fact SELECT id % 10, id FROM range(1000)")
        .await?;
    tables
        .sql("INSERT INTO dim SELECT id, id FROM range(10)")
        .await?;
    Ok(tables)
}

/// The physical plan of `sql`, and its rows.
async fn planned(tables: &Tables, sql: &str) -> Result<(Arc<dyn ExecutionPlan>, Vec<String>)> {
    let frame = tables.dataframe(sql, PlanConfig::default()).await?;
    let plan = frame.create_physical_plan().await?;
    let ctx = SessionContext::new_with_state(tables.session.state());
    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    Ok((plan, rows_of(&batches)?))
}

fn count<T: ExecutionPlan>(plan: &Arc<dyn ExecutionPlan>) -> Result<usize> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut found = 0;
    plan.apply(|node| {
        found += usize::from(node.is::<T>());
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

#[tokio::test]
async fn a_join_with_a_table_whose_filter_prunes_every_file_plans_no_join_and_no_scan() -> Result<()>
{
    let tables = tables().await?;
    // A filter that keeps rows of `dim` plans the join and both scans.
    let (plan, rows) = planned(
        &tables,
        "SELECT count(*) FROM fact JOIN dim ON fact.k = dim.k WHERE dim.x > 4",
    )
    .await?;
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    assert_eq!(count::<HashJoinExec>(&plan)?, 1, "{shown}");
    assert_eq!(count::<DataSourceExec>(&plan)?, 2, "{shown}");
    assert_eq!(rows, ["500"]);

    for (sql, expected) in [
        (
            "SELECT fact.k, fact.v FROM fact JOIN dim ON fact.k = dim.k WHERE dim.x > 100 \
             ORDER BY fact.v",
            vec![],
        ),
        (
            "SELECT fact.k, count(*) FROM fact JOIN dim ON fact.k = dim.k WHERE dim.x > 100 \
             GROUP BY fact.k",
            vec![],
        ),
        (
            "SELECT count(*), sum(fact.v) FROM fact JOIN dim ON fact.k = dim.k \
             WHERE dim.x > 100",
            vec!["0|"],
        ),
        (
            "SELECT count(*) FROM fact WHERE fact.k IN (SELECT k FROM dim WHERE x > 100)",
            vec!["0"],
        ),
    ] {
        let (plan, rows) = planned(&tables, sql).await?;
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(count::<HashJoinExec>(&plan)?, 0, "{sql}\n{shown}");
        assert_eq!(count::<DataSourceExec>(&plan)?, 0, "{sql}\n{shown}");
        assert_eq!(rows, expected, "{sql}");
    }

    // An anti join with no rows to rule out returns every row of the table it filters.
    let (plan, rows) = planned(
        &tables,
        "SELECT count(*) FROM fact WHERE NOT EXISTS \
         (SELECT 1 FROM dim WHERE dim.k = fact.k AND dim.x > 100)",
    )
    .await?;
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    assert_eq!(count::<HashJoinExec>(&plan)?, 0, "{shown}");
    assert_eq!(rows, ["1000"]);
    Ok(())
}
