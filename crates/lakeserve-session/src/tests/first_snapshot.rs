//! The first snapshot of a table that `CREATE TABLE` made.

use datafusion::physical_plan::collect;
use lakeserve_plan::config::PlanConfig;

use super::local_drop::local;
use super::tables::{Result, rows_of};

/// Inserts that were all planned while the table had no snapshot commit one after the other, the
/// later ones on the snapshots of those before.
#[tokio::test]
async fn writers_that_found_no_snapshot_all_commit() -> Result<()> {
    let tables = local().await?;
    tables.sql("CREATE TABLE t (i INT) USING iceberg").await?;
    let mut writes = vec![];
    for value in 1..=3 {
        let insert = format!("INSERT INTO t VALUES ({value})");
        let write = tables.dataframe(&insert, PlanConfig::default()).await?;
        let context = write.task_ctx();
        writes.push(collect(write.create_physical_plan().await?, context.into()));
    }
    futures::future::try_join_all(writes).await?;
    let rows = rows_of(&tables.sql("SELECT i FROM t ORDER BY i").await?)?;
    assert_eq!(rows, ["1", "2", "3"]);
    let history = "SELECT count(*), count(parent_id) FROM t.snapshots";
    assert_eq!(rows_of(&tables.sql(history).await?)?, ["3|2"]);
    Ok(())
}
