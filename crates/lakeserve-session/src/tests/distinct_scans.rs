//! `SELECT DISTINCT` and `COUNT(DISTINCT ...)` of one column, whose scans read the values of a row
//! group from the column's dictionary, return what they return from the rows.

use std::sync::Arc;

use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::SessionContext;
use lakeserve_common_datafusion::history::observe;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};
use crate::optimizer::server_physical_optimizer_rules;

/// Tables read with the physical optimizer rules of a server.
fn tables() -> Result<Tables> {
    let mut tables = Tables::new()?;
    tables.set_text_indexes(false);
    let rules = get_physical_optimizers(PhysicalOptimizerOptions {
        before_filter_pushdown: server_physical_optimizer_rules(),
        ..Default::default()
    });
    tables.session = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tables.session.state())
            .with_physical_optimizer_rules(rules)
            .build(),
    );
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .extensions
        .insert(LakeserveOptions::default());
    Ok(tables)
}

fn read_by_dictionary(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let own = plan
        .metrics()
        .and_then(|metrics| metrics.sum_by_name("row_groups_read_by_dictionary"))
        .map_or(0, |read| read.as_usize());
    let children = plan.children();
    own + children.into_iter().map(read_by_dictionary).sum::<usize>()
}

/// The rows of `sql`, sorted, and the row groups its scans read by dictionaries, with the rule
/// `on` or off.
async fn run(tables: &Tables, sql: &str, on: bool) -> Result<(Vec<String>, usize)> {
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .set("lakeserve.optimizer.distinct_scans", &on.to_string())?;
    let query = tables.dataframe(sql, PlanConfig::default()).await?;
    let task = Arc::new(query.task_ctx());
    let plan = query.create_physical_plan().await?;
    let shown = displayable(plan.as_ref()).indent(false).to_string();
    assert!(
        on || !shown.contains("distinct_values=true"),
        "{sql}: {shown}"
    );
    let mut rows = rows_of(&collect(Arc::clone(&plan), task).await?)?;
    rows.sort_unstable();
    Ok((rows, read_by_dictionary(&plan)))
}

/// Checks that `sql` returns the same rows with the rule on and off, and reads `expected` row
/// groups by dictionaries with it.
async fn check(tables: &Tables, sql: &str, expected: usize) -> Result<Vec<String>> {
    let (from_rows, none) = run(tables, sql, false).await?;
    let (rows, read) = run(tables, sql, true).await?;
    assert_eq!(rows, from_rows, "{sql}");
    assert_eq!((none, read), (0, expected), "{sql}");
    Ok(rows)
}

#[tokio::test]
async fn distinct_values_come_from_dictionaries() -> Result<()> {
    let tables = tables()?;
    tables
        .create(
            "t",
            "k INT, s STRING, d DECIMAL(20, 2), v BIGINT",
            "iceberg",
        )
        .await?;
    // Two files, of values that both hold and values that one holds, spread too far for the writer
    // to keep their differences rather than a dictionary.
    for first in [0, 1000] {
        tables
            .sql(&format!(
                "INSERT INTO t SELECT IF(id % 7 = 0, NULL, (id * 7919 % 20 + {first} DIV 100) * 1000003), \
                 CASE WHEN id % 11 = 0 THEN NULL ELSE concat('a value of ', id % 40 + {first}) END, \
                 CAST(id % 9 AS DECIMAL(20, 2)) / 4, id FROM range(2000)"
            ))
            .await?;
    }
    for sql in [
        "SELECT DISTINCT k FROM t",
        "SELECT COUNT(DISTINCT k) FROM t",
        "SELECT DISTINCT s FROM t",
        "SELECT COUNT(DISTINCT s) FROM t",
        "SELECT COUNT(*) FROM (SELECT DISTINCT s FROM t)",
        "SELECT DISTINCT d FROM t",
        "SELECT DISTINCT length(s) FROM t",
        "SELECT s FROM t GROUP BY s HAVING s LIKE '%1%'",
        "SELECT k % 10, MAX(k), MIN(k) FROM t GROUP BY k % 10",
    ] {
        let expected = if sql.contains("LIKE") { 0 } else { 2 };
        assert!(!check(&tables, sql, expected).await?.is_empty(), "{sql}");
    }
    // Every scan of a union, and only those that count no duplicates.
    let sql = "SELECT DISTINCT k FROM (SELECT k FROM t UNION ALL SELECT k + 1 FROM t)";
    check(&tables, sql, 4).await?;
    let sql = "SELECT COUNT(DISTINCT s), (SELECT COUNT(s) FROM t WHERE v >= 0) FROM t";
    check(&tables, sql, 2).await?;
    for sql in [
        "SELECT s, COUNT(*) FROM t GROUP BY s",
        "SELECT DISTINCT k, s FROM t",
        "SELECT DISTINCT k FROM t WHERE v < 1500",
        "SELECT DISTINCT k FROM t WHERE k > 50",
        "SELECT COUNT(DISTINCT k), SUM(k) FROM t",
        "SELECT COUNT(*) FROM (SELECT DISTINCT k, x FROM (SELECT k, rand() < 2 AS x FROM t))",
    ] {
        check(&tables, sql, 0).await?;
    }
    Ok(())
}

#[tokio::test]
async fn deleted_rows_leave_no_values() -> Result<()> {
    let tables = tables()?;
    let location = tables.dir.path().join("t");
    tables
        .sql(&format!(
            "CREATE TABLE t (id BIGINT, k INT) USING iceberg LOCATION '{}' \
             TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')",
            location.display()
        ))
        .await?;
    for _ in 0..2 {
        tables
            .sql("INSERT INTO t SELECT id, id % 20 FROM range(1000)")
            .await?;
    }
    let sql = "SELECT DISTINCT k FROM t";
    assert_eq!(check(&tables, sql, 2).await?.len(), 20);
    // No row of the value is left, but the dictionaries still have it.
    tables.sql("DELETE FROM t WHERE k = 3").await?;
    assert_eq!(check(&tables, sql, 0).await?.len(), 19);
    // Files without deletes are read by their dictionaries beside those with some.
    tables
        .sql("INSERT INTO t SELECT id, 100 + id % 20 FROM range(1000)")
        .await?;
    assert_eq!(check(&tables, sql, 1).await?.len(), 39);
    // Files of before a column was added, or had a wider type, have its values too.
    tables.sql("ALTER TABLE t ADD COLUMN w INT").await?;
    tables
        .sql("INSERT INTO t SELECT id, 200, id % 3 FROM range(1000)")
        .await?;
    let rows = check(&tables, "SELECT DISTINCT w FROM t", 1).await?;
    assert_eq!(rows.len(), 4);
    Ok(())
}

/// The history takes what such a scan returns as fewer rows than the table has, and the groups
/// above it as they are.
#[tokio::test]
async fn scans_of_distinct_values_are_no_measure_of_their_tables() -> Result<()> {
    let tables = tables()?;
    tables.create("t", "k INT", "iceberg").await?;
    tables
        .sql("INSERT INTO t SELECT id % 20 FROM range(1000)")
        .await?;
    let query = tables
        .dataframe("SELECT DISTINCT k FROM t", PlanConfig::default())
        .await?;
    let task = Arc::new(query.task_ctx());
    let plan = query.create_physical_plan().await?;
    collect(Arc::clone(&plan), task).await?;
    assert_eq!(read_by_dictionary(&plan), 1);
    let mut observed: Vec<_> = observe(&plan)
        .into_iter()
        .map(|observation| (observation.rows, observation.exact))
        .collect();
    observed.sort_unstable();
    assert_eq!(observed, [(20, false), (20, true)]);
    Ok(())
}
