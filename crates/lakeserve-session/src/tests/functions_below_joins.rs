//! String functions of a small table's columns, in queries that join it with a large one, are
//! computed as the small table is read, and the queries return what they do otherwise.

use std::sync::Arc;

use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

/// A table `sales` of 2,000 rows of the items 0 to 9 of a table `item` of 12.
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
        .create("sales", "item BIGINT, amount BIGINT", "iceberg")
        .await?;
    tables
        .create("item", "id BIGINT, title STRING", "iceberg")
        .await?;
    tables
        .sql("INSERT INTO sales SELECT id % 10, id FROM range(2000)")
        .await?;
    // `Red item 0`, `Blue item 1`, `Red item 2`, and so on; item 4 has no title.
    tables
        .sql(
            "INSERT INTO item SELECT id, if(id = 4, NULL, \
             concat(if(id % 2 = 0, 'Red', 'Blue'), ' item ', id)) FROM range(12)",
        )
        .await?;
    Ok(tables)
}

/// The rows of `sql`, whether a scan in its plan computes the function `name`, and the plan.
async fn run(tables: &Tables, sql: &str, name: &str) -> Result<(Vec<String>, bool, String)> {
    let frame = tables.dataframe(sql, PlanConfig::default()).await?;
    let plan = frame.create_physical_plan().await?;
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    let scanned = shown
        .lines()
        .any(|line| line.contains("DataSourceExec") && line.contains(&format!("{name}(")));
    let ctx = SessionContext::new_with_state(tables.session.state());
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
    Ok((rows_of(&batches)?, scanned, shown))
}

#[tokio::test]
async fn functions_of_a_small_table_are_computed_as_it_is_read() -> Result<()> {
    let tables = tables().await?;
    for (sql, name, expected) in [
        (
            "SELECT substr(title, 1, 3) AS colour, count(*), sum(amount) FROM sales \
             JOIN item ON item = id GROUP BY substr(title, 1, 3) ORDER BY colour",
            "substr",
            vec!["|200|199800", "Blu|1000|1000000", "Red|800|799200"],
        ),
        (
            "SELECT colour, count(*) FROM (SELECT regexp_extract(title, '^([A-Z][a-z]+)', 1) \
             AS colour, amount FROM sales JOIN item ON item = id) GROUP BY colour ORDER BY colour",
            "regexp_extract",
            vec!["|200", "Blue|1000", "Red|800"],
        ),
        // An aggregate reads the title itself.
        (
            "SELECT upper(substr(title, 1, 3)), max(title), count(*) FROM sales \
             JOIN item ON item = id GROUP BY upper(substr(title, 1, 3)) ORDER BY 1",
            "upper",
            vec!["||200", "BLU|Blue item 9|1000", "RED|Red item 8|800"],
        ),
    ] {
        let (rows, scanned, plan) = run(&tables, sql, name).await?;
        assert_eq!(rows, expected, "{sql}");
        assert!(scanned, "{sql}\n{plan}");
    }
    Ok(())
}

#[tokio::test]
async fn functions_that_can_fail_are_computed_for_joined_rows_only() -> Result<()> {
    let tables = tables().await?;
    // The length is negative for the items above 9, which nothing sold.
    let (rows, scanned, plan) = run(
        &tables,
        "SELECT substr(title, 1, CAST(9 - id AS INT)) AS part, count(*) FROM sales \
         JOIN item ON item = id WHERE id > 7 GROUP BY substr(title, 1, CAST(9 - id AS INT)) \
         ORDER BY part",
        "substr",
    )
    .await?;
    assert_eq!(rows, ["|200", "R|200"]);
    assert!(!scanned, "{plan}");
    Ok(())
}
