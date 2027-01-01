//! Queries that join a table whose filter prunes every file of it plan to what they return
//! without the join: no rows, or the row of an aggregation over none, with no scan of the table
//! they join it with. A function of literal arguments accepts the empty batch that a filter leaves.

use std::sync::Arc;

use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::SessionContext;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

/// A session without tables that can read Iceberg tables.
fn no_tables() -> Result<Tables> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    Ok(tables)
}

/// A table `fact` of 1,000 rows over the keys 0 to 9 of a table `dim`, each a file of its own,
/// whose `x` is its key: a filter on `x` above 9 prunes the one file of `dim`.
async fn tables() -> Result<Tables> {
    let tables = no_tables()?;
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

/// Functions that read a literal schema, format or options once for a batch, over the rows that a
/// filter keeps and over the empty batch that it leaves when it keeps none.
#[tokio::test]
async fn functions_with_literal_arguments_accept_a_batch_without_rows() -> Result<()> {
    let tables = no_tables()?;
    tables
        .create(
            "t",
            "id INT, j STRING, c STRING, x STRING, n STRING",
            "iceberg",
        )
        .await?;
    tables
        .sql(
            "INSERT INTO t VALUES \
             (1, '{\"a\":1,\"d\":\"02/01/2024\"}', '1;02/01/2024', '<p><a>1</a></p>', '1,234'), \
             (2, NULL, NULL, NULL, NULL), \
             (3, '{\"a\":3}', '3;', '<p><a>3</a></p>', '5,678')",
        )
        .await?;
    for (call, expected) in [
        ("from_json(j, 'a INT').a", ["1", "", "3"]),
        (
            "from_json(j, 'a INT, d DATE', map('dateFormat', 'dd/MM/yyyy')).d",
            ["2024-01-02", "", ""],
        ),
        ("from_json(j, 'MAP<STRING, STRING>')['a']", ["1", "", "3"]),
        ("from_csv(n, 'a STRING, b STRING').b", ["234", "", "678"]),
        (
            "from_csv(c, 'a INT, d DATE', map('sep', ';', 'dateFormat', 'dd/MM/yyyy')).d",
            ["2024-01-02", "", ""],
        ),
        ("from_xml(x, 'a INT').a", ["1", "", "3"]),
        (
            "from_xml(x, 'a INT', map('mode', 'FAILFAST')).a",
            ["1", "", "3"],
        ),
        ("to_number(n, '9,999')", ["1234", "", "5678"]),
        ("try_to_number(n, '9,999')", ["1234", "", "5678"]),
    ] {
        let kept = tables
            .sql(&format!("SELECT {call} FROM t ORDER BY id"))
            .await?;
        assert_eq!(rows_of(&kept)?, expected, "{call}");
        let none = tables
            .sql(&format!("SELECT {call} FROM t WHERE length(n) > 100"))
            .await?;
        assert_eq!(rows_of(&none)?, Vec::<String>::new(), "{call}");
    }
    // Spark checks the values of the options when it parses a row, and there is none.
    // Likewise it raises an error for a row.
    for call in [
        "assert_true(id > 0)",
        "assert_true(id < 0)",
        "raise_error('no row')",
        "raise_error(j)",
        "from_json(j, 'a INT', map('dateFormat', 'bogus'))",
        "from_csv(c, 'a INT', map('mode', 'DROPMALFORMED'))",
        "from_xml(x, 'a INT', map('mode', 'bogus'))",
    ] {
        let none = tables
            .sql(&format!("SELECT {call} FROM t WHERE length(n) > 100"))
            .await?;
        assert_eq!(rows_of(&none)?, Vec::<String>::new(), "{call}");
    }
    for call in [
        "assert_true(id < 3)",
        "raise_error('a row')",
        "raise_error(j)",
    ] {
        let raised = tables.sql(&format!("SELECT {call} FROM t")).await;
        assert!(raised.is_err(), "{call}");
    }
    Ok(())
}

/// A condition without columns keeps or drops the row of an aggregation, not the rows that it reads.
#[tokio::test]
async fn a_constant_condition_applies_after_an_aggregation() -> Result<()> {
    let tables = Tables::with_server_rules()?;
    for (query, expected) in [
        ("SELECT count(*) FROM range(3) HAVING false", &[][..]),
        (
            "SELECT c FROM (SELECT count(*) AS c FROM range(3)) WHERE false",
            &[],
        ),
        (
            "SELECT c FROM (SELECT count(*) AS c, 1 AS one FROM range(3)) WHERE one = 2",
            &[],
        ),
        (
            "SELECT c FROM (SELECT count(*) AS c FROM range(3) WHERE false) WHERE 1 = 1",
            &["0"],
        ),
    ] {
        let rows = rows_of(&tables.sql(query).await?)?;
        assert_eq!(rows, expected, "{query}");
    }
    Ok(())
}
