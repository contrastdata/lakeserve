//! The names of common table expressions, matched as Spark 4.1.1 matches them.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn names_of_common_table_expressions_ignore_case() -> Result<()> {
    let tables = Tables::new()?;
    for (query, expected) in [
        ("WITH r AS (SELECT 1 AS n) SELECT R.n FROM R", &["1"][..]),
        ("WITH `Été` AS (SELECT 1 AS n) SELECT n FROM `éTÉ`", &["1"]),
        (
            "WITH r AS (SELECT 1 AS n), s AS (SELECT * FROM R) SELECT (SELECT max(n) FROM S) AS n",
            &["1"],
        ),
        // The last of two names that differ in case is found, and may read the first.
        (
            "WITH r AS (SELECT 1 AS n), R AS (SELECT n + 1 AS n FROM r) SELECT n FROM r",
            &["2"],
        ),
        (
            "WITH r AS (SELECT 1 AS n) SELECT * FROM (WITH R AS (SELECT 2 AS n) SELECT n FROM r)",
            &["2"],
        ),
        (
            "WITH RECURSIVE R(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
             SELECT n FROM r ORDER BY n",
            &["1", "2", "3"],
        ),
    ] {
        assert_eq!(rows_of(&tables.sql(query).await?)?, expected, "{query}");
    }
    // A name with a database is that of a table.
    let table = "WITH r AS (SELECT 1 AS n) SELECT * FROM default.R";
    assert!(tables.sql(table).await.is_err());
    Ok(())
}

#[tokio::test]
async fn names_of_common_table_expressions_can_be_case_sensitive() -> Result<()> {
    let tables = Tables::new()?;
    let run = async |query: &str| {
        let config = PlanConfig {
            case_sensitive: true,
            ..Default::default()
        };
        tables.sql_with_config(query, config).await
    };
    let both = "WITH r AS (SELECT 1 AS n), R AS (SELECT n + 1 AS n FROM r)";
    assert_eq!(
        rows_of(&run(&format!("{both} SELECT n FROM r")).await?)?,
        ["1"]
    );
    assert_eq!(
        rows_of(&run(&format!("{both} SELECT n FROM R")).await?)?,
        ["2"]
    );
    assert!(
        run("WITH r AS (SELECT 1 AS n) SELECT n FROM R")
            .await
            .is_err()
    );
    Ok(())
}
