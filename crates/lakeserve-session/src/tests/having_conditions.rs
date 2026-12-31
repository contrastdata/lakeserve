//! `HAVING` conditions that are numbers, or that stand without groups and aggregates. The expected rows are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Runs a query and gives its rows as text.
async fn rows(tables: &Tables, ansi_mode: bool, query: &str) -> Result<Vec<String>> {
    let config = PlanConfig {
        ansi_mode,
        ..Default::default()
    };
    let sql = format!("SELECT string(struct(*)) FROM ({query})");
    let mut rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
    rows.sort();
    Ok(rows)
}

#[test]
fn without_groups_or_aggregates() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT 1 AS one FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING 1 < 2",
                vec!["{1}"],
            ),
            (
                "SELECT 1 AS one FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING 1 > 2",
                vec![],
            ),
            (
                "SELECT 1 AS one FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING true",
                vec!["{1}"],
            ),
            (
                "SELECT 1 AS one FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) WHERE a > 5 HAVING true",
                vec!["{1}"],
            ),
            ("SELECT 'x' HAVING 1 = 1", vec!["{x}"]),
            ("SELECT 1 AS a HAVING a = 1", vec!["{1}"]),
            (
                "SELECT 1 FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING count(*) = 4",
                vec!["{1}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // MISSING_GROUP_BY
            "SELECT a FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING a > 1",
            // UNRESOLVED_COLUMN.WITH_SUGGESTION
            "SELECT 1 FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING a > 1",
            // MISSING_GROUP_BY
            "SELECT * FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING true",
            // MISSING_GROUP_BY
            "SELECT a FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING true",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn conditions_of_other_types() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT sum(v) AS s FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING sum(v)",
                vec!["{100}"],
            ),
            (
                "SELECT sum(v) + 1 AS s FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) HAVING sum(v) - 100",
                vec![],
            ),
            (
                "SELECT a, sum(v) AS s FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a HAVING a - 1",
                vec!["{2, 70}"],
            ),
            (
                "SELECT a FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a HAVING 'true'",
                vec!["{1}", "{2}"],
            ),
            (
                "SELECT a FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a HAVING NULL",
                vec![],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // CAST_INVALID_INPUT
            "SELECT a FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a HAVING 'x'",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
