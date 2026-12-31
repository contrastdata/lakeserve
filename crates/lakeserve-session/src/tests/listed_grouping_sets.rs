//! `GROUP BY` lists with `GROUPING SETS` that name some of the listed expressions, or name them in another order. The expected rows are Spark 4.1.1's.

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
fn sets_of_some_expressions() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT a, b, sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b GROUPING SETS ((a))",
                vec!["{1, null, 30}", "{2, null, 70}"],
            ),
            (
                "SELECT a, b, sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b GROUPING SETS (b)",
                vec!["{null, a, 40}", "{null, b, 60}"],
            ),
            (
                "SELECT a, b, sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b GROUPING SETS (())",
                vec!["{null, null, 100}"],
            ),
            (
                "SELECT a, b, sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b GROUPING SETS ((b, a), a)",
                vec![
                    "{1, a, 10}",
                    "{1, b, 20}",
                    "{1, null, 30}",
                    "{2, a, 30}",
                    "{2, b, 40}",
                    "{2, null, 70}",
                ],
            ),
            (
                "SELECT a, b, sum(v), grouping_id() FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b GROUPING SETS ((b, a), b, ())",
                vec![
                    "{1, a, 10, 0}",
                    "{1, b, 20, 0}",
                    "{2, a, 30, 0}",
                    "{2, b, 40, 0}",
                    "{null, a, 40, 2}",
                    "{null, b, 60, 2}",
                    "{null, null, 100, 3}",
                ],
            ),
            (
                "SELECT a, b, sum(v), grouping_id(a, b), grouping(a), grouping(b) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b GROUPING SETS ((b))",
                vec!["{null, a, 40, 2, 1, 0}", "{null, b, 60, 2, 1, 0}"],
            ),
            (
                "SELECT a + 1, b AS k, sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a + 1, k GROUPING SETS (k)",
                vec!["{null, a, 40}", "{null, b, 60}"],
            ),
            (
                "SELECT a, b, count(1) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, 2 GROUPING SETS ((1), (b), (a, 2))",
                vec![
                    "{1, a, 1}",
                    "{1, b, 1}",
                    "{1, null, 2}",
                    "{2, a, 1}",
                    "{2, b, 1}",
                    "{2, null, 2}",
                    "{null, a, 2}",
                    "{null, b, 2}",
                ],
            ),
            (
                "SELECT a, b, v, count(*) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b, v GROUPING SETS ((v), (a, b))",
                vec![
                    "{1, a, null, 1}",
                    "{1, b, null, 1}",
                    "{2, a, null, 1}",
                    "{2, b, null, 1}",
                    "{null, null, 10, 1}",
                    "{null, null, 20, 1}",
                    "{null, null, 30, 1}",
                    "{null, null, 40, 1}",
                ],
            ),
            (
                "SELECT a, count(*) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b GROUPING SETS ((b))",
                vec!["{null, 2}", "{null, 2}"],
            ),
            (
                "SELECT a, sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b GROUPING SETS ((b)) HAVING a IS NULL AND sum(v) > 40",
                vec!["{null, 60}"],
            ),
            (
                "SELECT a, b, sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a, b, a GROUPING SETS ((b), (a))",
                vec![
                    "{1, null, 30}",
                    "{2, null, 70}",
                    "{null, a, 40}",
                    "{null, b, 60}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn sets_of_other_expressions_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT a, sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a GROUPING SETS ((a), (b))",
                vec!["{1, 30}", "{2, 70}", "{null, 40}", "{null, 60}"],
            ),
            (
                "SELECT sum(v) FROM (VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 30), (2, 'b', 40)) AS t(a, b, v) GROUP BY a GROUPING SETS ((a + 1))",
                vec!["{30}", "{70}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
