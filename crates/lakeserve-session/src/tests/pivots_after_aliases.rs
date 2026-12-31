//! `PIVOT` and `UNPIVOT` after an alias and after joins. The expected rows are Spark 4.1.1's.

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
fn pivot() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT * FROM (SELECT * FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, c, v)) t PIVOT (sum(v) FOR c IN ('x', 'y'))",
                vec!["{1, 10, 20}", "{2, 30, null}"],
            ),
            (
                "SELECT k, z FROM (SELECT * FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, c, v)) AS t PIVOT (sum(v) FOR c IN ('x' AS z, 'y' AS y)) WHERE z > 10",
                vec!["{2, 30}"],
            ),
            (
                "SELECT * FROM (SELECT * FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, c, v)) PIVOT (sum(v) FOR c IN ('x', 'y'))",
                vec!["{1, 10, 20}", "{2, 30, null}"],
            ),
            (
                "SELECT * FROM (SELECT k, c FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, c, v)) t JOIN (SELECT 1 AS k, 7 AS w) u USING (k) PIVOT (sum(w) FOR c IN ('x', 'y'))",
                vec!["{1, 7, 7}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn unpivot() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT * FROM VALUES (1, 2, 3) t(id, a, b) UNPIVOT (v FOR n IN (a, b))",
                vec!["{1, a, 2}", "{1, b, 3}"],
            ),
            (
                "SELECT u.n, u.v FROM VALUES (1, 2, NULL) t(id, a, b) UNPIVOT INCLUDE NULLS (v FOR n IN (a, b AS bb)) AS u",
                vec!["{a, 2}", "{bb, null}"],
            ),
            (
                "SELECT * FROM VALUES (1, 2, 3) t(id, a, b) UNPIVOT (v FOR n IN (a, b)) u JOIN VALUES ('a', 9) w(n, z) USING (n)",
                vec!["{a, 1, 2, 9}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
