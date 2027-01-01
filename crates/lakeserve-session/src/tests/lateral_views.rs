//! `LATERAL VIEW` with `WHERE`, and joins with a function of the row on the left. The expected rows are Spark 4.1.1's.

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
fn where_sees_the_columns_of_a_view() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for (query, expected) in [
            (
                "SELECT a, x FROM VALUES (1, array(1, 2)), (2, array(3)) t(a, b) LATERAL VIEW explode(b) v AS x WHERE x > 1",
                vec!["{1, 2}", "{2, 3}"],
            ),
            (
                "SELECT a, x, y FROM VALUES (1, array(1, 2)) t(a, b) LATERAL VIEW explode(b) v AS x LATERAL VIEW explode(array(x, 5)) w AS y WHERE y > 1",
                vec!["{1, 1, 5}", "{1, 2, 2}", "{1, 2, 5}"],
            ),
            (
                "SELECT count(*) FROM VALUES (1, array(1, 2)), (2, array(3)) t(a, b) LATERAL VIEW OUTER explode(b) v AS x WHERE a = 1 GROUP BY a HAVING count(x) > 1",
                vec!["{2}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn rows_without_elements() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for (query, expected) in [
            (
                "SELECT a, col FROM VALUES (1, array(1, 2)), (2, array()) t(a, b), LATERAL explode(b)",
                vec!["{1, 1}", "{1, 2}"],
            ),
            (
                "SELECT a, col FROM VALUES (1, array(1, 2)), (2, array()) t(a, b) CROSS JOIN LATERAL explode(b)",
                vec!["{1, 1}", "{1, 2}"],
            ),
            (
                "SELECT a, col FROM VALUES (1, array(1, 2)), (2, array()) t(a, b) LEFT JOIN LATERAL explode(b) ON true",
                vec!["{1, 1}", "{1, 2}", "{2, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn a_condition_on_a_function() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for (query, expected) in [
            (
                "SELECT a, col FROM VALUES (1, array(1, 2)), (2, array(3)) t(a, b) JOIN LATERAL explode(b) ON col > a",
                vec!["{1, 2}", "{2, 3}"],
            ),
            (
                "SELECT a, col FROM VALUES (1, array(1, 2)), (4, array(3)) t(a, b) LEFT JOIN LATERAL explode(b) ON col > a",
                vec!["{1, 2}", "{4, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn a_star_in_a_lateral_subquery() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for (query, expected) in [
            (
                "SELECT * FROM VALUES (1, 2) t(a, b), LATERAL (SELECT * FROM VALUES (3) u(c) WHERE c > a)",
                vec!["{1, 2, 3}"],
            ),
            (
                "SELECT * FROM VALUES (1, 2) t(a, b), LATERAL (SELECT *, a + c AS d FROM VALUES (3) u(c))",
                vec!["{1, 2, 3, 4}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn a_natural_join_is_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for refused in [
            //
            "SELECT * FROM VALUES (1, 2) t(a, b) NATURAL JOIN LATERAL (SELECT a)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
