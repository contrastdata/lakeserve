//! `mode` over values of any type. The expected rows are Spark 4.1.1's.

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
fn any_type_has_a_mode() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            ("SELECT mode(a) FROM VALUES (1), (1), (2) t(a)", vec!["{1}"]),
            (
                "SELECT mode(a) FROM VALUES ('x'), ('x'), ('y') t(a)",
                vec!["{x}"],
            ),
            (
                "SELECT mode(a) FROM VALUES (DATE '2024-01-01'), (DATE '2024-01-01'), (NULL) t(a)",
                vec!["{2024-01-01}"],
            ),
            (
                "SELECT mode(a) FROM VALUES (TIMESTAMP '2024-01-01 00:00:00') t(a)",
                vec!["{2024-01-01 00:00:00}"],
            ),
            (
                "SELECT mode(a) FROM VALUES (true), (false), (true) t(a)",
                vec!["{true}"],
            ),
            (
                "SELECT mode(a) FROM VALUES (1.50), (1.50), (2.00) t(a)",
                vec!["{1.50}"],
            ),
            (
                "SELECT mode(a) FROM VALUES (1.5D), (1.5D), (2D) t(a)",
                vec!["{1.5}"],
            ),
            (
                "SELECT mode(a) FROM VALUES (array(1)), (array(1)), (array(2)) t(a)",
                vec!["{[1]}"],
            ),
            (
                "SELECT mode(a) FROM VALUES (named_struct('x', 1)), (named_struct('x', 1)), (NULL) t(a)",
                vec!["{{1}}"],
            ),
            (
                "SELECT mode(a) FROM VALUES (map('x', 1)) t(a)",
                vec!["{{x -> 1}}"],
            ),
            (
                "SELECT mode(a) IS NULL FROM VALUES (map('x', 1)) t(a)",
                vec!["{false}"],
            ),
            (
                "SELECT hex(mode(a)) FROM VALUES (X'01'), (X'01'), (X'02') t(a)",
                vec!["{01}"],
            ),
            ("SELECT mode(NULL)", vec!["{null}"]),
            (
                "SELECT mode(a) IS NULL FROM VALUES (1) t(a)",
                vec!["{false}"],
            ),
            ("SELECT mode(a) + 1 FROM VALUES (1) t(a)", vec!["{2}"]),
            (
                "SELECT mode(a) FROM VALUES (1) t(a) WHERE a > 5",
                vec!["{null}"],
            ),
            (
                "SELECT mode() WITHIN GROUP (ORDER BY a) FROM VALUES (1), (2), (2) t(a)",
                vec!["{2}"],
            ),
            (
                "SELECT mode() WITHIN GROUP (ORDER BY a DESC) FROM VALUES (1), (2) t(a)",
                vec!["{2}"],
            ),
            (
                "SELECT mode(a, true) FROM VALUES (2), (1) t(a)",
                vec!["{1}"],
            ),
            (
                "SELECT mode(a, false) FROM VALUES (2), (2), (1) t(a)",
                vec!["{2}"],
            ),
            (
                "SELECT k, mode(a) FROM VALUES (1, 'x'), (1, 'x'), (2, 'y') t(k, a) GROUP BY k",
                vec!["{1, x}", "{2, y}"],
            ),
            (
                "SELECT mode(a) FILTER (WHERE a > 1) FROM VALUES (1), (1), (2) t(a)",
                vec!["{2}"],
            ),
            (
                "SELECT mode(a) OVER () FROM VALUES (1), (1), (2) t(a)",
                vec!["{1}", "{1}", "{1}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // INVALID_WITHIN_GROUP_EXPRESSION.DISTINCT_UNSUPPORTED
            "SELECT mode(DISTINCT a) FROM VALUES (1), (1) t(a)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
