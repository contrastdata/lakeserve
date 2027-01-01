//! Stars as arguments of functions, and in other places that take a list of expressions. The expected rows are Spark 4.1.1's.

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
fn functions_take_the_columns_of_a_star() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT coalesce(*) FROM VALUES (NULL, 2), (3, 4) t(a, b)",
                vec!["{2}", "{3}"],
            ),
            (
                "SELECT array(t.*), struct(t.*) FROM VALUES (1, 2) t(a, b)",
                vec!["{[1, 2], {1, 2}}"],
            ),
            (
                "SELECT concat(t.*, 'x') FROM VALUES ('a', 'b') t(a, b)",
                vec!["{abx}"],
            ),
            (
                "SELECT greatest(*) FROM VALUES (1, 2, 3) t(a, b, c)",
                vec!["{3}"],
            ),
            (
                "SELECT concat_ws(',', * EXCEPT (b)) FROM VALUES ('x', 'y', 'z') t(a, b, c)",
                vec!["{x,z}"],
            ),
            (
                "SELECT concat_ws(',', t.* EXCEPT (a)) FROM VALUES ('x', 'y', 'z') t(a, b, c)",
                vec!["{y,z}"],
            ),
            (
                "SELECT hash(*) = hash(a, b) FROM VALUES (1, 'x') t(a, b)",
                vec!["{true}"],
            ),
            (
                "SELECT count(*), count(a), count(DISTINCT *) FROM VALUES (1, 2), (1, 2), (NULL, 3) t(a, b)",
                vec!["{3, 2, 1}"],
            ),
            (
                "SELECT s.*, coalesce(s.*) FROM (SELECT named_struct('p', NULL, 'q', 5) s)",
                vec!["{null, 5, 5}"],
            ),
            (
                "SELECT max(struct(*)) FROM VALUES (1, 2), (1, 3) t(a, b)",
                vec!["{{1, 3}}"],
            ),
            (
                "SELECT a FROM VALUES (1, 2), (5, 6) t(a, b) WHERE 2 IN (*)",
                vec!["{1}"],
            ),
            (
                "SELECT a FROM VALUES (1, 2), (5, 6) t(a, b) WHERE coalesce(*) = 5",
                vec!["{5}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn some_stars_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // count(t.*) is not allowed. Please use count(*) or expand the columns manually, e
            "SELECT count(t.*) FROM VALUES (1, 2) t(a, b)",
            // UNRESOLVED_COLUMN.WITH_SUGGESTION
            "SELECT * EXCEPT (z) FROM VALUES (1, 2) t(a, b)",
            // INVALID_USAGE_OF_STAR_OR_REGEX
            "SELECT t.* + 1 FROM VALUES (1, 2) t(a, b)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
