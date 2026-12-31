//! `WITHIN GROUP` aggregates over windows. The expected rows are Spark 4.1.1's.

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
fn percentiles_mode_and_lists() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT id, percentile_cont(0.25) WITHIN GROUP (ORDER BY v) OVER (PARTITION BY k) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
                vec![
                    "{1, 20.0}",
                    "{2, 20.0}",
                    "{3, 20.0}",
                    "{4, 5.5}",
                    "{5, 5.5}",
                    "{6, 5.5}",
                ],
            ),
            (
                "SELECT id, percentile_cont(0.25) WITHIN GROUP (ORDER BY v DESC) OVER (PARTITION BY k) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
                vec![
                    "{1, 30.0}",
                    "{2, 30.0}",
                    "{3, 30.0}",
                    "{4, 6.5}",
                    "{5, 6.5}",
                    "{6, 6.5}",
                ],
            ),
            (
                "SELECT id, percentile_disc(0.5) WITHIN GROUP (ORDER BY v) OVER (PARTITION BY k) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
                vec![
                    "{1, 30.0}",
                    "{2, 30.0}",
                    "{3, 30.0}",
                    "{4, 5.0}",
                    "{5, 5.0}",
                    "{6, 5.0}",
                ],
            ),
            (
                "SELECT id, percentile_disc(0.5) WITHIN GROUP (ORDER BY v DESC) OVER w AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v) WINDOW w AS (PARTITION BY k)",
                vec![
                    "{1, 30.0}",
                    "{2, 30.0}",
                    "{3, 30.0}",
                    "{4, 7.0}",
                    "{5, 7.0}",
                    "{6, 7.0}",
                ],
            ),
            (
                "SELECT id, mode() WITHIN GROUP (ORDER BY v) OVER (PARTITION BY k) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
                vec![
                    "{1, 30}", "{2, 30}", "{3, 30}", "{4, 5}", "{5, 5}", "{6, 5}",
                ],
            ),
            (
                "SELECT id, mode() WITHIN GROUP (ORDER BY v DESC) OVER (PARTITION BY k) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v) WHERE id < 4",
                vec!["{1, 30}", "{2, 30}", "{3, 30}"],
            ),
            (
                "SELECT id, listagg(k) WITHIN GROUP (ORDER BY k DESC) OVER () AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
                vec![
                    "{1, bbbaaa}",
                    "{2, bbbaaa}",
                    "{3, bbbaaa}",
                    "{4, bbbaaa}",
                    "{5, bbbaaa}",
                    "{6, bbbaaa}",
                ],
            ),
            (
                "SELECT id, listagg(k, '-') WITHIN GROUP (ORDER BY k DESC) OVER (PARTITION BY id % 2) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
                vec![
                    "{1, b-a-a}",
                    "{2, b-b-a}",
                    "{3, b-a-a}",
                    "{4, b-b-a}",
                    "{5, b-a-a}",
                    "{6, b-b-a}",
                ],
            ),
            (
                "SELECT id, string_agg(k, ',') WITHIN GROUP (ORDER BY k) OVER (PARTITION BY k) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
                vec![
                    "{1, a,a,a}",
                    "{2, a,a,a}",
                    "{3, a,a,a}",
                    "{4, b,b,b}",
                    "{5, b,b,b}",
                    "{6, b,b,b}",
                ],
            ),
            (
                "SELECT id, median(v) OVER (PARTITION BY k), percentile(v, 0.5) OVER (PARTITION BY k) FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
                vec![
                    "{1, 30.0, 30.0}",
                    "{2, 30.0, 30.0}",
                    "{3, 30.0, 30.0}",
                    "{4, 6.0, 6.0}",
                    "{5, 6.0, 6.0}",
                    "{6, 6.0, 6.0}",
                ],
            ),
            (
                "SELECT id, sum(percentile_cont(0.5) WITHIN GROUP (ORDER BY v)) OVER () FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v) GROUP BY id",
                vec![
                    "{1, 82.0}",
                    "{2, 82.0}",
                    "{3, 82.0}",
                    "{4, 82.0}",
                    "{5, 82.0}",
                    "{6, 82.0}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn some_windows_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [(
            "SELECT mode() WITHIN GROUP (ORDER BY v) OVER (PARTITION BY k ORDER BY id) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
            vec!["{10}", "{10}", "{30}", "{5}", "{5}", "{5}"],
        )] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC
            "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY v) OVER (PARTITION BY k ORDER BY v) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
            // INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC
            "SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY v) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
            // INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC
            "SELECT listagg(k) WITHIN GROUP (ORDER BY k) OVER (PARTITION BY k ORDER BY id) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
            // DISTINCT_WINDOW_FUNCTION_UNSUPPORTED
            "SELECT listagg(DISTINCT k) WITHIN GROUP (ORDER BY k) OVER (PARTITION BY k) AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
            // INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX
            "SELECT sum(v) WITHIN GROUP (ORDER BY v) OVER () AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
            // INVALID_WITHIN_GROUP_EXPRESSION.WRONG_NUM_ORDERINGS
            "SELECT mode(v) WITHIN GROUP (ORDER BY v) OVER () AS r FROM (VALUES (1, 'a', 10), (2, 'a', 30), (3, 'a', 30), (4, 'b', 5), (5, 'b', NULL), (6, 'b', 7)) AS t(id, k, v)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
