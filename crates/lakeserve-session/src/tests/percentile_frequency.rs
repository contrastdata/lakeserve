//! `percentile` of values that each occur as often as another argument says. The expected rows are Spark 4.1.1's.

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
fn a_value_counts_as_often_as_its_frequency() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT percentile(a, 0.5, b), percentile(a, 0.3, b), percentile(a, 0, b), percentile(a, 1, b) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{7.0, 3.0, 1.0, 9.0}"],
            ),
            (
                "SELECT percentile(a, array(0.1, 0.25, 0.5, 0.75, 0.9), b) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{[1.0, 2.0, 7.0, 9.0, 9.0]}"],
            ),
            (
                "SELECT percentile(a, 0.5, 1), percentile(a, 0.5, 3), percentile(a, 0.5, 3L) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{5.0, 5.0, 5.0}"],
            ),
            (
                "SELECT percentile(a, 0.5, 0), percentile(a, 0.5, NULL), percentile(a, array(0.5), 0) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{null, null, null}"],
            ),
            (
                "SELECT percentile(a, 0.5, b) FILTER (WHERE a > 1) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{9.0}"],
            ),
            (
                "SELECT percentile(DISTINCT a, 0.5, b), percentile(a, 0.5) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{7.0, 5.0}"],
            ),
            (
                "SELECT percentile(CAST(a AS STRING), 0.5, b), percentile(CAST(a AS DECIMAL(5, 1)), 0.4, b) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{7.0, 5.0}"],
            ),
            (
                "SELECT percentile(a, 0.5, b) OVER () FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{7.0}", "{7.0}", "{7.0}", "{7.0}", "{7.0}", "{7.0}"],
            ),
            (
                "SELECT percentile(a, 0.5, b * 1000000000000) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{7.0}"],
            ),
            (
                "SELECT percentile(a, array()), percentile(a, array(), b) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{null, null}"],
            ),
            (
                "SELECT percentile(make_dt_interval(a), 0.5, b) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec!["{INTERVAL '7 00:00:00' DAY TO SECOND}"],
            ),
            (
                "SELECT b % 2 AS k, percentile(a, 0.5, b) AS p FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b) GROUP BY 1",
                vec!["{0, 1.0}", "{1, 9.0}", "{null, null}"],
            ),
            (
                "SELECT a, percentile(a, 0.5, b) OVER (ORDER BY a, b DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS p FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec![
                    "{1, 1.0}",
                    "{5, 1.0}",
                    "{5, 5.0}",
                    "{7, null}",
                    "{9, 9.0}",
                    "{null, null}",
                ],
            ),
            (
                "SELECT a, percentile(a, 0.5, b) OVER (ORDER BY a) AS p FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
                vec![
                    "{1, 1.0}",
                    "{5, 1.0}",
                    "{5, 1.0}",
                    "{7, 1.0}",
                    "{9, 7.0}",
                    "{null, null}",
                ],
            ),
            (
                "SELECT percentile(a, 0.5, b) FROM VALUES (1, 2), (1, 2), (9, 3) t(a, b)",
                vec!["{1.0}"],
            ),
            (
                "SELECT percentile(DISTINCT a, 0.5, b) FROM VALUES (1, 2), (1, 2), (9, 3), (9, 1) t(a, b)",
                vec!["{9.0}"],
            ),
            (
                "SELECT percentile(id, 0.25, id % 5) FROM range(0, 1000, 1, 4)",
                vec!["{250.5}"],
            ),
            (
                "SELECT id % 3 AS k, percentile(id, array(0.25, 0.5), id % 5) AS p FROM range(0, 1000, 1, 4) GROUP BY 1",
                vec![
                    "{0, [249.0, 502.5]}",
                    "{1, [250.0, 499.0]}",
                    "{2, [254.0, 503.0]}",
                ],
            ),
            (
                "SELECT percentile(a, 0.5, 2) FROM VALUES (1) t(a) WHERE a > 1",
                vec!["{null}"],
            ),
            (
                "SELECT percentile(DISTINCT id % 7, 0.4, id % 5) FROM range(0, 1000, 1, 4)",
                vec!["{2.0}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // NEGATIVE_VALUES_IN_FREQUENCY_EXPRESSION
            "SELECT percentile(a, 0.5, -b) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT percentile(a, 0.5, '2') FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT percentile(a, 0.5, 1.5) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
            // WRONG_NUM_ARGS.WITHOUT_SUGGESTION
            "SELECT percentile(a) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
            // WRONG_NUM_ARGS.WITHOUT_SUGGESTION
            "SELECT percentile(a, 0.5, 1, 1) FROM VALUES (1, 2), (5, 1), (9, 3), (5, 0), (NULL, 4), (7, NULL) t(a, b)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
