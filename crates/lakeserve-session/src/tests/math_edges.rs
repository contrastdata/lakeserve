//! Mathematical functions at the edges of their domains. The expected rows are Spark 4.1.1's.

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
fn a_logarithm_has_a_positive_base_and_number() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT log(8), log('8'), log(2.5), log(1), log(NULL)",
                vec!["{2.0794415416798357, 2.0794415416798357, 0.9162907318741551, 0.0, null}"],
            ),
            (
                "SELECT log(0), log(-1), log(CAST('NaN' AS DOUBLE)), log(CAST('Infinity' AS DOUBLE))",
                vec!["{null, null, NaN, Infinity}"],
            ),
            (
                "SELECT log(0, 8), log(-2, 8), log(2, 0), log(2, -8), log(2, 8), log(NULL, 8), log(2, NULL)",
                vec!["{null, null, null, null, 3.0, null, null}"],
            ),
            (
                "SELECT log(1, 8), log('2', '8'), log(CAST('NaN' AS DOUBLE), 8)",
                vec!["{Infinity, 3.0, NaN}"],
            ),
            (
                "SELECT log(b, x) FROM VALUES (0, 8), (-2, 8), (2, 8), (2, 0), (NULL, 8) v(b, x)",
                vec!["{3.0}", "{null}", "{null}", "{null}", "{null}"],
            ),
            (
                "SELECT log(x) FROM VALUES (1), (0), (-1), (NULL) v(x)",
                vec!["{0.0}", "{null}", "{null}", "{null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // WRONG_NUM_ARGS.WITHOUT_SUGGESTION
            "SELECT log()",
            // WRONG_NUM_ARGS.WITHOUT_SUGGESTION
            "SELECT log(1, 2, 3)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn a_factorial_out_of_range_is_null() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT factorial(20), factorial(21), factorial(-1), factorial(0), factorial(NULL)",
                vec!["{2432902008176640000, null, null, 1, null}"],
            ),
            (
                "SELECT factorial(5.7), factorial('5'), factorial(5L), factorial(5.9D)",
                vec!["{120, 120, 120, 120}"],
            ),
            (
                "SELECT factorial(x) FROM VALUES (20), (21), (-1), (0), (NULL), (5) v(x)",
                vec![
                    "{120}",
                    "{1}",
                    "{2432902008176640000}",
                    "{null}",
                    "{null}",
                    "{null}",
                ],
            ),
            ("SELECT typeof(factorial(5))", vec!["{bigint}"]),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // CAST_OVERFLOW
            "SELECT factorial(3000000000)",
            // CAST_INVALID_INPUT
            "SELECT factorial('x')",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn a_zero_keeps_its_sign() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT sign(-0.0D), signum(-0.0F), sign(0.0D), sign(-0.0)",
                vec!["{-0.0, -0.0, 0.0, 0.0}"],
            ),
            (
                "SELECT sign(x) FROM VALUES (-0.0D), (0.0D), (-2.5D), (3D), (CAST('NaN' AS DOUBLE)), (CAST('-Infinity' AS DOUBLE)), (NULL) v(x)",
                vec![
                    "{-0.0}", "{-1.0}", "{-1.0}", "{0.0}", "{1.0}", "{NaN}", "{null}",
                ],
            ),
            (
                "SELECT sign(x) FROM VALUES (-0.0F), (0.0F), (-2.5F), (CAST('NaN' AS FLOAT)) v(x)",
                vec!["{-0.0}", "{-1.0}", "{0.0}", "{NaN}"],
            ),
            (
                "SELECT sign(0), sign(-5), sign(5L), sign(-5.5), sign(INTERVAL '-1' DAY), sign('-3')",
                vec!["{0.0, -1.0, 1.0, -1.0, -1.0, -1.0}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
