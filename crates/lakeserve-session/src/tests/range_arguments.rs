//! The arguments of the table function `range`. The expected rows are Spark 4.1.1's.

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
fn arguments_convert_to_bigint() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            ("SELECT * FROM range('3')", vec!["{0}", "{1}", "{2}"]),
            ("SELECT * FROM range(3.5)", vec!["{0}", "{1}", "{2}"]),
            ("SELECT * FROM range(3.9D)", vec!["{0}", "{1}", "{2}"]),
            ("SELECT * FROM range(1, '3')", vec!["{1}", "{2}"]),
            (
                "SELECT * FROM range(CAST(3 AS TINYINT))",
                vec!["{0}", "{1}", "{2}"],
            ),
            ("SELECT * FROM range(0, 5, 2, 2)", vec!["{0}", "{2}", "{4}"]),
            ("SELECT * FROM range(5, 0, -2)", vec!["{1}", "{3}", "{5}"]),
            ("SELECT * FROM range(-3)", vec![]),
            ("SELECT * FROM range(1 + 1, abs(-4))", vec!["{2}", "{3}"]),
            (
                "SELECT * FROM range(9223372036854775806, 9223372036854775807)",
                vec!["{9223372036854775806}"],
            ),
            (
                "SELECT * FROM range(-9223372036854775807, -9223372036854775808, -1)",
                vec!["{-9223372036854775807}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // UNEXPECTED_INPUT_TYPE
            "SELECT * FROM range(NULL)",
            // CAST_INVALID_INPUT
            "SELECT * FROM range('x')",
            // UNEXPECTED_INPUT_TYPE
            "SELECT * FROM range(1, 3, NULL)",
            // FAILED_FUNCTION_CALL
            "SELECT * FROM range(1, 3, 0)",
            // WRONG_NUM_ARGS.WITHOUT_SUGGESTION
            "SELECT * FROM range(1, 3, 1, 1, 1)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
