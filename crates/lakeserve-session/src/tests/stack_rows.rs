//! `stack`, whose rows take one type for each column. The expected rows are Spark 4.1.1's.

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
fn columns_have_one_type() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            ("SELECT stack(2, 1, 'a', 2, 'b')", vec!["{1, a}", "{2, b}"]),
            ("SELECT stack(1 + 1, 1, 2, 3, 4)", vec!["{1, 2}", "{3, 4}"]),
            (
                "SELECT stack(CAST(2 AS INT), 1, 2, 3)",
                vec!["{1, 2}", "{3, null}"],
            ),
            (
                "SELECT stack(2, 1, 'a', NULL, 'b')",
                vec!["{1, a}", "{null, b}"],
            ),
            ("SELECT stack(3, 1, 2)", vec!["{1}", "{2}", "{null}"]),
            ("SELECT stack(1, 1, 2, 3) AS (a, b, c)", vec!["{1, 2, 3}"]),
            (
                "SELECT * FROM stack(2, 1, 2, 3) AS t(a, b)",
                vec!["{1, 2}", "{3, null}"],
            ),
            ("SELECT stack(2, NULL, 1)", vec!["{1}", "{null}"]),
            (
                "SELECT typeof(col0) FROM (SELECT stack(2, NULL, 1.50))",
                vec!["{decimal(3,2)}", "{decimal(3,2)}"],
            ),
            (
                "SELECT typeof(col0) FROM (SELECT stack(1, NULL))",
                vec!["{void}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, 'x', 1)",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, 1, 2L)",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, 1, 1.5)",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, DATE '2024-01-01', '2024-01-02')",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, 1, 'a', 'b', 2)",
            // DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE
            "SELECT stack(0, 1, 2)",
            // DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE
            "SELECT stack(-1, 1, 2)",
            // DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE
            "SELECT stack(CAST(NULL AS INT), 1, 2)",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT stack(id, 1, 2) FROM range(2)",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT stack('2', 1, 2)",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT stack(2L, 1, 2)",
            // WRONG_NUM_ARGS.WITHOUT_SUGGESTION
            "SELECT stack(2)",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, array(1), array(2L))",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, array(1), array(NULL))",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, named_struct('a', 1), named_struct('b', 2))",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, INTERVAL '1' DAY, INTERVAL '2' HOUR)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn columns_have_one_type_without_ansi_mode() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, 1, 'a')",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT stack('2', 1, 2)",
            // DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES
            "SELECT stack(2, 1, 2L)",
        ] {
            assert!(rows(&tables, false, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
