//! Strings that write a number in hexadecimal digits. The expected rows are Spark 4.1.1's.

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
fn hexadecimal_numbers() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            ("SELECT CAST('0x1.8p1' AS DOUBLE)", vec!["{3.0}"]),
            ("SELECT CAST('0x1p3' AS FLOAT)", vec!["{8.0}"]),
            ("SELECT CAST('-0X1.8P-1' AS DOUBLE)", vec!["{-0.75}"]),
            ("SELECT CAST('0x1p1d' AS DOUBLE)", vec!["{2.0}"]),
            ("SELECT CAST('0x.8p0' AS DOUBLE)", vec!["{0.5}"]),
            ("SELECT CAST('0x1.p0' AS DOUBLE)", vec!["{1.0}"]),
            ("SELECT CAST('0x1p2000' AS DOUBLE)", vec!["{Infinity}"]),
            ("SELECT CAST('0x1p-1080' AS DOUBLE)", vec!["{0.0}"]),
            (
                "SELECT CAST('0x1.0000000000000800001p0' AS DOUBLE) = 1.0000000000000002D",
                vec!["{true}"],
            ),
            ("SELECT CAST('0x1.000001p0' AS FLOAT)", vec!["{1.0}"]),
            ("SELECT CAST(' 0x1p1 ' AS DOUBLE)", vec!["{2.0}"]),
            (
                "SELECT CAST('1d' AS DOUBLE), CAST('1.5F' AS FLOAT), CAST('1e3D' AS DOUBLE)",
                vec!["{1.0, 1.5, 1000.0}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // CAST_INVALID_INPUT
            "SELECT CAST('0x10' AS DOUBLE)",
            // CAST_INVALID_INPUT
            "SELECT CAST('0xp1' AS DOUBLE)",
            // CAST_INVALID_INPUT
            "SELECT CAST('0x1p1' AS INT)",
            // CAST_INVALID_INPUT
            "SELECT CAST('0x1p1' AS DECIMAL(5, 1))",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
