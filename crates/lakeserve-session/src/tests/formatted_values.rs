//! Values that functions write as text, or make of parts. The expected rows are Spark 4.1.1's.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn check(cases: &[(&str, &str)], refused: &[&str]) -> Result<()> {
    let tables = Tables::new()?;
    for (expression, expected) in cases {
        let sql = format!("SELECT string({expression})");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [*expected], "{sql}");
    }
    for expression in refused {
        let sql = format!("SELECT {expression}");
        assert!(tables.sql(&sql).await.is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn format_string_writes_any_value() -> Result<()> {
    on_server_stack(|| async {
        check(
            &[
                ("format_string('%s %s', 1.50, 1.0E10D)", "1.50 1.0E10"),
                ("printf('%b %b', 'x', CAST(NULL AS INT))", "true false"),
                ("format_string('%d %x', DATE'2020-01-02', 255)", "18263 ff"),
                (
                    "format_string('%s|%5s|%-5s|', 'é', 'é', 'é')",
                    "é|    é|é    |",
                ),
                ("format_string('%d', CAST(NULL AS STRING))", "null"),
                ("format_string('%s', array(1, 2))", "[1,2]"),
                (
                    "format_string('%s', CAST(0.0000001 AS DECIMAL(10, 9)))",
                    "1.00E-7",
                ),
            ],
            // java.util.IllegalFormatConversionException
            &["format_string('%d', 'x')", "format_string('%.1f', 1.55)"],
        )
        .await
    })
}

#[test]
fn make_dt_interval_has_the_range_of_an_interval() -> Result<()> {
    on_server_stack(|| async {
        check(
            &[
                (
                    "make_dt_interval(106751991, 4, 0, 54.775807)
                     = INTERVAL '106751991 04:00:54.775807' DAY TO SECOND",
                    "true",
                ),
                (
                    "make_dt_interval(100000000) = INTERVAL '100000000' DAY",
                    "true",
                ),
            ],
            // INTERVAL_ARITHMETIC_OVERFLOW
            &["make_dt_interval(106751991, 4, 0, 54.775808)"],
        )
        .await
    })
}
