//! The types of inline tables' columns, and other places where values of different types meet. The
//! expected rows are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

async fn assert_fails(tables: &Tables, sql: &str, expected: &str) -> Result<()> {
    match rows(tables, sql).await {
        Ok(rows) => Err(format!("{sql} gave {rows:?}").into()),
        Err(error) => {
            assert!(error.to_string().contains(expected), "{error}");
            Ok(())
        }
    }
}

#[test]
fn columns_have_the_common_type_of_their_values() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (values, expected) in [
            (
                "(1.5D), (1.25BD), (NULL)",
                vec!["double|1.5", "double|1.25", "double|"],
            ),
            ("(1.5F), (1.25BD)", vec!["double|1.5", "double|1.25"]),
            (
                "(1), (2L), (3.5BD), (4.5F)",
                vec!["double|1.0", "double|2.0", "double|3.5", "double|4.5"],
            ),
            (
                "(1.25BD), (12345.6BD), (7)",
                vec![
                    "decimal(12,2)|1.25",
                    "decimal(12,2)|12345.60",
                    "decimal(12,2)|7.00",
                ],
            ),
            (
                "(CAST('NaN' AS DOUBLE)), (1), (2.5BD)",
                vec!["double|NaN", "double|1.0", "double|2.5"],
            ),
            (
                "(array(1)), (array(2.5D)), (array(3.25BD)), (array())",
                vec![
                    "array<double>|[1.0]",
                    "array<double>|[2.5]",
                    "array<double>|[3.25]",
                    "array<double>|[]",
                ],
            ),
            (
                "(map('a', 1)), (map('b', 3000000000L)), (map())",
                vec![
                    "map<string,bigint>|{a: 1}",
                    "map<string,bigint>|{b: 3000000000}",
                    "map<string,bigint>|{}",
                ],
            ),
            (
                "(named_struct('a', 1, 'B', 'x')), (named_struct('A', 2L, 'b', NULL))",
                vec![
                    "struct<a:bigint,B:string>|{a: 1, B: x}",
                    "struct<a:bigint,B:string>|{a: 2, B: }",
                ],
            ),
            (
                "(INTERVAL '1' YEAR), (INTERVAL '2' MONTH)",
                vec![
                    "interval year to month|1 years 0 mons",
                    "interval year to month|0 years 2 mons",
                ],
            ),
            ("(NULL), (NULL)", vec!["void|", "void|"]),
        ] {
            let query = format!("SELECT typeof(x), x FROM VALUES {values} AS t(x)");
            assert_eq!(rows(&tables, &query).await?, expected, "{query}");
        }
        for (values, expected) in [
            ("(1), (true)", "INCOMPATIBLE_TYPES_IN_INLINE_TABLE"),
            (
                "(1), (DATE'2024-01-02')",
                "INCOMPATIBLE_TYPES_IN_INLINE_TABLE",
            ),
            (
                "(named_struct('a', 1)), (named_struct('b', 2))",
                "INCOMPATIBLE_TYPES_IN_INLINE_TABLE",
            ),
            (
                "(1), (1, 2)",
                "expected 1 columns but found 2 columns in row 1.",
            ),
        ] {
            assert_fails(
                &tables,
                &format!("SELECT * FROM VALUES {values} AS t(x)"),
                expected,
            )
            .await?;
        }
        rows(
            &tables,
            "CREATE TABLE t (d DOUBLE, n DECIMAL(5, 2), s STRING) USING parquet",
        )
        .await?;
        rows(
            &tables,
            "INSERT INTO t VALUES (1.5D, 2, 'x'), (2.25, 3.125, '7'), (NULL, 4.5D, NULL)",
        )
        .await?;
        assert_eq!(
            rows(&tables, "SELECT * FROM t ORDER BY n").await?,
            ["1.5|2.00|x", "2.25|3.13|7", "|4.50|"]
        );
        Ok(())
    })
}

#[test]
fn dates_are_not_compared_with_numbers() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let dates = "FROM VALUES (DATE'2024-01-02') AS t(d) WHERE d";
        for query in [
            "SELECT 7 = DATE'2024-01-02'".to_string(),
            format!("SELECT * {dates} > 20240101"),
            format!("SELECT * {dates} IN (1, 2)"),
            format!("SELECT * {dates} BETWEEN 1 AND 2"),
        ] {
            assert_fails(&tables, &query, "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES]").await?;
        }
        let query = format!("SELECT * {dates} > '2024-01-01'");
        assert_eq!(rows(&tables, &query).await?, ["2024-01-02"]);

        let legacy = PlanConfig {
            ansi_mode: false,
            ..PlanConfig::default()
        };
        let query = "SELECT true = 1, true = 1.5, false <=> 0, true <> 1L";
        let batches = tables.sql_with_config(query, legacy).await?;
        assert_eq!(rows_of(&batches)?, ["true|false|true|false"]);
        Ok(())
    })
}

#[test]
fn defaults_of_lag_have_the_type_of_its_value() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let lag = |default: &str, values: &str| {
            format!("SELECT lag(x, 1, {default}) OVER (ORDER BY x) FROM VALUES {values} AS t(x)")
        };
        for (default, values, expected) in [
            ("'5'", "(1), (2)", ["5", "1"]),
            ("2.5D", "(1), (2)", ["2", "1"]),
            ("5", "('a'), ('b')", ["5", "a"]),
            ("NULL", "(1), (2)", ["", "1"]),
        ] {
            let query = lag(default, values);
            assert_eq!(rows(&tables, &query).await?, expected, "{query}");
        }
        for default in ["DATE'2024-01-01'", "true"] {
            let query = lag(default, "(1), (2)");
            assert_fails(&tables, &query, "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]").await?;
        }
        let legacy = PlanConfig {
            ansi_mode: false,
            ..PlanConfig::default()
        };
        let batches = tables
            .sql_with_config(&lag("'a'", "(1), (2)"), legacy)
            .await?;
        assert_eq!(rows_of(&batches)?, ["", "1"]);
        Ok(())
    })
}
