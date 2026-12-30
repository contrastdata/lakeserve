//! `try_add`, `try_subtract`, `try_multiply`, `try_divide` and `try_mod` over every kind of
//! operand. The rows are those of Spark 4.1.1.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn check(tables: &Tables, query: &str, expected: &[&str]) -> Result<()> {
    assert_eq!(rows_of(&tables.sql(query).await?)?, expected, "{query}");
    Ok(())
}

/// Numbers keep the type of the operator, and an overflow or a zero divisor is NULL.
#[test]
fn numbers_of_any_type() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables
            .create(
                "n",
                "k INT, b TINYINT, s SMALLINT, l BIGINT, f FLOAT, d DOUBLE, c DECIMAL(10,2), \
                 w DECIMAL(38,0)",
                "parquet",
            )
            .await?;
        tables
            .sql(
                "INSERT INTO n VALUES (1, 127Y, 2S, 5L, 1.5F, 2.25D, 1.25, 7), \
                 (2, 1Y, 0S, 9223372036854775807L, 0F, 0D, 0, \
                  99999999999999999999999999999999999999), \
                 (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
            )
            .await?;
        for (expression, expected) in [
            (
                "typeof(try_add(b, b)), try_add(b, b)",
                ["tinyint|", "tinyint|2", "tinyint|"],
            ),
            (
                "typeof(try_add(b, s)), try_add(b, s)",
                ["smallint|129", "smallint|1", "smallint|"],
            ),
            (
                "typeof(try_multiply(l, 2)), try_multiply(l, 2)",
                ["bigint|10", "bigint|", "bigint|"],
            ),
            (
                "typeof(try_subtract(d, f)), try_subtract(d, f)",
                ["double|0.75", "double|0.0", "double|"],
            ),
            (
                "typeof(try_add(f, f)), try_add(f, f)",
                ["float|3.0", "float|0.0", "float|"],
            ),
            (
                "typeof(try_multiply(d, c)), try_multiply(d, c)",
                ["double|2.8125", "double|0.0", "double|"],
            ),
            (
                "typeof(try_add(c, 1)), try_add(c, 1)",
                ["decimal(11,2)|2.25", "decimal(11,2)|1.00", "decimal(11,2)|"],
            ),
            (
                "typeof(try_add(w, w)), try_add(w, w)",
                ["decimal(38,0)|14", "decimal(38,0)|", "decimal(38,0)|"],
            ),
            (
                "typeof(try_multiply(w, c)), try_multiply(w, c)",
                ["decimal(38,2)|8.75", "decimal(38,2)|0.00", "decimal(38,2)|"],
            ),
            (
                "typeof(try_divide(l, s)), try_divide(l, s)",
                ["double|2.5", "double|", "double|"],
            ),
            (
                "typeof(try_divide(c, c)), try_divide(c, c)",
                [
                    "decimal(23,13)|1.0000000000000",
                    "decimal(23,13)|",
                    "decimal(23,13)|",
                ],
            ),
            (
                "typeof(try_mod(d, d)), try_mod(d, d)",
                ["double|0.0", "double|", "double|"],
            ),
            (
                "typeof(try_mod(c, 2)), try_mod(c, 2)",
                ["decimal(3,2)|1.25", "decimal(3,2)|0.00", "decimal(3,2)|"],
            ),
            (
                "typeof(try_mod(w, l)), try_mod(w, l)",
                [
                    "decimal(20,0)|2",
                    "decimal(20,0)|2306049239400941812",
                    "decimal(20,0)|",
                ],
            ),
        ] {
            check(
                &tables,
                &format!("SELECT {expression} FROM n ORDER BY k"),
                &expected,
            )
            .await?;
        }
        check(
            &tables,
            "SELECT try_mod(-2147483648, -1), try_mod(-7, 3), try_add(1D, NULL), \
             typeof(try_divide(NULL, 1.0)), typeof(try_multiply(1.5F, 2))",
            &["0|-1||double|double"],
        )
        .await?;
        // Without ANSI, a FLOAT and an INT are a FLOAT, and a string is always a DOUBLE.
        let config = PlanConfig {
            ansi_mode: false,
            ..Default::default()
        };
        let query = "SELECT typeof(try_multiply(1.5F, 2)), try_divide(2147483647, 1.5F), \
                     try_add('1.5', 2), try_add(2147483647, 1)";
        assert_eq!(
            rows_of(&tables.sql_with_config(query, config).await?)?,
            ["float|1431655764.6666667|3.5|"]
        );
        // An error in an operand is still an error.
        assert!(
            tables
                .sql("SELECT try_add(CAST('x' AS INT), 1)")
                .await
                .is_err()
        );
        assert!(tables.sql("SELECT try_add(true, 1)").await.is_err());
        Ok(())
    })
}

#[test]
fn strings_dates_and_intervals() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (expressions, expected) in [
            // An integer makes the string a BIGINT, and another number a DOUBLE.
            (
                "try_add('4', 2), try_add('1.5', 2), try_add('1.5', 2D), try_divide('x', 2)",
                "6||3.5|",
            ),
            (
                "try_add(DATE'2024-02-29', 3S), try_add(1, DATE'2024-02-29'), \
                 try_add(DATE'2024-02-29', INTERVAL 1 MONTH), \
                 try_subtract(DATE'2024-02-29', INTERVAL 1 DAY)",
                "2024-03-03|2024-03-01|2024-03-29|2024-02-28",
            ),
            // The time of day in an interval's type makes a TIMESTAMP of a DATE.
            (
                "CAST(try_add(DATE'2024-02-29', INTERVAL 2 HOUR) AS STRING), \
                 try_add(DATE'2024-02-29', make_interval(0, 1, 0, 1, 1))",
                "2024-02-29 02:00:00|",
            ),
            (
                "CAST(try_add(TIMESTAMP'2024-01-31 10:00:00', INTERVAL 1 MONTH) AS STRING), \
                 CAST(try_add(INTERVAL 1 DAY, TIMESTAMP_NTZ'2024-01-31 10:00:00') AS STRING), \
                 try_add(TIMESTAMP'2024-01-31 10:00:00', INTERVAL '106751991' DAY)",
                "2024-02-29 10:00:00|2024-02-01 10:00:00|",
            ),
            (
                "try_add('2024-01-31', INTERVAL 1 DAY), try_add('x', INTERVAL 1 DAY), \
                 CAST(try_subtract(TIMESTAMP'2024-01-31 10:00:00', '2024-01-01') AS STRING)",
                "2024-02-01 00:00:00||INTERVAL '30 10:00:00' DAY TO SECOND",
            ),
            (
                "CAST(try_multiply(INTERVAL 5 DAY, 1.5D) AS STRING), \
                 CAST(try_multiply('2.5', INTERVAL '3' MONTH) AS STRING), \
                 CAST(try_divide(INTERVAL 5 MONTH, 2) AS STRING), \
                 CAST(try_divide(INTERVAL '1 02:03:04' DAY TO SECOND, 2.25) AS STRING)",
                "INTERVAL '7 12:00:00' DAY TO SECOND|INTERVAL '0-8' YEAR TO MONTH|\
                 INTERVAL '0-3' YEAR TO MONTH|INTERVAL '0 11:34:41.777778' DAY TO SECOND",
            ),
            (
                "CAST(try_multiply(make_interval(0, 1, 0, 2, 3), 2.25) AS STRING), \
                 CAST(try_divide(make_interval(0, 1, 0, 2, 3), 3) AS STRING), \
                 try_divide(INTERVAL 5 DAY, 0), try_multiply(INTERVAL '106751991' DAY, 2), \
                 try_multiply(INTERVAL 5 MONTH, CAST('NaN' AS DOUBLE))",
                "2 months 4 days 18 hours 45 minutes|17 hours|||",
            ),
        ] {
            check(&tables, &format!("SELECT {expressions}"), &[expected]).await?;
        }
        Ok(())
    })
}
