//! Casts of what arrays, maps and structs hold, between numbers and timestamps or intervals too. The expected rows are Spark 4.1.1's.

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
fn nested_values_convert_as_other_values_do() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT CAST(array(1, 1700000000) AS ARRAY<TIMESTAMP>), CAST(array(1.5D) AS ARRAY<TIMESTAMP>)",
                vec!["{[1970-01-01 00:00:01, 2023-11-14 22:13:20], [1970-01-01 00:00:01.5]}"],
            ),
            (
                "SELECT CAST(array(TIMESTAMP '2024-01-01 00:00:00') AS ARRAY<BIGINT>), CAST(array(TIMESTAMP '1970-01-01 00:00:01.5') AS ARRAY<DOUBLE>)",
                vec!["{[1704067200], [1.5]}"],
            ),
            (
                "SELECT CAST(named_struct('t', 5) AS STRUCT<t: TIMESTAMP>), CAST(map('a', 60) AS MAP<STRING, TIMESTAMP>)",
                vec!["{{1970-01-01 00:00:05}, {a -> 1970-01-01 00:01:00}}"],
            ),
            (
                "SELECT CAST(map('1', 1) AS MAP<INT, STRING>), CAST(named_struct('a', '1', 'b', 2.5) AS STRUCT<x: INT, y: STRING>)",
                vec!["{{1 -> 1}, {1, 2.5}}"],
            ),
            (
                "SELECT CAST(array(1.9, NULL, -1.9) AS ARRAY<INT>), CAST(array('1', ' 2 ') AS ARRAY<INT>), CAST(array('t', 'no') AS ARRAY<BOOLEAN>)",
                vec!["{[1, null, -1], [1, 2], [true, false]}"],
            ),
            (
                "SELECT CAST(array(array('1'), array(), NULL) AS ARRAY<ARRAY<DECIMAL(5, 2)>>)",
                vec!["{[[1.00], [], null]}"],
            ),
            (
                "SELECT CAST(array(1.5BD, 2BD) AS ARRAY<STRING>), CAST(array(1D, 1e10D) AS ARRAY<STRING>), CAST(array(DATE '2024-01-01') AS ARRAY<TIMESTAMP>)",
                vec!["{[1.5, 2.0], [1.0, 1.0E10], [2024-01-01 00:00:00]}"],
            ),
            (
                "SELECT try_cast(array('1', 'x') AS ARRAY<INT>), try_cast(named_struct('a', 'x') AS STRUCT<a: DATE>)",
                vec!["{[1, null], {null}}"],
            ),
            (
                "SELECT try_cast(array(1e20D, 1.5D) AS ARRAY<TIMESTAMP>), try_cast(1e20D AS TIMESTAMP), unix_micros(CAST(9223372036854775807 AS TIMESTAMP))",
                vec!["{[null, 1970-01-01 00:00:01.5], null, 9223372036854775807}"],
            ),
            (
                "SELECT CAST(map(named_struct('a', 1), named_struct('b', 2)) AS MAP<STRUCT<x: BIGINT>, STRUCT<y: STRING>>), CAST(map('a', array(1.5D)) AS MAP<STRING, ARRAY<TIMESTAMP>>)",
                vec!["{{{1} -> {2}}, {a -> [1970-01-01 00:00:01.5]}}"],
            ),
            (
                "SELECT CAST(array(TIMESTAMP '2024-07-01 12:00:00') AS ARRAY<TIMESTAMP_NTZ>), CAST(array(TIMESTAMP_NTZ '2024-07-01 12:00:00') AS ARRAY<TIMESTAMP>)",
                vec!["{[2024-07-01 12:00:00], [2024-07-01 12:00:00]}"],
            ),
            (
                "SELECT typeof(CAST(array(1) AS ARRAY<INTERVAL DAY>)), typeof(CAST(NULL AS STRUCT<a: ARRAY<TIMESTAMP_NTZ>>))",
                vec!["{array<interval day>, struct<a:array<timestamp_ntz>>}"],
            ),
            (
                "SELECT CAST(a AS ARRAY<BIGINT>) FROM VALUES (array(1)), (array(NULL)), (NULL) t(a)",
                vec!["{[1]}", "{[null]}", "{null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn numbers_and_strings_convert_to_intervals() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT string(CAST('3' AS INTERVAL DAY)), string(CAST(2 AS INTERVAL HOUR)), string(CAST('1 2:3:4.5' AS INTERVAL DAY TO SECOND))",
                vec![
                    "{INTERVAL '3' DAY, INTERVAL '02' HOUR, INTERVAL '1 02:03:04.5' DAY TO SECOND}",
                ],
            ),
            (
                "SELECT string(CAST('1-2' AS INTERVAL YEAR TO MONTH)), string(CAST(-5 AS INTERVAL MONTH)), string(CAST(1.5 AS INTERVAL SECOND))",
                vec!["{INTERVAL '1-2' YEAR TO MONTH, INTERVAL '-5' MONTH, INTERVAL '01.5' SECOND}"],
            ),
            (
                "SELECT CAST(INTERVAL '26' HOUR AS INT), CAST(INTERVAL '3' DAY AS BIGINT)",
                vec!["{26, 3}"],
            ),
            (
                "SELECT typeof(CAST('3' AS INTERVAL DAY)), typeof(CAST(1 AS INTERVAL YEAR))",
                vec!["{interval day, interval year}"],
            ),
            (
                "SELECT try_cast('x' AS INTERVAL DAY), try_cast(100000000000 AS INTERVAL YEAR)",
                vec!["{null, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn some_casts_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION
            "SELECT CAST(array(1) AS INT)",
            // DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION
            "SELECT CAST(1 AS ARRAY<INT>)",
            // DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION
            "SELECT CAST(array(DATE '2024-01-01') AS ARRAY<INT>)",
            // DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION
            "SELECT CAST(array(1) AS ARRAY<DATE>)",
            // DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION
            "SELECT CAST(named_struct('a', 1) AS STRUCT<a: INT, b: INT>)",
            // CAST_INVALID_INPUT
            "SELECT CAST(array('x') AS ARRAY<INT>)",
            // CAST_OVERFLOW
            "SELECT CAST(array(3000000000) AS ARRAY<INT>)",
            // CAST_OVERFLOW
            "SELECT CAST(1e20D AS TIMESTAMP)",
            // CAST_OVERFLOW
            "SELECT CAST(array(-1e20D) AS ARRAY<TIMESTAMP>)",
            // INVALID_INTERVAL_FORMAT.UNMATCHED_FORMAT_STRING_WITH_NOTICE
            "SELECT CAST('x' AS INTERVAL DAY)",
            // CAST_OVERFLOW
            "SELECT CAST(100000000000 AS INTERVAL YEAR)",
            // DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION
            "SELECT CAST(map('a', 1) AS STRUCT<a: INT>)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn without_ansi_mode_a_value_that_does_not_convert_is_null() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT CAST(array('x', '1') AS ARRAY<INT>), CAST(array(300) AS ARRAY<TINYINT>), CAST(array(true) AS ARRAY<TIMESTAMP>)",
                vec!["{[null, 1], [44], [1970-01-01 00:00:00.000001]}"],
            ),
            (
                "SELECT CAST(named_struct('a', 'x') AS STRUCT<a: DATE>), CAST(map('a', 'x') AS MAP<STRING, INT>)",
                vec!["{{null}, {a -> null}}"],
            ),
            (
                "SELECT unix_micros(CAST(array(1e20D) AS ARRAY<TIMESTAMP>)[0]), unix_micros(CAST(-1e20D AS TIMESTAMP))",
                vec!["{9223372036854775807, -9223372036854775808}"],
            ),
        ] {
            assert_eq!(rows(&tables, false, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
