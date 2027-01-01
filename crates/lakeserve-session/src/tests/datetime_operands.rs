//! Arithmetic of dates, times and intervals with strings and NULL. The expected rows are Spark 4.1.1's.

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
fn null_operands() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT DATE '2024-03-10' + NULL AS r, typeof(DATE '2024-03-10' + NULL) AS t",
                vec!["{null, timestamp}"],
            ),
            (
                "SELECT DATE '2024-03-10' - NULL AS r, typeof(DATE '2024-03-10' - NULL) AS t",
                vec!["{null, interval day}"],
            ),
            (
                "SELECT TIMESTAMP '2024-03-10 01:02:03' + NULL AS r, typeof(TIMESTAMP '2024-03-10 01:02:03' + NULL) AS t",
                vec!["{null, timestamp}"],
            ),
            (
                "SELECT TIMESTAMP '2024-03-10 01:02:03' - NULL AS r, typeof(TIMESTAMP '2024-03-10 01:02:03' - NULL) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT TIMESTAMP_NTZ '2024-03-10 01:02:03' + NULL AS r, typeof(TIMESTAMP_NTZ '2024-03-10 01:02:03' + NULL) AS t",
                vec!["{null, timestamp_ntz}"],
            ),
            (
                "SELECT TIMESTAMP_NTZ '2024-03-10 01:02:03' - NULL AS r, typeof(TIMESTAMP_NTZ '2024-03-10 01:02:03' - NULL) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT TIME '12:30:00' + NULL AS r, typeof(TIME '12:30:00' + NULL) AS t",
                vec!["{null, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' - NULL AS r, typeof(TIME '12:30:00' - NULL) AS t",
                vec!["{null, interval hour to second}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH + NULL AS r, typeof(INTERVAL '2-1' YEAR TO MONTH + NULL) AS t",
                vec!["{null, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH - NULL AS r, typeof(INTERVAL '2-1' YEAR TO MONTH - NULL) AS t",
                vec!["{null, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND + NULL AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND + NULL) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND - NULL AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND - NULL) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '3' DAY + NULL AS r, typeof(INTERVAL '3' DAY + NULL) AS t",
                vec!["{null, interval day}"],
            ),
            (
                "SELECT INTERVAL '3' DAY - NULL AS r, typeof(INTERVAL '3' DAY - NULL) AS t",
                vec!["{null, interval day}"],
            ),
            (
                "SELECT NULL + DATE '2024-03-10' AS r, typeof(NULL + DATE '2024-03-10') AS t",
                vec!["{null, timestamp}"],
            ),
            (
                "SELECT NULL - DATE '2024-03-10' AS r, typeof(NULL - DATE '2024-03-10') AS t",
                vec!["{null, interval day}"],
            ),
            (
                "SELECT NULL + TIMESTAMP '2024-03-10 01:02:03' AS r, typeof(NULL + TIMESTAMP '2024-03-10 01:02:03') AS t",
                vec!["{null, timestamp}"],
            ),
            (
                "SELECT NULL - TIMESTAMP '2024-03-10 01:02:03' AS r, typeof(NULL - TIMESTAMP '2024-03-10 01:02:03') AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT NULL + TIMESTAMP_NTZ '2024-03-10 01:02:03' AS r, typeof(NULL + TIMESTAMP_NTZ '2024-03-10 01:02:03') AS t",
                vec!["{null, timestamp_ntz}"],
            ),
            (
                "SELECT NULL - TIMESTAMP_NTZ '2024-03-10 01:02:03' AS r, typeof(NULL - TIMESTAMP_NTZ '2024-03-10 01:02:03') AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT NULL + TIME '12:30:00' AS r, typeof(NULL + TIME '12:30:00') AS t",
                vec!["{null, time(6)}"],
            ),
            (
                "SELECT NULL - TIME '12:30:00' AS r, typeof(NULL - TIME '12:30:00') AS t",
                vec!["{null, interval hour to second}"],
            ),
            (
                "SELECT NULL + INTERVAL '2-1' YEAR TO MONTH AS r, typeof(NULL + INTERVAL '2-1' YEAR TO MONTH) AS t",
                vec!["{null, interval year to month}"],
            ),
            (
                "SELECT NULL - INTERVAL '2-1' YEAR TO MONTH AS r, typeof(NULL - INTERVAL '2-1' YEAR TO MONTH) AS t",
                vec!["{null, interval year to month}"],
            ),
            (
                "SELECT NULL + INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof(NULL + INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT NULL - INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof(NULL - INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT NULL + INTERVAL '3' DAY AS r, typeof(NULL + INTERVAL '3' DAY) AS t",
                vec!["{null, interval day}"],
            ),
            (
                "SELECT NULL - INTERVAL '3' DAY AS r, typeof(NULL - INTERVAL '3' DAY) AS t",
                vec!["{null, interval day}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * NULL AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * NULL) AS t",
                vec!["{null, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / NULL AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / NULL) AS t",
                vec!["{null, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * NULL AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * NULL) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / NULL AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / NULL) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT NULL * INTERVAL '2-1' YEAR TO MONTH AS r, typeof(NULL * INTERVAL '2-1' YEAR TO MONTH) AS t",
                vec!["{null, interval year to month}"],
            ),
            (
                "SELECT NULL * INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof(NULL * INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{null, interval day to second}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn string_operands() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT '2024-03-11' - DATE '2024-03-10' AS r, typeof('2024-03-11' - DATE '2024-03-10') AS t",
                vec!["{INTERVAL '1' DAY, interval day}"],
            ),
            (
                "SELECT '2024-03-11' - TIMESTAMP '2024-03-10 01:02:03' AS r, typeof('2024-03-11' - TIMESTAMP '2024-03-10 01:02:03') AS t",
                vec!["{INTERVAL '0 22:57:57' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT '2024-03-11' - TIMESTAMP_NTZ '2024-03-10 01:02:03' AS r, typeof('2024-03-11' - TIMESTAMP_NTZ '2024-03-10 01:02:03') AS t",
                vec!["{INTERVAL '0 22:57:57' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT DATE '2024-03-10' - '2024-03-09' AS r, typeof(DATE '2024-03-10' - '2024-03-09') AS t",
                vec!["{INTERVAL '1' DAY, interval day}"],
            ),
            (
                "SELECT TIMESTAMP '2024-03-10 01:02:03' - '2024-03-09' AS r, typeof(TIMESTAMP '2024-03-10 01:02:03' - '2024-03-09') AS t",
                vec!["{INTERVAL '1 01:02:03' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT TIMESTAMP_NTZ '2024-03-10 01:02:03' - '2024-03-09' AS r, typeof(TIMESTAMP_NTZ '2024-03-10 01:02:03' - '2024-03-09') AS t",
                vec!["{INTERVAL '1 01:02:03' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT '12:31:00.5' - TIME '12:30:00' AS r, typeof('12:31:00.5' - TIME '12:30:00') AS t",
                vec!["{INTERVAL '00:01:00.5' HOUR TO SECOND, interval hour to second}"],
            ),
            (
                "SELECT TIME '12:30:00' - '12:29:00' AS r, typeof(TIME '12:30:00' - '12:29:00') AS t",
                vec!["{INTERVAL '00:01:00' HOUR TO SECOND, interval hour to second}"],
            ),
            (
                "SELECT '2024-03-11 04:05:06' + INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof('2024-03-11 04:05:06' + INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{2024-03-12 06:08:10, string}"],
            ),
            (
                "SELECT '2024-03-11 04:05:06' - INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof('2024-03-11 04:05:06' - INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{2024-03-10 02:02:02, string}"],
            ),
            (
                "SELECT '2024-03-11 04:05:06' + INTERVAL '3' DAY AS r, typeof('2024-03-11 04:05:06' + INTERVAL '3' DAY) AS t",
                vec!["{2024-03-14 04:05:06, string}"],
            ),
            (
                "SELECT '2024-03-11 04:05:06' - INTERVAL '3' DAY AS r, typeof('2024-03-11 04:05:06' - INTERVAL '3' DAY) AS t",
                vec!["{2024-03-08 04:05:06, string}"],
            ),
            (
                "SELECT '2024-03-11 04:05:06' + INTERVAL '6' HOUR AS r, typeof('2024-03-11 04:05:06' + INTERVAL '6' HOUR) AS t",
                vec!["{2024-03-11 10:05:06, string}"],
            ),
            (
                "SELECT '2024-03-11 04:05:06' - INTERVAL '6' HOUR AS r, typeof('2024-03-11 04:05:06' - INTERVAL '6' HOUR) AS t",
                vec!["{2024-03-10 22:05:06, string}"],
            ),
            (
                "SELECT INTERVAL '3' DAY + '2024-03-11' AS r, typeof(INTERVAL '3' DAY + '2024-03-11') AS t",
                vec!["{2024-03-14 00:00:00, string}"],
            ),
            (
                "SELECT s - INTERVAL '2' DAY, s + INTERVAL '2' HOUR, INTERVAL '2' HOUR + s, s - d, d - s, s - t, t - s FROM VALUES ('2024-01-05', DATE '2024-01-01', TIMESTAMP '2024-01-02 03:04:05'), (NULL, DATE '2024-01-01', NULL) AS v(s, d, t)",
                vec![
                    "{2024-01-03 00:00:00, 2024-01-05 02:00:00, 2024-01-05 02:00:00, INTERVAL '4' DAY, INTERVAL '-4' DAY, INTERVAL '2 20:55:55' DAY TO SECOND, INTERVAL '-2 20:55:55' DAY TO SECOND}",
                    "{null, null, null, null, null, null, null}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
            "SELECT '2024-03-11' + INTERVAL '2-1' YEAR TO MONTH AS r, typeof('2024-03-11' + INTERVAL '2-1' YEAR TO MONTH) AS t",
            // DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
            "SELECT '2024-03-11' - INTERVAL '2-1' YEAR TO MONTH AS r, typeof('2024-03-11' - INTERVAL '2-1' YEAR TO MONTH) AS t",
            // DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
            "SELECT INTERVAL '2-1' YEAR TO MONTH + '2024-03-11' AS r, typeof(INTERVAL '2-1' YEAR TO MONTH + '2024-03-11') AS t",
            // CAST_INVALID_INPUT
            "SELECT 'x' - DATE '2024-01-01'",
            // CAST_INVALID_INPUT
            "SELECT 'x' - INTERVAL '2' DAY",
            // CAST_INVALID_INPUT
            "SELECT 'x' - TIME '01:00:00'",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn string_operands_without_ansi() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT '2024-03-11' - DATE '2024-03-10' AS r, typeof('2024-03-11' - DATE '2024-03-10') AS t",
                vec!["{INTERVAL '1' DAY, interval day}"],
            ),
            (
                "SELECT '2024-03-11 04:05:06' - INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof('2024-03-11 04:05:06' - INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{2024-03-10 02:02:02, string}"],
            ),
            (
                "SELECT 'x' - DATE '2024-03-10' AS r, typeof('x' - DATE '2024-03-10') AS t",
                vec!["{null, interval day}"],
            ),
            (
                "SELECT 'x' - INTERVAL '3' DAY AS r, typeof('x' - INTERVAL '3' DAY) AS t",
                vec!["{null, string}"],
            ),
            (
                "SELECT 'x' + INTERVAL '3' DAY AS r, typeof('x' + INTERVAL '3' DAY) AS t",
                vec!["{null, string}"],
            ),
            (
                "SELECT INTERVAL '2' YEAR * '2' AS r, typeof(INTERVAL '2' YEAR * '2') AS t",
                vec!["{INTERVAL '4-0' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2' YEAR / 'a' AS r, typeof(INTERVAL '2' YEAR / 'a') AS t",
                vec!["{null, interval year to month}"],
            ),
            (
                "SELECT 'a' * INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof('a' * INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{null, interval day to second}"],
            ),
            (
                "SELECT NULL - DATE '2024-03-10' AS r, typeof(NULL - DATE '2024-03-10') AS t",
                vec!["{null, interval day}"],
            ),
        ] {
            assert_eq!(rows(&tables, false, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
            "SELECT '12:31:00.5' - TIME '12:30:00' AS r, typeof('12:31:00.5' - TIME '12:30:00') AS t",
            // DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
            "SELECT TIME '12:30:00' - 'x' AS r, typeof(TIME '12:30:00' - 'x') AS t",
        ] {
            assert!(rows(&tables, false, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn times_and_intervals() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT TIME '12:30:00' + INTERVAL '6' HOUR AS r, typeof(TIME '12:30:00' + INTERVAL '6' HOUR) AS t",
                vec!["{18:30:00, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' - INTERVAL '6' HOUR AS r, typeof(TIME '12:30:00' - INTERVAL '6' HOUR) AS t",
                vec!["{06:30:00, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' + INTERVAL '10' SECOND AS r, typeof(TIME '12:30:00' + INTERVAL '10' SECOND) AS t",
                vec!["{12:30:10, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' - INTERVAL '10' SECOND AS r, typeof(TIME '12:30:00' - INTERVAL '10' SECOND) AS t",
                vec!["{12:29:50, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' + INTERVAL '01:02' HOUR TO MINUTE AS r, typeof(TIME '12:30:00' + INTERVAL '01:02' HOUR TO MINUTE) AS t",
                vec!["{13:32:00, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' - INTERVAL '01:02' HOUR TO MINUTE AS r, typeof(TIME '12:30:00' - INTERVAL '01:02' HOUR TO MINUTE) AS t",
                vec!["{11:28:00, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' + INTERVAL '00:00:01.5' HOUR TO SECOND AS r, typeof(TIME '12:30:00' + INTERVAL '00:00:01.5' HOUR TO SECOND) AS t",
                vec!["{12:30:01.5, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' - INTERVAL '00:00:01.5' HOUR TO SECOND AS r, typeof(TIME '12:30:00' - INTERVAL '00:00:01.5' HOUR TO SECOND) AS t",
                vec!["{12:29:58.5, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' + INTERVAL '5' MINUTE AS r, typeof(TIME '12:30:00' + INTERVAL '5' MINUTE) AS t",
                vec!["{12:35:00, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' - INTERVAL '5' MINUTE AS r, typeof(TIME '12:30:00' - INTERVAL '5' MINUTE) AS t",
                vec!["{12:25:00, time(6)}"],
            ),
            (
                "SELECT INTERVAL '6' HOUR + TIME '12:30:00' AS r, typeof(INTERVAL '6' HOUR + TIME '12:30:00') AS t",
                vec!["{18:30:00, time(6)}"],
            ),
            (
                "SELECT TIME '12:30:00' - TIME '12:00:00.25' AS r, typeof(TIME '12:30:00' - TIME '12:00:00.25') AS t",
                vec!["{INTERVAL '00:29:59.75' HOUR TO SECOND, interval hour to second}"],
            ),
            (
                "SELECT CAST('08:30' AS TIME(0)) + INTERVAL '6' HOUR AS r, typeof(CAST('08:30' AS TIME(0)) + INTERVAL '6' HOUR) AS t",
                vec!["{14:30:00, time(0)}"],
            ),
            (
                "SELECT CAST('08:30' AS TIME(3)) - CAST('08:00' AS TIME(0)) AS r, typeof(CAST('08:30' AS TIME(3)) - CAST('08:00' AS TIME(0))) AS t",
                vec!["{INTERVAL '00:30:00' HOUR TO SECOND, interval hour to second}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATETIME_OVERFLOW
            "SELECT TIME '12:30:00' + INTERVAL '12' HOUR",
            // DATETIME_OVERFLOW
            "SELECT TIME '12:30:00' - INTERVAL '13' HOUR",
            // DATETIME_OVERFLOW
            "SELECT TIME '12:30:00' + INTERVAL '3' DAY",
            // DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
            "SELECT TIME '12:30:00' + INTERVAL '2-1' YEAR TO MONTH",
            // DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
            "SELECT TIME '12:30:00' + 1",
            // DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE
            "SELECT TIME '12:30:00' + TIME '12:30:00'",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn scaled_intervals() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * 2 AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * 2) AS t",
                vec!["{INTERVAL '4-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * 1.5 AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * 1.5) AS t",
                vec!["{INTERVAL '3-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * 2.5D AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * 2.5D) AS t",
                vec!["{INTERVAL '5-3' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * '2' AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * '2') AS t",
                vec!["{INTERVAL '4-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * '1.5' AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * '1.5') AS t",
                vec!["{INTERVAL '3-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * 2S AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * 2S) AS t",
                vec!["{INTERVAL '4-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * CAST(1.5 AS FLOAT) AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * CAST(1.5 AS FLOAT)) AS t",
                vec!["{INTERVAL '3-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH * 3L AS r, typeof(INTERVAL '2-1' YEAR TO MONTH * 3L) AS t",
                vec!["{INTERVAL '6-3' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / 2 AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / 2) AS t",
                vec!["{INTERVAL '1-1' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / 1.5 AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / 1.5) AS t",
                vec!["{INTERVAL '1-5' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / 2.5D AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / 2.5D) AS t",
                vec!["{INTERVAL '0-10' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / '2' AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / '2') AS t",
                vec!["{INTERVAL '1-1' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / '1.5' AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / '1.5') AS t",
                vec!["{INTERVAL '1-5' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / 2S AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / 2S) AS t",
                vec!["{INTERVAL '1-1' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / CAST(1.5 AS FLOAT) AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / CAST(1.5 AS FLOAT)) AS t",
                vec!["{INTERVAL '1-5' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '2-1' YEAR TO MONTH / 3L AS r, typeof(INTERVAL '2-1' YEAR TO MONTH / 3L) AS t",
                vec!["{INTERVAL '0-8' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * 2 AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * 2) AS t",
                vec!["{INTERVAL '2 04:06:08' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * 1.5 AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * 1.5) AS t",
                vec!["{INTERVAL '1 15:04:36' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * 2.5D AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * 2.5D) AS t",
                vec!["{INTERVAL '2 17:07:40' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * '2' AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * '2') AS t",
                vec!["{INTERVAL '2 04:06:08' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * '1.5' AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * '1.5') AS t",
                vec!["{INTERVAL '1 15:04:36' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * 2S AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * 2S) AS t",
                vec!["{INTERVAL '2 04:06:08' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * CAST(1.5 AS FLOAT) AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * CAST(1.5 AS FLOAT)) AS t",
                vec!["{INTERVAL '1 15:04:36' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND * 3L AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND * 3L) AS t",
                vec!["{INTERVAL '3 06:09:12' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / 2 AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / 2) AS t",
                vec!["{INTERVAL '0 13:01:32' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / 1.5 AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / 1.5) AS t",
                vec!["{INTERVAL '0 17:22:02.666667' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / 2.5D AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / 2.5D) AS t",
                vec!["{INTERVAL '0 10:25:13.6' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / '2' AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / '2') AS t",
                vec!["{INTERVAL '0 13:01:32' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / '1.5' AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / '1.5') AS t",
                vec!["{INTERVAL '0 17:22:02.666667' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / 2S AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / 2S) AS t",
                vec!["{INTERVAL '0 13:01:32' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / CAST(1.5 AS FLOAT) AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / CAST(1.5 AS FLOAT)) AS t",
                vec!["{INTERVAL '0 17:22:02.666667' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / 3L AS r, typeof(INTERVAL '1 02:03:04' DAY TO SECOND / 3L) AS t",
                vec!["{INTERVAL '0 08:41:01.333333' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT '2' * INTERVAL '2-1' YEAR TO MONTH AS r, typeof('2' * INTERVAL '2-1' YEAR TO MONTH) AS t",
                vec!["{INTERVAL '4-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT 1.5 * INTERVAL '2-1' YEAR TO MONTH AS r, typeof(1.5 * INTERVAL '2-1' YEAR TO MONTH) AS t",
                vec!["{INTERVAL '3-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT 2 * INTERVAL '2-1' YEAR TO MONTH AS r, typeof(2 * INTERVAL '2-1' YEAR TO MONTH) AS t",
                vec!["{INTERVAL '4-2' YEAR TO MONTH, interval year to month}"],
            ),
            (
                "SELECT '2' * INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof('2' * INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{INTERVAL '2 04:06:08' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT 1.5 * INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof(1.5 * INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{INTERVAL '1 15:04:36' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT 2 * INTERVAL '1 02:03:04' DAY TO SECOND AS r, typeof(2 * INTERVAL '1 02:03:04' DAY TO SECOND) AS t",
                vec!["{INTERVAL '2 04:06:08' DAY TO SECOND, interval day to second}"],
            ),
            (
                "SELECT i * n, i / n, n * i FROM VALUES (INTERVAL '10' DAY, 3), (INTERVAL '1' DAY, NULL), (NULL, 2) AS v(i, n)",
                vec![
                    "{INTERVAL '30 00:00:00' DAY TO SECOND, INTERVAL '3 08:00:00' DAY TO SECOND, INTERVAL '30 00:00:00' DAY TO SECOND}",
                    "{null, null, null}",
                    "{null, null, null}",
                ],
            ),
            (
                "SELECT i * n, i / n, n * i FROM VALUES (INTERVAL '10' MONTH, 3.5), (INTERVAL '1' MONTH, NULL), (NULL, 2) AS v(i, n)",
                vec![
                    "{INTERVAL '2-11' YEAR TO MONTH, INTERVAL '0-3' YEAR TO MONTH, INTERVAL '2-11' YEAR TO MONTH}",
                    "{null, null, null}",
                    "{null, null, null}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // CAST_INVALID_INPUT
            "SELECT INTERVAL '2-1' YEAR TO MONTH * 'a'",
            // INTERVAL_DIVIDED_BY_ZERO
            "SELECT INTERVAL '1 02:03:04' DAY TO SECOND / 0",
            // INTERVAL_DIVIDED_BY_ZERO
            "SELECT INTERVAL '2-1' YEAR TO MONTH / 0.0",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT INTERVAL '2-1' YEAR TO MONTH * INTERVAL '2-1' YEAR TO MONTH",
            // DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES
            "SELECT 2 / INTERVAL '2-1' YEAR TO MONTH",
            // INTERVAL_DIVIDED_BY_ZERO
            "SELECT i / 0 FROM VALUES (INTERVAL '10' MONTH) AS v(i)",
            // INTERVAL_DIVIDED_BY_ZERO
            "SELECT i / z FROM VALUES (INTERVAL '10' DAY, 0) AS v(i, z)",
            // integer overflow
            "SELECT INTERVAL '178956970' YEAR * 2",
            // long overflow
            "SELECT INTERVAL '106751991' DAY * 2",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
