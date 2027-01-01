//! Unix time before 1970, and units and values without a meaning. The expected rows are Spark 4.1.1's.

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
fn time_before_1970_rounds_down() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT unix_seconds(t), unix_millis(t), unix_micros(t), CAST(t AS BIGINT) FROM (VALUES (TIMESTAMP '1969-12-31 23:59:59.5'), (TIMESTAMP '1969-12-31 23:59:59.9995'), (TIMESTAMP '1969-12-31 23:59:59.999999'), (TIMESTAMP '1969-12-31 23:59:58'), (TIMESTAMP '0001-01-01 00:00:00.000001'), (TIMESTAMP '1970-01-01 00:00:00.999999'), (TIMESTAMP '2024-05-08 10:11:12.345678'), (TIMESTAMP '9999-12-31 23:59:59.999999'), (NULL)) v(t)",
                vec![
                    "{-1, -1, -1, -1}",
                    "{-1, -1, -500, -1}",
                    "{-1, -500, -500000, -1}",
                    "{-2, -2000, -2000000, -2}",
                    "{-62135596800, -62135596800000, -62135596799999999, -62135596800}",
                    "{0, 999, 999999, 0}",
                    "{1715163072, 1715163072345, 1715163072345678, 1715163072}",
                    "{253402300799, 253402300799999, 253402300799999999, 253402300799}",
                    "{null, null, null, null}",
                ],
            ),
            (
                "SELECT unix_seconds(NULL), unix_millis(NULL), unix_micros(NULL)",
                vec!["{null, null, null}"],
            ),
            (
                "SELECT unix_seconds(TIMESTAMP '1969-12-31 23:59:59.5'), unix_millis(TIMESTAMP '1969-12-31 23:59:59.9995')",
                vec!["{-1, -1}"],
            ),
            (
                "SELECT timestamp_seconds(unix_seconds(TIMESTAMP '1969-12-31 23:59:59.5'))",
                vec!["{1969-12-31 23:59:59}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn an_unknown_unit_truncates_to_null() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT date_trunc('decade', TIMESTAMP '2024-05-08 10:11:12'), date_trunc('', TIMESTAMP '2024-05-08 10:11:12')",
                vec!["{null, null}"],
            ),
            (
                "SELECT date_trunc(NULL, TIMESTAMP '2024-05-08 10:11:12')",
                vec!["{null}"],
            ),
            (
                "SELECT date_trunc(concat('no', 'pe'), DATE '2024-05-08')",
                vec!["{null}"],
            ),
            (
                "SELECT date_trunc('nope', NULL), date_trunc('day', NULL)",
                vec!["{null, null}"],
            ),
            (
                "SELECT date_trunc('nope', t) FROM VALUES (TIMESTAMP '2024-05-08 10:11:12'), (NULL) v(t)",
                vec!["{null}", "{null}"],
            ),
            (
                "SELECT date_trunc(u, TIMESTAMP '2024-05-08 10:11:12') FROM VALUES ('day'), ('nope'), (NULL), ('Month') v(u)",
                vec![
                    "{2024-05-01 00:00:00}",
                    "{2024-05-08 00:00:00}",
                    "{null}",
                    "{null}",
                ],
            ),
            (
                "SELECT date_trunc('MON', TIMESTAMP '2024-05-08 10:11:12.345678'), date_trunc('microsecond', TIMESTAMP '2024-05-08 10:11:12.345678')",
                vec!["{2024-05-01 00:00:00, 2024-05-08 10:11:12.345678}"],
            ),
            (
                "SELECT typeof(date_trunc('nope', TIMESTAMP '2024-05-08 10:11:12'))",
                vec!["{timestamp}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn the_time_of_null_is_null() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT hour(NULL), minute(NULL), second(NULL), year(NULL), day(NULL), month(NULL), quarter(NULL), dayofyear(NULL), dayofweek(NULL), weekday(NULL), dayofmonth(NULL)",
                vec!["{null, null, null, null, null, null, null, null, null, null, null}"],
            ),
            (
                "SELECT hour(t), minute(t), second(t) FROM VALUES (TIMESTAMP '1969-12-31 23:58:59.5'), (NULL) v(t)",
                vec!["{23, 58, 59}", "{null, null, null}"],
            ),
            (
                "SELECT hour('2024-05-08 10:11:12'), second('2024-05-08 10:11:12')",
                vec!["{10, 12}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
