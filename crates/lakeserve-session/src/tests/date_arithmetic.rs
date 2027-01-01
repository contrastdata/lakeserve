//! Days, months and years added to dates from integer columns.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

const ROWS: &str = "FROM VALUES \
    (DATE '2016-07-30', CAST(1 AS TINYINT), CAST(-3 AS SMALLINT), 366, CAST(-40000 AS BIGINT)), \
    (DATE '2000-01-31', CAST(-128 AS TINYINT), CAST(32767 AS SMALLINT), -1, CAST(1 AS BIGINT)), \
    (DATE '1969-12-31', NULL, NULL, NULL, NULL), \
    (NULL, CAST(1 AS TINYINT), CAST(1 AS SMALLINT), 1, CAST(1 AS BIGINT)) \
    AS t(d, b, s, i, l)";

/// The rows of `select` over [`ROWS`], and the plan that makes them.
async fn rows_and_plan(tables: &Tables, select: &str) -> Result<(Vec<String>, String)> {
    let sql = format!("{select} {ROWS}");
    let rows = rows_of(&tables.sql(&sql).await?)?;
    let plan = tables
        .dataframe(&sql, Default::default())
        .await?
        .into_optimized_plan()?
        .display_indent()
        .to_string();
    Ok((rows, plan))
}

#[tokio::test]
async fn a_count_of_days_from_a_column_is_added_without_text() -> Result<()> {
    let tables = Tables::new()?;
    let (rows, plan) = rows_and_plan(
        &tables,
        "SELECT date_add(d, b), date_add(d, s), date_add(d, i), date_add(d, l), \
         date_sub(d, s), add_days(d, i) AS a, date_add(CAST(d AS STRING), i) AS c, \
         date_add(CAST(d AS TIMESTAMP), b) AS e",
    )
    .await?;
    assert_eq!(
        rows,
        [
            "2016-07-31|2016-07-27|2017-07-31|1907-01-24|2016-08-02|2017-07-31|2017-07-31|2016-07-31",
            "1999-09-25|2089-10-17|2000-01-30|2000-02-01|1910-05-16|2000-01-30|2000-01-30|1999-09-25",
            "|||||||",
            "|||||||",
        ]
    );
    assert!(!plan.contains("Utf8(\" days\")"), "{plan}");
    assert!(!plan.contains("Interval"), "{plan}");
    Ok(())
}

#[tokio::test]
async fn a_count_of_months_or_years_from_a_column_is_added_without_text() -> Result<()> {
    let tables = Tables::new()?;
    let (rows, plan) = rows_and_plan(
        &tables,
        "SELECT add_months(d, b), add_months(d, i), add_months(d, l), add_years(d, s), \
         add_years(d, b)",
    )
    .await?;
    assert_eq!(
        rows,
        [
            "2016-08-30|2047-01-30|-1317-03-30|2013-07-30|2017-07-30",
            "1989-05-31|1999-12-31|2000-02-29|+34767-01-31|1872-01-31",
            "||||",
            "||||",
        ]
    );
    assert!(!plan.contains("Utf8(\" months\")"), "{plan}");
    assert!(!plan.contains("Utf8(\" years\")"), "{plan}");
    Ok(())
}

/// Spark adds the days to the day number as an INT, which wraps.
#[tokio::test]
async fn a_count_of_days_wraps_as_in_spark() -> Result<()> {
    let tables = Tables::new()?;
    let batches = tables
        .sql(
            "SELECT unix_date(date_add(DATE '2000-01-01', i)), \
             unix_date(date_sub(DATE '2000-01-01', i)) \
             FROM VALUES (2147483647), (-2147483648), (100000000) AS t(i)",
        )
        .await?;
    assert_eq!(
        rows_of(&batches)?,
        [
            "-2147472692|-2147472690",
            "-2147472691|-2147472691",
            "100010957|-99989043",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn a_count_too_large_for_an_int_fails() -> Result<()> {
    let tables = Tables::new()?;
    for select in [
        "SELECT date_add(d, l * 100000)",
        "SELECT add_months(d, l * 100000)",
        "SELECT add_years(d, i * 1000000)",
    ] {
        let sql = format!("{select} {ROWS}");
        let error = tables.sql(&sql).await.err().ok_or(sql)?;
        let error = error.to_string();
        let overflows = ["to type Int32", "[CAST_OVERFLOW]"];
        assert!(overflows.iter().any(|x| error.contains(x)), "{error}");
    }
    Ok(())
}

/// A constant count adds an interval literal, which keeps the order of the dates.
#[tokio::test]
async fn a_constant_count_adds_an_interval() -> Result<()> {
    let tables = Tables::new()?;
    let (rows, plan) = rows_and_plan(
        &tables,
        "SELECT date_add(d, CAST(1 AS BIGINT)), add_months(d, CAST(1 AS SMALLINT))",
    )
    .await?;
    assert_eq!(
        rows,
        [
            "2016-07-31|2016-08-30",
            "2000-02-01|2000-02-29",
            "1970-01-01|1970-01-31",
            "|"
        ]
    );
    assert!(plan.contains("IntervalDayTime"), "{plan}");
    assert!(plan.contains("IntervalYearMonth"), "{plan}");
    Ok(())
}

#[tokio::test]
async fn a_time_of_day_in_the_type_of_an_interval_makes_a_date_a_timestamp() -> Result<()> {
    let tables = Tables::new()?;
    // The clocks go forward an hour on the morning of 10 March 2024.
    let config = PlanConfig {
        session_timezone: "America/New_York".into(),
        ..Default::default()
    };
    for (expression, expected) in [
        ("d + INTERVAL '1' DAY", "date|2024-03-10"),
        ("d - INTERVAL 1 DAY", "date|2024-03-08"),
        ("d + CAST(2 AS INTERVAL DAY)", "date|2024-03-11"),
        ("d + -INTERVAL '1' DAY", "date|2024-03-08"),
        ("INTERVAL '1' DAY + INTERVAL '1' DAY + d", "date|2024-03-11"),
        (
            "d + CASE WHEN d IS NULL THEN INTERVAL '1' DAY ELSE INTERVAL '2' DAY END",
            "date|2024-03-11",
        ),
        (
            "d + coalesce(INTERVAL '1' DAY, INTERVAL '1' HOUR)",
            "timestamp|2024-03-10 00:00:00",
        ),
        ("d + INTERVAL 1 MONTH", "date|2024-04-09"),
        ("d + INTERVAL '26' HOUR", "timestamp|2024-03-10 03:00:00"),
        ("INTERVAL '26' HOUR + d", "timestamp|2024-03-10 03:00:00"),
        ("d + INTERVAL '48' HOUR", "timestamp|2024-03-11 00:00:00"),
        ("d - INTERVAL '5' SECOND", "timestamp|2024-03-08 23:59:55"),
        (
            "d + INTERVAL 1 DAY 3 HOURS",
            "timestamp|2024-03-10 04:00:00",
        ),
        ("d + INTERVAL '1' DAY * 2", "timestamp|2024-03-11 00:00:00"),
        (
            "d + make_dt_interval(1, 2)",
            "timestamp|2024-03-10 03:00:00",
        ),
        ("CAST(NULL AS DATE) + INTERVAL '1' HOUR", "timestamp|"),
    ] {
        let sql = format!(
            "SELECT typeof({expression}), CAST({expression} AS STRING) \
             FROM VALUES (DATE '2024-03-09') AS t(d)"
        );
        let rows = rows_of(&tables.sql_with_config(&sql, config.clone()).await?)?;
        assert_eq!(rows, [expected], "{expression}");
    }
    Ok(())
}
