//! The units of intervals, such as `INTERVAL DAY`, which the difference of two dates and what is computed from intervals keep. The expected rows are Spark 4.1.1's.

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
fn differences_of_dates_are_intervals_of_days() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "select typeof(date '2020-01-03' - date '2020-01-01'), date '2020-01-03' - date '2020-01-01'",
                vec!["{interval day, INTERVAL '2' DAY}"],
            ),
            (
                "select string(date '2020-01-03' - date '2020-01-01'), string(timestamp '2020-01-03 01:00:00' - timestamp '2020-01-01 00:00:00'), typeof(timestamp '2020-01-03' - timestamp '2020-01-01')",
                vec![
                    "{INTERVAL '2' DAY, INTERVAL '2 01:00:00' DAY TO SECOND, interval day to second}",
                ],
            ),
            (
                "select typeof(sum(a - b)), sum(a - b), avg(a - b), typeof(avg(a - b)), max(a - b), typeof(max(a-b)) from values (date '2020-01-03', date '2020-01-01'), (date '2020-01-05', date '2020-01-04') t(a, b)",
                vec![
                    "{interval day, INTERVAL '3' DAY, INTERVAL '1 12:00:00' DAY TO SECOND, interval day to second, INTERVAL '2' DAY, interval day}",
                ],
            ),
            (
                "select date '2020-01-03' - '2020-01-01', typeof(date '2020-01-03' - '2020-01-01')",
                vec!["{INTERVAL '2' DAY, interval day}"],
            ),
            (
                "select '2020-01-03' - date '2020-01-01', typeof('2020-01-03' - date '2020-01-01')",
                vec!["{INTERVAL '2' DAY, interval day}"],
            ),
            (
                "select timestamp '2020-01-03 00:00:00' - '2020-01-01', typeof(timestamp '2020-01-03 00:00:00' - '2020-01-01')",
                vec!["{INTERVAL '2 00:00:00' DAY TO SECOND, interval day to second}"],
            ),
            (
                "select date '2020-01-03' - null, typeof(date '2020-01-03' - null), null - date '2020-01-03'",
                vec!["{null, interval day, null}"],
            ),
            (
                "select date '2020-01-03' - timestamp '2020-01-01 12:00:00', typeof(date '2020-01-03' - timestamp '2020-01-01 12:00:00')",
                vec!["{INTERVAL '1 12:00:00' DAY TO SECOND, interval day to second}"],
            ),
            (
                "select (date '2020-01-03' - date '2020-01-01') = interval '2' day, (date '2020-01-03' - date '2020-01-01') > interval '30' hour",
                vec!["{true, true}"],
            ),
            (
                "select cast(date '2020-01-03' - date '2020-01-01' as int), cast(date '2020-01-03' - date '2020-01-01' as bigint), extract(day from date '2020-01-03' - date '2020-01-01')",
                vec!["{2, 2, 2}"],
            ),
            (
                "select (date '2020-01-03' - date '2020-01-01') + interval '1' hour, typeof((date '2020-01-03' - date '2020-01-01') + interval '1' hour), typeof((date '2020-01-03' - date '2020-01-01') * 2), typeof((date '2020-01-03' - date '2020-01-01') / 2)",
                vec![
                    "{INTERVAL '2 01' DAY TO HOUR, interval day to hour, interval day to second, interval day to second}",
                ],
            ),
            (
                "select a - lag(a) over (order by a), typeof(a - lag(a) over (order by a)) from values (date '2020-01-01'), (date '2020-01-04') t(a)",
                vec!["{INTERVAL '3' DAY, interval day}", "{null, interval day}"],
            ),
            (
                "select date '2020-01-03' + (date '2020-01-03' - date '2020-01-01'), typeof(date '2020-01-03' + (date '2020-01-03' - date '2020-01-01'))",
                vec!["{2020-01-05, date}"],
            ),
            (
                "select date '2020-01-03' + interval '1' day, typeof(date '2020-01-03' + interval '1' day), typeof(date '2020-01-03' + interval '1' hour), typeof(date '2020-01-03' + interval '1' month), typeof(date '2020-01-03' - interval '1' day)",
                vec!["{2020-01-04, date, timestamp, date, date}"],
            ),
            (
                "select date '2020-01-03' - 1, date '2020-01-03' + 1, 1 + date '2020-01-03', date '2020-01-03' - 1Y",
                vec!["{2020-01-02, 2020-01-04, 2020-01-04, 2020-01-02}"],
            ),
            (
                "select datediff(a, b), a - b from values (date '2020-01-01', cast(null as date)) t(a, b)",
                vec!["{null, null}"],
            ),
            (
                "select a from values (date '2020-01-03'), (date '2020-01-09') t(a) where a - date '2020-01-01' > interval '5' day",
                vec!["{2020-01-09}"],
            ),
            (
                "select make_dt_interval(1), typeof(make_dt_interval(1)), typeof(make_ym_interval(1, 2)), typeof(timestamp '2020-01-03 00:00:00' - date '2020-01-01')",
                vec![
                    "{INTERVAL '1 00:00:00' DAY TO SECOND, interval day to second, interval year to month, interval day to second}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn intervals_keep_their_units() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "select typeof(interval '1' day), typeof(interval '1' hour), typeof(interval '1 2' day to hour), typeof(interval '1' month), typeof(interval '1-2' year to month), typeof(interval 1 day), typeof(interval 1 day 2 hours), typeof(interval 1 month)",
                vec![
                    "{interval day, interval hour, interval day to hour, interval month, interval year to month, interval day, interval day to hour, interval month}",
                ],
            ),
            (
                "select typeof(interval '1' day + interval '1' hour), typeof(interval '1' day + interval '1' day), typeof(interval '1' month + interval '1' year), typeof(-interval '1' day), typeof(abs(interval '1' day))",
                vec![
                    "{interval day to hour, interval day, interval year to month, interval day, interval day}",
                ],
            ),
            (
                "select typeof(coalesce(interval '1' day, interval '1' hour)), typeof(if(true, interval '1' day, interval '1' second)), typeof(array(interval '1' day, interval '1' hour)), greatest(interval '1' day, interval '30' hour)",
                vec![
                    "{interval day to hour, interval day to second, array<interval day to hour>, INTERVAL '1 06' DAY TO HOUR}",
                ],
            ),
            (
                "select typeof(a) from (select interval '1' day a union all select interval '1' hour)",
                vec!["{interval day to hour}", "{interval day to hour}"],
            ),
            (
                "select sum(a), typeof(sum(a)), avg(a), typeof(avg(a)), min(a), typeof(min(a)) from values (interval '1' day), (interval '2' day) t(a)",
                vec![
                    "{INTERVAL '3' DAY, interval day, INTERVAL '1 12:00:00' DAY TO SECOND, interval day to second, INTERVAL '1' DAY, interval day}",
                ],
            ),
            (
                "select sum(a), typeof(sum(a)), typeof(avg(a)) from values (interval '1' month), (interval '2' month) t(a)",
                vec!["{INTERVAL '3' MONTH, interval month, interval year to month}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn some_operands_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "select date '2020-01-03' + '1'",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "select date '2020-01-03' + 1.5",
            // CAST_INVALID_INPUT
            "select typeof(date '2020-01-03' - '1'), date '2020-01-03' - '1'",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "select interval '2' day / interval '1' day",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
