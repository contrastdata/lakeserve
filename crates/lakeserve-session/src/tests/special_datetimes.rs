//! Words such as `today` that stand for a date or a time in constants. The expected rows are Spark 4.1.1's.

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
fn words_stand_for_dates() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT CAST('today' AS DATE) = current_date(), CAST('now' AS DATE) = current_date(), CAST('tomorrow' AS DATE) - current_date(), CAST('yesterday' AS DATE) - current_date()",
                vec!["{true, true, INTERVAL '1' DAY, INTERVAL '-1' DAY}"],
            ),
            (
                "SELECT DATE 'today' = current_date(), DATE ' Tomorrow ' - current_date(), DATE 'EPOCH'",
                vec!["{true, INTERVAL '1' DAY, 1970-01-01}"],
            ),
            (
                "SELECT CAST('epoch' AS DATE), CAST(' epoch' AS DATE), CAST('Epoch ' AS DATE), try_cast('epoch' AS DATE), date('epoch'), to_date('epoch')",
                vec!["{1970-01-01, 1970-01-01, 1970-01-01, 1970-01-01, 1970-01-01, 1970-01-01}"],
            ),
            (
                "SELECT to_date('today') = current_date(), try_cast('tomorrow' AS DATE) = current_date() + 1",
                vec!["{true, true}"],
            ),
            (
                "SELECT CAST('epoch CET' AS DATE), CAST('epoch  +01:00' AS DATE), DATE 'epoch UTC'",
                vec!["{1970-01-01, 1970-01-01, 1970-01-01}"],
            ),
            (
                "SELECT CAST(concat('ep', 'och') AS DATE), CAST(lower('EPOCH') AS DATE)",
                vec!["{1970-01-01, 1970-01-01}"],
            ),
            (
                "SELECT DATE 'epoch', count(*) FROM VALUES (1) t(a) GROUP BY DATE 'epoch'",
                vec!["{1970-01-01, 1}"],
            ),
            (
                "SELECT date_add('epoch', 1), datediff('epoch', DATE '1970-01-05'), year('epoch'), month('epoch')",
                vec!["{1970-01-02, -4, 1970, 1}"],
            ),
            (
                "SELECT last_day('epoch'), add_months('epoch', 1), next_day('epoch', 'MON'), trunc('epoch', 'YEAR')",
                vec!["{1970-01-31, 1970-02-01, 1970-01-05, 1970-01-01}"],
            ),
            (
                "SELECT coalesce(CAST(NULL AS DATE), 'epoch')",
                vec!["{1970-01-01}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn words_stand_for_times() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT TIMESTAMP 'epoch', TIMESTAMP_NTZ 'epoch', TIMESTAMP_LTZ 'epoch', TIMESTAMP 'epoch UTC'",
                vec![
                    "{1970-01-01 00:00:00, 1970-01-01 00:00:00, 1970-01-01 00:00:00, 1970-01-01 00:00:00}",
                ],
            ),
            (
                "SELECT typeof(TIMESTAMP 'epoch'), typeof(TIMESTAMP_NTZ 'today'), typeof(TIMESTAMP_LTZ 'now')",
                vec!["{timestamp, timestamp_ntz, timestamp}"],
            ),
            (
                "SELECT TIMESTAMP 'today' = date_trunc('DAY', now()), TIMESTAMP 'tomorrow' > now(), TIMESTAMP 'yesterday' < now()",
                vec!["{true, true, true}"],
            ),
            (
                "SELECT TIMESTAMP_NTZ 'tomorrow' - TIMESTAMP_NTZ 'today', TIMESTAMP 'today' - TIMESTAMP 'yesterday'",
                vec!["{INTERVAL '1 00:00:00' DAY TO SECOND, INTERVAL '1 00:00:00' DAY TO SECOND}"],
            ),
            (
                "SELECT abs(unix_millis(TIMESTAMP 'now') - unix_millis(now())) < 60000, abs(unix_millis(CAST('now' AS TIMESTAMP)) - unix_millis(now())) < 60000",
                vec!["{true, true}"],
            ),
            (
                "SELECT CAST('yesterday' AS TIMESTAMP_NTZ) < localtimestamp(), CAST('now' AS TIMESTAMP_NTZ) > CAST('yesterday' AS TIMESTAMP_NTZ)",
                vec!["{true, true}"],
            ),
            (
                "SELECT to_timestamp('epoch'), timestamp('epoch'), try_cast('epoch' AS TIMESTAMP), to_timestamp_ntz('epoch'), CAST('epoch CET' AS TIMESTAMP)",
                vec![
                    "{1970-01-01 00:00:00, 1970-01-01 00:00:00, 1970-01-01 00:00:00, 1970-01-01 00:00:00, 1970-01-01 00:00:00}",
                ],
            ),
            (
                "SELECT hour('epoch'), date_trunc('YEAR', 'epoch'), date_format('epoch', 'yyyy')",
                vec!["{0, 1970-01-01 00:00:00, 1970}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn comparisons_read_the_words() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT d FROM VALUES (DATE '1970-01-01'), (DATE '2020-01-01') t(d) WHERE d = 'epoch'",
                vec!["{1970-01-01}"],
            ),
            (
                "SELECT d FROM VALUES (DATE '1970-01-01'), (DATE '2020-01-01') t(d) WHERE d > 'epoch' AND d < 'today'",
                vec!["{2020-01-01}"],
            ),
            (
                "SELECT d FROM VALUES (DATE '1970-01-01'), (DATE '2020-01-01'), (DATE '2021-01-01') t(d) WHERE d IN ('epoch', '2020-01-01')",
                vec!["{1970-01-01}", "{2020-01-01}"],
            ),
            (
                "SELECT d FROM VALUES (DATE '1969-01-01'), (DATE '2020-01-01') t(d) WHERE d BETWEEN 'epoch' AND 'tomorrow'",
                vec!["{2020-01-01}"],
            ),
            (
                "SELECT ts FROM VALUES (TIMESTAMP '1969-01-01 00:00:00'), (TIMESTAMP '1970-01-01 00:00:00') t(ts) WHERE ts >= 'epoch' AND ts <= 'now' ",
                vec!["{1970-01-01 00:00:00}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn only_constants_have_the_words() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT try_cast(x AS DATE) FROM VALUES ('epoch'), ('2020-01-01') t(x)",
                vec!["{2020-01-01}", "{null}"],
            ),
            (
                "SELECT try_cast(x AS TIMESTAMP) FROM VALUES ('epoch'), ('2020-01-01') t(x)",
                vec!["{2020-01-01 00:00:00}", "{null}"],
            ),
            (
                "SELECT CAST('epoch' AS STRING), 'today' = 'today'",
                vec!["{epoch, true}"],
            ),
            (
                "SELECT try_cast('epoch Nowhere' AS DATE), try_cast('now UTC' AS TIMESTAMP)",
                vec!["{null, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // CAST_INVALID_INPUT
            "SELECT CAST(x AS DATE) FROM VALUES ('today'), ('2020-01-01') t(x)",
            // CAST_INVALID_INPUT
            "SELECT CAST(array('epoch') AS ARRAY<DATE>)",
            // CAST_INVALID_INPUT
            "SELECT CAST('todayy' AS DATE)",
            // CAST_INVALID_INPUT
            "SELECT CAST('now UTC' AS TIMESTAMP)",
            // CAST_INVALID_INPUT
            "SELECT CAST('epoch Nowhere' AS DATE)",
            //
            "SELECT DATE 'epoch Nowhere'",
            //
            "SELECT DATE 'today1'",
            //
            "SELECT TIME 'now'",
            // CAST_INVALID_INPUT
            "SELECT CAST('now' AS TIME)",
            // CANNOT_PARSE_TIMESTAMP
            "SELECT to_date('today', 'yyyy-MM-dd')",
            // CANNOT_PARSE_TIMESTAMP
            "SELECT to_timestamp('epoch', 'yyyy-MM-dd')",
            // CANNOT_PARSE_TIMESTAMP
            "SELECT unix_timestamp('epoch')",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn the_words_without_ansi() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT CAST('epoch' AS DATE), CAST('epoch' AS TIMESTAMP), CAST('nope' AS DATE), CAST('epoch Nowhere' AS TIMESTAMP)",
                vec!["{1970-01-01, 1970-01-01 00:00:00, null, null}"],
            ),
            (
                "SELECT to_date('today') = current_date(), to_date('today', 'yyyy-MM-dd')",
                vec!["{true, null}"],
            ),
            (
                "SELECT CAST(x AS DATE) FROM VALUES ('today'), ('2020-01-01') t(x)",
                vec!["{2020-01-01}", "{null}"],
            ),
            (
                "SELECT d FROM VALUES (DATE '1970-01-01'), (DATE '2020-01-01') t(d) WHERE d = 'epoch' ",
                vec!["{1970-01-01}"],
            ),
        ] {
            assert_eq!(rows(&tables, false, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
