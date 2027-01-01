//! Functions of dates and timestamps: NULLs, numbers and strings as arguments, and how literals are read. The expected rows are Spark 4.1.1's.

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
fn literals() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT DATE ' 2020-01-02 ', DATE '2020-01-02T10:00:00', TIMESTAMP ' 2020-01-02 03:04:05 '",
                vec!["{2020-01-02, 2020-01-02, 2020-01-02 03:04:05}"],
            ),
            (
                "SELECT INTERVAL +1 DAY, INTERVAL ' 2 ' DAY, INTERVAL '+3' HOUR",
                vec!["{INTERVAL '1' DAY, INTERVAL '2' DAY, INTERVAL '03' HOUR}"],
            ),
            (
                "SELECT string(INTERVAL '1' DAY * 1.5), string(INTERVAL '1' SECOND * 0.0000015)",
                vec![
                    "{INTERVAL '1 12:00:00' DAY TO SECOND, INTERVAL '0 00:00:00.000002' DAY TO SECOND}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn nulls() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT year(NULL), month(NULL), quarter(NULL), dayofyear(NULL), weekofyear(NULL), day(NULL), dayofweek(NULL), weekday(NULL)",
                vec!["{null, null, null, null, null, null, null, null}"],
            ),
            (
                "SELECT date_format(NULL, 'yyyy'), make_date(NULL, 1, 1), make_date(2020, NULL, 1)",
                vec!["{null, null, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn strings_and_numbers() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT year('2020-03-04'), month('2020-03-04'), dayofweek('2020-03-04'), quarter(TIMESTAMP '2020-03-04 01:02:03')",
                vec!["{2020, 3, 4, 1}"],
            ),
            (
                "SELECT to_timestamp(1.5), to_timestamp(0), to_timestamp(-1), to_timestamp(1.5D)",
                vec![
                    "{1970-01-01 00:00:01.5, 1970-01-01 00:00:00, 1969-12-31 23:59:59, 1970-01-01 00:00:01.5}",
                ],
            ),
            ("SELECT to_date(2020)", vec!["{2020-01-01}"]),
            (
                "SELECT timediff(HOUR, TIMESTAMP '2020-01-01 00:00:00', TIMESTAMP '2020-01-02 01:30:00'), datediff(DAY, DATE '2020-01-01', DATE '2020-03-01')",
                vec!["{25, 60}"],
            ),
            (
                "SELECT make_timestamp(2020, 1, 2, 3, 4, 5.678), make_timestamp_ntz(2020, 1, 2, 3, 4, 60), make_date(2020, 2, 29)",
                vec!["{2020-01-02 03:04:05.678, 2020-01-02 03:05:00, 2020-02-29}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn impossible_dates_are_errors() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // DATETIME_FIELD_OUT_OF_BOUNDS.WITH_SUGGESTION
            "SELECT make_date(2020, 13, 1)",
            // DATETIME_FIELD_OUT_OF_BOUNDS.WITH_SUGGESTION
            "SELECT make_date(2021, 2, 29)",
            // DATETIME_FIELD_OUT_OF_BOUNDS.WITH_SUGGESTION
            "SELECT make_timestamp(2020, 1, 2, 25, 4, 5)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn impossible_dates_are_null_without_ansi() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [(
            "SELECT make_date(2020, 13, 1), make_date(2021, 2, 29), make_timestamp(2020, 1, 2, 25, 4, 5), make_timestamp_ntz(2020, 1, 2, 3, 61, 5)",
            vec!["{null, null, null, null}"],
        )] {
            assert_eq!(rows(&tables, false, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn intervals_in_aggregates() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT try_sum(i), try_avg(i) FROM VALUES (INTERVAL '1' DAY), (INTERVAL '2' DAY), (NULL) t(i)",
                vec!["{INTERVAL '3' DAY, INTERVAL '1 12:00:00' DAY TO SECOND}"],
            ),
            (
                "SELECT k, string(try_sum(i)) FROM VALUES (1, INTERVAL '1 01:00:00' DAY TO SECOND), (1, INTERVAL '0 23:00:00' DAY TO SECOND), (2, NULL) t(k, i) GROUP BY k",
                vec!["{1, INTERVAL '2 00:00:00' DAY TO SECOND}", "{2, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
