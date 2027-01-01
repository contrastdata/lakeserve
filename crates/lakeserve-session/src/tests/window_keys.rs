//! RANGE frames over dates, and floating-point numbers and structs as the keys of windows. The rows are those of Spark 4.1.1.

use super::tables::{Result, Tables, rows_of};

async fn sorted_rows(tables: &Tables, query: &str) -> Result<Vec<String>> {
    let sql = format!(
        "WITH t AS (SELECT * FROM VALUES (1, DATE'2024-01-01'), (2, DATE'2024-01-31'), \
         (4, DATE'2024-02-29'), (8, DATE'2024-05-01') AS t(v, d)), \
         f AS (SELECT * FROM VALUES (1, -0.0D), (2, 0.0D), (3, -0.0D), (4, 1.0D), \
         (5, double('NaN')), (6, -double('NaN')) AS f(k, x)) {query}"
    );
    let mut rows = rows_of(&tables.sql(&sql).await?)?;
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn range_frames_over_dates_take_days_and_intervals() -> Result<()> {
    let tables = Tables::new()?;
    for (window, expected) in [
        (
            "ORDER BY d RANGE BETWEEN INTERVAL 40 DAYS PRECEDING AND CURRENT ROW",
            ["1|1", "2|3", "4|6", "8|8"],
        ),
        (
            "ORDER BY d RANGE BETWEEN 30 PRECEDING AND CURRENT ROW",
            ["1|1", "2|3", "4|6", "8|8"],
        ),
        (
            "ORDER BY d RANGE BETWEEN 28 PRECEDING AND CURRENT ROW",
            ["1|1", "2|2", "4|4", "8|8"],
        ),
        (
            "ORDER BY d DESC RANGE BETWEEN INTERVAL 5 WEEKS PRECEDING AND CURRENT ROW",
            ["1|3", "2|6", "4|4", "8|8"],
        ),
        (
            "ORDER BY d RANGE BETWEEN INTERVAL 60 DAYS PRECEDING AND INTERVAL 1 DAY PRECEDING",
            ["1|", "2|1", "4|3", "8|"],
        ),
        (
            "ORDER BY d RANGE BETWEEN CURRENT ROW AND INTERVAL 1 MONTH FOLLOWING",
            ["1|3", "2|6", "4|4", "8|8"],
        ),
        (
            "ORDER BY timestamp(d) RANGE BETWEEN INTERVAL 40 DAYS PRECEDING AND CURRENT ROW",
            ["1|1", "2|3", "4|6", "8|8"],
        ),
    ] {
        let query = format!("SELECT v, sum(v) OVER ({window}) FROM t");
        assert_eq!(sorted_rows(&tables, &query).await?, expected, "{window}");
    }
    for window in [
        "ORDER BY d RANGE BETWEEN INTERVAL 36 HOURS PRECEDING AND CURRENT ROW",
        "ORDER BY timestamp(d) RANGE BETWEEN 40 PRECEDING AND CURRENT ROW",
        "ORDER BY string(v) RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
    ] {
        let query = format!("SELECT v, sum(v) OVER ({window}) FROM t");
        let error = sorted_rows(&tables, &query)
            .await
            .map(|rows| rows.join(" "))
            .map_err(|error| error.to_string());
        assert!(
            error
                .as_ref()
                .is_err_and(|x| x.contains("RANGE_FRAME_INVALID_TYPE")),
            "{window}: {error:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn windows_take_zeros_and_nans_of_either_sign_for_equal() -> Result<()> {
    let tables = Tables::new()?;
    let query = "SELECT k, count(*) OVER (PARTITION BY x), rank() OVER (ORDER BY x), \
                 count(*) OVER (ORDER BY x) AS c FROM f";
    assert_eq!(
        sorted_rows(&tables, query).await?,
        [
            "1|3|1|3", "2|3|1|3", "3|3|1|3", "4|1|4|4", "5|2|5|6", "6|2|5|6"
        ]
    );
    Ok(())
}

/// Structs are ordered by their fields, a NULL before any other value, as in a sort.
#[tokio::test]
async fn windows_are_ordered_by_structs() -> Result<()> {
    let tables = Tables::with_server_rules()?;
    let rows = "VALUES (1, 'x', named_struct('a', 1, 'b', 'x')), \
                (2, 'y', named_struct('a', 1, 'b', NULL)), \
                (3, 'y', named_struct('a', 1, 'b', 'x')), (4, 'z', NULL), \
                (5, 'x', named_struct('a', NULL, 'b', 'q')), \
                (6, 'x', named_struct('a', 2, 'b', 'a')) AS t(id, s, r)";
    for (columns, expected) in [
        (
            "row_number() OVER (ORDER BY r, id), rank() OVER (ORDER BY r), \
             dense_rank() OVER (ORDER BY r DESC)",
            [
                "1|4|4|2", "2|3|3|3", "3|5|4|2", "4|1|1|5", "5|2|2|4", "6|6|6|1",
            ],
        ),
        (
            "sum(id) OVER (ORDER BY r), count(*) OVER (ORDER BY r DESC), \
             first_value(id) OVER (ORDER BY r RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
            [
                "1|15|3|1", "2|11|4|2", "3|15|3|1", "4|4|6|4", "5|9|5|5", "6|21|1|6",
            ],
        ),
        (
            "sum(id) OVER (ORDER BY array(r)), sum(id) OVER (ORDER BY struct(r, 1)), \
             sum(id) OVER (ORDER BY s, r)",
            [
                "1|15|15|6",
                "2|11|11|14",
                "3|15|15|17",
                "4|4|4|21",
                "5|9|9|5",
                "6|21|21|12",
            ],
        ),
    ] {
        let sql = format!("SELECT id, {columns} FROM {rows}");
        let mut actual = rows_of(&tables.sql(&sql).await?)?;
        actual.sort();
        assert_eq!(actual, expected, "{columns}");
    }
    Ok(())
}
