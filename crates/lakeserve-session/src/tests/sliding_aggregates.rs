//! Aggregates over window frames whose start moves. The rows are those of Spark 4.1.1.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn rows_that_leave_a_frame_leave_nothing_behind() -> Result<()> {
    let tables = Tables::new()?;
    let rows = "FROM VALUES (1, 1.0D), (2, double('NaN')), (3, 2.0D), (4, 3.0D), \
                (5, double('Infinity')), (6, 1e16D), (7, 1.0D), (8, 2.0D), (9, NULL) AS t(k, x) \
                WINDOW w AS (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY k";
    for (aggregates, expected) in [
        (
            "k, sum(x) OVER w, avg(x) OVER w, var_pop(x) OVER w",
            [
                "1|1.0|1.0|0.0",
                "2|NaN|NaN|NaN",
                "3|NaN|NaN|NaN",
                "4|5.0|2.5|0.25",
                "5|Infinity|Infinity|NaN",
                "6|Infinity|Infinity|NaN",
                "7|1.0E16|5.0E15|2.5E31",
                "8|3.0|1.5|0.25",
                "9|2.0|2.0|0.0",
            ],
        ),
        (
            "k, bool_or(x > 2) OVER w, max_by(k, x) OVER w, regr_slope(x, k) OVER w",
            [
                "1|false|1|",
                "2|true|2|NaN",
                "3|true|2|NaN",
                "4|true|4|1.0",
                "5|true|5|NaN",
                "6|true|5|NaN",
                "7|true|6|-1.0E16",
                "8|false|8|1.0",
                "9|false|8|",
            ],
        ),
    ] {
        let query = format!("SELECT {aggregates} {rows}");
        let actual = rows_of(&tables.sql(&query).await?)?;
        let floats = |rows: Vec<String>| {
            let cell = |x: &str| {
                x.parse::<f64>()
                    .map_or_else(|_| x.into(), |x| x.to_string())
            };
            rows.iter()
                .map(|row| row.split('|').map(cell).collect::<Vec<_>>().join("|"))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            floats(actual),
            floats(expected.map(String::from).to_vec()),
            "{aggregates}"
        );
    }
    Ok(())
}
