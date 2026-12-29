//! Rows of scalar functions, which are those Spark 4.1.1 returns.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn days_of_the_week_count_as_in_spark() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT weekday(d), dayofweek(d), extract(dow FROM d), date_part('DayOfWeek', d), \
               extract(dow_iso FROM d), date_part('dayofweek_iso', d), extract(yearofweek FROM d) \
               FROM VALUES (DATE'2024-01-06'), (DATE'2023-01-01'), (DATE'2024-01-08'), \
               (DATE'1969-12-28'), (NULL) AS t(d)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        [
            "5|7|7|7|6|6|2024",
            "6|1|1|1|7|7|2022",
            "0|2|2|2|1|1|2024",
            "6|1|1|1|7|7|1969",
            "||||||",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn rint_rounds_ties_to_the_even_neighbour() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT rint(0.5D), rint(1.5D), rint(2.5D), rint(-2.5D), rint(2.4999D), \
               rint(3.5BD), rint('4.5'), rint(3), CAST(rint(-0.2D) AS STRING)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["0.0|2.0|2.0|-2.0|2.0|4.0|4.0|3.0|-0.0"]
    );
    Ok(())
}

#[tokio::test]
async fn array_except_and_size_take_nulls() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT array_except(array(1, 2, NULL), array(1)), array_except(array(a), array(1)), \
               array_except(array(1), array(a)), size(NULL) FROM VALUES (1), (NULL), (3) AS t(a)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["[2, ]|[]|[]|", "[2, ]|[]|[1]|", "[2, ]|[3]|[1]|"]
    );
    Ok(())
}
