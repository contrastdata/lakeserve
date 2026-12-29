//! Aggregates and offset functions with filters, NULLs and columns as arguments.
//! The rows are those of Spark 4.3.

use super::tables::{Result, Tables, rows_of};

const ROWS: &str = "FROM VALUES (1, 1, 99.99, true, 'a'), (1, 2, 99.98, true, 'b'), \
                    (2, 3, 0.01, false, 'c') t(g, i, dec, b, s)";

async fn rows(select: &str, rest: &str) -> Result<Vec<String>> {
    let sql = format!("SELECT {select} {ROWS} {rest}");
    rows_of(&Tables::new()?.sql(&sql).await?)
}

#[tokio::test]
async fn count_if_applies_its_filter() -> Result<()> {
    let select = "g, count_if(b) FILTER (WHERE i > 1), count_if(i > 1) FILTER (WHERE b)";
    let found = rows(select, "GROUP BY g ORDER BY g").await?;
    assert_eq!(found, ["1|1|1", "2|0|0"]);
    assert_eq!(rows("count_if(b), count_if(i > 5)", "").await?, ["2|0"]);
    Ok(())
}

#[tokio::test]
async fn an_average_of_nulls_is_one_row() -> Result<()> {
    assert_eq!(rows("avg(NULL)", "").await?, [""]);
    assert_eq!(rows("avg(NULL) IS NULL", "WHERE i > 5").await?, ["true"]);
    let found = rows("g, avg(NULL)", "GROUP BY g ORDER BY g").await?;
    assert_eq!(found, ["1|", "2|"]);
    let found = rows(
        "i, avg(NULL) OVER (), typeof(avg(NULL) OVER ())",
        "ORDER BY i",
    )
    .await?;
    assert_eq!(found, ["1||double", "2||double", "3||double"]);
    Ok(())
}

#[tokio::test]
async fn try_avg_has_the_type_of_avg() -> Result<()> {
    let select = "try_avg(dec), typeof(try_avg(dec)), avg(dec), typeof(avg(dec))";
    let expected = "66.660000|decimal(8,6)|66.660000|decimal(8,6)";
    assert_eq!(rows(select, "").await?, [expected]);
    let found = rows("g, try_avg(dec)", "GROUP BY g ORDER BY g").await?;
    assert_eq!(found, ["1|99.985000", "2|0.010000"]);
    let found = rows("i, try_avg(dec) OVER (ORDER BY i)", "ORDER BY i").await?;
    assert_eq!(found, ["1|99.990000", "2|99.985000", "3|66.660000"]);
    Ok(())
}

#[tokio::test]
async fn mode_takes_booleans_and_decimals() -> Result<()> {
    let select = "mode(b), mode(CAST(g AS DECIMAL(4, 2))), mode(dec, true)";
    assert_eq!(rows(select, "").await?, ["true|1.00|0.01"]);
    let select = "mode(b), mode(b, true), mode() WITHIN GROUP (ORDER BY b DESC)";
    assert_eq!(rows(select, "WHERE i > 1").await?, ["false|false|true"]);
    assert_eq!(rows("mode(b)", "WHERE i > 5").await?, [""]);
    Ok(())
}

#[tokio::test]
async fn the_default_of_lag_and_lead_can_be_a_column() -> Result<()> {
    let select = "lag(i, 1, g) OVER (ORDER BY i), lead(s, 1, concat(s, 'x')) OVER (ORDER BY i), \
                  lag(i, 2, i * 10) OVER (ORDER BY i)";
    assert_eq!(
        rows(select, "ORDER BY i").await?,
        ["1|b|10", "1|c|20", "2|cx|1"]
    );
    // The next value can be NULL, which is not replaced unless NULLs are ignored.
    let select = "lead(CASE WHEN b THEN i END, 1, -g) OVER (ORDER BY i), \
                  lead(CASE WHEN NOT b THEN i END, 1, -g) IGNORE NULLS OVER (ORDER BY i)";
    assert_eq!(rows(select, "ORDER BY i").await?, ["2|3", "|3", "-2|-2"]);
    Ok(())
}
