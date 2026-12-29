//! A CASE that is never NULL although a column it returns can be, below an aggregation, which
//! checks that the logical and the physical plan agree on it.

use super::tables::{Result, Tables, rows_of};

/// Each condition is NULL where `a` is, and compares it with something that has no value while
/// the query is planned.
#[tokio::test]
async fn distinct_values_of_a_case_that_compares_what_it_returns() -> Result<()> {
    let tables = Tables::new()?;
    for (condition, expected) in [
        ("a < b", vec!["0", "1"]),
        ("NOT a < b", vec!["0", "3"]),
        ("a + 1 > b AND b > 0", vec!["0", "3"]),
        ("a < b OR a = b + 1", vec!["0", "1", "3"]),
        ("(a < b) IS TRUE", vec!["0", "1"]),
        ("a BETWEEN b AND 5", vec!["0", "3"]),
        ("a IN (b, 3)", vec!["0", "3"]),
        (
            "CAST(a AS STRING) LIKE CAST(b + 1 AS STRING)",
            vec!["0", "3"],
        ),
        ("a > (SELECT avg(b) FROM t)", vec!["0", "3"]),
        ("a < b OR a > (SELECT max(b) FROM t)", vec!["0", "1", "3"]),
        // This one holds for a NULL `a` too.
        ("a < b OR b > 0", vec!["", "0", "1", "3"]),
    ] {
        let query = format!(
            "WITH t AS (SELECT * FROM VALUES (1, 2), (3, 2), (NULL, 2), (1, NULL) AS t(a, b)) \
             SELECT DISTINCT CASE WHEN {condition} THEN a ELSE 0 END x FROM t ORDER BY x"
        );
        let rows = rows_of(&tables.sql(&query).await?)?;
        assert_eq!(rows, expected, "{condition}");
    }
    Ok(())
}
