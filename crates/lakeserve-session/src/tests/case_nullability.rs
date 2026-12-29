//! A `CASE` that returns a column only where a condition on it holds is never NULL. An aggregate
//! over one plans only if the logical and the physical plan agree on that.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn aggregates_over_a_case_with_a_condition_that_planning_cannot_evaluate() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .create("t", "a BIGINT, b BIGINT, q DECIMAL(15,2)", "parquet")
        .await?;
    tables
        .sql(
            "INSERT INTO t VALUES (1, 1, 1.5), (2, 2, 2.5), (3, 3, 9), (NULL, 2, NULL), \
             (2, NULL, 2.5), (NULL, NULL, 1)",
        )
        .await?;
    for (case, expected) in [
        // The average is 2, and that of `q` is 3.3
        (
            "CASE WHEN a < (SELECT avg(b) + 1 FROM t) THEN a ELSE 0 END",
            vec!["0|3", "1|1", "2|2"],
        ),
        (
            "CASE WHEN q < (SELECT avg(q) FROM t WHERE b <= 3 OR b IS NULL) THEN q ELSE 45.00 END",
            vec!["1.00|1", "1.50|1", "2.50|2", "45.00|2"],
        ),
        (
            "CASE WHEN a BETWEEN (SELECT min(b) FROM t) AND b THEN a ELSE 0 END",
            vec!["0|3", "1|1", "2|1", "3|1"],
        ),
        (
            "CASE WHEN a + b > 3 THEN a ELSE 0 END",
            vec!["0|4", "2|1", "3|1"],
        ),
    ] {
        let groups = format!("SELECT {case} AS v, count(*) FROM t GROUP BY v ORDER BY v");
        assert_eq!(rows_of(&tables.sql(&groups).await?)?, expected, "{groups}");
        let values: Vec<_> = expected
            .iter()
            .filter_map(|group| group.split('|').next())
            .collect();
        let distinct = format!("SELECT DISTINCT {case} AS v FROM t ORDER BY v");
        assert_eq!(
            rows_of(&tables.sql(&distinct).await?)?,
            values,
            "{distinct}"
        );
    }
    Ok(())
}
