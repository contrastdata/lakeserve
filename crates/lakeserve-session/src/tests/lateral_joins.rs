//! Lateral joins, with the rows that Spark 4.1.1 returns.

use super::tables::{Result, Tables, rows_of};

/// The relations of the queries here. A null has no text in their expected rows.
const RELATIONS: &str = "WITH \
     t AS (SELECT * FROM VALUES (1, 10), (2, 20), (3, 30), (NULL, 5) AS t(a, b)), \
     u AS (SELECT * FROM VALUES (1, 1, 'x'), (1, 2, 'y'), (2, 3, 'z'), (4, 4, 'w'), \
     (NULL, 5, 'n') AS u(k, v, s))";

async fn assert_rows(queries: &[(&str, &[&str])]) -> Result<()> {
    let tables = Tables::with_server_rules()?;
    for (query, expected) in queries {
        let rows = tables.sql(&format!("{RELATIONS} {query}")).await?;
        let mut rows = rows_of(&rows)?;
        rows.sort();
        assert_eq!(rows, *expected, "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn aggregates_of_the_rows_that_an_inequality_selects() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a, c, m FROM t, LATERAL (SELECT count(*) c, max(v) m FROM u WHERE k <= a)",
            &["1|2|2", "2|3|3", "3|3|3", "|0|"],
        ),
        (
            "SELECT a, c FROM t LEFT JOIN LATERAL (SELECT count(*) c FROM u WHERE k < a) ON c > 0",
            &["1|", "2|2", "3|3", "|"],
        ),
        (
            "SELECT a, k, c FROM t, LATERAL (SELECT k, count(*) c FROM u WHERE k <= a GROUP BY k)",
            &["1|1|2", "2|1|2", "2|2|1", "3|1|2", "3|2|1"],
        ),
        (
            "SELECT a, c FROM t, LATERAL (SELECT count(DISTINCT k) c FROM u WHERE v > a)",
            &["1|3", "2|2", "3|1", "|0"],
        ),
    ])
    .await
}

#[tokio::test]
async fn limits_and_windows_work_on_the_rows_of_each_outer_row() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a, v FROM t, LATERAL (SELECT v FROM u WHERE k <= a ORDER BY v DESC LIMIT 2)",
            &["1|1", "1|2", "2|2", "2|3", "3|2", "3|3"],
        ),
        (
            "SELECT a, v FROM t LEFT JOIN LATERAL \
             (SELECT v FROM u WHERE k <= a ORDER BY v LIMIT 1 OFFSET 2) ON true",
            &["1|", "2|3", "3|3", "|"],
        ),
        (
            "SELECT a, v, n FROM t, LATERAL \
             (SELECT v, row_number() OVER (ORDER BY v DESC) n FROM u WHERE k <= a) WHERE a < 3",
            &["1|1|2", "1|2|1", "2|1|3", "2|2|2", "2|3|1"],
        ),
    ])
    .await
}

#[tokio::test]
async fn set_operations_and_joins_refer_to_outer_rows() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a, v FROM t, LATERAL \
             (SELECT v FROM u WHERE k = a UNION ALL SELECT b FROM VALUES (0) WHERE a > 1)",
            &["1|1", "1|2", "2|20", "2|3", "3|30"],
        ),
        (
            "SELECT a, v FROM t, LATERAL \
             (SELECT v FROM u WHERE k <= a EXCEPT SELECT v FROM u WHERE v = a)",
            &["1|2", "2|1", "2|3", "3|1", "3|2"],
        ),
        (
            "SELECT a, c, m FROM t, LATERAL (SELECT count(*) c FROM u WHERE k <= a) x, \
             LATERAL (SELECT max(v) m FROM u WHERE v <= x.c + a) y",
            &["1|2|3", "2|3|5", "3|3|5", "|0|"],
        ),
    ])
    .await
}

/// DataFusion's own rule groups a `DISTINCT` by the columns of the condition, which made
/// duplicates, and adds the row of an aggregate over no rows only above the `HAVING`.
#[tokio::test]
async fn distinct_rows_and_having_see_the_rows_of_each_outer_row() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a, k FROM t, LATERAL (SELECT DISTINCT k FROM u WHERE v <= a + 1)",
            &["1|1", "2|1", "2|2", "3|1", "3|2", "3|4"],
        ),
        (
            "SELECT a, k FROM t, LATERAL (SELECT DISTINCT k FROM u WHERE k = a)",
            &["1|1", "2|2"],
        ),
        (
            "SELECT a, c FROM t, LATERAL (SELECT count(*) c FROM u WHERE k = a HAVING count(*) > 1)",
            &["1|2"],
        ),
        (
            "SELECT a, c FROM t, LATERAL (SELECT count(*) c FROM u WHERE k = a HAVING count(*) = 0)",
            &["3|0", "|0"],
        ),
        (
            "SELECT a, n FROM t, LATERAL \
             (SELECT count(c) n FROM (SELECT count(*) c FROM u WHERE k = a))",
            &["1|1", "2|1", "3|1", "|1"],
        ),
    ])
    .await
}

/// The rows of the outer relation are read twice, and would differ.
#[tokio::test]
async fn an_outer_relation_with_random_rows_is_rejected() -> Result<()> {
    let tables = Tables::with_server_rules()?;
    let query =
        "SELECT * FROM (SELECT rand() a) t, LATERAL (SELECT count(*) FROM range(3) WHERE id < a)";
    let error = tables.sql(query).await.err().map(|e| e.to_string());
    assert!(error.is_some_and(|e| e.contains("rand()")));
    Ok(())
}

#[tokio::test]
async fn derived_tables_in_a_lateral_query_keep_their_names() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a, x, y FROM t, LATERAL \
             (SELECT * FROM (SELECT k, v FROM u WHERE k = a) AS q) AS l(x, y)",
            &["1|1|1", "1|1|2", "2|2|3"],
        ),
        (
            "SELECT a, y FROM t, LATERAL \
             (SELECT n FROM (SELECT k, v FROM u WHERE k <= a) AS q(m, n)) AS l(y) WHERE a = 2",
            &["2|1", "2|2", "2|3"],
        ),
        (
            "SELECT a, x FROM t LEFT JOIN LATERAL \
             (SELECT v FROM (SELECT v, s FROM u WHERE k = a) AS q) AS l(x) ON x <> 1",
            &["1|2", "2|3", "3|", "|"],
        ),
    ])
    .await
}
