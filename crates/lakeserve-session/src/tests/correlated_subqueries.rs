//! Correlated subqueries in expressions, with the rows that Spark 4.1.1 returns.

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
async fn predicates_with_an_aggregate_or_a_limit() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a FROM t WHERE EXISTS (SELECT count(*) FROM u WHERE k = a)",
            &["", "1", "2", "3"],
        ),
        (
            "SELECT a FROM t WHERE NOT EXISTS (SELECT count(*) FROM u WHERE k = a HAVING count(*) > 1)",
            &["", "2", "3"],
        ),
        (
            "SELECT a FROM t WHERE a IN (SELECT count(*) FROM u WHERE k = a)",
            &[],
        ),
        (
            "SELECT a FROM t WHERE a NOT IN (SELECT count(*) + 1 FROM u WHERE k = a)",
            &["1", "3"],
        ),
        (
            "SELECT a, a IN (SELECT count(*) + 1 FROM u WHERE k = a) AS x FROM t",
            &["1|false", "2|true", "3|false", "|false"],
        ),
        (
            "SELECT a, a NOT IN (SELECT v FROM u WHERE k <= a ORDER BY v LIMIT 2) AS x FROM t",
            &["1|false", "2|false", "3|true", "|true"],
        ),
        (
            "SELECT a FROM t WHERE a IN (SELECT k FROM u WHERE k = a LIMIT 1)",
            &["1", "2"],
        ),
        (
            "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = a LIMIT 1 OFFSET 1)",
            &["1"],
        ),
        (
            "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE k = a LIMIT 1 OFFSET 1)",
            &["", "2", "3"],
        ),
        (
            "SELECT a FROM t WHERE b > 100 OR EXISTS (SELECT max(v) FROM u WHERE k = a HAVING max(v) > 2)",
            &["2"],
        ),
        (
            "SELECT a, (SELECT sum(v) FROM u JOIN (SELECT a AS c) ON k = c) AS x FROM t",
            &["1|3", "2|3", "3|", "|"],
        ),
        (
            "SELECT a, (SELECT max(v) FROM u LEFT JOIN (SELECT 2 AS c) ON k = c AND v < b) AS x FROM t",
            &["1|5", "2|5", "3|5", "|5"],
        ),
        (
            "SELECT a FROM t WHERE b = (SELECT max(b) FROM t AS s WHERE s.a <= t.a) AND a IN (SELECT count(*) FROM u WHERE k <= t.a)",
            &["3"],
        ),
        (
            "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE k = a AND v IN (SELECT count(*) FROM u AS w WHERE w.k = u.k))",
            &["1"],
        ),
        (
            "SELECT a, EXISTS (SELECT 1 FROM u WHERE k = a GROUP BY s HAVING count(*) > 5) AS x FROM t",
            &["1|false", "2|false", "3|false", "|false"],
        ),
    ])
    .await
}

#[tokio::test]
async fn predicates_with_a_set_operation_or_nulls() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a FROM t WHERE a IN (SELECT v FROM u WHERE k <= a INTERSECT SELECT k FROM u)",
            &["1", "2"],
        ),
        (
            "SELECT a FROM t WHERE a IN (SELECT v FROM u WHERE k <= a UNION ALL SELECT k + 1 FROM u WHERE v = b / 10)",
            &["1", "2", "3"],
        ),
        (
            "SELECT a FROM t WHERE a NOT IN (SELECT CASE WHEN v = 2 THEN NULL ELSE v END FROM u WHERE k <= a)",
            &[""],
        ),
    ])
    .await
}

#[tokio::test]
async fn scalar_subqueries_of_the_outer_row_alone() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a, (SELECT a) AS x FROM t",
            &["1|1", "2|2", "3|3", "|"],
        ),
        (
            "SELECT a, (SELECT a WHERE a > 1) AS x FROM t",
            &["1|", "2|2", "3|3", "|"],
        ),
        (
            "SELECT a, (WITH w AS (SELECT 1 AS c) SELECT a + c FROM w) AS x FROM t",
            &["1|2", "2|3", "3|4", "|"],
        ),
    ])
    .await
}

#[tokio::test]
async fn scalar_subqueries_of_more_than_one_operator() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a, (SELECT sum(c) FROM (SELECT v AS c FROM u WHERE k = a UNION ALL SELECT k AS c FROM u WHERE v = b / 10)) AS x FROM t",
            &["1|4", "2|4", "3|2", "|"],
        ),
        (
            "SELECT a FROM t WHERE a <= (SELECT count(c) FROM (SELECT v AS c FROM u WHERE k <= a UNION ALL SELECT k AS c FROM u WHERE v = b / 10))",
            &["1", "2", "3"],
        ),
        (
            "SELECT a, (SELECT sum(c) FROM (SELECT count(*) AS c FROM u WHERE k = a)) AS x FROM t",
            &["1|2", "2|1", "3|0", "|0"],
        ),
        (
            "SELECT a, (SELECT count(*) FROM (SELECT count(*) AS c FROM u WHERE k = a)) AS x FROM t",
            &["1|1", "2|1", "3|1", "|1"],
        ),
        (
            "SELECT a, (SELECT max(n) FROM (SELECT row_number() OVER (ORDER BY v) AS n FROM u WHERE k <= a)) AS x FROM t",
            &["1|2", "2|3", "3|3", "|"],
        ),
    ])
    .await
}

#[tokio::test]
async fn subqueries_of_groups() -> Result<()> {
    assert_rows(&[
        (
            "SELECT a, (SELECT count(*) FROM u WHERE k = a AND v = 1 GROUP BY v) AS x FROM t",
            &["1|1", "2|", "3|", "|"],
        ),
        (
            "SELECT a FROM t GROUP BY a HAVING (SELECT a = 1)",
            &["1"],
        ),
        (
            "SELECT a, sum(b) AS x FROM t GROUP BY a HAVING sum(b) > (SELECT max(v) FROM u WHERE v < a)",
            &["2|20", "3|30"],
        ),
        (
            "SELECT a FROM t GROUP BY a HAVING max(b) = (SELECT 20 WHERE max(b) = 20)",
            &["2"],
        ),
    ])
    .await
}

#[tokio::test]
async fn a_group_of_other_rows_makes_a_scalar_subquery_fail() -> Result<()> {
    let tables = Tables::with_server_rules()?;
    for query in [
        "SELECT a, (SELECT count(*) FROM u WHERE k = a GROUP BY v) AS x FROM t",
        "SELECT a, (SELECT count(*) FROM u WHERE k > a GROUP BY k) AS x FROM t",
        "SELECT a, (SELECT max(v) FROM (SELECT k + 1 AS j, v FROM u) WHERE j > a GROUP BY j) AS x \
         FROM t",
    ] {
        let Err(error) = tables.sql(&format!("{RELATIONS} {query}")).await else {
            return Err(format!("two rows for a = 1: {query}").into());
        };
        let error = error.to_string();
        assert!(error.contains("SCALAR_SUBQUERY_TOO_MANY_ROWS"), "{error}");
    }
    assert_rows(&[
        (
            "SELECT a, (SELECT count(*) FROM u WHERE k > a GROUP BY k) AS x FROM t WHERE a >= 2",
            &["2|1", "3|1"],
        ),
        (
            "SELECT a, (SELECT max(v) FROM (SELECT k + 1 AS j, v FROM u) WHERE j = a GROUP BY j) \
             AS x FROM t",
            &["1|", "2|2", "3|3", "|"],
        ),
    ])
    .await
}

#[tokio::test]
async fn exists_with_a_limit_over_maps() -> Result<()> {
    assert_rows(&[(
        "SELECT x.m[1] FROM (SELECT map(1, a) AS m FROM t) x WHERE EXISTS \
         (SELECT * FROM (SELECT map(1, k) AS n FROM u) y WHERE x.m[1] = y.n[1] LIMIT 1)",
        &["1", "2"],
    )])
    .await
}

#[tokio::test]
async fn an_equality_beside_a_null_safe_one_does_not_match_nulls() -> Result<()> {
    assert_rows(&[
        (
            "SELECT l.b FROM t l JOIN t r ON l.b <=> r.b WHERE l.a = r.a",
            &["10", "20", "30"],
        ),
        (
            "SELECT l.b FROM t l JOIN t m ON l.a <=> m.a JOIN t r ON l.b = r.b",
            &["10", "20", "30", "5"],
        ),
        (
            "SELECT l.b FROM t l JOIN t m ON l.a = m.a JOIN t r ON l.a <=> r.a",
            &["10", "20", "30"],
        ),
        (
            "SELECT b FROM t WHERE a = (SELECT DISTINCT k FROM u WHERE v <= b AND k IS NULL)",
            &[],
        ),
        (
            "SELECT b FROM t WHERE a = (SELECT DISTINCT k FROM u WHERE v < b ORDER BY k LIMIT 1)",
            &[],
        ),
    ])
    .await
}
