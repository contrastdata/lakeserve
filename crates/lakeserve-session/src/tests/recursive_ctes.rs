//! Recursive common table expressions, with the rows and errors of Spark 4.1.1.

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;

use super::tables::{Result, Tables, on_server_stack, rows_of};
use crate::optimizer::{default_analyzer_rules, default_optimizer_rules};

/// A session that optimizes queries as a server's does.
fn server_tables() -> Result<Tables> {
    let mut tables = Tables::new()?;
    tables.session = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tables.session.state())
            .with_analyzer_rules(default_analyzer_rules())
            .with_optimizer_rules(default_optimizer_rules())
            .build(),
    );
    Ok(tables)
}

/// The rows of `sql`, sorted.
async fn sorted(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    let mut rows = rows_of(&tables.sql(sql).await?)?;
    rows.sort();
    Ok(rows)
}

/// Checks that `WITH RECURSIVE {query}` returns `expected`, in any order.
async fn check(tables: &Tables, query: &str, expected: &[&str]) -> Result<()> {
    let sql = format!("WITH RECURSIVE {query}");
    let rows = sorted(tables, &sql)
        .await
        .map_err(|e| format!("{sql}: {e}"))?;
    let mut expected = expected.to_vec();
    expected.sort();
    assert_eq!(rows, expected, "{sql}");
    Ok(())
}

/// Checks that `sql` fails with `error`.
async fn check_error(tables: &Tables, sql: &str, error: &str) -> Result<()> {
    let Err(e) = sorted(tables, sql).await else {
        return Err(format!("{sql} succeeded").into());
    };
    assert!(e.to_string().contains(error), "{sql}: {e}");
    Ok(())
}

#[test]
fn a_recursive_term_reads_the_previous_iteration() -> Result<()> {
    on_server_stack(|| async {
        let tables = server_tables()?;
        for (query, expected) in [
            (
                "r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) SELECT * FROM r",
                &["1", "2", "3", "4"][..],
            ),
            (
                "r AS (SELECT 1 AS n UNION ALL SELECT n + 1 AS q FROM r WHERE n < 3) SELECT r.n FROM r",
                &["1", "2", "3"],
            ),
            (
                "r(n) AS (VALUES (1), (2) UNION ALL SELECT n + 2 FROM r WHERE n < 4) SELECT * FROM r",
                &["1", "2", "3", "4", "5"],
            ),
            // An anchor without rows ends the recursion.
            (
                "r(n) AS (SELECT 1 WHERE false UNION ALL SELECT n + 1 FROM r) SELECT * FROM r",
                &[],
            ),
            // A definition that does not refer to itself is an ordinary query.
            ("r(n) AS (SELECT 1 UNION SELECT 1) SELECT * FROM r", &["1"]),
            // The query reads the CTE more than once.
            (
                "r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 4) \
                 SELECT a.n, b.n AS m FROM r a JOIN r b ON a.n = b.n + 1 WHERE a.n IN (SELECT n FROM r)",
                &["2|1", "3|2", "4|3"],
            ),
            // One CTE reads another, and one stands in the recursive term of another.
            (
                "a(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM a WHERE n < 3), \
                 b(m) AS (SELECT n FROM a UNION ALL SELECT m + 10 FROM b WHERE m < 10) \
                 SELECT * FROM b",
                &["1", "11", "12", "13", "2", "3"],
            ),
            (
                "r(n) AS (SELECT 1 UNION ALL SELECT * FROM ( \
                   WITH RECURSIVE r(n) AS (SELECT 5 UNION ALL SELECT n + 1 FROM r WHERE n < 7) \
                   SELECT n FROM r)) SELECT * FROM r",
                &["1", "5", "6", "7"],
            ),
            // The definition has a `WITH` clause of its own.
            (
                "r(n) AS (WITH q AS (SELECT 1 AS x) SELECT x FROM q \
                   UNION ALL SELECT n + x FROM r, q WHERE n < 3) SELECT * FROM r",
                &["1", "2", "3"],
            ),
        ] {
            check(&tables, query, expected).await?;
        }
        Ok(())
    })
}

#[test]
fn a_recursive_term_may_refer_to_its_cte_anywhere_but_where_spark_rejects_it() -> Result<()> {
    on_server_stack(|| async {
        let tables = server_tables()?;
        for (term, expected) in [
            // More than once.
            (
                "SELECT a.n + b.n FROM r a JOIN r b ON a.n = b.n WHERE a.n < 8",
                &["1", "2", "4", "8"][..],
            ),
            (
                "(SELECT n + 1 FROM r WHERE n < 3 UNION ALL SELECT n + 2 FROM r WHERE n < 3)",
                &["1", "2", "3", "3", "4"],
            ),
            // In a subquery.
            (
                "SELECT n + 1 FROM r WHERE n < 4 AND n IN (SELECT n FROM r)",
                &["1", "2", "3", "4"],
            ),
            (
                "SELECT n + 1 FROM r WHERE NOT EXISTS (SELECT 1 FROM r b WHERE b.n > 2)",
                &["1", "2", "3"],
            ),
            // A scalar subquery has a value for each iteration.
            (
                "SELECT (SELECT n + 1 FROM r) FROM VALUES (1) t(x) WHERE (SELECT n FROM r) < 3",
                &["1", "2", "3"],
            ),
            (
                "SELECT n + (SELECT max(x) FROM VALUES (1), (2) t(x)) FROM r WHERE n < 4",
                &["1", "3", "5"],
            ),
            (
                "SELECT DISTINCT n + x FROM r, VALUES (1), (1) t(x) WHERE n < 3",
                &["1", "2", "3"],
            ),
            (
                "SELECT n FROM (SELECT n + 1 AS n FROM r WHERE n < 4 LIMIT 1)",
                &["1", "2", "3", "4"],
            ),
            (
                "SELECT n FROM (SELECT 2 AS n EXCEPT SELECT n FROM r)",
                &["1", "2"],
            ),
            (
                "SELECT n FROM (SELECT n + 1 AS n FROM r INTERSECT ALL SELECT * FROM VALUES (2), (3))",
                &["1", "2", "3"],
            ),
            (
                "SELECT r.n + 1 FROM r LEFT JOIN VALUES (1) t(x) ON r.n = t.x WHERE r.n < 3",
                &["1", "2", "3"],
            ),
            (
                "SELECT x FROM r LATERAL VIEW explode(array(n + 1)) t AS x WHERE n < 3",
                &["1", "2", "3"],
            ),
        ] {
            let query = format!("r(n) AS (SELECT 1 UNION ALL {term}) SELECT * FROM r");
            check(&tables, &query, expected).await?;
        }
        for term in [
            "SELECT max(n) + 1 FROM r WHERE n < 4",
            "SELECT n + 1 FROM r WHERE n < (SELECT max(n) + 1 FROM r)",
            "SELECT row_number() OVER (ORDER BY n) FROM r",
            "SELECT n FROM (SELECT n + 1 AS n FROM r ORDER BY n)",
            "SELECT r.n FROM VALUES (1) t(x) LEFT JOIN r ON r.n = t.x",
            "SELECT r.n FROM r RIGHT JOIN VALUES (1) t(x) ON r.n = t.x",
            "SELECT r.n FROM r FULL JOIN VALUES (1) t(x) ON r.n = t.x",
            "SELECT x FROM VALUES (1) t(x) LEFT ANTI JOIN r ON r.n = t.x",
        ] {
            let query =
                format!("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL {term}) SELECT * FROM r");
            check_error(&tables, &query, "[INVALID_RECURSIVE_REFERENCE.PLACE]").await?;
        }
        for (definition, error) in [
            (
                "SELECT n + 1 FROM r UNION ALL SELECT 1",
                "[INVALID_RECURSIVE_CTE]",
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM r LIMIT 5",
                "[INVALID_RECURSIVE_CTE]",
            ),
            (
                "SELECT 1 UNION ALL SELECT n FROM r UNION ALL SELECT 2",
                "[INVALID_RECURSIVE_CTE]",
            ),
            ("SELECT 1 EXCEPT SELECT n FROM r", "[INVALID_RECURSIVE_CTE]"),
            ("SELECT n FROM r", "[INVALID_RECURSIVE_CTE]"),
            (
                "SELECT 1 UNION SELECT n FROM r",
                "[UNION_NOT_SUPPORTED_IN_RECURSIVE_CTE]",
            ),
            (
                "SELECT 1 UNION ALL SELECT n, 2 FROM r",
                "[NUM_COLUMNS_MISMATCH]",
            ),
        ] {
            check_error(
                &tables,
                &format!("WITH RECURSIVE r(n) AS ({definition}) SELECT * FROM r"),
                error,
            )
            .await?;
        }
        let correlated = "SELECT x, (WITH RECURSIVE r(n) AS \
             (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < t.x) SELECT sum(n) FROM r) \
             FROM VALUES (1), (3) t(x)";
        let error = "ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED";
        check_error(&tables, correlated, error).await?;
        // Without `RECURSIVE` the name is that of a table.
        let table = "WITH r(n) AS (SELECT 1 UNION ALL SELECT n FROM r) SELECT * FROM r";
        check_error(&tables, table, "[TABLE_OR_VIEW_NOT_FOUND]").await?;
        Ok(())
    })
}

#[test]
fn the_anchor_decides_the_types_of_a_recursive_cte() -> Result<()> {
    on_server_stack(|| async {
        let tables = server_tables()?;
        for (query, expected) in [
            (
                "r(n) AS (SELECT 1L UNION ALL SELECT CAST(n + 1 AS INT) FROM r WHERE n < 2) \
                 SELECT n, typeof(n) FROM r",
                &["1|bigint", "2|bigint"][..],
            ),
            // The anchor has no nulls, and the recursive term does.
            (
                "r(n, a) AS (SELECT 1, array(1) UNION ALL \
                   SELECT CAST(NULL AS INT), array(2, NULL) FROM r WHERE n < 2) \
                 SELECT n IS NULL AS n, element_at(a, -1) IS NULL AS a FROM r",
                &["false|false", "true|true"],
            ),
            // Structs meet by the position of their fields.
            (
                "r(a) AS (SELECT struct(1 AS x, 'k' AS y) UNION ALL \
                   SELECT struct(a.x + 1 AS x, a.y AS z) FROM r WHERE a.x < 2) \
                 SELECT a.x, a.y FROM r",
                &["1|k", "2|k"],
            ),
        ] {
            check(&tables, query, expected).await?;
        }
        for (anchor, term, types) in [
            ("1", "n + 1L", r#""INT" and "BIGINT""#),
            ("1", "'x'", r#""INT" and "STRING""#),
            ("1.0", "n * 1.5", r#""DECIMAL(2,1)" and "DECIMAL(5,2)""#),
            ("NULL", "1", r#""VOID" and "INT""#),
        ] {
            let query = format!(
                "WITH RECURSIVE r(n) AS (SELECT {anchor} UNION ALL SELECT {term} FROM r) SELECT * FROM r"
            );
            let error = format!(
                "[CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE] Failed to merge incompatible data types {types}"
            );
            check_error(&tables, &query, &error).await?;
        }
        Ok(())
    })
}

#[test]
fn a_recursion_ends_at_a_limit() -> Result<()> {
    on_server_stack(|| async {
        let tables = server_tables()?;
        let endless = "AS (SELECT 1 UNION ALL SELECT n + 1 FROM r)";
        let levels = "[RECURSION_LEVEL_LIMIT_EXCEEDED] Recursion level limit";
        let to =
            |last: usize| format!("AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < {last})");
        let count = "SELECT count(*) FROM r";
        check(&tables, &format!("r(n) {} {count}", to(100)), &["100"]).await?;
        check_error(
            &tables,
            &format!("WITH RECURSIVE r(n) {} {count}", to(101)),
            levels,
        )
        .await?;
        let more = "r(n) MAX RECURSION LEVEL 150";
        check(&tables, &format!("{more} {} {count}", to(150)), &["150"]).await?;
        check_error(
            &tables,
            &format!("WITH RECURSIVE {more} {} {count}", to(151)),
            levels,
        )
        .await?;

        // A `LIMIT` on the CTE ends the recursion, and says how many rows it may have.
        for query in [
            "SELECT * FROM r LIMIT 3",
            "SELECT n + 0 FROM r LIMIT 3",
            "SELECT * FROM (SELECT * FROM r LIMIT 3)",
        ] {
            check(
                &tables,
                &format!("r(n) {endless} {query}"),
                &["1", "2", "3"],
            )
            .await?;
        }
        check_error(
            &tables,
            &format!("WITH RECURSIVE r(n) {endless} SELECT * FROM r LIMIT 101"),
            levels,
        )
        .await?;
        let rows = "AS (SELECT id FROM range(0, 600000) UNION ALL SELECT n + 600000 FROM r)";
        check(
            &tables,
            &format!("r(n) {rows} SELECT count(*) FROM (SELECT * FROM r LIMIT 1300000)"),
            &["1300000"],
        )
        .await?;
        check_error(
            &tables,
            &format!("WITH RECURSIVE r(n) {rows} {count}"),
            "[RECURSION_ROW_LIMIT_EXCEEDED] Recursion row limit 1000000",
        )
        .await?;
        Ok(())
    })
}

#[test]
fn a_recursion_follows_the_edges_of_a_table() -> Result<()> {
    on_server_stack(|| async {
        let tables = server_tables()?;
        tables
            .create("nodes", "id BIGINT, parent BIGINT, name STRING", "parquet")
            .await?;
        tables
            .sql(
                "INSERT INTO nodes VALUES (1, NULL, 'root'), (2, 1, 'a'), (3, 1, 'b'), \
                 (4, 2, 'c'), (5, 4, 'd'), (9, 9, 'loop')",
            )
            .await?;
        check(
            &tables,
            "tree AS (SELECT id, name AS path, 0 AS depth FROM nodes WHERE parent IS NULL \
               UNION ALL SELECT n.id, concat(t.path, '/', n.name), t.depth + 1 \
                 FROM nodes n JOIN tree t ON n.parent = t.id) \
             SELECT path, depth FROM tree",
            &[
                "root|0",
                "root/a|1",
                "root/b|1",
                "root/a/c|2",
                "root/a/c/d|3",
            ],
        )
        .await?;
        // A CTE of the recursive term that it reads twice, over the rows of the iteration.
        check(
            &tables,
            "walk(id, depth) AS (SELECT 1L, 0 UNION ALL SELECT * FROM ( \
               WITH next AS (SELECT n.id, w.depth + 1 AS depth, count_of.c \
                 FROM walk w JOIN nodes n ON n.parent = w.id \
                 JOIN (SELECT parent, count(*) AS c FROM nodes GROUP BY parent) count_of \
                   ON count_of.parent = w.id) \
               SELECT x.id, x.depth FROM next x JOIN next y ON x.id = y.id AND x.c = y.c)) \
             SELECT id, depth FROM walk",
            &["1|0", "2|1", "3|1", "4|2", "5|3"],
        )
        .await?;
        check_error(
            &tables,
            "WITH RECURSIVE walk(id) AS (SELECT 9L UNION ALL \
               SELECT n.id FROM nodes n JOIN walk w ON n.parent = w.id) SELECT * FROM walk",
            "[RECURSION_LEVEL_LIMIT_EXCEEDED]",
        )
        .await?;
        Ok(())
    })
}
