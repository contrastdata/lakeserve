//! Entries of maps and fields of aliases, read by name. The expected rows are Spark 4.1.1's.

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
fn a_name_after_a_map_is_a_key() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for (query, expected) in [
            (
                "SELECT m.a, m.B, m.b, t.m.a FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{5, 6, null, 5}"],
            ),
            (
                "SELECT m.`a` + 1 AS c FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{6}"],
            ),
            (
                "SELECT n.`1`, n.`2` FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{x, null}"],
            ),
            (
                "SELECT s.x.k, s.x.k.z, s.x.nope, s.x.nope.z FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{{7}, 7, null, null}"],
            ),
            (
                "SELECT d.`2024-01-01` FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{2}"],
            ),
            (
                "SELECT l[0].a FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{1}"],
            ),
            (
                "SELECT 1 AS c FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t WHERE m.a = 5",
                vec!["{1}"],
            ),
            (
                "SELECT m.a FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t GROUP BY m.a",
                vec!["{5}"],
            ),
            (
                "SELECT max(m.a) AS c FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t HAVING max(m.a) > 4",
                vec!["{5}"],
            ),
            (
                "SELECT m.a AS c FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t ORDER BY m.a",
                vec!["{5}"],
            ),
            (
                "SELECT transform(l, e -> e.a) FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{[1]}"],
            ),
            (
                "SELECT transform(array(s), e -> e.x.k.z) FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{[7]}"],
            ),
            (
                "SELECT transform(array(s), e -> e.X.k.z) FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
                vec!["{[7]}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // INVALID_EXTRACT_BASE_FIELD_TYPE
            "SELECT m.a.b FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT l.a FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
            // CAST_INVALID_INPUT
            "SELECT n.a FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
            // FIELD_NOT_FOUND
            "SELECT s.nope FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn a_malformed_key_is_null_without_ansi_mode() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for (query, expected) in [(
            "SELECT n.a, n.`1` FROM (SELECT map('a', 5, 'B', 6) AS m, map(1, 'x') AS n, named_struct('x', map('k', named_struct('z', 7))) AS s, array(map('a', 1)) AS l, map(DATE '2024-01-01', 2) AS d) t",
            vec!["{null, x}"],
        )] {
            assert_eq!(rows(&tables, false, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn a_group_is_kept_by_a_field_of_an_alias() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for (query, expected) in [
            (
                "SELECT named_struct('x', max(a)) AS s FROM VALUES (1, 'x'), (2, 'y') t(a, b) HAVING s.x > 1",
                vec!["{{2}}"],
            ),
            (
                "SELECT named_struct('x', max(a)) AS s FROM VALUES (1, 'x'), (2, 'y') t(a, b) HAVING s.x > 5",
                vec![],
            ),
            (
                "SELECT map('k', max(a)) AS s FROM VALUES (1, 'x'), (2, 'y') t(a, b) HAVING s.k > 1",
                vec!["{{k -> 2}}"],
            ),
            (
                "SELECT a, named_struct('x', a) AS s FROM VALUES (1, 'x'), (2, 'y') t(a, b) GROUP BY a HAVING s.x > 1",
                vec!["{2, {2}}"],
            ),
            (
                "SELECT named_struct('x', a) AS s, count(*) FROM VALUES (1, 'x'), (2, 'y') t(a, b) GROUP BY s HAVING s.x > 1",
                vec!["{{2}, 1}"],
            ),
            (
                "SELECT max(s.a) AS s FROM VALUES (1, 'x'), (2, 'y') s(a, b) GROUP BY s.b HAVING s.b = 'x'",
                vec!["{1}"],
            ),
            (
                "SELECT max(t.a) AS a FROM VALUES (1, 'x'), (2, 'y') t(a, b) GROUP BY t.b HAVING t.b = 'x'",
                vec!["{1}"],
            ),
            (
                "SELECT max(v.a) AS b, v.b AS v FROM VALUES (1, 'x'), (2, 'y') v(a, b) GROUP BY v.b HAVING v.b = 'x'",
                vec!["{1, x}"],
            ),
            (
                "SELECT named_struct('x', a) AS s, s.x + 1 AS y FROM VALUES (1, 'x'), (2, 'y') t(a, b)",
                vec!["{{1}, 2}", "{{2}, 3}"],
            ),
            (
                "SELECT map('k', a) AS s, s.k + 1 AS y FROM VALUES (1, 'x'), (2, 'y') t(a, b)",
                vec!["{{k -> 1}, 2}", "{{k -> 2}, 3}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // FIELD_NOT_FOUND
            "SELECT named_struct('x', max(a)) AS s FROM VALUES (1, 'x'), (2, 'y') t(a, b) HAVING s.nope > 1",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
