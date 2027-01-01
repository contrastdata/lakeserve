//! The `|>` syntax, whose operators each take the rows of the ones before. The expected rows are Spark 4.1.1's.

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
fn operators_apply_in_order() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "VALUES (1, 'a', 10), (2, 'b', 20) AS t(id, k, v) |> WHERE v > 10",
                vec!["{2, b, 20}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SELECT id, v * 2 AS w |> WHERE w >= 40 |> ORDER BY w DESC |> LIMIT 1",
                vec!["{3, 60}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> EXTEND v + 1 AS x |> SET v = v * 2, v = v + 1 |> DROP k",
                vec!["{1, 21, 11}", "{2, 41, 21}", "{3, 61, 31}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SET V = 0 |> SELECT *",
                vec!["{1, a, 0}", "{2, b, 0}", "{3, a, 0}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AGGREGATE sum(v) AS s, count(*) AS c GROUP BY k",
                vec!["{a, 40, 2}", "{b, 20, 1}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AGGREGATE sum(v) AS s GROUP BY 2 AS kk |> SELECT kk, s",
                vec!["{2, 60}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AGGREGATE sum(v)",
                vec!["{60}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AGGREGATE GROUP BY k",
                vec!["{a}", "{b}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AS a |> JOIN (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) AS b ON a.id = b.id |> SELECT a.id, b.v |> ORDER BY id |> LIMIT 2 OFFSET 1",
                vec!["{2, 20}", "{3, 30}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SELECT id |> UNION ALL SELECT 9",
                vec!["{1}", "{2}", "{3}", "{9}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SELECT id |> EXCEPT SELECT 1 |> INTERSECT VALUES (2), (7)",
                vec!["{2}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> PIVOT (sum(v) FOR k IN ('a', 'b'))",
                vec!["{1, 10, null}", "{2, null, 20}", "{3, 30, null}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SELECT id, v |> UNPIVOT (val FOR name IN (id, v))",
                vec![
                    "{id, 1}", "{id, 2}", "{id, 3}", "{v, 10}", "{v, 20}", "{v, 30}",
                ],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SELECT id, sum(v) OVER w AS s WINDOW w AS (PARTITION BY k)",
                vec!["{1, 40}", "{2, 20}", "{3, 40}"],
            ),
            (
                "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> LEFT JOIN (SELECT 1 AS id, 'x' AS y) USING (id) |> SELECT id, y",
                vec!["{1, x}", "{2, null}", "{3, null}"],
            ),
            (
                "SELECT count(*) FROM (FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> WHERE id > 1)",
                vec!["{2}"],
            ),
            (
                "WITH c AS (FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SELECT id) SELECT max(id) FROM c",
                vec!["{3}"],
            ),
            ("SELECT 1 || 2 AS c, 1 | 2 AS b", vec!["{12, 3}"]),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn some_operators_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // PIPE_OPERATOR_CONTAINS_AGGREGATE_FUNCTION
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SELECT sum(v)",
            // PIPE_OPERATOR_CONTAINS_AGGREGATE_FUNCTION
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> EXTEND sum(v) AS s",
            // PIPE_OPERATOR_AGGREGATE_EXPRESSION_CONTAINS_NO_AGGREGATE_FUNCTION
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AGGREGATE v GROUP BY k",
            // 6
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AGGREGATE sum(v) GROUP BY 7",
            //
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AGGREGATE sum(v) GROUP BY ROLLUP(k)",
            //
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> AGGREGATE sum(v) GROUP BY ALL",
            //
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> ORDER BY id LIMIT 1",
            // UNRESOLVED_COLUMN.WITH_SUGGESTION
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SELECT id |> WHERE v > 1",
            // UNRESOLVED_COLUMN.WITH_SUGGESTION
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> DROP nope",
            // UNRESOLVED_COLUMN.WITH_SUGGESTION
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SET nope = 1",
            //
            "FROM (VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30) AS t(id, k, v)) |> SET t.id = 1",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
