//! Functions whose bodies are SQL and that a catalog keeps. The expected rows, names and errors are
//! Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

async fn run(tables: &Tables, statements: &[&str]) -> Result<()> {
    for statement in statements {
        rows(tables, statement).await?;
    }
    Ok(())
}

async fn assert_rows(tables: &Tables, expected: &[(&str, &[&str])]) -> Result<()> {
    for (sql, expected) in expected {
        assert_eq!(rows(tables, sql).await?, *expected, "{sql}");
    }
    Ok(())
}

async fn assert_fails(tables: &Tables, expected: &[(&str, &str)]) -> Result<()> {
    for (sql, expected) in expected {
        match rows(tables, sql).await {
            Ok(rows) => return Err(format!("{sql} gave {rows:?}").into()),
            Err(error) => assert!(error.to_string().contains(expected), "{error}"),
        }
    }
    Ok(())
}

/// The names of the columns of a query.
async fn names(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    let batches = tables.sql(sql).await?;
    let schema = batches.first().ok_or("no batch")?.schema();
    Ok((schema.fields().iter())
        .map(|field| field.name().clone())
        .collect())
}

#[test]
fn a_call_finds_the_function_of_its_database() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        run(
            &tables,
            &[
                "CREATE FUNCTION Plus(x INT, y INT DEFAULT 1) RETURNS INT COMMENT 'adds' \
                 RETURN x + y",
                "CREATE FUNCTION pairs() RETURNS TABLE(a INT, b INT) RETURN SELECT 1, 2",
                "CREATE DATABASE d2",
                "CREATE FUNCTION d2.g(x INT) RETURNS INT RETURN x * 2",
                "CREATE FUNCTION abs(x INT) RETURNS INT RETURN 7",
                "CREATE TABLE t (a INT) USING parquet",
                "INSERT INTO t VALUES (1), (2)",
            ],
        )
        .await?;
        assert_rows(
            &tables,
            &[
                (
                    "SELECT plus(2), PLUS(2, 5), default.plus(y => 3, x => 1)",
                    &["3|7|4"],
                ),
                ("SELECT d2.g(4)", &["8"]),
                ("SELECT * FROM pairs()", &["1|2"]),
                ("SELECT p.b, pairs.a FROM pairs() p, pairs()", &["2|1"]),
                ("SELECT abs(-1), default.abs(-1)", &["1|7"]),
                (
                    "SELECT sum(default.plus(a)), default.plus(sum(a)) FROM t",
                    &["5|4"],
                ),
                (
                    "SELECT a FROM t GROUP BY a HAVING default.plus(a) > 2",
                    &["2"],
                ),
            ],
        )
        .await?;
        let name = names(&tables, "SELECT Plus(2, 5)").await?;
        assert!(name[0].ends_with(".default.plus(2, 5)"), "{name:?}");
        assert_fails(
            &tables,
            &[
                (
                    "SELECT g(4)",
                    "[UNRESOLVED_ROUTINE] Cannot resolve routine `g`",
                ),
                (
                    "SELECT default.nope(4)",
                    "[UNRESOLVED_ROUTINE] Cannot resolve routine `default`.`nope` on search path \
                     [`system`.`builtin`, `system`.`session`, ",
                ),
                ("SELECT nodb.nope(4)", "routine `nodb`.`nope`"),
                ("SELECT default.sin(1)", "routine `default`.`sin`"),
                (
                    "SELECT plus()",
                    ".`default`.`plus` requires [1, 2] parameters",
                ),
                (
                    "SELECT plus(DISTINCT 1)",
                    ".`default`.`plus` does not support DISTINCT",
                ),
                ("SELECT pairs()", "[NOT_A_SCALAR_FUNCTION]"),
                ("SELECT * FROM plus(1)", "[NOT_A_TABLE_FUNCTION]"),
                (
                    "SELECT * FROM nope(1)",
                    "[UNRESOLVABLE_TABLE_VALUED_FUNCTION]",
                ),
            ],
        )
        .await?;
        run(&tables, &["USE d2"]).await?;
        assert_rows(&tables, &[("SELECT g(4)", &["8"])]).await?;
        assert_fails(&tables, &[("SELECT plus(4)", "[UNRESOLVED_ROUTINE]")]).await
    })
}

#[test]
fn functions_are_created_and_dropped() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        run(
            &tables,
            &[
                "CREATE FUNCTION f(x INT) RETURNS INT RETURN x + 1",
                "CREATE FUNCTION IF NOT EXISTS f(x INT) RETURNS INT RETURN x + 5",
                "CREATE FUNCTION ff(x INT) RETURNS INT RETURN f(f(x))",
                "CREATE VIEW v AS SELECT f(1) AS a",
            ],
        )
        .await?;
        assert_rows(&tables, &[("SELECT f(1), ff(1)", &["2|3"])]).await?;
        assert_fails(
            &tables,
            &[
                (
                    "CREATE FUNCTION f(x INT) RETURNS INT RETURN x",
                    "[ROUTINE_ALREADY_EXISTS] Cannot create the routine `default`.`f`",
                ),
                (
                    "CREATE FUNCTION nodb.f(x INT) RETURNS INT RETURN x",
                    "[SCHEMA_NOT_FOUND]",
                ),
                (
                    "CREATE FUNCTION h(x INT) RETURNS INT RETURN y",
                    "[UNRESOLVED_COLUMN",
                ),
                (
                    "CREATE FUNCTION IF NOT EXISTS f(x INT) RETURNS INT RETURN y",
                    "[UNRESOLVED_COLUMN",
                ),
                (
                    "CREATE FUNCTION h(x INT) RETURNS INT RETURN h(x)",
                    "[UNRESOLVED_ROUTINE]",
                ),
                (
                    "CREATE FUNCTION h(x INT, X INT) RETURNS INT RETURN x",
                    "[DUPLICATE_ROUTINE_PARAMETER_NAMES]",
                ),
                (
                    "CREATE OR REPLACE FUNCTION f(x INT) RETURNS INT RETURN ff(x)",
                    ".default.ff -> ",
                ),
            ],
        )
        .await?;
        run(
            &tables,
            &["CREATE OR REPLACE FUNCTION f(x INT) RETURNS INT RETURN x + 2"],
        )
        .await?;
        assert_rows(
            &tables,
            &[
                ("SELECT f(1), ff(1)", &["3|5"]),
                ("SELECT * FROM v", &["3"]),
            ],
        )
        .await?;
        let described = rows(&tables, "DESCRIBE FUNCTION f").await?;
        assert!(described[0].ends_with(".default.f"), "{described:?}");
        assert_eq!(
            described[1..],
            ["Class: sqlFunction.", "Usage: f(x INT) RETURNS INT"]
        );
        run(
            &tables,
            &[
                "CREATE TEMPORARY FUNCTION temp(x INT) RETURNS INT RETURN x",
                "CREATE DATABASE d2",
                "CREATE FUNCTION d2.g(x INT) RETURNS INT RETURN x * 2",
                "REFRESH FUNCTION f",
            ],
        )
        .await?;
        let listed = rows(&tables, "SHOW USER FUNCTIONS").await?;
        assert_eq!(listed.len(), 3, "{listed:?}");
        assert!(listed[0].ends_with(".default.f") && listed[1].ends_with(".default.ff"));
        let listed = rows(&tables, "SHOW FUNCTIONS IN d2 LIKE 'g'").await?;
        assert!(
            listed.len() == 1 && listed[0].ends_with(".d2.g"),
            "{listed:?}"
        );
        let database = rows(&tables, "DESCRIBE DATABASE EXTENDED d2").await?;
        assert!(
            database.contains(&"Properties|".to_string()),
            "{database:?}"
        );
        let hint = "'DROP FUNCTION' expects a persistent function. Please use fully qualified";
        assert_fails(
            &tables,
            &[
                ("DROP FUNCTION temp", hint),
                ("DROP FUNCTION abs", hint),
                (
                    "DROP TEMPORARY FUNCTION abs",
                    "Cannot drop built-in function 'abs'.",
                ),
                (
                    "DROP TEMPORARY FUNCTION f",
                    "[ROUTINE_NOT_FOUND] The routine `f`",
                ),
                (
                    "DROP TEMPORARY FUNCTION default.f",
                    "[INVALID_SQL_SYNTAX.MULTI_PART_NAME]",
                ),
                ("DROP FUNCTION default.nope", "[UNRESOLVED_ROUTINE]"),
                ("DROP FUNCTION nodb.nope", "[UNRESOLVED_ROUTINE]"),
                ("DESCRIBE FUNCTION nope", "[UNRESOLVED_ROUTINE]"),
                ("REFRESH FUNCTION nope", "[UNRESOLVED_ROUTINE]"),
                (
                    "REFRESH FUNCTION abs",
                    "'REFRESH FUNCTION' expects a persistent function",
                ),
                ("DROP DATABASE d2", "[SCHEMA_NOT_EMPTY]"),
            ],
        )
        .await?;
        run(
            &tables,
            &[
                "DROP FUNCTION f",
                "DROP FUNCTION IF EXISTS f",
                "DROP FUNCTION IF EXISTS nodb.f",
                "DROP FUNCTION d2.g",
                "DROP DATABASE d2",
            ],
        )
        .await?;
        for query in ["SELECT f(1)", "SELECT ff(1)", "SELECT * FROM v"] {
            assert_fails(&tables, &[(query, "[UNRESOLVED_ROUTINE]")]).await?;
        }
        Ok(())
    })
}

/// A function of a catalog means the same whatever its caller's session has. In Spark, the names of
/// tables in it are of the caller's database, and temporary functions take the place of others.
#[test]
fn a_function_keeps_its_meaning() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        run(
            &tables,
            &[
                "CREATE TABLE t (a INT) USING parquet",
                "INSERT INTO t VALUES (1), (2)",
                "CREATE FUNCTION total() RETURNS BIGINT RETURN SELECT sum(a) FROM t",
                "CREATE FUNCTION above(m INT) RETURNS TABLE(a INT) RETURN \
                 SELECT a FROM t WHERE a >= m",
                "CREATE FUNCTION inner_one() RETURNS INT RETURN 1",
                "CREATE FUNCTION outer_one() RETURNS INT RETURN inner_one()",
                "CREATE VIEW v AS SELECT inner_one() AS a",
                "CREATE TEMPORARY FUNCTION inner_one() RETURNS INT RETURN 100",
                "CREATE TEMPORARY VIEW tv AS SELECT 1 AS a",
            ],
        )
        .await?;
        assert_rows(
            &tables,
            &[
                (
                    "SELECT total(), inner_one(), default.inner_one()",
                    &["3|100|1"],
                ),
                ("SELECT outer_one(), a FROM v", &["1|1"]),
                (
                    "SELECT t.a, u.a AS b FROM t, LATERAL above(t.a) u ORDER BY ALL",
                    &["1|1", "1|2", "2|2"],
                ),
            ],
        )
        .await?;
        let message = "[INVALID_TEMP_OBJ_REFERENCE] Cannot create the persistent object \
                       `default`.`f` of the type FUNCTION";
        assert_fails(
            &tables,
            &[
                (
                    "CREATE FUNCTION f() RETURNS INT RETURN inner_one()",
                    message,
                ),
                (
                    "CREATE FUNCTION f() RETURNS INT RETURN SELECT a FROM tv",
                    message,
                ),
            ],
        )
        .await?;
        let without_ansi = PlanConfig {
            ansi_mode: false,
            ..Default::default()
        };
        let lax = "CREATE FUNCTION lax(x STRING) RETURNS INT RETURN CAST(x AS INT)";
        tables.sql_with_config(lax, without_ansi.clone()).await?;
        let strict = "CREATE FUNCTION strict(x STRING) RETURNS INT RETURN CAST(x AS INT)";
        run(&tables, &[strict]).await?;
        assert_rows(&tables, &[("SELECT lax('a')", &[""])]).await?;
        let result = tables.sql_with_config("SELECT strict('a')", without_ansi);
        let error = result.await.err().map(|error| error.to_string());
        assert!(
            (error.as_ref()).is_some_and(|error| error.contains("[CAST_INVALID_INPUT]")),
            "{error:?}"
        );
        run(&tables, &["CREATE DATABASE d2", "USE d2"]).await?;
        assert_rows(
            &tables,
            &[
                ("SELECT default.total()", &["3"]),
                ("SELECT * FROM default.above(2)", &["2"]),
            ],
        )
        .await
    })
}
