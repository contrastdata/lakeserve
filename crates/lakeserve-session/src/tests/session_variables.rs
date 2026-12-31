//! `DECLARE VARIABLE`, `SET VAR` and `DROP VARIABLE`, and the names that a query reads variables by. The expected rows are Spark 4.1.1's.

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Runs the statements in one session. Each gives the rows of its one column, or fails.
async fn check(script: &[(&str, Option<&[&str]>)]) -> Result<()> {
    let tables = Tables::new()?;
    for (statement, expected) in script {
        let actual = tables.sql(statement).await;
        match expected {
            Some(expected) => {
                let actual = actual.map_err(|error| format!("{statement}: {error}"))?;
                assert_eq!(rows_of(&actual)?, *expected, "{statement}");
            }
            None => assert!(actual.is_err(), "{statement}"),
        }
    }
    Ok(())
}

#[test]
fn variables_have_a_type_and_a_default() -> Result<()> {
    on_server_stack(|| async {
        check(&[
            ("DECLARE VARIABLE a INT DEFAULT 5", Some(&[])),
            ("SELECT a", Some(&["5"])),
            ("SELECT typeof(a)", Some(&["int"])),
            ("DECLARE a INT", None),
            ("DECLARE OR REPLACE a = 'x'", Some(&[])),
            ("SELECT typeof(a) || a", Some(&["stringx"])),
            ("DECLARE VARIABLE b DATE", Some(&[])),
            ("SELECT b", Some(&[""])),
            ("DECLARE VARIABLE c SMALLINT DEFAULT 70000", None),
            ("DECLARE VARIABLE c DOUBLE DEFAULT 1", Some(&[])),
            ("SELECT typeof(c)", Some(&["double"])),
            ("DECLARE VARIABLE d DEFAULT 1 + 2", Some(&[])),
            ("SELECT d", Some(&["3"])),
            ("DECLARE VARIABLE e INT DEFAULT (SELECT 1)", None),
            ("DECLARE VARIABLE f, g INT DEFAULT 4", Some(&[])),
            ("SELECT f + g", Some(&["8"])),
            ("DECLARE VARIABLE h, h INT", None),
            ("DECLARE VARIABLE other.i INT", None),
            ("DECLARE VARIABLE session.i INT DEFAULT 1", Some(&[])),
            (
                "DECLARE VARIABLE system.session.j INT DEFAULT i + 1",
                Some(&[]),
            ),
            ("SELECT system.session.j + session.i", Some(&["3"])),
            ("DROP TEMPORARY VARIABLE i", Some(&[])),
            ("SELECT i", None),
            ("DROP TEMPORARY VARIABLE i", None),
            ("DROP TEMPORARY VARIABLE IF EXISTS i", Some(&[])),
        ])
        .await
    })
}

#[test]
fn set_assigns_values_and_rows() -> Result<()> {
    on_server_stack(|| async {
        check(&[
            ("DECLARE VARIABLE a INT DEFAULT 1", Some(&[])),
            ("DECLARE VARIABLE b INT DEFAULT 2", Some(&[])),
            ("SET VAR a = 10", Some(&[])),
            ("SELECT a", Some(&["10"])),
            ("SET VARIABLE a = b, b = a", Some(&[])),
            ("SELECT a || ' ' || b", Some(&["2 10"])),
            ("SET VAR a = DEFAULT", Some(&[])),
            ("SELECT a", Some(&["1"])),
            ("SET VAR (a, b) = (SELECT 7, 8)", Some(&[])),
            ("SELECT a || ' ' || b", Some(&["7 8"])),
            ("SET VAR (a, b) = (SELECT 7, 8 WHERE false)", Some(&[])),
            ("SELECT coalesce(a, -1) + coalesce(b, -1)", Some(&["-2"])),
            (
                "SET VAR (a, b) = (SELECT * FROM VALUES (1, 2), (3, 4))",
                None,
            ),
            ("SET VAR (a, b) = (SELECT 1)", None),
            ("SET VAR a = 1, a = 2", None),
            ("SET VAR nope = 1", None),
            ("SET VAR a = '12'", Some(&[])),
            ("SELECT a", Some(&["12"])),
            ("SET VAR a = 'x'", None),
            ("SELECT a", Some(&["12"])),
            ("SET VAR a = (SELECT max(id) FROM range(5))", Some(&[])),
            ("SELECT a", Some(&["4"])),
        ])
        .await
    })
}

#[test]
fn columns_and_aliases_hide_variables() -> Result<()> {
    on_server_stack(|| async {
        check(&[
            ("DECLARE VARIABLE a INT DEFAULT 1", Some(&[])),
            ("DECLARE VARIABLE v INT DEFAULT 9", Some(&[])),
            ("SELECT a FROM VALUES (5) AS t(a)", Some(&["5"])),
            ("SELECT session.a FROM VALUES (5) AS t(a)", Some(&["1"])),
            ("SELECT t.a + v FROM VALUES (5) AS t(a)", Some(&["14"])),
            (
                "SELECT x FROM VALUES (5), (9), (10) AS t(x) WHERE x = v",
                Some(&["9"]),
            ),
            (
                "SELECT sum(x) + v FROM VALUES (5), (9) AS t(x)",
                Some(&["23"]),
            ),
            (
                "SELECT x + v FROM VALUES (5) AS t(x) ORDER BY v",
                Some(&["14"]),
            ),
            ("SELECT (SELECT v)", Some(&["9"])),
            ("SELECT A", Some(&["1"])),
            ("SELECT transform(array(1, 2), v -> v + a)[1]", Some(&["3"])),
            ("SELECT count(*) FROM range(20) LIMIT v", Some(&["20"])),
            ("WITH c AS (SELECT v AS w) SELECT w FROM c", Some(&["9"])),
            (
                "CREATE TEMPORARY VIEW reads_variable AS SELECT v AS w",
                // Spark gives no rows for a command.
                Some(&["true"]),
            ),
            ("SELECT w FROM reads_variable", Some(&["9"])),
            ("SET VAR v = 11", Some(&[])),
            ("SELECT w FROM reads_variable", Some(&["11"])),
            ("CREATE VIEW stored AS SELECT v AS w", None),
        ])
        .await
    })
}
