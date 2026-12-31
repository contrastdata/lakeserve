//! `EXECUTE IMMEDIATE`, which runs a statement given as a string. The expected rows are Spark 4.1.1's.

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
fn parameters_have_a_position_or_a_name() -> Result<()> {
    on_server_stack(|| async {
        check(&[
("DECLARE VARIABLE q STRING DEFAULT 'SELECT ? + 1 AS a'", Some(&[])),
("DECLARE VARIABLE n INT DEFAULT 5", Some(&[])),
("EXECUTE IMMEDIATE 'SELECT 1 AS a'", Some(&["1"])),
("EXECUTE IMMEDIATE q USING 41", Some(&["42"])),
("EXECUTE IMMEDIATE q USING n", Some(&["6"])),
("EXECUTE IMMEDIATE q USING n + 1", Some(&["7"])),
("EXECUTE IMMEDIATE 'SELECT :a - :b AS c' USING 1 AS a, 2 AS b", Some(&["-1"])),
("EXECUTE IMMEDIATE 'SELECT :a - :b AS c' USING (3 AS b, n AS a)", Some(&["2"])),
("EXECUTE IMMEDIATE 'SELECT ? - ?' USING (1, 2)", Some(&["-1"])),
("EXECUTE IMMEDIATE 'SELECT sum(x) FROM VALUES (1), (2), (3) AS t(x) WHERE x > ? GROUP BY ()' USING 1", None),
("EXECUTE IMMEDIATE 'SELECT x FROM range(?) AS t(x) ORDER BY x DESC LIMIT ?' USING 5, 2", Some(&["4", "3"])),
("EXECUTE IMMEDIATE 'SELECT IDENTIFIER(:c) FROM VALUES (7) AS t(x)' USING 'x' AS c", Some(&["7"])),
("EXECUTE IMMEDIATE 'SELECT typeof(?)' USING DATE '2024-01-01'", Some(&["date"])),
("EXECUTE IMMEDIATE 'SELECT typeof(?)' USING INTERVAL '1 2:03:04' DAY TO SECOND", Some(&["interval day to second"])),
("EXECUTE IMMEDIATE 'SELECT array_max(?)' USING array(1, 2)", Some(&["2"])),
("EXECUTE IMMEDIATE 'SELECT ?' USING 1, 2", Some(&["1"])),
("EXECUTE IMMEDIATE 'SELECT 1' USING 1", Some(&["1"])),
("EXECUTE IMMEDIATE 'SELECT ?' USING 1 AS a", Some(&["1"])),
("EXECUTE IMMEDIATE 'SELECT :a' USING 1 AS a, 2 AS b", Some(&["1"])),
("EXECUTE IMMEDIATE 'SELECT ?'", None),
("EXECUTE IMMEDIATE 'SELECT ?, ?' USING 1", None),
("EXECUTE IMMEDIATE 'SELECT :A' USING 1 AS a", None),
("EXECUTE IMMEDIATE 'SELECT :a' USING 1", None),
("EXECUTE IMMEDIATE 'SELECT :a' USING 1 AS a, 2 AS a", None),
("EXECUTE IMMEDIATE 'SELECT :a' USING 1 AS a, 2", None),
("EXECUTE IMMEDIATE 'SELECT :a, ?' USING 1 AS a", None),
("EXECUTE IMMEDIATE 'SELECT ?' USING (SELECT 1)", None),
]).await
    })
}

#[test]
fn the_statement_is_any_string() -> Result<()> {
    on_server_stack(|| async {
        check(&[
            ("DECLARE VARIABLE n INT DEFAULT 5", Some(&[])),
            ("EXECUTE IMMEDIATE 'SELECT ' || '1 + 1 AS z'", Some(&["2"])),
            ("EXECUTE IMMEDIATE concat('SELECT ', 3)", Some(&["3"])),
            (
                r#"EXECUTE IMMEDIATE 'EXECUTE IMMEDIATE \'SELECT 1\''"#,
                Some(&["1"]),
            ),
            ("EXECUTE IMMEDIATE 'SET VAR n = 99'", Some(&[])),
            ("SELECT n", Some(&["99"])),
            ("EXECUTE IMMEDIATE 'SET VAR n = ?' USING 7", Some(&[])),
            ("SELECT n", Some(&["7"])),
            (
                "EXECUTE IMMEDIATE 'DECLARE VARIABLE z INT DEFAULT ?' USING 4",
                Some(&[]),
            ),
            ("SELECT z", Some(&["4"])),
            (
                "EXECUTE IMMEDIATE 'CREATE TEMPORARY VIEW iv AS SELECT 1 AS a'",
                // Spark gives no rows for a command.
                Some(&["true"]),
            ),
            ("SELECT a FROM iv", Some(&["1"])),
            ("EXECUTE IMMEDIATE NULL", None),
            ("EXECUTE IMMEDIATE 5", None),
            ("EXECUTE IMMEDIATE ''", None),
            ("EXECUTE IMMEDIATE 'SELECT 1; SELECT 2'", None),
            ("EXECUTE IMMEDIATE 'SELEC 1'", None),
            ("EXECUTE IMMEDIATE nope", None),
        ])
        .await
    })
}

#[test]
fn into_assigns_a_row_to_variables() -> Result<()> {
    on_server_stack(|| async {
        check(&[
            ("DECLARE VARIABLE n INT DEFAULT 5", Some(&[])),
            ("DECLARE VARIABLE m INT DEFAULT 7", Some(&[])),
            ("EXECUTE IMMEDIATE 'SELECT 10, 20' INTO n, m", Some(&[])),
            ("SELECT n || ' ' || m", Some(&["10 20"])),
            ("EXECUTE IMMEDIATE 'SELECT 1 WHERE false' INTO n", Some(&[])),
            ("SELECT n", Some(&[""])),
            (
                r#"EXECUTE IMMEDIATE 'SELECT \'12\'' INTO session.n"#,
                Some(&[]),
            ),
            ("SELECT n", Some(&["12"])),
            (
                "EXECUTE IMMEDIATE 'SELECT ? AS a' INTO n USING 6",
                Some(&[]),
            ),
            ("SELECT n", Some(&["6"])),
            (
                "EXECUTE IMMEDIATE 'SELECT * FROM VALUES (1), (2)' INTO n",
                None,
            ),
            ("EXECUTE IMMEDIATE 'SELECT 1, 2' INTO n", None),
            ("EXECUTE IMMEDIATE 'SELECT 1' INTO n, m", None),
            ("EXECUTE IMMEDIATE 'SELECT 1, 2' INTO n, n", None),
            (r#"EXECUTE IMMEDIATE 'SELECT \'abc\'' INTO n"#, None),
            ("EXECUTE IMMEDIATE 'SET VAR n = 99' INTO n", None),
            ("EXECUTE IMMEDIATE 'SELECT 5' INTO nope", None),
        ])
        .await
    })
}
