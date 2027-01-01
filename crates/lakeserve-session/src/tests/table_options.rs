//! `WITH (key = value, ...)` after the name of a table in a query or an insert. The expected rows
//! and errors are those of Spark 4.1.1.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn assert_error(tables: &Tables, statement: &str, expected: &str) -> Result<()> {
    match tables.sql(statement).await {
        Ok(_) => Err(format!("{statement} succeeded").into()),
        Err(error) => {
            assert!(error.to_string().contains(expected), "{statement}: {error}");
            Ok(())
        }
    }
}

#[test]
fn a_read_has_the_options_of_its_table() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("rows.csv");
        std::fs::write(&path, "a|b\n1|x\n2|y\n")?;
        let file = format!("csv.`{}`", path.display());
        for (query, expected) in [
            (
                format!("SELECT * FROM {file} WITH ('sep' = '|')"),
                vec!["a|b", "1|x", "2|y"],
            ),
            (
                format!(
                    "SELECT q.b FROM {file} WITH (sep = '|', header = true) AS q WHERE q.a = 2"
                ),
                vec!["y"],
            ),
            (
                format!(
                    "SELECT count(*) FROM {file} WITH ('header' = 'true') TABLESAMPLE (100 PERCENT)"
                ),
                vec!["2"],
            ),
            (
                format!(
                    "SELECT count(*) FROM {file} l JOIN {file} WITH ('header' = 'true') r ON true"
                ),
                vec!["6"],
            ),
        ] {
            assert_eq!(rows_of(&tables.sql(&query).await?)?, expected, "{query}");
        }
        for statement in [
            "CREATE TABLE t (i INT) USING iceberg",
            "INSERT INTO t VALUES (1)",
            "ALTER TABLE t CREATE BRANCH b",
            "INSERT INTO t VALUES (2)",
        ] {
            tables.sql(statement).await?;
        }
        let of_branch = "SELECT * FROM t WITH ('branch' = 'b')";
        assert_eq!(rows_of(&tables.sql(of_branch).await?)?, ["1"]);
        assert_eq!(
            rows_of(&tables.sql("SELECT count(*) FROM t").await?)?,
            ["2"]
        );
        // A table of the query itself has none to take.
        let of_query = "WITH c AS (SELECT 1 AS x) SELECT * FROM c WITH ('a' = '1')";
        assert_eq!(rows_of(&tables.sql(of_query).await?)?, ["1"]);
        Ok(())
    })
}

#[test]
fn an_insert_has_the_options_of_its_table() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        tables
            .sql("CREATE TABLE t (i INT, p INT) USING iceberg PARTITIONED BY (p)")
            .await?;
        tables.sql("INSERT INTO t VALUES (1, 1), (2, 2)").await?;
        for (insert, expected) in [
            (
                "INSERT OVERWRITE t WITH ('overwrite-mode' = 'dynamic') VALUES (3, 1)",
                ["2|2", "3|1"],
            ),
            (
                "INSERT OVERWRITE t WITH ('overwrite-mode' = 'dynamic') (p, i) VALUES (1, 4)",
                ["2|2", "4|1"],
            ),
            (
                "INSERT OVERWRITE t WITH ('overwrite-mode' = 'dynamic') BY NAME \
                 SELECT 2 AS p, 5 AS i",
                ["4|1", "5|2"],
            ),
            (
                "INSERT INTO t WITH ('distribution-mode' = 'none') REPLACE WHERE p = 1 VALUES (6, 1)",
                ["5|2", "6|1"],
            ),
            (
                "FROM (SELECT 7 AS i, 1 AS p) \
                 INSERT OVERWRITE t WITH ('overwrite-mode' = 'dynamic') SELECT i, p \
                 INSERT OVERWRITE t WITH ('overwrite-mode' = 'dynamic') SELECT i + 1, p + 1",
                ["7|1", "8|2"],
            ),
        ] {
            tables.sql(insert).await?;
            let rows = rows_of(&tables.sql("SELECT * FROM t ORDER BY i").await?)?;
            assert_eq!(rows, expected, "{insert}");
        }

        let dir = tempfile::tempdir()?;
        let path = dir.path().display();
        let tables = Tables::new()?;
        tables
            .sql(&format!(
                "CREATE TABLE c (i INT, s STRING) USING csv LOCATION '{path}'"
            ))
            .await?;
        tables
            .sql("INSERT INTO c WITH ('sep' = ';') VALUES (1, 'x')")
            .await?;
        let written = rows_of(&tables.sql(&format!("SELECT * FROM text.`{path}`")).await?)?;
        assert_eq!(written, ["1;x"]);
        Ok(())
    })
}

#[test]
fn options_have_one_place_and_one_value() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        tables.sql("CREATE TABLE t (i INT) USING iceberg").await?;
        for (statement, expected) in [
            (
                "SELECT * FROM t WITH ('a')",
                "Operation not allowed: Values must be specified for key(s): [a].",
            ),
            (
                "SELECT * FROM t WITH ('a' = '1', 'a' = '2')",
                "[DUPLICATE_KEY] Found duplicate keys `a`.",
            ),
            (
                "CREATE TABLE u (i INT) USING iceberg TBLPROPERTIES ('a' = '1', 'a' = '2')",
                "[DUPLICATE_KEY] Found duplicate keys `a`.",
            ),
            ("SELECT * FROM t WITH ()", "[PARSE_SYNTAX_ERROR]"),
            ("SELECT * FROM t q WITH ('a' = '1')", "[PARSE_SYNTAX_ERROR]"),
            (
                "SELECT * FROM (SELECT 1) WITH ('a' = '1')",
                "[PARSE_SYNTAX_ERROR]",
            ),
            (
                "SELECT * FROM range(3) WITH ('a' = '1')",
                "[PARSE_SYNTAX_ERROR]",
            ),
            (
                "INSERT INTO t (i) WITH ('a' = '1') VALUES (1)",
                "[PARSE_SYNTAX_ERROR]",
            ),
            ("TABLE t WITH ('a' = '1')", "[PARSE_SYNTAX_ERROR]"),
            (
                "DELETE FROM t WITH ('a' = '1') WHERE i = 1",
                "[PARSE_SYNTAX_ERROR]",
            ),
        ] {
            assert_error(&tables, statement, expected).await?;
        }
        Ok(())
    })
}
