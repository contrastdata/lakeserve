//! Forms of Spark's statements that are easy to miss. The rows and errors are Spark 4.1.1's.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

/// The rows of `query`, or its error.
async fn answer(tables: &Tables, query: &str) -> Result<Vec<String>> {
    match tables.sql(query).await {
        Ok(batches) => rows_of(&batches),
        Err(error) => Ok(vec![error.to_string()]),
    }
}

#[test]
fn names_only_for_the_columns_of_a_table() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT x FROM explode(array('7', '14')) AS (x)",
                &["7", "14"][..],
            ),
            (
                "SELECT b, a FROM posexplode(array('a')) AS (a, b)",
                &["a|0"],
            ),
            ("SELECT q FROM range(2) AS (q)", &["0", "1"]),
            ("SELECT b, a FROM VALUES (1, 2) AS (a, b)", &["2|1"]),
            ("SELECT b, a FROM (SELECT 1, 2) AS (a, b)", &["2|1"]),
            // The table then has the name `AS`.
            ("SELECT `as`.b FROM VALUES (1, 2) AS (a, b)", &["2"]),
        ] {
            assert_eq!(answer(&tables, query).await?, expected, "{query}");
        }
        let error = answer(&tables, "SELECT q FROM range(2) (q)").await?;
        assert!(error[0].contains("PARSE_SYNTAX_ERROR"), "{error:?}");
        Ok(())
    })
}

#[test]
fn lateral_views_before_the_select() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let from = "FROM VALUES (1, array(1, 2)) t(x, arr) LATERAL VIEW explode(arr) e AS c";
        for (query, expected) in [
            (from.to_string(), &["1|[1, 2]|1", "1|[1, 2]|2"][..]),
            (format!("{from} SELECT c, x"), &["1|1", "2|1"]),
            (
                format!(
                    "{from} SELECT c, d LATERAL VIEW explode(array(c, 9)) f AS d ORDER BY c, d"
                ),
                &["1|1", "1|9", "2|2", "2|9"],
            ),
        ] {
            assert_eq!(answer(&tables, &query).await?, expected, "{query}");
        }
        tables.create("m1", "c INT", "parquet").await?;
        tables.create("m2", "c INT", "parquet").await?;
        let inserts = "INSERT INTO m1 SELECT c INSERT INTO m2 SELECT x WHERE c > 1";
        tables.sql(&format!("{from} {inserts}")).await?;
        assert_eq!(
            answer(&tables, "SELECT c FROM m1 ORDER BY c").await?,
            ["1", "2"]
        );
        assert_eq!(answer(&tables, "SELECT c FROM m2").await?, ["1"]);
        Ok(())
    })
}

#[test]
fn hive_style_change_of_a_column() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        let columns = "a INT COMMENT 'x', b STRING, f FLOAT, s STRUCT<q: INT>";
        tables
            .sql(&format!("CREATE TABLE t ({columns}) USING iceberg"))
            .await?;
        tables
            .sql("INSERT INTO t VALUES (1, 'b', 1.5, named_struct('q', 7))")
            .await?;
        for change in [
            "CHANGE COLUMN a a BIGINT COMMENT 'wide' AFTER b",
            "CHANGE f f DOUBLE FIRST",
            "CHANGE COLUMN s.q q BIGINT",
            "CHANGE COLUMN b b STRING",
            "CHANGE b COMMENT 'text'",
        ] {
            tables.sql(&format!("ALTER TABLE t {change}")).await?;
        }
        assert_eq!(
            answer(&tables, "DESCRIBE t").await?,
            [
                "f|double|",
                "b|string|text",
                "a|bigint|wide",
                "s|struct<q:bigint>|"
            ]
        );
        assert_eq!(
            answer(&tables, "SELECT * FROM t").await?,
            ["1.5|b|1|{q: 7}"]
        );
        for (change, expected) in [
            (
                "CHANGE COLUMN a c BIGINT",
                "Renaming column is not supported in Hive-style ALTER COLUMN",
            ),
            (
                "CHANGE COLUMN a a BIGINT NOT NULL",
                "NOT NULL is not supported in Hive-style ALTER COLUMN",
            ),
            ("CHANGE COLUMN b b INT", "NOT_SUPPORTED_CHANGE_COLUMN"),
            (
                "CHANGE COLUMN b b INT COMMENT 'no'",
                "NOT_SUPPORTED_CHANGE_COLUMN",
            ),
            ("CHANGE COLUMN nope nope INT", "nope"),
        ] {
            let error = answer(&tables, &format!("ALTER TABLE t {change}")).await?;
            assert!(error[0].contains(expected), "{change}: {error:?}");
        }
        Ok(())
    })
}

#[test]
fn the_default_collation_and_spaces_in_keys() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            ("SELECT CAST('a' AS STRING COLLATE utf8_binary)", "a"),
            (
                "SELECT typeof(CAST('a' AS STRING COLLATE UTF8_BINARY))",
                "string",
            ),
        ] {
            assert_eq!(answer(&tables, query).await?, [expected], "{query}");
        }
        for (query, expected) in [
            ("SET a :b = 2", "INVALID_SET_SYNTAX"),
            (
                "SELECT CAST('a' AS STRING COLLATE UTF8_LCASE)",
                "only UTF8_BINARY is supported",
            ),
        ] {
            let error = answer(&tables, query).await?;
            assert!(error[0].contains(expected), "{query}: {error:?}");
        }
        Ok(())
    })
}

#[test]
fn a_temporary_table_is_a_temporary_view() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let create = "CREATE TEMPORARY TABLE tt (a INT COMMENT 'c', b STRING) USING parquet";
        tables.sql(create).await?;
        assert_eq!(
            answer(&tables, "DESCRIBE tt").await?,
            ["a|int|c", "b|string|"]
        );
        assert!(answer(&tables, "SELECT * FROM tt").await?.is_empty());
        for (query, expected) in [
            (create, "already exists"),
            (
                "CREATE TEMPORARY TABLE IF NOT EXISTS tt (a INT) USING parquet",
                "INVALID_STATEMENT_OR_CLAUSE",
            ),
            (
                "CREATE TEMPORARY TABLE t2 (a INT)",
                "without a provider is not allowed",
            ),
            (
                "CREATE TEMPORARY TABLE t2 USING parquet AS SELECT 1 AS a",
                "use CREATE TEMPORARY VIEW instead",
            ),
        ] {
            let error = answer(&tables, query).await?;
            assert!(error[0].contains(expected), "{query}: {error:?}");
        }
        Ok(())
    })
}
