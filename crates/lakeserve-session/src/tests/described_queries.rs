//! `SHOW CREATE TABLE`, `DESCRIBE QUERY` and `DESCRIBE TABLE ... column`.

use super::tables::{Result, Tables, rows_of};

/// The statement of `SHOW CREATE TABLE`.
async fn created(tables: &Tables, name: &str) -> Result<String> {
    let rows = rows_of(&tables.sql(&format!("SHOW CREATE TABLE {name}")).await?)?;
    Ok(rows.join("\n"))
}

#[tokio::test]
async fn a_shown_statement_creates_the_table_again() -> Result<()> {
    let tables = Tables::new()?;
    tables.set_text_indexes(false);
    let location = tables.dir.path().join("t");
    let statement = format!(
        "CREATE TABLE t (a INT NOT NULL COMMENT 'it\\'s a', b DECIMAL(5,2), `c d` STRUCT<x: INT, y: ARRAY<STRING>>, p STRING) \
         USING iceberg PARTITIONED BY (p, bucket(4, a)) LOCATION '{}' COMMENT 'a table' TBLPROPERTIES ('k' = 'v')",
        location.display()
    );
    tables.sql(&statement).await?;
    let shown = created(&tables, "t").await?;
    for part in [
        ".t (\n  a INT NOT NULL COMMENT 'it\\'s a',\n  b DECIMAL(5,2),\n",
        "  `c d` STRUCT<x: INT, y: ARRAY<STRING>>,\n  p STRING)\nUSING iceberg\n",
        "PARTITIONED BY (p, bucket(4, a))\n",
        "COMMENT 'a table'\n",
        "  'k' = 'v'",
    ] {
        assert!(shown.contains(part), "{part} is not in {shown}");
    }
    assert!(!shown.contains("snapshot"), "{shown}");
    tables.sql("DROP TABLE t").await?;
    std::fs::remove_dir_all(&location)?;
    tables.sql(&shown).await?;
    assert_eq!(created(&tables, "t").await?, shown);
    Ok(())
}

#[tokio::test]
async fn a_shown_view_has_its_names_and_query() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql(
            "CREATE VIEW v (x COMMENT 'cx', y) COMMENT 'vc' TBLPROPERTIES ('m' = 'n') \
             AS SELECT 1 AS a, 'z' AS b",
        )
        .await?;
    let shown = created(&tables, "v").await?;
    for part in [
        "CREATE VIEW ",
        ".v (\n  x COMMENT 'cx',\n  y)\nCOMMENT 'vc'\n",
        "AS SELECT 1 AS a , 'z' AS b\n",
    ] {
        assert!(shown.contains(part), "{part} is not in {shown}");
    }
    tables
        .sql("CREATE TEMPORARY VIEW tv AS SELECT 1 AS a")
        .await?;
    let error = tables.sql("SHOW CREATE TABLE tv").await.err();
    let error = error.ok_or("a temporary view was shown")?.to_string();
    assert!(error.contains("EXPECT_PERMANENT_VIEW_NOT_TEMP"), "{error}");
    assert!(tables.sql("SHOW CREATE TABLE nope").await.is_err());
    Ok(())
}

#[tokio::test]
async fn queries_and_columns_are_described() -> Result<()> {
    let tables = Tables::new()?;
    tables.set_text_indexes(false);
    tables
        .create(
            "t",
            "a INT COMMENT 'the a', `c d` STRUCT<x: INT>",
            "iceberg",
        )
        .await?;
    for (statement, expected) in [
        (
            "DESCRIBE QUERY SELECT a, 1 + 1, `c d`.x FROM t",
            vec!["a|int|the a", "(1 + 1)|int|", "x|int|"],
        ),
        (
            "DESC QUERY VALUES (1, 'x', 1.5) AS t(i, j, k)",
            vec!["i|int|", "j|string|", "k|decimal(2,1)|"],
        ),
        (
            "DESCRIBE TABLE t A",
            vec!["col_name|a", "data_type|int", "comment|the a"],
        ),
        (
            "DESCRIBE TABLE t `c d`",
            vec!["col_name|c d", "data_type|struct<x:int>", "comment|NULL"],
        ),
    ] {
        assert_eq!(
            rows_of(&tables.sql(statement).await?)?,
            expected,
            "{statement}"
        );
    }
    let extended = rows_of(&tables.sql("DESCRIBE TABLE EXTENDED t a").await?)?;
    assert_eq!(extended.len(), 10);
    for (statement, reason) in [
        ("DESCRIBE TABLE t nope", "COLUMN_NOT_FOUND"),
        ("DESCRIBE TABLE t `c d`.x", "nested column"),
        ("DESCRIBE QUERY SELECT nope FROM t", "nope"),
    ] {
        let error = tables.sql(statement).await.err();
        let error = error.ok_or_else(|| format!("accepted: {statement}"))?;
        assert!(error.to_string().contains(reason), "{error}");
    }
    Ok(())
}
