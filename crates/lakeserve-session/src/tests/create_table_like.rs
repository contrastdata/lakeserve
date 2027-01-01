//! `CREATE TABLE ... LIKE`, which copies what a table is and not what it holds.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn a_table_like_another_has_its_columns_and_partitions() -> Result<()> {
    let tables = Tables::new()?;
    tables.set_text_indexes(false);
    let at = |name: &str| tables.dir.path().join(name).display().to_string();
    tables
        .sql(&format!(
            "CREATE TABLE t (a INT NOT NULL COMMENT 'the a', b DECIMAL(5,2), p STRING) USING iceberg \
             PARTITIONED BY (p) LOCATION '{}' COMMENT 'a table' TBLPROPERTIES ('k' = 'v')",
            at("t")
        ))
        .await?;
    tables.sql("INSERT INTO t VALUES (1, 2, 'x')").await?;
    let create = format!("CREATE TABLE u LIKE t LOCATION '{}'", at("u"));
    tables.sql(&create).await?;
    assert_eq!(
        rows_of(&tables.sql("DESCRIBE TABLE u").await?)?,
        rows_of(&tables.sql("DESCRIBE TABLE t").await?)?
    );
    let properties = rows_of(&tables.sql("SHOW TBLPROPERTIES u").await?)?.join("\n");
    assert!(!properties.contains("k|v"), "{properties}");
    assert_eq!(
        rows_of(&tables.sql("SELECT count(*) FROM u").await?)?,
        ["0"]
    );
    tables.sql("INSERT INTO u VALUES (2, 3, 'y')").await?;
    assert_eq!(rows_of(&tables.sql("SELECT a FROM t").await?)?, ["1"]);

    assert!(tables.sql(&create).await.is_err());
    tables
        .sql(&create.replace("TABLE u", "TABLE IF NOT EXISTS u"))
        .await?;
    Ok(())
}

#[tokio::test]
async fn a_table_like_a_view_has_its_columns() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS a, 'x' AS b")
        .await?;
    let location = tables.dir.path().join("w");
    let like = |rest: &str| format!("CREATE TABLE w LIKE v {rest}");
    for refused in ["(c INT)", "PARTITIONED BY (a)", "AS SELECT 1"] {
        assert!(tables.sql(&like(refused)).await.is_err(), "{refused}");
    }
    tables
        .sql(&like(&format!(
            "USING parquet LOCATION '{}' TBLPROPERTIES ('z' = '1')",
            location.display()
        )))
        .await?;
    tables.sql("INSERT INTO w VALUES (5, 'five')").await?;
    assert_eq!(rows_of(&tables.sql("SELECT * FROM w").await?)?, ["5|five"]);
    assert!(tables.sql("CREATE TABLE x LIKE nope").await.is_err());
    Ok(())
}
