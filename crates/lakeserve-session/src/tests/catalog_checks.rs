//! Statements that would make a table or a view that cannot be read, or that are for another kind
//! of object. Spark 4.1.1 refuses each of them with the same condition.

use super::tables::{Result, Tables, refused, rows_of};

async fn tables() -> Result<Tables> {
    let tables = Tables::new()?;
    for statement in [
        "CREATE TABLE p (id INT, s STRING) USING parquet",
        "INSERT INTO p VALUES (1, 'a')",
        "CREATE VIEW v AS SELECT * FROM p",
    ] {
        tables.sql(statement).await?;
    }
    Ok(tables)
}

#[tokio::test]
async fn new_tables_can_be_read() -> Result<()> {
    let tables = tables().await?;
    refused(
        &tables,
        &[
            (
                "CREATE TABLE q (a INT) USING nosuch",
                "DATA_SOURCE_NOT_FOUND",
                "Failed to find the data source: nosuch.",
            ),
            (
                "CREATE TABLE q USING nosuch AS SELECT 1 AS a",
                "DATA_SOURCE_NOT_FOUND",
                "nosuch",
            ),
            (
                "CREATE TABLE q USING parquet",
                "UNABLE_TO_INFER_SCHEMA",
                "Unable to infer schema for Parquet.",
            ),
            (
                "CREATE TABLE q (a INT) USING parquet PARTITIONED BY (b)",
                "COLUMN_NOT_DEFINED_IN_TABLE",
                "partition column `b` is not defined in table",
            ),
            (
                "CREATE TABLE q USING parquet PARTITIONED BY (b) AS SELECT 1 AS a",
                "COLUMN_NOT_DEFINED_IN_TABLE",
                "defined table columns are: `a`",
            ),
            (
                "CREATE TABLE q (a INT) USING parquet CLUSTERED BY (b) INTO 4 BUCKETS",
                "COLUMN_NOT_DEFINED_IN_TABLE",
                "bucket column `b` is not defined in table",
            ),
            (
                "CREATE TABLE q (a INT, b INT) USING parquet PARTITIONED BY (b, B)",
                "COLUMN_ALREADY_EXISTS",
                "`b`",
            ),
            (
                "CREATE TABLE q (a INT) USING parquet PARTITIONED BY (a)",
                "ALL_PARTITION_COLUMNS_NOT_ALLOWED",
                "",
            ),
            (
                "CREATE TABLE q USING parquet PARTITIONED BY (a) AS SELECT 1 AS a",
                "ALL_PARTITION_COLUMNS_NOT_ALLOWED",
                "",
            ),
            (
                "CREATE TABLE q (a INT) USING parquet TBLPROPERTIES ('location' = 'x')",
                "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
                "location is a reserved table property, please use the LOCATION clause",
            ),
        ],
    )
    .await?;
    for statement in [
        "CREATE TABLE q (a INT, b INT) USING parquet PARTITIONED BY (B)",
        "INSERT INTO q VALUES (1, 2)",
        "CREATE TABLE r USING parquet PARTITIONED BY (b) AS SELECT * FROM q",
    ] {
        tables.sql(statement).await?;
    }
    assert_eq!(rows_of(&tables.sql("SELECT a, b FROM r").await?)?, ["1|2"]);
    Ok(())
}

#[tokio::test]
async fn a_table_and_a_view_cannot_have_one_name() -> Result<()> {
    let tables = tables().await?;
    refused(
        &tables,
        &[
            (
                "CREATE VIEW p AS SELECT 1 AS a",
                "TABLE_OR_VIEW_ALREADY_EXISTS",
                "`p`",
            ),
            (
                "CREATE OR REPLACE VIEW p AS SELECT 1 AS a",
                "EXPECT_VIEW_NOT_TABLE.NO_ALTERNATIVE",
                "does not support CREATE OR REPLACE VIEW.",
            ),
            (
                "CREATE TABLE v (a INT) USING parquet",
                "TABLE_OR_VIEW_ALREADY_EXISTS",
                "`v`",
            ),
        ],
    )
    .await?;
    for statement in [
        "CREATE VIEW IF NOT EXISTS p AS SELECT 2 AS a",
        "CREATE TABLE IF NOT EXISTS v (a INT) USING parquet",
        "DROP VIEW v",
    ] {
        tables.sql(statement).await?;
    }
    assert_eq!(rows_of(&tables.sql("SELECT * FROM p").await?)?, ["1|a"]);
    assert!(tables.sql("SELECT * FROM v").await.is_err());
    Ok(())
}

#[tokio::test]
async fn changes_keep_the_files_of_a_table_readable() -> Result<()> {
    let tables = tables().await?;
    tables
        .sql("CREATE TABLE c (id INT, s STRING) USING csv")
        .await?;
    tables.sql("INSERT INTO c VALUES (1, 'a')").await?;
    refused(
        &tables,
        &[
            (
                "ALTER TABLE p ALTER COLUMN id TYPE STRING",
                "NOT_SUPPORTED_CHANGE_COLUMN",
                "column `id` with type \"INT\" to `id` with type \"STRING\"",
            ),
            (
                "ALTER TABLE p CHANGE COLUMN s s INT",
                "NOT_SUPPORTED_CHANGE_COLUMN",
                "`s`",
            ),
            (
                "ALTER TABLE p ALTER COLUMN nope TYPE BIGINT",
                "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                "`nope` cannot be resolved. Did you mean one of the following? [`id`, `s`]",
            ),
            (
                "ALTER TABLE p DROP COLUMN nope",
                "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                "`nope`",
            ),
            (
                "ALTER TABLE p ADD COLUMNS (id INT)",
                "COLUMN_ALREADY_EXISTS",
                "`id`",
            ),
            (
                "ALTER TABLE p ADD COLUMNS (x INT, X INT)",
                "COLUMN_ALREADY_EXISTS",
                "`x`",
            ),
            (
                "ALTER TABLE p RENAME COLUMN id TO k",
                "UNSUPPORTED_FEATURE.TABLE_OPERATION",
                "does not support RENAME COLUMN.",
            ),
            (
                "ALTER TABLE p SET TBLPROPERTIES ('provider' = 'x')",
                "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
                "please use the USING clause",
            ),
        ],
    )
    .await?;
    // Spark refuses these too, but the files can be read as the new types.
    for statement in [
        "ALTER TABLE p ALTER COLUMN id TYPE BIGINT",
        "ALTER TABLE c ALTER COLUMN id TYPE STRING",
        "ALTER TABLE p CHANGE COLUMN s s STRING COMMENT 'text'",
    ] {
        tables.sql(statement).await?;
    }
    for table in ["p", "c"] {
        let sql = format!("SELECT id, typeof(id), s FROM {table}");
        let expected = if table == "p" {
            "1|bigint|a"
        } else {
            "1|string|a"
        };
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [expected]);
    }
    Ok(())
}

#[tokio::test]
async fn changes_of_an_iceberg_table_name_its_columns() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql("CREATE TABLE i (id INT, n STRUCT<a: INT, b: INT>) USING iceberg")
        .await?;
    refused(
        &tables,
        &[
            (
                "ALTER TABLE i ALTER COLUMN nope TYPE BIGINT",
                "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                "`nope` cannot be resolved. Did you mean one of the following? [`n`, `id`]",
            ),
            (
                "ALTER TABLE i ALTER COLUMN n.nope TYPE BIGINT",
                "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                "`n`.`nope`",
            ),
            (
                "ALTER TABLE i DROP COLUMN n.nope",
                "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                "`n`.`nope`",
            ),
            (
                "ALTER TABLE i SET TBLPROPERTIES ('owner' = 'x')",
                "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY",
                "owner is a reserved table property",
            ),
        ],
    )
    .await
}

#[tokio::test]
async fn unset_ignores_properties_that_a_table_does_not_have() -> Result<()> {
    let tables = Tables::new()?;
    for format in ["parquet", "iceberg"] {
        let t = format!("t_{format}");
        for statement in [
            format!("CREATE TABLE {t} (id INT) USING {format} TBLPROPERTIES ('a' = '1')"),
            format!("ALTER TABLE {t} UNSET TBLPROPERTIES ('nope')"),
            format!("ALTER TABLE {t} UNSET TBLPROPERTIES ('nope', 'a')"),
        ] {
            tables.sql(&statement).await?;
        }
        let sql = format!("SHOW TBLPROPERTIES {t}('a')");
        let property = rows_of(&tables.sql(&sql).await?)?;
        assert!(
            property.iter().all(|row| !row.ends_with("|1")),
            "{property:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn statements_for_tables_and_views_say_which_to_use() -> Result<()> {
    let tables = tables().await?;
    refused(
        &tables,
        &[
            (
                "ALTER TABLE v RENAME TO w",
                "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
                "'ALTER TABLE' expects a table but",
            ),
            (
                "ALTER TABLE v SET TBLPROPERTIES ('a' = 'b')",
                "EXPECT_TABLE_NOT_VIEW.USE_ALTER_VIEW",
                "'ALTER TABLE ... SET TBLPROPERTIES' expects a table but",
            ),
            (
                "ALTER VIEW p RENAME TO w",
                "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE",
                "does not support ALTER VIEW. Please use ALTER TABLE instead.",
            ),
            (
                "ALTER VIEW p SET TBLPROPERTIES ('a' = 'b')",
                "EXPECT_VIEW_NOT_TABLE.USE_ALTER_TABLE",
                "does not support ALTER VIEW ... SET TBLPROPERTIES.",
            ),
            (
                "DROP TEMPORARY FUNCTION nope",
                "ROUTINE_NOT_FOUND",
                "The routine `nope` cannot be found.",
            ),
        ],
    )
    .await
}
