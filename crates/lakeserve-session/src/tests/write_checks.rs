//! Writes that a table cannot take, and reads of a past state that it does not keep. Spark 4.1.1
//! refuses each of them with the same condition.

use super::tables::{Result, Tables, refused, rows_of};

async fn tables() -> Result<Tables> {
    let tables = Tables::new()?;
    for statement in [
        "CREATE TABLE p (id INT, s STRING) USING parquet",
        "INSERT INTO p VALUES (1, 'a')",
        "CREATE TABLE d (id INT, d STRING) USING parquet PARTITIONED BY (d)",
        "CREATE TABLE i (id INT, d STRING) USING iceberg PARTITIONED BY (d)",
        "CREATE VIEW v AS SELECT * FROM p",
        "CREATE TEMPORARY VIEW tv AS SELECT 1 AS id",
    ] {
        tables.sql(statement).await?;
    }
    Ok(tables)
}

#[tokio::test]
async fn a_column_list_names_columns_of_the_table_once() -> Result<()> {
    let tables = tables().await?;
    for table in ["p", "i"] {
        for (columns, condition, text) in [
            ("(ID, id) VALUES (1, 2)", "COLUMN_ALREADY_EXISTS", "`id`"),
            (
                "(nope) VALUES (1)",
                "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                "`nope` cannot be resolved. Did you mean one of the following? [`",
            ),
            (
                "(id, d, s, nope) VALUES (1, 2)",
                "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                "",
            ),
        ] {
            let statement = format!("INSERT INTO {table} {columns}");
            refused(&tables, &[(&statement, condition, text)]).await?;
        }
    }
    // Of another table, as the session keeps the files that it listed for the statements above.
    let create = "CREATE TABLE q (id INT, s STRING) USING parquet";
    tables.sql(create).await?;
    tables.sql("INSERT INTO q (S, Id) VALUES ('b', 2)").await?;
    let rows = tables.sql("SELECT * FROM q").await?;
    assert_eq!(rows_of(&rows)?, ["2|b"]);
    Ok(())
}

#[tokio::test]
async fn a_partition_clause_names_partition_columns_once() -> Result<()> {
    let tables = tables().await?;
    refused(
        &tables,
        &[
            (
                "INSERT INTO d PARTITION (d = 'a', d = 'b') VALUES (1)",
                "DUPLICATE_KEY",
                "`d`",
            ),
            (
                "INSERT INTO d PARTITION (nope = 'a') VALUES (1)",
                "PARTITIONS_NOT_FOUND",
                "The partition(s) `nope` cannot be found in table",
            ),
            (
                "INSERT INTO d PARTITION (id = 1) VALUES ('a')",
                "PARTITIONS_NOT_FOUND",
                "`id`",
            ),
            (
                "INSERT INTO i PARTITION (id = 1) VALUES ('a')",
                "NON_PARTITION_COLUMN",
                "PARTITION clause cannot contain the non-partition column: `id`.",
            ),
        ],
    )
    .await
}

#[tokio::test]
async fn files_and_views_cannot_change_rows_or_go_back_in_time() -> Result<()> {
    let tables = tables().await?;
    refused(
        &tables,
        &[
            (
                "INSERT INTO v VALUES (1, 'a')",
                "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
                "'INSERT' expects a table but",
            ),
            (
                "INSERT INTO tv VALUES (1)",
                "EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE",
                "`tv` is a view.",
            ),
            (
                "UPDATE p SET id = 1",
                "UNSUPPORTED_FEATURE.TABLE_OPERATION",
                "does not support UPDATE TABLE.",
            ),
            (
                "DELETE FROM p WHERE id = 1",
                "UNSUPPORTED_FEATURE.TABLE_OPERATION",
                "does not support DELETE.",
            ),
            (
                "MERGE INTO p USING d ON p.id = d.id WHEN MATCHED THEN DELETE",
                "UNSUPPORTED_FEATURE.TABLE_OPERATION",
                "does not support MERGE INTO TABLE.",
            ),
            (
                "UPDATE v SET id = 1",
                "UNSUPPORTED_FEATURE.TABLE_OPERATION",
                "does not support UPDATE TABLE.",
            ),
            (
                "DELETE FROM tv WHERE id = 1",
                "UNSUPPORTED_FEATURE.TABLE_OPERATION",
                "Table `tv` does not support DELETE.",
            ),
            (
                "SELECT * FROM v VERSION AS OF 1",
                "UNSUPPORTED_FEATURE.TIME_TRAVEL",
                "`v`.",
            ),
            (
                "SELECT * FROM tv VERSION AS OF 1",
                "UNSUPPORTED_FEATURE.TIME_TRAVEL",
                "Time travel on the relation: `tv`.",
            ),
            (
                "WITH c AS (SELECT 1 AS a) SELECT * FROM c VERSION AS OF 1",
                "UNSUPPORTED_FEATURE.TIME_TRAVEL",
                "Time travel on the relation: `c`.",
            ),
            (
                "SELECT * FROM p VERSION AS OF 1",
                "UNSUPPORTED_FEATURE.TIME_TRAVEL",
                "`p`",
            ),
            (
                "SELECT * FROM p TIMESTAMP AS OF '2020-01-01'",
                "UNSUPPORTED_FEATURE.TIME_TRAVEL",
                "Time travel on the relation: `",
            ),
        ],
    )
    .await
}
