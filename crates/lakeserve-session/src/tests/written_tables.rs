//! `CREATE [OR REPLACE] TABLE ... AS SELECT`: the catalog has the new table once its rows are
//! written, and a statement that fails changes nothing.

use super::tables::{Result, Tables, rows_of};

const FAILS: &str = "SELECT 1 / (id - 1) AS x FROM range(3)";

/// Runs the statements that fail while they write, and nothing else.
async fn fails(tables: &Tables, statement: &str) -> Result<()> {
    match tables.sql(statement).await {
        Ok(_) => Err(format!("no error: {statement}").into()),
        Err(error) if error.to_string().contains("DIVIDE_BY_ZERO") => Ok(()),
        Err(error) => Err(format!("{statement}: {error}").into()),
    }
}

#[tokio::test]
async fn a_failed_creation_leaves_no_table() -> Result<()> {
    let tables = Tables::new()?;
    for format in ["parquet", "iceberg", "csv", "json"] {
        for create in [
            "CREATE TABLE",
            "CREATE TABLE IF NOT EXISTS",
            "CREATE OR REPLACE TABLE",
        ] {
            fails(&tables, &format!("{create} t USING {format} AS {FAILS}")).await?;
            let shown = tables.sql("SHOW TABLES").await?;
            assert!(rows_of(&shown)?.is_empty(), "{create} USING {format}");
        }
        // Nothing of the failed statements is in the way, and nothing of them is read.
        let create = format!("CREATE TABLE t USING {format} AS SELECT 7 AS x");
        tables.sql(&create).await?;
        assert_eq!(
            rows_of(&tables.sql("SELECT * FROM t").await?)?,
            ["7"],
            "{format}"
        );
        tables.sql("DROP TABLE t").await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_failed_replacement_keeps_the_table() -> Result<()> {
    let tables = Tables::new()?;
    for format in ["parquet", "iceberg"] {
        let table = format!("t_{format}");
        tables
            .sql(&format!(
                "CREATE TABLE {table} USING {format} AS SELECT 'a' AS old"
            ))
            .await?;
        for replace in ["REPLACE TABLE", "CREATE OR REPLACE TABLE"] {
            fails(
                &tables,
                &format!("{replace} {table} USING {format} AS {FAILS}"),
            )
            .await?;
            let rows = tables.sql(&format!("SELECT old FROM {table}")).await?;
            assert_eq!(rows_of(&rows)?, ["a"], "{replace} USING {format}");
        }
    }
    let missing = tables
        .sql("REPLACE TABLE nope USING iceberg AS SELECT 1 AS x")
        .await;
    assert!(missing.is_err_and(|e| e.to_string().contains("nope")));
    Ok(())
}

/// A replaced table has the columns, the partitioning and the format of its new definition.
#[tokio::test]
async fn a_replacement_defines_the_table_anew() -> Result<()> {
    let tables = Tables::new()?;
    for format in ["parquet", "iceberg"] {
        let create = format!("CREATE TABLE t (x INT, p INT) USING {format} PARTITIONED BY (p)");
        tables.sql(&create).await?;
        tables.sql("INSERT INTO t VALUES (1, 2)").await?;
        for (query, types, rows) in [
            ("SELECT 1.5D AS x", "x double", "1.5"),
            ("SELECT 'a' AS x, 1 AS y", "x string,y int", "a|1"),
            ("SELECT named_struct('b', 1).b AS y", "y int", "1"),
            ("SELECT DATE'2024-01-01' AS y", "y date", "2024-01-01"),
        ] {
            tables
                .sql(&format!(
                    "CREATE OR REPLACE TABLE t USING {format} AS {query}"
                ))
                .await?;
            let described = rows_of(&tables.sql("DESCRIBE t").await?)?;
            let described = (described.iter())
                .map(|row| row.split('|').take(2).collect::<Vec<_>>().join(" "))
                .collect::<Vec<_>>();
            assert_eq!(described.join(","), types, "{format}: {query}");
            // Later writes find the table as it is now. The table is only read after them, as a
            // test session keeps the list of files that it has read.
            tables.sql(&format!("INSERT INTO t {query}")).await?;
            let read = rows_of(&tables.sql("SELECT * FROM t").await?)?;
            assert_eq!(read, [rows, rows], "{format}: {query}");
        }
        tables.sql("DROP TABLE t").await?;
    }
    Ok(())
}

/// The replacement of an Iceberg table keeps its history, as in Spark.
#[tokio::test]
async fn a_replaced_iceberg_table_keeps_its_history() -> Result<()> {
    let tables = Tables::new()?;
    let query = async |sql: &str| -> Result<Vec<String>> { rows_of(&tables.sql(sql).await?) };
    query("CREATE TABLE t USING iceberg AS SELECT 1 AS x").await?;
    query("CREATE OR REPLACE TABLE t USING iceberg AS SELECT 'a' AS x, 2 AS y").await?;
    query("REPLACE TABLE t USING iceberg PARTITIONED BY (y) AS SELECT 'b' AS z, 3 AS y").await?;
    assert_eq!(
        query("SELECT operation FROM t.snapshots ORDER BY committed_at").await?,
        ["append", "overwrite", "overwrite"],
    );
    assert_eq!(query("SELECT partition.y FROM t.files").await?, ["3"]);
    let first = query("SELECT snapshot_id FROM t.snapshots ORDER BY committed_at").await?;
    for (snapshot, rows) in first.iter().zip(["1", "a|2", "b|3"]) {
        let read = query(&format!("SELECT * FROM t VERSION AS OF {snapshot}")).await?;
        assert_eq!(read, [rows]);
    }
    Ok(())
}
