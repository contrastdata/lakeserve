//! Tables that a query defines have columns that can be NULL, as in Spark, whatever the query
//! gives.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

const QUERY: &str = "SELECT 1 AS a, named_struct('x', 1) AS s, array(1) AS r, map('k', 1) AS m";
const NULLS: &str =
    "(NULL, named_struct('x', NULL), array(NULL), map('k', NULL)), (NULL, NULL, NULL, NULL)";

#[test]
fn a_later_insert_can_write_null() -> Result<()> {
    on_server_stack(|| async {
        for (tables, format, create) in [
            (Tables::new()?, "parquet", "CREATE TABLE"),
            (Tables::new()?, "json", "CREATE TABLE"),
            (local().await?, "iceberg", "CREATE TABLE"),
            (local().await?, "iceberg", "CREATE OR REPLACE TABLE"),
        ] {
            if create != "CREATE TABLE" {
                rows(&tables, "CREATE TABLE t (a STRING NOT NULL) USING iceberg").await?;
            }
            rows(&tables, &format!("{create} t USING {format} AS {QUERY}")).await?;
            rows(&tables, &format!("INSERT INTO t VALUES {NULLS}")).await?;
            assert_eq!(
                rows(
                    &tables,
                    "SELECT a IS NULL, s IS NULL, s.x IS NULL, r[0] IS NULL, m['k'] IS NULL, count(*) \
                     FROM t GROUP BY ALL ORDER BY 1, 2",
                )
                .await?,
                [
                    "false|false|false|false|false|1",
                    "true|false|true|true|true|1",
                    "true|true|true|true|true|1",
                ],
                "{create} {format}"
            );
        }
        Ok(())
    })
}

#[test]
fn a_declared_column_still_refuses_null() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        rows(&tables, "CREATE TABLE t (a INT NOT NULL) USING iceberg").await?;
        rows(&tables, "INSERT INTO t SELECT 1").await?;
        let result = rows(&tables, "INSERT INTO t VALUES (NULL)").await;
        assert!(result.is_err_and(|error| error.to_string().contains("NOT_NULL")));
        Ok(())
    })
}
