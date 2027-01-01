//! The options and settings `snapshot-property.<key>` of Iceberg writes. The expected rows and
//! errors are those of Spark 4.1.1 with Iceberg 1.11.0.

use lakeserve_plan::config::PlanConfig;

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Runs `statement` in a session that sets `spark.sql.iceberg.snapshot-property.job = job`.
async fn run_as(tables: &Tables, job: &str, statement: &str) -> Result<Vec<String>> {
    let config = PlanConfig {
        iceberg_options: vec![("snapshot-property.Job".to_string(), job.to_string())],
        ..Default::default()
    };
    rows_of(&tables.sql_with_config(statement, config).await?)
}

/// The operation and the property `job` of every snapshot of `table` in order.
async fn jobs(tables: &Tables, table: &str) -> Result<Vec<String>> {
    let query = format!(
        "SELECT operation, summary['job'] FROM {table}.snapshots ORDER BY committed_at, parent_id"
    );
    rows_of(&tables.sql(&query).await?)
}

#[test]
fn every_kind_of_write_names_its_job() -> Result<()> {
    on_server_stack(|| async {
        for mode in ["copy-on-write", "merge-on-read"] {
            let tables = local().await?;
            tables
                .sql(&format!(
                    "CREATE TABLE t (i INT, s STRING) USING iceberg TBLPROPERTIES (\
                     'format-version' = '2', 'write.update.mode' = '{mode}', \
                     'write.delete.mode' = '{mode}', 'write.merge.mode' = '{mode}')"
                ))
                .await?;
            for (job, statement) in [
                ("first", "INSERT INTO t VALUES (1, 'a'), (2, 'b')"),
                ("second", "INSERT INTO t VALUES (3, 'c'), (4, 'd')"),
                ("update", "UPDATE t SET s = 'u' WHERE i = 1"),
                ("delete", "DELETE FROM t WHERE i = 2"),
                (
                    "merge",
                    "MERGE INTO t USING (SELECT 3 AS i) AS s ON t.i = s.i \
                     WHEN MATCHED THEN UPDATE SET s = 'm'",
                ),
                ("overwrite", "INSERT OVERWRITE t VALUES (5, 'e')"),
            ] {
                run_as(&tables, job, statement).await?;
            }
            tables.sql("INSERT INTO t VALUES (6, 'f')").await?;
            let jobs = jobs(&tables, "t").await?;
            let names: Vec<_> = jobs
                .iter()
                .filter_map(|row| row.split_once('|'))
                .map(|(_, job)| job)
                .collect();
            assert_eq!(
                names,
                [
                    "first",
                    "second",
                    "update",
                    "delete",
                    "merge",
                    "overwrite",
                    ""
                ],
                "{mode}"
            );
        }
        Ok(())
    })
}

#[test]
fn a_table_made_with_its_rows_names_its_job() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run_as(
            &tables,
            "create",
            "CREATE TABLE t USING iceberg AS SELECT 1 AS i",
        )
        .await?;
        assert_eq!(jobs(&tables, "t").await?, ["append|create"]);
        run_as(
            &tables,
            "replace",
            "CREATE OR REPLACE TABLE t USING iceberg AS SELECT 2 AS i",
        )
        .await?;
        assert_eq!(
            jobs(&tables, "t").await?.last().map(String::as_str),
            Some("overwrite|replace")
        );
        Ok(())
    })
}

#[test]
fn what_iceberg_sets_itself_is_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        tables.sql("CREATE TABLE t (i INT) USING iceberg").await?;
        for key in ["added-records", "total-data-files", "operation"] {
            let config = PlanConfig {
                iceberg_options: vec![(format!("snapshot-property.{key}"), "9".to_string())],
                ..Default::default()
            };
            let error = match tables
                .sql_with_config("INSERT INTO t VALUES (1)", config)
                .await
            {
                Ok(_) => return Err(format!("{key} was written").into()),
                Err(error) => error.to_string(),
            };
            assert!(
                error.contains(&format!("Cannot set the snapshot property {key}")),
                "{error}"
            );
        }
        assert!(jobs(&tables, "t").await?.is_empty());
        Ok(())
    })
}
