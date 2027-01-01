//! Writes of some partitions of a table of files. The expected rows are Spark 4.1.1's.

use std::fs;
use std::path::Path;

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// A session whose `INSERT OVERWRITE` is in the dynamic mode or the static one.
struct Session {
    tables: Tables,
    dynamic: bool,
}

impl Session {
    fn new(dynamic: bool) -> Result<Self> {
        let tables = Tables::new()?;
        Ok(Self { tables, dynamic })
    }

    async fn rows(&self, sql: &str) -> Result<Vec<String>> {
        // Test sessions keep listings of directories, which a plain insert leaves as they are.
        let runtime = self.tables.session.runtime_env();
        if let Some(listings) = runtime.cache_manager.get_list_files_cache() {
            listings.clear();
        }
        let config = PlanConfig {
            dynamic_partition_overwrite: self.dynamic,
            ..Default::default()
        };
        rows_of(&self.tables.sql_with_config(sql, config).await?)
    }

    async fn assert_fails(&self, sql: &str, expected: &str) -> Result<()> {
        let error = match self.rows(sql).await {
            Ok(rows) => return Err(format!("{sql} gave {rows:?}").into()),
            Err(error) => error.to_string(),
        };
        assert!(error.contains(expected), "{sql}: {error}");
        Ok(())
    }
}

/// Creates `t` anew with a row in each of four partitions.
async fn fill(session: &Session, format: &str) -> Result<()> {
    let location = session.tables.dir.path().join("t");
    session.rows("DROP TABLE IF EXISTS t").await?;
    if location.exists() {
        fs::remove_dir_all(&location)?;
    }
    session
        .rows(&format!(
            "CREATE TABLE t (id INT, v STRING, p INT, q STRING) USING {format} \
             PARTITIONED BY (p, q) LOCATION '{}'",
            location.display()
        ))
        .await?;
    let insert = "INSERT INTO t VALUES (1, 'x', 1, 'a'), (2, 'x', 1, 'b'), (3, 'x', 2, 'a'), \
                  (4, 'x', 2, 'b')";
    session.rows(insert).await?;
    Ok(())
}

/// The ids in `t` after `statement`.
async fn ids_after(session: &Session, format: &str, statement: &str) -> Result<String> {
    fill(session, format).await?;
    session.rows(statement).await?;
    Ok(session
        .rows("SELECT concat(id, v) FROM t ORDER BY id, p, q")
        .await?
        .join(" "))
}

#[test]
fn rows_are_inserted_into_the_partition_named() -> Result<()> {
    on_server_stack(|| async {
        let session = Session::new(false)?;
        for format in ["parquet", "csv"] {
            fill(&session, format).await?;
            for statement in [
                "INSERT INTO t PARTITION (p = 1, q = 'a') VALUES (5, 'y'), (6, 'y')",
                "INSERT INTO t PARTITION (p = '03', q) VALUES (7, 'y', 'c')",
                "INSERT INTO t PARTITION (p, q) VALUES (8, 'y', 4, 'd')",
                "INSERT INTO t PARTITION (q = 'e', p = 4) VALUES (9, 'y')",
                "INSERT INTO t PARTITION (p = 5, q = 'a') (v, id) VALUES ('y', 10)",
                "INSERT INTO t PARTITION (p = 5, q = 'a') BY NAME SELECT 'y' AS v, 11 AS id",
                "INSERT INTO t PARTITION (p = 5, q = 'a/b c=%') VALUES (12, 'y')",
            ] {
                session.rows(statement).await?;
            }
            assert_eq!(
                session
                    .rows("SELECT * FROM t WHERE v = 'y' ORDER BY id")
                    .await?,
                [
                    "5|y|1|a",
                    "6|y|1|a",
                    "7|y|3|c",
                    "8|y|4|d",
                    "9|y|4|e",
                    "10|y|5|a",
                    "11|y|5|a",
                    "12|y|5|a/b c=%",
                ],
                "{format}"
            );
        }
        for (statement, expected) in [
            (
                "INSERT INTO t PARTITION (p = 'x', q = 'a') VALUES (1, 'z')",
                "CAST_INVALID_INPUT",
            ),
            (
                "INSERT INTO t PARTITION (id = 1) VALUES ('z', 1, 'a')",
                "id is not an identity partition column",
            ),
            (
                "INSERT INTO t PARTITION (p = 1, p = 2) VALUES (1, 'z', 'a')",
                "duplicate partition column",
            ),
        ] {
            session.assert_fails(statement, expected).await?;
        }
        Ok(())
    })
}

#[test]
fn partitions_are_overwritten() -> Result<()> {
    on_server_stack(|| async {
        for (statement, by_statement, by_rows) in [
            (
                "INSERT OVERWRITE t PARTITION (p = 1, q = 'a') VALUES (9, 'n')",
                "2x 3x 4x 9n",
                "2x 3x 4x 9n",
            ),
            (
                "INSERT OVERWRITE t PARTITION (p = 1, q) VALUES (9, 'n', 'a')",
                "3x 4x 9n",
                "2x 3x 4x 9n",
            ),
            (
                "INSERT OVERWRITE t PARTITION (p, q) VALUES (9, 'n', 1, 'a')",
                "9n",
                "2x 3x 4x 9n",
            ),
            (
                "INSERT OVERWRITE t VALUES (9, 'n', 1, 'a'), (8, 'n', 7, 'a')",
                "8n 9n",
                "2x 3x 4x 8n 9n",
            ),
            // No row tells which partition to overwrite.
            (
                "INSERT OVERWRITE t PARTITION (p = 1, q = 'a') SELECT 1, 'x' WHERE false",
                "2x 3x 4x",
                "2x 3x 4x",
            ),
            (
                "INSERT OVERWRITE t PARTITION (p = 1, q) SELECT 1, 'x', 'b' WHERE false",
                "3x 4x",
                "1x 2x 3x 4x",
            ),
            (
                "INSERT OVERWRITE t SELECT 1, 'x', 1, 'b' WHERE false",
                "",
                "1x 2x 3x 4x",
            ),
            (
                "INSERT OVERWRITE t PARTITION (p = 1, q = 'a') IF NOT EXISTS VALUES (9, 'n')",
                "1x 2x 3x 4x",
                "1x 2x 3x 4x",
            ),
            (
                "INSERT OVERWRITE t PARTITION (p = 7, q = 'a') IF NOT EXISTS VALUES (9, 'n')",
                "1x 2x 3x 4x 9n",
                "1x 2x 3x 4x 9n",
            ),
            // The rows that a statement replaces can be its input. Spark refuses this.
            (
                "INSERT OVERWRITE t PARTITION (p = 1, q = 'a') SELECT id + 4, v FROM t WHERE p = 1",
                "2x 3x 4x 5x 6x",
                "2x 3x 4x 5x 6x",
            ),
            (
                "INSERT OVERWRITE t SELECT id + 4, v, p, q FROM t WHERE p = 1 AND q = 'a'",
                "5x",
                "2x 3x 4x 5x",
            ),
            // So can it overwrite by a condition on partition columns.
            (
                "INSERT INTO t REPLACE WHERE p = 2 SELECT 9, 'n', 2, 'c'",
                "1x 2x 9n",
                "1x 2x 9n",
            ),
        ] {
            for (dynamic, expected) in [(false, by_statement), (true, by_rows)] {
                let session = Session::new(dynamic)?;
                for format in ["parquet", "json"] {
                    let found = ids_after(&session, format, statement).await?;
                    assert_eq!(found, expected, "{format}, dynamic {dynamic}: {statement}");
                }
            }
        }

        // An option of the write goes before the session's mode.
        for (dynamic, mode, expected) in [(false, "dynamic", "2x 3x 4x 9n"), (true, "STATIC", "9n")]
        {
            let session = Session::new(dynamic)?;
            let statement = format!(
                "INSERT OVERWRITE t WITH ('partitionOverwriteMode' = '{mode}') \
                 VALUES (9, 'n', 1, 'a')"
            );
            let found = ids_after(&session, "parquet", &statement).await?;
            assert_eq!(found, expected, "{statement}");
        }

        let session = Session::new(false)?;
        fill(&session, "parquet").await?;
        for (statement, expected) in [
            (
                "INSERT INTO t PARTITION (p = 1, q = 'a') IF NOT EXISTS VALUES (9, 'n')",
                "INSERT INTO ... IF NOT EXISTS is not valid",
            ),
            (
                "INSERT OVERWRITE t PARTITION (p = 1, q) IF NOT EXISTS VALUES (9, 'n', 'a')",
                "IF NOT EXISTS with dynamic partitions: q",
            ),
            (
                "INSERT INTO t REPLACE WHERE id = 2 SELECT 9, 'n', 2, 'c'",
                "not one of its partition columns",
            ),
        ] {
            session.assert_fails(statement, expected).await?;
        }
        Ok(())
    })
}

#[test]
fn directories_may_spell_a_value_in_another_way() -> Result<()> {
    on_server_stack(|| async {
        let session = Session::new(false)?;
        fill(&session, "parquet").await?;
        let table = session.tables.dir.path().join("t");
        fs::rename(table.join("p=1"), table.join("p=01"))?;
        session
            .rows("INSERT OVERWRITE t PARTITION (p = 1, q = 'a') VALUES (9, 'n')")
            .await?;
        let found = session.rows("SELECT id FROM t ORDER BY id").await?;
        assert_eq!(found, ["2", "3", "4", "9"]);
        Ok(())
    })
}

#[test]
fn a_write_that_fails_keeps_the_rows() -> Result<()> {
    on_server_stack(|| async {
        let session = Session::new(false)?;
        for target in ["t", "t PARTITION (p = 1, q)"] {
            fill(&session, "parquet").await?;
            let columns = match target {
                "t" => "'a', 1, 'a'",
                _ => "'a', 'a'",
            };
            let statement = format!(
                "INSERT OVERWRITE {target} SELECT CAST(IF(id = 999, raise_error('no'), id) AS INT), \
                 {columns} FROM range(1000)"
            );
            session.assert_fails(&statement, "no").await?;
            let found = session
                .rows("SELECT id FROM t WHERE v = 'x' ORDER BY id")
                .await?;
            assert_eq!(found, ["1", "2", "3", "4"], "{target}");
        }
        Ok(())
    })
}

#[test]
fn a_directory_can_be_overwritten_from_itself() -> Result<()> {
    on_server_stack(|| async {
        let session = Session::new(false)?;
        let path = session.tables.dir.path().join("d");
        let directory = |path: &Path| format!("parquet.`{}`", path.display());
        let overwrite = format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet",
            path.display()
        );
        session
            .rows(&format!("{overwrite} SELECT id FROM range(10)"))
            .await?;
        let table = directory(&path);
        session
            .rows(&format!("{overwrite} SELECT id FROM {table} WHERE id > 7"))
            .await?;
        let found = session
            .rows(&format!("SELECT id FROM {table} ORDER BY id"))
            .await?;
        assert_eq!(found, ["8", "9"]);
        Ok(())
    })
}
