//! Reads and writes of an Iceberg branch by the name `table.branch_<name>`. The expected rows and
//! errors are those of Spark 4.1.1 with Iceberg 1.11.0.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

/// The sorted rows that `query` gives.
async fn rows(tables: &Tables, query: &str) -> Result<Vec<String>> {
    let mut rows = rows_of(&tables.sql(query).await?)?;
    rows.sort();
    Ok(rows)
}

async fn error(tables: &Tables, statement: &str) -> Result<String> {
    match tables.sql(statement).await {
        Ok(_) => Err(format!("{statement} succeeded").into()),
        Err(error) => Ok(error.to_string()),
    }
}

/// A session with table `t`, of the given row-level write mode, whose branch `audit` is at the
/// commit of its one row.
async fn table_with_a_branch(mode: &str) -> Result<Tables> {
    let tables = local().await?;
    tables
        .sql(&format!(
            "CREATE TABLE t (i INT, s STRING) USING iceberg TBLPROPERTIES ('format-version' = '2', \
             'write.delete.mode' = '{mode}', 'write.update.mode' = '{mode}', \
             'write.merge.mode' = '{mode}')"
        ))
        .await?;
    tables.sql("INSERT INTO t VALUES (1, 'a')").await?;
    tables.sql("ALTER TABLE t CREATE BRANCH audit").await?;
    Ok(tables)
}

#[test]
fn every_write_of_a_branch_leaves_the_table_as_it_was() -> Result<()> {
    on_server_stack(|| async {
        for mode in ["copy-on-write", "merge-on-read"] {
            let tables = table_with_a_branch(mode).await?;
            for (statement, expected) in [
                (
                    "INSERT INTO t.branch_audit VALUES (2, 'b'), (3, 'c')",
                    vec!["1|a", "2|b", "3|c"],
                ),
                (
                    "UPDATE t.branch_audit SET s = 'z' WHERE i = 1",
                    vec!["1|z", "2|b", "3|c"],
                ),
                ("DELETE FROM t.branch_audit WHERE i = 2", vec!["1|z", "3|c"]),
                (
                    "MERGE INTO t.branch_audit t USING (SELECT 1 AS i UNION ALL SELECT 9) s \
                     ON t.i = s.i WHEN MATCHED THEN UPDATE SET s = 'm' \
                     WHEN NOT MATCHED THEN INSERT (i, s) VALUES (s.i, 'n')",
                    vec!["1|m", "3|c", "9|n"],
                ),
                (
                    "INSERT OVERWRITE t.branch_audit VALUES (5, 'o')",
                    vec!["5|o"],
                ),
                ("TRUNCATE TABLE t.branch_audit", vec![]),
            ] {
                tables.sql(statement).await?;
                let of_branch = rows(&tables, "SELECT * FROM t.branch_audit").await?;
                assert_eq!(of_branch, expected, "{mode}: {statement}");
                let of_branch = rows(&tables, "SELECT * FROM t VERSION AS OF 'audit'").await?;
                assert_eq!(of_branch, expected, "{mode}: {statement}");
                assert_eq!(
                    rows(&tables, "SELECT * FROM t").await?,
                    ["1|a"],
                    "{mode}: {statement}"
                );
            }
            assert_eq!(
                rows(&tables, "SELECT count(*) FROM t.history").await?,
                ["1"]
            );
        }
        Ok(())
    })
}

#[test]
fn a_branch_moves_on_from_its_own_head() -> Result<()> {
    on_server_stack(|| async {
        let tables = table_with_a_branch("merge-on-read").await?;
        tables.sql("INSERT INTO t VALUES (10, 'main')").await?;
        tables
            .sql("INSERT INTO t.branch_audit VALUES (2, 'b')")
            .await?;
        tables.sql("DELETE FROM t WHERE i = 1").await?;
        tables
            .sql("UPDATE t.branch_audit SET s = 'x' WHERE i = 1")
            .await?;
        assert_eq!(rows(&tables, "SELECT * FROM t").await?, ["10|main"]);
        assert_eq!(
            rows(&tables, "SELECT * FROM t.branch_audit").await?,
            ["1|x", "2|b"]
        );
        // Each commit's parent is the one before it on its branch.
        assert_eq!(
            rows(
                &tables,
                "SELECT count(*) FROM t.refs r JOIN t.snapshots s ON r.snapshot_id = s.snapshot_id \
                 JOIN t.snapshots p ON s.parent_id = p.snapshot_id \
                 WHERE p.summary['added-records'] = '1' AND p.operation = 'append'"
            )
            .await?,
            ["2"]
        );
        tables
            .sql("CALL spark_catalog.system.set_current_snapshot(table => 't', ref => 'audit')")
            .await?;
        assert_eq!(rows(&tables, "SELECT * FROM t").await?, ["1|x", "2|b"]);
        tables
            .sql("INSERT INTO t.branch_main VALUES (3, 'c')")
            .await?;
        assert_eq!(
            rows(&tables, "SELECT * FROM t").await?,
            ["1|x", "2|b", "3|c"]
        );
        Ok(())
    })
}

#[test]
fn a_partitioned_branch_replaces_its_own_partitions() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        tables
            .sql("CREATE TABLE t (i INT, p STRING) USING iceberg PARTITIONED BY (p)")
            .await?;
        tables
            .sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
            .await?;
        tables
            .sql("ALTER TABLE t CREATE BRANCH audit WITH SNAPSHOT RETENTION 7 SNAPSHOTS")
            .await?;
        tables.sql("INSERT INTO t VALUES (3, 'a')").await?;
        tables
            .sql("INSERT OVERWRITE t.branch_audit PARTITION (p = 'a') VALUES (4)")
            .await?;
        assert_eq!(
            rows(&tables, "SELECT * FROM t.branch_audit").await?,
            ["2|b", "4|a"]
        );
        assert_eq!(
            rows(&tables, "SELECT * FROM t").await?,
            ["1|a", "2|b", "3|a"]
        );
        tables
            .sql("INSERT INTO t.branch_audit REPLACE WHERE p = 'b' VALUES (6, 'b')")
            .await?;
        assert_eq!(
            rows(&tables, "SELECT * FROM t.branch_audit").await?,
            ["4|a", "6|b"]
        );
        // The branch keeps its retention, as `main` does.
        assert_eq!(
            rows(
                &tables,
                "SELECT name, min_snapshots_to_keep FROM t.refs ORDER BY name"
            )
            .await?,
            ["audit|7", "main|"]
        );
        // A column added to the table is the branch's too.
        tables.sql("ALTER TABLE t ADD COLUMN x INT").await?;
        tables
            .sql("INSERT INTO t.branch_audit VALUES (5, 'c', 50)")
            .await?;
        assert_eq!(
            rows(&tables, "SELECT branch_audit.i, x FROM t.branch_audit").await?,
            ["4|", "5|50", "6|"]
        );
        Ok(())
    })
}

#[test]
fn a_branch_of_an_empty_table_is_written_before_the_table() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        tables.sql("CREATE TABLE e (i INT) USING iceberg").await?;
        tables.sql("ALTER TABLE e CREATE BRANCH b").await?;
        tables.sql("INSERT INTO e.branch_b VALUES (1)").await?;
        assert_eq!(rows(&tables, "SELECT * FROM e.branch_b").await?, ["1"]);
        assert_eq!(rows(&tables, "SELECT * FROM e").await?, [""; 0]);
        assert_eq!(rows(&tables, "SELECT name FROM e.refs").await?, ["b"]);
        tables.sql("INSERT INTO e.branch_main VALUES (5)").await?;
        assert_eq!(rows(&tables, "SELECT * FROM e").await?, ["5"]);
        assert_eq!(rows(&tables, "SELECT * FROM e.branch_b").await?, ["1"]);
        Ok(())
    })
}

#[test]
fn a_name_selects_a_tag_a_snapshot_or_a_time_to_read_only() -> Result<()> {
    on_server_stack(|| async {
        let tables = table_with_a_branch("copy-on-write").await?;
        tables.sql("ALTER TABLE t CREATE TAG v1").await?;
        let first = rows(
            &tables,
            "SELECT snapshot_id, unix_millis(committed_at) FROM t.snapshots",
        )
        .await?;
        let (id, time) = first
            .first()
            .and_then(|row| row.split_once('|'))
            .ok_or("no snapshot")?;
        tables.sql("INSERT INTO t VALUES (2, 'b')").await?;
        for name in [
            "tag_v1".to_string(),
            format!("snapshot_id_{id}"),
            format!("at_timestamp_{time}"),
        ] {
            assert_eq!(
                rows(&tables, &format!("SELECT * FROM t.{name}")).await?,
                ["1|a"],
                "{name}"
            );
            for statement in [
                format!("INSERT INTO t.{name} VALUES (3, 'c')"),
                format!("DELETE FROM t.{name} WHERE i = 1"),
                format!("UPDATE t.{name} SET i = 1"),
                format!("TRUNCATE TABLE t.{name}"),
            ] {
                let error = error(&tables, &statement).await?;
                assert!(
                    error.contains("Cannot write to table with time travel"),
                    "{statement}: {error}"
                );
            }
        }
        for (statement, expected) in [
            (
                "INSERT INTO t.branch_nope VALUES (3, 'c')",
                "Cannot use branch (does not exist): nope",
            ),
            (
                "INSERT INTO t.branch_v1 VALUES (3, 'c')",
                "v1 is a tag, not a branch. Tags cannot be targets for producing snapshots",
            ),
            (
                "DELETE FROM t.branch_v1 WHERE i = 1",
                "v1 is a tag, not a branch. Tags cannot be targets for producing snapshots",
            ),
            (
                "DELETE FROM t.branch_nope WHERE i = 1",
                "Unknown Iceberg ref: nope",
            ),
            ("SELECT * FROM t.branch_nope", "Unknown Iceberg ref: nope"),
            (
                "SELECT * FROM t.branch_audit VERSION AS OF 'v1'",
                "Cannot do time-travel based on both table identifier and AS OF",
            ),
            (
                "SELECT * FROM t.snapshot_id_12",
                "Snapshot with id 12 not found",
            ),
            ("SELECT * FROM t.snapshot_id_x", "TABLE_OR_VIEW_NOT_FOUND"),
            ("SELECT * FROM t.BRANCH_audit", "TABLE_OR_VIEW_NOT_FOUND"),
            (
                "INSERT INTO t.snapshots VALUES (1)",
                "TABLE_OR_VIEW_NOT_FOUND",
            ),
            ("DROP TABLE t.branch_audit", "TABLE_OR_VIEW_NOT_FOUND"),
        ] {
            let error = error(&tables, statement).await?;
            assert!(error.contains(expected), "{statement}: {error}");
        }
        Ok(())
    })
}
