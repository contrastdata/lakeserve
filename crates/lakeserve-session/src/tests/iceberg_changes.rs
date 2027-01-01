//! The metadata table `changes` of Iceberg tables. The rows and errors are those of Spark 4.1.1
//! with Iceberg 1.11.0.

use lakeserve_plan::config::PlanConfig;

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Each row is in a file of its own, as changes are of whole files.
const HISTORY: [&str; 8] = [
    "CREATE TABLE t (i INT, s STRING) USING iceberg PARTITIONED BY (i)",
    "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    "DELETE FROM t WHERE i = 1",
    "INSERT INTO t VALUES (4, 'd')",
    // The same rows in another file, which is no change.
    "CALL system.rewrite_data_files('t', options => map('rewrite-all', 'true'))",
    "INSERT OVERWRITE t VALUES (9, 'z')",
    "TRUNCATE TABLE t",
    "INSERT INTO t VALUES (5, 'e')",
];

const CHANGES: &str = "SELECT i, s, _change_type, _change_ordinal FROM t.changes ORDER BY ALL";

async fn run(tables: &Tables, statement: &str) -> Result<Vec<String>> {
    let batches = tables
        .sql(statement)
        .await
        .map_err(|error| format!("{statement}: {error}"))?;
    rows_of(&batches)
}

async fn run_all(tables: &Tables, statements: &[&str]) -> Result<()> {
    for statement in statements {
        run(tables, statement).await?;
    }
    Ok(())
}

/// The sorted changes that a read with `options` returns.
async fn read(tables: &Tables, options: &[(&str, &str)]) -> Result<Vec<String>> {
    let config = PlanConfig {
        iceberg_options: (options.iter())
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        ..Default::default()
    };
    let batches = tables
        .sql_with_config(CHANGES, config)
        .await
        .map_err(|error| format!("{options:?}: {error}"))?;
    rows_of(&batches)
}

async fn assert_error(tables: &Tables, statement: &str, expected: &str) -> Result<()> {
    match run(tables, statement).await {
        Ok(rows) => Err(format!("{statement} gives {rows:?}").into()),
        Err(error) => {
            assert!(error.to_string().contains(expected), "{error}");
            Ok(())
        }
    }
}

#[test]
fn every_change_is_a_row_with_its_snapshot() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run(&tables, HISTORY[0]).await?;
        assert!(run(&tables, CHANGES).await?.is_empty());
        run_all(&tables, &HISTORY[1..]).await?;
        assert_eq!(
            run(&tables, CHANGES).await?,
            [
                "1|a|DELETE|1",
                "1|a|INSERT|0",
                "2|b|DELETE|3",
                "2|b|INSERT|0",
                "3|c|DELETE|3",
                "3|c|INSERT|0",
                "4|d|DELETE|3",
                "4|d|INSERT|2",
                "5|e|INSERT|5",
                "9|z|DELETE|4",
                "9|z|INSERT|3",
            ]
        );
        for (query, expected) in [
            ("SELECT count(*) FROM t.changes", &["11"][..]),
            (
                "SELECT _change_type, count(*) FROM t.changes WHERE i > 2 GROUP BY 1 ORDER BY 1",
                &["DELETE|3", "INSERT|4"],
            ),
            ("SELECT i FROM t.changes WHERE _change_ordinal = 1", &["1"]),
            (
                "SELECT i FROM t.changes c JOIN t.snapshots s \
                 ON c._commit_snapshot_id = s.snapshot_id \
                 WHERE s.operation = 'append' AND _change_type = 'INSERT' ORDER BY i",
                &["1", "2", "3", "4", "5"],
            ),
            (
                "SELECT count(DISTINCT _file), count(DISTINCT _pos) FROM t.changes \
                 WHERE _change_type = 'INSERT' AND _change_ordinal < 3",
                &["4|1"],
            ),
            (
                "SELECT count(*) FROM (SELECT * FROM t.changes LIMIT 4)",
                &["4"],
            ),
        ] {
            assert_eq!(run(&tables, query).await?, expected, "{query}");
        }
        // The rows have the columns that the table has now.
        run(&tables, "ALTER TABLE t ADD COLUMN x INT").await?;
        let query = "SELECT * EXCEPT (_commit_snapshot_id) FROM t.changes WHERE i = 5";
        assert_eq!(run(&tables, query).await?, ["5|e||INSERT|5"]);
        Ok(())
    })
}

/// Copy-on-write writes the rows that it keeps to a new file, which are changes too.
#[test]
fn copied_rows_are_deleted_and_inserted() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run_all(
            &tables,
            &[
                "CREATE TABLE t (i INT, s STRING) USING iceberg",
                "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
                "UPDATE t SET s = 'u' WHERE i = 1",
            ],
        )
        .await?;
        assert_eq!(
            run(&tables, CHANGES).await?,
            [
                "1|a|DELETE|1",
                "1|a|INSERT|0",
                "1|u|INSERT|1",
                "2|b|DELETE|1",
                "2|b|INSERT|0",
                "2|b|INSERT|1",
            ]
        );
        Ok(())
    })
}

#[test]
fn options_choose_the_snapshots() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run_all(&tables, &HISTORY[..4]).await?;
        let snapshots = "SELECT concat_ws(',', snapshot_id, unix_millis(committed_at)) \
            FROM t.snapshots ORDER BY committed_at";
        let snapshots = run(&tables, snapshots).await?;
        let (ids, times): (Vec<_>, Vec<_>) = (snapshots.iter())
            .filter_map(|row| row.split_once(','))
            .unzip();
        let first = ["1|a|INSERT|0", "2|b|INSERT|0", "3|c|INSERT|0"];
        let second = ["1|a|DELETE|0"];
        for (options, expected) in [
            (&[("end-snapshot-id", ids[0])][..], &first[..]),
            (&[("end-timestamp", times[0])], &first),
            (
                &[("start-snapshot-id", ids[0]), ("end-snapshot-id", ids[1])],
                &second,
            ),
            (
                &[("start-timestamp", times[0]), ("end-timestamp", times[1])],
                &second,
            ),
            (&[("start-snapshot-id", ids[1])], &["4|d|INSERT|0"]),
            (&[("start-timestamp", times[2])], &[]),
            (&[("end-timestamp", "5")], &[]),
        ] {
            assert_eq!(read(&tables, options).await?, expected, "{options:?}");
        }
        let id = ids[1];
        for (options, expected) in [
            (
                &[("start-snapshot-id", id), ("end-snapshot-id", id)][..],
                "is not a parent ancestor of end snapshot",
            ),
            (
                &[("end-snapshot-id", "77")],
                "Cannot find the end snapshot: 77",
            ),
            (
                &[("start-snapshot-id", id), ("start-timestamp", "5")],
                "Cannot set both start-snapshot-id and start-timestamp for changelogs",
            ),
            (
                &[("end-snapshot-id", id), ("end-timestamp", "5")],
                "Cannot set both end-snapshot-id and end-timestamp for changelogs",
            ),
            (
                &[("start-timestamp", "5"), ("end-timestamp", "3")],
                "Cannot set start-timestamp to be greater than end-timestamp for changelogs",
            ),
            (
                &[("snapshot-id", id)],
                "Cannot select snapshot in table: CHANGES",
            ),
            (
                &[("branch", "main")],
                "Cannot select snapshot in table: CHANGES",
            ),
        ] {
            match read(&tables, options).await {
                Ok(rows) => return Err(format!("{options:?} gives {rows:?}").into()),
                Err(error) => assert!(error.to_string().contains(expected), "{error}"),
            }
        }
        Ok(())
    })
}

#[test]
fn what_cannot_be_read_is_an_error() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run_all(
            &tables,
            &[
                "CREATE TABLE t (i INT) USING iceberg \
                 TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
                "INSERT INTO t VALUES (1), (2)",
                "DELETE FROM t WHERE i = 1",
                "CREATE TABLE u (i INT, _change_type STRING) USING iceberg",
            ],
        )
        .await?;
        let error = "Delete files are currently not supported in changelog scans";
        assert_error(&tables, "SELECT * FROM t.changes", error).await?;
        let error = "with a column _change_type cannot be read";
        assert_error(&tables, "SELECT * FROM u.changes", error).await
    })
}
