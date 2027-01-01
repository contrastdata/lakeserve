//! Iceberg's incremental reads, with the options `start-snapshot-id` and `end-snapshot-id`. The
//! expected rows and errors are those of Spark 4.1.1 with Iceberg 1.11.0.

use lakeserve_plan::config::PlanConfig;

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

/// The sorted rows of `query` whose tables are read with `options`.
async fn read(tables: &Tables, options: &[(&str, &str)], query: &str) -> Result<Vec<String>> {
    let config = PlanConfig {
        iceberg_options: options
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
        ..Default::default()
    };
    let batches = tables
        .sql_with_config(query, config)
        .await
        .map_err(|error| format!("{options:?}: {error}"))?;
    let mut rows = rows_of(&batches)?;
    rows.sort();
    Ok(rows)
}

/// The ids of the snapshots of `t` in the order of their commits.
async fn snapshots(tables: &Tables) -> Result<Vec<String>> {
    rows_of(
        &tables
            .sql("SELECT snapshot_id FROM t.snapshots ORDER BY committed_at")
            .await?,
    )
}

/// A table with the snapshots: append of 1 and 2, append of 3, delete of 1, append of 4, append of
/// 5 with a new column, overwrite by 6.
async fn history(properties: &str) -> Result<(Tables, Vec<String>)> {
    let tables = local().await?;
    for statement in [
        &format!("CREATE TABLE t (i INT, s STRING) USING iceberg TBLPROPERTIES ({properties})"),
        "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO t VALUES (3, 'c')",
        "DELETE FROM t WHERE i = 1",
        "INSERT INTO t VALUES (4, 'd')",
        "ALTER TABLE t ADD COLUMN x INT",
        "INSERT INTO t VALUES (5, 'e', 9)",
        "INSERT OVERWRITE t VALUES (6, 'f', 1)",
    ] {
        tables.sql(statement).await?;
        // The time of a commit orders the snapshots here.
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    let snapshots = snapshots(&tables).await?;
    assert_eq!(snapshots.len(), 6);
    Ok((tables, snapshots))
}

#[test]
fn appends_between_two_snapshots_are_read() -> Result<()> {
    on_server_stack(|| async {
        for properties in [
            "'format-version' = '2'",
            "'format-version' = '2', 'write.delete.mode' = 'merge-on-read'",
            "'format-version' = '3', 'write.delete.mode' = 'merge-on-read'",
            "'format-version' = '1'",
            // Every append merges the manifests before it into its own.
            "'format-version' = '2', 'commit.manifest.min-count-to-merge' = '2'",
        ] {
            let (tables, ids) = history(properties).await?;
            let id = |index: usize| ids[index].as_str();
            for (options, expected) in [
                (
                    vec![("start-snapshot-id", id(0))],
                    vec!["3|c|", "4|d|", "5|e|9"],
                ),
                (
                    vec![("start-snapshot-id", id(0)), ("end-snapshot-id", id(1))],
                    vec!["3|c|"],
                ),
                (
                    vec![("start-snapshot-id", id(0)), ("end-snapshot-id", id(3))],
                    vec!["3|c|", "4|d|"],
                ),
                (
                    vec![("start-snapshot-id", id(2)), ("end-snapshot-id", id(4))],
                    vec!["4|d|", "5|e|9"],
                ),
                (vec![("start-snapshot-id", id(4))], vec![]),
                (
                    vec![("start-snapshot-id", id(0)), ("branch", "main")],
                    vec!["3|c|", "4|d|", "5|e|9"],
                ),
            ] {
                let rows = read(&tables, &options, "SELECT * FROM t").await?;
                assert_eq!(rows, expected, "{properties}: {options:?}");
                let count = read(&tables, &options, "SELECT count(*), max(i) FROM t").await?;
                let max = expected.last().map_or("", |row| &row[..1]);
                assert_eq!(count, [format!("{}|{max}", expected.len())], "{options:?}");
            }
            let all = [("start-snapshot-id", id(0))];
            for (query, expected) in [
                ("SELECT s FROM t WHERE i > 3", vec!["d", "e"]),
                ("SELECT i FROM t WHERE x = 9", vec!["5"]),
                ("SELECT i FROM t ORDER BY i DESC LIMIT 1", vec!["5"]),
                ("SELECT count(*) FROM t a JOIN t b ON a.i = b.i", vec!["3"]),
            ] {
                assert_eq!(read(&tables, &all, query).await?, expected, "{query}");
            }
            // Reads without the options are what they were.
            assert_eq!(read(&tables, &[], "SELECT * FROM t").await?, ["6|f|1"]);
        }
        Ok(())
    })
}

#[test]
fn a_branch_ends_an_incremental_read() -> Result<()> {
    on_server_stack(|| async {
        let (tables, ids) = history("'format-version' = '2'").await?;
        let last = ids[5].as_str();
        tables.sql("ALTER TABLE t CREATE BRANCH b").await?;
        tables
            .sql("INSERT INTO t.branch_b VALUES (7, 'g', 2)")
            .await?;
        let of_branch = [("start-snapshot-id", last), ("branch", "b")];
        assert_eq!(
            read(&tables, &of_branch, "SELECT * FROM t").await?,
            ["7|g|2"]
        );
        let end = snapshots(&tables).await?;
        let to_its_head = [
            ("start-snapshot-id", last),
            ("end-snapshot-id", end[6].as_str()),
        ];
        assert_eq!(
            read(&tables, &to_its_head, "SELECT * FROM t").await?,
            ["7|g|2"]
        );
        Ok(())
    })
}

#[test]
fn a_start_is_an_ancestor_of_the_end() -> Result<()> {
    on_server_stack(|| async {
        let (tables, ids) = history("'format-version' = '2'").await?;
        let id = |index: usize| ids[index].as_str();
        let no_ancestor = |start: &str, end: &str| {
            format!(
                "Starting snapshot (exclusive) {start} is not a parent ancestor of end snapshot {end}"
            )
        };
        for (options, expected) in [
            (
                vec![("start-snapshot-id", id(5))],
                no_ancestor(id(5), id(5)),
            ),
            (
                vec![("start-snapshot-id", id(1)), ("end-snapshot-id", id(0))],
                no_ancestor(id(1), id(0)),
            ),
            (vec![("start-snapshot-id", "7")], no_ancestor("7", id(5))),
            (
                vec![("start-snapshot-id", id(0)), ("end-snapshot-id", "7")],
                "Cannot find the end snapshot: 7".to_string(),
            ),
            (
                vec![("end-snapshot-id", id(1))],
                "Cannot set only `end-snapshot-id` for incremental scans. \
                 Please, set `start-snapshot-id` too."
                    .to_string(),
            ),
            (
                vec![("start-snapshot-id", id(0)), ("snapshot-id", id(1))],
                "Cannot set both start-snapshot-id and snapshot-id".to_string(),
            ),
        ] {
            match read(&tables, &options, "SELECT * FROM t").await {
                Ok(rows) => return Err(format!("{options:?} read {rows:?}").into()),
                Err(error) => assert!(
                    error.to_string().contains(&expected),
                    "{options:?}: {error}"
                ),
            }
        }
        Ok(())
    })
}
