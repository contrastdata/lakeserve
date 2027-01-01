//! Iceberg's write-audit-publish: `spark.wap.branch` and `spark.wap.id`, `publish_changes` and
//! `cherrypick_snapshot`. The expected rows and errors are those of Spark 4.1.1 with Iceberg 1.11.0.

use lakeserve_plan::config::PlanConfig;

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

/// The write-audit-publish settings of a session.
#[derive(Clone, Copy, Default)]
struct Wap {
    branch: Option<&'static str>,
    id: Option<&'static str>,
}

const OFF: Wap = Wap {
    branch: None,
    id: None,
};

fn branch(name: &'static str) -> Wap {
    Wap {
        branch: Some(name),
        ..OFF
    }
}

fn id(id: &'static str) -> Wap {
    Wap {
        id: Some(id),
        ..OFF
    }
}

/// The sorted rows that `statement` gives.
async fn run(tables: &Tables, wap: Wap, statement: &str) -> Result<Vec<String>> {
    let iceberg_options = [("wap-branch", wap.branch), ("wap-id", wap.id)]
        .into_iter()
        .filter_map(|(key, value)| Some((key.to_string(), value?.to_string())))
        .collect();
    let config = PlanConfig {
        iceberg_options,
        ..Default::default()
    };
    let batches = tables
        .sql_with_config(statement, config)
        .await
        .map_err(|error| format!("{statement}: {error}"))?;
    let mut rows = rows_of(&batches)?;
    rows.sort();
    Ok(rows)
}

async fn error(tables: &Tables, wap: Wap, statement: &str) -> Result<String> {
    match run(tables, wap, statement).await {
        Ok(_) => Err(format!("{statement} succeeded").into()),
        Err(error) => Ok(error.to_string()),
    }
}

async fn assert_error(tables: &Tables, wap: Wap, statement: &str, expected: &str) -> Result<()> {
    let error = error(tables, wap, statement).await?;
    assert!(error.contains(expected), "{statement}: {error}");
    Ok(())
}

/// A session with the empty table `t` that takes part in write-audit-publish.
async fn audited_table(properties: &str, partitioning: &str) -> Result<Tables> {
    let tables = local().await?;
    tables
        .sql(&format!(
            "CREATE TABLE t (i INT, s STRING) USING iceberg {partitioning} \
             TBLPROPERTIES ('write.wap.enabled' = 'true', {properties})"
        ))
        .await?;
    Ok(tables)
}

/// The id of the snapshot committed last.
async fn last_snapshot(tables: &Tables) -> Result<String> {
    let rows = run(
        tables,
        OFF,
        "SELECT max_by(snapshot_id, struct(committed_at, snapshot_id)) FROM t.snapshots",
    )
    .await?;
    Ok(rows.concat())
}

#[test]
fn the_branch_of_the_session_is_read_and_written() -> Result<()> {
    on_server_stack(|| async {
        for mode in ["copy-on-write", "merge-on-read"] {
            let tables = audited_table(
                &format!(
                    "'format-version' = '2', 'write.delete.mode' = '{mode}', \
                     'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}'"
                ),
                "",
            )
            .await?;
            run(&tables, OFF, "INSERT INTO t VALUES (1, 'a')").await?;
            // Without the branch, the table is read as it is; the first write makes the branch.
            let wap = branch("audit");
            assert_eq!(run(&tables, wap, "SELECT * FROM t").await?, ["1|a"]);
            for (statement, expected) in [
                ("INSERT INTO t VALUES (2, 'b')", vec!["1|a", "2|b"]),
                ("UPDATE t SET s = 'z' WHERE i = 1", vec!["1|z", "2|b"]),
                ("DELETE FROM t WHERE i = 2", vec!["1|z"]),
                (
                    "MERGE INTO t USING (SELECT 1 AS i UNION ALL SELECT 9) s ON t.i = s.i \
                     WHEN MATCHED THEN UPDATE SET s = 'm' \
                     WHEN NOT MATCHED THEN INSERT (i, s) VALUES (s.i, 'n')",
                    vec!["1|m", "9|n"],
                ),
                ("INSERT OVERWRITE t VALUES (5, 'o')", vec!["5|o"]),
            ] {
                run(&tables, wap, statement).await?;
                assert_eq!(
                    run(&tables, wap, "SELECT * FROM t").await?,
                    expected,
                    "{mode}: {statement}"
                );
                for (wap, query) in [
                    (OFF, "SELECT * FROM t"),
                    (wap, "SELECT * FROM t.branch_main"),
                    (wap, "SELECT * FROM t VERSION AS OF 'main'"),
                ] {
                    assert_eq!(run(&tables, wap, query).await?, ["1|a"], "{mode}: {query}");
                }
            }
            // The branch that a statement names goes before the session's.
            run(&tables, wap, "INSERT INTO t.branch_main VALUES (70, 'g')").await?;
            assert_eq!(run(&tables, OFF, "SELECT * FROM t").await?, ["1|a", "70|g"]);
            assert_eq!(run(&tables, wap, "SELECT * FROM t").await?, ["5|o"]);
            assert_eq!(
                run(&tables, wap, "SELECT name, type FROM t.refs").await?,
                ["audit|BRANCH", "main|BRANCH"]
            );
        }
        Ok(())
    })
}

#[test]
fn other_tables_ignore_the_settings() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run(&tables, OFF, "CREATE TABLE t (i INT) USING iceberg").await?;
        for wap in [
            branch("audit"),
            id("w"),
            Wap {
                branch: Some("audit"),
                id: Some("w"),
            },
        ] {
            run(&tables, wap, "INSERT INTO t VALUES (1)").await?;
        }
        assert_eq!(run(&tables, OFF, "SELECT * FROM t").await?, ["1", "1", "1"]);
        assert_eq!(
            run(&tables, OFF, "SELECT name FROM t.refs").await?,
            ["main"]
        );
        run(
            &tables,
            id("w"),
            "CREATE TABLE u USING iceberg AS SELECT 1 AS i",
        )
        .await?;
        assert_error(
            &tables,
            id("w"),
            "CREATE TABLE v USING iceberg TBLPROPERTIES ('write.wap.enabled' = 'true') \
             AS SELECT 1 AS i",
            "create the table first",
        )
        .await
    })
}

#[test]
fn staged_snapshots_are_in_the_table_but_not_current() -> Result<()> {
    on_server_stack(|| async {
        for version in ["2", "3"] {
            let tables = audited_table(&format!("'format-version' = '{version}'"), "").await?;
            run(&tables, id("w0"), "INSERT INTO t VALUES (1, 'a')").await?;
            assert!(run(&tables, OFF, "SELECT * FROM t").await?.is_empty());
            assert_eq!(
                run(&tables, OFF, "SELECT count(*) FROM t.refs").await?,
                ["0"]
            );
            assert_eq!(
                run(
                    &tables,
                    OFF,
                    "SELECT operation, summary['wap.id'], parent_id IS NULL FROM t.snapshots"
                )
                .await?,
                ["append|w0|true"]
            );
            run(&tables, OFF, "INSERT INTO t VALUES (2, 'b'), (3, 'c')").await?;
            for (wap, statement) in [
                (id("w1"), "INSERT INTO t VALUES (4, 'd')"),
                (id("w2"), "DELETE FROM t WHERE i = 2"),
                (id("w3"), "INSERT OVERWRITE t VALUES (5, 'e')"),
                (id("w4"), "UPDATE t SET s = 'u' WHERE i = 2"),
            ] {
                run(&tables, wap, statement).await?;
                assert_eq!(
                    run(&tables, wap, "SELECT * FROM t").await?,
                    ["2|b", "3|c"],
                    "{statement}"
                );
            }
            assert_error(
                &tables,
                Wap {
                    branch: Some("b"),
                    id: Some("w0"),
                },
                "INSERT INTO t VALUES (3, 'c')",
                "Cannot set both WAP ID and branch, but got ID [w0] and branch [b]",
            )
            .await?;

            // Made from the current snapshot, so that it becomes the current one itself.
            let published = run(
                &tables,
                OFF,
                "CALL spark_catalog.system.publish_changes('t', 'w1')",
            )
            .await?;
            let ids = published[0].split('|').collect::<Vec<_>>();
            assert_eq!(ids[0], ids[1], "{published:?}");
            assert_eq!(
                run(&tables, OFF, "SELECT * FROM t").await?,
                ["2|b", "3|c", "4|d"]
            );
            // Made from no snapshot: a new one adds its rows.
            let published = run(
                &tables,
                OFF,
                "CALL spark_catalog.system.publish_changes('t', 'w0')",
            )
            .await?;
            let ids = published[0].split('|').collect::<Vec<_>>();
            assert_ne!(ids[0], ids[1], "{published:?}");
            assert_eq!(
                run(&tables, OFF, "SELECT * FROM t").await?,
                ["1|a", "2|b", "3|c", "4|d"]
            );
            assert_eq!(
                run(
                    &tables,
                    OFF,
                    "SELECT s.operation, s.summary['published-wap-id'], \
                     s.summary['source-snapshot-id'] = o.snapshot_id, \
                     s.summary['added-records'], s.summary['total-records'] \
                     FROM t.snapshots s JOIN t.snapshots o ON o.summary['wap.id'] = 'w0' \
                     WHERE s.summary['published-wap-id'] IS NOT NULL"
                )
                .await?,
                ["append|w0|true|1|4"]
            );
            if version == "3" {
                // The published rows have ids of their own.
                let ids = "SELECT count(*) = count(DISTINCT first_row_id) FROM t.files";
                assert_eq!(run(&tables, OFF, ids).await?, ["true"]);
            }
            run(&tables, id("w1"), "INSERT INTO t VALUES (9, 'z')").await?;
            for (wap_id, expected) in [
                (
                    "w0",
                    "Duplicate request to cherry pick wap id that was published already: w0",
                ),
                (
                    "w1",
                    "Cannot apply non-unique WAP ID. Found multiple snapshots with WAP ID 'w1'",
                ),
                ("nope", "Cannot apply unknown WAP ID 'nope'"),
                ("w4", "not append, dynamic overwrite, or fast-forward"),
            ] {
                let call = format!("CALL spark_catalog.system.publish_changes('t', '{wap_id}')");
                assert_error(&tables, OFF, &call, expected).await?;
            }
        }
        Ok(())
    })
}

#[test]
fn a_snapshot_of_a_branch_is_picked_once() -> Result<()> {
    on_server_stack(|| async {
        let tables = audited_table("'format-version' = '2'", "PARTITIONED BY (s)").await?;
        let run = async |statement: &str| run(&tables, OFF, statement).await;
        run("INSERT INTO t VALUES (1, 'a'), (2, 'b')").await?;
        let first = last_snapshot(&tables).await?;
        run("ALTER TABLE t CREATE BRANCH x").await?;
        run("INSERT INTO t.branch_x VALUES (3, 'c')").await?;
        let next = last_snapshot(&tables).await?;
        let pick = |id: &str| format!("CALL spark_catalog.system.cherrypick_snapshot('t', {id})");
        assert_eq!(run(&pick(&next)).await?, [format!("{next}|{next}")]);
        for id in [&next, &first] {
            let expected = format!("Cannot cherrypick snapshot {id}: already an ancestor");
            assert_error(&tables, OFF, &pick(id), &expected).await?;
        }
        run("INSERT INTO t.branch_x VALUES (4, 'd')").await?;
        let diverged = last_snapshot(&tables).await?;
        run("INSERT INTO t VALUES (5, 'a')").await?;
        run(&pick(&diverged)).await?;
        let made = last_snapshot(&tables).await?;
        assert_eq!(
            run("SELECT * FROM t").await?,
            ["1|a", "2|b", "3|c", "4|d", "5|a"]
        );
        let expected = format!(
            "Cannot cherrypick snapshot {diverged}: already picked to create ancestor {made}"
        );
        assert_error(&tables, OFF, &pick(&diverged), &expected).await?;
        assert_error(
            &tables,
            OFF,
            &pick("12"),
            "Cannot cherry-pick unknown snapshot ID: 12",
        )
        .await
    })
}

#[test]
fn replaced_partitions_are_picked_while_they_are_as_they_were() -> Result<()> {
    on_server_stack(|| async {
        let tables = audited_table("'format-version' = '2'", "PARTITIONED BY (s)").await?;
        let dynamic = |statement: &str| {
            let config = PlanConfig {
                dynamic_partition_overwrite: true,
                ..Default::default()
            };
            let statement = statement.to_string();
            let tables = &tables;
            async move { tables.sql_with_config(&statement, config).await }
        };
        let run = async |statement: &str| run(&tables, OFF, statement).await;
        let pick = |id: &str| format!("CALL spark_catalog.system.cherrypick_snapshot('t', {id})");
        run("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (5, 'a')").await?;
        run("ALTER TABLE t CREATE BRANCH x").await?;
        dynamic("INSERT OVERWRITE t.branch_x VALUES (6, 'a')").await?;
        let replaced = last_snapshot(&tables).await?;
        run("INSERT INTO t VALUES (7, 'b')").await?;
        run(&pick(&replaced)).await?;
        assert_eq!(run("SELECT * FROM t").await?, ["2|b", "6|a", "7|b"]);

        run("ALTER TABLE t CREATE BRANCH y").await?;
        dynamic("INSERT OVERWRITE t.branch_y VALUES (8, 'a')").await?;
        let replaced = last_snapshot(&tables).await?;
        run("INSERT INTO t VALUES (9, 'a')").await?;
        assert_error(
            &tables,
            OFF,
            &pick(&replaced),
            "Cannot cherry-pick replace partitions with changed partition: s=a",
        )
        .await?;
        run("DELETE FROM t.branch_y WHERE i = 8").await?;
        let deleted = last_snapshot(&tables).await?;
        let expected = format!(
            "Cannot cherry-pick snapshot {deleted}: not append, dynamic overwrite, or fast-forward"
        );
        assert_error(&tables, OFF, &pick(&deleted), &expected).await?;
        // What failed left nothing behind, and the files of the branches are all there.
        assert_eq!(run("SELECT * FROM t").await?, ["2|b", "6|a", "7|b", "9|a"]);
        assert_eq!(run("SELECT * FROM t.branch_x").await?, ["2|b", "6|a"]);
        Ok(())
    })
}
