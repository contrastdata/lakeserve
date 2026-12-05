//! Tables that take many small writes end with few files and few snapshots, and with the
//! rows that were written to them.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use lakeserve_maintenance::{Action, Outcome};

use super::*;

/// The most small files that a partition is left with: fewer than are merged.
const FEW_FILES: u64 = 8;

/// The most snapshots that a table is left with: its newest twenty, and fewer than are
/// expired at once.
const FEW_SNAPSHOTS: u64 = 25;

#[test]
fn hundreds_of_small_inserts_end_in_few_files_and_snapshots() {
    on_server(|| async {
        let engine = Engine::new();
        engine
            .sql("CREATE TABLE t (id BIGINT NOT NULL, body STRING) USING iceberg")
            .await;
        let maintenance = engine.maintenance();
        maintenance.lists(&table("t")).await;
        let mut expected = vec![];
        for batch in 0..300 {
            let rows: Vec<String> = (batch * 3..batch * 3 + 3)
                .map(|id| {
                    expected.push(format!("{id}|body {id}"));
                    format!("({id}, 'body {id}')")
                })
                .collect();
            engine
                .sql(&format!("INSERT INTO t VALUES {}", rows.join(", ")))
                .await;
        }
        // Nothing is left to do once the snapshots of the inserts are past the grace.
        until("few files and snapshots", async || {
            let files = engine.data_files("t").await;
            let snapshots = engine.snapshots("t").await;
            let status = maintenance.table(&table("t"));
            let settled = status
                .as_ref()
                .is_some_and(|status| status.pressure.as_str() == "none");
            if files <= FEW_FILES && snapshots <= FEW_SNAPSHOTS && settled {
                Ok(())
            } else {
                Err(format!("{files} files, {snapshots} snapshots: {status:?}"))
            }
        })
        .await;
        assert_eq!(
            engine.sql("SELECT id, body FROM t ORDER BY id").await,
            expected
        );
        let metrics = maintenance.metrics();
        // Each insert was reported once, and no commit of maintenance as an append.
        assert_eq!(metrics.notified_commits, 300, "{metrics:?}");
        assert_eq!(metrics.notified_files, 300, "{metrics:?}");
        assert!(
            metrics.rewritten_data_files >= 300 - FEW_FILES,
            "{metrics:?}"
        );
        assert!(
            metrics.expired_snapshots >= 300 - FEW_SNAPSHOTS,
            "{metrics:?}"
        );
        assert_eq!(metrics.actions_failed, 0, "{metrics:?}");

        // The status that `GET /v1/maintenance` returns.
        let status = super::super::http::status_json(&maintenance);
        assert_eq!(status["catalogs"], serde_json::json!(["local"]));
        assert_eq!(status["counters"]["notified_commits"], 300);
        let listed = &status["tables"][0];
        assert_eq!(listed["table"], "local.default.t");
        assert_eq!(listed["pressure"], "none");
        let statement = listed["recent_runs"][0]["statement"].as_str().unwrap();
        assert!(statement.starts_with("CALL `local`.system."), "{statement}");
        assert_eq!(
            super::super::http::get(None).status(),
            hyper::StatusCode::SERVICE_UNAVAILABLE
        );
        maintenance.shutdown().await;
    });
}

#[test]
fn each_partition_is_compacted_by_a_rewrite_of_its_own() {
    on_server(|| async {
        let engine = Engine::new();
        engine
            .sql(
                "CREATE TABLE p (id BIGINT NOT NULL, region STRING, at TIMESTAMP, seen DATE) \
                 USING iceberg PARTITIONED BY (region, days(at), seen)",
            )
            .await;
        let maintenance = engine.maintenance();
        maintenance.lists(&table("p")).await;
        let regions = ["eu", "us", "o'k"];
        let days = ["2026-12-01", "2026-12-02"];
        let mut expected = vec![];
        for id in 0..120 {
            let region = regions[id % 3];
            let day = days[(id / 3) % 2];
            expected.push(format!("{id}|{region}|{day} 23:30:00|{day}"));
            engine
                .sql(&format!(
                    "INSERT INTO p VALUES ({id}, '{}', TIMESTAMP_NTZ '{day} 23:30:00', DATE '{day}')",
                    region.replace('\'', "\\'")
                ))
                .await;
        }
        until("few files in each partition", async || {
            let files = engine.most_data_files_of_a_partition("p").await;
            if files <= FEW_FILES {
                Ok(())
            } else {
                let status = maintenance.table(&table("p"));
                Err(format!("{files} files in a partition: {status:?}"))
            }
        })
        .await;
        assert_eq!(
            engine
                .sql("SELECT id, region, cast(cast(at AS TIMESTAMP_NTZ) AS STRING), seen FROM p ORDER BY id")
                .await,
            expected
        );
        assert_eq!(
            engine
                .number("SELECT count(DISTINCT partition) FROM p.files")
                .await,
            6
        );
        // Each rewrite named its partition, and replaced the files that the policy chose for it:
        // files of that partition only.
        let runs = maintenance.runs(&table("p"));
        let mut rewrites = 0;
        for run in runs.iter().filter(|run| committed(run)) {
            let (Action::RewriteDataFiles(_), RunResult::Done(outcome)) =
                (&run.action, &run.result)
            else {
                continue;
            };
            let Outcome::RewriteDataFiles {
                rewritten_data_files,
                added_data_files,
                ..
            } = *outcome
            else {
                panic!("{run:?}");
            };
            rewrites += 1;
            let statement = maintenance.backend.statement(&table("p"), &run.action);
            assert!(statement.contains("where => '`region` = "), "{statement}");
            assert!(
                statement.contains("AND `at` >= timestamp_micros("),
                "{statement}"
            );
            assert!(statement.contains("AND `seen` = DATE "), "{statement}");
            assert_eq!(rewritten_data_files, run.input_files, "{run:?}");
            assert_eq!(added_data_files, 1, "{run:?}");
        }
        assert!(rewrites >= 6, "{runs:?}");
        assert_eq!(maintenance.metrics().actions_failed, 0);
        maintenance.shutdown().await;
    });
}

/// A table that inserts, updates and deletes change while maintenance compacts it keeps
/// what they wrote, with deletes that rewrite files and with deletes that mark rows.
#[test]
fn rows_that_change_during_maintenance_are_kept() {
    on_server(|| async {
        let engine = Engine::new();
        let maintenance = engine.maintenance();
        for (name, mode, version) in [
            ("cow", "copy-on-write", 2),
            ("mor", "merge-on-read", 2),
            ("dv", "merge-on-read", 3),
        ] {
            engine
                .sql(&format!(
                    "CREATE TABLE {name} (id BIGINT NOT NULL, v STRING) USING iceberg TBLPROPERTIES \
                     ('format-version' = '{version}', 'write.delete.mode' = '{mode}', \
                     'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}')"
                ))
                .await;
            let mut expected = BTreeMap::new();
            let mut lost = 0;
            for step in 0..60i64 {
                let ids = step * 5..step * 5 + 5;
                let rows: Vec<String> = ids.clone().map(|id| format!("({id}, 'v{id}')")).collect();
                lost += engine
                    .dml(&format!("INSERT INTO {name} VALUES {}", rows.join(", ")))
                    .await;
                expected.extend(ids.map(|id| (id, format!("v{id}"))));
                if step % 5 == 4 {
                    let residue = step % 13;
                    lost += engine
                        .dml(&format!("DELETE FROM {name} WHERE id % 13 = {residue}"))
                        .await;
                    expected.retain(|id, _| id % 13 != residue);
                }
                if step % 7 == 6 {
                    let residue = step % 11;
                    lost += engine
                        .dml(&format!(
                            "UPDATE {name} SET v = concat(v, '!') WHERE id % 11 = {residue}"
                        ))
                        .await;
                    for (_, v) in expected.iter_mut().filter(|(id, _)| *id % 11 == residue) {
                        v.push('!');
                    }
                }
                if step % 20 == 19 {
                    lost += engine
                        .dml(&format!(
                            "MERGE INTO {name} t USING (SELECT id + 3 AS id FROM range(0, {step}, 9)) s \
                             ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 'merged' \
                             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 'new')"
                        ))
                        .await;
                    for id in (0..step).step_by(9).map(|id| id + 3) {
                        expected.insert(
                            id,
                            match expected.get(&id) {
                                Some(_) => "merged".to_string(),
                                None => "new".to_string(),
                            },
                        );
                    }
                }
            }
            until("few files and snapshots", async || {
                let files = engine.data_files(name).await;
                let deletes = engine.delete_files(name).await;
                let snapshots = engine.snapshots(name).await;
                if files <= FEW_FILES && deletes <= FEW_FILES && snapshots <= FEW_SNAPSHOTS {
                    Ok(())
                } else {
                    let status = maintenance.table(&table(name));
                    Err(format!(
                        "{name}: {files} files, {deletes} delete files, {snapshots} snapshots: \
                         {status:?}"
                    ))
                }
            })
            .await;
            let expected: Vec<String> =
                expected.iter().map(|(id, v)| format!("{id}|{v}")).collect();
            assert_eq!(
                engine
                    .sql(&format!("SELECT id, v FROM {name} ORDER BY id"))
                    .await,
                expected,
                "{name}"
            );
            let status = maintenance.table(&table(name)).unwrap();
            assert!(
                status.counters.rewritten_data_files > 0,
                "{name}: {status:?}"
            );
            // Statements that keep committing over a rewrite can make it lose more often in a
            // row than the scheduler retries at once, which it counts as a failure and backs
            // off from; the table must end healthy.
            assert_eq!(status.consecutive_failures, 0, "{name}: {status:?}");
            assert_eq!(status.last_error, None, "{name}: {status:?}");
            // What the statements lost to maintenance they made up for by running again, and
            // what maintenance lost to them it planned again.
            log::info!(
                "{name}: statements lost {lost} commits, maintenance {}",
                status.counters.conflicts
            );
        }
        maintenance.shutdown().await;
    });
}

/// Queries that run while a table is written and compacted see every row that was committed
/// when they started, once, and never fail.
#[test]
fn queries_during_maintenance_see_whole_snapshots() {
    on_server(|| async {
        let engine = Engine::new();
        engine
            .sql("CREATE TABLE q (id BIGINT NOT NULL, body STRING) USING iceberg")
            .await;
        // Snapshots are kept for longer than a query of this test can take.
        let mut config = quick();
        config.policy.snapshot_grace = Duration::from_secs(20);
        let maintenance = engine.maintenance_with(config, local());
        maintenance.lists(&table("q")).await;
        let written = AtomicU64::new(0);
        let done = AtomicBool::new(false);
        let write = async {
            for id in 0..200u64 {
                engine
                    .sql(&format!("INSERT INTO q VALUES ({id}, 'body {id}')"))
                    .await;
                written.store(id + 1, Ordering::SeqCst);
            }
            until("few files", async || {
                let files = engine.data_files("q").await;
                if files <= FEW_FILES {
                    Ok(())
                } else {
                    Err(format!("{files} files"))
                }
            })
            .await;
            done.store(true, Ordering::SeqCst);
        };
        let read = async {
            let session = Uuid::new_v4().to_string();
            let mut queries = 0u64;
            let mut last = 0;
            while !done.load(Ordering::SeqCst) {
                let before = written.load(Ordering::SeqCst);
                let sql = match queries % 3 {
                    0 => "SELECT count(*), coalesce(sum(id), 0), count(DISTINCT id) FROM q",
                    1 => {
                        "SELECT count(*), coalesce(sum(id), 0), count(DISTINCT body) FROM q \
                          WHERE body LIKE 'body %'"
                    }
                    _ => {
                        "SELECT count(*), coalesce(sum(id), 0), count(*) FROM \
                          (SELECT id FROM q ORDER BY id)"
                    }
                };
                let rows = engine
                    .sql_in(&session, sql)
                    .await
                    .unwrap_or_else(|error| panic!("query {queries}: {error}"));
                let after = written.load(Ordering::SeqCst);
                let values: Vec<u64> = rows[0].split('|').map(|v| v.parse().unwrap()).collect();
                let (count, sum, distinct) = (values[0], values[1], values[2]);
                // The rows of the first inserts, each once: the ids below the count.
                assert_eq!(sum, count * count.saturating_sub(1) / 2, "query {queries}");
                assert_eq!(distinct, count, "query {queries}");
                // An insert is counted when its statement returns, after its commit.
                assert!(before <= count && count <= after + 1, "query {queries}");
                assert!(count >= last, "query {queries}");
                last = count;
                queries += 1;
            }
            queries
        };
        let ((), queries) = tokio::join!(write, read);
        assert!(queries >= 20, "{queries} queries");
        let metrics = maintenance.metrics();
        assert!(
            metrics.rewritten_data_files >= 200 - FEW_FILES,
            "{metrics:?}"
        );
        assert!(metrics.expired_snapshots > 0, "{metrics:?}");
        assert_eq!(engine.number("SELECT count(*) FROM q").await, 200);
        maintenance.shutdown().await;
    });
}

/// A rewrite that an append overtakes commits beside it. One whose input a delete replaced
/// commits nothing, and the scheduler plans it again from the table as it then is.
#[test]
fn a_rewrite_that_loses_to_a_delete_is_planned_again() {
    on_server(|| async {
        let engine = Engine::new();
        engine
            .sql("CREATE TABLE c (id BIGINT NOT NULL, body STRING) USING iceberg")
            .await;
        let maintenance = engine.maintenance();
        maintenance.lists(&table("c")).await;
        // The rewrite of eight files is planned, and waits.
        let (release, mut holding) = maintenance.hold();
        for id in 0..8 {
            engine
                .sql(&format!("INSERT INTO c VALUES ({id}, 'body {id}')"))
                .await;
        }
        held_rewrite(&mut holding).await;
        engine.sql("INSERT INTO c VALUES (8, 'body 8')").await;
        release.send(true).unwrap();
        until("the rewrite beside the append", async || {
            let files = engine.data_files("c").await;
            if files <= 2 {
                Ok(())
            } else {
                Err(format!(
                    "{files} files: {:?}",
                    maintenance.runs(&table("c"))
                ))
            }
        })
        .await;
        assert_eq!(maintenance.metrics().conflicts, 0);
        assert_eq!(engine.number("SELECT count(*) FROM c").await, 9);

        // The next is planned over files that a delete then replaces, whichever it took.
        let (release, mut holding) = maintenance.hold();
        for id in 9..17 {
            engine
                .sql(&format!("INSERT INTO c VALUES ({id}, 'body {id}')"))
                .await;
        }
        held_rewrite(&mut holding).await;
        engine.sql("DELETE FROM c WHERE id IN (0, 8, 12)").await;
        release.send(true).unwrap();
        until("the rewrite after the delete", async || {
            let files = engine.data_files("c").await;
            let conflicts = maintenance.metrics().conflicts;
            if files <= 2 && conflicts >= 1 {
                Ok(())
            } else {
                Err(format!(
                    "{files} files, {conflicts} conflicts: {:?}",
                    maintenance.runs(&table("c"))
                ))
            }
        })
        .await;
        let runs = maintenance.runs(&table("c"));
        assert!(
            runs.iter()
                .any(|run| matches!(run.result, RunResult::Conflict(_))),
            "{runs:?}"
        );
        let metrics = maintenance.metrics();
        assert_eq!(metrics.actions_failed, 0, "{metrics:?}");
        let expected: Vec<String> = (0..17)
            .filter(|id| ![0, 8, 12].contains(id))
            .map(|id| format!("{id}|body {id}"))
            .collect();
        assert_eq!(
            engine.sql("SELECT id, body FROM c ORDER BY id").await,
            expected
        );
        maintenance.shutdown().await;
    });
}
