//! What maintenance does when its server starts and stops, what it tells ingest, and what
//! the server's commits tell it.

use std::sync::PoisonError;
use std::time::Instant;

use lakeserve_iceberg::commit_observer::{CommitObserver, TableCommit, TableCommitKind};
use lakeserve_ingest::Pressure;

use super::super::backend::SessionBackend;
use super::super::{MaintenanceHooks, MaintenanceService};
use super::*;

async fn insert(engine: &Engine, name: &str, ids: std::ops::Range<i64>) {
    for id in ids {
        engine
            .sql(&format!("INSERT INTO {name} VALUES ({id}, 'body {id}')"))
            .await;
    }
}

fn bodies(ids: std::ops::Range<i64>) -> Vec<String> {
    ids.map(|id| format!("{id}|body {id}")).collect()
}

async fn few_files(engine: &Engine, name: &str) {
    until("few files", async || {
        let files = engine.data_files(name).await;
        if files <= 8 {
            Ok(())
        } else {
            Err(format!("{name}: {files} files"))
        }
    })
    .await;
}

/// Nothing is kept between runs of a server: what a table owes is read from the table.
#[test]
fn a_server_that_starts_finds_what_its_tables_owe() {
    on_server(|| async {
        let dir = Arc::new(tempfile::tempdir().unwrap());
        {
            let engine = Engine::over(Arc::clone(&dir));
            engine
                .sql("CREATE TABLE r (id BIGINT NOT NULL, body STRING) USING iceberg")
                .await;
            insert(&engine, "r", 0..20).await;
            let maintenance = engine.maintenance();
            few_files(&engine, "r").await;
            assert_eq!(maintenance.metrics().notified_commits, 0);
            maintenance.shutdown().await;
            // Written while no maintenance runs, as by a server with maintenance off.
            insert(&engine, "r", 20..60).await;
            assert!(engine.data_files("r").await >= 40);
        }
        let engine = Engine::over(dir);
        assert!(engine.data_files("r").await >= 40);
        let maintenance = engine.maintenance();
        until("few files and snapshots", async || {
            let files = engine.data_files("r").await;
            let snapshots = engine.snapshots("r").await;
            if files <= 8 && snapshots <= 25 {
                Ok(())
            } else {
                Err(format!("{files} files, {snapshots} snapshots"))
            }
        })
        .await;
        let metrics = maintenance.metrics();
        assert_eq!(metrics.notified_commits, 0, "{metrics:?}");
        assert!(metrics.rewritten_data_files >= 32, "{metrics:?}");
        assert_eq!(
            engine.sql("SELECT id, body FROM r ORDER BY id").await,
            bodies(0..60)
        );
        maintenance.shutdown().await;
    });
}

fn with_grace(grace: Duration) -> MaintenanceConfig {
    let mut config = quick();
    config.scheduler.shutdown_grace = grace;
    config
}

#[test]
fn shutdown_gives_a_running_action_its_time_and_then_stops_it() {
    on_server(|| async {
        let engine = Engine::new();
        engine
            .sql("CREATE TABLE s (id BIGINT NOT NULL, body STRING) USING iceberg")
            .await;

        // An action that ends within the grace commits, and shutdown returns once it has.
        let maintenance = engine.maintenance();
        maintenance.lists(&table("s")).await;
        let (release, mut holding) = maintenance.hold();
        insert(&engine, "s", 0..8).await;
        held_rewrite(&mut holding).await;
        let stopping = {
            let maintenance = Arc::clone(&maintenance);
            tokio::spawn(async move { maintenance.shutdown().await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!stopping.is_finished());
        release.send(true).unwrap();
        tokio::time::timeout(WAIT, stopping).await.unwrap().unwrap();
        assert_eq!(engine.data_files("s").await, 1);
        assert!(maintenance.runs(&table("s")).iter().any(committed));
        // Nothing starts after it.
        insert(&engine, "s", 8..16).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(engine.data_files("s").await, 9);

        // An action that takes longer than the grace is stopped, and the table is as it was.
        let (maintenance, _release, mut holding) =
            engine.held_maintenance(with_grace(Duration::from_millis(300)));
        held_rewrite(&mut holding).await;
        let started = Instant::now();
        maintenance.shutdown().await;
        let waited = started.elapsed();
        assert!(waited >= Duration::from_millis(300), "{waited:?}");
        assert!(waited < Duration::from_secs(20), "{waited:?}");
        assert_eq!(engine.data_files("s").await, 9);
        assert_eq!(
            engine.sql("SELECT id, body FROM s ORDER BY id").await,
            bodies(0..16)
        );

        // Servers that stop at once, wherever their actions are: the table keeps its rows, and
        // the next server maintains it.
        let mut written = 16;
        for round in 0..6 {
            let maintenance =
                engine.maintenance_with(with_grace(Duration::from_millis(1)), local());
            insert(&engine, "s", written..written + 9).await;
            written += 9;
            tokio::time::sleep(Duration::from_millis(40 * round)).await;
            maintenance.shutdown().await;
            assert_eq!(
                engine.sql("SELECT id, body FROM s ORDER BY id").await,
                bodies(0..written),
                "round {round}"
            );
        }
        let maintenance = engine.maintenance();
        few_files(&engine, "s").await;
        assert_eq!(
            engine.sql("SELECT id, body FROM s ORDER BY id").await,
            bodies(0..written)
        );
        assert_eq!(maintenance.metrics().actions_failed, 0);
        maintenance.shutdown().await;
    });
}

#[test]
fn the_gate_closes_while_a_table_is_far_behind() {
    on_server(|| async {
        let engine = Engine::new();
        engine
            .sql("CREATE TABLE g (id BIGINT NOT NULL, body STRING) USING iceberg")
            .await;
        insert(&engine, "g", 0..30).await;
        let name = lakeserve_ingest::TableId::new(["local", "default", "g"]).unwrap();
        let unknown = lakeserve_ingest::TableId::new(["local", "default", "nothing"]).unwrap();

        // The gate is made before maintenance starts, as for the ingest of a server, and is open.
        let hooks = MaintenanceHooks::default();
        let gate = hooks.running.gate();
        assert_eq!(gate.pressure(&name), Pressure::None);

        // The small files of the table are past the hard threshold, and the first action waits.
        let mut config = quick();
        config.policy.hard_small_files = 24;
        let backend = Arc::new(SessionBackend::new(engine.sessions.clone(), local()));
        let (release, mut holding) = hold(&backend.pauses.before_plan);
        let maintenance = MaintenanceService::start_over(backend, config, &engine.commits).unwrap();
        assert!(hooks.running.0.set(Arc::clone(&maintenance)).is_ok());
        held_rewrite(&mut holding).await;
        assert_eq!(gate.pressure(&name), Pressure::Hard);
        assert_eq!(gate.pressure(&unknown), Pressure::None);
        assert_eq!(maintenance.metrics().hard_pressure_raised, 1);
        assert_eq!(
            maintenance.table(&table("g")).unwrap().pressure.as_str(),
            "hard"
        );

        // Once maintenance has caught up, the gate opens.
        release.send(true).unwrap();
        until("the gate to open", async || match gate.pressure(&name) {
            Pressure::Hard => Err(format!("{:?}", maintenance.table(&table("g")))),
            _ => Ok(()),
        })
        .await;
        few_files(&engine, "g").await;
        assert_eq!(
            engine.sql("SELECT id, body FROM g ORDER BY id").await,
            bodies(0..30)
        );

        // A server that stops holds nothing back.
        maintenance.shutdown().await;
        assert_eq!(gate.pressure(&name), Pressure::None);
    });
}

/// What the observers of a server were told.
#[derive(Default)]
struct Told(Mutex<Vec<String>>);

impl CommitObserver for Told {
    fn committed(&self, commit: &TableCommit<'_>) {
        let kind = match commit.kind {
            TableCommitKind::Write => "write",
            TableCommitKind::Rewrite => "rewrite",
            TableCommitKind::Metadata => "metadata",
        };
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!(
                "{} {kind} {} {}",
                commit
                    .table
                    .map(|table| table.join("."))
                    .unwrap_or_default(),
                commit.added_data_files,
                commit.added_delete_files
            ));
    }
}

impl Told {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// The data files and the delete files that each snapshot of `table` after its first `seen`
/// added, as its summary counts them; `seen` then counts those too.
async fn added(engine: &Engine, table: &str, seen: &mut u64) -> Vec<String> {
    let rows = engine
        .sql(&format!(
            "SELECT coalesce(summary['added-data-files'], '0'), \
             coalesce(summary['added-delete-files'], '0') \
             FROM {table}.snapshots ORDER BY committed_at"
        ))
        .await;
    let new = rows
        .iter()
        .skip(*seen as usize)
        .map(|row| row.replace('|', " "))
        .collect();
    *seen = rows.len() as u64;
    new
}

/// What the observers are told of writes to `table` that added `files`.
fn writes(table: &str, files: &[String]) -> Vec<String> {
    files
        .iter()
        .map(|files| format!("{table} write {files}"))
        .collect()
}

/// Every commit of a session is told once, with the files it added, and nothing else is.
#[test]
fn the_observers_are_told_of_each_commit_once() {
    on_server(|| async {
        let engine = Engine::new();
        let told = Arc::new(Told::default());
        let observer: Arc<dyn CommitObserver> = Arc::clone(&told) as _;
        engine.commits.add(&observer);
        let t = "local.default.o";

        engine
            .sql(
                "CREATE TABLE o (id BIGINT NOT NULL, body STRING) USING iceberg TBLPROPERTIES \
                 ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')",
            )
            .await;
        assert_eq!(told.take(), [] as [&str; 0]);
        insert(&engine, "o", 0..3).await;
        let write = format!("{t} write 1 0");
        assert_eq!(told.take(), [write.as_str(); 3]);
        // One file of several rows, so that a delete of one of them marks it.
        engine
            .sql("INSERT INTO o VALUES (3, 'body 3'), (4, 'body 4'), (5, 'body 5')")
            .await;
        assert_eq!(told.take(), [write.as_str()]);

        // A statement that changes no row is told of the empty snapshot it commits, if any.
        let mut seen = engine.snapshots("o").await;
        engine.sql("DELETE FROM o WHERE id = 99").await;
        engine.sql("INSERT INTO o SELECT 1, 'x' WHERE false").await;
        let empty = added(&engine, "o", &mut seen).await;
        assert!(empty.iter().all(|files| files == "0 0"), "{empty:?}");
        assert_eq!(told.take(), writes(t, &empty));

        // Each statement that changes rows commits once, and is told of the files of its
        // snapshot.
        engine.sql("DELETE FROM o WHERE id = 4").await;
        let delete = added(&engine, "o", &mut seen).await;
        assert_eq!(delete, ["0 1"]);
        assert_eq!(told.take(), writes(t, &delete));
        engine
            .sql("UPDATE o SET body = 'changed' WHERE id = 5")
            .await;
        let update = added(&engine, "o", &mut seen).await;
        assert_eq!(update.len(), 1, "{update:?}");
        assert_eq!(told.take(), writes(t, &update));
        engine
            .sql(
                "MERGE INTO o USING (SELECT 7 AS id) s ON o.id = s.id \
                 WHEN NOT MATCHED THEN INSERT (id, body) VALUES (s.id, 'merged')",
            )
            .await;
        let merge = added(&engine, "o", &mut seen).await;
        assert_eq!(merge, ["1 0"]);
        assert_eq!(told.take(), writes(t, &merge));
        // A statement that fails commits nothing.
        assert!(
            engine
                .try_sql("INSERT INTO o VALUES (NULL, 'x')")
                .await
                .is_err()
        );
        assert_eq!(told.take(), [] as [&str; 0]);

        // The procedures that commit, and the one that only deletes files.
        engine
            .sql(
                "CALL local.system.rewrite_data_files(table => 'default.o', \
                 options => map('rewrite-all', 'true'))",
            )
            .await;
        assert_eq!(told.take(), [format!("{t} rewrite 1 0")]);
        // A rewrite that finds nothing to do commits nothing.
        engine
            .sql("CALL local.system.rewrite_data_files(table => 'default.o')")
            .await;
        assert_eq!(told.take(), [] as [&str; 0]);
        engine
            .sql(
                "CALL local.system.expire_snapshots(table => 'default.o', \
                 older_than => TIMESTAMP '9999-12-31 00:00:00', retain_last => 1)",
            )
            .await;
        assert_eq!(told.take(), [format!("{t} metadata 0 0")]);
        insert(&engine, "o", 10..12).await;
        told.take();
        engine
            .sql("CALL local.system.rewrite_manifests(table => 'default.o')")
            .await;
        assert_eq!(told.take(), [format!("{t} metadata 0 0")]);
        engine
            .sql("CALL local.system.remove_orphan_files(table => 'default.o')")
            .await;
        assert_eq!(told.take(), [] as [&str; 0]);

        // A table that a statement creates with its rows.
        engine
            .sql("CREATE TABLE o2 USING iceberg AS SELECT id, body FROM o")
            .await;
        assert_eq!(told.take(), ["local.default.o2 write 1 0"]);

        // An observer that is dropped is told no more.
        drop(observer);
        drop(told);
        insert(&engine, "o", 20..21).await;
    });
}
