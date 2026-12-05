//! What one read of a table's state costs, by the table's live files. A measurement and no
//! test: run it by name with `--ignored --nocapture`.

use std::time::Instant;

use lakeserve_maintenance::MaintenanceBackend;

use super::super::backend::SessionBackend;
use super::*;

/// The files that one insert writes: one in each partition.
const FILES_PER_COMMIT: u64 = 100;

async fn read(backend: &SessionBackend, table: &TableId) -> (Duration, usize) {
    let started = Instant::now();
    let state = backend.table_state(table).await.unwrap();
    (started.elapsed(), state.data_files.len())
}

#[test]
#[ignore = "a measurement"]
fn the_cost_of_a_state_read() {
    on_server(|| async {
        for files in [100, 1_000, 10_000] {
            let dir = Arc::new(tempfile::tempdir().unwrap());
            let name = format!("m{files}");
            let id = table(&name);
            {
                let engine = Engine::over(Arc::clone(&dir));
                engine
                    .sql(&format!(
                        "CREATE TABLE {name} (id BIGINT NOT NULL, p BIGINT, body STRING) \
                         USING iceberg PARTITIONED BY (p)"
                    ))
                    .await;
                for commit in 0..files / FILES_PER_COMMIT {
                    engine
                        .sql(&format!(
                            "INSERT INTO {name} SELECT id + {commit} * 1000, id, concat('body ', id) \
                             FROM range({FILES_PER_COMMIT})"
                        ))
                        .await;
                }
            }
            // A server that has read nothing of the table yet.
            let engine = Engine::over(dir);
            let backend = SessionBackend::new(engine.sessions.clone(), local());
            let (cold, found) = read(&backend, &id).await;
            assert_eq!(found as u64, files);
            let mut warm = vec![];
            for _ in 0..9 {
                warm.push(read(&backend, &id).await.0);
            }
            warm.sort();
            // The next snapshot: one more commit.
            engine
                .sql(&format!(
                    "INSERT INTO {name} SELECT id, id, 'more' FROM range({FILES_PER_COMMIT})"
                ))
                .await;
            let (next, found) = read(&backend, &id).await;
            assert_eq!(found as u64, files + FILES_PER_COMMIT);
            let manifests = engine
                .number(&format!("SELECT count(*) FROM {name}.manifests"))
                .await;
            println!(
                "{files} live files in {manifests} manifests: first read {cold:?}, same snapshot \
                 again {:?} (median of 9, fastest {:?}), after one more commit {next:?}",
                warm[4], warm[0]
            );
        }
    });
}
