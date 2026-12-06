//! Only the tables in scope are maintained: those of the listed catalogs, as their property
//! says.

use super::*;

/// The tables of `names`, each with thirty files of one row, written one by one.
async fn fill(engine: &Engine, names: &[&str]) {
    for id in 0..30 {
        for name in names {
            engine
                .sql(&format!("INSERT INTO {name} VALUES ({id})"))
                .await;
        }
    }
}

/// Waits until `name` is compacted.
async fn compacted(engine: &Engine, name: &str) {
    until("the table to be compacted", async || {
        let files = engine.data_files(name).await;
        let snapshots = engine.snapshots(name).await;
        if files <= 8 && snapshots <= 25 {
            Ok(())
        } else {
            Err(format!("{name}: {files} files, {snapshots} snapshots"))
        }
    })
    .await;
}

/// The data files and the snapshots of each table of `names`.
async fn files_and_snapshots(engine: &Engine, names: &[&str]) -> Vec<(u64, u64)> {
    let mut found = vec![];
    for name in names {
        found.push((engine.data_files(name).await, engine.snapshots(name).await));
    }
    found
}

fn listed(maintenance: &MaintenanceService) -> Vec<String> {
    let status = maintenance.status();
    status
        .tables
        .iter()
        .map(|table| table.table.to_string())
        .collect()
}

#[test]
fn a_table_that_opts_out_and_a_catalog_out_of_scope_are_left_alone() {
    on_server(|| async {
        let engine = Engine::new();
        let columns = "(id BIGINT NOT NULL) USING iceberg";
        let property =
            |value: bool| format!("TBLPROPERTIES ('lakeserve.maintenance.enabled' = '{value}')");
        engine.sql(&format!("CREATE TABLE kept {columns}")).await;
        engine
            .sql(&format!("CREATE TABLE quiet {columns} {}", property(false)))
            .await;
        engine
            .sql(&format!("CREATE TABLE other.default.far {columns}"))
            .await;
        engine
            .sql(&format!(
                "CREATE TABLE other.default.asks {columns} {}",
                property(true)
            ))
            .await;
        let left_alone = ["quiet", "other.default.far", "other.default.asks"];

        // Every table of `local` unless it opts out, and none of `other`, which is not listed.
        let maintenance = engine.maintenance();
        maintenance.lists(&table("kept")).await;
        fill(
            &engine,
            &["kept", "quiet", "other.default.far", "other.default.asks"],
        )
        .await;
        compacted(&engine, "kept").await;
        // Long enough for several sweeps and looks at idle tables.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(listed(&maintenance), ["local.default.kept"]);
        assert_eq!(
            files_and_snapshots(&engine, &left_alone).await,
            [(30, 30), (30, 30), (30, 30)]
        );

        // A table that opts in again is found by the next sweep, and one that opts out is left
        // from then on.
        engine
            .sql(&format!("ALTER TABLE quiet SET {}", property(true)))
            .await;
        compacted(&engine, "quiet").await;
        engine
            .sql(&format!("ALTER TABLE quiet SET {}", property(false)))
            .await;
        until("the table to leave the list", async || {
            let listed = listed(&maintenance);
            if listed == ["local.default.kept"] {
                Ok(())
            } else {
                Err(format!("{listed:?}"))
            }
        })
        .await;
        // An action that was running when the table left has ended by now.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let before = files_and_snapshots(&engine, &["quiet"]).await[0];
        for id in 30..50 {
            engine
                .sql(&format!("INSERT INTO quiet VALUES ({id})"))
                .await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            files_and_snapshots(&engine, &["quiet"]).await,
            [(before.0 + 20, before.1 + 20)]
        );
        assert_eq!(engine.number("SELECT count(*) FROM quiet").await, 50);
        assert_eq!(maintenance.metrics().actions_failed, 0);
        maintenance.shutdown().await;

        // In a listed catalog whose tables are not maintained by default, only the tables that
        // opt in.
        let scope = Scope::new(vec![
            ("local".to_string(), true),
            ("other".to_string(), false),
        ]);
        let maintenance = engine.maintenance_with(quick(), scope);
        compacted(&engine, "other.default.asks").await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            listed(&maintenance),
            ["local.default.kept", "other.default.asks"]
        );
        assert_eq!(
            files_and_snapshots(&engine, &["other.default.far"]).await,
            [(30, 30)]
        );
        assert_eq!(
            engine
                .sql("SELECT count(*), sum(id) FROM other.default.asks")
                .await,
            ["30|435"]
        );
        maintenance.shutdown().await;
    });
}
