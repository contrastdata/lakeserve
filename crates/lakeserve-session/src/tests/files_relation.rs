//! Queries over an Iceberg table's files relation that a snapshot keeps return what planning
//! them again would.

use std::sync::Arc;

use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};

use super::tables::{Result, Tables, rows_of};

async fn tables() -> Result<Tables> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    Ok(tables)
}

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    rows_of(&tables.sql(sql).await?)
}

#[tokio::test]
async fn a_kept_top_n_selection_answers_its_snapshot_only() -> Result<()> {
    for mode in ["copy-on-write", "merge-on-read"] {
        top_n_of_snapshots(mode).await?;
    }
    Ok(())
}

/// Top-N queries over the snapshots of a table whose deletes are written `mode`: by
/// merge-on-read, the snapshot after a delete has delete files that rule out its kept selection.
async fn top_n_of_snapshots(mode: &str) -> Result<()> {
    let tables = tables().await?;
    let location = tables.dir.path().join("t");
    tables
        .sql(&format!(
            "CREATE TABLE t (id BIGINT, v BIGINT) USING iceberg LOCATION '{}' \
             TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = '{mode}')",
            location.display()
        ))
        .await?;
    // A file a commit, each of its own range of IDs.
    for start in [0, 100, 200, 300] {
        let end = start + 100;
        let insert = format!("INSERT INTO t SELECT id, id * 2 FROM range({start}, {end})");
        tables.sql(&insert).await?;
    }
    let top = "SELECT id, v FROM t ORDER BY id DESC LIMIT 3";
    let bottom = "SELECT id FROM t ORDER BY id ASC LIMIT 2";
    for _ in 0..2 {
        assert_eq!(rows(&tables, top).await?, ["399|798", "398|796", "397|794"]);
        assert_eq!(rows(&tables, bottom).await?, ["0", "1"]);
    }
    // A later snapshot selects its own files.
    tables
        .sql("INSERT INTO t SELECT id, id * 2 FROM range(1000, 1002)")
        .await?;
    assert_eq!(
        rows(&tables, top).await?,
        ["1001|2002", "1000|2000", "399|798"]
    );
    // Deletes leave fewer rows than a file's metrics count, by rewriting the file or by delete
    // files.
    tables.sql("DELETE FROM t WHERE id >= 399").await?;
    for _ in 0..2 {
        assert_eq!(rows(&tables, top).await?, ["398|796", "397|794", "396|792"]);
    }
    // Nulls, which the rows show as empty, sort first when ascending, from whichever file holds
    // them.
    tables.sql("INSERT INTO t VALUES (NULL, -1)").await?;
    for _ in 0..2 {
        assert_eq!(rows(&tables, bottom).await?, ["", "0"]);
    }
    Ok(())
}
