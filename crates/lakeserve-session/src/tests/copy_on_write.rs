//! Copy-on-write deletes and updates of an Iceberg table rewrite the files that have changed rows,
//! and only those.

use std::sync::Arc;

use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};

use super::tables::{Result, Tables, rows_of};

/// A table of three files of 100 rows each, by commit, whose `id` is in the order of the file.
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
    tables
        .sql(&format!(
            "CREATE TABLE t (id BIGINT, v BIGINT) USING iceberg LOCATION '{}' \
             TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'copy-on-write', \
             'write.update.mode' = 'copy-on-write')",
            tables.dir.path().join("t").display()
        ))
        .await?;
    for start in [0, 100, 200] {
        let end = start + 100;
        // `v` is NULL in every tenth row.
        tables
            .sql(&format!(
                "INSERT INTO t SELECT id, IF(id % 10 = 0, NULL, id % 10) FROM range({start}, {end})"
            ))
            .await?;
    }
    Ok(tables)
}

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    rows_of(&tables.sql(sql).await?)
}

async fn files(tables: &Tables) -> Result<Vec<String>> {
    rows(tables, "SELECT file_path FROM t.files ORDER BY file_path").await
}

/// Runs `sql` on a new table, checks how many of the three files it keeps, and returns the rows
/// left, counted and summed.
async fn change(sql: &str, kept: usize) -> Result<Vec<String>> {
    let tables = tables().await?;
    let before = files(&tables).await?;
    tables.sql(sql).await?;
    let after = files(&tables).await?;
    assert_eq!(
        after.iter().filter(|file| before.contains(file)).count(),
        kept,
        "{sql}"
    );
    rows(&tables, "SELECT count(*), sum(id), sum(v) FROM t").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_files_with_changed_rows_are_rewritten() -> Result<()> {
    assert_eq!(
        change("DELETE FROM t WHERE id = 150", 2).await?,
        ["299|44700|1350"]
    );
    // Rows whose predicate is NULL stay.
    assert_eq!(
        change("DELETE FROM t WHERE v = 3 AND id < 200", 1).await?,
        ["280|42890|1290"]
    );
    assert_eq!(
        change("DELETE FROM t WHERE v = 100", 3).await?,
        ["300|44850|1350"]
    );
    assert_eq!(
        change("UPDATE t SET v = 1000 WHERE id IN (5, 295)", 1).await?,
        ["300|44850|3340"]
    );
    // These read the target more than once, or not the same each time.
    assert_eq!(
        change("DELETE FROM t WHERE id IN (SELECT 150)", 2).await?,
        ["299|44700|1350"]
    );
    assert_eq!(
        change("UPDATE t SET v = IF(rand() < 2, 7, 0) WHERE id = 150", 2).await?,
        ["300|44850|1357"]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rewritten_files_keep_the_order_of_their_rows() -> Result<()> {
    let tables = tables().await?;
    tables.sql("DELETE FROM t WHERE id >= 100").await?;
    tables.sql("UPDATE t SET v = 0 WHERE id % 7 = 6").await?;
    tables.sql("DELETE FROM t WHERE id % 7 = 5").await?;
    let expected = (0..100)
        .filter(|id| id % 7 != 5)
        .map(|id| id.to_string())
        .collect::<Vec<_>>();
    assert_eq!(rows(&tables, "SELECT id FROM t").await?, expected);
    Ok(())
}
