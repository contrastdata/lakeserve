//! `DROP TABLE` in an `iceberg_local` catalog, whose tables are directories of its warehouse:
//! it deletes the table's directory, and only `PURGE` deletes the table's files outside it.

use std::sync::Arc;

use datafusion::execution::object_store::DefaultObjectStoreRegistry;
use lakeserve_catalog_iceberg::{
    IcebergLocalCatalogOptions, IcebergLocalCatalogProvider, TableMetadataFiles, TableStateOptions,
};
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};

use super::tables::{Result, Tables, rows_of};

/// A session whose default catalog is an `iceberg_local` catalog with a warehouse of its own.
pub(super) async fn local() -> Result<Tables> {
    local_at("").await
}

/// Such a session, whose warehouse is the directory `name` of the session's directory.
pub(super) async fn local_at(name: &str) -> Result<Tables> {
    let dir = tempfile::tempdir()?;
    let warehouse = dir.path().join(name);
    std::fs::create_dir_all(&warehouse)?;
    let metadata = Arc::new(IcebergMetadataCache::new(
        &IcebergMetadataCacheOptions::default(),
    ));
    let files = TableMetadataFiles {
        prefetch_on_refresh: true,
        object_stores: Arc::new(DefaultObjectStoreRegistry::new()),
        cache: Arc::clone(&metadata),
    };
    let catalog = IcebergLocalCatalogProvider::try_new(
        "spark_catalog".to_string(),
        IcebergLocalCatalogOptions {
            warehouse: warehouse.to_string_lossy().into_owned(),
            table_state: TableStateOptions::default(),
            files: Arc::new(files),
        },
    )?;
    let tables = Tables::in_dir(dir, Arc::new(catalog), Arc::default())?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(metadata);
    tables
        .sql("CREATE DATABASE IF NOT EXISTS `default`")
        .await?;
    Ok(tables)
}

/// The number of files in `dir` and its subdirectories.
fn files_in(dir: &std::path::Path) -> Result<usize> {
    if !dir.exists() {
        return Ok(0);
    }
    let mut count = 0;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        count += match entry.file_type()?.is_dir() {
            true => files_in(&entry.path())?,
            false => 1,
        };
    }
    Ok(count)
}

#[tokio::test]
async fn only_a_purge_deletes_data_files_outside_the_table_directory() -> Result<()> {
    let tables = local().await?;
    let outside = tempfile::tempdir()?;
    for table in ["kept", "purged"] {
        tables
            .sql(&format!(
                "CREATE TABLE {table} (id BIGINT) USING iceberg TBLPROPERTIES ('write.data.path' = '{}')",
                outside.path().join(table).display()
            ))
            .await?;
        tables
            .sql(&format!("INSERT INTO {table} VALUES (1), (2)"))
            .await?;
        assert!(files_in(&outside.path().join(table))? > 0, "{table}");
    }
    let kept = files_in(&outside.path().join("kept"))?;
    tables.sql("DROP TABLE kept").await?;
    assert!(!tables.dir.path().join("default/kept").exists());
    assert_eq!(files_in(&outside.path().join("kept"))?, kept);
    tables.sql("DROP TABLE purged PURGE").await?;
    assert!(!tables.dir.path().join("default/purged").exists());
    assert_eq!(files_in(&outside.path().join("purged"))?, 0);
    Ok(())
}

#[tokio::test]
async fn a_purge_deletes_data_files_in_partition_directories_whose_names_are_escaped() -> Result<()>
{
    let tables = local().await?;
    let outside = tempfile::tempdir()?;
    tables
        .sql(&format!(
            "CREATE TABLE t (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('write.data.path' = '{}')",
            outside.path().display()
        ))
        .await?;
    // The writer escapes both values in the names of their partition directories.
    tables
        .sql("INSERT INTO t VALUES (1, 'a:b'), (2, 'x y')")
        .await?;
    assert!(files_in(outside.path())? >= 2);
    tables.sql("DROP TABLE t PURGE").await?;
    assert_eq!(files_in(outside.path())?, 0);
    Ok(())
}

#[tokio::test]
async fn a_purge_of_a_table_whose_gc_is_disabled_fails_and_keeps_it() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT) USING iceberg TBLPROPERTIES ('gc.enabled' = 'false')")
        .await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    let error = tables
        .sql("DROP TABLE t PURGE")
        .await
        .err()
        .ok_or("the purge succeeded")?;
    assert!(error.to_string().contains("GC is disabled"), "{error}");
    assert_eq!(rows_of(&tables.sql("SELECT id FROM t").await?)?, ["1"]);
    tables.sql("DROP TABLE t").await?;
    assert!(!tables.dir.path().join("default/t").exists());
    Ok(())
}

#[tokio::test]
async fn a_warehouse_whose_path_has_a_space_keeps_its_tables_in_that_directory() -> Result<()> {
    let tables = local_at("my warehouse").await?;
    let warehouse = tables.dir.path().join("my warehouse");
    tables
        .sql("CREATE TABLE t (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p)")
        .await?;
    tables.sql("INSERT INTO t VALUES (1, 'a b')").await?;
    tables.sql("INSERT INTO t VALUES (2, 'c')").await?;
    assert_eq!(
        rows_of(&tables.sql("SELECT id FROM t ORDER BY id").await?)?,
        ["1", "2"]
    );
    assert!(files_in(&warehouse.join("default/t"))? > 0);
    // Nothing is written under the escaped spelling of the warehouse path.
    assert!(!tables.dir.path().join("my%20warehouse").exists());
    tables.sql("DROP TABLE t PURGE").await?;
    assert!(!warehouse.join("default/t").exists());
    Ok(())
}

/// Whether one of `rows` has the value `name`.
fn lists(rows: &[String], name: &str) -> bool {
    rows.iter()
        .any(|row| row.split('|').any(|value| value == name))
}

#[tokio::test]
async fn namespaces_and_tables_are_directories_of_a_warehouse_whose_path_has_a_space() -> Result<()>
{
    for name in ["warehouse", "my warehouse"] {
        let tables = local_at(name).await?;
        let warehouse = tables.dir.path().join(name);
        tables.sql("CREATE DATABASE db").await?;
        assert!(warehouse.join("db").is_dir(), "{name}");
        assert!(lists(&rows_of(&tables.sql("SHOW DATABASES").await?)?, "db"));
        tables
            .sql("CREATE TABLE db.t (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p)")
            .await?;
        assert!(lists(
            &rows_of(&tables.sql("SHOW TABLES IN db").await?)?,
            "t"
        ));
        tables
            .sql("INSERT INTO db.t VALUES (1, 'a:b'), (2, 'x y')")
            .await?;
        assert_eq!(
            rows_of(&tables.sql("SELECT id, p FROM db.t ORDER BY id").await?)?,
            ["1|a:b", "2|x y"]
        );
        assert!(files_in(&warehouse.join("db/t/data"))? >= 2, "{name}");
        tables.sql("DROP TABLE db.t").await?;
        assert!(!warehouse.join("db/t").exists(), "{name}");
        assert!(!lists(
            &rows_of(&tables.sql("SHOW TABLES IN db").await?)?,
            "t"
        ));
        tables.sql("DROP DATABASE db").await?;
        assert!(!warehouse.join("db").exists(), "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn a_warehouse_whose_path_has_another_character_that_a_url_escapes_is_refused() -> Result<()>
{
    for (name, character) in [("caf\u{e9}", "'\u{e9}'"), ("100%", "'%'"), ("a#b", "'#'")] {
        let error = local_at(name).await.err().map(|e| e.to_string());
        assert!(
            error
                .as_deref()
                .is_some_and(|e| e.contains(character) && e.contains("choose another directory")),
            "{name}: {error:?}"
        );
    }
    Ok(())
}
