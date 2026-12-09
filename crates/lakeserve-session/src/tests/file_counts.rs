//! The per-partition file counts of a table, kept up to date from the manifests that new
//! snapshots add, match a count of all its manifests after appends, deletes, a compaction and a
//! rollback.

use std::collections::BTreeMap;

use lakeserve_iceberg::file_counts::FileCounts;
use lakeserve_maintenance::TableFileCounts;

use super::local_drop::local;
use super::tables::{Result, Tables, rows_of};

const TABLE: [&str; 3] = ["spark_catalog", "default", "t"];

fn name() -> Vec<String> {
    TABLE.iter().map(|part| part.to_string()).collect()
}

/// What two counts of the same snapshot agree on, by partition name: the data files and their
/// bytes, the unfinished files, and the delete files.
fn summary(counts: &TableFileCounts) -> BTreeMap<String, (u64, u64, Vec<String>, u64)> {
    counts
        .partitions
        .values()
        .map(|partition| {
            (
                partition.name.clone(),
                (
                    partition.files,
                    partition.bytes,
                    partition
                        .unfinished
                        .iter()
                        .map(|file| file.path.clone())
                        .collect(),
                    partition.delete_files,
                ),
            )
        })
        .collect()
}

/// Refreshes the kept counts, and checks them against those of a fresh object, which reads every
/// manifest.
async fn check(tables: &Tables, kept: &FileCounts) -> Result<TableFileCounts> {
    let incremental = kept
        .refresh(&tables.session, &name())
        .await?
        .ok_or("no table")?;
    let full = FileCounts::new()
        .refresh(&tables.session, &name())
        .await?
        .ok_or("no table")?;
    assert_eq!(incremental.snapshot_id, full.snapshot_id);
    assert_eq!(summary(&incremental), summary(&full));
    assert_eq!(incremental.manifests, full.manifests);
    assert_eq!(incremental.records, full.records);
    Ok((*incremental).clone())
}

async fn snapshot_ids(tables: &Tables) -> Result<Vec<String>> {
    rows_of(
        &tables
            .sql("SELECT snapshot_id FROM t.snapshots ORDER BY committed_at")
            .await?,
    )
}

#[tokio::test]
async fn discovery_includes_deep_namespaces() -> Result<()> {
    let tables = local().await?;
    let namespace = "a.b.c.d.e.f.g.h.i";
    let mut prefix = String::from("spark_catalog");
    for part in namespace.split('.') {
        prefix.push('.');
        prefix.push_str(part);
        tables.sql(&format!("CREATE DATABASE {prefix}")).await?;
    }
    tables
        .sql(&format!("CREATE TABLE {prefix}.t (id INT) USING iceberg"))
        .await?;
    let listed =
        lakeserve_iceberg::catalog_tables::list_iceberg_tables(&tables.session, "spark_catalog")
            .await?;
    assert!(
        listed
            .iter()
            .any(|table| table.name.join(".") == format!("{prefix}.t"))
    );
    Ok(())
}

#[tokio::test]
async fn dropped_tables_do_not_accumulate_in_the_counts_cache() -> Result<()> {
    let tables = local().await?;
    let kept = FileCounts::new();
    let limit =
        lakeserve_iceberg::cache::IcebergMetadataCacheOptions::default().snapshot_max_entries;
    for _ in 0..=limit {
        tables.sql("CREATE TABLE t (id INT) USING iceberg").await?;
        kept.refresh(&tables.session, &name())
            .await?
            .ok_or("no table")?;
        tables.sql("DROP TABLE t").await?;
    }
    assert!(kept.all().len() as u64 <= limit);
    Ok(())
}

#[tokio::test]
async fn delta_preserves_untouched_partitions() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id INT, p INT) USING iceberg PARTITIONED BY (p)")
        .await?;
    tables.sql("INSERT INTO t VALUES (1, 0), (2, 1)").await?;
    let kept = FileCounts::new();
    let before = kept
        .refresh(&tables.session, &name())
        .await?
        .ok_or("no table")?;
    tables.sql("INSERT INTO t VALUES (3, 1)").await?;
    let after = kept
        .refresh(&tables.session, &name())
        .await?
        .ok_or("no table")?;
    let (key, original) = before
        .partitions
        .iter()
        .find(|(_, p)| p.name == "p=0")
        .ok_or("no p=0")?;
    assert_eq!(original, &after.partitions[key]);
    assert!(std::ptr::eq(
        &original.unfinished[0],
        &after.partitions[key].unfinished[0]
    ));
    Ok(())
}

#[tokio::test]
async fn unchanged_metadata_reuses_cached_files() -> Result<()> {
    let tables = local().await?;
    tables.sql("CREATE TABLE t (id INT) USING iceberg").await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    let kept = FileCounts::new();
    let first = kept
        .refresh(&tables.session, &name())
        .await?
        .ok_or("no table")?;
    let same = kept
        .refresh(&tables.session, &name())
        .await?
        .ok_or("no table")?;
    assert!(std::sync::Arc::ptr_eq(&first, &same));
    Ok(())
}

#[tokio::test]
async fn counts_follow_the_new_manifests_of_each_snapshot() -> Result<()> {
    let tables = local().await?;
    tables
        .sql(
            "CREATE TABLE t (id BIGINT, p INT) USING iceberg PARTITIONED BY (p) \
             TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', \
             'lakeserve.maintenance.enabled' = 'true')",
        )
        .await?;
    let kept = FileCounts::new();
    let empty = check(&tables, &kept).await?;
    assert!(empty.partitions.is_empty());
    assert!(empty.maintained);
    for start in [0, 100, 200] {
        tables
            .sql(&format!(
                "INSERT INTO t SELECT id, CAST(id % 2 AS INT) FROM range({start}, {})",
                start + 100
            ))
            .await?;
        check(&tables, &kept).await?;
    }
    let counts = check(&tables, &kept).await?;
    assert_eq!(counts.partitions.size(), 2);
    assert!(
        counts
            .partitions
            .values()
            .all(|p| p.files == 3 && p.unfinished.len() == 3)
    );
    assert_eq!(counts.records, 300);
    let names: Vec<_> = counts.partitions.values().map(|p| p.name.clone()).collect();
    assert_eq!(names.len(), 2);
    assert!(names.contains(&"p=0".to_string()), "{names:?}");

    tables.sql("DELETE FROM t WHERE id = 7").await?;
    let counts = check(&tables, &kept).await?;
    assert_eq!(counts.delete_files(), 1);

    tables
        .sql("CALL spark_catalog.system.rewrite_data_files(table => 't', options => map('min-input-files', '2'))")
        .await?;
    let counts = check(&tables, &kept).await?;
    assert!(
        counts.partitions.values().all(|p| p.files == 1),
        "{counts:?}"
    );
    assert!(
        counts
            .partitions
            .values()
            .all(|p| p.last_append_ms.is_some()),
        "the files that appends added count until they are replaced"
    );

    let ids = snapshot_ids(&tables).await?;
    let first = ids.first().ok_or("no snapshot")?;
    tables
        .sql(&format!(
            "CALL spark_catalog.system.rollback_to_snapshot(table => 't', snapshot_id => {first})"
        ))
        .await?;
    let counts = check(&tables, &kept).await?;
    assert!(counts.partitions.values().all(|p| p.files == 1));
    assert_eq!(counts.records, 100);
    Ok(())
}
