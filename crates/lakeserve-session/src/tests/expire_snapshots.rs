//! `expire_snapshots` on tables of an `iceberg_local` catalog: after it, every retained
//! snapshot, branch and tag reads the rows it read before, the expired snapshots are gone, and
//! the files gone from the table's directory are exactly the ones that the retained metadata
//! no longer reaches. What the metadata reaches is read here from the files themselves.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use datafusion::arrow::array::{Array, Int64Array};
use lakeserve_common_datafusion::utils::object_path::file_url_to_local_path;
use lakeserve_iceberg::spec::{
    DataContentType, Manifest, ManifestList, ManifestStatus, SnapshotRetention, TableMetadata,
};

use super::local_drop::local;
use super::statistics_on_write::metadata;
use super::tables::{Result, Tables, rows_of};

mod late_copy;

/// What a file of a table is, as `expire_snapshots` counts the files it deletes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Kind {
    Data,
    PositionDeletes,
    EqualityDeletes,
    Manifest,
    ManifestList,
    Statistics,
}

/// A table of the catalog's `default` namespace as it is on disk and as it reads.
pub(super) struct Observed {
    pub(super) metadata: TableMetadata,
    /// Every file in the table's directory.
    pub(super) files: BTreeSet<PathBuf>,
    /// The files that the snapshots and statistics of the current metadata reach.
    pub(super) reachable: BTreeMap<PathBuf, Kind>,
    /// The rows of each snapshot, by its id, and of each branch and tag, by its name.
    pub(super) rows: BTreeMap<String, Vec<String>>,
}

impl Observed {
    pub(super) fn snapshot_ids(&self) -> BTreeSet<i64> {
        self.metadata
            .snapshots
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .collect()
    }

    /// The files of the directory that are neither reachable nor metadata files.
    pub(super) fn unnamed(&self) -> Vec<&PathBuf> {
        self.files
            .iter()
            .filter(|file| !self.reachable.contains_key(*file) && !is_metadata_file(file))
            .collect()
    }
}

/// Whether the file is a version of the table's metadata or the hint that names the latest.
pub(super) fn is_metadata_file(file: &Path) -> bool {
    file.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(".metadata.json") || name == "version-hint.text")
}

/// The directory of `table`: in the `default` namespace of an `iceberg_local` catalog's
/// warehouse, or the location that [`Tables::create`] gives a table.
pub(super) fn table_directory(tables: &Tables, table: &str) -> PathBuf {
    let in_warehouse = tables.dir.path().join("default").join(table);
    match in_warehouse.exists() {
        true => in_warehouse,
        false => tables.dir.path().join(table),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_local_orphan_sweep_never_unlinks_through_directory_aliases() -> Result<()> {
    use std::os::unix::fs::symlink;
    use std::time::UNIX_EPOCH;

    let tables = local().await?;
    for name in ["t", "u"] {
        tables
            .sql(&format!(
                "CREATE TABLE {name} USING iceberg AS SELECT 1 AS id"
            ))
            .await?;
        for path in files_in(&table_directory(&tables, name))? {
            std::fs::File::open(path)?.set_modified(UNIX_EPOCH)?;
        }
    }
    let t = table_directory(&tables, "t");
    let u = table_directory(&tables, "u");
    let history = t.join("metadata/v0.metadata.json");
    std::fs::write(&history, metadata(&tables, "default/t")?.to_json()?)?;
    std::fs::File::open(&history)?.set_modified(UNIX_EPOCH)?;
    symlink(u.join("data"), t.join("foreign"))?;
    symlink(t.join("data"), t.join("alias"))?;
    let orphan = t.join("data/unpublished.parquet");
    std::fs::write(&orphan, b"unpublished")?;
    std::fs::File::open(&orphan)?.set_modified(UNIX_EPOCH)?;
    let rows = rows_of(
        &tables
            .sql("CALL spark_catalog.system.remove_orphan_files(table => 't')")
            .await?,
    )?;
    assert_eq!(rows.len(), 1);
    assert_eq!(local_file(&rows[0])?, orphan);
    assert!(!orphan.exists());
    assert!(history.exists());
    assert!(t.join("metadata/version-hint.text").exists());
    for name in ["t", "u"] {
        assert_eq!(
            rows_of(&tables.sql(&format!("SELECT * FROM {name}")).await?)?,
            ["1"]
        );
        assert!(
            files_in(&table_directory(&tables, name).join("data"))?
                .iter()
                .any(|p| p.extension().is_some_and(|e| e == "parquet"))
        );
    }
    Ok(())
}

#[tokio::test]
async fn sweeps_keep_relative_statistics_with_an_escaped_key() -> Result<()> {
    use lakeserve_iceberg::spec::PartitionStatisticsFile;
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t USING iceberg AS SELECT 1 AS id")
        .await?;
    let dir = table_directory(&tables, "t");
    let relative = "metadata/x%23.stats";
    let file = dir.join(relative);
    let orphan = file.with_file_name("abandoned.stats");
    for path in [&file, &orphan] {
        std::fs::write(path, b"test")?;
        std::fs::File::open(path)?.set_modified(std::time::UNIX_EPOCH)?;
    }
    let mut head = metadata(&tables, "default/t")?;
    head.partition_statistics.push(PartitionStatisticsFile {
        snapshot_id: head.current_snapshot_id.ok_or("missing current snapshot")?,
        statistics_path: relative.into(),
        file_size_in_bytes: 4,
    });
    let version = std::fs::read_to_string(dir.join("metadata/version-hint.text"))?;
    std::fs::write(
        dir.join(format!("metadata/v{}.metadata.json", version.trim())),
        head.to_json()?,
    )?;
    let call = "CALL spark_catalog.system.remove_orphan_files(table => 't'";
    let listed = rows_of(&tables.sql(&format!("{call}, dry_run => true)")).await?)?;
    let deleted = rows_of(&tables.sql(&format!("{call}, dry_run => false)")).await?)?;
    assert_eq!(
        (listed.len(), deleted.len(), file.exists(), orphan.exists()),
        (1, 1, true, false)
    );
    Ok(())
}

#[tokio::test]
async fn rest_orphan_sweeps_delete_by_default_unless_dry_run_or_gc_disabled() -> Result<()> {
    use std::sync::Arc;
    use std::time::UNIX_EPOCH;

    use lakeserve_catalog::credentials::EmptyCatalogCredentials;
    use lakeserve_catalog_iceberg::{IcebergRestCatalogOptions, IcebergRestCatalogProvider};
    use object_store::local::LocalFileSystem;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let seed = local().await?;
    seed.sql("CREATE TABLE t (id BIGINT) USING iceberg").await?;
    for gc_enabled in [true, false] {
        let mut head = metadata(&seed, "default/t")?;
        head.location = "s3://bucket/t".into();
        let retained = "s3://bucket/t/metadata/00001-retained.metadata.json";
        head.metadata_log
            .push(lakeserve_iceberg::spec::MetadataLog {
                timestamp_ms: head.last_updated_ms,
                metadata_file: retained.into(),
            });
        if !gc_enabled {
            head.properties.insert("gc.enabled".into(), "false".into());
        }
        let bytes = head.to_json()?;
        let rest = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"defaults": {}, "overrides": {}})),
            )
            .mount(&rest)
            .await;
        Mock::given(method("GET")).and(path("/v1/namespaces/default/tables/t")).respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "metadata-location": "s3://bucket/t/metadata/v1.metadata.json", "metadata": serde_json::from_slice::<serde_json::Value>(&bytes)?
        }))).mount(&rest).await;
        let options = IcebergRestCatalogOptions {
            credentials: Arc::new(EmptyCatalogCredentials),
            properties: [("uri".into(), rest.uri())].into(),
            sigv4: None,
            table_state: Default::default(),
            metadata_files: None,
            warehouse_location: None,
            gzip: false,
            vended_credentials: false,
        };
        let tables = Tables::sharing(
            Arc::new(IcebergRestCatalogProvider::try_new(
                "spark_catalog".into(),
                options,
            )?),
            Arc::default(),
        )?;
        let dir = tables.dir.path();
        tables.session.runtime_env().register_object_store(
            &url::Url::parse("s3://bucket")?,
            Arc::new(LocalFileSystem::new_with_prefix(dir)?),
        );
        std::fs::create_dir_all(dir.join("t/metadata"))?;
        let metadata_file = "t/metadata/00002-f2c35e81-e361-425a-a870-b1ffe878b69b.metadata.json";
        let expected = [
            format!("s3://bucket/{metadata_file}"),
            "s3://bucket/t/unpublished.parquet".into(),
        ];
        let reachable = [
            "t/metadata/v1.metadata.json",
            "t/metadata/00001-retained.metadata.json",
        ];
        for name in reachable.into_iter().chain([metadata_file]) {
            std::fs::write(dir.join(name), &bytes)?;
            std::fs::File::open(dir.join(name))?.set_modified(UNIX_EPOCH)?;
        }
        let file = dir.join("t/unpublished.parquet");
        std::fs::write(&file, b"unpublished")?;
        std::fs::File::open(&file)?.set_modified(UNIX_EPOCH)?;
        let call = "CALL spark_catalog.system.remove_orphan_files(table => 't'";
        if !gc_enabled {
            assert!(tables.sql(&format!("{call})")).await.is_err());
            assert!(file.exists());
            assert!(dir.join(metadata_file).exists());
            continue;
        }
        // dry_run => true only lists.
        assert_eq!(
            rows_of(&tables.sql(&format!("{call}, dry_run => true)")).await?)?,
            expected
        );
        assert!(file.exists());
        // A cutoff younger than 3 days is rejected for destructive sweeps.
        assert!(
            tables
                .sql(&format!("{call}, older_than => current_timestamp())"))
                .await
                .is_err()
        );
        // Default deletes on REST without requiring any opt-in property.
        assert_eq!(rows_of(&tables.sql(&format!("{call})")).await?)?, expected);
        assert!(!file.exists());
        assert!(!dir.join(metadata_file).exists());
        assert!(reachable.iter().all(|name| dir.join(name).exists()));
    }
    Ok(())
}

/// The local file at a location that the table's metadata names.
fn local_file(location: &str) -> Result<PathBuf> {
    match url::Url::parse(location) {
        Ok(url) if url.scheme() == "file" => Ok(file_url_to_local_path(&url)?),
        _ => Ok(PathBuf::from(location)),
    }
}

/// Every file in `directory` and the directories in it.
pub(super) fn files_in(directory: &Path) -> Result<BTreeSet<PathBuf>> {
    let mut files = BTreeSet::new();
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            files.extend(files_in(&entry.path())?);
        } else {
            files.insert(entry.path());
        }
    }
    Ok(files)
}

/// The files that the snapshots and statistics of `metadata` reach: manifest lists, manifests
/// and the files of their live entries. It fails if one that it must read is gone.
pub(super) fn reachable(metadata: &TableMetadata) -> Result<BTreeMap<PathBuf, Kind>> {
    let mut reachable = BTreeMap::new();
    for snapshot in &metadata.snapshots {
        let list = local_file(snapshot.manifest_list())?;
        let manifests =
            ManifestList::parse_with_version(&std::fs::read(&list)?, metadata.format_version)?;
        reachable.insert(list, Kind::ManifestList);
        for manifest in manifests.entries() {
            let file = local_file(&manifest.manifest_path)?;
            if reachable.insert(file.clone(), Kind::Manifest).is_some() {
                continue;
            }
            for entry in Manifest::parse_avro(&std::fs::read(&file)?)?.entries() {
                if entry.status == ManifestStatus::Deleted {
                    continue;
                }
                let kind = match entry.data_file.content {
                    DataContentType::Data => Kind::Data,
                    DataContentType::PositionDeletes => Kind::PositionDeletes,
                    DataContentType::EqualityDeletes => Kind::EqualityDeletes,
                };
                reachable.insert(local_file(&entry.data_file.file_path)?, kind);
            }
        }
    }
    let statistics = metadata
        .statistics
        .iter()
        .map(|file| &file.statistics_path)
        .chain(
            metadata
                .partition_statistics
                .iter()
                .map(|file| &file.statistics_path),
        );
    for statistics in statistics {
        reachable.insert(local_file(statistics)?, Kind::Statistics);
    }
    Ok(reachable)
}

/// The rows of `table` at a snapshot id or a quoted branch or tag name, sorted.
async fn rows_at(tables: &Tables, table: &str, version: &str) -> Result<Vec<String>> {
    let mut rows = rows_of(
        &tables
            .sql(&format!("SELECT * FROM {table} VERSION AS OF {version}"))
            .await?,
    )?;
    rows.sort_unstable();
    Ok(rows)
}

pub(super) async fn observe(tables: &Tables, table: &str) -> Result<Observed> {
    let directory = table_directory(tables, table);
    let metadata = metadata(
        tables,
        &directory.strip_prefix(tables.dir.path())?.to_string_lossy(),
    )?;
    let mut rows = BTreeMap::new();
    for snapshot in &metadata.snapshots {
        let version = snapshot.snapshot_id.to_string();
        rows.insert(version.clone(), rows_at(tables, table, &version).await?);
    }
    for name in metadata.refs.keys() {
        rows.insert(
            name.clone(),
            rows_at(tables, table, &format!("'{name}'")).await?,
        );
    }
    let mut current = rows_of(&tables.sql(&format!("SELECT * FROM {table}")).await?)?;
    current.sort_unstable();
    rows.insert(String::new(), current);
    Ok(Observed {
        files: files_in(&directory)?,
        reachable: reachable(&metadata)?,
        metadata,
        rows,
    })
}

/// The counts that `expire_snapshots` returned, by the kind of file.
fn deleted_counts(
    batches: &[datafusion::arrow::array::RecordBatch],
) -> Result<BTreeMap<Kind, i64>> {
    let [batch] = batches else {
        return Err("expire_snapshots returns one batch".into());
    };
    let names = [
        ("deleted_data_files_count", Kind::Data),
        ("deleted_position_delete_files_count", Kind::PositionDeletes),
        ("deleted_equality_delete_files_count", Kind::EqualityDeletes),
        ("deleted_manifest_files_count", Kind::Manifest),
        ("deleted_manifest_lists_count", Kind::ManifestList),
        ("deleted_statistics_files_count", Kind::Statistics),
    ];
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.num_columns(), names.len());
    let mut counts = BTreeMap::new();
    for (column, (name, kind)) in names.into_iter().enumerate() {
        assert_eq!(batch.schema().field(column).name(), name);
        let values = batch
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("the counts are longs")?;
        assert!(values.is_valid(0), "{name}");
        if values.value(0) != 0 {
            counts.insert(kind, values.value(0));
        }
    }
    Ok(counts)
}

/// Calls `expire_snapshots` on `table` with the named `arguments` and checks what holds of
/// every call: each snapshot, branch and tag that is left reads the rows it read before, the
/// snapshots that are gone cannot be read, and the files gone from the table's directory are
/// the ones that were reachable before and are not now, as the call counted them. Returns the
/// table before and after.
pub(super) async fn expire(
    tables: &Tables,
    table: &str,
    arguments: &str,
) -> Result<(Observed, Observed)> {
    let before = observe(tables, table).await?;
    let call = format!("CALL spark_catalog.system.expire_snapshots(table => '{table}'{arguments})");
    let counts = deleted_counts(&tables.sql(&call).await?)?;
    let after = observe(tables, table).await?;

    let retained = after.snapshot_ids();
    let expired = &before.snapshot_ids() - &retained;
    assert!(retained.is_subset(&before.snapshot_ids()), "{call}");
    assert_eq!(
        after.metadata.current_snapshot_id, before.metadata.current_snapshot_id,
        "{call}"
    );
    for (version, rows) in &after.rows {
        assert_eq!(Some(rows), before.rows.get(version), "{call}: {version}");
    }
    for (name, reference) in &after.metadata.refs {
        assert_eq!(
            Some(reference),
            before.metadata.refs.get(name),
            "{call}: {name}"
        );
    }
    for snapshot_id in &expired {
        let read = rows_at(tables, table, &snapshot_id.to_string()).await;
        assert!(read.is_err(), "{call}: snapshot {snapshot_id} is read");
    }

    let deleted = &before.files - &after.files;
    let unreachable = before
        .reachable
        .iter()
        .filter(|(file, _)| !after.reachable.contains_key(*file))
        .map(|(file, kind)| (file.clone(), *kind))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        deleted,
        unreachable.keys().cloned().collect::<BTreeSet<_>>(),
        "{call}"
    );
    for file in after.reachable.keys() {
        assert!(
            after.files.contains(file),
            "{call}: {} is gone",
            file.display()
        );
    }
    for file in &after.files - &before.files {
        assert!(is_metadata_file(&file), "{call}: {} is new", file.display());
    }
    let mut expected = BTreeMap::new();
    for kind in unreachable.values() {
        *expected.entry(*kind).or_insert(0) += 1;
    }
    assert_eq!(counts, expected, "{call}");
    Ok((before, after))
}

/// A cutoff after every snapshot written so far.
pub(super) const FAR_FUTURE: &str = "TIMESTAMP '2999-01-01 00:00:00'";

/// Creates `t (id BIGINT, p STRING, v BIGINT)` partitioned by `p`, of the format version,
/// whose row-level statements write delete files.
async fn merge_on_read_table(tables: &Tables, version: u8) -> Result<()> {
    tables
        .sql(&format!(
            "CREATE TABLE t (id BIGINT, p STRING, v BIGINT) USING iceberg PARTITIONED BY (p) \
             TBLPROPERTIES ('format-version' = '{version}', \
             'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read', \
             'write.merge.mode' = 'merge-on-read')"
        ))
        .await?;
    Ok(())
}

fn snapshot_ids_in_order(observed: &Observed) -> Vec<i64> {
    let mut snapshots = observed.metadata.snapshots.iter().collect::<Vec<_>>();
    snapshots.sort_by_key(|snapshot| snapshot.sequence_number);
    snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .collect()
}

#[tokio::test]
async fn expiry_keeps_what_retained_snapshots_branches_and_tags_reach() -> Result<()> {
    for version in [2, 3] {
        let tables = local().await?;
        merge_on_read_table(&tables, version).await?;
        tables
            .sql("INSERT INTO t VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30)")
            .await?;
        tables
            .sql("INSERT INTO t VALUES (4, 'b', 40), (5, 'c', 50)")
            .await?;
        tables.sql("ALTER TABLE t CREATE TAG two").await?;
        // Delete files: position deletes on version 2, deletion vectors on version 3.
        tables.sql("DELETE FROM t WHERE id = 2").await?;
        tables.sql("UPDATE t SET v = v + 1 WHERE id = 4").await?;
        tables.sql("ALTER TABLE t CREATE BRANCH audit").await?;
        tables
            .sql("CALL spark_catalog.system.compute_table_stats(table => 't')")
            .await?;
        // Copy-on-write from here on: data files are replaced.
        tables
            .sql(
                "ALTER TABLE t SET TBLPROPERTIES ('write.delete.mode' = 'copy-on-write', \
                 'write.update.mode' = 'copy-on-write')",
            )
            .await?;
        tables.sql("DELETE FROM t WHERE id = 1").await?;
        tables.sql("UPDATE t SET v = 0 WHERE id = 5").await?;
        tables.sql("INSERT OVERWRITE t VALUES (7, 'z', 70)").await?;
        tables.sql("INSERT INTO t VALUES (8, 'z', 80)").await?;

        let (before, after) = expire(
            &tables,
            "t",
            &format!(", older_than => {FAR_FUTURE}, retain_last => 1"),
        )
        .await?;
        assert_eq!(
            before.unnamed(),
            Vec::<&PathBuf>::new(),
            "version {version}"
        );
        assert_eq!(after.unnamed(), Vec::<&PathBuf>::new(), "version {version}");
        // The current snapshot, and the ones the tag and the branch name.
        let kept = ["main", "two", "audit"]
            .iter()
            .map(|name| after.metadata.refs[*name].snapshot_id)
            .collect::<BTreeSet<_>>();
        assert_eq!(after.snapshot_ids(), kept, "version {version}");
        assert_eq!(kept.len(), 3);
        assert!(before.snapshot_ids().len() > 6, "version {version}");
        // The files of the first two inserts are gone from main, and the tag still reads them.
        assert_eq!(after.rows["two"].len(), 5);
        assert_eq!(after.rows[""], ["7|z|70", "8|z|80"]);
        let delete_files = after
            .reachable
            .values()
            .filter(|kind| **kind == Kind::PositionDeletes)
            .count();
        assert!(delete_files > 0, "version {version}");

        // With the branch and the tag gone, only the current snapshot is left.
        tables.sql("ALTER TABLE t DROP TAG two").await?;
        tables.sql("ALTER TABLE t DROP BRANCH audit").await?;
        let (_, after) = expire(
            &tables,
            "t",
            &format!(", older_than => {FAR_FUTURE}, retain_last => 1"),
        )
        .await?;
        assert_eq!(after.snapshot_ids().len(), 1);
        assert!(
            !after
                .reachable
                .values()
                .any(|kind| matches!(kind, Kind::PositionDeletes | Kind::EqualityDeletes))
        );
        assert_eq!(after.unnamed(), Vec::<&PathBuf>::new(), "version {version}");
    }
    Ok(())
}

#[tokio::test]
async fn the_arguments_select_what_expires() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT) USING iceberg")
        .await?;
    for id in 1..=5 {
        tables.sql(&format!("INSERT INTO t VALUES ({id})")).await?;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let ids = snapshot_ids_in_order(&observe(&tables, "t").await?);

    // Nothing here is five days old, the default age.
    let (_, after) = expire(&tables, "t", "").await?;
    assert_eq!(after.snapshot_ids().len(), 5);

    // `retain_last` keeps that many ancestors of the current snapshot, however old.
    let (_, after) = expire(
        &tables,
        "t",
        &format!(", older_than => {FAR_FUTURE}, retain_last => 4"),
    )
    .await?;
    assert_eq!(after.snapshot_ids(), ids[1..].iter().copied().collect());

    // `older_than` expires what is older than it and not kept by the count.
    let third = after
        .metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == ids[2])
        .ok_or("the third snapshot is kept")?
        .timestamp_ms;
    let (_, after) = expire(
        &tables,
        "t",
        &format!(", older_than => timestamp_millis({third})"),
    )
    .await?;
    assert_eq!(after.snapshot_ids(), ids[2..].iter().copied().collect());

    // `snapshot_ids` expires the snapshots it names, whatever their age.
    let (_, after) = expire(
        &tables,
        "t",
        &format!(", snapshot_ids => array({})", ids[3]),
    )
    .await?;
    assert_eq!(after.snapshot_ids(), BTreeSet::from([ids[2], ids[4]]));
    assert_eq!(after.rows[""], ["1", "2", "3", "4", "5"]);

    // The current snapshot cannot be named, and a table keeps at least one snapshot.
    for arguments in [
        format!(", snapshot_ids => array({})", ids[4]),
        ", retain_last => 0".to_string(),
        ", max_concurrent_deletes => 0".to_string(),
    ] {
        let call = format!("CALL spark_catalog.system.expire_snapshots(table => 't'{arguments})");
        assert!(tables.sql(&call).await.is_err(), "{call}");
    }
    let (_, after) = expire(
        &tables,
        "t",
        &format!(
            ", older_than => {FAR_FUTURE}, retain_last => 1, max_concurrent_deletes => 3, \
             stream_results => true"
        ),
    )
    .await?;
    assert_eq!(after.snapshot_ids(), BTreeSet::from([ids[4]]));
    assert_eq!(after.rows[""], ["1", "2", "3", "4", "5"]);
    Ok(())
}

#[tokio::test]
async fn the_table_properties_set_the_default_retention() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT) USING iceberg")
        .await?;
    for id in 1..=4 {
        tables.sql(&format!("INSERT INTO t VALUES ({id})")).await?;
    }
    let ids = snapshot_ids_in_order(&observe(&tables, "t").await?);
    tables
        .sql(&format!(
            "ALTER TABLE t CREATE TAG aged AS OF VERSION {}",
            ids[0]
        ))
        .await?;
    tables
        .sql(&format!(
            "ALTER TABLE t CREATE TAG lasting AS OF VERSION {} RETAIN 365 DAYS",
            ids[1]
        ))
        .await?;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Every snapshot is older than a millisecond; the count keeps three of main's.
    tables
        .sql(
            "ALTER TABLE t SET TBLPROPERTIES ('history.expire.max-snapshot-age-ms' = '1', \
             'history.expire.min-snapshots-to-keep' = '3')",
        )
        .await?;
    let (_, after) = expire(&tables, "t", "").await?;
    assert_eq!(after.snapshot_ids(), ids.iter().copied().collect());

    // References older than the table's limit go, unless they set a limit themselves.
    tables
        .sql("ALTER TABLE t SET TBLPROPERTIES ('history.expire.max-ref-age-ms' = '1')")
        .await?;
    let (_, after) = expire(&tables, "t", "").await?;
    assert_eq!(after.snapshot_ids(), ids[1..].iter().copied().collect());
    assert_eq!(
        after.metadata.refs.keys().collect::<BTreeSet<_>>(),
        BTreeSet::from([&"lasting".to_string(), &"main".to_string()])
    );
    assert!(matches!(
        after.metadata.refs["lasting"].retention,
        SnapshotRetention::Tag {
            max_ref_age_ms: Some(_)
        }
    ));

    // The arguments replace the table's count.
    let (_, after) = expire(&tables, "t", ", retain_last => 1").await?;
    assert_eq!(after.snapshot_ids(), BTreeSet::from([ids[1], ids[3]]));
    Ok(())
}

#[tokio::test]
async fn a_branch_keeps_the_snapshots_its_own_retention_asks_for() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT) USING iceberg")
        .await?;
    for id in 1..=3 {
        tables.sql(&format!("INSERT INTO t VALUES ({id})")).await?;
    }
    let ids = snapshot_ids_in_order(&observe(&tables, "t").await?);
    tables
        .sql(&format!(
            "ALTER TABLE t CREATE BRANCH two AS OF VERSION {} WITH SNAPSHOT RETENTION 2 SNAPSHOTS",
            ids[2]
        ))
        .await?;
    // Main moves back and then on, away from the second and third snapshots.
    tables
        .sql(&format!(
            "CALL spark_catalog.system.rollback_to_snapshot(table => 't', snapshot_id => {})",
            ids[0]
        ))
        .await?;
    tables.sql("INSERT INTO t VALUES (9)").await?;
    let (_, after) = expire(
        &tables,
        "t",
        &format!(", older_than => {FAR_FUTURE}, retain_last => 1"),
    )
    .await?;
    let main = after.metadata.refs["main"].snapshot_id;
    assert_eq!(after.snapshot_ids(), BTreeSet::from([ids[1], ids[2], main]));
    assert_eq!(after.rows["two"], ["1", "2", "3"]);
    assert_eq!(after.rows[""], ["1", "9"]);
    Ok(())
}

#[tokio::test]
async fn a_table_whose_gc_is_disabled_keeps_its_snapshots_and_files() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT) USING iceberg TBLPROPERTIES ('gc.enabled' = 'false')")
        .await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    tables.sql("INSERT OVERWRITE t VALUES (2)").await?;
    let before = observe(&tables, "t").await?;
    let error = tables
        .sql(&format!(
            "CALL spark_catalog.system.expire_snapshots(table => 't', \
             older_than => {FAR_FUTURE}, retain_last => 1)"
        ))
        .await
        .err()
        .ok_or("the expiry succeeded")?;
    assert!(error.to_string().contains("GC is disabled"), "{error}");
    let after = observe(&tables, "t").await?;
    assert_eq!(after.files, before.files);
    assert_eq!(after.snapshot_ids(), before.snapshot_ids());
    Ok(())
}

#[tokio::test]
async fn clean_expired_metadata_drops_the_schemas_and_specs_nothing_uses() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p)")
        .await?;
    tables.sql("INSERT INTO t VALUES (1, 'a')").await?;
    tables.sql("ALTER TABLE t ADD COLUMN v BIGINT").await?;
    tables
        .sql("ALTER TABLE t REPLACE PARTITION FIELD p WITH bucket(2, id)")
        .await?;
    tables.sql("INSERT OVERWRITE t VALUES (2, 'b', 20)").await?;
    let arguments = format!(", older_than => {FAR_FUTURE}, retain_last => 1");
    // Without the argument, the first schema and spec stay.
    let (before, after) = expire(&tables, "t", &arguments).await?;
    assert_eq!(after.snapshot_ids().len(), 1);
    assert_eq!(before.metadata.schemas.len(), 2);
    assert_eq!(after.metadata.schemas.len(), 2);
    assert_eq!(after.metadata.partition_specs.len(), 2);

    tables.sql("INSERT INTO t VALUES (3, 'c', 30)").await?;
    let (_, after) = expire(
        &tables,
        "t",
        &format!("{arguments}, clean_expired_metadata => true"),
    )
    .await?;
    assert_eq!(after.metadata.schemas.len(), 1);
    assert_eq!(after.metadata.partition_specs.len(), 1);
    assert_eq!(
        after.metadata.schemas[0].schema_id(),
        after.metadata.current_schema_id
    );
    assert_eq!(after.rows[""], ["2|b|20", "3|c|30"]);
    tables.sql("INSERT INTO t VALUES (4, 'd', 40)").await?;
    assert_eq!(observe(&tables, "t").await?.rows[""].len(), 3);
    Ok(())
}

/// A table that no catalog keeps the metadata location of: its commits are the metadata
/// files of its directory, and the latest version there is current.
#[tokio::test]
async fn a_table_at_a_path_expires_and_loses_its_orphans() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(std::sync::Arc::new(
            lakeserve_iceberg::cache::IcebergMetadataCache::new(&Default::default()),
        ));
    tables.create("t", "id BIGINT", "iceberg").await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    tables.sql("INSERT OVERWRITE t VALUES (2)").await?;
    tables.sql("ALTER TABLE t CREATE TAG first").await?;
    tables.sql("INSERT OVERWRITE t VALUES (3)").await?;
    tables.sql("INSERT INTO t VALUES (4)").await?;
    let (before, after) = expire(
        &tables,
        "t",
        &format!(", older_than => {FAR_FUTURE}, retain_last => 1"),
    )
    .await?;
    assert_eq!(before.snapshot_ids().len(), 4);
    assert_eq!(after.snapshot_ids().len(), 2);
    assert_eq!(after.rows["first"], ["2"]);
    assert_eq!(after.rows[""], ["3", "4"]);
    assert_eq!(after.unnamed(), Vec::<&PathBuf>::new());
    Ok(())
}

/// A seeded generator of the choices of the random histories (SplitMix64).
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `bound`, which is not zero.
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
        match items.len() {
            0 => None,
            len => items.get(self.below(len as u64) as usize),
        }
    }
}

/// Names the seed of a random history that fails, to run it again with
/// `EXPIRE_SNAPSHOTS_SEED`.
struct Seed(u64, u8);

impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "the random history failed with EXPIRE_SNAPSHOTS_SEED={} on format version {}",
                self.0, self.1
            );
        }
    }
}

/// The snapshot and its ancestors that the metadata still holds, newest first.
fn ancestry(metadata: &TableMetadata, snapshot_id: i64) -> Vec<i64> {
    let mut ancestry = vec![];
    let mut next = Some(snapshot_id);
    while let Some(snapshot) =
        next.and_then(|id| metadata.snapshots.iter().find(|s| s.snapshot_id == id))
    {
        ancestry.push(snapshot.snapshot_id);
        next = snapshot.parent_snapshot_id;
    }
    ancestry
}

/// The snapshots that Iceberg's retention rules keep, stated on their own: a tag keeps its
/// snapshot; a branch keeps its newest `count` ancestors and then the ones not older than
/// its cutoff, up to the first that is; a snapshot that no branch or tag reaches stays if it
/// is not older than the cutoff; the snapshots named explicitly go. A branch that sets a
/// snapshot age itself, which here is always days, keeps all its ancestors.
fn retained_by_the_rules(
    metadata: &TableMetadata,
    older_than: Option<i64>,
    retain_last: Option<i32>,
    explicit: &BTreeSet<i64>,
) -> BTreeSet<i64> {
    let timestamp = |id: i64| {
        metadata
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id == id)
            .map_or(i64::MIN, |snapshot| snapshot.timestamp_ms)
    };
    // Without `older_than` the cutoff is five days ago, before every snapshot here.
    let cutoff = older_than.unwrap_or(i64::MIN);
    let mut retained = BTreeSet::new();
    let mut reached = BTreeSet::new();
    for reference in metadata.refs.values() {
        match reference.retention {
            SnapshotRetention::Tag { .. } => {
                retained.insert(reference.snapshot_id);
                reached.insert(reference.snapshot_id);
            }
            SnapshotRetention::Branch {
                min_snapshots_to_keep,
                max_snapshot_age_ms,
                ..
            } => {
                let count = min_snapshots_to_keep.or(retain_last).unwrap_or(1) as usize;
                let ancestry = ancestry(metadata, reference.snapshot_id);
                let kept = ancestry
                    .iter()
                    .enumerate()
                    .take_while(|(position, id)| {
                        *position < count
                            || max_snapshot_age_ms.is_some()
                            || timestamp(**id) >= cutoff
                    })
                    .map(|(_, id)| *id);
                retained.extend(kept);
                reached.extend(ancestry);
            }
        }
    }
    for snapshot in &metadata.snapshots {
        if !reached.contains(&snapshot.snapshot_id) && snapshot.timestamp_ms >= cutoff {
            retained.insert(snapshot.snapshot_id);
        }
    }
    &retained - explicit
}

/// One statement of a random history on `t`.
async fn random_statement(
    tables: &Tables,
    random: &mut Random,
    next_id: &mut i64,
    next_name: &mut u32,
) -> Result<()> {
    let metadata = metadata(tables, "default/t")?;
    let snapshots = metadata
        .snapshots
        .iter()
        .map(|snapshot| snapshot.snapshot_id)
        .collect::<Vec<_>>();
    let mut fresh_rows = |random: &mut Random| {
        let rows = (0..=random.below(3))
            .map(|_| {
                *next_id += 1;
                let partition = ["a", "b", "c"][random.below(3) as usize];
                format!("({next_id}, '{partition}', {})", random.below(100))
            })
            .collect::<Vec<_>>();
        rows.join(", ")
    };
    let call = |procedure: &str, arguments: String| {
        format!("CALL spark_catalog.system.{procedure}(table => 't'{arguments})")
    };
    let statement = match random.below(100) {
        0..30 => format!("INSERT INTO t VALUES {}", fresh_rows(random)),
        30..45 => {
            let modulus = 2 + random.below(3);
            format!(
                "DELETE FROM t WHERE id % {modulus} = {}",
                random.below(modulus)
            )
        }
        45..55 => {
            let modulus = 2 + random.below(3);
            format!(
                "UPDATE t SET v = v + 1 WHERE id % {modulus} = {}",
                random.below(modulus)
            )
        }
        55..60 => format!("INSERT OVERWRITE t VALUES {}", fresh_rows(random)),
        60..70 => {
            let mode = |random: &mut Random| match random.chance(50) {
                true => "merge-on-read",
                false => "copy-on-write",
            };
            format!(
                "ALTER TABLE t SET TBLPROPERTIES ('write.delete.mode' = '{}', \
                 'write.update.mode' = '{}')",
                mode(random),
                mode(random)
            )
        }
        70..86 => {
            let Some(snapshot) = random.pick(&snapshots) else {
                return Ok(());
            };
            *next_name += 1;
            match random.chance(50) {
                true => format!("ALTER TABLE t CREATE TAG tag{next_name} AS OF VERSION {snapshot}"),
                false => {
                    let retention = match random.below(3) {
                        0 => String::new(),
                        1 => format!(" WITH SNAPSHOT RETENTION {} SNAPSHOTS", 1 + random.below(3)),
                        _ => format!(
                            " WITH SNAPSHOT RETENTION {} SNAPSHOTS 7 DAYS",
                            1 + random.below(2)
                        ),
                    };
                    format!(
                        "ALTER TABLE t CREATE BRANCH branch{next_name} AS OF VERSION \
                         {snapshot}{retention}"
                    )
                }
            }
        }
        86..90 => {
            let names = metadata
                .refs
                .iter()
                .filter(|(name, _)| *name != "main")
                .map(|(name, reference)| (name, reference.is_branch()))
                .collect::<Vec<_>>();
            match random.pick(&names) {
                Some((name, true)) => format!("ALTER TABLE t DROP BRANCH {name}"),
                Some((name, false)) => format!("ALTER TABLE t DROP TAG {name}"),
                None => return Ok(()),
            }
        }
        90..97 => {
            let Some(current) = metadata.current_snapshot_id.filter(|id| *id != -1) else {
                return Ok(());
            };
            match random.chance(60) {
                true => {
                    let ancestors = ancestry(&metadata, current);
                    match random.pick(&ancestors[1..]) {
                        Some(ancestor) => call(
                            "rollback_to_snapshot",
                            format!(", snapshot_id => {ancestor}"),
                        ),
                        None => return Ok(()),
                    }
                }
                false => match random.pick(&snapshots) {
                    Some(snapshot) => call(
                        "set_current_snapshot",
                        format!(", snapshot_id => {snapshot}"),
                    ),
                    None => return Ok(()),
                },
            }
        }
        _ => {
            if snapshots.is_empty() {
                return Ok(());
            }
            call("compute_table_stats", String::new())
        }
    };
    // Shown with the seed when the history fails.
    println!("{statement}");
    match tables.sql(&statement).await {
        Ok(_) => Ok(()),
        Err(error) => Err(format!("{statement}: {error}").into()),
    }
}

/// A random history of `t` with expiries of random arguments in it, each checked as
/// [`expire`] checks and against the retention rules.
async fn random_history(seed: u64, version: u8) -> Result<()> {
    let _seed = Seed(seed, version);
    let mut random = Random(seed ^ u64::from(version) << 32);
    let tables = local().await?;
    merge_on_read_table(&tables, version).await?;
    let (mut next_id, mut next_name) = (0, 0);
    for _ in 0..2 + random.below(2) {
        for _ in 0..4 + random.below(8) {
            random_statement(&tables, &mut random, &mut next_id, &mut next_name).await?;
            // Snapshots a millisecond apart: a cutoff tells any two of them apart.
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        let metadata = metadata(&tables, "default/t")?;
        let heads = metadata
            .refs
            .values()
            .map(|reference| reference.snapshot_id)
            .chain(metadata.current_snapshot_id)
            .collect::<BTreeSet<_>>();
        let timestamps = metadata
            .snapshots
            .iter()
            .map(|snapshot| snapshot.timestamp_ms)
            .collect::<Vec<_>>();
        let older_than = match random.below(4) {
            0 => None,
            1 => Some(i64::MAX),
            _ => random
                .pick(&timestamps)
                .map(|timestamp| timestamp + random.below(2) as i64),
        };
        let retain_last = random.chance(60).then(|| 1 + random.below(4) as i32);
        let explicit = metadata
            .snapshots
            .iter()
            .map(|snapshot| snapshot.snapshot_id)
            .filter(|id| !heads.contains(id) && random.chance(15))
            .collect::<BTreeSet<_>>();
        let mut arguments = String::new();
        match older_than {
            Some(i64::MAX) => arguments.push_str(&format!(", older_than => {FAR_FUTURE}")),
            Some(cutoff) => {
                arguments.push_str(&format!(", older_than => timestamp_millis({cutoff})"))
            }
            None => {}
        }
        if let Some(count) = retain_last {
            arguments.push_str(&format!(", retain_last => {count}"));
        }
        if !explicit.is_empty() {
            let ids = explicit.iter().map(i64::to_string).collect::<Vec<_>>();
            arguments.push_str(&format!(", snapshot_ids => array({})", ids.join(", ")));
        }
        if random.chance(30) {
            arguments.push_str(", clean_expired_metadata => true");
        }
        if random.chance(30) {
            arguments.push_str(&format!(
                ", max_concurrent_deletes => {}",
                1 + random.below(8)
            ));
        }
        println!("expire_snapshots{arguments}");
        let (before, after) = expire(&tables, "t", &arguments).await?;
        assert_eq!(
            after.snapshot_ids(),
            retained_by_the_rules(&before.metadata, older_than, retain_last, &explicit),
            "{arguments}"
        );
        assert_eq!(after.unnamed(), before.unnamed(), "{arguments}");
    }
    // The table is written and read as before.
    tables.sql("INSERT INTO t VALUES (-1, 'a', 0)").await?;
    let last = observe(&tables, "t").await?;
    assert!(last.rows[""].contains(&"-1|a|0".to_string()));
    Ok(())
}

#[tokio::test]
async fn random_histories_keep_what_is_retained_and_lose_only_what_is_not() -> Result<()> {
    let seeds = match std::env::var("EXPIRE_SNAPSHOTS_SEED") {
        Ok(seed) => vec![seed.parse()?],
        Err(_) => {
            let count = match std::env::var("EXPIRE_SNAPSHOTS_SEEDS") {
                Ok(count) => count.parse()?,
                Err(_) => 6,
            };
            (0..count).collect()
        }
    };
    for seed in seeds {
        for version in [2, 3] {
            random_history(seed, version).await.map_err(|error| {
                format!("EXPIRE_SNAPSHOTS_SEED={seed}, version {version}: {error}")
            })?;
        }
    }
    Ok(())
}

/// The statistics entries of `metadata` as `(snapshot, base snapshot, unreflected rows)`.
fn statistics_entries(metadata: &TableMetadata) -> Vec<(i64, i64, u64)> {
    metadata
        .statistics
        .iter()
        .map(|file| {
            let property = |key: &str| {
                file.blob_metadata
                    .iter()
                    .find_map(|blob| blob.properties.get(key)?.parse().ok())
            };
            (
                file.snapshot_id,
                property("lakeserve.base-snapshot-id").unwrap_or(file.snapshot_id),
                property("lakeserve.unreflected-rows").map_or(0, |rows: i64| rows as u64),
            )
        })
        .collect()
}

/// A table whose current snapshot is a compaction, which writes no statistics, keeps those of
/// the appends before it once they expire, and the next append merges into them.
#[tokio::test]
async fn statistics_outlive_the_expiry_of_the_snapshots_they_were_computed_of() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT, v STRING) USING iceberg TBLPROPERTIES ('format-version' = '2')")
        .await?;
    for start in [0, 100, 200] {
        tables
            .sql(&format!(
                "INSERT INTO t SELECT id, CAST(id % 7 AS STRING) FROM range({start}, {})",
                start + 100
            ))
            .await?;
    }
    let appended = metadata(&tables, "default/t")?;
    let last_append = appended.current_snapshot_id.ok_or("no snapshot")?;
    assert!(
        statistics_entries(&appended)
            .iter()
            .any(|(snapshot, ..)| *snapshot == last_append),
        "the appends keep statistics"
    );
    tables
        .sql(
            "CALL spark_catalog.system.rewrite_data_files(table => 't', \
             options => map('min-input-files', '2'))",
        )
        .await?;
    let compacted = metadata(&tables, "default/t")?.current_snapshot_id;
    let (_, after) = expire(
        &tables,
        "t",
        &format!(", older_than => {FAR_FUTURE}, retain_last => 1"),
    )
    .await?;
    assert_eq!(
        after.snapshot_ids().into_iter().collect::<Vec<_>>(),
        [compacted.ok_or("no compaction")?]
    );
    let entries = statistics_entries(&after.metadata);
    assert_eq!(entries.len(), 1, "{entries:?}");
    let (snapshot, base, unreflected) = entries[0];
    assert_eq!(Some(snapshot), compacted);
    // The sketches are of the rows the appends wrote, which the compaction did not change.
    assert_ne!(base, snapshot);
    assert_eq!(unreflected, 0);

    tables
        .sql("INSERT INTO t SELECT id, 'x' FROM range(300, 350)")
        .await?;
    let appended = metadata(&tables, "default/t")?;
    let current = appended.current_snapshot_id.ok_or("no snapshot")?;
    let file = appended
        .statistics
        .iter()
        .find(|file| file.snapshot_id == current)
        .ok_or("the next append wrote no statistics")?;
    let ndv = file
        .blob_metadata
        .iter()
        .find(|blob| blob.fields == [2])
        .and_then(|blob| blob.properties.get("ndv")?.parse::<i64>().ok());
    assert_eq!(ndv, Some(8));
    Ok(())
}

/// The row changes between the statistics and the oldest kept snapshot count as unreflected
/// once the snapshot that holds the statistics expires.
#[tokio::test]
async fn statistics_carried_over_an_expiry_count_the_changes_they_miss() -> Result<()> {
    let tables = local().await?;
    tables
        .sql(
            "CREATE TABLE t (id BIGINT, v BIGINT) USING iceberg TBLPROPERTIES \
             ('format-version' = '2', 'write.delete.mode' = 'copy-on-write')",
        )
        .await?;
    tables
        .sql("INSERT INTO t SELECT id, id FROM range(0, 100)")
        .await?;
    // A row-level write keeps its parent's statistics and leaves its changes unreflected.
    tables.sql("DELETE FROM t WHERE id < 10").await?;
    tables.sql("DELETE FROM t WHERE id < 30").await?;
    let before = metadata(&tables, "default/t")?;
    let current = before.current_snapshot_id.ok_or("no snapshot")?;
    let entries = statistics_entries(&before);
    assert_eq!(entries.len(), 1, "{entries:?}");
    let (computed, ..) = entries[0];
    assert_ne!(computed, current);
    let (_, after) = expire(
        &tables,
        "t",
        &format!(", older_than => {FAR_FUTURE}, retain_last => 1"),
    )
    .await?;
    let entries = statistics_entries(&after.metadata);
    assert_eq!(entries.len(), 1, "{entries:?}");
    let (snapshot, base, unreflected) = entries[0];
    assert_eq!(snapshot, current);
    assert_eq!(base, computed);
    assert!(unreflected >= 30, "{entries:?}");
    Ok(())
}
