//! `remove_orphan_files` on tables of an `iceberg_local` catalog: it deletes the files in
//! the table's directory that the table's metadata does not name and that are older than the
//! cutoff, and nothing else.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use datafusion::arrow::array::{Array, StringArray};
use lakeserve_common_datafusion::utils::object_path::file_url_to_local_path;

use super::expire_snapshots::{
    FAR_FUTURE, Kind, expire, files_in, is_metadata_file, observe, table_directory,
};
use super::local_drop::local;
use super::tables::{Result, Tables, rows_of};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Makes the file as old as if it was last written `age` ago.
fn age(file: &Path, age: Duration) -> Result<()> {
    let modified = SystemTime::now()
        .checked_sub(age)
        .ok_or("the age is before the epoch")?;
    std::fs::File::options()
        .write(true)
        .open(file)?
        .set_modified(modified)?;
    Ok(())
}

/// The time that many hours ago, as an argument of a procedure.
fn hours_ago(hours: u64) -> Result<String> {
    let time = SystemTime::now()
        .checked_sub(Duration::from_secs(hours * 60 * 60))
        .ok_or("the time is before the epoch")?;
    let millis = time.duration_since(SystemTime::UNIX_EPOCH)?.as_millis();
    Ok(format!("timestamp_millis({millis})"))
}

/// Makes every file of the directory four days old: older than the default cutoff.
fn age_all(directory: &Path) -> Result<()> {
    for file in files_in(directory)? {
        age(&file, 4 * DAY)?;
    }
    Ok(())
}

/// Writes a file that nothing names, four days old.
fn plant(file: PathBuf) -> Result<PathBuf> {
    if let Some(directory) = file.parent() {
        std::fs::create_dir_all(directory)?;
    }
    std::fs::write(&file, b"orphan")?;
    age(&file, 4 * DAY)?;
    Ok(file)
}

/// Calls `remove_orphan_files` on `table` with the named `arguments` and returns the files
/// it names.
async fn remove_orphans(
    tables: &Tables,
    table: &str,
    arguments: &str,
) -> Result<BTreeSet<PathBuf>> {
    let call =
        format!("CALL spark_catalog.system.remove_orphan_files(table => '{table}'{arguments})");
    let batches = tables.sql(&call).await?;
    let mut files = BTreeSet::new();
    for batch in &batches {
        assert_eq!(batch.schema().field(0).name(), "orphan_file_location");
        let locations = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("the locations are strings")?;
        for row in 0..locations.len() {
            let url = url::Url::parse(locations.value(row))?;
            assert!(files.insert(file_url_to_local_path(&url)?), "{call}");
        }
    }
    Ok(files)
}

/// Ages every file of the table and checks that `remove_orphan_files` then finds nothing to
/// delete but the files that nothing named before the call, and that the table reads as before.
pub(super) async fn check_no_orphans(tables: &Tables, table: &str) -> Result<()> {
    let directory = table_directory(tables, table);
    age_all(&directory)?;
    let before = observe(tables, table).await?;
    let unnamed = before
        .unnamed()
        .into_iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        remove_orphans(tables, table, ", dry_run => true").await?,
        unnamed
    );
    assert_eq!(files_in(&directory)?, before.files);
    assert_eq!(remove_orphans(tables, table, "").await?, unnamed);
    let after = observe(tables, table).await?;
    assert_eq!(after.files, &before.files - &unnamed);
    assert_eq!(after.rows, before.rows);
    Ok(())
}

/// Creates `t` with a history of appends, row-level deletes, an overwrite, a tag and
/// statistics, so that its metadata names files of every kind.
async fn table_with_history(tables: &Tables, version: u8) -> Result<()> {
    tables
        .sql(&format!(
            "CREATE TABLE t (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p) \
             TBLPROPERTIES ('format-version' = '{version}', \
             'write.delete.mode' = 'merge-on-read')"
        ))
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, 'a'), (2, 'a'), (3, 'b')")
        .await?;
    tables.sql("DELETE FROM t WHERE id = 1").await?;
    tables.sql("ALTER TABLE t CREATE TAG early").await?;
    tables
        .sql("CALL spark_catalog.system.compute_table_stats(table => 't')")
        .await?;
    tables.sql("INSERT OVERWRITE t VALUES (4, 'c')").await?;
    tables.sql("INSERT INTO t VALUES (5, 'c')").await?;
    Ok(())
}

#[tokio::test]
async fn only_unnamed_files_older_than_the_cutoff_are_removed() -> Result<()> {
    for version in [2, 3] {
        let tables = local().await?;
        table_with_history(&tables, version).await?;
        let directory = table_directory(&tables, "t");
        let before = observe(&tables, "t").await?;
        assert!(
            before
                .reachable
                .values()
                .any(|kind| *kind == Kind::Statistics)
        );
        assert!(
            before
                .reachable
                .values()
                .any(|kind| *kind == Kind::PositionDeletes)
        );
        assert_eq!(before.unnamed(), Vec::<&PathBuf>::new());
        age_all(&directory)?;
        let orphans = BTreeSet::from([
            plant(directory.join("data/orphan.parquet"))?,
            plant(directory.join("data/p=a/orphan.parquet"))?,
            plant(directory.join("metadata/snap-0-orphan.avro"))?,
            plant(directory.join("metadata/orphan.stats"))?,
            plant(directory.join("elsewhere/orphan.bin"))?,
        ]);
        // Files that are too young, or hidden as Iceberg hides them, stay.
        let young = directory.join("data/young.parquet");
        std::fs::write(&young, b"in flight")?;
        let two_days = plant(directory.join("data/two-days.parquet"))?;
        age(&two_days, 2 * DAY)?;
        let hidden = [
            plant(directory.join("data/_temporary/part.parquet"))?,
            plant(directory.join("data/.part.parquet.crc"))?,
            plant(directory.join("_staging/file"))?,
        ];
        let planted = files_in(&directory)?;

        // A cutoff less than a day ago is refused, whatever else is asked.
        for arguments in [
            format!(", older_than => {}", hours_ago(0)?),
            format!(", older_than => {}, dry_run => true", hours_ago(23)?),
            ", max_concurrent_deletes => 0".to_string(),
        ] {
            let call =
                format!("CALL spark_catalog.system.remove_orphan_files(table => 't'{arguments})");
            assert!(tables.sql(&call).await.is_err(), "{call}");
        }
        assert_eq!(files_in(&directory)?, planted);

        assert_eq!(
            remove_orphans(&tables, "t", ", dry_run => true").await?,
            orphans
        );
        assert_eq!(files_in(&directory)?, planted, "a dry run deletes nothing");
        assert_eq!(
            remove_orphans(&tables, "t", ", max_concurrent_deletes => 2").await?,
            orphans
        );
        assert_eq!(files_in(&directory)?, &planted - &orphans);
        // A cutoff of a day ago reaches the file of two days ago.
        assert_eq!(
            remove_orphans(&tables, "t", &format!(", older_than => {}", hours_ago(25)?)).await?,
            BTreeSet::from([two_days.clone()])
        );
        assert!(young.exists());
        assert!(hidden.iter().all(|file| file.exists()));
        assert_eq!(remove_orphans(&tables, "t", "").await?, BTreeSet::new());

        let after = observe(&tables, "t").await?;
        assert_eq!(after.rows, before.rows, "version {version}");
        assert_eq!(after.reachable, before.reachable);
        tables.sql("INSERT INTO t VALUES (6, 'd')").await?;
        assert_eq!(observe(&tables, "t").await?.rows[""], ["4|c", "5|c", "6|d"]);
    }
    Ok(())
}

#[tokio::test]
async fn files_in_partition_directories_with_escaped_names_are_named() -> Result<()> {
    let tables = local().await?;
    tables
        .sql(
            "CREATE TABLE t (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p) \
             TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')",
        )
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, 'a:b'), (2, 'x y'), (3, 'ü/ö'), (4, '50%'), (5, '_under')")
        .await?;
    tables.sql("DELETE FROM t WHERE id = 2").await?;
    check_no_orphans(&tables, "t").await?;
    assert_eq!(observe(&tables, "t").await?.rows[""].len(), 4);
    Ok(())
}

#[tokio::test]
async fn the_location_argument_limits_what_is_listed() -> Result<()> {
    let tables = local().await?;
    let outside = tempfile::tempdir()?;
    let data = outside.path().join("data of t");
    tables
        .sql(&format!(
            "CREATE TABLE t (id BIGINT) USING iceberg TBLPROPERTIES ('write.data.path' = '{}')",
            data.display()
        ))
        .await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    tables.sql("INSERT INTO t VALUES (2)").await?;
    let directory = table_directory(&tables, "t");
    age_all(&directory)?;
    age_all(&data)?;
    let in_metadata = plant(directory.join("metadata/orphan.avro"))?;
    let in_other = plant(directory.join("other/orphan.bin"))?;
    let in_data = plant(data.join("orphan.parquet"))?;
    let not_the_tables = plant(outside.path().join("another table/data.parquet"))?;

    let at = |location: &Path| format!(", location => '{}'", location.display());
    assert_eq!(
        remove_orphans(&tables, "t", &at(&directory.join("metadata"))).await?,
        BTreeSet::from([in_metadata])
    );
    assert!(in_other.exists());
    // The table's data location is outside its directory, and is listed only when asked for.
    assert_eq!(
        remove_orphans(&tables, "t", "").await?,
        BTreeSet::from([in_other])
    );
    assert!(in_data.exists());
    assert_eq!(
        remove_orphans(&tables, "t", &at(&data)).await?,
        BTreeSet::from([in_data])
    );
    // A location that is neither in the table's directory nor in its data location is refused.
    for location in [outside.path(), tables.dir.path(), Path::new("/")] {
        let call = format!(
            "CALL spark_catalog.system.remove_orphan_files(table => 't'{})",
            at(location)
        );
        assert!(tables.sql(&call).await.is_err(), "{call}");
    }
    assert!(not_the_tables.exists());
    assert_eq!(observe(&tables, "t").await?.rows[""], ["1", "2"]);
    Ok(())
}

#[tokio::test]
async fn a_table_whose_gc_is_disabled_keeps_its_orphans() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT) USING iceberg TBLPROPERTIES ('gc.enabled' = 'false')")
        .await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    let orphan = plant(table_directory(&tables, "t").join("data/orphan.parquet"))?;
    for arguments in ["", ", dry_run => true"] {
        let error = remove_orphans(&tables, "t", arguments)
            .await
            .err()
            .ok_or("the orphans were removed")?;
        assert!(error.to_string().contains("GC is disabled"), "{error}");
    }
    assert!(orphan.exists());
    Ok(())
}

#[tokio::test]
async fn metadata_files_that_left_the_metadata_log_are_orphans() -> Result<()> {
    let tables = local().await?;
    tables
        .sql(
            "CREATE TABLE t (id BIGINT) USING iceberg \
             TBLPROPERTIES ('write.metadata.previous-versions-max' = '2')",
        )
        .await?;
    for id in 1..=5 {
        tables.sql(&format!("INSERT INTO t VALUES ({id})")).await?;
    }
    let directory = table_directory(&tables, "t");
    age_all(&directory)?;
    let before = observe(&tables, "t").await?;
    let metadata_files = |files: &BTreeSet<PathBuf>| {
        files
            .iter()
            .filter(|file| is_metadata_file(file))
            .cloned()
            .collect::<BTreeSet<_>>()
    };
    let removed = remove_orphans(&tables, "t", "").await?;
    assert!(!removed.is_empty());
    assert!(removed.iter().all(|file| is_metadata_file(file)));
    let after = observe(&tables, "t").await?;
    // The current version, the two before it and the hint stay.
    assert_eq!(metadata_files(&after.files).len(), 4);
    assert_eq!(&before.files - &after.files, removed);
    assert_eq!(after.rows, before.rows);
    tables.sql("INSERT INTO t VALUES (6)").await?;
    assert_eq!(observe(&tables, "t").await?.rows[""].len(), 6);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn a_file_listed_through_a_link_is_not_removed() -> Result<()> {
    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT) USING iceberg")
        .await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    let directory = table_directory(&tables, "t");
    age_all(&directory)?;
    // The listing follows the link: every data file is listed again under another path.
    std::os::unix::fs::symlink(directory.join("data"), directory.join("alias"))?;
    let outside = tempfile::tempdir()?;
    let kept = plant(outside.path().join("of another table.parquet"))?;
    std::os::unix::fs::symlink(outside.path(), directory.join("linked"))?;
    let before = files_in(&directory.join("data"))?;
    assert_eq!(
        remove_orphans(&tables, "t", ", dry_run => true").await?,
        BTreeSet::new()
    );
    assert_eq!(remove_orphans(&tables, "t", "").await?, BTreeSet::new());
    assert_eq!(files_in(&directory.join("data"))?, before);
    assert!(kept.exists());
    assert_eq!(observe(&tables, "t").await?.rows[""], ["1"]);
    Ok(())
}

/// What a crash between the commit of an expiry and its deletes leaves: the snapshots are
/// gone and their files are not. The directory of the data files refuses deletes here.
#[cfg(unix)]
#[tokio::test]
async fn files_that_an_expiry_could_not_delete_are_orphans() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT) USING iceberg")
        .await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    tables.sql("INSERT OVERWRITE t VALUES (2)").await?;
    tables.sql("INSERT OVERWRITE t VALUES (3)").await?;
    let directory = table_directory(&tables, "t");
    let data = directory.join("data");
    let before = observe(&tables, "t").await?;
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o555))?;
    if std::fs::write(data.join("probe"), b"").is_ok() {
        // Permissions do not bind this user; nothing can be made to fail.
        std::fs::remove_file(data.join("probe"))?;
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o755))?;
        return Ok(());
    }
    let expiry = tables
        .sql(&format!(
            "CALL spark_catalog.system.expire_snapshots(table => 't', \
             older_than => {FAR_FUTURE}, retain_last => 1)"
        ))
        .await;
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o755))?;
    expiry?;

    // The table is whole: its one snapshot reads, and the replaced data files are still there.
    let after = observe(&tables, "t").await?;
    assert_eq!(after.snapshot_ids().len(), 1);
    assert_eq!(after.rows[""], ["3"]);
    let left = after
        .unnamed()
        .into_iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(left.len(), 2);
    assert!(left.iter().all(|file| before.reachable[file] == Kind::Data));
    check_no_orphans(&tables, "t").await?;
    assert_eq!(
        observe(&tables, "t").await?.unnamed(),
        Vec::<&PathBuf>::new()
    );

    // An expiry of a table that is whole leaves nothing behind.
    tables.sql("INSERT OVERWRITE t VALUES (4)").await?;
    let (_, after) = expire(
        &tables,
        "t",
        &format!(", older_than => {FAR_FUTURE}, retain_last => 1"),
    )
    .await?;
    assert_eq!(after.unnamed(), Vec::<&PathBuf>::new());
    Ok(())
}

#[tokio::test]
async fn files_that_a_stopped_write_staged_are_orphans() -> Result<()> {
    /// The files that the call names: a location is `file://` and the file's path as it is.
    async fn removed(tables: &Tables, arguments: &str) -> Result<BTreeSet<PathBuf>> {
        let call =
            format!("CALL spark_catalog.system.remove_orphan_files(table => 't'{arguments})");
        let mut files = BTreeSet::new();
        for batch in &tables.sql(&call).await? {
            let locations = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("the locations are strings")?;
            for row in 0..locations.len() {
                let file = locations.value(row).strip_prefix("file://");
                files.insert(PathBuf::from(file.ok_or("a location is a file: URL")?));
            }
        }
        Ok(files)
    }

    let tables = local().await?;
    tables
        .sql("CREATE TABLE t (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p)")
        .await?;
    tables.sql("INSERT INTO t VALUES (1, 'a')").await?;
    let directory = table_directory(&tables, "t");
    age_all(&directory)?;
    // The local object store writes `<name>#<digits>` and renames it. A server killed in the
    // write leaves the file, which the store then neither lists nor opens.
    let data = plant(directory.join("data/p=a/part-0.parquet#1"))?;
    let metadata = plant(directory.join("metadata/v9.metadata.json#12"))?;
    let young = directory.join("data/p=a/part-1.parquet#1");
    std::fs::write(&young, b"in flight")?;
    let hidden = plant(directory.join("data/_temporary/part-2.parquet#1"))?;
    let planted = files_in(&directory)?;

    assert_eq!(
        removed(&tables, ", dry_run => true").await?,
        BTreeSet::from([data.clone(), metadata.clone()])
    );
    assert_eq!(files_in(&directory)?, planted, "a dry run deletes nothing");
    let location = format!(", location => '{}'", directory.join("data").display());
    assert_eq!(
        removed(&tables, &location).await?,
        BTreeSet::from([data.clone()])
    );
    assert_eq!(
        removed(&tables, "").await?,
        BTreeSet::from([metadata.clone()])
    );
    assert_eq!(
        files_in(&directory)?,
        &planted - &BTreeSet::from([data, metadata])
    );
    assert!(young.exists() && hidden.exists());
    assert_eq!(removed(&tables, "").await?, BTreeSet::new());
    assert_eq!(rows_of(&tables.sql("SELECT id FROM t").await?)?, ["1"]);
    Ok(())
}
