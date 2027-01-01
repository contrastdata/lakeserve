//! Iceberg tables whose files are spread over hashed directories, by
//! `write.object-storage.enabled`.

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// A session whose tables can have a location.
fn with_locations() -> Result<Tables> {
    let tables = Tables::new()?;
    tables.set_text_indexes(false);
    Ok(tables)
}

/// The path of every data and delete file, below `directory`.
async fn files(tables: &Tables, directory: &str) -> Result<Vec<String>> {
    let mut files = Vec::new();
    for table in ["files", "delete_files"] {
        files.extend(
            rows_of(
                &tables
                    .sql(&format!("SELECT file_path FROM t.{table}"))
                    .await?,
            )?
            .into_iter()
            .map(|path| match path.split_once(directory) {
                Some((_, path)) => Ok(path.to_string()),
                None => Err(format!("{path} is outside {directory}")),
            })
            .collect::<std::result::Result<Vec<_>, _>>()?,
        );
    }
    files.sort_unstable();
    files.dedup();
    Ok(files)
}

/// What follows the four directories of a hash in `path`.
fn after_hash(path: &str) -> Result<&str> {
    let mut rest = path;
    for digits in [4, 4, 4, 8] {
        let (directory, tail) = rest.split_once('/').ok_or("too few directories")?;
        if directory.len() != digits || directory.bytes().any(|c| !matches!(c, b'0' | b'1')) {
            return Err(format!("no hash in {path}").into());
        }
        rest = tail;
    }
    Ok(rest)
}

#[test]
fn files_are_written_below_hashed_directories_and_read_back() -> Result<()> {
    on_server_stack(|| async {
        for version in [2, 3] {
            // Partition directories follow the hash unless the table says otherwise, after the
            // table's name where the data location is not its own.
            for (own_location, partitioned_paths) in [(true, true), (true, false), (false, true)] {
                let tables = with_locations()?;
                let location = tables.dir.path().join("my db/t 1");
                let shared = tables.dir.path().join("shared");
                let data_path = match own_location {
                    true => String::new(),
                    false => format!(", 'write.data.path' = '{}'", shared.display()),
                };
                tables
                    .sql(&format!(
                        "CREATE TABLE t (i INT, p STRING) USING iceberg PARTITIONED BY (p) \
                         LOCATION '{}' TBLPROPERTIES ('format-version' = '{version}', \
                         'write.delete.mode' = 'merge-on-read', \
                         'write.object-storage.enabled' = 'true', \
                         'write.object-storage.partitioned-paths' = '{partitioned_paths}'\
                         {data_path})",
                        location.display()
                    ))
                    .await?;
                tables
                    .sql("INSERT INTO t SELECT id, if(id % 2 = 0, 'a b/c', NULL) FROM range(20)")
                    .await?;
                tables.sql("DELETE FROM t WHERE i IN (3, 4)").await?;

                let files =
                    files(&tables, if own_location { "/data/" } else { "/shared/" }).await?;
                let mut partitions = Vec::new();
                for file in &files {
                    let rest = after_hash(file)?;
                    if rest.ends_with(".parquet") && !rest.contains("delete-") {
                        partitions.push(rest.rsplit_once('/').map_or("", |(parent, _)| parent));
                    }
                }
                partitions.sort_unstable();
                let expected = match (own_location, partitioned_paths) {
                    (true, true) => ["p=a+b%2Fc", "p=null"],
                    (true, false) => ["", ""],
                    (false, _) => ["my_20db/t_201/p=a+b%2Fc", "my_20db/t_201/p=null"],
                };
                assert_eq!(partitions, expected, "{files:?}");
                assert!(
                    files.len() > partitions.len(),
                    "no delete file in {files:?}"
                );

                let read = "SELECT count(*), sum(i) FROM t WHERE p";
                let of_partition = rows_of(&tables.sql(&format!("{read} = 'a b/c'")).await?)?;
                assert_eq!(of_partition, ["9|86"]);
                let of_null = rows_of(&tables.sql(&format!("{read} IS NULL")).await?)?;
                assert_eq!(of_null, ["9|97"]);
            }
        }
        Ok(())
    })
}

#[test]
fn a_later_setting_applies_to_new_files() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_locations()?;
        let location = tables.dir.path().join("t");
        tables
            .sql(&format!(
                "CREATE TABLE t (i INT) USING iceberg LOCATION '{}'",
                location.display()
            ))
            .await?;
        tables.sql("INSERT INTO t VALUES (1)").await?;
        tables
            .sql("ALTER TABLE t SET TBLPROPERTIES ('write.object-storage.enabled' = 'true')")
            .await?;
        tables.sql("INSERT INTO t VALUES (2)").await?;
        let files = files(&tables, "/data/").await?;
        let hashed = files.iter().filter(|file| after_hash(file).is_ok()).count();
        assert_eq!((files.len(), hashed), (2, 1), "{files:?}");
        assert_eq!(rows_of(&tables.sql("SELECT sum(i) FROM t").await?)?, ["3"]);

        tables
            .sql("ALTER TABLE t SET TBLPROPERTIES ('write.object-storage.path' = 'file:/x')")
            .await?;
        let Err(error) = tables.sql("INSERT INTO t VALUES (3)").await else {
            return Err("a write with the removed property succeeded".into());
        };
        let expected = "use 'write.data.path' instead";
        assert!(error.to_string().contains(expected), "{error}");
        Ok(())
    })
}
