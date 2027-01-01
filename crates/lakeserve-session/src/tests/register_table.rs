//! Iceberg's `register_table`. The expected rows and errors are those of Spark 4.1.1 with Iceberg
//! 1.11.0.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn run(tables: &Tables, statement: &str) -> Result<Vec<String>> {
    let batches = tables
        .sql(statement)
        .await
        .map_err(|error| format!("{statement}: {error}"))?;
    rows_of(&batches)
}

/// The metadata files of the table in `directory`, oldest first.
fn metadata_files(directory: &std::path::Path) -> Result<Vec<String>> {
    let mut files = std::fs::read_dir(directory.join("metadata"))?
        .map(|entry| Ok(entry?.path().to_string_lossy().into_owned()))
        .collect::<std::io::Result<Vec<_>>>()?;
    files.retain(|file| file.ends_with(".metadata.json"));
    files.sort();
    Ok(files)
}

#[test]
fn a_dropped_table_comes_back_under_a_name() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        // It gives the session the cache of metadata that writes need.
        tables.set_text_indexes(false);
        let files = tempfile::tempdir()?;
        let directory = files.path().join("t");
        for statement in [
            &format!(
                "CREATE TABLE t (i INT NOT NULL COMMENT 'key', s STRING) USING iceberg \
                 PARTITIONED BY (bucket(2, i)) LOCATION '{}'",
                directory.display()
            ),
            "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
            "DELETE FROM t WHERE i = 1",
            "DROP TABLE t",
        ] {
            run(&tables, statement).await?;
        }
        let metadata = metadata_files(&directory)?;
        let register = |table: &str, file: &str| {
            format!("CALL system.register_table(table => '{table}', metadata_file => '{file}')")
        };
        let last = metadata.last().ok_or("no metadata")?;
        let output = run(&tables, &register("back", last)).await?;
        let snapshot = run(
            &tables,
            "SELECT snapshot_id FROM back.snapshots ORDER BY committed_at DESC LIMIT 1",
        )
        .await?;
        assert_eq!(output, [format!("{}|1|1", snapshot[0])]);
        assert_eq!(run(&tables, "SELECT * FROM back").await?, ["2|b"]);
        assert_eq!(
            run(&tables, "DESCRIBE back").await?[..2],
            ["i|int|key", "s|string|"]
        );

        // It is a table as any other: writes commit to it, and its history is there.
        run(&tables, "INSERT INTO back VALUES (3, 'c')").await?;
        run(&tables, "UPDATE back SET s = 'u' WHERE i = 2").await?;
        assert_eq!(
            run(&tables, "SELECT * FROM back ORDER BY i").await?,
            ["2|u", "3|c"]
        );
        assert_eq!(
            run(&tables, "SELECT count(*) FROM back.snapshots").await?,
            ["4"]
        );

        for (table, file, expected) in [
            ("back", last.as_str(), "already exists"),
            (
                "x",
                "/no/such.json",
                "/no/such.json is not a valid metadata file",
            ),
            ("x", "such.json", "such.json is not a valid metadata file"),
            ("x", "", "Cannot handle an empty argument metadata_file"),
            (
                "",
                last,
                "Cannot handle an empty identifier for argument table",
            ),
            ("no_such_database.x", last, "no_such_database"),
        ] {
            match run(&tables, &register(table, file)).await {
                Ok(rows) => return Err(format!("{table}, {file}: {rows:?}").into()),
                Err(error) => assert!(error.to_string().contains(expected), "{error}"),
            }
        }
        Ok(())
    })
}
