//! Reads of paths where there are no files. The errors are Spark 4.1.1's.

use std::fs;

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn a_read_names_what_exists() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    for directory in ["none", "hidden", "data", "empty"] {
        fs::create_dir(root.join(directory))?;
    }
    fs::write(root.join("hidden/_SUCCESS"), "")?;
    fs::write(root.join("data/a.csv"), "1\n")?;
    fs::write(root.join("empty/a.csv"), "")?;
    let root = root.display().to_string();
    let read = |format: &str, path: &str| format!("SELECT * FROM {format}.`{root}/{path}`");

    for (query, expected) in [
        (read("parquet", "nope"), "PATH_NOT_FOUND"),
        (read("csv", "nope/a.csv"), "PATH_NOT_FOUND"),
        (read("json", "data/*.json"), "PATH_NOT_FOUND"),
        (read("text", "nope"), "PATH_NOT_FOUND"),
        (read("csv", "{nope,none/*}"), "PATH_NOT_FOUND"),
        // A schema does not make up for a mistyped path, and neither do other files.
        (
            format!("SELECT * FROM read_csv('{root}/nope', schema => 'a INT')"),
            "PATH_NOT_FOUND",
        ),
        (
            format!("SELECT * FROM read_csv('{root}/data', '{root}/nope')"),
            "PATH_NOT_FOUND",
        ),
        (
            format!("CREATE TEMPORARY VIEW v USING csv OPTIONS (path '{root}/nope')"),
            "PATH_NOT_FOUND",
        ),
        (
            read("parquet", "none"),
            "Unable to infer schema for Parquet",
        ),
        (read("csv", "hidden"), "Unable to infer schema for CSV"),
        (
            format!("SELECT * FROM read_json('{root}/data', pathGlobFilter => '*.json')"),
            "Unable to infer schema for JSON",
        ),
    ] {
        let error = tables.sql(&query).await.err().map(|e| e.to_string());
        assert!(
            error.as_ref().is_some_and(|error| error.contains(expected)),
            "{query}: {error:?}"
        );
    }

    for (query, expected) in [
        (read("csv", "{nope,data/*}"), &["1"][..]),
        (read("csv", "empty"), &[]),
        (read("text", "none"), &[]),
        (
            format!("SELECT * FROM read_csv('{root}/none', schema => 'a INT')"),
            &[],
        ),
    ] {
        assert_eq!(rows_of(&tables.sql(&query).await?)?, expected, "{query}");
    }

    // A table can be without files.
    tables.create("t", "a INT", "parquet").await?;
    assert!(rows_of(&tables.sql("SELECT * FROM t").await?)?.is_empty());
    let create = format!("CREATE TABLE u (a INT) USING csv LOCATION '{root}/later'");
    tables.sql(&create).await?;
    assert!(rows_of(&tables.sql("SELECT * FROM u").await?)?.is_empty());
    Ok(())
}
