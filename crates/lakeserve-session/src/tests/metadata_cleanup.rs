//! Statements on a table whose old metadata files are deleted after each commit
//! (`write.metadata.delete-after-commit.enabled`), while other commits land between their
//! planning and their commit: the metadata file a statement started from is gone by then, and
//! the statement retries or conflicts as it would without the clean-up.

mod standalone_create;

use datafusion::prelude::DataFrame;
use lakeserve_plan::config::PlanConfig;

use super::local_drop::local;
use super::tables::{Result, Tables, rows_of};

/// `t (id, p, v)` partitioned by `p`, which keeps one previous metadata file and deletes the
/// rest after each commit, with a few files in partitions 0 and 1.
async fn table(tables: &Tables) -> Result<()> {
    tables
        .sql(
            "CREATE TABLE t (id BIGINT, p INT, v STRING) USING iceberg PARTITIONED BY (p) \
             TBLPROPERTIES ('format-version' = '2', \
             'write.metadata.delete-after-commit.enabled' = 'true', \
             'write.metadata.previous-versions-max' = '1')",
        )
        .await?;
    for start in [0, 100, 200] {
        tables
            .sql(&format!(
                "INSERT INTO t SELECT id, CAST(id % 2 AS INT), 'a' FROM range({start}, {})",
                start + 100
            ))
            .await?;
    }
    Ok(())
}

/// The metadata files of `t`.
fn metadata_files(tables: &Tables) -> Result<Vec<String>> {
    let mut files = std::fs::read_dir(tables.dir.path().join("default/t/metadata"))?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<Result<Vec<_>>>()?;
    files.retain(|name| name.ends_with(".metadata.json"));
    files.sort();
    Ok(files)
}

/// Plans `sql`, then commits appends to partition 2 until none of the metadata files there were
/// when it was planned is left, and runs it.
async fn run_after_cleanup(
    tables: &Tables,
    sql: &str,
) -> Result<std::result::Result<Vec<String>, String>> {
    let planned: DataFrame = tables.dataframe(sql, PlanConfig::default()).await?;
    let before = metadata_files(tables)?;
    for start in [1000, 1100, 1200] {
        tables
            .sql(&format!(
                "INSERT INTO t SELECT id, 2, 'b' FROM range({start}, {})",
                start + 100
            ))
            .await?;
    }
    let after = metadata_files(tables)?;
    assert!(
        before.iter().all(|file| !after.contains(file)),
        "the clean-up deleted the metadata files of the planned state: {before:?}, now {after:?}"
    );
    Ok(match planned.collect().await {
        Ok(batches) => Ok(rows_of(&batches)?),
        Err(error) => Err(error.to_string()),
    })
}

async fn count(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    rows_of(&tables.sql(sql).await?)
}

#[tokio::test]
async fn a_rewrite_whose_base_metadata_was_deleted_commits_over_the_later_appends() -> Result<()> {
    let tables = local().await?;
    table(&tables).await?;
    let outcome = run_after_cleanup(
        &tables,
        "CALL spark_catalog.system.rewrite_data_files(table => 't', options => map('min-input-files', '2'))",
    )
    .await?;
    let rows = outcome.map_err(|error| format!("the rewrite failed: {error}"))?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].starts_with("6|2|"), "{rows:?}");
    assert_eq!(
        count(&tables, "SELECT count(*), count(DISTINCT id) FROM t").await?,
        ["600|600"]
    );
    // The two files it wrote, and the three that the appends added after it was planned.
    assert_eq!(count(&tables, "SELECT count(*) FROM t.files").await?, ["5"]);
    Ok(())
}

/// Fails unless `outcome` is a success or a commit conflict.
fn retried_or_conflicted(outcome: &std::result::Result<Vec<String>, String>) {
    if let Err(error) = outcome {
        assert!(
            !error.contains("No such file") && error.to_lowercase().contains("conflict"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn a_merge_whose_base_metadata_was_deleted_commits_or_conflicts() -> Result<()> {
    let tables = local().await?;
    table(&tables).await?;
    let outcome = run_after_cleanup(
        &tables,
        "MERGE INTO t USING (SELECT id FROM range(0, 300) WHERE id % 3 = 0) s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET v = 'm'",
    )
    .await?;
    retried_or_conflicted(&outcome);
    let updated = if outcome.is_ok() { 100 } else { 0 };
    assert_eq!(
        count(
            &tables,
            "SELECT count(*), count(DISTINCT id), sum(CASE WHEN v = 'm' THEN 1 ELSE 0 END) FROM t"
        )
        .await?,
        [format!("600|600|{updated}")]
    );
    Ok(())
}
