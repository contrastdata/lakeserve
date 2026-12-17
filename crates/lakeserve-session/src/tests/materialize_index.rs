//! Exercise the public SQL, including the cases where a marker or a declaration alone
//! cannot tell us whether a query can use an index.

use std::path::PathBuf;
use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

async fn table() -> Result<Tables> {
    let tables = Tables::new()?;
    tables.set_text_indexes(true);
    tables
        .create("logs", "id BIGINT, body STRING, team STRING", "iceberg")
        .await?;
    Ok(tables)
}

async fn report(tables: &Tables, sql: &str, columns: &[&str]) -> Result<Vec<String>> {
    report_batches(&tables.sql(sql).await?, columns)
}

fn report_batches(
    batches: &[datafusion::arrow::record_batch::RecordBatch],
    columns: &[&str],
) -> Result<Vec<String>> {
    let mut rows = vec![];
    for batch in batches {
        let indices = columns
            .iter()
            .map(|name| batch.schema().index_of(name))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows.extend(rows_of(&[batch.project(&indices)?])?);
    }
    Ok(rows)
}

const SHOW: &str = "SHOW INDEXES EXTENDED FROM logs";
const VERIFY: &str = "SHOW INDEXES EXTENDED VERIFY ON logs";
const BUILD: &str = "ALTER TABLE logs MATERIALIZE INDEX words";
const FILES: &[&str] = &[
    "index_name",
    "column_name",
    "total_files",
    "indexed_files",
    "missing_files",
    "unknown_files",
];
const WORK: &[&str] = &[
    "selected_files",
    "built_files",
    "reused_files",
    "deferred_files",
    "skipped_files",
];

fn materialized_files(tables: &Tables) -> Result<Vec<PathBuf>> {
    let paths = std::fs::read_dir(
        super::expire_snapshots::table_directory(tables, "logs").join("metadata"),
    )?
    .collect::<std::io::Result<Vec<_>>>()?;
    Ok(paths
        .into_iter()
        .filter(|e| e.file_name().to_string_lossy().starts_with("ls-index-"))
        .map(|e| e.path())
        .collect())
}

async fn snapshots(tables: &Tables) -> Result<Vec<String>> {
    rows_of(
        &tables
            .sql("SELECT snapshot_id, operation FROM logs.snapshots ORDER BY committed_at")
            .await?,
    )
}

#[tokio::test]
async fn coverage_tracks_each_field_through_a_bounded_backfill_and_schema_changes() -> Result<()> {
    let tables = table().await?;
    tables
        .sql("INSERT INTO logs VALUES (1, 'red cat', 'red'), (2, NULL, 'blue')")
        .await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    tables
        .sql("INSERT INTO logs VALUES (3, 'blue cat', 'red')")
        .await?;
    let before = snapshots(&tables).await?;
    assert_eq!(report(&tables, SHOW, FILES).await?, ["words|body|2|1|1|0"]);
    tables
        .sql("CREATE INDEX routing ON logs USING text (team)")
        .await?;
    // A metadata-only declaration cannot inherit the first field's coverage.
    assert_eq!(snapshots(&tables).await?, before);
    assert_eq!(
        report(&tables, SHOW, FILES).await?,
        ["routing|team|2|0|2|0", "words|body|2|1|1|0"]
    );
    tables
        .sql("INSERT INTO logs VALUES (4, 'red 猫', 'blue')")
        .await?;
    let before = snapshots(&tables).await?;
    let dry = "CALL system.materialize_index(table => 'logs', index_name => 'routing', max_files => 1, dry_run => true)";
    assert_eq!(report(&tables, dry, WORK).await?, ["1|0|0|1|0"]);
    let small = "CALL system.materialize_index('logs', 'routing', max_bytes => 1)";
    assert_eq!(report(&tables, small, WORK).await?, ["0|0|0|0|2"]);
    assert_eq!(snapshots(&tables).await?, before);
    assert!(materialized_files(&tables)?.is_empty());
    let first = "ALTER TABLE logs MATERIALIZE INDEX routing WHERE id < 3 LIMIT 1";
    assert_eq!(report(&tables, first, WORK).await?, ["1|1|0|0|0"]);
    assert_eq!(
        report(&tables, SHOW, FILES).await?,
        ["routing|team|3|2|1|0", "words|body|3|3|0|0"]
    );
    assert_eq!(
        report(
            &tables,
            "ALTER TABLE logs MATERIALIZE INDEX routing LIMIT 1",
            WORK
        )
        .await?,
        ["1|1|0|0|0"]
    );
    let complete = ["routing|team|3|3|0|0", "words|body|3|3|0|0"];
    assert_eq!(report(&tables, SHOW, FILES).await?, complete);
    assert_eq!(report(&tables, VERIFY, FILES).await?, complete);
    let after = snapshots(&tables).await?;
    assert_eq!(after.len(), before.len() + 2);
    assert_eq!(materialized_files(&tables)?.len(), 2);
    assert_eq!(report(&tables, BUILD, WORK).await?, ["0|0|0|0|0"]);
    assert_eq!(snapshots(&tables).await?, after);
    tables
        .sql("ALTER TABLE logs RENAME COLUMN body TO message")
        .await?;
    tables.sql("DROP INDEX routing ON logs").await?;
    assert_eq!(
        report(&tables, SHOW, FILES).await?,
        ["words|message|3|3|0|0"]
    );
    assert_eq!(
        rows_of(&tables.sql("SHOW INDEXES FROM logs").await?)?,
        ["words|text|message"]
    );
    assert_eq!(rows_of(&tables.sql("SELECT id FROM logs WHERE has_phrase(message, 'red cat') OR has_token(message, '猫') ORDER BY id").await?)?, ["1","4"]);
    Ok(())
}

#[tokio::test]
async fn a_lost_companion_falls_back_and_can_be_repaired_without_reusing_its_cache_key()
-> Result<()> {
    let tables = table().await?;
    tables
        .sql("INSERT INTO logs VALUES (1, 'ok', 'x'), (2, 'disk-full', NULL), (3, 'ok', 'x')")
        .await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    assert_eq!(report(&tables, BUILD, WORK).await?, ["1|1|0|0|0"]);
    let query = "SELECT id FROM logs WHERE has_token(body, 'disk')";
    let plan = tables
        .dataframe(query, PlanConfig::default())
        .await?
        .create_physical_plan()
        .await?;
    let rows =
        datafusion::physical_plan::collect(Arc::clone(&plan), tables.session.task_ctx()).await?;
    assert_eq!(rows_of(&rows)?, ["2"]);
    let mut hits = 0;
    plan.apply(|node| {
        if let Some(metrics) = node.metrics()
            && let Some(count) = metrics.sum_by_name("equality_index_candidate_rows")
        {
            hits += count.as_usize();
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(hits, 1);
    let mut old = materialized_files(&tables)?.pop().ok_or("missing index")?;
    for missing in [true, false] {
        if missing {
            std::fs::remove_file(&old)?;
        } else {
            std::fs::write(&old, b"damaged")?;
        }
        let fields = &["indexed_files", "unreadable_files"];
        assert_eq!(report(&tables, SHOW, fields).await?, ["1|"]);
        assert_eq!(report(&tables, VERIFY, fields).await?, ["0|1"]);
        tables.set_text_indexes(true);
        assert_eq!(rows_of(&tables.sql(query).await?)?, ["2"]);
        let repair = "CALL system.materialize_index('logs', 'words', verify => true)";
        assert_eq!(report(&tables, repair, WORK).await?, ["1|1|0|0|0"]);
        assert_eq!(report(&tables, VERIFY, fields).await?, ["1|0"]);
        assert_eq!(rows_of(&tables.sql(query).await?)?, ["2"]);
        old = materialized_files(&tables)?
            .into_iter()
            .find(|path| path != &old)
            .ok_or("missing replacement")?;
    }
    Ok(())
}

#[tokio::test]
async fn materialization_checks_the_setting_limits_and_definition_at_execution() -> Result<()> {
    let tables = table().await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    assert_eq!(report(&tables, SHOW, FILES).await?, ["words|body|0|0|0|0"]);
    assert_eq!(report(&tables, BUILD, WORK).await?, ["0|0|0|0|0"]);
    assert!(snapshots(&tables).await?.is_empty());
    for bad in [
        "ALTER TABLE logs MATERIALIZE INDEX other",
        "ALTER TABLE logs MATERIALIZE INDEX words LIMIT 0",
        "ALTER TABLE logs MATERIALIZE INDEX words WHERE length(body) > 12",
        "CALL system.materialize_index('logs', 'words', max_files => 1025)",
        "CALL system.materialize_index('logs', 'words', max_bytes => 0)",
    ] {
        assert!(tables.sql(bad).await.is_err(), "{bad}");
    }
    tables.set_text_indexes(false);
    tables
        .sql("INSERT INTO logs VALUES (1, 'hello', 'a')")
        .await?;
    assert_eq!(
        report(&tables, SHOW, &["enabled", "indexed_files"]).await?,
        ["false|0"]
    );
    for sql in [BUILD, VERIFY] {
        let Err(error) = tables.sql(sql).await else {
            return Err(format!("{sql} should require opt-in").into());
        };
        assert!(
            error.to_string().contains("iceberg.text_indexes = true"),
            "{error}"
        );
    }
    tables.set_text_indexes(true);
    let stale = tables.dataframe(BUILD, PlanConfig::default()).await?;
    tables.sql("DROP INDEX words ON logs").await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (team)")
        .await?;
    assert!(stale.collect().await.is_err());
    assert!(materialized_files(&tables)?.is_empty());
    assert_eq!(report(&tables, SHOW, FILES).await?, ["words|team|1|0|1|0"]);
    Ok(())
}

#[tokio::test]
async fn snapshots_own_their_immutable_companions_even_after_a_drop() -> Result<()> {
    use std::time::UNIX_EPOCH;

    let tables = super::local_drop::local().await?;
    tables.set_text_indexes(true);
    tables
        .sql("CREATE TABLE logs (id BIGINT, body STRING, team STRING) USING iceberg")
        .await?;
    tables.sql("INSERT INTO logs VALUES (-42, 'first', 'yellow'), (42, 'second', NULL), (NULL, 'third', 'red')").await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    let first = report(&tables, BUILD, &["snapshot_id"])
        .await?
        .pop()
        .ok_or("missing snapshot")?;
    let original = materialized_files(&tables)?.pop().ok_or("missing index")?;
    tables
        .sql("CREATE INDEX by_id ON logs USING text (id)")
        .await?;
    let second = report(
        &tables,
        "ALTER TABLE logs MATERIALIZE INDEX by_id",
        &["snapshot_id"],
    )
    .await?
    .pop()
    .ok_or("missing snapshot")?;
    let next = materialized_files(&tables)?
        .into_iter()
        .find(|path| path != &original)
        .ok_or("missing new index")?;
    assert_eq!(
        rows_of(&tables.sql("SELECT body FROM logs WHERE id = -42").await?)?,
        ["first"]
    );
    let epoch = |file: &PathBuf| std::fs::File::open(file)?.set_modified(UNIX_EPOCH);
    epoch(&original)?;
    epoch(&next)?;
    let orphan = next.with_file_name("ls-index-abandoned.puffin");
    std::fs::write(&orphan, b"orphan")?;
    epoch(&orphan)?;
    tables
        .sql(&format!(
            "CALL system.rollback_to_snapshot('logs', {first})"
        ))
        .await?;
    assert_eq!(
        report(&tables, VERIFY, FILES).await?,
        ["by_id|id|1|0|1|0", "words|body|1|1|0|0"]
    );
    tables.sql("DROP INDEX words ON logs").await?;
    tables.set_text_indexes(false);
    tables
        .sql("CALL system.remove_orphan_files('logs', dry_run => false)")
        .await?;
    assert!(!orphan.exists());
    assert!(original.exists() && next.exists());
    tables
        .sql(&format!(
            "CALL system.expire_snapshots(table => 'logs', snapshot_ids => array({second}))"
        ))
        .await?;
    assert!(original.exists());
    assert!(!next.exists());
    tables.sql("DROP TABLE logs PURGE").await?;
    assert!(!original.exists());
    Ok(())
}

#[tokio::test]
async fn a_changed_snapshot_or_a_reused_column_name_cannot_mislabel_rows() -> Result<()> {
    let tables = table().await?;
    tables
        .sql("INSERT INTO logs VALUES (1, 'old', 'x')")
        .await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    // An append between planning and execution is routine on an ingesting table.
    let planned = tables.dataframe(BUILD, PlanConfig::default()).await?;
    tables
        .sql("INSERT INTO logs VALUES (2, 'current', 'y')")
        .await?;
    let work = planned.collect().await?;
    assert_eq!(report_batches(&work, WORK)?, ["1|1|0|0|0"]);
    assert_eq!(report(&tables, SHOW, FILES).await?, ["words|body|2|2|0|0"]);
    tables.sql("ALTER TABLE logs DROP COLUMN body").await?;
    tables
        .sql("ALTER TABLE logs ADD COLUMN body STRING")
        .await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    // The old files hold another field under the reused name. Iceberg reads the new
    // field as null there, and so does the index: neither file can match.
    assert_eq!(report(&tables, SHOW, FILES).await?, ["words|body|2|0|2|0"]);
    assert_eq!(report(&tables, BUILD, WORK).await?, ["2|2|0|0|0"]);
    assert_eq!(
        report(&tables, VERIFY, FILES).await?,
        ["words|body|2|2|0|0"]
    );
    tables
        .sql("INSERT INTO logs VALUES (3, 'y', 'old again')")
        .await?;
    assert_eq!(
        rows_of(
            &tables
                .sql("SELECT id FROM logs WHERE has_token(body, 'old')")
                .await?
        )?,
        ["3"]
    );
    assert_eq!(
        rows_of(
            &tables
                .sql("SELECT count(*) FROM logs WHERE body IS NULL")
                .await?
        )?,
        ["2"]
    );
    Ok(())
}

#[tokio::test]
async fn materializing_while_appends_merge_its_manifests_keeps_every_receipt() -> Result<()> {
    let tables = table().await?;
    // Every append merges the existing manifests into one.
    tables
        .sql("ALTER TABLE logs SET TBLPROPERTIES ('commit.manifest.min-count-to-merge' = '2')")
        .await?;
    for id in 0..12 {
        tables
            .sql(&format!(
                "INSERT INTO logs VALUES ({id}, 'old row {id}', 'team{}')",
                id % 3
            ))
            .await?;
    }
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    let appends = async {
        for id in 100..112 {
            tables
                .sql(&format!(
                    "INSERT INTO logs VALUES ({id}, 'new row {id}', 'team{}')",
                    id % 3
                ))
                .await?;
            tokio::task::yield_now().await;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (built, appended) = tokio::join!(report(&tables, BUILD, WORK), appends);
    appended?;
    assert_eq!(built?, ["12|12|0|0|0"]);
    // Whether an append merged the batch's manifest first depends on timing. Either way
    // every receipt must land on its file exactly once.
    let rebased = rows_of(
        &tables
            .sql(
                "SELECT coalesce(summary['lakeserve.materialized-index-rebased-manifests'], '0') \
                 FROM logs.snapshots WHERE operation = 'replace'",
            )
            .await?,
    )?;
    eprintln!("manifests rebased by MATERIALIZE INDEX: {rebased:?}");
    assert_eq!(
        report(&tables, VERIFY, FILES).await?,
        ["words|body|24|24|0|0"]
    );
    assert_eq!(
        rows_of(
            &tables
                .sql("SELECT count(*) FROM logs WHERE has_token(body, 'old')")
                .await?
        )?,
        ["12"]
    );
    assert_eq!(
        rows_of(
            &tables
                .sql("SELECT id FROM logs WHERE has_token(body, '7') OR has_token(body, '107') ORDER BY id")
                .await?
        )?,
        ["7", "107"]
    );
    Ok(())
}

#[tokio::test]
async fn storage_reads_follow_the_projected_columns_and_each_companion_is_checked_once()
-> Result<()> {
    use lakeserve_storage::{CountingObjectStore, ObjectStoreCounters};
    use object_store::memory::InMemory;

    let tables = Tables::new()?;
    tables.set_text_indexes(true);
    let counters = Arc::new(ObjectStoreCounters::default());
    let store = CountingObjectStore::new(Arc::new(InMemory::new()), Arc::clone(&counters));
    tables
        .session
        .runtime_env()
        .register_object_store(&url::Url::parse("s3://fixture")?, Arc::new(store));
    tables.sql("CREATE TABLE logs (id BIGINT, body STRING, team STRING, extra STRING) USING iceberg LOCATION 's3://fixture/logs'").await?;
    // Two physical files. The unindexed column accounts for nearly all their bytes.
    for _ in 0..2 {
        tables.sql("INSERT INTO logs SELECT id, 'alpha', 'blue', sha2(CAST(id AS STRING), 256) FROM range(0, 8192, 1, 1)").await?;
    }
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    tables
        .sql("CREATE INDEX teams ON logs USING text (team)")
        .await?;

    let before = counters.snapshot();
    let summary = report(&tables, BUILD, &["selected_bytes", "built_files"]).await?;
    let (size, built) = summary[0].split_once('|').ok_or("missing build totals")?;
    let after = counters.snapshot();
    assert_eq!(built, "2");
    assert!(after.get_bytes - before.get_bytes < size.parse::<u64>()? / 4);

    // Warm just the manifests. Rechecking metadata should issue no additional
    // object requests beyond those needed to resolve the table itself.
    tables.sql(SHOW).await?;
    let before = counters.snapshot();
    let rows = report(&tables, SHOW, FILES).await?;
    assert_eq!(rows, ["teams|team|2|2|0|0", "words|body|2|2|0|0"]);
    let cheap = counters.snapshot();
    assert_eq!(report(&tables, VERIFY, FILES).await?, rows);
    let checked = counters.snapshot();
    assert_eq!(
        checked.get_requests - cheap.get_requests,
        cheap.get_requests - before.get_requests + 2
    );
    assert_eq!(checked.write_requests, before.write_requests);
    assert_eq!(
        checked.head_requests - cheap.head_requests,
        cheap.head_requests - before.head_requests
    );
    assert_eq!(report(&tables, BUILD, WORK).await?, ["0|0|0|0|0"]);
    let noop = counters.snapshot();
    assert_eq!(noop.write_requests, checked.write_requests);
    assert!(
        noop.get_requests - checked.get_requests <= 2 * (cheap.get_requests - before.get_requests)
    );
    Ok(())
}

#[tokio::test]
async fn a_legacy_companion_can_be_adopted_once_without_opening_parquet() -> Result<()> {
    use super::expire_snapshots::{files_in, table_directory};

    let tables = table().await?;
    tables
        .sql("CREATE INDEX words ON logs USING text (body)")
        .await?;
    tables
        .sql("CREATE INDEX teams ON logs USING text (team)")
        .await?;
    tables
        .sql("INSERT INTO logs VALUES (1, 'old data', 'yellow')")
        .await?;

    // Simulate a manifest from before receipts. Rename just the optional Avro
    // header key, keeping the rest of the encoded file and its length intact.
    let directory = table_directory(&tables, "logs");
    let header = b"lakeserve.text-index.v1";
    let mut changed = 0;
    for path in files_in(&directory.join("metadata"))? {
        if path.extension().is_some_and(|ext| ext == "avro") {
            let mut bytes = std::fs::read(&path)?;
            if let Some(i) = bytes.windows(header.len()).position(|w| w == header) {
                bytes[i + header.len() - 1] = b'0';
                std::fs::write(path, bytes)?;
                changed += 1;
            }
        }
    }
    assert_eq!(changed, 1);
    tables.set_text_indexes(true);
    let data = files_in(&directory.join("data"))?;
    let parquet = data
        .iter()
        .find(|p| p.extension().is_some_and(|ext| ext == "parquet"))
        .ok_or("missing data file")?;
    let hidden = parquet.with_extension("hidden");
    std::fs::rename(parquet, &hidden)?;

    let unknown = ["teams|team|1|0|0|1", "words|body|1|0|0|1"];
    let covered = ["teams|team|1|1|0|0", "words|body|1|1|0|0"];
    assert_eq!(report(&tables, SHOW, FILES).await?, unknown);
    assert_eq!(report(&tables, VERIFY, FILES).await?, covered);
    assert_eq!(report(&tables, SHOW, FILES).await?, unknown);
    assert_eq!(report(&tables, BUILD, WORK).await?, ["1|0|1|0|0"]);
    assert_eq!(report(&tables, SHOW, FILES).await?, covered);
    assert_eq!(report(&tables, BUILD, WORK).await?, ["0|0|0|0|0"]);
    assert!(materialized_files(&tables)?.is_empty());
    std::fs::rename(hidden, parquet)?;
    assert_eq!(files_in(&directory.join("data"))?, data);
    let hits = "SELECT id FROM logs WHERE has_token(body, 'old') AND team = 'yellow'";
    assert_eq!(rows_of(&tables.sql(hits).await?)?, ["1"]);
    Ok(())
}
