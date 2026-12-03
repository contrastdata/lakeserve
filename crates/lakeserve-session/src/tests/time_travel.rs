//! Reads of an Iceberg table as of a time, with SQL `TIMESTAMP AS OF` and with read options.

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use lakeserve_common::spec;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_plan::resolver::plan::NamedPlan;

use super::tables::{Result, Tables, rows_of};

/// A session with table `t`, written twice: `t` holds 1 and then 1 and 2. Returns the times its
/// two snapshots became current, in milliseconds since the epoch, and their ids, oldest first.
/// These are the snapshot log's times, which time travel looks up, read from the table's
/// `history` rather than taken from the clock.
async fn table_written_twice() -> Result<(Tables, Vec<(i64, i64)>)> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    tables.create("t", "id INT", "iceberg").await?;
    tables.sql("INSERT INTO t VALUES (1)").await?;
    tables.sql("INSERT INTO t VALUES (2)").await?;
    let rows = tables
        .sql(
            "SELECT unix_millis(made_current_at), snapshot_id FROM t.history \
             ORDER BY made_current_at",
        )
        .await?;
    let mut snapshots: Vec<(i64, i64)> = vec![];
    for row in rows_of(&rows)? {
        let (millis, id) = row.split_once('|').ok_or("a snapshot row has two values")?;
        snapshots.push((millis.parse()?, id.parse()?));
    }
    assert_eq!(snapshots.len(), 2);
    assert!(snapshots[0].0 < snapshots[1].0, "{snapshots:?}");
    Ok((tables, snapshots))
}

/// Reads `t` with the DataFrame reader's `options`, as `spark.read.options(...).table("t")`.
async fn read_with_options(tables: &Tables, options: Vec<(&str, String)>) -> Result<Vec<String>> {
    let plan = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Read {
        read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
            name: spec::ObjectName::bare("t"),
            temporal: None,
            sample: None,
            options: options
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect(),
        })),
        is_streaming: false,
    }));
    let resolver = PlanResolver::new(&tables.session, Arc::new(PlanConfig::default()));
    let NamedPlan { plan, .. } = resolver.resolve_named_plan(plan).await?;
    let batches: Vec<RecordBatch> = tables
        .session
        .execute_logical_plan(plan)
        .await?
        .collect()
        .await?;
    let mut rows = rows_of(&batches)?;
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn timestamp_as_of_reads_the_snapshot_current_at_that_time() -> Result<()> {
    let (tables, snapshots) = table_written_twice().await?;
    let (first, _) = snapshots[0];
    let rows = tables
        .sql(&format!(
            "SELECT id FROM t TIMESTAMP AS OF timestamp_millis({first}) ORDER BY id"
        ))
        .await?;
    assert_eq!(rows_of(&rows)?, ["1"]);
    let option = read_with_options(&tables, vec![("timestampAsOf", rfc3339(first)?)]).await?;
    assert_eq!(option, ["1"]);
    Ok(())
}

#[tokio::test]
async fn as_of_timestamp_reads_the_snapshot_current_at_that_millisecond() -> Result<()> {
    let (tables, snapshots) = table_written_twice().await?;
    let (first, first_id) = snapshots[0];
    let (second, _) = snapshots[1];
    assert_eq!(as_of(&tables, first).await?, ["1"]);
    assert_eq!(as_of(&tables, second - 1).await?, ["1"]);
    assert_eq!(as_of(&tables, second).await?, ["1", "2"]);

    // No snapshot is older than the epoch.
    let error = as_of(&tables, 0).await.err().map(|error| error.to_string());
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error
                .contains("Cannot find a snapshot older than 1970-01-01T00:00:00+00:00")),
        "{error:?}"
    );
    let error = read_with_options(
        &tables,
        vec![
            ("as-of-timestamp", second.to_string()),
            ("snapshot-id", first_id.to_string()),
        ],
    )
    .await
    .err()
    .map(|error| error.to_string());
    assert!(
        error.as_deref().is_some_and(|error| error.contains(
            "Cannot set both snapshot-id and as-of-timestamp to select which table snapshot to scan"
        )),
        "{error:?}"
    );
    let error = read_with_options(&tables, vec![("start-snapshot-id", first_id.to_string())])
        .await
        .err()
        .map(|error| error.to_string());
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("start-snapshot-id")),
        "{error:?}"
    );
    Ok(())
}

#[tokio::test]
async fn time_travel_to_a_snapshots_commit_time_reads_that_snapshot() -> Result<()> {
    let (tables, _) = table_written_twice().await?;
    let rows = tables
        .sql("SELECT unix_millis(committed_at) FROM t.snapshots ORDER BY committed_at")
        .await?;
    let committed = rows_of(&rows)?
        .iter()
        .map(|millis| millis.parse::<i64>())
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(committed.len(), 2);
    for (millis, expected) in committed.into_iter().zip([vec!["1"], vec!["1", "2"]]) {
        let rows = tables
            .sql(&format!(
                "SELECT id FROM t TIMESTAMP AS OF timestamp_millis({millis}) ORDER BY id"
            ))
            .await?;
        assert_eq!(rows_of(&rows)?, expected);
        assert_eq!(as_of(&tables, millis).await?, expected);
    }
    Ok(())
}

/// Reads `t` with the `as-of-timestamp` option set to `millis`.
async fn as_of(tables: &Tables, millis: i64) -> Result<Vec<String>> {
    read_with_options(tables, vec![("as-of-timestamp", millis.to_string())]).await
}

/// `millis` as an RFC 3339 time in UTC, which the `timestampAsOf` option reads.
fn rfc3339(millis: i64) -> Result<String> {
    let time = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(millis)
        .ok_or("a commit time is in range")?;
    Ok(time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}
