//! The distinct combinations of groups of columns that Iceberg statistics count keep through the
//! writes and computations of a table's statistics, and planning estimates with them.

use std::sync::Arc;

use datafusion::common::stats::Precision;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_iceberg::spec::TableMetadata;

use super::local_drop::local;
use super::statistics_on_write::{estimated_rows, metadata};
use super::tables::{Result, Tables, rows_of};

/// The groups of columns, as `fields:ndv`, that the statistics of the current snapshot, or of
/// its nearest ancestor with statistics, count, and the snapshot they are of.
fn groups(metadata: &TableMetadata) -> Option<(String, i64)> {
    let mut id = metadata.current_snapshot_id;
    while let Some(snapshot_id) = id {
        if let Some(file) = metadata
            .statistics
            .iter()
            .find(|file| file.snapshot_id == snapshot_id)
        {
            let listed = file
                .blob_metadata
                .iter()
                .find_map(|blob| blob.properties.get("lakeserve.column-groups"))
                .cloned()
                .unwrap_or_default();
            return Some((listed, snapshot_id));
        }
        id = metadata
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id() == snapshot_id)?
            .parent_snapshot_id();
    }
    None
}

fn current(metadata: &TableMetadata) -> Result<i64> {
    Ok(metadata.current_snapshot_id.ok_or("no snapshot")?)
}

/// A session with a metadata cache of `options`, and table `t` of 1000 rows whose columns `a`
/// and `b` hold 100 combinations (`b` is `a % 50`), and `c` 10 values.
async fn tables(options: IcebergMetadataCacheOptions) -> Result<Tables> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(&options)));
    tables
        .create("t", "a BIGINT, b BIGINT, c BIGINT", "iceberg")
        .await?;
    tables
        .sql("INSERT INTO t SELECT id % 100, id % 50, id % 10 FROM range(1000)")
        .await?;
    Ok(tables)
}

const GROUP_BY_A_B: &str = "SELECT a, b FROM t GROUP BY a, b";

async fn compute_groups(tables: &Tables, groups: &str) -> Result<()> {
    tables
        .sql(&format!(
            "CALL spark_catalog.system.compute_table_stats(table => 't', column_groups => array({groups}))"
        ))
        .await?;
    Ok(())
}

#[tokio::test]
async fn an_append_planned_before_a_group_was_adopted_marks_its_missing_rows() -> Result<()> {
    let tables = tables(IcebergMetadataCacheOptions::default()).await?;
    let append = tables
        .dataframe("INSERT INTO t VALUES (500, 500, 500)", Default::default())
        .await?
        .create_physical_plan()
        .await?;
    compute_groups(&tables, "'a,b'").await?;
    datafusion::physical_plan::collect(append, tables.session.task_ctx()).await?;
    let meta = metadata(&tables, "t")?;
    let id = current(&meta)?;
    assert_eq!(groups(&meta), Some(("1,2:100".into(), id)));
    let file = meta
        .statistics
        .iter()
        .find(|file| file.snapshot_id == id)
        .ok_or("no statistics")?;
    assert!(file.blob_metadata.iter().any(|b| {
        b.properties
            .get("lakeserve.unreflected-rows")
            .is_some_and(|n| n == "1")
    }));
    tables
        .sql("ALTER TABLE t SET TBLPROPERTIES ('lakeserve.maintenance.enabled'='true')")
        .await?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(
            lakeserve_iceberg::catalog_tables::MaintenanceTarget(
                meta.table_uuid.ok_or("no table UUID")?,
            ),
        ));
    tables
        .sql("CALL spark_catalog.system.compute_table_stats(table => 't')")
        .await?;
    assert_eq!(
        groups(&metadata(&tables, "t")?),
        Some(("1,2:101".into(), id))
    );
    Ok(())
}

#[tokio::test]
async fn column_groups_follow_the_writes_of_a_table() -> Result<()> {
    let tables = tables(IcebergMetadataCacheOptions::default()).await?;
    // Columns taken as independent: 100 * 50 combinations, at most the 1000 rows.
    assert_eq!(
        estimated_rows(&tables, GROUP_BY_A_B).await?,
        Precision::Inexact(1000)
    );
    compute_groups(&tables, "'a,b'").await?;
    let computed = metadata(&tables, "t")?;
    assert_eq!(
        groups(&computed),
        Some(("1,2:100".to_string(), current(&computed)?))
    );
    // The statistics metadata table names them by their columns.
    assert_eq!(
        listed_in_sql(&tables).await?.last(),
        Some(&("a,b:100".to_string(), true))
    );
    assert_eq!(
        estimated_rows(&tables, GROUP_BY_A_B).await?,
        Precision::Inexact(100)
    );

    // An append merges the combinations of its rows into the group's: 100 more.
    tables
        .sql("INSERT INTO t SELECT id % 200, id % 50, id % 10 FROM range(1000, 1500)")
        .await?;
    let appended = metadata(&tables, "t")?;
    assert_eq!(
        groups(&appended),
        Some(("1,2:200".to_string(), current(&appended)?))
    );
    assert_eq!(
        estimated_rows(&tables, GROUP_BY_A_B).await?,
        Precision::Inexact(200)
    );

    // A delete keeps the statistics of its parent, groups too.
    tables.sql("DELETE FROM t WHERE a = 0").await?;
    let deleted = metadata(&tables, "t")?;
    assert_ne!(current(&deleted)?, current(&appended)?);
    assert_eq!(
        groups(&deleted),
        Some(("1,2:200".to_string(), current(&appended)?))
    );

    // An overwrite counts the groups of the rows it writes.
    tables
        .sql("INSERT OVERWRITE t SELECT id % 30, id % 10, id % 10 FROM range(300)")
        .await?;
    let overwritten = metadata(&tables, "t")?;
    assert_eq!(
        groups(&overwritten),
        Some(("1,2:30".to_string(), current(&overwritten)?))
    );

    // An empty array removes the groups.
    compute_groups(&tables, "").await?;
    assert_eq!(
        groups(&metadata(&tables, "t")?),
        Some((String::new(), current(&overwritten)?))
    );
    // Every file is listed with its own groups, in no particular order; the current one, the
    // only one current, with none.
    let listed = listed_in_sql(&tables).await?;
    let current = listed
        .iter()
        .filter(|(_, current)| *current)
        .collect::<Vec<_>>();
    assert_eq!(current, vec![&(String::new(), true)]);
    assert!(listed.contains(&("a,b:200".to_string(), false)));
    Ok(())
}

/// The groups, as `columns:count`, and `current` of each row of the `statistics` metadata table
/// of `t`.
async fn listed_in_sql(tables: &Tables) -> Result<Vec<(String, bool)>> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::Int64Type;

    let batches = tables
        .sql("SELECT column_groups, current FROM t.statistics")
        .await?;
    let mut listed = vec![];
    for batch in batches {
        let groups = batch.column(0).as_map();
        let current = batch.column(1).as_boolean();
        for row in 0..batch.num_rows() {
            let entries = groups.value(row);
            let names = entries.column(0).as_string::<i32>();
            let counts = entries.column(1).as_primitive::<Int64Type>();
            let row_groups = (0..entries.len())
                .map(|entry| format!("{}:{}", names.value(entry), counts.value(entry)))
                .collect::<Vec<_>>();
            listed.push((row_groups.join(";"), current.value(row)));
        }
    }
    Ok(listed)
}

/// The groups that the current statistics list, sorted.
fn sorted_groups(metadata: &TableMetadata) -> Result<Vec<String>> {
    let (listed, _) = groups(metadata).ok_or("no statistics")?;
    let mut listed = listed
        .split(';')
        .filter(|group| !group.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    listed.sort();
    Ok(listed)
}

#[tokio::test]
async fn analyze_of_some_columns_keeps_the_groups_of_the_others() -> Result<()> {
    let tables = tables(IcebergMetadataCacheOptions::default()).await?;
    compute_groups(&tables, "'a,b', 'b,c'").await?;
    assert_eq!(
        sorted_groups(&metadata(&tables, "t")?)?,
        vec!["1,2:100", "2,3:50"]
    );
    // The rows left hold 80 combinations of (a, b) and 40 of (b, c).
    tables.sql("DELETE FROM t WHERE b < 10").await?;
    // (a, b), all of whose columns are computed, is counted again of the rows left; (b, c), of
    // which only b is, keeps its count.
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR COLUMNS a, b")
        .await?;
    let analyzed = metadata(&tables, "t")?;
    assert_eq!(
        groups(&analyzed).map(|(_, id)| id),
        Some(current(&analyzed)?)
    );
    assert_eq!(sorted_groups(&analyzed)?, vec!["1,2:80", "2,3:50"]);
    // The rows left hold 70 combinations of (a, b). A computation of c, none of whose columns
    // (a, b) has, keeps its count, and so of (b, c).
    tables.sql("DELETE FROM t WHERE a >= 90").await?;
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR COLUMNS c")
        .await?;
    let analyzed = metadata(&tables, "t")?;
    assert_eq!(
        groups(&analyzed).map(|(_, id)| id),
        Some(current(&analyzed)?)
    );
    assert_eq!(sorted_groups(&analyzed)?, vec!["1,2:80", "2,3:50"]);
    // A computation of all columns counts both of the rows left.
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS")
        .await?;
    assert_eq!(
        sorted_groups(&metadata(&tables, "t")?)?,
        vec!["1,2:70", "2,3:40"]
    );
    Ok(())
}

const JOIN_ON_A_B: &str = "SELECT x.c FROM t x JOIN t y ON x.a = y.a AND x.b = y.b";

fn rows(precision: Precision<usize>) -> Result<usize> {
    Ok(*precision.get_value().ok_or("no estimate")?)
}

#[tokio::test]
async fn joins_on_a_counted_group_estimate_with_its_count() -> Result<()> {
    let tables = tables(IcebergMetadataCacheOptions::default()).await?;
    // Taken as independent, a and b would hold 100 * 50 combinations: a join on both looks more
    // selective than it is.
    let independent = rows(estimated_rows(&tables, JOIN_ON_A_B).await?)?;
    compute_groups(&tables, "'a,b'").await?;
    let grouped = rows(estimated_rows(&tables, JOIN_ON_A_B).await?)?;
    assert!(
        grouped > independent,
        "{grouped} rows with the group, {independent} without"
    );
    // Each of the 100 combinations has 10 rows on each side.
    assert_eq!(grouped, 10_000);
    let count = tables
        .sql("SELECT count(*) FROM t x JOIN t y ON x.a = y.a AND x.b = y.b")
        .await?;
    let count = count[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .ok_or("count is not a BIGINT")?
        .value(0);
    assert_eq!(count, 10_000);
    Ok(())
}

mod options {
    use datafusion::common::{config_namespace, extensions_options};
    use datafusion::config::ConfigExtension;

    config_namespace! {
        pub struct TestOptimizer {
            pub column_group_statistics: bool, default = true
            pub log_wanted_column_groups: bool, default = false
        }
    }

    extensions_options! {
        /// The options of `lakeserve.optimizer` that Iceberg scans read, which a session of this
        /// crate does not register.
        pub struct TestLakeserve {
            pub optimizer: TestOptimizer, default = TestOptimizer::default()
        }
    }

    impl ConfigExtension for TestLakeserve {
        const PREFIX: &'static str = "lakeserve";
    }
}

/// Sets `lakeserve.optimizer.column_group_statistics` of the session.
fn use_column_groups(tables: &Tables, value: bool) -> Result<()> {
    let state = tables.session.state_ref();
    let mut state = state.write();
    let config = state.config_mut().options_mut();
    if config.extensions.get::<options::TestLakeserve>().is_none() {
        config.extensions.insert(options::TestLakeserve::default());
    }
    config.set(
        "lakeserve.optimizer.column_group_statistics",
        &value.to_string(),
    )?;
    Ok(())
}

#[tokio::test]
async fn estimates_without_column_group_statistics_are_those_of_a_table_without_groups()
-> Result<()> {
    let tables = tables(IcebergMetadataCacheOptions::default()).await?;
    // u is t without groups.
    tables
        .create("u", "a BIGINT, b BIGINT, c BIGINT", "iceberg")
        .await?;
    tables
        .sql("INSERT INTO u SELECT id % 100, id % 50, id % 10 FROM range(1000)")
        .await?;
    compute_groups(&tables, "'a,b'").await?;
    tables
        .sql(
            "CALL spark_catalog.system.compute_table_stats(table => 'u', column_groups => array())",
        )
        .await?;
    let on = |table: &str| {
        [
            format!("SELECT x.c FROM {table} x JOIN {table} y ON x.a = y.a AND x.b = y.b"),
            format!("SELECT a, b FROM {table} GROUP BY a, b"),
        ]
    };
    let mut with_groups = vec![];
    let mut without = vec![];
    for (t, u) in on("t").iter().zip(on("u").iter()) {
        use_column_groups(&tables, true)?;
        with_groups.push(estimated_rows(&tables, t).await?);
        let ungrouped = estimated_rows(&tables, u).await?;
        use_column_groups(&tables, false)?;
        let off = estimated_rows(&tables, t).await?;
        assert_eq!(off, ungrouped, "{t}");
        assert_eq!(estimated_rows(&tables, u).await?, ungrouped, "{u}");
        without.push(off);
    }
    // The groups change both estimates when the session takes them.
    assert_ne!(with_groups, without);
    assert_eq!(with_groups[1], Precision::Inexact(100));
    assert_eq!(without[1], Precision::Inexact(1000));
    Ok(())
}

#[tokio::test]
async fn analyze_counts_the_groups_that_planning_wanted() -> Result<()> {
    let tables = tables(IcebergMetadataCacheOptions::default()).await?;
    tables.sql(GROUP_BY_A_B).await?;
    assert_eq!(
        estimated_rows(&tables, GROUP_BY_A_B).await?,
        Precision::Inexact(1000)
    );
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS")
        .await?;
    let analyzed = metadata(&tables, "t")?;
    assert_eq!(
        groups(&analyzed),
        Some(("1,2:100".to_string(), current(&analyzed)?))
    );
    assert_eq!(
        estimated_rows(&tables, GROUP_BY_A_B).await?,
        Precision::Inexact(100)
    );
    // Once counted, the group keeps through a write.
    tables
        .sql("INSERT INTO t SELECT id % 200, id % 50, id % 10 FROM range(1000, 1500)")
        .await?;
    assert_eq!(
        estimated_rows(&tables, GROUP_BY_A_B).await?,
        Precision::Inexact(200)
    );
    Ok(())
}

#[tokio::test]
async fn analyze_adopts_wanted_groups_up_to_the_cap() -> Result<()> {
    let tables = tables(IcebergMetadataCacheOptions {
        statistics_max_column_groups: 1,
        ..Default::default()
    })
    .await?;
    // (a, b) is wanted twice, (a, c) once.
    for sql in [
        GROUP_BY_A_B,
        GROUP_BY_A_B,
        "SELECT a, c FROM t GROUP BY a, c",
    ] {
        estimated_rows(&tables, sql).await?;
    }
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS")
        .await?;
    let analyzed = metadata(&tables, "t")?;
    assert_eq!(
        groups(&analyzed),
        Some(("1,2:100".to_string(), current(&analyzed)?))
    );
    // The cap holds with the groups the statistics have.
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS")
        .await?;
    assert_eq!(
        groups(&metadata(&tables, "t")?).map(|(listed, _)| listed),
        Some("1,2:100".to_string())
    );

    // A cap of 0 adopts none.
    let tables = tables_without_adoption().await?;
    estimated_rows(&tables, GROUP_BY_A_B).await?;
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS")
        .await?;
    assert_eq!(
        groups(&metadata(&tables, "t")?).map(|(listed, _)| listed),
        Some(String::new())
    );
    // Groups that the call names are counted, and kept.
    compute_groups(&tables, "'a,b'").await?;
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS")
        .await?;
    assert_eq!(
        groups(&metadata(&tables, "t")?).map(|(listed, _)| listed),
        Some("1,2:100".to_string())
    );
    Ok(())
}

async fn tables_without_adoption() -> Result<Tables> {
    tables(IcebergMetadataCacheOptions {
        statistics_max_column_groups: 0,
        ..Default::default()
    })
    .await
}

#[tokio::test]
async fn writes_without_statistics_sketch_no_groups() -> Result<()> {
    let tables = tables(IcebergMetadataCacheOptions {
        statistics_on_write: false,
        ..Default::default()
    })
    .await?;
    compute_groups(&tables, "'a,b'").await?;
    let computed = current(&metadata(&tables, "t")?)?;
    tables
        .sql("INSERT INTO t SELECT id % 200, id % 50, id % 10 FROM range(1000, 1500)")
        .await?;
    // The append commits no statistics; the table keeps those computed before it.
    let appended = metadata(&tables, "t")?;
    assert_ne!(current(&appended)?, computed);
    assert_eq!(groups(&appended), Some(("1,2:100".to_string(), computed)));
    Ok(())
}

#[tokio::test]
async fn statistics_are_computed_of_files_that_hold_one_value_in_each_column() -> Result<()> {
    // A scan of such files without deletes is answered from their metadata, and the
    // procedure's aggregate reads it without a projection in between: the rows must have the
    // fields of the scan's schema, also when a session reads strings as views, as a server's do.
    for string_views in [false, true] {
        let tables = local().await?;
        tables
            .session
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .parquet
            .schema_force_view_types = string_views;
        tables
            .sql("CREATE TABLE t (id BIGINT, p STRING, v BIGINT) USING iceberg PARTITIONED BY (p)")
            .await?;
        tables
            .sql("INSERT INTO t VALUES (1, 'a', NULL), (2, 'b', 7)")
            .await?;
        tables.sql("INSERT INTO t VALUES (3, 'a', 7)").await?;
        tables
            .sql("CALL spark_catalog.system.compute_table_stats(table => 't')")
            .await?;
        let metadata = metadata(&tables, "default/t")?;
        let snapshot = current(&metadata)?;
        let file = metadata
            .statistics
            .iter()
            .find(|file| file.snapshot_id == snapshot)
            .ok_or("no statistics of the current snapshot")?;
        let mut counts = file
            .blob_metadata
            .iter()
            .filter_map(|blob| Some((blob.fields.clone(), blob.properties.get("ndv")?.clone())))
            .collect::<Vec<_>>();
        counts.sort();
        let ndv = |count: &str| count.to_string();
        assert_eq!(
            counts,
            [
                (vec![1], ndv("3")),
                (vec![2], ndv("2")),
                (vec![3], ndv("1"))
            ]
        );
        assert_eq!(
            rows_of(&tables.sql("SELECT id, p, v FROM t ORDER BY id").await?)?,
            ["1|a|", "2|b|7", "3|a|7"]
        );
    }
    Ok(())
}
