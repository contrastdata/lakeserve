//! Writes keep the statistics of the Iceberg snapshots they commit.

use std::sync::Arc;

use datafusion::common::stats::Precision;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_iceberg::spec::TableMetadata;
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_plan::resolver::plan::NamedPlan;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;

use super::tables::{Result, Tables};

/// The table's current metadata: the metadata file of its location with the latest version,
/// named `v3.metadata.json` or `00003-<uuid>.metadata.json`.
pub(super) fn metadata(tables: &Tables, name: &str) -> Result<TableMetadata> {
    let bytes = std::fs::read(metadata_path(tables, name)?)?;
    Ok(TableMetadata::from_json(&bytes)?)
}

fn metadata_path(tables: &Tables, name: &str) -> Result<std::path::PathBuf> {
    let version = |name: &str| -> Option<u64> {
        let name = name.strip_suffix(".metadata.json")?;
        let name = name.strip_prefix('v').unwrap_or(name);
        name.split('-').next()?.parse().ok()
    };
    let directory = tables.dir.path().join(name).join("metadata");
    let (_, latest) = std::fs::read_dir(directory)?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| Some((version(&entry.file_name().to_string_lossy())?, entry.path())))
        .max_by_key(|(version, _)| *version)
        .ok_or("no metadata file")?;
    Ok(latest)
}

/// The distinct values of field `field` that the statistics of the current snapshot, or of its
/// nearest ancestor with statistics, count, and the snapshot they are of.
fn ndv(metadata: &TableMetadata, field: i32) -> Option<(i64, i64)> {
    let mut id = metadata.current_snapshot_id;
    while let Some(snapshot_id) = id {
        if let Some(file) = metadata
            .statistics
            .iter()
            .find(|file| file.snapshot_id == snapshot_id)
        {
            let blob = file
                .blob_metadata
                .iter()
                .find(|blob| blob.fields == [field])?;
            return Some((blob.properties.get("ndv")?.parse().ok()?, snapshot_id));
        }
        id = metadata
            .snapshots
            .iter()
            .find(|snapshot| snapshot.snapshot_id() == snapshot_id)?
            .parent_snapshot_id();
    }
    None
}

/// The rows the plan of `sql` is estimated to return.
pub(super) async fn estimated_rows(tables: &Tables, sql: &str) -> Result<Precision<usize>> {
    let resolver = PlanResolver::new(&tables.session, Arc::new(PlanConfig::default()));
    let plan = from_ast_statement(parse_one_statement(sql)?)?;
    let NamedPlan { plan, .. } = resolver.resolve_named_plan(plan).await?;
    let plan = tables.session.state().create_physical_plan(&plan).await?;
    let statistics = StatisticsContext::new_with_registry(
        lakeserve_physical_optimizer::statistics::statistics_registry(),
    )
    .compute(plan.as_ref(), &StatisticsArgs::new())?;
    Ok(statistics.num_rows)
}

const COMPUTE: &str = "CALL spark_catalog.system.compute_table_stats(table => 't')";

fn reset_cache(tables: &Tables) {
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions {
                statistics_on_write: false,
                ..Default::default()
            },
        )));
}

async fn maintenance_table() -> Result<Tables> {
    let tables = Tables::new()?;
    reset_cache(&tables);
    let dir = tables.dir.path().join("t");
    tables.sql(&format!(
        "CREATE TABLE t (id INT, p INT) USING iceberg LOCATION '{}' TBLPROPERTIES ('lakeserve.maintenance.enabled'='true')", dir.display()
    )).await?;
    Ok(tables)
}

fn enable_maintenance(tables: &Tables, meta: &TableMetadata) -> Result<()> {
    use lakeserve_iceberg::catalog_tables::MaintenanceTarget;

    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(MaintenanceTarget(
            meta.table_uuid.ok_or("no table UUID")?,
        )));
    Ok(())
}

#[tokio::test]
async fn maintenance_does_not_treat_missing_change_counts_as_complete_statistics() -> Result<()> {
    let tables = maintenance_table().await?;
    tables.sql("INSERT INTO t VALUES (1, 1), (2, 2)").await?;
    tables.sql(COMPUTE).await?;
    tables.sql("DELETE FROM t WHERE id = 2").await?;

    let path = metadata_path(&tables, "t")?;
    let mut json: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    let head = json["current-snapshot-id"].clone();
    let delete = json["snapshots"]
        .as_array_mut()
        .ok_or("no snapshots")?
        .iter_mut()
        .find(|s| s["snapshot-id"] == head)
        .ok_or("missing head")?;
    let summary = delete["summary"].as_object_mut().ok_or("no summary")?;
    summary.retain(|key, _| key == "operation");
    std::fs::write(path, serde_json::to_vec(&json)?)?;
    reset_cache(&tables);
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR COLUMNS p")
        .await?;
    let partial = metadata(&tables, "t")?;
    let entry = current_entry(&partial).ok_or("no partial statistics")?;
    assert_eq!(property(entry, 1, "ndv"), Some("2"));
    assert_eq!(property(entry, 1, "lakeserve.unreflected-rows"), None);
    tables.sql("INSERT INTO t VALUES (3, 3)").await?;

    let head = metadata(&tables, "t")?;
    enable_maintenance(&tables, &head)?;
    tables.sql(COMPUTE).await?;
    let incremental = ndv(&metadata(&tables, "t")?, 1);
    let id = head.current_snapshot_id.ok_or("no head")?;
    tables
        .sql(&format!(
            "CALL spark_catalog.system.compute_table_stats(table => 't', snapshot_id => {id})"
        ))
        .await?;
    let full = ndv(&metadata(&tables, "t")?, 1);
    assert_eq!(full, Some((2, id)));
    assert_eq!(incremental, full);
    Ok(())
}

#[tokio::test]
async fn maintenance_sketches_only_the_files_appended_since_complete_statistics() -> Result<()> {
    let tables = maintenance_table().await?;
    let dir = tables.dir.path().join("t");
    tables.sql("INSERT INTO t VALUES (1, 0), (2, 0)").await?;
    tables.sql("CALL spark_catalog.system.compute_table_stats(table => 't', column_groups => array('id,p'))").await?;
    let base = metadata(&tables, "t")?;
    let old = std::fs::read_dir(dir.join("data"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .find(|p| p.extension().is_some_and(|ext| ext == "parquet"))
        .ok_or("no base parquet")?;
    tables.sql("INSERT INTO t VALUES (2, 1), (3, 0)").await?;
    tables.sql("INSERT INTO t VALUES (4, 0)").await?;
    std::fs::rename(&old, old.with_extension("hidden"))?;
    enable_maintenance(&tables, &base)?;
    tables.sql(COMPUTE).await?;
    let current = metadata(&tables, "t")?;
    assert_eq!(
        ndv(&current, 1),
        Some((4, current.current_snapshot_id.ok_or("no head")?))
    );
    let file = current
        .statistics
        .iter()
        .find(|f| Some(f.snapshot_id) == current.current_snapshot_id)
        .ok_or("missing statistics")?;
    assert!(file.blob_metadata.iter().any(|b| {
        b.properties
            .get("lakeserve.column-groups")
            .is_some_and(|g| g == "1,2:5")
    }));
    std::fs::rename(old.with_extension("hidden"), &old)?;
    assert_matches_full_statistics(&tables).await?;
    tables.sql("DELETE FROM t WHERE id = 2").await?;
    tables.sql("INSERT INTO t VALUES (1, 0)").await?;
    tables.sql(COMPUTE).await?;
    let current = metadata(&tables, "t")?;
    assert_eq!(
        ndv(&current, 1),
        Some((3, current.current_snapshot_id.ok_or("no head")?))
    );
    assert_matches_full_statistics(&tables).await?;

    tables.sql("ALTER TABLE t CREATE BRANCH audit").await?;
    let original = base.current_snapshot_id.ok_or("no base")?;
    tables.sql(&format!(
        "CALL spark_catalog.system.rollback_to_snapshot(table => 't', snapshot_id => {original})"
    )).await?;
    tables
        .sql("INSERT INTO t VALUES (5, 1), (6, 1), (7, 1)")
        .await?;
    tables.sql(COMPUTE).await?;
    assert_matches_full_statistics(&tables).await?;

    tables
        .sql("ALTER TABLE t ALTER COLUMN p TYPE BIGINT")
        .await?;
    tables.sql("INSERT INTO t VALUES (8, 1)").await?;
    tables.sql(COMPUTE).await?;
    assert_matches_full_statistics(&tables).await?;
    tables.sql("INSERT OVERWRITE t VALUES (9, 1)").await?;
    tables.sql("INSERT INTO t VALUES (10, 2)").await?;
    tables.sql(COMPUTE).await?;
    assert_matches_full_statistics(&tables).await?;
    Ok(())
}

async fn assert_matches_full_statistics(tables: &Tables) -> Result<()> {
    let maintenance = metadata(tables, "t")?;
    let counts = frequent_counts(tables).await?;
    let id = maintenance.current_snapshot_id.ok_or("no head")?;
    tables
        .sql(&format!(
            "CALL spark_catalog.system.compute_table_stats(table => 't', snapshot_id => {id}, column_groups => array('id,p'))"
        ))
        .await?;
    let full = metadata(tables, "t")?;
    assert_eq!(
        current_entry(&maintenance)
            .ok_or("no maintenance statistics")?
            .blob_metadata,
        current_entry(&full)
            .ok_or("no full statistics")?
            .blob_metadata
    );
    assert_eq!(counts, frequent_counts(tables).await?);
    Ok(())
}

async fn frequent_counts(
    tables: &Tables,
) -> Result<std::collections::HashMap<datafusion::common::ScalarValue, u64>> {
    use datafusion::prelude::{col, lit};
    use lakeserve_data_source::options::ResolveOptions;
    use lakeserve_iceberg::options::r#gen::IcebergReadOptions;
    use lakeserve_iceberg::table::Table;

    let state = tables.session.state();
    let url =
        url::Url::from_directory_path(tables.dir.path().join("t")).map_err(|_| "table path")?;
    let scan = Table::load(&state, url)
        .await?
        .new_scan(&IcebergReadOptions::resolve(&state, vec![])?)?;
    let values = scan
        .filter_value_frequencies(&state, &[col("p").eq(lit(1))])
        .await
        .ok_or("no frequencies")?;
    Ok(values
        .get("p")
        .ok_or("no counts for p")?
        .frequent
        .iter()
        .cloned()
        .collect())
}

#[tokio::test]
async fn membership_can_read_frequencies_when_files_prove_the_filter() -> Result<()> {
    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::logical_expr::LogicalPlan;
    use lakeserve_iceberg::logical::IcebergTableSource;

    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    tables.create("t", "g BIGINT", "iceberg").await?;
    tables
        .sql("INSERT INTO t SELECT id % 2 FROM range(1000)")
        .await?;
    let df = tables
        .dataframe("SELECT g FROM t WHERE g <> 9", PlanConfig::default())
        .await?;
    let state = tables.session.state();
    let plan = df.into_optimized_plan()?;
    let physical = state.create_physical_plan(&plan).await?;
    let physical = datafusion::physical_plan::displayable(physical.as_ref())
        .indent(false)
        .to_string();
    assert!(physical.contains("DataSourceExec") && !physical.contains("predicate="));
    let mut snapshot = None;
    plan.apply_with_subqueries(|p| {
        if let LogicalPlan::TableScan(scan) = p
            && let Some(source) = scan.source.downcast_ref::<IcebergTableSource>()
        {
            snapshot = Some((Arc::clone(source.scan()), scan.filters.clone()));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let (scan, filters) = snapshot.ok_or("missing Iceberg scan")?;
    let frequencies = scan
        .filter_value_frequencies(&state, &filters)
        .await
        .ok_or("missing sketch")?;
    let groups = frequencies.get("g").ok_or("missing group frequencies")?;
    assert_eq!(
        groups.frequent.iter().map(|(_, n)| *n).collect::<Vec<_>>(),
        [500, 500]
    );
    assert_eq!(groups.files[0].1.may_hold, 0);
    Ok(())
}

/// Planning reads a table's frequent values beside the scan's footers, and every file of the
/// planned scan carries them for the filter estimates.
#[tokio::test]
async fn planned_scans_carry_the_frequencies_read_beside_their_footers() -> Result<()> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use lakeserve_common_datafusion::scan::{ValueFrequencies, parquet_scan};

    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    tables.create("t", "g BIGINT", "iceberg").await?;
    tables
        .sql("INSERT INTO t SELECT id % 2 FROM range(1000)")
        .await?;
    let df = tables
        .dataframe("SELECT g FROM t WHERE g = 1", PlanConfig::default())
        .await?;
    let state = tables.session.state();
    let physical = state
        .create_physical_plan(&df.into_optimized_plan()?)
        .await?;
    let (mut files, mut with) = (0, 0);
    physical.apply(|node| {
        if let Some((config, _)) = parquet_scan(node) {
            for file in config.file_groups.iter().flat_map(|group| group.iter()) {
                files += 1;
                with += usize::from(file.extensions.contains::<ValueFrequencies>());
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(files > 0);
    assert_eq!(with, files);
    Ok(())
}

#[tokio::test]
async fn writes_keep_the_statistics_of_their_snapshots() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    tables
        .create("t", "id BIGINT, status STRING", "iceberg")
        .await?;
    let count_f = "SELECT id FROM t WHERE status = 'F'";

    // The first rows are all the table's: a quarter of them finished.
    tables
        .sql("INSERT INTO t SELECT id, CASE WHEN id % 4 = 0 THEN 'F' ELSE 'O' END FROM range(1000)")
        .await?;
    let first = metadata(&tables, "t")?;
    assert_eq!(
        ndv(&first, 1),
        Some((1000, first.current_snapshot_id.ok_or("no snapshot")?))
    );
    assert_eq!(
        estimated_rows(&tables, count_f).await?,
        Precision::Inexact(250)
    );

    // An append merges its rows' sketches into those of the table: half of them finished.
    tables
        .sql("INSERT INTO t SELECT id, CASE WHEN id % 2 = 0 THEN 'F' ELSE 'O' END FROM range(1000, 1500)")
        .await?;
    let second = metadata(&tables, "t")?;
    let appended = second.current_snapshot_id.ok_or("no snapshot")?;
    assert_eq!(ndv(&second, 1), Some((1500, appended)));
    assert_eq!(
        estimated_rows(&tables, count_f).await?,
        Precision::Inexact(500)
    );

    // A delete can't remove rows from sketches: the table keeps the append's statistics.
    tables.sql("DELETE FROM t WHERE id < 100").await?;
    let third = metadata(&tables, "t")?;
    assert_ne!(third.current_snapshot_id, Some(appended));
    assert_eq!(ndv(&third, 1), Some((1500, appended)));

    // A table that CREATE TABLE AS SELECT creates has the statistics of its rows.
    let location = tables.dir.path().join("u");
    tables
        .sql(&format!(
            "CREATE TABLE u USING iceberg LOCATION '{}' AS SELECT id, status FROM t WHERE status = 'F'",
            location.display()
        ))
        .await?;
    let created = metadata(&tables, "u")?;
    assert_eq!(
        ndv(&created, 1),
        Some((475, created.current_snapshot_id.ok_or("no snapshot")?))
    );
    Ok(())
}

/// The statistics entry of the table's current snapshot, if it has its own.
fn current_entry(metadata: &TableMetadata) -> Option<&lakeserve_iceberg::spec::StatisticsFile> {
    metadata
        .statistics
        .iter()
        .find(|file| Some(file.snapshot_id) == metadata.current_snapshot_id)
}

fn property<'a>(
    file: &'a lakeserve_iceberg::spec::StatisticsFile,
    field: i32,
    key: &str,
) -> Option<&'a str> {
    file.blob_metadata
        .iter()
        .find(|blob| blob.fields == [field])?
        .properties
        .get(key)
        .map(String::as_str)
}

#[tokio::test]
async fn statistics_follow_deletes_and_analyze() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    tables
        .create("t", "id BIGINT, status STRING", "iceberg")
        .await?;
    tables
        .sql("INSERT INTO t SELECT id, CASE WHEN id % 4 = 0 THEN 'F' ELSE 'O' END FROM range(1000)")
        .await?;
    let inserted = metadata(&tables, "t")?;
    let path = current_entry(&inserted)
        .ok_or("no statistics")?
        .statistics_path
        .clone();

    // Sketches can't remove the rows a delete deletes: the statistics leave them unreflected.
    tables.sql("DELETE FROM t WHERE id < 100").await?;
    let unreflected = tables
        .sql("SELECT unreflected_rows FROM t.statistics WHERE current")
        .await?;
    let unreflected =
        datafusion::arrow::util::pretty::pretty_format_batches(&unreflected)?.to_string();
    assert!(unreflected.contains("| 100 "), "{unreflected}");
    let deleted = metadata(&tables, "t")?;

    // Without FOR COLUMNS, as in Spark, ANALYZE computes table statistics, which Iceberg keeps.
    tables.sql("ANALYZE TABLE t COMPUTE STATISTICS").await?;
    assert_eq!(metadata(&tables, "t")?.statistics, deleted.statistics);

    // Some columns: the others keep their sketches, as stale as they were.
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR COLUMNS status")
        .await?;
    let partial = metadata(&tables, "t")?;
    let entry = current_entry(&partial).ok_or("no statistics")?;
    assert_ne!(entry.statistics_path, path);
    assert_eq!(property(entry, 1, "ndv"), Some("1000"));
    assert_eq!(property(entry, 2, "ndv"), Some("2"));
    assert_eq!(
        property(entry, 2, "lakeserve.unreflected-rows"),
        Some("100")
    );

    // All columns: the statistics reflect every row.
    tables
        .sql("ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS")
        .await?;
    let analyzed = metadata(&tables, "t")?;
    let entry = current_entry(&analyzed).ok_or("no statistics")?;
    assert_eq!(property(entry, 1, "ndv"), Some("900"));
    assert_eq!(property(entry, 1, "lakeserve.unreflected-rows"), None);
    Ok(())
}

/// A join whose key holds many rows of both sides in one value makes far more rows than the
/// key's distinct values tell: the values that the tables' statistics count show them, and the
/// aggregate above the join is computed in part below both sides.
#[tokio::test]
async fn frequent_join_keys_show_the_rows_a_join_makes() -> Result<()> {
    use datafusion::common::ScalarValue;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::LogicalPlan;
    use lakeserve_execution::optimizer::eager_aggregation::EagerAggregation;
    use lakeserve_execution::options::LakeserveOptions;
    use lakeserve_iceberg::logical::IcebergTableSource;

    let tables = Tables::new()?;
    {
        let state = tables.session.state_ref();
        let mut state = state.write();
        let config = state.config_mut();
        config.set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
        config
            .options_mut()
            .extensions
            .insert(LakeserveOptions::default());
    }
    // Three in ten rows of each table hold key 0; the others hold keys of their own.
    for name in ["l", "r"] {
        tables.create(name, "k BIGINT, v BIGINT", "iceberg").await?;
        tables
            .sql(&format!(
                "INSERT INTO {name} SELECT CASE WHEN id % 10 < 3 THEN 0 ELSE id END, id \
                 FROM range(20000)"
            ))
            .await?;
    }
    let sql = "SELECT count(*), sum(l.v) FROM l JOIN r ON l.k = r.k";
    let plan = tables
        .dataframe(sql, PlanConfig::default())
        .await?
        .logical_plan()
        .clone();
    let mut frequent = vec![];
    plan.apply(|p| {
        if let LogicalPlan::TableScan(scan) = p
            && let Some(source) = scan.source.downcast_ref::<IcebergTableSource>()
        {
            frequent.push(source.frequent_values("k"));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(frequent.len(), 2);
    for values in frequent {
        let values = values.ok_or("no frequent values")?;
        // The sketch's estimate of the 6,000 rows of key 0.
        let (value, rows) = values.first().ok_or("no frequent value")?;
        assert_eq!(value, &ScalarValue::Int64(Some(0)));
        assert!((5800.0..=6200.0).contains(rows), "{rows}");
    }
    let state = SessionStateBuilder::new_from_existing(tables.session.state())
        .with_optimizer_rule(Arc::new(EagerAggregation))
        .build();
    let optimized = state.optimize(&plan)?;
    assert!(
        optimized
            .display_indent()
            .to_string()
            .contains("__eager_count"),
        "{}",
        optimized.display_indent()
    );
    let batches = datafusion::prelude::DataFrame::new(state, plan)
        .collect()
        .await?;
    let batch = batches.first().ok_or("no rows")?;
    let value = |column: usize| {
        datafusion::arrow::util::display::array_value_to_string(batch.column(column), 0)
    };
    // 6,000 by 6,000 rows of key 0, and each of the 14,000 other keys once; the sum of `l.v` over
    // them, each row of key 0 of `l` 6,000 times.
    let zero = (0..20000i64).filter(|id| id % 10 < 3).sum::<i64>();
    let other = (0..20000i64).filter(|id| id % 10 >= 3).sum::<i64>();
    assert_eq!(value(0)?, "36014000");
    assert_eq!(value(1)?, (zero * 6000 + other).to_string());
    Ok(())
}
