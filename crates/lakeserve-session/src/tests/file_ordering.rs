//! Sorts over Parquet files whose metadata proves their order, of listing and Iceberg tables: the
//! plan drops a limited sort, ascending or descending, only where every row group and file is
//! proven in order, and keeps an unordered scan for queries that do not sort.

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::metadata::SortingColumn;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_plan::{collect, displayable};
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

const ASC_NULLS_LAST: SortingColumn = SortingColumn {
    column_idx: 0,
    descending: false,
    nulls_first: false,
};

/// Writes `groups` as the row groups, in order, of the Parquet file `name` in `dir`, each
/// declaring `sorting`.
fn write(dir: &Path, name: &str, groups: &[RecordBatch], sorting: &[SortingColumn]) -> Result<()> {
    let properties = WriterProperties::builder()
        .set_sorting_columns(Some(sorting.to_vec()))
        .build();
    let file = std::fs::File::create(dir.join(name))?;
    let mut writer = ArrowWriter::try_new(file, groups[0].schema(), Some(properties))?;
    for group in groups {
        writer.write(group)?;
        writer.flush()?;
    }
    writer.close()?;
    Ok(())
}

/// A row group of the keys `k` and the values `v = 10 * k`, both nullable.
fn keys(k: impl IntoIterator<Item = Option<i64>>) -> Result<RecordBatch> {
    let k = Int64Array::from_iter(k);
    let v = Int64Array::from_iter(k.iter().map(|k| k.map(|k| 10 * k)));
    Ok(RecordBatch::try_from_iter_with_nullable([
        ("k", Arc::new(k) as ArrayRef, true),
        ("v", Arc::new(v) as ArrayRef, true),
    ])?)
}

fn range(range: std::ops::Range<i64>) -> Result<RecordBatch> {
    keys(range.map(Some))
}

/// The plan of `sql`, as text, and its rows.
async fn run(tables: &Tables, sql: &str) -> Result<(String, Vec<String>)> {
    let frame = tables.dataframe(sql, PlanConfig::default()).await?;
    let plan = frame.create_physical_plan().await?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    let batches = collect(plan, tables.session.task_ctx()).await?;
    Ok((text, rows_of(&batches)?))
}

fn sorts(plan: &str) -> bool {
    plan.contains("SortExec:")
}

fn ordered_scan(plan: &str) -> bool {
    plan.lines()
        .any(|line| line.contains("DataSourceExec") && line.contains("output_ordering"))
}

/// Whether the plan reads a scan backwards and reverses its runs of rows.
fn reads_backwards(plan: &str) -> bool {
    plan.contains("ReverseRunsExec")
}

fn numbers(range: impl IntoIterator<Item = i64>) -> Vec<String> {
    range.into_iter().map(|k| k.to_string()).collect()
}

fn set_target_partitions(tables: &Tables, partitions: usize) {
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .execution
        .target_partitions = partitions;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_limited_sort_by_the_order_of_sorted_row_groups_is_dropped() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    let groups = [
        range(0..25)?,
        range(25..50)?,
        range(50..75)?,
        range(75..100)?,
    ];
    write(root, "a.parquet", &groups, &[ASC_NULLS_LAST])?;
    let table = format!("parquet.`{}`", root.display());

    // Spark sorts ascending with NULLs first; `k` has none, so the file's NULLs-last order is
    // the same order.
    let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 1000");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(!sorts(&plan), "{plan}");
    assert_eq!(rows, numbers(0..100));

    // A subquery's limit reaches its sort.
    let sql = format!("SELECT sum(v), count(*) FROM (SELECT v FROM {table} ORDER BY k LIMIT 30)");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(!sorts(&plan), "{plan}");
    assert_eq!(rows, ["4350|30"]);

    // A sort without a limit reads every row: it keeps its sort, and the scan its parallelism.
    let (plan, rows) = run(&tables, &format!("SELECT k FROM {table} ORDER BY k")).await?;
    assert!(sorts(&plan), "{plan}");
    assert!(!ordered_scan(&plan), "{plan}");
    assert_eq!(rows, numbers(0..100));

    let (plan, rows) = run(
        &tables,
        &format!("SELECT k FROM {table} ORDER BY k LIMIT 3"),
    )
    .await?;
    assert!(!sorts(&plan), "{plan}");
    assert_eq!(rows, numbers(0..3));

    // A filter can leave the rows that the limit needs anywhere: the sort stays, and the scan
    // stays parallel.
    let sql = format!("SELECT v FROM {table} WHERE k >= 40 AND k % 2 = 0 ORDER BY k LIMIT 3");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert!(!ordered_scan(&plan), "{plan}");
    assert_eq!(rows, ["400", "420", "440"]);

    // So does a window, which reads every row.
    let sql =
        format!("SELECT k, k - lag(k) OVER (ORDER BY k) FROM {table} WHERE k BETWEEN 10 AND 12");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert!(!ordered_scan(&plan), "{plan}");
    assert_eq!(rows, ["10|", "11|1", "12|1"]);

    // A file sorted ascending reads backwards for a descending sort.
    let (plan, rows) = run(
        &tables,
        &format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 3"),
    )
    .await?;
    assert!(!sorts(&plan), "{plan}");
    assert!(reads_backwards(&plan), "{plan}");
    assert_eq!(rows, ["99", "98", "97"]);

    // A range of the sort key keeps the rows the limit needs first, either way.
    let sql = format!("SELECT k FROM {table} WHERE k >= 40 ORDER BY k LIMIT 3");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(!sorts(&plan), "{plan}");
    assert_eq!(rows, ["40", "41", "42"]);
    // Backwards only where the scan applies the filter itself, which takes the limit otherwise.
    let sql = format!("SELECT v FROM {table} WHERE k < 60 AND k > 2 ORDER BY k DESC LIMIT 3");
    let (plan, rows) = run(&tables, &sql).await?;
    assert_eq!(sorts(&plan), plan.contains("FilterExec"), "{plan}");
    assert_eq!(rows, ["590", "580", "570"]);

    // A sort by another column keeps its sort.
    let (plan, rows) = run(
        &tables,
        &format!("SELECT k FROM {table} ORDER BY v % 7, k LIMIT 3"),
    )
    .await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["0", "7", "14"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sorted_row_groups_out_of_order_keep_the_sort() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    // Each row group is sorted and says so; the file is not.
    let groups = [range(7..9)?, range(1..3)?];
    write(root, "a.parquet", &groups, &[ASC_NULLS_LAST])?;
    let table = format!("parquet.`{}`", root.display());

    let sql = format!("SELECT k FROM {table} ORDER BY k NULLS LAST LIMIT 2");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["1", "2"]);
    let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 10");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["1", "2", "7", "8"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn files_are_read_in_the_order_their_statistics_prove() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    // Listed `a` before `b`, ordered `b` before `a`.
    write(
        root,
        "a.parquet",
        &[range(50..75)?, range(75..100)?],
        &[ASC_NULLS_LAST],
    )?;
    write(
        root,
        "b.parquet",
        &[range(0..25)?, range(25..50)?],
        &[ASC_NULLS_LAST],
    )?;
    let table = format!("parquet.`{}`", root.display());

    for partitions in [1, 4] {
        set_target_partitions(&tables, partitions);
        let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 1000");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{partitions}: {plan}");
        assert_eq!(rows, numbers(0..100), "{partitions}: {plan}");
        let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 2");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{partitions}: {plan}");
        assert_eq!(rows, ["0", "1"], "{partitions}: {plan}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_files_read_in_one_partition_keep_the_sort() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    write(
        root,
        "a.parquet",
        &[keys((0..50).map(|k| Some(2 * k)))?],
        &[ASC_NULLS_LAST],
    )?;
    write(
        root,
        "b.parquet",
        &[keys((0..50).map(|k| Some(2 * k + 1)))?],
        &[ASC_NULLS_LAST],
    )?;
    let table = format!("parquet.`{}`", root.display());

    set_target_partitions(&tables, 1);
    let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 1000");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert!(!ordered_scan(&plan), "{plan}");
    assert_eq!(rows, numbers(0..100));
    let (plan, rows) = run(
        &tables,
        &format!("SELECT k FROM {table} ORDER BY k LIMIT 3"),
    )
    .await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["0", "1", "2"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_files_read_as_chains_of_files_that_do_not_overlap() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    // Two chains: a and b overlap, as do d and e, and c follows both.
    let evens = |range: std::ops::Range<i64>| range.filter(|k| k % 2 == 0).map(Some);
    let odds = |range: std::ops::Range<i64>| range.filter(|k| k % 2 == 1).map(Some);
    write(
        root,
        "a.parquet",
        &[keys(evens(0..100))?],
        &[ASC_NULLS_LAST],
    )?;
    write(root, "b.parquet", &[keys(odds(0..100))?], &[ASC_NULLS_LAST])?;
    write(
        root,
        "c.parquet",
        &[range(100..125)?, range(125..150)?],
        &[ASC_NULLS_LAST],
    )?;
    write(
        root,
        "d.parquet",
        &[keys(evens(150..250))?],
        &[ASC_NULLS_LAST],
    )?;
    write(
        root,
        "e.parquet",
        &[keys(odds(150..250))?],
        &[ASC_NULLS_LAST],
    )?;
    let table = format!("parquet.`{}`", root.display());

    for partitions in [2, 4] {
        set_target_partitions(&tables, partitions);
        let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 1000");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{partitions}: {plan}");
        assert_eq!(rows, numbers(0..250), "{partitions}: {plan}");
        let sql = format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 1000");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{partitions}: {plan}");
        assert!(reads_backwards(&plan), "{partitions}: {plan}");
        assert_eq!(rows, numbers((0..250).rev()), "{partitions}: {plan}");
        let sql = format!("SELECT k FROM {table} WHERE k >= 97 ORDER BY k LIMIT 4");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{partitions}: {plan}");
        assert_eq!(rows, ["97", "98", "99", "100"], "{partitions}: {plan}");
    }
    // More chains than partitions keep the sort.
    set_target_partitions(&tables, 1);
    let sql = format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 3");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["249", "248", "247"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nulls_drop_a_sort_only_where_the_file_places_them() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    let groups = [
        range(0..3)?,
        keys([Some(3), Some(4), None])?,
        keys([None, None])?,
    ];
    write(root, "a.parquet", &groups, &[ASC_NULLS_LAST])?;
    let table = format!("parquet.`{}`", root.display());

    let mut expected = numbers(0..5);
    expected.extend(["".to_string(), "".to_string(), "".to_string()]);
    let sql = format!("SELECT k FROM {table} ORDER BY k NULLS LAST LIMIT 10");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(!sorts(&plan), "{plan}");
    assert_eq!(rows, expected);

    // Spark's default places NULLs first, where the file does not.
    let (plan, rows) = run(
        &tables,
        &format!("SELECT k FROM {table} ORDER BY k LIMIT 10"),
    )
    .await?;
    assert!(sorts(&plan), "{plan}");
    expected.rotate_right(3);
    assert_eq!(rows, expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queries_that_do_not_sort_scan_without_an_order() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    write(
        root,
        "a.parquet",
        &[range(0..50)?, range(50..100)?],
        &[ASC_NULLS_LAST],
    )?;
    let table = format!("parquet.`{}`", root.display());

    for (sql, expected) in [
        (
            format!("SELECT count(*), sum(k) FROM {table} WHERE v > 100"),
            "89|4895",
        ),
        (
            format!("SELECT k % 2, count(*) FROM {table} GROUP BY k % 2 ORDER BY 1"),
            "0|50",
        ),
    ] {
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!ordered_scan(&plan), "{plan}");
        assert_eq!(rows[0], expected, "{plan}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_split_into_ranges_merges_in_order() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    let groups = (0..16)
        .map(|group| range(group * 1000..(group + 1) * 1000))
        .collect::<Result<Vec<_>>>()?;
    write(root, "a.parquet", &groups, &[ASC_NULLS_LAST])?;
    let table = format!("parquet.`{}`", root.display());
    set_target_partitions(&tables, 4);
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .optimizer
        .repartition_file_min_size = 0;

    // The merge reads the ranges' partitions in turn, each buffered ahead of it.
    let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 20000");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(!sorts(&plan), "{plan}");
    assert!(plan.contains("BufferExec"), "{plan}");
    assert_eq!(rows, numbers(0..16_000), "{plan}");
    let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 3 OFFSET 2998");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(!sorts(&plan), "{plan}");
    assert_eq!(rows, ["2998", "2999", "3000"], "{plan}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn floating_point_keys_keep_the_sort() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    let group = |values: Vec<f64>| {
        RecordBatch::try_from_iter([("k", Arc::new(Float64Array::from(values)) as ArrayRef)])
    };
    // Statistics leave NaN out: the first group's maximum reads as 1.
    let groups = [group(vec![0.0, 1.0, f64::NAN])?, group(vec![2.0, 3.0])?];
    write(root, "a.parquet", &groups, &[ASC_NULLS_LAST])?;
    let table = format!("parquet.`{}`", root.display());

    let (plan, rows) = run(
        &tables,
        &format!("SELECT k FROM {table} ORDER BY k NULLS LAST LIMIT 10"),
    )
    .await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["0.0", "1.0", "2.0", "3.0", "NaN"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_limited_descending_sort_reads_ascending_files_backwards() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    write(
        root,
        "a.parquet",
        &[range(0..25)?, range(25..50)?],
        &[ASC_NULLS_LAST],
    )?;
    write(
        root,
        "b.parquet",
        &[range(50..75)?, range(75..100)?],
        &[ASC_NULLS_LAST],
    )?;
    // Ties: a row group of one key, then one that starts at it.
    write(
        root,
        "c.parquet",
        &[
            keys([Some(100), Some(100), Some(100)])?,
            keys([Some(100), Some(100), Some(101)])?,
        ],
        &[ASC_NULLS_LAST],
    )?;
    let table = format!("parquet.`{}`", root.display());
    let mut descending = vec!["101".to_string()];
    descending.extend(numbers([100; 5]));
    descending.extend(numbers((0..100).rev()));

    for (partitions, min_size) in [(1, None), (4, None), (4, Some(0))] {
        set_target_partitions(&tables, partitions);
        if let Some(min_size) = min_size {
            // Files split into ranges of row groups.
            tables
                .session
                .state_ref()
                .write()
                .config_mut()
                .options_mut()
                .optimizer
                .repartition_file_min_size = min_size;
        }
        let case = format!("{partitions} partitions, min size {min_size:?}");
        let sql = format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 1000");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{case}: {plan}");
        assert!(reads_backwards(&plan), "{case}: {plan}");
        assert_eq!(rows, descending, "{case}: {plan}");
        let sql = format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 2");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{case}: {plan}");
        assert_eq!(rows, ["101", "100"], "{case}: {plan}");
        // A few rows: the files, which do not overlap, and their ranges, in one partition.
        assert!(plan.contains("file_groups={1 group"), "{case}: {plan}");
        let sql = format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 3 OFFSET 5");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{case}: {plan}");
        assert_eq!(rows, ["100", "99", "98"], "{case}: {plan}");
        // A subquery's limit, as for an ascending sort.
        let sql = format!(
            "SELECT sum(k), count(*) FROM (SELECT k FROM {table} ORDER BY k DESC LIMIT 30)"
        );
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{case}: {plan}");
        assert_eq!(rows, ["2701|30"], "{case}: {plan}");
        // Only another column, which a projection may take the keys out of the scan for.
        let sql = format!("SELECT v FROM {table} ORDER BY k DESC LIMIT 3");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{case}: {plan}");
        assert_eq!(rows, ["1010", "1000", "1000"], "{case}: {plan}");
        // Without a limit the sort stays, over an unordered scan.
        let sql = format!("SELECT k FROM {table} WHERE k > 95 ORDER BY k DESC");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(sorts(&plan), "{case}: {plan}");
        assert!(!reads_backwards(&plan), "{case}: {plan}");
        assert_eq!(rows[..3], ["101", "100", "100"], "{case}: {plan}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_descending_sort_places_nulls_as_the_files_reversed() -> Result<()> {
    let tables = Tables::new()?;
    let root = tables.dir.path();
    // NULLs last, ascending: backwards they come first.
    let groups = [range(0..3)?, keys([Some(3), Some(4), None])?, keys([None])?];
    write(root, "a.parquet", &groups, &[ASC_NULLS_LAST])?;
    let table = format!("parquet.`{}`", root.display());

    let sql = format!("SELECT k FROM {table} ORDER BY k DESC NULLS FIRST LIMIT 4");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(!sorts(&plan), "{plan}");
    assert_eq!(rows, ["", "", "4", "3"]);
    // Spark's descending sort places NULLs last, which the files do not.
    let sql = format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 4");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["4", "3", "2", "1"]);
    Ok(())
}

/// An Iceberg table `t` with a sort order by `k`, whose deletes and updates are `mode`.
async fn sorted_iceberg_table(tables: &Tables, mode: &str) -> Result<String> {
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(
            lakeserve_iceberg::cache::IcebergMetadataCache::new(
                &lakeserve_iceberg::cache::IcebergMetadataCacheOptions::default(),
            ),
        ));
    tables
        .sql(&format!(
            "CREATE TABLE t (k BIGINT, v BIGINT) USING iceberg LOCATION '{}' \
             TBLPROPERTIES ('format-version' = '2', 'write.update.mode' = '{mode}', \
             'write.delete.mode' = '{mode}')",
            tables.dir.path().join("t").display(),
        ))
        .await?;
    tables.sql("ALTER TABLE t WRITE ORDERED BY k").await?;
    Ok("t".to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_files_of_a_sorted_iceberg_table_read_in_order() -> Result<()> {
    let tables = Tables::new()?;
    let table = sorted_iceberg_table(&tables, "copy-on-write").await?;
    // Each insert writes sorted files, inserted out of order.
    for (start, end) in [(50, 100), (0, 50)] {
        tables
            .sql(&format!(
                "INSERT INTO {table} SELECT {start} + {end} - 1 - id, 0 FROM range({start}, {end})"
            ))
            .await?;
    }
    let ids = tables
        .sql(&format!("SELECT DISTINCT sort_order_id FROM {table}.files"))
        .await?;
    assert_eq!(rows_of(&ids)?, ["1"]);

    for partitions in [1, 4] {
        set_target_partitions(&tables, partitions);
        let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 1000");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{partitions}: {plan}");
        assert_eq!(rows, numbers(0..100), "{partitions}: {plan}");
        let sql = format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 3");
        let (plan, rows) = run(&tables, &sql).await?;
        assert!(!sorts(&plan), "{partitions}: {plan}");
        assert!(reads_backwards(&plan), "{partitions}: {plan}");
        assert_eq!(rows, ["99", "98", "97"], "{partitions}: {plan}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn files_an_update_writes_out_of_order_keep_the_sort() -> Result<()> {
    let tables = Tables::new()?;
    let table = sorted_iceberg_table(&tables, "merge-on-read").await?;
    tables
        .sql(&format!(
            "INSERT INTO {table} SELECT id, 0 FROM range(0, 100)"
        ))
        .await?;
    // A merge-on-read update writes the new rows in the order of the rows they replace.
    tables
        .sql(&format!("UPDATE {table} SET k = 1000 - k WHERE k < 10"))
        .await?;
    let ids = tables
        .sql(&format!(
            "SELECT sort_order_id FROM {table}.files WHERE content = 0 ORDER BY record_count"
        ))
        .await?;
    assert_eq!(rows_of(&ids)?, ["", "1"]);

    let sql = format!("SELECT k FROM {table} ORDER BY k DESC LIMIT 3");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["1000", "999", "998"]);
    let sql = format!("SELECT k FROM {table} ORDER BY k LIMIT 3");
    let (plan, rows) = run(&tables, &sql).await?;
    assert!(sorts(&plan), "{plan}");
    assert_eq!(rows, ["10", "11", "12"]);
    Ok(())
}
