use std::sync::Arc;

use super::tables;

/// Writes one Parquet file per `(directory, values, stored x)` below the table directory.
/// `stored` adds a physical string column `x` next to the integer column `v`.
fn write_partitioned_parquet(
    root: &std::path::Path,
    directory: &str,
    values: std::ops::Range<i64>,
    stored: Option<&str>,
) -> tables::Result<()> {
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use datafusion::parquet::arrow::ArrowWriter;

    let dir = root.join(directory);
    std::fs::create_dir_all(&dir)?;
    let rows = values.clone().count();
    let mut columns: Vec<(&str, ArrayRef)> =
        vec![("v", Arc::new(Int64Array::from_iter_values(values)))];
    if let Some(stored) = stored {
        columns.push((
            "x",
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                stored, rows,
            ))),
        ));
    }
    let batch = RecordBatch::try_from_iter(columns)?;
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(dir.join("a.parquet"))?,
        batch.schema(),
        None,
    )?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

#[tokio::test]
async fn test_hive_default_partition_is_a_nullable_inferred_column() -> tables::Result<()> {
    let tables = tables::Tables::new()?;
    let root = tables.dir.path();
    write_partitioned_parquet(root, "x=dir", 0..3, None)?;
    write_partitioned_parquet(root, "x=__HIVE_DEFAULT_PARTITION__", 10..13, None)?;
    let table = format!("parquet.`{}`", root.display());
    let count = |predicate: &str| format!("SELECT count(*) FROM {table} WHERE {predicate}");
    let rows = |sql: String| {
        let tables = &tables;
        async move { tables::rows_of(&tables.sql(&sql).await?) }
    };
    assert_eq!(rows(format!("SELECT count(x) FROM {table}")).await?, ["3"]);
    assert_eq!(rows(format!("SELECT count(*) FROM {table}")).await?, ["6"]);
    assert_eq!(rows(count("x IS NULL")).await?, ["3"]);
    assert_eq!(rows(count("x IS NOT NULL")).await?, ["3"]);
    assert_eq!(rows(count("x <=> NULL")).await?, ["3"]);
    assert_eq!(rows(count("x = 'dir'")).await?, ["3"]);
    assert_eq!(
        rows(format!("SELECT v FROM {table} WHERE x IS NULL ORDER BY v")).await?,
        ["10", "11", "12"]
    );
    assert_eq!(
        rows(format!("SELECT x FROM {table} ORDER BY v")).await?,
        ["dir", "dir", "dir", "", "", ""]
    );
    Ok(())
}

#[tokio::test]
async fn test_partition_directory_replaces_a_stored_column_of_the_same_name() -> tables::Result<()>
{
    let tables = tables::Tables::new()?;
    let root = tables.dir.path();
    // One file agrees with its directory and one disagrees with it.
    write_partitioned_parquet(root, "x=dir", 0..3, Some("dir"))?;
    write_partitioned_parquet(root, "x=other", 10..12, Some("stored"))?;
    let table = format!("parquet.`{}`", root.display());
    let rows = |sql: String| {
        let tables = &tables;
        async move { tables::rows_of(&tables.sql(&sql).await?) }
    };

    assert_eq!(rows(format!("SELECT count(*) FROM {table}")).await?, ["5"]);
    // The path value wins, so the stored value never shows.
    assert_eq!(
        rows(format!(
            "SELECT x, count(*) FROM {table} GROUP BY x ORDER BY x"
        ))
        .await?,
        ["dir|3", "other|2"]
    );
    assert_eq!(
        rows(format!("SELECT count(*) FROM {table} WHERE x = 'stored'")).await?,
        ["0"]
    );
    Ok(())
}

#[tokio::test]
async fn test_escaped_partition_directories_survive_prefix_pruning() -> tables::Result<()> {
    let tables = tables::Tables::new()?;
    let root = tables.dir.path();
    write_partitioned_parquet(root, "x=a%3Ab", 0..1, None)?;
    write_partitioned_parquet(root, "x=a:b", 1..2, None)?;
    write_partitioned_parquet(root, "x=a%3Db", 2..3, None)?;
    write_partitioned_parquet(root, "x=plain", 3..4, None)?;
    let table = format!("parquet.`{}`", root.display());
    let rows = |sql: String| {
        let tables = &tables;
        async move { tables::rows_of(&tables.sql(&sql).await?) }
    };

    assert_eq!(
        rows(format!("SELECT v FROM {table} WHERE x = 'a:b' ORDER BY v")).await?,
        ["0", "1"]
    );
    assert_eq!(
        rows(format!("SELECT v FROM {table} WHERE x = 'a=b' ORDER BY v")).await?,
        ["2"]
    );
    assert_eq!(
        rows(format!(
            "SELECT v FROM {table} WHERE x = 'plain' ORDER BY v"
        ))
        .await?,
        ["3"]
    );
    Ok(())
}

#[tokio::test]
async fn test_array_compact_reads_the_visible_values_of_a_sliced_list() -> tables::Result<()> {
    let tables = tables::Tables::new()?;
    let sql = "SELECT id, element_at(array_compact(a), 1), element_at(array_compact(a), 2) \
               FROM (SELECT id, array(id, NULL, id + 1) AS a FROM range(10) \
               ORDER BY id LIMIT 3 OFFSET 3) t ORDER BY id";
    assert_eq!(
        tables::rows_of(&tables.sql(sql).await?)?,
        ["3|3|4", "4|4|5", "5|5|6"]
    );
    Ok(())
}

#[tokio::test]
async fn text_formats_decode_null_partitions_before_filtering() -> tables::Result<()> {
    let tables = tables::Tables::new()?;
    for (format, row) in [("json", "{\"v\":1}\n"), ("csv", "1\n")] {
        let root = tables.dir.path().join(format);
        for part in ["dir", "__HIVE_DEFAULT_PARTITION__"] {
            let group = root.join(format!("x={part}"));
            std::fs::create_dir_all(&group)?;
            std::fs::write(group.join(format!("part.{format}")), row)?;
        }
        let query = format!(
            "SELECT count(*), count(x), count_if(x IS NULL) FROM {format}.`{}`",
            root.display()
        );
        assert_eq!(tables::rows_of(&tables.sql(&query).await?)?, ["2|1|1"]);
    }
    Ok(())
}

#[tokio::test]
async fn a_partition_cannot_shift_positional_csv_columns() -> tables::Result<()> {
    let tables = tables::Tables::new()?;
    let root = tables.dir.path();
    let group = root.join("_c0=dir");
    std::fs::create_dir_all(&group)?;
    std::fs::write(group.join("part.csv"), "1,2\n")?;
    let sql = format!("SELECT _c1 FROM csv.`{}`", root.display());
    let error = tables
        .sql(&sql)
        .await
        .err()
        .ok_or("expected a planning error")?;
    assert!(error.to_string().contains("directory partition"), "{error}");
    Ok(())
}
