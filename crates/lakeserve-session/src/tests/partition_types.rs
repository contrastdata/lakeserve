//! The types of partition columns that only directories name. The expected types and rows are
//! Spark 4.1.1's.

use std::fs;
use std::path::Path;

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Writes a file of one row into each of the `partitions`, directories of `table`.
async fn write(tables: &Tables, table: &Path, partitions: &[&str]) -> Result<()> {
    for (index, partition) in partitions.iter().enumerate() {
        let path = table.join(partition);
        let sql = format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet SELECT {index} AS v",
            path.display()
        );
        tables.sql(&sql).await?;
    }
    Ok(())
}

#[test]
fn partition_columns_have_the_type_of_their_values() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let null = "p=__HIVE_DEFAULT_PARTITION__";
        for (index, (partitions, expected)) in [
            (&["p=1", "p=2", "p=10"][..], "int|1,2,10"),
            (&["p=01", "p=1"], "int|1,1"),
            (&["p=1", null], "int|1,null"),
            (&["p=1", "p=3000000000"], "bigint|1,3000000000"),
            (
                &["p=1", "p=30000000000000000000"],
                "decimal(20,0)|1,30000000000000000000",
            ),
            (&["p=1", "p=1.5"], "double|1.0,1.5"),
            (&["p=3000000000", "p=1.5"], "string|3000000000,1.5"),
            (
                &["p=2024-01-02", "p=2024-02-03"],
                "date|2024-01-02,2024-02-03",
            ),
            (
                &["p=2024-01-02", "p=2024-01-02 03%3A04%3A05"],
                "timestamp|2024-01-02 00:00:00,2024-01-02 03:04:05",
            ),
            (&["p=2024-13-02"], "string|2024-13-02"),
            (&["p=01", "p=a"], "string|01,a"),
            (&["p=true"], "string|true"),
            (&["p=a", null], "string|a,null"),
        ]
        .into_iter()
        .enumerate()
        {
            let table = tables.dir.path().join(format!("t{index}"));
            write(&tables, &table, partitions).await?;
            let sql = format!(
                "SELECT max(typeof(p)), array_join(transform(array_sort(array_agg(struct(v, p))), \
                 x -> string(x.p)), ',', 'null') FROM parquet.`{}`",
                table.display()
            );
            assert_eq!(
                rows_of(&tables.sql(&sql).await?)?,
                [expected],
                "{partitions:?}"
            );
        }
        Ok(())
    })
}

#[test]
fn null_partition_values_are_written_and_read() -> Result<()> {
    on_server_stack(|| async {
        for format in ["parquet", "csv", "json"] {
            let tables = Tables::new()?;
            let create = format!(
                "CREATE TABLE t (v INT, p INT, q STRING) USING {format} PARTITIONED BY (p, q)"
            );
            tables.sql(&create).await?;
            let insert =
                "INSERT INTO t VALUES (1, 1, 'a'), (2, 1, NULL), (3, NULL, 'a'), (4, NULL, NULL)";
            tables.sql(insert).await?;
            let rows = async |sql: &str| rows_of(&tables.sql(sql).await?);
            assert_eq!(
                rows("SELECT v, p IS NULL AS no_p, q IS NULL AS no_q FROM t ORDER BY v").await?,
                [
                    "1|false|false",
                    "2|false|true",
                    "3|true|false",
                    "4|true|true"
                ],
                "{format}"
            );
            assert_eq!(
                rows("SELECT v FROM t WHERE p IS NULL ORDER BY v").await?,
                ["3", "4"],
                "{format}"
            );
        }
        Ok(())
    })
}

/// A schema is inferred from a few files, but any of the others can have a value of another type.
#[test]
fn every_value_counts() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let table = tables.dir.path().join("t");
        write(&tables, &table, &["a=10/b=x"]).await?;
        let file = fs::read_dir(table.join("a=10/b=x"))?
            .next()
            .ok_or("no file")??;
        for a in 11..40 {
            let partition = table.join(format!("a={a}/b=x"));
            fs::create_dir_all(&partition)?;
            fs::copy(file.path(), partition.join("f.parquet"))?;
        }
        let other = table.join("a=zz/b=1");
        let query = |path: &Path| {
            format!(
                "SELECT max(typeof(a)), max(typeof(b)), count(*), max(a) FROM parquet.`{}`",
                path.display()
            )
        };
        assert_eq!(
            rows_of(&tables.sql(&query(&table)).await?)?,
            ["int|string|30|39"]
        );
        fs::create_dir_all(&other)?;
        fs::copy(file.path(), other.join("f.parquet"))?;
        let refresh = format!("REFRESH '{}'", table.display());
        tables.sql(&refresh).await?;
        assert_eq!(
            rows_of(&tables.sql(&query(&table)).await?)?,
            ["string|string|31|zz"]
        );
        Ok(())
    })
}

#[test]
fn settings_and_schemas_decide_the_type() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let table = tables.dir.path().join("t");
        write(&tables, &table, &["p=01", "p=2"]).await?;
        let query = format!(
            "SELECT typeof(p), p FROM parquet.`{}` ORDER BY v",
            table.display()
        );
        let strings = PlanConfig {
            infer_partition_types: false,
            ..Default::default()
        };
        assert_eq!(rows_of(&tables.sql(&query).await?)?, ["int|1", "int|2"]);
        assert_eq!(
            rows_of(&tables.sql_with_config(&query, strings).await?)?,
            ["string|01", "string|2"]
        );

        let location = table.display();
        for (create, expected) in [
            (
                format!("CREATE TABLE inferred USING parquet LOCATION '{location}'"),
                ["int|1", "int|2"],
            ),
            (
                format!(
                    "CREATE TABLE given (v INT, p STRING) USING parquet PARTITIONED BY (p) \
                     LOCATION '{location}'"
                ),
                ["string|01", "string|2"],
            ),
        ] {
            tables.sql(&create).await?;
            let name = create.split(' ').nth(2).unwrap_or_default();
            let query = format!("SELECT typeof(p), p FROM {name} ORDER BY v");
            assert_eq!(rows_of(&tables.sql(&query).await?)?, expected, "{create}");
        }
        for (condition, expected) in [
            ("p = 2", "1"),
            ("p = '2'", "1"),
            ("p > 1", "1"),
            ("p IN (1, 2)", "2"),
        ] {
            let query = format!("SELECT count(*) FROM inferred WHERE {condition}");
            assert_eq!(
                rows_of(&tables.sql(&query).await?)?,
                [expected],
                "{condition}"
            );
        }
        Ok(())
    })
}
