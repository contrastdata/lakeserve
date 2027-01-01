//! Iceberg's table properties for the Parquet files of single columns and of position deletes.
//! The expected metrics are those of Spark 4.1.1 with Iceberg 1.11.0.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn run(tables: &Tables, statement: &str) -> Result<Vec<String>> {
    let batches = tables
        .sql(statement)
        .await
        .map_err(|error| format!("{statement}: {error}"))?;
    rows_of(&batches)
}

#[test]
fn a_column_without_statistics_has_no_bounds() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        for statement in [
            "CREATE TABLE t (i BIGINT, s STRING, n STRUCT<x: INT>) USING iceberg TBLPROPERTIES \
             ('write.parquet.stats-enabled.column.s'='false', \
             'write.parquet.stats-enabled.column.n.x'='false', \
             'write.parquet.bloom-filter-ndv.column.s'='100')",
            "INSERT INTO t SELECT id, if(id % 10 = 0, NULL, 'v' || id), named_struct('x', id) \
             FROM range(0, 1000, 1, 1)",
        ] {
            run(&tables, statement).await?;
        }
        let metrics = "SELECT map_keys(lower_bounds), map_keys(upper_bounds), \
            map_keys(null_value_counts), size(column_sizes) FROM t.files";
        assert_eq!(run(&tables, metrics).await?, ["[1]|[1]|[1]|3"]);
        for (query, expected) in [
            ("SELECT i FROM t WHERE s = 'v511'", "511"),
            ("SELECT count(*) FROM t WHERE s IS NULL", "100"),
            ("SELECT count(s), min(s), max(s) FROM t", "900|v1|v999"),
            ("SELECT max(n.x), count(n.x) FROM t WHERE n.x < 7", "6|7"),
        ] {
            assert_eq!(run(&tables, query).await?, [expected], "{query}");
        }

        run(&tables, "ALTER TABLE t RENAME COLUMN s TO r").await?;
        run(
            &tables,
            "INSERT INTO t VALUES (1000, 'w', named_struct('x', 1))",
        )
        .await?;
        let metrics = "SELECT map_keys(lower_bounds) FROM t.files ORDER BY record_count";
        assert_eq!(run(&tables, metrics).await?, ["[1]", "[1]"]);
        Ok(())
    })
}

#[test]
fn position_delete_files_have_settings_of_their_own() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        let mut sizes = vec![];
        for (name, properties) in [
            ("t0", ""),
            ("t1", ", 'write.delete.parquet.page-row-limit'='10'"),
            ("t2", ", 'write.parquet.page-row-limit'='10'"),
            (
                "t3",
                ", 'write.parquet.page-row-limit'='10', \
                 'write.delete.parquet.page-row-limit'='20000'",
            ),
        ] {
            for statement in [
                format!(
                    "CREATE TABLE {name} (i BIGINT) USING iceberg TBLPROPERTIES \
                     ('format-version'='2', 'write.delete.mode'='merge-on-read'{properties})"
                ),
                format!("INSERT INTO {name} SELECT id FROM range(0, 20000, 1, 1)"),
                format!("DELETE FROM {name} WHERE i % 3 = 0"),
            ] {
                run(&tables, &statement).await?;
            }
            assert_eq!(
                run(&tables, &format!("SELECT count(*), min(i) FROM {name}")).await?,
                ["13333|1"]
            );
            let size = format!("SELECT sum(file_size_in_bytes) FROM {name}.delete_files");
            sizes.push(run(&tables, &size).await?.concat().parse::<u64>()?);
        }
        // Short pages take more space. Without settings of their own, delete files have those of
        // data files.
        assert!(sizes[1] > 2 * sizes[0], "{sizes:?}");
        assert!(sizes[2] > 2 * sizes[0], "{sizes:?}");
        assert!(sizes[3] < 2 * sizes[0], "{sizes:?}");

        // A wrong setting fails the deletes only.
        run(
            &tables,
            "ALTER TABLE t0 SET TBLPROPERTIES ('write.delete.parquet.compression-codec'='lz5')",
        )
        .await?;
        run(&tables, "INSERT INTO t0 VALUES (-1)").await?;
        match run(&tables, "DELETE FROM t0 WHERE i = 1").await {
            Ok(_) => Err("lz5 is no codec".into()),
            Err(error) => {
                let error = error.to_string();
                assert!(error.contains("codec: lz5"), "{error}");
                Ok(())
            }
        }
    })
}
