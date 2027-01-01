//! Iceberg's `add_files`. The expected rows, counts and errors are those of Spark 4.1.1 with
//! Iceberg 1.11.0, except that `changed_partition_count` is known here.

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, TimestampMillisecondArray};
use datafusion::parquet::arrow::ArrowWriter;

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn run(tables: &Tables, statement: &str) -> Result<Vec<String>> {
    let batches = tables
        .sql(statement)
        .await
        .map_err(|error| format!("{statement}: {error}"))?;
    rows_of(&batches)
}

async fn assert_error(tables: &Tables, statement: &str, expected: &str) -> Result<()> {
    match run(tables, statement).await {
        Ok(rows) => Err(format!("{statement} gives {rows:?}").into()),
        Err(error) => {
            assert!(error.to_string().contains(expected), "{error}");
            Ok(())
        }
    }
}

fn write(path: &Path, batch: &RecordBatch) -> Result<()> {
    std::fs::create_dir_all(path.parent().ok_or("no directory")?)?;
    let mut writer = ArrowWriter::try_new(std::fs::File::create(path)?, batch.schema(), None)?;
    writer.write(batch)?;
    writer.close()?;
    Ok(())
}

/// A session, and the directory that its Parquet files and tables are in.
struct Lake {
    tables: Tables,
    files: tempfile::TempDir,
}

impl Lake {
    fn new() -> Result<Self> {
        let tables = Tables::new()?;
        // It gives the session the cache of metadata that writes need.
        tables.set_text_indexes(false);
        Ok(Self {
            tables,
            files: tempfile::tempdir()?,
        })
    }

    async fn create(&self, name: &str, columns: &str, clauses: &str) -> Result<()> {
        let location = self.files.path().join("tables").join(name);
        let ddl = format!(
            "CREATE TABLE {name} ({columns}) USING iceberg LOCATION '{}' {clauses}",
            location.display()
        );
        run(&self.tables, &ddl).await?;
        Ok(())
    }

    /// Writes the rows of `query` to a Parquet file without field IDs.
    async fn write(&self, file: &str, query: &str) -> Result<()> {
        let batches = self.tables.sql(query).await?;
        write(&self.files.path().join(file), &batches[0])
    }

    fn call(&self, table: &str, source: &str, arguments: &str) -> String {
        format!(
            "CALL system.add_files(table => '{table}', \
             source_table => '`parquet`.`{}/{source}`'{arguments})",
            self.files.path().display()
        )
    }

    async fn add(&self, table: &str, source: &str, arguments: &str) -> Result<Vec<String>> {
        run(&self.tables, &self.call(table, source, arguments)).await
    }

    async fn rows(&self, query: &str) -> Result<Vec<String>> {
        run(&self.tables, query).await
    }

    async fn assert_refused(
        &self,
        table: &str,
        source: &str,
        arguments: &str,
        expected: &str,
    ) -> Result<()> {
        assert_error(&self.tables, &self.call(table, source, arguments), expected).await
    }
}

#[test]
fn files_become_part_of_the_table() -> Result<()> {
    on_server_stack(|| async {
        let lake = Lake::new()?;
        let row = "CAST(1.50 AS DECIMAL(3,2)) AS d, CAST('NaN' AS DOUBLE) AS f";
        lake.write(
            "plain/a.parquet",
            &format!("SELECT 1 AS i, 'a' AS s, {row}"),
        )
        .await?;
        lake.write(
            "plain/b.parquet",
            &format!("SELECT 2 AS i, 'b' AS s, {row}"),
        )
        .await?;
        // Spark looks neither at hidden files nor below other directories.
        for hidden in [
            "plain/_tmp.parquet",
            "plain/.c.parquet",
            "plain/sub/d.parquet",
        ] {
            lake.write(hidden, "SELECT 9 AS i").await?;
        }
        std::fs::write(lake.files.path().join("plain/_SUCCESS"), "")?;

        // `i` is an INT in the files, and they have no `more`.
        lake.create(
            "t",
            "i BIGINT, s STRING, d DECIMAL(10,2), f DOUBLE, more INT",
            "",
        )
        .await?;
        run(&lake.tables, "INSERT INTO t VALUES (0, 'z', 0, 0, 7)").await?;
        assert_eq!(lake.add("t", "plain", "").await?, ["2|1"]);
        let all = "SELECT i, s, d, more FROM t ORDER BY i";
        let rows = ["0|z|0.00|7", "1|a|1.50|", "2|b|1.50|"];
        assert_eq!(lake.rows(all).await?, rows);
        assert_eq!(lake.rows("SELECT s FROM t WHERE i > 1").await?, ["b"]);
        assert_eq!(
            lake.rows("SELECT i FROM t WHERE isnan(f) ORDER BY i")
                .await?,
            ["1", "2"]
        );
        assert_eq!(
            lake.rows(
                "SELECT readable_metrics.i.lower_bound AS i_lower_bound, readable_metrics.s.upper_bound AS s_upper_bound, \
                 readable_metrics.d.lower_bound AS d_lower_bound, readable_metrics.f.upper_bound AS f_upper_bound, \
                 readable_metrics.f.value_count, record_count FROM t.files ORDER BY ALL"
            )
            .await?,
            ["0|z|0.00|0.0|1|1", "1|a|1.50||1|1", "2|b|1.50||1|1"]
        );
        assert_eq!(
            lake.rows(
                "SELECT operation, summary['added-data-files'], summary['total-records'] \
                 FROM t.snapshots ORDER BY committed_at DESC LIMIT 1"
            )
            .await?,
            ["append|2|3"]
        );

        let again = "Cannot complete import because data files to be imported already exist";
        lake.assert_refused("t", "plain", "", again).await?;
        let force = ", check_duplicate_files => false, parallelism => 1";
        assert_eq!(lake.add("t", "plain", force).await?, ["2|1"]);
        assert_eq!(lake.rows("SELECT count(*) FROM t").await?, ["5"]);

        // The files are as good as any: a rename, a delete and a rewrite keep their rows.
        for statement in [
            "ALTER TABLE t RENAME COLUMN s TO renamed",
            "DELETE FROM t WHERE i = 1",
            "CALL system.rewrite_data_files('t', options => map('rewrite-all', 'true'))",
        ] {
            run(&lake.tables, statement).await?;
            assert_eq!(
                lake.rows("SELECT i FROM t WHERE i <> 1 ORDER BY i").await?,
                ["0", "2", "2"],
                "{statement}"
            );
        }
        assert_eq!(
            lake.rows("SELECT i, renamed FROM t ORDER BY i").await?,
            ["0|z", "2|b", "2|b"]
        );
        Ok(())
    })
}

#[test]
fn directories_give_the_partitions() -> Result<()> {
    on_server_stack(|| async {
        let lake = Lake::new()?;
        for (directory, i) in [
            ("p=__HIVE_DEFAULT_PARTITION__/q=2024-01-01", 1),
            ("p=a b%2Fc/q=2024-01-02", 2),
            ("p=x%3Dy/q=__HIVE_DEFAULT_PARTITION__", 3),
        ] {
            lake.write(
                &format!("two/{directory}/f.parquet"),
                &format!("SELECT {i} AS i"),
            )
            .await?;
        }
        let columns = "i INT, p STRING, q DATE";
        lake.create("t", columns, "PARTITIONED BY (p, q)").await?;
        let filter = ", partition_filter => map('q', '2024-01-02')";
        assert_eq!(lake.add("t", "two", filter).await?, ["1|1"]);
        assert_eq!(lake.rows("SELECT * FROM t").await?, ["2|a b/c|2024-01-02"]);

        let table = "t is partitioned but the specified partition filter refers to columns that \
            are not partitioned: [nope] . Valid partition columns: [p, q]";
        for (filter, error) in [
            (", partition_filter => map('nope', '1')", table),
            (
                ", partition_filter => map('p', 'z')",
                "Cannot find any matching partitions in table",
            ),
            ("", "data files to be imported already exist"),
        ] {
            lake.assert_refused("t", "two", filter, error).await?;
        }
        let filter = ", partition_filter => map('P', 'x=y')";
        assert_eq!(lake.add("t", "two", filter).await?, ["1|1"]);

        lake.create("u", columns, "PARTITIONED BY (p, q)").await?;
        assert_eq!(lake.add("u", "two", "").await?, ["3|3"]);
        assert_eq!(
            lake.rows("SELECT * FROM u ORDER BY i").await?,
            ["1||2024-01-01", "2|a b/c|2024-01-02", "3|x=y|"]
        );
        assert_eq!(
            lake.rows("SELECT i FROM u WHERE q > DATE'2023-01-01' AND p IS NULL")
                .await?,
            ["1"]
        );

        // Files of an earlier partition spec.
        lake.create("v", columns, "PARTITIONED BY (p, q)").await?;
        run(
            &lake.tables,
            "ALTER TABLE v ADD PARTITION FIELD bucket(4, i)",
        )
        .await?;
        assert_eq!(lake.add("v", "two", "").await?, ["3|3"]);
        assert_eq!(
            lake.rows("SELECT DISTINCT spec_id FROM v.files").await?,
            ["0"]
        );
        assert_eq!(lake.rows("SELECT i FROM v WHERE p = 'x=y'").await?, ["3"]);

        lake.create("w", "i INT, p INT, q DATE", "PARTITIONED BY (p, q)")
            .await?;
        let error = "[INVALID_PARTITION_VALUE] Failed to cast value 'a b/c' to data type \"int\" \
            for partition column `p`";
        lake.assert_refused("w", "two", "", error).await?;

        let no_spec = "that matches the partition columns ([p, q]) in input table";
        lake.create("n", columns, "").await?;
        lake.assert_refused("n", "two", "", no_spec).await?;
        lake.create("b", columns, "PARTITIONED BY (bucket(4, p), q)")
            .await?;
        lake.assert_refused("b", "two", "", no_spec).await?;
        lake.write("plain/a.parquet", "SELECT 1 AS i").await?;
        let no_spec = "that matches the partition columns ([]) in input table";
        lake.assert_refused("t", "plain", "", no_spec).await?;
        let filter = ", partition_filter => map('p', '1')";
        let error = "Cannot use partition filter with an unpartitioned table";
        lake.assert_refused("n", "plain", filter, error).await
    })
}

/// The footer's numbers bound a column only where they are of its type. Milliseconds read as
/// microseconds would rule the file out.
#[test]
fn statistics_of_another_unit_rule_no_file_out() -> Result<()> {
    on_server_stack(|| async {
        let lake = Lake::new()?;
        let millis = Arc::new(TimestampMillisecondArray::from(vec![1_704_164_645_000]));
        let batch = RecordBatch::try_from_iter([("at", millis as _)])?;
        write(&lake.files.path().join("millis/a.parquet"), &batch)?;
        lake.write(
            "micros/a.parquet",
            "SELECT TIMESTAMP_NTZ'2024-01-02 03:04:05' AS at",
        )
        .await?;
        for (source, bound) in [("millis", ""), ("micros", "2024-01-02T03:04:05")] {
            lake.create(source, "at TIMESTAMP_NTZ", "").await?;
            assert_eq!(lake.add(source, source, "").await?, ["1|1"]);
            assert_eq!(
                lake.rows(&format!(
                    "SELECT count(*), max(at) = TIMESTAMP_NTZ'2024-01-02 03:04:05' \
                     FROM {source} WHERE at > TIMESTAMP_NTZ'2024-01-01 00:00:00'"
                ))
                .await?,
                ["1|true"]
            );
            assert_eq!(
                lake.rows(&format!(
                    "SELECT readable_metrics.at.lower_bound FROM {source}.files"
                ))
                .await?,
                [bound]
            );
        }
        Ok(())
    })
}

#[test]
fn sources_are_parquet_files_in_the_tables_store() -> Result<()> {
    on_server_stack(|| async {
        let lake = Lake::new()?;
        lake.create("t", "i INT", "").await?;
        let source = lake.files.path().join("stored");
        run(
            &lake.tables,
            &format!(
                "CREATE TABLE stored (i INT) USING parquet LOCATION '{}'",
                source.display()
            ),
        )
        .await?;
        run(&lake.tables, "INSERT INTO stored VALUES (1), (2)").await?;
        let call = |source: &str| {
            format!("CALL system.add_files(table => 't', source_table => '{source}')")
        };
        run(&lake.tables, &call("stored")).await?;
        assert_eq!(lake.rows("SELECT i FROM t ORDER BY i").await?, ["1", "2"]);
        for (source, error) in [
            (
                "t",
                "reads tables of Parquet files, and t is stored as iceberg",
            ),
            ("nope", "nope"),
            ("parquet.`/no/such/directory`", "Path does not exist"),
            ("parquet.`relative`", "give the URL of their directory"),
            ("parquet.`s3://elsewhere/x`", "they must be in file://"),
            ("orc.`/x`", "add_files reads Parquet files, and not orc"),
            (
                "a b c",
                "Cannot parse identifier for parameter 'source_table': a b c",
            ),
        ] {
            assert_error(&lake.tables, &call(source), error).await?;
        }
        std::fs::create_dir_all(lake.files.path().join("text"))?;
        std::fs::write(lake.files.path().join("text/a.csv"), "1,2,3,4,5,6,7")?;
        let error = "Cannot read the Parquet footer of";
        lake.assert_refused("t", "text", "", error).await?;
        assert_eq!(lake.rows("SELECT count(*) FROM t").await?, ["2"]);
        Ok(())
    })
}
