//! The partitions of tables of files. The expected rows and errors are Spark 4.1.1's.

use std::fs;
use std::path::Path;

use lakeserve_source::partition::DEFAULT_PARTITION;

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

async fn assert_fails(tables: &Tables, sql: &str, expected: &str) -> Result<()> {
    match rows(tables, sql).await {
        Ok(rows) => Err(format!("{sql} gave {rows:?}").into()),
        Err(error) => {
            assert!(error.to_string().contains(expected), "{error}");
            Ok(())
        }
    }
}

async fn create(tables: &Tables, name: &str, format: &str) -> Result<()> {
    let location = tables.dir.path().join(name);
    let location = location.display();
    let columns = "v INT, p INT, q STRING";
    rows(
        tables,
        &format!("CREATE TABLE {name} ({columns}) USING {format} PARTITIONED BY (p, q) LOCATION '{location}'"),
    )
    .await?;
    rows(
        tables,
        &format!(
            "INSERT INTO {name} VALUES (1, 1, 'a'), (2, 1, 'b c'), (3, 2, 'x/y'), \
             (4, 2, 'é:=%'), (5, 1, 'a')"
        ),
    )
    .await?;
    Ok(())
}

#[test]
fn directories_have_the_text_of_their_values() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let location = tables.dir.path().join("d");
        rows(
            &tables,
            &format!(
                "CREATE TABLE d (v INT, d DATE, ts TIMESTAMP, b BOOLEAN, x DOUBLE, n DECIMAL(5, 2)) \
                 USING parquet PARTITIONED BY (d, ts, b, x, n) LOCATION '{}'",
                location.display()
            ),
        )
        .await?;
        rows(
            &tables,
            "INSERT INTO d VALUES (1, DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05.5', true, 1.0D, 2.5)",
        )
        .await?;
        let partition = "d=2024-01-02/ts=2024-01-02 03%3A04%3A05.5/b=true/x=1.0/n=2.50";
        assert!(location.join("d=2024-01-02").exists());
        assert_eq!(rows(&tables, "SHOW PARTITIONS d").await?, [partition]);
        assert_eq!(
            rows(
                &tables,
                "SHOW PARTITIONS d PARTITION (ts = '2024-01-02 03:04:05.5', b = true, n = 2.5)"
            )
            .await?,
            [partition]
        );
        assert_eq!(
            rows(&tables, "SELECT v, d, string(ts), b, x, n FROM d").await?,
            ["1|2024-01-02|2024-01-02 03:04:05.5|true|1.0|2.50"]
        );
        Ok(())
    })
}

#[test]
fn partitions_are_shown() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        create(&tables, "t", "parquet").await?;
        let table = tables.dir.path().join("t");
        for no_value in ["10/q=", "2/q="].map(|x| format!("p={x}{DEFAULT_PARTITION}")) {
            copy_partition(&table, "p=1/q=a", &no_value)?;
        }
        copy_partition(&table, "p=1/q=a", &format!("p={DEFAULT_PARTITION}/q=a"))?;
        rows(&tables, "REFRESH TABLE t").await?;
        let all = [
            "p=1/q=a",
            "p=1/q=b c",
            "p=10/q=__HIVE_DEFAULT_PARTITION__",
            "p=2/q=__HIVE_DEFAULT_PARTITION__",
            "p=2/q=x%2Fy",
            "p=2/q=é%3A%3D%25",
            "p=__HIVE_DEFAULT_PARTITION__/q=a",
        ];
        for (query, expected) in [
            ("SHOW PARTITIONS t", &all[..]),
            ("SHOW PARTITIONS default.t", &all[..]),
            ("SHOW PARTITIONS t PARTITION (p = 1)", &all[..2]),
            ("SHOW PARTITIONS t PARTITION (P = '01')", &all[..2]),
            ("SHOW PARTITIONS t PARTITION (q = 'a', p = 1)", &all[..1]),
            ("SHOW PARTITIONS t PARTITION (q = NULL)", &all[2..4]),
            ("SHOW PARTITIONS t PARTITION (p = NULL)", &all[6..]),
            ("SHOW PARTITIONS t PARTITION (p = 77)", &[]),
        ] {
            assert_eq!(rows(&tables, query).await?, expected, "{query}");
        }
        assert_fails(
            &tables,
            "SHOW PARTITIONS t PARTITION (v = 1)",
            "[PARTITIONS_NOT_FOUND] The partition(s) `v`",
        )
        .await?;
        assert_fails(&tables, "SHOW PARTITIONS nope", "nope").await?;

        rows(&tables, "CREATE VIEW w AS SELECT 1 AS a").await?;
        rows(&tables, "CREATE TEMPORARY VIEW tw AS SELECT 1 AS a").await?;
        for view in ["w", "tw"] {
            for (statement, name) in [
                (format!("SHOW PARTITIONS {view}"), "SHOW PARTITIONS"),
                (format!("MSCK REPAIR TABLE {view}"), "MSCK REPAIR TABLE"),
            ] {
                let expected =
                    format!("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] '{name}' expects a table");
                assert_fails(&tables, &statement, &expected).await?;
            }
        }
        tables.create("n", "v INT", "parquet").await?;
        assert_fails(
            &tables,
            "SHOW PARTITIONS n",
            "[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY]",
        )
        .await?;
        for statement in ["MSCK REPAIR TABLE n", "ALTER TABLE n RECOVER PARTITIONS"] {
            assert_fails(&tables, statement, "[NOT_A_PARTITIONED_TABLE]").await?;
        }
        Ok(())
    })
}

/// Adds the directory of a partition, as another program would.
fn copy_partition(table: &Path, from: &str, to: &str) -> Result<()> {
    fs::create_dir_all(table.join(to))?;
    for file in fs::read_dir(table.join(from))? {
        let file = file?;
        fs::copy(file.path(), table.join(to).join(file.file_name()))?;
    }
    Ok(())
}

#[test]
fn repaired_tables_have_new_partitions() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let location = tables.dir.path().join("t");
        rows(
            &tables,
            &format!(
                "CREATE TABLE t (v INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{}'",
                location.display()
            ),
        )
        .await?;
        rows(&tables, "INSERT INTO t VALUES (1, 1)").await?;
        let mut partitions = vec!["p=1".to_string()];
        assert_eq!(rows(&tables, "SHOW PARTITIONS t").await?, partitions);
        for (p, statement) in [
            "MSCK REPAIR TABLE t",
            "REPAIR TABLE t",
            "MSCK REPAIR TABLE t SYNC PARTITIONS",
            "ALTER TABLE t RECOVER PARTITIONS",
            "REFRESH TABLE t",
        ]
        .iter()
        .enumerate()
        .map(|(index, statement)| (index + 2, statement))
        {
            copy_partition(&location, "p=1", &format!("p={p}"))?;
            rows(&tables, statement).await?;
            partitions.push(format!("p={p}"));
            assert_eq!(
                rows(&tables, "SHOW PARTITIONS t").await?,
                partitions,
                "{statement}"
            );
            assert_eq!(
                rows(&tables, "SELECT count(*), max(p) FROM t").await?,
                [format!("{p}|{p}")]
            );
        }
        Ok(())
    })
}
