//! The partitions of tables of files. The expected rows and errors are Spark 4.1.1's.

use std::fs;
use std::path::Path;

use lakeserve_plan::config::PlanConfig;
use lakeserve_source::partition::DEFAULT_PARTITION;

use super::local_drop::local;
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

const PARTITIONED: &str =
    "CREATE TABLE t (v INT, a INT, b STRING) USING parquet PARTITIONED BY (a, b)";

/// Runs a `CREATE TABLE` without a location, whose table is in the session's directory.
async fn create_managed(tables: &Tables, statement: &str) -> Result<()> {
    let config = PlanConfig {
        default_warehouse_directory: tables.dir.path().display().to_string(),
        ..Default::default()
    };
    tables.sql_with_config(statement, config).await?;
    Ok(())
}

/// A table whose files are the catalog's.
async fn managed(tables: &Tables) -> Result<()> {
    rows(tables, "DROP TABLE IF EXISTS t").await?;
    create_managed(tables, PARTITIONED).await?;
    let insert = "INSERT INTO t VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'x'), (4, NULL, 'z')";
    rows(tables, insert).await?;
    Ok(())
}

async fn values(tables: &Tables) -> Result<String> {
    Ok(rows(tables, "SELECT * FROM t ORDER BY v").await?.join(" "))
}

#[test]
fn partitions_are_dropped() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (partitions, left) in [
            ("PARTITION (a = 1, b = 'x')", "2|1|y 3|2|x 4||z"),
            ("PARTITION (B = 'x', A = '01')", "2|1|y 3|2|x 4||z"),
            ("IF EXISTS PARTITION (a = 99)", "1|1|x 2|1|y 3|2|x 4||z"),
            ("PARTITION (a = NULL, b = 'z') PURGE", "1|1|x 2|1|y 3|2|x"),
            (
                "PARTITION (a = 1, b = 'x'), PARTITION (a = 2, b = 'x')",
                "2|1|y 4||z",
            ),
            (
                "IF EXISTS PARTITION (a = 1, b = 'x'), PARTITION (a = 9, b = 'x')",
                "2|1|y 3|2|x 4||z",
            ),
            // Spark wants all columns, and Hive does not.
            ("PARTITION (a = 1)", "3|2|x 4||z"),
            ("PARTITION (b = 'x')", "2|1|y 4||z"),
        ] {
            managed(&tables).await?;
            let statement = format!("ALTER TABLE t DROP {partitions}");
            assert!(rows(&tables, &statement).await?.is_empty(), "{statement}");
            assert_eq!(values(&tables).await?, left, "{statement}");
        }
        managed(&tables).await?;
        for (partitions, expected) in [
            (
                "PARTITION (a = 1, b = 'x'), PARTITION (a = 99, b = 'x')",
                "[PARTITIONS_NOT_FOUND] The partition(s) PARTITION (`a` = 99, `b` = x) cannot be found in table `spark_catalog`.`default`.`t`.",
            ),
            (
                "PARTITION (a = NULL, b = 'x')",
                "PARTITION (`a` = __HIVE_DEFAULT_PARTITION__, `b` = x) cannot be found",
            ),
            (
                "PARTITION (c = 1)",
                "[PARTITIONS_NOT_FOUND] The partition(s) `c`",
            ),
            (
                "PARTITION (v = 1)",
                "[PARTITIONS_NOT_FOUND] The partition(s) `v`",
            ),
            ("PARTITION (a = 'q', b = 'x')", "[CAST_INVALID_INPUT]"),
            ("PARTITION (a = 1, A = 2)", "[DUPLICATE_KEY]"),
            ("PARTITION (a)", "needs a value"),
        ] {
            let statement = format!("ALTER TABLE t DROP {partitions}");
            assert_fails(&tables, &statement, expected).await?;
        }
        assert_eq!(values(&tables).await?, "1|1|x 2|1|y 3|2|x 4||z");
        Ok(())
    })
}

#[test]
fn partitions_are_emptied() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        managed(&tables).await?;
        for (partition, left) in [
            ("a = 77", "1|1|x 2|1|y 3|2|x 4||z"),
            ("a = 1, b = 'x'", "2|1|y 3|2|x 4||z"),
            ("b = 'x'", "2|1|y 4||z"),
            ("a = NULL, b = 'z'", "2|1|y"),
            ("a = 1", ""),
        ] {
            let statement = format!("TRUNCATE TABLE t PARTITION ({partition})");
            assert!(rows(&tables, &statement).await?.is_empty(), "{statement}");
            assert_eq!(values(&tables).await?, left, "{statement}");
        }
        let missing = "TRUNCATE TABLE t PARTITION (a = 77, b = 'q')";
        let expected = "[PARTITIONS_NOT_FOUND] The partition(s) PARTITION (`a` = 77, `b` = q)";
        assert_fails(&tables, missing, expected).await?;
        create_managed(&tables, "CREATE TABLE n (v INT) USING parquet").await?;
        assert_fails(
            &tables,
            "TRUNCATE TABLE n PARTITION (a = 1)",
            "Operation not allowed: TRUNCATE TABLE ... PARTITION is not supported for tables that are not partitioned",
        )
        .await?;
        Ok(())
    })
}

#[test]
fn partitions_are_renamed() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        managed(&tables).await?;
        for (from, to, renamed) in [
            ("a = 1, b = 'x'", "a = 9, b = 'w'", "1|9|w 2|1|y 3|2|x 4||z"),
            (
                "a = 1, b = 'y'",
                "b = 5, a = '03'",
                "1|9|w 2|3|5 3|2|x 4||z",
            ),
            (
                "a = NULL, b = 'z'",
                "a = 4, b = NULL",
                "1|9|w 2|3|5 3|2|x 4|4|",
            ),
        ] {
            let statement = format!("ALTER TABLE t PARTITION ({from}) RENAME TO PARTITION ({to})");
            assert!(rows(&tables, &statement).await?.is_empty(), "{statement}");
            assert_eq!(values(&tables).await?, renamed, "{statement}");
        }
        let partitions = [
            "a=2/b=x",
            "a=3/b=5",
            "a=4/b=__HIVE_DEFAULT_PARTITION__",
            "a=9/b=w",
        ];
        assert_eq!(rows(&tables, "SHOW PARTITIONS t").await?, partitions);
        for (from, to, expected) in [
            (
                "a = 1, b = 'x'",
                "a = 9, b = 'v'",
                "[PARTITIONS_NOT_FOUND] The partition(s) PARTITION (`a` = 1, `b` = x)",
            ),
            (
                "a = 2, b = 'x'",
                "a = 9, b = 'w'",
                "[PARTITIONS_ALREADY_EXIST] Cannot ADD or RENAME TO partition(s) PARTITION (`a` = 9, `b` = w)",
            ),
            (
                "a = 2, b = 'x'",
                "a = 2, b = 'x'",
                "[PARTITIONS_ALREADY_EXIST]",
            ),
            (
                "a = 2",
                "a = 3",
                "Partition spec is invalid. The spec (a) must match the partition spec (a, b) defined in table '`spark_catalog`.`default`.`t`'.",
            ),
        ] {
            let statement = format!("ALTER TABLE t PARTITION ({from}) RENAME TO PARTITION ({to})");
            assert_fails(&tables, &statement, expected).await?;
        }
        Ok(())
    })
}

#[test]
fn partitions_are_added_with_their_files() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        create(&tables, "t", "parquet").await?;
        let table = tables.dir.path().join("t");
        rows(&tables, "SHOW PARTITIONS t PARTITION (p = 1)").await?;
        let added = format!("{}/p=8/q=a", table.display());
        for (directory, statement) in [
            ("p=7/q=a", "ADD PARTITION (p = 7, q = 'a')".to_string()),
            (
                "p=8/q=a",
                format!("ADD PARTITION (p = 8, q = 'a') LOCATION '{added}'"),
            ),
            (
                "p=9/q=a",
                "ADD IF NOT EXISTS PARTITION (p = 7, q = 'a') PARTITION (q = 'a', p = '9')"
                    .to_string(),
            ),
        ] {
            copy_partition(&table, "p=1/q=a", directory)?;
            let statement = format!("ALTER TABLE t {statement}");
            rows(&tables, &statement).await?;
            let p = &directory[2..3];
            assert_eq!(
                rows(&tables, &format!("SHOW PARTITIONS t PARTITION (p = {p})")).await?,
                [directory],
                "{statement}"
            );
        }
        for (statement, expected) in [
            (
                "ADD PARTITION (p = 7)",
                "The spec (p) must match the partition spec (p, q)",
            ),
            (
                "ADD PARTITION (p = 7, c = 1)",
                "[PARTITIONS_NOT_FOUND] The partition(s) `c`",
            ),
            ("ADD PARTITION (p = 'x', q = 1)", "[CAST_INVALID_INPUT]"),
            (
                "ADD PARTITION (p = 7, q = 'a') LOCATION '/elsewhere'",
                "partitions are directories of the table, such as p=7/q=a",
            ),
            // The files of an external table are not deleted.
            ("DROP PARTITION (p = 1, q = 'a')", "the external table"),
            (
                "PARTITION (p = 1, q = 'a') RENAME TO PARTITION (p = 3, q = 'a')",
                "the external table",
            ),
        ] {
            assert_fails(&tables, &format!("ALTER TABLE t {statement}"), expected).await?;
        }
        let truncate = "TRUNCATE TABLE t PARTITION (p = 1)";
        assert_fails(&tables, truncate, "[CANNOT_TRUNCATE_EXTERNAL_TABLE]").await?;
        rows(&tables, "CREATE VIEW w AS SELECT 1 AS a").await?;
        tables.create("n", "v INT", "parquet").await?;
        let iceberg = local().await?;
        rows(&iceberg, "CREATE TABLE i (v INT) USING iceberg").await?;
        for statement in [
            "ALTER TABLE {} ADD PARTITION (a = 1)",
            "ALTER TABLE {} DROP PARTITION (a = 1)",
            "ALTER TABLE {} PARTITION (a = 1) RENAME TO PARTITION (a = 2)",
        ] {
            for (tables, table, expected) in [
                (
                    &tables,
                    "w",
                    "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'ALTER TABLE ... ",
                ),
                (&tables, "n", "[NOT_A_PARTITIONED_TABLE]"),
                (
                    &iceberg,
                    "i",
                    "[INVALID_PARTITION_OPERATION.PARTITION_MANAGEMENT_IS_UNSUPPORTED]",
                ),
            ] {
                assert_fails(tables, &statement.replace("{}", table), expected).await?;
            }
        }
        Ok(())
    })
}
