use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::common::assert_batches_sorted_eq;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_plan::config::{PlanConfig, StoreAssignmentPolicy};

use super::tables::{Result, Tables};

impl Tables {
    fn iceberg() -> Result<Self> {
        let tables = Self::new()?;
        tables
            .session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(IcebergMetadataCache::new(
                &IcebergMetadataCacheOptions::default(),
            )));
        Ok(tables)
    }

    async fn partitioned(&self, name: &str, columns: &str, partition: &str) -> Result<()> {
        let location = self.dir.path().join(name);
        self.sql(&format!(
            "CREATE TABLE {name} ({columns}) USING iceberg PARTITIONED BY ({partition}) LOCATION '{}'",
            location.display()
        )).await?;
        Ok(())
    }
}

#[tokio::test]
async fn insert_partition_binds_static_and_dynamic_columns() -> Result<()> {
    let tables = Tables::iceberg()?;
    tables
        .partitioned("t", "id INT, p INT, q STRING, v INT", "p, q")
        .await?;
    tables
        .sql("INSERT INTO t PARTITION (p='01', q) VALUES (1, 'a', 10)")
        .await?;
    tables
        .sql("INSERT INTO t PARTITION (p=2, q='b') BY NAME SELECT 20 AS v, 2 AS id")
        .await?;
    tables
        .sql("INSERT INTO t PARTITION (p=3) (v, q, id) VALUES (30, 'c', 3)")
        .await?;
    tables
        .sql("INSERT INTO t PARTITION (p=NULL, q) VALUES (4, 'n', 40)")
        .await?;
    tables
        .sql("INSERT INTO t PARTITION (p, q) VALUES (5, 5, 'e', 50)")
        .await?;
    tables
        .sql("INSERT INTO t PARTITION (p=6, q='f') SELECT id, id FROM range(6, 7)")
        .await?;
    let rows = tables.sql("SELECT id, p, q, v FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+---+---+----+",
            "| id | p | q | v  |",
            "+----+---+---+----+",
            "| 1  | 1 | a | 10 |",
            "| 2  | 2 | b | 20 |",
            "| 3  | 3 | c | 30 |",
            "| 4  |   | n | 40 |",
            "| 5  | 5 | e | 50 |",
            "| 6  | 6 | f | 6  |",
            "+----+---+---+----+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn insert_partition_column_list_keeps_nested_position_binding() -> Result<()> {
    let tables = Tables::iceberg()?;
    tables
        .partitioned("t", "id INT, p INT, st STRUCT<a: INT, b: STRING>", "p")
        .await?;
    tables
        .sql("INSERT INTO t PARTITION (p=1) (st, id) VALUES (named_struct('b', 2, 'a', 'x'), 1)")
        .await?;
    tables.sql("INSERT INTO t PARTITION (p=2) BY NAME SELECT named_struct('b', 'y', 'a', 3) AS st, 2 AS id").await?;
    let rows = tables.sql("SELECT id, p, st.a, st.b FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+---+---+---+",
            "| id | p | a | b |",
            "+----+---+---+---+",
            "| 1  | 1 | 2 | x |",
            "| 2  | 2 | 3 | y |",
            "+----+---+---+---+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn insert_partition_casts_literals_in_ansi_mode() -> Result<()> {
    let tables = Tables::iceberg()?;
    tables
        .partitioned("t", "id INT, p INT, d DATE, b BOOLEAN", "p, d, b")
        .await?;
    tables
        .sql("INSERT INTO t PARTITION (p=-2, d=DATE '2024-01-02', b=TRUE) VALUES (1)")
        .await?;
    tables
        .sql_with_config(
            "INSERT INTO t PARTITION (p='03', d='2024-01-03', b='false') VALUES (2)",
            PlanConfig {
                ansi_mode: false,
                store_assignment_policy: StoreAssignmentPolicy::Strict,
                ..Default::default()
            },
        )
        .await?;
    let rows = tables.sql("SELECT id, p, d, b FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+----+------------+-------+",
            "| id | p  | d          | b     |",
            "+----+----+------------+-------+",
            "| 1  | -2 | 2024-01-02 | true  |",
            "| 2  | 3  | 2024-01-03 | false |",
            "+----+----+------------+-------+"
        ],
        &rows
    );
    for value in ["'bad'", "'1.5'", "'2147483648'"] {
        assert!(
            tables
                .sql_with_config(
                    &format!("INSERT INTO t PARTITION (p={value}, d=NULL, b=NULL) VALUES (3)"),
                    PlanConfig {
                        ansi_mode: false,
                        store_assignment_policy: StoreAssignmentPolicy::Legacy,
                        ..Default::default()
                    },
                )
                .await
                .is_err(),
            "invalid static value succeeded: {value}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn insert_partition_validates_target_names_and_conflicts() -> Result<()> {
    let tables = Tables::iceberg()?;
    tables.partitioned("t", "id INT, P INT", "P").await?;
    tables
        .sql("INSERT INTO t PARTITION (p=1) VALUES (1)")
        .await?;
    for sql in [
        "INSERT INTO t PARTITION (id=1) VALUES (1)",
        "INSERT INTO t PARTITION (missing=1) VALUES (1)",
        "INSERT INTO t PARTITION (p=1, P=2) VALUES (1)",
        "INSERT INTO t PARTITION (p, P) VALUES (1, 1)",
        "INSERT INTO t PARTITION (p=1) BY NAME SELECT 1 AS id, 2 AS p",
        "INSERT INTO t PARTITION (p=1) (id, p) VALUES (1, 2)",
        "INSERT INTO t PARTITION (p=1) (id, id) VALUES (1, 2)",
        "INSERT INTO t PARTITION (p=1) (id) VALUES (1, 2)",
        "INSERT INTO t PARTITION (p=1) SELECT 1, 2",
        "INSERT INTO t PARTITION (p=1 + 1) VALUES (1)",
        "INSERT OVERWRITE t PARTITION (p=1) IF NOT EXISTS VALUES (1)",
    ] {
        assert!(
            tables.sql(sql).await.is_err(),
            "invalid partition insert succeeded: {sql}"
        );
    }
    let sensitive = || PlanConfig {
        case_sensitive: true,
        ..Default::default()
    };
    assert!(
        tables
            .sql_with_config("INSERT INTO t PARTITION (p=1) VALUES (1)", sensitive())
            .await
            .is_err()
    );
    assert!(
        tables
            .sql_with_config("INSERT INTO t PARTITION (P=1) (ID) VALUES (1)", sensitive())
            .await
            .is_err()
    );
    tables
        .sql_with_config("INSERT INTO t PARTITION (P=2) (id) VALUES (2)", sensitive())
        .await?;
    tables
        .partitioned("transformed", "id INT, p INT", "bucket(4, p)")
        .await?;
    assert!(
        tables
            .sql("INSERT INTO transformed PARTITION (p=1) VALUES (1)")
            .await
            .is_err()
    );
    let rows = tables.sql("SELECT id, P FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+---+",
            "| id | P |",
            "+----+---+",
            "| 1  | 1 |",
            "| 2  | 2 |",
            "+----+---+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn insert_partition_static_overwrite_is_scoped_and_atomic() -> Result<()> {
    let tables = Tables::iceberg()?;
    tables
        .partitioned("t", "id INT, p INT, q STRING", "p, q")
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'a'), (4, NULL, 'n')")
        .await?;
    tables
        .sql("INSERT OVERWRITE t PARTITION (p=1, q) VALUES (5, 'c')")
        .await?;
    let rows = tables.sql("SELECT id FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+", "| id |", "+----+", "| 3  |", "| 4  |", "| 5  |", "+----+"
        ],
        &rows
    );
    let snapshots = tables.sql("SELECT snapshot_id FROM t.snapshots").await?;
    assert_eq!(
        snapshots.iter().map(RecordBatch::num_rows).sum::<usize>(),
        2
    );
    assert!(tables.sql("INSERT OVERWRITE t PARTITION (p=2) SELECT CAST(IF(id=5, raise_error('partition failure'), id) AS INT), 'x' FROM range(10)").await.is_err());
    assert_eq!(
        snapshots,
        tables.sql("SELECT snapshot_id FROM t.snapshots").await?
    );
    let rows = tables.sql("SELECT id FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+", "| id |", "+----+", "| 3  |", "| 4  |", "| 5  |", "+----+"
        ],
        &rows
    );
    tables
        .sql("INSERT OVERWRITE t PARTITION (p=NULL, q) SELECT 9, 'empty' WHERE false")
        .await?;
    let rows = tables.sql("SELECT id FROM t").await?;
    assert_batches_sorted_eq!(
        ["+----+", "| id |", "+----+", "| 3  |", "| 5  |", "+----+"],
        &rows
    );
    tables
        .sql("INSERT OVERWRITE t PARTITION (p, q) SELECT 9, 9, 'empty' WHERE false")
        .await?;
    assert_eq!(
        tables
            .sql("SELECT id FROM t")
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        0
    );
    Ok(())
}

#[tokio::test]
async fn insert_partition_dynamic_overwrite_only_replaces_produced_partitions() -> Result<()> {
    let tables = Tables::iceberg()?;
    tables
        .partitioned("t", "id INT, p INT, q STRING", "p, q")
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'a'), (4, NULL, 'n')")
        .await?;
    let dynamic = || PlanConfig {
        dynamic_partition_overwrite: true,
        ..Default::default()
    };
    tables
        .sql_with_config(
            "INSERT OVERWRITE t PARTITION (p=1, q) VALUES (5, 'a')",
            dynamic(),
        )
        .await?;
    tables
        .sql_with_config(
            "INSERT OVERWRITE t PARTITION (p=NULL, q) VALUES (6, 'n')",
            dynamic(),
        )
        .await?;
    tables
        .sql_with_config(
            "INSERT OVERWRITE t PARTITION (p=1, q) SELECT 9, 'empty' WHERE false",
            dynamic(),
        )
        .await?;
    let rows = tables.sql("SELECT id FROM t").await?;
    assert_batches_sorted_eq!(
        [
            "+----+", "| id |", "+----+", "| 2  |", "| 3  |", "| 5  |", "| 6  |", "+----+"
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn an_out_of_range_date_partition_does_not_hide_other_columns() -> Result<()> {
    use super::local_drop::local;
    use super::statistics_on_write::metadata;
    use super::tables::rows_of;

    let tables = local().await?;
    tables
        .sql(
            "CREATE TABLE t (id INT, d DATE) USING iceberg PARTITIONED BY (d) \
              TBLPROPERTIES ('format-version' = '3')",
        )
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, DATE '9999-12-31')")
        .await?;

    // Another engine promotes d without rewriting the existing files or manifests.
    let mut head = metadata(&tables, "default/t")?;
    let mut schema = serde_json::to_value(head.current_schema().ok_or("missing schema")?)?;
    head.current_schema_id += 1;
    schema["schema-id"] = head.current_schema_id.into();
    schema["fields"][1]["type"] = "timestamp_ns".into();
    head.schemas.push(serde_json::from_value(schema)?);
    let dir = tables.dir.path().join("default/t/metadata");
    let hint = dir.join("version-hint.text");
    let next = std::fs::read_to_string(&hint)?.trim().parse::<u64>()? + 1;
    std::fs::write(dir.join(format!("v{next}.metadata.json")), head.to_json()?)?;
    std::fs::write(hint, next.to_string())?;
    let reader = super::local_drop::local_at(&tables.dir.path().to_string_lossy()).await?;

    assert_eq!(
        rows_of(&reader.sql("SELECT id FROM t WHERE id = 1").await?)?,
        ["1"]
    );
    Ok(())
}
