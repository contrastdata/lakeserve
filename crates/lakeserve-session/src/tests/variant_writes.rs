//! Row-level writes of variant columns in Iceberg tables: values computed from each row, which
//! are written as structs whose fields the table declares required.

use std::sync::Arc;

use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn update_and_merge_write_variants_computed_from_rows() -> Result<()> {
    for mode in ["copy-on-write", "merge-on-read"] {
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
            .sql(&format!(
                "CREATE TABLE t (id BIGINT, j VARIANT) USING iceberg LOCATION '{}' \
                 TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = '{mode}', \
                 'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}')",
                tables.dir.path().join("t").display()
            ))
            .await?;
        tables
            .sql(
                "INSERT INTO t SELECT id, parse_json(concat('{\"a\":', CAST(id AS STRING), '}')) \
                 FROM range(0, 6)",
            )
            .await?;
        tables
            .sql(
                "UPDATE t SET j = parse_json(concat('{\"u\":', CAST(id * 10 AS STRING), '}')) \
                 WHERE id < 2",
            )
            .await?;
        tables
            .sql(
                "MERGE INTO t USING (SELECT id FROM range(4, 8)) s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE \
                 SET j = parse_json(concat('{\"m\":', CAST(s.id AS STRING), '}')) \
                 WHEN NOT MATCHED THEN INSERT (id, j) \
                 VALUES (s.id, parse_json(concat('{\"i\":', CAST(s.id AS STRING), '}')))",
            )
            .await?;
        let mut rows = rows_of(&tables.sql("SELECT id, variant_to_json(j) FROM t").await?)?;
        rows.sort_unstable_by_key(|row| {
            row.split('|').next().and_then(|id| id.parse::<i64>().ok())
        });
        assert_eq!(
            rows,
            [
                r#"0|{"u":0}"#,
                r#"1|{"u":10}"#,
                r#"2|{"a":2}"#,
                r#"3|{"a":3}"#,
                r#"4|{"m":4}"#,
                r#"5|{"m":5}"#,
                r#"6|{"i":6}"#,
                r#"7|{"i":7}"#,
            ],
            "{mode}"
        );
    }
    Ok(())
}
