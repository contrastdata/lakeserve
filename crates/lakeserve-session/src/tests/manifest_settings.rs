//! The table properties of Iceberg's metadata files: how manifests are compressed, and what a
//! snapshot's summary tells of its partitions. The expected values are those of Spark 4.1.1 with
//! Iceberg 1.11.0, except that manifests are not compressed by default.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn run(tables: &Tables, statement: &str) -> Result<Vec<String>> {
    let batches = tables
        .sql(statement)
        .await
        .map_err(|error| format!("{statement}: {error}"))?;
    rows_of(&batches)
}

/// The codec that the header of an Avro file names.
fn codec(path: &str) -> Result<String> {
    let bytes = std::fs::read(path.strip_prefix("file://").unwrap_or(path))?;
    // The length of the key tells it from `avro.codec.compression_level`.
    let key = b"\x14avro.codec";
    let start = (bytes.windows(key.len()))
        .position(|window| window == key)
        .ok_or("no codec")?
        + key.len();
    // The value's length in Avro's zigzag encoding, which takes a byte for such short names.
    let length = usize::from(*bytes.get(start).ok_or("no length")? / 2);
    let name = bytes.get(start + 1..start + 1 + length).ok_or("no name")?;
    Ok(String::from_utf8(name.to_vec())?)
}

#[test]
fn manifests_have_the_codec_of_the_table() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        for (name, properties, expected) in [
            ("t0", "", "null"),
            (
                "t4",
                ", 'write.manifest.compression-codec'='gzip'",
                "deflate",
            ),
            (
                "t1",
                ", 'write.manifest.compression-codec'='uncompressed'",
                "null",
            ),
            (
                "t2",
                ", 'write.manifest.compression-codec'='zstd', 'write.manifest.compression-level'='3'",
                "zstandard",
            ),
            (
                "t3",
                ", 'write.manifest.compression-codec'='snappy'",
                "snappy",
            ),
        ] {
            run(
                &tables,
                &format!(
                    "CREATE TABLE {name} (i INT, p INT) USING iceberg PARTITIONED BY (p) \
                     TBLPROPERTIES ('write.delete.mode'='merge-on-read', \
                     'commit.manifest.min-count-to-merge'='2'{properties})"
                ),
            )
            .await?;
            for statement in [
                format!("INSERT INTO {name} VALUES (1, 1), (2, 1), (3, 2)"),
                format!("INSERT INTO {name} VALUES (4, 2)"),
                format!("DELETE FROM {name} WHERE i = 1"),
                format!("CALL system.rewrite_manifests('{name}')"),
            ] {
                run(&tables, &statement).await?;
                let manifests = run(&tables, &format!("SELECT path FROM {name}.manifests")).await?;
                assert!(!manifests.is_empty());
                for manifest in manifests {
                    assert_eq!(codec(&manifest)?, expected, "{statement}");
                }
                let lists = format!("SELECT manifest_list FROM {name}.snapshots");
                for list in run(&tables, &lists).await? {
                    assert_eq!(codec(&list)?, "null", "{statement}");
                }
            }
            assert_eq!(
                run(&tables, &format!("SELECT * FROM {name} ORDER BY i")).await?,
                ["2|1", "3|2", "4|2"]
            );
        }
        // A table keeps manifests of other codecs than that of its new ones.
        run(
            &tables,
            "ALTER TABLE t2 SET TBLPROPERTIES ('write.manifest.compression-codec'='snappy')",
        )
        .await?;
        run(&tables, "INSERT INTO t2 VALUES (5, 3)").await?;
        assert_eq!(run(&tables, "SELECT count(*) FROM t2").await?, ["4"]);

        run(
            &tables,
            "ALTER TABLE t2 SET TBLPROPERTIES ('write.manifest.compression-codec'='lz5')",
        )
        .await?;
        match run(&tables, "INSERT INTO t2 VALUES (6, 3)").await {
            Ok(_) => return Err("lz5 is no codec".into()),
            Err(error) => assert!(
                error
                    .to_string()
                    .contains("Unsupported compression codec: lz5"),
                "{error}"
            ),
        }
        Ok(())
    })
}

#[test]
fn a_summary_describes_a_few_partitions() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run(
            &tables,
            "CREATE TABLE t (i INT, p INT, q STRING) USING iceberg \
             PARTITIONED BY (p, truncate(2, q)) TBLPROPERTIES ('write.delete.mode'='merge-on-read', \
             'format-version'='2', 'write.summary.partition-limit'='2')",
        )
        .await?;
        let summary = "SELECT k, regexp_replace(v, 'files-size=[0-9]+', 'files-size=N') \
            FROM (SELECT explode(summary) AS (k, v) FROM \
            (SELECT summary FROM t.snapshots ORDER BY committed_at DESC LIMIT 1)) \
            WHERE k LIKE '%partition%' ORDER BY k";
        let included = "partition-summaries-included|true";
        for (statement, expected) in [
            (
                "INSERT INTO t VALUES (1, 1, 'abc'), (2, 1, 'abd')",
                vec![
                    "changed-partition-count|1",
                    included,
                    "partitions.p=1/q_trunc=ab|added-data-files=1,added-records=2,added-files-size=N",
                ],
            ),
            (
                "INSERT INTO t VALUES (3, 1, 'abc'), (4, 2, 'x y/z'), (5, NULL, NULL)",
                vec!["changed-partition-count|3"],
            ),
            (
                "INSERT INTO t VALUES (6, 7, 'x=,'), (7, 8, 'é')",
                vec![
                    "changed-partition-count|2",
                    included,
                    "partitions.p=7/q_trunc=x%3D|added-data-files=1,added-records=1,added-files-size=N",
                    "partitions.p=8/q_trunc=%C3%A9|added-data-files=1,added-records=1,added-files-size=N",
                ],
            ),
            (
                "DELETE FROM t WHERE i = 1",
                vec![
                    "changed-partition-count|1",
                    included,
                    "partitions.p=1/q_trunc=ab|added-position-delete-files=1,added-delete-files=1,\
                     added-files-size=N,added-position-deletes=1",
                ],
            ),
            (
                "DELETE FROM t WHERE p = 2",
                vec![
                    "changed-partition-count|1",
                    included,
                    "partitions.p=2/q_trunc=x+|deleted-data-files=1,deleted-records=1,\
                     removed-files-size=N",
                ],
            ),
        ] {
            run(&tables, statement).await?;
            assert_eq!(run(&tables, summary).await?, expected, "{statement}");
        }
        run(
            &tables,
            "ALTER TABLE t SET TBLPROPERTIES ('write.summary.partition-limit'='0')",
        )
        .await?;
        run(&tables, "INSERT INTO t VALUES (1, 1, 'abc')").await?;
        assert_eq!(run(&tables, summary).await?, ["changed-partition-count|1"]);

        run(
            &tables,
            "CREATE TABLE u (i INT) USING iceberg \
             TBLPROPERTIES ('write.summary.partition-limit'='2')",
        )
        .await?;
        run(&tables, "INSERT INTO u VALUES (1)").await?;
        assert_eq!(
            run(&tables, &summary.replace("t.snapshots", "u.snapshots")).await?,
            ["changed-partition-count|1", included]
        );
        Ok(())
    })
}
