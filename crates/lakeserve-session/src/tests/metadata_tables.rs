//! The metadata tables of an Iceberg table list its manifests' entries, the files of these and
//! the rows that delete files delete, as of any snapshot or for all of them, as in Spark.

use super::tables::{Result, Tables, rows_of};

/// A table of format `version` whose partition `a` has two rows, one of them deleted, and whose
/// partition `b` was written under a second partition spec.
async fn partitioned(version: u8) -> Result<Tables> {
    let tables = Tables::with_server_rules()?;
    tables.set_text_indexes(false);
    let location = tables.dir.path().join("t");
    for statement in [
        &format!(
            "CREATE TABLE t (id BIGINT, p STRING) USING iceberg PARTITIONED BY (p) \
             LOCATION '{}' TBLPROPERTIES ('format-version' = '{version}', \
             'write.delete.mode' = 'merge-on-read')",
            location.display()
        ),
        "INSERT INTO t VALUES (1, 'a'), (2, 'a')",
        "ALTER TABLE t ADD PARTITION FIELD bucket(4, id)",
        "INSERT INTO t VALUES (6, 'b')",
        "DELETE FROM t WHERE id = 1",
    ] {
        tables.sql(statement).await?;
    }
    Ok(tables)
}

/// The rows of `sql` in the order of their text, with `s1`, `s2`, ... for the ids of the table's
/// snapshots from the oldest to the newest.
async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    let ids = snapshots(tables).await?;
    let mut rows = rows_of(&tables.sql(sql).await?)?;
    for row in &mut rows {
        for (at, id) in ids.iter().enumerate() {
            *row = row.replace(id.as_str(), &format!("s{}", at + 1));
        }
    }
    rows.sort();
    Ok(rows)
}

async fn snapshots(tables: &Tables) -> Result<Vec<String>> {
    let sql = "SELECT snapshot_id FROM t.snapshots ORDER BY committed_at";
    rows_of(&tables.sql(sql).await?)
}

#[tokio::test]
async fn entries_have_the_status_and_lineage_of_each_file() -> Result<()> {
    let tables = partitioned(2).await?;
    let columns = "status, snapshot_id, sequence_number, file_sequence_number, \
                   data_file.content, data_file.partition.p, data_file.partition.id_bucket_4, \
                   data_file.spec_id, data_file.record_count, readable_metrics.id.upper_bound";
    assert_eq!(
        rows(&tables, &format!("SELECT {columns} FROM t.entries")).await?,
        [
            "1|s1|1|1|0|a||0|2|2",
            "1|s2|2|2|0|b|1|1|1|6",
            "1|s3|3|3|1|a||0|1|",
        ]
    );
    // Only the entries of all snapshots still have the file that an overwrite took out.
    tables.sql("INSERT OVERWRITE t VALUES (7, 'c')").await?;
    let live = "SELECT status, data_file.content, data_file.partition.p FROM t.entries \
                WHERE status < 2";
    assert_eq!(rows(&tables, live).await?, ["1|0|c"]);
    let data = "SELECT DISTINCT status, data_file.partition.p FROM t.all_entries \
                WHERE data_file.content = 0";
    assert_eq!(
        rows(&tables, data).await?,
        ["1|a", "1|b", "1|c", "2|a", "2|b"]
    );
    Ok(())
}

#[tokio::test]
async fn files_are_listed_by_what_they_hold() -> Result<()> {
    let tables = partitioned(2).await?;
    let (a, b, deletes) = ("0|a|0|2", "0|b|1|1", "1|a|0|1");
    for (relation, expected) in [
        ("files", vec![a, b, deletes]),
        ("data_files", vec![a, b]),
        ("delete_files", vec![deletes]),
        ("all_files", vec![a, b, deletes]),
        ("all_data_files", vec![a, b]),
        ("all_delete_files", vec![deletes]),
    ] {
        let sql = format!("SELECT content, partition.p, spec_id, record_count FROM t.{relation}");
        assert_eq!(rows(&tables, &sql).await?, expected, "{relation}");
        let sql = format!("SELECT count(*) FROM t.{relation} WHERE partition.p = 'b'");
        let count = expected.iter().filter(|row| **row == b).count();
        assert_eq!(
            rows(&tables, &sql).await?,
            [count.to_string()],
            "{relation}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn all_manifests_lists_a_manifest_for_each_snapshot_that_has_it() -> Result<()> {
    let tables = partitioned(2).await?;
    let sql = "SELECT content, partition_spec_id, added_snapshot_id, reference_snapshot_id \
               FROM t.all_manifests";
    assert_eq!(
        rows(&tables, sql).await?,
        [
            "0|0|s1|s1",
            "0|0|s1|s2",
            "0|0|s1|s3",
            "0|1|s2|s2",
            "0|1|s2|s3",
            "1|0|s3|s3",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn partitions_sum_up_their_files() -> Result<()> {
    let tables = partitioned(2).await?;
    let sql = "SELECT partition.p, partition.id_bucket_4, spec_id, record_count, file_count, \
               position_delete_record_count, position_delete_file_count, \
               equality_delete_record_count, equality_delete_file_count, \
               last_updated_snapshot_id FROM t.partitions";
    assert_eq!(
        rows(&tables, sql).await?,
        ["a||0|2|1|1|1|0|0|s3", "b|1|1|1|1|0|0|0|0|s2"]
    );
    let updated = "SELECT p.partition.p FROM t.partitions p JOIN t.snapshots s \
                   ON p.last_updated_snapshot_id = s.snapshot_id \
                   AND p.last_updated_at = s.committed_at";
    assert_eq!(rows(&tables, updated).await?, ["a", "b"]);

    // The snapshots that expired are no longer known.
    tables
        .sql(
            "CALL spark_catalog.system.expire_snapshots(table => 't', \
             older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1)",
        )
        .await?;
    let sql = "SELECT partition.p, last_updated_at IS NULL, last_updated_snapshot_id \
               FROM t.partitions";
    assert_eq!(rows(&tables, sql).await?, ["a|false|s1", "b|true|"]);
    Ok(())
}

#[tokio::test]
async fn a_table_without_partitions_has_one_row_of_them() -> Result<()> {
    let tables = Tables::with_server_rules()?;
    tables.set_text_indexes(false);
    tables.create("t", "id BIGINT", "iceberg").await?;
    let sql = "SELECT * EXCEPT (total_data_file_size_in_bytes, last_updated_at) FROM t.partitions";
    assert_eq!(rows(&tables, sql).await?, Vec::<String>::new());
    tables.sql("INSERT INTO t VALUES (1), (2)").await?;
    assert_eq!(rows(&tables, sql).await?, ["2|1|0|0|0|0|s1"]);
    Ok(())
}

#[tokio::test]
async fn position_deletes_are_the_rows_that_delete_files_delete() -> Result<()> {
    for version in [2, 3] {
        let tables = partitioned(version).await?;
        let sql = "SELECT d.pos, d.row IS NULL, d.partition.p, d.spec_id, \
                   d.file_path = f.file_path, d.delete_file_path = g.file_path \
                   FROM t.position_deletes d, t.data_files f, t.delete_files g \
                   WHERE f.partition.p = 'a'";
        assert_eq!(rows(&tables, sql).await?, ["0|true|a|0|true|true"]);
        // A deletion vector is a part of its file.
        let sql = "SELECT d.content_offset = f.content_offset, \
                   d.content_size_in_bytes = f.content_size_in_bytes \
                   FROM t.position_deletes d, t.delete_files f";
        if version == 3 {
            assert_eq!(rows(&tables, sql).await?, ["true|true"]);
        } else {
            assert!(tables.sql(sql).await.is_err());
        }
    }
    Ok(())
}

#[tokio::test]
async fn metadata_tables_are_read_as_of_a_snapshot() -> Result<()> {
    let tables = partitioned(2).await?;
    let ids = snapshots(&tables).await?;
    for (relation, counts) in [
        ("files", ["1", "2", "3"]),
        ("entries", ["1", "2", "3"]),
        ("data_files", ["1", "2", "2"]),
        ("delete_files", ["0", "0", "1"]),
        ("manifests", ["1", "2", "3"]),
        ("partitions", ["1", "2", "2"]),
        ("position_deletes", ["0", "0", "1"]),
        // These are of the table rather than of a snapshot.
        ("snapshots", ["3", "3", "3"]),
        ("history", ["3", "3", "3"]),
        ("refs", ["1", "1", "1"]),
    ] {
        for (id, count) in ids.iter().zip(counts) {
            let sql = format!("SELECT count(*) FROM t.{relation} VERSION AS OF {id}");
            assert_eq!(
                rows_of(&tables.sql(&sql).await?)?,
                [count],
                "{relation} as of {id}"
            );
        }
    }
    let sql = format!("SELECT * FROM t.all_files VERSION AS OF {}", ids[0]);
    let error = tables.sql(&sql).await.err().ok_or("refused")?.to_string();
    assert!(
        error.contains("all_files") || error.contains("ALL_FILES"),
        "{error}"
    );
    Ok(())
}
