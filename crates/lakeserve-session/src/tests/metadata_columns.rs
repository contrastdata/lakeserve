//! The metadata columns of Iceberg tables, `_file`, `_pos`, `_spec_id`, `_partition`, `_row_id` and
//! `_last_updated_sequence_number`. The expected rows and errors are those of Spark 4.1.1 with
//! Iceberg 1.11.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn run(tables: &Tables, statements: &[&str]) -> Result<()> {
    for statement in statements {
        tables.sql(statement).await?;
    }
    Ok(())
}

async fn assert_rows(tables: &Tables, query: &str, expected: &[&str]) -> Result<()> {
    let result = (tables.sql(query).await).map_err(|error| format!("{query}: {error}"))?;
    assert_eq!(rows_of(&result)?, expected, "{query}");
    Ok(())
}

async fn assert_unresolved(tables: &Tables, query: &str) -> Result<()> {
    match tables.sql(query).await {
        Ok(_) => Err(format!("{query} succeeded").into()),
        Err(error) => {
            let error = error.to_string();
            assert!(
                error.contains("cannot resolve attribute"),
                "{query}: {error}"
            );
            Ok(())
        }
    }
}

/// Three files of a partitioned table, one of them with a deleted row.
async fn partitioned() -> Result<Tables> {
    let tables = local().await?;
    run(
        &tables,
        &[
            "CREATE TABLE t (i INT, s STRING, p INT) USING iceberg PARTITIONED BY (p) \
             TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')",
            "INSERT INTO t VALUES (1, 'a', 1), (2, 'b', 1), (3, 'c', 2)",
            "INSERT INTO t VALUES (4, 'd', NULL)",
            "DELETE FROM t WHERE i = 1",
        ],
    )
    .await?;
    Ok(tables)
}

#[test]
fn a_row_says_where_it_is_stored() -> Result<()> {
    on_server_stack(|| async {
        let tables = partitioned().await?;
        for (query, expected) in [
            (
                "SELECT i, _spec_id, _partition.p, _pos FROM t ORDER BY i",
                &["2|0|1|1", "3|0|2|0", "4|0||0"][..],
            ),
            (
                "SELECT *, _pos FROM t ORDER BY i",
                &["2|b|1|1", "3|c|2|0", "4|d||0"],
            ),
            ("SELECT _pos FROM t WHERE _pos > 0", &["1"]),
            ("SELECT i FROM t WHERE _pos = 0 AND p = 2", &["3"]),
            ("SELECT i FROM t WHERE _partition.p = 1", &["2"]),
            (
                "SELECT count(*), _file IS NULL FROM t GROUP BY _file IS NULL",
                &["3|false"],
            ),
            ("SELECT count(DISTINCT _file) FROM t", &["3"]),
            (
                "SELECT min(_pos), max(_pos), count(_pos), count(*) FROM t",
                &["0|1|3|3"],
            ),
            (
                "SELECT t._pos, t._partition.p FROM t ORDER BY ALL",
                &["0|", "0|2", "1|1"],
            ),
            (
                "SELECT q._pos, _spec_id FROM t AS q WHERE q.i = 2",
                &["1|0"],
            ),
            ("SELECT _POS FROM t WHERE i = 2", &["1"]),
            ("SELECT i FROM t ORDER BY _pos DESC, i LIMIT 2", &["2", "3"]),
            (
                "SELECT _pos FROM (SELECT _pos, i FROM t) ORDER BY 1",
                &["0", "0", "1"],
            ),
            (
                "SELECT a.i, b.i AS j FROM t a JOIN t b ON a._file = b._file AND a._pos = b._pos \
                 ORDER BY 1",
                &["2|2", "3|3", "4|4"],
            ),
            (
                "SELECT i FROM t WHERE EXISTS (SELECT 1 FROM range(5) r WHERE r.id = t._pos + 4) \
                 ORDER BY i",
                &["3", "4"],
            ),
            (
                "SELECT i, row_number() OVER (PARTITION BY _spec_id ORDER BY _pos DESC, i) AS n \
                 FROM t ORDER BY n",
                &["2|1", "3|2", "4|3"],
            ),
            // The files that `t.files` lists.
            (
                "SELECT count(*) FROM t JOIN t.files f ON t._file = f.file_path \
                 WHERE f.content = 0 AND t._spec_id = f.spec_id",
                &["3"],
            ),
        ] {
            assert_rows(&tables, query, expected).await?;
        }
        run(
            &tables,
            &[
                "ALTER TABLE t ADD PARTITION FIELD bucket(4, i)",
                "INSERT INTO t VALUES (9, 'z', 3)",
            ],
        )
        .await?;
        assert_rows(
            &tables,
            "SELECT i, _spec_id, _partition.p, _partition.i_bucket_4 FROM t ORDER BY i",
            &["2|0|1|", "3|0|2|", "4|0||", "9|1|3|3"],
        )
        .await
    })
}

#[test]
fn a_name_stands_for_a_metadata_column_only_where_a_table_is_read() -> Result<()> {
    on_server_stack(|| async {
        let tables = partitioned().await?;
        for query in [
            "SELECT _pos FROM (SELECT * FROM t)",
            "SELECT other._file FROM t q",
            // Lineage begins with format version 3.
            "SELECT _row_id FROM t",
            "SELECT _last_updated_sequence_number FROM t",
            "SELECT _change_type FROM t",
            "SELECT _metadata.file_path FROM t",
        ] {
            assert_unresolved(&tables, query).await?;
        }
        // No other read has them, and the columns of a query come first.
        for (query, expected) in [
            ("SELECT * FROM t WHERE _pos = 1", &["2|b|1"][..]),
            ("SELECT q.* FROM t q WHERE _pos = 1", &["2|b|1"]),
            ("SELECT _pos FROM (SELECT 7 AS _pos)", &["7"]),
            (
                "SELECT _pos FROM (SELECT i AS _pos FROM t WHERE i = 3)",
                &["3"],
            ),
            ("WITH t AS (SELECT 7 AS _pos) SELECT _pos FROM t", &["7"]),
        ] {
            assert_rows(&tables, query, expected).await?;
        }
        // A view has those that it names.
        run(
            &tables,
            &[
                "CREATE TEMPORARY VIEW v AS SELECT i, _pos AS place FROM t",
                "CREATE TEMPORARY VIEW w AS SELECT i, _pos FROM t",
                "CREATE TABLE c USING iceberg AS SELECT i, _pos AS place FROM t",
                "INSERT INTO c SELECT i + 10, _pos FROM t WHERE _pos > 0",
            ],
        )
        .await?;
        assert_rows(
            &tables,
            "SELECT * FROM v ORDER BY i",
            &["2|1", "3|0", "4|0"],
        )
        .await?;
        assert_rows(&tables, "SELECT _pos FROM w WHERE i = 2", &["1"]).await?;
        assert_rows(
            &tables,
            "SELECT * FROM c ORDER BY i",
            &["2|1", "3|0", "4|0", "12|1"],
        )
        .await?;
        assert_unresolved(&tables, "SELECT _pos FROM v").await
    })
}

#[test]
fn a_row_of_format_version_3_has_its_lineage() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run(
            &tables,
            &[
                "CREATE TABLE t (i INT, s STRING) USING iceberg \
                 TBLPROPERTIES ('format-version'='3')",
                "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
                "INSERT INTO t VALUES (3, 'c')",
                "UPDATE t SET s = 'u' WHERE i = 2",
            ],
        )
        .await?;
        let lineage = "SELECT i, _row_id, _last_updated_sequence_number FROM t ORDER BY i";
        assert_rows(&tables, lineage, &["1|0|1", "2|1|3", "3|2|2"]).await?;
        assert_rows(
            &tables,
            "SELECT s FROM t WHERE _last_updated_sequence_number > 2",
            &["u"],
        )
        .await?;
        let first = rows_of(
            &tables
                .sql("SELECT min_by(snapshot_id, committed_at) FROM t.snapshots")
                .await?,
        )?;
        assert_rows(
            &tables,
            &format!("SELECT i, _row_id FROM t VERSION AS OF {}", first[0]),
            &["1|0", "2|1"],
        )
        .await?;
        // A table without partitions has none to give.
        assert_rows(
            &tables,
            "SELECT i, _spec_id, _partition IS NULL FROM t ORDER BY i",
            &["1|0|true", "2|0|true", "3|0|true"],
        )
        .await
    })
}

#[test]
fn rows_that_writers_moved_keep_their_lineage() -> Result<()> {
    on_server_stack(|| async {
        for mode in ["copy-on-write", "merge-on-read"] {
            let tables = local().await?;
            run(
                &tables,
                &[
                    &format!(
                        "CREATE TABLE t (i INT, s STRING) USING iceberg TBLPROPERTIES \
                         ('format-version'='3', 'write.update.mode'='{mode}', \
                         'write.delete.mode'='{mode}')"
                    ),
                    "INSERT INTO t SELECT id, 'a' FROM range(6)",
                    "DELETE FROM t WHERE i = 1",
                    "UPDATE t SET s = 'b' WHERE i = 4",
                ],
            )
            .await?;
            assert_rows(
                &tables,
                "SELECT i, s FROM t WHERE _row_id <> i ORDER BY i",
                &[],
            )
            .await?;
            assert_rows(
                &tables,
                "SELECT i, _last_updated_sequence_number FROM t ORDER BY i",
                &["0|1", "2|1", "3|1", "4|3", "5|1"],
            )
            .await?;
        }
        Ok(())
    })
}
