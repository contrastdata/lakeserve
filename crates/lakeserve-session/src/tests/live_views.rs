//! Temporary views of tables that change. The expected answers are those of Spark 4.1 with Iceberg.

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// A session whose tables can have a location.
fn with_locations() -> Result<Tables> {
    let tables = Tables::new()?;
    tables.set_text_indexes(false);
    Ok(tables)
}

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

async fn run(tables: &Tables, statements: &[&str]) -> Result<()> {
    for statement in statements {
        rows(tables, statement).await?;
    }
    Ok(())
}

async fn error(tables: &Tables, sql: &str) -> Result<String> {
    match tables.sql(sql).await {
        Ok(_) => Err(format!("{sql} did not fail").into()),
        Err(error) => Ok(error.to_string()),
    }
}

#[test]
fn views_read_what_their_tables_have_now() -> Result<()> {
    on_server_stack(|| async {
        for format in ["iceberg", "parquet"] {
            let tables = with_locations()?;
            tables.create("t", "i INT, s STRING", format).await?;
            let refresh = format!("REFRESH '{}'", tables.dir.path().join("t").display());
            run(
                &tables,
                &[
                    "INSERT INTO t VALUES (1, 'a')",
                    "CREATE TEMPORARY VIEW plain AS SELECT * FROM t",
                    "CREATE TEMPORARY VIEW renamed (x, y) AS SELECT i, s FROM t WHERE i > 0",
                    "CREATE TEMPORARY VIEW nested AS SELECT p.i + 1 AS i FROM plain p \
                     WHERE EXISTS (SELECT 1 FROM renamed r WHERE r.x = p.i)",
                    "CREATE GLOBAL TEMPORARY VIEW shared AS SELECT count(*) AS n FROM t",
                    // The view keeps its name for what it read before.
                    "CREATE OR REPLACE TEMPORARY VIEW renamed AS SELECT x FROM renamed",
                    "INSERT INTO t VALUES (2, 'b')",
                    // These sessions keep file listings, unlike a server.
                    &refresh,
                ],
            )
            .await?;
            for (query, expected) in [
                ("SELECT * FROM plain ORDER BY i", &["1|a", "2|b"] as &[_]),
                ("SELECT x FROM renamed ORDER BY x", &["1", "2"]),
                ("SELECT i FROM nested ORDER BY i", &["2", "3"]),
                ("SELECT n FROM global_temp.shared", &["2"]),
                // The view and the table show the same state in one query.
                ("SELECT count(*) FROM plain JOIN t USING (i)", &["2"]),
            ] {
                assert_eq!(rows(&tables, query).await?, expected, "{format}: {query}");
            }

            // A view names its table in full, whatever the session's database is later.
            run(
                &tables,
                &[
                    "CREATE DATABASE other",
                    "USE other",
                    "INSERT INTO default.t VALUES (3, 'c')",
                    &refresh,
                ],
            )
            .await?;
            assert_eq!(
                rows(&tables, "SELECT count(*), max(s) FROM plain").await?,
                ["3|c"]
            );

            run(&tables, &["DROP TABLE default.t"]).await?;
            let message = error(&tables, "SELECT * FROM plain").await?;
            assert!(message.contains("TABLE_OR_VIEW_NOT_FOUND"), "{message}");
            run(&tables, &["DROP VIEW plain"]).await?;
        }
        Ok(())
    })
}

#[test]
fn views_of_snapshots_branches_and_metadata() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_locations()?;
        tables.create("t", "i INT", "iceberg").await?;
        run(
            &tables,
            &[
                "INSERT INTO t VALUES (1)",
                "ALTER TABLE t CREATE BRANCH b",
                "ALTER TABLE t CREATE TAG one",
                "CREATE TEMPORARY VIEW history AS SELECT count(*) AS n FROM t.snapshots",
                "CREATE TEMPORARY VIEW branch AS SELECT i FROM t.branch_b",
                "CREATE TEMPORARY VIEW version AS SELECT i FROM t VERSION AS OF 'b'",
                "CREATE TEMPORARY VIEW tag AS SELECT i FROM t VERSION AS OF 'one'",
                "CREATE TEMPORARY VIEW files AS SELECT DISTINCT _file AS file, i FROM t",
            ],
        )
        .await?;
        let location = rows(&tables, "SELECT file_path FROM t.files").await?[0].clone();
        let (location, _) = location.split_once("/data/").ok_or("no data directory")?;
        run(
            &tables,
            &[
                &format!("CREATE TEMPORARY VIEW path USING iceberg OPTIONS (path '{location}')"),
                "INSERT INTO t VALUES (2)",
                "INSERT INTO t.branch_b VALUES (3)",
            ],
        )
        .await?;
        for (query, expected) in [
            ("SELECT n FROM history", &["3"] as &[_]),
            ("SELECT i FROM branch ORDER BY i", &["1", "3"]),
            ("SELECT i FROM version ORDER BY i", &["1", "3"]),
            ("SELECT i FROM tag", &["1"]),
            ("SELECT count(DISTINCT file), sum(i) FROM files", &["2|3"]),
            ("SELECT i FROM path ORDER BY i", &["1", "2"]),
        ] {
            assert_eq!(rows(&tables, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn views_keep_their_columns() -> Result<()> {
    on_server_stack(|| async {
        let tables = with_locations()?;
        tables
            .create(
                "t",
                "i INT NOT NULL, s STRING, st STRUCT<a: INT>",
                "iceberg",
            )
            .await?;
        run(
            &tables,
            &[
                "INSERT INTO t VALUES (1, 'a', named_struct('a', 1))",
                "CREATE TEMPORARY VIEW v AS SELECT * FROM t",
                "CREATE TEMPORARY VIEW only_s AS SELECT upper(s) AS s FROM t",
                // More columns, in another order, and a column that accepts NULL now.
                "ALTER TABLE t ADD COLUMN j INT FIRST",
                "ALTER TABLE t ALTER COLUMN i DROP NOT NULL",
                "INSERT INTO t (j, i, s, st) VALUES (9, NULL, 'b', NULL)",
            ],
        )
        .await?;
        assert_eq!(
            rows(&tables, "SELECT i, s, st.a FROM v ORDER BY s").await?,
            ["1|a|1", "|b|"]
        );
        assert_eq!(
            rows(&tables, "SELECT count(*) FROM v WHERE i IS NULL").await?,
            ["1"]
        );

        run(
            &tables,
            &[
                "ALTER TABLE t ALTER COLUMN i TYPE BIGINT",
                "ALTER TABLE t ADD COLUMN st.b INT",
                "ALTER TABLE t ALTER COLUMN st.a TYPE BIGINT",
            ],
        )
        .await?;
        let message = error(&tables, "SELECT s FROM v").await?;
        assert!(
            message.contains(
                "[INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION] View `v` plan \
                 references table"
            ) && message.contains(
                "Column changes:\n\
                 - `i` type has changed from INT to BIGINT\n\
                 - `st`.`a` type has changed from INT to BIGINT\n\
                 - `st`.`b` INT has been added\n"
            ),
            "{message}"
        );
        // The columns that the other view reads are as they were.
        assert_eq!(
            rows(&tables, "SELECT s FROM only_s ORDER BY s").await?,
            ["A", "B"]
        );
        run(&tables, &["ALTER TABLE t DROP COLUMN s"]).await?;
        let message = error(&tables, "SELECT s FROM only_s").await?;
        assert!(
            message.contains("- `s` STRING has been removed"),
            "{message}"
        );
        Ok(())
    })
}
