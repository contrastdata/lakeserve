//! Iceberg's `rewrite_manifests`. The expected counts, summaries and errors are those of Spark
//! 4.1.1 with Iceberg 1.11.0.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

const LAST: &str = "FROM t.snapshots ORDER BY committed_at DESC LIMIT 1";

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

/// A session with the table `t`, and its rows, each of an INSERT of its own.
async fn table(ddl: &str, inserts: &[&str]) -> Result<Tables> {
    let tables = local().await?;
    run(&tables, ddl).await?;
    for values in inserts {
        run(&tables, &format!("INSERT INTO t VALUES {values}")).await?;
    }
    Ok(tables)
}

const PARTITIONED: &str = "CREATE TABLE t (i INT, p INT) USING iceberg PARTITIONED BY (p) \
    TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')";

/// The partitions that each data manifest covers, and its files.
const MANIFESTS: &str = "SELECT partition_summaries[0].lower_bound, \
    partition_summaries[0].upper_bound, existing_data_files_count, added_data_files_count \
    FROM t.manifests WHERE content = 0 ORDER BY ALL";

#[test]
fn many_manifests_become_one() -> Result<()> {
    on_server_stack(|| async {
        let rows = [
            "(0,1),(0,2),(0,3)",
            "(1,1),(1,2)",
            "(2,1),(2,2),(5,1)",
            "(3,1),(3,2),(3,0)",
        ];
        let tables = table(PARTITIONED, &[]).await?;
        let call = "CALL system.rewrite_manifests('t')";
        assert_eq!(run(&tables, call).await?, ["0|0"]);
        assert_eq!(
            run(&tables, "SELECT count(*) FROM t.snapshots").await?,
            ["0"]
        );

        for values in rows {
            run(&tables, &format!("INSERT INTO t VALUES {values}")).await?;
        }
        run(&tables, "DELETE FROM t WHERE i = 2 AND p = 1").await?;
        let select = "SELECT i, p FROM t ORDER BY ALL";
        let entries = "SELECT sequence_number, file_sequence_number, data_file.file_path \
            FROM t.entries WHERE status < 2 ORDER BY ALL";
        let before = (run(&tables, select).await?, run(&tables, entries).await?);

        assert_eq!(run(&tables, call).await?, ["4|1"]);
        let after = (run(&tables, select).await?, run(&tables, entries).await?);
        assert_eq!(before, after);
        assert_eq!(run(&tables, MANIFESTS).await?, ["0|3|10|0"]);
        let summary = "SELECT operation, summary['manifests-created'], summary['manifests-kept'], \
            summary['manifests-replaced'], summary['entries-processed'], \
            summary['changed-partition-count'], summary['total-data-files']";
        assert_eq!(
            run(&tables, &format!("{summary} {LAST}")).await?,
            ["replace|1|1|4|0|0|10"]
        );

        // Nothing is left to do, so there is no other snapshot.
        assert_eq!(run(&tables, call).await?, ["0|0"]);
        assert_eq!(
            run(&tables, "SELECT count(*) FROM t.snapshots").await?,
            ["6"]
        );
        Ok(())
    })
}

#[test]
fn a_large_manifest_is_divided_by_partitions() -> Result<()> {
    on_server_stack(|| async {
        let values = "(1,3),(1,0),(1,2),(1,1)";
        let tables = table(PARTITIONED, &[values]).await?;
        let length = run(&tables, "SELECT length FROM t.manifests").await?;
        let length: i64 = length[0].parse()?;
        let target = length / 2 + 1;
        let set = format!(
            "ALTER TABLE t SET TBLPROPERTIES ('commit.manifest.target-size-bytes'='{target}')"
        );
        run(&tables, &set).await?;
        let call = "CALL system.rewrite_manifests(table => 't', use_caching => true)";
        assert_eq!(run(&tables, call).await?, ["1|2"]);
        assert_eq!(run(&tables, MANIFESTS).await?, ["0|1|2|0", "2|3|2|0"]);
        assert_eq!(
            run(&tables, "SELECT sum(p) FROM t WHERE p > 1").await?,
            ["5"]
        );
        Ok(())
    })
}

#[test]
fn only_one_partition_spec_is_rewritten() -> Result<()> {
    on_server_stack(|| async {
        let tables = table(PARTITIONED, &["(1,1)", "(2,2)"]).await?;
        // A commit would merge the manifests of the other spec.
        let set = "ALTER TABLE t SET TBLPROPERTIES ('commit.manifest-merge.enabled'='false')";
        for ddl in [set, "ALTER TABLE t ADD PARTITION FIELD truncate(2, i)"] {
            run(&tables, ddl).await?;
        }
        for values in ["(1,2),(4,1)", "(2,2)"] {
            run(&tables, &format!("INSERT INTO t VALUES {values}")).await?;
        }
        let specs = "SELECT partition_spec_id, count(*) FROM t.manifests GROUP BY 1 ORDER BY 1";
        let call = "CALL system.rewrite_manifests(table => 't', sort_by => array('i_trunc_2'))";
        assert_eq!(run(&tables, specs).await?, ["0|2", "1|2"]);
        assert_eq!(run(&tables, call).await?, ["2|1"]);
        assert_eq!(run(&tables, specs).await?, ["0|2", "1|1"]);
        let call = "CALL system.rewrite_manifests(table => 't', spec_id => 0)";
        assert_eq!(run(&tables, call).await?, ["2|1"]);
        assert_eq!(run(&tables, specs).await?, ["0|1", "1|1"]);
        assert_eq!(
            run(&tables, "SELECT count(*), sum(i) FROM t").await?,
            ["5|10"]
        );

        let call = "CALL system.rewrite_manifests(table => 't', spec_id => 7)";
        assert_error(&tables, call, "Invalid spec id 7").await?;
        let call = "CALL system.rewrite_manifests(table => 't', sort_by => array('nope', 'p'))";
        let error = "Cannot set manifest sorting because specified field(s) [nope] were not found \
            in current partition spec [p, i_trunc_2]";
        assert_error(&tables, call, error).await
    })
}

#[test]
fn rows_keep_their_ids_and_deletes() -> Result<()> {
    on_server_stack(|| async {
        let ddl = "CREATE TABLE t (i INT) USING iceberg \
            TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read')";
        let tables = table(ddl, &["(1),(2)", "(3)"]).await?;
        run(&tables, "DELETE FROM t WHERE i = 1").await?;
        let ids = "SELECT f.data_file.first_row_id, f.sequence_number FROM t.entries f \
            WHERE f.status < 2 AND f.data_file.content = 0 ORDER BY ALL";
        let before = run(&tables, ids).await?;
        assert_eq!(
            run(&tables, "CALL system.rewrite_manifests('t')").await?,
            ["2|1"]
        );
        assert_eq!(run(&tables, ids).await?, before);
        run(&tables, "INSERT INTO t VALUES (4)").await?;
        assert_eq!(
            run(&tables, "SELECT i FROM t ORDER BY i").await?,
            ["2", "3", "4"]
        );
        Ok(())
    })
}
