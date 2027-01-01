//! Iceberg's `rewrite_position_delete_files`. The expected counts, summaries and errors are those
//! of Spark 4.1.1 with Iceberg 1.11.0.

use super::local_drop::local;
use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn run(tables: &Tables, statement: &str) -> Result<Vec<String>> {
    let batches = tables
        .sql(statement)
        .await
        .map_err(|error| format!("{statement}: {error}"))?;
    rows_of(&batches)
}

async fn assert_error(tables: &Tables, options: &str, expected: &str) -> Result<()> {
    match run(tables, &call(options)).await {
        Ok(rows) => Err(format!("{options} gives {rows:?}").into()),
        Err(error) => {
            assert!(error.to_string().contains(expected), "{error}");
            Ok(())
        }
    }
}

fn call(options: &str) -> String {
    format!("CALL system.rewrite_position_delete_files(table => 't'{options})")
}

const ALL: &str = ", options => map('rewrite-all', 'true')";

/// How many files were rewritten into how many, and whether the bytes say so too.
async fn rewrite(tables: &Tables, options: &str) -> Result<(String, String)> {
    let row = run(tables, &call(options)).await?.join("");
    let fields = row.split('|').collect::<Vec<_>>();
    let [rewritten, added, rewritten_bytes, added_bytes] = fields[..] else {
        return Err(row.into());
    };
    assert_eq!(rewritten == "0", rewritten_bytes == "0", "{row}");
    assert_eq!(added == "0", added_bytes == "0", "{row}");
    Ok((rewritten.to_string(), added.to_string()))
}

fn counts(rewritten: usize, added: usize) -> (String, String) {
    (rewritten.to_string(), added.to_string())
}

/// The table `t` of three files of 1000 rows with `id` and `p = id % 2`, from which six DELETEs
/// took three rows each.
async fn table(partitioned: &str, version: u8, granularity: &str) -> Result<Tables> {
    let tables = local().await?;
    let ddl = format!(
        "CREATE TABLE t (id BIGINT, p INT) USING iceberg {partitioned} TBLPROPERTIES \
         ('format-version'='{version}', 'write.delete.mode'='merge-on-read', \
         'write.delete.granularity'='{granularity}')"
    );
    run(&tables, &ddl).await?;
    for file in 0..3 {
        let insert = format!(
            "INSERT INTO t SELECT id + {file}000, CAST(id % 2 AS INT) FROM range(0, 1000, 1, 1)"
        );
        run(&tables, &insert).await?;
    }
    for delete in 0..6 {
        let delete = format!("DELETE FROM t WHERE id % 1000 = {}", delete * 7);
        run(&tables, &delete).await?;
    }
    assert_eq!(
        run(&tables, CONTENT).await?,
        ["2982|4480185"],
        "the rows left"
    );
    Ok(tables)
}

const CONTENT: &str = "SELECT count(*), sum(id) FROM t";

/// The delete files, by partition if there are any.
const DELETE_FILES: &str = "SELECT file_format, record_count, \
    referenced_data_file IS NOT NULL FROM t.delete_files ORDER BY ALL";

const SUMMARY: &str = "SELECT operation, summary['added-position-delete-files'], \
    summary['removed-position-delete-files'], summary['added-position-deletes'], \
    summary['removed-position-deletes'], summary['total-position-deletes'], \
    summary['total-delete-files'], summary['total-records'] \
    FROM t.snapshots ORDER BY committed_at DESC LIMIT 1";

#[test]
fn many_delete_files_become_one() -> Result<()> {
    on_server_stack(|| async {
        let tables = table("", 2, "partition").await?;
        assert_eq!(
            run(&tables, DELETE_FILES).await?,
            ["PARQUET|3|false"; 6],
            "one file of each DELETE"
        );
        assert_eq!(rewrite(&tables, "").await?, counts(6, 1));
        assert_eq!(run(&tables, DELETE_FILES).await?, ["PARQUET|18|false"]);
        assert_eq!(
            run(&tables, SUMMARY).await?,
            ["replace|1|6|18|18|18|1|3000"]
        );
        assert_eq!(run(&tables, CONTENT).await?, ["2982|4480185"]);

        // One file of any size is not worth a rewrite, and there is no other snapshot.
        let snapshots = "SELECT count(*) FROM t.snapshots";
        assert_eq!(rewrite(&tables, "").await?, counts(0, 0));
        assert_eq!(run(&tables, snapshots).await?, ["10"]);
        assert_eq!(rewrite(&tables, ALL).await?, counts(1, 1));
        assert_eq!(run(&tables, snapshots).await?, ["11"]);

        // The deletes keep their age: they remove no row that is written since.
        run(&tables, "INSERT INTO t VALUES (7, 1)").await?;
        assert_eq!(run(&tables, CONTENT).await?, ["2983|4480192"]);

        // A deletion vector for each data file replaces the file in format version 3.
        run(
            &tables,
            "ALTER TABLE t SET TBLPROPERTIES ('format-version'='3')",
        )
        .await?;
        assert_eq!(rewrite(&tables, "").await?, counts(0, 0));
        assert_eq!(rewrite(&tables, ALL).await?, counts(1, 3));
        assert_eq!(run(&tables, DELETE_FILES).await?, ["PUFFIN|6|true"; 3]);
        assert_eq!(run(&tables, CONTENT).await?, ["2983|4480192"]);
        assert_eq!(rewrite(&tables, ALL).await?, counts(0, 0));
        run(&tables, "DELETE FROM t WHERE id = 1").await?;
        assert_eq!(run(&tables, CONTENT).await?, ["2982|4480191"]);
        Ok(())
    })
}

#[test]
fn a_delete_file_of_one_data_file_stays_one() -> Result<()> {
    on_server_stack(|| async {
        let tables = table("", 2, "file").await?;
        assert_eq!(run(&tables, DELETE_FILES).await?, ["PARQUET|6|true"; 3]);
        assert_eq!(rewrite(&tables, "").await?, counts(0, 0));
        assert_eq!(rewrite(&tables, ALL).await?, counts(3, 3));
        assert_eq!(run(&tables, DELETE_FILES).await?, ["PARQUET|6|true"; 3]);
        let few = ", options => map('min-input-files', '3')";
        assert_eq!(rewrite(&tables, few).await?, counts(3, 3));
        assert_eq!(run(&tables, CONTENT).await?, ["2982|4480185"]);

        // Files for whole partitions replace them once the table asks for those.
        run(
            &tables,
            "ALTER TABLE t SET TBLPROPERTIES ('write.delete.granularity'='partition')",
        )
        .await?;
        assert_eq!(rewrite(&tables, few).await?, counts(3, 1));
        assert_eq!(run(&tables, CONTENT).await?, ["2982|4480185"]);
        Ok(())
    })
}

#[test]
fn deletion_vectors_are_left_alone() -> Result<()> {
    on_server_stack(|| async {
        let tables = table("", 3, "file").await?;
        assert_eq!(run(&tables, DELETE_FILES).await?, ["PUFFIN|6|true"; 3]);
        assert_eq!(rewrite(&tables, "").await?, counts(0, 0));
        assert_eq!(rewrite(&tables, ALL).await?, counts(0, 0));
        assert_eq!(run(&tables, CONTENT).await?, ["2982|4480185"]);
        Ok(())
    })
}

#[test]
fn partitions_are_rewritten_apart() -> Result<()> {
    on_server_stack(|| async {
        let tables = table("PARTITIONED BY (p)", 2, "partition").await?;
        // Each partition has three files, which is less than `min-input-files`.
        assert_eq!(run(&tables, DELETE_FILES).await?, ["PARQUET|3|false"; 6]);
        assert_eq!(rewrite(&tables, "").await?, counts(0, 0));
        let one = ", where => 'p = 1', options => map('rewrite-all', 'true')";
        assert_eq!(rewrite(&tables, one).await?, counts(3, 1));
        let partitions = "SELECT partition.p, record_count FROM t.delete_files ORDER BY ALL";
        assert_eq!(
            run(&tables, partitions).await?,
            ["0|3", "0|3", "0|3", "1|9"]
        );
        assert_eq!(rewrite(&tables, ALL).await?, counts(4, 2));
        assert_eq!(run(&tables, CONTENT).await?, ["2982|4480185"]);

        // A condition that says nothing about partitions selects them all.
        let id = ", where => 'id = 1', options => map('rewrite-all', 'true')";
        assert_eq!(rewrite(&tables, id).await?, counts(2, 2));
        let neither = ", where => 'p = 7', options => map('rewrite-all', 'true')";
        assert_eq!(rewrite(&tables, neither).await?, counts(0, 0));

        // The deletes from data files that are gone go too.
        run(
            &tables,
            "CALL system.rewrite_data_files(table => 't', where => 'p = 1', \
             options => map('rewrite-all', 'true'))",
        )
        .await?;
        assert_eq!(run(&tables, partitions).await?, ["0|9", "1|9"]);
        assert_eq!(rewrite(&tables, ALL).await?, counts(2, 1));
        assert_eq!(run(&tables, partitions).await?, ["0|9"]);
        assert_eq!(run(&tables, CONTENT).await?, ["2982|4480185"]);
        Ok(())
    })
}

#[test]
fn options_are_checked() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        run(&tables, "CREATE TABLE t (id INT) USING iceberg").await?;
        assert_eq!(rewrite(&tables, "").await?, counts(0, 0));
        for (options, expected) in [
            (
                "'nope', 'true'",
                "Cannot use options [nope], they are not supported by the action or the rewriter \
                 BIN-PACK",
            ),
            (
                "'min-input-files', '0'",
                "'min-input-files' is set to 0 but must be > 0",
            ),
            (
                "'target-file-size-bytes', '100', 'min-file-size-bytes', '200'",
                "'target-file-size-bytes' (100) must be > 'min-file-size-bytes' (200), all new \
                 files will be smaller than the min threshold",
            ),
            (
                "'partial-progress.enabled', 'true'",
                "option 'partial-progress.enabled' is not implemented",
            ),
        ] {
            assert_error(&tables, &format!(", options => map({options})"), expected).await?;
        }
        Ok(())
    })
}

/// Deletes that commit while files are rewritten stay, whichever of the two commits first.
#[test]
fn deletes_meanwhile_are_kept() -> Result<()> {
    on_server_stack(|| async {
        for granularity in ["partition", "file"] {
            let tables = table("", 2, granularity).await?;
            // Sessions of tests do not take turns, so either side can lose many times in a row.
            let retries = "ALTER TABLE t SET TBLPROPERTIES ('commit.retry.num-retries' = '20', 'commit.retry.max-wait-ms' = '200')";
            run(&tables, retries).await?;
            let deletes = async {
                for id in 101..109 {
                    run(&tables, &format!("DELETE FROM t WHERE id = {id}")).await?;
                }
                Ok(())
            };
            let rewrites = async {
                let mut rewritten = 0;
                while rewritten < 8 {
                    match rewrite(&tables, ALL).await {
                        Ok(_) => rewritten += 1,
                        // It gives up after some attempts, and changes nothing then.
                        Err(error) if error.to_string().contains("other commits kept") => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok::<_, Box<dyn std::error::Error>>(())
            };
            futures::try_join!(deletes, rewrites)?;
            assert_eq!(
                run(&tables, CONTENT).await?,
                ["2974|4479349"],
                "{granularity}"
            );
        }
        Ok(())
    })
}
