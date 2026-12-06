//! `rewrite_data_files` and `rewrite_manifests` on tables in a temporary directory: the rows of
//! every snapshot stay what they were, and the files become what the options ask for.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use lakeserve_iceberg::SnapshotUpdateKind;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_iceberg::physical_plan::{
    IcebergCommitExec, IcebergEqualityDeleteWriterExec, IcebergWriterExecOptions,
    prepare_iceberg_write_context,
};
use lakeserve_iceberg::table::Table;
use lakeserve_plan::config::PlanConfig;
use lakeserve_source::datasource::PhysicalSinkMode;
use url::Url;

use super::tables::{Result, Tables, rows_of};

/// How a table's rows are deleted before a rewrite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Deletes {
    None,
    /// `DELETE` that rewrites data files.
    CopyOnWrite,
    /// `DELETE` that writes position delete files in format version 2 and deletion vectors in
    /// format version 3.
    MergeOnRead,
    /// Equality delete files, as another engine writes them.
    Equality,
}

/// A table `t (id, p, v)`, partitioned by `p` or not.
#[derive(Clone, Copy, Debug)]
struct Shape {
    version: u8,
    partitioned: bool,
    deletes: Deletes,
}

impl Shape {
    /// Every format version, partitioned and not, with each kind of delete; Lakeserve writes
    /// equality deletes into unpartitioned tables only.
    fn all() -> Vec<Self> {
        let mut shapes = vec![];
        for version in [2, 3] {
            for partitioned in [false, true] {
                for deletes in [Deletes::None, Deletes::MergeOnRead, Deletes::Equality] {
                    if !(partitioned && deletes == Deletes::Equality) {
                        shapes.push(Self {
                            version,
                            partitioned,
                            deletes,
                        });
                    }
                }
            }
        }
        shapes
    }

    fn partitions(self) -> usize {
        if self.partitioned { 2 } else { 1 }
    }

    async fn table(self) -> Result<Tables> {
        self.table_with("").await
    }

    /// The empty table, with more table properties.
    async fn table_with(self, properties: &str) -> Result<Tables> {
        let tables = Tables::new()?;
        tables
            .session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(IcebergMetadataCache::new(
                &IcebergMetadataCacheOptions::default(),
            )));
        let mode = match self.deletes {
            Deletes::MergeOnRead => "merge-on-read",
            _ => "copy-on-write",
        };
        tables
            .sql(&format!(
                "CREATE TABLE t (id BIGINT, p BIGINT, v STRING) USING iceberg {} LOCATION '{}' \
                 TBLPROPERTIES ('format-version' = '{}', 'write.delete.mode' = '{mode}', \
                 'write.update.mode' = '{mode}', 'write.merge.mode' = '{mode}'{properties})",
                if self.partitioned {
                    "PARTITIONED BY (p)"
                } else {
                    ""
                },
                tables.dir.path().join("t").display(),
                self.version,
            ))
            .await?;
        Ok(tables)
    }

    /// Deletes the rows of `t` that match `predicate`, as the shape deletes rows.
    async fn delete(self, tables: &Tables, predicate: &str) -> Result<()> {
        match self.deletes {
            Deletes::Equality => equality_delete(tables, predicate).await,
            _ => {
                tables
                    .sql(&format!("DELETE FROM t WHERE {predicate}"))
                    .await?;
                Ok(())
            }
        }
    }

    /// Six inserts of twenty rows, a seventh between two deletes, and so files with no delete,
    /// with one and with two.
    async fn filled(self) -> Result<Tables> {
        self.filled_with("").await
    }

    /// Such a table, with more table properties.
    async fn filled_with(self, properties: &str) -> Result<Tables> {
        let tables = self.table_with(properties).await?;
        for insert in 0..6 {
            insert_rows(&tables, insert * 20, insert * 20 + 20).await?;
        }
        if self.deletes != Deletes::None {
            self.delete(&tables, "id % 7 = 3").await?;
        }
        insert_rows(&tables, 120, 140).await?;
        if self.deletes != Deletes::None {
            self.delete(&tables, "id % 11 = 5").await?;
        }
        Ok(tables)
    }
}

/// Inserts the rows of the ids from `from` up to `to`, half of them in each partition.
async fn insert_rows(tables: &Tables, from: i64, to: i64) -> Result<()> {
    tables
        .sql(&format!(
            "INSERT INTO t SELECT id, id % 2, concat('v', id) FROM range({from}, {to})"
        ))
        .await?;
    Ok(())
}

/// Commits an equality delete file of the rows of `t` that match `predicate`.
async fn equality_delete(tables: &Tables, predicate: &str) -> Result<()> {
    let table_url = Url::from_directory_path(tables.dir.path().join("t"))
        .map_err(|()| "the table's directory is no URL")?;
    let state = tables.session.state();
    let table = Table::load(&state, table_url.clone()).await?;
    let rows = tables
        .dataframe(
            &format!("SELECT id, p, v FROM t WHERE {predicate}"),
            PlanConfig::default(),
        )
        .await?
        .create_physical_plan()
        .await?;
    // The writer takes the columns in the table's types: strings, not views of them.
    let columns = rows
        .schema()
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let column = Arc::new(Column::new(field.name(), index)) as Arc<dyn PhysicalExpr>;
            let column = match field.data_type() {
                DataType::Utf8View => Arc::new(CastExpr::new(column, DataType::Utf8, None)) as _,
                _ => column,
            };
            (column, field.name().clone())
        })
        .collect::<Vec<_>>();
    let rows: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        columns,
        Arc::new(CoalescePartitionsExec::new(rows)),
    )?);
    let context = prepare_iceberg_write_context(
        &table_url,
        Some(table.metadata()),
        &IcebergWriterExecOptions::default(),
        &[],
        &PhysicalSinkMode::Append,
        rows.schema().as_ref(),
    )?;
    let writer = IcebergEqualityDeleteWriterExec::new(
        rows,
        table_url.clone(),
        vec![],
        None,
        None,
        context,
        None,
    )?;
    let commit = IcebergCommitExec::new(
        Arc::new(writer),
        table_url,
        None,
        SnapshotUpdateKind::RowDelta,
    );
    collect(Arc::new(commit), tables.session.task_ctx()).await?;
    Ok(())
}

/// The rows of a query, sorted.
async fn sorted(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    let mut rows = rows_of(&tables.sql(sql).await?)?;
    rows.sort_unstable();
    Ok(rows)
}

/// The rows of `t`.
async fn content(tables: &Tables) -> Result<Vec<String>> {
    sorted(tables, "SELECT id, p, v FROM t").await
}

/// The snapshots of `t`, oldest first.
async fn snapshots(tables: &Tables) -> Result<Vec<String>> {
    rows_of(
        &tables
            .sql("SELECT snapshot_id FROM t.snapshots ORDER BY committed_at")
            .await?,
    )
}

/// The rows of `t` in each of its snapshots.
async fn history(tables: &Tables) -> Result<Vec<(String, Vec<String>)>> {
    let mut history = vec![];
    for snapshot in snapshots(tables).await? {
        let rows = sorted(
            tables,
            &format!("SELECT id, p, v FROM t VERSION AS OF {snapshot}"),
        )
        .await?;
        history.push((snapshot, rows));
    }
    Ok(history)
}

/// A data file of the current snapshot of `t`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct File {
    path: String,
    size: i64,
    records: i64,
}

/// The data files of the current snapshot of `t`, by path.
async fn data_files(tables: &Tables) -> Result<Vec<File>> {
    let mut files = vec![];
    for row in sorted(
        tables,
        "SELECT file_path, file_size_in_bytes, record_count FROM t.files WHERE content = 0",
    )
    .await?
    {
        let mut values = row.split('|');
        let mut next = || values.next().ok_or("a file misses a column");
        files.push(File {
            path: next()?.to_string(),
            size: next()?.parse()?,
            records: next()?.parse()?,
        });
    }
    Ok(files)
}

fn paths(files: &[File]) -> BTreeSet<&str> {
    files.iter().map(|file| file.path.as_str()).collect()
}

/// How many delete files the current snapshot of `t` has.
async fn delete_files(tables: &Tables) -> Result<usize> {
    Ok(
        sorted(tables, "SELECT file_path FROM t.files WHERE content <> 0")
            .await?
            .len(),
    )
}

/// What a call of `rewrite_data_files` reports.
#[derive(Debug, PartialEq, Eq)]
struct Rewritten {
    rewritten_files: i64,
    added_files: i64,
    rewritten_bytes: i64,
    failed_files: i64,
    removed_delete_files: i64,
}

impl Rewritten {
    const NOTHING: Self = Self {
        rewritten_files: 0,
        added_files: 0,
        rewritten_bytes: 0,
        failed_files: 0,
        removed_delete_files: 0,
    };
}

fn call(arguments: &str) -> String {
    format!("CALL spark_catalog.system.rewrite_data_files(table => 't'{arguments})")
}

/// Calls `rewrite_data_files` on `t` with more `arguments`.
async fn rewrite(tables: &Tables, arguments: &str) -> Result<Rewritten> {
    let rows = rows_of(&tables.sql(&call(arguments)).await?)?;
    let [row] = rows.as_slice() else {
        return Err(format!("rewrite_data_files returns one row, not {rows:?}").into());
    };
    let counts = row
        .split('|')
        .map(str::parse)
        .collect::<std::result::Result<Vec<i64>, _>>()?;
    let [
        rewritten_files,
        added_files,
        rewritten_bytes,
        failed_files,
        removed_delete_files,
    ] = counts.as_slice()
    else {
        return Err(format!("rewrite_data_files returns five counts, not {row}").into());
    };
    Ok(Rewritten {
        rewritten_files: *rewritten_files,
        added_files: *added_files,
        rewritten_bytes: *rewritten_bytes,
        failed_files: *failed_files,
        removed_delete_files: *removed_delete_files,
    })
}

/// The files under the table's `data` directory.
fn stored_data_files(tables: &Tables) -> Result<BTreeSet<String>> {
    let mut files = BTreeSet::new();
    let mut directories = vec![tables.dir.path().join("t").join("data")];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                directories.push(entry.path());
            } else {
                files.insert(entry.path().display().to_string());
            }
        }
    }
    Ok(files)
}

#[tokio::test]
async fn a_rewrite_keeps_the_rows_of_every_snapshot() -> Result<()> {
    for shape in Shape::all() {
        let tables = shape.filled().await?;
        let before = content(&tables).await?;
        let snapshots_before = history(&tables).await?;
        let files_before = data_files(&tables).await?;
        let deletes_before = delete_files(&tables).await?;
        assert_eq!(
            deletes_before > 0,
            matches!(shape.deletes, Deletes::MergeOnRead | Deletes::Equality),
            "{shape:?}"
        );

        // The position deletes and deletion vectors of a rewritten file go with it; equality
        // deletes stay, and apply to no row of the new files.
        let removed_deletes = match shape.deletes {
            Deletes::MergeOnRead => deletes_before,
            _ => 0,
        };
        let rewritten = rewrite(&tables, ", options => map('rewrite-all', 'true')").await?;
        let files = data_files(&tables).await?;
        assert_eq!(
            rewritten,
            Rewritten {
                rewritten_files: files_before.len() as i64,
                added_files: shape.partitions() as i64,
                rewritten_bytes: files_before.iter().map(|file| file.size).sum(),
                failed_files: 0,
                removed_delete_files: removed_deletes as i64,
            },
            "{shape:?}"
        );
        assert_eq!(
            delete_files(&tables).await?,
            deletes_before - removed_deletes,
            "{shape:?}"
        );
        assert_eq!(files.len(), shape.partitions(), "{shape:?}");
        assert!(
            paths(&files).is_disjoint(&paths(&files_before)),
            "{shape:?}"
        );
        assert_eq!(
            files.iter().map(|file| file.records).sum::<i64>(),
            before.len() as i64,
            "the new files hold the live rows alone: {shape:?}"
        );
        assert_eq!(content(&tables).await?, before, "{shape:?}");

        let snapshots = history(&tables).await?;
        assert_eq!(snapshots.len(), snapshots_before.len() + 1, "{shape:?}");
        assert_eq!(
            snapshots[..snapshots_before.len()],
            snapshots_before,
            "{shape:?}"
        );
        assert_eq!(snapshots[snapshots_before.len()].1, before, "{shape:?}");
        assert_eq!(
            rows_of(
                &tables
                    .sql("SELECT operation FROM t.snapshots ORDER BY committed_at DESC LIMIT 1")
                    .await?
            )?,
            ["replace"],
            "{shape:?}"
        );

        // The rewritten files take deletes and writes as any other file does.
        if shape.deletes == Deletes::None {
            tables.sql("DELETE FROM t WHERE id % 5 = 1").await?;
        } else {
            shape.delete(&tables, "id % 5 = 1").await?;
        }
        tables
            .sql("UPDATE t SET v = concat(v, '!') WHERE id % 4 = 2")
            .await?;
        insert_rows(&tables, 140, 150).await?;
        let mut expected = before
            .iter()
            .filter_map(|row| {
                let (id, rest) = row.split_once('|')?;
                let id = id.parse::<i64>().ok()?;
                match (id % 5, id % 4) {
                    (1, _) => None,
                    (_, 2) => Some(format!("{id}|{rest}!")),
                    _ => Some(row.clone()),
                }
            })
            .chain((140..150).map(|id| format!("{id}|{}|v{id}", id % 2)))
            .collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(content(&tables).await?, expected, "{shape:?}");
        assert_eq!(
            history(&tables).await?[..snapshots.len()],
            snapshots,
            "{shape:?}"
        );

        // A second rewrite, of files with deletes of after the first, keeps them too.
        rewrite(&tables, ", options => map('rewrite-all', 'true')").await?;
        assert_eq!(content(&tables).await?, expected, "{shape:?}");
    }
    Ok(())
}

#[tokio::test]
async fn each_writer_of_a_partitioned_rewrite_writes_its_own_groups() -> Result<()> {
    for version in [2, 3] {
        let tables = Tables::new()?;
        tables
            .session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(IcebergMetadataCache::new(
                &IcebergMetadataCacheOptions::default(),
            )));
        // A transform, whose values the writer's input computes: an exchange under that
        // projection would spread the groups over every writer, each leaving a file per
        // partition.
        tables
            .sql(&format!(
                "CREATE TABLE t (id BIGINT, p BIGINT, v STRING) USING iceberg \
                 PARTITIONED BY (truncate(2, p)) LOCATION '{}' \
                 TBLPROPERTIES ('format-version' = '{version}', \
                 'write.delete.mode' = 'merge-on-read')",
                tables.dir.path().join("t").display(),
            ))
            .await?;
        tables
            .session
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .target_partitions = 8;
        for insert in 0..6 {
            tables
                .sql(&format!(
                    "INSERT INTO t SELECT id, id % 4, concat('v', id) FROM range({}, {})",
                    insert * 20,
                    insert * 20 + 20
                ))
                .await?;
        }
        tables.sql("DELETE FROM t WHERE id % 7 = 3").await?;
        assert_eq!(data_files(&tables).await?.len(), 12);
        for writers in [1, 2] {
            let before = content(&tables).await?;
            let rewritten = rewrite(
                &tables,
                &format!(
                    ", options => map('rewrite-all', 'true', \
                     'max-concurrent-file-group-rewrites', '{writers}')"
                ),
            )
            .await?;
            assert_eq!(rewritten.added_files, 2, "{writers} writers: {rewritten:?}");
            assert_eq!(data_files(&tables).await?.len(), 2);
            assert_eq!(content(&tables).await?, before);
            tables.sql("DELETE FROM t WHERE id % 13 = 4").await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_rewrite_without_work_commits_nothing() -> Result<()> {
    for version in [2, 3] {
        let shape = Shape {
            version,
            partitioned: true,
            deletes: Deletes::None,
        };
        let tables = shape.table().await?;
        assert_eq!(rewrite(&tables, "").await?, Rewritten::NOTHING);
        for insert in 0..2 {
            insert_rows(&tables, insert * 20, insert * 20 + 20).await?;
        }
        let snapshots = snapshots(&tables).await?;
        let files = data_files(&tables).await?;
        // Two files of a partition are fewer than the five that make a group worth rewriting.
        assert_eq!(rewrite(&tables, "").await?, Rewritten::NOTHING);
        assert_eq!(
            rewrite(&tables, ", where => 'p = 7'").await?,
            Rewritten::NOTHING
        );
        assert_eq!(snapshots, self::snapshots(&tables).await?);
        assert_eq!(files, data_files(&tables).await?);
        assert_eq!(
            rewrite(&tables, ", options => map('min-input-files', '2')")
                .await?
                .added_files,
            2
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_rewrite_reads_files_of_earlier_schemas() -> Result<()> {
    for version in [2, 3] {
        let shape = Shape {
            version,
            partitioned: false,
            deletes: Deletes::None,
        };
        let tables = shape.table().await?;
        for insert in 0..3 {
            insert_rows(&tables, insert * 20, insert * 20 + 20).await?;
        }
        tables.sql("ALTER TABLE t ADD COLUMNS (w BIGINT)").await?;
        tables
            .sql("INSERT INTO t SELECT id, id % 2, concat('v', id), id * 10 FROM range(60, 80)")
            .await?;
        tables.sql("ALTER TABLE t RENAME COLUMN v TO name").await?;
        tables
            .sql("INSERT INTO t SELECT id, id % 2, concat('n', id), id * 10 FROM range(80, 100)")
            .await?;
        let before = sorted(&tables, "SELECT id, p, name, w FROM t").await?;
        assert_eq!(before.len(), 100);
        assert_eq!(
            rewrite(&tables, ", options => map('rewrite-all', 'true')")
                .await?
                .added_files,
            1
        );
        assert_eq!(
            sorted(&tables, "SELECT id, p, name, w FROM t").await?,
            before,
            "format version {version}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn sizes_and_groups_follow_the_options() -> Result<()> {
    let shape = Shape {
        version: 2,
        partitioned: false,
        deletes: Deletes::None,
    };
    let tables = shape.table().await?;
    // Rows that do not compress: each file is about the size of its rows.
    for insert in 0..5 {
        tables
            .sql(&format!(
                "INSERT INTO t SELECT id, 0, sha2(cast(id AS STRING), 256) FROM range({}, {})",
                insert * 20_000,
                (insert + 1) * 20_000
            ))
            .await?;
    }
    let before = content(&tables).await?;
    let files_before = data_files(&tables).await?;
    assert_eq!(files_before.len(), 5);
    let size = files_before.iter().map(|file| file.size).sum::<i64>();
    let largest = files_before.iter().map(|file| file.size).max().unwrap_or(0);

    // Files of the wanted size already are left alone.
    let wanted = format!(
        ", options => map('target-file-size-bytes', '{}', 'min-file-size-bytes', '{}', \
         'max-file-size-bytes', '{}', 'min-input-files', '2')",
        largest,
        largest / 2,
        largest * 2
    );
    assert_eq!(rewrite(&tables, &wanted).await?, Rewritten::NOTHING);

    // A target of a fifth of the rows makes several files, which the writer closes once it
    // counts them full: none is twice the target.
    let target = size / 5;
    let rewritten = rewrite(
        &tables,
        &format!(", options => map('target-file-size-bytes', '{target}', 'rewrite-all', 'true')"),
    )
    .await?;
    let files = data_files(&tables).await?;
    assert_eq!(rewritten.rewritten_files, 5);
    assert_eq!(rewritten.rewritten_bytes, size);
    assert_eq!(rewritten.added_files, files.len() as i64);
    assert!((3..=6).contains(&files.len()), "{files:?}");
    for file in &files {
        assert!(file.size < target * 2, "{file:?} is past {target}");
    }
    assert_eq!(content(&tables).await?, before);

    // Groups of at most the size of two files are rewritten by as many writers as the call
    // allows, each of which leaves one file.
    for writers in [2, 1] {
        let largest = data_files(&tables)
            .await?
            .iter()
            .map(|file| file.size)
            .max()
            .unwrap_or(0);
        rewrite(
            &tables,
            &format!(
                ", options => map('rewrite-all', 'true', 'max-file-group-size-bytes', '{}', \
                 'max-concurrent-file-group-rewrites', '{writers}')",
                largest * 2 + 1
            ),
        )
        .await?;
        let files = data_files(&tables).await?;
        assert_eq!(files.len(), writers, "{files:?}");
        assert_eq!(content(&tables).await?, before);
    }
    Ok(())
}

#[tokio::test]
async fn small_target_files_of_an_unpartitioned_table_reach_their_size() -> Result<()> {
    const TARGET: i64 = 256 << 10;
    let shape = Shape {
        version: 2,
        partitioned: false,
        deletes: Deletes::None,
    };
    let tables = shape.table().await?;
    // More cores than writers, which could otherwise share the encoding of each file.
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .execution
        .target_partitions = 8;
    // Hex digits and repeated text: values that compress to about a half.
    tables
        .sql(
            "INSERT INTO t SELECT id, 0, concat(cast(id AS STRING), ':', \
             sha2(cast(id AS STRING), 256), repeat('ab c d e f/z ', 6)) FROM range(0, 60000)",
        )
        .await?;
    let before = content(&tables).await?;
    rewrite(
        &tables,
        &format!(
            ", options => map('target-file-size-bytes', '{TARGET}', 'rewrite-all', 'true', \
             'max-concurrent-file-group-rewrites', '1')"
        ),
    )
    .await?;
    let mut sizes = data_files(&tables)
        .await?
        .iter()
        .map(|file| file.size)
        .collect::<Vec<_>>();
    sizes.sort_unstable();
    assert!(sizes.len() > 2, "{sizes:?}");
    // All but the last file, which holds what is left.
    assert!(
        sizes[1..].iter().all(|size| *size >= TARGET * 3 / 4),
        "{sizes:?}"
    );
    assert!(
        sizes.iter().all(|size| *size <= TARGET * 3 / 2),
        "{sizes:?}"
    );
    assert_eq!(content(&tables).await?, before);
    Ok(())
}

/// The partitions of the data files of the current snapshot of `t`, one for each file.
async fn file_partitions(tables: &Tables) -> Result<Vec<String>> {
    sorted(
        tables,
        "SELECT cast(partition AS STRING) FROM t.files WHERE content = 0",
    )
    .await
}

#[tokio::test]
async fn the_small_files_of_a_transformed_partition_become_one() -> Result<()> {
    for transform in ["days(at)", "truncate(10, id)", "truncate(2, v)"] {
        let tables = Tables::new()?;
        {
            let state = tables.session.state_ref();
            let mut state = state.write();
            state
                .config_mut()
                .set_extension(Arc::new(IcebergMetadataCache::new(
                    &IcebergMetadataCacheOptions::default(),
                )));
            // Every core may compute the transform of the rows that one writer then writes.
            state.config_mut().options_mut().execution.target_partitions = 16;
        }
        tables
            .sql(&format!(
                "CREATE TABLE t (id BIGINT, at TIMESTAMP, v STRING) USING iceberg \
                 PARTITIONED BY ({transform}) LOCATION '{}'",
                tables.dir.path().join("t").display(),
            ))
            .await?;
        // Five inserts of one row into each of two partitions.
        for insert in 0..5 {
            tables
                .sql(&format!(
                    "INSERT INTO t VALUES \
                     ({insert}, TIMESTAMP '2026-12-01 10:00:00', 'aa{insert}'), \
                     ({}, TIMESTAMP '2026-12-02 10:00:00', 'bb{insert}')",
                    insert + 10
                ))
                .await?;
        }
        let rows = || sorted(&tables, "SELECT id, at, v FROM t");
        let before = rows().await?;
        let partitions = file_partitions(&tables).await?;
        assert_eq!(partitions.len(), 10, "{transform}: {partitions:?}");
        let mut distinct = partitions.clone();
        distinct.dedup();
        assert_eq!(distinct.len(), 2, "{transform}: {partitions:?}");

        let rewritten = rewrite(&tables, "").await?;
        assert_eq!(rewritten.rewritten_files, 10, "{transform}");
        assert_eq!(rewritten.added_files, 2, "{transform}");
        assert_eq!(file_partitions(&tables).await?, distinct, "{transform}");
        assert_eq!(rows().await?, before, "{transform}");
    }
    Ok(())
}

#[tokio::test]
async fn a_concurrent_append_is_kept() -> Result<()> {
    for shape in Shape::all() {
        let tables = shape.filled().await?;
        let files_before = data_files(&tables).await?;
        let planned = tables
            .dataframe(
                &call(", options => map('rewrite-all', 'true')"),
                PlanConfig::default(),
            )
            .await?;
        insert_rows(&tables, 200, 220).await?;
        let expected = content(&tables).await?;
        let snapshots = history(&tables).await?;
        let appended = data_files(&tables)
            .await?
            .into_iter()
            .filter(|file| !files_before.contains(file))
            .collect::<Vec<_>>();
        assert_eq!(appended.len(), shape.partitions(), "{shape:?}");

        let removed_deletes = match shape.deletes {
            Deletes::MergeOnRead => delete_files(&tables).await?,
            _ => 0,
        };
        let rows = rows_of(&planned.collect().await?)?;
        assert_eq!(
            rows,
            [format!(
                "{}|{}|{}|0|{removed_deletes}",
                files_before.len(),
                shape.partitions(),
                files_before.iter().map(|file| file.size).sum::<i64>()
            )],
            "{shape:?}"
        );
        assert_eq!(content(&tables).await?, expected, "{shape:?}");
        let files = data_files(&tables).await?;
        assert_eq!(files.len(), shape.partitions() * 2, "{shape:?}");
        assert!(paths(&files).is_superset(&paths(&appended)), "{shape:?}");
        assert!(
            paths(&files).is_disjoint(&paths(&files_before)),
            "{shape:?}"
        );
        assert_eq!(
            history(&tables).await?[..snapshots.len()],
            snapshots,
            "{shape:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_concurrent_delete_of_an_input_fails_the_rewrite() -> Result<()> {
    for version in [2, 3] {
        for partitioned in [false, true] {
            // A delete that removes a file the rewrite read, and one that adds deletes to it.
            for deletes in [Deletes::CopyOnWrite, Deletes::MergeOnRead] {
                let shape = Shape {
                    version,
                    partitioned,
                    deletes,
                };
                let tables = shape.filled().await?;
                let planned = tables
                    .dataframe(
                        &call(", options => map('rewrite-all', 'true')"),
                        PlanConfig::default(),
                    )
                    .await?;
                tables.sql("DELETE FROM t WHERE id = 42").await?;
                let expected = content(&tables).await?;
                let snapshots = history(&tables).await?;
                let files = data_files(&tables).await?;
                let delete_files = delete_files(&tables).await?;
                let stored = stored_data_files(&tables)?;

                let Err(error) = planned.collect().await else {
                    return Err(format!("the rewrite of {shape:?} commits over a delete").into());
                };
                let error = error.to_string();
                let conflict = match deletes {
                    Deletes::MergeOnRead => "found new delete for replaced data file",
                    _ => "Missing required files to delete",
                };
                assert!(error.contains(conflict), "{shape:?}: {error}");
                assert_eq!(content(&tables).await?, expected, "{shape:?}");
                assert_eq!(history(&tables).await?, snapshots, "{shape:?}");
                assert_eq!(data_files(&tables).await?, files, "{shape:?}");
                assert_eq!(
                    self::delete_files(&tables).await?,
                    delete_files,
                    "{shape:?}"
                );
                assert_eq!(
                    stored_data_files(&tables)?,
                    stored,
                    "the files the rewrite wrote are deleted: {shape:?}"
                );

                // Planned again, on the table the delete left, it commits.
                rewrite(&tables, ", options => map('rewrite-all', 'true')").await?;
                assert_eq!(content(&tables).await?, expected, "{shape:?}");
                assert_eq!(data_files(&tables).await?.len(), shape.partitions());
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_concurrent_equality_delete_applies_to_the_rewritten_rows() -> Result<()> {
    for version in [2, 3] {
        let shape = Shape {
            version,
            partitioned: false,
            deletes: Deletes::Equality,
        };
        let tables = shape.filled().await?;
        let planned = tables
            .dataframe(
                &call(", options => map('rewrite-all', 'true')"),
                PlanConfig::default(),
            )
            .await?;
        equality_delete(&tables, "id % 3 = 0").await?;
        let expected = content(&tables).await?;
        assert!(expected.iter().all(|row| !row.starts_with("9|")));
        planned.collect().await?;
        assert_eq!(
            content(&tables).await?,
            expected,
            "format version {version}"
        );
        assert_eq!(data_files(&tables).await?.len(), 1);
    }
    Ok(())
}

/// The rows of a data file in the order the file stores them, with the row lineage it stores.
async fn stored_rows(tables: &Tables, file: &str) -> Result<Vec<String>> {
    static FILES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let name = format!(
        "file_{}",
        FILES.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    tables
        .sql(&format!(
            "CREATE TABLE {name} (id BIGINT, p BIGINT, v STRING, _row_id BIGINT, \
             _last_updated_sequence_number BIGINT) USING parquet LOCATION '{}'",
            file.trim_start_matches("file://")
        ))
        .await?;
    rows_of(
        &tables
            .sql(&format!(
                "SELECT id, p, v, _row_id, _last_updated_sequence_number FROM {name}"
            ))
            .await?,
    )
}

#[tokio::test]
async fn the_sort_strategy_sorts_the_rows_of_each_file() -> Result<()> {
    for version in [2, 3] {
        let shape = Shape {
            version,
            partitioned: false,
            deletes: Deletes::None,
        };
        let tables = shape.table().await?;
        for insert in 0..6 {
            tables
                .sql(&format!(
                    "INSERT INTO t SELECT id, id % 2, concat('v', (id * 37) % 11) \
                     FROM range({}, {})",
                    insert * 20,
                    insert * 20 + 20
                ))
                .await?;
        }
        let before = content(&tables).await?;
        let rows = |row: &String| -> Option<(i64, String)> {
            let mut values = row.split('|');
            Some((values.next()?.parse().ok()?, values.nth(1)?.to_string()))
        };
        let stored = async |tables: &Tables| -> Result<Vec<(i64, String)>> {
            let files = data_files(tables).await?;
            let [file] = files.as_slice() else {
                return Err(format!("one file is expected, not {files:?}").into());
            };
            Ok(stored_rows(tables, &file.path)
                .await?
                .iter()
                .filter_map(rows)
                .collect())
        };

        let Err(error) = rewrite(&tables, ", strategy => 'sort'").await else {
            return Err("a table without a sort order is sorted by none".into());
        };
        assert!(error.to_string().contains("no sort order"), "{error}");

        rewrite(
            &tables,
            ", strategy => 'sort', sort_order => 'v DESC NULLS LAST, id ASC', \
             options => map('rewrite-all', 'true')",
        )
        .await?;
        let mut expected = before.iter().filter_map(rows).collect::<Vec<_>>();
        expected.sort_by(|(left_id, left), (right_id, right)| {
            right.cmp(left).then(left_id.cmp(right_id))
        });
        assert_eq!(stored(&tables).await?, expected, "format version {version}");
        assert_eq!(content(&tables).await?, before);

        // The table's own order, which the files then name.
        tables.sql("ALTER TABLE t WRITE ORDERED BY id DESC").await?;
        rewrite(
            &tables,
            ", strategy => 'sort', options => map('rewrite-all', 'true')",
        )
        .await?;
        expected.sort_by_key(|(id, _)| std::cmp::Reverse(*id));
        assert_eq!(stored(&tables).await?, expected, "format version {version}");
        assert_eq!(
            sorted(&tables, "SELECT sort_order_id FROM t.files").await?,
            ["1"]
        );
        assert_eq!(content(&tables).await?, before);
    }
    Ok(())
}

#[tokio::test]
async fn where_and_sizes_select_the_files_to_rewrite() -> Result<()> {
    for version in [2, 3] {
        // A partition.
        let shape = Shape {
            version,
            partitioned: true,
            deletes: Deletes::None,
        };
        let tables = shape.filled().await?;
        let before = content(&tables).await?;
        let files_before = data_files(&tables).await?;
        let rewritten = rewrite(
            &tables,
            ", options => map('rewrite-all', 'true'), where => 'p = 1'",
        )
        .await?;
        assert_eq!(rewritten.rewritten_files, 7);
        assert_eq!(rewritten.added_files, 1);
        let files = data_files(&tables).await?;
        let added = files
            .iter()
            .filter(|file| !files_before.contains(file))
            .collect::<Vec<_>>();
        let [added] = added.as_slice() else {
            return Err(format!("one file is added, not {added:?}").into());
        };
        assert_eq!(files.len(), 8);
        for row in stored_rows(&tables, &added.path).await? {
            assert_eq!(row.split('|').nth(1), Some("1"), "{row}");
        }
        assert_eq!(added.records, 70);
        assert_eq!(content(&tables).await?, before);

        // The files that the bounds of a column leave.
        let shape = Shape {
            version,
            partitioned: false,
            deletes: Deletes::None,
        };
        let tables = shape.filled().await?;
        let before = content(&tables).await?;
        let files_before = data_files(&tables).await?;
        let rewritten = rewrite(
            &tables,
            ", options => map('min-input-files', '2'), where => 'id < 40'",
        )
        .await?;
        assert_eq!((rewritten.rewritten_files, rewritten.added_files), (2, 1));
        let files = data_files(&tables).await?;
        assert_eq!(paths(&files).intersection(&paths(&files_before)).count(), 5);
        assert_eq!(content(&tables).await?, before);

        // The files of a size tier: the upper size is excluded.
        tables
            .sql("INSERT INTO t SELECT id, id % 2, concat('v', id) FROM range(1000, 9000)")
            .await?;
        let before = content(&tables).await?;
        let files_before = data_files(&tables).await?;
        let largest = files_before
            .iter()
            .max_by_key(|file| file.size)
            .ok_or("the table has files")?
            .clone();
        let rewritten = rewrite(
            &tables,
            &format!(
                ", options => map('min-input-files', '2', \
                 'lakeserve.input-max-file-size-bytes', '{}')",
                largest.size
            ),
        )
        .await?;
        assert_eq!((rewritten.rewritten_files, rewritten.added_files), (6, 1));
        let files = data_files(&tables).await?;
        assert_eq!(files.len(), 2);
        assert!(files.contains(&largest));
        assert_eq!(content(&tables).await?, before);

        // The sizes narrow what is selected without them: neither file alone is worth a
        // rewrite, and the smaller one is none of the tier.
        let tier = format!(
            ", options => map('min-input-files', '2', \
             'lakeserve.input-min-file-size-bytes', '{}')",
            largest.size
        );
        assert_eq!(rewrite(&tables, &tier).await?, Rewritten::NOTHING);
        assert_eq!(data_files(&tables).await?, files);
        let tier = format!(
            ", options => map('rewrite-all', 'true', \
             'lakeserve.input-min-file-size-bytes', '{}')",
            largest.size
        );
        let rewritten = rewrite(&tables, &tier).await?;
        assert_eq!((rewritten.rewritten_files, rewritten.added_files), (1, 1));
        assert_eq!(rewritten.rewritten_bytes, largest.size);
        let rewritten_files = data_files(&tables).await?;
        assert_eq!(
            paths(&rewritten_files).intersection(&paths(&files)).count(),
            1
        );
        assert_eq!(content(&tables).await?, before);
    }
    Ok(())
}

#[tokio::test]
async fn where_selects_files_in_a_session_that_reads_strings_as_views() -> Result<()> {
    for version in [2, 3] {
        let shape = Shape {
            version,
            partitioned: true,
            deletes: Deletes::None,
        };
        let tables = shape.filled().await?;
        // A server's sessions read string and binary columns as views, and analysis then
        // projects the filter's output to other types.
        tables
            .session
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .parquet
            .schema_force_view_types = true;
        let before = content(&tables).await?;
        let files_before = data_files(&tables).await?;
        let rewritten = rewrite(
            &tables,
            ", options => map('rewrite-all', 'true'), where => 'p = 1'",
        )
        .await?;
        assert_eq!((rewritten.rewritten_files, rewritten.added_files), (7, 1));
        assert_eq!(content(&tables).await?, before);

        // A filter on the string column itself: the files of v0 to v19 and of v100 on.
        let rewritten = rewrite(
            &tables,
            ", options => map('rewrite-all', 'true'), where => 'p = 0 AND v < \"v2\"'",
        )
        .await?;
        assert_eq!((rewritten.rewritten_files, rewritten.added_files), (3, 1));
        let files = data_files(&tables).await?;
        assert_eq!(paths(&files).intersection(&paths(&files_before)).count(), 4);
        assert_eq!(content(&tables).await?, before);
    }
    Ok(())
}

#[tokio::test]
async fn a_pass_for_deletes_rewrites_the_files_past_a_threshold_alone() -> Result<()> {
    for version in [2, 3] {
        let shape = Shape {
            version,
            partitioned: false,
            deletes: Deletes::MergeOnRead,
        };
        let tables = shape.table().await?;
        for insert in 0..6 {
            insert_rows(&tables, insert * 20, insert * 20 + 20).await?;
        }
        // Half the rows of one file, a row of another.
        tables.sql("DELETE FROM t WHERE id < 10 OR id = 25").await?;
        let before = content(&tables).await?;
        let files_before = data_files(&tables).await?;
        let pass = format!(
            ", options => map('min-file-size-bytes', '0', 'max-file-size-bytes', '{}', \
             'min-input-files', '1', 'delete-ratio-threshold', '0.3', \
             'remove-dangling-deletes', 'true')",
            i64::MAX
        );
        let rewritten = rewrite(&tables, &pass).await?;
        assert_eq!((rewritten.rewritten_files, rewritten.added_files), (1, 1));
        assert_eq!(rewritten.removed_delete_files, 1);
        let files = data_files(&tables).await?;
        assert_eq!(paths(&files).intersection(&paths(&files_before)).count(), 5);
        assert_eq!(delete_files(&tables).await?, 1);
        assert_eq!(content(&tables).await?, before);
        assert_eq!(rewrite(&tables, &pass).await?, Rewritten::NOTHING);

        // By the count of delete files, the other file is one.
        let pass = pass.replace(
            "'delete-ratio-threshold', '0.3'",
            "'delete-file-threshold', '1'",
        );
        let rewritten = rewrite(&tables, &pass).await?;
        assert_eq!((rewritten.rewritten_files, rewritten.added_files), (1, 1));
        assert_eq!(rewritten.removed_delete_files, 1);
        assert_eq!(delete_files(&tables).await?, 0);
        assert_eq!(content(&tables).await?, before);
    }
    Ok(())
}

#[tokio::test]
async fn dangling_deletes_are_removed_on_request() -> Result<()> {
    // Deletes that name no data file: position deletes of a partition, and equality deletes.
    let of_partitions = ", 'write.delete.granularity' = 'partition'";
    let mut shapes = vec![];
    for partitioned in [false, true] {
        shapes.push((
            Shape {
                version: 2,
                partitioned,
                deletes: Deletes::MergeOnRead,
            },
            of_partitions,
        ));
    }
    for version in [2, 3] {
        shapes.push((
            Shape {
                version,
                partitioned: false,
                deletes: Deletes::Equality,
            },
            "",
        ));
    }
    for (shape, properties) in shapes {
        let tables = shape.filled_with(properties).await?;
        let before = content(&tables).await?;
        let delete_files_before = delete_files(&tables).await?;
        assert!(delete_files_before > 0, "{shape:?}");
        assert_eq!(
            rewrite(&tables, ", options => map('rewrite-all', 'true')")
                .await?
                .removed_delete_files,
            0,
            "{shape:?}"
        );
        assert_eq!(
            delete_files(&tables).await?,
            delete_files_before,
            "{shape:?}"
        );

        // A call that finds no data file to rewrite removes the delete files older than every
        // data file they could apply to: every equality delete, and the position deletes
        // older than the snapshot the rewrite read.
        let snapshots = history(&tables).await?;
        let files = data_files(&tables).await?;
        let rewritten = rewrite(
            &tables,
            ", options => map('remove-dangling-deletes', 'true')",
        )
        .await?;
        let removed = rewritten.removed_delete_files as usize;
        assert_eq!(
            rewritten,
            Rewritten {
                removed_delete_files: removed as i64,
                ..Rewritten::NOTHING
            },
            "{shape:?}"
        );
        assert!(removed > 0, "{shape:?}");
        if shape.deletes == Deletes::Equality {
            assert_eq!(removed, delete_files_before, "{shape:?}");
        }
        assert_eq!(
            delete_files(&tables).await?,
            delete_files_before - removed,
            "{shape:?}"
        );
        assert_eq!(data_files(&tables).await?, files, "{shape:?}");
        assert_eq!(content(&tables).await?, before, "{shape:?}");
        assert_eq!(
            history(&tables).await?[..snapshots.len()],
            snapshots,
            "{shape:?}"
        );

        // A rewrite that reads a later snapshot leaves the rest older than its files.
        insert_rows(&tables, 400, 420).await?;
        let before = content(&tables).await?;
        rewrite(
            &tables,
            ", options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true')",
        )
        .await?;
        assert_eq!(delete_files(&tables).await?, 0, "{shape:?}");
        assert_eq!(content(&tables).await?, before, "{shape:?}");

        // Deletes that still apply to a file stay.
        shape.delete(&tables, "id % 9 = 1").await?;
        insert_rows(&tables, 300, 320).await?;
        let before = content(&tables).await?;
        let delete_files_before = delete_files(&tables).await?;
        assert!(delete_files_before > 0, "{shape:?}");
        let rewritten = rewrite(
            &tables,
            ", options => map('remove-dangling-deletes', 'true')",
        )
        .await?;
        assert_eq!(rewritten, Rewritten::NOTHING, "{shape:?}");
        assert_eq!(
            delete_files(&tables).await?,
            delete_files_before,
            "{shape:?}"
        );
        assert_eq!(content(&tables).await?, before, "{shape:?}");
    }
    Ok(())
}

#[tokio::test]
async fn unknown_options_and_strategies_are_errors() -> Result<()> {
    let shape = Shape {
        version: 2,
        partitioned: false,
        deletes: Deletes::None,
    };
    let tables = shape.filled().await?;
    let snapshots = snapshots(&tables).await?;
    for (arguments, message) in [
        (", options => map('no-such-option', '1')", "not implemented"),
        (
            ", options => map('partial-progress.enabled', 'true')",
            "not implemented",
        ),
        (
            ", options => map('target-file-size-bytes', 'large')",
            "Invalid",
        ),
        (", options => map('max-file-size-bytes', '5')", "Invalid"),
        (", strategy => 'zorder'", "not implemented"),
        (
            ", strategy => 'sort', sort_order => 'zorder(id, p)'",
            "not implemented",
        ),
        (", strategy => 'cluster'", "Unknown"),
        (", strategy => 'binpack', sort_order => 'id'", "binpack"),
        (
            ", strategy => 'sort', sort_order => 'missing'",
            "does not exist",
        ),
    ] {
        let Err(error) = rewrite(&tables, arguments).await else {
            return Err(format!("{arguments} is accepted").into());
        };
        assert!(error.to_string().contains(message), "{arguments}: {error}");
    }
    assert_eq!(self::snapshots(&tables).await?, snapshots);
    Ok(())
}

/// The row ID of each row of `t` by its `id` and the sequence number its file stores for it,
/// if any: a row whose file stores no row ID has that of the file's first row plus its
/// position.
async fn lineage(tables: &Tables) -> Result<BTreeMap<i64, (i64, Option<i64>)>> {
    let mut lineage = BTreeMap::new();
    for file in sorted(
        tables,
        "SELECT file_path, first_row_id FROM t.files WHERE content = 0",
    )
    .await?
    {
        let (path, first_row_id) = file.rsplit_once('|').ok_or("a file has a first row ID")?;
        let first_row_id = first_row_id.parse::<i64>()?;
        for (position, row) in stored_rows(tables, path).await?.iter().enumerate() {
            let values = row.split('|').collect::<Vec<_>>();
            let [id, _, _, row_id, sequence_number] = values.as_slice() else {
                return Err(format!("a stored row has five values, not {row}").into());
            };
            let row_id = match *row_id {
                "" => first_row_id + position as i64,
                row_id => row_id.parse()?,
            };
            let sequence_number = match *sequence_number {
                "" => None,
                sequence_number => Some(sequence_number.parse()?),
            };
            lineage.insert(id.parse()?, (row_id, sequence_number));
        }
    }
    Ok(lineage)
}

#[tokio::test]
async fn rewrites_keep_row_lineage() -> Result<()> {
    for partitioned in [false, true] {
        let shape = Shape {
            version: 3,
            partitioned,
            deletes: Deletes::MergeOnRead,
        };
        let tables = shape.table().await?;
        for insert in 0..6 {
            insert_rows(&tables, insert * 20, insert * 20 + 20).await?;
        }
        let inherited = lineage(&tables).await?;
        assert_eq!(inherited.len(), 120);
        assert_eq!(
            inherited
                .values()
                .map(|(row_id, _)| *row_id)
                .collect::<BTreeSet<_>>()
                .len(),
            120
        );
        rewrite_manifests(&tables, "").await?;
        assert_eq!(lineage(&tables).await?, inherited);

        // The rewritten rows keep their IDs, and the sequence number of their insert.
        tables.sql("DELETE FROM t WHERE id % 7 = 3").await?;
        rewrite(&tables, ", options => map('rewrite-all', 'true')").await?;
        let rewritten = lineage(&tables).await?;
        let expected = inherited
            .iter()
            .filter(|(id, _)| *id % 7 != 3)
            .map(|(id, (row_id, _))| (*id, (*row_id, Some(id / 20 + 1))))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(rewritten, expected, "partitioned: {partitioned}");

        // So do rows rewritten again, with rows that inherit theirs.
        insert_rows(&tables, 200, 220).await?;
        tables.sql("DELETE FROM t WHERE id % 5 = 0").await?;
        let before = lineage(&tables).await?;
        let inserted = before
            .iter()
            .filter(|(id, _)| **id >= 200)
            .collect::<Vec<_>>();
        assert!(inserted.iter().all(|(_, (_, sequence))| sequence.is_none()));
        let sequence_number = rows_of(&tables.sql("SELECT count(*) - 1 FROM t.snapshots").await?)?
            [0]
        .parse::<i64>()?;
        rewrite(&tables, ", options => map('rewrite-all', 'true')").await?;
        let expected = before
            .iter()
            .filter(|(id, _)| *id % 5 != 0)
            .map(|(id, (row_id, sequence))| (*id, (*row_id, sequence.or(Some(sequence_number)))))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            lineage(&tables).await?,
            expected,
            "partitioned: {partitioned}"
        );
        rewrite_manifests(&tables, "").await?;
        assert_eq!(
            lineage(&tables).await?,
            expected,
            "partitioned: {partitioned}"
        );
    }
    Ok(())
}

/// A generator of numbers from a seed (SplitMix64).
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        value ^ (value >> 31)
    }

    /// A number below `bound`.
    fn below(&mut self, bound: u64) -> i64 {
        (self.next() % bound) as i64
    }

    /// One time in `times`.
    fn once_in(&mut self, times: u64) -> bool {
        self.next().is_multiple_of(times)
    }
}

/// A call of `rewrite_data_files` with options, a filter and a strategy drawn from `random`.
fn random_rewrite(random: &mut Random) -> String {
    let mut options = vec![];
    let mut option = |name: &str, value: String| options.push(format!("'{name}', '{value}'"));
    if random.once_in(2) {
        option("rewrite-all", "true".to_string());
    }
    if random.once_in(2) {
        option("min-input-files", (1 + random.below(4)).to_string());
    }
    if random.once_in(3) {
        let target = 600 + random.below(5000);
        option("target-file-size-bytes", target.to_string());
        if random.once_in(2) {
            option(
                "min-file-size-bytes",
                (target * random.below(10) / 10).to_string(),
            );
            option(
                "max-file-size-bytes",
                (target + 1 + random.below(3000)).to_string(),
            );
        }
    }
    if random.once_in(3) {
        option(
            "max-file-group-size-bytes",
            (500 + random.below(5000)).to_string(),
        );
    }
    if random.once_in(3) {
        option(
            "max-concurrent-file-group-rewrites",
            (1 + random.below(3)).to_string(),
        );
    }
    if random.once_in(3) {
        option("delete-file-threshold", (1 + random.below(2)).to_string());
    }
    if random.once_in(3) {
        option(
            "delete-ratio-threshold",
            ["0.05", "0.5", "1"][random.below(3) as usize].to_string(),
        );
    }
    if random.once_in(3) {
        option("remove-dangling-deletes", "true".to_string());
    }
    let smallest = 500 + random.below(400);
    if random.once_in(5) {
        option("lakeserve.input-min-file-size-bytes", smallest.to_string());
    }
    if random.once_in(4) {
        option(
            "lakeserve.input-max-file-size-bytes",
            (smallest + 1 + random.below(1500)).to_string(),
        );
    }
    let mut arguments = String::new();
    if !options.is_empty() {
        arguments.push_str(&format!(", options => map({})", options.join(", ")));
    }
    match random.below(6) {
        0 => arguments.push_str(&format!(", where => 'p = {}'", random.below(3))),
        1 => arguments.push_str(&format!(", where => 'id < {}'", random.below(400))),
        _ => {}
    }
    match random.below(6) {
        0 => arguments.push_str(", strategy => 'sort', sort_order => 'v DESC, id'"),
        1 => arguments.push_str(", sort_order => 'id DESC NULLS FIRST'"),
        2 => arguments.push_str(", strategy => 'binpack'"),
        _ => {}
    }
    call(&arguments)
}

/// Runs inserts, deletes, updates and rewrites drawn from `seed` on a table drawn from it,
/// and compares the rows of the table after each with those of a model, and at the end those
/// of some of its snapshots with what they were.
async fn random_statements(seed: u64) -> Result<()> {
    let mut random = Random(seed);
    let shape = Shape {
        version: [2, 3][random.below(2) as usize],
        partitioned: random.once_in(2),
        deletes: [Deletes::CopyOnWrite, Deletes::MergeOnRead][random.below(2) as usize],
    };
    let tables = shape.table().await?;
    let mut model = BTreeMap::<i64, (i64, String)>::new();
    let mut next_id = 0;
    let mut kept = vec![];
    for step in 0..40 {
        let statement = match random.below(10) {
            0..=3 => {
                let rows = 1 + random.below(60);
                let partitions = 1 + random.below(3);
                let statement = format!(
                    "INSERT INTO t SELECT id, id % {partitions}, concat('v', id % 13) \
                     FROM range({next_id}, {})",
                    next_id + rows
                );
                for id in next_id..next_id + rows {
                    model.insert(id, (id % partitions, format!("v{}", id % 13)));
                }
                next_id += rows;
                statement
            }
            4 | 5 => {
                let modulus = 2 + random.below(6);
                let remainder = random.below(modulus as u64);
                let partition = random.once_in(3).then(|| random.below(3));
                model.retain(|id, (p, _)| {
                    id % modulus != remainder || partition.is_some_and(|partition| partition != *p)
                });
                format!(
                    "DELETE FROM t WHERE id % {modulus} = {remainder}{}",
                    partition.map_or(String::new(), |partition| format!(" AND p = {partition}"))
                )
            }
            6 => {
                let modulus = 2 + random.below(6);
                let remainder = random.below(modulus as u64);
                for (id, (_, v)) in &mut model {
                    if id % modulus == remainder {
                        v.push('+');
                    }
                }
                format!("UPDATE t SET v = concat(v, '+') WHERE id % {modulus} = {remainder}")
            }
            _ => random_rewrite(&mut random),
        };
        let at = format!("{shape:?}, step {step}, {statement}");
        tables
            .sql(&statement)
            .await
            .map_err(|error| format!("{at}: {error}"))?;
        let mut expected = model
            .iter()
            .map(|(id, (p, v))| format!("{id}|{p}|{v}"))
            .collect::<Vec<_>>();
        expected.sort_unstable();
        let rows = content(&tables)
            .await
            .map_err(|error| format!("{at}: {error}"))?;
        if rows != expected {
            return Err(format!("{at}: the table has {rows:?}, not {expected:?}").into());
        }
        if random.once_in(4)
            && let Some(snapshot) = snapshots(&tables).await?.pop()
        {
            kept.push((snapshot, expected));
        }
    }
    for (snapshot, expected) in kept {
        let rows = sorted(
            &tables,
            &format!("SELECT id, p, v FROM t VERSION AS OF {snapshot}"),
        )
        .await?;
        if rows != expected {
            return Err(
                format!("{shape:?}: snapshot {snapshot} has {rows:?}, not {expected:?}").into(),
            );
        }
    }
    Ok(())
}

/// The seeds are those of `LAKESERVE_REWRITE_SEEDS`, separated by commas, if it is set.
#[tokio::test]
async fn random_statements_and_rewrites_keep_the_rows() -> Result<()> {
    let seeds = match std::env::var("LAKESERVE_REWRITE_SEEDS") {
        Ok(seeds) => seeds
            .split(',')
            .map(|seed| seed.trim().parse())
            .collect::<std::result::Result<Vec<u64>, _>>()?,
        Err(_) => (1..=8).collect(),
    };
    for seed in seeds {
        random_statements(seed)
            .await
            .map_err(|error| format!("seed {seed}: {error}"))?;
    }
    Ok(())
}

/// The manifests of the current snapshot of `t` by content: how many, and their bytes.
async fn manifests(tables: &Tables) -> Result<BTreeMap<String, (usize, i64)>> {
    let mut manifests = BTreeMap::new();
    for row in rows_of(
        &tables
            .sql("SELECT content, length FROM t.manifests")
            .await?,
    )? {
        let (content, length) = row.split_once('|').ok_or("a manifest has a length")?;
        let (count, bytes) = manifests.entry(content.to_string()).or_insert((0, 0));
        *count += 1;
        *bytes += length.parse::<i64>()?;
    }
    Ok(manifests)
}

/// Calls `rewrite_manifests` on `t` with more `arguments`: the manifests it rewrote and added.
async fn rewrite_manifests(tables: &Tables, arguments: &str) -> Result<(usize, usize)> {
    let rows = rows_of(
        &tables
            .sql(&format!(
                "CALL spark_catalog.system.rewrite_manifests(table => 't'{arguments})"
            ))
            .await?,
    )?;
    let [row] = rows.as_slice() else {
        return Err(format!("rewrite_manifests returns one row, not {rows:?}").into());
    };
    let (rewritten, added) = row
        .split_once('|')
        .ok_or("rewrite_manifests returns counts")?;
    Ok((rewritten.parse()?, added.parse()?))
}

/// The files of the current snapshot of `t`, data and deletes.
async fn all_files(tables: &Tables) -> Result<Vec<String>> {
    sorted(
        tables,
        "SELECT content, file_path, record_count, file_size_in_bytes, first_row_id FROM t.files",
    )
    .await
}

#[tokio::test]
async fn rewriting_manifests_keeps_the_files_of_every_snapshot() -> Result<()> {
    for shape in Shape::all() {
        let tables = shape.filled().await?;
        let before = content(&tables).await?;
        let files = all_files(&tables).await?;
        let snapshots = history(&tables).await?;
        let manifests_before = manifests(&tables).await?;
        // Every manifest of a content that has several is replaced, by one.
        let several = manifests_before
            .values()
            .filter(|(count, _)| *count > 1)
            .collect::<Vec<_>>();
        assert!(!several.is_empty(), "{shape:?}: {manifests_before:?}");
        let rewritten = rewrite_manifests(&tables, "").await?;
        assert_eq!(
            rewritten,
            (
                several.iter().map(|(count, _)| count).sum::<usize>(),
                several.len()
            ),
            "{shape:?}"
        );
        for (content, (count, _)) in manifests(&tables).await? {
            assert_eq!(count, 1, "{shape:?}: content {content}");
        }
        assert_eq!(all_files(&tables).await?, files, "{shape:?}");
        assert_eq!(content(&tables).await?, before, "{shape:?}");
        let rewritten_snapshots = history(&tables).await?;
        assert_eq!(rewritten_snapshots.len(), snapshots.len() + 1, "{shape:?}");
        assert_eq!(
            rewritten_snapshots[..snapshots.len()],
            snapshots,
            "{shape:?}"
        );
        assert_eq!(
            rows_of(
                &tables
                    .sql("SELECT operation FROM t.snapshots ORDER BY committed_at DESC LIMIT 1")
                    .await?
            )?,
            ["replace"],
            "{shape:?}"
        );

        // Once more is nothing to do, and commits nothing.
        assert_eq!(rewrite_manifests(&tables, ", spec_id => 0").await?, (0, 0));
        assert_eq!(history(&tables).await?, rewritten_snapshots, "{shape:?}");

        // The table takes writes and rewrites as before.
        shape.delete(&tables, "id % 5 = 1").await?;
        insert_rows(&tables, 140, 150).await?;
        let mut expected = before
            .iter()
            .filter(|row| {
                row.split_once('|')
                    .and_then(|(id, _)| id.parse::<i64>().ok())
                    .is_some_and(|id| id % 5 != 1)
            })
            .cloned()
            .chain((140..150).map(|id| format!("{id}|{}|v{id}", id % 2)))
            .collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(content(&tables).await?, expected, "{shape:?}");
        rewrite(&tables, ", options => map('rewrite-all', 'true')").await?;
        assert_eq!(content(&tables).await?, expected, "{shape:?}");
        assert_eq!(
            history(&tables).await?[..rewritten_snapshots.len()],
            rewritten_snapshots,
            "{shape:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn manifests_are_rewritten_to_the_target_size() -> Result<()> {
    for version in [2, 3] {
        let shape = Shape {
            version,
            partitioned: true,
            deletes: Deletes::None,
        };
        let tables = shape.filled().await?;
        let before = content(&tables).await?;
        let files = all_files(&tables).await?;
        let (count, bytes) = manifests(&tables).await?["0"];
        assert_eq!(count, 7);
        let target = bytes / 3 + 1;
        tables
            .sql(&format!(
                "ALTER TABLE t SET TBLPROPERTIES ('commit.manifest.target-size-bytes' = '{target}')"
            ))
            .await?;
        assert_eq!(rewrite_manifests(&tables, "").await?, (7, 3));
        assert_eq!(manifests(&tables).await?["0"].0, 3);
        assert_eq!(all_files(&tables).await?, files);
        assert_eq!(content(&tables).await?, before);
        // A filter on the partition reads what it read before.
        assert_eq!(
            sorted(&tables, "SELECT id, p, v FROM t WHERE p = 1").await?,
            before
                .iter()
                .filter(|row| row.split('|').nth(1) == Some("1"))
                .cloned()
                .collect::<Vec<_>>()
        );

        let Err(error) = rewrite_manifests(&tables, ", spec_id => 7").await else {
            return Err("a partition spec the table lacks is rewritten".into());
        };
        assert!(error.to_string().contains("no partition spec 7"), "{error}");
    }
    Ok(())
}
