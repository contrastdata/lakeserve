//! Row-level writes and reads of partitioned merge-on-read tables, whose scans read only the
//! delete manifests of the partitions they select: each finds the deletes of earlier writes.

use std::collections::BTreeMap;
use std::sync::Arc;

use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};

use super::tables::{Result, Tables, rows_of};

/// The rows `id|p|v` of the table, by `id`, as the statements leave them.
type Model = BTreeMap<i64, (i64, i64)>;

/// What a statement does to the row of an `id` in partition `p`: nothing, deletes it (`Some(None)`)
/// or adds to its `v`.
type Change = fn(i64, i64) -> Option<Option<i64>>;

async fn check(
    tables: &Tables,
    model: &Model,
    filter: &str,
    keep: impl Fn(i64) -> bool,
) -> Result<()> {
    let mut rows = rows_of(
        &tables
            .sql(&format!("SELECT id, p, v FROM t WHERE {filter}"))
            .await?,
    )?;
    rows.sort_unstable();
    let mut expected = model
        .iter()
        .filter(|(_, (p, _))| keep(*p))
        .map(|(id, (p, v))| format!("{id}|{p}|{v}"))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(rows, expected, "{filter}");
    Ok(())
}

#[tokio::test]
async fn selective_writes_and_reads_of_a_merge_on_read_table_see_every_delete() -> Result<()> {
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
        let location = tables.dir.path().join("t");
        tables
            .sql(&format!(
                "CREATE TABLE t (id BIGINT, p BIGINT, v BIGINT) USING iceberg PARTITIONED BY (p) \
                 LOCATION '{}' TBLPROPERTIES ('format-version' = '{version}', \
                 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read')",
                location.display()
            ))
            .await?;
        tables
            .sql("INSERT INTO t SELECT id, id % 4, id FROM range(40)")
            .await?;
        let mut model: Model = (0..40).map(|id| (id, (id % 4, id))).collect();
        // Each write reads and changes one partition, as the scans that follow it do.
        let writes: [(&str, Change); 5] = [
            ("DELETE FROM t WHERE p = 1 AND id % 3 = 0", |id, p| {
                (p == 1 && id % 3 == 0).then_some(None)
            }),
            ("DELETE FROM t WHERE p = 2 AND id % 2 = 0", |id, p| {
                (p == 2 && id % 2 == 0).then_some(None)
            }),
            (
                "UPDATE t SET v = v + 100 WHERE p = 1 AND id % 5 = 1",
                |id, p| (p == 1 && id % 5 == 1).then_some(Some(100)),
            ),
            // A second delete of a file that has deletes of its own.
            ("DELETE FROM t WHERE p = 1 AND id % 3 = 1", |id, p| {
                (p == 1 && id % 3 == 1).then_some(None)
            }),
            ("DELETE FROM t WHERE p = 3 AND id > 30", |id, p| {
                (p == 3 && id > 30).then_some(None)
            }),
        ];
        for (statement, change) in writes {
            tables.sql(statement).await?;
            model.retain(|id, (p, v)| match change(*id, *p) {
                Some(None) => false,
                Some(Some(add)) => {
                    *v += add;
                    true
                }
                None => true,
            });
            for p in 0..4 {
                check(&tables, &model, &format!("p = {p}"), |q| q == p).await?;
            }
            check(&tables, &model, "p IN (1, 3)", |q| q == 1 || q == 3).await?;
            check(&tables, &model, "true", |_| true).await?;
            let count = "SELECT count(*) FROM t";
            assert_eq!(
                rows_of(&tables.sql(count).await?)?,
                [model.len().to_string()],
                "format version {version}: {statement}"
            );
            // Metadata counts the rows that deletion vectors leave.
            let plan = rows_of(&tables.sql(&format!("EXPLAIN {count}")).await?)?.join("\n");
            assert_eq!(plan.contains("DataSourceExec"), version == 2, "{plan}");
        }
        let count = rows_of(&tables.sql("SELECT count(*) FROM t WHERE p = 1").await?)?;
        assert_eq!(
            count,
            [model.values().filter(|(p, _)| *p == 1).count().to_string()],
            "format version {version}"
        );
    }
    Ok(())
}

/// A `MERGE` whose source has fewer rows than its target builds its hash join on the source,
/// even when files of the target have deletes: the target's scan counts the rows of its files.
#[tokio::test]
async fn a_merge_builds_its_join_on_the_smaller_source() -> Result<()> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::physical_plan::joins::HashJoinExec;
    use datafusion::physical_plan::{ExecutionPlan, displayable};
    use datafusion::prelude::SessionContext;
    use lakeserve_iceberg::physical_plan::merge_metadata_exec::IcebergMergeMetadataExec;
    use lakeserve_plan::config::PlanConfig;

    let tables = Tables::new()?;
    {
        let state = tables.session.state_ref();
        let mut state = state.write();
        let config = state.config_mut();
        config.set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
        let optimizer = &mut config.options_mut().optimizer;
        optimizer.hash_join_single_partition_threshold = 0;
        optimizer.hash_join_single_partition_threshold_rows = 0;
    }
    let location = tables.dir.path().join("t");
    tables
        .sql(&format!(
            "CREATE TABLE t (id BIGINT, v BIGINT) USING iceberg LOCATION '{}' \
             TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read', \
             'write.merge.mode' = 'merge-on-read')",
            location.display()
        ))
        .await?;
    tables
        .sql("INSERT INTO t SELECT id, 0 FROM range(1000)")
        .await?;
    tables
        .sql("INSERT INTO t SELECT id, 0 FROM range(1000, 2000)")
        .await?;
    tables.sql("DELETE FROM t WHERE id % 10 = 0").await?;

    let frame = tables
        .dataframe(
            "MERGE INTO t USING (SELECT id FROM range(0, 50)) s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET v = 1",
            PlanConfig::default(),
        )
        .await?;
    let plan = frame.create_physical_plan().await?;
    let shown = displayable(plan.as_ref())
        .set_show_statistics(true)
        .indent(true)
        .to_string();
    let mut build_sides = Vec::new();
    plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            let mut reads_target = false;
            join.left().apply(|below| {
                reads_target |= below.is::<IcebergMergeMetadataExec>();
                Ok(TreeNodeRecursion::Continue)
            })?;
            build_sides.push(reads_target);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(build_sides, [false], "{shown}");

    let ctx = SessionContext::new_with_state(tables.session.state());
    datafusion::physical_plan::collect(Arc::clone(&plan) as Arc<dyn ExecutionPlan>, ctx.task_ctx())
        .await?;
    let rows = rows_of(&tables.sql("SELECT count(*), sum(v) FROM t").await?)?;
    assert_eq!(rows, ["1800|45"]);
    Ok(())
}
