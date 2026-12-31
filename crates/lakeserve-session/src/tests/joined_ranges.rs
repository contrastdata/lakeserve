//! The range that one small table's filter keeps of a join key reaches the other small tables that
//! inner joins hold it equal to, and only them: every query returns what it returns without it.

use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::physical_plan::reuse::{PlanArtifacts, PlanReuse};
use datafusion::physical_plan::{collect, displayable};
use lakeserve_common_datafusion::scan::{parquet_scan, scan_filter_sample};
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

/// Dates of forty years, a day a row, each with its week and its year, one in a hundred without a
/// week; some sales; and more stock than planning runs filters on.
async fn tables() -> Result<Tables> {
    let tables = Tables::new()?;
    {
        let state = tables.session.state_ref();
        let mut state = state.write();
        let config = state.config_mut();
        config
            .options_mut()
            .extensions
            .insert(LakeserveOptions::default());
        config.set_extension(Arc::new(IcebergMetadataCache::new(
            &IcebergMetadataCacheOptions::default(),
        )));
    }
    set(&tables, "16000")?;
    tables
        .create("dates", "d BIGINT, week BIGINT, year BIGINT", "iceberg")
        .await?;
    tables
        .create("sales", "d BIGINT, n BIGINT", "iceberg")
        .await?;
    tables
        .create("stock", "d BIGINT, q BIGINT", "iceberg")
        .await?;
    for insert in [
        "INSERT INTO dates SELECT id, CASE WHEN id % 100 = 0 THEN NULL ELSE id DIV 7 END, \
         id DIV 365 FROM range(14600)",
        "INSERT INTO sales SELECT id * 7 % 14600, id FROM range(2000)",
        "INSERT INTO stock SELECT id * 11 % 14600, id FROM range(20000)",
    ] {
        tables.sql(insert).await?;
    }
    Ok(tables)
}

/// Has planning run the filters of tables of up to `rows` rows.
fn set(tables: &Tables, rows: &str) -> Result<()> {
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .set("lakeserve.optimizer.filter_sample_max_rows", rows)?;
    Ok(())
}

/// The plan of `sql`, as text, and its rows in order.
async fn run(tables: &Tables, sql: &str) -> Result<(String, Vec<String>)> {
    let frame = tables.dataframe(sql, PlanConfig::default()).await?;
    let plan = frame.create_physical_plan().await?;
    let text = displayable(plan.as_ref()).indent(false).to_string();
    let mut rows = rows_of(&collect(plan, tables.session.task_ctx()).await?)?;
    rows.sort_unstable();
    Ok((text, rows))
}

/// How many scans of the plan of `sql` read only the weeks of the fourth year, 156 to 208, which
/// must not change its rows.
async fn narrowed(tables: &Tables, sql: &str) -> Result<usize> {
    set(tables, "0")?;
    let (plan, expected) = run(tables, sql).await?;
    assert!(!plan.contains(">= 156"), "{sql}\n{plan}");
    assert!(!expected.is_empty(), "{sql}");
    set(tables, "16000")?;
    let (plan, rows) = run(tables, sql).await?;
    assert_eq!(rows, expected, "{sql}\n{plan}");
    Ok(plan
        .lines()
        .filter(|line| {
            line.contains("DataSourceExec") && line.contains(">= 156") && line.contains("<= 208")
        })
        .count())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_reaches_the_small_tables_of_inner_joins() -> Result<()> {
    let tables = tables().await?;
    for (sql, scans) in [
        // The weeks of a year, of the dates of the stock.
        (
            "SELECT count(*), sum(q), sum(n) FROM sales \
             JOIN dates a ON sales.d = a.d JOIN dates b ON a.week = b.week \
             JOIN stock ON stock.d = b.d WHERE a.year = 3",
            1,
        ),
        // The filter on either side, under names of a subquery.
        (
            "SELECT count(*), sum(x) FROM (SELECT week AS w, d AS x FROM dates) b \
             JOIN dates a ON b.w = a.week WHERE a.year = 3",
            1,
        ),
        // On through a second join on the week.
        (
            "SELECT count(*), sum(c.d) FROM dates a JOIN dates b ON a.week = b.week \
             JOIN dates c ON b.week = c.week WHERE a.year = 3",
            2,
        ),
        // The join under an aggregate, and under an outer join.
        (
            "SELECT s.d, t.c FROM sales s LEFT JOIN (SELECT b.d, count(*) AS c FROM dates a \
             JOIN dates b ON a.week = b.week WHERE a.year = 3 GROUP BY b.d) t ON s.d = t.d",
            1,
        ),
    ] {
        assert_eq!(narrowed(&tables, sql).await?, scans, "{sql}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_stops_where_other_rows_count() -> Result<()> {
    let tables = tables().await?;
    for sql in [
        // The rows without a match are in the result.
        "SELECT b.d AS bd, a.d AS ad FROM (SELECT * FROM dates WHERE year = 3) a \
         RIGHT JOIN dates b ON a.week = b.week",
        "SELECT b.d AS bd, a.d AS ad FROM (SELECT * FROM dates WHERE year = 3) a \
         FULL JOIN dates b ON a.week = b.week",
        "SELECT d FROM dates WHERE NOT EXISTS \
         (SELECT 1 FROM dates a WHERE a.year = 3 AND a.week = dates.week)",
        // NULL joins NULL.
        "SELECT count(*) FROM dates a JOIN dates b ON a.week <=> b.week WHERE a.year = 3",
        // The rows before the join count.
        "SELECT a.d, r FROM dates a JOIN \
         (SELECT week, row_number() OVER (ORDER BY d) AS r FROM dates) b ON a.week = b.week \
         WHERE a.year = 3",
        "SELECT count(*), min(b.d) FROM dates a JOIN \
         (SELECT * FROM dates ORDER BY d DESC LIMIT 3000) b ON a.week = b.week WHERE a.year = 3",
        // Most of the weeks, and too many of them to matter.
        "SELECT count(*) FROM dates a JOIN dates b ON a.week = b.week WHERE a.year > 1",
        "SELECT count(*) FROM dates a JOIN dates b ON a.week = b.week WHERE a.year < 4",
    ] {
        assert_eq!(narrowed(&tables, sql).await?, 0, "{sql}");
    }
    // A filter whose rows depend on those it sees.
    let sql = "SELECT count(*) FROM dates a JOIN (SELECT * FROM dates WHERE rand(7) < 0.5) b \
               ON a.week = b.week WHERE a.year = 3";
    let (plan, _) = run(&tables, sql).await?;
    assert!(!plan.contains(">= 156"), "{plan}");
    // One of two reads of a table expression.
    let sql = "WITH t AS (SELECT * FROM dates) SELECT t.d AS td, x.d AS xd FROM \
               (SELECT b.d FROM dates a JOIN t b ON a.week = b.week WHERE a.year = 3) x \
               RIGHT JOIN t ON x.d = t.d";
    assert!(narrowed(&tables, sql).await? <= 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_is_of_the_snapshot_that_the_query_reads() -> Result<()> {
    let tables = tables().await?;
    let sql = "SELECT count(*), max(b.week) FROM dates a JOIN dates b ON a.week = b.week \
               WHERE a.year = 3";
    assert_eq!(narrowed(&tables, sql).await?, 1);
    // A week far from the others joins the year: the range is most of the weeks.
    tables
        .sql("INSERT INTO dates VALUES (40000, 5000, 3)")
        .await?;
    tables
        .sql("INSERT INTO dates VALUES (40001, 5000, 4)")
        .await?;
    let (_, rows) = run(&tables, sql).await?;
    set(&tables, "0")?;
    assert_eq!(run(&tables, sql).await?.1, rows);
    assert!(rows[0].ends_with("|5000"), "{rows:?}");
    set(&tables, "16000")?;
    tables.sql("DELETE FROM dates WHERE d >= 40000").await?;
    narrowed(&tables, sql).await?;
    Ok(())
}

/// The rows of `sql` with ranges passed on are those without.
async fn unchanged(tables: &Tables, sql: &str) -> Result<()> {
    let (plan, rows) = run(tables, sql).await?;
    set(tables, "0")?;
    let (_, expected) = run(tables, sql).await?;
    set(tables, "16000")?;
    assert_eq!(rows, expected, "{sql}\n{plan}");
    Ok(())
}

const YEAR: &str = "SELECT count(*), min(b.week), max(b.week) FROM dates a JOIN dates b \
                    ON a.week = b.week WHERE a.year = 3";

/// A query that reads some of the files of a snapshot keeps a sample of their rows alone, which
/// says nothing of the rows of a query with the same filter that reads them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_is_not_of_a_query_that_read_fewer_files() -> Result<()> {
    for first in [
        "SELECT week FROM dates WHERE year = 3 ORDER BY week DESC LIMIT 5",
        "SELECT week FROM dates WHERE year = 3 LIMIT 5",
        "SELECT sum(week) FROM dates TABLESAMPLE SYSTEM (50 PERCENT) WHERE year = 3",
    ] {
        let tables = tables().await?;
        tables.sql("DROP TABLE dates").await?;
        tables
            .create("dates2", "d BIGINT, week BIGINT, year BIGINT", "iceberg")
            .await?;
        // Three files whose rows of the year hold its last, middle and first weeks.
        for insert in [
            "INSERT INTO dates2 SELECT id, id DIV 7, 3 FROM range(1400, 1460)",
            "INSERT INTO dates2 SELECT id, id DIV 7, id DIV 365 FROM range(1435, 14600)",
            "INSERT INTO dates2 SELECT id, id DIV 7, id DIV 365 FROM range(730, 1400)",
        ] {
            tables.sql(insert).await?;
        }
        tables.sql(&first.replace("dates", "dates2")).await?;
        unchanged(&tables, &YEAR.replace("dates", "dates2")).await?;
    }
    Ok(())
}

/// A table's schema can change without a snapshot: the values of a column are not those of the
/// column that had its name, nor of its type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_is_of_the_schema_that_the_query_reads() -> Result<()> {
    let tables = tables().await?;
    unchanged(&tables, YEAR).await?;
    for alter in [
        "ALTER TABLE dates RENAME COLUMN week TO w0",
        "ALTER TABLE dates RENAME COLUMN d TO week",
    ] {
        tables.sql(alter).await?;
    }
    unchanged(&tables, YEAR).await?;

    tables
        .create("narrow", "d BIGINT, week INT, year BIGINT", "iceberg")
        .await?;
    tables
        .sql("INSERT INTO narrow SELECT id, CAST(id DIV 7 AS INT), id DIV 365 FROM range(14600)")
        .await?;
    let year = YEAR.replace("dates", "narrow");
    unchanged(&tables, &year).await?;
    tables
        .sql("ALTER TABLE narrow ALTER COLUMN week TYPE BIGINT")
        .await?;
    unchanged(&tables, &year).await?;
    Ok(())
}

/// Whether each scan of the plan of `sql` has the rows that its filter keeps, by planning.
async fn sampled(tables: &Tables, sql: &str) -> Result<Vec<bool>> {
    let frame = tables.dataframe(sql, PlanConfig::default()).await?;
    let plan = frame.create_physical_plan().await?;
    let mut scans = vec![];
    plan.apply(|node| {
        if let Some((config, _)) = parquet_scan(node) {
            scans.push(scan_filter_sample(config).is_some());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(scans)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planning_filters_a_table_only_if_it_reads_estimates() -> Result<()> {
    const LOOKUP: &str = "SELECT d, week, year FROM dates WHERE year = 3";
    let tables = tables().await?;
    let artifacts = ArtifactCache::new(64 << 20).ok_or("no cache")?;
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(PlanReuse(artifacts as Arc<dyn PlanArtifacts>)));
    for sql in [
        LOOKUP,
        "SELECT count(*), sum(week), max(d) FROM dates WHERE year = 3",
        "SELECT x + 1 FROM (SELECT week AS x FROM dates WHERE year = 3) WHERE x > 160 LIMIT 5",
    ] {
        assert_eq!(sampled(&tables, sql).await?, [false], "{sql}");
    }
    for sql in [
        "SELECT week, count(*) FROM dates WHERE year = 3 GROUP BY week",
        "SELECT count(DISTINCT week) FROM dates WHERE year = 3",
        "SELECT d, week FROM dates WHERE year = 3 ORDER BY week LIMIT 5",
    ] {
        assert_eq!(sampled(&tables, sql).await?, [true], "{sql}");
    }
    // Queries take the files that others with the same scan planned, but not their estimates.
    let joined = format!("SELECT a.*, n FROM ({LOOKUP}) a JOIN sales ON a.d = sales.d");
    for _ in 0..2 {
        // The sales are read in the range of the dates that the lookup keeps.
        assert_eq!(sampled(&tables, &joined).await?, [true, true]);
        assert_eq!(sampled(&tables, LOOKUP).await?, [false]);
    }
    Ok(())
}
