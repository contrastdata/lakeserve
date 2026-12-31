//! Which queries take the optimized plan that their server kept, and which are planned anew.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::reuse::{PlanArtifacts, PlanReuse};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, Partitioning, collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_common_datafusion::history::timed;
use lakeserve_common_datafusion::session::job::{JobRunner, JobService};
use lakeserve_common_datafusion::session::parallelism::Parallelism;
use lakeserve_common_datafusion::session::topology::{Classification, ProcessResources, Topology};
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_execution::options::default_session_options;
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_physical_optimizer::parallelism::local_parallelism;
use lakeserve_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::{KeptPlans, plan_statement, statement_plan};
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;

use super::tables::{Result, Tables, rows_of};
use crate::optimizer::{default_analyzer_rules, default_optimizer_rules};

/// The plan of the statement `sql` as it comes from a client: a query in a node for the parameters
/// that it may bind.
pub(super) fn sent(sql: &str) -> Result<spec::Plan> {
    Ok(match from_ast_statement(parse_one_statement(sql)?)? {
        spec::Plan::Query(query) => {
            spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::WithParameters {
                input: Box::new(query),
                positional_arguments: vec![],
                named_arguments: vec![],
            }))
        }
        command => command,
    })
}

/// A session of a server that keeps plans, and a directory `files` with one file of the columns
/// `a`, 1 to 3, and `s`.
struct Fixture {
    tables: Tables,
    plans: Arc<KeptPlans>,
    iceberg: Arc<IcebergMetadataCache>,
    /// What the scans of tables planned: a copy of a physical plan needs it kept.
    artifacts: Arc<ArtifactCache>,
}

impl Fixture {
    fn new() -> Result<Self> {
        let mut tables = Tables::new()?;
        tables.session = server_session(&tables.session)?;
        let fixture = Self {
            tables,
            plans: Arc::default(),
            iceberg: Arc::new(IcebergMetadataCache::new(&Default::default())),
            artifacts: ArtifactCache::new(64 << 20).ok_or("no cache")?,
        };
        fixture.share_plans(&fixture.tables.session);
        fixture.write("one", vec![("a", ints(1..4)), ("s", text(3))])?;
        Ok(fixture)
    }

    /// Makes `session` one of the server's, with the options that a server's start with.
    fn share_plans(&self, session: &SessionContext) {
        let state = session.state_ref();
        let mut state = state.write();
        let config = state.config_mut();
        let mut options = SessionConfig::from(default_session_options());
        std::mem::swap(options.options_mut(), config.options_mut());
        config.set_extension(Arc::clone(&self.plans));
        config.set_extension(Arc::clone(&self.iceberg));
        let artifacts = Arc::clone(&self.artifacts) as Arc<dyn PlanArtifacts>;
        config.set_extension(Arc::new(PlanReuse(artifacts)));
        // The server runs its queries itself.
        let runner = LocalJobRunner::new("kept".to_string());
        config.set_extension(Arc::new(JobService::new(Box::new(runner))));
    }

    fn write(&self, name: &str, columns: Vec<(&str, ArrayRef)>) -> Result<()> {
        let dir = self.dir();
        std::fs::create_dir_all(&dir)?;
        write_parquet(&dir.join(format!("{name}.parquet")), columns)
    }

    fn dir(&self) -> std::path::PathBuf {
        self.tables.dir.path().join("files")
    }

    /// `sql` with `$t` for a read of the files.
    fn sql(&self, sql: &str) -> String {
        sql.replace("$t", &format!("parquet.`{}`", self.dir().display()))
            .replace("$d", &self.dir().display().to_string())
    }

    async fn run(&self, sql: &str) -> Result<(bool, Vec<String>)> {
        self.run_as(&self.tables.session, PlanConfig::default(), sql)
            .await
    }

    /// Runs `sql` as a query that ran before, whose plan is kept if it may be, and tells whether
    /// it took a kept plan, with its rows.
    async fn run_as(
        &self,
        session: &SessionContext,
        config: PlanConfig,
        sql: &str,
    ) -> Result<(bool, Vec<String>)> {
        let plan = sent(&self.sql(sql))?;
        // Resolving it is enough to be remembered; an error is that of the run below.
        let _ = statement_plan(session, Arc::new(config.clone()), plan).await;
        self.run_once(session, config, sql).await
    }

    /// Runs `sql`, and tells whether it took a kept plan, with its rows.
    async fn run_once(
        &self,
        session: &SessionContext,
        config: PlanConfig,
        sql: &str,
    ) -> Result<(bool, Vec<String>)> {
        let sql = self.sql(sql);
        let plan = sent(&sql)?;
        let plan = statement_plan(session, Arc::new(config), plan)
            .await
            .map_err(|e| format!("{sql}: {e}"))?;
        let taken = plan.resolved().is_none();
        let (plan, ..) = plan_statement(session, plan)
            .await
            .map_err(|e| format!("{sql}: {e}"))?;
        let rows = rows_of(&collect(plan, session.task_ctx()).await?)?;
        Ok((taken, rows))
    }

    /// Whether a run of `sql` takes the plan of the one before; both give the same rows.
    async fn is_kept(&self, sql: &str) -> Result<bool> {
        let (first, rows) = self.run(sql).await?;
        assert!(!first, "{sql}");
        let (second, again) = self.run(sql).await?;
        assert_eq!(rows, again, "{sql}");
        Ok(second)
    }
}

/// `session` with the analyzer and optimizer rules of a server's, and with every listing of files
/// made anew, as a test may change them.
fn server_session(session: &SessionContext) -> Result<SessionContext> {
    let caches = CacheManagerConfig::default().with_list_files_cache_limit(0);
    let runtime = RuntimeEnvBuilder::new()
        .with_cache_manager(caches)
        .build_arc()?;
    Ok(SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(session.state())
            .with_runtime_env(runtime)
            .with_analyzer_rules(default_analyzer_rules())
            .with_optimizer_rules(default_optimizer_rules())
            .build(),
    ))
}

fn ints(values: std::ops::Range<i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(values))
}

fn strings(rows: &[&str]) -> Vec<String> {
    rows.iter().map(ToString::to_string).collect()
}

fn text(rows: usize) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(
        (0..rows).map(|row| format!("s{row}")),
    ))
}

fn write_parquet(path: &Path, columns: Vec<(&str, ArrayRef)>) -> Result<()> {
    let batch = RecordBatch::try_from_iter(columns)?;
    let file = std::fs::File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

/// A query whose plan has a scalar subquery and a `WITH` table that is computed once for two
/// references: parts that run apart from the rest.
const PARTS: &str = "WITH g AS (SELECT s, sum(a) AS t FROM $t GROUP BY s) \
     SELECT x.t, y.t, (SELECT max(a) FROM $t WHERE a < 100) AS m \
     FROM g x, g y WHERE x.s = 's0' AND y.s = 's1'";

#[tokio::test]
async fn a_plan_is_kept_from_the_second_run_on() -> Result<()> {
    let fixture = Fixture::new()?;
    let run = |sql| fixture.run_once(&fixture.tables.session, PlanConfig::default(), sql);
    let rows = vec!["5|2".to_string()];
    for taken in [false, false, true, true] {
        assert_eq!(run(SUM).await?, (taken, rows.clone()));
    }
    // Another query starts anew, also between the runs of the first. The second run has the
    // plan of their shape.
    let other = SUM.replace("a > 1", "a > 2");
    for taken in [false, true, true] {
        assert_eq!(run(&other).await?.0, taken);
        assert!(run(SUM).await?.0);
    }
    Ok(())
}

const SUM: &str = "WITH v AS (SELECT a, s FROM $t) SELECT sum(a), count(*) AS n FROM v WHERE a > 1";

#[tokio::test]
async fn a_repeated_query_takes_the_kept_plan_and_sees_new_files() -> Result<()> {
    let fixture = Fixture::new()?;
    assert_eq!(fixture.run(SUM).await?, (false, vec!["5|2".to_string()]));
    assert_eq!(fixture.run(SUM).await?, (true, vec!["5|2".to_string()]));
    // The plan holds the schema of the files, not the files.
    fixture.write("two", vec![("a", ints(10..12)), ("s", text(2))])?;
    assert_eq!(fixture.run(SUM).await?, (true, vec!["26|4".to_string()]));
    // Another literal is another query.
    let other = SUM.replace("a > 1", "a > 2");
    assert_eq!(
        fixture.run(&other).await?,
        (false, vec!["24|3".to_string()])
    );
    Ok(())
}

#[tokio::test]
async fn parts_of_a_kept_plan_that_run_apart_see_changed_files() -> Result<()> {
    let queries = [
        (
            "SELECT a FROM $t WHERE a = (SELECT max(a) FROM $t WHERE a < 100)",
            vec!["3"],
            vec!["21"],
        ),
        (PARTS, vec!["1|2|3"], vec!["25|27|21"]),
        (
            "SELECT count(*), sum(a) FROM $t WHERE a IN (SELECT a + 1 FROM $t)",
            vec!["2|5"],
            vec!["4|42"],
        ),
        ("SELECT count(DISTINCT s) FROM $t", vec!["3"], vec!["4"]),
        (
            "SELECT s, count(DISTINCT a) FROM $t GROUP BY s ORDER BY s",
            vec!["s0|1", "s1|1", "s2|1"],
            vec!["s0|2", "s1|2", "s2|1", "s3|1"],
        ),
    ];
    let fixture = Fixture::new()?;
    for (sql, before, _) in &queries {
        assert_eq!(fixture.run(sql).await?, (false, strings(before)), "{sql}");
        assert_eq!(fixture.run(sql).await?, (true, strings(before)), "{sql}");
    }
    // One file replaced in place, and one more.
    fixture.write("one", vec![("a", ints(5..9)), ("s", text(4))])?;
    fixture.write("two", vec![("a", ints(20..22)), ("s", text(2))])?;
    for (sql, _, after) in &queries {
        assert_eq!(fixture.run(sql).await?, (true, strings(after)), "{sql}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn queries_run_one_kept_plan_at_once() -> Result<()> {
    const TASKS: usize = 8;
    let fixture = Arc::new(Fixture::new()?);
    assert!(fixture.is_kept(PARTS).await?);
    let plan = sent(&fixture.sql(PARTS))?;
    let session = &fixture.tables.session;
    let plan = statement_plan(session, Arc::default(), plan).await?;
    let (plan, ..) = plan_statement(session, plan).await?;
    let plan = displayable(plan.as_ref()).indent(false).to_string();
    for part in ["MaterializedCteExec", "ScalarSubqueryExec"] {
        assert!(plan.contains(part), "{plan}");
    }

    let start = Arc::new(tokio::sync::Barrier::new(TASKS));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..TASKS {
        let session = server_session(&fixture.tables.session)?;
        fixture.share_plans(&session);
        let (fixture, start) = (Arc::clone(&fixture), Arc::clone(&start));
        tasks.spawn(async move {
            start.wait().await;
            for _ in 0..20 {
                let run = fixture.run_as(&session, PlanConfig::default(), PARTS);
                let run = run.await.map_err(|e| e.to_string())?;
                assert_eq!(run, (true, strings(&["1|2|3"])));
            }
            Ok::<_, String>(())
        });
    }
    while let Some(task) = tasks.join_next().await {
        task??;
    }
    Ok(())
}

#[tokio::test]
async fn a_query_too_large_is_not_kept() -> Result<()> {
    let fixture = Fixture::new()?;
    let list = |values: i64| {
        let values = (1..=values).map(|value| value.to_string());
        format!(
            "SELECT count(*) FROM $t WHERE a IN ({})",
            values.collect::<Vec<_>>().join(", ")
        )
    };
    assert!(fixture.is_kept(&list(10)).await?);
    assert!(!fixture.is_kept(&list(5000)).await?);
    Ok(())
}

#[tokio::test]
async fn queries_over_files_are_kept() -> Result<()> {
    let fixture = Fixture::new()?;
    for sql in [
        "SELECT * FROM $t",
        "SELECT * FROM read_parquet('$d/*.parquet')",
        "SELECT count(*) FROM '$d/*.parquet'",
        "SELECT DISTINCT s FROM $t ORDER BY s LIMIT 2",
        "SELECT x.a FROM $t x JOIN $t y ON x.a = y.a + 1 ORDER BY x.a",
        "SELECT a FROM $t WHERE a = (SELECT max(a) FROM $t)",
        "SELECT a FROM $t x WHERE EXISTS (SELECT 1 FROM $t y WHERE y.a = x.a + 1) ORDER BY a",
        "SELECT a FROM $t UNION ALL SELECT a + 10 FROM $t ORDER BY a",
        "SELECT a, row_number() OVER (ORDER BY a DESC) FROM $t ORDER BY a",
        "SELECT s, count(DISTINCT a) FROM $t GROUP BY s HAVING count(*) > 0 ORDER BY s",
        "WITH g AS (SELECT s, sum(a) AS t FROM $t GROUP BY s) \
         SELECT x.t, y.t FROM g x, g y WHERE x.s = 's0' AND y.s = 's1'",
        // Parsing a timestamp is stable only for the sake of strings without a date.
        "SELECT count(*) FROM $t WHERE to_timestamp('2020-01-01 12:30:00') < to_timestamp(s) \
         OR a > 0",
    ] {
        let sql = match sql.contains("to_timestamp(s)") {
            true => sql.replace("to_timestamp(s)", "try_to_timestamp(s)"),
            false => sql.to_string(),
        };
        assert!(fixture.is_kept(&sql).await?, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn sessions_share_a_plan_only_if_all_that_it_depends_on_agrees() -> Result<()> {
    let fixture = Fixture::new()?;
    let default = PlanConfig::default;
    let (first, _) = fixture.run(SUM).await?;
    assert!(!first);
    // Another session of the server.
    let other = Tables::sharing(
        Arc::clone(&fixture.tables.catalog),
        Arc::clone(&fixture.tables.pins),
    )?
    .session;
    fixture.share_plans(&other);
    assert!(fixture.run_as(&other, default(), SUM).await?.0);

    let configs = [
        PlanConfig {
            session_timezone: Arc::from("America/New_York"),
            ..default()
        },
        PlanConfig {
            ansi_mode: false,
            ..default()
        },
        PlanConfig {
            case_sensitive: true,
            ..default()
        },
        PlanConfig {
            session_user_id: "somebody else".to_string(),
            ..default()
        },
    ];
    for config in configs {
        assert!(!fixture.run_as(&other, config.clone(), SUM).await?.0);
        assert!(fixture.run_as(&other, config, SUM).await?.0);
        assert!(fixture.run_as(&other, default(), SUM).await?.0);
    }

    let set = |key: &str, value: &str| -> Result<()> {
        let state = other.state_ref();
        let mut state = state.write();
        Ok(state.config_mut().options_mut().set(key, value)?)
    };
    for (key, value, before) in [
        ("datafusion.execution.time_zone", "Asia/Tokyo", ""),
        ("datafusion.execution.batch_size", "100", "8192"),
        ("datafusion.optimizer.max_passes", "2", "3"),
        ("lakeserve.optimizer.materialize_ctes", "false", "true"),
        ("lakeserve.reuse.rows", "false", "true"),
    ] {
        set(key, value)?;
        assert!(!fixture.run_as(&other, default(), SUM).await?.0, "{key}");
        assert!(fixture.run_as(&other, default(), SUM).await?.0, "{key}");
        if before.is_empty() {
            let state = other.state_ref();
            let mut state = state.write();
            state.config_mut().options_mut().execution.time_zone = None;
        } else {
            set(key, before)?;
        }
        assert!(fixture.run_as(&other, default(), SUM).await?.0, "{key}");
    }

    fixture.tables.sql("CREATE DATABASE elsewhere").await?;
    let catalogs = other.extension::<CatalogManager>()?;
    let database = "SELECT current_database(), count(*) FROM $t";
    let (_, rows) = fixture.run_as(&other, default(), database).await?;
    assert_eq!(rows, ["default|3"]);
    catalogs.set_default_database(vec!["elsewhere"]).await?;
    assert!(!fixture.run_as(&other, default(), SUM).await?.0);
    let (taken, rows) = fixture.run_as(&other, default(), database).await?;
    assert_eq!((taken, rows), (false, vec!["elsewhere|3".to_string()]));
    Ok(())
}

#[tokio::test]
async fn files_of_another_schema_are_planned_anew() -> Result<()> {
    let fixture = Fixture::new()?;
    let sql = "SELECT * FROM $t ORDER BY a";
    assert!(fixture.is_kept(sql).await?);
    // The same columns of another type.
    fixture.write("one", vec![("a", text(2)), ("s", ints(5..7))])?;
    let rows = vec!["s0|5".to_string(), "s1|6".to_string()];
    assert_eq!(fixture.run(sql).await?, (false, rows.clone()));
    assert_eq!(fixture.run(sql).await?, (true, rows));
    // A directory that is a column.
    let nested = fixture.dir().join("p=x");
    std::fs::create_dir_all(&nested)?;
    std::fs::rename(fixture.dir().join("one.parquet"), nested.join("a.parquet"))?;
    let rows = vec!["s0|5|x".to_string(), "s1|6|x".to_string()];
    assert_eq!(fixture.run(sql).await?, (false, rows.clone()));
    assert_eq!(fixture.run(sql).await?, (true, rows));
    // A second file with another column.
    write_parquet(
        &nested.join("b.parquet"),
        vec![("a", text(1)), ("s", ints(7..8)), ("more", ints(9..10))],
    )?;
    let (taken, rows) = fixture.run(sql).await?;
    assert!(!taken);
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&"s0|7|9|x".to_string()), "{rows:?}");
    // Files that are gone fail the query as they would without the plan.
    std::fs::remove_dir_all(fixture.dir())?;
    assert!(fixture.run(sql).await.is_err());
    Ok(())
}

#[tokio::test]
async fn queries_that_may_mean_something_else_next_time_are_not_kept() -> Result<()> {
    let fixture = Fixture::new()?;
    let tables = &fixture.tables;
    let sql = fixture.sql("CREATE TEMPORARY VIEW temporary AS SELECT a FROM $t");
    tables.sql(&sql).await?;
    let sql = fixture.sql("CREATE VIEW persistent AS SELECT a FROM $t");
    tables.sql(&sql).await?;
    tables.create("stored", "a BIGINT", "iceberg").await?;
    tables.sql("INSERT INTO stored VALUES (1), (2)").await?;
    for sql in [
        "SELECT now() > DATE'2020-01-01' AND a > 0 FROM $t",
        "SELECT count(*) FROM $t WHERE current_timestamp() > DATE'2020-01-01'",
        "SELECT count(*) FROM $t WHERE current_date() > DATE'2020-01-01'",
        "SELECT count(*) FROM $t WHERE current_date > DATE'2020-01-01'",
        "SELECT count(*) FROM $t WHERE (SELECT max(current_date) FROM $t) > DATE'2020-01-01'",
        "SELECT count(*) FROM $t WHERE rand() >= 0",
        // Evaluated as the query resolves.
        "SELECT approx_percentile(a, rand()) >= 1 FROM $t",
        // Optimizing folds the first to a time of today, and the second once it is a constant.
        "SELECT count(*) FROM $t WHERE to_timestamp('12:30:00') > to_timestamp('2020-01-01')",
        "SELECT count(*) FROM (SELECT '12:30' AS c, a FROM $t) \
         WHERE to_timestamp(c) > to_timestamp('2020-01-01')",
        "SELECT count(*) >= 0 FROM $t TABLESAMPLE (50 PERCENT)",
        "SELECT count(*) FROM temporary",
        "SELECT count(*) FROM $t x JOIN temporary y ON x.a = y.a",
        "SELECT count(*) FROM persistent",
        "SELECT count(*) FROM stored x JOIN persistent y ON x.a = y.a",
        "SELECT count(*) >= 0 FROM stored TABLESAMPLE (50 PERCENT)",
        "SELECT count(*) FROM IDENTIFIER('stored')",
        "SELECT count(*) FROM stored.snapshots",
        "SELECT count(*) FROM stored VERSION AS OF 'main'",
        "SELECT * FROM (SELECT a, s FROM $t) PIVOT (sum(a) FOR (s) IN ('s0', 's1'))",
        "WITH RECURSIVE r AS (SELECT a FROM $t) SELECT count(*) FROM r",
        "SELECT * FROM range(3)",
    ] {
        assert!(!fixture.is_kept(sql).await?, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn a_view_that_takes_the_name_of_a_cte_is_not_mistaken_for_it() -> Result<()> {
    let fixture = Fixture::new()?;
    let sql = "WITH v AS (SELECT a FROM $t) SELECT count(*) FROM v";
    assert!(fixture.is_kept(sql).await?);
    fixture
        .tables
        .sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS a")
        .await?;
    // The query's own name still comes first.
    assert_eq!(fixture.run(sql).await?, (true, vec!["3".to_string()]));
    Ok(())
}

#[tokio::test]
async fn a_registered_function_ends_the_use_of_kept_plans() -> Result<()> {
    use datafusion::logical_expr::ScalarUDF;
    use lakeserve_function::scalar::multi_expr::MultiExpr;

    let fixture = Fixture::new()?;
    assert!(fixture.is_kept(SUM).await?);
    let catalogs = fixture.tables.session.extension::<CatalogManager>()?;
    catalogs.register_function(ScalarUDF::from(MultiExpr::new()))?;
    assert!(!fixture.run(SUM).await?.0);
    assert!(!fixture.run(SUM).await?.0);
    Ok(())
}

#[tokio::test]
async fn sessions_can_turn_kept_plans_off_or_verify_them() -> Result<()> {
    let fixture = Fixture::new()?;
    let set = |key: &str, value: &str| -> Result<()> {
        let state = fixture.tables.session.state_ref();
        let mut state = state.write();
        Ok(state.config_mut().options_mut().set(key, value)?)
    };
    set("lakeserve.optimizer.keep_plans.enabled", "false")?;
    assert!(!fixture.is_kept(SUM).await?);
    set("lakeserve.optimizer.keep_plans.enabled", "true")?;
    set("lakeserve.optimizer.keep_plans.verify", "true")?;
    // Planned anew each time, and compared with the plan kept before.
    assert!(!fixture.is_kept(SUM).await?);
    assert!(
        !fixture
            .is_kept("SELECT a FROM $t WHERE a = (SELECT max(a) FROM $t)")
            .await?
    );
    Ok(())
}

/// Queries whose operators share state as they run, or fill dynamic filters that their scans
/// apply, over 1000 values of `a` in two files: with their rows.
const SHARING: [(&str, &str); 6] = [
    ("SELECT a FROM $t ORDER BY a DESC LIMIT 3", "999|998|997"),
    (
        "SELECT s, count(*) AS n, max(a) AS m FROM $t GROUP BY s ORDER BY m DESC LIMIT 2",
        "s499,2,999|s498,2,998",
    ),
    (
        "SELECT min(a), max(a), count(*) FROM $t WHERE a > 10",
        "11,999,989",
    ),
    (
        "SELECT count(DISTINCT s), sum(a) FROM $t WHERE a >= 500",
        "500,374750",
    ),
    (
        "SELECT x.a FROM $t x JOIN $t y ON x.a = y.a + 1 WHERE y.a < 3 ORDER BY x.a",
        "1|2|3",
    ),
    (
        "SELECT a FROM $t UNION ALL SELECT a + 1000 FROM $t ORDER BY a DESC LIMIT 1",
        "1999",
    ),
];

/// Queries with subqueries, or with subplans that several operators read, with their rows.
const NESTED: [(&str, &str); 7] = [
    (
        "SELECT count(*) FROM $t WHERE a > (SELECT avg(a) FROM $t)",
        "500",
    ),
    (
        "SELECT a FROM $t x WHERE EXISTS (SELECT 1 FROM $t y WHERE y.a = x.a + 997) ORDER BY a",
        "0|1|2",
    ),
    (
        "WITH c AS (SELECT s, max(a) AS m FROM $t GROUP BY s) \
         SELECT count(*), max(x.m) FROM c x JOIN c y ON x.m = y.m + 1",
        "499,999",
    ),
    (
        "SELECT x.a, y.a FROM $t x LEFT JOIN (SELECT a FROM $t WHERE a > 998) y ON x.a = y.a \
         WHERE x.a >= 998 ORDER BY x.a LIMIT 1",
        "998,",
    ),
    (
        "SELECT a FROM (SELECT a, row_number() OVER (PARTITION BY s ORDER BY a DESC) AS r \
         FROM $t) WHERE r = 1 ORDER BY a DESC LIMIT 2",
        "999|998",
    ),
    // The subquery is read above an aggregation, beside the rows and in a join's condition.
    (
        "WITH c AS (SELECT s, max(a) AS m, min(a) AS l FROM $t GROUP BY s) \
         SELECT x.m, x.m - (SELECT max(l) FROM c) FROM c x JOIN c y \
         ON x.s = y.s AND x.m + y.l > 997 + (SELECT max(l) FROM c) ORDER BY 1",
        "999,500",
    ),
    (
        "SELECT s, sum(a) FROM $t GROUP BY s HAVING sum(a) > 1.99 * (SELECT avg(a) FROM $t) + 501 \
         ORDER BY s DESC LIMIT 2",
        "s499,1498|s498,1496",
    ),
];

fn expected(rows: &str) -> Vec<String> {
    rows.split('|').map(|row| row.replace(',', "|")).collect()
}

fn fixture_of_shared_state() -> Result<Fixture> {
    let fixture = Fixture::new()?;
    fixture.write("one", vec![("a", ints(0..500)), ("s", text(500))])?;
    fixture.write("two", vec![("a", ints(500..1000)), ("s", text(500))])?;
    Ok(fixture)
}

#[tokio::test]
async fn a_repeated_query_runs_a_copy_of_its_physical_plan() -> Result<()> {
    let fixture = fixture_of_shared_state()?;
    let session = &fixture.tables.session;
    for (sql, rows) in SHARING {
        let before = fixture.plans.physical_plans_copied();
        for run in 0..5u64 {
            let (_, found) = fixture
                .run_once(session, PlanConfig::default(), sql)
                .await?;
            assert_eq!(found, expected(rows), "{sql}, run {run}");
            // The second run keeps the plan that the later ones copy.
            assert_eq!(
                fixture.plans.physical_plans_copied() - before,
                run.saturating_sub(1),
                "{sql}, run {run}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn changed_files_are_planned_anew() -> Result<()> {
    const SQL: &str = "SELECT a FROM $t ORDER BY a DESC LIMIT 1";
    let fixture = fixture_of_shared_state()?;
    let run = || fixture.run_once(&fixture.tables.session, PlanConfig::default(), SQL);
    let copied = || fixture.plans.physical_plans_copied();
    for _ in 0..3 {
        assert_eq!(run().await?.1, ["999"]);
    }
    assert_eq!(copied(), 1);
    let grown = [("three", 2000, 1999), ("two", 700, 1999), ("three", 5, 699)];
    for (file, end, last) in grown {
        fixture.write(file, vec![("a", ints(0..end)), ("s", text(end as usize))])?;
        let before = copied();
        assert_eq!(run().await?.1, [last.to_string()], "{file}");
        assert_eq!(copied(), before, "{file}");
        assert_eq!(run().await?.1, [last.to_string()], "{file}");
        assert_eq!(copied(), before + 1, "{file}");
    }
    std::fs::remove_file(fixture.dir().join("two.parquet"))?;
    assert_eq!(run().await?.1, ["499"]);
    Ok(())
}

#[tokio::test]
async fn repeated_queries_with_subqueries_keep_their_rows() -> Result<()> {
    let fixture = fixture_of_shared_state()?;
    for (sql, rows) in NESTED {
        for run in 0..5 {
            let session = &fixture.tables.session;
            let (_, found) = fixture
                .run_once(session, PlanConfig::default(), sql)
                .await?;
            assert_eq!(found, expected(rows), "{sql}, run {run}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn copies_of_one_physical_plan_run_at_once() -> Result<()> {
    const TASKS: usize = 8;
    let fixture = Arc::new(fixture_of_shared_state()?);
    for (sql, rows) in SHARING.into_iter().chain(NESTED) {
        // One session, as each has a store and statistics of its own, which its plans are for. Its
        // second run keeps the plan that the tasks copy.
        let session = server_session(&fixture.tables.session)?;
        fixture.share_plans(&session);
        for _ in 0..2 {
            fixture
                .run_once(&session, PlanConfig::default(), sql)
                .await?;
        }
        let copied = fixture.plans.physical_plans_copied();
        let start = Arc::new(tokio::sync::Barrier::new(TASKS));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..TASKS {
            let (fixture, start) = (Arc::clone(&fixture), Arc::clone(&start));
            let session = session.clone();
            tasks.spawn(async move {
                start.wait().await;
                for _ in 0..10 {
                    let run = fixture.run_once(&session, PlanConfig::default(), sql);
                    let (_, found) = run.await.map_err(|e| e.to_string())?;
                    assert_eq!(found, expected(rows), "{sql}");
                }
                Ok::<_, String>(())
            });
        }
        while let Some(task) = tasks.join_next().await {
            task??;
        }
        let copied = fixture.plans.physical_plans_copied() - copied;
        assert!(copied > 0, "{sql}");
    }
    Ok(())
}

/// The partitions of the exchange of `plan`.
fn exchanged(plan: &Arc<dyn ExecutionPlan>) -> Result<usize> {
    let mut partitions = None;
    plan.apply(|node| {
        if let Some(exchange) = node.downcast_ref::<RepartitionExec>()
            && let Partitioning::Hash(_, count) = exchange.partitioning()
        {
            partitions = Some(*count);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    partitions.ok_or_else(|| "no exchange".into())
}

/// `session` on a server of 192 cores that chooses the partitions of its reductions, unless
/// `parallelism` has them set.
fn with_many_cores(session: &SessionContext, parallelism: &Arc<Parallelism>) -> SessionContext {
    let state = session.state();
    let config = (state.config().clone())
        .with_target_partitions(192)
        .with_extension(Arc::clone(parallelism));
    let rules = get_physical_optimizers(PhysicalOptimizerOptions {
        local_parallelism: local_parallelism(&config),
        ..Default::default()
    });
    SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(state)
            .with_config(config)
            .with_physical_optimizer_rules(rules)
            .build(),
    )
}

/// The runner of a server on which as many queries run as a test says.
struct Loaded {
    inner: LocalJobRunner,
    running: Arc<AtomicUsize>,
}

impl Loaded {
    /// Has the queries of `session` run by such a runner, and returns the number that run.
    fn run(session: &SessionContext) -> Arc<AtomicUsize> {
        let running = Arc::<AtomicUsize>::default();
        let runner = Self {
            inner: LocalJobRunner::new("loaded".to_string()),
            running: Arc::clone(&running),
        };
        (session.state_ref().write())
            .config_mut()
            .set_extension(Arc::new(JobService::new(Box::new(runner))));
        running
    }
}

#[async_trait]
impl JobRunner for Loaded {
    fn explain(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::common::Result<Option<String>> {
        self.inner.explain(ctx, plan)
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        self.inner.execute(ctx, plan).await
    }

    fn topology(&self) -> Arc<Topology> {
        let running = self.running.load(Ordering::Relaxed);
        Arc::new(Topology::local(ProcessResources::with_cores(8), running))
    }

    fn classify(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        config: &SessionConfig,
    ) -> datafusion::common::Result<Classification> {
        self.inner.classify(plan, config)
    }

    async fn stop(&self) {
        self.inner.stop().await;
    }
}

#[tokio::test]
async fn a_repeated_query_takes_its_plans_whatever_else_runs() -> Result<()> {
    let fixture = fixture_of_tables().await?;
    let session = &fixture.tables.session;
    let running = Loaded::run(session);
    let set = |option: &str, value: &str| {
        let state = session.state_ref();
        let mut state = state.write();
        state.config_mut().options_mut().set(option, value)
    };
    set("datafusion.execution.target_partitions", "8")?;
    for (sql, rows, copies) in OF_TABLES {
        let run = async |queries: usize| {
            running.store(queries, Ordering::Relaxed);
            fixture.run_once(session, PlanConfig::default(), sql).await
        };
        // Runs with the history, and without, each planned once.
        for turn in 0..5 {
            assert_eq!(run(0).await?.0, turn > 1, "{sql}, run {turn}");
        }
        for queries in [1, 3, 7, 100] {
            let before = fixture.plans.physical_plans_copied();
            for _ in 0..2 {
                let (taken, found) = run(queries).await?;
                assert_eq!(found, expected(rows), "{sql} beside {queries}");
                assert!(taken, "{sql} beside {queries}");
            }
            let copied = fixture.plans.physical_plans_copied() - before;
            assert_eq!(copied > 0, copies, "{sql} beside {queries}: {copied}");
        }
        // They are the plans that the query would be given beside as many.
        set("lakeserve.optimizer.keep_plans.verify", "true")?;
        for queries in [0, 1, 3, 7, 100] {
            assert_eq!(run(queries).await?.1, expected(rows), "{sql}");
        }
        set("lakeserve.optimizer.keep_plans.verify", "false")?;
    }
    Ok(())
}

#[tokio::test]
async fn a_repeated_grouping_is_planned_for_the_cores_it_has() -> Result<()> {
    let fixture = Fixture::new()?;
    let running = Loaded::run(&fixture.tables.session);
    let session = with_many_cores(&fixture.tables.session, &Arc::new(Parallelism::new(false)));
    let sql = fixture.sql("SELECT a, count(*) FROM $t GROUP BY a");
    for (queries, partitions) in [(0, 64), (5, 32), (5, 32), (2, 64), (5, 32), (2, 64)] {
        running.store(queries, Ordering::Relaxed);
        let plan = sent(&sql)?;
        let plan = statement_plan(&session, Arc::default(), plan).await?;
        let (plan, ..) = plan_statement(&session, plan).await?;
        assert_eq!(exchanged(&plan)?, partitions, "beside {queries}");
    }
    Ok(())
}

#[tokio::test]
async fn a_repeated_grouping_runs_in_the_partitions_that_took_less_time() -> Result<()> {
    const GROUPS: &str = "SELECT a, count(*) AS n FROM $t GROUP BY a";
    let fixture = Fixture::new()?;
    let parallelism = Arc::new(Parallelism::new(false));
    let session = with_many_cores(&fixture.tables.session, &parallelism);
    // The partitions of the next run of `sql`, which ends after `wait` in that many.
    let run = async |sql: &str, wait: fn(usize) -> u64| -> Result<usize> {
        let plan = sent(&fixture.sql(sql))?;
        let plan = statement_plan(&session, Arc::default(), plan).await?;
        let (plan, _, _, timing) = plan_statement(&session, plan).await?;
        let partitions = exchanged(&plan)?;
        let batches = collect(plan, session.task_ctx()).await?;
        let mut rows = rows_of(&batches)?;
        rows.sort();
        assert_eq!(rows, strings(&["1|1", "2|1", "3|1"]));
        if let Some(timing) = timing {
            tokio::time::sleep(Duration::from_millis(wait(partitions))).await;
            let schema = batches[0].schema();
            let rows = futures::stream::iter(batches.into_iter().map(Ok));
            let rows = Box::pin(RecordBatchStreamAdapter::new(schema, rows));
            let rows: Vec<_> = timed(rows, timing).try_collect().await?;
            assert!(!rows.is_empty());
        }
        Ok(partitions)
    };
    let mut ran = vec![];
    for _ in 0..8 {
        ran.push(run(GROUPS, |n| if n == 64 { 400 } else { 0 }).await?);
    }
    // The first run is not a repeated one.
    assert_eq!(ran, [64, 64, 192, 64, 192, 192, 192, 192]);

    // Another query is another matter.
    let other = GROUPS.replace("AS n", "AS m");
    let mut ran = vec![];
    for _ in 0..7 {
        ran.push(run(&other, |n| if n == 192 { 400 } else { 0 }).await?);
    }
    assert_eq!(ran, [64, 64, 192, 64, 192, 64, 64]);

    // Partitions that were set are left alone.
    parallelism.record_set(true);
    let set = GROUPS.replace("AS n", "AS o");
    for _ in 0..4 {
        assert_eq!(run(&set, |_| 0).await?, 192);
    }
    Ok(())
}

/// A server with the Iceberg tables `t`, of the columns `a` and `s`, `u`, of `a` and `b`, and `k`,
/// of `k`, which is 7 in each row, and `a`.
async fn fixture_of_tables() -> Result<Fixture> {
    let fixture = Fixture::new()?;
    let tables = &fixture.tables;
    tables.create("t", "a BIGINT, s STRING", "iceberg").await?;
    tables.create("u", "a BIGINT, b BIGINT", "iceberg").await?;
    tables.create("k", "k INT, a BIGINT", "iceberg").await?;
    tables
        .sql("INSERT INTO k SELECT 7, id FROM range(50)")
        .await?;
    tables
        .sql("INSERT INTO t SELECT id, concat('s', id % 10) FROM range(1000)")
        .await?;
    tables
        .sql("INSERT INTO u SELECT id, id * 2 FROM range(0, 1000, 5)")
        .await?;
    Ok(fixture)
}

/// Queries of the tables, their rows, and whether their physical plans can be copied.
const OF_TABLES: [(&str, &str, bool); 12] = [
    // Answered by the table's metadata.
    ("SELECT count(*), min(a), max(a) FROM t", "1000,0,999", true),
    // Its filter rules every file out.
    (
        "SELECT count(*), max(u.b) FROM t JOIN u ON t.a = u.a WHERE t.a > 5000",
        "0,",
        true,
    ),
    // Its scan returns constants.
    ("SELECT k, count(*) FROM k GROUP BY k", "7,50", true),
    // Its join passes the range of `u` on to `t`.
    (
        "SELECT count(*) FROM t JOIN u ON t.a = u.a WHERE u.b BETWEEN 100 AND 120",
        "3",
        true,
    ),
    (
        "SELECT a, s FROM t WHERE a < 500 ORDER BY a DESC LIMIT 2",
        "499,s9|498,s8",
        true,
    ),
    (
        "SELECT count(*), sum(a) FROM t WHERE a < 100",
        "100,4950",
        true,
    ),
    (
        "SELECT s, sum(b) FROM t JOIN u ON t.a = u.a WHERE b > 100 GROUP BY s ORDER BY s",
        "s0,98700|s5,99750",
        true,
    ),
    ("SELECT a FROM t ORDER BY a DESC LIMIT 2", "999|998", true),
    (
        "WITH c AS (SELECT a FROM t WHERE s = 's3') SELECT count(*) FROM c x JOIN c y ON x.a = y.a",
        "100",
        true,
    ),
    (
        "SELECT count(*) FROM t WHERE a IN (SELECT a FROM $t)",
        "3",
        true,
    ),
    (
        "SELECT count(*) FROM t WHERE a > (SELECT avg(b) FROM u)",
        "4",
        true,
    ),
    (
        "WITH c AS (SELECT s, count(*) AS n, max(a) AS m FROM t GROUP BY s) \
         SELECT x.s, y.s FROM c x JOIN c y ON x.m = y.m + 1 \
         WHERE x.m = (SELECT max(m) FROM c)",
        "s9,s8",
        true,
    ),
];

#[tokio::test]
async fn repeated_queries_of_tables_take_their_kept_plans() -> Result<()> {
    let fixture = fixture_of_tables().await?;
    let session = &fixture.tables.session;
    let run = |sql| fixture.run_once(session, PlanConfig::default(), sql);
    for (sql, rows, copies) in OF_TABLES {
        let before = fixture.plans.physical_plans_copied();
        for turn in 0..5 {
            let (taken, found) = run(sql).await?;
            assert_eq!(found, expected(rows), "{sql}, run {turn}");
            assert_eq!(taken, turn > 1, "{sql}, run {turn}");
        }
        let copied = fixture.plans.physical_plans_copied() - before;
        assert_eq!(copied > 0, copies, "{sql}: {copied}");
    }
    Ok(())
}

#[tokio::test]
async fn a_table_that_changed_is_planned_anew() -> Result<()> {
    let fixture = fixture_of_tables().await?;
    let tables = &fixture.tables;
    let run = |sql| fixture.run_once(&tables.session, PlanConfig::default(), sql);
    const ALL: &str = "SELECT * FROM t WHERE a >= 998 ORDER BY a";
    const COUNT: &str = "SELECT count(*), max(a) FROM t";
    let mut rows = strings(&["998|s8", "999|s9"]);
    for sql in [ALL, COUNT] {
        run(sql).await?;
        run(sql).await?;
    }
    assert_eq!(run(ALL).await?, (true, rows.clone()));
    assert_eq!(run(COUNT).await?, (true, strings(&["1000|999"])));

    for (change, all, count) in [
        (
            "INSERT INTO t VALUES (2000, 'new')",
            vec!["998|s8", "999|s9", "2000|new"],
            "1001|2000",
        ),
        (
            "DELETE FROM t WHERE a = 999",
            vec!["998|s8", "2000|new"],
            "1000|2000",
        ),
        (
            "ALTER TABLE t ADD COLUMN more BIGINT",
            vec!["998|s8|", "2000|new|"],
            "1000|2000",
        ),
        (
            "ALTER TABLE t RENAME COLUMN s TO text",
            vec!["998|s8|", "2000|new|"],
            "1000|2000",
        ),
    ] {
        tables.sql(change).await?;
        rows = strings(&all);
        assert_eq!(run(ALL).await?, (false, rows.clone()), "{change}");
        assert_eq!(run(ALL).await?, (true, rows.clone()), "{change}");
        assert_eq!(run(COUNT).await?, (false, strings(&[count])), "{change}");
        assert_eq!(run(COUNT).await?, (true, strings(&[count])), "{change}");
    }
    // Another table's changes are nothing to it.
    tables.sql("INSERT INTO u VALUES (1, 1)").await?;
    assert_eq!(run(ALL).await?, (true, rows));

    // A view that takes the table's name, and another table of that name.
    tables
        .sql("CREATE TEMPORARY VIEW t AS SELECT 1 AS a, 'view' AS s")
        .await?;
    assert_eq!(run(COUNT).await?, (false, strings(&["1|1"])));
    assert_eq!(run(COUNT).await?, (false, strings(&["1|1"])));
    tables.sql("DROP VIEW t").await?;
    tables.sql("DROP TABLE t").await?;
    assert!(run(COUNT).await.is_err());
    tables.create("t2", "a BIGINT", "iceberg").await?;
    tables.sql("INSERT INTO t2 VALUES (7)").await?;
    tables.sql("ALTER TABLE t2 RENAME TO t").await?;
    assert_eq!(run(COUNT).await?, (false, strings(&["1|7"])));
    Ok(())
}

/// The files of a table with position deletes or deletion vectors are kept with those, each
/// session reads them itself, and a later delete is seen at once.
#[tokio::test]
async fn plans_of_tables_with_deletes_are_copied() -> Result<()> {
    const COUNT: &str = "SELECT count(*) FROM d";
    const SOME: &str = "SELECT count(*), sum(b) FROM d WHERE a < 100";
    const JOIN: &str = "SELECT count(*), sum(d.b) FROM d JOIN u ON d.a = u.a WHERE u.b < 100";
    for version in [2, 3] {
        let fixture = fixture_of_tables().await?;
        let tables = &fixture.tables;
        tables
            .sql(&format!(
                "CREATE TABLE d (a BIGINT, b BIGINT) USING iceberg LOCATION '{}' TBLPROPERTIES \
                 ('format-version' = '{version}', 'write.delete.mode' = 'merge-on-read')",
                tables.dir.path().join("d").display()
            ))
            .await?;
        tables
            .sql("INSERT INTO d SELECT id, 1 FROM range(1000)")
            .await?;
        let other = Tables::sharing(Arc::clone(&tables.catalog), Arc::clone(&tables.pins))?;
        fixture.share_plans(&other.session);
        for (delete, count, some, join) in [
            ("a % 10 = 1", "900", "90|90", "10|10"),
            // The deletes of a file that has some.
            ("a % 10 = 5 AND a < 500", "850", "80|80", "5|5"),
        ] {
            tables.sql(&format!("DELETE FROM d WHERE {delete}")).await?;
            for (sql, rows) in [(COUNT, count), (SOME, some), (JOIN, join)] {
                let run = |session| fixture.run_once(session, PlanConfig::default(), sql);
                for turn in 0..5 {
                    let found = run(&tables.session).await?.1;
                    assert_eq!(found, strings(&[rows]), "v{version} {sql}, run {turn}");
                }
                let copied = fixture.plans.physical_plans_copied();
                assert_eq!(run(&other.session).await?, (true, strings(&[rows])));
                assert_eq!(run(&tables.session).await?, (true, strings(&[rows])));
                assert_eq!(
                    fixture.plans.physical_plans_copied() - copied,
                    2,
                    "v{version} {sql}"
                );
            }
        }
    }
    Ok(())
}

/// Plans that rule out every file, read a constant column from metadata or hold a subquery.
#[tokio::test]
async fn plans_of_files_ruled_out_constants_and_subqueries_follow_their_tables() -> Result<()> {
    const NOTHING: &str = "SELECT count(*), max(u.b) FROM t JOIN u ON t.a = u.a WHERE t.a > 5000";
    const CONSTANTS: &str = "SELECT k, count(*) FROM k GROUP BY k ORDER BY k";
    const SUBQUERY: &str = "SELECT count(*) FROM u WHERE a = (SELECT max(a) FROM t)";
    let fixture = fixture_of_tables().await?;
    let tables = &fixture.tables;
    let run = |sql| fixture.run_once(&tables.session, PlanConfig::default(), sql);
    for (sql, changes, before, after) in [
        (
            NOTHING,
            vec![
                "INSERT INTO t VALUES (6000, 'new')",
                "INSERT INTO u VALUES (6000, 3)",
            ],
            "0|",
            "1|3",
        ),
        (
            CONSTANTS,
            vec!["INSERT INTO k VALUES (8, 1), (9, 1)"],
            "7|50",
            "7|50 8|1 9|1",
        ),
        (
            SUBQUERY,
            vec!["INSERT INTO t VALUES (7000, 'newer')"],
            "1",
            "0",
        ),
    ] {
        for (rows, changes) in [(before, changes), (after, vec![])] {
            let rows = strings(&rows.split(' ').collect::<Vec<_>>());
            for turn in 0..5 {
                assert_eq!(run(sql).await?.1, rows, "{sql}, run {turn}");
            }
            assert!(run(sql).await?.0, "{sql}");
            for change in changes {
                tables.sql(change).await?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn sessions_share_the_plans_of_tables_that_each_of_them_reads() -> Result<()> {
    let fixture = fixture_of_tables().await?;
    const SUM: &str = "SELECT count(*), sum(a) FROM t";
    fixture.run(SUM).await?;
    assert!(fixture.run(SUM).await?.0);
    // Another session of the server.
    let other = Tables::sharing(
        Arc::clone(&fixture.tables.catalog),
        Arc::clone(&fixture.tables.pins),
    )?;
    fixture.share_plans(&other.session);
    let run = |session| fixture.run_once(session, PlanConfig::default(), SUM);
    let rows = strings(&["1000|499500"]);
    assert_eq!(run(&other.session).await?, (true, rows.clone()));

    // One whose catalog has no such table, and has another by the same name.
    let elsewhere = Tables::new()?;
    fixture.share_plans(&elsewhere.session);
    assert!(run(&elsewhere.session).await.is_err());
    elsewhere
        .create("t", "a BIGINT, s STRING", "iceberg")
        .await?;
    elsewhere.sql("INSERT INTO t VALUES (5, 'five')").await?;
    assert_eq!(run(&elsewhere.session).await?, (false, strings(&["1|5"])));
    assert_eq!(run(&elsewhere.session).await?, (true, strings(&["1|5"])));
    assert_eq!(run(&other.session).await?.1, rows);
    Ok(())
}

#[tokio::test]
async fn kept_plans_of_tables_are_those_made_anew() -> Result<()> {
    let fixture = fixture_of_tables().await?;
    let session = &fixture.tables.session;
    let run = |sql| fixture.run_once(session, PlanConfig::default(), sql);
    for (sql, rows, _) in OF_TABLES {
        for verify in ["false", "false", "true", "true", "false"] {
            session
                .state_ref()
                .write()
                .config_mut()
                .options_mut()
                .set("lakeserve.optimizer.keep_plans.verify", verify)?;
            for _ in 0..3 {
                assert_eq!(run(sql).await?.1, expected(rows), "{sql}");
            }
        }
    }
    Ok(())
}

/// Queries with `$v` for a constant, and whether those of its shape share a plan.
const SHAPES: &[(&str, bool)] = &[
    ("SELECT s FROM $t WHERE a = $v ORDER BY s", true),
    ("SELECT a FROM $t WHERE s = 's$v' ORDER BY a", true),
    ("SELECT a FROM $t WHERE a > '$v' ORDER BY a", true),
    ("SELECT a FROM $t WHERE a * 10 > 1$v.5 ORDER BY a", true),
    (
        "SELECT a FROM $t WHERE a BETWEEN $v AND $v + 1 ORDER BY a",
        true,
    ),
    (
        "SELECT a FROM $t WHERE a IN ($v, 9) OR s = 's0' ORDER BY a",
        true,
    ),
    (
        "SELECT a FROM $t WHERE a NOT IN ($v, 7, 8, 9) ORDER BY a",
        true,
    ),
    (
        "SELECT a FROM $t WHERE make_date(2020, 1, CAST(a + 10 AS INT)) < \
         DATE '2020-01-1$v' + INTERVAL '1' DAY ORDER BY a",
        true,
    ),
    (
        "SELECT s, sum(a) AS t FROM $t GROUP BY s HAVING sum(a) >= $v ORDER BY s",
        true,
    ),
    (
        "SELECT x.a FROM $t x JOIN $t y ON x.a = y.a AND y.a > $v ORDER BY x.a",
        true,
    ),
    (
        "SELECT a FROM $t WHERE a = (SELECT max(a) FROM $t WHERE a <= $v)",
        true,
    ),
    (
        "WITH g AS (SELECT s, sum(a) AS t FROM $t WHERE a >= $v GROUP BY s) \
         SELECT x.t, y.t FROM g x JOIN g y ON x.s = y.s ORDER BY x.t",
        true,
    ),
    // The optimizer makes one range of the two, once it knows them.
    ("SELECT a FROM $t WHERE a > $v AND a > 1 ORDER BY a", true),
    // It turns a short list into comparisons, and constants back into a list.
    ("SELECT a FROM $t WHERE a NOT IN ($v, 9) ORDER BY a", false),
    // The constant is in the name of a column, or is no condition's.
    ("SELECT a + $v FROM $t ORDER BY a", false),
    ("SELECT a FROM $t ORDER BY a LIMIT $v", false),
    ("SELECT a FROM $t WHERE s LIKE '%$v' ORDER BY a", false),
];

#[tokio::test]
async fn queries_of_one_shape_share_a_plan() -> Result<()> {
    for (sql, shares) in SHAPES {
        let fixture = Fixture::new()?;
        let anew = server_session(&fixture.tables.session)?;
        fixture.share_plans(&anew);
        (anew.state_ref().write().config_mut().options_mut())
            .set("lakeserve.optimizer.keep_plans.enabled", "false")?;
        for (run, value) in [2, 1, 3, 4, 0, 5].into_iter().enumerate() {
            let sql = sql.replace("$v", &value.to_string());
            let before = fixture.plans.templates_filled();
            let session = &fixture.tables.session;
            let (taken, rows) = fixture
                .run_once(session, PlanConfig::default(), &sql)
                .await?;
            let expected = fixture
                .run_once(&anew, PlanConfig::default(), &sql)
                .await?
                .1;
            assert_eq!(rows, expected, "{sql}");
            assert_eq!(taken, *shares && run > 1, "{sql}");
            let filled = fixture.plans.templates_filled() - before;
            assert_eq!(filled, u64::from(taken), "{sql}");
        }
        // One that comes again has a plan of its own, made from the same template.
        let again = sql.replace("$v", "4");
        for run in 0..3 {
            let before = fixture.plans.templates_filled();
            fixture
                .run_once(&fixture.tables.session, PlanConfig::default(), &again)
                .await?;
            let filled = fixture.plans.templates_filled() - before;
            assert_eq!(filled, u64::from(*shares && run == 0), "{again}, run {run}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_constant_that_fails_does_so_with_a_shared_plan() -> Result<()> {
    let fixture = Fixture::new()?;
    let session = &fixture.tables.session;
    let run = async |value: &str| {
        let sql = format!("SELECT a FROM $t WHERE a > CAST('{value}' AS BIGINT) ORDER BY a");
        fixture.run_once(session, PlanConfig::default(), &sql).await
    };
    for value in ["0", "1"] {
        run(value).await?;
    }
    assert_eq!(run("2").await?, (true, strings(&["3"])));
    let error = run("two").await.err().ok_or("no error")?.to_string();
    assert!(error.contains("two"), "{error}");
    assert_eq!(run("1").await?.1, strings(&["2", "3"]));
    Ok(())
}

#[tokio::test]
async fn a_shared_plan_is_made_again_once_the_schema_changes() -> Result<()> {
    let fixture = Fixture::new()?;
    let session = &fixture.tables.session;
    let run = async |value: i64| {
        let sql = format!("SELECT * FROM $t WHERE a > {value} ORDER BY a");
        fixture.run_once(session, PlanConfig::default(), &sql).await
    };
    for value in [0, 1] {
        assert!(!run(value).await?.0);
    }
    assert_eq!(run(2).await?, (true, strings(&["3|s2"])));
    fixture.write(
        "one",
        vec![("a", ints(1..4)), ("s", text(3)), ("b", ints(7..10))],
    )?;
    let rows = strings(&["1|s0|7", "2|s1|8", "3|s2|9"]);
    for (value, taken) in [(-1, false), (-2, true), (-3, true)] {
        assert_eq!(run(value).await?, (taken, rows.clone()));
    }
    Ok(())
}

#[tokio::test]
async fn templates_can_be_turned_off() -> Result<()> {
    let fixture = Fixture::new()?;
    let session = &fixture.tables.session;
    (session.state_ref().write().config_mut().options_mut())
        .set("lakeserve.optimizer.keep_plans.templates", "false")?;
    for value in 0..5 {
        let sql = format!("SELECT a FROM $t WHERE a > {value}");
        let run = fixture
            .run_once(session, PlanConfig::default(), &sql)
            .await?;
        assert!(!run.0);
    }
    Ok(())
}
