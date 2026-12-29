//! Queries that reuse what earlier queries computed over Iceberg tables: they return the rows
//! that they return without reuse, whatever was written between them.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::object_store::DefaultObjectStoreRegistry;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_plan::common::collect;
use datafusion::physical_plan::reuse::{PlanArtifacts, PlanReuse};
use datafusion::physical_plan::{ExecutionPlan, displayable, execute_stream};
use datafusion::prelude::{DataFrame, SessionConfig, SessionContext};
use futures::StreamExt;
use lakeserve_catalog::manager::CatalogManager;
use lakeserve_catalog_iceberg::{
    IcebergLocalCatalogOptions, IcebergLocalCatalogProvider, TableMetadataFiles, TableStateOptions,
};
use lakeserve_catalog_system::service::SystemTableService;
use lakeserve_common::actor::ActorSystem;
use lakeserve_common::spec;
use lakeserve_common_datafusion::fingerprint::OptionsSalt;
use lakeserve_common_datafusion::session::job::{Analyzed, JobAnalysis, JobRunner, JobService};
use lakeserve_common_datafusion::session::topology::{Classification, ProcessResources, Topology};
use lakeserve_execution::job_runner::LocalJobRunner;
use lakeserve_execution::kept_rows::reusing_rows;
use lakeserve_execution::optimizer::late_materialization::LateMaterialization;
use lakeserve_execution::options::{JoinBuildReuse, LakeserveOptions};
use lakeserve_execution::pagination::paginate;
use lakeserve_execution::reuse::{ArtifactCache, ArtifactCacheStats, kept_salt, query_context};
use lakeserve_execution::reuse_rows::{keep_as_result, none_remote, reuse_subplans};
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_sql_analyzer::parser::{parse_one_statement, rewrite_positional_parameter_markers};
use lakeserve_sql_analyzer::statement::from_ast_statement;
use lakeserve_system_store::{SystemStoreHandle, SystemStoreReader};

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// A session over Iceberg tables, as a server's, with the cache of artifacts of its server.
struct Reusing {
    tables: Tables,
    cache: Arc<ArtifactCache>,
    /// The metadata of Iceberg tables that the sessions of the server hold.
    metadata: Arc<IcebergMetadataCache>,
}

/// What a query did with the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Reuse {
    /// The artifacts that it took from the cache, and those that it kept there.
    taken: u64,
    kept: u64,
}

impl Reusing {
    /// A session that reuses artifacts.
    fn new() -> Result<Self> {
        let cache = ArtifactCache::new(64 << 20).ok_or("no cache")?;
        let metadata = IcebergMetadataCache::new(&IcebergMetadataCacheOptions::default());
        Self::of(Tables::new()?, cache, Arc::new(metadata))
    }

    fn disabled() -> Result<Self> {
        let session = Self::new()?;
        session.set("lakeserve.reuse.enabled", "false")?;
        Ok(session)
    }

    /// Another session of the same server, which reuses artifacts: it has the catalog, the
    /// states of tables and the cache of this one, and options of its own.
    fn another(&self) -> Result<Self> {
        let tables = &self.tables;
        let tables = Tables::sharing(Arc::clone(&tables.catalog), Arc::clone(&tables.pins))?;
        let another = Self::of(tables, Arc::clone(&self.cache), Arc::clone(&self.metadata))?;
        another.set("lakeserve.reuse.enabled", "true")?;
        Ok(another)
    }

    fn of(
        tables: Tables,
        cache: Arc<ArtifactCache>,
        metadata: Arc<IcebergMetadataCache>,
    ) -> Result<Self> {
        {
            let state = tables.session.state_ref();
            let mut state = state.write();
            let config = state.config_mut();
            let options = config.options_mut();
            options.execution.parquet.pushdown_filters = true;
            let mut lakeserve = LakeserveOptions::default();
            lakeserve.reuse.subplans = true;
            lakeserve.reuse.join_builds = JoinBuildReuse::Eager;
            // The tests of the files that scans planned keep them (see `files_only`): the others
            // count the artifacts of the plans of queries.
            lakeserve.reuse.scan_files = false;
            options.extensions.insert(lakeserve);
            config.set_extension(Arc::clone(&metadata));
            let artifacts = Arc::clone(&cache) as Arc<dyn PlanArtifacts>;
            config.set_extension(Arc::new(PlanReuse(artifacts)));
            config.set_extension(Arc::new(OptionsSalt(kept_salt)));
        }
        Ok(Self {
            tables,
            cache,
            metadata,
        })
    }

    fn set(&self, key: &str, value: &str) -> Result<()> {
        let state = self.tables.session.state_ref();
        let mut state = state.write();
        Ok(state.config_mut().options_mut().set(key, value)?)
    }

    /// Has joins collect a build side into one table only if it is under `size`, in bytes and
    /// in rows: they build a table of each partition of the others, and at 0 of them all.
    fn collects_under(&self, size: u64) -> Result<()> {
        for key in [
            "datafusion.optimizer.hash_join_single_partition_threshold",
            "datafusion.optimizer.hash_join_single_partition_threshold_rows",
        ] {
            self.set(key, &size.to_string())?;
        }
        Ok(())
    }

    async fn sql(&self, sql: &str) -> Result<()> {
        self.tables.sql(sql).await?;
        Ok(())
    }

    /// The rows of `query` in a session of `config`, sorted.
    async fn rows(&self, query: &str, config: &PlanConfig) -> Result<Vec<String>> {
        let mut rows = rows_of(&self.tables.sql_with_config(query, config.clone()).await?)?;
        rows.sort_unstable();
        Ok(rows)
    }

    /// Runs `query` with reuse, then with reuse that computes again what it takes and compares,
    /// then without reuse: fails unless the three return the same rows. Returns the rows, sorted,
    /// and what the first run did with the cache.
    async fn run(&self, query: &str) -> Result<(Vec<String>, Reuse)> {
        self.run_with(query, &PlanConfig::default()).await
    }

    async fn run_with(&self, query: &str, config: &PlanConfig) -> Result<(Vec<String>, Reuse)> {
        self.three_ways(query, true, || self.rows(query, config))
            .await
    }

    /// What `rows` returns of `query` with reuse, then with reuse that computes again what it
    /// takes and compares, then without reuse: fails unless the three are the same rows, in the
    /// same order if `ordered`. Returns the rows of the first and what it did with the cache.
    async fn three_ways<F>(
        &self,
        query: &str,
        ordered: bool,
        rows: impl Fn() -> F,
    ) -> Result<(Vec<String>, Reuse)>
    where
        F: Future<Output = Result<Vec<String>>>,
    {
        let before = self.cache.stats();
        let reused = rows().await?;
        let reuse = self.since(&before);
        self.set("lakeserve.reuse.verify", "true")?;
        let verified = rows().await;
        self.set("lakeserve.reuse.verify", "false")?;
        self.set("lakeserve.reuse.enabled", "false")?;
        let plain = rows().await;
        self.set("lakeserve.reuse.enabled", "true")?;
        let in_order = |mut rows: Vec<String>| {
            if !ordered {
                rows.sort_unstable();
            }
            rows
        };
        let (verified, plain) = (in_order(verified?), in_order(plain?));
        assert_eq!(
            in_order(reused.clone()),
            verified,
            "{query}: reused and verified"
        );
        assert_eq!(
            in_order(reused.clone()),
            plain,
            "{query}: reused and computed"
        );
        Ok((reused, reuse))
    }

    /// The rows of `query` as a server returns them, in the order it returns them in: those
    /// that an earlier query kept for its plan, or else its own, which it keeps, as it keeps
    /// and takes those of the parts of its plan.
    async fn returned(&self, query: &str) -> Result<Vec<String>> {
        self.returned_with(query, &PlanConfig::default()).await
    }

    /// As [`returned`](Self::returned), in a session of `config`.
    async fn returned_with(&self, query: &str, config: &PlanConfig) -> Result<Vec<String>> {
        let stream = self.stream(query, config).await?;
        rows_of(&collect(stream).await?)
    }

    /// What [`returned_with`](Self::returned_with) reads the rows of.
    async fn stream(&self, query: &str, config: &PlanConfig) -> Result<SendableRecordBatchStream> {
        let dataframe = self.tables.dataframe(query, config.clone()).await?;
        self.served(dataframe).await
    }

    /// The rows of `dataframe` as a server returns them.
    async fn served(&self, dataframe: DataFrame) -> Result<SendableRecordBatchStream> {
        let plan = dataframe.create_physical_plan().await?;
        // The parts of the query share its fingerprints, as in the runner of a server.
        let of_query = query_context(&self.tables.session);
        let session = of_query.as_ref().unwrap_or(&self.tables.session);
        let task = session.task_ctx();
        // What the runner of a server does with a plan that it runs all of in its own process.
        let run = |plan: Arc<dyn ExecutionPlan>, keeps: bool| async move {
            let options = task.session_config().options();
            let plan = reuse_subplans(paginate(plan, options)?, options, &none_remote)?;
            let kept = keeps && keep_as_result(&plan);
            Ok((execute_stream(plan, task)?, kept))
        };
        Ok(reusing_rows(session, plan, run, None).await?)
    }

    /// As [`run`](Self::run), with the rows of `query` as a server returns them: fails unless
    /// the three runs return them in the same order too, if `ordered`.
    async fn answer(&self, query: &str, ordered: bool) -> Result<(Vec<String>, Reuse)> {
        self.three_ways(query, ordered, || self.returned(query))
            .await
    }

    /// As [`answer`](Self::answer), for a query whose rows are in no order: its rows sorted.
    async fn parts(&self, query: &str) -> Result<(Vec<String>, Reuse)> {
        self.parts_with(query, &PlanConfig::default()).await
    }

    /// As [`parts`](Self::parts), in a session of `config`.
    async fn parts_with(&self, query: &str, config: &PlanConfig) -> Result<(Vec<String>, Reuse)> {
        let returned = || self.returned_with(query, config);
        let (mut rows, reuse) = self.three_ways(query, false, returned).await?;
        rows.sort_unstable();
        Ok((rows, reuse))
    }

    fn since(&self, before: &ArtifactCacheStats) -> Reuse {
        let stats = self.cache.stats();
        Reuse {
            taken: stats.hits - before.hits,
            kept: stats.stored - before.stored,
        }
    }

    /// The plan of `query` as it ran, as EXPLAIN ANALYZE shows it.
    async fn analyzed(&self, query: &str) -> Result<String> {
        let rows = self.tables.sql(&format!("EXPLAIN ANALYZE {query}")).await?;
        let mut plan = String::new();
        for batch in &rows {
            for column in batch.columns() {
                for row in 0..batch.num_rows() {
                    plan.push_str(&array_value_to_string(column, row)?);
                    plan.push('\n');
                }
            }
        }
        Ok(plan)
    }

    /// The `metric` of the first node whose line holds `node` in the plan of `query` as it ran.
    async fn metric(&self, query: &str, node: &str, metric: &str) -> Result<String> {
        let plan = self.analyzed(query).await?;
        let line = plan
            .lines()
            .find(|line| line.contains(node) && line.contains(metric))
            .ok_or_else(|| format!("no {node} with {metric} in\n{plan}"))?;
        let (_, value) = line.split_once(&format!("{metric}=")).ok_or("no value")?;
        Ok(value
            .split(|c: char| c == ',' || c == ']' || c.is_whitespace())
            .next()
            .unwrap_or_default()
            .to_string())
    }
}

/// Runs the queries of a session as the job runner of a server without workers does, for the
/// queries that read: it takes the rows that an earlier query kept of the plan, and otherwise
/// places the parts of the plan whose rows it keeps and takes, and runs it.
struct ServerRunner(LocalJobRunner);

impl ServerRunner {
    async fn run(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        analysis: Option<Arc<JobAnalysis>>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let metrics = analysis.as_ref().map(|analysis| analysis.metrics().clone());
        let run = |plan: Arc<dyn ExecutionPlan>, keeps: bool| async move {
            let options = Arc::clone(ctx.state_ref().read().config().options());
            let plan = reuse_subplans(plan, &options, &none_remote)?;
            let kept = keeps && keep_as_result(&plan);
            let analysis = analysis.as_deref();
            Ok((self.0.execute_with(ctx, plan, None, analysis).await?, kept))
        };
        reusing_rows(ctx, plan, run, metrics.as_ref()).await
    }
}

#[async_trait::async_trait]
impl JobRunner for ServerRunner {
    async fn execute(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        self.run(ctx, plan, None).await
    }

    async fn analyze(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::common::Result<Analyzed> {
        self.0.analyze(ctx, plan).await
    }

    async fn execute_analyzed(
        &self,
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
        analysis: Arc<JobAnalysis>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        self.run(ctx, plan, Some(analysis)).await
    }

    fn explain(
        &self,
        _ctx: &SessionContext,
        _plan: Arc<dyn ExecutionPlan>,
    ) -> datafusion::common::Result<Option<String>> {
        Ok(None)
    }

    fn topology(&self) -> Arc<Topology> {
        Arc::new(Topology::local(ProcessResources::with_cores(4), 0))
    }

    fn classify(
        &self,
        _: &Arc<dyn ExecutionPlan>,
        _: &SessionConfig,
    ) -> datafusion::common::Result<Classification> {
        Ok(Classification::local())
    }

    async fn stop(&self) {}
}

impl Reusing {
    /// The rows of `query` as a server returns them, with its markers bound to `positional` and
    /// `named` as the server binds the arguments that a Spark Connect client sends with a
    /// query; with the type of its first column and what the query did with the cache.
    async fn bound(
        &self,
        query: &str,
        positional: Vec<spec::Literal>,
        named: Vec<(&str, spec::Literal)>,
    ) -> Result<(Vec<String>, DataType, Reuse)> {
        let query = if positional.is_empty() {
            query.to_string()
        } else {
            rewrite_positional_parameter_markers(query)?.0
        };
        let spec::Plan::Query(input) = from_ast_statement(parse_one_statement(&query)?)? else {
            return Err("not a query".into());
        };
        let plan = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::WithParameters {
            input: Box::new(input),
            positional_arguments: positional.into_iter().map(spec::Expr::Literal).collect(),
            named_arguments: named
                .into_iter()
                .map(|(name, value)| (name.to_string(), spec::Expr::Literal(value)))
                .collect(),
        }));
        let session = &self.tables.session;
        let resolver = PlanResolver::new(session, Arc::new(PlanConfig::default()));
        let plan = resolver.resolve_named_plan(plan).await?.plan;
        let before = self.cache.stats();
        let stream = self
            .served(session.execute_logical_plan(plan).await?)
            .await?;
        let data_type = stream.schema().field(0).data_type().clone();
        let mut rows = rows_of(&collect(stream).await?)?;
        rows.sort_unstable();
        Ok((rows, data_type, self.since(&before)))
    }

    /// Has the session run its statements as a server runs them, EXPLAIN ANALYZE included.
    fn runs_as_a_server(&self) {
        let runner = ServerRunner(LocalJobRunner::new("reuse".to_string()));
        let service = JobService::new(Box::new(runner));
        let state = self.tables.session.state_ref();
        state.write().config_mut().set_extension(Arc::new(service));
    }

    /// Has the session read the system tables of a server whose cache is that of the session,
    /// and whose system store `store` reads.
    fn lists_the_cache(&self, store: SystemStoreReader) {
        let service = SystemTableService::new(store, 8192);
        let service = service.with_artifacts(Some(Arc::clone(&self.cache)));
        let state = self.tables.session.state_ref();
        state.write().config_mut().set_extension(Arc::new(service));
    }
}

const TOOK: Reuse = Reuse { taken: 1, kept: 0 };
const KEPT: Reuse = Reuse { taken: 0, kept: 1 };
const NEITHER: Reuse = Reuse { taken: 0, kept: 0 };
/// Of a query whose plan has two parts to keep, one above the other.
const KEPT_BOTH: Reuse = Reuse { taken: 0, kept: 2 };
/// Of a query that takes the lower of them and keeps the upper.
const TOOK_AND_KEPT: Reuse = Reuse { taken: 1, kept: 1 };

/// A session with a table of 1000 facts and one of 10 dimensions, which joins of the two build.
async fn star() -> Result<Reusing> {
    let reusing = Reusing::new()?;
    star_in(&reusing).await?;
    Ok(reusing)
}

async fn star_in(reusing: &Reusing) -> Result<()> {
    let tables = &reusing.tables;
    tables
        .create("fact", "k BIGINT, v BIGINT", "iceberg")
        .await?;
    tables
        .create("dim", "k BIGINT, name STRING", "iceberg")
        .await?;
    reusing
        .sql("INSERT INTO fact SELECT id % 10, id FROM range(1000)")
        .await?;
    reusing
        .sql("INSERT INTO dim SELECT id, CAST(id AS STRING) FROM range(10)")
        .await
}

/// What the error of a query that names a column its table has not says.
const NO_COLUMN: &str = "cannot resolve attribute";

/// The facts above `bound` with the names of their dimensions.
fn facts(bound: i64) -> String {
    format!("SELECT d.name, f.v FROM fact f JOIN dim d ON f.k = d.k WHERE f.v > {bound}")
}

#[tokio::test]
async fn a_join_takes_the_table_that_an_earlier_query_built() -> Result<()> {
    let reusing = star().await?;
    let (first, reuse) = reusing.run(&facts(900)).await?;
    assert_eq!((first.len(), reuse), (99, KEPT));
    // Another filter on the probe side, and the same build side.
    let (second, reuse) = reusing.run(&facts(950)).await?;
    assert_eq!((second.len(), reuse), (49, TOOK));
    assert_eq!(reusing.run(&facts(900)).await?, (first, TOOK));
    // The plan says so as it runs, and its build side read no row.
    let query = facts(950);
    let reused = |metric: &'static str| reusing.metric(&query, "HashJoinExec", metric);
    assert_eq!(reused("build_reused").await?, "1");
    assert_eq!(reused("build_input_rows").await?, "0");
    let stats = reusing.cache.stats();
    assert_eq!((stats.entries, stats.stored), (1, 1));
    assert!(stats.held_bytes > 0 && stats.saved_nanos > 0);
    Ok(())
}

#[tokio::test]
async fn adaptive_join_tables_admit_recurrences_and_respect_session_and_snapshot_boundaries()
-> Result<()> {
    for threshold in [0, u64::MAX] {
        let session = star().await?;
        session
            .tables
            .session
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .extensions
            .insert(LakeserveOptions::default());
        session.collects_under(threshold)?;
        session.set("lakeserve.reuse.rows", "false")?;
        session.set("lakeserve.reuse.scan_files", "false")?;
        for (i, (stored, hits)) in [(0, 0), (0, 0), (1, 0), (1, 1)].into_iter().enumerate() {
            let query = facts(900 + i as i64);
            let rows = session.rows(&query, &PlanConfig::default()).await?;
            assert_eq!(rows.len(), 99 - i);
            let stats = session.cache.stats();
            assert_eq!(
                (stats.stored, stats.hits),
                (stored, hits),
                "threshold={threshold}, i={i}"
            );
        }
        let other = session.another()?;
        other.set("lakeserve.reuse.join_builds", "false")?;
        other.set("lakeserve.reuse.subplans", "false")?;
        other.collects_under(threshold)?;
        let before = session.cache.stats();
        assert_eq!(
            other.rows(&facts(900), &PlanConfig::default()).await?.len(),
            99
        );
        assert_eq!(session.cache.stats(), before);
        session.sql("INSERT INTO dim VALUES (3,'new')").await?;
        let hits = session.cache.stats().hits;
        assert_eq!(
            session
                .rows(&facts(900), &PlanConfig::default())
                .await?
                .len(),
            109
        );
        assert_eq!(session.cache.stats().hits, hits);
    }
    Ok(())
}

#[tokio::test]
async fn a_session_can_disable_reuse() -> Result<()> {
    let reusing = Reusing::new()?;
    reusing.set("lakeserve.reuse.enabled", "false")?;
    star_in(&reusing).await?;
    for _ in 0..2 {
        assert_eq!(
            reusing
                .rows(&facts(900), &PlanConfig::default())
                .await?
                .len(),
            99
        );
    }
    assert_eq!(
        reusing.cache.stats(),
        ArtifactCacheStats {
            capacity_bytes: 64 << 20,
            limit_bytes: 64 << 20,
            ..Default::default()
        }
    );
    Ok(())
}

#[tokio::test]
async fn joins_of_every_type_take_the_same_build_side() -> Result<()> {
    let reusing = star().await?;
    // Dimensions of no fact and facts of no dimension, and a key on each side that is NULL.
    reusing
        .sql("INSERT INTO dim VALUES (10, 'ten'), (11, 'eleven'), (NULL, 'none')")
        .await?;
    reusing
        .sql("INSERT INTO fact VALUES (NULL, 2000), (77, 2001)")
        .await?;
    // The facts of the lower dimensions and of none, and those of the upper: either leaves
    // dimensions that the other matches, so that a join which took what an earlier one had
    // matched with its table would return other rows.
    let low = "k < 5 OR k IS NULL OR k = 77";
    let high = "k >= 5";
    let sides = "f.k AS fact, f.v, d.k AS dim, d.name";
    let facts = "f.k, f.v";
    let on = "dim d ON f.k = d.k";
    let all = "(SELECT k FROM dim)";
    let known = "(SELECT k FROM dim WHERE k IS NOT NULL)";
    for (columns, join, rows_of_low, rows_of_high, first) in [
        (sides, format!("JOIN {on}"), 49, 50, KEPT),
        // The tables of the joins of both sides are one table, whatever rows a join adds.
        (sides, format!("LEFT JOIN {on}"), 51, 51, TOOK),
        (sides, format!("RIGHT JOIN {on}"), 57, 58, TOOK),
        (sides, format!("FULL JOIN {on}"), 59, 59, TOOK),
        // A join that returns facts only reads the keys of the dimensions only.
        (facts, format!("LEFT SEMI JOIN {on}"), 49, 50, KEPT),
        (facts, format!("LEFT ANTI JOIN {on}"), 2, 1, TOOK),
        // No fact is known to be in none of the dimensions while the key of one is NULL, and
        // such a join marks its table with the keys that it has found to be NULL.
        (facts, format!("WHERE f.k NOT IN {all}"), 0, 0, KEPT),
        (facts, format!("WHERE f.k NOT IN {known}"), 1, 1, KEPT),
    ] {
        for (keys, rows, reuse) in [
            (low, rows_of_low, &first),
            (low, rows_of_low, &TOOK),
            (high, rows_of_high, &TOOK),
            (high, rows_of_high, &TOOK),
        ] {
            let query = format!(
                "SELECT {columns} FROM (SELECT * FROM fact WHERE v > 900 AND ({keys})) f {join}"
            );
            let (found, did) = reusing.run(&query).await?;
            assert_eq!((found.len(), &did), (rows, reuse), "{query}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_write_to_the_build_side_is_seen_by_the_next_query() -> Result<()> {
    let reusing = star().await?;
    let query = facts(900);
    let mut seen = vec![reusing.run(&query).await?.0];
    for (write, rows) in [
        ("INSERT INTO dim VALUES (3, 'three')", Some(109)),
        ("DELETE FROM dim WHERE k = 4", Some(99)),
        ("UPDATE dim SET name = 'five' WHERE k = 5", Some(99)),
        (
            "INSERT OVERWRITE dim SELECT id, 'x' FROM range(5)",
            Some(49),
        ),
        ("ALTER TABLE dim ADD COLUMN extra BIGINT", Some(49)),
        ("ALTER TABLE dim RENAME COLUMN name TO label", None),
        ("ALTER TABLE dim RENAME COLUMN label TO name", Some(49)),
    ] {
        reusing.sql(write).await?;
        let Some(rows) = rows else {
            // The query names a column that the table has no more.
            let Err(error) = reusing.run(&query).await else {
                return Err(format!("{write}: the query returned rows").into());
            };
            let error = error.to_string();
            assert!(error.contains(NO_COLUMN), "{write}: {error}");
            continue;
        };
        let (found, reuse) = reusing.run(&query).await?;
        assert_eq!(found.len(), rows, "{write}");
        let columns_only = write.starts_with("ALTER");
        // A table built of the rows before the write is not one of the rows after it. A change
        // to the columns alone may leave the rows that the query reads as they were.
        assert!(reuse.taken == 0 || columns_only, "{write}: {reuse:?}");
        assert!(!seen.contains(&found) || columns_only, "{write}");
        // The same query again takes what this one built.
        assert_eq!(reusing.run(&query).await?, (found.clone(), TOOK), "{write}");
        seen.push(found);
    }
    Ok(())
}

#[tokio::test]
async fn a_write_to_the_probe_side_leaves_the_build_side_to_take() -> Result<()> {
    let reusing = star().await?;
    let query = facts(900);
    assert_eq!(reusing.run(&query).await?.1, KEPT);
    for (write, rows) in [
        ("INSERT INTO fact VALUES (3, 5000), (77, 5001)", 100),
        ("DELETE FROM fact WHERE v = 999", 99),
        ("UPDATE fact SET k = 99 WHERE v = 998", 98),
    ] {
        reusing.sql(write).await?;
        let (found, reuse) = reusing.run(&query).await?;
        assert_eq!((found.len(), reuse), (rows, TOOK), "{write}");
    }
    Ok(())
}

#[tokio::test]
async fn a_query_of_an_earlier_snapshot_takes_what_was_built_of_it() -> Result<()> {
    let reusing = star().await?;
    let at = |snapshot: &str| {
        format!(
            "SELECT d.name, f.v FROM fact f JOIN (SELECT * FROM dim VERSION AS OF {snapshot}) d \
             ON f.k = d.k WHERE f.v > 900"
        )
    };
    let query = "SELECT snapshot_id FROM dim.snapshots ORDER BY committed_at";
    let first = reusing.rows(query, &PlanConfig::default()).await?;
    assert_eq!(first.len(), 1);
    let (before, reuse) = reusing.run(&at(&first[0])).await?;
    assert_eq!((before.len(), reuse), (99, KEPT));
    assert_eq!(reusing.run(&facts(900)).await?.0, before);
    reusing.sql("DELETE FROM dim WHERE k < 5").await?;
    let (after, reuse) = reusing.run(&facts(900)).await?;
    assert_eq!((after.len(), reuse.taken), (50, 0));
    // The snapshot reads the files it read before the delete, whatever the table reads now.
    assert_eq!(reusing.run(&at(&first[0])).await?, (before, TOOK));
    assert_eq!(reusing.run(&facts(900)).await?, (after, TOOK));
    Ok(())
}

#[tokio::test]
async fn deletes_that_leave_the_files_of_the_build_side_in_place_are_seen() -> Result<()> {
    let reusing = Reusing::new()?;
    for (name, version) in [("d2", 2), ("d3", 3)] {
        let location = reusing.tables.dir.path().join(name);
        reusing
            .sql(&format!(
                "CREATE TABLE {name} (k BIGINT, name STRING) USING iceberg LOCATION '{}' \
                 TBLPROPERTIES ('format-version' = '{version}', \
                 'write.delete.mode' = 'merge-on-read', 'write.update.mode' = 'merge-on-read')",
                location.display()
            ))
            .await?;
        reusing
            .sql(&format!(
                "INSERT INTO {name} SELECT id, CAST(id AS STRING) FROM range(10)"
            ))
            .await?;
    }
    reusing
        .tables
        .create("fact", "k BIGINT, v BIGINT", "iceberg")
        .await?;
    reusing
        .sql("INSERT INTO fact SELECT id % 10, id FROM range(1000)")
        .await?;
    for name in ["d2", "d3"] {
        let query =
            format!("SELECT d.name, f.v FROM fact f JOIN {name} d ON f.k = d.k WHERE f.v > 900");
        assert_eq!(reusing.run(&query).await?.0.len(), 99);
        for (write, rows) in [
            ("DELETE FROM d WHERE k = 3", 89),
            ("DELETE FROM d WHERE k = 7", 79),
            ("UPDATE d SET name = 'x' WHERE k = 1", 79),
        ] {
            reusing
                .sql(&write.replace(" d ", &format!(" {name} ")))
                .await?;
            let (found, reuse) = reusing.run(&query).await?;
            assert_eq!((found.len(), reuse), (rows, KEPT), "{name}: {write}");
            // A scan that applies deletes has a fingerprint: what the query built of it, it
            // takes the next time.
            assert_eq!(reusing.run(&query).await?, (found, TOOK), "{name}: {write}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_build_side_that_can_change_from_one_run_to_the_next_is_not_kept() -> Result<()> {
    let reusing = star().await?;
    for build in [
        // One of several valid results.
        "SELECT * FROM dim LIMIT 5",
        // A function that returns another value each time.
        "SELECT * FROM dim WHERE rand() < 2",
    ] {
        let query =
            format!("SELECT d.name, f.v FROM fact f JOIN ({build}) d ON f.k = d.k WHERE f.v > 900");
        let before = reusing.cache.stats();
        for _ in 0..2 {
            reusing.rows(&query, &PlanConfig::default()).await?;
        }
        assert_eq!(reusing.since(&before), NEITHER, "{build}");
    }
    Ok(())
}

#[tokio::test]
async fn sessions_that_differ_in_a_setting_that_changes_rows_share_nothing() -> Result<()> {
    let reusing = star().await?;
    reusing
        .tables
        .create("days", "k BIGINT, at TIMESTAMP", "iceberg")
        .await?;
    reusing
        .sql("INSERT INTO days SELECT id, timestamp_seconds(1704069000 + id * 3600) FROM range(10)")
        .await?;
    // The hour of a timestamp is that of the session's time zone.
    let query = "SELECT d.hour, f.v FROM fact f JOIN \
                 (SELECT k, hour(at) AS hour FROM days) d ON f.k = d.k WHERE f.v > 900";
    let zone = |zone: &str| PlanConfig {
        session_timezone: zone.into(),
        ..Default::default()
    };
    let (utc, reuse) = reusing.run_with(query, &zone("UTC")).await?;
    assert_eq!(reuse, KEPT);
    let (tokyo, reuse) = reusing.run_with(query, &zone("Asia/Tokyo")).await?;
    assert_ne!(utc, tokyo);
    assert_eq!(reuse.taken, 0);
    assert_eq!(reusing.run_with(query, &zone("UTC")).await?, (utc, TOOK));
    Ok(())
}

#[tokio::test]
async fn a_join_that_takes_its_build_side_still_filters_its_probe_side_by_it() -> Result<()> {
    let reusing = star().await?;
    // The names of two dimensions: the scan of the facts skips the rows of the others.
    let query = "SELECT d.name, f.v FROM fact f JOIN \
                 (SELECT * FROM dim WHERE name IN ('3', '7')) d ON f.k = d.k";
    let scanned = || reusing.metric(query, "/fact/", "output_rows");
    let built = scanned().await?;
    // A fifth of the facts: a scan that the join did not filter returns them all.
    assert_eq!(built, "200");
    let stats = reusing.cache.stats();
    assert_eq!((stats.hits, stats.stored), (0, 1));
    let taken = scanned().await?;
    assert_eq!(reusing.cache.stats().hits, 1);
    assert_eq!(taken, built);
    assert_eq!(reusing.run(query).await?.0.len(), 200);
    Ok(())
}

/// The rows that a server returns of each of `queries`, sorted: the queries run at once, each
/// in a task of its own, on the threads of the runtime.
async fn at_once(reusing: &Arc<Reusing>, queries: Vec<String>) -> Result<Vec<Vec<String>>> {
    let running = queries
        .into_iter()
        .map(|query| {
            let reusing = Arc::clone(reusing);
            tokio::spawn(async move {
                let rows = reusing.returned(&query).await;
                rows.map_err(|error| format!("{query}: {error}"))
            })
        })
        .collect::<Vec<_>>();
    let mut returned = vec![];
    for rows in running {
        let mut rows = rows.await??;
        rows.sort_unstable();
        returned.push(rows);
    }
    Ok(returned)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_that_run_at_once_take_and_keep_the_same_build_side() -> Result<()> {
    let reusing = star().await?;
    reusing.set("lakeserve.reuse.rows", "false")?;
    reusing.set("lakeserve.reuse.subplans", "false")?;
    // What they return, from a session that reuses nothing: no query has built the table
    // when they start.
    reusing.set("lakeserve.reuse.enabled", "false")?;
    let expected = reusing.rows(&facts(900), &PlanConfig::default()).await?;
    reusing.set("lakeserve.reuse.enabled", "true")?;
    assert_eq!(reusing.cache.stats().misses, 0);
    let reusing = Arc::new(reusing);
    for rows in at_once(&reusing, vec![facts(900); 16]).await? {
        assert_eq!(rows, expected);
    }
    // Each of them took the table or built it, and the cache holds it once.
    let stats = reusing.cache.stats();
    assert_eq!((stats.entries, stats.hits + stats.misses), (1, 16));
    assert!(stats.misses >= 1, "{stats:?}");
    assert_eq!(reusing.run(&facts(900)).await?, (expected, TOOK));
    Ok(())
}

/// A session of the facts and their dimensions whose queries keep and take rows only, so that
/// what a query takes and keeps is its rows.
async fn rows_only() -> Result<Reusing> {
    let reusing = star().await?;
    reusing.set("lakeserve.reuse.join_builds", "false")?;
    reusing.set("lakeserve.reuse.subplans", "false")?;
    Ok(reusing)
}

/// The sum of the facts above `bound` for each name of their dimensions.
fn sums(bound: i64) -> String {
    format!(
        "SELECT d.name, sum(f.v) AS total, count(*) AS facts FROM fact f JOIN dim d ON f.k = d.k \
         WHERE f.v > {bound} GROUP BY d.name"
    )
}

#[tokio::test]
async fn a_query_takes_the_rows_that_an_earlier_query_returned() -> Result<()> {
    let reusing = rows_only().await?;
    let (first, reuse) = reusing.answer(&sums(900), false).await?;
    assert_eq!((first.len(), reuse), (10, KEPT));
    let (again, reuse) = reusing.answer(&sums(900), false).await?;
    assert_eq!((again, reuse), (first.clone(), TOOK));
    // The same query written otherwise has the same plan.
    let spaced = sums(900).replace(" FROM ", "\n  FROM   ").to_lowercase();
    assert_eq!(reusing.answer(&spaced, false).await?, (first.clone(), TOOK));
    // Another filter is another plan, with rows of its own.
    let (other, reuse) = reusing.answer(&sums(950), false).await?;
    assert_eq!((other.len(), reuse), (10, KEPT));
    assert_ne!(other, first);
    assert_eq!(reusing.answer(&sums(900), false).await?, (first, TOOK));
    assert_eq!(reusing.answer(&sums(950), false).await?, (other, TOOK));
    Ok(())
}

#[tokio::test]
async fn repeated_averages_reuse_the_result_for_the_same_rows() -> Result<()> {
    let session = rows_only().await?;
    let query = "SELECT avg(v) FROM fact WHERE k = 0";
    let (average, first) = session.value(query).await?;
    assert_eq!(first, KEPT);
    assert_eq!(session.value(query).await?, (average.clone(), TOOK));
    let (other, reuse) = session.value("SELECT avg(v) FROM fact WHERE k = 1").await?;
    assert_eq!(reuse, KEPT);
    assert_ne!(average, other);
    session.sql("INSERT INTO fact VALUES (0, 9999)").await?;
    let (updated, reuse) = session.value(query).await?;
    assert_eq!(reuse, KEPT);
    assert_ne!(updated, average);
    Ok(())
}

#[tokio::test]
async fn repeated_string_casts_reuse_results_in_the_same_time_zone() -> Result<()> {
    let session = rows_only().await?;
    session
        .tables
        .create("events", "d DATE, ts TIMESTAMP", "iceberg")
        .await?;
    session
        .sql(
            "INSERT INTO events SELECT CAST(timestamp_seconds(1704069000 + id * 86400) AS DATE), \
              timestamp_seconds(1704069000 + id * 3600) FROM range(1000)",
        )
        .await?;

    let months = "SELECT substr(CAST(d AS STRING), 1, 7), count(*) FROM events GROUP BY 1";
    let (rows, first) = session.parts(months).await?;
    assert_eq!(first, KEPT);
    assert_eq!(session.parts(months).await?, (rows, TOOK));

    let query = "SELECT min(CAST(ts AS STRING)) FROM events";
    for (zone, expected) in [
        ("UTC", "2024-01-01 00:30:00"),
        ("America/Los_Angeles", "2023-12-31 16:30:00"),
    ] {
        let config = PlanConfig {
            session_timezone: zone.into(),
            ..Default::default()
        };
        for reuse in [KEPT, TOOK] {
            assert_eq!(
                session.parts_with(query, &config).await?,
                (vec_of(&[expected]), reuse)
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn repeated_decimal_operations_reuse_only_their_own_results() -> Result<()> {
    let session = rows_only().await?;
    let mut answers = Vec::new();
    for op in ["+", "-", "*", "/"] {
        let query = format!(
            "SELECT sum(CAST(v AS DECIMAL(38,2)) {op} CAST(k + 1 AS DECIMAL(17,1))) FROM fact"
        );
        let (answer, first) = session.value(&query).await?;
        assert_eq!(first, KEPT, "{query}");
        assert_eq!(session.value(&query).await?, (answer.clone(), TOOK));
        assert!(!answers.contains(&answer), "{query}");
        answers.push(answer);
    }
    Ok(())
}

#[tokio::test]
async fn a_write_to_a_table_is_seen_by_the_next_query_of_it() -> Result<()> {
    let reusing = rows_only().await?;
    reusing
        .tables
        .create("other", "k BIGINT", "iceberg")
        .await?;
    let (mut rows, reuse) = reusing.answer(&sums(900), false).await?;
    assert_eq!(reuse, KEPT);
    for write in [
        "INSERT INTO fact VALUES (3, 5000)",
        "UPDATE fact SET v = v + 1 WHERE v = 5000",
        "DELETE FROM fact WHERE v = 951",
        "UPDATE dim SET name = 'three' WHERE k = 3",
        "DELETE FROM dim WHERE k = 4",
        "INSERT INTO dim VALUES (4, 'four')",
    ] {
        reusing.sql(write).await?;
        let (written, reuse) = reusing.answer(&sums(900), false).await?;
        assert_eq!(reuse, KEPT, "{write}");
        assert_ne!(written, rows, "{write}");
        assert_eq!(
            reusing.answer(&sums(900), false).await?,
            (written.clone(), TOOK)
        );
        rows = written;
    }
    // A write to a table that the query does not read leaves its rows to take.
    reusing.sql("INSERT INTO other VALUES (1)").await?;
    assert_eq!(reusing.answer(&sums(900), false).await?, (rows, TOOK));
    Ok(())
}

#[tokio::test]
async fn an_ordered_query_takes_its_rows_in_their_order() -> Result<()> {
    let reusing = rows_only().await?;
    let ordered = "SELECT d.name, f.v FROM fact f JOIN dim d ON f.k = d.k WHERE f.v > 900 \
                   ORDER BY f.v DESC";
    let (first, reuse) = reusing.answer(ordered, true).await?;
    assert_eq!((first.len(), reuse), (99, KEPT));
    assert_eq!(first[0], "9|999");
    assert_eq!(first[98], "1|901");
    assert_eq!(reusing.answer(ordered, true).await?, (first.clone(), TOOK));
    // The other order is another plan.
    let ascending = ordered.replace(" DESC", "");
    let (reversed, reuse) = reusing.answer(&ascending, true).await?;
    assert_eq!(reuse, KEPT);
    assert_eq!(reversed, first.iter().rev().cloned().collect::<Vec<_>>());
    // The first rows of an order that tells every row apart.
    let top = format!("{ordered} LIMIT 7");
    let (top_rows, reuse) = reusing.answer(&top, true).await?;
    assert_eq!((top_rows.as_slice(), reuse), (&first[..7], KEPT));
    assert_eq!(reusing.answer(&top, true).await?, (top_rows, TOOK));
    Ok(())
}

#[tokio::test]
async fn one_of_several_valid_results_is_kept_as_the_result_of_its_query() -> Result<()> {
    let reusing = rows_only().await?;
    // Any five facts.
    let any = "SELECT v FROM fact LIMIT 5";
    let before = reusing.cache.stats();
    let first = reusing.returned(any).await?;
    assert_eq!((first.len(), reusing.since(&before)), (5, KEPT));
    let before = reusing.cache.stats();
    assert_eq!(reusing.returned(any).await?, first);
    assert_eq!(reusing.since(&before), TOOK);
    // A session that verifies finds as many rows as were kept.
    reusing.set("lakeserve.reuse.verify", "true")?;
    assert_eq!(reusing.returned(any).await?.len(), 5);
    Ok(())
}

#[tokio::test]
async fn a_query_whose_rows_can_change_from_one_run_to_the_next_keeps_none() -> Result<()> {
    let reusing = rows_only().await?;
    let before = reusing.cache.stats();
    for _ in 0..2 {
        // A function that returns another value each time.
        assert_eq!(
            reusing.returned("SELECT v, rand() FROM fact").await?.len(),
            1000
        );
        // The tables of a catalog, which no fingerprint covers.
        reusing.returned("SHOW TABLES").await?;
    }
    assert_eq!(reusing.since(&before), NEITHER);
    Ok(())
}

#[tokio::test]
async fn a_function_that_draws_what_it_returns_is_called_by_every_query() -> Result<()> {
    let reusing = star().await?;
    for function in ["aes_encrypt", "try_aes_encrypt"] {
        // Encryption draws a vector for each value where the query gives none: the ciphertexts
        // of one run are not those of another.
        let encrypted = format!("{function}(CAST(v AS STRING), '0000111122223333')");
        let query = format!("SELECT v, {encrypted} FROM fact");
        let before = reusing.cache.stats();
        let first = reusing.returned(&query).await?;
        assert_eq!(first.len(), 1000, "{function}");
        assert_ne!(reusing.returned(&query).await?, first, "{function}");
        assert_eq!(reusing.since(&before), NEITHER, "{function}");
        // What they decrypt to is the same in every run, and is computed by every run.
        let query = format!(
            "SELECT v, CAST(aes_decrypt({encrypted}, '0000111122223333') AS STRING) FROM fact"
        );
        for _ in 0..2 {
            let (rows, reuse) = reusing.answer(&query, false).await?;
            assert_eq!((rows.len(), reuse), (1000, NEITHER), "{function}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_session_keeps_the_rows_that_it_is_set_to_keep() -> Result<()> {
    let reusing = rows_only().await?;
    // Fewer bytes than the rows of the query take.
    reusing.set("lakeserve.reuse.rows_max_size", "64")?;
    for _ in 0..2 {
        let (rows, reuse) = reusing.answer(&sums(900), false).await?;
        assert_eq!((rows.len(), reuse), (10, NEITHER));
    }
    reusing.set("lakeserve.reuse.rows_max_size", "65536")?;
    assert_eq!(reusing.answer(&sums(900), false).await?.1, KEPT);
    // A session that takes no rows runs its query, and one that reuses nothing does.
    for (key, value) in [
        ("lakeserve.reuse.rows", "false"),
        ("lakeserve.reuse.enabled", "false"),
    ] {
        reusing.set(key, value)?;
        let before = reusing.cache.stats();
        assert_eq!(reusing.returned(&sums(900)).await?.len(), 10);
        assert_eq!(reusing.since(&before), NEITHER, "{key}");
        reusing.set(key, "true")?;
    }
    assert_eq!(reusing.answer(&sums(900), false).await?.1, TOOK);
    Ok(())
}

#[tokio::test]
async fn a_query_keeps_its_rows_and_the_tables_that_its_joins_build() -> Result<()> {
    let reusing = star().await?;
    reusing.set("lakeserve.reuse.subplans", "false")?;
    let (first, reuse) = reusing.answer(&sums(900), false).await?;
    assert_eq!(reuse, KEPT_BOTH);
    // The same query takes its rows, and builds no table.
    assert_eq!(reusing.answer(&sums(900), false).await?, (first, TOOK));
    // Another filter on the facts takes the table of the dimensions and keeps its rows.
    let (_, reuse) = reusing.answer(&sums(950), false).await?;
    assert_eq!(reuse, TOOK_AND_KEPT);
    Ok(())
}

#[tokio::test]
async fn a_query_of_an_earlier_snapshot_takes_the_rows_returned_of_it() -> Result<()> {
    let reusing = rows_only().await?;
    let at = |snapshot: &str| {
        format!("SELECT k, count(*) FROM fact VERSION AS OF {snapshot} GROUP BY k")
    };
    let latest = "SELECT k, count(*) FROM fact GROUP BY k";
    let snapshots = "SELECT snapshot_id FROM fact.snapshots ORDER BY committed_at";
    let first = reusing.rows(snapshots, &PlanConfig::default()).await?;
    assert_eq!(first.len(), 1);
    let (before, reuse) = reusing.answer(latest, false).await?;
    assert_eq!((before.len(), reuse), (10, KEPT));
    reusing.sql("DELETE FROM fact WHERE k < 5").await?;
    let (after, reuse) = reusing.answer(latest, false).await?;
    assert_eq!((after.len(), reuse), (5, KEPT));
    // The snapshot reads the files that the table read before the delete: its rows are those
    // that the query of the table kept then.
    assert_eq!(reusing.answer(&at(&first[0]), false).await?, (before, TOOK));
    assert_eq!(reusing.answer(latest, false).await?, (after, TOOK));
    Ok(())
}

#[tokio::test]
async fn a_table_that_has_the_files_it_had_returns_the_rows_kept_of_them() -> Result<()> {
    let reusing = rows_only().await?;
    let (before, reuse) = reusing.answer(&sums(900), false).await?;
    assert_eq!(reuse, KEPT);
    reusing.sql("INSERT INTO fact VALUES (3, 5000)").await?;
    let (with, reuse) = reusing.answer(&sums(900), false).await?;
    assert_eq!(reuse, KEPT);
    assert_ne!(with, before);
    // The delete drops the file that the insert wrote, and leaves the others as they were.
    reusing.sql("DELETE FROM fact WHERE v = 5000").await?;
    assert_eq!(reusing.answer(&sums(900), false).await?, (before, TOOK));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_that_run_at_once_keep_and_take_the_same_rows() -> Result<()> {
    let reusing = Arc::new(rows_only().await?);
    // A query run this way neither keeps its rows nor takes any.
    let expected = reusing.rows(&sums(900), &PlanConfig::default()).await?;
    assert_eq!(reusing.cache.stats().misses, 0);
    for rows in at_once(&reusing, vec![sums(900); 8]).await? {
        assert_eq!(rows, expected);
    }
    // Each of them took the rows or computed them, and the cache holds them once.
    let stats = reusing.cache.stats();
    assert_eq!((stats.entries, stats.hits + stats.misses), (1, 8));
    assert_eq!(reusing.answer(&sums(900), false).await?.1, TOOK);
    Ok(())
}

/// A session that keeps the rows of the parts of its plans, and neither those that its queries
/// return nor the tables of its joins.
async fn parts_only() -> Result<Reusing> {
    let reusing = star().await?;
    reusing.set("lakeserve.reuse.pagination_window", "0")?;
    reusing.set("lakeserve.reuse.join_builds", "false")?;
    reusing.set("lakeserve.reuse.rows", "false")?;
    Ok(reusing)
}

/// The dimensions whose facts sum to more than `bound`: a filter over an aggregation of all the
/// facts, of which those of the dimension `k` sum to `49500 + 100 * k`.
fn totals(bound: i64) -> String {
    format!(
        "SELECT k, total FROM (SELECT k, sum(v) AS total, count(*) AS facts FROM fact GROUP BY k) \
         WHERE total > {bound}"
    )
}

#[tokio::test]
async fn a_query_takes_the_rows_of_an_aggregation_that_an_earlier_query_computed() -> Result<()> {
    let reusing = parts_only().await?;
    let (first, reuse) = reusing.parts(&totals(50_000)).await?;
    assert_eq!(first, ["6|50100", "7|50200", "8|50300", "9|50400"]);
    // The sums, and those of them above the bound: a filter returns fewer rows than it reads,
    // so the node above it keeps them as a part of their own (`reuse_rows::repeats`), which is
    // there for the same query when the sums were too many to keep.
    assert_eq!(reuse, KEPT_BOTH);
    // Another bound on the sums, which are those computed: it takes them, and keeps what it
    // leaves of them.
    let (second, reuse) = reusing.parts(&totals(50_250)).await?;
    assert_eq!(
        (second, reuse),
        (vec!["8|50300".into(), "9|50400".into()], TOOK_AND_KEPT)
    );
    // In any session of the server.
    let another = reusing.another()?;
    another.set("lakeserve.reuse.rows", "false")?;
    let (third, reuse) = another.parts(&totals(50_350)).await?;
    assert_eq!((third, reuse), (vec!["9|50400".to_string()], TOOK_AND_KEPT));
    // Another aggregation of the same facts is another part.
    let counts = "SELECT k, facts FROM (SELECT k, count(*) AS facts FROM fact GROUP BY k) \
                  WHERE facts > 99 AND k < 2";
    let (fourth, reuse) = reusing.parts(counts).await?;
    assert_eq!(
        (fourth, reuse),
        (vec!["0|100".into(), "1|100".into()], KEPT_BOTH)
    );
    // The sums and what each of the three bounds leaves of them, the counts and those that
    // their filter leaves.
    let stats = reusing.cache.stats();
    assert_eq!((stats.entries, stats.stored), (6, 6));
    assert!(stats.held_bytes > 0 && stats.saved_nanos > 0);
    Ok(())
}

#[tokio::test]
async fn a_write_to_the_table_of_an_aggregation_is_seen_by_the_next_query() -> Result<()> {
    let reusing = parts_only().await?;
    let mut seen = vec![reusing.parts(&totals(50_250)).await?.0];
    for (write, rows) in [
        ("INSERT INTO fact VALUES (7, 100)", 3),
        ("DELETE FROM fact WHERE k = 9", 2),
        ("UPDATE fact SET v = v + 1000 WHERE k = 1", 3),
        (
            "INSERT OVERWRITE fact SELECT id % 10, id FROM range(1000)",
            2,
        ),
    ] {
        reusing.sql(write).await?;
        let (found, reuse) = reusing.parts(&totals(50_250)).await?;
        // The sums of the table as it is now, and those of them above the bound, which the
        // node above the filter keeps.
        assert_eq!((found.len(), &reuse), (rows, &KEPT_BOTH), "{write}");
        // Its rows are those of the table as it is now, for the queries that follow.
        assert_eq!(reusing.parts(&totals(50_250)).await?, (found.clone(), TOOK));
        seen.push(found);
    }
    assert_ne!(seen[0], seen[1]);
    assert_eq!(seen[0], seen[4]);
    // A write to another table leaves the aggregation to take.
    reusing.sql("INSERT INTO dim VALUES (10, 'ten')").await?;
    assert_eq!(reusing.parts(&totals(50_250)).await?.1, TOOK);
    Ok(())
}

#[tokio::test]
async fn a_query_keeps_its_rows_and_those_of_the_parts_of_its_plan() -> Result<()> {
    let reusing = star().await?;
    reusing.set("lakeserve.reuse.join_builds", "false")?;
    let (first, reuse) = reusing.parts(&totals(50_000)).await?;
    // The sums, and its rows: the node above the filter keeps those of the sums that the filter
    // leaves, which the plan above only names, as the rows of the query.
    assert_eq!(reuse, KEPT_BOTH);
    // The same query takes its rows, and runs no part of its plan.
    assert_eq!(reusing.parts(&totals(50_000)).await?, (first, TOOK));
    // Another bound takes the sums and keeps its rows.
    let (_, reuse) = reusing.parts(&totals(50_250)).await?;
    assert_eq!(reuse, TOOK_AND_KEPT);
    Ok(())
}

#[tokio::test]
async fn a_plan_that_reads_an_aggregation_twice_keeps_and_takes_it_as_one() -> Result<()> {
    let reusing = parts_only().await?;
    let pairs = |bound: i64| {
        format!(
            "WITH s AS (SELECT k, sum(v) AS total FROM fact GROUP BY k) \
             SELECT a.k AS high, b.k AS low FROM s a JOIN s b ON a.total = b.total + 100 WHERE a.total > {bound}"
        )
    };
    let (first, reuse) = reusing.parts(&pairs(50_250)).await?;
    assert_eq!(first, ["8|7", "9|8"]);
    // Both read the facts, and the sums of either are those of the other: they are kept once,
    // and the pairs that the plan above only names.
    assert_eq!((reuse.taken, reusing.cache.stats().entries), (0, 2));
    let (second, reuse) = reusing.parts(&pairs(50_350)).await?;
    assert_eq!(second, ["9|8"]);
    // Each side of the join takes the sums, and the pairs are kept.
    assert_eq!(reuse, Reuse { taken: 2, kept: 1 });
    Ok(())
}

#[tokio::test]
async fn an_aggregation_that_is_not_read_to_its_end_returns_its_rows() -> Result<()> {
    let reusing = parts_only().await?;
    // A sum for each of a thousand facts, a few to a batch: a query of three rows reads the
    // first batches of them, and no more.
    reusing.set("datafusion.execution.batch_size", "8")?;
    let sums = "SELECT v, total FROM (SELECT v, sum(k) AS total FROM fact GROUP BY v)";
    // The three rows are all that the limit returns: the node above it keeps them, as the
    // rows of a node that returns the first of those it reads, and the same query takes them.
    // The node above the aggregation saw some of the sums, and keeps none.
    let few = format!("{sums} LIMIT 3");
    for reuse in [KEPT, TOOK] {
        let before = reusing.cache.stats();
        assert_eq!(reusing.returned(&few).await?.len(), 3);
        assert_eq!(reusing.since(&before), reuse);
    }
    let few = format!("{sums} WHERE total >= 0 LIMIT 3");
    for _ in 0..2 {
        assert_eq!(reusing.returned(&few).await?.len(), 3);
    }
    // None of them kept the sums that it read: the query that reads them all takes nothing,
    // computes them, and keeps them, with those that its filter leaves: no one knows of a
    // filter that it leaves them all before it runs.
    let all = format!("{sums} WHERE total >= 0");
    let (rows, reuse) = reusing.parts(&all).await?;
    assert_eq!((rows.len(), reuse), (1000, KEPT_BOTH));
    assert_eq!(reusing.parts(&all).await?.1, TOOK);
    Ok(())
}

#[test]
fn an_aggregation_whose_rows_can_change_from_one_run_to_the_next_keeps_none() -> Result<()> {
    on_server_stack(reuse_volatile_aggregation)
}

async fn reuse_volatile_aggregation() -> Result<()> {
    let reusing = parts_only().await?;
    let query = "SELECT k FROM (SELECT k, sum(v) AS total FROM (SELECT * FROM fact WHERE rand() >= 0) \
                 GROUP BY k) WHERE total >= 0";
    for _ in 0..2 {
        let before = reusing.cache.stats();
        assert_eq!(reusing.returned(query).await?.len(), 10);
        assert_eq!(reusing.since(&before), NEITHER);
    }
    Ok(())
}

#[tokio::test]
async fn the_rows_kept_of_an_aggregation_hold_the_bytes_of_its_rows() -> Result<()> {
    let reusing = parts_only().await?;
    // Bound the number of output batches so their headers do not turn this buffer
    // compaction check into a measurement of the host's CPU count.
    reusing.set("datafusion.execution.target_partitions", "4")?;
    // The sums, and the four of them above the bound, which the node above the filter keeps.
    assert_eq!(reusing.parts(&totals(50_000)).await?.1, KEPT_BOTH);
    // The ten sums are thirty numbers of eight bytes. A batch that holds some of them counts
    // 256 bytes for each of its three columns beside its buffers, which are copied to the size
    // of their rows before they are kept: as the aggregation returns them, each has room for
    // the 8192 rows of a batch, and the ten sums held 524,480 bytes.
    let held = reusing.cache.stats().held_bytes;
    assert!(held < 16 << 10, "{held}");
    Ok(())
}

#[tokio::test]
async fn a_session_keeps_the_rows_of_parts_within_the_bytes_it_is_set_to() -> Result<()> {
    let reusing = parts_only().await?;
    reusing.set("lakeserve.reuse.subplans_max_size", "8")?;
    for _ in 0..2 {
        let (rows, reuse) = reusing.parts(&totals(50_000)).await?;
        assert_eq!((rows.len(), reuse), (4, NEITHER));
    }
    // The sums and those of them above the bound, which the node above the filter keeps, are
    // the two parts of the plan, and each holds less than 16 KiB as it is kept.
    reusing.set("lakeserve.reuse.subplans_max_size", "65536")?;
    assert_eq!(reusing.parts(&totals(50_000)).await?.1, KEPT_BOTH);
    // A session that keeps no rows of parts takes none either.
    reusing.set("lakeserve.reuse.subplans", "false")?;
    assert_eq!(reusing.parts(&totals(50_000)).await?.1, NEITHER);
    reusing.set("lakeserve.reuse.subplans", "true")?;
    assert_eq!(reusing.parts(&totals(50_000)).await?.1, TOOK);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queries_that_run_at_once_keep_and_take_the_rows_of_the_same_aggregation() -> Result<()> {
    let reusing = Arc::new(parts_only().await?);
    let queries = (0..8)
        .map(|i| totals(50_000 + 100 * (i % 4)))
        .collect::<Vec<_>>();
    let above = ["6|50100", "7|50200", "8|50300", "9|50400"];
    for (i, rows) in at_once(&reusing, queries.clone()).await?.iter().enumerate() {
        assert_eq!(rows, &above[i % 4..], "{}", queries[i]);
    }
    // The sums once, and what each of the four bounds leaves of them once: the node above
    // the filter of a query keeps those, as rows that are fewer than the filter reads.
    assert_eq!(reusing.cache.stats().entries, 5);
    assert_eq!(reusing.parts(&totals(50_300)).await?.1, TOOK);
    Ok(())
}

#[tokio::test]
async fn a_query_that_only_arranges_the_rows_of_an_earlier_one_takes_them() -> Result<()> {
    let reusing = parts_only().await?;
    let few = "FROM fact f JOIN dim d ON f.k = d.k WHERE f.v < 5";
    let (first, reuse) = reusing
        .answer(&format!("SELECT d.name, f.v {few}"), false)
        .await?;
    assert_eq!((first.len(), reuse), (5, KEPT));
    // Other names for the columns, and an order: the join is not run for either.
    let named = format!("SELECT d.name AS label, f.v AS value {few}");
    let (mut rows, reuse) = reusing.answer(&named, false).await?;
    rows.sort_unstable();
    assert_eq!(
        (rows, reuse),
        (vec_of(&["0|0", "1|1", "2|2", "3|3", "4|4"]), TOOK)
    );
    let ordered = format!("SELECT d.name, f.v {few} ORDER BY f.v DESC");
    let (rows, reuse) = reusing.answer(&ordered, true).await?;
    assert_eq!(
        (rows, reuse),
        (vec_of(&["4|4", "3|3", "2|2", "1|1", "0|0"]), TOOK)
    );
    // Either end of an order of the sums of an aggregation: the second sorts the sums that the
    // first computed. Each keeps the two rows that it returns as well: an order that returns
    // the first of its rows has a node above it, whose rows are there for the same query
    // when the sums under the order were too many to keep.
    let top = |order: &str| {
        format!(
            "SELECT k, total FROM (SELECT k, sum(v) AS total FROM fact GROUP BY k) \
             ORDER BY total {order} LIMIT 2"
        )
    };
    let (rows, reuse) = reusing.answer(&top("DESC"), true).await?;
    assert_eq!((rows, reuse), (vec_of(&["9|50400", "8|50300"]), KEPT_BOTH));
    let (rows, reuse) = reusing.answer(&top("ASC"), true).await?;
    assert_eq!(
        (rows, reuse),
        (vec_of(&["0|49500", "1|49600"]), TOOK_AND_KEPT)
    );
    // A session that also keeps what its queries return keeps nothing more of a query that
    // names the rows otherwise: it takes those under the names, and they are its rows. The plan
    // is a projection of the two columns of the join above the part, which `keep_as_result`
    // looks through, so that the rows are held once, as those of the part, and the query
    // keeps no copy of its own beside them.
    reusing.set("lakeserve.reuse.rows", "true")?;
    let renamed = format!("SELECT d.name AS n, f.v AS x {few}");
    let (rows, reuse) = reusing.answer(&renamed, false).await?;
    assert_eq!((rows.len(), reuse), (5, TOOK));
    assert_eq!(reusing.answer(&renamed, false).await?.1, TOOK);
    Ok(())
}

#[tokio::test]
async fn the_first_groups_of_an_order_are_kept_where_the_groups_are_too_many_to_keep() -> Result<()>
{
    let reusing = parts_only().await?;
    // A count for each of a thousand facts is two thousand numbers of eight bytes: more than
    // the session keeps of a part, which the ten rows of the query are not.
    reusing.set("lakeserve.reuse.subplans_max_size", "4096")?;
    let top = "SELECT v, count(*) AS c FROM fact GROUP BY v ORDER BY c DESC, v DESC LIMIT 10";
    let (first, reuse) = reusing.answer(top, true).await?;
    assert_eq!(first.len(), 10);
    assert_eq!((first[0].as_str(), first[9].as_str()), ("999|1", "990|1"));
    // The ten rows, which the node above the order keeps: the counts under it are too many.
    assert_eq!(reuse, KEPT);
    // The same query takes them, and counts nothing.
    assert_eq!(reusing.answer(top, true).await?, (first, TOOK));
    // The counts were not kept: another order of them computes them, and keeps its rows.
    let bottom = "SELECT v, count(*) AS c FROM fact GROUP BY v ORDER BY c DESC, v LIMIT 10";
    let (rows, reuse) = reusing.answer(bottom, true).await?;
    assert_eq!((rows[0].as_str(), reuse), ("0|1", KEPT));
    Ok(())
}

#[tokio::test]
async fn an_order_that_filters_what_it_reads_by_its_bound_takes_no_rows_under_it() -> Result<()> {
    let reusing = parts_only().await?;
    let few = "FROM fact f JOIN dim d ON f.k = d.k WHERE f.v < 5";
    let all = format!("SELECT d.name, f.v {few}");
    assert_eq!(reusing.answer(&all, false).await?.1, KEPT);
    // The scan under the join drops the rows that the order has no place for, as the order
    // fills: the rows of the join are those of this run of it only, and none are taken or kept
    // under the order. The two rows that the order returns follow from the plan: the node above
    // the order, which is above all that fills and reads the bound, keeps them, as it keeps
    // the first rows of any order over rows that a part keeps.
    let top = format!("SELECT d.name, f.v {few} ORDER BY f.v DESC LIMIT 2");
    let (rows, reuse) = reusing.answer(&top, true).await?;
    assert_eq!((rows.clone(), reuse), (vec_of(&["4|4", "3|3"]), KEPT));
    assert_eq!(reusing.answer(&top, true).await?, (rows, TOOK));
    // The rows kept of the join are all there for the queries that read all of them.
    assert_eq!(reusing.answer(&all, false).await?.1, TOOK);
    Ok(())
}

#[test]
fn a_partitioned_join_takes_the_tables_that_an_earlier_join_built() -> Result<()> {
    on_server_stack(reuse_partitioned_join_tables)
}

async fn reuse_partitioned_join_tables() -> Result<()> {
    let reusing = star().await?;
    reusing.set("lakeserve.reuse.rows", "false")?;
    reusing.set("lakeserve.reuse.subplans", "false")?;
    // Joins that build a table of each partition.
    reusing.collects_under(0)?;
    let (first, reuse) = reusing.parts(&ends(0)).await?;
    assert_eq!(first, ["0|0", "4|4"]);
    // The tables of all the partitions are one artifact.
    assert_eq!(reuse, KEPT);
    // Another probe side reads them, and no row of the build side.
    let (second, reuse) = reusing.parts(&ends(5)).await?;
    assert_eq!(second, ["4|4", "5|995"]);
    assert_eq!(reuse, TOOK);
    // A write to the build side is seen, and the tables of its rows kept beside the others.
    reusing.sql("INSERT INTO fact VALUES (6, 996)").await?;
    let (third, reuse) = reusing.parts(&ends(6)).await?;
    // Two facts of the value on either side.
    assert_eq!(third, ["4|4", "6|996", "6|996", "6|996", "6|996"]);
    assert_eq!(reuse, KEPT);
    assert_eq!(reusing.parts(&ends(5)).await?.1, TOOK);
    // Tables larger than a session keeps are built by each join for itself.
    let small = reusing.another()?;
    for (key, value) in [
        ("lakeserve.reuse.rows", "false"),
        ("lakeserve.reuse.subplans", "false"),
        ("lakeserve.reuse.join_builds_max_size", "64"),
    ] {
        small.set(key, value)?;
    }
    small.collects_under(0)?;
    small.sql("INSERT INTO fact VALUES (7, 997)").await?;
    for _ in 0..2 {
        let (rows, reuse) = small.parts(&ends(7)).await?;
        assert_eq!((rows.len(), reuse), (5, NEITHER));
    }
    // And so is the one table of a join that collects its build side.
    small.collects_under(1_000_000)?;
    for _ in 0..2 {
        assert_eq!(small.parts(&ends(7)).await?.1, NEITHER);
    }
    small.set("lakeserve.reuse.join_builds_max_size", "1048576")?;
    assert_eq!(small.parts(&ends(7)).await?.1, KEPT);
    assert_eq!(small.parts(&ends(4)).await?.1, TOOK);
    Ok(())
}

fn vec_of(rows: &[&str]) -> Vec<String> {
    rows.iter().map(|row| row.to_string()).collect()
}

/// The few facts at either end of the table, with the facts of their values in dimension `k`
/// or 4.
fn ends(k: i64) -> String {
    format!(
        "SELECT u.k, f.v FROM (SELECT k, v FROM fact WHERE v < 5 UNION ALL \
         SELECT k, v FROM fact WHERE v > 994) u JOIN fact f ON u.v = f.v WHERE f.k IN ({k}, 4)"
    )
}

#[test]
fn a_partitioned_join_takes_the_rows_that_its_build_side_computed() -> Result<()> {
    on_server_stack(reuse_partitioned_join_rows)
}

async fn reuse_partitioned_join_rows() -> Result<()> {
    let reusing = parts_only().await?;
    // Joins that build a table of each partition, whose tables are not kept.
    reusing.collects_under(0)?;
    let (first, reuse) = reusing.parts(&ends(0)).await?;
    assert_eq!(first, ["0|0", "4|4"]);
    // What the build side computed, and the rows of the join, which the plan above only names.
    assert_eq!(reuse, KEPT_BOTH);
    let (second, reuse) = reusing.parts(&ends(5)).await?;
    assert_eq!(second, ["4|4", "5|995"]);
    assert_eq!(reuse, TOOK_AND_KEPT);
    Ok(())
}

/// What [`Drifting`] adds to its argument.
static DRIFT: AtomicI64 = AtomicI64::new(0);

/// A function that says it returns one value for one argument whenever it is called, and does
/// not: its argument and [`DRIFT`]. What a query keeps of its values is not what a later run
/// of the query computes.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Drifting {
    signature: Signature,
}

impl ScalarUDFImpl for Drifting {
    fn name(&self) -> &str {
        "drifting"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::common::Result<ColumnarValue> {
        let drift = DRIFT.load(Ordering::Relaxed);
        let values = ColumnarValue::values_to_arrays(&args.args)?;
        let values = values[0].as_primitive::<Int64Type>();
        let values = values.unary::<_, Int64Type>(|value| value + drift);
        Ok(ColumnarValue::Array(Arc::new(values)))
    }
}

#[tokio::test]
async fn a_session_that_verifies_fails_a_query_that_takes_what_it_would_not_compute() -> Result<()>
{
    let sums = "SELECT k, sum(drifting(v)) AS total FROM fact GROUP BY k";
    let kinds = ["rows", "subplans", "join_builds"];
    for (kind, query, first) in [
        (kinds[0], sums.to_string(), KEPT),
        // The sums, and those that the filter leaves of them, which the node above it keeps.
        (
            kinds[1],
            format!("SELECT k, total FROM ({sums}) WHERE total > 0"),
            KEPT_BOTH,
        ),
        (
            kinds[2],
            "SELECT f.v, d.k FROM fact f JOIN (SELECT drifting(k) AS k FROM dim) d ON f.k = d.k \
             WHERE f.v < 20"
                .to_string(),
            KEPT,
        ),
    ] {
        // A session that keeps and takes the one kind: the rows of the query, the sums under
        // its filter and what the filter leaves of them, the table of its join.
        let reusing = star().await?;
        for other in kinds.iter().filter(|other| **other != kind) {
            reusing.set(&format!("lakeserve.reuse.{other}"), "false")?;
        }
        let state = reusing.tables.session.state();
        let functions = state.config().get_extension::<CatalogManager>();
        let signature = Signature::exact(vec![DataType::Int64], Volatility::Immutable);
        functions
            .ok_or("no catalog manager")?
            .register_function(ScalarUDF::from(Drifting { signature }))?;
        let sorted = |mut rows: Vec<String>| {
            rows.sort_unstable();
            rows
        };
        DRIFT.store(0, Ordering::Relaxed);
        let before = reusing.cache.stats();
        let kept = sorted(reusing.returned(&query).await?);
        assert_eq!(reusing.since(&before), first, "{kind}");
        // The function returns other values from here on. The session takes what it kept, which
        // no run of the query computes any more.
        DRIFT.store(1, Ordering::Relaxed);
        let before = reusing.cache.stats();
        assert_eq!(sorted(reusing.returned(&query).await?), kept, "{kind}");
        assert_eq!(reusing.since(&before), TOOK, "{kind}");
        reusing.set("lakeserve.reuse.enabled", "false")?;
        assert_ne!(sorted(reusing.returned(&query).await?), kept, "{kind}");
        reusing.set("lakeserve.reuse.enabled", "true")?;
        // A session that verifies computes it again, and says that the two differ.
        reusing.set("lakeserve.reuse.verify", "true")?;
        let Err(error) = reusing.returned(&query).await else {
            return Err(format!("{kind}: the query returned rows").into());
        };
        let error = error.to_string();
        assert!(error.contains("kept for reuse"), "{kind}: {error}");
    }
    Ok(())
}

#[tokio::test]
async fn a_query_that_fails_or_is_left_before_its_end_keeps_nothing() -> Result<()> {
    let reusing = star().await?;
    reusing.set("datafusion.execution.batch_size", "8")?;
    let pool = Arc::clone(&reusing.tables.session.runtime_env().memory_pool);
    let ansi = |ansi_mode: bool| PlanConfig {
        ansi_mode,
        ..Default::default()
    };
    // A division by zero in the last of the facts, which fails the query of a session in ANSI
    // mode after it has read the others.
    let query = "SELECT k, sum(100 DIV (v - 999)) AS total FROM fact GROUP BY k";
    let fails = async || -> Result<()> {
        let before = reusing.cache.stats();
        let Err(error) = reusing.returned_with(query, &ansi(true)).await else {
            return Err("the query returned rows".into());
        };
        let error = error.to_string().to_lowercase();
        assert!(error.contains("divi") && error.contains("zero"), "{error}");
        assert_eq!(reusing.since(&before), NEITHER);
        Ok(())
    };
    fails().await?;
    fails().await?;
    assert_eq!(reusing.cache.stats().entries, 0);
    // In a session that is not in ANSI mode the division is NULL: its rows are its own, and
    // the query of the other session fails as before. It keeps the sums once, as its rows:
    // the plan is a projection of the two columns of the aggregation under their names, which
    // `keep_as_result` looks through, so that the node above the sums keeps them as the rows
    // of the query, and the query keeps no copy of its own beside them.
    let (rows, reuse) = reusing.parts_with(query, &ansi(false)).await?;
    assert_eq!((rows.len(), reuse), (10, KEPT));
    fails().await?;
    assert_eq!(reusing.parts_with(query, &ansi(false)).await?, (rows, TOOK));
    // Without the fact, the query returns rows in both, and keeps the sums once as before.
    reusing.sql("DELETE FROM fact WHERE v = 999").await?;
    let (rows, reuse) = reusing.parts_with(query, &ansi(true)).await?;
    assert_eq!((rows.len(), reuse), (10, KEPT));
    assert_eq!(reusing.parts_with(query, &ansi(true)).await?, (rows, TOOK));

    // A query whose reader leaves after the first rows of a thousand.
    let all = "SELECT v, total FROM (SELECT v, sum(k) AS total FROM fact GROUP BY v) \
               WHERE total >= 0";
    let before = reusing.cache.stats();
    for _ in 0..2 {
        let mut rows = reusing.stream(all, &PlanConfig::default()).await?;
        let first = rows.next().await.ok_or("no rows")??;
        assert!(first.num_rows() < 999);
    }
    assert_eq!(reusing.since(&before), NEITHER);
    // The query that reads them all computes them, and keeps the sums and its rows.
    let (rows, reuse) = reusing.parts(all).await?;
    assert_eq!((rows.len(), reuse), (999, KEPT_BOTH));
    assert_eq!(reusing.parts(all).await?, (rows, TOOK));
    // None of them left memory reserved for rows that it was about to keep.
    assert_eq!(pool.reserved(), 0);
    Ok(())
}

#[tokio::test]
async fn a_statement_that_writes_does_so_each_time_it_runs() -> Result<()> {
    let reusing = star().await?;
    reusing
        .tables
        .create("copy", "k BIGINT, total BIGINT", "iceberg")
        .await?;
    let read = "SELECT k, sum(v) FROM fact GROUP BY k";
    // What the statements read is kept by a query of it. The statements run here as queries
    // do, with the parts of their plans kept and taken, which a server does not do for a
    // statement that writes (`runner/write_tests.rs` in `lakeserve-distributed`): they write
    // all the same, as no node that writes has a fingerprint.
    assert_eq!(reusing.parts(read).await?.0.len(), 10);
    for written in [10, 20] {
        reusing
            .returned(&format!("INSERT INTO copy {read}"))
            .await?;
        let copied = reusing.parts("SELECT k, total FROM copy").await?.0;
        assert_eq!(copied.len(), written);
    }
    for name in ["first", "second"] {
        let location = reusing.tables.dir.path().join(name);
        let location = location.display();
        reusing
            .returned(&format!(
                "CREATE TABLE {name} USING iceberg LOCATION '{location}' AS {read}"
            ))
            .await?;
        let created = reusing.parts(&format!("SELECT * FROM {name}")).await?.0;
        assert_eq!(created.len(), 10, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn rows_that_sort_alike_are_some_of_them_in_every_query_that_takes_them() -> Result<()> {
    let reusing = star().await?;
    let other = reusing.another()?;
    other.set("datafusion.execution.target_partitions", "2")?;
    let numbered = |order: &str| {
        format!(
            "SELECT k, v FROM (SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY {order}) \
             AS n FROM fact) WHERE n = 1"
        )
    };
    let all = (0..10).collect::<Vec<i64>>();
    // Queries whose order leaves which facts they return open, and the dimensions of the facts
    // that each returns.
    for (query, dimensions) in [
        (
            "SELECT k, v FROM fact ORDER BY k LIMIT 5".to_string(),
            vec![0; 5],
        ),
        (numbered("k"), all.clone()),
    ] {
        let mut first = None;
        for (session, run) in [(&reusing, 1), (&reusing, 2), (&other, 3)] {
            let before = session.cache.stats();
            let rows = session.returned(&query).await?;
            let reuse = session.since(&before);
            let mut found = vec![];
            for row in &rows {
                let (k, v) = row.split_once('|').ok_or("one column")?;
                let (k, v) = (k.parse::<i64>()?, v.parse::<i64>()?);
                // A fact of the table, once.
                assert!(v % 10 == k && (0..1000).contains(&v), "{query}: {row}");
                assert!(!found.contains(&(k, v)), "{query}: {row}");
                found.push((k, v));
            }
            found.sort_unstable();
            let of = found.iter().map(|(k, _)| *k).collect::<Vec<_>>();
            assert_eq!(of, dimensions, "{query}");
            // What the first run returned is what the session returns from then on.
            match run {
                1 => first = Some(rows),
                2 => assert_eq!((Some(rows), reuse), (first.clone(), TOOK), "{query}"),
                _ => {}
            }
        }
    }
    // Queries that read as they do, and whose order leaves nothing open: in every session they
    // return the rows that they return without reuse, whatever was kept of the others.
    for session in [&reusing, &other] {
        let top = "SELECT k, v FROM fact ORDER BY k, v LIMIT 5";
        let rows = session.answer(top, true).await?.0;
        assert_eq!(rows, ["0|0", "0|10", "0|20", "0|30", "0|40"]);
        let rows = session.parts(&numbered("v")).await?.0;
        assert_eq!(
            rows,
            all.iter().map(|k| format!("{k}|{k}")).collect::<Vec<_>>()
        );
        // Facts that sort alike have one rank.
        let ranked = "SELECT v, rank() OVER (ORDER BY k) FROM fact WHERE v < 25";
        let rows = session.parts(ranked).await?.0;
        assert_eq!(rows.len(), 25);
        for row in ["0|1", "10|1", "20|1", "1|4", "24|13", "9|24"] {
            assert!(rows.contains(&row.to_string()), "{row}: {rows:?}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn literals_that_read_alike_and_differ_in_type_are_told_apart() -> Result<()> {
    let reusing = star().await?;
    for literal in [
        "1",
        "1L",
        "1S",
        "1Y",
        "1.0",
        "1.00",
        "1D",
        "'1'",
        "DATE '2024-01-01'",
        "TIMESTAMP '2024-01-01 00:00:00'",
        "'2024-01-01'",
    ] {
        let query = format!("SELECT k, {literal} AS x FROM dim WHERE k < 2");
        // Rows of its own, which no query before it kept.
        let (rows, reuse) = reusing.parts(&query).await?;
        assert_eq!((rows.len(), reuse), (2, KEPT), "{literal}");
        assert_eq!(reusing.parts(&query).await?, (rows, TOOK), "{literal}");
    }
    // In a filter, where the type of a bound changes what it leaves.
    for (bound, rows) in [
        (">= 1", 9),
        (">= 1.5", 8),
        (">= '1'", 9),
        ("> 0", 9),
        ("> 0.5", 9),
        (">= 0", 10),
        (">= 0.5", 9),
        ("= 1.0", 1),
        ("= '1'", 1),
    ] {
        let query = format!("SELECT k, name FROM dim WHERE k {bound}");
        for _ in 0..2 {
            assert_eq!(reusing.parts(&query).await?.0.len(), rows, "{bound}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn sessions_in_which_a_query_means_otherwise_take_no_rows_of_one_another() -> Result<()> {
    let reusing = star().await?;
    // The user of a session.
    let user = |name: &str| PlanConfig {
        session_user_id: name.to_string(),
        ..Default::default()
    };
    let query = "SELECT k, current_user() FROM dim WHERE k < 2";
    for name in ["ann", "bob"] {
        let (rows, reuse) = reusing.parts_with(query, &user(name)).await?;
        assert_eq!(
            (rows, reuse),
            (vec![format!("0|{name}"), format!("1|{name}")], KEPT)
        );
    }
    assert_eq!(reusing.parts_with(query, &user("ann")).await?.1, TOOK);

    // Whether the names of its columns are told apart by their case.
    let case = |case_sensitive: bool| PlanConfig {
        case_sensitive,
        ..Default::default()
    };
    let query = "SELECT K, NAME FROM dim WHERE k < 2";
    for reuse in [KEPT, TOOK] {
        let (rows, did) = reusing.parts_with(query, &case(false)).await?;
        assert_eq!((rows, did), (vec_of(&["0|0", "1|1"]), reuse));
        let Err(error) = reusing.parts_with(query, &case(true)).await else {
            return Err("the query returned rows".into());
        };
        let error = error.to_string();
        assert!(error.contains(NO_COLUMN), "{error}");
    }

    // The database in which it looks for its tables.
    let location = reusing.tables.dir.path().join("other");
    reusing.sql("CREATE DATABASE other").await?;
    reusing
        .sql(&format!(
            "CREATE TABLE other.dim (k BIGINT, name STRING) USING iceberg LOCATION '{}'",
            location.display()
        ))
        .await?;
    reusing
        .sql("INSERT INTO other.dim VALUES (0, 'zero')")
        .await?;
    let query = "SELECT k, name FROM dim WHERE k < 3";
    let here = vec_of(&["0|0", "1|1", "2|2"]);
    assert_eq!(reusing.parts(query).await?, (here.clone(), KEPT));
    let elsewhere = reusing.another()?;
    elsewhere.sql("USE other").await?;
    assert_eq!(elsewhere.parts(query).await?, (vec_of(&["0|zero"]), KEPT));
    assert_eq!(reusing.parts(query).await?, (here.clone(), TOOK));
    // The table by its full name is one table in both.
    let named = query.replace(" dim ", " default.dim ");
    assert_eq!(elsewhere.parts(&named).await?, (here.clone(), TOOK));

    // Sessions that differ in the size of their batches share what they keep; those that
    // differ in another option share nothing, even if it changes no row.
    let batches = reusing.another()?;
    batches.set("datafusion.execution.batch_size", "100")?;
    assert_eq!(batches.parts(query).await?, (here.clone(), TOOK));
    let passes = reusing.another()?;
    passes.set("datafusion.optimizer.max_passes", "4")?;
    assert_eq!(passes.parts(query).await?, (here, KEPT));
    Ok(())
}

#[tokio::test]
async fn joins_match_keys_that_are_null_only_where_the_query_says_so() -> Result<()> {
    let reusing = star().await?;
    reusing.sql("INSERT INTO dim VALUES (NULL, 'none')").await?;
    reusing.sql("INSERT INTO fact VALUES (NULL, 2000)").await?;
    for second in [false, true] {
        // The five facts of the last values and the one of no dimension, over one build side.
        for (equals, rows) in [("=", 5), ("<=>", 6)] {
            let query = format!(
                "SELECT f.v, d.name FROM fact f JOIN dim d ON f.k {equals} d.k WHERE f.v > 994"
            );
            let (found, reuse) = reusing.parts(&query).await?;
            assert_eq!(found.len(), rows, "{equals}");
            assert_eq!(found.contains(&"2000|none".to_string()), rows == 6);
            assert!(!second || reuse == TOOK, "{equals}: {reuse:?}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn tables_and_results_of_no_rows_are_kept_and_taken_as_the_others() -> Result<()> {
    let reusing = star().await?;
    reusing
        .tables
        .create("none", "k BIGINT, v BIGINT", "iceberg")
        .await?;
    let none = sums(5000);
    // The rows of each while the table has none, and once it has one.
    let cases = [
        ("SELECT k, sum(v) FROM none GROUP BY k", 0, 1),
        ("SELECT count(*) FROM none", 1, 1),
        ("SELECT f.v FROM fact f JOIN none n ON f.k = n.k", 0, 100),
        (
            "SELECT f.v, n.v AS w FROM fact f LEFT JOIN none n ON f.k = n.k WHERE f.v > 990",
            9,
            9,
        ),
        // Results of no rows, and an aggregation that reads no column.
        (none.as_str(), 0, 0),
        (
            "SELECT d.name FROM dim d JOIN (SELECT k FROM fact WHERE v < 0) f ON d.k = f.k",
            0,
            0,
        ),
        ("SELECT count(*) FROM fact WHERE v < 0", 1, 1),
        ("SELECT count(*) FROM fact", 1, 1),
    ];
    let mut empty = vec![];
    for (query, rows, _) in cases {
        let (first, _) = reusing.parts(query).await?;
        assert_eq!(first.len(), rows, "{query}");
        // The second run computes nothing that it could have taken.
        let (second, reuse) = reusing.parts(query).await?;
        assert_eq!((&second, reuse.kept), (&first, 0), "{query}");
        empty.push(first);
    }
    reusing.sql("INSERT INTO none VALUES (3, 7)").await?;
    for ((query, _, rows), before) in cases.into_iter().zip(empty) {
        let (found, _) = reusing.parts(query).await?;
        assert_eq!(found.len(), rows, "{query}");
        assert_eq!(found != before, query.contains("none"), "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn a_view_that_is_defined_again_is_read_as_it_is_defined() -> Result<()> {
    let reusing = star().await?;
    for (kind, view) in [("TEMP VIEW", "passing"), ("VIEW", "kept")] {
        let query = format!("SELECT k, count(*) FROM {view} GROUP BY k");
        let mut seen: Vec<Vec<String>> = vec![];
        // The facts above a bound, of ten dimensions and then of four.
        for (bound, rows) in [(900, 10), (995, 4), (900, 10)] {
            reusing
                .sql(&format!(
                    "CREATE OR REPLACE {kind} {view} AS SELECT k, v FROM fact WHERE v > {bound}"
                ))
                .await?;
            let (found, _) = reusing.parts(&query).await?;
            assert_eq!(found.len(), rows, "{kind}: {bound}");
            assert_ne!(seen.last(), Some(&found), "{kind}: {bound}");
            assert_eq!(reusing.parts(&query).await?, (found.clone(), TOOK));
            seen.push(found);
        }
        assert_eq!(seen[0], seen[2]);
    }
    // A subquery that the query names is the subquery.
    let (inline, _) = reusing.parts(&totals(50_000)).await?;
    let named = "WITH s AS (SELECT k, sum(v) AS total, count(*) AS facts FROM fact GROUP BY k) \
                 SELECT k, total FROM s WHERE total > 50000";
    assert_eq!(reusing.parts(named).await?, (inline, TOOK));
    Ok(())
}

#[tokio::test]
async fn queries_of_every_shape_take_the_rows_that_they_returned() -> Result<()> {
    let reusing = star().await?;
    let sets = |sets: &str| format!("SELECT k, v % 2, sum(v) FROM fact GROUP BY {sets}");
    for (query, rows) in [
        ("SELECT DISTINCT k FROM fact".to_string(), 10),
        (
            "SELECT k FROM fact INTERSECT SELECT k FROM dim WHERE k < 5".to_string(),
            5,
        ),
        (
            "SELECT k FROM dim EXCEPT SELECT k FROM fact WHERE v < 5".to_string(),
            5,
        ),
        (
            "SELECT k FROM fact WHERE v < 3 UNION SELECT k FROM dim WHERE k < 5".to_string(),
            5,
        ),
        (
            "SELECT k, v FROM fact WHERE v < 3 UNION ALL SELECT k, v FROM fact WHERE v < 3"
                .to_string(),
            6,
        ),
        // The sums of each dimension, of the odd facts and the even, and of all: the facts of
        // a dimension are all odd or all even.
        (sets("GROUPING SETS ((k), (v % 2), ())"), 13),
        (sets("ROLLUP (k, v % 2)"), 21),
        (sets("CUBE (k, v % 2)"), 23),
        (
            "SELECT d.k FROM dim d WHERE EXISTS \
             (SELECT 1 FROM fact f WHERE f.k = d.k AND f.v > 995)"
                .to_string(),
            4,
        ),
        (
            "SELECT k, v FROM fact WHERE v > (SELECT max(v) - 3 FROM fact)".to_string(),
            3,
        ),
        (
            "SELECT d.k, (SELECT max(f.v) FROM fact f WHERE f.k = d.k) FROM dim d".to_string(),
            10,
        ),
    ] {
        let (first, reuse) = reusing.parts(&query).await?;
        assert_eq!(first.len(), rows, "{query}");
        assert!(reuse.kept > 0, "{query}: {reuse:?}");
        assert_eq!(reusing.parts(&query).await?, (first, TOOK), "{query}");
    }
    Ok(())
}

#[test]
fn each_option_of_reuse_changes_what_a_query_keeps_and_none_what_it_returns() -> Result<()> {
    on_server_stack(reuse_option_combinations)
}

async fn reuse_option_combinations() -> Result<()> {
    // The names whose facts sum to more than a bound: a filter over an aggregation over a
    // join. A session keeps the table of the join, the sums and the rows of the query.
    let query = format!("SELECT name, total FROM ({}) WHERE total > 9480", sums(900));
    let plain = Reusing::disabled()?;
    star_in(&plain).await?;
    let expected = plain.rows(&query, &PlanConfig::default()).await?;
    assert_eq!(expected.len(), 6);
    let kept = |kept: u64| Reuse { taken: 0, kept };
    let cases = [
        ("verify", "false", kept(3), TOOK),
        ("enabled", "false", NEITHER, NEITHER),
        // The table, the sums, and the rows that the filter leaves of them, which the node above
        // the filter keeps as a part: in a session that keeps no rows of queries, and in one
        // that keeps 8 bytes of them and more of a part.
        ("rows", "false", kept(3), TOOK),
        ("rows_max_size", "8", kept(3), TOOK),
        ("subplans", "false", kept(2), TOOK),
        ("subplans_max_size", "8", kept(2), TOOK),
        ("join_builds", "false", kept(2), TOOK),
        ("join_builds_max_size", "8", kept(2), TOOK),
        // A session that verifies looks at what was kept, and takes none of it.
        ("verify", "true", kept(3), NEITHER),
    ];
    let mut found = vec![];
    for (option, value, _, _) in &cases {
        let reusing = star().await?;
        reusing.set(&format!("lakeserve.reuse.{option}"), value)?;
        let run = async || -> Result<Reuse> {
            let before = reusing.cache.stats();
            let mut rows = reusing.returned(&query).await?;
            rows.sort_unstable();
            assert_eq!(rows, expected, "{option} = {value}");
            Ok(reusing.since(&before))
        };
        found.push((*option, *value, run().await?, run().await?));
    }
    assert_eq!(found, cases);
    Ok(())
}

#[tokio::test]
async fn queries_that_ask_for_the_order_that_a_table_declares_return_their_rows_in_it() -> Result<()>
{
    let reusing = Reusing::new()?;
    reusing.set("lakeserve.reuse.pagination_window", "0")?;
    let location = reusing.tables.dir.path().join("sorted");
    let location = location.display();
    // Three files of a hundred rows, each in the order of `a`. They are written through a
    // table that declares no order, as one that declares an order cannot be written to.
    reusing
        .sql(&format!(
            "CREATE TABLE written (a BIGINT, b BIGINT) USING parquet LOCATION '{location}'"
        ))
        .await?;
    for from in [100, 0, 200] {
        reusing
            .sql(&format!(
                "INSERT INTO written SELECT id, id % 7 FROM range({from}, {from} + 100) ORDER BY id"
            ))
            .await?;
    }
    reusing
        .sql(&format!(
            "CREATE TABLE sorted (a BIGINT, b BIGINT) USING parquet CLUSTERED BY (a) \
             SORTED BY (a) INTO 1 BUCKETS LOCATION '{location}'"
        ))
        .await?;
    let from_zero = |rows: i64| {
        (0..rows)
            .map(|a| format!("{a}|{}", a % 7))
            .collect::<Vec<_>>()
    };
    // A query that asks for the order sorts nothing: it merges the files, whose scan is the
    // one of the query that asks for none.
    let ordered = "SELECT a, b FROM sorted ORDER BY a";
    let top = format!("{ordered} LIMIT 10");
    let plan = reusing.tables.sql(&format!("EXPLAIN {top}")).await?;
    let plan = rows_of(&plan)?.join("\n");
    assert!(plan.contains("SortPreservingMergeExec"), "{plan}");
    assert!(!plan.contains("SortExec"), "{plan}");

    // Any ten rows, which the session keeps as those of the query.
    let any = "SELECT a, b FROM sorted LIMIT 10";
    let before = reusing.cache.stats();
    let mut rows = reusing.returned(any).await?;
    assert_eq!(reusing.since(&before), KEPT);
    rows.sort_unstable();
    rows.dedup();
    assert_eq!(rows.len(), 10);
    assert!(
        rows.iter().all(|row| from_zero(300).contains(row)),
        "{rows:?}"
    );
    // The first ten are none of those kept, unless by chance, and are computed.
    assert_eq!(reusing.answer(&top, true).await?, (from_zero(10), KEPT));
    assert_eq!(reusing.answer(&top, true).await?, (from_zero(10), TOOK));

    // All the rows in no order, and then in the order of the table.
    let (rows, reuse) = reusing.parts("SELECT a, b FROM sorted").await?;
    assert_eq!((rows.len(), reuse), (300, KEPT));
    assert_eq!(reusing.answer(ordered, true).await?, (from_zero(300), KEPT));
    assert_eq!(reusing.answer(ordered, true).await?, (from_zero(300), TOOK));
    Ok(())
}

const STALENESS: &str = "lakeserve.max_staleness_secs";

const COUNT: &str = "SELECT count(*) FROM fact";

/// A session that keeps and takes rows, in a server whose catalog holds the current metadata
/// file of each of its tables, as the catalogs of a deployed server do: with the facts and
/// their dimensions.
async fn cataloged() -> Result<Reusing> {
    let warehouse = tempfile::tempdir()?;
    let metadata = Arc::new(IcebergMetadataCache::new(
        &IcebergMetadataCacheOptions::default(),
    ));
    let files = TableMetadataFiles {
        prefetch_on_refresh: true,
        object_stores: Arc::new(DefaultObjectStoreRegistry::new()),
        cache: Arc::clone(&metadata),
    };
    let catalog = IcebergLocalCatalogProvider::try_new(
        "spark_catalog".to_string(),
        IcebergLocalCatalogOptions {
            warehouse: warehouse.path().to_string_lossy().into_owned(),
            table_state: TableStateOptions::default(),
            files: Arc::new(files),
        },
    )?;
    let tables = Tables::in_dir(warehouse, Arc::new(catalog), Arc::default())?;
    let cache = ArtifactCache::new(64 << 20).ok_or("no cache")?;
    let reusing = Reusing::of(tables, cache, metadata)?;
    reusing.set("lakeserve.reuse.enabled", "true")?;
    reusing.set("lakeserve.reuse.join_builds", "false")?;
    reusing
        .sql("CREATE DATABASE IF NOT EXISTS `default`")
        .await?;
    reusing
        .sql("CREATE TABLE fact (k BIGINT, v BIGINT) USING iceberg")
        .await?;
    reusing
        .sql("CREATE TABLE dim (k BIGINT, name STRING) USING iceberg")
        .await?;
    reusing
        .sql("INSERT INTO fact SELECT id % 10, id FROM range(1000)")
        .await?;
    reusing
        .sql("INSERT INTO dim SELECT id, CAST(id AS STRING) FROM range(10)")
        .await?;
    Ok(reusing)
}

impl Reusing {
    /// The only value of the only row of `query`, and what the query did with the cache.
    async fn value(&self, query: &str) -> Result<(String, Reuse)> {
        let before = self.cache.stats();
        let rows = self.returned(query).await?;
        assert_eq!(rows.len(), 1, "{query}");
        Ok((rows[0].clone(), self.since(&before)))
    }
}

#[tokio::test]
async fn sessions_that_allow_a_staleness_read_one_state_of_a_table_while_it_changes() -> Result<()>
{
    let first = cataloged().await?;
    let second = first.another()?;
    let writer = first.another()?;
    for session in [&first, &second] {
        session.set(STALENESS, "3600")?;
        session.set("lakeserve.reuse.join_builds", "false")?;
    }
    assert_eq!(first.value(COUNT).await?, ("1000".to_string(), KEPT));
    assert_eq!(second.value(COUNT).await?, ("1000".to_string(), TOOK));
    // The table changes: a session that allows no staleness reads it as it is, and the others
    // the state that they read, and the rows that were kept of it.
    writer.sql("INSERT INTO fact VALUES (3, 5000)").await?;
    assert_eq!(writer.value(COUNT).await?.0, "1001");
    assert_eq!(first.value(COUNT).await?, ("1000".to_string(), TOOK));
    assert_eq!(second.value(COUNT).await?, ("1000".to_string(), TOOK));
    writer.sql("DELETE FROM fact WHERE k = 9").await?;
    assert_eq!(writer.value(COUNT).await?.0, "901");
    assert_eq!(first.value(COUNT).await?, ("1000".to_string(), TOOK));
    // Another query of the table reads the same state.
    let sum = "SELECT sum(v) FROM fact WHERE k = 9";
    assert_eq!(second.value(sum).await?.0, "50400");
    assert_eq!(writer.value(sum).await?.0, "");
    // A session that allows another staleness reads a state of its own, and one that allows
    // none of it asks the catalog.
    let third = first.another()?;
    third.set(STALENESS, "60")?;
    assert_eq!(third.value(COUNT).await?.0, "901");
    let fourth = first.another()?;
    fourth.set(STALENESS, "0")?;
    assert_eq!(fourth.value(COUNT).await?.0, "901");
    writer.sql("INSERT INTO fact VALUES (3, 5001)").await?;
    assert_eq!(third.value(COUNT).await?.0, "901");
    assert_eq!(fourth.value(COUNT).await?.0, "902");
    assert_eq!(first.value(COUNT).await?, ("1000".to_string(), TOOK));
    // A session that comes to allow the staleness reads the state that the others read.
    fourth.set(STALENESS, "3600")?;
    assert_eq!(fourth.value(COUNT).await?.0, "1000");
    // The plan that a session is shown is the plan of the state that its query reads.
    let explain = format!("EXPLAIN FORMATTED {COUNT}");
    let config = PlanConfig::default();
    let plan = first.rows(&explain, &config).await?;
    assert_eq!(plan, second.rows(&explain, &config).await?);
    assert_ne!(plan, writer.rows(&explain, &config).await?);
    Ok(())
}

#[tokio::test]
async fn a_session_reads_what_it_wrote_and_the_others_the_state_they_read() -> Result<()> {
    let first = cataloged().await?;
    let second = first.another()?;
    for session in [&first, &second] {
        session.set(STALENESS, "3600")?;
        session.set("lakeserve.reuse.join_builds", "false")?;
    }
    assert_eq!(first.value(COUNT).await?.0, "1000");
    assert_eq!(second.value(COUNT).await?.0, "1000");
    for (write, count) in [
        ("INSERT INTO fact VALUES (3, 5000)", "1001"),
        ("UPDATE fact SET v = v + 1 WHERE v = 5000", "1001"),
        ("DELETE FROM fact WHERE v = 5001", "1000"),
        ("DELETE FROM fact WHERE k = 9", "900"),
    ] {
        first.sql(write).await?;
        assert_eq!(first.value(COUNT).await?.0, count, "{write}");
        assert_eq!(
            second.value(COUNT).await?,
            ("1000".to_string(), TOOK),
            "{write}"
        );
    }
    assert_eq!(first.value("SELECT max(v) FROM fact").await?.0, "998");
    assert_eq!(second.value("SELECT max(v) FROM fact").await?.0, "999");
    // The session reads the other table, which it did not write, in the state held of it.
    let names = "SELECT count(*) FROM dim";
    assert_eq!(first.value(names).await?.0, "10");
    second.sql("DELETE FROM dim WHERE k < 5").await?;
    assert_eq!(first.value(names).await?.0, "10");
    assert_eq!(second.value(names).await?.0, "5");
    Ok(())
}

#[tokio::test]
async fn a_statement_that_writes_reads_its_tables_as_they_are() -> Result<()> {
    let first = cataloged().await?;
    first
        .sql("CREATE TABLE other (n BIGINT) USING iceberg")
        .await?;
    let writer = first.another()?;
    first.set(STALENESS, "3600")?;
    assert_eq!(first.value(COUNT).await?.0, "1000");
    writer.sql("DELETE FROM fact WHERE k < 5").await?;
    assert_eq!(first.value(COUNT).await?.0, "1000");
    // What the statement writes comes of the table as it is, not of a state read before.
    first.sql(&format!("INSERT INTO other {COUNT}")).await?;
    assert_eq!(first.value("SELECT n FROM other").await?.0, "500");
    assert_eq!(first.value(COUNT).await?.0, "1000");
    // A statement that changes the rows of the table changes those that it has now.
    first
        .sql("UPDATE fact SET v = v + 10000 WHERE k < 7")
        .await?;
    let moved = "SELECT count(*) FROM fact WHERE v >= 10000";
    assert_eq!(writer.value(moved).await?.0, "200");
    assert_eq!(writer.value(COUNT).await?.0, "500");
    assert_eq!(first.value(COUNT).await?.0, "500");
    Ok(())
}

#[tokio::test]
async fn a_table_that_is_dropped_or_replaced_is_not_read_in_a_state_held_of_it() -> Result<()> {
    let first = cataloged().await?;
    let second = first.another()?;
    first.set(STALENESS, "3600")?;
    assert_eq!(first.value(COUNT).await?.0, "1000");
    second.sql("DROP TABLE fact").await?;
    assert!(first.value(COUNT).await.is_err());
    second
        .sql("CREATE TABLE fact (k BIGINT, v BIGINT) USING iceberg")
        .await?;
    second.sql("INSERT INTO fact VALUES (1, 1)").await?;
    assert_eq!(first.value(COUNT).await?.0, "1");
    // A table that is replaced is read as the table that replaced it.
    let names = "SELECT count(*) FROM dim";
    assert_eq!(first.value(names).await?.0, "10");
    second
        .sql("CREATE OR REPLACE TABLE dim (k BIGINT, name STRING) USING iceberg")
        .await?;
    assert_eq!(first.value(names).await?.0, "0");
    Ok(())
}

#[tokio::test]
async fn a_session_that_allows_a_staleness_reads_an_earlier_snapshot_that_it_names() -> Result<()> {
    let first = cataloged().await?;
    let writer = first.another()?;
    first.set(STALENESS, "3600")?;
    let snapshots = "SELECT snapshot_id FROM fact.snapshots ORDER BY committed_at";
    let before = first.returned(snapshots).await?;
    assert_eq!(before.len(), 1);
    writer.sql("DELETE FROM fact WHERE k < 5").await?;
    writer.sql("INSERT INTO fact VALUES (3, 5000)").await?;
    // The snapshots of the table are those of the state that the session reads.
    assert_eq!(first.returned(snapshots).await?, before);
    let after = writer.returned(snapshots).await?;
    assert_eq!((after.len(), &after[0]), (3, &before[0]));
    let at = |snapshot: &str| format!("SELECT count(*) FROM fact VERSION AS OF {snapshot}");
    assert_eq!(first.value(&at(&before[0])).await?.0, "1000");
    assert_eq!(writer.value(&at(&after[1])).await?.0, "500");
    Ok(())
}

#[tokio::test]
async fn a_session_that_allows_a_staleness_reads_a_later_snapshot_that_it_names() -> Result<()> {
    let first = cataloged().await?;
    let writer = first.another()?;
    first.set(STALENESS, "3600")?;
    assert_eq!(first.value(COUNT).await?.0, "1000");
    writer.sql("DELETE FROM fact WHERE k < 5").await?;
    writer.sql("INSERT INTO fact VALUES (3, 5000)").await?;
    let snapshots = "SELECT snapshot_id FROM fact.snapshots ORDER BY committed_at";
    let after = writer.returned(snapshots).await?;
    assert_eq!(after.len(), 3);
    // The state held of the table has neither snapshot, and the query says which it reads.
    let at = |snapshot: &str| format!("SELECT count(*) FROM fact VERSION AS OF {snapshot}");
    assert_eq!(first.value(&at(&after[1])).await?.0, "500");
    assert_eq!(first.value(&at(&after[2])).await?.0, "501");
    assert_eq!(first.value(COUNT).await?.0, "1000");
    Ok(())
}

/// Lets `seconds` pass for the states that sessions read of tables.
async fn pass(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn a_state_is_read_until_it_is_as_stale_as_its_sessions_allow() -> Result<()> {
    let first = cataloged().await?;
    let second = first.another()?;
    let writer = first.another()?;
    for session in [&first, &second] {
        session.set(STALENESS, "3600")?;
    }
    assert_eq!(first.value(COUNT).await?.0, "1000");
    writer.sql("INSERT INTO fact VALUES (3, 5000)").await?;
    pass(3000).await;
    assert_eq!(first.value(COUNT).await?.0, "1000");
    assert_eq!(second.value(COUNT).await?.0, "1000");
    // The next query asks the catalog, and the sessions read what it answers from then on.
    pass(600).await;
    assert_eq!(second.value(COUNT).await?.0, "1001");
    writer.sql("INSERT INTO fact VALUES (3, 5001)").await?;
    assert_eq!(first.value(COUNT).await?.0, "1001");
    assert_eq!(second.value(COUNT).await?.0, "1001");
    Ok(())
}

#[tokio::test]
async fn the_tables_of_a_database_that_is_dropped_are_not_read_in_states_held_of_them() -> Result<()>
{
    let first = cataloged().await?;
    let second = first.another()?;
    first.set(STALENESS, "3600")?;
    second.sql("CREATE DATABASE staging").await?;
    second
        .sql("CREATE TABLE staging.fact (k BIGINT) USING iceberg")
        .await?;
    second.sql("INSERT INTO staging.fact VALUES (1)").await?;
    let count = "SELECT count(*) FROM staging.fact";
    assert_eq!(first.value(count).await?.0, "1");
    second.sql("DROP DATABASE staging CASCADE").await?;
    // The table is missing, not a table whose files are.
    let error = first.value(count).await.err().ok_or("the table is read")?;
    let error = error.to_string();
    assert!(error.contains("TABLE_OR_VIEW_NOT_FOUND"), "{error}");
    Ok(())
}

#[tokio::test]
async fn unsupported_snapshot_maintenance_preserves_the_session_read_state() -> Result<()> {
    let first = cataloged().await?;
    let writer = first.another()?;
    first.set(STALENESS, "3600")?;
    assert_eq!(first.value(COUNT).await?.0, "1000");
    writer.sql("DELETE FROM fact WHERE k < 5").await?;
    assert_eq!(first.value(COUNT).await?.0, "1000");
    // The catalog owns compaction. A rejected procedure cannot invalidate a reader.
    let error = writer
        .sql("CALL system.rewrite_position_delete_files(table => 'fact')")
        .await
        .err()
        .ok_or("compaction belongs to the catalog")?;
    assert!(error.to_string().contains("table maintenance"));
    assert_eq!(first.value(COUNT).await?.0, "1000");
    pass(3600).await;
    assert_eq!(first.value(COUNT).await?.0, "500");
    Ok(())
}

#[tokio::test]
async fn a_table_whose_catalog_holds_no_state_of_it_is_read_as_it_is() -> Result<()> {
    // A catalog that finds the files of its tables by listing them.
    let first = Reusing::new()?;
    let second = first.another()?;
    first.set(STALENESS, "3600")?;
    first.tables.create("listed", "k BIGINT", "parquet").await?;
    first.sql("INSERT INTO listed VALUES (1)").await?;
    let (rows, config) = ("SELECT * FROM listed", PlanConfig::default());
    assert_eq!(first.rows(rows, &config).await?, ["1"]);
    second.sql("ALTER TABLE listed ADD COLUMN v BIGINT").await?;
    second.sql("INSERT INTO listed VALUES (2, 20)").await?;
    // A session that allows the staleness reads the files that are there with the columns
    // that the table has, and not with those that another session read before the files were.
    let third = first.another()?;
    third.set(STALENESS, "3600")?;
    assert_eq!(third.rows(rows, &config).await?, ["1|", "2|20"]);
    // So does the session that read the table before, of the files that it has listed.
    assert_eq!(first.rows(rows, &config).await?[0], "1|");
    Ok(())
}

/// A session that cuts the pages of its queries from windows of `window` rows, and keeps the
/// rows of parts of plans only.
async fn paging(window: usize) -> Result<Reusing> {
    let reusing = parts_only().await?;
    reusing.set("lakeserve.reuse.pagination_window", &window.to_string())?;
    Ok(reusing)
}

/// The page of `rows` facts at `offset` in the descending order of the facts.
fn page(offset: usize, rows: usize) -> String {
    format!("SELECT k, v FROM fact ORDER BY v DESC LIMIT {rows} OFFSET {offset}")
}

impl Reusing {
    /// Has the session read the scan under a top-N of few rows with late materialization, as
    /// the sessions of a server do for larger scans.
    fn materializing_late(&mut self) -> Result<()> {
        let rules = PhysicalOptimizerOptions {
            before_filter_pushdown: vec![Arc::new(LateMaterialization)],
            ..Default::default()
        };
        let state = SessionStateBuilder::new_from_existing(self.tables.session.state())
            .with_physical_optimizer_rules(get_physical_optimizers(rules))
            .build();
        self.tables.session = SessionContext::new_with_state(state);
        // Whatever the size of its columns.
        self.set("lakeserve.optimizer.late_materialization_min_bytes", "0")
    }
}

/// The rows of [`page`].
fn facts_at(offset: usize, rows: usize) -> Vec<String> {
    let v = |i| 999 - (offset + i) as i64;
    (0..rows)
        .map(|i| format!("{}|{}", v(i) % 10, v(i)))
        .collect()
}

/// A session that pages, as [`paging`], with the facts in a table `spread` of four files too,
/// which a scan reads in four partitions of batches of a hundred rows, and whose top-N of a hundred rows or fewer reads the
/// columns it does not order by with late materialization, as on a server.
async fn spread(window: usize) -> Result<Reusing> {
    let mut reusing = paging(window).await?;
    reusing.set("datafusion.execution.target_partitions", "4")?;
    reusing.set("datafusion.execution.batch_size", "100")?;
    reusing.set("datafusion.optimizer.repartition_file_min_size", "1")?;
    reusing
        .tables
        .create("spread", "k BIGINT, v BIGINT", "iceberg")
        .await?;
    // Each file holds facts from the whole range, so that a top-N of them reads every file:
    // the bounds of none rule it out.
    for file in 0..4 {
        let insert = format!(
            "INSERT INTO spread SELECT id % 10, id FROM range(0, 1000) WHERE id % 4 = {file}"
        );
        reusing.sql(&insert).await?;
    }
    reusing.materializing_late()?;
    Ok(reusing)
}

/// The page of `rows` facts at `offset` in the descending order of the facts of `spread`.
fn spread_page(offset: usize, rows: usize) -> String {
    page(offset, rows).replace("FROM fact", "FROM spread")
}

#[tokio::test]
async fn the_pages_of_a_window_take_the_rows_that_the_first_of_them_sorted() -> Result<()> {
    let reusing = spread(500).await?;
    // The first page is a top-N of a hundred rows, which runs as planned, with late
    // materialization, and keeps no window, under any spelling of its offset.
    for first in [
        "SELECT k, v FROM spread ORDER BY v DESC LIMIT 100",
        &spread_page(0, 100),
    ] {
        let rows = reusing.answer(first, true).await?;
        assert_eq!(rows, (facts_at(0, 100), NEITHER), "{first}");
    }
    // The second sorts the facts and keeps the first five hundred, which the next three take
    // and sort nothing. Each keeps its own rows too, which a plan of four partitions returns
    // under a node that names its columns.
    let pages = [
        (100, KEPT_BOTH),
        (200, TOOK_AND_KEPT),
        (300, TOOK_AND_KEPT),
        (400, TOOK_AND_KEPT),
    ];
    for (offset, reuse) in pages {
        let rows = reusing.answer(&spread_page(offset, 100), true).await?;
        assert_eq!(rows, (facts_at(offset, 100), reuse), "{offset}");
    }
    // So does a page of another size in the window.
    assert_eq!(
        reusing.answer(&spread_page(350, 30), true).await?,
        (facts_at(350, 30), TOOK_AND_KEPT)
    );
    // A page of the next window sorts the facts again, and keeps the next five hundred.
    for (offset, reuse) in [(500, KEPT_BOTH), (900, TOOK_AND_KEPT)] {
        let rows = reusing.answer(&spread_page(offset, 100), true).await?;
        assert_eq!(rows, (facts_at(offset, 100), reuse), "{offset}");
    }
    // Two windows and the seven pages after the first.
    let stats = reusing.cache.stats();
    assert_eq!((stats.entries, stats.stored), (9, 9));
    Ok(())
}

#[tokio::test]
async fn a_top_n_with_a_computed_column_keeps_its_result() -> Result<()> {
    let reusing = spread(0).await?;
    reusing.set("lakeserve.reuse.rows", "true")?;
    let query = "SELECT k, v, CAST(v AS DOUBLE) AS x FROM spread ORDER BY v DESC LIMIT 10";
    let (first, kept) = reusing.answer(query, true).await?;
    assert_eq!(kept, KEPT);
    assert_eq!(reusing.answer(query, true).await?, (first.clone(), TOOK));
    reusing.sql("INSERT INTO spread VALUES (0, 1000)").await?;
    let (changed, kept) = reusing.answer(query, true).await?;
    assert_ne!(changed, first);
    assert_eq!(kept, KEPT);
    assert_eq!(reusing.answer(query, true).await?, (changed, TOOK));
    Ok(())
}

#[tokio::test]
async fn a_page_read_with_late_materialization_is_not_cut_from_a_window() -> Result<()> {
    let reusing = spread(500).await?;
    // The first page merges the hundred first facts of each partition, of which it reads the
    // ordered column and then the other: it runs as planned, and takes no window.
    let first = spread_page(0, 100);
    let dataframe = reusing
        .tables
        .dataframe(&first, PlanConfig::default())
        .await?;
    let plan = dataframe.create_physical_plan().await?;
    let shown = displayable(plan.as_ref()).indent(false).to_string();
    for node in ["SortPreservingMergeExec", "RowFetchExec"] {
        assert!(shown.contains(node), "{shown}");
    }
    let options = reusing.tables.session.state().config_options().clone();
    let paged = paginate(Arc::clone(&plan), &options)?;
    assert!(Arc::ptr_eq(&paged, &plan), "{shown}");
    assert_eq!(
        reusing.answer(&first, true).await?,
        (facts_at(0, 100), NEITHER)
    );
    // A page of more rows than a top-N reads late, which the planner reads whole, is cut
    // from the window.
    reusing.set("lakeserve.optimizer.late_materialization_max_rows", "100")?;
    assert_eq!(
        reusing.answer(&spread_page(0, 120), true).await?,
        (facts_at(0, 120), KEPT_BOTH)
    );
    assert_eq!(
        reusing.answer(&spread_page(100, 100), true).await?,
        (facts_at(100, 100), TOOK_AND_KEPT)
    );
    Ok(())
}

#[tokio::test]
async fn a_session_that_does_not_page_computes_each_page_by_itself() -> Result<()> {
    let reusing = paging(0).await?;
    for offset in [0, 20, 0] {
        let rows = reusing.answer(&page(offset, 20), true).await?;
        assert_eq!(rows, (facts_at(offset, 20), NEITHER), "{offset}");
    }
    // One that keeps the rows of queries keeps those of each page by itself.
    reusing.set("lakeserve.reuse.rows", "true")?;
    for (offset, reuse) in [(0, KEPT), (20, KEPT), (0, TOOK)] {
        let rows = reusing.answer(&page(offset, 20), true).await?;
        assert_eq!(rows, (facts_at(offset, 20), reuse), "{offset}");
    }
    Ok(())
}

#[tokio::test]
async fn a_page_that_no_window_holds_alone_keeps_its_own_rows() -> Result<()> {
    let reusing = paging(100).await?;
    // A page that lies in two windows, and one that is more than a window, sort all the facts
    // each time, and keep no part.
    for (offset, rows) in [(90, 20), (90, 20), (0, 120)] {
        let answer = reusing.answer(&page(offset, rows), true).await?;
        assert_eq!(answer, (facts_at(offset, rows), NEITHER), "{offset}");
    }
    // A session that keeps the rows of queries keeps those of the page, as of any query.
    reusing.set("lakeserve.reuse.rows", "true")?;
    for reuse in [KEPT, TOOK] {
        let answer = reusing.answer(&page(90, 20), true).await?;
        assert_eq!(answer, (facts_at(90, 20), reuse));
    }
    // The pages either side of the boundary lie in a window each, and keep their rows beside
    // it.
    for (offset, reuse) in [(80, KEPT_BOTH), (100, KEPT_BOTH), (60, TOOK_AND_KEPT)] {
        let answer = reusing.answer(&page(offset, 20), true).await?;
        assert_eq!(answer, (facts_at(offset, 20), reuse), "{offset}");
    }
    Ok(())
}

#[tokio::test]
async fn a_window_of_more_rows_than_a_part_may_keep_is_computed_for_each_page() -> Result<()> {
    let reusing = paging(100).await?;
    // A hundred facts are two hundred numbers of eight bytes.
    reusing.set("lakeserve.reuse.subplans_max_size", "1024")?;
    for offset in [0, 20, 0] {
        let rows = reusing.answer(&page(offset, 20), true).await?;
        assert_eq!(rows, (facts_at(offset, 20), NEITHER), "{offset}");
    }
    Ok(())
}

#[tokio::test]
async fn a_write_between_pages_is_seen_by_the_next_page() -> Result<()> {
    let reusing = paging(100).await?;
    // One stream, which the scans of the table's files share: each page's plan has one window to
    // keep, however many files the writes leave.
    reusing.set("datafusion.execution.target_partitions", "1")?;
    assert_eq!(
        reusing.answer(&page(0, 20), true).await?,
        (facts_at(0, 20), KEPT)
    );
    // A fact above all the others: the next page sorts the facts as they are, and keeps the
    // window of them, which the first page takes.
    reusing.sql("INSERT INTO fact VALUES (0, 5000)").await?;
    assert_eq!(
        reusing.answer(&page(20, 20), true).await?,
        (facts_at(19, 20), KEPT)
    );
    let (rows, reuse) = reusing.answer(&page(0, 20), true).await?;
    assert_eq!(
        (rows[0].as_str(), &rows[1..], reuse),
        ("0|5000", &facts_at(0, 19)[..], TOOK)
    );
    // The facts without the first.
    reusing.sql("DELETE FROM fact WHERE v >= 999").await?;
    assert_eq!(
        reusing.answer(&page(20, 20), true).await?,
        (facts_at(21, 20), KEPT)
    );
    Ok(())
}

#[tokio::test]
async fn the_pages_of_a_window_of_rows_that_sort_alike_are_pages_of_one_order() -> Result<()> {
    let reusing = paging(150).await?;
    reusing.set("datafusion.execution.target_partitions", "4")?;
    // The facts in the order of their dimension, which leaves open the order of the hundred
    // facts of each: the pages of one window are pages of one order of them.
    let mut facts = vec![];
    for offset in [0, 30, 60, 90, 120] {
        let query = format!("SELECT k, v FROM fact ORDER BY k LIMIT 30 OFFSET {offset}");
        let before = reusing.cache.stats();
        let rows = reusing.returned(&query).await?;
        let reuse = reusing.since(&before);
        assert_eq!(
            (rows.len(), reuse),
            (30, if offset == 0 { KEPT } else { TOOK })
        );
        for row in rows {
            let (k, v) = row.split_once('|').ok_or("two columns")?;
            facts.push((k.parse::<i64>()?, v.parse::<i64>()?));
        }
        // A session that verifies computes the window again, of which it compares the number
        // of rows only.
        reusing.set("lakeserve.reuse.verify", "true")?;
        assert_eq!(reusing.returned(&query).await?.len(), 30);
        reusing.set("lakeserve.reuse.verify", "false")?;
    }
    // Facts of the table, in the order of their dimension, none twice: all the hundred of the
    // first dimension and fifty of the second.
    assert!(facts.iter().all(|(k, v)| v % 10 == *k));
    assert!(facts.is_sorted_by_key(|(k, _)| *k));
    let mut distinct = facts.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), 150);
    assert_eq!(facts.iter().filter(|(k, _)| *k == 0).count(), 100);
    Ok(())
}

#[tokio::test]
async fn pages_with_nulls_in_either_place_and_either_direction_are_their_own() -> Result<()> {
    let reusing = paging(100).await?;
    reusing
        .tables
        .create("scores", "id BIGINT, s BIGINT", "iceberg")
        .await?;
    reusing
        .sql("INSERT INTO scores SELECT id, CASE WHEN id % 4 = 0 THEN NULL ELSE id % 50 END FROM range(200)")
        .await?;
    let mut pages = vec![];
    for order in [
        "ASC NULLS FIRST",
        "ASC NULLS LAST",
        "DESC NULLS FIRST",
        "DESC NULLS LAST",
    ] {
        let page = |offset| {
            format!("SELECT id, s FROM scores ORDER BY s {order}, id LIMIT 20 OFFSET {offset}")
        };
        // Each order sorts the scores, and its pages of a window take what it kept.
        assert_eq!(reusing.answer(&page(0), true).await?.1, KEPT, "{order}");
        for (offset, reuse) in [(40, TOOK), (180, KEPT), (100, TOOK)] {
            let (rows, taken) = reusing.answer(&page(offset), true).await?;
            assert_eq!((rows.len(), taken), (20, reuse), "{order} {offset}");
        }
        // Rows that differ from those of each other order.
        let (rows, reuse) = reusing.answer(&page(80), true).await?;
        assert_eq!(reuse, TOOK, "{order}");
        assert!(!pages.contains(&rows), "{order}");
        pages.push(rows);
    }
    Ok(())
}

#[tokio::test]
async fn pages_in_no_order_are_pages_of_one_order_of_their_window() -> Result<()> {
    let reusing = paging(100).await?;
    let mut facts = vec![];
    for offset in [0, 20, 40, 60, 80] {
        let query = format!("SELECT k, v FROM fact LIMIT 20 OFFSET {offset}");
        let before = reusing.cache.stats();
        let rows = reusing.returned(&query).await?;
        let reuse = reusing.since(&before);
        assert_eq!(
            (rows.len(), reuse),
            (20, if offset == 0 { KEPT } else { TOOK })
        );
        facts.extend(rows);
    }
    // A hundred facts, none twice.
    facts.sort_unstable();
    facts.dedup();
    assert_eq!(facts.len(), 100);
    Ok(())
}

#[tokio::test]
async fn a_page_in_the_other_order_takes_the_rows_that_its_window_sorted() -> Result<()> {
    let reusing = paging(100).await?;
    // The rank of each fact among those of its dimension, which a page orders.
    let page = |order: &str, offset: usize| {
        format!(
            "SELECT k, v, r FROM (SELECT k, v, rank() OVER (PARTITION BY k ORDER BY v) AS r \
             FROM fact) ORDER BY r {order}, v {order} LIMIT 10 OFFSET {offset}"
        )
    };
    // The ranks, the window of the first hundred of them in order, and the ten rows of the page
    // above the projection of its columns, as the first rows of any order over rows that a part
    // keeps are.
    let (rows, reuse) = reusing.answer(&page("DESC", 10), true).await?;
    let three = Reuse { taken: 0, kept: 3 };
    assert_eq!((rows[0].as_str(), reuse), ("9|989|99", three));
    // Another page of the window computes no rank.
    assert_eq!(
        reusing.answer(&page("DESC", 30), true).await?.1,
        TOOK_AND_KEPT
    );
    // The other order sorts the ranks that the first computed.
    let (rows, reuse) = reusing.answer(&page("ASC", 10), true).await?;
    let one_and_two = Reuse { taken: 1, kept: 2 };
    assert_eq!((rows[0].as_str(), reuse), ("0|10|2", one_and_two));
    Ok(())
}

/// The sums of the dimensions of the facts above a bound that the query names `marker`.
fn sums_above(marker: &str) -> String {
    format!("SELECT k, sum(v) FROM fact WHERE v > {marker} GROUP BY k")
}

fn int64(value: i64) -> spec::Literal {
    spec::Literal::Int64 { value: Some(value) }
}

#[tokio::test]
async fn queries_whose_markers_are_bound_to_other_values_take_none_of_each_others_rows()
-> Result<()> {
    let reusing = rows_only().await?;
    // The rows of each bound as a query run this way computes them, which takes and keeps none.
    let config = PlanConfig::default();
    let high = reusing.rows(&sums_above("950"), &config).await?;
    let low = reusing.rows(&sums_above("900"), &config).await?;
    assert_ne!(high, low);
    for marker in ["?", ":bound"] {
        let query = sums_above(marker);
        let bind = |value: i64| {
            if marker == "?" {
                (vec![int64(value)], vec![])
            } else {
                (vec![], vec![("bound", int64(value))])
            }
        };
        // Each value keeps rows of its own, which the same value takes. A named marker bound to
        // a value that a positional one was is the same query, and takes the rows it kept.
        let first = if marker == "?" { KEPT } else { TOOK };
        for reuse in [first, TOOK] {
            for (value, expected) in [(950, &high), (900, &low)] {
                let (positional, named) = bind(value);
                let found = reusing.bound(&query, positional, named).await?;
                assert_eq!(
                    (&found.0, found.2),
                    (expected, reuse),
                    "{query} with {value}"
                );
            }
        }
    }
    assert_eq!(reusing.cache.stats().stored, 2);
    Ok(())
}

#[tokio::test]
async fn a_marker_bound_to_literals_of_other_types_takes_none_of_the_rows_of_the_others()
-> Result<()> {
    let reusing = rows_only().await?;
    let query = "SELECT :value AS value, count(*) FROM fact";
    let one = [
        (spec::Literal::Int32 { value: Some(1) }, DataType::Int32),
        (int64(1), DataType::Int64),
        (
            spec::Literal::Float64 { value: Some(1.0) },
            DataType::Float64,
        ),
        (
            spec::Literal::Utf8 {
                value: Some("1".to_string()),
            },
            DataType::Utf8,
        ),
    ];
    // Each is a value of its own type, which a query that binds it keeps: none takes the rows
    // that another kept, whatever they look like.
    for (literal, expected) in one.clone() {
        let (rows, data_type, reuse) = reusing
            .bound(query, vec![], vec![("value", literal)])
            .await?;
        assert_eq!(
            (rows.len(), data_type, reuse),
            (1, expected.clone(), KEPT),
            "{expected}"
        );
    }
    for (literal, expected) in one {
        let (_, data_type, reuse) = reusing
            .bound(query, vec![], vec![("value", literal)])
            .await?;
        assert_eq!((data_type, reuse), (expected.clone(), TOOK), "{expected}");
    }
    Ok(())
}

/// The line of the first node in `plan` whose line holds `node`.
fn line_of<'a>(plan: &'a str, node: &str) -> &'a str {
    plan.lines()
        .find(|line| line.contains(node))
        .unwrap_or_default()
}

/// The lines of the nodes in `plan` under the first whose line holds `node`.
fn under<'a>(plan: &'a str, node: &str) -> Vec<&'a str> {
    let lines = plan.lines().skip_while(|line| !line.contains(node));
    lines
        .skip(1)
        .filter(|line| line.contains("metrics="))
        .collect()
}

#[tokio::test]
async fn explain_analyze_shows_the_rows_and_the_tables_that_a_query_took_and_kept() -> Result<()> {
    let reusing = star().await?;
    reusing.runs_as_a_server();
    let first = reusing.analyzed(&sums(900)).await?;
    // The node above the aggregation kept its rows, and the join the table it built.
    assert!(
        line_of(&first, "ReuseRowsExec").contains("rows_kept=10"),
        "{first}"
    );
    let join = line_of(&first, "HashJoinExec");
    assert!(join.contains("build_kept=1, build_reused=0"), "{first}");
    assert!(!first.contains("not run"), "{first}");
    // The same query takes the rows, and runs nothing under the node that took them.
    let second = reusing.analyzed(&sums(900)).await?;
    assert!(
        line_of(&second, "ReuseRowsExec").contains("rows_reused=10"),
        "{second}"
    );
    let skipped = under(&second, "ReuseRowsExec");
    assert_eq!(skipped.len(), 6, "{second}");
    let not_run = |line: &&str| line.contains("metrics=[not run]");
    assert!(skipped.iter().all(not_run), "{second}");
    // Another bound takes the table that the join built, and keeps the rows of its own.
    let third = reusing.analyzed(&sums(950)).await?;
    let join = line_of(&third, "HashJoinExec");
    assert!(join.contains("build_kept=0, build_reused=1"), "{third}");
    assert!(
        line_of(&third, "ReuseRowsExec").contains("rows_kept=10"),
        "{third}"
    );
    // What EXPLAIN ANALYZE kept is there for queries, as what a query keeps is.
    assert_eq!(reusing.answer(&sums(950), false).await?.1, TOOK);
    Ok(())
}

#[tokio::test]
async fn explain_analyze_shows_a_query_that_took_all_its_rows_as_one_that_ran_nothing() -> Result<()>
{
    let reusing = rows_only().await?;
    reusing.runs_as_a_server();
    let ordered = format!("{} ORDER BY total", sums(900));
    let first = reusing.analyzed(&ordered).await?;
    let kept = "Rows of the query kept for later queries, metrics=[rows_kept=10]";
    assert!(first.lines().any(|line| line == kept), "{first}");
    assert!(!first.contains("not run"), "{first}");
    let second = reusing.analyzed(&ordered).await?;
    let taken = "Rows of the query taken from what an earlier query kept, metrics=[rows_reused=10]";
    assert!(second.contains(taken), "{second}");
    assert!(!second.contains("rows_kept"), "{second}");
    // Every node of the plan is shown, and none ran.
    let nodes = under(&second, taken);
    assert!(nodes.len() > 4, "{second}");
    assert!(
        nodes.iter().all(|line| line.contains("metrics=[not run]")),
        "{second}"
    );
    Ok(())
}

#[tokio::test]
async fn explain_analyze_in_a_session_that_reuses_nothing_shows_the_plan_as_it_was() -> Result<()> {
    let reusing = Reusing::disabled()?;
    star_in(&reusing).await?;
    reusing.runs_as_a_server();
    for _ in 0..2 {
        let plan = reusing.analyzed(&sums(900)).await?;
        assert!(
            line_of(&plan, "HashJoinExec").contains("output_rows="),
            "{plan}"
        );
        for reused in [
            "ReuseRowsExec",
            "build_kept",
            "build_reused",
            "not run",
            "Rows of the query",
        ] {
            assert!(!plan.contains(reused), "{reused} in\n{plan}");
        }
    }
    assert_eq!(reusing.cache.stats().stored, 0);
    Ok(())
}

#[tokio::test]
async fn the_system_tables_of_reuse_list_what_the_cache_holds() -> Result<()> {
    let reusing = star().await?;
    let mut system = ActorSystem::new();
    reusing.lists_the_cache(SystemStoreHandle::memory(&mut system).reader());
    // The table that the join builds, and the sums, which the second query takes.
    reusing.returned(&sums(900)).await?;
    reusing.returned(&sums(900)).await?;
    let list =
        async |query: &str| -> Result<Vec<String>> { rows_of(&reusing.tables.sql(query).await?) };
    let entries = "SELECT kind, hits, bytes > 0, cost_seconds > 0, benefit > 0 \
                   FROM system.reuse.entries ORDER BY kind";
    let summary = "SELECT limit_bytes, capacity_bytes, held_bytes, entries, hits, misses, \
                   stored, evicted, declined_size, declined_room FROM system.reuse.summary";
    let before = reusing.cache.stats();
    let listed = list(entries).await?;
    assert_eq!(
        listed,
        ["join_table|0|true|true|true", "part|1|true|true|true"]
    );
    let s = &before;
    let counts = format!(
        "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
        s.limit_bytes,
        s.capacity_bytes,
        s.held_bytes,
        s.entries,
        s.hits,
        s.misses,
        s.stored,
        s.evicted,
        s.declined_size,
        s.declined_room
    );
    assert_eq!(list(summary).await?, [counts]);
    let held = list("SELECT sum(bytes) FROM system.reuse.entries").await?;
    assert_eq!(held, [s.held_bytes.to_string()]);
    // Listing the cache uses none of it.
    assert_eq!(list(entries).await?, listed);
    let after = reusing.cache.stats();
    assert_eq!(
        (after.hits, after.misses, after.stored),
        (s.hits, s.misses, s.stored)
    );
    Ok(())
}

/// A session over the facts and their dimensions that keeps and takes the files its scans
/// planned, and no other artifact of its plans.
async fn files_only() -> Result<Reusing> {
    let reusing = star().await?;
    for (key, value) in [
        ("lakeserve.reuse.scan_files", "true"),
        ("lakeserve.reuse.rows", "false"),
        ("lakeserve.reuse.join_builds", "false"),
        ("lakeserve.reuse.subplans", "false"),
    ] {
        reusing.set(key, value)?;
    }
    Ok(reusing)
}

#[tokio::test]
async fn a_scan_takes_the_files_that_a_scan_of_the_same_snapshot_planned() -> Result<()> {
    let reusing = files_only().await?;
    let above = |bound: i64| format!("SELECT k, sum(v) FROM fact WHERE v > {bound} GROUP BY k");
    let (first, reuse) = reusing.parts(&above(900)).await?;
    assert_eq!((first.len(), reuse), (10, KEPT));
    assert_eq!(reusing.parts(&above(900)).await?, (first.clone(), TOOK));
    // Another filter asks for other files.
    let (other, reuse) = reusing.parts(&above(950)).await?;
    assert_eq!((other.len(), reuse), (10, KEPT));
    assert_ne!(other, first);
    // A query of another shape whose scan asks the same takes the files.
    let (counts, reuse) = reusing
        .answer(
            "SELECT k, count(v) FROM fact WHERE v > 900 GROUP BY k",
            false,
        )
        .await?;
    assert_eq!((counts.len(), reuse), (10, TOOK));
    // A write makes a snapshot of its own, whose files are planned.
    reusing.sql("INSERT INTO fact VALUES (3, 5000)").await?;
    let (after, reuse) = reusing.parts(&above(900)).await?;
    assert_eq!(reuse, KEPT);
    assert_ne!(after, first);
    assert_eq!(reusing.parts(&above(900)).await?, (after, TOOK));
    // An earlier snapshot keeps its own.
    let before =
        "SELECT snapshot_id FROM fact.snapshots ORDER BY committed_at DESC LIMIT 1 OFFSET 1";
    let before = reusing.rows(before, &PlanConfig::default()).await?;
    let earlier = format!(
        "SELECT k, sum(v) FROM fact VERSION AS OF {} WHERE v > 900 GROUP BY k",
        before[0]
    );
    assert_eq!(reusing.parts(&earlier).await?, (first, TOOK));
    Ok(())
}

#[tokio::test]
async fn files_taken_with_position_deletes_read_their_deletes_again() -> Result<()> {
    let reusing = files_only().await?;
    let location = reusing.tables.dir.path().join("live");
    reusing
        .sql(&format!(
            "CREATE TABLE live (k BIGINT, v BIGINT) USING iceberg LOCATION '{}' \
             TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')",
            location.display()
        ))
        .await?;
    for start in [0, 100, 200] {
        let end = start + 100;
        reusing
            .sql(&format!(
                "INSERT INTO live SELECT id % 10, id FROM range({start}, {end})"
            ))
            .await?;
    }
    reusing.sql("DELETE FROM live WHERE v % 3 = 0").await?;
    // The delete wrote files of deleted positions, which the data files keep beside them.
    let deletes = reusing
        .rows(
            "SELECT sum(added_delete_files_count) FROM live.manifests",
            &PlanConfig::default(),
        )
        .await?;
    assert_ne!(deletes, ["0"]);
    let query = "SELECT k, count(*), sum(v) FROM live WHERE v > 50 GROUP BY k";
    let (first, reuse) = reusing.parts(query).await?;
    assert_eq!((first.len(), reuse), (10, KEPT));
    // Each query that takes the files reads their deletes: `answer` compares its rows with
    // those of a query that plans the files again, and of one that keeps nothing.
    assert_eq!(reusing.parts(query).await?, (first.clone(), TOOK));
    let counted = reusing
        .rows(
            "SELECT count(*) FROM live WHERE v > 50",
            &PlanConfig::default(),
        )
        .await?;
    assert_eq!(counted, ["166"]);
    Ok(())
}

#[tokio::test]
async fn a_session_that_keeps_no_planned_files_plans_every_scan() -> Result<()> {
    let reusing = files_only().await?;
    reusing.set("lakeserve.reuse.scan_files", "false")?;
    let query = "SELECT k, sum(v) FROM fact WHERE v > 900 GROUP BY k";
    for _ in 0..2 {
        assert_eq!(reusing.parts(query).await?.1, NEITHER);
    }
    Ok(())
}

#[tokio::test]
async fn a_session_takes_the_files_that_another_planned() -> Result<()> {
    let reusing = files_only().await?;
    let query = "SELECT k, sum(v) FROM fact WHERE v > 900 GROUP BY k";
    let (first, reuse) = reusing.parts(query).await?;
    assert_eq!(reuse, KEPT);
    let another = reusing.another()?;
    for (key, value) in [
        ("lakeserve.reuse.scan_files", "true"),
        ("lakeserve.reuse.rows", "false"),
        ("lakeserve.reuse.join_builds", "false"),
        ("lakeserve.reuse.subplans", "false"),
    ] {
        another.set(key, value)?;
    }
    assert_eq!(another.parts(query).await?, (first, TOOK));
    // A session whose options differ plans its own.
    another.set("datafusion.execution.parquet.pushdown_filters", "false")?;
    assert_eq!(another.parts(query).await?.1, KEPT);
    Ok(())
}

#[tokio::test]
async fn queries_that_keep_every_artifact_return_the_rows_they_compute() -> Result<()> {
    // The server's defaults, with the files that scans planned kept beside the rows, the parts
    // and the join tables of plans: `parts` compares the rows of a query that takes them with
    // those of one that computes them again and of one that keeps nothing.
    let reusing = star().await?;
    reusing.set("lakeserve.reuse.scan_files", "true")?;
    for query in [sums(900), sums(950), facts(950), sums(900)] {
        assert!(!reusing.parts(&query).await?.0.is_empty());
    }
    let (before, _) = reusing.parts(&sums(900)).await?;
    reusing.sql("INSERT INTO fact VALUES (3, 5000)").await?;
    let (after, _) = reusing.parts(&sums(900)).await?;
    assert_ne!(after, before);
    Ok(())
}

/// A scan whose filters its selection of files answers whole, as of partitions, takes the files it
/// selects of those that the scan of all of the snapshot's files with the same projection planned,
/// as that scan reads them: `parts` compares its rows with those of a query that plans its files
/// again, which `lakeserve.reuse.verify` also compares the files taken with, and of one that keeps
/// nothing.
#[tokio::test]
async fn a_scan_takes_the_files_it_selects_of_those_the_scan_of_all_of_them_planned() -> Result<()>
{
    let reusing = files_only().await?;
    let location = reusing.tables.dir.path().join("parted");
    reusing
        .sql(&format!(
            "CREATE TABLE parted (k BIGINT, v BIGINT) USING iceberg PARTITIONED BY (k) \
             LOCATION '{}'",
            location.display()
        ))
        .await?;
    // Three writes, each a file of each of the 10 partitions.
    for start in [0, 1000, 2000] {
        let end = start + 1000;
        reusing
            .sql(&format!(
                "INSERT INTO parted SELECT id % 10, id FROM range({start}, {end})"
            ))
            .await?;
    }
    let all = "SELECT k, sum(v) FROM parted GROUP BY k";
    let (sums, reuse) = reusing.parts(all).await?;
    assert_eq!((sums.len(), reuse), (10, KEPT));
    // A partition's scan takes the files of the scan of all of them, and keeps its own.
    let one = |k: i64| format!("SELECT k, sum(v) FROM parted WHERE k = {k} GROUP BY k");
    let (three, reuse) = reusing.parts(&one(3)).await?;
    assert_eq!((three.len(), reuse), (1, TOOK_AND_KEPT));
    assert!(sums.contains(&three[0]));
    assert_eq!(reusing.parts(&one(3)).await?, (three, TOOK));
    let (several, reuse) = reusing
        .parts("SELECT k, sum(v) FROM parted WHERE k IN (1, 4, 8) GROUP BY k")
        .await?;
    assert_eq!((several.len(), reuse), (3, TOOK_AND_KEPT));
    // A filter that some file's rows do not all pass, or another projection, plans its own.
    let (above, reuse) = reusing
        .parts("SELECT k, sum(v) FROM parted WHERE k = 5 AND v > 2500 GROUP BY k")
        .await?;
    assert_eq!((above.len(), reuse), (1, KEPT));
    let (sum, reuse) = reusing
        .parts("SELECT sum(v) FROM parted WHERE k = 6")
        .await?;
    assert_eq!((sum.len(), reuse), (1, KEPT));
    Ok(())
}

#[tokio::test]
async fn a_scan_takes_its_files_as_an_earlier_scan_of_them_read_them() -> Result<()> {
    // Planned from their footers alone, the files are kept in the groups their scan read them
    // in: `parts` compares the rows of a query that takes them with those of one that plans
    // them again, which `lakeserve.reuse.verify` compares them with, and of one that keeps
    // nothing.
    let reusing = files_only().await?;
    let query = "SELECT k, sum(v), count(*) FROM fact GROUP BY k";
    let (first, reuse) = reusing.parts(query).await?;
    assert_eq!((first.len(), reuse), (10, KEPT));
    assert_eq!(reusing.parts(query).await?, (first.clone(), TOOK));
    // A session of other partitions groups the files otherwise.
    reusing.set("datafusion.execution.target_partitions", "3")?;
    assert_eq!(reusing.parts(query).await?, (first, TOOK));
    Ok(())
}
