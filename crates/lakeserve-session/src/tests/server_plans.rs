//! The plans of the TPC-DS and TPC-H queries as a server that runs its queries in its own process
//! plans them, after each of its physical optimizer rules, over tables with the statistics of the
//! benchmarks' tables at scale factor 100 (see [`super::sf100`]).

use std::path::Path;
use std::sync::{Arc, Mutex};

use datafusion::common::Result as DataFusionResult;
use datafusion::config::ConfigOptions;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::functions_aggregate::first_last::first_value_udaf;
use datafusion::physical_optimizer::{PhysicalOptimizerContext, PhysicalOptimizerRule};
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_datasource::source::DataSourceExec;
use datafusion_expr::registry::FunctionRegistry;
use lakeserve_common::config::{AppConfig, SingleDistinctToGroupByMode};
use lakeserve_common_datafusion::options::{AutoDistinctRewrite, SINGLE_DISTINCT_TO_GROUP_BY};
use lakeserve_common_datafusion::scan::ScanBytes;
use lakeserve_common_datafusion::session::parallelism::Parallelism;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_common_datafusion::statistics::SessionRegistry;
use lakeserve_execution::options::default_session_options;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_physical_optimizer::{
    JoinEstimate, JoinReorder, JoinReorderOptions, disagreements, get_physical_optimizers,
    join_shapes, statistics_registry_with_history,
};
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::{plan_replannable, resolve_logical_plan};
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;
use tempfile::TempDir;

use super::tables::{Result, Tables, on_server_stack};
use super::{catalog_manager, memory_catalog, plan_service, sf100};
use crate::formats::create_data_source_registry;
use crate::optimizer::{
    default_analyzer_rules, local_physical_optimizer_rules, optimizer_rules_for,
    server_optimizer_rules, server_partitioning_rules, server_physical_optimizer_rules,
};
use crate::planner::new_query_planner;
use crate::session_factory::{physical_optimizer_options, session_options};

/// The cores of the server whose plans these are, which its plans have as many partitions as.
const CORES: usize = 64;

/// A plan, after the physical optimizer rule of the name.
pub(super) type RulePlan = (String, Arc<dyn ExecutionPlan>);

/// A benchmark whose queries are planned over tables with its statistics at scale factor 100.
#[derive(Debug, Clone, Copy)]
pub(super) enum Suite {
    TpcDs,
    TpcH,
}

impl Suite {
    /// The suite's statements, each with its query's number, and a letter for each statement of a
    /// query of several (14a, 14b), with their aliases quoted as Spark SQL quotes identifiers, as
    /// the benchmarks run them.
    pub(super) fn statements(self) -> Result<Vec<(String, String)>> {
        let mut statements = vec![];
        match self {
            Self::TpcDs => {
                let queries = super::fingerprint::tpcds_queries()?;
                for number in 1..=99 {
                    let text = std::fs::read_to_string(queries.join(format!("{number}.sql")))?;
                    let text = text
                        .lines()
                        .filter(|line| !line.trim_start().starts_with("--"))
                        .collect::<Vec<_>>()
                        .join("\n");
                    let parts = text
                        .split(';')
                        .map(str::trim)
                        .filter(|sql| !sql.is_empty())
                        .collect::<Vec<_>>();
                    for (index, sql) in parts.iter().enumerate() {
                        let name = match parts.len() {
                            1 => number.to_string(),
                            _ => format!("{number}{}", char::from(b'a' + u8::try_from(index)?)),
                        };
                        statements.push((name, spark_identifiers(sql)));
                    }
                }
            }
            Self::TpcH => {
                let queries =
                    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../bench/tpch/queries");
                for number in 1..=22 {
                    let text = std::fs::read_to_string(queries.join(format!("q{number}.sql")))?;
                    let mut sql = text.trim().trim_end_matches(';').to_string();
                    if number == 11 {
                        // The specification's FRACTION is 0.0001 divided by the scale factor.
                        sql = sql.replace("0.0001", "0.0000010000");
                    }
                    statements.push((number.to_string(), sql));
                }
            }
        }
        Ok(statements)
    }

    /// The directory of the suite's approved plans.
    fn directory(self) -> &'static str {
        match self {
            Self::TpcDs => "tpcds",
            Self::TpcH => "tpch",
        }
    }

    fn fixture(self) -> &'static str {
        match self {
            Self::TpcDs => sf100::TPCDS,
            Self::TpcH => sf100::TPCH,
        }
    }
}

/// `sql` with the names it quotes in double quotes, and the aliases it quotes in single quotes
/// after `AS`, quoted in backticks.
fn spark_identifiers(sql: &str) -> String {
    let mut quoted = sql.replace('"', "`").into_bytes();
    let mut position = 0;
    while position + 2 < quoted.len() {
        let starts_word = position == 0
            || !(quoted[position - 1].is_ascii_alphanumeric() || quoted[position - 1] == b'_');
        if starts_word && quoted[position..position + 2].eq_ignore_ascii_case(b"as") {
            let mut open = position + 2;
            while open < quoted.len() && quoted[open].is_ascii_whitespace() {
                open += 1;
            }
            if open > position + 2
                && quoted.get(open) == Some(&b'\'')
                && let Some(length) = quoted[open + 1..].iter().position(|&byte| byte == b'\'')
            {
                let close = open + 1 + length;
                quoted[open] = b'`';
                quoted[close] = b'`';
                position = close + 1;
                continue;
            }
        }
        position += 1;
    }
    // Only ASCII quotes were replaced.
    String::from_utf8_lossy(&quoted).into_owned()
}

/// A session of a server that runs its queries in its own process, over the tables of a suite.
pub(super) struct ServerPlans {
    tables: Tables,
    /// The server's physical optimizer rules, in their order.
    rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    /// The estimates of the joins that the join reorder planned in the last planning.
    estimates: Arc<Mutex<Vec<JoinEstimate>>>,
}

impl ServerPlans {
    /// A session over the tables of `suite`, in a temporary directory.
    pub(super) async fn new(suite: Suite) -> Result<Self> {
        let mut config = AppConfig::load(None)?;
        config.execution.default_parallelism = CORES;
        // The benchmarks run with what queries compute kept for no later query.
        config
            .session
            .insert("lakeserve.reuse.enabled".to_string(), "false".to_string());
        let mut before_filter_pushdown = server_physical_optimizer_rules();
        before_filter_pushdown.extend(local_physical_optimizer_rules());
        let options = physical_optimizer_options(
            &config,
            before_filter_pushdown,
            &server_partitioning_rules(),
            None,
        );
        // The server's join reorder, which also tells the estimates of the joins it plans.
        let estimates = Arc::new(Mutex::new(vec![]));
        let reorder = JoinReorderOptions {
            history: None,
            ..options.join_reorder.clone()
        };
        let rules = get_physical_optimizers(options)
            .into_iter()
            .map(|rule| {
                if rule.name() == "JoinReorder" {
                    Arc::new(
                        JoinReorder::new(reorder.clone()).with_estimates(Arc::clone(&estimates)),
                    )
                } else {
                    rule
                }
            })
            .collect::<Vec<_>>();
        let catalog = memory_catalog()?;
        let pins = Arc::default();
        let tables = Tables {
            session: server_session(
                &config,
                catalog_manager(Arc::clone(&catalog), Arc::clone(&pins))?,
                rules.clone(),
            )?,
            dir: TempDir::new()?,
            catalog,
            pins,
        };
        sf100::create_tables(&tables, suite.fixture()).await?;
        Ok(Self {
            tables,
            rules,
            estimates,
        })
    }

    /// The estimates of the joins that the join reorder planned in the last planning.
    pub(super) fn estimates(&self) -> Result<Vec<JoinEstimate>> {
        let estimates = self.estimates.lock().map_err(|_| "a rule panicked")?;
        Ok(estimates.clone())
    }

    /// The names of the server's physical optimizer rules, in their order.
    pub(super) fn rule_names(&self) -> Vec<&str> {
        self.rules.iter().map(|rule| rule.name()).collect()
    }

    /// Plans `sql` and returns the plan after each physical optimizer rule, with the rule's name.
    ///
    /// `sql` is planned as the server plans a query that it runs: a query that the server plans
    /// again, such as one whose distinct counts it counts one at a time, has the plans of its
    /// last planning, the one the server runs. The server runs the last plan, under a
    /// projection that names its output columns as the query does.
    pub(super) async fn plans_by_rule(&self, sql: &str) -> Result<Vec<RulePlan>> {
        let plans = Arc::new(Mutex::new(vec![]));
        let rules = self
            .rules
            .iter()
            .enumerate()
            .map(|(index, rule)| {
                Arc::new(Recorded {
                    rule: Arc::clone(rule),
                    first: index == 0,
                    plans: Arc::clone(&plans),
                    estimates: Arc::clone(&self.estimates),
                }) as Arc<dyn PhysicalOptimizerRule + Send + Sync>
            })
            .collect();
        let session = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(self.tables.session.state())
                .with_physical_optimizer_rules(rules)
                .build(),
        );
        let plan = from_ast_statement(parse_one_statement(sql)?)?;
        let named = resolve_logical_plan(&session, Arc::new(PlanConfig::default()), plan).await?;
        plan_replannable(&session, named).await?;
        let mut plans = plans.lock().map_err(|_| "a rule panicked")?;
        Ok(std::mem::take(&mut *plans))
    }
}

/// A session as `ServerSessionFactory::create_session_state` creates it for a server of `config`
/// without workers or a history of what its queries read, whose catalogs are those of
/// `catalogs`, with the physical optimizer `rules`.
fn server_session(
    config: &AppConfig,
    catalogs: lakeserve_catalog::manager::CatalogManager,
    rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
) -> Result<SessionContext> {
    let registry = statistics_registry_with_history(None);
    let mut session_config =
        SessionConfig::from(session_options(config, default_session_options())?)
            .with_extension(create_data_source_registry()?)
            .with_extension(Arc::new(catalogs))
            .with_extension(Arc::new(plan_service()))
            .with_extension(Arc::new(IcebergMetadataCache::new(
                &IcebergMetadataCacheOptions::default(),
            )))
            .with_extension(Arc::new(Parallelism::new(
                config.execution.default_parallelism > 0,
            )))
            .with_extension(Arc::new(SessionRegistry(registry.clone())))
            .with_extension(Arc::new(ScanBytes::default()));
    let distinct = (config.optimizer.enable_single_distinct_to_group_by
        == SingleDistinctToGroupByMode::Auto
        && !config.session.contains_key(SINGLE_DISTINCT_TO_GROUP_BY))
    .then(|| Arc::new(AutoDistinctRewrite::new(Deployment::SingleProcess)));
    if let Some(distinct) = &distinct {
        session_config = session_config.with_extension(Arc::clone(distinct));
    }
    let mut optimizer_rules = optimizer_rules_for(distinct);
    optimizer_rules.extend(server_optimizer_rules());
    let state = SessionStateBuilder::new()
        .with_config(session_config)
        .with_runtime_env(Arc::new(RuntimeEnv::default()))
        .with_analyzer_rules(default_analyzer_rules())
        .with_optimizer_rules(optimizer_rules)
        .with_physical_optimizer_rules(rules)
        .with_statistics_registry(registry)
        .with_query_planner(new_query_planner())
        .build();
    let session = SessionContext::new_with_state(state);
    session
        .state_ref()
        .write()
        .register_udaf(first_value_udaf())?;
    Ok(session)
}

/// A physical optimizer rule that keeps each plan it returns in `plans`, with its name. The first
/// rule of a planning starts `plans` again, and the `estimates` of the join reorder.
#[derive(Debug)]
struct Recorded {
    rule: Arc<dyn PhysicalOptimizerRule + Send + Sync>,
    first: bool,
    plans: Arc<Mutex<Vec<RulePlan>>>,
    estimates: Arc<Mutex<Vec<JoinEstimate>>>,
}

impl Recorded {
    fn record(
        &self,
        plan: DataFusionResult<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let plan = plan?;
        if self.first
            && let Ok(mut estimates) = self.estimates.lock()
        {
            estimates.clear();
        }
        if let Ok(mut plans) = self.plans.lock() {
            if self.first {
                plans.clear();
            }
            plans.push((self.rule.name().to_string(), Arc::clone(&plan)));
        }
        Ok(plan)
    }
}

impl PhysicalOptimizerRule for Recorded {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.record(self.rule.optimize(plan, config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.record(self.rule.optimize_with_context(plan, context))
    }

    fn name(&self) -> &str {
        self.rule.name()
    }

    fn schema_check(&self) -> bool {
        self.rule.schema_check()
    }
}

#[test]
fn the_benchmark_queries_plan_on_the_server_stack_over_sf100_statistics() -> Result<()> {
    on_server_stack(check_benchmark_plans)
}

async fn check_benchmark_plans() -> Result<()> {
    let mut changed = vec![];
    for suite in [Suite::TpcDs, Suite::TpcH] {
        let started = std::time::Instant::now();
        let plans = ServerPlans::new(suite).await?;
        let rules = plans.rule_names();
        let statements = suite.statements()?;
        let mut unplanned = vec![];
        let mut approved = ApprovedPlans::of(suite)?;
        for (name, sql) in &statements {
            match plans.plans_by_rule(sql).await {
                Ok(by_rule) => {
                    let names = by_rule.iter().map(|(rule, _)| rule.as_str());
                    assert!(names.eq(rules.iter().copied()), "{name}");
                    if let Some((_, plan)) = by_rule.last() {
                        approved.check(name, plan)?;
                    }
                }
                Err(e) => unplanned.push(format!("{name}: {e}")),
            }
        }
        println!(
            "{suite:?}: {} of {} statements planned in {:?}; not planned: {unplanned:?}",
            statements.len() - unplanned.len(),
            statements.len(),
            started.elapsed(),
        );
        assert!(unplanned.is_empty(), "{unplanned:?}");
        if let Some(message) = approved.finish(&statements)? {
            changed.push(message);
        }
    }
    assert!(changed.is_empty(), "{}", changed.join("\n"));
    Ok(())
}

/// The environment variable that, set, writes the plans of the benchmark statements as their
/// approved plans rather than comparing them, as Spark's `SPARK_GENERATE_GOLDEN_FILES` does.
const APPROVE_PLANS: &str = "LAKESERVE_APPROVE_PLANS";

/// The approved final plans of a suite's statements, one file each, as Spark's
/// `PlanStabilitySuite` and Trino's `BaseCostBasedPlanTest` keep theirs: a change to the optimizer
/// that changes a benchmark plan shows the plans it changes in its diff, so that a fix for one
/// query that changes others is seen where it is reviewed, not when they are next timed.
struct ApprovedPlans {
    dir: std::path::PathBuf,
    approve: bool,
    changed: Vec<String>,
}

impl ApprovedPlans {
    fn of(suite: Suite) -> Result<Self> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/tests/approved_plans")
            .join(suite.directory());
        let approve = std::env::var_os(APPROVE_PLANS).is_some();
        if approve {
            std::fs::create_dir_all(&dir)?;
        }
        Ok(Self {
            dir,
            approve,
            changed: vec![],
        })
    }

    fn file(&self, name: &str) -> std::path::PathBuf {
        self.dir.join(format!("{name}.txt"))
    }

    /// Compares `plan`, the final plan of statement `name`, with its approved plan, or approves it.
    fn check(&mut self, name: &str, plan: &Arc<dyn ExecutionPlan>) -> Result<()> {
        let text = approved_text(plan);
        let file = self.file(name);
        if self.approve {
            std::fs::write(&file, text)?;
        } else if std::fs::read_to_string(&file).ok().as_deref() != Some(text.as_str()) {
            self.changed.push(name.to_string());
        }
        Ok(())
    }

    /// Which plans changed, or approves only the plans of `statements`.
    fn finish(self, statements: &[(String, String)]) -> Result<Option<String>> {
        if self.approve {
            for entry in std::fs::read_dir(&self.dir)? {
                let path = entry?.path();
                let known = path.file_stem().is_some_and(|stem| {
                    statements
                        .iter()
                        .any(|(name, _)| stem == std::ffi::OsStr::new(name))
                });
                if !known {
                    std::fs::remove_file(path)?;
                }
            }
            return Ok(None);
        }
        if self.changed.is_empty() {
            return Ok(None);
        }
        Ok(Some(format!(
            "the plans of {:?} differ from those approved in {}: if the change is intended, \
             approve them with {APPROVE_PLANS}=1 and review their diff",
            self.changed,
            self.dir.display(),
        )))
    }
}

/// The text of a plan as approved: its operators with their details, without what differs from
/// one planning to the next, the files of its scans and the numbers of its generated names.
fn approved_text(plan: &Arc<dyn ExecutionPlan>) -> String {
    let text = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    let mut lines = vec![];
    let mut names = std::collections::HashMap::new();
    for line in text.lines() {
        lines.push(renumbered(&without_file_groups(line), &mut names));
    }
    lines.join("\n") + "\n"
}

/// `line` without the files that a scan reads, which name the test's temporary directory.
fn without_file_groups(line: &str) -> String {
    const START: &str = "file_groups={";
    let Some(start) = line.find(START) else {
        return line.to_string();
    };
    let mut depth = 0;
    let mut end = line.len();
    for (offset, character) in line[start + START.len() - 1..].char_indices() {
        match character {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    end = start + START.len() - 1 + offset + 1;
                    break;
                }
            }
            _ => {}
        }
    }
    let rest = line[end..].strip_prefix(", ").unwrap_or(&line[end..]);
    format!("{}{rest}", &line[..start])
}

/// `line` with each generated name, `#` and a number, numbered by its first appearance in the plan
/// rather than by the planning's count of names, which earlier statements advance.
fn renumbered(line: &str, names: &mut std::collections::HashMap<String, usize>) -> String {
    let mut out = String::with_capacity(line.len());
    let mut characters = line.char_indices().peekable();
    while let Some((index, character)) = characters.next() {
        out.push(character);
        if character != '#' {
            continue;
        }
        let digits = line[index + 1..]
            .chars()
            .take_while(char::is_ascii_digit)
            .count();
        if digits == 0 {
            continue;
        }
        let name = &line[index + 1..index + 1 + digits];
        let next = names.len();
        let number = *names.entry(name.to_string()).or_insert(next);
        out.push_str(&number.to_string());
        for _ in 0..digits {
            characters.next();
        }
    }
    out
}

#[test]
fn scans_estimate_the_rows_of_the_sf100_tables() -> Result<()> {
    on_server_stack(check_scan_rows)
}

async fn check_scan_rows() -> Result<()> {
    let plans = ServerPlans::new(Suite::TpcDs).await?;
    let by_rule = plans
        .plans_by_rule("SELECT ss_item_sk, ss_quantity FROM store_sales")
        .await?;
    let (_, plan) = by_rule.last().ok_or("no rule ran")?;
    let mut scans = vec![];
    datafusion::common::tree_node::TreeNode::apply(plan, |node| {
        if node.downcast_ref::<DataSourceExec>().is_some() {
            scans.push(Arc::clone(node));
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })?;
    let [scan] = scans.as_slice() else {
        return Err(format!("{} scans", scans.len()).into());
    };
    let statistics = StatisticsContext::new().compute_arc(scan, &StatisticsArgs::new())?;
    assert_eq!(
        statistics.num_rows.get_value(),
        Some(&287_997_024),
        "{statistics:?}"
    );
    Ok(())
}

#[test]
fn the_rules_after_the_join_reorder_keep_its_shapes_and_estimates() -> Result<()> {
    let _ = env_logger::builder().is_test(true).try_init();
    on_server_stack(check_join_shapes)
}

/// The rules after the join reorder that may change the shape of a join it decided, each for what
/// the reorder's model leaves out: the dynamic filters of joins above that reduce a build side,
/// where the reorder credits filters to the probe side only.
const RESHAPING_RULES: [&str; 1] = ["PreAggregatedProbeSide"];

/// How many times one estimate of a join may be the other before the reorder and the session are
/// taken to disagree about the join.
const DIVERGENCE: f64 = 10.0;

/// The joins of both suites that the reorder and the session estimate more than [`DIVERGENCE`]
/// apart. The reorder's estimator and the session's statistics are two estimators of joins; a
/// change that widens the gap between them makes the reorder decide by numbers that no later rule
/// sees, and one that narrows it lowers this count.
const DIVERGENT_JOINS: usize = 15;

/// The joins whose build side or mode a rule after the join reorder changes, of every statement of
/// both suites, other than [`RESHAPING_RULES`]: the reorder costs each join in the shape it gives
/// it (see `lakeserve_physical_optimizer::disagreements`). And the joins whose estimates diverge
/// (see [`DIVERGENT_JOINS`]).
async fn check_join_shapes() -> Result<()> {
    let mut found = vec![];
    let mut divergent = vec![];
    for suite in [Suite::TpcDs, Suite::TpcH] {
        let plans = ServerPlans::new(suite).await?;
        for (name, sql) in suite.statements()? {
            log::debug!("{suite:?} {name}");
            let by_rule = plans.plans_by_rule(&sql).await?;
            for estimate in plans.estimates()? {
                if estimate
                    .divergence()
                    .is_some_and(|divergence| divergence > DIVERGENCE)
                {
                    divergent.push(format!("{suite:?} {name}: {estimate:?}"));
                }
            }
            let Some(reorder) = by_rule.iter().position(|(rule, _)| rule == "JoinReorder") else {
                return Err(format!("{name}: no join reorder").into());
            };
            let decided = join_shapes(&by_rule[reorder].1)?;
            let mut reported = vec![];
            for (rule, plan) in &by_rule[reorder + 1..] {
                for disagreement in disagreements(&decided, &join_shapes(plan)?) {
                    if reported.contains(&disagreement.decided) {
                        continue;
                    }
                    reported.push(disagreement.decided.clone());
                    if !RESHAPING_RULES.contains(&rule.as_str()) {
                        found.push(format!("{suite:?} {name} after {rule}: {disagreement:?}"));
                    }
                }
            }
        }
    }
    assert!(found.is_empty(), "{found:#?}");
    assert_eq!(
        divergent.len(),
        DIVERGENT_JOINS,
        "the joins whose estimates diverge changed; if fewer, lower DIVERGENT_JOINS: {divergent:#?}"
    );
    Ok(())
}

/// The final plan of the statement `PLAN_QUERY` names (`6`, `14a`) of `PLAN_SUITE` (`tpcds`, the
/// default, or `tpch`), with the plan after each rule that changes it if `PLAN_RULES` is set.
#[test]
#[ignore = "prints one query's plan for debugging"]
fn print_plan() -> Result<()> {
    let _ = env_logger::builder().is_test(true).try_init();
    on_server_stack(print_one_plan)
}

async fn print_one_plan() -> Result<()> {
    let suite = match std::env::var("PLAN_SUITE").as_deref() {
        Ok("tpch") => Suite::TpcH,
        _ => Suite::TpcDs,
    };
    let query = std::env::var("PLAN_QUERY")?;
    let plans = ServerPlans::new(suite).await?;
    let (_, sql) = suite
        .statements()?
        .into_iter()
        .find(|(name, _)| *name == query)
        .ok_or("no such statement")?;
    let by_rule = plans.plans_by_rule(&sql).await?;
    let text = |plan: &Arc<dyn ExecutionPlan>| {
        datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string()
    };
    if std::env::var("PLAN_RULES").is_ok() {
        let mut previous = String::new();
        for (rule, plan) in &by_rule {
            let current = text(plan);
            if current != previous {
                println!("== after {rule}\n{current}");
            }
            previous = current;
        }
    } else if let Some((_, plan)) = by_rule.last() {
        println!("{}", text(plan));
    }
    Ok(())
}
