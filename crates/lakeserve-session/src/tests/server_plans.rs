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
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext, displayable};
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
use lakeserve_plan::{
    KeptPlans, plan_replannable, plan_statement, resolve_logical_plan, statement_plan,
};
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;
use tempfile::TempDir;

use super::plan_approval::ApprovedPlans;
use super::tables::{Result, Tables, on_server_stack};
use super::{catalog_manager, memory_catalog, plan_service, sf100};
use crate::formats::create_data_source_registry;
use crate::optimizer::{
    default_analyzer_rules, default_optimizer_rules, local_physical_optimizer_rules,
    optimizer_rules_for, server_optimizer_rules, server_partitioning_rules,
    server_physical_optimizer_rules,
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
    pub(super) fn directory(self) -> &'static str {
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
    let mut optimizer_rules = optimizer_rules_for(&default_optimizer_rules(), distinct);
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

/// How many times one estimate of a join may be the other: the reorder estimates each join it
/// plans with the session's estimate of joins, from the statistics of the plans it joins (see
/// `CardinalityEstimator::join`), and only rounding may set the two apart. A change to what the
/// estimate reads that the reorder does not carry for its joins splits them.
const DIVERGENCE: f64 = 1.001;

/// The joins whose build side or mode a rule after the join reorder changes, of every statement of
/// both suites, other than [`RESHAPING_RULES`]: the reorder costs each join in the shape it gives
/// it (see `lakeserve_physical_optimizer::disagreements`). And the joins whose estimates the
/// reorder and the session disagree on (see [`DIVERGENCE`]).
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
    assert!(divergent.is_empty(), "{divergent:#?}");
    Ok(())
}

/// The most pairs of rows that a join of the benchmarks' plans may match on its keys for each row
/// that its filter keeps, if it matches at least [`MANY_PAIRS`].
const PAIRS_PER_ROW: f64 = 10.0;

/// The pairs of rows whose matching takes time that matters at the scale of the plans.
const MANY_PAIRS: f64 = 1e6;

#[test]
fn no_benchmark_join_matches_many_more_pairs_than_it_keeps() -> Result<()> {
    on_server_stack(check_matched_pairs)
}

/// The joins whose filters drop nearly all of the many pairs their keys match, of every statement
/// of both suites. An approved plan shows a join order, not what it costs: q72 was approved with a
/// join of its sales to every week's inventory of their items, whose filter dropped 19 of 20.
async fn check_matched_pairs() -> Result<()> {
    let mut found = vec![];
    for suite in [Suite::TpcDs, Suite::TpcH] {
        let plans = ServerPlans::new(suite).await?;
        for (name, sql) in suite.statements()? {
            plans.plans_by_rule(&sql).await?;
            for estimate in plans.estimates()? {
                let pairs = estimate.pairs_per_row();
                if estimate.pairs >= MANY_PAIRS && pairs > PAIRS_PER_ROW {
                    found.push(format!("{suite:?} {name}: {pairs:.1}: {estimate:?}"));
                }
            }
        }
    }
    assert!(found.is_empty(), "{found:#?}");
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

/// `sql` with other constants: years, and numbers of three or more that something is compared with,
/// are `by` less.
fn with_other_constants(sql: &str, by: i64) -> Result<String> {
    let patterns = [
        r"(?i)((?:[=<>]|\bbetween|\band|\bin\s*\()\s*)(\d+)\b(\s*(?:[,)+]|\band\b|\bor\b|\bgroup\b|$))",
        r"(')(\d{4})(-\d\d-\d\d')",
    ];
    let mut sql = sql.to_string();
    for pattern in patterns {
        let less = |found: &regex::Captures<'_>| {
            let number = found[2].parse::<i64>().unwrap_or_default();
            let number = if number > 2 { number - by } else { number };
            format!("{}{number}{}", &found[1], &found[3])
        };
        sql = regex::Regex::new(pattern)?
            .replace_all(&sql, less)
            .into_owned();
    }
    Ok(sql)
}

/// The queries of the benchmarks run with other constants each time, as their specifications have
/// them drawn. The template that the first two make gives the third the plan that it is given by
/// a server that keeps none.
#[test]
fn queries_with_other_constants_take_the_plans_they_would_be_given() -> Result<()> {
    on_server_stack(check_templates)
}

async fn check_templates() -> Result<()> {
    for (suite, least) in [(Suite::TpcDs, 70), (Suite::TpcH, 14)] {
        let plans = ServerPlans::new(suite).await?;
        let with = |kept: Option<Arc<KeptPlans>>| {
            let mut state = plans.tables.session.state();
            if let Some(kept) = kept {
                state.config_mut().set_extension(kept);
            }
            SessionContext::new_with_state(state)
        };
        let (mut shared, mut apart, mut other) = (0, vec![], vec![]);
        for (name, sql) in &suite.statements()? {
            let kept = Arc::<KeptPlans>::default();
            let plan = async |session: &SessionContext, by: i64| -> Result<String> {
                let sql = with_other_constants(sql, by)?;
                let plan = from_ast_statement(parse_one_statement(&sql)?)?;
                let plan = statement_plan(session, Arc::default(), plan).await?;
                let (plan, ..) = plan_statement(session, plan).await?;
                Ok(displayable(plan.as_ref()).indent(true).to_string())
            };
            for by in 0..2 {
                plan(&with(Some(Arc::clone(&kept))), by).await?;
            }
            let found = plan(&with(Some(Arc::clone(&kept))), 2).await?;
            if kept.templates_filled() == 0 {
                apart.push(name.clone());
                continue;
            }
            shared += 1;
            let expected = plan(&with(None), 2).await?;
            // A scan has its filters in the order in which the rules found them.
            let line = |line: &str| match line.split_once(", predicate=") {
                Some((scan, _)) => scan.to_string(),
                None => line.to_string(),
            };
            let lines = (found.lines().map(line).zip(expected.lines().map(line)))
                .find(|(found, expected)| found != expected);
            if lines.is_some() || found.lines().count() != expected.lines().count() {
                other.push(format!("{name}: {lines:#?}"));
            }
        }
        println!(
            "{suite:?}: {shared} share, apart {apart:?}, other {}",
            other.join("\n")
        );
        assert!(shared >= least, "{suite:?}: {shared}, not {apart:?}");
        assert!(other.is_empty(), "{suite:?}:\n{}", other.join("\n"));
    }
    Ok(())
}
