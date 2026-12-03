//! The functions that plans call and that say they return the same values for the same
//! arguments: a session that reuses results keeps the rows of a plan that calls no other.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::SessionStateDefaults;
use datafusion::logical_expr::{Expr, LogicalPlan, Volatility, WindowFunctionDefinition};
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_plan::resolver::plan::NamedPlan;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;

use super::tables::{Result, Tables, rows_of};

/// The functions that were read for what their values depend on, a kind and a name to a line.
const REVIEWED: &str = include_str!("reviewed_functions.txt");

/// Calls of the scalar functions that plans can name and that a session does not list, which
/// have no examples of their own.
const UNLISTED: [(&str, &str); 18] = [
    (
        "approx_top_k_estimate",
        "SELECT approx_top_k_estimate(approx_top_k_accumulate(v)) FROM VALUES (1), (2) AS t(v)",
    ),
    ("add_days", "SELECT add_days(DATE '2024-01-01', 1)"),
    ("add_years", "SELECT add_years(DATE '2024-01-01', 1)"),
    ("array_concat", "SELECT array_concat(array(1), array(2))"),
    (
        "array_contains_all",
        "SELECT array_contains_all(array(1, 2), array(1))",
    ),
    ("bitwise_not", "SELECT bitwise_not(1)"),
    ("deep_size", "SELECT deep_size(array(1))"),
    ("random_poisson", "SELECT random_poisson(1.0D)"),
    ("sum", "SELECT sum(v) FROM VALUES (1L), (2L) AS t(v)"),
    ("strpos", "SELECT strpos('abc', 'b')"),
    (
        "timestamp_add",
        "SELECT timestamp_add('HOUR', 1, TIMESTAMP '2024-01-01 00:00:00')",
    ),
    (
        "timestamp_diff",
        "SELECT timestamp_diff('HOUR', TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-02 00:00:00')",
    ),
    (
        "timestampadd",
        "SELECT timestampadd(HOUR, 1, TIMESTAMP '2024-01-01 00:00:00')",
    ),
    (
        "timestampdiff",
        "SELECT timestampdiff(HOUR, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-02 00:00:00')",
    ),
    (
        "try_aes_encrypt",
        "SELECT try_aes_encrypt('Spark', '0000111122223333')",
    ),
    ("try_to_date", "SELECT try_to_date('2024-01-01')"),
    ("variant_to_json", "SELECT variant_to_json(parse_json('1'))"),
    ("years", "SELECT years(DATE '2024-01-01')"),
];

/// What to do about a function that the list does not name.
const UNREVIEWED: &str = "\
are not in crates/lakeserve-session/src/tests/reviewed_functions.txt.

A function that says it is immutable gives its plan a fingerprint, and a session that reuses \
results returns the rows kept of that plan to every later query of it, in any session. Before \
adding a name, read the function and what it calls, and check that its values follow from its \
arguments, from the fields of its struct that its Hash and Eq cover, and from the options of the \
session alone. It must read no random number and draw no nonce, IV, salt or UUID; no clock; no \
environment variable, host name, process id or file; no static, thread-local or other state \
that outlives a call; none of datafusion.execution.batch_size and \
datafusion.execution.target_partitions, which a fingerprint leaves out. A function that reads \
any of these is Volatility::Volatile, or Stable if its value is one for a whole query, and has \
no place in the list.

An 'unplanned' name is one that no statement here plans a call of, so that nothing is known of \
its function: add a call of it to its examples or to UNLISTED rather than its name to the list.";

/// Notes the functions that \`plan\` calls and that say they are immutable.
fn immutable_of(plan: &LogicalPlan, found: &mut BTreeSet<String>) -> Result<()> {
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                let (kind, name, volatility) = match expr {
                    Expr::ScalarFunction(call) => {
                        let function = &call.func;
                        ("scalar", function.name(), function.signature().volatility)
                    }
                    Expr::HigherOrderFunction(call) => {
                        let function = &call.func;
                        ("lambda", function.name(), function.signature().volatility)
                    }
                    Expr::AggregateFunction(call) => {
                        let function = &call.func;
                        (
                            "aggregate",
                            function.name(),
                            function.signature().volatility,
                        )
                    }
                    Expr::WindowFunction(call) => match &call.fun {
                        WindowFunctionDefinition::AggregateUDF(function) => (
                            "aggregate",
                            function.name(),
                            function.signature().volatility,
                        ),
                        WindowFunctionDefinition::WindowUDF(function) => {
                            ("window", function.name(), function.signature().volatility)
                        }
                    },
                    _ => return Ok(TreeNodeRecursion::Continue),
                };
                note(kind, name, volatility, found);
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(())
}

fn note(kind: &str, name: &str, volatility: Volatility, found: &mut BTreeSet<String>) {
    if volatility == Volatility::Immutable {
        found.insert(format!("{kind} {name}"));
    }
}

/// Plans \`statement\` and notes the immutable functions that its plan calls, before the
/// optimizer and after it: the optimizer computes the calls of constants, and adds calls of its
/// own.
async fn plan(tables: &Tables, statement: &str, found: &mut BTreeSet<String>) -> Result<()> {
    let resolver = PlanResolver::new(&tables.session, Arc::new(PlanConfig::default()));
    let plan = from_ast_statement(parse_one_statement(statement)?)?;
    let NamedPlan { plan, .. } = resolver.resolve_named_plan(plan).await?;
    immutable_of(&plan, found)?;
    immutable_of(&tables.session.state().optimize(&plan)?, found)
}

/// The statements that the description of function \`name\` gives as examples.
async fn examples(tables: &Tables, name: &str) -> Result<Vec<String>> {
    let described = format!("DESCRIBE FUNCTION EXTENDED `{name}`");
    let description = rows_of(&tables.sql(&described).await?)?.join("\n");
    let mut statements = vec![];
    let mut statement: Option<String> = None;
    for line in description.lines().map(str::trim) {
        // A statement starts at a prompt, and goes on to the line that ends it.
        if let Some(start) = line.strip_prefix("> ") {
            statement = Some(start.to_string());
        } else if let Some(statement) = &mut statement {
            statement.push(' ');
            statement.push_str(line);
        }
        if let Some(ended) = statement.take_if(|statement| statement.ends_with(';')) {
            statements.push(ended.trim_end_matches(';').to_string());
        }
    }
    Ok(statements)
}

/// A server registers no function by name: a plan gets its functions from the tables of Spark's
/// names in \`lakeserve-plan\`, which make them of the arguments of each call, and those from
/// DataFusion's own. Neither can be listed as functions, so this plans a call of every name.
/// It sees the function that the arguments of its statements choose, and no other of the name.
#[tokio::test]
async fn the_immutable_functions_that_plans_call_are_those_reviewed() -> Result<()> {
    let tables = Tables::new()?;
    let mut found = BTreeSet::new();
    for function in SessionStateDefaults::default_scalar_functions() {
        let volatility = function.signature().volatility;
        note("scalar", function.name(), volatility, &mut found);
    }
    for function in SessionStateDefaults::default_higher_order_functions() {
        let volatility = function.signature().volatility;
        note("lambda", function.name(), volatility, &mut found);
    }
    for function in SessionStateDefaults::default_aggregate_functions() {
        let volatility = function.signature().volatility;
        note("aggregate", function.name(), volatility, &mut found);
    }
    for function in SessionStateDefaults::default_window_functions() {
        let volatility = function.signature().volatility;
        note("window", function.name(), volatility, &mut found);
    }

    let mut statements = BTreeMap::<String, Vec<String>>::new();
    for name in rows_of(&tables.sql("SHOW FUNCTIONS").await?)? {
        let examples = examples(&tables, &name).await?;
        statements.insert(name, examples);
    }
    for name in lakeserve_plan::function::BUILT_IN_SCALAR_FUNCTIONS.keys() {
        statements.entry(name.to_string()).or_default();
    }
    for kind in ["bigint", "double", "float"] {
        let sketch = format!("kll_sketch_agg_{kind}(CAST(v AS {kind}))");
        for (operation, args) in [
            ("get_n", sketch.clone()),
            ("to_string", sketch.clone()),
            ("get_rank", format!("{sketch}, CAST(1 AS {kind})")),
            ("get_quantile", format!("{sketch}, 0.5D")),
            ("merge", format!("{sketch}, {sketch}")),
        ] {
            let name = format!("kll_sketch_{operation}_{kind}");
            let query = format!("SELECT {name}({args}) FROM VALUES (1), (2) AS t(v)");
            statements.entry(name).or_default().push(query);
        }
    }
    for (name, statement) in UNLISTED {
        let of_name = statements.get_mut(name).ok_or(name)?;
        of_name.push(statement.to_string());
    }
    for (name, statements) in &statements {
        let mut planned = false;
        for statement in statements {
            planned |= plan(&tables, statement, &mut found).await.is_ok();
        }
        if !planned {
            found.insert(format!("unplanned {name}"));
        }
    }

    let reviewed = REVIEWED
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_string)
        .collect::<BTreeSet<_>>();
    let unreviewed = found.difference(&reviewed).cloned().collect::<Vec<_>>();
    assert!(
        unreviewed.is_empty(),
        "these functions:\n\n{}\n\n{UNREVIEWED}",
        unreviewed.join("\n")
    );
    let gone = reviewed.difference(&found).cloned().collect::<Vec<_>>();
    assert!(
        gone.is_empty(),
        "reviewed_functions.txt names what no plan here calls any more, or what is no more \
         immutable: remove\n\n{}",
        gone.join("\n")
    );
    Ok(())
}

/// Spark takes encryption for deterministic, and so accepts it where it refuses a function that
/// is not, though each call of it draws a vector.
#[tokio::test]
async fn an_aggregate_query_takes_encryption_and_refuses_a_random_number() -> Result<()> {
    let tables = Tables::new()?;
    let counts = |function: &str| {
        format!(
            "SELECT k, count(DISTINCT {function}) FROM VALUES (1, 'a'), (1, 'a'), (2, 'b') AS t(k, v) \
             GROUP BY k ORDER BY k"
        )
    };
    for encrypt in ["aes_encrypt", "try_aes_encrypt"] {
        let query = counts(&format!("{encrypt}(v, '0000111122223333')"));
        // The two encryptions of one value are two values.
        assert_eq!(rows_of(&tables.sql(&query).await?)?, ["1|2", "2|1"]);
    }
    let Err(error) = tables.sql(&counts("rand()")).await else {
        return Err("an aggregate query took rand()".into());
    };
    assert!(
        error.to_string().contains("Non-deterministic expression"),
        "{error}"
    );
    Ok(())
}

/// Spark's functions that Lakeserve does not implement are neither listed nor described, and a
/// call of one fails as not supported; a name that Spark does not have is an unknown function.
#[tokio::test]
async fn unsupported_spark_functions_are_not_listed_and_their_calls_fail() -> Result<()> {
    let tables = Tables::new()?;
    let listed = rows_of(&tables.sql("SHOW FUNCTIONS").await?)?;
    // `CAST(expr AS type)` is syntax that Spark lists as a function.
    assert!(listed.iter().any(|name| name == "cast"));
    for name in ["measure", "reflect", "session_window", "st_srid", "to_avro"] {
        assert!(!listed.iter().any(|listed| listed == name), "{name}");
        let described = format!("DESCRIBE FUNCTION {name}");
        assert!(tables.sql(&described).await.is_err(), "{described}");
    }
    for (sql, name) in [
        ("SELECT reflect('java.util.UUID', 'randomUUID')", "reflect"),
        ("SELECT measure(v) FROM VALUES (1) AS t(v)", "measure"),
        (
            "SELECT measure(v) OVER () FROM VALUES (1) AS t(v)",
            "measure",
        ),
        ("SELECT st_srid(NULL)", "st_srid"),
        ("SELECT TO_AVRO(1)", "to_avro"),
    ] {
        let error = tables
            .sql(sql)
            .await
            .err()
            .ok_or_else(|| format!("{sql} succeeded"))?;
        assert!(
            error
                .to_string()
                .contains(&format!("not supported: function `{name}`")),
            "{sql}: {error}"
        );
    }
    let sql = "SELECT no_such_function(1)";
    let error = tables
        .sql(sql)
        .await
        .err()
        .ok_or_else(|| format!("{sql} succeeded"))?;
    assert!(
        error
            .to_string()
            .contains("unknown function: no_such_function"),
        "{sql}: {error}"
    );
    Ok(())
}
