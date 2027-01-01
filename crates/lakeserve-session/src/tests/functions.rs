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
const UNLISTED: [(&str, &str); 26] = [
    (
        "array_binary_search",
        "SELECT array_binary_search(array(1.0D, 2.0D), 2.0D)",
    ),
    ("distributed_id", "SELECT distributed_id()"),
    (
        "distributed_sequence_id",
        "SELECT distributed_sequence_id(true)",
    ),
    (
        "timestamp_ntz_to_long",
        "SELECT timestamp_ntz_to_long(TIMESTAMP_NTZ'2024-01-01 00:00:00')",
    ),
    (
        "array",
        "SELECT array(a, b)[a] FROM VALUES (1, 2) AS t(a, b)",
    ),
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
    ("has_token", "SELECT has_token('paid-in-full', 'paid')"),
    ("has_phrase", "SELECT has_phrase('paid-in-full', 'paid in')"),
    (
        "has_token_prefix",
        "SELECT has_token_prefix('paid-in-full', 'pa')",
    ),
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
pub(super) async fn examples(tables: &Tables, name: &str) -> Result<Vec<String>> {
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

#[tokio::test]
async fn has_token_on_an_unindexed_relation() -> Result<()> {
    let tables = Tables::new()?;
    let query = "SELECT id, has_token(message, 'paid'), has_token(message, word) FROM VALUES \
                 (1, 'paid-in-full', 'full'), (2, 'unpaid', 'paid'), (3, 'Paid', 'Paid') \
                 AS t(id, message, word) ORDER BY id";
    assert_eq!(
        rows_of(&tables.sql(query).await?)?,
        ["1|true|true", "2|false|false", "3|false|true"]
    );
    let query = "SELECT has_token(NULL, 'paid') IS NULL AS null_message, \
                 has_token('paid', NULL) IS NULL AS null_word";
    assert_eq!(rows_of(&tables.sql(query).await?)?, ["true|true"]);
    let query = "SELECT id, has_token_prefix(message, 'pa'), has_token_prefix(message, word) FROM VALUES \
                 (1, 'fully-paid', 'full'), (2, 'unpaid', 'pa'), (3, 'Paid', 'Pa'), \
                 (4, 'α_猫咪', '猫'), (5, 'ab cd', 'ab c'), (6, 'ok', '') \
                 AS t(id, message, word) ORDER BY id";
    assert_eq!(
        rows_of(&tables.sql(query).await?)?,
        [
            "1|true|true",
            "2|false|false",
            "3|false|true",
            "4|false|true",
            "5|false|false",
            "6|false|false",
        ]
    );
    let query = "SELECT has_token_prefix(NULL, 'pa') IS NULL AS null_message, \
                 has_token_prefix('paid', NULL) IS NULL AS null_word";
    assert_eq!(rows_of(&tables.sql(query).await?)?, ["true|true"]);
    let query = "SELECT has_phrase(NULL, 'a b') IS NULL AS no_text, \
                 has_phrase('a b', NULL) IS NULL AS no_phrase, \
                 has_phrase('abc_abc/abc-猫', 'abc abc 猫') AS repeated";
    assert_eq!(rows_of(&tables.sql(query).await?)?, ["true|true|true"]);
    let query = "SELECT id, has_phrase(msg, phrase) FROM VALUES \
                 (1, 'unpaid-in-full', 'paid in'), (2, 'a b c', 'a c'), \
                 (3, 'red/猫', 'red 猫'), (4, 'abc', '___') AS t(id, msg, phrase) ORDER BY id";
    assert_eq!(
        rows_of(&tables.sql(query).await?)?,
        ["1|false", "2|false", "3|true", "4|false"]
    );
    Ok(())
}

fn indexed_tables() -> Result<Tables> {
    let tables = Tables::new()?;
    tables.set_text_indexes(true);
    Ok(tables)
}

#[tokio::test]
async fn disabling_text_indexes_preserves_definitions_and_reads_mixed_files() -> Result<()> {
    let tables = Tables::new()?;
    tables.set_text_indexes(false);
    tables
        .create("logs", "id INT, message STRING", "iceberg")
        .await?;
    let location = tables.dir.path().join("other");
    let plain = format!(
        "CREATE TABLE other (message STRING) USING iceberg LOCATION '{}' \
        TBLPROPERTIES ('lakeserve.indexes.words' = 'message')",
        location.display()
    );
    let ctas = format!(
        "CREATE TABLE other USING iceberg LOCATION '{}' \
        TBLPROPERTIES ('lakeserve.indexes.words' = 'message') AS SELECT 'disk' AS message",
        location.display()
    );
    let create = "CREATE INDEX words ON logs USING text (message)";
    for sql in [
        plain.as_str(),
        ctas.as_str(),
        create,
        "CREATE INDEX IF NOT EXISTS words ON logs USING text (message)",
        "ALTER TABLE logs SET TBLPROPERTIES ('lakeserve.indexes.words' = 'message')",
        "ALTER TABLE logs SET TBLPROPERTIES ('lakeserve.index.text.column' = 'message')",
        "ALTER TABLE logs SET TBLPROPERTIES ('lakeserve.index.inverted.column' = 'id')",
        "ALTER TABLE logs SET TBLPROPERTIES ('lakeserve.index.equality.column' = 'message')",
    ] {
        let Err(error) = tables.sql(sql).await else {
            return Err(format!("{sql} succeeded with text indexes off").into());
        };
        assert!(
            error.to_string().contains("iceberg.text_indexes = true"),
            "{error}"
        );
    }
    assert!(rows_of(&tables.sql("SHOW INDEXES FROM logs").await?)?.is_empty());
    let dir = tables.dir.path().join("logs").join("data");
    let companions = || -> Result<usize> {
        let files = std::fs::read_dir(&dir)?.collect::<std::io::Result<Vec<_>>>()?;
        Ok(files
            .iter()
            .filter(|f| f.path().extension().is_some_and(|s| s == "puffin"))
            .count())
    };

    tables.set_text_indexes(true);
    tables.sql(create).await?;
    tables
        .sql("INSERT INTO logs VALUES (1, 'disk full'), (2, 'ok')")
        .await?;
    assert_eq!(companions()?, 1);

    tables.set_text_indexes(false);
    tables
        .sql("INSERT INTO logs VALUES (3, 'disk error')")
        .await?;
    assert_eq!(companions()?, 1);
    assert_eq!(
        rows_of(&tables.sql("SHOW INDEXES FROM logs").await?)?,
        ["words|text|message"]
    );
    let sql = "SELECT id FROM logs WHERE has_token(message, 'disk') ORDER BY id";
    let plan = tables
        .dataframe(sql, PlanConfig::default())
        .await?
        .create_physical_plan()
        .await?;
    let rows =
        datafusion::physical_plan::collect(Arc::clone(&plan), tables.session.task_ctx()).await?;
    assert_eq!(rows_of(&rows)?, ["1", "3"]);
    plan.apply(|node| {
        if let Some(metrics) = node.metrics() {
            assert!(
                metrics
                    .sum_by_name("equality_index_candidate_rows")
                    .is_none()
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    tables.set_text_indexes(true);
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["1", "3"]);
    tables.sql("INSERT INTO logs VALUES (4, 'disk')").await?;
    assert_eq!(companions()?, 2);
    tables.set_text_indexes(false);
    tables.sql("DROP INDEX words ON logs").await?;
    assert!(rows_of(&tables.sql("SHOW INDEXES FROM logs").await?)?.is_empty());
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["1", "3", "4"]);
    Ok(())
}

#[tokio::test]
async fn inverted_index_signed_keys_preserve_duplicate_rows_and_nulls() -> Result<()> {
    let tables = indexed_tables()?;
    tables
        .create("orders", "id INT, customer_id BIGINT", "iceberg")
        .await?;
    tables
        .sql("CREATE INDEX by_customer ON orders USING text (customer_id)")
        .await?;
    tables.sql("INSERT INTO orders VALUES (1, -42), (2, NULL), (3, 42), (4, -42), (5, 9223372036854775807)").await?;
    let plan = tables
        .dataframe(
            "SELECT id FROM orders WHERE customer_id = -42 ORDER BY id",
            PlanConfig::default(),
        )
        .await?
        .create_physical_plan()
        .await?;
    let rows =
        datafusion::physical_plan::collect(Arc::clone(&plan), tables.session.task_ctx()).await?;
    assert_eq!(rows_of(&rows)?, ["1", "4"]);
    let mut candidates = 0;
    plan.apply(|node| {
        if let Some(metrics) = node.metrics()
            && let Some(count) = metrics.sum_by_name("equality_index_candidate_rows")
        {
            candidates += count.as_usize();
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(candidates, 2);
    let query = "SELECT id FROM orders WHERE customer_id = 9223372036854775807";
    assert_eq!(rows_of(&tables.sql(query).await?)?, ["5"]);
    let query = "SELECT id FROM orders WHERE customer_id IS NULL";
    assert_eq!(rows_of(&tables.sql(query).await?)?, ["2"]);
    Ok(())
}

#[tokio::test]
async fn has_token_uses_iceberg_text_index_and_keeps_residual_filters() -> Result<()> {
    let tables = indexed_tables()?;
    tables
        .create("t", "id INT, message STRING", "iceberg")
        .await?;
    tables
        .sql("CREATE INDEX words ON t USING text (message)")
        .await?;
    tables
        .sql(
            "INSERT INTO t VALUES (1, 'unpaid'), (2, 'paid twice paid'), \
              (3, NULL), (4, 'paid-in-full'), (5, 'Paid')",
        )
        .await?;

    // Two distinct physical rows contain the token. The ordinary SQL predicate
    // must still discard the first one, and a full scan would have no candidates metric.
    let plan = tables
        .dataframe(
            "SELECT id FROM t WHERE has_token(message, 'paid') AND id % 3 = 1",
            PlanConfig::default(),
        )
        .await?
        .create_physical_plan()
        .await?;
    let rows =
        datafusion::physical_plan::collect(Arc::clone(&plan), tables.session.task_ctx()).await?;
    assert_eq!(rows_of(&rows)?, ["4"]);
    let mut candidates = 0;
    plan.apply(|node| {
        if let Some(metrics) = node.metrics()
            && let Some(count) = metrics.sum_by_name("equality_index_candidate_rows")
        {
            candidates += count.as_usize();
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(candidates, 2);

    // The other branch of OR must be able to return a row outside the postings.
    let query = "SELECT id FROM t WHERE has_token(message, 'paid') OR id = 1 ORDER BY id";
    assert_eq!(rows_of(&tables.sql(query).await?)?, ["1", "2", "4"]);
    Ok(())
}

#[tokio::test]
async fn literal_patterns_on_text_indexes_match_sql_and_preserve_fallbacks() -> Result<()> {
    let tables = indexed_tables()?;
    tables
        .create("events", "id INT, msg STRING, tag STRING", "iceberg")
        .await?;
    tables
        .sql("CREATE INDEX terms ON events USING text (msg)")
        .await?;
    tables
        .sql("CREATE INDEX labels ON events USING text (tag)")
        .await?;
    tables
        .sql(
            "INSERT INTO events VALUES (1,'router routed','end'),(2,'route-route','route'),\
        (3,'δroute猫','end'),(4,'xroute','end'),(5,'pack.age','route'),\
        (6,NULL,'route'),(7,'',''),(8,'route','end')",
        )
        .await?;
    // Verify the prefilter and the regex collapse to one exact, ordered
    // row selection. Applying only the substring would also include 1 and 4.
    let query = "SELECT id FROM events WHERE instr(msg, 'route') > 0 AND msg RLIKE '(^|[^a-z])route([^a-z]|$)' ORDER BY id";
    let plan = tables
        .dataframe(query, PlanConfig::default())
        .await?
        .create_physical_plan()
        .await?;
    let rows =
        datafusion::physical_plan::collect(Arc::clone(&plan), tables.session.task_ctx()).await?;
    assert_eq!(rows_of(&rows)?, ["2", "3", "8"]);
    let mut candidates = 0;
    plan.apply(|node| {
        if let Some(metrics) = node.metrics()
            && let Some(count) = metrics.sum_by_name("equality_index_candidate_rows")
        {
            candidates += count.as_usize();
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(candidates, 3);
    for (condition, ids) in [
        ("msg LIKE '%route%'", vec!["1", "2", "3", "4", "8"]),
        ("contains(msg,'rout')", vec!["1", "2", "3", "4", "8"]),
        (
            "instr(msg,'route') > 0 AND msg RLIKE '(^|[^a-z])route([^a-z]|$)'",
            vec!["2", "3", "8"],
        ),
        (
            "msg RLIKE 'route([^a-z]|$)' AND 0 < instr(msg,'out')",
            vec!["2", "3", "4", "8"],
        ),
        ("contains(msg,'rout') AND contains(msg,'ted')", vec!["1"]),
        ("msg LIKE '%route%' AND tag LIKE '%route%'", vec!["2"]),
        (
            "msg LIKE '%route%' OR id = 6",
            vec!["1", "2", "3", "4", "6", "8"],
        ),
        ("NOT contains(msg,'rout')", vec!["5", "7"]),
        ("msg LIKE '%ck_a%'", vec!["5"]),
        ("msg RLIKE '^route$'", vec!["8"]),
        ("msg RLIKE 'pack.age'", vec!["5"]),
    ] {
        let sql = format!("SELECT id FROM events WHERE {condition} ORDER BY id");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, ids, "{condition}");
        let count = format!("SELECT count(*) FROM events WHERE {condition}");
        assert_eq!(
            rows_of(&tables.sql(&count).await?)?,
            [ids.len().to_string()],
            "{condition}"
        );
    }
    tables
        .sql("INSERT INTO events VALUES (9, 'preroute', NULL)")
        .await?;
    tables.sql("DELETE FROM events WHERE id = 3").await?;
    let sql = "SELECT id FROM events WHERE msg LIKE '%route%' ORDER BY id";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["1", "2", "4", "8", "9"]);
    Ok(())
}

#[tokio::test]
async fn create_index_requires_a_supported_type_even_if_the_index_exists() -> Result<()> {
    let tables = indexed_tables()?;
    tables
        .create("tickets", "message STRING", "iceberg")
        .await?;

    for guard in ["", "IF NOT EXISTS "] {
        let prefix = format!("CREATE INDEX {guard}words ON tickets");
        for (clause, reason) in [
            ("", "requires an index type"),
            (" USING", "requires an index type"),
            (" USING btree", "Unknown index type 'btree'"),
            (" USING fingerprint", "Unknown index type 'fingerprint'"),
        ] {
            let sql = format!("{prefix}{clause} (message)");
            let Err(error) = tables.sql(&sql).await else {
                return Err(format!("{sql} succeeded").into());
            };
            let message = error.to_string();
            assert!(message.contains(reason), "{message}");
            assert!(message.contains("Only text is supported"), "{message}");
            assert!(
                message.contains(&format!("{prefix} USING text (message)")),
                "{message}"
            );
        }
        // The failed statements must leave the name available on the first pass.
        tables
            .sql(&format!("{prefix} USING TeXt (message)"))
            .await?;
    }
    tables.sql("DROP INDEX words ON tickets").await?;
    Ok(())
}

#[tokio::test]
async fn text_index_ddl_is_table_local_and_never_changes_exact_equality() -> Result<()> {
    let tables = indexed_tables()?;
    tables
        .create(
            "logs",
            "n INT, trace STRING, message STRING, cost DOUBLE",
            "iceberg",
        )
        .await?;
    tables.create("flat", "message STRING", "parquet").await?;
    for sql in [
        "CREATE INDEX trace_key ON logs USING text (trace)",
        "CREATE INDEX words ON logs USING text (message)",
        "CREATE INDEX IF NOT EXISTS words ON logs USING text (trace)",
        "DROP INDEX IF EXISTS missing ON logs",
    ] {
        tables.sql(sql).await?;
    }
    for sql in [
        "CREATE INDEX words ON logs USING text (n)",
        "CREATE INDEX other ON logs USING text (message)",
        "CREATE INDEX bad ON flat USING text (message)",
        "CREATE INDEX bad ON logs USING text (missing)",
        "CREATE INDEX bad ON logs USING text (cost)",
        "CREATE INDEX bad ON logs USING text (n, message)",
        "CREATE INDEX bad ON logs USING text (n) OPTIONS ('tokenizer' = 'raw')",
        "CREATE INDEX bad ON logs USING text (n OPTIONS ('key' = 'value'))",
        "DROP INDEX missing ON logs",
    ] {
        assert!(tables.sql(sql).await.is_err(), "{sql}");
    }
    tables
        .sql("CREATE INDEX by_id ON logs USING text (n)")
        .await?;
    assert_eq!(
        rows_of(&tables.sql("SHOW INDEXES FROM logs").await?)?,
        ["by_id|text|n", "trace_key|text|trace", "words|text|message"]
    );
    assert!(rows_of(&tables.sql("SHOW INDEXES FROM flat").await?)?.is_empty());
    tables
        .sql(
            "INSERT INTO logs VALUES (1, 'abc', 'timeout', 1.5), \
        (2, 'abc', 'timeout timeout', 1.5), (3, 'def', 'timeout!', 1.5), \
        (4, NULL, NULL, 1.5), (5, 'ghi', '!!!', 1.5), (6, 'ghi', '', 1.5)",
        )
        .await?;
    for (condition, count) in [
        ("message = 'timeout'", "1"),
        ("message = 'timeout!'", "1"),
        ("message = '!!!'", "1"),
        ("message = ''", "1"),
        ("trace = 'abc!'", "0"),
        ("trace IN ('abc', 'abc', 'def')", "3"),
        ("message IN ('timeout', 'timeout!', 'timeout!')", "2"),
        ("has_token(message, 'timeout') AND trace = 'abc'", "2"),
        ("has_token(message, 'timeout') OR trace = 'abc'", "3"),
        (
            "has_token_prefix(message, 'time') AND NOT has_token(message, 'out')",
            "3",
        ),
        (
            "has_token_prefix(trace, 'a') OR has_token(message, 'timeout')",
            "3",
        ),
        ("trace LIKE 'ab%'", "2"),
        ("n = 4 AND NOT has_token(message, 'timeout')", "0"),
        ("n = 4 AND NOT has_token_prefix(message, 'time')", "0"),
        (
            "has_token(message, 'timeout') AND NOT (message = 'timeout')",
            "2",
        ),
        ("NOT has_token(message, 'timeout')", "2"),
        (
            "(n = 2 OR trace = 'def') AND has_token(message, 'timeout')",
            "2",
        ),
        ("trace = 'def' OR message = 'timeout'", "2"),
        ("message = 'timeout!' AND has_token(trace, 'abc')", "0"),
    ] {
        let sql = format!("SELECT count(*) FROM logs WHERE {condition}");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [count], "{condition}");
    }
    tables
        .sql("ALTER TABLE logs RENAME COLUMN trace TO renamed")
        .await?;
    tables.sql("DROP INDEX words ON logs").await?;
    tables.sql("DROP INDEX IF EXISTS words ON logs").await?;
    assert_eq!(
        rows_of(&tables.sql("SHOW INDEXES ON logs").await?)?,
        ["by_id|text|n", "trace_key|text|renamed"]
    );
    tables
        .sql("INSERT INTO logs VALUES (7, 'abc', 'timeout', 0.5)")
        .await?;
    let query =
        "SELECT n FROM logs WHERE renamed = 'abc' AND has_token(message, 'timeout') ORDER BY n";
    assert_eq!(rows_of(&tables.sql(query).await?)?, ["1", "2", "7"]);
    tables.sql("DROP INDEX trace_key ON logs").await?;
    tables.sql("ALTER TABLE logs DROP COLUMN n").await?;
    assert!(tables.sql("DROP INDEX by_id ON logs").await.is_err());
    assert!(rows_of(&tables.sql("SHOW INDEXES FROM logs").await?)?.is_empty());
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
    for name in ["measure", "reflect", "schema_of_avro", "to_avro"] {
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
        ("SELECT schema_of_avro(NULL)", "schema_of_avro"),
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
            .contains("[UNRESOLVED_ROUTINE] Cannot resolve routine `no_such_function`"),
        "{sql}: {error}"
    );
    Ok(())
}
