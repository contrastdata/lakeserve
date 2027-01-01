//! Names of the columns that a query computes. They are those of Spark 4.1.1.

use lakeserve_common::spec;
use lakeserve_plan::config::PlanConfig;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;

use super::tables::{Result, Tables, on_server_stack};

/// Lines of `expression => name`, with the name that Spark gives the column of the expression.
const NAMES: &str = include_str!("column_names.txt");

/// The row that the expressions read.
const ROW: &str = "(SELECT 1 AS a, 2 AS b, 'x' AS s, true AS t, array(1) AS r, \
    named_struct('f', 1, 'g', named_struct('h', 2)) AS st, array(named_struct('k', 1)) AS rs, \
    map('k', 1) AS m, DATE'2020-01-01' AS d) AS t";

/// The names of the columns of a query.
async fn names_of(tables: &Tables, query: &str) -> Result<Vec<String>> {
    let plan: spec::Plan = from_ast_statement(parse_one_statement(query)?)?;
    let resolver = PlanResolver::new(&tables.session, PlanConfig::default().into());
    let plan = resolver.resolve_named_plan(plan).await?;
    Ok(plan.fields.unwrap_or_default())
}

/// An expression without an alias is named by how Spark writes it.
#[test]
fn a_computed_column_is_named_as_in_spark() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let mut differences = vec![];
        for line in NAMES.lines() {
            let (expression, expected) = line.split_once(" => ").ok_or(line)?;
            let named = match names_of(&tables, &format!("SELECT {expression} FROM {ROW}")).await {
                Ok(names) => names.join(", "),
                Err(error) => error.to_string(),
            };
            if named != expected {
                differences.push(format!("{expression}: {named} and not {expected}"));
            }
        }
        assert!(differences.is_empty(), "{}", differences.join("\n"));
        Ok(())
    })
}

/// The name of a column says what the query wrote, also where a clause of the query is computed
/// elsewhere.
#[test]
fn clauses_keep_the_names_of_their_expressions() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                format!("SELECT a + 1, count(*), sum(b) * 2 FROM {ROW} GROUP BY a + 1"),
                "(a + 1)|count(1)|(sum(b) * 2)",
            ),
            (
                format!("SELECT a, -max(b) FROM {ROW} GROUP BY ROLLUP (a) HAVING max(b) > 1"),
                "a|(- max(b))",
            ),
            (
                format!("SELECT sum(a) OVER w FROM {ROW} WINDOW w AS (PARTITION BY b)"),
                "sum(a) OVER (PARTITION BY b ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED \
                 FOLLOWING)",
            ),
            (
                format!("SELECT * FROM (SELECT a IS NULL, s LIKE 'x%' FROM {ROW})"),
                "(a IS NULL)|s LIKE x%",
            ),
            (
                format!("SELECT `(a IS NULL)` FROM (SELECT a IS NULL FROM {ROW})"),
                "(a IS NULL)",
            ),
        ] {
            let names = names_of(&tables, &query)
                .await
                .map_err(|e| format!("{query}: {e}"))?;
            assert_eq!(names.join("|"), expected, "{query}");
        }
        Ok(())
    })
}
