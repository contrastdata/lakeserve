//! The plans of SQL texts, kept for when a client sends the same text again, as dashboards and
//! benchmarks do: parsing takes a good part of the time of a short query over a wide view.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use lakeserve_common::spec;
use lakeserve_memory::detached;
use lakeserve_sql_analyzer::parser::parse_one_statement;
use lakeserve_sql_analyzer::statement::from_ast_statement;
use moka::sync::Cache;

use crate::error::SparkResult;

/// The most bytes of SQL text whose plans are kept. A plan takes some tens of times its text.
const MAX_TEXT_BYTES: u64 = 512 * 1024;
/// The longest text whose plan is kept: a longer one is likely generated, and sent once.
const MAX_TEXT_LENGTH: usize = 32 * 1024;
/// How long a plan is kept that nobody asks for.
const IDLE: Duration = Duration::from_secs(600);

/// The plans of queries by their exact text. A plan here is as the text says it, before any name
/// is resolved, and depends on nothing else: neither on the session nor its settings, nor on
/// catalogs, files or the time.
static QUERIES: LazyLock<Cache<Arc<str>, Arc<spec::QueryPlan>>> = LazyLock::new(|| {
    Cache::builder()
        .max_capacity(MAX_TEXT_BYTES)
        .weigher(|text: &Arc<str>, _| u32::try_from(text.len()).unwrap_or(u32::MAX))
        .time_to_idle(IDLE)
        .build()
});

/// The plan of the one statement that `sql` is. The plans of queries are kept; those of commands
/// are not, as their text may hold secrets, and they are rarely repeated.
pub(crate) fn parse_plan(sql: &str) -> SparkResult<spec::Plan> {
    if let Some(plan) = QUERIES.get(sql) {
        return Ok(spec::Plan::Query(spec::QueryPlan::clone(&plan)));
    }
    let plan = from_ast_statement(parse_one_statement(sql)?)?;
    if let spec::Plan::Query(query) = &plan
        && sql.len() <= MAX_TEXT_LENGTH
    {
        // What is kept outlives the query that sent the text, so it counts toward none.
        detached(|| QUERIES.insert(Arc::from(sql), Arc::new(query.clone())));
    }
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_kept(sql: &str) -> bool {
        QUERIES.contains_key(sql)
    }

    #[test]
    fn a_repeated_query_has_the_plan_of_its_text() -> SparkResult<()> {
        let sql = "WITH v AS (SELECT a, b + 1 AS c FROM t) SELECT count(*), 'kept' FROM v";
        let parsed = from_ast_statement(parse_one_statement(sql)?)?;
        assert_eq!(parse_plan(sql)?, parsed);
        assert!(is_kept(sql));
        assert_eq!(parse_plan(sql)?, parsed);
        // The text of a literal is part of the query.
        let other = sql.replace("'kept'", "'KEPT'");
        assert_ne!(parse_plan(&other)?, parsed);
        Ok(())
    }

    #[test]
    fn commands_errors_and_long_texts_are_not_kept() -> SparkResult<()> {
        let command = "SET some.password = secret";
        assert!(matches!(parse_plan(command)?, spec::Plan::Command(_)));
        assert!(!is_kept(command));
        let invalid = "SELECT count(* FROM not_a_query";
        assert!(parse_plan(invalid).is_err());
        assert!(!is_kept(invalid));
        let long = format!("SELECT '{}'", "x".repeat(MAX_TEXT_LENGTH));
        assert!(matches!(parse_plan(&long)?, spec::Plan::Query(_)));
        assert!(!is_kept(&long));
        Ok(())
    }
}
