//! Comparisons and unions of structs go by the position of their fields, as in Spark.

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;

use super::tables::{Result, Tables, rows_of};
use crate::optimizer::default_analyzer_rules;

/// Tables of a session with the analyzer of a server, which matches the structs.
fn tables() -> Result<Tables> {
    let mut tables = Tables::new()?;
    let state = SessionStateBuilder::new_from_existing(tables.session.state())
        .with_analyzer_rules(default_analyzer_rules())
        .build();
    tables.session = SessionContext::new_with_state(state);
    Ok(tables)
}

async fn sorted_rows(tables: &Tables, query: &str) -> Result<Vec<String>> {
    let sql = format!(
        "WITH t AS (SELECT * FROM VALUES (1, 2), (3, 3), (5, NULL), (NULL, NULL) AS t(a, b)) {query}"
    );
    let mut rows = rows_of(&tables.sql(&sql).await?)?;
    rows.sort();
    Ok(rows)
}

/// The rows are those of Spark 4.1.1, but for the last predicate, which Spark rejects.
#[tokio::test]
async fn structs_compare_by_position_whatever_their_names() -> Result<()> {
    let tables = tables()?;
    for (predicate, expected) in [
        ("(a, b) = (1, 2)", vec!["1|2"]),
        ("(a, b) IN ((1, 2), (3, 3))", vec!["1|2", "3|3"]),
        ("(a, b) NOT IN ((1, 2), (3, 3))", vec!["5|", "|"]),
        ("(a, b) = (b, a)", vec!["3|3", "|"]),
        ("(a + 0, b) = (1, 2)", vec!["1|2"]),
        ("(a, b) < (b, a)", vec!["1|2"]),
        ("(a, b) BETWEEN (1, 2) AND (3, 3)", vec!["1|2", "3|3"]),
        ("(a, (b, a)) = (1, (2, 1))", vec!["1|2"]),
        ("array((a, b)) = array((b, a))", vec!["3|3", "|"]),
        (
            "CASE (a, b) WHEN (b, a) THEN true ELSE false END",
            vec!["3|3", "|"],
        ),
        ("equal_null((a, b), (b, a))", vec!["3|3", "|"]),
        ("nullif((a, b), (b, a)) IS NULL", vec!["3|3", "|"]),
        ("(a, b) <=> (5, NULL)", vec!["5|"]),
    ] {
        let query = format!("SELECT a, b FROM t WHERE {predicate}");
        assert_eq!(sorted_rows(&tables, &query).await?, expected, "{predicate}");
    }
    Ok(())
}

#[tokio::test]
async fn joins_and_unions_match_struct_fields_by_position() -> Result<()> {
    let tables = tables()?;
    for (query, expected) in [
        (
            "SELECT x.a, x.b, y.a c, y.b d FROM t x JOIN t y ON (x.a, x.b) = (y.b, y.a)",
            vec!["3|3|3|3", "|||"],
        ),
        (
            "SELECT x.a, x.b, y.a c, y.b d FROM t x JOIN t y ON (x.a, y.a) = (3, 1)",
            vec!["3|3|1|2"],
        ),
        (
            "SELECT r.* FROM (SELECT struct(a, b) r FROM t) WHERE r IN (SELECT struct(b, a) FROM t)",
            vec!["3|3", "|"],
        ),
        (
            "SELECT r.* FROM (SELECT struct(a, b) r FROM t UNION ALL SELECT struct(b, a) FROM t)",
            vec!["1|2", "2|1", "3|3", "3|3", "5|", "|", "|", "|5"],
        ),
        (
            "SELECT x.r.a FROM (SELECT struct(a, b) r FROM t) x JOIN (SELECT struct(b, a) r FROM t) y USING (r)",
            vec!["", "3"],
        ),
    ] {
        assert_eq!(sorted_rows(&tables, query).await?, expected, "{query}");
    }
    Ok(())
}
