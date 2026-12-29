//! Comparisons and unions of structs go by the position of their fields, as in Spark, and structs
//! that become one column by their names.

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

/// Branches and array elements match by the names of their fields. Spark ignores their case.
#[tokio::test]
async fn structs_that_become_one_column_have_the_same_names() -> Result<()> {
    let tables = tables()?;
    for (value, expected) in [
        (
            "CASE WHEN a = 1 THEN named_struct('x', a, 'y', b) ELSE named_struct('X', b, 'Y', a) END",
            vec![r#"{"x":1,"y":2}"#, r#"{"x":3,"y":3}"#],
        ),
        (
            "if(a = 1, array(named_struct('x', a)), array(named_struct('X', 7L)))",
            vec![r#"[{"x":1}]"#, r#"[{"x":7}]"#],
        ),
        (
            "array(named_struct('x', a), named_struct('X', b))",
            vec![r#"[{"x":1},{"x":2}]"#, r#"[{"x":3},{"x":3}]"#],
        ),
        (
            "concat(array(named_struct('x', a)), array(named_struct('X', b)))",
            vec![r#"[{"x":1},{"x":2}]"#, r#"[{"x":3},{"x":3}]"#],
        ),
        (
            "greatest(named_struct('x', a), named_struct('X', b))",
            vec![r#"{"x":2}"#, r#"{"x":3}"#],
        ),
        (
            "map(1, named_struct('x', a), 2, named_struct('X', b))",
            vec![
                r#"{"1":{"x":1},"2":{"x":2}}"#,
                r#"{"1":{"x":3},"2":{"x":3}}"#,
            ],
        ),
    ] {
        let query = format!("SELECT to_json({value}) FROM t WHERE a <= 3");
        assert_eq!(sorted_rows(&tables, &query).await?, expected, "{value}");
    }
    // Fields that only one of the structs has were lost, and those in another order swapped.
    for value in [
        "if(a = 1, (a, b), (b, a))",
        "if(a = 1, array((a, b)), array((b, a)))",
        "CASE WHEN a = 1 THEN named_struct('x', a, 'y', b) ELSE named_struct('x', a, 'z', b) END",
        "array(named_struct('x', a, 'y', b), named_struct('x', a, 'z', b))",
        "coalesce(named_struct('x', a, 'y', b), named_struct('y', b, 'x', a))",
    ] {
        let error = sorted_rows(&tables, &format!("SELECT {value} FROM t")).await;
        let error = error
            .err()
            .map(|error| error.to_string())
            .unwrap_or_default();
        assert!(error.contains("DATA_DIFF_TYPES"), "{value}: {error}");
    }
    let error = sorted_rows(
        &tables,
        "SELECT concat(array((a, b)), array((b, a))) FROM t",
    )
    .await;
    let error = error
        .err()
        .map(|error| error.to_string())
        .unwrap_or_default();
    assert!(error.contains("arrays of different types"), "{error}");
    Ok(())
}
