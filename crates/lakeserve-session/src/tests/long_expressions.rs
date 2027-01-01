//! Queries whose expressions have many terms or nest deeply. Planning them took a time that grew
//! with the cube of the terms, and doubled with each function between nested conditions.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn answer(tables: &Tables, query: &str) -> Result<Vec<String>> {
    rows_of(&tables.sql(query).await?)
}

/// `inner`, put `levels` times into `outer` for its `{}`.
fn nested(inner: &str, outer: &str, levels: usize) -> String {
    (0..levels).fold(inner.to_string(), |value, _| outer.replace("{}", &value))
}

#[test]
fn a_function_between_nested_conditions_does_not_double_the_planning() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        // Each of these would take hours if a level doubled the work.
        for (outer, expected) in [
            ("IF(id >= 0, abs({}), 0)", "1"),
            ("CASE WHEN id < 0 THEN 0 ELSE abs({}) END", "1"),
            ("coalesce(nullif(id, 1), abs({}))", "1"),
        ] {
            let value = nested("id", outer, 30);
            let rows = answer(&tables, &format!("SELECT {value} FROM range(1, 2)")).await?;
            assert_eq!(rows, [expected], "{outer}");
        }
        Ok(())
    })
}

#[test]
fn expressions_of_many_terms_are_planned() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let sum = vec!["id"; 200].join(" + ");
        let text = vec!["string(id)"; 200].join(" || ");
        for (query, expected) in [
            (format!("SELECT {sum} FROM range(1, 2)"), "200"),
            (format!("SELECT sum({sum}) FROM range(1, 2)"), "200"),
            (format!("SELECT length({text}) FROM range(1, 2)"), "200"),
            (format!("SELECT id FROM range(1, 2) WHERE {sum} = 200"), "1"),
        ] {
            assert_eq!(answer(&tables, &query).await?, [expected], "{query}");
        }
        Ok(())
    })
}
