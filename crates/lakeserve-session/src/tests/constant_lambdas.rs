//! A value in place of a function of an element, which Spark takes for any element. The expected rows are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Runs a query and gives its rows as text.
async fn rows(tables: &Tables, ansi_mode: bool, query: &str) -> Result<Vec<String>> {
    let config = PlanConfig {
        ansi_mode,
        ..Default::default()
    };
    let sql = format!("SELECT string(struct(*)) FROM ({query})");
    let mut rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
    rows.sort();
    Ok(rows)
}

#[test]
fn a_value_in_place_of_a_function() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT transform(array(1, 2), 0), filter(array(1, 2), true), exists(array(1, 2), false), forall(array(1, 2), true)",
                vec!["{[0, 0], [1, 2], false, true}"],
            ),
            (
                "SELECT zip_with(array(1, 2), array(3), 'x'), aggregate(array(1, 2), 0, 5), aggregate(array(1, 2), 0, 5, 7)",
                vec!["{[x, x], 5, 7}"],
            ),
            (
                "SELECT transform_keys(map(1, 2), 'k'), transform_values(map(1, 2), 'v'), map_filter(map(1, 2), false), map_zip_with(map(1, 2), map(1, 3), 'z')",
                vec!["{{k -> 2}, {1 -> v}, {}, {1 -> z}}"],
            ),
            (
                "SELECT transform(a, b), filter(a, b > 1) FROM VALUES (array(1, 2), 1), (array(3), 2) t(a, b)",
                vec!["{[1, 1], []}", "{[2], [3]}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
