//! Arguments by name, in functions for which Spark knows the names. The expected rows are Spark 4.1.1's.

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
fn names_in_any_order() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT mask(lowerChar => 'q', upperChar => 'Q', str => 'AbC-1'), mask('AbC-1', digitChar => 'd')",
                vec!["{QqQ-n, XxX-d}"],
            ),
            ("SELECT mask('AbC-1', otherChar => '*')", vec!["{XxX*n}"]),
            (
                "SELECT hex(count_min_sketch(seed => 1, epsilon => 0.5d, confidence => 0.5d, column => c)) = hex(count_min_sketch(c, 0.5d, 0.5d, 1)) FROM VALUES (1), (2) t(c)",
                vec!["{true}"],
            ),
            (
                "SELECT * FROM explode(collection => array(1, 2))",
                vec!["{1}", "{2}"],
            ),
            (
                "SELECT explode(collection => array(1, 2))",
                vec!["{1}", "{2}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn wrong_names_are_refused() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // UNRECOGNIZED_PARAMETER_NAME
            "SELECT mask(str => 'a', nothing => 'b')",
            // DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED
            "SELECT mask('a', str => 'b')",
            // REQUIRED_PARAMETER_NOT_FOUND
            "SELECT mask(lowerChar => 'q')",
            // UNEXPECTED_POSITIONAL_ARGUMENT
            "SELECT mask(str => 'a', 'b')",
            // NAMED_PARAMETERS_NOT_SUPPORTED
            "SELECT upper(str => 'a')",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
