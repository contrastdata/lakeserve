//! The table function `sql_keywords`. The expected rows are Spark 4.1.1's.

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
fn the_keywords_of_the_dialect() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT * FROM sql_keywords() WHERE keyword IN ('SELECT', 'ADD', 'TABLE', 'JOIN', 'IDENTIFIER')",
                vec![
                    "{ADD, false}",
                    "{IDENTIFIER, false}",
                    "{JOIN, false}",
                    "{SELECT, false}",
                    "{TABLE, false}",
                ],
            ),
            ("SELECT count(*) > 300 FROM sql_keywords()", vec!["{true}"]),
            (
                "SELECT count(DISTINCT keyword) = count(*) FROM sql_keywords()",
                vec!["{true}"],
            ),
            (
                "SELECT typeof(keyword), typeof(reserved) FROM sql_keywords() LIMIT 1",
                vec!["{string, boolean}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // WRONG_NUM_ARGS.WITHOUT_SUGGESTION
            "SELECT * FROM sql_keywords(1)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
