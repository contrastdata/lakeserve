//! `sentences`, which finds sentences and words as Java does. The expected rows are Spark 4.1.1's.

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
fn sentences_split_words() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT sentences('Pi is 3.14, e is 2.7. Next one!')",
                vec!["{[[Pi, is, 3.14, e, is, 2.7], [Next, one]]}"],
            ),
            (
                "SELECT sentences('Hi there! Good morning.')",
                vec!["{[[Hi, there], [Good, morning]]}"],
            ),
            (
                r#"SELECT sentences('He said "no." Then left')"#,
                vec!["{[[He, said, no], [Then, left]]}"],
            ),
            (
                "SELECT sentences('a-b c_d e''f g.h 1,000 x@y.com')",
                vec!["{[[a-b, c_d, e'f, g.h, 1,000, x, y.com]]}"],
            ),
            (
                "SELECT sentences('Mr. Smith went. He left?')",
                vec!["{[[Mr], [Smith, went], [He, left]]}"],
            ),
            ("SELECT sentences('')", vec!["{[]}"]),
            ("SELECT sentences('   ')", vec!["{[[]]}"]),
            (
                r#"SELECT sentences('one\ntwo. three\r\nfour')"#,
                vec!["{[[one, two, three, four]]}"],
            ),
            (
                "SELECT sentences('éa ß 日本語 テスト')",
                vec!["{[[éa, ß, 日本語, テスト]]}"],
            ),
            (
                "SELECT sentences('10% of $5 #tag')",
                vec!["{[[10%, of, tag]]}"],
            ),
            ("SELECT sentences('Hello', 'en', 'US')", vec!["{[[Hello]]}"]),
            (
                "SELECT sentences('Hello. World', 'fr')",
                vec!["{[[Hello], [World]]}"],
            ),
            ("SELECT sentences(NULL)", vec!["{null}"]),
            (
                "SELECT sentences('A.B.C. is U.S.A. now')",
                vec!["{[[A.B.C, is, U.S.A, now]]}"],
            ),
            (
                "SELECT sentences('wait... what?! ok')",
                vec!["{[[wait, what], [ok]]}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
