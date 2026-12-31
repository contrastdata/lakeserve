//! Arguments of string and math functions that are empty, negative or of another type. The expected rows are Spark 4.1.1's.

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
fn split_with_a_limit() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT split('abc', '', 1), split('abc', '', 2), split('abc', '', 3), split('abc', '', 4), split('abc', '', 0), split('abc', '', -1)",
                vec!["{[abc], [a, bc], [a, b, c], [a, b, c], [a, b, c], [a, b, c]}"],
            ),
            (
                "SELECT split('', '', 2), split('a,b,c', ',', 2), split('a,b,,', ',', -1)",
                vec!["{[], [a, b,c], [a, b, , ]}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn regexp_replace_from_a_position() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT regexp_replace('abcabc', 'b', 'x', 3), regexp_replace('abcabc', 'b', 'x', 1), regexp_replace('abcabc', 'b', 'x', 9)",
                vec!["{abcaxc, axcaxc, abcabc}"],
            ),
            (
                "SELECT regexp_replace('😀b b', 'b', 'x', 4), regexp_replace(s, 'b', 'x', 2) FROM VALUES ('bbb'), ('éb') t(s)",
                vec!["{😀b x, bxx}", "{😀b x, éx}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn counts_below_zero() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT left('abcd', -2), left('abcd', 0), left('abcd', 9), right('abcd', -2), right('abcd', 0), right('abcd', 9)",
                vec!["{, , abcd, , , abcd}"],
            ),
            (
                "SELECT left(s, n), right(s, n) FROM VALUES ('abcd', -1), ('abcd', 2), (NULL, 1) t(s, n)",
                vec!["{, }", "{ab, cd}", "{null, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn concat_ws_of_arrays() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [(
            "SELECT concat_ws(',', array(1, 2), 'x', array(true, NULL)), concat_ws('-', array(DATE '2020-01-01'), 3)",
            vec!["{1,2,x,true, 2020-01-01-3}"],
        )] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn logarithms() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT log(1), log(2, 8), log(10, 1000), log(0), log(-1, 2), log(2, -1), log(2, 0)",
                vec!["{0.0, 3.0, 2.9999999999999996, null, null, null, null}"],
            ),
            (
                "SELECT log(b, x) FROM VALUES (2D, 8D), (0D, 8D), (3D, 0D) t(b, x)",
                vec!["{3.0}", "{null}", "{null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn other() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [(
            "SELECT conv('', 10, 16), conv('ff', 16, 10), nanvl(1D, 1 / 0D), nanvl(double('NaN'), 2)",
            vec!["{null, 255, 1.0, 2.0}"],
        )] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
