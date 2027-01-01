//! Generators over the results of aggregate functions. The expected rows are Spark 4.1.1's.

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
fn a_generator_takes_the_groups() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT explode(collect_list(v)) AS e FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{10}", "{20}", "{30}"],
            ),
            (
                "SELECT explode(map_from_entries(collect_list(struct(v, s)))) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{10, x}", "{20, y}", "{30, x}"],
            ),
            (
                "SELECT explode(split(max(s), '')) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{y}"],
            ),
            (
                "SELECT stack(2, min(v), max(v)) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{10}", "{30}"],
            ),
            (
                "SELECT json_tuple(max(s), 'a') FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{null}"],
            ),
            (
                "SELECT DISTINCT explode(collect_list(k)) AS e FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{1}", "{2}"],
            ),
            (
                "SELECT max(v), explode(array(1, 2)) AS e FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{30, 1}", "{30, 2}"],
            ),
            (
                "SELECT count(*), posexplode(collect_list(v)) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{3, 0, 10}", "{3, 1, 20}", "{3, 2, 30}"],
            ),
            (
                "SELECT inline(collect_list(struct(s, v))) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{x, 10}", "{x, 30}", "{y, 20}"],
            ),
            (
                "SELECT explode(collect_list(v)) AS e, count(*), monotonically_increasing_id() FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) LIMIT 5",
                vec!["{10, 3, 0}", "{20, 3, 0}", "{30, 3, 0}"],
            ),
            (
                "SELECT posexplode(collect_list(v)) AS (p, e) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{0, 10}", "{1, 20}", "{2, 30}"],
            ),
            (
                "SELECT k, posexplode(collect_list(v)) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) GROUP BY k",
                vec!["{1, 0, 10}", "{1, 1, 20}", "{2, 0, 30}"],
            ),
            (
                "SELECT k, inline(collect_list(struct(s, v))) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) GROUP BY k",
                vec!["{1, x, 10}", "{1, y, 20}", "{2, x, 30}"],
            ),
            (
                "SELECT k, inline(array(struct(max(v) AS a, min(v) AS b))) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) GROUP BY k",
                vec!["{1, 20, 10}", "{2, 30, 30}"],
            ),
            (
                "SELECT k, explode(collect_set(s)) AS e, count(*) AS c FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) GROUP BY k",
                vec!["{1, x, 2}", "{1, y, 2}", "{2, x, 1}"],
            ),
            (
                "SELECT k, explode(map(k, max(v))) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) GROUP BY k",
                vec!["{1, 1, 20}", "{2, 2, 30}"],
            ),
            (
                "SELECT k, explode(sequence(min(v), max(v), 10)) AS e FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) GROUP BY k",
                vec!["{1, 10}", "{1, 20}", "{2, 30}"],
            ),
            (
                "SELECT k, posexplode(collect_list(v)) AS (p, e) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) GROUP BY k ORDER BY e",
                vec!["{1, 0, 10}", "{1, 1, 20}", "{2, 0, 30}"],
            ),
            (
                "SELECT explode_outer(collect_list(CASE WHEN v > 100 THEN v END)) AS e FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{null}"],
            ),
            (
                "SELECT max(e) FROM (SELECT explode(collect_list(v)) AS e FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v))",
                vec!["{30}"],
            ),
            (
                "SELECT e + 1 FROM (SELECT explode(collect_list(v)) AS e FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v))",
                vec!["{11}", "{21}", "{31}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn aggregates_read_what_the_rows_have() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT max(v) + 1, sum(v) OVER () IS NULL FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) WHERE k > 5 GROUP BY v",
                vec![],
            ),
            (
                "SELECT max(v), sum(max(v)) OVER () FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v)",
                vec!["{30, 30}"],
            ),
            (
                "SELECT k, sum(max(v)) OVER (ORDER BY k) FROM VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30) t(k, s, v) GROUP BY k",
                vec!["{1, 20}", "{2, 50}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
