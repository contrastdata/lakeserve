//! Filters whose functions take lambdas, over tables whose scans take the filters over.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn scans_take_filters_with_lambdas() -> Result<()> {
    let tables = Tables::with_server_rules()?;
    for format in ["parquet", "json", "avro"] {
        let table = format!("t_{format}");
        for statement in [
            format!(
                "CREATE TABLE {table} (id INT, i INT, a ARRAY<INT>, m MAP<STRING, INT>) USING {format}"
            ),
            format!(
                "INSERT INTO {table} VALUES (1, 1, array(1, 2), map('k', 1)), \
                 (2, 3, array(3, NULL), map('k', 5)), (3, 0, NULL, NULL), (4, NULL, array(7), map())"
            ),
        ] {
            tables.sql(&statement).await?;
        }
        for (query, expected) in [
            ("SELECT id FROM t WHERE exists(a, x -> x > 1)", "1,2,4"),
            (
                "SELECT id, a FROM t WHERE exists(a, x -> x > i)",
                "1|[1, 2]",
            ),
            (
                "SELECT id FROM t WHERE size(filter(a, x -> x > i)) = 0",
                "2,4",
            ),
            ("SELECT id FROM t WHERE forall(a, x -> x > 0)", "1,4"),
            ("SELECT count(*) FROM t WHERE exists(a, x -> x = 7)", "1"),
            (
                "SELECT id FROM t WHERE size(map_filter(m, (k, v) -> v > i)) = 1",
                "2",
            ),
            (
                "SELECT x.id FROM t x JOIN t y ON x.i = y.id WHERE exists(x.a, v -> v > y.i)",
                "1,2",
            ),
            (
                "SELECT id FROM t WHERE exists(a, x -> x > 1) AND id IN (SELECT i FROM t)",
                "1",
            ),
            (
                "SELECT (SELECT max(id) FROM t WHERE exists(a, x -> x = 3)) AS m",
                "2",
            ),
        ] {
            let query = query.replace("FROM t", &format!("FROM {table}"));
            let query = query.replace("JOIN t", &format!("JOIN {table}"));
            let mut rows = rows_of(&tables.sql(&query).await?)?;
            rows.sort();
            assert_eq!(rows.join(","), expected, "{query}");
        }
    }
    Ok(())
}
