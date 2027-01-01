//! Conditions that keep others from failing, as in `b <> 0 AND a / b > 1`. Spark evaluates a
//! condition only for the rows that those before it leave open.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

/// Creates a table of each format with the numbers from 0 to 9999, every fourth of which has no
/// divisor, text that is no number, and an array without a second item.
async fn create(tables: &Tables, format: &str) -> Result<()> {
    let columns = "id INT, b INT, s STRING, a ARRAY<INT>, wide STRING";
    let has_arrays = format != "csv";
    let columns = match has_arrays {
        true => columns.to_string(),
        false => columns.replace("a ARRAY<INT>, ", ""),
    };
    tables.create("t", &columns, format).await?;
    let array = match has_arrays {
        true => "if(id % 4 = 0, array(1), array(1, id)),",
        false => "",
    };
    let insert = format!(
        "INSERT INTO t SELECT CAST(id AS INT), CAST(if(id % 4 = 0, 0, 2) AS INT), \
         if(id % 4 = 0, 'x', CAST(id AS STRING)), {array} repeat('w', 50) FROM range(10000)"
    );
    rows(tables, &insert).await?;
    Ok(())
}

#[test]
fn earlier_conditions_guard_later_ones() -> Result<()> {
    on_server_stack(|| async {
        for format in ["parquet", "iceberg", "json", "csv"] {
            let tables = Tables::new()?;
            tables.set_text_indexes(false);
            create(&tables, format).await?;
            for (query, expected) in [
                (
                    "SELECT count(*) FROM t WHERE b <> 0 AND id / b > 100",
                    "7350",
                ),
                // Nothing but the count and a column beside the conditions is read.
                (
                    "SELECT count(*), max(length(wide)) FROM t WHERE b <> 0 AND id / b > 4000",
                    "1500|50",
                ),
                (
                    "SELECT count(*) FROM t WHERE b = 0 OR id / b > 4000",
                    "4000",
                ),
                (
                    "SELECT count(*) FROM t WHERE NOT (b = 0 OR id / b > 4000)",
                    "6000",
                ),
                (
                    "SELECT count(*) FROM t WHERE s <> 'x' AND CAST(s AS INT) >= 9000",
                    "750",
                ),
                (
                    "SELECT count(*) FROM t WHERE id >= 0 AND s <> 'x' AND id < 9900 \
                     AND CAST(s AS INT) >= 9000 AND 1 / b > 0",
                    "675",
                ),
                // One query within another is one condition after the other.
                (
                    "SELECT count(*) FROM (SELECT * FROM t WHERE b <> 0) WHERE id / b > 4000",
                    "1500",
                ),
                (
                    "SELECT count(*) FROM t JOIN range(5000, 20000) r ON t.id = r.id \
                     AND b <> 0 AND t.id / b > 4000",
                    "1500",
                ),
                (
                    "SELECT count(*) FROM t WHERE b <> 0 AND id / b > 4000 \
                     AND id IN (SELECT id FROM range(5000, 20000))",
                    "1500",
                ),
                (
                    "SELECT count_if(b <> 0 AND id / b > 4000), \
                     count(*) FILTER (WHERE b <> 0 AND id / b > 4000), \
                     sum(CASE WHEN b <> 0 AND id / b > 4000 THEN 1 END) FROM t",
                    "1500|1500|1500",
                ),
                (
                    "SELECT count(*) FROM (SELECT b, max(id) AS m FROM t GROUP BY b \
                     HAVING b <> 0 AND max(id) / b > 1)",
                    "1",
                ),
            ] {
                assert_eq!(rows(&tables, query).await?, [expected], "{format}: {query}");
            }
            if format == "csv" {
                continue;
            }
            for (query, expected) in [
                (
                    "SELECT count(*) FROM t WHERE size(a) > 1 AND a[1] >= 9000",
                    "750",
                ),
                (
                    "SELECT count(*) FROM t WHERE size(a) = 1 OR a[1] >= 9000",
                    "3250",
                ),
                (
                    "SELECT count(*) FROM t WHERE size(a) > 1 AND element_at(a, 2) >= 9000",
                    "750",
                ),
            ] {
                assert_eq!(rows(&tables, query).await?, [expected], "{format}: {query}");
            }
        }
        Ok(())
    })
}

#[test]
fn conditions_without_a_guard_fail() -> Result<()> {
    on_server_stack(|| async {
        for format in ["parquet", "iceberg"] {
            let tables = Tables::new()?;
            tables.set_text_indexes(false);
            create(&tables, format).await?;
            for condition in [
                "id / b > 1",
                "id >= 0 AND id / b > 1",
                "id < 5 AND id / b > 1",
                "b <> 2 AND id / b > 1",
                "b = 2 OR id / b > 1",
                "CAST(s AS INT) > 1",
                "a[1] > 1",
            ] {
                let query = format!("SELECT count(*), max(wide) FROM t WHERE {condition}");
                let result = tables.sql(&query).await;
                assert!(
                    result.is_err(),
                    "{format}: {query}: {:?}",
                    result.map(|x| rows_of(&x))
                );
            }
            // A condition that no row reaches does not fail.
            let none = "SELECT count(*) FROM t WHERE id < 0 AND id / b > 1";
            assert_eq!(rows(&tables, none).await?, ["0"], "{format}");
        }
        Ok(())
    })
}

#[test]
fn rows_with_null_need_the_next_condition() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let values = "VALUES (1, 0), (1, 1), (2, 1), (1, NULL), (1, 2) AS t(a, b)";
        for (condition, expected) in [
            (
                "b <> 0 AND a / b >= 1",
                ["NULL", "false", "false", "true", "true"],
            ),
            (
                "b = 0 OR a / b >= 1",
                ["NULL", "false", "true", "true", "true"],
            ),
            // NULL AND false is false.
            (
                "(b = 0 OR a / b >= 1) AND a > 1",
                ["false", "false", "false", "false", "true"],
            ),
            (
                "b IS NOT NULL AND b <> 0 AND a / b >= 1",
                ["false", "false", "false", "true", "true"],
            ),
        ] {
            let query = format!(
                "SELECT coalesce(string({condition}), 'NULL') AS x FROM {values} ORDER BY x"
            );
            assert_eq!(rows(&tables, &query).await?, expected, "{condition}");
        }
        Ok(())
    })
}
