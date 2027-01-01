//! What the names in a MERGE stand for. The expected rows and errors are those of Spark 4.1.1 with
//! Iceberg 1.11.0.

use super::local_drop::local;
use super::tables::{Result, on_server_stack, rows_of};

const ON: &str = "MERGE INTO t USING s ON t.id = s.id WHEN";

/// Each clause is that of a MERGE of its own, and comes with the rows that it leaves or a part of
/// its error.
#[test]
fn a_name_is_a_column_of_the_tables_that_the_clause_has() -> Result<()> {
    on_server_stack(|| async {
        let tables = local().await?;
        tables
            .sql("CREATE TABLE t (id INT, v INT, w STRING) USING iceberg")
            .await?;
        tables
            .sql(
                "CREATE TEMPORARY VIEW s AS \
                 SELECT * FROM VALUES (1, 11, 5), (3, 33, 7) AS s(id, v, x)",
            )
            .await?;
        let same = ["1|10|a", "2|20|b", "9|90|z"];
        let cases: Vec<(String, std::result::Result<Vec<&str>, &str>)> = vec![
            // Without a matching row in the target, all names are the source's.
            (
                format!("{ON} NOT MATCHED AND v > 30 THEN INSERT (id, v) VALUES (id, v)"),
                Ok(vec![same[0], same[1], "3|33|", same[2]]),
            ),
            (
                format!("{ON} NOT MATCHED THEN INSERT (id, v) VALUES (id, w)"),
                Err("with name `w` cannot be resolved"),
            ),
            // Without one in the source, they are the target's.
            (
                format!("{ON} NOT MATCHED BY SOURCE AND v > 50 THEN UPDATE SET v = v + 1"),
                Ok(vec![same[0], same[1], "9|91|z"]),
            ),
            (
                format!("{ON} NOT MATCHED BY SOURCE THEN UPDATE SET v = x"),
                Err("with name `x` cannot be resolved"),
            ),
            // Two matching rows have both, and a name that both have stands for neither.
            (
                format!("{ON} MATCHED AND w = 'a' THEN UPDATE SET v = x + 1, w = concat(w, x)"),
                Ok(vec!["1|6|a5", same[1], same[2]]),
            ),
            (
                format!("{ON} MATCHED THEN UPDATE SET v = v + 1"),
                Err("[AMBIGUOUS_REFERENCE]"),
            ),
            (
                format!("{ON} MATCHED AND v > 1 THEN UPDATE SET v = 0"),
                Err("[AMBIGUOUS_REFERENCE]"),
            ),
            (
                "MERGE INTO t USING s ON id = s.id WHEN MATCHED THEN DELETE".to_string(),
                Err("[AMBIGUOUS_REFERENCE]"),
            ),
            // The parameter of a lambda function hides the columns.
            (
                format!(
                    "{ON} MATCHED THEN \
                     UPDATE SET w = aggregate(array(1, 2), 0, (id, v) -> id + v)"
                ),
                Ok(vec!["1|10|3", same[1], same[2]]),
            ),
        ];
        for (merge, expected) in cases {
            tables
                .sql("INSERT OVERWRITE t VALUES (1, 10, 'a'), (2, 20, 'b'), (9, 90, 'z')")
                .await?;
            match (tables.sql(&merge).await, expected) {
                (Ok(_), Ok(expected)) => {
                    let mut rows = rows_of(&tables.sql("SELECT * FROM t").await?)?;
                    rows.sort();
                    assert_eq!(rows, expected, "{merge}");
                }
                (Err(error), Err(expected)) => {
                    assert!(error.to_string().contains(expected), "{merge}: {error}");
                }
                (result, _) => return Err(format!("{merge}: {}", result.is_ok()).into()),
            }
        }
        Ok(())
    })
}
