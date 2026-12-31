//! `TABLESAMPLE (n ROWS)`, which is a limit.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn a_sample_of_rows_keeps_their_number() -> Result<()> {
    let tables = Tables::new()?;
    tables.create("t", "a INT", "parquet").await?;
    tables
        .sql("INSERT INTO t SELECT id FROM range(100)")
        .await?;
    for (from, expected) in [
        ("t TABLESAMPLE (7 ROWS)", "7"),
        ("t TABLESAMPLE (3 + 4 ROWS) REPEATABLE (3)", "7"),
        ("t TABLESAMPLE (0 ROWS)", "0"),
        ("t TABLESAMPLE (1000 ROWS) AS x WHERE x.a < 100", "100"),
        ("(SELECT a FROM t WHERE a < 5) TABLESAMPLE (7 ROWS) s", "5"),
        (
            "t TABLESAMPLE (2 ROWS) a CROSS JOIN t TABLESAMPLE (3 ROWS) b",
            "6",
        ),
    ] {
        let sql = format!("SELECT count(*) FROM {from}");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [expected], "{sql}");
    }
    let negative = "SELECT * FROM t TABLESAMPLE (-1 ROWS)";
    assert!(tables.sql(negative).await.is_err());
    Ok(())
}
