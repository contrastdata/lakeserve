//! Hints that repartition the rows of a query by ranges of their keys.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn rows_are_in_ranges_by_a_hint() -> Result<()> {
    let tables = Tables::new()?;
    let in_partitions = |hint: &str| {
        format!(
            "SELECT p, sort_array(collect_list(id)) FROM \
             (SELECT spark_partition_id() AS p, id FROM \
             (SELECT /*+ {hint} */ id FROM range(0, 6, 1, 3))) GROUP BY p ORDER BY p"
        )
    };
    for hint in [
        "REPARTITION_BY_RANGE(2, id)",
        "repartition_by_range(2, 'id')",
    ] {
        let rows = rows_of(&tables.sql(&in_partitions(hint)).await?)?;
        assert_eq!(rows, ["0|[0, 1, 2]", "1|[3, 4, 5]"], "{hint}");
    }
    let hint = "REPARTITION_BY_RANGE(id)";
    let rows = format!("SELECT count(*) FROM ({})", in_partitions(hint));
    assert_eq!(rows_of(&tables.sql(&rows).await?)?.len(), 1);
    let error = tables
        .sql(&in_partitions("REPARTITION_BY_RANGE(2, 3)"))
        .await;
    let error = error.err().ok_or("no error")?.to_string();
    assert!(
        error.contains("REPARTITION_BY_RANGE hint parameters must be column names"),
        "{error}"
    );
    Ok(())
}

/// Files written from ranges do not overlap, and a global order of many rows has partitions of
/// about the same size.
#[tokio::test]
async fn ranges_have_about_as_many_rows() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT count(*), min(rows) > 9000, max(rows) < 16000, \
               count_if(low <= previous) FROM \
               (SELECT *, lag(high) OVER (ORDER BY p) AS previous FROM \
               (SELECT p, count(*) AS rows, min(k) AS low, max(k) AS high FROM \
               (SELECT spark_partition_id() AS p, k FROM \
               (SELECT /*+ REPARTITION_BY_RANGE(8, k) */ k FROM \
               (SELECT (id * 7919) % 100003 AS k FROM range(0, 100000, 1, 4)))) GROUP BY p))";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["8|true|true|0"]);
    Ok(())
}
