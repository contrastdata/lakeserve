//! What the groups of a query can be sorted by. The expected rows are those of Spark 4.1.1.

use super::tables::{Result, Tables, rows_of};

#[tokio::test]
async fn groups_are_sorted_by_aggregates_that_are_not_selected() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql("CREATE TABLE t (a INT, b INT, c STRING) USING parquet")
        .await?;
    tables
        .sql("INSERT INTO t VALUES (1, 2, 'x'), (3, 4, 'y'), (3, 1, 'z'), (5, 9, 'x')")
        .await?;
    let cases = [
        (
            "a, sum(b) FROM t GROUP BY a ORDER BY max(b) DESC",
            "5|9 3|5 1|2",
        ),
        (
            "a FROM t GROUP BY a ORDER BY count(*), max(b) DESC",
            "5 1 3",
        ),
        (
            "a + 1 FROM t GROUP BY a + 1 ORDER BY (a + 1) * max(b) DESC, min(c)",
            "6 4 2",
        ),
        ("sum(b) FROM t ORDER BY max(a)", "16"),
        (
            "a, c FROM t GROUP BY ROLLUP (a, c) ORDER BY grouping_id(), max(b), a",
            "3|z 1|x 3|y 5|x 1| 3| 5| |",
        ),
        (
            "a FROM t GROUP BY a ORDER BY max(b) FILTER (WHERE c = 'x') NULLS LAST, a",
            "1 5 3",
        ),
        (
            "a, count(DISTINCT c) FROM t GROUP BY ALL ORDER BY sum(b) / count(*) DESC",
            "5|1 3|2 1|1",
        ),
        (
            "x.a FROM t x JOIN t y ON x.a = y.a GROUP BY x.a ORDER BY max(y.b) DESC, min(x.c)",
            "5 3 1",
        ),
    ];
    for (query, expected) in cases {
        let rows = rows_of(&tables.sql(&format!("SELECT {query}")).await?)?;
        assert_eq!(rows.join(" "), expected, "{query}");
    }
    // `SORT BY` orders the rows of each partition, not the partitions.
    let sorted = tables.sql("SELECT a FROM t GROUP BY a SORT BY max(b) DESC");
    let mut rows = rows_of(&sorted.await?)?;
    rows.sort();
    assert_eq!(rows, ["1", "3", "5"]);
    for key in ["b", "max(b) + b"] {
        let query = format!("SELECT a FROM t GROUP BY a ORDER BY {key}");
        let error = tables.sql(&query).await.err().map(|x| x.to_string());
        let error = error.unwrap_or_default();
        assert!(
            error.contains("name `b` cannot be resolved"),
            "{key}: {error}"
        );
    }
    Ok(())
}
