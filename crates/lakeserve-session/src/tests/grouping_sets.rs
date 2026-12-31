//! Rows of `GROUPING SETS`, `ROLLUP` and `CUBE`, which are those Spark 4.1.1 returns.

use super::tables::{Result, Tables, rows_of};

const ROWS: &str = "VALUES (1, 2, 3), (1, NULL, 4), (NULL, NULL, 5), (2, 2, 6) AS t(a, b, v)";

async fn sorted_rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    let mut rows = rows_of(&tables.sql(sql).await?)?;
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn grouping_sets_nest_and_hold_bare_expressions_and_columns_of_several() -> Result<()> {
    let tables = Tables::new()?;
    for (grouping, expected) in [
        (
            "GROUPING SETS (a, b)",
            vec!["1||1|7", "2||1|6", "|2|2|9", "||1|5", "||2|9"],
        ),
        (
            "GROUPING SETS (a, (a, b), ())",
            vec![
                "1|2|0|3", "1||0|4", "1||1|7", "2|2|0|6", "2||1|6", "||0|5", "||1|5", "||3|18",
            ],
        ),
        (
            "GROUPING SETS (ROLLUP (a, b), b)",
            vec![
                "1|2|0|3", "1||0|4", "1||1|7", "2|2|0|6", "2||1|6", "|2|2|9", "||0|5", "||1|5",
                "||2|9", "||3|18",
            ],
        ),
        (
            "GROUPING SETS (CUBE (a, b), a)",
            vec![
                "1|2|0|3", "1||0|4", "1||1|7", "1||1|7", "2|2|0|6", "2||1|6", "2||1|6", "|2|2|9",
                "||0|5", "||1|5", "||1|5", "||2|9", "||3|18",
            ],
        ),
        (
            "GROUPING SETS (GROUPING SETS (a, ROLLUP (b)), (b, a))",
            vec![
                "1|2|0|3", "1||0|4", "1||1|7", "2|2|0|6", "2||1|6", "|2|2|9", "||0|5", "||1|5",
                "||2|9", "||3|18",
            ],
        ),
        (
            "ROLLUP ((a, b))",
            vec!["1|2|0|3", "1||0|4", "2|2|0|6", "||0|5", "||3|18"],
        ),
        (
            "ROLLUP (b, (a, b))",
            vec![
                "1|2|0|3", "1||0|4", "2|2|0|6", "|2|1|9", "||0|5", "||1|9", "||3|18",
            ],
        ),
        (
            "CUBE ((a, b), b)",
            vec![
                "1|2|0|3", "1|2|0|3", "1||0|4", "1||0|4", "2|2|0|6", "2|2|0|6", "|2|2|9", "||0|5",
                "||0|5", "||2|9", "||3|18",
            ],
        ),
        (
            "a, GROUPING SETS (ROLLUP (b))",
            vec![
                "1|2|0|3", "1||0|4", "1||1|7", "2|2|0|6", "2||1|6", "||0|5", "||1|5",
            ],
        ),
        (
            "a, b GROUPING SETS (a, (a, b))",
            vec![
                "1|2|0|3", "1||0|4", "1||1|7", "2|2|0|6", "2||1|6", "||0|5", "||1|5",
            ],
        ),
        (
            "GROUPING SETS (1, ROLLUP (2))",
            vec!["1||1|7", "2||1|6", "|2|2|9", "||1|5", "||2|9", "||3|18"],
        ),
    ] {
        let sql =
            format!("SELECT a, b, grouping_id() AS g, sum(v) AS s FROM {ROWS} GROUP BY {grouping}");
        assert_eq!(sorted_rows(&tables, &sql).await?, expected, "{grouping}");
    }
    Ok(())
}

/// Without input rows, even the grand total of an empty grouping set is missing, as in Spark. The
/// SQL standard, PostgreSQL and DuckDB return a row for it.
#[tokio::test]
async fn grouping_sets_over_no_rows_return_no_grand_total() -> Result<()> {
    let tables = Tables::new()?;
    let counted =
        |grouping: &str| format!("SELECT count(*) AS n FROM {ROWS} WHERE v > 100 {grouping}");
    for grouping in [
        "ROLLUP (a, b)",
        "CUBE (a, b)",
        "GROUPING SETS (())",
        "GROUPING SETS ((a), ())",
        "GROUPING SETS (ROLLUP (a), b)",
        "ROLLUP ((a, b))",
        "a, b WITH ROLLUP",
    ] {
        let sql = counted(&format!("GROUP BY {grouping}"));
        assert_eq!(
            sorted_rows(&tables, &sql).await?,
            Vec::<String>::new(),
            "{grouping}"
        );
    }
    // An aggregate without a grouping returns its row, also beside grouping sets.
    assert_eq!(sorted_rows(&tables, &counted("")).await?, ["0"]);
    let both = format!(
        "{} UNION ALL {}",
        counted("GROUP BY ROLLUP (a)"),
        counted("")
    );
    assert_eq!(sorted_rows(&tables, &both).await?, ["0"]);
    Ok(())
}

/// The bits of `grouping_id()` follow the grouping as written, whatever sets it expands to.
#[tokio::test]
async fn grouping_ids_number_the_columns_as_written() -> Result<()> {
    let tables = Tables::new()?;
    for (grouping, expected) in [
        (
            "ROLLUP (a), b",
            vec![
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "2|1|0|2", "2|1|0|2",
            ],
        ),
        (
            "a, ROLLUP (b)",
            vec![
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "1|0|1|1", "1|0|1|1", "1|0|1|2",
            ],
        ),
        (
            "ROLLUP (b), a",
            vec![
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "2|0|1|1", "2|0|1|1", "2|0|1|2",
            ],
        ),
        (
            "CUBE (a, b), v",
            vec![
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "2|0|1|1", "2|0|1|1", "2|0|1|1",
                "2|0|1|1", "4|1|0|1", "4|1|0|1", "4|1|0|1", "4|1|0|1", "6|1|1|1", "6|1|1|1",
                "6|1|1|1", "6|1|1|1",
            ],
        ),
        (
            "ROLLUP (a), CUBE (b)",
            vec![
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "1|0|1|1", "1|0|1|1", "1|0|1|2",
                "2|1|0|2", "2|1|0|2", "3|1|1|4",
            ],
        ),
        (
            "GROUPING SETS ((a), (b)), v",
            vec![
                "2|0|1|1", "2|0|1|1", "2|0|1|1", "2|0|1|1", "4|1|0|1", "4|1|0|1", "4|1|0|1",
                "4|1|0|1",
            ],
        ),
        (
            "ROLLUP (a), ROLLUP (a, b)",
            vec![
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1",
                "0|0|0|1", "1|0|1|1", "1|0|1|1", "1|0|1|1", "1|0|1|1", "1|0|1|1", "1|0|1|1",
                "1|0|1|2", "1|0|1|2", "1|0|1|2", "3|1|1|4",
            ],
        ),
        (
            "ROLLUP (a, b, a)",
            vec![
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1",
                "0|0|0|1", "1|0|1|1", "1|0|1|1", "1|0|1|2", "3|1|1|4",
            ],
        ),
        (
            "CUBE (a, b, a)",
            vec![
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1",
                "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "0|0|0|1", "1|0|1|1", "1|0|1|1",
                "1|0|1|1", "1|0|1|1", "1|0|1|1", "1|0|1|1", "1|0|1|2", "1|0|1|2", "1|0|1|2",
                "2|1|0|2", "2|1|0|2", "3|1|1|4",
            ],
        ),
    ] {
        let sql = format!(
            "SELECT grouping_id(), grouping(a), grouping(b), count(*) FROM {ROWS} \
             GROUP BY {grouping}"
        );
        assert_eq!(sorted_rows(&tables, &sql).await?, expected, "{grouping}");
    }
    for (query, expected) in [
        (
            "SELECT a, b, count(*) FROM t GROUP BY ROLLUP (a), b HAVING grouping_id() = 2 ORDER BY b",
            vec!["||2", "|2|2"],
        ),
        (
            "SELECT a, b, count(*) FROM t GROUP BY ROLLUP (a), b ORDER BY grouping_id() DESC, a, b LIMIT 3",
            vec!["||2", "|2|2", "||1"],
        ),
        (
            "SELECT a, b, count(*) FROM t GROUP BY ROLLUP (a), b HAVING grouping(a) = 1 ORDER BY grouping_id(a, b), b DESC",
            vec!["|2|2", "||2"],
        ),
        (
            "SELECT a, b, v FROM t GROUP BY GROUPING SETS ((a), (b)), v ORDER BY grouping_id(), v LIMIT 5",
            vec!["1||3", "1||4", "||5", "2||6", "|2|3"],
        ),
    ] {
        let sql = query.replace("FROM t", &format!("FROM {ROWS}"));
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, expected, "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn a_column_grouped_by_position_is_found_under_its_own_name_too() -> Result<()> {
    let tables = Tables::new()?;
    for (query, expected) in [
        (
            "SELECT a AS g, a + 1, sum(v) FROM t GROUP BY 1",
            vec!["1|2|7", "2|3|6", "||5"],
        ),
        (
            "SELECT a AS g, row_number() OVER (PARTITION BY a ORDER BY sum(v) DESC, b), sum(v) \
             FROM t GROUP BY 1, b",
            vec!["1|1|4", "1|2|3", "2|1|6", "|1|5"],
        ),
        (
            "SELECT a + 1 AS g, (a + 1) * 2, sum(v) FROM t GROUP BY 1 HAVING a + 1 > 2",
            vec!["3|6|6"],
        ),
        (
            "SELECT a AS g, a + 1, sum(v) FROM t GROUP BY ROLLUP (1)",
            vec!["1|2|7", "2|3|6", "||18", "||5"],
        ),
    ] {
        let sql = format!("WITH t AS (SELECT * FROM {ROWS}) {query}");
        assert_eq!(sorted_rows(&tables, &sql).await?, expected, "{query}");
    }
    Ok(())
}
