//! Rows of `PIVOT` and `UNPIVOT`, which are those Spark 4.1.1 returns.

use super::tables::{Result, Tables, rows_of};

async fn sorted_rows(tables: &Tables, clause: &str) -> Result<Vec<String>> {
    // `id` is never NULL and the other columns may be, so their types differ in that.
    let sql = format!(
        "WITH t AS (SELECT * FROM VALUES (1, 10, CAST(NULL AS INT), 30L, 'p'), \
         (2, NULL, 21, NULL, NULL), (3, 12, 22, NULL, 'q') AS t(id, a, b, c, s)) \
         SELECT * FROM t {clause}"
    );
    let mut rows = rows_of(&tables.sql(&sql).await?)?;
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn unpivot_drops_nulls_unless_told_and_takes_aliases_and_several_values() -> Result<()> {
    let tables = Tables::new()?;
    for (clause, expected) in [
        (
            "UNPIVOT (v FOR k IN (a, b))",
            vec!["1|30|p|a|10", "2|||b|21", "3||q|a|12", "3||q|b|22"],
        ),
        (
            "UNPIVOT EXCLUDE NULLS (v FOR k IN (a, b))",
            vec!["1|30|p|a|10", "2|||b|21", "3||q|a|12", "3||q|b|22"],
        ),
        (
            "UNPIVOT INCLUDE NULLS (v FOR k IN (a, b))",
            vec![
                "1|30|p|a|10",
                "1|30|p|b|",
                "2|||a|",
                "2|||b|21",
                "3||q|a|12",
                "3||q|b|22",
            ],
        ),
        (
            "UNPIVOT (v FOR k IN (a AS first, b second, c))",
            vec![
                "1|p|c|30",
                "1|p|first|10",
                "2||second|21",
                "3|q|first|12",
                "3|q|second|22",
            ],
        ),
        (
            "UNPIVOT (v FOR k IN (t.a, t.b AS z))",
            vec!["1|30|p|a|10", "2|||z|21", "3||q|a|12", "3||q|z|22"],
        ),
        (
            "UNPIVOT ((x, y) FOR k IN ((id, a), (b, c)))",
            vec![
                "p|b_c||30",
                "p|id_a|1|10",
                "q|b_c|22|",
                "q|id_a|3|12",
                "|b_c|21|",
                "|id_a|2|",
            ],
        ),
        (
            "UNPIVOT INCLUDE NULLS ((x, y) FOR k IN ((a, s) AS one, (c, s) two))",
            vec![
                "1||one|10|p",
                "1||two|30|p",
                "2|21|one||",
                "2|21|two||",
                "3|22|one|12|q",
                "3|22|two||q",
            ],
        ),
    ] {
        assert_eq!(sorted_rows(&tables, clause).await?, expected, "{clause}");
    }
    for (clause, error) in [
        (
            "UNPIVOT (v FOR k IN (a, s))",
            "UNPIVOT_VALUE_DATA_TYPE_MISMATCH",
        ),
        (
            "UNPIVOT ((x, y) FOR k IN ((a, b), (c)))",
            "UNPIVOT_VALUE_SIZE_MISMATCH",
        ),
    ] {
        let result = sorted_rows(&tables, clause).await;
        assert!(
            result
                .as_ref()
                .is_err_and(|e| e.to_string().contains(error)),
            "{clause}: {result:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn pivot_takes_one_column_or_several() -> Result<()> {
    let tables = Tables::new()?;
    for (clause, expected) in [
        (
            "PIVOT (sum(a) FOR id IN (1, 2 AS two))",
            vec!["21||||", "22||q||", "|30|p|10|"],
        ),
        (
            "PIVOT (sum(a) AS n, count(*) AS c FOR (id, b) IN ((2, 21) AS p, (3, 22)))",
            vec!["30|p||||", "|q|||12|1", "|||1||"],
        ),
    ] {
        assert_eq!(sorted_rows(&tables, clause).await?, expected, "{clause}");
    }
    Ok(())
}

#[tokio::test]
async fn unpivoted_intervals_have_all_their_units() -> Result<()> {
    let tables = Tables::new()?;
    let sql = "SELECT n, string(v), typeof(v) FROM (SELECT INTERVAL '1' DAY AS a, \
        INTERVAL '2' HOUR AS b) UNPIVOT (v FOR n IN (a, b))";
    let mut rows = rows_of(&tables.sql(sql).await?)?;
    rows.sort();
    let expected = [
        "a|INTERVAL '1 00' DAY TO HOUR|interval day to hour",
        "b|INTERVAL '0 02' DAY TO HOUR|interval day to hour",
    ];
    assert_eq!(rows, expected);
    Ok(())
}
