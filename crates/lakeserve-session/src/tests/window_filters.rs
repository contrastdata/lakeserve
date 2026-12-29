//! `FILTER` on aggregate functions over windows. The rows are those of Spark 4.3.

use super::tables::{Result, Tables, rows_of};

const ROWS: &str = "WITH t AS (SELECT * FROM VALUES (1, 1, 10, 'a'), (1, 2, NULL, 'b'), \
     (1, 3, 30, 'c'), (1, 4, 40, 'a'), (2, 1, NULL, 'd'), (2, 2, 20, NULL), (2, 3, 5, 'e'), \
     (3, 1, 7, 'x') AS t(g, o, x, s))";

/// The values of `value` in the order of the rows, a space between them.
async fn values(value: &str) -> Result<String> {
    let sql = format!("{ROWS} SELECT to_json(struct({value} AS v)) FROM t ORDER BY g, o");
    let rows = rows_of(&Tables::new()?.sql(&sql).await?)?;
    Ok(rows
        .iter()
        .map(|row| {
            let value = row
                .strip_prefix("{\"v\":")
                .and_then(|x| x.strip_suffix('}'));
            value.unwrap_or("-")
        })
        .collect::<Vec<_>>()
        .join(" "))
}

/// The frames count all rows, and the functions only those that match.
#[tokio::test]
async fn aggregates_over_windows_skip_the_rows_that_do_not_match() -> Result<()> {
    for (function, running, sliding) in [
        (
            "count(*) FILTER (WHERE o <> 2)",
            "1 1 2 3 1 1 2 1",
            "1 2 2 2 1 2 1 1",
        ),
        (
            "sum(x) FILTER (WHERE x > 5)",
            "10 10 40 80 - 20 20 7",
            "10 40 70 70 20 20 20 7",
        ),
        (
            "avg(x) FILTER (WHERE o <> 2)",
            "10.0 10.0 20.0 26.666666666666668 - - 5.0 7.0",
            "10.0 20.0 35.0 35.0 - 5.0 5.0 7.0",
        ),
        (
            "min(x) FILTER (WHERE s = 'a' OR x IS NULL)",
            "10 10 10 10 - - - -",
            "10 10 40 40 - - - -",
        ),
        (
            "first_value(x) FILTER (WHERE o <> 2)",
            "10 10 10 10 - - - 7",
            "10 10 30 30 - - 5 7",
        ),
        (
            "first_value(x) FILTER (WHERE s = 'a' OR x IS NULL)",
            "10 10 10 10 - - - -",
            "10 10 - 40 - - - -",
        ),
        (
            "last_value(x) FILTER (WHERE s = 'a' OR x IS NULL)",
            "10 - - 40 - - - -",
            "- - 40 40 - - - -",
        ),
        (
            "first(x) FILTER (WHERE o <> 2) IGNORE NULLS",
            "10 10 10 10 - - 5 7",
            "10 10 30 30 - 5 5 7",
        ),
        (
            "collect_list(x) FILTER (WHERE x > 5)",
            "[10] [10] [10,30] [10,30,40] [] [20] [20] [7]",
            "[10] [10,30] [30,40] [30,40] [20] [20] [20] [7]",
        ),
        (
            "count_if(x>10) FILTER (WHERE o <> 2)",
            "0 0 1 2 0 0 0 0",
            "0 1 2 2 0 0 0 0",
        ),
        (
            "max_by(s,x) FILTER (WHERE o <> 2)",
            r#""a" "a" "c" "a" - - "e" "x""#,
            r#""a" "c" "a" "a" - "e" "e" "x""#,
        ),
        (
            "string_agg(s,',') FILTER (WHERE o <> 2)",
            r#""a" "a" "a,c" "a,c,a" "d" "d" "d,e" "x""#,
            r#""a" "a,c" "c,a" "c,a" "d" "d,e" "e" "x""#,
        ),
    ] {
        for (frame, expected) in [
            ("", running),
            ("ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING", sliding),
        ] {
            let value = format!("{function} OVER (PARTITION BY g ORDER BY o {frame})");
            assert_eq!(values(&value).await?, expected, "{value}");
        }
    }
    Ok(())
}

/// The arguments are not computed in the rows that do not match.
#[tokio::test]
async fn filters_guard_the_arguments_of_a_window_aggregate() -> Result<()> {
    for (value, expected) in [
        (
            "sum(10 / (o - 1)) FILTER (WHERE o > 1) OVER (PARTITION BY g ORDER BY o)",
            "- 10.0 15.0 18.333333333333332 - 10.0 15.0 -",
        ),
        (
            "max_by(s, o) FILTER (WHERE s <> 'a') OVER (PARTITION BY g)",
            "\"c\" \"c\" \"c\" \"c\" \"e\" \"e\" \"e\" \"x\"",
        ),
        (
            "sum(x) FILTER (WHERE x > (SELECT avg(x) FROM t)) OVER ()",
            "90 90 90 90 90 90 90 90",
        ),
    ] {
        assert_eq!(values(value).await?, expected, "{value}");
    }
    Ok(())
}
