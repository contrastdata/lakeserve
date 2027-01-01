//! The functions that pandas on Spark calls by name. The expected values are Spark 4.2.0's, apart
//! from products of DOUBLEs, which Spark computes from logarithms.

use super::tables::{Result, Tables, on_server_stack, rows_of};

const ROWS: &str = "VALUES (1, 'a', 1.0D, 2.0D, 1), (2, 'a', 2.0D, 1.0D, 2), (3, 'a', 4.0D, 7.0D, 2), \
    (4, 'a', NULL, 3.0D, NULL), (5, 'b', 5.0D, 5.0D, 3), (6, 'b', 5.0D, 5.0D, 3), \
    (7, 'b', 9.0D, NULL, 4), (8, 'c', 3.0D, 1.0D, 5), (9, 'd', NULL, NULL, NULL), \
    (10, 'g', 1D, 0D, 1), (11, 'g', 2D, 0D, 1), (12, 'g', 5D, 0D, 1), (13, 'g', -3D, 0D, 1), \
    (14, 'g', 8D, 0D, 1) AS t(id, g, x, y, i)";

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

/// The numbers of a row, of which Spark's last digits can differ.
fn rounded(row: &str) -> String {
    let round = |text: &str| match text.parse::<f64>() {
        Ok(number) if number.is_finite() => format!("{number:.12}"),
        _ => text.to_string(),
    };
    row.split('|').map(round).collect::<Vec<_>>().join("|")
}

#[test]
fn aggregates_of_groups() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (call, expected) in [
            (
                "pandas_stddev(x, 1)",
                [
                    "1.5275252316519465",
                    "2.3094010767585034",
                    "",
                    "",
                    "4.159326868617084",
                ],
            ),
            (
                "pandas_var(x, 0)",
                [
                    "1.5555555555555554",
                    "3.555555555555556",
                    "0.0",
                    "",
                    "13.84",
                ],
            ),
            (
                "pandas_skew(x)",
                [
                    "0.935219529582826",
                    "1.732050807568876",
                    "",
                    "",
                    "-0.05003032753189775",
                ],
            ),
            ("pandas_kurt(x)", ["", "", "", "", "-0.17474690099903256"]),
            (
                "pandas_covar(x, y, 1)",
                ["4.333333333333334", "0.0", "", "", "0.0"],
            ),
            (
                "pandas_mode(x, true)",
                [
                    "[1.0, 2.0, 4.0]",
                    "[5.0]",
                    "[3.0]",
                    "[]",
                    "[-3.0, 1.0, 2.0, 5.0, 8.0]",
                ],
            ),
            ("pandas_mode(i, true)", ["[2]", "[3]", "[5]", "[]", "[1]"]),
            (
                "pandas_product(x, true)",
                ["8.0", "225.0", "3.0", "1.0", "-240.0"],
            ),
            (
                "pandas_product(x, false)",
                ["", "225.0", "3.0", "", "-240.0"],
            ),
            ("pandas_product(i, true)", ["4", "36", "5", "1", "1"]),
            (
                "collect_top_k(x, 2, true)",
                ["[1.0, 2.0]", "[5.0, 5.0]", "[3.0]", "[]", "[-3.0, 1.0]"],
            ),
            (
                "collect_top_k(x, 2, false)",
                ["[4.0, 2.0]", "[9.0, 5.0]", "[3.0]", "[]", "[8.0, 5.0]"],
            ),
        ] {
            let query = format!("SELECT {call} FROM {ROWS} GROUP BY g ORDER BY g");
            let found = rows(&tables, &query).await?;
            let found = found.iter().map(|row| rounded(row)).collect::<Vec<_>>();
            assert_eq!(found, expected.map(rounded), "{query}");
        }
        Ok(())
    })
}

#[test]
fn functions_over_windows() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let ordered = "FROM VALUES (1, 1.0D), (2, NULL), (3, 4.0D), (4, NULL), (5, NULL), \
                       (6, 2.0D), (7, -1.0D) AS t(k, x) ORDER BY k";
        for (call, expected) in [
            (
                "ewm(x, 0.5, true)",
                [
                    "1.0",
                    "1.0",
                    "3.0",
                    "3.0",
                    "3.0",
                    "2.4285714285714284",
                    "0.6",
                ],
            ),
            (
                "ewm(x, 0.5, false)",
                [
                    "1.0",
                    "1.0",
                    "3.4",
                    "3.4",
                    "3.4",
                    "2.189189189189189",
                    "0.16831683168316833",
                ],
            ),
            ("null_index(x)", ["0", "1", "0", "1", "2", "0", "0"]),
        ] {
            let query = format!("SELECT {call} OVER (ORDER BY k) {ordered}");
            let found = rows(&tables, &query).await?;
            let found = found.iter().map(|row| rounded(row)).collect::<Vec<_>>();
            assert_eq!(found, expected.map(rounded), "{query}");
        }
        let query = format!(
            "SELECT pandas_kurt(x) OVER (PARTITION BY g ORDER BY id ROWS 3 PRECEDING) AS r \
             FROM {ROWS} ORDER BY id"
        );
        let found = rows(&tables, &query).await?;
        assert_eq!(
            [&found[12], &found[13]].map(|row| rounded(row)),
            ["1.1656663364605766", "-0.15289256198347445"].map(rounded)
        );
        Ok(())
    })
}

#[test]
fn sequences_and_other_scalars() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            // The numbers have no gaps, in the order of the rows of all partitions.
            (
                "SELECT n, id FROM (SELECT distributed_sequence_id(true) AS n, id \
                 FROM range(0, 100, 1, 4) WHERE id % 7 = 0) WHERE n > 10 ORDER BY n",
                vec!["11|77", "12|84", "13|91", "14|98"],
            ),
            (
                "SELECT sum(n), max(n), sum(abs(n - id)) FROM \
                 (SELECT distributed_sequence_id(true) AS n, id FROM range(0, 1000, 1, 4))",
                vec!["499500|999|0"],
            ),
            ("SELECT distributed_sequence_id(true) FROM range(0)", vec![]),
            (
                "SELECT timestamp_ntz_to_long(TIMESTAMP_NTZ'2024-01-02 03:04:05.678'), \
                 timestamp_ntz_to_long(TIMESTAMP_NTZ'1969-12-31 23:59:59.5')",
                vec!["1704164645|-1"],
            ),
            (
                "SELECT avg(t), sum(t), typeof(avg(t)) FROM VALUES (TIMESTAMP'2024-01-01 12:00:00'), \
                 (TIMESTAMP'2024-01-01 12:00:00.5') AS t(t)",
                vec!["1704110400.25|3408220800.5|double"],
            ),
        ] {
            let found = rows(&tables, query).await?;
            assert_eq!(found, expected, "{query}");
        }
        for query in [
            "SELECT sum(t) FROM VALUES (TIMESTAMP_NTZ'2024-01-01 00:00:00') AS t(t)",
            "SELECT avg(t) FROM VALUES (DATE'2024-01-01') AS t(t)",
        ] {
            assert!(rows(&tables, query).await.is_err(), "{query}");
        }
        Ok(())
    })
}
