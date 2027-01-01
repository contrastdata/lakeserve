//! `approx_count_distinct` by type and by the error it may have. The expected values and errors
//! are Spark 4.1.1's.

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn rows(tables: &Tables, sql: &str) -> Result<Vec<String>> {
    (tables.sql(sql).await)
        .and_then(|batches| rows_of(&batches))
        .map_err(|error| format!("{sql}: {error}").into())
}

const VALUES: &str = "(VALUES \
    (1, true, 1.5F, 1.5D, 1.10, 'a', X'01', DATE'2020-01-01', TIMESTAMP'2020-01-01 00:00:00', \
     INTERVAL '1' DAY, array(1), named_struct('x', 1), TINYINT(1)), \
    (2, false, 0.0F, -0.0D, 2.20, 'b', X'02', DATE'2020-01-02', TIMESTAMP'2020-01-02 00:00:00', \
     INTERVAL '2' DAY, array(2), named_struct('x', 2), TINYINT(1)), \
    (2, NULL, -0.0F, 0.0D, 2.20, 'B', X'02', NULL, TIMESTAMP'2020-01-02 00:00:00', \
     INTERVAL '48' HOUR, array(1), named_struct('x', 1), NULL), \
    (NULL, NULL, float('nan'), double('nan'), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
     NULL)) AS t(i, b, f, d, dec, s, bin, dt, ts, iv, a, st, ti)";

#[test]
fn values_of_every_type_are_counted() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (column, expected) in [
            ("i", 2),
            ("b", 2),
            // Both zeros are one value, and so is NaN.
            ("f", 3),
            ("d", 3),
            ("dec", 2),
            ("s", 3),
            ("bin", 2),
            ("dt", 2),
            ("ts", 2),
            ("iv", 2),
            ("a", 2),
            ("st", 2),
            ("ti", 1),
            ("NULL", 0),
            ("DISTINCT i", 2),
        ] {
            // Groups hash their values in other code than a whole table does.
            for query in [
                format!("SELECT approx_count_distinct({column}) FROM {VALUES}"),
                format!("SELECT approx_count_distinct({column}) FROM {VALUES} GROUP BY abs(0)"),
            ] {
                let counted = rows(&tables, &query).await?;
                assert_eq!(counted, [expected.to_string()], "{query}");
            }
        }
        Ok(())
    })
}

#[test]
fn counts_have_the_error_asked_for() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            ("SELECT approx_count_distinct(i, 0.39) FROM t", &["2"][..]),
            ("SELECT approx_count_distinct(d, 1e-9) FROM t", &["3"]),
            (
                "SELECT approx_count_distinct(s, 0.001D) FILTER (WHERE i > 1) FROM t",
                &["2"],
            ),
            (
                "SELECT i, approx_count_distinct(d) OVER (PARTITION BY i) FROM t ORDER BY i",
                &["|1", "1|1", "2|1", "2|1"],
            ),
            (
                "SELECT i, approx_count_distinct(d, 0.001) OVER (ORDER BY i) FROM t ORDER BY i",
                &["|1", "1|2", "2|3", "2|3"],
            ),
            // The sketch has an error of 0.8%: a count that is to be closer is exact.
            (
                "SELECT approx_count_distinct(id, 0.001) FROM range(100000)",
                &["100000"],
            ),
            (
                "SELECT abs(approx_count_distinct(id, 0.05) - 100000) BETWEEN 1 AND 5000 \
                 FROM range(100000)",
                &["true"],
            ),
        ] {
            let query = query.replace("FROM t", &format!("FROM {VALUES}"));
            assert_eq!(rows(&tables, &query).await?, expected, "{query}");
        }
        let literal = "The second argument of approx_count_distinct should be a double literal.";
        let range = "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE]";
        for (arguments, expected) in [
            ("i, 1", literal),
            ("i, NULL", literal),
            ("i, d", literal),
            ("i, '0.1'", literal),
            ("i, 0.05 + 0.01", literal),
            ("i, 0.4", range),
            ("i, 1D", range),
            ("i, 0.0", range),
            ("i, -0.1", range),
            ("i, 0.1, 2", "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION]"),
            ("", "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION]"),
        ] {
            let query = format!("SELECT approx_count_distinct({arguments}) FROM {VALUES}");
            match rows(&tables, &query).await {
                Ok(rows) => return Err(format!("{arguments} gives {rows:?}").into()),
                Err(error) => assert!(error.to_string().contains(expected), "{error}"),
            }
        }
        Ok(())
    })
}
