//! Items of arrays at an index that a query computes. The expected rows are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

async fn rows(tables: &Tables, ansi_mode: bool, sql: &str) -> Result<Vec<String>> {
    let config = PlanConfig {
        ansi_mode,
        ..Default::default()
    };
    rows_of(&tables.sql_with_config(sql, config).await?)
}

async fn assert_rows(tables: &Tables, ansi_mode: bool, cases: &[(&str, &[&str])]) -> Result<()> {
    for (sql, expected) in cases {
        assert_eq!(rows(tables, ansi_mode, sql).await?, *expected, "{sql}");
    }
    Ok(())
}

async fn assert_fails(tables: &Tables, ansi_mode: bool, cases: &[(&str, &str)]) -> Result<()> {
    for (sql, expected) in cases {
        match rows(tables, ansi_mode, sql).await {
            Ok(rows) => return Err(format!("{sql} gave {rows:?}").into()),
            Err(error) => assert!(error.to_string().contains(expected), "{sql}: {error}"),
        }
    }
    Ok(())
}

const ROWS: &str = "FROM VALUES (1, array(1, 2, 3), 0), (2, array(4), NULL), (3, NULL, 1) AS t(id, a, i) ORDER BY id";

#[test]
fn the_index_of_an_item_is_any_integer() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (expression, expected) in [
            ("a[i]", ["1", "", ""]),
            ("a[i + 1]", ["2", "", ""]),
            ("a[CAST(i AS BIGINT)]", ["1", "", ""]),
            ("a[CAST(i AS TINYINT)]", ["1", "", ""]),
            ("a[size(a) - 1]", ["3", "4", ""]),
            ("a[(SELECT 0)]", ["1", "4", ""]),
            ("transform(a, (x, n) -> a[n] - x)[0]", ["0", "0", ""]),
            ("get(a, i)", ["1", "", ""]),
            ("get(a, '1')", ["2", "", ""]),
            ("get(a, id)", ["2", "", ""]),
            ("element_at(a, i + 1)", ["1", "", ""]),
            ("element_at(a, -1)", ["3", "4", ""]),
            ("try_element_at(a, id + 1)", ["2", "", ""]),
        ] {
            let sql = format!("SELECT {expression} {ROWS}");
            assert_eq!(rows(&tables, true, &sql).await?, expected, "{sql}");
        }
        assert_rows(
            &tables,
            true,
            &[
                ("SELECT a[i][i + 1], a[0][1] FROM VALUES (array(array(1, 2), array(3)), 0) t(a, i)", &["2|2"]),
                ("SELECT a[i].x AS b, a[i]['x'] AS c FROM VALUES (array(named_struct('x', 5)), 0) t(a, i)", &["5|5"]),
                ("SELECT split(s, ',')[i] FROM VALUES ('a,b,c', 2) t(s, i)", &["c"]),
                ("SELECT max(a)[0], array_agg(i)[min(i)] FROM VALUES (array(1, 2), 0), (array(3), 0) t(a, i)", &["3|0"]),
                ("SELECT a[i], count(*) FROM VALUES (array(1, 2), 0), (array(1), 0) t(a, i) GROUP BY a[i]", &["1|2"]),
                ("SELECT i FROM VALUES (array(3, 1), 0), (array(1, 2), 1) t(a, i) ORDER BY a[i]", &["1", "0"]),
                ("SELECT i FROM VALUES (array(3, 1), 0), (array(1, 2), 1) t(a, i) WHERE a[i] = 2", &["1"]),
                ("SELECT b, a[b] FROM (SELECT array(1, 2) AS a, 1 AS b)", &["1|2"]),
                ("SELECT 1 AS b, a[b] FROM VALUES (array(1, 2)) t(a)", &["1|2"]),
                ("SELECT string(a[i]), typeof(a[i]) FROM VALUES (array(INTERVAL 1 DAY), 0) t(a, i)", &["INTERVAL '1' DAY|interval day"]),
                // An index is computed once for each row.
                ("SELECT count(*) FROM (SELECT a[CAST(floor(rand() * 3) AS INT)] AS x FROM (SELECT array(0, 1, 2) AS a FROM range(1000))) WHERE x IS NULL", &["0"]),
                ("SELECT CASE WHEN size(a) > 1 THEN a[1] ELSE -1 END FROM VALUES (1, array(1, 2)), (2, array(1)) t(id, a) ORDER BY id", &["2", "-1"]),
            ],
        )
        .await
    })
}

#[test]
fn an_index_beyond_the_array_fails_with_ansi_mode() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        let past = "FROM VALUES (array(1, 2), 2) t(a, i)";
        let item = format!("SELECT a[i] {past}");
        let element = format!("SELECT element_at(a, i + 1) {past}");
        let zero = format!("SELECT element_at(a, i - 2) {past}");
        let try_zero = format!("SELECT try_element_at(a, i - 2) {past}");
        let negative = format!("SELECT a[-1], a[i - 3] {past}");
        let of_zero = "[INVALID_INDEX_OF_ZERO] The index 0 is invalid";
        assert_fails(
            &tables,
            true,
            &[
                (&item, "[INVALID_ARRAY_INDEX] The index 2 is out of bounds. The array has 2 elements. Use the SQL function `get()`"),
                (&negative, "[INVALID_ARRAY_INDEX] The index -1 is out of bounds"),
                (&element, "[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index 3 is out of bounds. The array has 2 elements. Use `try_element_at`"),
                (&zero, of_zero),
                (&try_zero, of_zero),
            ],
        )
        .await?;
        assert_fails(&tables, false, &[(&zero, of_zero), (&try_zero, of_zero)]).await?;
        assert_rows(
            &tables,
            false,
            &[(&item, &[""]), (&negative, &["|"]), (&element, &[""])],
        )
        .await?;
        let tolerant = format!(
            "SELECT get(a, i), get(a, -1), try_element_at(a, 5), try_element_at(a, -2) {past}"
        );
        for ansi_mode in [true, false] {
            assert_rows(&tables, ansi_mode, &[(&tolerant, &["|||1"])]).await?;
        }
        Ok(())
    })
}

#[test]
fn brackets_need_an_index_or_a_name() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        assert_rows(
            &tables,
            true,
            &[
                ("SELECT s['a'], m[k] FROM VALUES (named_struct('a', 1), map('x', 2), 'x') t(s, m, k)", &["1|2"]),
                ("SELECT string(a['x']) AS b, string(a['X']) AS c, string(a.x) AS d FROM VALUES (array(named_struct('x', 1), NULL)) t(a)", &["[1, null]|[1, null]|[1, null]"]),
            ],
        )
        .await?;
        let wrong_index = "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]";
        for ansi_mode in [true, false] {
            assert_fails(
                &tables,
                ansi_mode,
                &[
                    ("SELECT a[1.0D] FROM VALUES (array(1, 2)) t(a)", wrong_index),
                    ("SELECT a['1'] FROM VALUES (array(1, 2)) t(a)", wrong_index),
                    ("SELECT a[true] FROM VALUES (array(1, 2)) t(a)", wrong_index),
                    (
                        "SELECT element_at(a, '1') FROM VALUES (array(1, 2)) t(a)",
                        wrong_index,
                    ),
                    (
                        "SELECT s[i] FROM VALUES (named_struct('a', 1), 'a') t(s, i)",
                        "[INVALID_EXTRACT_FIELD_TYPE]",
                    ),
                    (
                        "SELECT s[0] FROM VALUES (named_struct('a', 1)) t(s)",
                        "[INVALID_EXTRACT_FIELD_TYPE]",
                    ),
                    (
                        "SELECT a['zz'] FROM VALUES (array(named_struct('x', 1))) t(a)",
                        "[FIELD_NOT_FOUND]",
                    ),
                    (
                        "SELECT i[0] FROM VALUES (1) t(i)",
                        "[INVALID_EXTRACT_BASE_FIELD_TYPE]",
                    ),
                    (
                        "SELECT v[0] FROM VALUES (parse_json('[1]')) t(v)",
                        "[INVALID_EXTRACT_BASE_FIELD_TYPE]",
                    ),
                    (
                        "SELECT a[zz] FROM VALUES (array(1)) t(a)",
                        "[UNRESOLVED_COLUMN.WITH_SUGGESTION]",
                    ),
                ],
            )
            .await?;
        }
        Ok(())
    })
}
