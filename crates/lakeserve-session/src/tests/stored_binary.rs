//! `BINARY` columns of a table, which are read as views. The expected rows are Spark 4.1.1's.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, on_server_stack, rows_of};

/// Runs a query and gives its rows as text.
async fn rows(tables: &Tables, ansi_mode: bool, query: &str) -> Result<Vec<String>> {
    let config = PlanConfig {
        ansi_mode,
        ..Default::default()
    };
    let sql = format!("SELECT string(struct(*)) FROM ({query})");
    let mut rows = rows_of(&tables.sql_with_config(&sql, config).await?)?;
    rows.sort();
    Ok(rows)
}

#[test]
fn functions_of_strings() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables.sql("CREATE TABLE stored AS SELECT k, hll_sketch_agg(v) AS h, theta_sketch_agg(v) AS t, bitmap_construct_agg(v) AS m, encode(string(k + 7), 'utf-8') AS b FROM (SELECT 0 AS k, id AS v FROM range(50) UNION ALL SELECT 1, id FROM range(40, 90)) GROUP BY k").await?;
        for (query, expected) in [
            (
                "SELECT regexp_extract(b, '(7)', 1), regexp_extract_all(b, '(7)', 1), regexp_count(b, '7'), regexp_substr(b, '7'), regexp_like(b, '7'), b RLIKE '7', regexp_replace(b, '7', '8') FROM stored",
                vec![
                    "{, [], 0, null, false, false, 8}",
                    "{7, [7], 1, 7, true, true, 8}",
                ],
            ),
            (
                "SELECT instr(b, '7'), position('7' IN b), locate('7', b), replace(b, '7', '8'), replace('7', b, 'x'), split(b, ''), split_part(b, ',', 1), repeat(b, 2), contains(b, '7') FROM stored",
                vec![
                    "{0, 0, 0, 8, 7, [8], 8, 88, false}",
                    "{1, 1, 1, 8, x, [7], 7, 77, true}",
                ],
            ),
            (
                "SELECT url_encode(b), url_decode(b), quote(b), sentences(b), levenshtein(b, 'x'), date_format(DATE '2024-01-01', b), find_in_set(b, '7,8'), upper(b) FROM stored",
                vec![
                    "{7, 7, '7', [[7]], 1, 7, 1, 7}",
                    "{8, 8, '8', [[8]], 1, 8, 2, 8}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn functions_of_binary() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables.sql("CREATE TABLE stored AS SELECT k, hll_sketch_agg(v) AS h, theta_sketch_agg(v) AS t, bitmap_construct_agg(v) AS m, encode(string(k + 7), 'utf-8') AS b FROM (SELECT 0 AS k, id AS v FROM range(50) UNION ALL SELECT 1, id FROM range(40, 90)) GROUP BY k").await?;
        for (query, expected) in [
            (
                "SELECT concat(b, b), b || X'01', typeof(b || b), reverse(b), overlay(b PLACING X'01' FROM 1), elt(1, b, b), typeof(elt(1, b, b)), substr(b, 1, 1) FROM stored",
                vec![
                    "{77, 7, binary, 7, , 7, binary, 7}",
                    "{88, 8, binary, 8, , 8, binary, 8}",
                ],
            ),
            (
                "SELECT coalesce(b, X'01'), nvl(NULL, b), greatest(b, X'01'), if(b = X'37', b, X'01'), array(b, X'01'), array_append(array(X'01'), b), array_append(array(b), X'01'), concat(array(b), array(X'01')), map('a', b) FROM stored",
                vec![
                    "{7, 7, 7, 7, [7, ], [, 7], [7, ], [7, ], {a -> 7}}",
                    "{8, 8, 8, , [8, ], [, 8], [8, ], [8, ], {a -> 8}}",
                ],
            ),
            (
                "SELECT hash(b), md5(b), length(b), hex(b), b = X'37', b IN (X'37'), zip_with(array(b), array(X'01'), (x, y) -> concat(x, y)) FROM stored",
                vec![
                    "{-1276280174, c9f0f895fb98ab9159f51fd0297e236d, 1, 38, false, false, [8]}",
                    "{141897003, 8f14e45fceea167a5a36dedd4bea2543, 1, 37, true, true, [7]}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn reversed_binary_and_refused_binary() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables
            .sql(
                "CREATE TABLE stored AS SELECT encode(string(id + 37), 'utf-8') AS b FROM range(1)",
            )
            .await?;
        let query = "SELECT reverse(b), typeof(reverse(b)) FROM stored";
        assert_eq!(rows(&tables, true, query).await?, ["{73, binary}"]);
        for refused in [
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT str_to_map(b) FROM stored",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT get_json_object(b, '$') FROM stored",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT mask(b) FROM stored",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT collate(b, 'UTF8_BINARY') FROM stored",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn sketches_and_bitmaps() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        tables.sql("CREATE TABLE stored AS SELECT k, hll_sketch_agg(v) AS h, theta_sketch_agg(v) AS t, bitmap_construct_agg(v) AS m, encode(string(k + 7), 'utf-8') AS b FROM (SELECT 0 AS k, id AS v FROM range(50) UNION ALL SELECT 1, id FROM range(40, 90)) GROUP BY k").await?;
        for (query, expected) in [
            (
                "SELECT hll_sketch_estimate(hll_sketch_agg(b)), theta_sketch_estimate(theta_sketch_agg(b)), length(count_min_sketch(b, 0.5D, 0.5D, 1)) FROM stored",
                vec!["{2, 2, 60}"],
            ),
            (
                "SELECT hll_sketch_estimate(hll_union_agg(h)), theta_sketch_estimate(theta_union_agg(t)), theta_sketch_estimate(theta_intersection_agg(t)) FROM stored",
                vec!["{90, 90, 10}"],
            ),
            (
                "SELECT k, hll_sketch_estimate(h), theta_sketch_estimate(t), bitmap_count(m) FROM stored",
                vec!["{0, 50, 50, 50}", "{1, 50, 50, 50}"],
            ),
            (
                "SELECT k, hll_sketch_estimate(hll_union(h, h)), theta_sketch_estimate(theta_union(t, t)), theta_sketch_estimate(theta_difference(t, t)), theta_sketch_estimate(theta_intersection(t, t)) FROM stored",
                vec!["{0, 50, 50, 0, 50}", "{1, 50, 50, 0, 50}"],
            ),
            (
                "SELECT bitmap_count(bitmap_or_agg(m)), bitmap_count(bitmap_and_agg(m)) FROM stored",
                vec!["{90, 10}"],
            ),
            (
                "SELECT k, hll_sketch_estimate(hll_union_agg(h) OVER (ORDER BY k)), theta_sketch_estimate(theta_union_agg(t) OVER (ORDER BY k)) FROM stored",
                vec!["{0, 50, 50}", "{1, 90, 90}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
