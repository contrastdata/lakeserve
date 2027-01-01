//! Arguments of functions that need a cast, or that lie outside the usual range. The expected rows are Spark 4.1.1's.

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
fn old_and_far_dates() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT month('1500-01-01'), quarter('1582-10-15 13:10:15'), dayofyear(timestamp_ntz'1582-10-15 13:10:15'), dayofweek(timestamp'1582-10-15 13:10:15'), weekday('1582-10-15')",
                vec!["{1, 4, 288, 6, 4}"],
            ),
            (
                "SELECT year(timestamp_ntz'9999-12-31 23:59:59'), month(timestamp_ntz'9999-12-31 23:59:59'), day(timestamp_ntz'0001-01-01 00:00:00'), hour(timestamp_ntz'0001-01-01 05:06:07'), minute(timestamp_ntz'0001-01-01 05:06:07'), second(timestamp_ntz'0001-01-01 05:06:07'), weekofyear(timestamp_ntz'0001-01-01 05:06:07')",
                vec!["{9999, 12, 1, 5, 6, 7, 1}"],
            ),
            (
                "SELECT date_part('week', timestamp_ntz'1500-06-01 01:02:03.5'), date_part('seconds', timestamp_ntz'1500-06-01 01:02:03.5'), extract(yearofweek FROM timestamp_ntz'1500-06-01 01:02:03.5'), extract(dow_iso FROM date'1500-06-01')",
                vec!["{22, 3.500000, 1500, 5}"],
            ),
            (
                "SELECT date_trunc('month', timestamp_ntz'1500-06-11 01:02:03.5'), date_trunc('week', timestamp'9000-06-11 01:02:03.5'), trunc(date'1500-06-11', 'quarter'), last_day('1500-02-01'), date_format(timestamp_ntz'1500-06-11 01:02:03.5', 'yyyy-MM-dd HH:mm:ss.SSS')",
                vec![
                    "{1500-06-01 00:00:00, 9000-06-09 00:00:00, 1500-04-01, 1500-02-28, 1500-06-11 01:02:03.500}",
                ],
            ),
            (
                "SELECT make_timestamp_ntz(1500, 2, 3, 4, 5, 6.7), make_date(1500, 2, 3), months_between('1500-03-01', '1500-01-01'), datediff('1500-03-01', '9999-01-01'), unix_micros(timestamp'1500-01-01 00:00:00'), timestampdiff(YEAR, timestamp_ntz'1500-01-01 00:00:00', timestamp_ntz'9999-01-01 00:00:00')",
                vec![
                    "{1500-02-03 04:05:06.7, 1500-02-03, 2.0, -3104137, -14831769600000000, 8499}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn map_keys_of_another_number_type() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [(
            "SELECT map_contains_key(map(1, 'a', 2, 'b'), 5.0), map_contains_key(map(1, 'a', 2, 'b'), 1.0), map_contains_key(map(1.0, 'a', 2, 'b'), 5), map_contains_key(map(1.0, 'a', 2, 'b'), 1), map_contains_key(map(1, 'a'), 1L)",
            vec!["{false, true, false, true, true}"],
        )] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES
            "SELECT array_contains(array(1, 2), 1.0), array_contains(array(1.0, 2.5), 1), array_position(array(1, 2), 2.0), array_contains(array(1D), 1), array_remove(array(1, 2), 2L)",
            // DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES
            "SELECT map_contains_key(map('1', 'a'), 1)",
            // DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES
            "SELECT array_contains(array(1), 'x')",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn logarithms_of_decimals() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT round(log(3.4634998359873254962349856073435545), 10), round(log(10.00000000000000001), 10), round(log(590489.45235237), 8), round(ln(2.5), 10), round(log(2, 8.0), 6), round(log10(100.0), 6), round(log2(8.0), 6)",
                vec!["{1.2422795911, 2.302585093, 13.28870705, 0.9162907319, 3.0, 2.0, 3.0}"],
            ),
            (
                "SELECT log(0.0), log(-1.5), log(2, 0.0), ln(0.0)",
                vec!["{null, null, null, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn sketches_of_binary() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT theta_sketch_estimate(theta_sketch_agg(b)), hll_sketch_estimate(hll_sketch_agg(b)) FROM VALUES (X'01'), (X'02'), (X'01'), (X''), (NULL) AS t(b)",
                vec!["{2, 2}"],
            ),
            (
                "SELECT theta_sketch_estimate(theta_sketch_agg(b)), hll_sketch_estimate(hll_sketch_agg(b)) FROM (SELECT unhex(hex(id % 7)) AS b FROM range(100))",
                vec!["{7, 7}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn booleans_from_strings() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT every('true'), some('false'), bool_and('t'), any('1'), bool_or('no')",
                vec!["{true, false, true, true, false}"],
            ),
            ("SELECT count_if('true'), count_if(NULL)", vec!["{1, 0}"]),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // CAST_INVALID_INPUT
            "SELECT every('x')",
            // DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE
            "SELECT every(1)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn nulls_without_a_type() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT max_by(1, v), min_by(1, v), size(collect_set(v)) FROM (SELECT NULL AS v)",
                vec!["{null, null, 0}"],
            ),
            (
                "SELECT max_by(id, v), size(collect_set(v)) FROM (SELECT id, NULL AS v FROM range(4)) GROUP BY id % 2",
                vec!["{null, 0}", "{null, 0}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.NULL_TYPE
            "SELECT array_contains(array(v), v) FROM (SELECT NULL AS v)",
            // DATATYPE_MISMATCH.NULL_TYPE
            "SELECT array_position(array(v), v) FROM (SELECT NULL AS v)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
