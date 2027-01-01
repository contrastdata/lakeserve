//! Types whose values have no order: MAP, VARIANT, calendar intervals, and what contains them. The expected rows are Spark 4.1.1's.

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
fn comparisons_refuse_them() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [(
            "SELECT size(v) FROM (SELECT map('a', 1) AS v) WHERE v IS NOT NULL",
            vec!["{1}"],
        )] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v = v FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v <=> v FROM (SELECT parse_json('1') AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v < v FROM (SELECT make_interval(1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v <> v FROM (SELECT array(named_struct('m', map('a', 1))) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v IN (v) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v BETWEEN v AND v FROM (SELECT make_interval(1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT nullif(v, v) FROM (SELECT parse_json('1') AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT CASE v WHEN v THEN 1 END FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT decode(v, v, 1) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v IN (SELECT map('a', 1)) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT x.v FROM (SELECT map('a', 1) AS v) x JOIN (SELECT map('a', 1) AS v) y USING (v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT 1 FROM (SELECT parse_json('1') AS v) x JOIN (SELECT parse_json('1') AS v) y ON x.v = y.v",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn sorts_and_windows_refuse_them() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT 1 FROM (SELECT map('a', 1) AS v) DISTRIBUTE BY v",
                vec!["{1}"],
            ),
            (
                "SELECT collect_list(v) OVER (PARTITION BY 1) FROM (SELECT map('a', 1) AS v)",
                vec!["{[{a -> 1}]}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT 1 FROM (SELECT map('a', 1) AS v) ORDER BY v",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v FROM (SELECT parse_json('1') AS v) ORDER BY 1",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT v FROM (SELECT make_interval(1) AS v) ORDER BY ALL",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT 1 FROM (SELECT array(named_struct('m', map('a', 1))) AS v) SORT BY v",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT 1 FROM (SELECT map('a', 1) AS v) CLUSTER BY v",
            // EXPRESSION_TYPE_IS_NOT_ORDERABLE
            "SELECT sum(1) OVER (PARTITION BY v) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT sum(1) OVER (ORDER BY v) FROM (SELECT make_interval(1) AS v)",
            // UNSUPPORTED_FEATURE.PARTITION_BY_VARIANT
            "SELECT 1 FROM (SELECT parse_json('1') AS v) DISTRIBUTE BY v",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn functions_refuse_them() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::with_server_rules()?;
        for (query, expected) in [
            (
                "SELECT max_by(v, 1) FROM (SELECT map('a', 1) AS v)",
                vec!["{{a -> 1}}"],
            ),
            (
                "SELECT array_sort(array(v, v), (a, b) -> size(a) - size(b)) FROM (SELECT map('a', 1) AS v)",
                vec!["{[{a -> 1}, {a -> 1}]}"],
            ),
            (
                "SELECT hash(v) IS NULL FROM (SELECT make_interval(1) AS v)",
                vec!["{false}"],
            ),
            (
                "SELECT map(1, v) FROM (SELECT map('a', 1) AS v)",
                vec!["{{1 -> {a -> 1}}}"],
            ),
            (
                "SELECT count(DISTINCT v), any_value(v), collect_list(v) FROM (SELECT map('a', 1) AS v)",
                vec!["{1, {a -> 1}, [{a -> 1}]}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT max(v) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT min_by(1, v) FROM (SELECT parse_json('1') AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT greatest(v, v) FROM (SELECT make_interval(1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT array_distinct(array(v)) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT array_union(array(v), array(v)) FROM (SELECT array(named_struct('m', map('a', 1))) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT array_contains(array(v), v) FROM (SELECT parse_json('1') AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT array_position(array(v), v) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT sort_array(array(v)) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT array_sort(array(v)) FROM (SELECT make_interval(1) AS v)",
            // DATATYPE_MISMATCH.INVALID_ORDERING_TYPE
            "SELECT array_max(array(v)) FROM (SELECT parse_json('1') AS v)",
            // DATATYPE_MISMATCH.HASH_MAP_TYPE
            "SELECT hash(v) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.HASH_VARIANT_TYPE
            "SELECT xxhash64(v) FROM (SELECT parse_json('1') AS v)",
            // DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE
            "SELECT collect_set(v) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE
            "SELECT map(v, 1) FROM (SELECT map('a', 1) AS v)",
            // DATATYPE_MISMATCH.INVALID_MAP_KEY_TYPE
            "SELECT map_from_arrays(array(v), array(1)) FROM (SELECT parse_json('1') AS v)",
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT decode(1, 1, v) FROM (SELECT map('a', 1) AS v)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn groups_and_set_operations() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT count(*) FROM (SELECT map('a', 1) AS v) GROUP BY v",
                vec!["{1}"],
            ),
            (
                "SELECT count(*) FROM (SELECT make_interval(1) AS v) GROUP BY ROLLUP(v)",
                vec!["{1}", "{1}"],
            ),
            (
                "SELECT DISTINCT v FROM (SELECT make_interval(1) AS v)",
                vec!["{1 years}"],
            ),
            (
                "SELECT v FROM (SELECT map('a', 1) AS v) UNION ALL SELECT v FROM (SELECT map('a', 1) AS v)",
                vec!["{{a -> 1}}", "{{a -> 1}}"],
            ),
            (
                "SELECT v FROM (SELECT make_interval(1) AS v) UNION SELECT v FROM (SELECT make_interval(1) AS v)",
                vec!["{1 years}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE
            "SELECT count(*) FROM (SELECT parse_json('1') AS v) GROUP BY v",
            // GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE
            "SELECT count(*) FROM (SELECT parse_json('1') AS v) GROUP BY CUBE(v)",
            // UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE
            "SELECT DISTINCT v FROM (SELECT map('a', 1) AS v)",
            // UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE
            "SELECT DISTINCT v FROM (SELECT parse_json('1') AS v)",
            // UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE
            "SELECT v FROM (SELECT map('a', 1) AS v) UNION SELECT v FROM (SELECT map('a', 1) AS v)",
            // UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE
            "SELECT v FROM (SELECT parse_json('1') AS v) INTERSECT SELECT v FROM (SELECT parse_json('1') AS v)",
            // UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE
            "SELECT v FROM (SELECT array(named_struct('m', map('a', 1))) AS v) EXCEPT ALL SELECT v FROM (SELECT array(named_struct('m', map('a', 1))) AS v)",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
