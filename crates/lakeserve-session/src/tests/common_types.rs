//! The one type of values that a function, an array, a map or a set operation puts together. The expected rows are Spark 4.1.1's.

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
fn strings_beside_other_types() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT typeof(coalesce(1, '2')), typeof(coalesce(1.5, '2')), typeof(coalesce(DATE '2020-01-01', '2020-01-02')), typeof(coalesce(true, 'false')), typeof(coalesce(X'01', 'a'))",
                vec!["{bigint, double, date, boolean, binary}"],
            ),
            (
                "SELECT coalesce(1, 'x'), coalesce(NULL, 1, '2'), nvl2(NULL, 1, '2')",
                vec!["{1, 1, 2}"],
            ),
            (
                "SELECT typeof(if(true, 1, '2')), typeof(CASE WHEN true THEN 1 ELSE '2' END), typeof(nvl(1, '2')), typeof(ifnull(1L, '2')), typeof(nullif(1, '1'))",
                vec!["{bigint, bigint, bigint, bigint, int}"],
            ),
            (
                "SELECT typeof(array(1, '2')), array(1, '2'), typeof(map('a', 1, 'b', '2')), typeof(map(1, 'x', 2L, 'y'))",
                vec!["{array<bigint>, [1, 2], map<string,bigint>, map<bigint,string>}"],
            ),
            (
                "SELECT typeof(coalesce(array(1), array('2'))), coalesce(array(1), array('2')), concat(array(1), array('2'))",
                vec!["{array<bigint>, [1], [1, 2]}"],
            ),
            (
                "SELECT a, typeof(a) FROM (SELECT 1 AS a UNION ALL SELECT '2')",
                vec!["{1, bigint}", "{2, bigint}"],
            ),
            (
                "SELECT coalesce(a, '7') + 1 FROM VALUES (1), (NULL) t(a)",
                vec!["{2}", "{8}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT greatest(1, '2')",
            // DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES
            "SELECT array_contains(array(1, 2), '2')",
            // DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES
            "SELECT array_union(array(1), array('2'))",
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT coalesce(INTERVAL '1' DAY, '1')",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn strings_beside_other_types_without_ansi() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT typeof(coalesce(1, '2')), typeof(array(1, '2')), typeof(if(true, 1, 'x')), coalesce(1, 'x')",
                vec!["{string, array<string>, string, 1}"],
            ),
            (
                "SELECT a, typeof(a) FROM (SELECT 1 AS a UNION ALL SELECT 'x')",
                vec!["{1, string}", "{x, string}"],
            ),
        ] {
            assert_eq!(rows(&tables, false, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT coalesce(1, true)",
        ] {
            assert!(rows(&tables, false, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn numbers_and_times() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT typeof(array(1, 2.5)), typeof(array(DATE '2020-01-01', TIMESTAMP '2020-01-01 00:00:00')), typeof(array(1, NULL)), typeof(coalesce(TIMESTAMP_NTZ '2020-01-01 00:00:00', TIMESTAMP '2020-01-01 00:00:00'))",
                vec!["{array<decimal(11,1)>, array<timestamp>, array<int>, timestamp}"],
            ),
            (
                "SELECT typeof(coalesce(CAST(1 AS DECIMAL(10,2)), CAST(1 AS DECIMAL(12,0)))), typeof(coalesce(1L, 1.5)), typeof(coalesce(1.0F, 1L)), typeof(greatest(1, 2L, 3.5))",
                vec!["{decimal(14,2), decimal(21,1), double, decimal(21,1)}"],
            ),
            (
                "SELECT typeof(if(true, named_struct('a', 1), named_struct('a', 2.5))), typeof(concat(array(1), array(2L)))",
                vec!["{struct<a:decimal(11,1)>, array<bigint>}"],
            ),
            (
                "SELECT typeof(coalesce(map('a', 1), map('b', 2L))), coalesce(CAST(NULL AS MAP<STRING, INT>), map('b', 2L))",
                vec!["{map<string,bigint>, {b -> 2}}"],
            ),
            (
                "SELECT typeof(a) FROM (SELECT array(1) AS a UNION ALL SELECT array(2.5)) LIMIT 1",
                vec!["{array<decimal(11,1)>}"],
            ),
            (
                "SELECT array_union(array(1), array(2L)), array_intersect(array(1, 2), array(2L)), array_except(array(1L, 2L), array(2)), arrays_overlap(array(1), array(1L))",
                vec!["{[1, 2], [2], [1], true}"],
            ),
            (
                "SELECT typeof(array_union(array(1L), array(2.5F))), typeof(array_union(array(1), array(CAST(2 AS DECIMAL(12,1))))), typeof(array_union(array(NULL), array(2)))",
                vec!["{array<float>, array<decimal(12,1)>, array<int>}"],
            ),
            (
                "SELECT array_position(array(1L, 2L), 2), array_contains(array(1, 2), 2L), array_remove(array(1L, 2L), 2)",
                vec!["{2, true, [1]}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        for refused in [
            // DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES
            "SELECT array_union(array(1), array(2.5))",
            "SELECT arrays_overlap(array(1.5D), array(2.5))",
            "SELECT array_except(array(1.55), array(2.5))",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn types_without_a_common_one() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT array(1, true)",
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT coalesce(1, true)",
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT coalesce(DATE '2020-01-01', 1)",
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT greatest(1, DATE '2020-01-01')",
            // DATATYPE_MISMATCH.DATA_DIFF_TYPES
            "SELECT if(true, array(1), 1)",
            // DATATYPE_MISMATCH.CREATE_MAP_KEY_DIFF_TYPES
            "SELECT map(1, 'a', true, 'b')",
            // DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES
            "SELECT array_contains(array(1), true)",
            // INCOMPATIBLE_COLUMN_TYPE
            "SELECT 1 AS a UNION ALL SELECT true",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}
