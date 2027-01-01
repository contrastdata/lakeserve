//! `to_json` and `to_csv`: how numbers, times, intervals and NULLs are written. The expected rows are Spark 4.1.1's.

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
fn numbers_in_json() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT to_json(named_struct('a', 1.50, 'b', array(1.10, 100), 'c', CAST(0 AS DECIMAL(38,18)), 'd', 0.0000001, 'e', 12345678901234567890123456789012345678))",
                vec![
                    r#"{{"a":1.50,"b":[1.10,100.00],"c":0E-18,"d":1E-7,"e":12345678901234567890123456789012345678}}"#,
                ],
            ),
            (
                "SELECT to_json(named_struct('a', float('NaN'), 'b', double('-Infinity'), 'c', 1e10D, 'd', float(0.1), 'e', -0.0D, 'f', 1e-3D, 'g', 1e-4D))",
                vec![
                    r#"{{"a":"NaN","b":"-Infinity","c":1.0E10,"d":0.1,"e":-0.0,"f":0.001,"g":1.0E-4}}"#,
                ],
            ),
            (
                "SELECT to_json(s) FROM VALUES (named_struct('a', 1, 'b', 2.50)), (NULL), (named_struct('a', NULL, 'b', 1.00)) t(s)",
                vec!["{null}", r#"{{"a":1,"b":2.50}}"#, r#"{{"b":1.00}}"#],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn times_in_json() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT to_json(named_struct('a', TIMESTAMP_NTZ '2020-01-01 00:00:00.123456', 'b', TIMESTAMP '2020-01-01 00:00:00.123456', 'c', TIMESTAMP '2020-01-01 00:00:00', 'd', DATE '2020-01-01'))",
                vec![
                    r#"{{"a":"2020-01-01T00:00:00.123","b":"2020-01-01T00:00:00.123Z","c":"2020-01-01T00:00:00.000Z","d":"2020-01-01"}}"#,
                ],
            ),
            (
                "SELECT to_json(named_struct('a', TIMESTAMP_NTZ '2020-01-01 00:00:00', 'b', TIMESTAMP '2020-01-01 00:00:00'), map('timestampFormat', 'dd/MM/yyyy', 'timestampNTZFormat', 'yyyy'))",
                vec![r#"{{"a":"2020","b":"01/01/2020"}}"#],
            ),
            (
                "SELECT to_json(named_struct('a', INTERVAL '1' DAY, 'b', INTERVAL '1-2' YEAR TO MONTH, 'c', INTERVAL '1 02:03:04.5' DAY TO SECOND, 'd', make_interval(1, 2, 3)))",
                vec![
                    r#"{{"a":"INTERVAL '1' DAY","b":"INTERVAL '1-2' YEAR TO MONTH","c":"INTERVAL '1 02:03:04.5' DAY TO SECOND","d":"1 years 2 months 21 days"}}"#,
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn keys_in_json() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT to_json(map(DATE '2020-01-01', 1)), to_json(map(TIMESTAMP '2020-01-01 00:00:00', 1)), to_json(map(1.50, 1)), to_json(map(1.0D, 1)), to_json(map(INTERVAL '1' DAY, 1))",
                vec![
                    r#"{{"18262":1}, {"1577836800000000":1}, {"1.50":1}, {"1.0":1}, {"86400000000":1}}"#,
                ],
            ),
            (
                "SELECT to_json(map(array(1, 2), 1)), to_json(map(named_struct('a', 1, 'b', 'x', 'c', NULL), 1)), to_json(named_struct('a', 1, 'a', 2))",
                vec![r#"{{"[1,2]":1}, {"[1,x,null]":1}, {"a":1,"a":2}}"#],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn options_of_json() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT to_json(named_struct('a', NULL, 'b', array(NULL, 1)), map('ignoreNullFields', 'false')), to_json(named_struct('a', NULL), map('IGNORENULLFIELDS', 'FALSE'))",
                vec![r#"{{"a":null,"b":[null,1]}, {"a":null}}"#],
            ),
            (
                "SELECT to_json(named_struct('a', array(), 'b', map(), 'c', array(1, 2), 'd', named_struct('e', array(named_struct('f', 1)))), map('pretty', 'true'))",
                vec![
                    r#"{{
  "a" : [ ],
  "b" : { },
  "c" : [ 1, 2 ],
  "d" : {
    "e" : [ {
      "f" : 1
    } ]
  }
}}"#,
                ],
            ),
            (
                "SELECT to_json(named_struct('é', 'aé😀'), map('writeNonAsciiCharacterAsCodePoint', 'true'))",
                vec![r#"{{"\u00E9":"a\u00E9\uD83D\uDE00"}}"#],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn variants_and_nulls_in_json() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [(
            r#"SELECT to_json(NULL), to_json(named_struct('a', parse_json('{"b":[1,2.50]}'))), to_json(array(parse_json('1'), NULL)), to_json(map('a', parse_json('null')))"#,
            vec![r#"{null, {"a":{"b":[1,2.5]}}, [1,null], {"a":null}}"#],
        )] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn values_that_json_refuses() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // DATATYPE_MISMATCH.INVALID_JSON_SCHEMA
            "SELECT to_json(1)",
            // DATATYPE_MISMATCH.INVALID_JSON_SCHEMA
            "SELECT to_json('a')",
            // For input string: "maybe"
            "SELECT to_json(array(1), map('ignoreNullFields', 'maybe'))",
            // INVALID_OPTIONS.NON_STRING_TYPE
            "SELECT to_json(array(1), map('a', 1))",
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn csv() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                "SELECT to_csv(named_struct('a', CAST(0 AS DECIMAL(38,18)), 'b', 0.0000001, 'c', 1e10D, 'd', float(1e-5), 'e', 1.0D, 'f', float('NaN')))",
                vec!["{0E-18,1E-7,1.0E10,1.0E-5,1.0,NaN}"],
            ),
            (
                "SELECT to_csv(named_struct('a', INTERVAL '1' DAY, 'b', INTERVAL '1-2' YEAR TO MONTH, 'c', make_interval(1, 2, 3), 'd', NULL, 'e', ''))",
                vec![
                    r#"{INTERVAL '1' DAY,INTERVAL '1-2' YEAR TO MONTH,1 years 2 months 21 days,,""}"#,
                ],
            ),
            (
                "SELECT to_csv(named_struct('a', TIMESTAMP_NTZ '2020-01-01 00:00:00', 'b', TIMESTAMP '2020-01-01 00:00:00'), map('timestampFormat', 'dd/MM/yyyy', 'timestampNTZFormat', 'yyyy'))",
                vec!["{2020,01/01/2020}"],
            ),
            (
                "SELECT to_csv(named_struct('a', array(1.5D, NULL), 'b', map('x', 1.0D, 'y', NULL), 'c', named_struct('p', 1e10D, 'q', NULL)))",
                vec![r#"{"[1.5,]","{x -> 1.0, y ->}","{1.0E10,}"}"#],
            ),
            (
                "SELECT to_csv(named_struct('a', NULL)), to_csv(named_struct('a', '')), to_csv(named_struct('a', NULL), map('nullValue', '-')), to_csv(NULL)",
                vec![r#"{null, "", -, null}"#],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}
