//! Casts of variants to other types, `variant_get` and `column:path`. The expected rows are Spark 4.1.1's.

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
fn try_variant_get_converts_like_a_cast() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                r#"SELECT try_variant_get(v, '$.i', 'INT'), try_variant_get(v, '$.big', 'INT'), try_variant_get(v, '$.d', 'INT'), try_variant_get(v, '$.f', 'INT'), try_variant_get(v, '$.s', 'INT'), try_variant_get(v, '$.t', 'INT'), try_variant_get(v, '$.n', 'INT'), try_variant_get(v, '$.ts', 'INT'), try_variant_get(v, '$.a', 'INT'), try_variant_get(v, '$.o', 'INT'), try_variant_get(v, '$.w', 'INT') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{1, null, 1, 1000, 12, 1, null, null, null, null, null}"],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'BIGINT'), try_variant_get(v, '$.big', 'BIGINT'), try_variant_get(v, '$.d', 'BIGINT'), try_variant_get(v, '$.f', 'BIGINT'), try_variant_get(v, '$.s', 'BIGINT'), try_variant_get(v, '$.t', 'BIGINT'), try_variant_get(v, '$.n', 'BIGINT'), try_variant_get(v, '$.ts', 'BIGINT'), try_variant_get(v, '$.a', 'BIGINT'), try_variant_get(v, '$.o', 'BIGINT'), try_variant_get(v, '$.w', 'BIGINT') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{1, 12345678901, 1, 1000, 12, 1, null, null, null, null, null}"],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'TINYINT'), try_variant_get(v, '$.big', 'TINYINT'), try_variant_get(v, '$.d', 'TINYINT'), try_variant_get(v, '$.f', 'TINYINT'), try_variant_get(v, '$.s', 'TINYINT'), try_variant_get(v, '$.t', 'TINYINT'), try_variant_get(v, '$.n', 'TINYINT'), try_variant_get(v, '$.ts', 'TINYINT'), try_variant_get(v, '$.a', 'TINYINT'), try_variant_get(v, '$.o', 'TINYINT'), try_variant_get(v, '$.w', 'TINYINT') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{1, null, 1, null, 12, 1, null, null, null, null, null}"],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'STRING'), try_variant_get(v, '$.big', 'STRING'), try_variant_get(v, '$.d', 'STRING'), try_variant_get(v, '$.f', 'STRING'), try_variant_get(v, '$.s', 'STRING'), try_variant_get(v, '$.t', 'STRING'), try_variant_get(v, '$.n', 'STRING'), try_variant_get(v, '$.ts', 'STRING'), try_variant_get(v, '$.a', 'STRING'), try_variant_get(v, '$.o', 'STRING'), try_variant_get(v, '$.w', 'STRING') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec![
                    r#"{1, 12345678901, 1.5, 1000.0, 12, true, null, 2020-01-02 03:04:05, [1,"2",null], {"x":1,"y":"z"}, abc}"#,
                ],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'DOUBLE'), try_variant_get(v, '$.big', 'DOUBLE'), try_variant_get(v, '$.d', 'DOUBLE'), try_variant_get(v, '$.f', 'DOUBLE'), try_variant_get(v, '$.s', 'DOUBLE'), try_variant_get(v, '$.t', 'DOUBLE'), try_variant_get(v, '$.n', 'DOUBLE'), try_variant_get(v, '$.ts', 'DOUBLE'), try_variant_get(v, '$.a', 'DOUBLE'), try_variant_get(v, '$.o', 'DOUBLE'), try_variant_get(v, '$.w', 'DOUBLE') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec![
                    "{1.0, 1.2345678901E10, 1.5, 1000.0, 12.0, 1.0, null, null, null, null, null}",
                ],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'FLOAT'), try_variant_get(v, '$.big', 'FLOAT'), try_variant_get(v, '$.d', 'FLOAT'), try_variant_get(v, '$.f', 'FLOAT'), try_variant_get(v, '$.s', 'FLOAT'), try_variant_get(v, '$.t', 'FLOAT'), try_variant_get(v, '$.n', 'FLOAT'), try_variant_get(v, '$.ts', 'FLOAT'), try_variant_get(v, '$.a', 'FLOAT'), try_variant_get(v, '$.o', 'FLOAT'), try_variant_get(v, '$.w', 'FLOAT') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{1.0, 1.23456788E10, 1.5, 1000.0, 12.0, 1.0, null, null, null, null, null}"],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'DECIMAL(10,2)'), try_variant_get(v, '$.big', 'DECIMAL(10,2)'), try_variant_get(v, '$.d', 'DECIMAL(10,2)'), try_variant_get(v, '$.f', 'DECIMAL(10,2)'), try_variant_get(v, '$.s', 'DECIMAL(10,2)'), try_variant_get(v, '$.t', 'DECIMAL(10,2)'), try_variant_get(v, '$.n', 'DECIMAL(10,2)'), try_variant_get(v, '$.ts', 'DECIMAL(10,2)'), try_variant_get(v, '$.a', 'DECIMAL(10,2)'), try_variant_get(v, '$.o', 'DECIMAL(10,2)'), try_variant_get(v, '$.w', 'DECIMAL(10,2)') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{1.00, null, 1.50, 1000.00, 12.00, 1.00, null, null, null, null, null}"],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'DECIMAL(3,0)'), try_variant_get(v, '$.big', 'DECIMAL(3,0)'), try_variant_get(v, '$.d', 'DECIMAL(3,0)'), try_variant_get(v, '$.f', 'DECIMAL(3,0)'), try_variant_get(v, '$.s', 'DECIMAL(3,0)'), try_variant_get(v, '$.t', 'DECIMAL(3,0)'), try_variant_get(v, '$.n', 'DECIMAL(3,0)'), try_variant_get(v, '$.ts', 'DECIMAL(3,0)'), try_variant_get(v, '$.a', 'DECIMAL(3,0)'), try_variant_get(v, '$.o', 'DECIMAL(3,0)'), try_variant_get(v, '$.w', 'DECIMAL(3,0)') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{1, null, 2, null, 12, 1, null, null, null, null, null}"],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'BOOLEAN'), try_variant_get(v, '$.big', 'BOOLEAN'), try_variant_get(v, '$.d', 'BOOLEAN'), try_variant_get(v, '$.f', 'BOOLEAN'), try_variant_get(v, '$.s', 'BOOLEAN'), try_variant_get(v, '$.t', 'BOOLEAN'), try_variant_get(v, '$.n', 'BOOLEAN'), try_variant_get(v, '$.ts', 'BOOLEAN'), try_variant_get(v, '$.a', 'BOOLEAN'), try_variant_get(v, '$.o', 'BOOLEAN'), try_variant_get(v, '$.w', 'BOOLEAN') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{true, true, true, true, null, true, null, null, null, null, null}"],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'DATE'), try_variant_get(v, '$.big', 'DATE'), try_variant_get(v, '$.d', 'DATE'), try_variant_get(v, '$.f', 'DATE'), try_variant_get(v, '$.s', 'DATE'), try_variant_get(v, '$.t', 'DATE'), try_variant_get(v, '$.n', 'DATE'), try_variant_get(v, '$.ts', 'DATE'), try_variant_get(v, '$.a', 'DATE'), try_variant_get(v, '$.o', 'DATE'), try_variant_get(v, '$.w', 'DATE') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{null, null, null, null, null, null, null, 2020-01-02, null, null, null}"],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'TIMESTAMP'), try_variant_get(v, '$.big', 'TIMESTAMP'), try_variant_get(v, '$.d', 'TIMESTAMP'), try_variant_get(v, '$.f', 'TIMESTAMP'), try_variant_get(v, '$.s', 'TIMESTAMP'), try_variant_get(v, '$.t', 'TIMESTAMP'), try_variant_get(v, '$.n', 'TIMESTAMP'), try_variant_get(v, '$.ts', 'TIMESTAMP'), try_variant_get(v, '$.a', 'TIMESTAMP'), try_variant_get(v, '$.o', 'TIMESTAMP'), try_variant_get(v, '$.w', 'TIMESTAMP') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec![
                    "{1970-01-01 00:00:01, 2361-03-21 19:15:01, 1970-01-01 00:00:01.5, 1970-01-01 00:16:40, null, null, null, 2020-01-02 03:04:05, null, null, null}",
                ],
            ),
            (
                r#"SELECT try_variant_get(v, '$.i', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.big', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.d', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.f', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.s', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.t', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.n', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.ts', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.a', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.o', 'TIMESTAMP_NTZ'), try_variant_get(v, '$.w', 'TIMESTAMP_NTZ') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec![
                    "{null, null, null, null, null, null, null, 2020-01-02 03:04:05, null, null, null}",
                ],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn variant_get_refuses_what_does_not_convert() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for refused in [
            // INVALID_VARIANT_CAST
            r#"SELECT variant_get(v, '$.big', 'INT') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // INVALID_VARIANT_CAST
            r#"SELECT variant_get(v, '$.w', 'INT') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // INVALID_VARIANT_CAST
            r#"SELECT variant_get(v, '$.a', 'INT') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // INVALID_VARIANT_CAST
            r#"SELECT variant_get(v, '$.o', 'DATE') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // INVALID_VARIANT_CAST
            r#"SELECT variant_get(v, '$.s', 'BOOLEAN') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // INVALID_VARIANT_CAST
            r#"SELECT variant_get(v, '$.i', 'BINARY') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // INVALID_VARIANT_CAST
            r#"SELECT variant_get(v, '$.f', 'TINYINT') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION
            r#"SELECT variant_get(v, '$.a', 'INTERVAL') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION
            r#"SELECT variant_get(v, '$.a', 'MAP<INT, INT>') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
            // INVALID_VARIANT_CAST
            r#"SELECT v:w::INT FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
        ] {
            assert!(rows(&tables, true, refused).await.is_err(), "{refused}");
        }
        Ok(())
    })
}

#[test]
fn nested_types() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                r#"SELECT variant_get(v, '$.a', 'array<int>'), variant_get(v, '$.a', 'array<string>'), variant_get(v, '$.o', 'map<string, string>'), variant_get(v, '$.o', 'struct<x: int, y: string>'), variant_get(v, '$.o', 'struct<y: string, q: int>') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{[1, 2, null], [1, 2, null], {x -> 1, y -> z}, {1, z}, {z, null}}"],
            ),
            (
                r#"SELECT CAST(v:o AS STRUCT<x: INT, y: STRING>), CAST(v:a AS ARRAY<STRING>), try_variant_get(v, '$.o', 'array<int>') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{{1, z}, [1, 2, null], null}"],
            ),
            (
                r#"SELECT string(v:a), string(v:o), string(v:n), string(v:s) FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec![r#"{[1,"2",null], {"x":1,"y":"z"}, null, 12}"#],
            ),
            (
                r#"SELECT variant_get(v, '$.a[5]', 'int'), variant_get(v, '$.zz.y', 'int'), variant_get(v, NULL, 'int'), variant_get(NULL, '$.a', 'int') FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{null, null, null, null}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn rows_of_different_types() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                r#"SELECT try_variant_get(parse_json(j), '$.a', 'int'), try_variant_get(parse_json(j), '$.a', 'string') FROM VALUES ('{"a":1}'), ('{"a":"2"}'), ('{"a":3.7}'), ('{"b":1}'), (NULL), ('{"a":"x"}'), ('{"a":[1]}') t(j)"#,
                vec![
                    "{1, 1}",
                    "{2, 2}",
                    "{3, 3.7}",
                    "{null, [1]}",
                    "{null, null}",
                    "{null, null}",
                    "{null, x}",
                ],
            ),
            (
                r#"SELECT variant_get(parse_json(j), p, 'int') FROM VALUES ('{"a":1}', '$.a'), ('{"b":[2]}', '$.b[0]') t(j, p)"#,
                vec!["{1}", "{2}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

#[test]
fn paths_after_a_colon() -> Result<()> {
    on_server_stack(|| async {
        let tables = Tables::new()?;
        for (query, expected) in [
            (
                r#"SELECT v:i::INT, v:o.x::INT, v:['o']['y']::STRING, v:a[1]::STRING, v:`a b`::INT, v:o:y::STRING, -v:i::INT FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec!["{1, 1, z, 2, 7, z, -1}"],
            ),
            (
                r#"SELECT to_json(v:o), to_json(v:a[0]), v:missing IS NULL, typeof(v:o) FROM (SELECT parse_json('{"i":1,"big":12345678901,"d":1.50,"f":1e3,"s":"12","t":true,"n":null,"ts":"2020-01-02 03:04:05","a":[1,"2",null],"o":{"x":1,"y":"z"},"w":"abc","a b":7}') AS v)"#,
                vec![r#"{{"x":1,"y":"z"}, 1, true, variant}"#],
            ),
            (
                r#"SELECT v:[1].a::INT FROM (SELECT parse_json('[1,{"a":2}]') AS v)"#,
                vec!["{2}"],
            ),
            (
                r#"SELECT v:select::INT, v:from.date::INT FROM (SELECT parse_json('{"select":1,"from":{"date":2}}') AS v)"#,
                vec!["{1, 2}"],
            ),
        ] {
            assert_eq!(rows(&tables, true, query).await?, expected, "{query}");
        }
        Ok(())
    })
}

/// The time zone is that of an option, or else the session's, in all texts of a variant.
#[tokio::test]
async fn timestamps_in_the_text_of_a_variant_are_in_the_time_zone() -> Result<()> {
    let tables = Tables::new()?;
    let config = PlanConfig {
        session_timezone: "America/New_York".into(),
        ..Default::default()
    };
    for (value, text) in [
        (
            "to_json(CAST(TIMESTAMP'2024-01-01 00:00:00.12' AS VARIANT))",
            r#""2024-01-01 00:00:00.12-05:00""#,
        ),
        (
            "to_json(CAST(TIMESTAMP_NTZ'2024-07-01 00:00:00.000001' AS VARIANT))",
            r#""2024-07-01 00:00:00.000001""#,
        ),
        (
            "to_json(named_struct('v', CAST(TIMESTAMP'2024-07-01 00:00:00' AS VARIANT)), \
             map('timeZone', 'Asia/Tokyo'))",
            r#"{"v":"2024-07-01 13:00:00+09:00"}"#,
        ),
        (
            "CAST(to_variant_object(named_struct('a', TIMESTAMP'2024-07-01 00:00:00.5')) AS STRING)",
            r#"{"a":"2024-07-01 00:00:00.5-04:00"}"#,
        ),
        (
            "CAST(CAST(TIMESTAMP'2024-07-01 00:00:00.5' AS VARIANT) AS STRING)",
            "2024-07-01 00:00:00.5",
        ),
    ] {
        let batches = tables
            .sql_with_config(&format!("SELECT {value}"), config.clone())
            .await?;
        assert_eq!(rows_of(&batches)?, [text], "{value}");
    }
    Ok(())
}
