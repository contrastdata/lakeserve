//! Casts of arrays, maps and structs that have a VARIANT in them, or get one. The rows are those of
//! Spark 4.1.1.

use lakeserve_plan::config::PlanConfig;

use super::tables::{Result, Tables, rows_of};

async fn json(tables: &Tables, value: &str) -> Result<String> {
    let sql = format!("SELECT to_json(struct({value} AS v))");
    Ok(rows_of(&tables.sql(&sql).await?)?.join("\n"))
}

#[tokio::test]
async fn casts_make_and_read_the_variants_in_other_values() -> Result<()> {
    let tables = Tables::new()?;
    for (value, expected) in [
        ("CAST(array(1, NULL, 2) AS ARRAY<VARIANT>)", "[1,null,2]"),
        (
            "CAST(array(parse_json('1'), NULL, parse_json('null')) AS ARRAY<INT>)",
            "[1,null,null]",
        ),
        (
            "try_cast(array(parse_json('\"x\"'), parse_json('7')) AS ARRAY<INT>)",
            "[null,7]",
        ),
        (
            "CAST(map('a', 1, 'b', NULL) AS MAP<STRING, VARIANT>)",
            r#"{"a":1,"b":null}"#,
        ),
        (
            "CAST(map(1, parse_json('{\"z\":1}')) AS MAP<BIGINT, MAP<STRING, INT>>)",
            r#"{"1":{"z":1}}"#,
        ),
        (
            "CAST(named_struct('a', 1, 'b', parse_json('\"2024-01-02\"')) AS STRUCT<x: VARIANT, y: DATE>)",
            r#"{"x":1,"y":"2024-01-02"}"#,
        ),
        (
            "CAST(named_struct('a', named_struct('c', parse_json('[1,2]'))) AS STRUCT<a: STRUCT<c: ARRAY<BIGINT>>>)",
            r#"{"a":{"c":[1,2]}}"#,
        ),
        (
            "CAST(array(array(1), array()) AS ARRAY<VARIANT>)",
            "[[1],[]]",
        ),
        (
            "CAST(array(parse_json('1'), parse_json('{\"a\":[1,null]}')) AS ARRAY<STRING>)",
            r#"["1","{\"a\":[1,null]}"]"#,
        ),
        ("CAST(array(NULL) AS ARRAY<VARIANT>)", "[null]"),
        ("CAST(array() AS ARRAY<VARIANT>)", "[]"),
        (
            "CAST(CAST(array(1) AS ARRAY<VARIANT>) AS ARRAY<VARIANT>)",
            "[1]",
        ),
    ] {
        assert_eq!(
            json(&tables, value).await?,
            format!("{{\"v\":{expected}}}"),
            "{value}"
        );
    }
    let sql = "SELECT typeof(CAST(array(1) AS ARRAY<VARIANT>)), \
               string(CAST(array(DATE'2024-01-01', NULL) AS ARRAY<VARIANT>)[0]), \
               schema_of_variant(CAST(array(1.50BD) AS ARRAY<VARIANT>)[0])";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        ["array<variant>|2024-01-01|DECIMAL(2,1)"]
    );
    Ok(())
}

#[tokio::test]
async fn variants_in_columns_are_read_in_the_time_zone_of_the_session() -> Result<()> {
    let tables = Tables::new()?;
    tables
        .sql(
            "CREATE TABLE t USING parquet AS SELECT id, array(parse_json(CAST(id AS STRING)), NULL) \
             AS a, CASE WHEN id > 1 THEN named_struct('v', parse_json('{\"k\":\"v\"}'), 'n', id) END \
             AS s FROM range(3)",
        )
        .await?;
    let sql = "SELECT id, string(CAST(a AS ARRAY<INT>)), \
               to_json(CAST(s AS STRUCT<v: MAP<STRING, STRING>, n: VARIANT>)) FROM t ORDER BY id";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        [
            "0|[0, null]|",
            "1|[1, null]|",
            r#"2|[2, null]|{"v":{"k":"v"},"n":2}"#,
        ]
    );
    let time_zone = "America/New_York";
    tables
        .session
        .state_ref()
        .write()
        .config_mut()
        .options_mut()
        .execution
        .time_zone = Some(time_zone.parse()?);
    let config = PlanConfig {
        session_timezone: time_zone.into(),
        ..Default::default()
    };
    let sql = "SELECT string(CAST(array(parse_json('\"2024-01-01 05:00:00\"')) AS ARRAY<TIMESTAMP>)), \
               string(CAST(array(CAST(TIMESTAMP'2024-01-01 05:00:00' AS VARIANT)) AS ARRAY<STRING>)), \
               unix_seconds(CAST(array(parse_json('\"2024-01-01 05:00:00\"')) AS ARRAY<TIMESTAMP>)[0])";
    let rows = rows_of(&tables.sql_with_config(sql, config).await?)?;
    assert_eq!(
        rows,
        ["[2024-01-01 05:00:00]|[2024-01-01 05:00:00]|1704103200"]
    );
    Ok(())
}

/// A VARIANT that does not convert fails without ANSI mode too, as it does outside of other values.
#[tokio::test]
async fn variants_that_do_not_convert_fail_in_either_mode() -> Result<()> {
    let tables = Tables::new()?;
    for (value, message) in [
        (
            "CAST(parse_json('\"x\"') AS INT)",
            "The variant value `\"x\"` cannot be cast into `\"INT\"`",
        ),
        (
            "CAST(array(parse_json('\"x\"')) AS ARRAY<INT>)",
            "The variant value `\"x\"` cannot be cast into `\"INT\"`",
        ),
        (
            "CAST(map('k', parse_json('[1]')) AS MAP<STRING, DATE>)",
            "The variant value `[1]` cannot be cast into `\"DATE\"`",
        ),
        (
            "CAST(array(map('a', 1)) AS ARRAY<VARIANT>)",
            "cannot cast \"ARRAY<MAP<STRING, INT>>\" to \"ARRAY<VARIANT>\"",
        ),
        (
            "CAST(array(INTERVAL '1' DAY) AS ARRAY<VARIANT>)",
            "cannot cast \"ARRAY<INTERVAL DAY>\" to \"ARRAY<VARIANT>\"",
        ),
    ] {
        for ansi_mode in [true, false] {
            let config = PlanConfig {
                ansi_mode,
                ..Default::default()
            };
            let query = format!("SELECT {value}");
            let result = tables.sql_with_config(&query, config);
            match result.await {
                Ok(batches) => return Err(format!("{value}: {:?}", rows_of(&batches)?).into()),
                Err(error) => assert!(error.to_string().contains(message), "{error}"),
            }
        }
    }
    Ok(())
}
