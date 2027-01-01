//! VARIANT values that are made of others, and their types.

use super::tables::{Result, Tables, rows_of};

/// The numbers and the times of a VARIANT have a type in common, and other values have VARIANT.
#[tokio::test]
async fn the_schema_of_a_variant_has_the_common_type_of_its_values() -> Result<()> {
    let tables = Tables::new()?;
    for (array, element) in [
        ("[1, 2.5]", "DECIMAL(21,1)"),
        ("[1, 2.5, 1e0]", "DOUBLE"),
        ("[2.5, 10.25]", "DECIMAL(4,2)"),
        ("[1, null]", "BIGINT"),
        ("[1, \"a\"]", "VARIANT"),
        ("[1, [1]]", "VARIANT"),
        (
            "[{\"a\": 1}, {\"a\": 2.5, \"b\": null}]",
            "OBJECT<a: DECIMAL(21,1), b: VOID>",
        ),
    ] {
        let sql = format!("SELECT schema_of_variant(parse_json('{array}'))");
        assert_eq!(
            rows_of(&tables.sql(&sql).await?)?,
            [format!("ARRAY<{element}>")]
        );
    }
    let sql = "SELECT schema_of_variant_agg(v) FROM VALUES (CAST(DATE'2024-01-01' AS VARIANT)), \
               (CAST(TIMESTAMP_NTZ'2024-01-01 00:00:00' AS VARIANT)) AS t(v)";
    assert_eq!(rows_of(&tables.sql(sql).await?)?, ["TIMESTAMP_NTZ"]);
    Ok(())
}

#[tokio::test]
async fn a_variant_has_the_variants_and_the_nulls_of_its_source() -> Result<()> {
    let tables = Tables::new()?;
    for (value, json) in [
        (
            "to_variant_object(named_struct('a', CAST(NULL AS INT), 'b', 1))",
            r#"{"a":null,"b":1}"#,
        ),
        (
            "to_variant_object(named_struct('a', parse_json('[1]'), 'b', array(parse_json('2'), \
             NULL), 'c', map('k', parse_json('{\"z\":1}'), 'j', NULL)))",
            r#"{"a":[1],"b":[2,null],"c":{"j":null,"k":{"z":1}}}"#,
        ),
        (
            "to_variant_object(array(named_struct('v', parse_json('{\"b\":1,\"a\":[null]}')), NULL))",
            r#"[{"v":{"a":[null],"b":1}},null]"#,
        ),
        (
            "CAST(array(array(parse_json('1')), NULL) AS VARIANT)",
            "[[1],null]",
        ),
        ("CAST(parse_json('{\"a\":1}') AS VARIANT)", r#"{"a":1}"#),
        ("CAST(array(1, NULL) AS VARIANT)", "[1,null]"),
    ] {
        let sql = format!("SELECT to_json({value})");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [json], "{value}");
    }
    let sql = "SELECT to_json(to_variant_object(v)) FROM VALUES (named_struct('x', \
               parse_json('1'))), (NULL), (named_struct('x', NULL)) AS t(v)";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        [r#"{"x":1}"#, "", r#"{"x":null}"#]
    );
    Ok(())
}

#[tokio::test]
async fn types_that_a_variant_does_not_have_are_refused() -> Result<()> {
    let tables = Tables::new()?;
    for (value, condition) in [
        ("to_variant_object(1)", "cannot cast \"INT\" to \"VARIANT\""),
        (
            "to_variant_object(map(1, 2))",
            "cannot cast \"MAP<INT, INT>\" to \"VARIANT\"",
        ),
        (
            "to_variant_object(named_struct('a', INTERVAL '1' DAY))",
            "to \"VARIANT\"",
        ),
        (
            "CAST(array(named_struct('a', 1)) AS VARIANT)",
            "cannot cast \"ARRAY<STRUCT<a: INT NOT NULL>>\" to \"VARIANT\"",
        ),
        ("CAST(map('a', 1) AS VARIANT)", "to \"VARIANT\""),
        (
            "CAST(parse_json('{\"1\":1}') AS MAP<INT, INT>)",
            "cannot cast \"VARIANT\" to \"MAP<INT, INT>\"",
        ),
        (
            "to_variant_object(named_struct('a', 1, 'a', 2))",
            "[VARIANT_DUPLICATE_KEY]",
        ),
    ] {
        match tables.sql(&format!("SELECT {value}")).await {
            Ok(_) => return Err(format!("{value} is not refused").into()),
            Err(error) => assert!(error.to_string().contains(condition), "{error}"),
        }
    }
    Ok(())
}
