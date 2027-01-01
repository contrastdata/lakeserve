//! Types that text formats read and write besides the common ones: VARIANT and the intervals. The
//! expected rows and refusals are Spark 4.1.1's.

use super::tables::{Result, Tables, refused, rows_of};

#[tokio::test]
async fn from_json_reads_variants() -> Result<()> {
    let tables = Tables::new()?;
    for (arguments, json) in [
        (
            r#"'{"d":[1,2.50,"x",null,true,{"b":1,"a":2}]}', 'd VARIANT'"#,
            r#"{"d":[1,2.5,"x",null,true,{"a":2,"b":1}]}"#,
        ),
        // A NULL of a variant is a value, unlike a field that is missing.
        (r#"'{"d":null}', 'd VARIANT'"#, r#"{"d":null}"#),
        (r#"'{"e":1}', 'd VARIANT'"#, "{}"),
        // A record that is malformed, in the value or after it, has no values.
        (r#"'{"d":{"x":1,"x":2}}', 'd VARIANT'"#, "{}"),
        (r#"'{"d":{"x":1}', 'd VARIANT'"#, "{}"),
        (
            r#"'[{"d":1},{"d":"a"}]', 'ARRAY<STRUCT<d: VARIANT>>'"#,
            r#"[{"d":1},{"d":"a"}]"#,
        ),
        (
            r#"'{"a":1,"b":[1]}', 'MAP<STRING, VARIANT>'"#,
            r#"{"a":1,"b":[1]}"#,
        ),
        (r#"'{"a":1,"b":[1]}', 'VARIANT'"#, r#"{"a":1,"b":[1]}"#),
        (
            r#"'{"d":007}', 'd VARIANT', map('allowNumericLeadingZeros', 'true')"#,
            r#"{"d":7}"#,
        ),
        (
            r#"'{"d":{x:1}}', 'd VARIANT', map('allowUnquotedFieldNames', 'true')"#,
            r#"{"d":{"x":1}}"#,
        ),
    ] {
        let sql = format!("SELECT to_json(from_json({arguments}))");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [json], "{arguments}");
    }
    Ok(())
}

#[tokio::test]
async fn text_functions_read_intervals() -> Result<()> {
    let tables = Tables::new()?;
    for (call, json) in [
        (
            r#"from_json('{"a":"1","b":"INTERVAL \'1\' DAY","c":"1 02:03:04","d":1}',
               'a INTERVAL DAY, b INTERVAL DAY, c INTERVAL DAY TO SECOND, d INTERVAL DAY')"#,
            r#"{"a":"INTERVAL '1' DAY","b":"INTERVAL '1' DAY","c":"INTERVAL '1 02:03:04' DAY TO SECOND"}"#,
        ),
        (
            r#"from_json('{"a":"1","c":"1-2","d":"x","e":12}',
               'a INTERVAL YEAR, c INTERVAL YEAR TO MONTH, d INTERVAL MONTH, e INTERVAL MONTH')"#,
            r#"{"a":"INTERVAL '1' YEAR","c":"INTERVAL '1-2' YEAR TO MONTH"}"#,
        ),
        (
            r#"from_json('{"a":"1 day 2 hours","c":"x"}', 'a INTERVAL, c INTERVAL')"#,
            r#"{"a":"1 days 2 hours"}"#,
        ),
        (
            r#"from_json('{"a":["1","2"],"b":{"x":"3"}}',
               'a ARRAY<INTERVAL DAY>, b MAP<STRING, INTERVAL HOUR>')"#,
            r#"{"a":["INTERVAL '1' DAY","INTERVAL '2' DAY"],"b":{"x":"INTERVAL '03' HOUR"}}"#,
        ),
        (
            r#"from_csv('1,INTERVAL \'2\' HOUR,3-4,x',
               'a INTERVAL DAY, b INTERVAL HOUR, c INTERVAL YEAR TO MONTH, d INTERVAL DAY')"#,
            r#"{"a":"INTERVAL '1' DAY","b":"INTERVAL '02' HOUR","c":"INTERVAL '3-4' YEAR TO MONTH"}"#,
        ),
        (
            "from_csv('1 day,x', 'a INTERVAL, b INTERVAL')",
            r#"{"a":"1 days"}"#,
        ),
    ] {
        let sql = format!("SELECT to_json({call})");
        assert_eq!(rows_of(&tables.sql(&sql).await?)?, [json], "{call}");
    }
    Ok(())
}

#[tokio::test]
async fn tables_of_text_files_have_variants_and_intervals() -> Result<()> {
    let tables = Tables::new()?;
    for statement in [
        "CREATE TABLE j (id INT, v VARIANT, d INTERVAL DAY TO SECOND) USING json",
        r#"INSERT INTO j VALUES (1, parse_json('{"a":[1,2.5,null]}'),
           INTERVAL '1 02:03:04.5' DAY TO SECOND), (2, NULL, NULL),
           (3, parse_json('null'), INTERVAL '-1' SECOND)"#,
        "CREATE TABLE c (id INT, d INTERVAL DAY TO SECOND) USING csv",
        "INSERT INTO c VALUES (1, INTERVAL '1 02:03:04.5' DAY TO SECOND), (2, NULL)",
    ] {
        tables.sql(statement).await?;
    }
    let day = "INTERVAL '1 02:03:04.5' DAY TO SECOND";
    let sql = "SELECT id, to_json(v), CAST(d AS STRING) FROM j ORDER BY id";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        [
            format!(r#"1|{{"a":[1,2.5,null]}}|{day}"#),
            "2||".to_string(),
            "3|null|INTERVAL '-0 00:00:01' DAY TO SECOND".to_string(),
        ]
    );
    let sql = "SELECT id, CAST(d AS STRING) FROM c WHERE d > INTERVAL '5' HOUR OR d IS NULL \
               ORDER BY id";
    assert_eq!(
        rows_of(&tables.sql(sql).await?)?,
        [format!("1|{day}"), "2|".to_string()]
    );
    Ok(())
}

#[tokio::test]
async fn a_table_is_refused_with_types_that_its_files_cannot_have() -> Result<()> {
    let tables = Tables::new()?;
    let unsupported = "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE";
    refused(
        &tables,
        &[
            (
                "CREATE TABLE t (a STRING, b INT) USING text",
                unsupported,
                "The Text datasource doesn't support the column `b` of the type \"INT\"",
            ),
            (
                "CREATE TABLE t (a VOID) USING csv",
                unsupported,
                "The CSV datasource doesn't support the column `a` of the type \"VOID\"",
            ),
            (
                "CREATE TABLE t (a STRUCT<x: INTERVAL>) USING parquet",
                unsupported,
                "The Parquet datasource doesn't support the column `a`",
            ),
            (
                "CREATE TABLE t (a INTERVAL) USING xml OPTIONS (rowTag 'r')",
                unsupported,
                "The XML datasource doesn't support the column `a` of the type \"INTERVAL\"",
            ),
            (
                "CREATE TABLE t USING csv AS SELECT array(1) AS a",
                unsupported,
                "The CSV datasource doesn't support the column `a` of the type \"ARRAY<INT>\"",
            ),
            (
                "CREATE TABLE t (a INT, b ARRAY<INT>) USING json PARTITIONED BY (b)",
                "INVALID_PARTITION_COLUMN_DATA_TYPE",
                "Cannot use \"ARRAY<INT>\" for partition column",
            ),
        ],
    )
    .await?;
    for statement in [
        "CREATE TABLE t (a STRING, b INT) USING text PARTITIONED BY (b)",
        "CREATE TABLE m (a MAP<INT, STRING>, b VOID) USING json",
    ] {
        tables.sql(statement).await?;
    }
    Ok(())
}
