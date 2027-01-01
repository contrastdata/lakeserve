//! The options of a read of JSON files. The expected rows are those of Spark 4.1.

use std::fs;

use super::tables::{Result, Tables, rows_of};

const BAD: &str = r#"{"a": 1, "b": "x"}
{"a": "q", "b": "y"}
{"a": 3, "b": 

[{"a": 4, "b": "z"}, {"a": 5}]
"str"
null
[]
{"a": 6, "b": {"c": 1}} trailing
"#;

const DATES: &str = r#"{"d": "02/01/2024", "t": "02/01/2024 03:04", "n": 1.50, "i": 12, "x": true}
{"d": "03/01/2024", "t": "2024-01-02T03:04:05Z", "n": 22.125, "i": null, "x": false}
"#;

struct Files(Tables);

impl Files {
    fn new(files: &[(&str, &str)]) -> Result<Self> {
        let tables = Tables::new()?;
        for (name, text) in files {
            let path = tables.dir.path().join(name);
            fs::create_dir_all(path.parent().unwrap_or(&path))?;
            fs::write(path, text)?;
        }
        Ok(Self(tables))
    }

    /// The rows of `select` from a file or folder that is read with `options`.
    async fn rows(&self, select: &str, name: &str, options: &str) -> Result<Vec<String>> {
        let path = self.0.dir.path().join(name);
        let path = path.display();
        let comma = if options.is_empty() { "" } else { ", " };
        let sql = format!("SELECT {select} FROM read_json('{path}'{comma}{options})");
        rows_of(&self.0.sql(&sql).await?)
    }
}

#[tokio::test]
async fn malformed_lines_are_read_by_the_mode() -> Result<()> {
    let files = Files::new(&[("bad.json", BAD)])?;
    // The text of a malformed line has a column of its own, unless the line is dropped.
    assert_eq!(
        files.rows("*", "bad.json", "mode => 'PERMISSIVE'").await?,
        [
            "|1|x",
            "|q|y",
            r#"{"a": 3, "b": ||"#,
            "|4|z",
            "|5|",
            r#""str"||"#,
            "null||",
            r#"|6|{"c": 1}"#,
        ]
    );
    assert_eq!(
        files
            .rows("cr", "bad.json", "columnNameOfCorruptRecord => 'cr'")
            .await?
            .iter()
            .filter(|text| !text.is_empty())
            .count(),
        3
    );
    assert_eq!(
        files
            .rows("*", "bad.json", "mode => 'DROPMALFORMED'")
            .await?,
        ["1|x", "q|y", "4|z", "5|", r#"6|{"c": 1}"#]
    );
    assert!(
        files
            .rows("*", "bad.json", "mode => 'FAILFAST'")
            .await
            .is_err_and(|error| error.to_string().contains("MALFORMED_RECORD_IN_PARSING"))
    );
    // A query that reads no column counts all rows, and conditions see the values of Spark.
    for (select, rows) in [
        ("count(*)", "8"),
        ("count(*) FILTER (WHERE a IS NULL)", "3"),
        ("count(b)", "4"),
    ] {
        assert_eq!(
            files
                .rows(select, "bad.json", "mode => 'PERMISSIVE'")
                .await?,
            [rows]
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_table_keeps_the_options_and_its_schema() -> Result<()> {
    let files = Files::new(&[("bad/p=1/a.json", BAD), ("bad/p=2/b.json", "{\"a\": 9}\n")])?;
    let path = files.0.dir.path().join("bad");
    let path = path.display();
    files
        .0
        .sql(&format!(
            "CREATE TABLE bad (a INT, _corrupt_record STRING, p INT) USING json \
             OPTIONS (mode 'PERMISSIVE') PARTITIONED BY (p) LOCATION '{path}'"
        ))
        .await?;
    assert_eq!(
        rows_of(
            &files
                .0
                .sql("SELECT p, a, _corrupt_record FROM bad WHERE a IS NULL OR a > 5 ORDER BY ALL")
                .await?
        )?,
        [
            r#"1||"str""#,
            "1||null",
            r#"1||{"a": "q", "b": "y"}"#,
            r#"1||{"a": 3, "b": "#,
            "1|6|",
            "2|9|",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn a_file_is_one_document_with_multi_line() -> Result<()> {
    let files = Files::new(&[
        ("one.json", "{\n \"a\": 1,\n \"b\": [1,\n 2]\n}\n"),
        (
            "many.json",
            "[\n {\"a\": 1, \"b\": \"x\"},\n {\"a\": 2}\n]\n",
        ),
        ("some/bad.json", "{\"a\": \n"),
        ("some/good.json", "{\"a\": 9}"),
        ("lines.json", "{\"a\": 1}|{\"a\": 2}|{\"a\": 3}"),
    ])?;
    let multi_line = "multiLine => true";
    assert_eq!(
        files.rows("a, b[1]", "one.json", multi_line).await?,
        ["1|2"]
    );
    assert_eq!(
        files.rows("*", "many.json", multi_line).await?,
        ["1|x", "2|"]
    );
    assert_eq!(
        files
            .rows("sum(a), count(_corrupt_record)", "some", multi_line)
            .await?,
        ["9|1"]
    );
    assert_eq!(
        files.rows("*", "lines.json", "lineSep => '|'").await?,
        ["1", "2", "3"]
    );
    // An array with more elements than a batch has rows.
    let many: Vec<_> = (0..20_000).map(|a| format!("{{\"a\": {a}}}")).collect();
    let files = Files::new(&[("many.json", &format!("[{}]", many.join(",\n")))])?;
    assert_eq!(
        files
            .rows("count(*), sum(a)", "many.json", multi_line)
            .await?,
        ["20000|199990000"]
    );
    Ok(())
}

#[tokio::test]
async fn options_say_how_values_are_written() -> Result<()> {
    let files = Files::new(&[
        ("dates.json", DATES),
        (
            "loose.json",
            "{'a': 1, b: 'x'}\n/* c */ {\"a\": 007, \"b\": \"q\\w\"} // end\n{\"a\": NaN}\n",
        ),
    ])?;
    for (options, types) in [
        (
            "primitivesAsString => true",
            "string|string|string|string|string",
        ),
        (
            "prefersDecimal => true",
            "string|bigint|decimal(5,3)|string|boolean",
        ),
        (
            "inferTimestamp => true",
            "string|bigint|double|string|boolean",
        ),
    ] {
        let select = "typeof(d), typeof(i), typeof(n), typeof(t), typeof(x)";
        let rows = files.rows(select, "dates.json", options).await?;
        assert_eq!(rows[0], types, "{options}");
    }
    let formats = "timestampFormat => 'dd/MM/yyyy HH:mm', timeZone => 'America/New_York'";
    assert_eq!(
        files
            .rows(
                "d, t",
                "dates.json",
                &format!("schema => 'd DATE, t TIMESTAMP', dateFormat => 'dd/MM/yyyy', {formats}")
            )
            .await?,
        ["2024-01-02|2024-01-02T08:04:00Z", "2024-01-03|"]
    );
    assert_eq!(
        files
            .rows(
                "a, b",
                "loose.json",
                "schema => 'a DOUBLE, b STRING', allowUnquotedFieldNames => true, \
                 allowComments => true, allowNumericLeadingZeros => true, \
                 allowBackslashEscapingAnyCharacter => true"
            )
            .await?,
        ["1.0|x", "7.0|qw", "NaN|"]
    );
    for options in [
        "allowComments => 'maybe'",
        "encoding => 'UTF-16'",
        "lineSep => '||'",
    ] {
        assert!(
            files.rows("*", "dates.json", options).await.is_err(),
            "{options}"
        );
    }
    Ok(())
}

/// The functions take the same options.
#[tokio::test]
async fn functions_take_the_options_of_the_reader() -> Result<()> {
    let tables = Tables::new()?;
    for (sql, expected) in [
        (
            "to_json(from_json('{a: 1, \"b\": 007}', 'a INT, b INT', \
             map('allowUnquotedFieldNames', 'true', 'allowNumericLeadingZeros', 'true')))",
            r#"{"a":1,"b":7}"#,
        ),
        (
            "to_json(from_json('{\"a\": \"NaN\"}', 'a DOUBLE', \
             map('allowNonNumericNumbers', 'false')))",
            "{}",
        ),
        (
            "CAST(from_json('{\"a\": \"2024-01-02 03:04:05\"}', 'a TIMESTAMP', \
             map('timeZone', 'America/New_York')).a AS STRING)",
            "2024-01-02 08:04:05",
        ),
        (
            "from_json('{\"a\": -007}', 'a STRING', map('allowNumericLeadingZeros', 'true')).a",
            "-7",
        ),
        (
            "schema_of_json('{\"a\":\"1.5\",\"b\":\"1,234\",\"c\":\"0.05\"}', \
             map('prefersDecimal', 'true'))",
            "STRUCT<a: DECIMAL(2,1), b: DECIMAL(4,0), c: STRING>",
        ),
        (
            "schema_of_json('{\"a\":\"02/01/2024\",\"b\":\"2024-01-02\"}', \
             map('inferTimestamp', 'true', 'timestampFormat', 'dd/MM/yyyy'))",
            "STRUCT<a: TIMESTAMP, b: STRING>",
        ),
        (
            "schema_of_json('/* x */ {\"a\":1,\"b\":[],\"c\":null}', \
             map('allowComments', 'true', 'dropFieldIfAllNull', 'true'))",
            "STRUCT<a: BIGINT>",
        ),
    ] {
        let rows = rows_of(&tables.sql(&format!("SELECT {sql}")).await?)?;
        assert_eq!(rows, [expected], "{sql}");
    }
    Ok(())
}
