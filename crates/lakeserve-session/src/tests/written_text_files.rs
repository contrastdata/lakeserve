//! The text of files that are written with the options of a format. It is that of Spark 4.1.

use std::fs;
use std::path::Path;

use super::tables::{Result, Tables, rows_of};

const STRINGS: &str = r#"SELECT * FROM VALUES (1, 'x'), (2, 'C:\\dir'), (4, 'x,a\\'), (5, 'a\\"b'),
    (6, 'a"b'), (8, ''), (9, NULL), (10, ' s '), (11, 'l1\nl2'), (14, 'é') t(i, `v,w`)"#;

const TYPES: &str = "SELECT 1.50 AS dec, 1.0E10D AS d, CAST('NaN' AS DOUBLE) AS nan,
    CAST('-Infinity' AS DOUBLE) AS inf, 1.5F AS f, true AS b, DATE'2020-01-02' AS dt,
    TIMESTAMP'2020-07-02 03:04:05.123456' AS ts, TIMESTAMP_NTZ'2020-01-02 03:04:05' AS ntz,
    X'616263' AS bin, INTERVAL '1' DAY AS iv, CAST(NULL AS INT) AS n";

/// The names after the last dash and the text of the files below a folder.
fn files(folder: &Path) -> Result<Vec<(String, Vec<u8>)>> {
    let mut found = vec![];
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        if path.is_dir() {
            found.extend(files(&path)?);
        } else {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            let extension = name.split_once('.').map_or("", |(_, extension)| extension);
            found.push((extension.to_string(), fs::read(&path)?));
        }
    }
    Ok(found)
}

struct Written {
    tables: Tables,
}

impl Written {
    fn new() -> Result<Self> {
        Ok(Self {
            tables: Tables::new()?,
        })
    }

    /// The files of a query that is written with `options`.
    async fn files(
        &self,
        query: &str,
        format: &str,
        options: &str,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let folder = self.tables.dir.path().join("written");
        let options = match options {
            "" => String::new(),
            options => format!("OPTIONS ({options})"),
        };
        let sql = format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING {format} {options} {query}",
            folder.display()
        );
        self.tables.sql(&sql).await?;
        files(&folder)
    }

    /// The text of the only file.
    async fn text(&self, query: &str, format: &str, options: &str) -> Result<String> {
        let files = self.files(query, format, options).await?;
        assert_eq!(files.len(), 1, "{format} {options}");
        let text = files.into_iter().next().map(|(_, text)| text);
        Ok(String::from_utf8(text.unwrap_or_default())?)
    }
}

#[tokio::test]
async fn csv_files_have_the_text_of_spark() -> Result<()> {
    let written = Written::new()?;
    for (options, expected) in [
        (
            "",
            "1,x\n2,C:\\dir\n4,\"x,a\\\\\"\n5,\"a\\\\\\\"b\"\n6,\"a\\\"b\"\n8,\"\"\n9,\n10,s\n11,\"l1\nl2\"\n14,é\n",
        ),
        (
            "quoteAll 'true', header 'true'",
            "\"i\",\"v,w\"\n\"1\",\"x\"\n\"2\",\"C:\\\\dir\"\n\"4\",\"x,a\\\\\"\n\"5\",\"a\\\\\\\"b\"\n\"6\",\"a\\\"b\"\n\"8\",\"\"\n\"9\",\"\"\n\"10\",\"s\"\n\"11\",\"l1\nl2\"\n\"14\",\"é\"\n",
        ),
        (
            "header 'true', escapeQuotes 'false'",
            "i,\"v,w\"\n1,x\n2,C:\\dir\n4,\"x,a\\\\\"\n5,a\\\"b\n6,a\"b\n8,\"\"\n9,\n10,s\n11,\"l1\nl2\"\n14,é\n",
        ),
        (
            "escape '\"'",
            "1,x\n2,C:\\dir\n4,\"x,a\\\"\n5,\"a\\\"\"b\"\n6,\"a\"\"b\"\n8,\"\"\n9,\n10,s\n11,\"l1\nl2\"\n14,é\n",
        ),
        (
            "charToEscapeQuoteEscaping '!'",
            "1,x\n2,C:\\dir\n4,\"x,a!\\\"\n5,\"a!\\\\\"b\"\n6,\"a\\\"b\"\n8,\"\"\n9,\n10,s\n11,\"l1\nl2\"\n14,é\n",
        ),
        (
            "ignoreLeadingWhiteSpace 'false', ignoreTrailingWhiteSpace 'false', nullValue 'N', emptyValue 'E'",
            "1,x\n2,C:\\dir\n4,\"x,a\\\\\"\n5,\"a\\\\\\\"b\"\n6,\"a\\\"b\"\n8,E\n9,N\n10, s \n11,\"l1\nl2\"\n14,é\n",
        ),
        (
            "emptyValue '', sep '||'",
            "1||x\n2||C:\\dir\n4||x,a\\\n5||\"a\\\\\\\"b\"\n6||\"a\\\"b\"\n8||\n9||\n10||s\n11||\"l1\nl2\"\n14||é\n",
        ),
        (
            "lineSep ';'",
            "1,x;2,C:\\dir;4,\"x,a\\\\\";5,\"a\\\\\\\"b\";6,\"a\\\"b\";8,\"\";9,;10,s;11,\"l1\nl2\";14,é;",
        ),
    ] {
        let text = written.text(STRINGS, "csv", options).await?;
        assert_eq!(text, expected, "{options}");
    }
    assert_eq!(
        written
            .text(TYPES, "csv", "header 'true', timeZone 'America/New_York'")
            .await?,
        "dec,d,nan,inf,f,b,dt,ts,ntz,bin,iv,n\n1.50,1.0E10,NaN,-Infinity,1.5,true,2020-01-02,2020-07-01T23:04:05.123-04:00,2020-01-02T03:04:05.000,[61 62 63],INTERVAL '1' DAY,\n"
    );
    let formats =
        "dateFormat 'dd/MM/yyyy', timestampFormat 'yyyy-MM-dd HH:mm', timestampNTZFormat 'yyyy HH'";
    assert_eq!(
        written.text(TYPES, "csv", formats).await?,
        "1.50,1.0E10,NaN,-Infinity,1.5,true,02/01/2020,2020-07-02 03:04,2020 03,[61 62 63],INTERVAL '1' DAY,\n"
    );
    // A row without any text has no line.
    let nulls = "SELECT * FROM VALUES (CAST(NULL AS INT)), (1) t(a)";
    assert_eq!(written.text(nulls, "csv", "").await?, "1\n");
    Ok(())
}

#[tokio::test]
async fn json_files_have_the_text_of_spark() -> Result<()> {
    let written = Written::new()?;
    assert_eq!(
        written.text(STRINGS, "json", "").await?,
        "{\"i\":1,\"v,w\":\"x\"}\n{\"i\":2,\"v,w\":\"C:\\\\dir\"}\n{\"i\":4,\"v,w\":\"x,a\\\\\"}\n{\"i\":5,\"v,w\":\"a\\\\\\\"b\"}\n{\"i\":6,\"v,w\":\"a\\\"b\"}\n{\"i\":8,\"v,w\":\"\"}\n{\"i\":9}\n{\"i\":10,\"v,w\":\" s \"}\n{\"i\":11,\"v,w\":\"l1\\nl2\"}\n{\"i\":14,\"v,w\":\"é\"}\n"
    );
    assert_eq!(
        written
            .text(
                TYPES,
                "json",
                "ignoreNullFields 'false', timeZone 'America/New_York'"
            )
            .await?,
        "{\"dec\":1.50,\"d\":1.0E10,\"nan\":\"NaN\",\"inf\":\"-Infinity\",\"f\":1.5,\"b\":true,\"dt\":\"2020-01-02\",\"ts\":\"2020-07-01T23:04:05.123-04:00\",\"ntz\":\"2020-01-02T03:04:05.000\",\"bin\":\"YWJj\",\"iv\":\"INTERVAL '1' DAY\",\"n\":null}\n"
    );
    let formats = "dateFormat 'dd/MM/yyyy', timestampFormat 'yyyy-MM-dd HH:mm', timestampNTZFormat 'yyyy HH', lineSep 'abc'";
    assert_eq!(
        written.text(TYPES, "json", formats).await?,
        "{\"dec\":1.50,\"d\":1.0E10,\"nan\":\"NaN\",\"inf\":\"-Infinity\",\"f\":1.5,\"b\":true,\"dt\":\"02/01/2020\",\"ts\":\"2020-07-02 03:04\",\"ntz\":\"2020 03\",\"bin\":\"YWJj\",\"iv\":\"INTERVAL '1' DAY\"}abc"
    );
    let nested = r#"SELECT array(1, NULL, 2) AS a, named_struct('x', 1, 'y', CAST(NULL AS STRING)) AS s,
        map('k', 1.5) AS m, parse_json('{"q":[1]}') AS v"#;
    assert_eq!(
        written.text(nested, "json", "").await?,
        "{\"a\":[1,null,2],\"s\":{\"x\":1},\"m\":{\"k\":1.5},\"v\":{\"q\":[1]}}\n"
    );
    let nulls = "SELECT * FROM VALUES (CAST(NULL AS INT)), (1) t(a)";
    assert_eq!(written.text(nulls, "json", "").await?, "{}\n{\"a\":1}\n");
    Ok(())
}

#[tokio::test]
async fn options_that_cannot_be_honoured_are_refused() -> Result<()> {
    let written = Written::new()?;
    for (query, format, options) in [
        ("SELECT array(1) AS a", "csv", ""),
        ("SELECT parse_json('1') AS v", "csv", ""),
        ("SELECT 1 AS a", "csv", "quoteAll 'x'"),
        ("SELECT 1 AS a", "csv", "quote 'ab'"),
        ("SELECT 1 AS a", "csv", "lineSep 'abc'"),
        ("SELECT 1 AS a", "csv", "encoding 'UTF-16LE'"),
        ("SELECT 1 AS a", "csv", "extension 'a/b'"),
        ("SELECT 1 AS a", "csv", "compression 'foo'"),
        ("SELECT 1 AS a", "json", "ignoreNullFields 'x'"),
        ("SELECT 1 AS a", "text", ""),
        ("SELECT 'a', 'b'", "text", ""),
    ] {
        let refused = written.files(query, format, options).await.is_err();
        assert!(refused, "{query} {format} {options}");
    }
    Ok(())
}

#[tokio::test]
async fn files_have_the_extension_of_their_format_and_compression() -> Result<()> {
    let written = Written::new()?;
    for (format, options, extension) in [
        ("csv", "", "csv"),
        ("csv", "extension 'tsv', sep '\\t'", "tsv"),
        ("csv", "extension 'tsv', compression 'gzip'", "tsv.gz"),
        ("csv", "compression 'none'", "csv"),
        ("json", "compression 'bzip2'", "json.bz2"),
        ("text", "", "txt"),
        ("text", "compression 'zstd'", "txt.zst"),
    ] {
        let files = written.files("SELECT 'a' AS a", format, options).await?;
        let names: Vec<_> = files.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, [extension], "{format} {options}");
    }
    let text = "SELECT * FROM VALUES ('a'), (NULL), ('b') t(a)";
    assert_eq!(written.text(text, "text", "lineSep '|'").await?, "a||b|");
    // What is written is read back.
    let folder = written.tables.dir.path().join("written");
    written.text(STRINGS, "csv", "header 'true'").await?;
    let back = format!(
        "SELECT i, `v,w` FROM read_csv('{}', header => true, multiLine => true) ORDER BY int(i)",
        folder.display()
    );
    assert_eq!(
        rows_of(&written.tables.sql(&back).await?)?,
        [
            "1|x",
            "2|C:\\dir",
            "4|x,a\\",
            "5|a\\\"b",
            "6|a\"b",
            "8|",
            "9|",
            "10|s",
            "11|l1\nl2",
            "14|é"
        ]
    );
    Ok(())
}
